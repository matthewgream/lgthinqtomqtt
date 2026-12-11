#!/usr/bin/env python3

# -----------------------------------------------------------------------------------------------------------------------------------------
# lgthinqtomqtt: LG ThinQ appliances (a fridge and a freezer) to MQTT and back, through LG's official ThinQ Connect API.
#
# Each appliance's profile and status come from LG's ThinQ Connect API through thinqconnect, LG's own SDK - as Home Assistant's
# official LG integration uses it - and then follow live: LG pushes each status change and alert over MQTT (AWS IoT, with a client
# certificate this registers), so there's no polling beyond an hourly check (published if it differs). It needs a personal access
# token (https://connect-pat.lgthinq.com) in the token file, and the LG account's country (not necessarily the appliances').
#
# LG pushes only changes, so an idle appliance says nothing: every refresh seconds, on the clock (UTC: 00:00, 06:00, 12:00, 18:00), each
# appliance's status is read afresh, and published, changed or not.
#
#   <topic>/devices/<name>   retained, each appliance: {"id","name","type","model","vacation","door":"open|closed",
#                            "target":{"fridge":5},"range":{"fridge":{"min":1,"max":7}} (each target's, °C, as it can be set),
#                            "express","status":{...as LG reports it},"ts"} - at start, on a change, each refresh
#   <topic>/events           {"type":"door|vacation|target|express","device",...}; {"type":"alert","device","code":"DOOR_IS_OPEN"};
#                            {"type":"request","ok":false,"error"} for a refused request
#   <topic>/status           retained: online (connected to LG, its events live) / offline
#                            - and afresh each refresh, its beat: a status said once, at the connection, is gone from a few days' archive
#   <topic>/request          {"device":"fridge","target":5} (°C; "location" where there's more than one), {"device":"freezer","express":true},
#                            {"device":"fridge","vacation":true}
#
# Vacation mode (LG's "eco friendly") can't be set through the official API (NOT_PROVIDED_FEATURE), and LG refuses it through its
# older ThinQ v2 API too: a vacation request is refused, and vacation is switched in the app.
#
# Settings: a key=value config file (--config <file>, default lgthinqtomqtt.cfg), each also a --key value flag:
#   mqtt-server=mqtt://localhost mqtt-client=lgthinqtomqtt mqtt-topic=lgthinq
#   thinq-token-file=/var/lib/lgthinqtomqtt/pat thinq-country=GB state-dir=/var/lib/lgthinqtomqtt resync=3600 refresh=21600 debug=false
# -----------------------------------------------------------------------------------------------------------------------------------------

import asyncio
import gc
import json
import logging
import os
import re
import secrets
import signal
import sys
import time
import uuid
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
import aiomqtt
from thinqconnect import ThinQApi, ThinQMQTTClient
from thinqconnect.devices.const import Location
from thinqconnect.devices.refrigerator import RefrigeratorDevice
from thinqconnect.thinq_api import ThinQAPIException

CONFIG_FILE_DEFAULT = "lgthinqtomqtt.cfg"
DEVICE_STATUS_MESSAGE = "DEVICE_STATUS"  # LG's push: a partial status report
DEVICE_PUSH_MESSAGE = "DEVICE_PUSH"  # LG's push: an alert (pushCode)
ALREADY_SUBSCRIBED = "1207"
SUBSCRIBE_INTERVAL = 12 * 3600  # event subscriptions expire: renewed (Home Assistant renews daily)
RECONNECT_MIN, RECONNECT_MAX = 10, 600
EVENTS_QUEUED = 1000

# -----------------------------------------------------------------------------------------------------------------------------------------
# -----------------------------------------------------------------------------------------------------------------------------------------


def config_load(argv):
    flags, i = {}, 1
    while i < len(argv):
        if argv[i].startswith("--"):
            key = argv[i][2:]
            if i + 1 < len(argv) and not argv[i + 1].startswith("--"):
                flags[key] = argv[i + 1]
                i += 1
            else:
                flags[key] = "true"
        i += 1
    file = flags.pop("config", CONFIG_FILE_DEFAULT)
    config = {}
    try:
        for line in Path(file).read_text().splitlines():
            text = line.strip()
            if text and not text.startswith("#") and "=" in text:
                key, value = text.split("=", 1)
                config[key.strip()] = value.strip()
    except OSError as e:
        print(f"config: could not load '{file}': {e}", file=sys.stderr)
    config.update(flags)
    print(f"config: file='{file}', " + ", ".join(f"{k}='{v}'" for k, v in config.items()))
    return config


config = config_load(sys.argv)
MQTT_SERVER = config.get("mqtt-server", "mqtt://localhost")
MQTT_CLIENT = config.get("mqtt-client", "lgthinqtomqtt")
TOPIC = config.get("mqtt-topic", "lgthinq")
TOKEN_FILE = Path(config.get("thinq-token-file", "/var/lib/lgthinqtomqtt/pat"))
COUNTRY = config.get("thinq-country", "GB")
STATE_DIR = Path(config.get("state-dir", "/var/lib/lgthinqtomqtt"))
RESYNC = max(int(config.get("resync", "3600")), 300)
REFRESH = max(int(config.get("refresh", "21600")), 60)
DEBUG = config.get("debug", "false") in ("true", "1")

logging.basicConfig(level=logging.DEBUG if DEBUG else logging.WARNING, format="%(name)s: %(message)s")
log = print


def now():
    return int(time.time())


def slug(name):
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-") or "device"


# this client's id with LG (its MQTT certificate is registered against it): made once, kept in the state directory
def client_id():
    STATE_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = STATE_DIR / "client_id"
    if not path.exists():
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            f.write(f"lgthinqtomqtt-{uuid.uuid4()}")
    return path.read_text().strip()


# a partial status report into the status: objects merged, lists of per-location objects merged by locationName
def merge(status, report):
    for key, value in report.items():
        current = status.get(key)
        if isinstance(value, dict) and isinstance(current, dict):
            merge(current, value)
        elif isinstance(value, list) and isinstance(current, list) and all(isinstance(x, dict) for x in value + current):
            for item in value:
                where = item.get("locationName")
                match = next((x for x in current if x.get("locationName") == where), None) if where is not None else None
                if match is not None:
                    merge(match, item)
                else:
                    current.append(item)
        else:
            status[key] = value


# -----------------------------------------------------------------------------------------------------------------------------------------
# the appliances
# -----------------------------------------------------------------------------------------------------------------------------------------


class Appliance:
    def __init__(self, entry, profile, status, api):
        info = entry.get("deviceInfo", {})
        self.id = entry["deviceId"]
        self.name = info.get("alias") or self.id[:8]
        self.slug = slug(self.name)
        self.type = info.get("deviceType")
        self.model = info.get("modelName")
        self.profile = profile or {}
        self.status = status or {}
        self.sdk = None
        if self.type == "DEVICE_REFRIGERATOR":
            self.sdk = RefrigeratorDevice(
                thinq_api=api, device_id=self.id, device_type=self.type, model_name=self.model, alias=self.name,
                reportable=info.get("reportable", True), profile=self.profile,
            )  # fmt: skip

    def state(self):
        s = self.status
        target = {}
        for t in s.get("temperatureInUnits") or []:
            if "targetTemperatureC" in t:
                target[str(t.get("locationName", "")).lower()] = t["targetTemperatureC"]
        if not target:
            for t in s.get("temperature") or []:
                if "targetTemperature" in t and t.get("unit", "C") == "C":
                    target[str(t.get("locationName", "")).lower()] = t["targetTemperature"]
        refrigeration = s.get("refrigeration") or {}
        doors = [x.get("doorState") for x in s.get("doorStatus") or []]
        return {
            "id": self.id,
            "name": self.name,
            "type": (self.type or "").replace("DEVICE_", "").lower(),
            "model": self.model,
            "vacation": (s.get("ecoFriendly") or {}).get("ecoFriendlyMode"),
            "door": None if not doors else ("open" if "OPEN" in doors else "closed"),
            "target": target,
            "range": {location: {"min": r.get("min"), "max": r.get("max")} for location in target if (r := self.target_range(location))},
            "express": refrigeration.get("expressFridge", refrigeration.get("expressMode")),
            "status": s,
        }

    # each compartment's writable range for its target, °C, from the profile
    def target_range(self, location):
        for entry in (self.profile.get("property") or {}).get("temperatureInUnits") or []:
            if str(entry.get("locationName", "")).lower() == location:
                spec = entry.get("targetTemperatureC") or {}
                if "w" in spec.get("mode", []):
                    return (spec.get("value") or {}).get("w") or (spec.get("value") or {}).get("r")
        return None


# the changes worth an event: door, vacation, a target, express
def changes(appliance, before, after):
    events = []
    for field in ("door", "vacation", "express"):
        if before.get(field) != after.get(field) and after.get(field) is not None:
            events.append({"type": field, "device": appliance.name, field: after[field], "was": before.get(field)})
    for location, value in after.get("target", {}).items():
        if before.get("target", {}).get(location) != value:
            events.append({"type": "target", "device": appliance.name, "location": location, "target": value, "was": before.get("target", {}).get(location)})
    return events


# -----------------------------------------------------------------------------------------------------------------------------------------
# -----------------------------------------------------------------------------------------------------------------------------------------


class Bridge:
    def __init__(self):
        self.api = None
        self.appliances = {}  # id -> Appliance
        self.states = {}  # id -> the last published state
        self.online = False
        self.events = asyncio.Queue(maxsize=EVENTS_QUEUED)
        self.mqtt = None

    # ---- publishing

    async def publish(self, subtopic, payload, retain=False):
        if self.mqtt is not None:
            try:
                await self.mqtt.publish(f"{TOPIC}/{subtopic}", payload if isinstance(payload, str) else json.dumps(payload), retain=retain)
            except aiomqtt.MqttError as e:
                log(f"mqtt: publish {subtopic}: {e}")

    def event(self, payload):
        payload = {**payload, "ts": now()}
        if DEBUG:
            log(f"event: {json.dumps(payload)}")
        try:
            self.events.put_nowait(payload)
        except asyncio.QueueFull:
            pass

    async def status(self, online):
        self.online = online
        await self.publish("status", "online" if online else "offline", retain=True)

    async def update(self, appliance, force=False):
        state = appliance.state()
        before = self.states.get(appliance.id)
        if force or before != state:
            self.states[appliance.id] = state
            await self.publish(f"devices/{appliance.slug}", {**state, "ts": now()}, retain=True)
            for e in changes(appliance, before or {}, state) if before else []:
                self.event(e)
                log(f"change: {appliance.name}: {e['type']} {e.get(e['type'], e.get('target'))}")

    # ---- requests: {"device": name or id, "target": °C, "location": ..., "express": bool, "vacation": bool}

    async def request(self, text):
        def refuse(error):
            log(f"request: {error}: {text[:200]}")
            self.event({"type": "request", "ok": False, "error": error, "request": text[:200]})

        if self.api is None:
            return refuse("not connected to LG yet")
        try:
            r = json.loads(text)
        except ValueError:
            return refuse("not JSON")
        if not isinstance(r, dict):
            return refuse("not a JSON object")
        want = str(r.get("device", "")).lower()
        matches = [a for a in self.appliances.values() if want in (a.slug, a.name.lower(), a.id.lower())]
        if len(matches) != 1:
            return refuse(f'"device" is one of: {", ".join(a.slug for a in self.appliances.values())}')
        appliance = matches[0]
        if appliance.sdk is None:
            return refuse(f"{appliance.name}: a {appliance.type}, which this doesn't control")
        try:
            if "vacation" in r:
                return refuse("vacation mode (LG's eco friendly) can't be set from outside LG's app: LG's official API won't, and LG refuses it through its older ThinQ v2 API")
            if "target" in r:
                locations = list(appliance.state()["target"])
                location = str(r.get("location", locations[0] if len(locations) == 1 else "")).lower()
                if location not in locations:
                    return refuse(f'"location" is one of: {", ".join(locations)}')
                value = r["target"]
                limits = appliance.target_range(location)
                if not isinstance(value, (int, float)) or limits is None or not limits.get("min", value) <= value <= limits.get("max", value):
                    return refuse(f"{appliance.name} {location}: the target is {limits.get('min')} to {limits.get('max')} °C" if limits else f"{location}: not settable")
                log(f"request: {appliance.name} {location} target {value} °C")
                await appliance.sdk.get_sub_device(Location(location)).set_target_temperature_c(value)
            elif "express" in r:
                mode = bool(r["express"])
                log(f"request: {appliance.name} express {mode}")
                refrigeration = appliance.status.get("refrigeration") or {}
                if "expressFridge" in refrigeration:
                    await appliance.sdk.set_express_fridge(mode)
                else:
                    await appliance.sdk.set_express_mode(mode)
            else:
                return refuse('needs "target", "express" or "vacation"')
        except ThinQAPIException as e:
            return refuse(f"LG refused it: {e.error_name} ({e.code}) {e.message}")
        except Exception as e:  # noqa: BLE001 - any failure is the request's
            return refuse(f"{type(e).__name__}: {e}")
        # LG pushes the change as it happens; this just makes sure, a moment later
        await asyncio.sleep(5)
        await self.refresh(appliance)

    # ---- LG

    async def refresh(self, appliance, force=False):
        status = await self.api.async_get_device_status(appliance.id)
        if status:
            appliance.status = status
            await self.update(appliance, force=force)

    async def subscribe(self, push):
        for appliance in self.appliances.values():
            for kind, call in (("push", self.api.async_post_push_subscribe), ("event", self.api.async_post_event_subscribe)):
                if kind == "push" and not push:
                    continue
                try:
                    await call(appliance.id)
                except ThinQAPIException as e:
                    if str(e.code) != ALREADY_SUBSCRIBED:
                        log(f"lg: {appliance.name}: {kind} subscription: {e.error_name} ({e.code})")

    async def unsubscribe(self):
        for appliance in self.appliances.values():
            for call in (self.api.async_delete_push_subscribe, self.api.async_delete_event_subscribe):
                try:
                    await call(appliance.id)
                except Exception:  # noqa: BLE001 - best effort, on the way out
                    pass

    def message(self, message):
        appliance = self.appliances.get(message.get("deviceId"))
        if appliance is None:
            return
        if message.get("pushType") == DEVICE_STATUS_MESSAGE:
            merge(appliance.status, message.get("report") or {})
            asyncio.get_running_loop().create_task(self.update(appliance))
        elif message.get("pushType") == DEVICE_PUSH_MESSAGE:
            self.event({"type": "alert", "device": appliance.name, "code": message.get("pushCode")})
            log(f"alert: {appliance.name}: {message.get('pushCode')}")
        elif DEBUG:
            log(f"lg: message: {json.dumps(message)[:300]}")

    async def run_lg(self, session):
        token = TOKEN_FILE.read_text().strip()
        identity = client_id()
        self.api = ThinQApi(session=session, access_token=token, country_code=COUNTRY, client_id=identity)
        self.appliances = {}
        for entry in await self.api.async_get_device_list() or []:
            appliance = Appliance(entry, await self.api.async_get_device_profile(entry["deviceId"]), await self.api.async_get_device_status(entry["deviceId"]), self.api)
            self.appliances[appliance.id] = appliance
            await self.update(appliance, force=True)
            state = appliance.state()
            log(
                f"lg: {appliance.name} ({appliance.model}): door {state['door']}, vacation {state['vacation']}, target "
                + ", ".join(f"{k} {v} °C" for k, v in state["target"].items())
            )
        log(f"lg: {len(self.appliances)} appliance(s) on account country {COUNTRY}")

        loop = asyncio.get_running_loop()
        queue = asyncio.Queue()

        def received(topic, payload, dup, qos, retain, **kwargs):  # LG's (AWS IoT) thread
            try:
                loop.call_soon_threadsafe(queue.put_nowait, json.loads(payload.decode()))
            except ValueError:
                pass

        def noted(what):
            return lambda *args, **kwargs: loop.call_soon_threadsafe(log, f"lg: events {what}")

        events = await ThinQMQTTClient(
            self.api, identity, received, on_connection_interrupted=noted("interrupted"), on_connection_success=noted("connected"),
            on_connection_failure=noted("failed to connect"), on_connection_closed=noted("closed"),
        )  # fmt: skip
        if not await events.async_prepare_mqtt():
            raise RuntimeError("LG's MQTT couldn't be prepared (its certificate, or its route)")
        await self.subscribe(push=True)
        await events.async_connect_mqtt()
        await self.status(True)
        try:
            last_resync = last_subscribe = time.time()
            next_refresh = (int(time.time()) // REFRESH + 1) * REFRESH
            while True:
                try:
                    self.message(await asyncio.wait_for(queue.get(), timeout=30))
                except TimeoutError:
                    pass
                if time.time() >= next_refresh:  # on the clock: read afresh, and published, changed or not
                    next_refresh = (int(time.time()) // REFRESH + 1) * REFRESH
                    last_resync = time.time()
                    for appliance in self.appliances.values():
                        await self.refresh(appliance, force=True)
                    await self.status(True)  # its beat: still connected, said again - so the archive's days have it too
                if time.time() - last_resync > RESYNC:
                    last_resync = time.time()
                    for appliance in self.appliances.values():
                        await self.refresh(appliance)
                if time.time() - last_subscribe > SUBSCRIBE_INTERVAL:
                    last_subscribe = time.time()
                    await self.subscribe(push=False)
        finally:
            try:
                await self.unsubscribe()
                await events.async_disconnect()
            except Exception:  # noqa: BLE001
                pass

    async def lg_forever(self):
        delay = RECONNECT_MIN
        while True:
            async with aiohttp.ClientSession() as session:
                try:
                    await self.run_lg(session)
                except asyncio.CancelledError:
                    raise
                except ThinQAPIException as e:
                    log(f"lg: {e.error_name} ({e.code}): {e.message}")
                    if e.error_name in ("INVALID_TOKEN", "EXPIRED_TOKEN", "NOT_SUPPORTED_COUNTRY"):
                        delay = RECONNECT_MAX
                except Exception as e:  # noqa: BLE001 - log it, and start again
                    log(f"lg: {type(e).__name__}: {e}")
                finally:
                    self.api = None
                    if self.online:
                        await self.status(False)
            log(f"lg: reconnecting in {delay}s")
            await asyncio.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAX)

    # ---- MQTT

    async def mqtt_forever(self):
        url = urlparse(MQTT_SERVER if "://" in MQTT_SERVER else f"mqtt://{MQTT_SERVER}")
        will = aiomqtt.Will(f"{TOPIC}/status", "offline", retain=True)
        while True:
            try:
                async with aiomqtt.Client(url.hostname or "localhost", port=url.port or 1883, identifier=f"{MQTT_CLIENT}-{secrets.token_hex(3)}", will=will) as client:
                    self.mqtt = client
                    log(f"mqtt: connected to {MQTT_SERVER}, publishing {TOPIC}/#, requests on {TOPIC}/request")
                    await client.subscribe(f"{TOPIC}/request")
                    await self.status(self.online)
                    for appliance in self.appliances.values():
                        await self.update(appliance, force=True)
                    sender = asyncio.create_task(self.send_events())
                    try:
                        async for message in client.messages:
                            if message.topic.matches(f"{TOPIC}/request"):
                                asyncio.create_task(self.request(message.payload.decode(errors="replace")))
                    finally:
                        sender.cancel()
            except aiomqtt.MqttError as e:
                log(f"mqtt: {e}, reconnecting in 5s")
            self.mqtt = None
            await asyncio.sleep(5)

    async def send_events(self):
        while True:
            payload = await self.events.get()
            await self.publish("events", payload)


async def main():
    log(f"lgthinqtomqtt: LG ThinQ, to {MQTT_SERVER} {TOPIC}/#, refreshed every {REFRESH}s")
    bridge = Bridge()
    tasks = [asyncio.create_task(bridge.mqtt_forever()), asyncio.create_task(bridge.lg_forever())]
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    log("stopping")
    await bridge.status(False)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    logging.getLogger("asyncio").setLevel(logging.CRITICAL)
    gc.collect()
    await asyncio.sleep(0.5)


if __name__ == "__main__":
    asyncio.run(main())
