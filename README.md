# lgthinqtomqtt

LG ThinQ appliances to MQTT and back, through LG's official ThinQ Connect API: each appliance's state (its door, its vacation mode,
its target temperatures), retained, so a subscription gets them all at once and then their changes; each change and alert (a
door left open) as it happens; and requests to set target temperatures and express modes. Written for an LG fridge and freezer
(2REB1GLTL1, 2REB1GLTF1); it handles LG's refrigerators.

One of a small family of single-purpose *tomqtt bridges (yaletomqtt, plejdtomqtt, p1metertomqtt, ...) that share a config
convention.

## How it works

Each appliance's profile (what it has, what can be set, and its ranges) and status come from LG's ThinQ Connect API through
[thinqconnect](https://github.com/thinq-connect/pythinqconnect), LG's own SDK — as
[Home Assistant's official LG integration](https://www.home-assistant.io/integrations/lg_thinq) uses it. Then they follow live:
LG pushes each status change and alert over MQTT (AWS IoT, with a client certificate this registers against its client id,
kept in the state directory), so it doesn't poll — beyond a status check every `resync` seconds, as a backstop. The event
subscriptions are renewed every 12 hours, and removed when it stops.

LG pushes only changes, and the hourly check publishes only a difference, so an idle appliance says nothing (a fridge can go
days without a word). So every `refresh` seconds, on the clock (by default 00:00, 06:00, 12:00 and 18:00 UTC), each appliance's status is
read afresh and published, changed or not: its topic is then never more than 6 hours old while LG answers, and an absence
means something. `lgthinq/status` is said again then too (its beat): said only at the connection, it would be gone from an
archive's last few days while the bridge ran on.

It needs a personal access token: [connect-pat.lgthinq.com](https://connect-pat.lgthinq.com), signed in with the LG account
the appliances are on, every permission ticked; in the token file, root only. And the LG account's country — not necessarily
where the appliances are: LG answers `NOT_SUPPORTED_COUNTRY` for any other.

**Vacation mode** is LG's *eco friendly* mode (the app's vacation switch toggles `ecoFriendlyMode`, and it pins the targets at
their warmest: here the fridge 7 °C, its usual 5 °C; the freezer −15 °C, its usual −18 °C). The official API reports it but
won't set it (`NOT_PROVIDED_FEATURE`), and LG refuses it through its older ThinQ v2 API too ("please consider using the
official API"): a vacation request is refused, and vacation is switched in the app.

Not affiliated with LG.

## MQTT

| topic | retained | |
|---|---|---|
| `lgthinq/devices/<name>` | yes | `{"id","name":"Fridge","type":"refrigerator","model","vacation":true,"door":"closed","target":{"fridge":7},"range":{"fridge":{"min":1,"max":7}},"express":false,"status":{…as LG reports it},"ts"}` |
| `lgthinq/events` | no | each change and alert — see below |
| `lgthinq/status` | yes | `online` (connected to LG, its events live) or `offline`; again each `refresh` |
| `lgthinq/request` | — | see below |

`<name>` is the appliance's name in the app, in lower case (`fridge`, `freezer`). `target` is °C, by compartment; `range`, each one's settable range (from the appliance's profile).

Events:

```
{"type":"door","device":"Fridge","door":"open","was":"closed","ts":…}
{"type":"vacation","device":"Freezer","vacation":false,"was":true,"ts":…}
{"type":"target","device":"Freezer","location":"freezer","target":-18,"was":-15,"ts":…}
{"type":"express","device":"Fridge","express":true,"was":false,"ts":…}
{"type":"alert","device":"Fridge","code":"DOOR_IS_OPEN","ts":…}
{"type":"request","ok":false,"error":"…","request":"…","ts":…}                     a request refused
```

Requests — the appliance by name or id; `location` only where it has more than one compartment:

```
mosquitto_pub -t lgthinq/request -m '{"device":"fridge","target":5}'
mosquitto_pub -t lgthinq/request -m '{"device":"freezer","express":true}'
```

A target outside the appliance's range is refused, with the range. The result shows on `lgthinq/devices/…` and `lgthinq/events`.

## Build and install

Python 3.10 or newer, and python3-venv; the dependencies (`requirements.txt`) go in `.venv`.

    make                    # the venv
    make test               # run against the local .cfg, with debug
    make lint

**Host-specific config convention:** the Makefile installs `lgthinqtomqtt.<hostname>.cfg` if it exists, otherwise the generic
`lgthinqtomqtt.cfg`. The config holds no secrets: the token is in the token file.

    make install            # config  -> /etc/default/lgthinqtomqtt
                            # unit    -> lgthinqtomqtt.service (enabled, restarted), running from this directory
    make restart

## Configuration

A `key=value` config file (`--config <file>`, default `lgthinqtomqtt.cfg`); each key is also a `--key value` flag.

| key | default | |
|---|---|---|
| `mqtt-server` | `mqtt://localhost` | broker URL |
| `mqtt-client` | `lgthinqtomqtt` | client id (prefix) |
| `mqtt-topic` | `lgthinq` | the topics' prefix |
| `thinq-token-file` | `/var/lib/lgthinqtomqtt/pat` | the personal access token (root only) |
| `thinq-country` | `GB` | the LG account's country |
| `state-dir` | `/var/lib/lgthinqtomqtt` | its client id with LG |
| `resync` | `3600` | seconds between status checks, published if it differs (min 300) |
| `refresh` | `21600` | seconds between fresh reads, published changed or not (on the clock; min 60) |
| `debug` | `false` | log every event, and the SDK's own debug |

## License

CC BY-NC-SA 4.0 — see [LICENSE](LICENSE).
