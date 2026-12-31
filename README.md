# mqtt-reconnect-test

Find MQTT messages that are lost or doubled when the connection breaks.

![A QoS 2 message reaches the broker twice after the connection is cut](docs/doubled.svg)

QoS 1 promises "at least once" and QoS 2 promises "exactly once". Both depend on what the client does after a broken connection, and that part is rarely tested: Wi-Fi rarely drops at the right millisecond on a developer's desk.

`mqtt-reconnect-test` starts your program against its own small broker and watches a normal run. Then it runs the program again for **every packet that matters**, cuts the connection at exactly that packet, and checks that each message still arrives as promised. It works with any client library, in any language, for MQTT 3.1.1 and 5.0.

```
$ mqtt-reconnect-test --jobs 8 -- python paho_publish.py 2
Normal run: 3 messages out (QoS 2). MQTT 3.1.1, clean session.
Cutting the connection at 12 points, one run for each.

TWICE   home/temperature "21.5" (QoS 2) reached the broker 2 times
  when  the answer to PUBLISH 1 was lost, and the same after 8 other cuts
  why   the client came back with a clean session, so the broker could not see that it is the same message. Keep the session to avoid this

9 of 12 cuts went wrong.
```

## Install

```
go install github.com/sheikhabdullah-dev/mqtt-reconnect-test@latest
```

One program, no dependencies. Tested on Linux, macOS and Windows.

## Use

Put the command that starts your program after `--`. The program finds the test broker in `MQTT_HOST` and `MQTT_PORT` or in `MQTT_URL`. If it wants the address as an argument, write `{host}` and `{port}`. If its port is fixed, use `--port 1883`.

```
mqtt-reconnect-test -- python sensor.py
mqtt-reconnect-test -- ./sensor --broker {host}:{port}
```

To test a program that **receives**, say what to send. `{n}` becomes a different number in each message. The program has to print something for each message, so that the test can see what reached your code:

```
mqtt-reconnect-test --send 'home/command=switch {n}' -- node lamp.js
mqtt-reconnect-test --send 'home/command={"id": {n}}' --seen 'done {n}' -- node lamp.js
```

| Option | What it does |
|---|---|
| `--trace` | Show the packets of the first run with each problem |
| `--jobs 8` | Do 8 runs at the same time, if copies of the program do not disturb each other |
| `--count 3`, `--qos 2` | How many messages to send, and at which QoS |
| `--max-cuts 60` | Test at most this many points, evenly spread. 0 tests all |
| `--time 10s` | How long to watch a program that never stops |
| `--wait 30s` | How long the program may take to connect again |
| `--patience 8s` | How long to wait for a message that is still missing |
| `--json`, `--svg` | Also write the result, or a picture of the first problem, to a file |

It exits with 0 if all messages arrived, 1 if something went wrong, and 2 if it could not run, so it can be a step in CI.

## What it finds

| Result | Meaning |
|---|---|
| `LOST` | A QoS 1 or 2 message never arrived, or your program never showed it. Also: the client is back but did not subscribe again |
| `TWICE` | A QoS 2 message arrived or was shown more than once |
| `STUCK` | An exchange never ends, which blocks a packet ID |
| `OFFLINE` | The program did not come back |
| `RULE` | The client broke a rule of the standard, for example sent PUBLISH again without DUP, after PUBREL or in another order |

A QoS 1 message that arrives twice is allowed, so it is not reported.

## Two real libraries

These are the programs in [examples](examples), each about 20 lines. The numbers are cuts that went wrong. They come from the [CI run](.github/workflows/ci.yml), with paho-mqtt 2.1.0 and MQTT.js 5.18.1.

| Program | Clean session (the default) | Session kept |
|---|---|---|
| paho-mqtt, publish with QoS 1 | 0 of 6 | 0 of 6 |
| MQTT.js, publish with QoS 1 | 0 of 6 | 0 of 6 |
| paho-mqtt, publish with QoS 2 | **9 of 12** doubled | 0 of 12 |
| MQTT.js, publish with QoS 2 | **3 of 12** doubled | 0 of 12 |
| paho-mqtt, receive with QoS 2, subscribe in `on_connect` | **12 of 18** lost | 0 of 18 |
| paho-mqtt, receive with QoS 2, subscribe once | **16 of 18** lost | **2 of 18** lost |
| MQTT.js, receive with QoS 2 | **12 of 18** lost | **1 of 18** lost |

What to take from it:

- **QoS 2 needs a kept session.** With a clean session, "exactly once" does not survive a broken connection. The libraries are not wrong here: the broker has to forget the session. Set a fixed client ID and turn the clean session off.
- **Subscribe after every connect.** If the connection breaks before the broker sees SUBSCRIBE, the broker can still answer "session present" on the next connect. A client that trusts this never hears anything again. That is the last case of MQTT.js above.

## How it works

1. **Normal run.** The program runs once or twice without trouble. This shows which packets it sends and which messages have to arrive.
2. **One cut per run.** For each PUBLISH, PUBACK, PUBREC, PUBREL, PUBCOMP and SUBSCRIBE there are two runs: the packet is lost, or it arrives and the answer is lost. A receiving program also gets runs where a message to it is lost, and one where the broker restarts and forgets the session.
3. **Check.** The broker keeps the session as the standard says, sends again what it has to, and compares what arrived with the normal run. If the payloads differ from run to run, for example because they hold the time, it checks each message that was sent before or after the cut.

The tests contain a client with [15 planted mistakes](main_test.go), and each one has to be found with the right reason.

## Limits

- The cut closes the connection. A network that goes silent without closing it is not tested, because then the keep-alive decides how long it takes.
- One cut per run. Two breaks in a row are not tested.
- No TLS, WebSocket or MQTT 3.1. Any user name and password is accepted. Retained messages and wills are ignored.
- It tests clients and programs, not brokers.
- Firmware on a real board needs a command that resets the board, and `--port` with a forward from your network to `127.0.0.1`. This has not been tried yet.

## Similar tools

- [Toxiproxy](https://github.com/Shopify/toxiproxy) breaks any TCP connection by time or amount of data. It does not know MQTT packets or check delivery.
- [paho.mqtt.testing](https://github.com/eclipse-paho/paho.mqtt.testing) has a test broker, a proxy and tests for brokers.
- [mqtt5-conformance](https://github.com/LabOverWire/mqtt-lib) checks brokers, and its own Rust client, against the MQTT 5 standard.
- AWS IoT Device Advisor runs fixed MQTT tests on devices in the AWS cloud.

## Develop

```
go test ./...
bash examples/run.sh ./mqtt-reconnect-test   # needs paho-mqtt and MQTT.js
```

MIT licence.
