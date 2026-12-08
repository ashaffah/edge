# edge

Rust edge agent for industrial IoT gateways. It polls Modbus (TCP / RTU) from
PLCs, reads serial-ASCII weighing scales and polls Keyence VS vision cameras over
EtherNet/IP, then publishes to MQTT: one topic per value, and one JSON object per
camera inspection. Everything about a machine (IDs, connections,
registers, poll interval) lives in a single JSON mapping file, so a new machine
does not need a rebuild.

It runs on small ARM/x86 Linux boards (Raspberry Pi and similar) as a
long-lived systemd service.

The repo also holds [`iot-middleware`](crates/middleware/README.md), a
server-side service that stores what the agents publish in ScyllaDB and
validates, dedups and acks operator commands before they reach an agent. The
agent works without it.

> 🇮🇩 Indonesia: [README.id.md](README.id.md)

## Contents

- [Layout](#layout)
- [Quick start](#quick-start)
- [Configuration (`.env`)](#configuration-env)
- [Mapping file](#mapping-file)
  - [Mapping directory](#mapping-directory)
  - [Device types & connections](#device-types--connections)
  - [Parameters & categories](#parameters--categories)
  - [Readback](#readback)
  - [JSON payloads (`json_field`)](#json-payloads-json_field)
  - [Modbus bindings](#modbus-bindings)
  - [Byte order](#byte-order)
  - [Weigher parser & commands](#weigher-parser--commands)
  - [Scale notes](#scale-notes)
  - [Camera (EtherNet/IP)](#camera-ethernetip)
  - [Bridge rules](#bridge-rules)
- [MQTT topic layout](#mqtt-topic-layout)
- [Control gate](#control-gate)
- [Checking raw registers (`mbpoll`)](#checking-raw-registers-mbpoll)
- [Diagnosing a scale (`scale`)](#diagnosing-a-scale-scale)
- [Diagnosing a camera (`camera`)](#diagnosing-a-camera-camera)
- [Cross-compilation](#cross-compilation)
- [License](#license)

## Layout

A Cargo workspace with three crates:

- [`crates/edge-client/`](crates/edge-client/): the agent. Modbus polling and
  weigher reading, MQTT publishing, control gate, heartbeat and resource
  reporting. [`src/scale.rs`](crates/edge-client/src/scale.rs) is the
  `edge-client scale` subcommand, which prints raw scale serial output.
  [`src/camera.rs`](crates/edge-client/src/camera.rs) polls cameras through the
  EtherNet/IP client in [`src/eip.rs`](crates/edge-client/src/eip.rs).
- [`crates/shared/`](crates/shared/) (`edge-shared`): mapping and Modbus domain
  types (JSON mapping schema, register semantics), used by both binaries.
- [`crates/middleware/`](crates/middleware/) (`iot-middleware`): the server-side
  bridge to ScyllaDB. See its [README](crates/middleware/README.md).

One `edge-client` instance runs one machine. That machine can have a primary PLC
plus additional Modbus slaves, weighers and cameras on the same board. The agent stores
nothing locally: everything is published to MQTT and consumed elsewhere.

Internally the agent spawns concurrent tasks via `tokio::select!`: the MQTT
event-loop driver, the heartbeat/resource/telemetry/PLC-status/weigher/camera
publishers, and the control subscriber. Modbus RTU access is serialized through
a per-port actor task so a single physical serial port is opened exactly once.

## Quick start

```bash
# 1. Build
cargo build --release -p edge-client

# 2. Configure
cp deploy/edge-client/.env.example-edge-client .env       # broker credentials
cp example-mapping.json ./mapping.json                     # devices & registers
# edit .env (MQTT host/user/pass) and mapping.json (PLC IP, serial path, registers)

# 3. Run
MQTT_MAPPING_PATH=./mapping.json ./target/release/edge-client
```

Ready-made examples live at the repo root: `example-mapping.json`,
`example-mapping-plc-only.json`, `example-mapping-weigher-only.json`,
`example-mapping-plc-slave-weigher.json`.

## Configuration (`.env`)

Machine configuration lives in the JSON mapping. The `.env` file only holds
external connection credentials and a few runtime knobs.

| Variable              | Default          | Description                                                        |
| --------------------- | ---------------- | ------------------------------------------------------------------ |
| `MQTT_HOST`           | _(required)_     | Broker host (or full host for ws/wss)                              |
| `MQTT_PORT`           | _(required)_     | Broker port (e.g. 1883, 8883, 443)                                 |
| `MQTT_USERNAME`       | _(required)_     | Broker username                                                    |
| `MQTT_PASSWORD`       | _(required)_     | Broker password                                                    |
| `MQTT_CLIENT_ID`      | _(required)_     | Unique client id                                                   |
| `MQTT_PROTOCOL`       | `mqtt`           | `mqtt` (TCP), `mqtts` (TLS), `ws`, `wss`                           |
| `MQTT_WEBSOCKET_PATH` | `/mqtt`          | WebSocket path (ws/wss only)                                       |
| `MQTT_KEEPALIVE`      | `60`             | Keepalive seconds; the LWT fires after this timeout on a hard stop |
| `MQTT_PUBLISH_QOS`    | `1`              | Publish QoS: `0`, `1`, or `2`                                      |
| `MQTT_MAPPING_PATH`   | `./mapping.json` | Path to the JSON mapping file or mapping directory                 |
| `CACHE_URL`           | _(empty)_        | Valkey/Redis URL for the control gate; empty = deny all control    |
| `CONTROL_GATE_KEY`    | `control`        | Valkey hash key for the control gate                               |
| `RUST_LOG`            | `info`           | Tracing filter (e.g. `info`, `edge_client=debug`)                  |

## Mapping file

A single JSON document describes every device on the machine. The agent derives
each MQTT topic as `{base_topic}/{location}/{name}/{topic}`.

```jsonc
{
  "base_topic": "acme/site",
  "poll_interval_ms": 1000,
  "devices": [
    /* ... */
  ],
  "bridge": [
    /* ... */
  ], // optional
}
```

The machine id is `{location}/{name}` of the first `master` device. If there
is none, the first `slave` is used, then the first `weigher`.

### Mapping directory

`MQTT_MAPPING_PATH` can also point to a directory, so each device lives in its
own file:

```
mapping/
├── _base.json   base_topic, poll_interval_ms, bridge, list of device files
├── plc1.json    one device entry (same content as one element of "devices")
└── plc2.json
```

```json
{
  "base_topic": "acme/site",
  "poll_interval_ms": 1000,
  "devices": ["plc1.json", "plc2.json"],
  "bridge": []
}
```

`devices` in `_base.json` lists file names, and their order means the same as
the order of the `devices` array in a single file: the first `master` decides
the machine id and the primary PLC. Files in the directory that are not listed
are ignored. The agent fails at startup if two devices share a `device_id`.

### Device types & connections

Each entry in `devices[]` has a `device_type`, a stable `device_id` (used for
routing and bridge references), a `location`, a `name`, and a `connection`.

- `master`: primary PLC. Sets the machine id and the main Modbus transport.
- `slave`: additional Modbus device (RS-485 chiller, sensor panel, second PLC).
- `weigher`: serial-ASCII weighing scale, no Modbus.
- `camera`: Keyence VS series vision camera over EtherNet/IP, no Modbus. See
  [Camera (EtherNet/IP)](#camera-ethernetip).

Connection types (`connection.type`):

```jsonc
// Modbus TCP
{ "type": "tcp", "host": "192.168.10.10", "port": 502, "unit_id": 1 }

// Modbus RTU over a serial port (USB-RS485, etc.)
{ "type": "rtu_serial", "unit_id": 8, "path": "/dev/ttyUSB0",
  "baud": 19200, "parity": "none", "stop_bits": 1, "data_bits": 8 }

// Serial ASCII (weigher scales)
{ "type": "serial_ascii", "path": "COM9",
  "baud": 9600, "parity": "none", "stop_bits": 1, "data_bits": 7 }

// EtherNet/IP explicit messaging (cameras), port defaults to 44818
{ "type": "ethernet_ip", "host": "192.168.10.50" }
```

Multiple slaves on the same RS-485 bus (same `path`) share one actor task and are
distinguished by `unit_id`, so the port is opened once. A `tcp` connection
speaks Modbus TCP, so an Ethernet to RS-485 converter has to run as a Modbus TCP
gateway. Raw RTU over TCP (the converter's transparent mode) exists as a
transport in the code but cannot be selected from the mapping yet.

### Parameters & categories

Each device declares parameters under three arrays:

- `monitoring[]`: read and published as telemetry.
- `set[]`: writable setpoints (float/integer), written on MQTT publish.
- `control[]`: actuator on/off (register or coil), written on MQTT publish.

The array only decides the topic segment (`set/` or `control/`). Whether a
write goes through the [control gate](#control-gate) depends on `modbus.kind`,
and the agent does not check that the two match. Keep `write_multiple_registers`
in `set[]` and `write_single_coil` / `write_single_register` in `control[]`.

A parameter looks like:

```jsonc
{
  "key": "temp_tank", // unique key (also the weigher regex capture name)
  "label": "Main Tank Temp", // human label
  "topic": "temp/tank", // topic suffix
  "type": "float", // float | integer | boolean | string
  "unit": "C", // optional
  "modbus": {
    /* binding, see below; omit for weigher params */
  },
}
```

A parameter without a `modbus` binding is not polled by Modbus (used for weigher
capture-group values).

### Readback

Add `"readback": true` to a `set[]` or `control[]` entry to have the agent read
its write address back every poll cycle and publish the value to
`{base_topic}/{location}/{name}/state/{topic}` (e.g. `.../state/control/lamp`).
A consumer can use this as the PLC state, for example to skip a command whose
value is already set. It also reflects changes made from an HMI/panel, as long
as the HMI writes the same address.

- `write_single_coil`: read with FC1, published as `"true"` / `"false"`.
- `write_single_register`: read with FC3. `on_value` becomes `"true"`,
  `off_value` becomes `"false"`, any other value is not published. Two entries
  that share one register (e.g. lift up = 4, lift down = 8, off = 0) each only
  report their own value, so while the register is 4 the "down" state is not
  published.
- `write_multiple_registers`: read with FC3 using the same `byte_order` as the
  write, published as a number.

Reads are grouped by address into requests under the Modbus limits (125
registers / 2000 coils), separate from the telemetry bulk read. A device whose
readback fails is skipped for 30 s. Enable `readback` only if the PLC keeps the
written value at that address.

### JSON payloads (`json_field`)

iot-middleware expects a plain value as payload (`4064`). Some devices that
publish straight to the broker, such as Haiwell HMIs, wrap it in a JSON object
(`{"label":4064}`). Add `"json_field"` to read the value under that key:

```jsonc
{
  "key": "counter_label",
  "label": "Counter Label",
  "topic": "label",
  "type": "integer",
  "unit": "pcs",
  "json_field": "label", // payload {"label":4064} is stored as 4064
}
```

A plain payload is still accepted for that parameter, so the device can switch
formats without a mapping change. A JSON payload without the key, or with an
array, object or `null` under it, is logged as a parse error and skipped. The
value then goes through the usual `type` parsing, so `{"label":4064.5}` is still
not an `integer`. Without `json_field` the whole payload is the value, so a JSON
object is skipped. edge-client ignores the field.

### Modbus bindings

`modbus.kind` maps directly to a Modbus function code:

| `kind`                     | FC   | Use                                                   |
| -------------------------- | ---- | ----------------------------------------------------- |
| `read_coils`               | FC1  | Bulk read boolean bits from address 0 (`monitoring`)  |
| `read_discrete_inputs`     | FC2  | Targeted single-bit read (`monitoring`)               |
| `read_holding_registers`   | FC3  | Bulk read float/integer from address 0 (`monitoring`) |
| `read_input_registers`     | FC4  | Targeted read at a sparse address (`monitoring`)      |
| `write_single_coil`        | FC5  | Write 1 boolean bit (`control`)                       |
| `write_single_register`    | FC6  | Write 1 register with an on/off value (`control`)     |
| `write_multiple_registers` | FC16 | Write 2 registers (float32/int32 setpoint) (`set`)    |

Examples:

```jsonc
// FC3 monitoring float, big/little byte order
{ "kind": "read_holding_registers", "address": 10, "byte_order": "big_little" }

// FC3 monitoring 32-bit integer (DINT on the PLC, e.g. a run time counter)
{ "kind": "read_holding_registers", "address": 36, "byte_order": "big_little", "format": "u32" }

// FC4 with a scale multiplier (e.g. raw 250 becomes 25.0)
{ "kind": "read_input_registers", "address": 1000, "scale": 0.1 }

// FC5 control coil
{ "kind": "write_single_coil", "address": 4 }

// FC6 control register: value 1 on true, 3 on false
{ "kind": "write_single_register", "address": 6, "on_value": 1, "off_value": 3 }

// FC16 setpoint (2 registers)
{ "kind": "write_multiple_registers", "address": 26, "byte_order": "big_big" }
```

- `read_holding_registers` and `read_input_registers` decode a 32-bit value from
  2 registers. With `scale`, `read_input_registers` instead reads 1 register and
  multiplies.
- `read_holding_registers` takes an optional `format`: `"f32"` (default) or
  `"u32"`, for what the 2 registers hold on the PLC. `type` only sets the
  published payload format. A DINT read as `f32` decodes to a denormal (e.g.
  2714 becomes 3.8e-42) and publishes `0` for `type: integer`, so set
  `"format": "u32"` for integer registers. Check the raw registers first, see
  [Checking raw registers](#checking-raw-registers-mbpoll).
- Decode is not taken from `type` because two PLCs can store the same
  `type: integer` parameter differently (float on one, DINT on another).
  Changing `type` to fix the decode also changes the payload that consumers
  receive, e.g. `type: float` publishes `"915.00"` instead of `"915"`.
- `format` applies to `read_holding_registers` only. For
  `read_input_registers` the 2-register decode follows `type` and `scale`, and a
  `format` field is rejected when the mapping loads.
- `off_value` defaults to `0` when omitted.

### Byte order

32-bit values span two 16-bit registers; vendors differ on packing order:

| `byte_order`    | Byte | Word | Typical vendor                   |
| --------------- | ---- | ---- | -------------------------------- |
| `big_big`       | BE   | BE   | Schneider, ABB ("network order") |
| `little_big`    | LE   | BE   | Siemens S7                       |
| `big_little`    | BE   | LE   | Schneider Quantum, some Modicon  |
| `little_little` | LE   | LE   | some Mitsubishi / generic        |

Defaults to `big_big` when omitted. If a value decodes as garbage, try swapping
byte and/or word order.

### Weigher parser & commands

A `weigher` device reads ASCII lines from serial and parses them with a regex
using named capture groups. Each group name must match a `monitoring` `key`.

```jsonc
"parser": {
  "regex": "[A-Za-z-]*(?P<weight>[-+]?[0-9]+\\.[0-9]+)(?P<unit>[A-Za-z]*)",
  "byte_map": [ { "from": 176, "to": 48 } /* 0xB0..0xB9 map to '0'..'9' */ ],
  "raw_topic": "raw",          // optional: also publish all groups as one JSON object
  "stable": { "group": "st", "equals": "ST" }, // optional: publish only settled readings
  "read_timeout_ms": 5000       // optional: reopen the port if silent this long
}
```

- `byte_map` remaps raw bytes before ASCII decode, for brands that encode digits
  as non-standard bytes (e.g. GSC uses `0xB0`–`0xB9` for `'0'`–`'9'`). Leave it
  empty for standard-ASCII brands (e.g. Fujitsu).
- `raw_topic`, if set, publishes `{"weight": 12.50, "unit": "kg"}` to
  `{base}/{location}/{name}/{raw_topic}` alongside the per-key topics.
- `stable` gates publishing on the scale's stable/motion flag: add a capture
  group for the status token (e.g. `(?P<st>ST|US)`) and set `group`/`equals`.
  Only lines whose token equals `equals` are published, so in-motion readings are
  dropped. Omit to publish every parsed line.
- `read_timeout_ms` is an idle watchdog: if the port stays open but sends nothing
  for this long, the connection is reopened (catches a silent-but-open port).
  Omit for poll/on-demand scales that are idle between reads; set it to a few
  times the output interval for continuous scales.

Optional `commands[]` let an operator drive the scale over serial from MQTT.
Publishing to `{base}/{location}/{name}/cmd/{key}` writes the command's
`serial_cmd` bytes to the port (escapes: `\r \n \t \\ \xNN`):

```jsonc
"commands": [
  { "key": "tare",  "serial_cmd": "T\\r\\n" },
  { "key": "zero",  "serial_cmd": "Z\\r\\n" },
  { "key": "print", "serial_cmd": "P\\r\\n" }
]
```

### Scale notes

Settings used for the scales in the weighing room. All of them are `weigher`
devices with a `serial_ascii` connection and no Modbus. The `connection` blocks
differ per brand, so do not copy one to another scale without checking.

#### GSC

- Serial: 9600 baud, 7 data bits, no parity, 1 stop bit.
- Digits are sent as bytes `0xB0` to `0xB9` instead of ASCII `'0'` to `'9'`, so
  `byte_map` maps bytes 176 to 185 onto 48 to 57.
- The regex has an optional `st` group for the `ST`/`US` status token. It is
  published in the `raw` JSON, but no `stable` rule is set, so in-motion lines
  are published too.
- Commands end with CR LF: `T` tares, `Z` zeroes, `P` prints.

```jsonc
"connection": { "type": "serial_ascii", "path": "COM3",
  "baud": 9600, "parity": "none", "stop_bits": 1, "data_bits": 7 },
"parser": {
  "regex": "(?:(?P<st>ST|US)\\D*?)?(?P<weight>[-+]?[0-9]+\\.[0-9]+)(?P<unit>[A-Za-z]*)",
  "byte_map": [
    { "from": 176, "to": 48 }, { "from": 177, "to": 49 },
    { "from": 178, "to": 50 }, { "from": 179, "to": 51 },
    { "from": 180, "to": 52 }, { "from": 181, "to": 53 },
    { "from": 182, "to": 54 }, { "from": 183, "to": 55 },
    { "from": 184, "to": 56 }, { "from": 185, "to": 57 }
  ],
  "raw_topic": "raw"
},
"commands": [
  { "key": "tare",  "serial_cmd": "T\\r\\n" },
  { "key": "zero",  "serial_cmd": "Z\\r\\n" },
  { "key": "print", "serial_cmd": "P\\r\\n" }
]
```

#### Fujitsu (analytical balance)

- Serial: 9600 baud, 8 data bits, no parity, 1 stop bit.
- Output is standard ASCII, so `byte_map` stays empty.
- Each reading is a multi-line record with one field per line: `TTYPE`, `ID`,
  `DATE`, `TIME`, `TEMP`, `BAT`, `MODE`, `REF`, `STATUS`, `STEP`, `TARE`,
  `ZERO`, `WT`. The weight line looks like `WT:0.00g`, or `WT:-0.12g` after a
  tare. The unit is grams.
- The parser works per line, so the regex is anchored on `WT:`. Without it,
  lines such as `TEMP:25.9C`, `BAT:7.1V` or `REF:2000.00g` are captured as weight
  too. `[-+]?` is needed, otherwise negative readings do not match and are
  dropped without a warning.
- The `stable` rule cannot be used: `STATUS:STEADY` is on a different line from
  `WT:`, so the status group never matches the weight line and every line would
  be rejected. All readings are published.
- Commands end with CR LF: `T` tares, `Z` zeroes, `P` prints.

```jsonc
"connection": { "type": "serial_ascii", "path": "/dev/ttyUSB0",
  "baud": 9600, "parity": "none", "stop_bits": 1, "data_bits": 8 },
"parser": {
  "regex": "WT:\\s*(?P<weight>[-+]?[0-9.]+)\\s*(?P<unit>\\D+)",
  "byte_map": [],
  "raw_topic": "raw"
},
"commands": [
  { "key": "tare",  "serial_cmd": "T\\r\\n" },
  { "key": "zero",  "serial_cmd": "Z\\r\\n" },
  { "key": "print", "serial_cmd": "P\\r\\n" }
]
```

#### Radwag WLC/C2 (60 kg)

- Serial: 9600 baud, 8 data bits, no parity, 1 stop bit (Radwag RS232 default).
- Output is standard ASCII, so `byte_map` stays empty.
- The regex was checked against the scale. It is not anchored and takes the
  first number (integer or decimal) followed by a unit anywhere in the line.
- There is no `stable` rule, so in-motion lines (marked `?`, `^` or `v` by the
  scale) are published together with stable ones.
- Commands end with CR LF: `T` tares, `Z` zeroes, and `print` sends `S` (Radwag's
  "send stable result" command).

```jsonc
"connection": { "type": "serial_ascii", "path": "COM4",
  "baud": 9600, "parity": "none", "stop_bits": 1, "data_bits": 8 },
"parser": {
  "regex": "(?P<weight>[-+]?\\d+(?:\\.\\d+)?)\\s*(?P<unit>[A-Za-z]+)",
  "byte_map": [],
  "raw_topic": "raw"
},
"commands": [
  { "key": "tare",  "serial_cmd": "T\\r\\n" },
  { "key": "zero",  "serial_cmd": "Z\\r\\n" },
  { "key": "print", "serial_cmd": "S\\r\\n" }
]
```

#### Gewinn XK3118T1

- Read from the indicator's DB9 RS232 port, which is separate from the load
  cell port.
- Serial: 2400 baud, 8 data bits, no parity, 1 stop bit. The baud rate was
  confirmed with a Web Serial test tool.
- The indicator runs in communication mode `Co 3`: a continuous stream of net
  weight and unit, about 7.8 frames per second, resolution 0.02 kg, each frame
  ending with CR LF. A frame looks like `=0000.14(kg)`, a negative one like
  `=-000.06(kg)`. The regex skips the `(` between the number and the unit.
- `Co 3` frames have no stable flag, so the `stable` rule cannot be used.
  Stable detection (window plus tolerance) is not implemented.
- Commands: the XK3118T1 manual lists tare as `STX E ETX` and zero as
  `STX D ETX`, for mode `Co 5` (command-response). Tested in `Co 3`, the
  indicator does not reply and the stream does not change. `Co 5` has not been
  tested.
- The manual has no serial print command. Print is tied to the physical
  accumulate key and only outputs in mode `Co 6` when TOTAL is pressed. The
  `print` command is kept with an empty `serial_cmd` until this is confirmed on
  the device.

```jsonc
"connection": { "type": "serial_ascii", "path": "COM4",
  "baud": 2400, "parity": "none", "stop_bits": 1, "data_bits": 8 },
"parser": {
  "regex": "(?P<weight>[-+]?\\d+\\.\\d+)\\D*?(?P<unit>[A-Za-z]+)",
  "byte_map": [],
  "raw_topic": "raw"
},
"commands": [
  { "key": "tare",  "serial_cmd": "\\x02E\\x03" }, // no effect in Co 3
  { "key": "zero",  "serial_cmd": "\\x02D\\x03" }, // no effect in Co 3
  { "key": "print", "serial_cmd": "" }             // not validated
]
```

### Camera (EtherNet/IP)

A `camera` device reads the camera's input assembly with an unconnected
Get_Attribute_Single (class `0x04`, the `instance` below, attribute 3), the same
request as pycomm3's `generic_message` with `connected=False,
unconnected_send=False, route_path=False`. It does not open an I/O connection
(Forward Open). It writes to the camera only for
[commands from MQTT](#camera-commands). Tested with a Keyence VS-L160CX;
the header layout is from the VS series EDS file. Set the camera to little
endian. See [`example-mapping-camera.json`](example-mapping-camera.json).

```jsonc
{
  "device_type": "camera",
  "device_id": "cam1",
  "location": "area2",
  "name": "vision_1",
  "connection": { "type": "ethernet_ip", "host": "192.168.10.50" },
  "camera": {
    "instance": 100,           // input assembly (camera to edge)
    "poll_interval_ms": 100,   // optional, default 100
    "topic": "result",         // optional, JSON payload to {base}/{location}/{name}/result
    "fields": [                // optional, extra values in the JSON payload
      { "key": "tool0_output",     "offset": 56, "type": "i32" },
      { "key": "capture_judgment", "offset": 60, "type": "i32" }
    ]
  },
  "monitoring": [              // optional, one plain value per topic
    { "key": "total_count", "label": "Total Count", "topic": "total/count",
      "type": "integer", "camera": { "offset": 24, "format": "u32" } },
    { "key": "fail", "label": "Fail", "topic": "judge/fail",
      "type": "boolean", "camera": { "offset": 2, "bit": 1 } }
  ]
}
```

A camera publishes in one or both of two ways:

- `monitoring[]` entries, like a PLC: each value goes to its own topic as a plain
  string formatted like Modbus telemetry (`"8"`, `"true"`), so iot-middleware can
  store every value with a matching monitoring entry. Each entry needs a `camera`
  binding: `offset` plus either `format` (`i32` or `u32`, 4 bytes little endian,
  with `"type": "integer"`) or `bit` (0 to 7). A `bit` with `"type": "boolean"`
  publishes `true`/`false`; with `"type": "integer"` it publishes `1`/`0`. Use
  `integer` for bits that iot-middleware should store, because it stores only
  numeric monitoring values.
- `camera.topic`: one JSON object with the whole header and `camera.fields`.

At least one of them must be set. Every poll reads the whole assembly, and all
messages are published only when Total Count changes, so there is one set of
messages per inspection. The values are decoded before anything is sent: if one
offset is past the end of the assembly, nothing of that inspection is published.
The first read after the agent starts always publishes. If Total Count went up by more than one between
two polls, a warning logs how many results were missed. If it dropped to 0, which
the camera does when a program is loaded, the reset is logged and nothing is
published until the next inspection. After a lost TCP
connection the agent reconnects and registers a new session; the last Total
Count is kept, so the reconnect does not publish the same result again.

The JSON payload always holds the header of the assembly (the same offsets work
in `monitoring[]` bindings):

- From bytes 0 to 3: `trigger_ready`, `trigger_ack`, `pass`, `fail`, `result_ready`,
  `run`, `error0`, `error1`, `cmd_complete`, `cmd_error`, `cmd_ready`,
  `program_load_complete` (booleans).
- From bytes 8 to 27: `tool_judge`, `error0_code`, `error1_code`, `program`,
  `total_count` (u32).

`fields` adds 4-byte little-endian values (`i32` or `u32`) under their `key`.
In both `fields` and `monitoring[]`, `offset` counts from the start of the assembly, which is the byte address VS
Creator shows for a Byte Data Output (the result data region starts at byte 28).
A key that is already a header key is rejected at startup. If the assembly is too
short for a field (the camera's Input Size can be set from 2 to 1436 bytes,
default 496), nothing is published and a warning is logged.

JSON payload built from the unit-test fixture (header bytes read from a VS-L160CX,
byte 56 = 1). Keys come out sorted:

```json
{"capture_judgment":0,"cmd_complete":false,"cmd_error":false,"cmd_ready":true,
 "error0":true,"error0_code":10233,"error1":true,"error1_code":10130,"fail":true,
 "pass":false,"program":2,"program_load_complete":false,"result_ready":true,
 "run":true,"tool0_output":1,"tool_judge":0,"total_count":8,"trigger_ack":false,
 "trigger_ready":true}
```

**Leave "Result Handshake Enable" off on the camera.** The agent never sends
Result Ack, so with the handshake on the camera would wait for an ack that
never comes.

Use `edge-client camera` to check a new camera before running the agent, see
[Diagnosing a camera](#diagnosing-a-camera-camera).

#### Camera commands

A camera takes commands from MQTT for `control[]` and `set[]` entries with a
`camera_command`. Without such entries it takes none.

```jsonc
"control": [
  { "key": "control_trigger", "label": "Trigger", "topic": "control/trigger",
    "type": "boolean", "camera_command": "trigger" },  // 1 = run one inspection
  { "key": "control_run", "label": "Run Mode", "topic": "control/run",
    "type": "boolean", "camera_command": "run" }       // 1 = Run Mode, 0 = Setup Mode
],
"set": [
  { "key": "set_program", "label": "Program Number", "topic": "set/program",
    "type": "integer", "camera_command": "program" }   // program number to load
]
```

All of them go through the [control gate](#control-gate), `set/program` included,
because loading a program also clears Total Count. Retained messages are ignored.
Commands run one at a time; one that waited more than 5 seconds behind others is
not run. A camera with commands needs a location/name that no other device in the
mapping uses.

The outcome of each command is published to `.../command/result`. This example is
from a unit test with a simulated camera:

```json
{"key":"control_trigger","value":"1","status":"done","run":true,"program":2,"total_count":9}
```

- `done`: the camera acknowledged the command, and Total Count changed (`trigger`)
  or the program number matches (`program`). Also when the camera already was in
  the requested mode or program; then nothing is written.
- `not_done`: no acknowledge within 5 seconds, or acknowledged but not carried out.
  In Setup Mode `trigger` and `program` are not written at all.
- `denied`: refused by the control gate.
- `error`: invalid payload, waited too long, or the camera could not be reached,
  read or written.

`detail` gives the reason when there is one. `run`, `program` and `total_count` are
missing when the camera was not read. `monitoring[]` values are still published only
per inspection, so after `run` or `program` the new state is in the result first.

MQTT delivery time varies, so do not use `control/trigger` to time inspections of
moving products. Commands from MQTT have been tested with a simulated camera only;
the same trigger, run and program load bits were confirmed on a VS-L160CX with
`camera --send`. Switching to Setup Mode (`run` = `0`) has not been tried on a camera.

### Bridge rules

**Not implemented yet.** `bridge[]` rules are parsed and their format is fixed,
but no task runs them, so nothing is copied. The plan is to copy a value read
from one device into a setpoint on another every poll cycle, without going
through the control gate.

```jsonc
"bridge": [
  {
    "read_from": { "device": "slave1", "key": "temp_out_chiller" },
    "write_to":  { "device": "plc1",   "key": "set_temp_tank" },
    "transform": "passthrough"
  }
]
```

## MQTT topic layout

All topics are prefixed `{base_topic}/{location}/{name}` (the machine id):

| Topic               | Direction | Payload                                         |
| ------------------- | --------- | ----------------------------------------------- |
| `.../{param.topic}` | publish   | Raw scalar string, one per monitoring param     |
| `.../heartbeat`     | publish   | `{"status":"connected"}` every 1s (retained)    |
| `.../resources`     | publish   | `{"memory_pct","cpu_pct","ip"}` every 1s        |
| `.../plc/status`    | publish   | `{"status":"connected"\|"disconnected"}`        |
| `.../control/{key}` | subscribe | `"1"`/`"0"`/`"true"`/`"false"`, actuator write  |
| `.../set/{key}`     | subscribe | Numeric string, setpoint write                  |
| `.../cmd/{key}`     | subscribe | Any payload, sends the weigher `serial_cmd`     |
| `.../{camera.topic}` | publish  | JSON object, one per camera inspection, see [Camera](#camera-ethernetip) |
| `.../command/result` | publish  | JSON object, outcome of each camera command, see [Camera commands](#camera-commands) |
| `.../state/{topic}` | publish   | Readback of `set`/`control` entries, see [Readback](#readback) |

The broker Last-Will-Testament publishes `{"status":"disconnected"}` (retained)
to the primary machine's heartbeat topic if the agent dies or the network drops.
After a broker reconnect the agent re-subscribes automatically (rumqttc runs a
clean session).

The agent does not check who published to `control/`, `set/` or `cmd/`, and it
has no dedup, ack or audit log. [`iot-middleware`](crates/middleware/README.md)
adds those for `set` and `control`: operators publish to `{base_topic}/cmd/...`
and the middleware forwards to the agent. Use broker ACLs so that only the
middleware can publish to the agent's `control/#` and `set/#` topics.

## Control gate

Writes with `modbus.kind` `write_single_coil` or `write_single_register`
(FC5/FC6, the `control[]` actuators) are authorized by a Valkey/Redis hash
before each write. `write_multiple_registers` writes (FC16, the `set[]`
setpoints) and weigher `cmd/{key}` commands are not checked. All
[camera commands](#camera-commands) are checked, `set[]` included.

A write is granted only if both the global flag and the per-machine flag are
`"1"`:

```sh
redis-cli HSET control global 1
redis-cli HSET control acme/site/area2/machine_c 1
```

The per-machine field name is `{base_topic}/{machine_id}`, the same identifier
as the MQTT topic prefix.

The gate fails closed. **Control is denied** when:

- `CACHE_URL` is empty.
- Valkey is unreachable at startup. The agent does not retry this connection,
  so control stays denied until the agent restarts.
- `HGETALL` fails at runtime (that command is denied).
- `CONTROL_GATE_KEY` is set but empty (`CONTROL_GATE_KEY=`). The empty value is
  used as the hash key instead of the default, and a hash with an empty name
  normally has no flags.
  Remove the line to use the default `control`.

## Checking raw registers (`mbpoll`)

When a value is wrong or always `0`, read the raw registers with
[mbpoll](https://github.com/epsilonrt/mbpoll) (`sudo apt install mbpoll`).
Many PLCs limit the number of Modbus TCP connections, and edge-client already
holds some of them. If mbpoll fails with `Connection reset by peer`, stop the
service first. Telemetry and control for that PLC stop while it is down.

```bash
sudo systemctl stop rust_client
sleep 3
# Mapping addresses are 0-based, hence -0. Read only: a value after the host
# makes mbpoll write it to the register.
mbpoll -m tcp -a 1 -t 4:hex -0 -r 0 -c 60 -1 <PLC_IP> | grep '^\[' > /tmp/a.txt
sleep 5
mbpoll -m tcp -a 1 -t 4:hex -0 -r 0 -c 60 -1 <PLC_IP> | grep '^\[' > /tmp/b.txt
sudo systemctl start rust_client

diff /tmp/a.txt /tmp/b.txt   # registers that changed in 5 s
cat /tmp/b.txt
```

Run it while the machine is running. On an idle machine counters and motor
values are often all `0`, which looks the same in every format.

Reading a register pair (`big_little`, the second register is the high word):

- Float: the high word holds the exponent, e.g. `[0]: 0x999A [1]: 0x41E9` is
  29.20. Keep the default `format`.
- DINT: the high word is `0x0000` for small values, e.g.
  `[36]: 0x0A9A [37]: 0x0000` is 2714 and a run time counter goes up by 1 per
  second. Use `"format": "u32"`.

With `big_big` the first register is the high word. See [Byte order](#byte-order).

## Diagnosing a scale (`scale`)

Before writing a weigher parser, use the built-in subcommand to inspect the raw
serial output (correct baud rate, encoding, line terminator):

```bash
edge-client scale                          # pick a port interactively
edge-client scale --port COM3 --baud 4800  # a specific port/baud
edge-client scale --port COM3 --scan       # try common baud rates (3s each)
edge-client scale --port COM3 --send "T\r\n"  # send tare before reading
edge-client scale --list                   # list serial ports and exit
```

Each line prints `HEX | printable-ASCII`. Readable text means the baud is right;
dots (`.`) where digits should be usually mean a non-ASCII encoding you can fix
with a `byte_map` in the mapping.

## Diagnosing a camera (`camera`)

Reads a camera's input assembly once, using the camera entry from the mapping,
and prints the session handle, a hex dump with decimal offsets, and every topic
and payload the agent would publish for it. It then tries to read output
assembly 101, which shows whether the camera allows explicit access to it
before anything is written with `--send`. Nothing is published to MQTT.

```bash
edge-client camera                          # the only camera in MQTT_MAPPING_PATH (or ./mapping.json)
edge-client camera --mapping mapping.json --device cam1
edge-client camera --host 192.168.10.51     # override connection.host
edge-client camera --scan                   # find EtherNet/IP devices, no mapping needed
edge-client camera --scan --host 192.168.10.255  # scan one subnet, or one device by its IP
edge-client camera --watch                  # print each header change until Ctrl+C
edge-client camera --send trigger           # pulse a command bit (asks for confirmation)
edge-client camera --send program-load --program 3
```

Use the hex dump to find the offset of a Byte Data Output before adding it to
`fields` or `monitoring[]`.

`--scan` sends ListIdentity over UDP 44818 and lists every device that answers
within 2 seconds (IP, vendor, device type, product code, revision, serial,
name). A VS camera reports vendor 367 and product code 5012. The default target
255.255.255.255 only reaches the subnet of one network card; on a PC with
several, give the subnet broadcast address with `--host`.

`--watch` reads the input assembly every `poll_interval_ms` and prints the full
header once, then one line per change (`trigger_ack=true (was false)`), with the
time since start.

`--send` writes output assembly 101 with Set_Attribute_Single. It reads the
current contents first and changes only command bits, waits for the
acknowledge in the input assembly, then clears the bit again (also when no
acknowledge comes within 5 seconds):

| Command        | Output bit        | Waits for                    |
| -------------- | ----------------- | ---------------------------- |
| `trigger`      | byte 0 bit 0      | `trigger_ack=true`           |
| `reset`        | byte 1 bit 2      | nothing, held 200 ms         |
| `error0-clear` | byte 2 bit 6      | `error0=false`               |
| `error1-clear` | byte 2 bit 7      | `error1=false`               |
| `go-run`       | byte 2 bit 4      | `run=true`                   |
| `go-setting`   | byte 2 bit 5      | `run=false`                  |
| `program-load` | byte 3 bit 4      | `program_load_complete=true` |

`program-load` also writes `--program` to bytes 8..11. If the output assembly
cannot be read, the frames start from zeros of the input assembly size. If the
camera refuses the write, the CIP status is printed and nothing changes.

An acknowledge does not mean the command was carried out. In Setup Mode
(`run=false`) a VS-L160CX acknowledges `trigger` and `program-load` but does not
count an inspection or change the program. `--send` warns about this, and after
the pulse it waits up to 2 seconds for `total_count` to change or `program` to
match, and prints `NOT done` if it does not. Send `go-run` first.

If a command is cut off (agent stopped, connection lost), its bit can stay set in
the camera. The next command that is written, from `--send` or MQTT, clears all
leftover command bits in the table first. For that reason no other device (a PLC,
for example) may write these bits, and `--send` should not run at the same time as
a command from MQTT. This has been tested with a simulated camera only.

Bit positions are from the VS series EDS. On a VS-L160CX, `trigger`, `go-run` and
`program-load` were confirmed to work; `reset` was accepted without a visible
header change; `error0-clear`, `error1-clear` and `go-setting` have not been
tried. `--send` acts on the running camera (a trigger runs an inspection,
`program-load` also clears Total Count), so it asks for confirmation unless
`--yes` is given.

## Cross-compilation

`build.sh` builds the binaries for a target inside a container and drops them
into `bin/`. With no crate argument it builds both `edge-client` and
`iot-middleware`; pass a crate name to build only that one:

```bash
bash build.sh armv7-musl        # Raspberry Pi OS 32-bit, static (recommended)
bash build.sh armv7-glibc       # Raspberry Pi OS 32-bit, dynamic glibc
bash build.sh aarch64           # Raspberry Pi OS 64-bit / ARM64
bash build.sh x86_64            # Linux x86_64, dynamic glibc
bash build.sh x86_64-musl       # Linux x86_64, static
bash build.sh win-x86_64-gnu    # Windows x86_64 (mingw-w64)
bash build.sh win-x86_64-msvc   # Windows x86_64 (MSVC ABI via cargo-xwin)
```

```bash
bash build.sh armv7-musl edge-client
bash build.sh x86_64-musl iot-middleware
```

Run `bash build.sh` with no arguments to list all targets. `make build` builds
`edge-client` for aarch64, armv7-musl, x86_64-musl and win-x86_64-msvc, and
`iot-middleware` for x86_64-musl.

## License

Licensed under the [MIT License](LICENSE).
