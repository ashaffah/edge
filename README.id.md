# edge

Edge agent Rust untuk gateway IoT industri. Agent ini melakukan polling Modbus
(TCP / RTU) dari PLC, membaca timbangan serial-ASCII, dan polling kamera vision
Keyence VS lewat EtherNet/IP, lalu mem-publish ke MQTT: satu topic per nilai, dan
satu objek JSON per inspeksi kamera. Semua konfigurasi mesin (ID, koneksi,
register, interval polling) berada di satu file JSON mapping, jadi mesin baru
tidak perlu build ulang.

Agent ini berjalan di board Linux ARM/x86 kecil (Raspberry Pi dan sejenisnya)
sebagai service systemd yang hidup terus-menerus.

Repo ini juga berisi [`iot-middleware`](crates/middleware/README.md), service di
sisi server yang menyimpan data dari agent ke ScyllaDB serta memvalidasi,
men-dedup dan mengirim ack untuk command operator sebelum sampai ke agent.
Agent tetap bisa jalan tanpa middleware.

> 🇬🇧 English: [README.md](README.md)

## Daftar Isi

- [Struktur](#struktur)
- [Mulai cepat](#mulai-cepat)
- [Konfigurasi (`.env`)](#konfigurasi-env)
- [File mapping](#file-mapping)
  - [Folder mapping](#folder-mapping)
  - [Jenis device & koneksi](#jenis-device--koneksi)
  - [Parameter & kategori](#parameter--kategori)
  - [Readback](#readback)
  - [Payload JSON (`json_field`)](#payload-json-json_field)
  - [Binding Modbus](#binding-modbus)
  - [Byte order](#byte-order)
  - [Parser weigher & command](#parser-weigher--command)
  - [Catatan timbangan](#catatan-timbangan)
  - [Kamera (EtherNet/IP)](#kamera-ethernetip)
  - [Aturan bridge](#aturan-bridge)
- [Tata letak topic MQTT](#tata-letak-topic-mqtt)
- [Control gate](#control-gate)
- [Cek register mentah (`mbpoll`)](#cek-register-mentah-mbpoll)
- [Diagnosa timbangan (`scale`)](#diagnosa-timbangan-scale)
- [Diagnosa kamera (`camera`)](#diagnosa-kamera-camera)
- [Cross-compilation](#cross-compilation)
- [Lisensi](#lisensi)

## Struktur

Cargo workspace dengan tiga crate:

- [`crates/edge-client/`](crates/edge-client/): agent-nya. Polling Modbus dan
  baca weigher, publish MQTT, control gate, heartbeat dan laporan resource.
  [`src/scale.rs`](crates/edge-client/src/scale.rs) adalah subcommand
  `edge-client scale`, untuk menampilkan output serial timbangan mentah.
  [`src/camera.rs`](crates/edge-client/src/camera.rs) melakukan polling kamera
  lewat klien EtherNet/IP di [`src/eip.rs`](crates/edge-client/src/eip.rs).
- [`crates/shared/`](crates/shared/) (`edge-shared`): domain type mapping dan
  Modbus (skema JSON mapping, semantik register), dipakai kedua binary.
- [`crates/middleware/`](crates/middleware/) (`iot-middleware`): bridge ke
  ScyllaDB di sisi server. Lihat [README](crates/middleware/README.md)-nya
  (bahasa Inggris).

Satu instance `edge-client` menjalankan satu mesin. Mesin itu bisa punya PLC
utama plus beberapa slave Modbus, weigher dan kamera di board yang sama. Agent tidak
menyimpan apa pun secara lokal: semuanya di-publish ke MQTT dan dikonsumsi di
tempat lain.

Secara internal, agent men-spawn task konkuren via `tokio::select!`: driver event
loop MQTT, publisher heartbeat/resource/telemetry/PLC-status/weigher/kamera, dan
control subscriber. Akses Modbus RTU diserialisasi lewat satu task actor per-port sehingga
satu port serial fisik dibuka tepat sekali.

## Mulai cepat

```bash
# 1. Build
cargo build --release -p edge-client

# 2. Konfigurasi
cp deploy/edge-client/.env.example-edge-client .env       # kredensial broker
cp example-mapping.json ./mapping.json                     # device & register
# edit .env (host/user/pass MQTT) dan mapping.json (IP PLC, path serial, register)

# 3. Jalankan
MQTT_MAPPING_PATH=./mapping.json ./target/release/edge-client
```

Contoh siap pakai ada di root repo: `example-mapping.json`,
`example-mapping-plc-only.json`, `example-mapping-weigher-only.json`,
`example-mapping-plc-slave-weigher.json`.

## Konfigurasi (`.env`)

Konfigurasi mesin ada di JSON mapping. File `.env` hanya berisi kredensial koneksi
eksternal dan beberapa pengaturan runtime.

| Variable              | Default          | Deskripsi                                                            |
| --------------------- | ---------------- | -------------------------------------------------------------------- |
| `MQTT_HOST`           | _(wajib)_        | Host broker (atau full host untuk ws/wss)                            |
| `MQTT_PORT`           | _(wajib)_        | Port broker (mis. 1883, 8883, 443)                                   |
| `MQTT_USERNAME`       | _(wajib)_        | Username broker                                                      |
| `MQTT_PASSWORD`       | _(wajib)_        | Password broker                                                      |
| `MQTT_CLIENT_ID`      | _(wajib)_        | Client id unik                                                       |
| `MQTT_PROTOCOL`       | `mqtt`           | `mqtt` (TCP), `mqtts` (TLS), `ws`, `wss`                             |
| `MQTT_WEBSOCKET_PATH` | `/mqtt`          | Path WebSocket (khusus ws/wss)                                       |
| `MQTT_KEEPALIVE`      | `60`             | Keepalive detik; LWT fire setelah timeout ini saat berhenti mendadak |
| `MQTT_PUBLISH_QOS`    | `1`              | QoS publish: `0`, `1`, atau `2`                                      |
| `MQTT_MAPPING_PATH`   | `./mapping.json` | Path ke file JSON mapping atau folder mapping                        |
| `CACHE_URL`           | _(kosong)_       | URL Valkey/Redis untuk control gate; kosong = semua control di-deny  |
| `CONTROL_GATE_KEY`    | `control`        | Hash key Valkey untuk control gate                                   |
| `RUST_LOG`            | `info`           | Filter tracing (mis. `info`, `edge_client=debug`)                    |

## File mapping

Satu dokumen JSON mendeskripsikan setiap device di mesin. Agent menurunkan tiap
topic MQTT sebagai `{base_topic}/{location}/{name}/{topic}`.

```jsonc
{
  "base_topic": "acme/site",
  "poll_interval_ms": 1000,
  "devices": [
    /* ... */
  ],
  "bridge": [
    /* ... */
  ], // opsional
}
```

Machine id adalah `{location}/{name}` dari device `master` pertama. Kalau tidak
ada, dipakai `slave` pertama, lalu `weigher` pertama.

### Folder mapping

`MQTT_MAPPING_PATH` juga boleh menunjuk ke folder, sehingga tiap device ada di
filenya sendiri:

```
mapping/
├── _base.json   base_topic, poll_interval_ms, bridge, daftar file device
├── plc1.json    satu entry device (isi sama dengan satu elemen "devices")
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

`devices` di `_base.json` berisi nama file, dan urutannya berarti sama dengan
urutan array `devices` di format satu file: `master` pertama menentukan machine
id dan PLC primer. File di folder yang tidak disebut diabaikan. Agent gagal start
kalau ada dua device dengan `device_id` yang sama.

### Jenis device & koneksi

Tiap entry di `devices[]` punya `device_type`, `device_id` yang stabil (dipakai
untuk routing dan referensi bridge), `location`, `name`, dan `connection`.

- `master`: PLC utama. Menentukan machine id dan transport Modbus utama.
- `slave`: device Modbus tambahan (chiller RS-485, panel sensor, PLC kedua).
- `weigher`: timbangan serial-ASCII, tanpa Modbus.
- `camera`: kamera vision Keyence VS series lewat EtherNet/IP, tanpa Modbus.
  Lihat [Kamera (EtherNet/IP)](#kamera-ethernetip).

Jenis koneksi (`connection.type`):

```jsonc
// Modbus TCP
{ "type": "tcp", "host": "192.168.10.10", "port": 502, "unit_id": 1 }

// Modbus RTU lewat port serial (USB-RS485, dll.)
{ "type": "rtu_serial", "unit_id": 8, "path": "/dev/ttyUSB0",
  "baud": 19200, "parity": "none", "stop_bits": 1, "data_bits": 8 }

// Serial ASCII (timbangan weigher)
{ "type": "serial_ascii", "path": "COM9",
  "baud": 9600, "parity": "none", "stop_bits": 1, "data_bits": 7 }

// EtherNet/IP explicit messaging (kamera), port default 44818
{ "type": "ethernet_ip", "host": "192.168.10.50" }
```

Beberapa slave di bus RS-485 yang sama (`path` sama) berbagi satu task actor dan
dibedakan lewat `unit_id`, jadi port hanya dibuka sekali. Koneksi `tcp` memakai
Modbus TCP, jadi converter Ethernet ke RS-485 harus berjalan sebagai gateway
Modbus TCP. Raw RTU lewat TCP (mode transparent converter) sudah ada sebagai
transport di kode, tapi belum bisa dipilih dari mapping.

### Parameter & kategori

Tiap device mendeklarasikan parameter di tiga array:

- `monitoring[]`: dibaca dan di-publish sebagai telemetry.
- `set[]`: setpoint writable (float/integer), ditulis saat publish MQTT.
- `control[]`: on/off aktuator (register atau coil), ditulis saat publish MQTT.

Array hanya menentukan segment topic (`set/` atau `control/`). Apakah write
dicek [control gate](#control-gate) ditentukan oleh `modbus.kind`, dan agent
tidak mengecek keduanya cocok. Taruh `write_multiple_registers` di `set[]` dan
`write_single_coil` / `write_single_register` di `control[]`.

Satu parameter berbentuk:

```jsonc
{
  "key": "temp_tank", // key unik (juga nama capture group regex weigher)
  "label": "Tank Temperature", // label manusiawi
  "topic": "temp/tank", // suffix topic
  "type": "float", // float | integer | boolean | string
  "unit": "C", // opsional
  "modbus": {
    /* binding, lihat bawah; kosongkan untuk param weigher */
  },
}
```

Parameter tanpa binding `modbus` tidak di-poll lewat Modbus (dipakai untuk nilai
capture-group weigher).

### Readback

Tambahkan `"readback": true` di entry `set[]` atau `control[]` supaya agent
membaca ulang alamat tulisnya tiap poll cycle dan mem-publish nilainya ke
`{base_topic}/{location}/{name}/state/{topic}` (mis. `.../state/control/lamp`).
Consumer bisa memakainya sebagai state PLC, misalnya untuk skip command yang
nilainya sudah sama. Perubahan dari HMI/panel ikut terbaca, selama HMI menulis
ke alamat yang sama.

- `write_single_coil`: dibaca dengan FC1, di-publish `"true"` / `"false"`.
- `write_single_register`: dibaca dengan FC3. `on_value` jadi `"true"`,
  `off_value` jadi `"false"`, nilai lain tidak di-publish. Dua entry yang berbagi
  satu register (mis. lift up = 4, lift down = 8, off = 0) hanya melaporkan
  nilainya sendiri, jadi saat register = 4 state "down" tidak di-publish.
- `write_multiple_registers`: dibaca dengan FC3 memakai `byte_order` yang sama
  dengan write, di-publish sebagai angka.

Pembacaan dikelompokkan per alamat jadi request di bawah batas Modbus (125
register / 2000 coil), terpisah dari bulk read telemetry. Device yang readback-nya
gagal di-skip 30 detik. Aktifkan `readback` hanya kalau PLC menyimpan nilai yang
ditulis di alamat itu.

### Payload JSON (`json_field`)

iot-middleware mengharapkan payload berupa nilai polos (`4064`). Sebagian device
yang publish langsung ke broker, misalnya HMI Haiwell, membungkusnya dalam objek
JSON (`{"label":4064}`). Tambahkan `"json_field"` untuk membaca nilai di key
tersebut:

```jsonc
{
  "key": "counter_label",
  "label": "Counter Label",
  "topic": "label",
  "type": "integer",
  "unit": "pcs",
  "json_field": "label", // payload {"label":4064} disimpan sebagai 4064
}
```

Payload polos tetap diterima untuk parameter itu, jadi device bisa ganti format
tanpa mengubah mapping. Payload JSON tanpa key tersebut, atau berisi array, objek
atau `null` di key itu, dicatat sebagai error parse lalu dilewati. Nilainya tetap
melewati parse `type` biasa, jadi `{"label":4064.5}` tetap bukan `integer`. Tanpa
`json_field`, seluruh payload dianggap nilai, jadi objek JSON dilewati.
edge-client mengabaikan field ini.

### Binding Modbus

`modbus.kind` memetakan langsung ke Modbus function code:

| `kind`                     | FC   | Kegunaan                                              |
| -------------------------- | ---- | ----------------------------------------------------- |
| `read_coils`               | FC1  | Bulk read bit boolean dari address 0 (`monitoring`)   |
| `read_discrete_inputs`     | FC2  | Read single-bit terarah (`monitoring`)                |
| `read_holding_registers`   | FC3  | Bulk read float/integer dari address 0 (`monitoring`) |
| `read_input_registers`     | FC4  | Read terarah di address sparse (`monitoring`)         |
| `write_single_coil`        | FC5  | Tulis 1 bit boolean (`control`)                       |
| `write_single_register`    | FC6  | Tulis 1 register dengan nilai on/off (`control`)      |
| `write_multiple_registers` | FC16 | Tulis 2 register (setpoint float32/int32) (`set`)     |

Contoh:

```jsonc
// FC3 monitoring float, byte order big/little
{ "kind": "read_holding_registers", "address": 10, "byte_order": "big_little" }

// FC3 monitoring integer 32-bit (DINT di PLC, mis. counter run time)
{ "kind": "read_holding_registers", "address": 36, "byte_order": "big_little", "format": "u32" }

// FC4 dengan multiplier scale (mis. raw 250 jadi 25.0)
{ "kind": "read_input_registers", "address": 1000, "scale": 0.1 }

// FC5 control coil
{ "kind": "write_single_coil", "address": 4 }

// FC6 control register: nilai 1 saat true, 3 saat false
{ "kind": "write_single_register", "address": 6, "on_value": 1, "off_value": 3 }

// FC16 setpoint (2 register)
{ "kind": "write_multiple_registers", "address": 26, "byte_order": "big_big" }
```

- `read_holding_registers` dan `read_input_registers` men-decode nilai 32-bit dari
  2 register. Dengan `scale`, `read_input_registers` malah membaca 1 register lalu
  mengalikan.
- `read_holding_registers` punya field opsional `format`: `"f32"` (default) atau
  `"u32"`, sesuai isi 2 register di PLC. `type` hanya menentukan format payload
  yang di-publish. DINT yang dibaca sebagai `f32` jadi angka denormal (mis. 2714
  jadi 3.8e-42) dan terkirim `0` untuk `type: integer`, jadi pakai
  `"format": "u32"` untuk register integer. Cek register mentahnya dulu, lihat
  [Cek register mentah](#cek-register-mentah-mbpoll).
- Decode tidak diambil dari `type` karena dua PLC bisa menyimpan parameter
  `type: integer` yang sama dengan cara berbeda (float di satu PLC, DINT di PLC
  lain). Mengganti `type` untuk memperbaiki decode ikut mengubah payload yang
  diterima consumer, mis. `type: float` publish `"915.00"`, bukan `"915"`.
- `format` hanya untuk `read_holding_registers`. Di `read_input_registers`
  decode 2 register mengikuti `type` dan `scale`, dan field `format` ditolak saat
  mapping di-load.
- `off_value` default `0` kalau tidak diisi.

### Byte order

Nilai 32-bit menempati dua register 16-bit; vendor berbeda dalam urutan packing:

| `byte_order`    | Byte | Word | Vendor umum                         |
| --------------- | ---- | ---- | ----------------------------------- |
| `big_big`       | BE   | BE   | Schneider, ABB ("network order")    |
| `little_big`    | LE   | BE   | Siemens S7                          |
| `big_little`    | BE   | LE   | Schneider Quantum, sebagian Modicon |
| `little_little` | LE   | LE   | sebagian Mitsubishi / generik       |

Default `big_big` kalau tidak diisi. Kalau nilai ter-decode jadi sampah, coba
tukar urutan byte dan/atau word.

### Parser weigher & command

Device `weigher` membaca baris ASCII dari serial dan mem-parse-nya dengan regex
memakai named capture group. Tiap nama group harus cocok dengan `key`
`monitoring`.

```jsonc
"parser": {
  "regex": "[A-Za-z-]*(?P<weight>[-+]?[0-9]+\\.[0-9]+)(?P<unit>[A-Za-z]*)",
  "byte_map": [ { "from": 176, "to": 48 } /* 0xB0..0xB9 jadi '0'..'9' */ ],
  "raw_topic": "raw",          // opsional: publish juga semua group sebagai 1 objek JSON
  "stable": { "group": "st", "equals": "ST" }, // opsional: publish hanya pembacaan stabil
  "read_timeout_ms": 5000       // opsional: reopen port jika sunyi selama ini
}
```

- `byte_map` memetakan ulang byte mentah sebelum decode ASCII, untuk brand yang
  meng-encode digit sebagai byte non-standard (mis. GSC memakai `0xB0`–`0xB9`
  untuk `'0'`–`'9'`). Kosongkan untuk brand ASCII standar (mis. Fujitsu).
- `raw_topic`, jika diisi, mem-publish `{"weight": 12.50, "unit": "kg"}` ke
  `{base}/{location}/{name}/{raw_topic}` di samping topic per-key.
- `stable` menggerbangi publish berdasarkan flag stabil/motion timbangan: tambah
  capture group untuk token status (mis. `(?P<st>ST|US)`) lalu set `group`/`equals`.
  Hanya baris yang token-nya sama dengan `equals` yang di-publish, sehingga
  pembacaan saat bergerak dibuang. Hilangkan untuk mem-publish setiap baris.
- `read_timeout_ms` adalah watchdog idle: jika port tetap terbuka tapi tidak
  mengirim apa pun selama ini, koneksi di-reopen (menangkap port yang terbuka
  tapi sunyi). Hilangkan untuk timbangan poll/on-demand yang idle antar
  pembacaan; set beberapa kali interval output untuk timbangan kontinu.

`commands[]` opsional memungkinkan operator mengendalikan timbangan lewat serial
dari MQTT. Publish ke `{base}/{location}/{name}/cmd/{key}` menulis byte
`serial_cmd` command tersebut ke port (escape: `\r \n \t \\ \xNN`):

```jsonc
"commands": [
  { "key": "tare",  "serial_cmd": "T\\r\\n" },
  { "key": "zero",  "serial_cmd": "Z\\r\\n" },
  { "key": "print", "serial_cmd": "P\\r\\n" }
]
```

### Catatan timbangan

Pengaturan untuk timbangan di ruang timbang. Semuanya device `weigher` dengan
koneksi `serial_ascii`, tanpa Modbus. Blok `connection` berbeda per brand, jadi
jangan disalin ke timbangan lain tanpa dicek dulu.

#### GSC

- Serial: 9600 baud, 7 data bits, no parity, 1 stop bit.
- Digit dikirim sebagai byte `0xB0` sampai `0xB9`, bukan ASCII `'0'` sampai
  `'9'`, jadi `byte_map` memetakan byte 176 sampai 185 ke 48 sampai 57.
- Regex punya group `st` opsional untuk token status `ST`/`US`. Nilainya ikut
  ter-publish di JSON `raw`, tapi tidak ada aturan `stable`, jadi baris yang
  masih bergerak tetap di-publish.
- Command diakhiri CR LF: `T` untuk tare, `Z` untuk zero, `P` untuk print.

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

#### Fujitsu (timbangan analitik)

- Serial: 9600 baud, 8 data bits, no parity, 1 stop bit.
- Output ASCII standar, jadi `byte_map` dikosongkan.
- Tiap pembacaan berupa record multi-baris, satu field per baris: `TTYPE`, `ID`,
  `DATE`, `TIME`, `TEMP`, `BAT`, `MODE`, `REF`, `STATUS`, `STEP`, `TARE`,
  `ZERO`, `WT`. Baris berat berbentuk `WT:0.00g`, atau `WT:-0.12g` setelah tare.
  Satuannya gram.
- Parser bekerja per baris, jadi regex di-anchor ke `WT:`. Tanpa itu, baris
  seperti `TEMP:25.9C`, `BAT:7.1V` atau `REF:2000.00g` ikut ter-capture sebagai
  berat. `[-+]?` wajib ada, kalau tidak pembacaan negatif tidak match dan hilang
  tanpa peringatan.
- Aturan `stable` tidak bisa dipakai: `STATUS:STEADY` ada di baris yang berbeda
  dari `WT:`, jadi group status tidak pernah match di baris berat dan semua baris
  akan ditolak. Semua pembacaan di-publish.
- Command diakhiri CR LF: `T` untuk tare, `Z` untuk zero, `P` untuk print.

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

- Serial: 9600 baud, 8 data bits, no parity, 1 stop bit (default RS232 Radwag).
- Output ASCII standar, jadi `byte_map` dikosongkan.
- Regex sudah dicek langsung ke timbangan. Regex tidak di-anchor dan mengambil
  angka pertama (bulat atau desimal) yang diikuti satuan di posisi mana pun pada
  baris.
- Tidak ada aturan `stable`, jadi baris yang masih bergerak (ditandai `?`, `^`
  atau `v` oleh timbangan) ikut di-publish bersama baris yang stabil.
- Command diakhiri CR LF: `T` untuk tare, `Z` untuk zero, dan `print` mengirim
  `S` (command Radwag "send stable result").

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

- Dibaca dari port DB9 RS232 indikator, yang terpisah dari port loadcell.
- Serial: 2400 baud, 8 data bits, no parity, 1 stop bit. Baud rate dikonfirmasi
  dengan Web Serial test tool.
- Indikator berjalan di mode komunikasi `Co 3`: stream kontinu berisi berat net
  dan satuan, sekitar 7.8 frame per detik, resolusi 0.02 kg, tiap frame diakhiri
  CR LF. Frame berbentuk `=0000.14(kg)`, nilai negatif seperti `=-000.06(kg)`.
  Regex melewati `(` di antara angka dan satuan.
- Frame `Co 3` tidak membawa flag stabil, jadi aturan `stable` tidak bisa
  dipakai. Deteksi stabil (window plus toleransi) belum diimplementasi.
- Command: manual XK3118T1 menyebut tare sebagai `STX E ETX` dan zero sebagai
  `STX D ETX`, untuk mode `Co 5` (command-response). Saat dites di `Co 3`,
  indikator tidak membalas dan stream tidak berubah. Mode `Co 5` belum dites.
- Manual tidak punya command print lewat serial. Print terikat ke tombol fisik
  akumulasi dan hanya keluar di mode `Co 6` saat tombol TOTAL ditekan. Command
  `print` dibiarkan dengan `serial_cmd` kosong sampai dikonfirmasi di device.

```jsonc
"connection": { "type": "serial_ascii", "path": "COM4",
  "baud": 2400, "parity": "none", "stop_bits": 1, "data_bits": 8 },
"parser": {
  "regex": "(?P<weight>[-+]?\\d+\\.\\d+)\\D*?(?P<unit>[A-Za-z]+)",
  "byte_map": [],
  "raw_topic": "raw"
},
"commands": [
  { "key": "tare",  "serial_cmd": "\\x02E\\x03" }, // tidak berefek di Co 3
  { "key": "zero",  "serial_cmd": "\\x02D\\x03" }, // tidak berefek di Co 3
  { "key": "print", "serial_cmd": "" }             // belum tervalidasi
]
```

### Kamera (EtherNet/IP)

Device `camera` membaca input assembly kamera dengan Get_Attribute_Single
unconnected (class `0x04`, `instance` di bawah, attribute 3), request yang sama
dengan `generic_message` pycomm3 dengan `connected=False,
unconnected_send=False, route_path=False`. Agent tidak membuka koneksi I/O
(Forward Open). Agent hanya menulis ke kamera untuk
[command dari MQTT](#command-kamera). Dites dengan Keyence
VS-L160CX; layout header diambil dari file EDS VS series. Set kamera ke little
endian. Lihat [`example-mapping-camera.json`](example-mapping-camera.json).

```jsonc
{
  "device_type": "camera",
  "device_id": "cam1",
  "location": "area2",
  "name": "vision_1",
  "connection": { "type": "ethernet_ip", "host": "192.168.10.50" },
  "camera": {
    "instance": 100,           // input assembly (kamera ke edge)
    "poll_interval_ms": 100,   // opsional, default 100
    "topic": "result",         // opsional, payload JSON ke {base}/{location}/{name}/result
    "fields": [                // opsional, nilai tambahan di payload JSON
      { "key": "tool0_output",     "offset": 56, "type": "i32" },
      { "key": "capture_judgment", "offset": 60, "type": "i32" }
    ]
  },
  "monitoring": [              // opsional, satu nilai polos per topic
    { "key": "total_count", "label": "Total Count", "topic": "total/count",
      "type": "integer", "camera": { "offset": 24, "format": "u32" } },
    { "key": "fail", "label": "Fail", "topic": "judge/fail",
      "type": "boolean", "camera": { "offset": 2, "bit": 1 } }
  ]
}
```

Kamera mem-publish dengan salah satu atau kedua cara berikut:

- Entry `monitoring[]`, seperti PLC: tiap nilai ke topic sendiri sebagai string
  polos dengan format yang sama seperti telemetry Modbus (`"8"`, `"true"`), jadi
  iot-middleware bisa menyimpan tiap nilai lewat entry monitoring yang sama. Tiap
  entry butuh binding `camera`: `offset` plus `format` (`i32` atau `u32`, 4 byte
  little endian, dengan `"type": "integer"`) atau `bit` (0 sampai 7). `bit`
  dengan `"type": "boolean"` mem-publish `true`/`false`; dengan
  `"type": "integer"` mem-publish `1`/`0`. Pakai `integer` untuk bit yang mau
  disimpan iot-middleware, karena middleware hanya menyimpan nilai monitoring
  numerik.
- `camera.topic`: satu objek JSON berisi seluruh header dan `camera.fields`.

Minimal salah satu harus diisi. Tiap poll membaca seluruh assembly, dan semua
pesan hanya di-publish kalau Total Count berubah, jadi ada satu set pesan per
inspeksi. Semua nilai di-decode dulu sebelum dikirim: kalau ada offset yang
melewati ujung assembly, tidak ada pesan dari inspeksi itu yang di-publish.
Pembacaan pertama setelah agent start selalu di-publish. Kalau Total Count naik lebih dari satu di antara dua poll,
warning mencatat berapa hasil yang terlewat. Kalau turun ke 0, yang terjadi saat
kamera ganti program, reset-nya dicatat di log dan tidak ada yang di-publish
sampai inspeksi berikutnya. Setelah koneksi TCP
putus, agent connect ulang dan register session baru; Total Count terakhir tetap
disimpan, jadi reconnect tidak mem-publish hasil yang sama dua kali.

Payload JSON selalu berisi header assembly (offset yang sama bisa dipakai di
binding `monitoring[]`):

- Dari byte 0 sampai 3: `trigger_ready`, `trigger_ack`, `pass`, `fail`,
  `result_ready`, `run`, `error0`, `error1`, `cmd_complete`, `cmd_error`,
  `cmd_ready`, `program_load_complete` (boolean).
- Dari byte 8 sampai 27: `tool_judge`, `error0_code`, `error1_code`, `program`,
  `total_count` (u32).

`fields` menambahkan nilai 4 byte little endian (`i32` atau `u32`) dengan nama
`key`. Di `fields` maupun `monitoring[]`, `offset` dihitung dari awal assembly, sama dengan byte address yang
ditampilkan VS Creator untuk Byte Data Output (region result data mulai di byte
28). Key yang sama dengan key header ditolak saat start. Kalau assembly terlalu
pendek untuk suatu field (Input Size kamera bisa diset 2 sampai 1436 byte,
default 496), tidak ada yang di-publish dan warning dicatat di log.

Payload JSON yang dibangun dari fixture unit test (byte header dibaca dari VS-L160CX,
byte 56 = 1). Key keluar dalam urutan abjad:

```json
{"capture_judgment":0,"cmd_complete":false,"cmd_error":false,"cmd_ready":true,
 "error0":true,"error0_code":10233,"error1":true,"error1_code":10130,"fail":true,
 "pass":false,"program":2,"program_load_complete":false,"result_ready":true,
 "run":true,"tool0_output":1,"tool_judge":0,"total_count":8,"trigger_ack":false,
 "trigger_ready":true}
```

**Biarkan "Result Handshake Enable" di kamera tetap mati.** Agent tidak pernah
mengirim Result Ack, jadi kalau handshake menyala kamera akan menunggu ack yang
tidak pernah datang.

Pakai `edge-client camera` untuk mengecek kamera baru sebelum menjalankan agent,
lihat [Diagnosa kamera](#diagnosa-kamera-camera).

#### Command kamera

Kamera menerima command dari MQTT untuk entry `control[]` dan `set[]` yang punya
`camera_command`. Tanpa entry seperti itu, kamera tidak menerima command.

```jsonc
"control": [
  { "key": "control_trigger", "label": "Trigger", "topic": "control/trigger",
    "type": "boolean", "camera_command": "trigger" },  // 1 = jalankan satu inspeksi
  { "key": "control_run", "label": "Run Mode", "topic": "control/run",
    "type": "boolean", "camera_command": "run" }       // 1 = Run Mode, 0 = Setup Mode
],
"set": [
  { "key": "set_program", "label": "Program Number", "topic": "set/program",
    "type": "integer", "camera_command": "program" }   // nomor program yang di-load
]
```

Semuanya lewat [control gate](#control-gate), termasuk `set/program`, karena ganti
program juga mengembalikan Total Count ke 0. Pesan retained diabaikan. Command
dijalankan satu per satu; yang menunggu lebih dari 5 detik di belakang command lain
tidak dijalankan. Kamera dengan command butuh location/name yang tidak dipakai
device lain di mapping.

Hasil tiap command di-publish ke `.../command/result`. Contoh ini dari unit test
dengan kamera simulasi:

```json
{"key":"control_trigger","value":"1","status":"done","run":true,"program":2,"total_count":9}
```

- `done`: kamera membalas ack, dan Total Count berubah (`trigger`) atau nomor program
  sesuai (`program`). Juga kalau kamera sudah di mode atau program yang diminta;
  dalam hal itu tidak ada yang ditulis.
- `not_done`: tidak ada ack dalam 5 detik, atau ada ack tapi tidak dijalankan. Di
  Setup Mode, `trigger` dan `program` tidak ditulis sama sekali.
- `denied`: ditolak control gate.
- `error`: payload tidak valid, menunggu terlalu lama, atau kamera tidak bisa
  dihubungi, dibaca atau ditulis.

`detail` berisi alasannya kalau ada. `run`, `program` dan `total_count` tidak ada
kalau kamera tidak sempat dibaca. Nilai `monitoring[]` tetap hanya di-publish per
inspeksi, jadi setelah `run` atau `program` kondisi baru muncul lebih dulu di hasil ini.

Waktu kirim MQTT tidak tetap, jadi jangan pakai `control/trigger` untuk mengatur
waktu inspeksi produk yang bergerak. Command dari MQTT baru dites dengan kamera
simulasi; bit trigger, run dan program load yang sama sudah terbukti di VS-L160CX
lewat `camera --send`. Pindah ke Setup Mode (`run` = `0`) belum dicoba di kamera.

### Aturan bridge

**Belum diimplementasikan.** Aturan `bridge[]` sudah di-parse dan formatnya
tetap, tapi belum ada task yang menjalankannya, jadi tidak ada nilai yang
disalin. Rencananya nilai yang dibaca dari satu device disalin ke setpoint di
device lain tiap poll cycle, tanpa lewat control gate.

```jsonc
"bridge": [
  {
    "read_from": { "device": "slave1", "key": "temp_out_chiller" },
    "write_to":  { "device": "plc1",   "key": "set_temp_tank" },
    "transform": "passthrough"
  }
]
```

## Tata letak topic MQTT

Semua topic diawali `{base_topic}/{location}/{name}` (machine id):

| Topic               | Arah      | Payload                                         |
| ------------------- | --------- | ----------------------------------------------- |
| `.../{param.topic}` | publish   | String skalar mentah, satu per param monitoring |
| `.../heartbeat`     | publish   | `{"status":"connected"}` tiap 1s (retained)     |
| `.../resources`     | publish   | `{"memory_pct","cpu_pct","ip"}` tiap 1s         |
| `.../plc/status`    | publish   | `{"status":"connected"\|"disconnected"}`        |
| `.../control/{key}` | subscribe | `"1"`/`"0"`/`"true"`/`"false"`, write aktuator  |
| `.../set/{key}`     | subscribe | String numerik, write setpoint                  |
| `.../cmd/{key}`     | subscribe | Payload apa pun, kirim `serial_cmd` weigher     |
| `.../{camera.topic}` | publish  | Objek JSON, satu per inspeksi kamera, lihat [Kamera](#kamera-ethernetip) |
| `.../command/result` | publish  | Objek JSON, hasil tiap command kamera, lihat [Command kamera](#command-kamera) |
| `.../state/{topic}` | publish   | Readback entry `set`/`control`, lihat [Readback](#readback) |

Last-Will-Testament broker mem-publish `{"status":"disconnected"}` (retained) ke
topic heartbeat mesin primer kalau agent mati atau network putus. Setelah broker
reconnect, agent otomatis subscribe ulang (rumqttc pakai clean session).

Agent tidak mengecek siapa yang publish ke `control/`, `set/` atau `cmd/`, dan
tidak punya dedup, ack atau audit log. [`iot-middleware`](crates/middleware/README.md)
menambahkan itu untuk `set` dan `control`: operator publish ke
`{base_topic}/cmd/...` lalu middleware meneruskannya ke agent. Pakai ACL broker
supaya hanya middleware yang boleh publish ke topic `control/#` dan `set/#`
milik agent.

## Control gate

Write dengan `modbus.kind` `write_single_coil` atau `write_single_register`
(FC5/FC6, aktuator di `control[]`) diotorisasi oleh hash Valkey/Redis sebelum
tiap write. Write `write_multiple_registers` (FC16, setpoint di `set[]`) dan
command weigher `cmd/{key}` tidak dicek. Semua [command kamera](#command-kamera)
dicek, termasuk `set[]`.

Write di-grant hanya jika flag global dan flag per-mesin sama-sama `"1"`:

```sh
redis-cli HSET control global 1
redis-cli HSET control acme/site/area2/machine_c 1
```

Nama field per-mesin adalah `{base_topic}/{machine_id}`, identifier yang sama
dengan prefix topic MQTT.

Gate bersifat fail-closed. **Control di-deny** kalau:

- `CACHE_URL` kosong.
- Valkey tidak terjangkau saat startup. Agent tidak mencoba connect ulang, jadi
  control tetap di-deny sampai agent di-restart.
- `HGETALL` gagal saat runtime (command itu di-deny).
- `CONTROL_GATE_KEY` di-set tapi kosong (`CONTROL_GATE_KEY=`). Nilai kosong itu
  dipakai sebagai hash key, bukan default, dan hash dengan nama kosong biasanya
  tidak punya flag. Hapus barisnya supaya default `control` yang dipakai.

## Cek register mentah (`mbpoll`)

Kalau nilai salah atau selalu `0`, baca register mentahnya dengan
[mbpoll](https://github.com/epsilonrt/mbpoll) (`sudo apt install mbpoll`).
Banyak PLC membatasi jumlah koneksi Modbus TCP, dan edge-client sudah memakai
sebagian slotnya. Kalau mbpoll gagal dengan `Connection reset by peer`, stop
service dulu. Selama service berhenti, telemetry dan control PLC itu juga
berhenti.

```bash
sudo systemctl stop rust_client
sleep 3
# Address di mapping 0-based, jadi pakai -0. Hanya baca: angka setelah host
# membuat mbpoll menulis nilai itu ke register.
mbpoll -m tcp -a 1 -t 4:hex -0 -r 0 -c 60 -1 <PLC_IP> | grep '^\[' > /tmp/a.txt
sleep 5
mbpoll -m tcp -a 1 -t 4:hex -0 -r 0 -c 60 -1 <PLC_IP> | grep '^\[' > /tmp/b.txt
sudo systemctl start rust_client

diff /tmp/a.txt /tmp/b.txt   # register yang berubah dalam 5 detik
cat /tmp/b.txt
```

Jalankan saat mesin jalan. Saat mesin idle, counter dan nilai motor sering
semuanya `0`, dan itu terlihat sama di format apa pun.

Cara membaca pasangan register (`big_little`, register kedua = high word):

- Float: high word berisi exponent, mis. `[0]: 0x999A [1]: 0x41E9` = 29.20.
  Pakai default `format`.
- DINT: high word `0x0000` untuk nilai kecil, mis.
  `[36]: 0x0A9A [37]: 0x0000` = 2714, dan counter run time naik 1 per detik.
  Pakai `"format": "u32"`.

Untuk `big_big`, register pertama yang jadi high word. Lihat [Byte order](#byte-order).

## Diagnosa timbangan (`scale`)

Sebelum menulis parser weigher, pakai subcommand bawaan untuk memeriksa output
serial mentah (baud rate benar, encoding, terminator baris):

```bash
edge-client scale                          # pilih port interaktif
edge-client scale --port COM3 --baud 4800  # port/baud tertentu
edge-client scale --port COM3 --scan       # coba baud rate umum (3s tiap-tiap)
edge-client scale --port COM3 --send "T\r\n"  # kirim tare sebelum baca
edge-client scale --list                   # tampilkan port serial lalu keluar
```

Tiap baris mencetak `HEX | ASCII-printable`. Teks terbaca berarti baud-nya benar;
titik (`.`) di posisi yang harusnya digit biasanya menandakan encoding non-ASCII
yang bisa diperbaiki dengan `byte_map` di mapping.

## Diagnosa kamera (`camera`)

Membaca input assembly kamera sekali, memakai entry kamera dari mapping, lalu
mencetak session handle, hex dump dengan offset desimal, serta semua topic dan
payload yang akan di-publish agent. Setelah itu mencoba membaca output assembly
101, untuk melihat apakah kamera mengizinkan akses explicit ke assembly itu
sebelum ada yang ditulis dengan `--send`. Tidak ada yang di-publish ke MQTT.

```bash
edge-client camera                          # satu-satunya kamera di MQTT_MAPPING_PATH (atau ./mapping.json)
edge-client camera --mapping mapping.json --device cam1
edge-client camera --host 192.168.10.51     # ganti connection.host
edge-client camera --scan                   # cari device EtherNet/IP, tanpa mapping
edge-client camera --scan --host 192.168.10.255  # scan satu subnet, atau satu device lewat IP-nya
edge-client camera --watch                  # cetak tiap perubahan header sampai Ctrl+C
edge-client camera --send trigger           # pulse satu bit command (minta konfirmasi)
edge-client camera --send program-load --program 3
```

Pakai hex dump untuk mencari offset Byte Data Output sebelum menambahkannya ke
`fields` atau `monitoring[]`.

`--scan` mengirim ListIdentity lewat UDP 44818 dan menampilkan semua device yang
membalas dalam 2 detik (IP, vendor, device type, product code, revisi, serial,
nama). Kamera VS melapor vendor 367 dan product code 5012. Target default
255.255.255.255 hanya sampai ke subnet satu network card; di PC dengan beberapa
network card, isi alamat broadcast subnet-nya di `--host`.

`--watch` membaca input assembly tiap `poll_interval_ms`, mencetak header lengkap
sekali, lalu satu baris per perubahan (`trigger_ack=true (was false)`) dengan
waktu sejak mulai.

`--send` menulis output assembly 101 dengan Set_Attribute_Single. Isi yang
sekarang dibaca dulu dan hanya bit-bit command yang diubah, lalu menunggu ack di
input assembly, lalu bit-nya di-clear lagi (juga kalau ack tidak datang dalam 5
detik):

| Command        | Bit output        | Menunggu                     |
| -------------- | ----------------- | ---------------------------- |
| `trigger`      | byte 0 bit 0      | `trigger_ack=true`           |
| `reset`        | byte 1 bit 2      | tidak ada, ditahan 200 ms    |
| `error0-clear` | byte 2 bit 6      | `error0=false`               |
| `error1-clear` | byte 2 bit 7      | `error1=false`               |
| `go-run`       | byte 2 bit 4      | `run=true`                   |
| `go-setting`   | byte 2 bit 5      | `run=false`                  |
| `program-load` | byte 3 bit 4      | `program_load_complete=true` |

`program-load` juga menulis `--program` ke byte 8..11. Kalau output assembly
tidak bisa dibaca, frame dimulai dari nol sebesar ukuran input assembly. Kalau
kamera menolak tulisan itu, CIP status-nya dicetak dan tidak ada yang berubah.

Ack tidak berarti command dijalankan. Di Setup Mode (`run=false`), VS-L160CX
membalas ack untuk `trigger` dan `program-load` tapi tidak menghitung inspeksi
atau mengganti program. `--send` memberi peringatan soal ini, dan setelah pulse
menunggu sampai 2 detik supaya `total_count` berubah atau `program` sesuai, lalu
mencetak `NOT done` kalau tidak. Kirim `go-run` dulu.

Kalau command terputus (agent mati, koneksi putus), bit-nya bisa tetap menyala di
kamera. Command berikutnya yang ditulis, dari `--send` atau MQTT, melepas dulu semua
bit command di tabel yang tertinggal. Karena itu device lain (PLC, misalnya) tidak
boleh menulis bit-bit ini, dan `--send` jangan dijalankan bersamaan dengan command
dari MQTT. Ini baru dites dengan kamera simulasi.

Posisi bit diambil dari EDS VS series. Di VS-L160CX, `trigger`, `go-run` dan
`program-load` sudah terbukti jalan; `reset` diterima tanpa perubahan header yang
terlihat; `error0-clear`, `error1-clear` dan `go-setting` belum dicoba. `--send`
berpengaruh ke kamera yang sedang jalan (trigger menjalankan inspeksi,
`program-load` juga mengosongkan Total Count), jadi minta konfirmasi kecuali
diberi `--yes`.

## Cross-compilation

`build.sh` mem-build binary untuk suatu target di dalam container dan menaruhnya
ke `bin/`. Tanpa argumen crate, `edge-client` dan `iot-middleware` dua-duanya
di-build; beri nama crate untuk mem-build satu saja:

```bash
bash build.sh armv7-musl        # Raspberry Pi OS 32-bit, static (direkomendasikan)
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

Jalankan `bash build.sh` tanpa argumen untuk melihat semua target. `make build`
mem-build `edge-client` untuk aarch64, armv7-musl, x86_64-musl dan
win-x86_64-msvc, dan `iot-middleware` untuk x86_64-musl.

## Lisensi

Dilisensikan di bawah [MIT License](LICENSE).
