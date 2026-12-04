//! Keyence VS series vision camera over EtherNet/IP explicit messaging.
//!
//! Every `camera.poll_interval_ms` the input assembly (class 0x04, attribute 3)
//! is read with an unconnected Get_Attribute_Single. When Total Count changes,
//! so once per inspection, it publishes:
//! - each `monitoring[]` value of the camera as a plain string on its own topic,
//!   formatted like Modbus telemetry (`"8"`, `"true"`);
//! - if `camera.topic` is set, one JSON object with the fixed VS header and the
//!   mapping's `camera.fields` to `{base_topic}/{location}/{name}/{camera.topic}`.
//!
//! The first successful read after start always publishes.
//!
//! On a transport error the TCP connection is dropped and a new session is
//! registered after a backoff. The last Total Count is kept across reconnects,
//! so a reconnect alone does not publish the same result twice.
//!
//! This module never writes the output assembly. The camera's "Result Handshake
//! Enable" must stay off, because no Result Ack is ever sent.
//!
//! Diagnostic subcommand: `edge-client camera` reads the assembly once and
//! prints it with the payload the agent would publish.

use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use rumqttc::{AsyncClient, QoS};
use serde::Serialize;
use serde_json::{Map, Value};
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::eip::Session;
use crate::shared::{
    CameraField, CameraFieldType, DataType, DeviceConnection, DeviceEntry, DeviceType,
};

const ASSEMBLY_CLASS: u8 = 0x04;
const ASSEMBLY_DATA_ATTRIBUTE: u8 = 0x03;

/// Connect timeout and per-request timeout.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(1);
const RECONNECT_BACKOFF: Duration = Duration::from_secs(2);

/// Bytes 0..28 of the input assembly: status bits, Tool Judge, error codes,
/// program number and Total Count. The result data region starts after it.
pub const HEADER_LEN: usize = 28;

/// A camera from the mapping, checked and resolved at startup.
#[derive(Debug, Clone)]
pub struct CameraDevice {
    pub device_id: String,
    pub host: String,
    pub port: u16,
    pub instance: u8,
    pub poll_interval: Duration,
    /// Full MQTT topic of the JSON payload, if one is published.
    pub topic: Option<String>,
    pub fields: Vec<CameraField>,
    /// `monitoring[]` values, each published on its own topic.
    pub values: Vec<TopicValue>,
}

/// One `monitoring[]` value of a camera.
#[derive(Debug, Clone)]
pub struct TopicValue {
    pub key: String,
    /// Full MQTT topic.
    pub topic: String,
    pub source: ValueSource,
}

/// Where a [`TopicValue`] sits in the input assembly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueSource {
    Word {
        offset: usize,
        format: CameraFieldType,
    },
    /// `as_integer`: publish `1`/`0` (`"type": "integer"`) instead of
    /// `true`/`false`. iot-middleware stores only numeric monitoring values.
    Bit {
        offset: usize,
        bit: u8,
        as_integer: bool,
    },
}

/// Fixed header of the VS input assembly, as laid out in the camera's EDS.
/// Field names are the JSON keys of the payload.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct Header {
    pub pass: bool,
    pub fail: bool,
    pub run: bool,
    pub error0: bool,
    pub error1: bool,
    pub tool_judge: u32,
    pub error0_code: u32,
    pub error1_code: u32,
    pub program: u32,
    pub total_count: u32,
    pub result_ready: bool,
    pub trigger_ready: bool,
    pub trigger_ack: bool,
    pub cmd_complete: bool,
    pub cmd_error: bool,
    pub cmd_ready: bool,
    pub program_load_complete: bool,
}

/// Decode the fixed header. `data` is the whole assembly.
pub fn parse_header(data: &[u8]) -> Result<Header> {
    ensure!(
        data.len() >= HEADER_LEN,
        "assembly is {} bytes, the VS header needs {HEADER_LEN}",
        data.len()
    );
    let bit = |byte: usize, n: u8| data[byte] & (1 << n) != 0;
    let word = |offset: usize| {
        u32::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
        ])
    };
    Ok(Header {
        trigger_ready: bit(0, 0),
        trigger_ack: bit(1, 0),
        pass: bit(2, 0),
        fail: bit(2, 1),
        result_ready: bit(2, 3),
        run: bit(2, 4),
        error0: bit(2, 6),
        error1: bit(2, 7),
        cmd_complete: bit(3, 0),
        cmd_error: bit(3, 1),
        cmd_ready: bit(3, 2),
        program_load_complete: bit(3, 4),
        tool_judge: word(8),
        error0_code: word(12),
        error1_code: word(16),
        program: word(20),
        total_count: word(24),
    })
}

/// Build the JSON payload: the header plus every configured field.
pub fn payload(header: &Header, data: &[u8], fields: &[CameraField]) -> Result<Value> {
    let mut object = header_object(header);
    for field in fields {
        let value = read_word(data, usize::from(field.offset), field.kind)
            .with_context(|| format!("field {:?}", field.key))?;
        object.insert(field.key.clone(), Value::from(value));
    }
    Ok(Value::Object(object))
}

/// Format a `monitoring[]` value the way Modbus telemetry does: an integer
/// without decimals, a boolean as `true`/`false`, a bit read as an integer as
/// `1`/`0`.
pub fn format_value(data: &[u8], source: ValueSource) -> Result<String> {
    match source {
        ValueSource::Word { offset, format } => Ok(read_word(data, offset, format)?.to_string()),
        ValueSource::Bit {
            offset,
            bit,
            as_integer,
        } => {
            let byte = data.get(offset).with_context(|| {
                format!(
                    "needs byte {offset} but the assembly is {} bytes",
                    data.len()
                )
            })?;
            let set = byte & (1 << bit) != 0;
            Ok(if as_integer {
                u8::from(set).to_string()
            } else {
                set.to_string()
            })
        }
    }
}

/// 4-byte little-endian value at `offset`.
fn read_word(data: &[u8], offset: usize, format: CameraFieldType) -> Result<i64> {
    let bytes: [u8; 4] = data
        .get(offset..offset + 4)
        .and_then(|b| b.try_into().ok())
        .with_context(|| {
            format!(
                "needs bytes {offset}..{} but the assembly is {} bytes",
                offset + 4,
                data.len()
            )
        })?;
    Ok(match format {
        CameraFieldType::I32 => i64::from(i32::from_le_bytes(bytes)),
        CameraFieldType::U32 => i64::from(u32::from_le_bytes(bytes)),
    })
}

fn header_object(header: &Header) -> Map<String, Value> {
    match serde_json::to_value(header) {
        Ok(Value::Object(object)) => object,
        _ => unreachable!("Header serializes to a JSON object"),
    }
}

/// How Total Count moved since the last published result.
#[derive(Debug, PartialEq, Eq)]
enum CountChange {
    First,
    Unchanged,
    Next,
    /// Count went up by more than one: this many results were not seen.
    Skipped(u32),
    /// Count went down (counter reset or camera restart).
    Reset,
}

fn count_change(last: Option<u32>, now: u32) -> CountChange {
    match last {
        None => CountChange::First,
        Some(last) if now == last => CountChange::Unchanged,
        Some(last) if now < last => CountChange::Reset,
        Some(last) if now - last == 1 => CountChange::Next,
        Some(last) => CountChange::Skipped(now - last - 1),
    }
}

/// Collect and check every `device_type: "camera"` entry. Fails on a camera
/// without an `ethernet_ip` connection or `camera` block, with nothing to
/// publish, with field keys that are duplicated or clash with a header key, or
/// with a `monitoring[]` entry whose `camera` binding is missing or does not
/// match its type.
pub fn build(base_topic: &str, devices: &[DeviceEntry]) -> Result<Vec<CameraDevice>> {
    devices
        .iter()
        .filter(|d| d.device_type == DeviceType::Camera)
        .map(|d| from_entry(base_topic, d).with_context(|| format!("camera '{}'", d.device_id)))
        .collect()
}

fn from_entry(base_topic: &str, d: &DeviceEntry) -> Result<CameraDevice> {
    let DeviceConnection::EthernetIp { host, port } = &d.connection else {
        bail!("a camera needs connection.type \"ethernet_ip\"");
    };
    let cfg = d
        .camera
        .as_ref()
        .context("a camera needs a \"camera\" block")?;
    ensure!(
        cfg.poll_interval_ms > 0,
        "camera.poll_interval_ms must be greater than 0"
    );

    ensure!(
        cfg.topic.is_some() || !d.monitoring.is_empty(),
        "nothing to publish: set camera.topic or add monitoring entries"
    );
    ensure!(
        cfg.topic.is_some() || cfg.fields.is_empty(),
        "camera.fields go into the camera.topic payload, so they need camera.topic"
    );

    let header_keys = header_object(&Header::default());
    let mut seen = HashSet::new();
    for f in &cfg.fields {
        ensure!(
            !header_keys.contains_key(&f.key),
            "camera field key {:?} is already a header key",
            f.key
        );
        ensure!(
            seen.insert(&f.key),
            "duplicate camera field key {:?}",
            f.key
        );
    }

    Ok(CameraDevice {
        device_id: d.device_id.clone(),
        host: host.clone(),
        port: *port,
        instance: cfg.instance,
        poll_interval: Duration::from_millis(cfg.poll_interval_ms),
        topic: cfg
            .topic
            .as_ref()
            .map(|t| format!("{base_topic}/{}/{}/{t}", d.location, d.name)),
        fields: cfg.fields.clone(),
        values: d
            .monitoring
            .iter()
            .map(|p| {
                Ok(TopicValue {
                    key: p.key.clone(),
                    topic: format!("{base_topic}/{}/{}/{}", d.location, d.name, p.topic),
                    source: value_source(p).with_context(|| format!("monitoring {:?}", p.key))?,
                })
            })
            .collect::<Result<_>>()?,
    })
}

fn value_source(p: &crate::shared::Param) -> Result<ValueSource> {
    let b = p
        .camera
        .as_ref()
        .context("needs a \"camera\" binding (offset plus format or bit)")?;
    let offset = usize::from(b.offset);
    match (b.format, b.bit) {
        (Some(format), None) => {
            ensure!(
                p.data_type == DataType::Integer,
                "a camera \"format\" binding needs \"type\": \"integer\""
            );
            Ok(ValueSource::Word { offset, format })
        }
        (None, Some(bit)) => {
            ensure!(bit < 8, "camera bit must be 0 to 7, got {bit}");
            let as_integer = match p.data_type {
                DataType::Boolean => false,
                DataType::Integer => true,
                _ => bail!("a camera \"bit\" binding needs \"type\": \"boolean\" or \"integer\""),
            };
            Ok(ValueSource::Bit {
                offset,
                bit,
                as_integer,
            })
        }
        _ => bail!("a camera binding needs exactly one of \"format\" or \"bit\""),
    }
}

/// Run one polling loop per camera. Stays pending when there is none.
pub async fn run(client: AsyncClient, cameras: Vec<CameraDevice>, qos: QoS) {
    if cameras.is_empty() {
        std::future::pending::<()>().await;
        return;
    }
    let handles: Vec<_> = cameras
        .into_iter()
        .map(|cam| tokio::spawn(run_one(client.clone(), cam, qos, RECONNECT_BACKOFF)))
        .collect();
    for h in handles {
        if let Err(e) = h.await {
            warn!("camera task panicked: {e:?}");
        }
    }
}

async fn run_one(client: AsyncClient, cam: CameraDevice, qos: QoS, backoff: Duration) {
    let mut state = PollState::default();
    loop {
        match Session::connect(&cam.host, cam.port, REQUEST_TIMEOUT).await {
            Ok(mut session) => {
                info!(
                    device_id = %cam.device_id,
                    host = %cam.host,
                    port = cam.port,
                    session = format!("{:#010x}", session.handle()),
                    "camera session registered"
                );
                let e = poll(&client, &cam, qos, &mut session, &mut state).await;
                warn!(device_id = %cam.device_id, "camera connection lost: {e:#}, reconnecting");
            }
            Err(e) => {
                warn!(device_id = %cam.device_id, host = %cam.host, "camera connect failed: {e:#}");
            }
        }
        tokio::time::sleep(backoff).await;
    }
}

#[derive(Default)]
struct PollState {
    /// Total Count of the last published result.
    last_count: Option<u32>,
    /// Last logged read or decode problem. A problem that repeats every poll
    /// is logged once, not ten times a second.
    last_problem: Option<String>,
}

/// Poll until the connection fails and return the transport error.
async fn poll(
    client: &AsyncClient,
    cam: &CameraDevice,
    qos: QoS,
    session: &mut Session,
    state: &mut PollState,
) -> anyhow::Error {
    let mut ticker = tokio::time::interval(cam.poll_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        let read = session
            .get_attribute_single(ASSEMBLY_CLASS, cam.instance, ASSEMBLY_DATA_ATTRIBUTE)
            .await;
        let outcome = match read {
            Err(e) => return e,
            Ok(Err(status)) => Err(anyhow!("camera refused the read: {status}")),
            Ok(Ok(data)) => {
                publish_if_changed(client, cam, qos, &data, &mut state.last_count).await
            }
        };
        match outcome {
            Ok(()) => {
                if state.last_problem.take().is_some() {
                    info!(device_id = %cam.device_id, "camera reads OK again");
                }
            }
            Err(e) => {
                let problem = format!("{e:#}");
                if state.last_problem.as_ref() != Some(&problem) {
                    warn!(device_id = %cam.device_id, "{problem}");
                    state.last_problem = Some(problem);
                }
            }
        }
    }
}

async fn publish_if_changed(
    client: &AsyncClient,
    cam: &CameraDevice,
    qos: QoS,
    data: &[u8],
    last_count: &mut Option<u32>,
) -> Result<()> {
    let header = parse_header(data)?;
    let now = header.total_count;
    let change = count_change(*last_count, now);
    if change == CountChange::Unchanged {
        return Ok(());
    }
    for (topic, body) in messages(cam, &header, data)? {
        client
            .publish(topic, qos, false, body)
            .await
            .context("MQTT publish")?;
    }

    let id = &cam.device_id;
    match change {
        CountChange::First => {
            info!(device_id = %id, total_count = now, bytes = data.len(), "first camera result published");
        }
        CountChange::Skipped(missed) => {
            warn!(device_id = %id, total_count = now, missed, "camera results missed between polls");
        }
        CountChange::Reset => {
            info!(device_id = %id, total_count = now, previous = ?last_count, "camera total count went down (counter reset)");
        }
        CountChange::Next | CountChange::Unchanged => {}
    }
    *last_count = Some(now);
    Ok(())
}

/// Every message of one inspection as (topic, payload): the `monitoring[]`
/// values, then the JSON payload if `camera.topic` is set. Decoding happens
/// before anything is published, so a bad offset publishes nothing rather than
/// part of an inspection.
fn messages<'a>(
    cam: &'a CameraDevice,
    header: &Header,
    data: &[u8],
) -> Result<Vec<(&'a str, Vec<u8>)>> {
    let mut out = Vec::with_capacity(cam.values.len() + 1);
    for v in &cam.values {
        let value =
            format_value(data, v.source).with_context(|| format!("monitoring {:?}", v.key))?;
        out.push((v.topic.as_str(), value.into_bytes()));
    }
    if let Some(topic) = &cam.topic {
        let body = serde_json::to_vec(&payload(header, data, &cam.fields)?)?;
        out.push((topic.as_str(), body));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Diagnostic subcommand
// ---------------------------------------------------------------------------

#[derive(clap::Args)]
pub struct CameraArgs {
    /// Mapping file or directory. Default: MQTT_MAPPING_PATH from the
    /// environment or `.env`, else ./mapping.json.
    #[arg(long)]
    mapping: Option<PathBuf>,

    /// device_id of the camera. Only needed when the mapping has more than one.
    #[arg(long)]
    device: Option<String>,

    /// Connect to this host instead of connection.host from the mapping.
    #[arg(long)]
    host: Option<String>,
}

/// Read the input assembly once and print a hex dump and every message the
/// agent would publish for it. Nothing is published.
pub async fn diagnose(args: CameraArgs) -> Result<()> {
    dotenvy::dotenv().ok();
    let path = args.mapping.unwrap_or_else(|| {
        std::env::var("MQTT_MAPPING_PATH")
            .unwrap_or_else(|_| "./mapping.json".to_string())
            .into()
    });
    let mapping = crate::settings::load_mapping(&path)?;
    let cameras = build(&mapping.base_topic, &mapping.devices)?;
    let mut cam = match args.device {
        Some(id) => cameras
            .into_iter()
            .find(|c| c.device_id == id)
            .with_context(|| format!("no camera with device_id '{id}' in {}", path.display()))?,
        None => match <[CameraDevice; 1]>::try_from(cameras) {
            Ok([cam]) => cam,
            Err(cameras) if cameras.is_empty() => {
                bail!("no device_type \"camera\" in {}", path.display())
            }
            Err(cameras) => {
                let ids: Vec<_> = cameras.iter().map(|c| c.device_id.as_str()).collect();
                bail!("several cameras in the mapping, pick one with --device: {ids:?}")
            }
        },
    };
    if let Some(host) = args.host {
        cam.host = host;
    }

    println!(
        "camera {} at {}:{}, assembly instance {}",
        cam.device_id, cam.host, cam.port, cam.instance
    );
    let mut session = Session::connect(&cam.host, cam.port, REQUEST_TIMEOUT).await?;
    println!("session handle {:#010x}", session.handle());
    let data = session
        .get_attribute_single(ASSEMBLY_CLASS, cam.instance, ASSEMBLY_DATA_ATTRIBUTE)
        .await?
        .map_err(|status| anyhow!("camera refused the read: {status}"))?;

    println!("read {} bytes (offsets in decimal):", data.len());
    print!("{}", hex_dump(&data));
    let header = parse_header(&data)?;
    println!("messages the agent would publish for this inspection:");
    for (topic, body) in messages(&cam, &header, &data)? {
        println!("  {topic}  {}", String::from_utf8_lossy(&body));
    }
    Ok(())
}

/// 16 bytes per line, each line prefixed with its decimal offset, which is how
/// VS Creator shows byte addresses.
fn hex_dump(data: &[u8]) -> String {
    let mut out = String::new();
    for (row, chunk) in data.chunks(16).enumerate() {
        let bytes: Vec<String> = chunk.iter().map(|b| format!("{b:02x}")).collect();
        out.push_str(&format!("{:5}  {}\n", row * 16, bytes.join(" ")));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eip::test_server::{self, Reply};
    use crate::shared::CameraFieldType;

    /// Bytes 0..28 as read from a VS-L160CX, with byte 56 = 1 and byte 60 = 0.
    const FIXTURE_HEADER: [u8; 28] = [
        0x01, 0x00, 0xda, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf9, 0x27, 0x00,
        0x00, 0x92, 0x27, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00,
    ];

    fn fixture() -> Vec<u8> {
        let mut data = vec![0u8; 496];
        data[..HEADER_LEN].copy_from_slice(&FIXTURE_HEADER);
        data[56] = 1;
        data
    }

    fn fixture_with_count(count: u32) -> Vec<u8> {
        let mut data = fixture();
        data[24..28].copy_from_slice(&count.to_le_bytes());
        data
    }

    fn field(key: &str, offset: u16, kind: CameraFieldType) -> CameraField {
        CameraField {
            key: key.to_string(),
            offset,
            kind,
        }
    }

    fn fixture_fields() -> Vec<CameraField> {
        vec![
            field("tool0_output", 56, CameraFieldType::I32),
            field("capture_judgment", 60, CameraFieldType::I32),
        ]
    }

    #[test]
    fn parse_header_fixture() {
        let h = parse_header(&fixture()).unwrap();
        assert_eq!(
            h,
            Header {
                pass: false,
                fail: true,
                run: true,
                error0: true,
                error1: true,
                tool_judge: 0,
                error0_code: 10233,
                error1_code: 10130,
                program: 2,
                total_count: 8,
                result_ready: true,
                trigger_ready: true,
                trigger_ack: false,
                cmd_complete: false,
                cmd_error: false,
                cmd_ready: true,
                program_load_complete: false,
            }
        );
    }

    #[test]
    fn parse_header_rejects_short_assembly() {
        assert!(parse_header(&FIXTURE_HEADER[..27]).is_err());
    }

    #[test]
    fn payload_has_header_and_fields() {
        let data = fixture();
        let body = payload(&parse_header(&data).unwrap(), &data, &fixture_fields()).unwrap();
        assert_eq!(body["total_count"], 8);
        assert_eq!(body["error0_code"], 10233);
        assert_eq!(body["fail"], true);
        assert_eq!(body["tool0_output"], 1);
        assert_eq!(body["capture_judgment"], 0);
    }

    #[test]
    fn payload_decodes_signed_and_unsigned() {
        let mut data = fixture();
        data[56..60].copy_from_slice(&(-5i32).to_le_bytes());
        let fields = vec![
            field("signed", 56, CameraFieldType::I32),
            field("unsigned", 56, CameraFieldType::U32),
        ];
        let body = payload(&parse_header(&data).unwrap(), &data, &fields).unwrap();
        assert_eq!(body["signed"], -5);
        assert_eq!(body["unsigned"], u32::MAX - 4);
    }

    #[test]
    fn payload_rejects_field_past_end() {
        let data = fixture()[..60].to_vec();
        let header = parse_header(&data).unwrap();
        assert!(payload(&header, &data, &fixture_fields()).is_err());
    }

    #[test]
    fn count_change_cases() {
        assert_eq!(count_change(None, 8), CountChange::First);
        assert_eq!(count_change(Some(8), 8), CountChange::Unchanged);
        assert_eq!(count_change(Some(8), 9), CountChange::Next);
        assert_eq!(count_change(Some(8), 11), CountChange::Skipped(2));
        assert_eq!(count_change(Some(8), 0), CountChange::Reset);
    }

    fn camera_entry(camera: &str) -> DeviceEntry {
        camera_entry_with(camera, "[]")
    }

    fn camera_entry_with(camera: &str, monitoring: &str) -> DeviceEntry {
        serde_json::from_str(&format!(
            r#"{{
                "device_type": "camera", "device_id": "cam1",
                "location": "area2", "name": "vision_1",
                "connection": {{ "type": "ethernet_ip", "host": "192.168.10.50" }},
                "camera": {camera},
                "monitoring": {monitoring}
            }}"#
        ))
        .unwrap()
    }

    /// `monitoring[]` with Total Count (u32 at 24) and Fail (byte 2 bit 1).
    const MONITORING: &str = r#"[
        { "key": "total_count", "label": "Total Count", "topic": "total/count",
          "type": "integer", "camera": { "offset": 24, "format": "u32" } },
        { "key": "fail", "label": "Fail", "topic": "judge/fail",
          "type": "boolean", "camera": { "offset": 2, "bit": 1 } }
    ]"#;

    #[test]
    fn build_resolves_topic_and_connection() {
        let entry = camera_entry(
            r#"{ "instance": 100, "topic": "result",
                 "fields": [{ "key": "tool0_output", "offset": 56, "type": "i32" }] }"#,
        );
        let cams = build("acme/site", &[entry]).unwrap();
        assert_eq!(cams.len(), 1);
        assert_eq!(
            cams[0].topic.as_deref(),
            Some("acme/site/area2/vision_1/result")
        );
        assert!(cams[0].values.is_empty());
        assert_eq!(cams[0].port, 44818);
        assert_eq!(cams[0].poll_interval, Duration::from_millis(100));
    }

    #[test]
    fn build_rejects_bad_fields() {
        let clash = camera_entry(
            r#"{ "instance": 100, "topic": "result",
                 "fields": [{ "key": "total_count", "offset": 56, "type": "u32" }] }"#,
        );
        assert!(build("acme/site", &[clash]).is_err());
        let dup = camera_entry(
            r#"{ "instance": 100, "topic": "result",
                 "fields": [{ "key": "a", "offset": 56, "type": "i32" },
                            { "key": "a", "offset": 60, "type": "i32" }] }"#,
        );
        assert!(build("acme/site", &[dup]).is_err());
    }

    #[test]
    fn build_rejects_camera_without_block_or_with_wrong_connection() {
        let mut no_block = camera_entry(r#"{ "instance": 100, "topic": "result" }"#);
        no_block.camera = None;
        assert!(build("acme/site", &[no_block]).is_err());

        let mut wrong_conn = camera_entry(r#"{ "instance": 100, "topic": "result" }"#);
        wrong_conn.connection = DeviceConnection::Tcp {
            host: "192.168.10.50".into(),
            port: 502,
            unit_id: 1,
        };
        assert!(build("acme/site", &[wrong_conn]).is_err());
    }

    #[test]
    fn build_resolves_monitoring_values() {
        let entry = camera_entry_with(r#"{ "instance": 100 }"#, MONITORING);
        let cam = &build("acme/site", &[entry]).unwrap()[0];
        assert!(cam.topic.is_none());
        assert_eq!(cam.values.len(), 2);
        assert_eq!(cam.values[0].topic, "acme/site/area2/vision_1/total/count");
        assert_eq!(
            cam.values[0].source,
            ValueSource::Word {
                offset: 24,
                format: CameraFieldType::U32
            }
        );
        assert_eq!(cam.values[1].topic, "acme/site/area2/vision_1/judge/fail");
        assert_eq!(
            cam.values[1].source,
            ValueSource::Bit {
                offset: 2,
                bit: 1,
                as_integer: false
            }
        );
    }

    #[test]
    fn build_rejects_bad_monitoring_bindings() {
        let bad = [
            // no camera binding
            r#"{ "key": "x", "label": "X", "topic": "x", "type": "integer" }"#,
            // both format and bit
            r#"{ "key": "x", "label": "X", "topic": "x", "type": "integer",
                 "camera": { "offset": 24, "format": "u32", "bit": 1 } }"#,
            // neither format nor bit
            r#"{ "key": "x", "label": "X", "topic": "x", "type": "integer",
                 "camera": { "offset": 24 } }"#,
            // bit out of range
            r#"{ "key": "x", "label": "X", "topic": "x", "type": "boolean",
                 "camera": { "offset": 2, "bit": 8 } }"#,
            // bit with a type other than boolean or integer
            r#"{ "key": "x", "label": "X", "topic": "x", "type": "float",
                 "camera": { "offset": 2, "bit": 1 } }"#,
            // format with a non-integer type
            r#"{ "key": "x", "label": "X", "topic": "x", "type": "float",
                 "camera": { "offset": 24, "format": "u32" } }"#,
        ];
        for param in bad {
            let entry = camera_entry_with(r#"{ "instance": 100 }"#, &format!("[{param}]"));
            assert!(build("acme/site", &[entry]).is_err(), "accepted {param}");
        }
    }

    #[test]
    fn build_rejects_camera_with_nothing_to_publish() {
        let nothing = camera_entry(r#"{ "instance": 100 }"#);
        assert!(build("acme/site", &[nothing]).is_err());
        let fields_without_topic = camera_entry_with(
            r#"{ "instance": 100,
                 "fields": [{ "key": "tool0_output", "offset": 56, "type": "i32" }] }"#,
            MONITORING,
        );
        assert!(build("acme/site", &[fields_without_topic]).is_err());
    }

    #[test]
    fn format_value_cases() {
        let mut data = fixture();
        data[60..64].copy_from_slice(&(-3i32).to_le_bytes());
        let word = |offset, format| format_value(&data, ValueSource::Word { offset, format });
        let bit = |offset, bit| {
            format_value(
                &data,
                ValueSource::Bit {
                    offset,
                    bit,
                    as_integer: false,
                },
            )
        };
        let bit_int = |offset, bit| {
            format_value(
                &data,
                ValueSource::Bit {
                    offset,
                    bit,
                    as_integer: true,
                },
            )
        };
        assert_eq!(word(24, CameraFieldType::U32).unwrap(), "8");
        assert_eq!(word(60, CameraFieldType::I32).unwrap(), "-3");
        assert_eq!(bit(2, 1).unwrap(), "true");
        assert_eq!(bit(2, 0).unwrap(), "false");
        assert_eq!(bit_int(2, 1).unwrap(), "1");
        assert_eq!(bit_int(2, 0).unwrap(), "0");
        assert!(word(494, CameraFieldType::U32).is_err());
        assert!(bit(496, 0).is_err());
    }

    #[test]
    fn messages_lists_values_then_json() {
        let entry = camera_entry_with(
            r#"{ "instance": 100, "topic": "result",
                 "fields": [{ "key": "tool0_output", "offset": 56, "type": "i32" }] }"#,
            MONITORING,
        );
        let cam = &build("acme/site", &[entry]).unwrap()[0];
        let data = fixture();
        let msgs = messages(cam, &parse_header(&data).unwrap(), &data).unwrap();
        let topics: Vec<&str> = msgs.iter().map(|(t, _)| *t).collect();
        assert_eq!(
            topics,
            [
                "acme/site/area2/vision_1/total/count",
                "acme/site/area2/vision_1/judge/fail",
                "acme/site/area2/vision_1/result",
            ]
        );
        assert_eq!(msgs[0].1, b"8");
        assert_eq!(msgs[1].1, b"true");
        let json: Value = serde_json::from_slice(&msgs[2].1).unwrap();
        assert_eq!(json["tool0_output"], 1);
    }

    #[test]
    fn messages_is_all_or_nothing() {
        // The JSON part is fine, but one value points past the end of the assembly.
        let entry = camera_entry_with(
            r#"{ "instance": 100, "topic": "result" }"#,
            r#"[{ "key": "x", "label": "X", "topic": "x", "type": "integer",
                  "camera": { "offset": 600, "format": "u32" } }]"#,
        );
        let cam = &build("acme/site", &[entry]).unwrap()[0];
        let data = fixture();
        assert!(messages(cam, &parse_header(&data).unwrap(), &data).is_err());
    }

    #[test]
    fn hex_dump_labels_decimal_offsets() {
        let dump = hex_dump(&fixture()[..20]);
        assert_eq!(
            dump,
            "    0  01 00 da 04 00 00 00 00 00 00 00 00 f9 27 00 00\n   16  92 27 00 00\n"
        );
    }

    /// Next MQTT publish from the test client, as (total_count, payload).
    async fn next_publish(rx: &flume::Receiver<rumqttc::Request>) -> (u64, Value) {
        let req = tokio::time::timeout(Duration::from_secs(5), rx.recv_async())
            .await
            .expect("publish within 5s")
            .expect("channel open");
        let rumqttc::Request::Publish(p) = req else {
            panic!("expected a publish, got {req:?}");
        };
        assert_eq!(p.topic, "acme/site/area2/vision_1/result");
        let body: Value = serde_json::from_slice(&p.payload).unwrap();
        (body["total_count"].as_u64().unwrap(), body)
    }

    #[tokio::test]
    async fn run_one_publishes_on_change_and_reconnects_without_duplicates() {
        // Connection 0 serves count 5, 5, 6 then closes. Connection 1 must
        // register a new session; it serves 6 again (no publish), then 7.
        let addr = test_server::spawn(vec![
            vec![
                Reply::Data(fixture_with_count(5)),
                Reply::Data(fixture_with_count(5)),
                Reply::Data(fixture_with_count(6)),
            ],
            vec![
                Reply::Data(fixture_with_count(6)),
                Reply::Status(0x05),
                Reply::Data(fixture_with_count(7)),
            ],
        ])
        .await;

        let cam = CameraDevice {
            device_id: "cam1".into(),
            host: "127.0.0.1".into(),
            port: addr.port(),
            instance: 100,
            poll_interval: Duration::from_millis(5),
            topic: Some("acme/site/area2/vision_1/result".into()),
            fields: fixture_fields(),
            values: vec![],
        };
        let (tx, rx) = flume::bounded(16);
        let client = AsyncClient::from_senders(tx);
        let task = tokio::spawn(run_one(
            client,
            cam,
            QoS::AtLeastOnce,
            Duration::from_millis(20),
        ));

        let (count, body) = next_publish(&rx).await;
        assert_eq!(count, 5);
        assert_eq!(body["tool0_output"], 1);
        assert_eq!(next_publish(&rx).await.0, 6);
        assert_eq!(next_publish(&rx).await.0, 7);

        // Both scripted connections are used up and the listener is gone, so
        // nothing else can arrive.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(rx.is_empty(), "unexpected extra publish");
        task.abort();
    }

    #[tokio::test]
    async fn publish_if_changed_sends_every_value_once_per_count() {
        let entry = camera_entry_with(r#"{ "instance": 100 }"#, MONITORING);
        let cam = build("acme/site", &[entry]).unwrap().remove(0);
        let (tx, rx) = flume::bounded(16);
        let client = AsyncClient::from_senders(tx);
        let mut last = None;

        publish_if_changed(&client, &cam, QoS::AtMostOnce, &fixture(), &mut last)
            .await
            .unwrap();
        let mut got = Vec::new();
        while let Ok(rumqttc::Request::Publish(p)) = rx.try_recv() {
            got.push((p.topic, String::from_utf8(p.payload.to_vec()).unwrap()));
        }
        assert_eq!(
            got,
            [
                (
                    "acme/site/area2/vision_1/total/count".to_string(),
                    "8".to_string()
                ),
                (
                    "acme/site/area2/vision_1/judge/fail".to_string(),
                    "true".to_string()
                ),
            ]
        );
        assert_eq!(last, Some(8));

        // Same Total Count: nothing new.
        publish_if_changed(&client, &cam, QoS::AtMostOnce, &fixture(), &mut last)
            .await
            .unwrap();
        assert!(rx.is_empty());
    }
}
