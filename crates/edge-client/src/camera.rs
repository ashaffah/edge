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
//! The first successful read after start always publishes. A Total Count that
//! drops to 0 does not: the camera clears it when a program is loaded, and
//! there is no inspection result until the next trigger.
//!
//! On a transport error the TCP connection is dropped and a new session is
//! registered after a backoff. The last Total Count is kept across reconnects,
//! so a reconnect alone does not publish the same result twice.
//!
//! The polling loop never writes the output assembly. Only commands from MQTT
//! (see [`command`]) and `camera --send` do. The camera's "Result Handshake
//! Enable" must stay off, because no Result Ack is ever sent.
//!
//! Diagnostic subcommand, nothing is published:
//!   edge-client camera                        # read once, print the messages the agent would publish
//!   edge-client camera --scan                 # find EtherNet/IP devices (ListIdentity broadcast)
//!   edge-client camera --scan --host 192.168.10.255   # scan one subnet or one device
//!   edge-client camera --watch                # print every header change until Ctrl+C
//!   edge-client camera --send trigger         # pulse one command bit of the output assembly
//!   edge-client camera --send program-load --program 3

use std::collections::HashSet;
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use rumqttc::{AsyncClient, QoS};
use serde::Serialize;
use serde_json::{Map, Value};
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::eip::{self, Session};
use crate::shared::{
    CameraField, CameraFieldType, DataType, DeviceConnection, DeviceEntry, DeviceType,
};

mod command;
pub use command::{CommandInbox, CommandTask, CommandTopic, command_channel};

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
    /// Commands accepted from MQTT.
    pub commands: Vec<CommandTopic>,
    /// Full MQTT topic for the outcome of each command.
    pub result_topic: String,
    /// Control gate field, `{base_topic}/{location}/{name}`.
    pub gate_field: String,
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
/// match its type. `control[]` and `set[]` entries need a matching
/// `camera_command`, and a camera that has them needs its own location/name.
pub fn build(base_topic: &str, devices: &[DeviceEntry]) -> Result<Vec<CameraDevice>> {
    devices
        .iter()
        .filter(|d| d.device_type == DeviceType::Camera)
        .map(|d| {
            from_entry(base_topic, d)
                .and_then(|cam| check_own_machine(cam, d, devices))
                .with_context(|| format!("camera '{}'", d.device_id))
        })
        .collect()
}

/// Another device with the same location/name also subscribes to its
/// `control/#` and `set/#`. With overlapping subscriptions a broker may deliver
/// a message twice, which would trigger the camera twice.
fn check_own_machine(
    cam: CameraDevice,
    d: &DeviceEntry,
    devices: &[DeviceEntry],
) -> Result<CameraDevice> {
    let same_machine = devices
        .iter()
        .filter(|o| o.location == d.location && o.name == d.name)
        .count();
    ensure!(
        cam.commands.is_empty() || same_machine == 1,
        "a camera with control or set entries cannot share {}/{} with another device",
        d.location,
        d.name
    );
    Ok(cam)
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
        commands: command::command_topics(base_topic, d)?,
        result_topic: command::result_topic(base_topic, d),
        gate_field: format!("{base_topic}/{}/{}", d.location, d.name),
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
    if change == CountChange::Reset && now == 0 {
        info!(device_id = %cam.device_id, previous = ?last_count, program = header.program, "camera total count reset to 0, nothing published until the next inspection");
        *last_count = Some(now);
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

/// Output assembly of the VS series (scanner to camera), from its EDS.
const OUTPUT_INSTANCE: u8 = 101;
const EIP_PORT: u16 = 44818;
const SCAN_WAIT: Duration = Duration::from_secs(2);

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
    /// With --scan: the address to send ListIdentity to.
    #[arg(long)]
    host: Option<String>,

    /// Find EtherNet/IP devices: send ListIdentity to --host (default
    /// 255.255.255.255) and print every reply. Needs no mapping.
    #[arg(long, conflicts_with_all = ["watch", "send"])]
    scan: bool,

    /// Read the input assembly every poll interval and print a line each
    /// time a header bit or value changes, until Ctrl+C.
    #[arg(long, conflicts_with = "send")]
    watch: bool,

    /// Set one command bit in output assembly 101, wait for the camera's
    /// acknowledge in the input assembly, then clear the bit again. Asks for
    /// confirmation first.
    #[arg(long, value_enum)]
    send: Option<CameraCommand>,

    /// Program number for --send program-load.
    #[arg(long, requires = "send")]
    program: Option<u32>,

    /// Do not ask for confirmation before --send.
    #[arg(long, requires = "send")]
    yes: bool,
}

/// Command bits of the VS output assembly, from its EDS.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum CameraCommand {
    Trigger,
    Reset,
    Error0Clear,
    Error1Clear,
    GoRun,
    GoSetting,
    ProgramLoad,
}

impl CameraCommand {
    const ALL: [Self; 7] = [
        Self::Trigger,
        Self::Reset,
        Self::Error0Clear,
        Self::Error1Clear,
        Self::GoRun,
        Self::GoSetting,
        Self::ProgramLoad,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Trigger => "Trigger",
            Self::Reset => "Reset",
            Self::Error0Clear => "Error0 Clear",
            Self::Error1Clear => "Error1 Clear",
            Self::GoRun => "Go to Run",
            Self::GoSetting => "Go to Setting",
            Self::ProgramLoad => "Program Load Execute",
        }
    }

    /// (byte, bit) in the output assembly.
    fn bit(self) -> (usize, u8) {
        match self {
            Self::Trigger => (0, 0),
            Self::Reset => (1, 2),
            Self::Error0Clear => (2, 6),
            Self::Error1Clear => (2, 7),
            Self::GoRun => (2, 4),
            Self::GoSetting => (2, 5),
            Self::ProgramLoad => (3, 4),
        }
    }

    /// The header state that shows the camera acted on the command. `None`
    /// for Reset, which has no acknowledge bit in the EDS.
    fn ack(self) -> Option<&'static str> {
        match self {
            Self::Trigger => Some("trigger_ack=true"),
            Self::Reset => None,
            Self::Error0Clear => Some("error0=false"),
            Self::Error1Clear => Some("error1=false"),
            Self::GoRun => Some("run=true"),
            Self::GoSetting => Some("run=false"),
            Self::ProgramLoad => Some("program_load_complete=true"),
        }
    }

    fn acked(self, h: &Header) -> bool {
        match self {
            Self::Trigger => h.trigger_ack,
            Self::Reset => false,
            Self::Error0Clear => !h.error0,
            Self::Error1Clear => !h.error1,
            Self::GoRun => h.run,
            Self::GoSetting => !h.run,
            Self::ProgramLoad => h.program_load_complete,
        }
    }

    /// Whether the camera only carries out the command in Run Mode. In Setup
    /// Mode a VS-L160CX acknowledges these and then does nothing.
    fn needs_run(self) -> bool {
        matches!(self, Self::Trigger | Self::ProgramLoad)
    }
}

/// Timing of a command pulse.
#[derive(Debug, Clone, Copy)]
struct PulseTiming {
    /// Interval between input assembly reads while waiting for the ack.
    poll: Duration,
    /// Longest wait for the ack before the bit is cleared anyway.
    ack_timeout: Duration,
    /// How long a command without an ack bit stays set.
    hold: Duration,
    /// Longest wait for the result of the command after the bit is cleared.
    effect_timeout: Duration,
}

const PULSE_TIMING: PulseTiming = PulseTiming {
    poll: Duration::from_millis(20),
    ack_timeout: Duration::from_secs(5),
    hold: Duration::from_millis(200),
    effect_timeout: Duration::from_secs(2),
};

/// Read the input assembly once and print a hex dump and every message the
/// agent would publish for it, or run the --scan, --watch or --send mode.
/// Nothing is published to MQTT.
pub async fn diagnose(args: CameraArgs) -> Result<()> {
    if args.scan {
        return scan(args.host.as_deref().unwrap_or("255.255.255.255")).await;
    }
    match (args.send, args.program) {
        (Some(CameraCommand::ProgramLoad), None) => {
            bail!("--send program-load needs --program N")
        }
        (Some(cmd), Some(_)) if cmd != CameraCommand::ProgramLoad => {
            bail!("--program only applies to --send program-load")
        }
        _ => {}
    }

    let cam = mapped_camera(args.mapping, args.device, args.host)?;
    println!(
        "camera {} at {}:{}, assembly instance {}",
        cam.device_id, cam.host, cam.port, cam.instance
    );
    let mut session = Session::connect(&cam.host, cam.port, REQUEST_TIMEOUT).await?;
    println!("session handle {:#010x}", session.handle());

    if args.watch {
        return watch(&mut session, &cam).await;
    }
    if let Some(cmd) = args.send {
        return send(&mut session, &cam, cmd, args.program, args.yes).await;
    }
    read_once(&mut session, &cam).await
}

/// The camera to diagnose, from the mapping.
fn mapped_camera(
    mapping: Option<PathBuf>,
    device: Option<String>,
    host: Option<String>,
) -> Result<CameraDevice> {
    dotenvy::dotenv().ok();
    let path = mapping.unwrap_or_else(|| {
        std::env::var("MQTT_MAPPING_PATH")
            .unwrap_or_else(|_| "./mapping.json".to_string())
            .into()
    });
    let mapping = crate::settings::load_mapping(&path)?;
    let cameras = build(&mapping.base_topic, &mapping.devices)?;
    let mut cam = match device {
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
    if let Some(host) = host {
        cam.host = host;
    }
    Ok(cam)
}

async fn read_once(session: &mut Session, cam: &CameraDevice) -> Result<()> {
    let data = read_input(session, cam.instance).await?;
    println!("read {} bytes (offsets in decimal):", data.len());
    print!("{}", hex_dump(&data));
    let header = parse_header(&data)?;
    println!("messages the agent would publish for this inspection:");
    for (topic, body) in messages(cam, &header, &data)? {
        println!("  {topic}  {}", String::from_utf8_lossy(&body));
    }

    // Shows whether the output assembly is reachable with explicit messaging
    // at all, before anything is written with --send.
    match session
        .get_attribute_single(ASSEMBLY_CLASS, OUTPUT_INSTANCE, ASSEMBLY_DATA_ATTRIBUTE)
        .await?
    {
        Ok(out) => {
            println!(
                "output assembly {OUTPUT_INSTANCE}: {} bytes, first {}:",
                out.len(),
                out.len().min(16)
            );
            print!("{}", hex_dump(&out[..out.len().min(16)]));
        }
        Err(status) => println!("output assembly {OUTPUT_INSTANCE}: read refused, {status}"),
    }
    Ok(())
}

async fn read_input(session: &mut Session, instance: u8) -> Result<Vec<u8>> {
    session
        .get_attribute_single(ASSEMBLY_CLASS, instance, ASSEMBLY_DATA_ATTRIBUTE)
        .await?
        .map_err(|status| anyhow!("camera refused the read: {status}"))
}

async fn read_input_header(session: &mut Session, instance: u8) -> Result<Header> {
    parse_header(&read_input(session, instance).await?)
}

async fn scan(target: &str) -> Result<()> {
    println!(
        "sending ListIdentity to {target}:{EIP_PORT}, waiting {}s for replies",
        SCAN_WAIT.as_secs()
    );
    let replies = eip::list_identity(target, EIP_PORT, SCAN_WAIT).await?;
    for (from, reply) in &replies {
        match reply {
            Ok(id) => println!(
                "{:<15}  vendor {}  type {}  product {}  rev {}.{}  serial {:#010x}  status {:#06x}  {:?}",
                from.ip(),
                id.vendor_id,
                id.device_type,
                id.product_code,
                id.revision.0,
                id.revision.1,
                id.serial,
                id.status,
                id.product_name
            ),
            Err(e) => println!("{:<15}  unreadable reply: {e:#}", from.ip()),
        }
    }
    if replies.is_empty() {
        println!(
            "no replies. The PC must be on the camera's subnet. With several network \
             cards, scan the subnet broadcast address with --host (e.g. 192.168.10.255)."
        );
    } else {
        println!("{} device(s) replied", replies.len());
    }
    Ok(())
}

async fn watch(session: &mut Session, cam: &CameraDevice) -> Result<()> {
    println!(
        "watching assembly {} every {:?}, Ctrl+C to stop",
        cam.instance, cam.poll_interval
    );
    let started = Instant::now();
    let mut ticker = tokio::time::interval(cam.poll_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last: Option<Header> = None;
    loop {
        ticker.tick().await;
        let header = read_input_header(session, cam.instance).await?;
        let line = match &last {
            None => header_line(&header),
            Some(prev) => {
                let changes = header_changes(prev, &header);
                if changes.is_empty() {
                    continue;
                }
                changes.join("  ")
            }
        };
        println!("{:>9.3}s  {line}", started.elapsed().as_secs_f64());
        last = Some(header);
    }
}

/// Every header field as `key=value`.
fn header_line(h: &Header) -> String {
    header_object(h)
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Fields that differ, as `key=new (was old)`.
fn header_changes(old: &Header, new: &Header) -> Vec<String> {
    let old = header_object(old);
    header_object(new)
        .into_iter()
        .filter_map(|(k, v)| {
            let was = &old[&k];
            (*was != v).then(|| format!("{k}={v} (was {was})"))
        })
        .collect()
}

/// What a command writes: the output assembly with only its command bit set,
/// and the same assembly with no command bit set.
#[derive(Debug)]
struct SendPlan {
    cmd: CameraCommand,
    program: Option<u32>,
    set: Vec<u8>,
    clear: Vec<u8>,
    /// The output assembly could not be read: the frames start from zeros.
    base_read_error: Option<eip::CipStatus>,
    /// Command bits that are still set, because an earlier command was cut off
    /// before it cleared its bit.
    leftover: Vec<CameraCommand>,
    before: Header,
}

/// Read both assemblies and build the frames. Nothing is written.
async fn plan_send(
    session: &mut Session,
    input_instance: u8,
    cmd: CameraCommand,
    program: Option<u32>,
) -> Result<SendPlan> {
    let input = read_input(session, input_instance).await?;
    let before = parse_header(&input)?;
    // The frames start from the current output assembly so that the bits that
    // are settings (Trigger Disable, Result Handshake Enable, ...) keep their
    // value.
    let (base, base_read_error) = match session
        .get_attribute_single(ASSEMBLY_CLASS, OUTPUT_INSTANCE, ASSEMBLY_DATA_ATTRIBUTE)
        .await?
    {
        Ok(out) => (out, None),
        Err(status) => (vec![0; input.len()], Some(status)),
    };

    let (byte, bit) = cmd.bit();
    let needed = if cmd == CameraCommand::ProgramLoad {
        12
    } else {
        byte + 1
    };
    ensure!(
        base.len() >= needed,
        "output assembly is {} bytes, {} needs {needed}",
        base.len(),
        cmd.name()
    );
    let mut clear = base;
    let mut leftover = Vec::new();
    for other in CameraCommand::ALL {
        let (byte, bit) = other.bit();
        if let Some(b) = clear.get_mut(byte)
            && *b & (1 << bit) != 0
        {
            *b &= !(1 << bit);
            leftover.push(other);
        }
    }
    let mut set = clear.clone();
    set[byte] |= 1 << bit;
    if let Some(program) = program {
        set[8..12].copy_from_slice(&program.to_le_bytes());
    }
    Ok(SendPlan {
        cmd,
        program,
        set,
        clear,
        base_read_error,
        leftover,
        before,
    })
}

impl SendPlan {
    fn leftover_names(&self) -> String {
        let names: Vec<_> = self.leftover.iter().map(|c| c.name()).collect();
        names.join(", ")
    }

    /// Whether `now` shows the result of the command. `None` when the header
    /// has nothing to check beyond the ack.
    fn took_effect(&self, now: &Header) -> Option<bool> {
        match self.cmd {
            CameraCommand::Trigger => Some(now.total_count != self.before.total_count),
            CameraCommand::ProgramLoad => Some(Some(now.program) == self.program),
            _ => None,
        }
    }
}

#[derive(Debug)]
struct PulseReport {
    ack: AckOutcome,
    /// See [`SendPlan::took_effect`].
    effect: Option<bool>,
    after: Header,
}

#[derive(Debug, PartialEq, Eq)]
enum AckOutcome {
    Seen(Duration),
    TimedOut,
    /// The command has no ack bit; it was held for [`PulseTiming::hold`].
    Held,
}

/// Release leftover command bits, write the set frame, wait for the ack, then
/// write the clear frame. The clear frame is written even when waiting fails,
/// so the bit does not stay set. Then wait for the result of the command,
/// because an ack alone does not mean the camera carried it out.
async fn pulse(
    session: &mut Session,
    input_instance: u8,
    plan: &SendPlan,
    timing: PulseTiming,
) -> Result<PulseReport> {
    if !plan.leftover.is_empty() {
        release_leftover(session, input_instance, plan, timing)
            .await
            .with_context(|| format!("release leftover {}", plan.leftover_names()))?;
    }
    session
        .set_attribute_single(
            ASSEMBLY_CLASS,
            OUTPUT_INSTANCE,
            ASSEMBLY_DATA_ATTRIBUTE,
            &plan.set,
        )
        .await?
        .map_err(|status| anyhow!("camera refused the write, nothing changed: {status}"))?;

    let waited = wait_for_ack(session, input_instance, plan.cmd, timing).await;
    let cleared = session
        .set_attribute_single(
            ASSEMBLY_CLASS,
            OUTPUT_INSTANCE,
            ASSEMBLY_DATA_ATTRIBUTE,
            &plan.clear,
        )
        .await;
    let stuck = || {
        format!(
            "could not clear {} again, it may still be set in the camera",
            plan.cmd.name()
        )
    };
    cleared
        .with_context(stuck)?
        .map_err(|status| anyhow!("{}: {status}", stuck()))?;
    let ack = waited?;
    let started = Instant::now();
    loop {
        let after = read_input_header(session, input_instance).await?;
        let effect = plan.took_effect(&after);
        if effect != Some(false) || started.elapsed() >= timing.effect_timeout {
            return Ok(PulseReport { ack, effect, after });
        }
        tokio::time::sleep(timing.poll).await;
    }
}

/// The camera acts when a command bit goes from 0 to 1, so a bit that is still
/// set has to go to 0 first. Its ack has to go off as well, or it would be taken
/// for the ack of the new command.
async fn release_leftover(
    session: &mut Session,
    input_instance: u8,
    plan: &SendPlan,
    timing: PulseTiming,
) -> Result<()> {
    session
        .set_attribute_single(
            ASSEMBLY_CLASS,
            OUTPUT_INSTANCE,
            ASSEMBLY_DATA_ATTRIBUTE,
            &plan.clear,
        )
        .await?
        .map_err(|status| anyhow!("camera refused the write, nothing changed: {status}"))?;
    let started = Instant::now();
    tokio::time::sleep(timing.hold).await;
    loop {
        let header = read_input_header(session, input_instance).await?;
        if !header.trigger_ack && !header.program_load_complete {
            return Ok(());
        }
        ensure!(
            started.elapsed() < timing.ack_timeout,
            "the camera still acknowledges the earlier command after {:?}",
            timing.ack_timeout
        );
        tokio::time::sleep(timing.poll).await;
    }
}

async fn wait_for_ack(
    session: &mut Session,
    input_instance: u8,
    cmd: CameraCommand,
    timing: PulseTiming,
) -> Result<AckOutcome> {
    if cmd.ack().is_none() {
        tokio::time::sleep(timing.hold).await;
        return Ok(AckOutcome::Held);
    }
    let started = Instant::now();
    loop {
        let header = read_input_header(session, input_instance).await?;
        if cmd.acked(&header) {
            return Ok(AckOutcome::Seen(started.elapsed()));
        }
        if started.elapsed() >= timing.ack_timeout {
            return Ok(AckOutcome::TimedOut);
        }
        tokio::time::sleep(timing.poll).await;
    }
}

async fn send(
    session: &mut Session,
    cam: &CameraDevice,
    cmd: CameraCommand,
    program: Option<u32>,
    yes: bool,
) -> Result<()> {
    let plan = plan_send(session, cam.instance, cmd, program).await?;
    match &plan.base_read_error {
        None => println!(
            "output assembly {OUTPUT_INSTANCE}: {} bytes read, settings bits are kept",
            plan.set.len()
        ),
        Some(status) => println!(
            "output assembly {OUTPUT_INSTANCE}: read refused ({status}), writing {} zero bytes \
             (the input assembly size) with only the command bit set",
            plan.set.len()
        ),
    }
    println!("before: {}", header_line(&plan.before));
    if !plan.leftover.is_empty() {
        println!(
            "note: {} still set by an earlier command, cleared before this one",
            plan.leftover_names()
        );
    } else if let Some(ack) = cmd.ack()
        && cmd.acked(&plan.before)
    {
        println!("note: {ack} already holds before the command, so the ack shows nothing");
    }
    if cmd.needs_run() && !plan.before.run {
        println!(
            "warning: the camera is not in Run Mode (run=false). It may acknowledge {} without \
             doing it. Use --send go-run first.",
            cmd.name()
        );
    }

    let (byte, bit) = cmd.bit();
    let mut action = format!("set byte {byte} bit {bit} ({})", cmd.name());
    if let Some(program) = program {
        action.push_str(&format!(" with program number {program} at byte 8"));
    }
    match cmd.ack() {
        Some(ack) => action.push_str(&format!(
            ", wait up to {:?} for {ack}",
            PULSE_TIMING.ack_timeout
        )),
        None => action.push_str(&format!(", hold it {:?} (no ack bit)", PULSE_TIMING.hold)),
    }
    println!("{action}, then clear it. This acts on the running camera.");
    if !yes && !confirm("Continue? [y/N] ")? {
        println!("nothing written");
        return Ok(());
    }

    let report = pulse(session, cam.instance, &plan, PULSE_TIMING).await?;
    match report.ack {
        AckOutcome::Seen(t) => println!(
            "{} after {} ms, bit cleared again",
            cmd.ack().unwrap_or_default(),
            t.as_millis()
        ),
        AckOutcome::TimedOut => println!(
            "no {} within {:?}, bit cleared again",
            cmd.ack().unwrap_or_default(),
            PULSE_TIMING.ack_timeout
        ),
        AckOutcome::Held => println!("bit held and cleared again"),
    }
    if report.effect == Some(false) {
        match program {
            Some(program) => println!(
                "NOT done: program is {}, not {program}",
                report.after.program
            ),
            None => println!(
                "NOT done: total_count is still {}, no inspection was counted",
                report.after.total_count
            ),
        }
    }
    let changes = header_changes(&plan.before, &report.after);
    if changes.is_empty() {
        println!("header unchanged");
    } else {
        println!("header changes: {}", changes.join("  "));
    }
    Ok(())
}

fn confirm(prompt: &str) -> Result<bool> {
    print!("{prompt}");
    std::io::stdout().flush()?;
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer)?;
    Ok(matches!(answer.trim(), "y" | "Y" | "yes"))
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

    #[test]
    fn header_changes_lists_only_changed_fields() {
        let before = parse_header(&fixture()).unwrap();
        let mut after = before.clone();
        after.trigger_ack = true;
        after.total_count = 9;
        assert_eq!(
            header_changes(&before, &after),
            ["total_count=9 (was 8)", "trigger_ack=true (was false)"]
        );
        assert!(header_changes(&before, &before).is_empty());
        assert!(header_line(&before).contains("total_count=8"));
    }

    pub(super) const FAST: PulseTiming = PulseTiming {
        poll: Duration::from_millis(2),
        ack_timeout: Duration::from_millis(100),
        hold: Duration::from_millis(5),
        effect_timeout: Duration::from_millis(50),
    };

    /// Data of every Set_Attribute_Single the fake camera accepted.
    pub(super) type WriteLog = std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>>;

    /// A fake VS camera: assembly 100 is the fixture, assembly 101 starts as
    /// `output`. Writes to 101 are logged. With `acks`, Trigger and Program
    /// Load are acknowledged while their bit is set, but carried out only in
    /// Run Mode, as seen on a VS-L160CX. Go to Run and Go to Setting change
    /// the mode. A command is carried out when its bit goes from 0 to 1.
    pub(super) fn fake_camera(
        output: Option<Vec<u8>>,
        acks: bool,
        refuse_writes: bool,
        run: bool,
    ) -> (impl FnMut(&[u8]) -> Reply + Send + 'static, WriteLog) {
        let writes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = writes.clone();
        let mut input = fixture();
        if !run {
            input[2] &= !0x10;
        }
        if let Some(out) = output.as_ref().filter(|_| acks) {
            input[1] = out[0] & 1;
            input[3] = (input[3] & !0x10) | (out[3] & 0x10);
        }
        let mut output = output;
        let mut run = run;
        let device = move |req: &[u8]| {
            let (service, instance, data) = (req[0], req[5], &req[8..]);
            match (service, instance) {
                (0x0E, 100) => Reply::Data(input.clone()),
                (0x0E, 101) => match &output {
                    Some(out) => Reply::Data(out.clone()),
                    None => Reply::Status(0x05),
                },
                (0x10, 101) if refuse_writes => Reply::Status(0x0E),
                (0x10, 101) => {
                    log.lock().unwrap().push(data.to_vec());
                    let was = output.take().unwrap_or_else(|| vec![0; data.len()]);
                    let rises = |byte: usize, mask: u8| data[byte] & !was[byte] & mask != 0;
                    if acks {
                        if rises(2, 0x30) {
                            run = data[2] & 0x10 != 0;
                            input[2] = (input[2] & !0x10) | (data[2] & 0x10);
                        }
                        input[1] = data[0] & 1;
                        input[3] = (input[3] & !0x10) | (data[3] & 0x10);
                        if run && rises(0, 0x01) {
                            input[24] += 1;
                        }
                        if run && rises(3, 0x10) {
                            input[20..24].copy_from_slice(&data[8..12]);
                            input[24..28].fill(0);
                        }
                    }
                    output = Some(data.to_vec());
                    Reply::Data(vec![])
                }
                _ => Reply::Status(0x08),
            }
        };
        (device, writes)
    }

    async fn session_for(device: impl FnMut(&[u8]) -> Reply + Send + 'static) -> Session {
        let addr = test_server::spawn_device(device).await;
        Session::connect("127.0.0.1", addr.port(), Duration::from_secs(2))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn trigger_pulse_sets_waits_for_ack_and_clears() {
        // Trigger Disable (byte 1 bit 0) is set and must be kept.
        let mut output = vec![0u8; 32];
        output[1] = 0x01;
        let (device, writes) = fake_camera(Some(output.clone()), true, false, true);
        let mut s = session_for(device).await;

        let plan = plan_send(&mut s, 100, CameraCommand::Trigger, None)
            .await
            .unwrap();
        assert!(plan.base_read_error.is_none());
        assert!(plan.leftover.is_empty());
        let report = pulse(&mut s, 100, &plan, FAST).await.unwrap();
        assert!(matches!(report.ack, AckOutcome::Seen(_)));
        assert_eq!(report.effect, Some(true));
        assert_eq!(report.after.total_count, 9);
        assert!(!report.after.trigger_ack);

        let writes = writes.lock().unwrap();
        let mut set = output.clone();
        set[0] = 0x01;
        assert_eq!(*writes, [set, output]);
    }

    #[tokio::test]
    async fn pulse_clears_the_bit_when_no_ack_comes() {
        let (device, writes) = fake_camera(Some(vec![0; 32]), false, false, true);
        let mut s = session_for(device).await;
        let plan = plan_send(&mut s, 100, CameraCommand::Trigger, None)
            .await
            .unwrap();
        let report = pulse(&mut s, 100, &plan, FAST).await.unwrap();
        assert_eq!(report.ack, AckOutcome::TimedOut);
        let writes = writes.lock().unwrap();
        assert_eq!(writes.len(), 2);
        assert_eq!(writes[1], vec![0; 32]);
    }

    #[tokio::test]
    async fn ack_without_effect_is_reported_in_setup_mode() {
        for (cmd, program) in [
            (CameraCommand::Trigger, None),
            (CameraCommand::ProgramLoad, Some(1)),
        ] {
            for run in [false, true] {
                let (device, _) = fake_camera(Some(vec![0; 32]), true, false, run);
                let mut s = session_for(device).await;
                let plan = plan_send(&mut s, 100, cmd, program).await.unwrap();
                assert_eq!(plan.before.run, run);
                let report = pulse(&mut s, 100, &plan, FAST).await.unwrap();
                assert!(matches!(report.ack, AckOutcome::Seen(_)), "{cmd:?}");
                assert_eq!(report.effect, Some(run), "{cmd:?} run={run}");
            }
        }
    }

    #[tokio::test]
    async fn refused_write_writes_nothing_else() {
        let (device, writes) = fake_camera(Some(vec![0; 32]), true, true, true);
        let mut s = session_for(device).await;
        let plan = plan_send(&mut s, 100, CameraCommand::Trigger, None)
            .await
            .unwrap();
        let err = pulse(&mut s, 100, &plan, FAST).await.unwrap_err();
        assert!(format!("{err:#}").contains("nothing changed"), "{err:#}");
        assert!(writes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn program_load_frame_and_unreadable_output_assembly() {
        // Assembly 101 cannot be read: the frames start from zeros of the
        // input assembly size.
        let (device, _) = fake_camera(None, false, false, true);
        let mut s = session_for(device).await;
        let plan = plan_send(&mut s, 100, CameraCommand::ProgramLoad, Some(3))
            .await
            .unwrap();
        assert_eq!(plan.base_read_error.as_ref().unwrap().general, 0x05);
        assert_eq!(plan.set.len(), 496);
        assert_eq!(plan.set[3], 0x10);
        assert_eq!(plan.set[8..12], 3u32.to_le_bytes());
        assert_eq!(plan.clear, vec![0; 496]);
    }

    #[tokio::test]
    async fn bits_left_by_an_interrupted_command_are_released_first() {
        // Trigger and Program Load are still set. Trigger Disable is a setting
        // and must be kept.
        let mut left = vec![0u8; 32];
        left[0] = 0x01;
        left[1] = 0x01;
        left[3] = 0x10;
        let mut released = vec![0u8; 32];
        released[1] = 0x01;

        for (cmd, program) in [
            (CameraCommand::Trigger, None),
            (CameraCommand::ProgramLoad, Some(3)),
        ] {
            let (device, writes) = fake_camera(Some(left.clone()), true, false, true);
            let mut s = session_for(device).await;
            let plan = plan_send(&mut s, 100, cmd, program).await.unwrap();
            let report = pulse(&mut s, 100, &plan, FAST).await.unwrap();
            assert!(matches!(report.ack, AckOutcome::Seen(_)), "{cmd:?}");
            assert_eq!(report.effect, Some(true), "{cmd:?}");

            let (byte, bit) = cmd.bit();
            let mut set = released.clone();
            set[byte] |= 1 << bit;
            if let Some(program) = program {
                set[8..12].copy_from_slice(&u32::to_le_bytes(program));
            }
            let writes = writes.lock().unwrap();
            assert_eq!(
                *writes,
                [released.clone(), set, released.clone()],
                "{cmd:?}"
            );
        }
    }

    #[tokio::test]
    async fn release_fails_while_the_old_ack_stays_on() {
        let mut input = fixture();
        input[1] = 1; // Trigger Ack never goes off
        let mut output = vec![0u8; 32];
        output[0] = 1;
        let writes = std::sync::Arc::new(std::sync::Mutex::new(0));
        let count = writes.clone();
        let mut s = session_for(move |req: &[u8]| match (req[0], req[5]) {
            (0x0E, 100) => Reply::Data(input.clone()),
            (0x0E, _) => Reply::Data(output.clone()),
            _ => {
                *count.lock().unwrap() += 1;
                Reply::Data(vec![])
            }
        })
        .await;
        let plan = plan_send(&mut s, 100, CameraCommand::Trigger, None)
            .await
            .unwrap();
        assert_eq!(plan.leftover, [CameraCommand::Trigger]);
        let err = pulse(&mut s, 100, &plan, FAST).await.unwrap_err();
        assert!(format!("{err:#}").contains("still acknowledges"), "{err:#}");
        // Only the release was written, not the new command.
        assert_eq!(*writes.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn reset_is_held_without_ack() {
        let (device, writes) = fake_camera(Some(vec![0; 32]), false, false, true);
        let mut s = session_for(device).await;
        let plan = plan_send(&mut s, 100, CameraCommand::Reset, None)
            .await
            .unwrap();
        let report = pulse(&mut s, 100, &plan, FAST).await.unwrap();
        assert_eq!(report.ack, AckOutcome::Held);
        assert_eq!(report.effect, None);
        assert_eq!(writes.lock().unwrap()[0][1], 0x04);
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
            commands: vec![],
            result_topic: "acme/site/area2/vision_1/command/result".into(),
            gate_field: "acme/site/area2/vision_1".into(),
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

    #[tokio::test]
    async fn count_reset_publishes_only_from_the_next_inspection() {
        let entry = camera_entry_with(r#"{ "instance": 100 }"#, MONITORING);
        let cam = build("acme/site", &[entry]).unwrap().remove(0);
        let (tx, rx) = flume::bounded(16);
        let client = AsyncClient::from_senders(tx);
        let mut last = Some(5);

        // (Total Count, messages expected for it)
        for (count, expected) in [(0, 0), (0, 0), (1, cam.values.len())] {
            let data = fixture_with_count(count);
            publish_if_changed(&client, &cam, QoS::AtMostOnce, &data, &mut last)
                .await
                .unwrap();
            assert_eq!(rx.drain().count(), expected, "count {count}");
            assert_eq!(last, Some(count));
        }

        // An inspection already ran between the reset and this read.
        last = Some(5);
        let data = fixture_with_count(1);
        publish_if_changed(&client, &cam, QoS::AtMostOnce, &data, &mut last)
            .await
            .unwrap();
        assert_eq!(rx.drain().count(), cam.values.len());
    }
}
