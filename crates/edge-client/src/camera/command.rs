//! Camera commands from MQTT.
//!
//! `control[]` and `set[]` entries of a camera with a `camera_command` are
//! subscribed to on their exact topic. For each message:
//! 1. Retained messages are dropped: the broker sends them again on every
//!    subscribe, so an old command would run after each reconnect.
//! 2. The control gate is checked, for `set[]` too: loading a program changes
//!    what the camera inspects and clears Total Count.
//! 3. The command bit is pulsed in the output assembly, as `camera --send` does.
//! 4. The outcome is published to `{base}/{location}/{name}/command/result`.
//!    The camera's acknowledge alone does not count as done.
//!
//! Commands run one at a time, each on its own EtherNet/IP session, so polling
//! continues during a command and a command for an unreachable camera fails
//! instead of waiting for it to come back.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use rumqttc::{AsyncClient, Publish, QoS};
use serde::Serialize;
use tokio::sync::mpsc;
use tracing::{info, warn};

use super::{
    AckOutcome, CameraCommand, CameraDevice, Header, PULSE_TIMING, PulseTiming, REQUEST_TIMEOUT,
    plan_send, pulse,
};
use crate::control_gate::ControlGate;
use crate::control_subscriber::parse_bool_payload;
use crate::eip::Session;
use crate::settings::ControlGateSettings;
use crate::shared::{CameraCommandKind, DataType, DeviceEntry, Param};

const RESULT_TOPIC: &str = "command/result";
const QUEUE_CAP: usize = 16;

/// A command that waited longer than this behind other commands is not run.
const MAX_QUEUE_WAIT: Duration = Duration::from_secs(5);

/// One `control[]` or `set[]` entry of a camera.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandTopic {
    pub key: String,
    /// Full MQTT topic.
    pub topic: String,
    pub kind: CameraCommandKind,
}

/// Resolve and check the `control[]` and `set[]` entries of a camera.
pub(super) fn command_topics(base_topic: &str, d: &DeviceEntry) -> Result<Vec<CommandTopic>> {
    let mut seen = HashSet::new();
    let control = d.control.iter().map(|p| ("control", p));
    let set = d.set.iter().map(|p| ("set", p));
    control
        .chain(set)
        .map(|(section, p)| {
            let kind =
                command_kind(section, p).with_context(|| format!("{section} {:?}", p.key))?;
            ensure!(
                seen.insert(&p.topic),
                "duplicate command topic {:?}",
                p.topic
            );
            Ok(CommandTopic {
                key: p.key.clone(),
                topic: format!("{base_topic}/{}/{}/{}", d.location, d.name, p.topic),
                kind,
            })
        })
        .collect()
}

fn command_kind(section: &str, p: &Param) -> Result<CameraCommandKind> {
    let kind = p
        .camera_command
        .context("needs \"camera_command\" (trigger, run or program)")?;
    let (want_section, want_type) = match kind {
        CameraCommandKind::Trigger | CameraCommandKind::Run => ("control", DataType::Boolean),
        CameraCommandKind::Program => ("set", DataType::Integer),
    };
    ensure!(
        section == want_section && p.data_type == want_type,
        "this camera_command belongs in {want_section}[] with type {want_type:?}"
    );
    ensure!(
        p.topic
            .strip_prefix(section)
            .is_some_and(|t| t.starts_with('/')),
        "topic must start with \"{section}/\", got {:?}",
        p.topic
    );
    Ok(kind)
}

pub(super) fn result_topic(base_topic: &str, d: &DeviceEntry) -> String {
    format!("{base_topic}/{}/{}/{RESULT_TOPIC}", d.location, d.name)
}

/// The camera command for a payload, with the program number for Program Load.
fn parse_command(kind: CameraCommandKind, payload: &[u8]) -> Result<(CameraCommand, Option<u32>)> {
    match kind {
        CameraCommandKind::Trigger => {
            ensure!(parse_bool_payload(payload)?, "trigger only takes 1");
            Ok((CameraCommand::Trigger, None))
        }
        CameraCommandKind::Run => Ok(if parse_bool_payload(payload)? {
            (CameraCommand::GoRun, None)
        } else {
            (CameraCommand::GoSetting, None)
        }),
        CameraCommandKind::Program => {
            let text = std::str::from_utf8(payload).context("payload not utf-8")?;
            let program = text
                .trim()
                .parse()
                .with_context(|| format!("invalid program number {:?}", text.trim()))?;
            Ok((CameraCommand::ProgramLoad, Some(program)))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Done,
    /// The camera was reached but did not carry the command out.
    NotDone,
    /// Refused by the control gate.
    Denied,
    /// Bad payload, expired, or the camera could not be reached or written.
    Error,
}

#[derive(Debug)]
struct Outcome {
    status: Status,
    detail: Option<String>,
    /// Camera state after the command, if it was read.
    header: Option<Header>,
}

impl Outcome {
    fn without_camera(status: Status, detail: String) -> Self {
        Self {
            status,
            detail: Some(detail),
            header: None,
        }
    }
}

/// Payload of the result topic.
#[derive(Serialize)]
struct ResultPayload<'a> {
    key: &'a str,
    value: &'a str,
    status: Status,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<&'a str>,
    #[serde(flatten)]
    camera: Option<CameraState>,
}

#[derive(Serialize)]
struct CameraState {
    run: bool,
    program: u32,
    total_count: u32,
}

/// Connect to the camera and carry out one command.
async fn execute(
    cam: &CameraDevice,
    cmd: CameraCommand,
    program: Option<u32>,
    timing: PulseTiming,
) -> Result<Outcome> {
    let mut session = Session::connect(&cam.host, cam.port, REQUEST_TIMEOUT).await?;
    let plan = plan_send(&mut session, cam.instance, cmd, program).await?;

    if cmd.needs_run() && !plan.before.run {
        return Ok(Outcome {
            status: Status::NotDone,
            detail: Some("camera is in Setup Mode (run=false), nothing written".into()),
            header: Some(plan.before),
        });
    }
    // Loading the program that is already active would only clear Total Count.
    let already = match cmd {
        CameraCommand::GoRun | CameraCommand::GoSetting => cmd.acked(&plan.before),
        CameraCommand::ProgramLoad => program == Some(plan.before.program),
        _ => false,
    };
    if already {
        return Ok(Outcome {
            status: Status::Done,
            detail: Some("already in this state, nothing written".into()),
            header: Some(plan.before),
        });
    }

    if !plan.leftover.is_empty() {
        warn!(
            device_id = %cam.device_id,
            bits = %plan.leftover_names(),
            "camera command bits still set by an earlier command, clearing them first"
        );
    }
    let report = pulse(&mut session, cam.instance, &plan, timing).await?;
    let problem = if report.ack == AckOutcome::TimedOut {
        Some(format!(
            "no {} within {:?}",
            cmd.ack().unwrap_or("acknowledge"),
            timing.ack_timeout
        ))
    } else if report.effect == Some(false) {
        Some("acknowledged but not carried out".into())
    } else {
        None
    };
    Ok(Outcome {
        status: if problem.is_some() {
            Status::NotDone
        } else {
            Status::Done
        },
        detail: problem,
        header: Some(report.after),
    })
}

struct Message {
    publish: Publish,
    received: Instant,
}

/// Where `mqtt::drive_eventloop` hands over camera commands.
pub struct CommandInbox {
    topics: HashSet<String>,
    messages: mpsc::Sender<Message>,
    connack: mpsc::Sender<()>,
}

impl CommandInbox {
    pub fn accepts(&self, topic: &str) -> bool {
        self.topics.contains(topic)
    }

    /// Does not block: the event loop must keep running during a command.
    pub fn forward(&self, publish: Publish) {
        let message = Message {
            publish,
            received: Instant::now(),
        };
        if let Err(e) = self.messages.try_send(message) {
            warn!("camera command queue full or closed, dropping message: {e}");
        }
    }

    /// Signal a ConnAck. A signal that is still pending covers this one.
    pub fn connected(&self) {
        let _ = self.connack.try_send(());
    }
}

/// Runs the commands that arrive through the matching [`CommandInbox`].
pub struct CommandTask {
    /// Only cameras that take commands.
    cameras: Vec<CameraDevice>,
    messages: mpsc::Receiver<Message>,
    connack: mpsc::Receiver<()>,
    timing: PulseTiming,
}

pub fn command_channel(cameras: &[CameraDevice]) -> (CommandInbox, CommandTask) {
    let cameras: Vec<_> = cameras
        .iter()
        .filter(|c| !c.commands.is_empty())
        .cloned()
        .collect();
    let topics = cameras
        .iter()
        .flat_map(|c| &c.commands)
        .map(|c| c.topic.clone())
        .collect();
    let (message_tx, message_rx) = mpsc::channel(QUEUE_CAP);
    let (connack_tx, connack_rx) = mpsc::channel(1);
    (
        CommandInbox {
            topics,
            messages: message_tx,
            connack: connack_tx,
        },
        CommandTask {
            cameras,
            messages: message_rx,
            connack: connack_rx,
            timing: PULSE_TIMING,
        },
    )
}

impl CommandTask {
    /// Stays pending when no camera takes commands.
    pub async fn run(mut self, client: AsyncClient, gate: ControlGateSettings, qos: QoS) {
        if self.cameras.is_empty() {
            return std::future::pending().await;
        }
        let mut gate = ControlGate::connect(gate.url.as_deref(), gate.hash_key).await;
        loop {
            tokio::select! {
                biased;
                connack = self.connack.recv() => match connack {
                    Some(()) => self.subscribe(&client).await,
                    None => return,
                },
                message = self.messages.recv() => match message {
                    Some(m) => self.handle(&client, &mut gate, qos, m).await,
                    None => return,
                },
            }
        }
    }

    async fn subscribe(&self, client: &AsyncClient) {
        for c in self.cameras.iter().flat_map(|c| &c.commands) {
            // QoS 0: a QoS 1 redelivery would trigger the camera twice. A lost
            // command shows up as a missing result.
            match client.subscribe(&c.topic, QoS::AtMostOnce).await {
                Ok(()) => info!(topic = %c.topic, "camera command subscribed"),
                Err(e) => warn!(topic = %c.topic, "camera command subscribe failed: {e:#}"),
            }
        }
    }

    async fn handle(&self, client: &AsyncClient, gate: &mut ControlGate, qos: QoS, m: Message) {
        let topic = &m.publish.topic;
        let Some((cam, command)) = self.cameras.iter().find_map(|cam| {
            let command = cam.commands.iter().find(|c| c.topic == *topic)?;
            Some((cam, command))
        }) else {
            return;
        };
        if m.publish.retain {
            warn!(%topic, "camera command ignored: the message is retained, publish it without retain");
            return;
        }

        let outcome = self
            .authorize_and_execute(cam, command, gate, &m)
            .await
            .unwrap_or_else(|e| Outcome::without_camera(Status::Error, format!("{e:#}")));
        let value = String::from_utf8_lossy(&m.publish.payload);
        info!(
            device_id = %cam.device_id,
            key = %command.key,
            %value,
            status = ?outcome.status,
            detail = outcome.detail.as_deref().unwrap_or_default(),
            "camera command"
        );

        let payload = ResultPayload {
            key: &command.key,
            value: &value,
            status: outcome.status,
            detail: outcome.detail.as_deref(),
            camera: outcome.header.map(|h| CameraState {
                run: h.run,
                program: h.program,
                total_count: h.total_count,
            }),
        };
        let sent = match serde_json::to_vec(&payload) {
            Ok(body) => client
                .publish(&cam.result_topic, qos, false, body)
                .await
                .context("MQTT publish"),
            Err(e) => Err(e.into()),
        };
        if let Err(e) = sent {
            warn!(topic = %cam.result_topic, "camera command result not published: {e:#}");
        }
    }

    async fn authorize_and_execute(
        &self,
        cam: &CameraDevice,
        command: &CommandTopic,
        gate: &mut ControlGate,
        m: &Message,
    ) -> Result<Outcome> {
        let (cmd, program) = parse_command(command.kind, &m.publish.payload)?;
        let waited = m.received.elapsed();
        if waited > MAX_QUEUE_WAIT {
            bail!("waited {waited:.1?} behind other commands, not run");
        }
        if !gate.is_granted(&cam.gate_field).await {
            return Ok(Outcome::without_camera(
                Status::Denied,
                format!("control gate: global and {} must be 1", cam.gate_field),
            ));
        }
        execute(cam, cmd, program, self.timing).await
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{FAST, WriteLog, fake_camera};
    use super::*;
    use crate::camera::build;
    use crate::eip::test_server;
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const MACHINE: &str = "acme/site/area2/vision_1";

    const CONTROL: &str = r#"[
        { "key": "control_trigger", "label": "Trigger", "topic": "control/trigger",
          "type": "boolean", "camera_command": "trigger" },
        { "key": "control_run", "label": "Run Mode", "topic": "control/run",
          "type": "boolean", "camera_command": "run" }
    ]"#;
    const SET: &str = r#"[
        { "key": "set_program", "label": "Program", "topic": "set/program",
          "type": "integer", "camera_command": "program" }
    ]"#;

    fn entry(port: u16, control: &str, set: &str) -> DeviceEntry {
        serde_json::from_str(&format!(
            r#"{{
                "device_type": "camera", "device_id": "cam1",
                "location": "area2", "name": "vision_1",
                "connection": {{ "type": "ethernet_ip", "host": "127.0.0.1", "port": {port} }},
                "camera": {{ "instance": 100, "topic": "result" }},
                "control": {control}, "set": {set}
            }}"#
        ))
        .unwrap()
    }

    fn camera(port: u16) -> CameraDevice {
        build("acme/site", &[entry(port, CONTROL, SET)])
            .unwrap()
            .remove(0)
    }

    async fn camera_in_mode(run: bool) -> (CameraDevice, WriteLog) {
        let (device, writes) = fake_camera(Some(vec![0; 32]), true, false, run);
        let addr = test_server::spawn_device(device).await;
        (camera(addr.port()), writes)
    }

    #[test]
    fn build_resolves_command_topics() {
        let cam = camera(44818);
        let got: Vec<_> = cam
            .commands
            .iter()
            .map(|c| (c.topic.as_str(), c.kind))
            .collect();
        assert_eq!(
            got,
            [
                (
                    "acme/site/area2/vision_1/control/trigger",
                    CameraCommandKind::Trigger
                ),
                (
                    "acme/site/area2/vision_1/control/run",
                    CameraCommandKind::Run
                ),
                (
                    "acme/site/area2/vision_1/set/program",
                    CameraCommandKind::Program
                ),
            ]
        );
        assert_eq!(cam.gate_field, MACHINE);
        assert_eq!(cam.result_topic, format!("{MACHINE}/command/result"));
    }

    #[test]
    fn build_rejects_bad_command_entries() {
        let trigger = |topic: &str, kind: &str, command: &str| {
            format!(
                r#"[{{ "key": "k", "label": "l", "topic": "{topic}", "type": "{kind}"{command} }}]"#
            )
        };
        let cmd = r#", "camera_command": "trigger""#;
        for (control, set, expected) in [
            (
                trigger("control/trigger", "boolean", ""),
                "[]".into(),
                "needs \"camera_command\"",
            ),
            (
                trigger("control/trigger", "integer", cmd),
                "[]".into(),
                "belongs in control[]",
            ),
            (
                "[]".into(),
                trigger("set/trigger", "boolean", cmd),
                "belongs in control[]",
            ),
            (
                trigger("cmd/trigger", "boolean", cmd),
                "[]".into(),
                "must start with \"control/\"",
            ),
        ] {
            let err = build("acme/site", &[entry(44818, &control, &set)]).unwrap_err();
            assert!(format!("{err:#}").contains(expected), "{err:#}");
        }
    }

    #[test]
    fn build_rejects_commands_on_a_shared_machine() {
        let mut other = entry(44818, "[]", "[]");
        other.device_id = "cam2".into();
        let err = build("acme/site", &[entry(44818, CONTROL, SET), other.clone()]).unwrap_err();
        assert!(format!("{err:#}").contains("cannot share"), "{err:#}");
        // Without commands sharing is still allowed.
        assert!(build("acme/site", &[entry(44818, "[]", "[]"), other]).is_ok());
    }

    #[test]
    fn parse_command_cases() {
        use CameraCommandKind::{Program, Run, Trigger};
        let ok = |kind, payload: &str| parse_command(kind, payload.as_bytes()).unwrap();
        assert_eq!(ok(Trigger, "1"), (CameraCommand::Trigger, None));
        assert_eq!(ok(Run, "true"), (CameraCommand::GoRun, None));
        assert_eq!(ok(Run, "0"), (CameraCommand::GoSetting, None));
        assert_eq!(ok(Program, " 3 "), (CameraCommand::ProgramLoad, Some(3)));
        for (kind, payload) in [
            (Trigger, "0"),
            (Trigger, ""),
            (Run, "2"),
            (Program, "-1"),
            (Program, "1.5"),
            (Program, "4294967296"),
        ] {
            assert!(
                parse_command(kind, payload.as_bytes()).is_err(),
                "{payload:?}"
            );
        }
    }

    #[tokio::test]
    async fn execute_in_run_mode() {
        let (cam, writes) = camera_in_mode(true).await;
        let out = execute(&cam, CameraCommand::Trigger, None, FAST)
            .await
            .unwrap();
        assert_eq!((out.status, &out.detail), (Status::Done, &None));
        assert_eq!(out.header.unwrap().total_count, 9);

        let out = execute(&cam, CameraCommand::ProgramLoad, Some(3), FAST)
            .await
            .unwrap();
        assert_eq!(out.status, Status::Done);
        assert_eq!(out.header.unwrap().program, 3);
        assert_eq!(writes.lock().unwrap().len(), 4);

        // The program is active and the camera is in Run Mode: nothing to write.
        for (cmd, program) in [
            (CameraCommand::ProgramLoad, Some(3)),
            (CameraCommand::GoRun, None),
        ] {
            let out = execute(&cam, cmd, program, FAST).await.unwrap();
            assert_eq!(out.status, Status::Done);
            assert_eq!(writes.lock().unwrap().len(), 4, "{cmd:?}");
        }

        let out = execute(&cam, CameraCommand::GoSetting, None, FAST)
            .await
            .unwrap();
        assert_eq!(out.status, Status::Done);
        assert!(!out.header.unwrap().run);
    }

    #[tokio::test]
    async fn execute_in_setup_mode_writes_only_go_run() {
        let (cam, writes) = camera_in_mode(false).await;
        for (cmd, program) in [
            (CameraCommand::Trigger, None),
            (CameraCommand::ProgramLoad, Some(3)),
        ] {
            let out = execute(&cam, cmd, program, FAST).await.unwrap();
            assert_eq!(out.status, Status::NotDone, "{cmd:?}");
        }
        assert!(writes.lock().unwrap().is_empty());

        let out = execute(&cam, CameraCommand::GoRun, None, FAST)
            .await
            .unwrap();
        assert_eq!(out.status, Status::Done);
        assert!(out.header.unwrap().run);
    }

    #[tokio::test]
    async fn execute_works_after_an_interrupted_command() {
        let mut output = vec![0; 32];
        output[0] = 0x01; // Trigger left set
        let (device, writes) = fake_camera(Some(output), true, false, true);
        let addr = test_server::spawn_device(device).await;
        let out = execute(&camera(addr.port()), CameraCommand::Trigger, None, FAST)
            .await
            .unwrap();
        assert_eq!(out.status, Status::Done);
        assert_eq!(out.header.unwrap().total_count, 9);
        assert_eq!(writes.lock().unwrap().last().unwrap()[0], 0);
    }

    #[tokio::test]
    async fn execute_without_ack_is_not_done() {
        let (device, _) = fake_camera(Some(vec![0; 32]), false, false, true);
        let addr = test_server::spawn_device(device).await;
        let out = execute(&camera(addr.port()), CameraCommand::Trigger, None, FAST)
            .await
            .unwrap();
        assert_eq!(out.status, Status::NotDone);
        assert!(out.detail.unwrap().contains("no trigger_ack=true"));
    }

    /// A Valkey stand-in that answers HGETALL with both flags set for
    /// [`MACHINE`] and every other command with OK.
    async fn fake_valkey() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    while let Ok(n @ 1..) = stream.read(&mut buf).await {
                        let text = String::from_utf8_lossy(&buf[..n]).into_owned();
                        // Each RESP command starts with a line "*<arg count>".
                        let mut reply = String::new();
                        for command in text.split('*').filter(|c| !c.is_empty()) {
                            if command.contains("HGETALL") {
                                reply.push_str(&format!(
                                    "*4\r\n$6\r\nglobal\r\n$1\r\n1\r\n${}\r\n{MACHINE}\r\n$1\r\n1\r\n",
                                    MACHINE.len()
                                ));
                            } else {
                                reply.push_str("+OK\r\n");
                            }
                        }
                        if stream.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        url
    }

    struct Agent {
        inbox: CommandInbox,
        requests: flume::Receiver<rumqttc::Request>,
    }

    impl Agent {
        fn start(cam: CameraDevice, gate_url: Option<String>) -> Self {
            let (inbox, mut task) = command_channel(&[cam]);
            task.timing = FAST;
            let (tx, requests) = flume::bounded(16);
            let gate = ControlGateSettings {
                url: gate_url,
                hash_key: "control".into(),
            };
            tokio::spawn(task.run(AsyncClient::from_senders(tx), gate, QoS::AtLeastOnce));
            Self { inbox, requests }
        }

        fn send(&self, topic: &str, payload: &str, retain: bool) {
            let mut p = Publish::new(format!("{MACHINE}/{topic}"), QoS::AtMostOnce, payload);
            p.retain = retain;
            assert!(self.inbox.accepts(&p.topic));
            self.inbox.forward(p);
        }

        async fn next(&self) -> rumqttc::Request {
            tokio::time::timeout(Duration::from_secs(5), self.requests.recv_async())
                .await
                .expect("request within 5s")
                .expect("channel open")
        }

        async fn result(&self) -> Value {
            let rumqttc::Request::Publish(p) = self.next().await else {
                panic!("expected a publish");
            };
            assert_eq!(p.topic, format!("{MACHINE}/command/result"));
            assert!(!p.retain);
            serde_json::from_slice(&p.payload).unwrap()
        }
    }

    #[tokio::test]
    async fn granted_commands_reach_the_camera_and_publish_results() {
        let (cam, writes) = camera_in_mode(true).await;
        let agent = Agent::start(cam, Some(fake_valkey().await));
        assert!(!agent.inbox.accepts(&format!("{MACHINE}/control/other")));

        // Subscribes again on every ConnAck.
        for _ in 0..2 {
            agent.inbox.connected();
            for _ in 0..3 {
                assert!(matches!(agent.next().await, rumqttc::Request::Subscribe(_)));
            }
        }

        // The retained trigger has no result and writes nothing.
        agent.send("control/trigger", "1", true);
        agent.send("control/trigger", "1", false);
        assert_eq!(
            agent.result().await,
            json!({ "key": "control_trigger", "value": "1", "status": "done",
                    "run": true, "program": 2, "total_count": 9 })
        );
        assert_eq!(writes.lock().unwrap().len(), 2);

        agent.send("set/program", "3", false);
        let result = agent.result().await;
        assert_eq!(
            (
                &result["status"],
                &result["program"],
                &result["total_count"]
            ),
            (&json!("done"), &json!(3), &json!(0))
        );

        agent.send("set/program", "abc", false);
        let result = agent.result().await;
        assert_eq!(result["status"], "error");
        assert!(result.get("run").is_none());
    }

    #[tokio::test]
    async fn closed_gate_denies_control_and_set() {
        let (cam, writes) = camera_in_mode(true).await;
        let agent = Agent::start(cam, None);
        for (topic, payload) in [("control/trigger", "1"), ("set/program", "3")] {
            agent.send(topic, payload, false);
            assert_eq!(agent.result().await["status"], "denied", "{topic}");
        }
        assert!(writes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn expired_command_and_unreachable_camera_are_errors() {
        let (cam, writes) = camera_in_mode(true).await;
        let agent = Agent::start(cam, Some(fake_valkey().await));
        let old = Message {
            publish: Publish::new(format!("{MACHINE}/control/trigger"), QoS::AtMostOnce, "1"),
            received: Instant::now() - MAX_QUEUE_WAIT - Duration::from_secs(1),
        };
        agent.inbox.messages.try_send(old).ok().unwrap();
        let result = agent.result().await;
        assert_eq!(result["status"], "error");
        assert!(result["detail"].as_str().unwrap().contains("not run"));
        assert!(writes.lock().unwrap().is_empty());

        // Bind and drop to get a port nothing listens on.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let agent = Agent::start(camera(port), Some(fake_valkey().await));
        agent.send("control/trigger", "1", false);
        assert_eq!(agent.result().await["status"], "error");
    }
}
