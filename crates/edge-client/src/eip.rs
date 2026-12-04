//! Minimal EtherNet/IP client for explicit messaging.
//!
//! A [`Session`] opens a TCP connection, registers an encapsulation session
//! (RegisterSession) and then sends unconnected (UCMM) CIP requests with
//! SendRRData. Requests carry no route path, so they reach only the device at
//! the other end of the TCP connection, not a device behind it.
//!
//! Only Get_Attribute_Single is implemented. Implicit I/O (Forward Open) is not.

use std::fmt;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const CMD_REGISTER_SESSION: u16 = 0x0065;
const CMD_SEND_RR_DATA: u16 = 0x006F;
const HEADER_LEN: usize = 24;

const ITEM_NULL_ADDRESS: u16 = 0x0000;
const ITEM_UNCONNECTED_DATA: u16 = 0x00B2;

const SERVICE_GET_ATTRIBUTE_SINGLE: u8 = 0x0E;
const REPLY_FLAG: u8 = 0x80;

/// Encapsulation-level timeout in SendRRData. Left at 0: the deadline for a
/// request is enforced on our side by [`Session`]'s timeout.
const RR_DATA_TIMEOUT: u16 = 0;

/// A CIP error reply: the device understood the request and refused it. The
/// session is still usable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CipStatus {
    pub general: u8,
    pub additional: Vec<u16>,
}

impl fmt::Display for CipStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CIP general status {:#04x}", self.general)?;
        if !self.additional.is_empty() {
            write!(f, ", additional status {:04x?}", self.additional)?;
        }
        Ok(())
    }
}

/// An open TCP connection with a registered encapsulation session.
pub struct Session {
    stream: TcpStream,
    handle: u32,
    timeout: Duration,
}

impl Session {
    /// Connect and register a session. `timeout` applies to the TCP connect and
    /// to every request/reply exchange afterwards.
    pub async fn connect(host: &str, port: u16, timeout: Duration) -> Result<Self> {
        let stream = tokio::time::timeout(timeout, TcpStream::connect((host, port)))
            .await
            .with_context(|| format!("connect {host}:{port}: timed out"))?
            .with_context(|| format!("connect {host}:{port}"))?;
        let mut session = Self {
            stream,
            handle: 0,
            timeout,
        };
        let (header, _) = session
            .exchange(&register_session_frame())
            .await
            .context("RegisterSession")?;
        check_reply_header(&header, CMD_REGISTER_SESSION).context("RegisterSession")?;
        session.handle = header.session;
        Ok(session)
    }

    /// Session handle assigned by the device.
    pub fn handle(&self) -> u32 {
        self.handle
    }

    /// Read one attribute with an unconnected Get_Attribute_Single.
    ///
    /// The outer `Err` is a transport or framing error: drop the session and
    /// connect again. The inner `Err` is a CIP error reply from the device.
    pub async fn get_attribute_single(
        &mut self,
        class: u8,
        instance: u8,
        attribute: u8,
    ) -> Result<Result<Vec<u8>, CipStatus>> {
        let request = get_attribute_single_request(class, instance, attribute);
        let (header, payload) = self
            .exchange(&send_rr_data_frame(self.handle, &request))
            .await
            .context("SendRRData")?;
        check_reply_header(&header, CMD_SEND_RR_DATA).context("SendRRData")?;
        let message = unconnected_data(&payload)?;
        Ok(cip_reply(message, SERVICE_GET_ATTRIBUTE_SINGLE)?.map(<[u8]>::to_vec))
    }

    /// Write one frame and read one reply (header plus `length` bytes of payload).
    async fn exchange(&mut self, frame: &[u8]) -> Result<(Header, Vec<u8>)> {
        let timeout = self.timeout;
        let stream = &mut self.stream;
        let io = async {
            stream.write_all(frame).await?;
            let header = read_frame_header(stream).await?;
            let mut payload = vec![0u8; usize::from(header.length)];
            stream.read_exact(&mut payload).await?;
            Ok::<_, std::io::Error>((header, payload))
        };
        let reply = tokio::time::timeout(timeout, io)
            .await
            .with_context(|| format!("no reply within {timeout:?}"))??;
        Ok(reply)
    }
}

/// The fields of the 24-byte encapsulation header that the client checks.
/// Sender context and options are not used.
#[derive(Debug)]
struct Header {
    command: u16,
    length: u16,
    session: u32,
    status: u32,
}

impl Header {
    fn parse(raw: &[u8; HEADER_LEN]) -> Self {
        Self {
            command: u16::from_le_bytes([raw[0], raw[1]]),
            length: u16::from_le_bytes([raw[2], raw[3]]),
            session: u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]),
            status: u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]),
        }
    }
}

async fn read_frame_header(stream: &mut TcpStream) -> std::io::Result<Header> {
    let mut raw = [0u8; HEADER_LEN];
    stream.read_exact(&mut raw).await?;
    Ok(Header::parse(&raw))
}

fn check_reply_header(header: &Header, command: u16) -> Result<()> {
    ensure!(
        header.command == command,
        "reply command {:#06x}, expected {command:#06x}",
        header.command
    );
    ensure!(
        header.status == 0,
        "encapsulation status {:#010x}",
        header.status
    );
    Ok(())
}

fn encapsulation(command: u16, session: u32, payload: &[u8]) -> Vec<u8> {
    let length = u16::try_from(payload.len()).expect("encapsulation payload fits in u16");
    let mut frame = Vec::with_capacity(HEADER_LEN + payload.len());
    frame.extend_from_slice(&command.to_le_bytes());
    frame.extend_from_slice(&length.to_le_bytes());
    frame.extend_from_slice(&session.to_le_bytes());
    frame.extend_from_slice(&[0; 4]); // status
    frame.extend_from_slice(&[0; 8]); // sender context
    frame.extend_from_slice(&[0; 4]); // options
    frame.extend_from_slice(payload);
    frame
}

fn register_session_frame() -> Vec<u8> {
    // Protocol version 1, option flags 0.
    encapsulation(CMD_REGISTER_SESSION, 0, &[0x01, 0x00, 0x00, 0x00])
}

fn send_rr_data_frame(session: u32, cip_request: &[u8]) -> Vec<u8> {
    let cip_len = u16::try_from(cip_request.len()).expect("CIP request fits in u16");
    let mut payload = Vec::with_capacity(16 + cip_request.len());
    payload.extend_from_slice(&0u32.to_le_bytes()); // interface handle: CIP
    payload.extend_from_slice(&RR_DATA_TIMEOUT.to_le_bytes());
    payload.extend_from_slice(&2u16.to_le_bytes()); // item count
    payload.extend_from_slice(&ITEM_NULL_ADDRESS.to_le_bytes());
    payload.extend_from_slice(&0u16.to_le_bytes());
    payload.extend_from_slice(&ITEM_UNCONNECTED_DATA.to_le_bytes());
    payload.extend_from_slice(&cip_len.to_le_bytes());
    payload.extend_from_slice(cip_request);
    encapsulation(CMD_SEND_RR_DATA, session, &payload)
}

/// Request path: 8-bit class, instance and attribute segments (3 words).
fn get_attribute_single_request(class: u8, instance: u8, attribute: u8) -> [u8; 8] {
    [
        SERVICE_GET_ATTRIBUTE_SINGLE,
        0x03,
        0x20,
        class,
        0x24,
        instance,
        0x30,
        attribute,
    ]
}

/// Return the CIP message in the Unconnected Data item of a SendRRData reply.
fn unconnected_data(payload: &[u8]) -> Result<&[u8]> {
    ensure!(
        payload.len() >= 8,
        "SendRRData reply too short: {} bytes",
        payload.len()
    );
    let item_count = u16::from_le_bytes([payload[6], payload[7]]);
    let mut rest = &payload[8..];
    for _ in 0..item_count {
        ensure!(rest.len() >= 4, "truncated CPF item header");
        let kind = u16::from_le_bytes([rest[0], rest[1]]);
        let len = usize::from(u16::from_le_bytes([rest[2], rest[3]]));
        let data = rest
            .get(4..4 + len)
            .context("CPF item longer than the reply")?;
        if kind == ITEM_UNCONNECTED_DATA {
            return Ok(data);
        }
        rest = &rest[4 + len..];
    }
    bail!("SendRRData reply has no Unconnected Data item")
}

/// Check a CIP reply to `service` and return its data. The outer `Err` is a
/// malformed reply, the inner `Err` a non-zero general status.
fn cip_reply(message: &[u8], service: u8) -> Result<Result<&[u8], CipStatus>> {
    ensure!(
        message.len() >= 4,
        "CIP reply too short: {} bytes",
        message.len()
    );
    ensure!(
        message[0] == service | REPLY_FLAG,
        "CIP reply service {:#04x}, expected {:#04x}",
        message[0],
        service | REPLY_FLAG
    );
    let general = message[2];
    let additional_words = usize::from(message[3]);
    let data_start = 4 + 2 * additional_words;
    let additional = message
        .get(4..data_start)
        .context("CIP additional status longer than the reply")?
        .as_chunks::<2>()
        .0
        .iter()
        .map(|w| u16::from_le_bytes(*w))
        .collect();
    if general != 0 {
        return Ok(Err(CipStatus {
            general,
            additional,
        }));
    }
    Ok(Ok(&message[data_start..]))
}

/// A scripted EtherNet/IP device on 127.0.0.1 for tests.
#[cfg(test)]
pub(crate) mod test_server {
    use super::*;
    use tokio::net::TcpListener;

    pub(crate) enum Reply {
        /// Successful Get_Attribute_Single with this attribute data.
        Data(Vec<u8>),
        /// CIP error reply with this general status.
        Status(u8),
    }

    /// Session handle given to the connection with index `conn` (0-based).
    pub(crate) fn handle_for(conn: usize) -> u32 {
        0x1000 + conn as u32
    }

    /// Accept one connection per entry of `conns`, in order. Each connection
    /// answers RegisterSession, then one SendRRData per [`Reply`], then closes.
    /// After the last connection the listener is dropped, so later connects fail.
    pub(crate) async fn spawn(conns: Vec<Vec<Reply>>) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for (i, replies) in conns.into_iter().enumerate() {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                serve(&mut stream, handle_for(i), replies).await;
            }
        });
        addr
    }

    async fn serve(stream: &mut TcpStream, handle: u32, replies: Vec<Reply>) {
        let mut replies = replies.into_iter();
        loop {
            let Ok(header) = read_frame_header(stream).await else {
                return;
            };
            let mut payload = vec![0u8; usize::from(header.length)];
            if stream.read_exact(&mut payload).await.is_err() {
                return;
            }
            let frame = match header.command {
                CMD_REGISTER_SESSION => encapsulation(CMD_REGISTER_SESSION, handle, &payload),
                CMD_SEND_RR_DATA if header.session != handle => {
                    // 0x64: invalid session handle.
                    let mut f = encapsulation(CMD_SEND_RR_DATA, header.session, &[]);
                    f[8..12].copy_from_slice(&0x64u32.to_le_bytes());
                    f
                }
                CMD_SEND_RR_DATA => match replies.next() {
                    Some(reply) => encapsulation(CMD_SEND_RR_DATA, handle, &rr_reply(reply)),
                    None => return,
                },
                _ => return,
            };
            if stream.write_all(&frame).await.is_err() {
                return;
            }
        }
    }

    fn rr_reply(reply: Reply) -> Vec<u8> {
        let mut cip = vec![SERVICE_GET_ATTRIBUTE_SINGLE | REPLY_FLAG, 0];
        match reply {
            Reply::Data(data) => {
                cip.extend_from_slice(&[0, 0]);
                cip.extend_from_slice(&data);
            }
            Reply::Status(status) => cip.extend_from_slice(&[status, 0]),
        }
        let mut payload = vec![0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0xB2, 0];
        payload.extend_from_slice(&(cip.len() as u16).to_le_bytes());
        payload.extend_from_slice(&cip);
        payload
    }
}

#[cfg(test)]
mod tests {
    use super::test_server::{self, Reply};
    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(2);

    #[test]
    fn register_session_frame_bytes() {
        let mut expected = vec![0x65, 0x00, 0x04, 0x00];
        expected.extend_from_slice(&[0; 20]);
        expected.extend_from_slice(&[0x01, 0x00, 0x00, 0x00]);
        assert_eq!(register_session_frame(), expected);
    }

    #[test]
    fn send_rr_data_frame_bytes() {
        let request = get_attribute_single_request(0x04, 100, 3);
        assert_eq!(request, [0x0E, 0x03, 0x20, 0x04, 0x24, 0x64, 0x30, 0x03]);

        let mut expected = vec![0x6F, 0x00, 0x18, 0x00, 0x44, 0x33, 0x22, 0x11];
        expected.extend_from_slice(&[0; 16]); // status, sender context, options
        expected.extend_from_slice(&[0, 0, 0, 0]); // interface handle
        expected.extend_from_slice(&[0, 0]); // timeout
        expected.extend_from_slice(&[2, 0]); // item count
        expected.extend_from_slice(&[0, 0, 0, 0]); // null address item
        expected.extend_from_slice(&[0xB2, 0, 8, 0]); // unconnected data item
        expected.extend_from_slice(&request);
        assert_eq!(send_rr_data_frame(0x1122_3344, &request), expected);
    }

    #[test]
    fn unconnected_data_skips_other_items() {
        let payload = [
            0, 0, 0, 0, 0, 0, 2, 0, // interface handle, timeout, item count
            0, 0, 0, 0, // null address
            0xB2, 0, 3, 0, 0xAA, 0xBB, 0xCC,
        ];
        assert_eq!(unconnected_data(&payload).unwrap(), &[0xAA, 0xBB, 0xCC]);
    }

    #[test]
    fn unconnected_data_rejects_missing_or_truncated_item() {
        let no_item = [0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0];
        assert!(unconnected_data(&no_item).is_err());
        let truncated = [0, 0, 0, 0, 0, 0, 1, 0, 0xB2, 0, 9, 0, 0xAA];
        assert!(unconnected_data(&truncated).is_err());
    }

    #[test]
    fn cip_reply_success_returns_data() {
        let msg = [0x8E, 0, 0, 0, 1, 2, 3];
        assert_eq!(cip_reply(&msg, 0x0E).unwrap().unwrap(), &[1, 2, 3]);
    }

    #[test]
    fn cip_reply_error_status_with_additional_words() {
        let msg = [0x8E, 0, 0x1F, 1, 0x05, 0x01];
        let status = cip_reply(&msg, 0x0E).unwrap().unwrap_err();
        assert_eq!(status.general, 0x1F);
        assert_eq!(status.additional, vec![0x0105]);
    }

    #[test]
    fn cip_reply_rejects_wrong_service_or_short_message() {
        assert!(cip_reply(&[0x8F, 0, 0, 0], 0x0E).is_err());
        assert!(cip_reply(&[0x8E, 0], 0x0E).is_err());
        assert!(cip_reply(&[0x8E, 0, 0, 2, 0], 0x0E).is_err());
    }

    #[tokio::test]
    async fn session_reads_data_and_survives_cip_error() {
        let addr = test_server::spawn(vec![vec![
            Reply::Data(vec![1, 2, 3, 4]),
            Reply::Status(0x05),
            Reply::Data(vec![5, 6]),
        ]])
        .await;
        let mut s = Session::connect("127.0.0.1", addr.port(), TIMEOUT)
            .await
            .unwrap();
        assert_eq!(s.handle(), test_server::handle_for(0));

        let first = s.get_attribute_single(0x04, 100, 3).await.unwrap();
        assert_eq!(first.unwrap(), vec![1, 2, 3, 4]);
        let refused = s.get_attribute_single(0x04, 100, 3).await.unwrap();
        assert_eq!(refused.unwrap_err().general, 0x05);
        let after = s.get_attribute_single(0x04, 100, 3).await.unwrap();
        assert_eq!(after.unwrap(), vec![5, 6]);
    }

    #[tokio::test]
    async fn session_reports_closed_connection_as_transport_error() {
        let addr = test_server::spawn(vec![vec![]]).await;
        let mut s = Session::connect("127.0.0.1", addr.port(), TIMEOUT)
            .await
            .unwrap();
        assert!(s.get_attribute_single(0x04, 100, 3).await.is_err());
    }
}
