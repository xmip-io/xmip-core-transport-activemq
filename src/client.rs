//! The client's side of one connection to a broker.

use std::collections::VecDeque;
use std::fmt::NumBuffer;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::time::Duration;

use net::authority::host_of;
use transport::error::{Result, classify, protocol_error};
use transport::pool::{Pooled, alive};
use transport::subscription::Subscribed;
use transport::{Login, Zeroizing, connected, login_line, socket};

use crate::frame::{self, Frame, read};

/// The header a keyed SEND carries its deduplication key in: Artemis's
/// duplicate detection property, which the broker takes a STOMP header as
/// and by which it drops a message it already holds; `ActiveMQ` Classic
/// hands it to its consumer as a message property.
pub const DUPLICATE_ID: &str = "_AMQ_DUPL_ID";

/// One MESSAGE as the broker delivered it: where it came from, its body,
/// and the id to ACK or NACK it by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub origin_uri: String,
    pub body: Vec<u8>,
    pub ack: String,
    /// The frame's headers as the broker delivered them: who sent it is
    /// said there, where the producer or the broker says it.
    pub headers: Vec<(String, String)>,
}

/// One connected client: sends, subscribes, takes what the broker sends.
/// Kept between sends while the broker keeps it open: CONNECT asks for no
/// heart-beat, so an idle client is not timed out for silence.
#[derive(Debug)]
pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    server: String,
    session: String,
    next_id: u64,
    pending: VecDeque<Frame>,
    /// A message on this subscription was left unanswered for the broker
    /// to deliver again ([`Client::withhold`]).
    withheld: bool,
    /// The buffer each frame is written in, kept between frames and
    /// emptied as each goes.
    written: Zeroizing<Vec<u8>>,
}

impl Client {
    /// Connect to `server`, CONNECT as STOMP 1.2 and take CONNECTED.
    ///
    /// # Errors
    /// Where the server could not be reached, refused the login, or did
    /// not answer with CONNECTED.
    pub fn connect(server: &str, login: Option<&Login>, timeout: Option<Duration>) -> Result<Self> {
        let stream = socket::connect_tcp(server, timeout)?;
        let (reader, writer) = socket::split(stream)?;
        let mut client = Self {
            reader,
            writer,
            server: server.to_string(),
            session: String::new(),
            next_id: 0,
            pending: VecDeque::new(),
            withheld: false,
            written: login_line(),
        };
        let connect = [
            ("accept-version", "1.2"),
            ("host", host_of(server)),
            ("heart-beat", "0,0"),
        ];
        let login = login.into_iter().flat_map(|login| {
            [
                ("login", login.user.as_str()),
                ("passcode", login.password.as_str()),
            ]
        });
        client.put("CONNECT", connect.into_iter().chain(login), &[])?;
        // The buffer the passcode went out of, wiped.
        client.written = login_line();
        match read(&mut client.reader)? {
            Some(frame) if frame.command == "CONNECTED" => {
                client.session = frame.header("session").unwrap_or_default().to_string();
            }
            Some(frame) if frame.command == "ERROR" => return Err(refused(&frame)),
            Some(frame) => {
                return Err(protocol_error(format!(
                    "the server answered CONNECT with {}",
                    frame.command
                )));
            }
            None => return Err(protocol_error("the server closed on CONNECT")),
        }
        Ok(client)
    }

    /// The session the broker named in CONNECTED, or empty.
    #[must_use]
    pub fn session(&self) -> &str {
        &self.session
    }

    /// SEND `bytes` to `destination`, under `key` as its
    /// [`DUPLICATE_ID`] where there is one, and wait for the RECEIPT that
    /// says the broker has it: on its storage where `persistent`, the header
    /// the broker keeps a message through its restart by.
    ///
    /// # Errors
    /// Where the broker went away or answered with ERROR.
    pub fn send(
        &mut self,
        destination: &str,
        bytes: &[u8],
        key: Option<&str>,
        persistent: bool,
    ) -> Result<()> {
        let mut number = NumBuffer::new();
        let receipt = self.next_id().format_into(&mut number);
        let headers = [
            ("destination", destination),
            ("receipt", receipt),
            ("content-type", "application/octet-stream"),
        ];
        let keyed = key.map(|key| (DUPLICATE_ID, key));
        let kept = persistent.then_some(("persistent", "true"));
        let headers = headers.into_iter().chain(keyed).chain(kept);
        self.put("SEND", headers, bytes)?;
        self.await_receipt(receipt)
    }

    /// SUBSCRIBE to `destination` with client-individual acknowledgement;
    /// the id that names the subscription.
    ///
    /// # Errors
    /// Where the broker went away.
    pub fn subscribe(&mut self, destination: &str) -> Result<String> {
        let mut number = NumBuffer::new();
        let id = self.next_id().format_into(&mut number);
        let headers = [
            ("id", id),
            ("destination", destination),
            ("ack", "client-individual"),
        ];
        self.put("SUBSCRIBE", headers, &[])?;
        Ok(id.to_owned())
    }

    /// The next MESSAGE the broker delivers, or `None` when it closed.
    ///
    /// # Errors
    /// Where the connection broke, nothing arrived before the timeout, or
    /// the broker sent ERROR.
    pub fn next_message(&mut self) -> Result<Option<Message>> {
        loop {
            let frame = match self.pending.pop_front() {
                Some(frame) => frame,
                None => match read(&mut self.reader)? {
                    Some(frame) => frame,
                    None => return Ok(None),
                },
            };
            match frame.command.as_str() {
                "MESSAGE" => return Ok(Some(self.message(frame))),
                "ERROR" => return Err(refused(&frame)),
                _ => {}
            }
        }
    }

    /// ACK the message delivered under `ack`.
    ///
    /// # Errors
    /// Where the broker went away.
    pub fn ack(&mut self, ack: &str) -> Result<()> {
        self.put("ACK", [("id", ack)], &[])
    }

    /// NACK the message delivered under `ack`: the client did not consume
    /// it, and the broker discards it or puts it in a dead letter queue as
    /// its policy says (STOMP 1.2, *NACK*) — `ActiveMQ` Classic dead-letters
    /// it at once.
    ///
    /// # Errors
    /// Where the broker went away.
    pub fn nack(&mut self, ack: &str) -> Result<()> {
        self.put("NACK", [("id", ack)], &[])
    }

    /// Leave a message delivered on this subscription unanswered, for the
    /// broker to deliver again. STOMP 1.2 has no frame that asks for that:
    /// with `client-individual` acknowledgement a message is the broker's
    /// again once the connection it was delivered on ends (STOMP 1.2,
    /// *SUBSCRIBE*, the `ack` header). So the client is marked, answers
    /// later messages of the same receive cycle as they are given, and the
    /// next receive lets it go and subscribes anew ([`Client::withholds`]).
    pub const fn withhold(&mut self) {
        self.withheld = true;
    }

    /// Whether a message on this subscription was left for the broker to
    /// deliver again, so the connection must end before it is.
    #[must_use]
    pub const fn withholds(&self) -> bool {
        self.withheld
    }

    /// What a MESSAGE delivered: the frame is taken, its body and its
    /// headers the message's.
    fn message(&self, frame: Frame) -> Message {
        let destination = frame.header("destination").unwrap_or_default();
        let id = frame.header("message-id").unwrap_or_default();
        let ack = frame.header("ack").unwrap_or(id).to_string();
        let slash = if destination.starts_with('/') {
            ""
        } else {
            "/"
        };
        let origin_uri = format!(
            "activemq://{}{slash}{destination}?message-id={id}",
            self.server
        );
        Message {
            origin_uri,
            body: frame.body,
            ack,
            headers: frame.headers,
        }
    }

    /// Read until the RECEIPT for `receipt`, keeping any MESSAGE that
    /// arrives on the way.
    fn await_receipt(&mut self, receipt: &str) -> Result<()> {
        loop {
            match read(&mut self.reader)? {
                Some(frame) if frame.command == "RECEIPT" => {
                    if frame.header("receipt-id") == Some(receipt) {
                        return Ok(());
                    }
                }
                Some(frame) if frame.command == "ERROR" => return Err(refused(&frame)),
                Some(frame) if frame.command == "MESSAGE" => self.pending.push_back(frame),
                Some(_) => {}
                None => return Err(protocol_error("the broker closed before the receipt")),
            }
        }
    }

    /// The next receipt or subscription id. An id names one awaited answer
    /// on this connection, so one that wraps past a long-long names none
    /// still awaited.
    const fn next_id(&mut self) -> u64 {
        self.next_id = self.next_id.wrapping_add(1);
        self.next_id
    }

    /// Write a frame from where its parts are held, in the buffer kept for
    /// it, and flush it: the broker waits on each.
    fn put<'a>(
        &mut self,
        command: &str,
        headers: impl IntoIterator<Item = (&'a str, &'a str)>,
        body: &[u8],
    ) -> Result<()> {
        frame::put(&mut self.written, command, headers, body);
        let written = self.writer.write_all(&self.written);
        self.written.clear();
        written.map_err(|e| classify("writing a frame", &e))?;
        self.writer
            .flush()
            .map_err(|e| classify("flushing a frame", &e))
    }
}

impl Pooled for Client {
    /// While the broker has not closed the connection, and nothing it
    /// delivered waits unread.
    fn usable(&mut self) -> bool {
        self.pending.is_empty() && alive(&self.writer)
    }
}

impl Subscribed for Client {
    /// Past the line ends a broker may write between two frames.
    fn more(&mut self) -> bool {
        while self.pending.is_empty() {
            if !connected::come(&mut self.reader) {
                return false;
            }
            match self.reader.buffer().first() {
                Some(b'\n' | b'\r') => self.reader.consume(1),
                _ => return true,
            }
        }
        true
    }

    fn reads(&self) -> Result<net::reads::Reads> {
        connected::reads(&self.reader)
    }
}

/// An ERROR frame as the failure it is: the broker said no, and will
/// again.
fn refused(frame: &Frame) -> transport::TransportError {
    let message = frame.header("message").unwrap_or("no message");
    let detail = String::from_utf8_lossy(&frame.body);
    protocol_error(format!(
        "the broker answered ERROR: {message} {}",
        detail.trim()
    ))
}
