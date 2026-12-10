//! The broker's side of one connection: what a test puts at the far end,
//! and what the System Tests stand up in place of a broker.
//!
//! Not a broker. One session serves one client and keeps its queues in
//! memory: what is sent is stored per destination, or delivered at once
//! where the client has subscribed to it; what is subscribed to is drained
//! to the client under the id it chose. A Location talks to a real broker
//! through [`crate::Client`].

use std::collections::BTreeMap;
use std::io::{BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::Duration;

use transport::error::{Result, classify, protocol_error};
use transport::{Login, Taken, socket};

use crate::frame::{self, Frame, read};

/// What the client did, as [`Session::next_event`] reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The client sent to a destination; here is what it sent.
    Sent(Taken),
    /// The client subscribed to `destination` under `id`.
    Subscribed { id: String, destination: String },
    /// The client unsubscribed `id`.
    Unsubscribed(String),
    /// The client acknowledged this message.
    Acked(String),
    /// The client did not consume this message: the broker discards it or
    /// dead-letters it, and does not deliver it again.
    Nacked(String),
}

/// What the session holds: messages per destination, not yet delivered.
pub type Queues = BTreeMap<String, Vec<Vec<u8>>>;

/// One client's session: the CONNECT it sent shown as every [`Frame`] is,
/// its passcode never.
#[derive(Debug)]
pub struct Session {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    peer: SocketAddr,
    connect: Frame,
    queues: Queues,
    subscriptions: Vec<(String, String)>,
    /// What was delivered and not yet answered — its ack id, destination
    /// and body, in delivery order: put back on its queue when the
    /// connection ends, as a broker does.
    unanswered: Vec<(String, String, Vec<u8>)>,
    next_message: u64,
    /// The buffer each frame is written in, kept between frames and
    /// emptied as each goes.
    written: Vec<u8>,
}

impl Session {
    /// Accept one client on `listener`, take its CONNECT and answer
    /// CONNECTED — or ERROR, where it does not speak 1.2 or the login is
    /// not `expected`.
    ///
    /// # Errors
    /// Where the connection could not be accepted, the client did not open
    /// with CONNECT, or it was refused.
    pub fn accept(
        listener: &TcpListener,
        expected: Option<&Login>,
        timeout: Option<Duration>,
    ) -> Result<Self> {
        let (stream, peer) = socket::accept_tcp(listener, timeout)?;
        let (reader, writer) = socket::split(stream)?;
        let mut session = Self {
            reader,
            writer,
            peer,
            connect: Frame::new("CONNECT"),
            queues: Queues::new(),
            subscriptions: Vec::new(),
            unanswered: Vec::new(),
            next_message: 0,
            written: Vec::new(),
        };
        let connect = match read(&mut session.reader)? {
            Some(frame) if frame.command == "CONNECT" || frame.command == "STOMP" => frame,
            _ => return Err(protocol_error("the client did not open with CONNECT")),
        };
        let versions = connect.header("accept-version").unwrap_or("1.0");
        if !versions.split(',').any(|v| v.trim() == "1.2") {
            return session.refuse("only STOMP 1.2 is spoken here");
        }
        let presented = match (connect.header("login"), connect.header("passcode")) {
            (Some(user), Some(password)) => Some(Login::new(user, password)),
            _ => None,
        };
        let admitted = expected.is_none_or(|expected| {
            presented.as_ref().is_some_and(|given| {
                given.user == expected.user
                    && codec::constant_time::equal(
                        given.password.as_bytes(),
                        expected.password.as_bytes(),
                    )
            })
        });
        if !admitted {
            return session.refuse("not authorized");
        }
        session.connect = connect;
        let named = format!("xmip-{}", peer.port());
        let connected = [
            ("version", "1.2"),
            ("server", "xmip/0.1.0"),
            ("heart-beat", "0,0"),
            ("session", named.as_str()),
        ];
        session.put("CONNECTED", connected, &[])?;
        Ok(session)
    }

    fn refuse(mut self, message: &str) -> Result<Self> {
        self.error(message)?;
        Err(protocol_error(format!("the client was refused: {message}")))
    }

    /// Hold these queues, the way one session hands its state to the next.
    #[must_use]
    pub fn with_queues(mut self, queues: Queues) -> Self {
        self.queues = queues;
        self
    }

    /// The CONNECT the client sent.
    #[must_use]
    pub fn connect(&self) -> &Frame {
        &self.connect
    }

    /// What is queued and not yet delivered.
    #[must_use]
    pub fn queues(&self) -> &Queues {
        &self.queues
    }

    /// The queues, for the next session to carry on with: what this
    /// connection delivered and the client left unanswered is put back on
    /// its queue, to be delivered again.
    #[must_use]
    pub fn into_queues(mut self) -> Queues {
        for (_, destination, body) in std::mem::take(&mut self.unanswered) {
            self.queues.entry(destination).or_default().push(body);
        }
        self.queues
    }

    /// The next message the client sends, or `None` when it disconnected.
    ///
    /// # Errors
    /// Where the connection broke, or nothing arrived before the timeout.
    pub fn next_send(&mut self) -> Result<Option<Taken>> {
        loop {
            match self.next_event()? {
                Some(Event::Sent(arrived)) => return Ok(Some(arrived)),
                Some(_) => {}
                None => return Ok(None),
            }
        }
    }

    /// The next thing the client did, or `None` when it disconnected.
    ///
    /// # Errors
    /// Where the connection broke, nothing arrived before the timeout, or
    /// the client sent what only a broker sends.
    pub fn next_event(&mut self) -> Result<Option<Event>> {
        loop {
            let Some(frame) = read(&mut self.reader)? else {
                return Ok(None);
            };
            let event = match frame.command.as_str() {
                "SEND" => {
                    let destination = frame.header("destination").unwrap_or_default();
                    self.deliver(destination, &frame.body)?;
                    self.receipt(&frame)?;
                    let slash = if destination.starts_with('/') {
                        ""
                    } else {
                        "/"
                    };
                    let origin = format!("activemq://{}{slash}{destination}", self.peer);
                    Event::Sent(Taken::new(origin, frame.body))
                }
                "SUBSCRIBE" => {
                    let id = frame.header("id").unwrap_or_default().to_string();
                    let destination = frame.header("destination").unwrap_or_default().to_string();
                    self.subscriptions.push((id.clone(), destination.clone()));
                    self.receipt(&frame)?;
                    for body in self.queues.remove(&destination).unwrap_or_default() {
                        self.deliver(&destination, &body)?;
                    }
                    Event::Subscribed { id, destination }
                }
                "UNSUBSCRIBE" => {
                    let id = frame.header("id").unwrap_or_default().to_string();
                    self.subscriptions.retain(|(s, _)| *s != id);
                    self.receipt(&frame)?;
                    Event::Unsubscribed(id)
                }
                "ACK" | "NACK" => {
                    let id = frame.header("id").unwrap_or_default().to_string();
                    self.unanswered.retain(|(unanswered, ..)| *unanswered != id);
                    self.receipt(&frame)?;
                    if frame.command == "ACK" {
                        Event::Acked(id)
                    } else {
                        Event::Nacked(id)
                    }
                }
                "DISCONNECT" => {
                    self.receipt(&frame)?;
                    return Ok(None);
                }
                "BEGIN" | "COMMIT" | "ABORT" => {
                    self.receipt(&frame)?;
                    continue;
                }
                other => {
                    self.error("unknown command")?;
                    return Err(protocol_error(format!("{other} from a client")));
                }
            };
            return Ok(Some(event));
        }
    }

    /// Deliver `body` on `destination`: as a MESSAGE where the client has
    /// subscribed to it, else into the queue for when it does.
    ///
    /// # Errors
    /// Where the client went away.
    pub fn deliver(&mut self, destination: &str, body: &[u8]) -> Result<()> {
        let Some(id) = self
            .subscriptions
            .iter()
            .find(|(_, d)| d == destination)
            .map(|(id, _)| id.clone())
        else {
            self.queues
                .entry(destination.to_string())
                .or_default()
                .push(body.to_vec());
            return Ok(());
        };
        // An id names one unanswered message on this connection, so one that
        // wraps past a long-long names none still unanswered.
        self.next_message = self.next_message.wrapping_add(1);
        let message_id = self.next_message.to_string();
        self.unanswered
            .push((message_id.clone(), destination.to_string(), body.to_vec()));
        let headers = [
            ("subscription", id.as_str()),
            ("message-id", message_id.as_str()),
            ("ack", message_id.as_str()),
            ("destination", destination),
            ("content-type", "application/octet-stream"),
        ];
        self.put("MESSAGE", headers, body)
    }

    /// RECEIPT, where the frame asked for one.
    fn receipt(&mut self, frame: &Frame) -> Result<()> {
        match frame.header("receipt") {
            Some(receipt) => self.put("RECEIPT", [("receipt-id", receipt)], &[]),
            None => Ok(()),
        }
    }

    /// ERROR with `message`, and the connection ended through
    /// `socket::finish`: STOMP closes after an ERROR, and a client that
    /// sent frames after the one refused — a SEND without a receipt does
    /// not wait — would otherwise have the ERROR reset away.
    fn error(&mut self, message: &str) -> Result<()> {
        self.put("ERROR", [("message", message)], &[])?;
        socket::finish(&self.writer)
    }

    /// Write a frame from where its parts are held, in the buffer kept for
    /// it, and flush it: the client waits on each.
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
