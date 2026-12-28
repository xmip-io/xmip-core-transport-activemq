#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    warn(
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        reason = "a Party's bytes are read checked; a test indexes what it built"
    )
)]

//! Streams that arrive as messages from an `ActiveMQ` broker. One MESSAGE
//! is one Stream, its destination kept beside it.
//!
//! `ActiveMQ` Classic and Artemis both listen for STOMP on port 61613, and
//! STOMP 1.2 is the protocol here: CONNECT and CONNECTED, SEND with a
//! receipt so the broker has said it holds the message before the send is
//! counted done, SUBSCRIBE with client-individual acknowledgement so each
//! message is answered after the runtime's receive cycle and never before:
//! ACK when it accepted the message, NACK when it refused it, and nothing
//! when the cycle failed, the subscription renewed so the broker delivers
//! the message again. A queue or a
//! topic is a Location: `/queue/orders`, `/topic/prices`. A Receive
//! Location subscribes and takes what is delivered; a Send Location sends.
//! [`Session`] is one client's worth of broker, the far end a test stands
//! up (ADR-0051); no Location accepts clients through it.
//!
//! No TLS is spoken yet: this crate links no `xmip-core-library-tls`, the
//! one TLS it would take (ADR-0033; open problem 278). `OpenWire`, the
//! brokers' native protocol, is binary and versioned and would be its own
//! technology; STOMP is what both brokers document for other languages.
//!
//! A send target is `activemq://host:61613/queue/orders`,
//! `host:61613/queue/orders`, or a destination alone on this transport's
//! broker. The origin URI carries what the frame knew:
//! `activemq://server/queue/orders?message-id=ID:broker-1234`.
//!
//! **Built with its `declaration` feature alone** the crate is
//! [`declaration`].

#[cfg(feature = "default")]
pub mod client;
#[cfg(feature = "declaration")]
pub mod declaration;
#[cfg(feature = "default")]
pub mod frame;
#[cfg(feature = "default")]
pub mod session;

#[cfg(feature = "default")]
use std::borrow::Cow;
#[cfg(feature = "default")]
use std::net::TcpListener;
#[cfg(feature = "default")]
use std::time::Duration;

#[cfg(feature = "default")]
pub use client::{Client, Message};
#[cfg(feature = "default")]
pub use frame::Frame;
#[cfg(feature = "default")]
use net::Target;
#[cfg(feature = "default")]
pub use session::{Event, Queues, Session};
#[cfg(feature = "default")]
use transport::error::{Result, protocol_error};
#[cfg(feature = "default")]
use transport::listening::{Accepting, Listening};
#[cfg(feature = "default")]
use transport::loopback::{FarEnd, LOOPBACK_TIMEOUT, Loopback};
#[cfg(feature = "default")]
use transport::{
    Acknowledgement, ArrivalIdentity, Arrived, Configured, Directions, Headers, Login, Pool, Taken,
    Transport, Verdict, pool::delivered, socket,
};
#[cfg(feature = "default")]
use xcore::settings::{Read, Settings};

#[cfg(feature = "default")]
#[derive(Clone, Debug)]
pub struct ActiveMqTransport {
    server: String,
    queue: String,
    /// Who CONNECT presents as its `login`, where anyone, and the
    /// `passcode` it presents where its Location names no secret; where it
    /// names one, the secret's password replaces it at each connection
    /// ([`transport::presenting::logged_in`]).
    login: Option<Login>,
    /// The identity its Location presents — its own secret or a Party's
    /// `password` identity — each secret read at each connection (ADR-0019,
    /// amendment 2026-11-25, and clause 3, amendment 2026-12-03).
    presenting: Option<transport::Presenting>,
    timeout: Option<Duration>,
    /// The clients a send goes on, connected once per broker and kept.
    clients: Pool<Client>,
    /// The client a receive takes from, connected and subscribed on the
    /// first receive and kept subscribed.
    subscriptions: Pool<Client>,
}

#[cfg(feature = "default")]
impl ActiveMqTransport {
    /// Speak to the broker at `server` about `queue` — a destination as
    /// the broker names it, `/queue/orders` or `/topic/prices`.
    #[must_use]
    pub fn new(server: impl Into<String>, queue: impl Into<String>) -> Self {
        Self {
            server: server.into(),
            queue: queue.into(),
            login: None,
            presenting: None,
            timeout: None,
            clients: Pool::new(),
            subscriptions: Pool::new(),
        }
    }

    /// CONNECT as `login`, and expect it when accepting.
    #[must_use]
    pub fn logging_in(mut self, login: Login) -> Self {
        self.login = Some(login);
        self
    }

    /// Connect to the broker as a client.
    ///
    /// # Errors
    /// Where the Location's secret could not be presented, or the broker
    /// could not be reached, refused the login, or did not speak STOMP.
    pub fn connect(&self) -> Result<Client> {
        self.connect_to(&self.server)
    }

    /// Connect to `server`, the password the Location's secret holds read
    /// now where it names one: each new connection reads it, a kept one
    /// never again.
    fn connect_to(&self, server: &str) -> Result<Client> {
        let presented = |login: &Login| {
            transport::presenting::logged_in(
                login,
                self.presenting.as_ref(),
                &transport::Channel::clear(),
                "activemq",
            )
        };
        let login = self.login.as_ref().map(presented).transpose()?;
        Client::connect(server, login.as_ref(), self.timeout)
    }

    /// Bind as the far end clients connect to, and report the address.
    ///
    /// # Errors
    /// Where the address is taken, malformed, or not permitted.
    pub fn bind(&self) -> Result<(TcpListener, String)> {
        socket::bind_tcp(&self.server)
    }

    /// Accept one client on an already-bound listener, expecting this
    /// transport's login where it has one.
    ///
    /// # Errors
    /// Where the connection could not be accepted or the client refused.
    pub fn accept_one(&self, listener: &TcpListener) -> Result<Session> {
        let check = self
            .login
            .as_ref()
            .map(|login| net::login::only(login.user.clone(), login.password.as_str()));
        Session::accept(listener, check.as_ref(), self.timeout)
    }

    /// Where a target names the broker and destination itself —
    /// `activemq://host:61613/queue/orders`, `host:61613/queue/orders` —
    /// or is a destination alone on this transport's broker, or empty and
    /// this transport's destination (`transport::destination::named`).
    /// Lent from the target or the transport; a destination is made only
    /// where its slash is not written.
    fn resolve<'a>(&'a self, target: &'a str) -> (&'a str, Cow<'a, str>) {
        let Some(target) = transport::destination::named(target) else {
            return (&self.server, Cow::Borrowed(&self.queue));
        };
        match Target::naming_server(Self::SCHEMES, target) {
            Some(named) if named.path().is_empty() && !named.scheme().is_empty() => {
                (named.authority(), Cow::Borrowed(&self.queue))
            }
            Some(named) => (named.authority(), Cow::Owned(format!("/{}", named.path()))),
            None => (&self.server, Cow::Borrowed(target)),
        }
    }
}

#[cfg(feature = "default")]
impl Transport for ActiveMqTransport {
    fn name(&self) -> &'static str {
        "activemq"
    }

    fn directions(&self) -> Directions {
        Directions::BOTH
    }

    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Ordered(
            "the acknowledgement goes on the session the receive reads from",
        )
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Waits("the broker is drained until quiet for the timeout")
    }

    /// Take what the broker delivers until it has been quiet for the
    /// timeout or closes, on the subscription the first receive made and
    /// kept: what the broker delivered between two receives waits in the
    /// socket. A quiet queue is an empty vector, not an error. Nothing is
    /// acknowledged here: each message's acknowledgement ([`answering`])
    /// sends ACK on that subscription when the receive cycle accepted it,
    /// NACK when it refused it, and nothing when the cycle failed: that
    /// subscription is let go here, at the next receive, and a new one made,
    /// so the broker delivers again what was left unanswered.
    fn receive_up_to(&self, most: usize) -> Result<Vec<Arrived>> {
        let messages = self.subscriptions.exchange(
            self.server.as_str(),
            || {
                let mut client = self.connect()?;
                client.subscribe(&self.queue)?;
                Ok(client)
            },
            |client| {
                if client.withholds() {
                    // Let go, so that the broker delivers again what was
                    // left unanswered on it; a new subscription takes over.
                    return Err(protocol_error(
                        "a message was left for the broker to deliver again",
                    ));
                }
                delivered(client, most.min(1), Client::next_message)
            },
        )?;
        Ok(messages
            .into_iter()
            .map(|message| {
                let acknowledgement = answering(&self.subscriptions, &self.server, message.ack);
                Arrived::whole(message.origin_uri, message.body, acknowledgement)
                    .detected()
                    .with_headers(Headers::of("stomp").text(message.headers))
            })
            .collect())
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Gathered("a STOMP SEND is one frame the broker takes whole")
    }

    /// SEND on the client kept for the broker, connected on the first send
    /// to it, and wait for the receipt.
    /// The key goes in the `_AMQ_DUPL_ID` header ([`client::DUPLICATE_ID`]):
    /// Artemis drops a SEND whose duplicate id it already holds.
    fn send_from(&self, target: &str, outgoing: transport::Outgoing<'_>) -> Result<()> {
        let bytes: &[u8] = &outgoing.gather()?;
        self.send_under(target, bytes, outgoing.key())
    }
}

#[cfg(feature = "default")]
impl ActiveMqTransport {
    /// The one send, on the client kept for the target's broker.
    fn send_under(&self, target: &str, bytes: &[u8], key: Option<&str>) -> Result<()> {
        let (server, destination) = self.resolve(target);
        self.clients.exchange(
            server,
            || self.connect_to(server),
            |client| client.send(&destination, bytes, key),
        )
    }
}

/// The acknowledgement of the message delivered under `ack` on the
/// subscription `subscriptions` keeps for `server`: ACK on
/// [`Verdict::Accepted`]; NACK on [`Verdict::Refused`] — the client did not
/// consume it, and the broker discards or dead-letters it rather than
/// deliver it again (STOMP 1.2, *NACK*); on [`Verdict::Failed`] nothing is
/// written, and the subscription is let go at the next receive, so the
/// broker delivers it again ([`Client::withhold`]). One frame written at
/// most, nothing waited for. An ack id names a message on one connection
/// only, so the answer goes on the kept subscription or not at all: where
/// the broker closed it meanwhile, no other is opened, and the broker
/// delivers again what that connection had not answered.
#[cfg(feature = "default")]
fn answering(subscriptions: &Pool<Client>, server: &str, ack: String) -> Acknowledgement {
    let subscriptions = subscriptions.clone();
    let server = server.to_string();
    Acknowledgement::deferred(move |verdict| {
        subscriptions.kept(
            server.as_str(),
            "the subscription that received the message is closed; \
             the broker delivers it again",
            |client| match verdict {
                Verdict::Accepted => client.ack(&ack),
                Verdict::Refused(_) => client.nack(&ack),
                Verdict::Failed => {
                    client.withhold();
                    Ok(())
                }
            },
        )
    })
}

#[cfg(feature = "default")]
impl Configured for ActiveMqTransport {
    const SETTINGS: &'static Settings = declaration::SETTINGS;
    const SCHEMES: &'static [&'static str] = declaration::SCHEMES;

    /// The destination setting: the address names only the broker.
    fn own_target(_address: &str) -> &str {
        transport::destination::OWN
    }

    fn timeout_kept(&mut self) -> Option<&mut dyn transport::configured::TimeoutKept> {
        Some(&mut self.timeout)
    }

    /// The passcode is not a setting: it is the secret the Location names;
    /// the login is built without it.
    fn configured(address: &str, settings: &Read) -> Result<Self> {
        let mut transport = Self::new(address, settings.text("destination"));
        transport.login = settings
            .optional_text("user")
            .map(|user| Login::new(user, ""));
        Ok(transport)
    }

    /// A STOMP CONNECT presents a `login` and its `passcode`.
    const FRAMES: &'static [transport::Frame] = &[transport::Frame::Login];

    /// The password the identity presents, as the `passcode` beside its
    /// `login` — the user a Party's identity names, else the Location's
    /// `user` — read at each connection. The Location's own secret named
    /// without a user is refused: it would go out as nobody's passcode.
    fn presenting(mut self, presenting: transport::Presenting) -> Result<Self> {
        self.login = transport::presenting::login_for(self.login.take(), &presenting, "user")?;
        self.presenting = Some(presenting);
        Ok(self)
    }
}

#[cfg(feature = "default")]
impl ActiveMqTransport {
    /// Both ends on this machine: an ephemeral local port, the loopback
    /// timeout, one queue called `/queue/probe`.
    #[must_use]
    pub fn loopback() -> Self {
        Self::new("127.0.0.1:0", "/queue/probe").timing_out_after(LOOPBACK_TIMEOUT)
    }
}

#[cfg(feature = "default")]
impl Accepting for ActiveMqTransport {
    fn take_one(self, listener: &TcpListener) -> Result<Taken> {
        let mut session = self.accept_one(listener)?;
        // The receipt goes out before the send is reported; the client keeps
        // its connection for the next.
        session
            .next_send()?
            .ok_or_else(|| protocol_error("the client disconnected without sending"))
    }
}

#[cfg(feature = "default")]
impl Loopback for ActiveMqTransport {
    fn arrival_identity(&self) -> ArrivalIdentity {
        ArrivalIdentity::Unnamed(
            "the broker delivers it: its headers say who sent it, the peer is the broker",
        )
    }

    fn far_end(&self) -> Result<Box<dyn FarEnd>> {
        Ok(Box::new(Listening::new(self.clone(), self.bind()?)))
    }

    /// A client to `address`, one SEND with a receipt to this transport's
    /// queue, receipted before it returns.
    fn send_to(&self, address: &str, payload: &[u8]) -> Result<()> {
        Self {
            server: address.to_string(),
            ..self.clone()
        }
        .send(&self.queue, payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;
    use transport::arrived::next_arrival;
    use transport::payload::{edge_payloads, sized_payloads};
    use xcore::settings::{Applies, given};

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn activemq_declares_its_settings_and_reads_through_them() {
        ActiveMqTransport::SETTINGS.assert_sound();
        let settings = [
            given("destination", "/queue/orders"),
            given("timeout", "2s"),
        ];
        let transport =
            ActiveMqTransport::open("broker:61613", Applies::Receive, &settings).expect("built");
        assert_eq!(transport.server, "broker:61613");
        assert_eq!(transport.queue, "/queue/orders");
        assert_eq!(transport.timeout, Some(secs(2)));
        assert_matches!(transport.login, None, "no user named: no login");
        let mut named = settings.to_vec();
        named.push(given("user", "orders"));
        let built = ActiveMqTransport::open("broker:61613", Applies::Send, &named).expect("built");
        assert_eq!(
            built.login,
            Some(Login::new("orders", "")),
            "the passcode is the Location's secret, none named here"
        );
        let Err(refused) = ActiveMqTransport::open("broker:61613", Applies::Send, &[]) else {
            panic!("destination is required");
        };
        assert!(refused.message.contains("\"destination\""), "{refused}");
    }

    #[test]
    fn a_send_location_sends_to_its_destination_and_a_target_naming_another_wins() {
        let far_end =
            ActiveMqTransport::new("127.0.0.1:0", "/queue/probe").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let location = format!("activemq://{address}");
        let sender = std::thread::spawn(move || {
            let given = [
                given("destination", "/queue/orders"),
                given("timeout", "2s"),
            ];
            let near = ActiveMqTransport::open(&location, Applies::Send, &given)?;
            near.send(ActiveMqTransport::own_target(&location), b"own")?;
            near.send("/queue/invoices", b"other")
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        for sent in ["own", "other"] {
            session.next_send().expect(sent).expect(sent);
        }
        sender.join().expect("thread").expect("sending");
        let queues = session.into_queues();
        assert_eq!(
            queues.get("/queue/orders").map(Vec::len),
            Some(1),
            "{queues:?}"
        );
        assert_eq!(
            queues.get("/queue/invoices").map(Vec::len),
            Some(1),
            "{queues:?}"
        );
    }

    #[test]
    fn a_receiver_acks_the_accepted_nacks_the_refused_and_leaves_the_failed_to_come_again() {
        let far_end = ActiveMqTransport::new("127.0.0.1:0", "/queue/orders")
            .logging_in(Login::new("xmip", "secret"))
            .timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let sender = std::thread::spawn(move || {
            let near = ActiveMqTransport::new(address.clone(), "/queue/orders")
                .logging_in(Login::new("xmip", "secret"))
                .timing_out_after(secs(2));
            near.send("/queue/orders", b"order 1\r\nline 2")?;
            near.send(&format!("activemq://{address}/queue/orders"), b"")?;
            near.send(&format!("{address}/queue/other"), b"other")?;
            near.send("/queue/orders", b"order 3")?;
            let receiving = ActiveMqTransport::new(address, "/queue/orders")
                .logging_in(Login::new("xmip", "secret"))
                .timing_out_after(Duration::from_millis(300));
            let mut batch = Vec::new();
            for _ in 0..3 {
                batch.extend(receiving.receive()?);
            }
            // A message-id can be its producer's, so it is no record.
            assert!(batch.iter().all(|one| one.source_record().is_none()));
            let mut arrived = batch.into_iter();
            let one = arrived.next().expect("one").taken()?;
            let two = arrived.next().expect("two");
            let origin = two.origin_uri.clone();
            two.refused(transport::Refusal::Unacceptable)?;
            arrived.next().expect("three").failed()?;
            // The failed one comes again, on a new subscription.
            let again = next_arrival(receiving.receive()?, "three again")?.taken()?;
            Ok::<_, transport::TransportError>((one, origin, again))
        });
        // One broker, so one client for all four sends: connected once.
        let mut session = far_end.accept_one(&listener).expect("accepting");
        assert_eq!(session.connect().header("login"), Some("xmip"));
        for expected in [&b"order 1\r\nline 2"[..], b"", b"other", b"order 3"] {
            let sent = session.next_send().expect("sent").expect("one");
            assert_eq!(sent.bytes, expected);
            assert!(sent.origin_uri.starts_with("activemq://127.0.0.1:"));
        }
        let queues = session.into_queues();
        assert_eq!(queues["/queue/orders"].len(), 3);
        assert_eq!(queues["/queue/other"].len(), 1);
        let mut session = far_end
            .accept_one(&listener)
            .expect("receiver")
            .with_queues(queues);
        let mut events = Vec::new();
        while let Some(event) = session.next_event().expect("serving") {
            events.push(event);
        }
        assert_matches!(
            &events[0],
            Event::Subscribed { destination, .. } if destination == "/queue/orders"
        );
        // Accepted, ACK; refused, NACK, not delivered again; failed,
        // nothing, and the connection let go.
        assert_eq!(events[1], Event::Acked("1".to_string()));
        assert_eq!(events[2], Event::Nacked("2".to_string()));
        assert_eq!(events.len(), 3);
        assert!(
            session.queues()["/queue/other"].len() == 1,
            "not subscribed"
        );
        let queues = session.into_queues();
        assert_eq!(
            queues["/queue/orders"],
            [b"order 3".to_vec()],
            "the unanswered one is the broker's again"
        );
        let mut session = far_end
            .accept_one(&listener)
            .expect("a new subscription")
            .with_queues(queues);
        let mut events = Vec::new();
        while let Some(event) = session.next_event().expect("serving") {
            events.push(event);
        }
        assert_eq!(events[1..], [Event::Acked("1".to_string())]);
        let (one, two, again) = sender.join().expect("thread").expect("receiving");
        assert_eq!(again.bytes, b"order 3");
        assert_eq!(one.bytes, b"order 1\r\nline 2");
        assert!(one.origin_uri.ends_with("/queue/orders?message-id=1"));
        assert!(two.ends_with("/queue/orders?message-id=2"));
    }

    #[test]
    fn five_receives_subscribe_once_and_a_subscription_the_broker_closed_is_replaced() {
        let far_end = ActiveMqTransport::new("127.0.0.1:0", "/queue/orders")
            .logging_in(Login::new("xmip", "secret"))
            .timing_out_after(secs(5));
        let (listener, address) = far_end.bind().expect("binding");
        let near = ActiveMqTransport::new(address, "/queue/orders")
            .logging_in(Login::new("xmip", "secret"))
            .timing_out_after(Duration::from_millis(100));
        let receiving = near.clone();
        let (taken, told) = std::sync::mpsc::channel();
        let receiver = std::thread::spawn(move || {
            let mut arrived = Vec::new();
            while arrived.len() < 6 {
                let now = receiving.receive()?;
                let any = !now.is_empty();
                for one in now {
                    arrived.push(one.taken()?.bytes);
                }
                // Told once each is acked: told before, the broker could
                // close the subscription first, and the ACK find none to go
                // on.
                if any {
                    taken.send(()).expect("told");
                }
            }
            Ok::<_, transport::TransportError>(arrived)
        });
        let subscribed = |session: &mut Session| {
            let event = session.next_event().expect("subscribed");
            assert_matches!(event, Some(Event::Subscribed { .. }), "{event:?}");
        };
        // One CONNECT and SUBSCRIBE for every receive: one session accepted.
        let mut session = far_end.accept_one(&listener).expect("accepting");
        subscribed(&mut session);
        for round in 0..5u8 {
            session
                .deliver("/queue/orders", &[round])
                .expect("delivered");
            told.recv().expect("taken");
        }
        drop(session);
        let mut again = far_end.accept_one(&listener).expect("a new client");
        subscribed(&mut again);
        again.deliver("/queue/orders", &[5]).expect("delivered");
        let arrived = receiver.join().expect("thread").expect("receiving");
        assert_eq!(arrived, (0..6u8).map(|n| vec![n]).collect::<Vec<_>>());
        assert_eq!(near.subscriptions.opened(), 2);
    }

    #[test]
    fn a_thousand_sends_connect_once_and_a_client_the_broker_closed_is_replaced() {
        const SENDS: usize = 1000;
        let far_end = ActiveMqTransport::new("127.0.0.1:0", "/queue/orders")
            .logging_in(Login::new("xmip", "secret"))
            .timing_out_after(secs(5));
        let (listener, address) = far_end.bind().expect("binding");
        let near = ActiveMqTransport::new(address, "/queue/orders")
            .logging_in(Login::new("xmip", "secret"))
            .timing_out_after(secs(5));
        let sending = near.clone();
        let sender = std::thread::spawn(move || {
            for n in 0..SENDS {
                sending.send("/queue/orders", n.to_string().as_bytes())?;
            }
            sending.send("/queue/orders", b"after the close")
        });
        // One CONNECT for every send: one session accepted.
        let mut session = far_end.accept_one(&listener).expect("accepting");
        for n in 0..SENDS {
            let sent = session.next_send().expect("sent").expect("one");
            assert_eq!(sent.bytes, n.to_string().as_bytes());
        }
        drop(session);
        let mut again = far_end.accept_one(&listener).expect("a new client");
        let last = again.next_send().expect("sent").expect("one");
        assert_eq!(last.bytes, b"after the close");
        sender.join().expect("thread").expect("sending");
        assert_eq!(near.clients.opened(), 2);
    }

    #[test]
    fn a_session_delivers_what_it_is_given_while_the_client_listens() {
        let far_end =
            ActiveMqTransport::new("127.0.0.1:0", "/topic/prices").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let receiver = std::thread::spawn(move || {
            let near = ActiveMqTransport::new(address, "/topic/prices").timing_out_after(secs(2));
            let mut client = near.connect()?;
            client.subscribe("/topic/prices")?;
            let first = client.next_message()?.expect("first");
            client.ack(&first.ack)?;
            let second = client.next_message()?;
            Ok::<_, transport::TransportError>((first, second))
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        session.next_event().expect("subscribed");
        session.deliver("/topic/prices", b"42").expect("delivered");
        assert_eq!(
            session.next_event().expect("acked"),
            Some(Event::Acked("1".to_string()))
        );
        drop(session);
        let (first, second) = receiver.join().expect("thread").expect("listening");
        assert_eq!(first.body, b"42");
        assert_eq!(first.ack, "1");
        assert_matches!(second, None, "the broker closed");
    }

    #[test]
    fn a_refused_login_is_answered_error_over_what_the_client_sent_after() {
        // A SEND without a receipt does not wait. The ERROR is written with
        // megabytes the client sent after its CONNECT unread, which a bare
        // drop resets away on Windows.
        let far_end = ActiveMqTransport::new("127.0.0.1:0", "/queue/x")
            .logging_in(Login::new("xmip", "secret"))
            .timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let serving = std::thread::spawn(move || far_end.accept_one(&listener).err());
        let connect = Frame::new("CONNECT")
            .with_header("accept-version", "1.2")
            .with_header("login", "xmip")
            .with_header("passcode", "wrong");
        let mut head = frame::encode(&connect);
        head.extend_from_slice(b"SEND\ndestination:/queue/x\n\n");
        let answer = transport::unread::answered_over_unread(&address, &head, b'x', |stream| {
            frame::read(&mut std::io::BufReader::new(stream))
        });
        let answer = answer.expect("the ERROR").expect("a frame");
        assert_eq!(answer.command, "ERROR");
        assert_eq!(answer.header("message"), Some("not authorized"));
        let refused = serving.join().expect("the far end").expect("refused");
        assert!(refused.message.contains("not authorized"), "{refused}");
    }

    #[test]
    fn an_unknown_user_is_refused_as_a_wrong_passcode_is() {
        let far_end = ActiveMqTransport::new("127.0.0.1:0", "/queue/x")
            .logging_in(Login::new("xmip", "secret"))
            .timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let refused = |user: &str, passcode: &str| {
            let near = ActiveMqTransport::new(address.clone(), "/queue/x")
                .logging_in(Login::new(user, passcode))
                .timing_out_after(secs(2));
            let near = std::thread::spawn(move || near.connect().expect_err("refused"));
            let here = far_end.accept_one(&listener).expect_err("refused here too");
            (near.join().expect("thread"), here)
        };
        assert_eq!(refused("nobody", "secret"), refused("xmip", "wrong"));
    }

    #[test]
    fn a_refused_login_and_a_broker_that_is_not_stomp_are_permanent() {
        let far_end = ActiveMqTransport::new("127.0.0.1:0", "/queue/x")
            .logging_in(Login::new("xmip", "secret"))
            .timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let stranger = std::thread::spawn(move || {
            ActiveMqTransport::new(address, "/queue/x")
                .logging_in(Login::new("xmip", "wrong"))
                .timing_out_after(secs(2))
                .connect()
                .expect_err("refused")
        });
        assert_matches!(
            far_end.accept_one(&listener),
            Err(_),
            "refused at the far end too"
        );
        let error = stranger.join().expect("thread");
        assert!(!error.retryable, "{error}");
        assert!(error.message.contains("not authorized"));

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            std::io::Write::write_all(&mut stream, b"220 mail.example ESMTP\r\n\r\n\0").expect("w");
            // Read to the end rather than closing: a reset can discard bytes
            // the peer has not read yet, and then the failure under test is a
            // dropped connection rather than the answer that is not STOMP.
            #[expect(
                clippy::let_underscore_must_use,
                reason = "the stand-in only waits for the client to go; how it goes is not \
                          what is tested"
            )]
            let _ = std::io::Read::read_to_end(&mut stream, &mut Vec::new());
        });
        let error = ActiveMqTransport::new(address, "/queue/x")
            .timing_out_after(secs(2))
            .connect()
            .expect_err("not stomp");
        assert!(!error.retryable, "{error}");
        let transport = ActiveMqTransport::new("127.0.0.1:0", "/queue/x");
        assert!(transport.claims().is_none());
        assert_eq!(transport.name(), "activemq");
        assert_eq!(
            transport.resolve("activemq://h:1/queue/a"),
            ("h:1", "/queue/a".into())
        );
        assert_eq!(transport.resolve("h:1/topic/b"), ("h:1", "/topic/b".into()));
        assert_eq!(
            transport.resolve("/queue/c"),
            ("127.0.0.1:0", "/queue/c".into())
        );
        assert_eq!(
            transport.resolve("activemq://h:1"),
            ("h:1", "/queue/x".into())
        );
        assert_eq!(transport.resolve(""), ("127.0.0.1:0", "/queue/x".into()));
    }

    #[test]
    fn the_passcode_is_the_locations_secret_read_at_each_connection() {
        use transport::secured::Kept;
        use xcore::SecretKind::Password;
        let kept = std::sync::Arc::new(Kept::default());
        let drawn = Kept::drawn();
        let far_end = ActiveMqTransport::new("127.0.0.1:0", "/queue/orders")
            .logging_in(Login::new("orders", &drawn))
            .timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let given = [
            given("destination", "/queue/orders"),
            given("user", "orders"),
            given("timeout", "2s"),
        ];
        let location = format!("activemq://{address}");
        let near = ActiveMqTransport::open(&location, Applies::Send, &given)
            .expect("built")
            .presenting(kept.presenting("partner-x.activemq"))
            .expect("a user is named");
        let unset = near.send("/queue/orders", b"x").expect_err("not set");
        assert!(unset.retryable, "asked again at the next connection");
        assert!(unset.message.contains("is not set"), "{unset}");

        kept.set("partner-x.activemq", Password, &format!("{drawn}-wrong"));
        let sending = near.clone();
        let sender = std::thread::spawn(move || sending.send("/queue/orders", b"x").err());
        let refused = far_end.accept_one(&listener).expect_err("refused");
        assert!(refused.message.contains("not authorized"), "{refused}");
        let wrong = sender.join().expect("thread").expect("refused");
        assert!(wrong.message.contains("ERROR: not authorized"), "{wrong}");
        assert!(!wrong.retryable, "{wrong}");

        kept.set("partner-x.activemq", Password, &drawn);
        let sender = std::thread::spawn(move || near.send("/queue/orders", b"right"));
        let mut session = far_end.accept_one(&listener).expect("admitted");
        assert_eq!(session.connect().header("login"), Some("orders"));
        let sent = session.next_send().expect("sent").expect("one");
        assert_eq!(sent.bytes, b"right");
        sender.join().expect("thread").expect("sent");

        let unnamed = ActiveMqTransport::open(&location, Applies::Send, &given[..1]);
        let Err(refused) = unnamed.expect("built").presenting(kept.presenting("x")) else {
            panic!("no user is named");
        };
        assert!(refused.message.contains("\"user\" setting"), "{refused}");
    }

    /// A Party's `password` identity logs in as the user it names, with its
    /// own secret, where the Location names no user: the far end sees the
    /// Party, and no record of the identity says its secret.
    #[test]
    fn a_partys_identity_logs_in_as_its_user_and_never_says_its_secret() {
        use transport::secured::Kept;
        let kept = std::sync::Arc::new(Kept::default());
        let drawn = Kept::drawn();
        kept.set("party-x.activemq", xcore::SecretKind::Password, &drawn);
        let far_end = ActiveMqTransport::new("127.0.0.1:0", "/queue/orders")
            .logging_in(Login::new("party-x-user", &drawn))
            .timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let given = [
            given("destination", "/queue/orders"),
            given("timeout", "2s"),
        ];
        let party = kept.party(
            "party-x",
            &[(transport::Frame::Login, "party-x-user", "party-x.activemq")],
        );
        assert!(!format!("{party:?}").contains(&drawn), "never its secret");
        let near = ActiveMqTransport::open(&format!("activemq://{address}"), Applies::Send, &given)
            .expect("built")
            .presenting(party)
            .expect("the Party names its user");
        let sender = std::thread::spawn(move || near.send("/queue/orders", b"party"));
        let mut session = far_end.accept_one(&listener).expect("admitted");
        assert_eq!(session.connect().header("login"), Some("party-x-user"));
        let sent = session.next_send().expect("sent").expect("one");
        assert_eq!(sent.bytes, b"party");
        sender.join().expect("thread").expect("sent");
    }

    #[test]
    fn the_loopback_round_returns_the_payload_and_its_origin() {
        let loopback = ActiveMqTransport::loopback();
        let arrived = loopback.round(b"sent").expect("round");
        assert_eq!(arrived.bytes, b"sent");
        assert!(arrived.origin_uri.starts_with("activemq://127.0.0.1:"));
        assert!(arrived.origin_uri.contains("/queue/probe"));
        assert_matches!(loopback.ceiling(), None);
        assert_matches!(loopback.refuses(b"anything"), None);
    }

    #[test]
    fn the_loopback_returns_the_edge_payloads_whole() {
        let loopback = ActiveMqTransport::loopback();
        for (name, payload) in [edge_payloads(), sized_payloads()].concat() {
            let arrived = loopback.round(&payload).expect(name);
            assert!(arrived.bytes == payload, "{name} came back changed");
        }
    }
}
