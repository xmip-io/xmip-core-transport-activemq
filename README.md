# xmip-core-transport-activemq

ActiveMQ transport: STOMP 1.2 to ActiveMQ Classic and Artemis — connect, send with receipt, subscribe with client-individual acknowledgment — a queue or topic is a Location. A technology of [xmip-core-transport](https://github.com/IlleNilsson/xmip-core-transport).

A Send Location sends on a client connected once per broker and kept (`transport::Pool`), each SEND receipted; the login is the transport capability's `Login`. Until 2026-09-27 every send connected and disconnected.

CONNECT presents the Location's `user` as its `login` and the password of the secret the Location names as its `passcode`, read as each connection opens, never per Message on a kept one (ADR-0019, amendment 2026-11-25); a Location that names no `user` presents no login, and one that names its own secret and no `user` is refused as the node starts. A Location presenting a Party's `password` identity (ADR-0019 clause 3, amendment 2026-12-04: `Configured::FRAMES` = `Login`, which `authenticate/password` presents) logs in as the user that identity names, with its own secret. Until 2026-11-25 a Location naming a secret was refused as the node started, and no Location presented a login. The far end `Session` admits only the login it is given, answering any other `ERROR` with the message `not authorized`.

A Receive Location subscribes once: its first receive connects and subscribes, and the subscription stays attached between receives; each receive takes what came until the broker is quiet for the timeout (`transport::pool::delivered`). A subscription the broker closed is replaced. Until 2026-09-28 every receive connected, subscribed and disconnected.

A message is answered after the runtime's whole receive cycle, never as it arrives: ACK on the subscription that received it when the cycle accepted it; NACK when it refused it — the client did not consume it, and the broker discards it or puts it in its dead letter queue as its policy says (STOMP 1.2, NACK), ActiveMQ Classic at once; nothing when the cycle failed. STOMP 1.2 has no frame that asks a broker to deliver a message again: a message a `client-individual` subscription left unanswered is the broker's again once its connection ends, so a failed message marks the subscription (`Client::withhold`), later verdicts of the same cycle still answer on it, and the next receive lets it go and subscribes anew; the broker delivers the failed message again. `Session` puts what a connection left unanswered back on its queue when the connection ends, as a broker does. An ack id names a message on one connection only, so where the broker closed that subscription meanwhile no other is opened: the broker delivers again what that connection had not answered. The answer is one frame written on the kept connection, nothing waited for; `Session` reports a NACK as `Event::Nacked`. Until 2026-10-02 a message was acknowledged as it was received.

A send target is read by `net::Target` in [xmip-core-library-net](https://github.com/IlleNilsson/xmip-core-library-net), the one reading of a URI every technology calls: scheme, authority, path and decoded query. Until 2026-09-28 it was read through the transport capability's `socket::target`, which split it on its first slash and left the query in the path.

A Send Location sends to the destination its `destination` setting names, on the broker its address names: it sends to the empty target (`Configured::own_target`, `transport::destination::OWN`), which it reads, through `transport::destination::named`, as that destination. A target naming another still wins — `/queue/invoices`, or `activemq://host:61613/queue/invoices` (ADR-0064, amendment 2026-11-10).

## The deduplication key

A keyed send (the key `Transport::send_from` is handed, `Outgoing::key`; built 2026-10-04) carries the Journey's identifier in the SEND frame's `_AMQ_DUPL_ID` header (`client::DUPLICATE_ID`), the same on every attempt on one Journey. Artemis takes a STOMP header as a message property, and this one is its duplicate detection id: a SEND whose id the address already holds within its cache is dropped. `ActiveMQ` Classic has no such detection over STOMP and hands the header to its consumer as a property, which recognizes the repeat by it. An unkeyed `send` carries none.

## The declaration

What a Location of this technology is configured with is two `const`s in its `declaration` module, `src/declaration.rs`, beside the code, which `Configured` reads (ADR-0064, amendment 2026-11-26): `declaration::SETTINGS`, `destination`, `user` and `timeout`, and `SCHEMES`, `activemq`. Built with its `declaration` feature alone (`--no-default-features --features declaration`), the crate is those and nothing more: its code and every crate the code is built on are behind the default feature. So the library the surfaces load carries it without the code, through the gathering crate xmip-core-declaration (open problem 48), and the language server and the desktop suggest and check an `ActiveMQ` Location's settings though no node in their process loaded the technology. `test/Declaration.Test.ps1` in the estate holds that the declaration builds nothing the transport capability does not.

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`IlleNilsson/.github@v1`.
