# xmip-core-transport-activemq

ActiveMQ transport over STOMP 1.2 (Simple Text Oriented Messaging Protocol), which ActiveMQ Classic and Artemis both listen for on port 61613: one MESSAGE is one Stream, its destination kept beside it. A queue or a topic is a Location, `/queue/orders` or `/topic/prices`. A Receive Location subscribes with client-individual acknowledgement and takes what the broker delivers; a Send Location sends with a receipt, so the broker holds the message before the send counts as done. `Session`, one client's worth of broker, is the far end the tests and the System Tests stand up; no Location accepts clients itself. OpenWire, the brokers' native binary protocol, would be a technology of its own. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

## Sending and receiving

A Send Location sends on a client connected once per broker and kept (`transport::Pool`), each SEND receipted and carrying `persistent:true`, so the receipt is for a message the broker keeps on storage, unless `persistent` is off. It sends to the destination its `destination` setting names, on the broker its address names (`Configured::own_target` is `transport::destination::OWN`, read through `transport::destination::named`). A target naming another still wins: `/queue/invoices`, or `activemq://host:61613/queue/invoices` (ADR-0064, amendment 2026-11-10).

A Receive Location subscribes once: its first receive connects and subscribes, and the subscription stays attached between receives. Each receive hands on one delivery, at once where it has come, and waits only where none has: for the timeout where one is set, and until the node stops where none is (`transport::Pool::delivered`). A subscription the broker closed is replaced.

## Acknowledgement

A message is answered after the runtime's whole receive cycle, never as it arrives, on the subscription that received it:

- **Accepted**: ACK.
- **Refused**: NACK. The client did not consume it, and the broker discards it or puts it in its dead letter queue as its policy says (STOMP 1.2, NACK); ActiveMQ Classic does so at once.
- **Failed**: nothing. STOMP 1.2 has no frame that asks a broker to deliver a message again, but a message a `client-individual` subscription left unanswered is the broker's again once its connection ends. So a failed message marks the subscription (`Client::withhold`), later verdicts of the same cycle still answer on it, and the next receive lets it go and subscribes anew; the broker delivers the failed message again.

An ack id names a message on one connection only, so where the broker closed that subscription meanwhile, no other is opened: the broker delivers again what that connection had not answered. Each answer is a single frame on the kept connection, and no reply is awaited. The far end `Session` puts what a connection left unanswered back on its queue when the connection ends, as a broker does, and reports a NACK as `Event::Nacked`.

A node that dies after its Ledger has the Message and before the broker has its answer is delivered it again, so a receive is at least once: a message-id can be what its producer chose, over another protocol or in the SEND itself, so it is no record of what was received (`Arrived::with_record`). Until 2026-12-25 it was, and a second message under an id already seen was acknowledged and lost.

## The deduplication key

A keyed send (`Outgoing::key`) carries the Journey's identifier in the SEND frame's `_AMQ_DUPL_ID` header (`client::DUPLICATE_ID`), the same on every attempt on one Journey. Artemis takes a STOMP header as a message property, and this one is its duplicate detection id: a SEND whose id the address already holds within its cache is dropped. ActiveMQ Classic has no such detection over STOMP and hands the header to its consumer as a property, which recognizes the repeat by it. An unkeyed `send` carries none.

## Security

- **The wire.** Receives and sends alike cross it in the clear; no TLS (Transport Layer Security) is linked.
- **What it presents.** A login, on a send and on a receive alike (`Configured::FRAMES`, `Login`): CONNECT carries the user as its `login` and a password as its `passcode`, read as each connection opens, never per Message on a kept one (ADR-0019, amendment 2026-11-25). The passcode is either the Location's own `secret`, sent as it is held beside its `user` setting, or comes from a Party's `password` identity (ADR-0019 clause 3), logging in as the user that identity names with the password [xmip-core-authenticate-password](https://github.com/xmip-io/xmip-core-authenticate-password)'s presenter gives (`transport::presenting::logged_in`). The service links that presenter wherever it links activemq (ADR-0019, amendment 2026-12-05). A Location naming no `user` and handed no Party presents no login; one naming its own secret and no `user` is refused as the node starts. The far end `Session` admits only the login it is given, answering any other with `ERROR`, `not authorized`.
- **Not spoken yet.** STOMP over TLS, so the passcode crosses the wire in the clear (open problem 278).

## The declaration

`src/declaration.rs` declares the settings and the scheme, `activemq`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration).

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `destination` | both | required | the queue or topic subscribed to, and the send's default target |
| `user` | both | optional | the login CONNECT presents; none when left out |
| `persistent` | send | on | the broker keeps each message on storage through its restart; off, a restart loses what no consumer took |
| `timeout` | both | optional | how long a stalled broker or a quiet destination is waited on |

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.
