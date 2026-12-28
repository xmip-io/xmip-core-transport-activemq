//! Both ends of the `activemq` technology on one machine: its loopback, the
//! far end that takes one SEND, and the near end that makes it.

use std::net::TcpListener;

use transport::error::{Result, protocol_error};
use transport::listening::{Accepting, Listening};
use transport::loopback::{FarEnd, LOOPBACK_TIMEOUT, Loopback};
use transport::{ArrivalIdentity, Configured, Taken, Transport};

use crate::ActiveMqTransport;

impl ActiveMqTransport {
    /// Both ends on this machine: an ephemeral local port, the loopback
    /// timeout, one queue called `/queue/probe`.
    #[must_use]
    pub fn loopback() -> Self {
        Self::new("127.0.0.1:0", "/queue/probe").timing_out_after(LOOPBACK_TIMEOUT)
    }
}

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
