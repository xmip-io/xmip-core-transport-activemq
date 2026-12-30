//! STOMP 1.2 on the wire: a command line, header lines, a blank line, a
//! body, and the NUL that ends the frame.
//!
//! Header values escape `\r`, `\n`, `:` and `\` as `\r`, `\n`, `\c` and
//! `\\` — except in CONNECT and CONNECTED, which the specification leaves
//! unescaped for the sake of STOMP 1.0 brokers. A `content-length` header
//! says how long the body is, which is what lets a body carry NUL; without
//! one the body runs to the first NUL. Bare newlines between frames are
//! heart-beats and are skipped.

use std::fmt::{self, NumBuffer};
use std::io::{BufRead, Write};

use net::MAX_BODY;
use net::ceiling;
use net::read;
use transport::error::{Result, classify, protocol_error};

/// The header a CONNECT carries the login's secret in.
const PASSCODE: &str = "passcode";
/// The header that says how long the body is.
const CONTENT_LENGTH: &str = "content-length";

/// One frame, either direction.
#[derive(Clone, PartialEq, Eq)]
pub struct Frame {
    pub command: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// Every header shown but a [`PASSCODE`]'s value: a CONNECT carries the
/// login's secret there.
impl fmt::Debug for Frame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let headers: Vec<(&str, &str)> = self
            .headers
            .iter()
            .map(|(name, value)| {
                let shown = if name == PASSCODE {
                    "(secret)"
                } else {
                    value.as_str()
                };
                (name.as_str(), shown)
            })
            .collect();
        f.debug_struct("Frame")
            .field("command", &self.command)
            .field("headers", &headers)
            .field("body", &self.body)
            .finish()
    }
}

impl Frame {
    /// `command`, no headers, no body.
    #[must_use]
    pub fn new(command: impl Into<String>) -> Self {
        Self {
            command: command.into(),
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    /// With this header too.
    #[must_use]
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// With this body.
    #[must_use]
    pub fn with_body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }

    /// The first value of `name`: STOMP says the first repetition wins.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

/// Whether the headers of `command` are written bare.
fn unescaped(command: &str) -> bool {
    command == "CONNECT" || command == "CONNECTED"
}

/// `frame` as bytes on the wire, `content-length` added where the body is
/// not empty.
#[must_use]
pub fn encode(frame: &Frame) -> Vec<u8> {
    // The lines as they stand bare and the body, with room for the
    // content-length line, the blank line and the NUL.
    let lines = frame
        .headers
        .iter()
        .fold(frame.command.len(), |sum, (name, value)| {
            sum.saturating_add(name.len())
                .saturating_add(value.len())
                .saturating_add(2)
        });
    let mut out = Vec::with_capacity(lines.saturating_add(frame.body.len()).saturating_add(40));
    put(
        &mut out,
        &frame.command,
        frame
            .headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str())),
        &frame.body,
    );
    out
}

/// Append a frame to `out` from where its parts are held: `command`, each
/// of `headers`, `content-length` where the body is not empty and no
/// header says it, the blank line, `body` and the NUL that ends it.
pub fn put<'a>(
    out: &mut Vec<u8>,
    command: &str,
    headers: impl IntoIterator<Item = (&'a str, &'a str)>,
    body: &[u8],
) {
    let plain = unescaped(command);
    out.extend_from_slice(command.as_bytes());
    out.push(b'\n');
    let mut length_said = false;
    for (name, value) in headers {
        length_said |= name == CONTENT_LENGTH;
        if plain {
            out.extend_from_slice(name.as_bytes());
            out.push(b':');
            out.extend_from_slice(value.as_bytes());
        } else {
            escape_into(out, name);
            out.push(b':');
            escape_into(out, value);
        }
        out.push(b'\n');
    }
    if !body.is_empty() && !length_said {
        out.extend_from_slice(CONTENT_LENGTH.as_bytes());
        out.push(b':');
        out.extend_from_slice(body.len().format_into(&mut NumBuffer::new()).as_bytes());
        out.push(b'\n');
    }
    out.push(b'\n');
    out.extend_from_slice(body);
    out.push(0);
}

/// A frame written to `peer` from where its parts are held, in `buffer`,
/// which is kept between frames, and flushed: the peer waits on each.
///
/// # Errors
/// Where the connection broke.
pub fn send<'a>(
    peer: &mut impl Write,
    buffer: &mut Vec<u8>,
    command: &str,
    headers: impl IntoIterator<Item = (&'a str, &'a str)>,
    body: &[u8],
) -> Result<()> {
    put(buffer, command, headers, body);
    let written = peer.write_all(buffer);
    buffer.clear();
    written.map_err(|e| classify("writing a frame", &e))?;
    peer.flush().map_err(|e| classify("flushing a frame", &e))
}

/// Read one frame, or `None` when the peer closed between frames.
///
/// # Errors
/// A connection that closes mid-frame, a header line without a colon, a
/// body over [`MAX_BODY`], or a body that does not end in NUL.
pub fn read(reader: &mut impl BufRead) -> Result<Option<Frame>> {
    let command = loop {
        let Some(line) = read::line(reader)? else {
            return Ok(None);
        };
        if !line.is_empty() {
            break line;
        }
    };
    let mut frame = Frame::new(command);
    loop {
        let line = read::line(reader)?
            .ok_or_else(|| protocol_error("a frame that ends in its headers"))?;
        if line.is_empty() {
            break;
        }
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| protocol_error(format!("a header line without a colon: {line}")))?;
        if unescaped(&frame.command) {
            frame.headers.push((name.to_string(), value.to_string()));
        } else {
            frame.headers.push((unescape(name)?, unescape(value)?));
        }
    }
    frame.body = match frame.header(CONTENT_LENGTH) {
        Some(length) => counted(reader, length)?,
        None => bare(reader)?,
    };
    Ok(Some(frame))
}

/// A body of `length` bytes, and the NUL after it.
fn counted(reader: &mut impl BufRead, length: &str) -> Result<Vec<u8>> {
    let length: usize = length.parse().map_err(|unread| {
        protocol_error(format!(
            "a content-length that is not a number: {length}, {unread}"
        ))
    })?;
    ceiling::within(length, MAX_BODY, "Xmip reads in one body")?;
    let with_nul = length.checked_add(1).ok_or_else(|| {
        protocol_error(format!("a content-length past what Xmip counts, {length}"))
    })?;
    let mut body = read::exact(reader, with_nul, "a frame body")?;
    if body.pop() != Some(0) {
        return Err(protocol_error("a body not followed by NUL"));
    }
    Ok(body)
}

/// A body that runs to the first NUL.
fn bare(reader: &mut impl BufRead) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    read::until(reader, 0, MAX_BODY + 1, &mut body)?;
    if body.pop() != Some(0) {
        return Err(protocol_error("a frame that ends before its NUL"));
    }
    Ok(body)
}

/// `text` with STOMP's four escapes, appended to `out`. The four are
/// ASCII, and no byte of a character past ASCII is, so they are found byte
/// by byte.
fn escape_into(out: &mut Vec<u8>, text: &str) {
    for byte in text.bytes() {
        match byte {
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b':' => out.extend_from_slice(b"\\c"),
            b'\\' => out.extend_from_slice(b"\\\\"),
            other => out.push(other),
        }
    }
}

fn unescape(text: &str) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('r') => out.push('\r'),
            Some('n') => out.push('\n'),
            Some('c') => out.push(':'),
            Some('\\') => out.push('\\'),
            other => {
                return Err(protocol_error(format!(
                    "an escape STOMP does not define: \\{}",
                    other.unwrap_or(' ')
                )));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    fn round_trip(frame: &Frame) -> Frame {
        let bytes = encode(frame);
        read(&mut bytes.as_slice()).expect("read").expect("one")
    }

    #[test]
    fn a_frame_round_trips_with_its_escapes_and_its_nul() {
        let send = Frame::new("SEND")
            .with_header("destination", "/queue/orders")
            .with_header("odd", "a:b\\c\nd\re")
            .with_body(b"one\0two");
        let bytes = encode(&send);
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.starts_with("SEND\ndestination:/queue/orders\nodd:a\\cb\\\\c\\nd\\re\n"));
        assert!(text.contains("content-length:7\n\n"));
        assert!(bytes.ends_with(b"one\0two\0"));
        let back = round_trip(&send);
        assert_eq!(back.header("odd"), Some("a:b\\c\nd\re"));
        assert_eq!(back.body, b"one\0two");
        let connect = Frame::new("CONNECT").with_header("host", "a:b");
        assert!(encode(&connect).starts_with(b"CONNECT\nhost:a:b\n\n"));
        assert_eq!(round_trip(&connect).header("host"), Some("a:b"));
        assert_eq!(round_trip(&Frame::new("DISCONNECT")).body, [] as [u8; 0]);
    }

    #[test]
    fn a_frame_shown_never_shows_its_passcode() {
        let connect = Frame::new("CONNECT")
            .with_header("login", "xmip")
            .with_header(PASSCODE, "the-password");
        let shown = format!("{connect:?}");
        assert!(shown.contains("xmip"), "{shown}");
        assert!(!shown.contains("the-password"), "{shown}");
    }

    #[test]
    fn heart_beats_are_skipped_and_a_bare_body_runs_to_nul() {
        let wire = b"\n\r\n\nMESSAGE\r\nmessage-id:1\r\n\r\nhello\0\n\n";
        let mut reader = &wire[..];
        let frame = read(&mut reader).expect("read").expect("one");
        assert_eq!(frame.command, "MESSAGE");
        assert_eq!(frame.body, b"hello");
        assert_matches!(read(&mut reader).expect("closed"), None);
    }

    #[test]
    fn what_is_not_stomp_is_refused() {
        assert_matches!(read(&mut &b"SEND\nno colon\n\n\0"[..]), Err(_), "colon");
        assert_matches!(read(&mut &b"SEND\n"[..]), Err(_), "ends in headers");
        assert_matches!(read(&mut &b"SEND\n\nbody without nul"[..]), Err(_));
        assert_matches!(read(&mut &b"SEND\ncontent-length:3\n\nabcd"[..]), Err(_));
        assert_matches!(read(&mut &b"SEND\ncontent-length:x\n\n\0"[..]), Err(_));
        assert_matches!(read(&mut &b"SEND\na:\\q\n\n\0"[..]), Err(_), "escape");
        assert_matches!(
            read(&mut &b"SEND\ncontent-length:99999999999\n\n"[..]),
            Err(_)
        );
    }
}
