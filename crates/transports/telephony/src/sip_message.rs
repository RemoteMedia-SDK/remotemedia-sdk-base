//! SIP messages as they are on the wire: any request or response, every
//! header in order.
//!
//! [`crate::sip`] holds the older request-only parser for hosts that drive
//! the transport datagram by datagram.

use crate::{Error, Result};
use std::fmt::Write as _;
use std::net::{IpAddr, SocketAddr};

/// First line of a SIP message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StartLine {
    Request { method: String, uri: String },
    Response { code: u16 },
}

/// A parsed SIP message. Not for logs as it is: the body can hold media keys.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct SipMessage {
    pub start: StartLine,
    /// Lower-case full names (compact forms expanded) and values, in order.
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl std::fmt::Debug for SipMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SipMessage")
            .field("start", &self.start)
            .field("headers", &self.headers)
            .finish_non_exhaustive()
    }
}

impl SipMessage {
    pub fn parse(datagram: &[u8]) -> Result<Self> {
        // Display names may hold any bytes; nothing we act on does.
        let text = String::from_utf8_lossy(datagram);
        let text = text.trim_start_matches(['\r', '\n']);
        let (head, body) = text
            .split_once("\r\n\r\n")
            .or_else(|| text.split_once("\n\n"))
            .unwrap_or((text, ""));
        let mut lines = head.lines();
        let start = parse_start(lines.next().unwrap_or_default())?;

        let mut headers: Vec<(String, String)> = Vec::new();
        for line in lines {
            if line.starts_with([' ', '\t']) {
                // A folded header goes on.
                if let Some((_, value)) = headers.last_mut() {
                    value.push(' ');
                    value.push_str(line.trim());
                }
                continue;
            }
            let (name, value) = line
                .split_once(':')
                .ok_or_else(|| Error::Sip("invalid SIP header line".into()))?;
            headers.push((full_name(name), value.trim().to_string()));
        }

        let mut message = Self {
            start,
            headers,
            body: body.to_string(),
        };
        if let Some(length) = message
            .header("content-length")
            .and_then(|length| length.parse::<usize>().ok())
        {
            if length > message.body.len() {
                return Err(Error::Sip("SIP body is cut short".into()));
            }
            if message.body.is_char_boundary(length) {
                message.body.truncate(length);
            }
        }
        for required in ["via", "from", "to", "call-id", "cseq"] {
            if message.header(required).is_none() {
                return Err(Error::Sip(format!("SIP message without {required}")));
            }
        }
        Ok(message)
    }

    /// The first header of this (lower-case, full) name.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    /// Every element of a list header, across lines and commas.
    pub fn list(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(key, _)| key == name)
            .flat_map(|(_, value)| split_list(value))
            .collect()
    }

    pub fn call_id(&self) -> &str {
        self.header("call-id").unwrap_or_default()
    }

    pub fn from_tag(&self) -> &str {
        tag(self.header("from").unwrap_or_default()).unwrap_or_default()
    }

    pub fn to_tag(&self) -> Option<&str> {
        tag(self.header("to").unwrap_or_default())
    }

    /// Number and method of the CSeq header.
    pub fn cseq(&self) -> Option<(u32, &str)> {
        let (number, method) = self.header("cseq")?.split_once(char::is_whitespace)?;
        Some((number.trim().parse().ok()?, method.trim()))
    }

    pub fn top_via(&self) -> &str {
        self.list("via").first().copied().unwrap_or_default()
    }

    /// The option tags of `name` (`supported`, `require`).
    pub fn has_option(&self, name: &str, option: &str) -> bool {
        self.list(name)
            .iter()
            .any(|value| value.eq_ignore_ascii_case(option))
    }
}

fn parse_start(line: &str) -> Result<StartLine> {
    let invalid = || Error::Sip(format!("invalid SIP start line: {line:?}"));
    let mut parts = line.split_whitespace();
    let (first, second) = (
        parts.next().ok_or_else(invalid)?,
        parts.next().ok_or_else(invalid)?,
    );
    if first == "SIP/2.0" {
        let code = second.parse().map_err(|_| invalid())?;
        if !(100..700).contains(&code) {
            return Err(invalid());
        }
        return Ok(StartLine::Response { code });
    }
    if parts.next() != Some("SIP/2.0") || parts.next().is_some() {
        return Err(invalid());
    }
    Ok(StartLine::Request {
        method: first.to_string(),
        uri: second.to_string(),
    })
}

fn full_name(name: &str) -> String {
    let name = name.trim().to_ascii_lowercase();
    match name.as_str() {
        "i" => "call-id",
        "f" => "from",
        "t" => "to",
        "v" => "via",
        "m" => "contact",
        "c" => "content-type",
        "l" => "content-length",
        "k" => "supported",
        "x" => "session-expires",
        "r" => "refer-to",
        "b" => "referred-by",
        "s" => "subject",
        "e" => "content-encoding",
        _ => return name,
    }
    .to_string()
}

/// Split at the commas outside quotes and angle brackets.
fn split_list(value: &str) -> Vec<&str> {
    let (mut parts, mut start) = (Vec::new(), 0);
    let (mut quoted, mut bracket, mut escaped) = (false, false, false);
    for (at, char) in value.char_indices() {
        if std::mem::take(&mut escaped) {
            continue;
        }
        match char {
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            '<' if !quoted => bracket = true,
            '>' if !quoted => bracket = false,
            ',' if !quoted && !bracket => {
                parts.push(value[start..at].trim());
                start = at + 1;
            }
            _ => {}
        }
    }
    parts.push(value[start..].trim());
    parts.retain(|part| !part.is_empty());
    parts
}

/// The header parameters after a name-addr or a Via value.
fn header_params(value: &str) -> &str {
    let after = match value.rfind('>') {
        Some(end) => &value[end + 1..],
        None => value,
    };
    after.split_once(';').map_or("", |(_, params)| params)
}

/// A parameter of a header value: `Some("")` when it has no value.
pub(crate) fn param<'a>(value: &'a str, name: &str) -> Option<&'a str> {
    find_param(header_params(value), name)
}

/// A parameter of a URI, as in `sip:host;lr`.
pub(crate) fn uri_param<'a>(uri: &'a str, name: &str) -> Option<&'a str> {
    let params = uri.split_once(';')?.1;
    find_param(params.split('?').next().unwrap_or(params), name)
}

fn find_param<'a>(params: &'a str, name: &str) -> Option<&'a str> {
    params.split(';').find_map(|param| {
        let (key, value) = param.split_once('=').unwrap_or((param, ""));
        key.trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim().trim_matches('"'))
    })
}

pub(crate) fn tag(value: &str) -> Option<&str> {
    param(value, "tag").filter(|tag| !tag.is_empty())
}

/// The URI of a `From`, `To`, `Contact` or `Route` value.
pub(crate) fn uri(value: &str) -> &str {
    match value.rfind('<') {
        Some(start) => value[start + 1..]
            .split('>')
            .next()
            .unwrap_or_default()
            .trim(),
        None => value.split(';').next().unwrap_or_default().trim(),
    }
}

/// The number or name a URI addresses: `sip:+15550100@host` is `+15550100`.
pub(crate) fn user(uri: &str) -> String {
    let rest = uri.split_once(':').map_or(uri, |(_, rest)| rest);
    let is_tel = uri.to_ascii_lowercase().starts_with("tel:");
    let user = match rest.split_once('@') {
        Some((user, _)) => user,
        None if is_tel => rest,
        None => "",
    };
    // `;phone-context=` and `:password` are not part of it.
    let user = user.split([';', ':']).next().unwrap_or_default();
    percent_decode(user)
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let (mut out, mut at) = (Vec::with_capacity(bytes.len()), 0);
    while at < bytes.len() {
        let hex = (bytes[at] == b'%')
            .then(|| value.get(at + 1..at + 3))
            .flatten()
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match hex {
            Some(byte) => {
                out.push(byte);
                at += 3;
            }
            None => {
                out.push(bytes[at]);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn is_sips(uri: &str) -> bool {
    uri.get(..5)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("sips:"))
}

/// Host and port of a SIP URI.
pub(crate) fn host_port(uri: &str, default_port: u16) -> Option<(String, u16)> {
    let rest = uri.split_once(':').map_or(uri, |(_, rest)| rest);
    let rest = rest.rsplit_once('@').map_or(rest, |(_, host)| host);
    let host = rest.split([';', '?', '>']).next()?.trim();
    split_host_port(host, default_port)
}

/// Host and port of the `sent-by` part of a Via value.
pub(crate) fn via_sent_by(via: &str) -> Option<(String, u16)> {
    let sent_by = via.split_once(char::is_whitespace)?.1;
    split_host_port(sent_by.split(';').next()?.trim(), 5060)
}

fn split_host_port(host: &str, default_port: u16) -> Option<(String, u16)> {
    if host.is_empty() {
        return None;
    }
    if let Some(rest) = host.strip_prefix('[') {
        let (address, port) = rest.split_once(']')?;
        let port = port
            .strip_prefix(':')
            .map_or(Some(default_port), |p| p.parse().ok())?;
        return Some((address.to_string(), port));
    }
    match host.rsplit_once(':') {
        Some((host, port)) => Some((host.trim().to_string(), port.trim().parse().ok()?)),
        None => Some((host.to_string(), default_port)),
    }
}

/// Where a response to a request from `peer` goes, and the Via value that
/// records it (RFC 3261, section 18.2; RFC 3581).
pub(crate) fn response_route(via: &str, peer: SocketAddr) -> (SocketAddr, String) {
    let sent_by = via_sent_by(via);
    let wants_rport = param(via, "rport").is_some();
    let mut out = String::with_capacity(via.len() + 40);
    // `rport` without a value gets one; `received` is ours to set.
    for (index, part) in via.split(';').enumerate() {
        let name = part.split('=').next().unwrap_or_default().trim();
        if index > 0
            && ["rport", "received"]
                .iter()
                .any(|p| name.eq_ignore_ascii_case(p))
        {
            continue;
        }
        if index > 0 {
            out.push(';');
        }
        out.push_str(part.trim());
    }
    let same_host = sent_by
        .as_ref()
        .and_then(|(host, _)| host.parse::<IpAddr>().ok())
        .is_some_and(|ip| ip == peer.ip());
    if !same_host || wants_rport {
        let _ = write!(out, ";received={}", peer.ip());
    }
    if wants_rport {
        let _ = write!(out, ";rport={}", peer.port());
        return (peer, out);
    }
    let port = sent_by.map_or(peer.port(), |(_, port)| port);
    (SocketAddr::new(peer.ip(), port), out)
}

/// Standard text of a status code.
pub(crate) fn reason_phrase(code: u16) -> &'static str {
    match code {
        100 => "Trying",
        180 => "Ringing",
        200 => "OK",
        300 => "Multiple Choices",
        301 => "Moved Permanently",
        302 => "Moved Temporarily",
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        410 => "Gone",
        415 => "Unsupported Media Type",
        420 => "Bad Extension",
        480 => "Temporarily Unavailable",
        481 => "Call/Transaction Does Not Exist",
        482 => "Loop Detected",
        484 => "Address Incomplete",
        486 => "Busy Here",
        487 => "Request Terminated",
        488 => "Not Acceptable Here",
        491 => "Request Pending",
        500 => "Server Internal Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        504 => "Server Time-out",
        600 => "Busy Everywhere",
        603 => "Decline",
        604 => "Does Not Exist Anywhere",
        606 => "Not Acceptable",
        _ => match code / 100 {
            1 => "Session Progress",
            2 => "OK",
            3 => "Redirection",
            4 => "Request Failure",
            5 => "Server Failure",
            _ => "Global Failure",
        },
    }
}

/// Header text from a host: one line, whatever it was given.
pub(crate) fn one_line(text: &str) -> String {
    text.chars()
        .map(|char| if char.is_control() { ' ' } else { char })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const INVITE: &str = "INVITE sip:+15550100@gw.example;user=phone SIP/2.0\r\n\
v: SIP/2.0/UDP 192.0.2.1:5080;branch=z9hG4bKa;rport, SIP/2.0/UDP 10.0.0.1;branch=z9hG4bKb\r\n\
Via: SIP/2.0/UDP 10.0.0.2;branch=z9hG4bKc\r\n\
Record-Route: <sip:p1.example;lr>,<sip:p2.example:5070;lr>\r\n\
f: \"Smith, <J>\" <sip:%2B15550199@192.0.2.1>;tag=abc\r\n\
t: <sip:+15550100@gw.example>\r\n\
i: id-1\r\n\
CSeq: 42 INVITE\r\n\
Subject: one\r\n two\r\n\
l: 4\r\n\r\nv=0\rtrailing";

    #[test]
    fn parses_compact_folded_and_listed_headers() {
        let message = SipMessage::parse(INVITE.as_bytes()).unwrap();
        assert_eq!(message.list("via").len(), 3);
        assert_eq!(
            message.list("record-route"),
            ["<sip:p1.example;lr>", "<sip:p2.example:5070;lr>"]
        );
        assert_eq!(message.from_tag(), "abc");
        assert_eq!(message.to_tag(), None);
        assert_eq!(message.cseq(), Some((42, "INVITE")));
        assert_eq!(message.header("subject"), Some("one two"));
        assert_eq!(message.body, "v=0\r");
        assert_eq!(user(uri(message.header("from").unwrap())), "+15550199");
        let StartLine::Request { uri, .. } = &message.start else {
            panic!("a request");
        };
        assert_eq!(user(uri), "+15550100");
    }

    #[test]
    fn refuses_what_is_not_sip() {
        for bad in [
            &b""[..],
            b"\r\n\r\n",
            b"GET / HTTP/1.1\r\n\r\n",
            b"INVITE sip:a SIP/2.0\r\n\r\n",
            b"SIP/2.0 99 x\r\n\r\n",
            b"\xff\xfe\x00\x01",
        ] {
            assert!(SipMessage::parse(bad).is_err());
        }
        let cut = INVITE.replace("l: 4", "l: 400");
        assert!(SipMessage::parse(cut.as_bytes()).is_err());
    }

    #[test]
    fn reads_uris() {
        assert_eq!(user("tel:+1555;phone-context=x"), "+1555");
        assert_eq!(user("sip:gw.example"), "");
        assert_eq!(
            host_port("sip:a@h.example:5070;lr", 5060),
            Some(("h.example".into(), 5070))
        );
        assert_eq!(
            host_port("sip:[2001:db8::1]:5062", 5060),
            Some(("2001:db8::1".into(), 5062))
        );
        assert_eq!(host_port("sips:h", 5061), Some(("h".into(), 5061)));
        assert_eq!(uri_param("sip:h;transport=udp;lr", "lr"), Some(""));
        assert_eq!(uri("sip:a@h;tag=1"), "sip:a@h");
        assert_eq!(tag("<sip:a;tag=no>;x=1;TAG=yes"), Some("yes"));
    }

    #[test]
    fn answers_go_where_the_request_says() {
        let peer = "203.0.113.9:40000".parse().unwrap();
        // With rport: back to the source, through its NAT.
        let (to, via) = response_route("SIP/2.0/UDP 10.0.0.1:5060;rport;branch=z9hG4bKa", peer);
        assert_eq!(to, peer);
        assert_eq!(
            via,
            "SIP/2.0/UDP 10.0.0.1:5060;branch=z9hG4bKa;received=203.0.113.9;rport=40000"
        );
        // Without: to the source address, on the port the Via names.
        let (to, via) = response_route("SIP/2.0/UDP 203.0.113.9:5080;branch=z9hG4bKa", peer);
        assert_eq!(to, "203.0.113.9:5080".parse().unwrap());
        assert_eq!(via, "SIP/2.0/UDP 203.0.113.9:5080;branch=z9hG4bKa");
    }
}
