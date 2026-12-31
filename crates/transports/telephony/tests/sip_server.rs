//! `SipServer` against a phone that behaves as the network makes it: repeats,
//! losses, changes of mind.

use remotemedia_core::manifest::{Manifest, NodeManifest};
use remotemedia_core::transport::PipelineExecutor;
use remotemedia_telephony::rtp::{RtpOutboundMediaSession, RtpPacket};
use remotemedia_telephony::*;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time::{timeout, Instant};

const SECOND: Duration = Duration::from_secs(1);

/// Says back what it hears.
fn echo() -> Arc<Manifest> {
    let node = NodeManifest {
        id: "echo".into(),
        node_type: "PassThrough".into(),
        ..Default::default()
    };
    Arc::new(Manifest {
        version: "v1".into(),
        nodes: vec![node],
        ..Default::default()
    })
}

fn config() -> TelephonyTransportConfig {
    // Tests run at the same time: ports of their own.
    static NEXT: AtomicU16 = AtomicU16::new(21_000);
    let start = NEXT.fetch_add(40, Ordering::Relaxed);
    TelephonyTransportConfig {
        sip_bind_address: "127.0.0.1:0".into(),
        allowed_peers: vec!["127.0.0.0/8".into()],
        rtp_port_start: start,
        rtp_port_end: start + 38,
        ..Default::default()
    }
}

async fn server(config: TelephonyTransportConfig) -> SipServer {
    let executor = Arc::new(PipelineExecutor::new().unwrap());
    SipServer::bind(config, executor).await.unwrap()
}

struct Phone {
    sip: UdpSocket,
    rtp: UdpSocket,
    server: SocketAddr,
    call_id: String,
    cseq: u32,
    to_tag: String,
    /// The Contact of the server's 200, where a proper phone sends requests.
    target: String,
    media: Option<SocketAddr>,
    packetizer: RtpOutboundMediaSession,
}

impl Phone {
    async fn new(server: &SipServer, call_id: &str) -> Self {
        Self {
            sip: UdpSocket::bind("127.0.0.1:0").await.unwrap(),
            rtp: UdpSocket::bind("127.0.0.1:0").await.unwrap(),
            server: server.local_addr(),
            call_id: call_id.into(),
            cseq: 1,
            to_tag: String::new(),
            target: "sip:+15550100@127.0.0.1".into(),
            media: None,
            packetizer: RtpOutboundMediaSession::new(AudioCodec::Pcmu, 0, 7, 65_500, 0, 20)
                .unwrap(),
        }
    }

    fn sdp(&self, direction: &str) -> String {
        format!(
            "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\n\
             m=audio {} RTP/AVP 0 8 96\r\na=rtpmap:96 telephone-event/8000\r\na={direction}\r\n",
            self.rtp.local_addr().unwrap().port()
        )
    }

    fn message(&self, method: &str, cseq: u32, extra: &str, body: &str) -> String {
        let me = self.sip.local_addr().unwrap();
        let tag = if self.to_tag.is_empty() {
            String::new()
        } else {
            format!(";tag={}", self.to_tag)
        };
        // An ACK of a refusal and a CANCEL share the INVITE's branch.
        let branch = match method {
            "INVITE" | "CANCEL" => format!("INVITE{cseq}"),
            "ACK" if extra == "refused" => format!("INVITE{cseq}"),
            _ => format!("{method}{cseq}"),
        };
        let extra = if extra == "refused" { "" } else { extra };
        format!(
            "{method} {} SIP/2.0\r\n\
             Via: SIP/2.0/UDP {me};branch=z9hG4bK{}{branch};rport\r\n\
             From: \"A\" <sip:+15550199@127.0.0.1>;tag=phone\r\n\
             To: <sip:+15550100@127.0.0.1>{tag}\r\n\
             Call-ID: {}\r\nCSeq: {cseq} {method}\r\nContact: <sip:a@{me}>\r\n\
             {extra}Content-Length: {}\r\n\r\n{body}",
            self.target,
            self.call_id,
            self.call_id,
            body.len(),
        )
    }

    async fn send(&self, message: &str) {
        self.sip
            .send_to(message.as_bytes(), self.server)
            .await
            .unwrap();
    }

    async fn invite(&self) {
        self.send(&self.message("INVITE", 1, "", &self.sdp("sendrecv")))
            .await;
    }

    async fn receive(&self) -> String {
        let mut buf = [0; 4096];
        let (len, _) = timeout(3 * SECOND, self.sip.recv_from(&mut buf))
            .await
            .expect("a SIP message")
            .unwrap();
        String::from_utf8(buf[..len].to_vec()).unwrap()
    }

    async fn expect(&self, start: &str) -> String {
        let message = self.receive().await;
        assert!(message.starts_with(start), "wanted {start}, got {message}");
        message
    }

    /// Answer a request of the server.
    async fn answer(&self, request: &str, status: &str) {
        let copied: String = ["Via", "From", "To", "Call-ID", "CSeq"]
            .iter()
            .map(|name| format!("{name}: {}\r\n", header(request, name)))
            .collect();
        self.send(&format!(
            "SIP/2.0 {status}\r\n{copied}Content-Length: 0\r\n\r\n"
        ))
        .await;
    }

    async fn silent_for(&self, time: Duration) {
        let mut buf = [0; 4096];
        if let Ok(Ok((len, _))) = timeout(time, self.sip.recv_from(&mut buf)).await {
            panic!("unexpected {}", String::from_utf8_lossy(&buf[..len]));
        }
    }

    /// Read the 200 of the call.
    fn take_answer(&mut self, answer: &str) {
        self.to_tag = header(answer, "To").split("tag=").nth(1).unwrap().into();
        let port = answer
            .split("m=audio ")
            .nth(1)
            .unwrap()
            .split(' ')
            .next()
            .unwrap();
        self.media = Some(format!("127.0.0.1:{port}").parse().unwrap());
    }

    async fn ack(&self, cseq: u32) {
        self.send(&self.message("ACK", cseq, "", "")).await;
    }

    /// Dial and get through; `accept` runs the host's side.
    async fn call(&mut self, server: &SipServer, options: AcceptOptions) -> ActiveCall {
        self.invite().await;
        self.expect("SIP/2.0 100").await;
        let mut call = accept(server, options).await;
        let answer = self.expect("SIP/2.0 200").await;
        self.take_answer(&answer);
        self.ack(1).await;
        assert!(matches!(
            call.next_event().await,
            Some(CallEvent::Answered { .. })
        ));
        call
    }

    async fn speak(&mut self, level: f32, frames: usize) {
        let mut pace = tokio::time::interval(Duration::from_millis(20));
        for _ in 0..frames {
            pace.tick().await;
            let packet = self
                .packetizer
                .packetize_audio_datagram(&[level; 160])
                .unwrap();
            self.rtp
                .send_to(&packet, self.media.unwrap())
                .await
                .unwrap();
        }
    }

    /// RTP that arrives within `time`.
    async fn hear(&self, time: Duration) -> Vec<RtpPacket> {
        let until = Instant::now() + time;
        let mut buf = [0; 1500];
        let mut heard = Vec::new();
        while let Ok(Ok((len, _))) =
            tokio::time::timeout_at(until, self.rtp.recv_from(&mut buf)).await
        {
            heard.push(RtpPacket::parse(&buf[..len]).unwrap());
        }
        heard
    }
}

fn header<'a>(message: &'a str, name: &str) -> &'a str {
    message
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name}: ")))
        .unwrap_or_else(|| panic!("{name} in {message}"))
}

async fn accept(server: &SipServer, options: AcceptOptions) -> ActiveCall {
    let incoming = timeout(SECOND, server.next_call()).await.unwrap().unwrap();
    incoming.accept(options).await.unwrap()
}

async fn end_of(call: &mut ActiveCall) -> CallReport {
    loop {
        match timeout(5 * SECOND, call.next_event()).await.unwrap() {
            Some(CallEvent::Ended(report)) => {
                assert_eq!(call.next_event().await, None);
                return report;
            }
            Some(_) => {}
            None => panic!("no end"),
        }
    }
}

fn mulaw(samples: &[f32]) -> Vec<u8> {
    let mut packetizer = RtpOutboundMediaSession::new(AudioCodec::Pcmu, 0, 1, 0, 0, 20).unwrap();
    packetizer
        .packetize_audio_frame(samples)
        .unwrap()
        .payload
        .to_vec()
}

#[tokio::test]
async fn repeated_requests_get_the_same_answers_and_start_one_call() {
    let server = server(config()).await;
    let mut phone = Phone::new(&server, "repeats").await;
    phone.invite().await;
    phone.invite().await;
    let trying = phone.expect("SIP/2.0 100").await;
    assert_eq!(phone.receive().await, trying);

    let incoming = server.next_call().await.unwrap();
    assert_eq!(incoming.info().from, "+15550199");
    assert_eq!(incoming.info().to, "+15550100");
    incoming.ringing().await;
    let ringing = phone.expect("SIP/2.0 180").await;
    phone.invite().await;
    assert_eq!(phone.receive().await, ringing);

    let mut call = incoming.accept(AcceptOptions::new(echo())).await.unwrap();
    let answer = phone.expect("SIP/2.0 200").await;
    assert_eq!(header(&answer, "To"), header(&ringing, "To"));
    assert!(answer.contains("a=rtpmap:96 telephone-event/8000"));
    // Lost: it comes again, and again when asked for.
    assert_eq!(phone.receive().await, answer);
    phone.invite().await;
    assert_eq!(phone.receive().await, answer);
    phone.take_answer(&answer);
    phone.ack(1).await;
    phone.ack(1).await;
    assert!(matches!(
        call.next_event().await,
        Some(CallEvent::Answered { .. })
    ));
    phone.silent_for(1500 * Duration::from_millis(1)).await;
    assert_eq!(server.active_calls(), 1);
    assert!(timeout(Duration::from_millis(10), server.next_call())
        .await
        .is_err());

    let bye = phone.message("BYE", 2, "", "");
    phone.send(&bye).await;
    let goodbye = phone.expect("SIP/2.0 200").await;
    phone.send(&bye).await;
    assert_eq!(phone.receive().await, goodbye);
    let report = end_of(&mut call).await;
    assert_eq!(report.cause, EndCause::CallerHangup);
    assert_eq!(report.answer_proof, Some(AnswerProof::Ack));
    assert!(report.duration >= Duration::from_millis(1500), "{report:?}");
    assert!(report.duration < Duration::from_millis(2500), "{report:?}");
    assert_eq!(server.active_calls(), 0);
}

#[tokio::test]
async fn sends_a_steady_stream_and_counts_only_speech_as_speech() {
    let server = server(config()).await;
    let mut phone = Phone::new(&server, "steady").await;
    let options = AcceptOptions {
        tap: true,
        ..AcceptOptions::new(Arc::new(Manifest {
            version: "v1".into(),
            ..Default::default()
        }))
    };
    let mut call = phone.call(&server, options).await;
    let mut tap = call.take_tap().unwrap();
    let heard = phone.hear(SECOND).await;
    assert!((45..=55).contains(&heard.len()), "{}", heard.len());
    assert!(heard
        .windows(2)
        .all(|pair| pair[1].info.sequence == pair[0].info.sequence.wrapping_add(1)));
    let stats = call.handle().stats();
    assert_eq!(stats.agent_audio, Duration::ZERO);
    assert!(stats.silence_sent >= Duration::from_millis(900));
    let mut next = 0;
    while let Some(frame) = tap.try_recv() {
        assert_eq!(frame.index, next);
        assert!(!frame.sent_is_agent);
        next += 1;
    }
    assert!((45..=60).contains(&next), "{next}");
}

#[tokio::test]
async fn hanging_up_repeats_the_bye_until_it_is_answered() {
    let server = server(config()).await;
    let mut phone = Phone::new(&server, "hangup").await;
    let call = phone.call(&server, AcceptOptions::new(echo())).await;
    let handle = call.handle();
    let hangup = tokio::spawn(async move { handle.hangup("agent_done").await });
    let bye = phone.expect("BYE sip:a@127.0.0.1").await;
    assert!(header(&bye, "From").ends_with(&format!("tag={}", phone.to_tag)));
    assert!(header(&bye, "To").ends_with("tag=phone"));
    assert_eq!(phone.receive().await, bye);
    // The host knows at once; hangup() waits for the goodbye.
    let report = timeout(SECOND, call.handle().ended()).await.unwrap();
    assert_eq!(report.cause, EndCause::Host("agent_done".into()));
    assert!(!hangup.is_finished());
    phone.answer(&bye, "200 OK").await;
    assert_eq!(timeout(SECOND, hangup).await.unwrap().unwrap(), report);
    phone.silent_for(2 * SECOND).await;
}

#[tokio::test]
async fn an_answer_nobody_acknowledges_is_given_up() {
    let config = TelephonyTransportConfig {
        media_timeout_ms: 500,
        ..config()
    };
    let server = server(config).await;
    let mut phone = Phone::new(&server, "no-ack").await;
    phone.invite().await;
    phone.expect("SIP/2.0 100").await;
    let mut call = accept(&server, AcceptOptions::new(echo())).await;
    let answer = phone.expect("SIP/2.0 200").await;
    phone.take_answer(&answer);
    let started = Instant::now();
    // 500 ms, doubling to 4 s: repeated ten times in 32 s.
    let mut repeats = 0;
    let bye = loop {
        let mut buf = [0; 4096];
        let (len, _) = timeout(6 * SECOND, phone.sip.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let message = String::from_utf8(buf[..len].to_vec()).unwrap();
        if message != answer {
            break message;
        }
        repeats += 1;
    };
    assert!(bye.starts_with("BYE"), "{bye}");
    assert_eq!(repeats, 10);
    assert!(started.elapsed() >= 32 * SECOND);
    let report = end_of(&mut call).await;
    assert_eq!(report.cause, EndCause::NoAck);
    assert_eq!(
        (report.answered_at, report.duration),
        (None, Duration::ZERO)
    );
}

/// A call whose ACKs are all lost, as far as the server's 200.
async fn unacknowledged(server: &SipServer, name: &str, rings: bool) -> (Phone, ActiveCall) {
    let mut phone = Phone::new(server, name).await;
    phone.invite().await;
    phone.expect("SIP/2.0 100").await;
    let incoming = server.next_call().await.unwrap();
    if rings {
        incoming.ringing().await;
        phone.expect("SIP/2.0 180").await;
    }
    let call = incoming.accept(AcceptOptions::new(echo())).await.unwrap();
    let answer = phone.expect("SIP/2.0 200").await;
    phone.take_answer(&answer);
    (phone, call)
}

fn about(time: Duration, ms: u64) -> bool {
    (ms - 40..ms + 250).contains(&(time.as_millis() as u64))
}

#[tokio::test]
async fn a_caller_whose_acks_are_lost_is_billed_from_the_answer() {
    let server = server(config()).await;
    // Silent, and then a goodbye: from the first 200, not a repeat.
    let (phone, mut call) = unacknowledged(&server, "bye", false).await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    phone.send(&phone.message("BYE", 2, "", "")).await;
    let report = end_of(&mut call).await;
    assert_eq!(report.answer_proof, Some(AnswerProof::Bye));
    assert_eq!(report.cause, EndCause::CallerHangup);
    assert!(about(report.duration, 800), "{report:?}");

    // A few packets of audio tell better when it began, but only the goodbye
    // makes them count.
    let (mut phone, mut call) = unacknowledged(&server, "little", false).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    phone.speak(0.1, 5).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(call.handle().answered_at(), None);
    phone.send(&phone.message("BYE", 2, "", "")).await;
    let report = end_of(&mut call).await;
    assert_eq!(report.answer_proof, Some(AnswerProof::Bye));
    assert!(about(report.duration, 380), "{report:?}");
}

#[tokio::test]
async fn a_goodbye_after_ringing_must_know_the_answer() {
    let server = server(config()).await;
    // Our tag was in the 180 as well: this caller may never have seen a 200.
    let (phone, mut call) = unacknowledged(&server, "early", true).await;
    phone.send(&phone.message("BYE", 2, "", "")).await;
    let report = end_of(&mut call).await;
    assert_eq!(report.cause, EndCause::CallerHangup);
    assert_eq!((report.answered_at, report.answer_proof), (None, None));
    assert_eq!(report.duration, Duration::ZERO);

    let mut phone = Phone::new(&server, "contact").await;
    phone.invite().await;
    phone.expect("SIP/2.0 100").await;
    let incoming = server.next_call().await.unwrap();
    incoming.ringing().await;
    let ringing = phone.expect("SIP/2.0 180").await;
    let mut call = incoming.accept(AcceptOptions::new(echo())).await.unwrap();
    let answer = phone.expect("SIP/2.0 200").await;
    assert_ne!(header(&ringing, "Contact"), header(&answer, "Contact"));
    phone.take_answer(&answer);
    phone.target = header(&answer, "Contact").trim_matches(['<', '>']).into();
    tokio::time::sleep(Duration::from_millis(300)).await;
    phone.send(&phone.message("BYE", 2, "", "")).await;
    let report = end_of(&mut call).await;
    assert_eq!(report.answer_proof, Some(AnswerProof::Bye));
    assert!(about(report.duration, 300), "{report:?}");
}

#[tokio::test]
async fn a_speaking_caller_has_the_answer_and_a_forger_does_not() {
    let server = server(config()).await;
    let (mut phone, mut call) = unacknowledged(&server, "speaks", true).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let before = std::time::SystemTime::now();
    phone.speak(0.1, 15).await;
    let Some(CallEvent::Answered { at }) = call.next_event().await else {
        panic!("not answered");
    };
    assert!(at.duration_since(before).unwrap() < Duration::from_millis(60));
    // The late ACK changes nothing.
    phone.ack(1).await;
    phone.speak(0.1, 5).await;
    phone.send(&phone.message("BYE", 2, "", "")).await;
    let report = end_of(&mut call).await;
    assert_eq!(report.answer_proof, Some(AnswerProof::CallerAudio));
    assert_eq!(report.answered_at, Some(at));
    assert!(about(report.duration, 380), "{report:?}");

    let (mut victim, mut call) = unacknowledged(&server, "forged", false).await;
    // All at once, with the caller's own address.
    for _ in 0..50 {
        let packet = victim
            .packetizer
            .packetize_audio_datagram(&[0.1; 160])
            .unwrap();
        let to = victim.media.unwrap();
        victim.rtp.send_to(&packet, to).await.unwrap();
    }
    // As long as a caller would, from another port of the caller's machine.
    let real = std::mem::replace(
        &mut victim.rtp,
        UdpSocket::bind("127.0.0.1:0").await.unwrap(),
    );
    victim.speak(0.1, 30).await;
    victim.rtp = real;
    assert_eq!(call.handle().answered_at(), None);
    let handle = call.handle();
    tokio::spawn(async move { handle.hangup("test").await });
    let report = end_of(&mut call).await;
    assert_eq!((report.answered_at, report.answer_proof), (None, None));
}

#[tokio::test]
async fn a_cancelled_call_is_not_answered() {
    let server = server(config()).await;
    let phone = Phone::new(&server, "cancel").await;
    phone.invite().await;
    phone.expect("SIP/2.0 100").await;
    let incoming = server.next_call().await.unwrap();
    phone.send(&phone.message("CANCEL", 1, "", "")).await;
    phone.expect("SIP/2.0 200").await;
    phone.expect("SIP/2.0 487").await;
    timeout(SECOND, incoming.cancelled()).await.unwrap();
    assert!(matches!(
        incoming.accept(AcceptOptions::new(echo())).await,
        Err(Error::CallCancelled)
    ));
    // Repeated until acknowledged, then no more.
    phone.expect("SIP/2.0 487").await;
    phone.send(&phone.message("ACK", 1, "refused", "")).await;
    phone.silent_for(1500 * Duration::from_millis(1)).await;
    assert_eq!(server.active_calls(), 0);
}

#[tokio::test]
async fn hosts_refuse_with_any_status_and_a_full_server_with_503() {
    let config = TelephonyTransportConfig {
        max_active_calls: 1,
        ..config()
    };
    let server = server(config).await;
    let refused = Phone::new(&server, "refused").await;
    refused.invite().await;
    refused.expect("SIP/2.0 100").await;
    let incoming = server.next_call().await.unwrap();
    // The one place is taken while the host thinks.
    let full = Phone::new(&server, "full").await;
    full.invite().await;
    full.expect("SIP/2.0 503").await;
    incoming
        .reject_with(486, "Busy\r\nEvil: yes", Some(7))
        .await;
    let busy = refused.expect("SIP/2.0 486 Busy").await;
    assert_eq!(header(&busy, "Retry-After"), "7");
    assert!(!busy.contains("\r\nEvil"));
    assert_eq!(refused.receive().await, busy);
    refused
        .send(&refused.message("ACK", 1, "refused", ""))
        .await;
    refused.silent_for(1200 * Duration::from_millis(1)).await;

    // Dropped without a decision.
    let dropped = Phone::new(&server, "dropped").await;
    dropped.invite().await;
    dropped.expect("SIP/2.0 100").await;
    drop(server.next_call().await.unwrap());
    dropped.expect("SIP/2.0 503").await;

    server.set_draining(true);
    let late = Phone::new(&server, "late").await;
    late.send(&late.message("OPTIONS", 1, "", "")).await;
    late.expect("SIP/2.0 503").await;
    late.invite().await;
    late.expect("SIP/2.0 503").await;
}

#[tokio::test]
async fn hold_stops_the_audio_and_resume_brings_it_back() {
    let config = TelephonyTransportConfig {
        media_timeout_ms: 700,
        ..config()
    };
    let server = server(config).await;
    let mut phone = Phone::new(&server, "hold").await;
    let mut call = phone.call(&server, AcceptOptions::new(echo())).await;
    assert!(!phone.hear(Duration::from_millis(200)).await.is_empty());

    let hold = phone.message("INVITE", 2, "", &phone.sdp("sendonly"));
    phone.send(&hold).await;
    let answer = phone.expect("SIP/2.0 200").await;
    assert!(answer.contains("a=recvonly"), "{answer}");
    phone.ack(2).await;
    assert!(matches!(
        call.next_event().await,
        Some(CallEvent::Hold { on: true, .. })
    ));
    phone.hear(Duration::from_millis(50)).await;
    // Longer than the media timeout, which must not count.
    assert_eq!(phone.hear(SECOND).await.len(), 0);

    phone
        .send(&phone.message("INVITE", 3, "", &phone.sdp("sendrecv")))
        .await;
    phone.expect("SIP/2.0 200").await;
    phone.ack(3).await;
    assert!(matches!(
        call.next_event().await,
        Some(CallEvent::Hold { on: false, .. })
    ));
    // What was said to nobody (the echo of silence, here) comes first.
    phone.speak(0.25, 100).await;
    assert!(phone
        .hear(Duration::from_millis(300))
        .await
        .iter()
        .any(|packet| packet.payload[..] == mulaw(&[0.25; 160])[..]));

    // What it cannot do is refused, and the call goes on.
    phone
        .send(
            &phone.message(
                "INVITE",
                4,
                "",
                &phone
                    .sdp("sendrecv")
                    .replace("0 8 96", "9")
                    .replace("a=rtpmap:96 telephone-event/8000\r\n", ""),
            ),
        )
        .await;
    phone.expect("SIP/2.0 488").await;
    phone.ack(4).await;
    assert_eq!(server.active_calls(), 1);
    // And then the caller is gone without a word.
    let report = end_of(&mut call).await;
    assert_eq!(report.cause, EndCause::MediaTimeout);
    assert!(report.last_caller_media_at.unwrap() < report.ended_at);
    phone.expect("BYE").await;
}

#[tokio::test]
async fn a_key_press_is_one_digit_however_it_arrives() {
    let server = server(config()).await;
    let mut phone = Phone::new(&server, "digits").await;
    let mut call = phone.call(&server, AcceptOptions::new(echo())).await;
    phone.speak(0.1, 5).await;
    let media = phone.media.unwrap();
    // Key 5: the start is lost, packets are doubled, the end comes 3 times.
    let mut sequence = 1_000_u16;
    let key = |sequence: u16, timestamp: u32, event: u8, end: bool, duration: u16| {
        let mut packet = vec![0x80, 96];
        packet.extend(sequence.to_be_bytes());
        packet.extend(timestamp.to_be_bytes());
        packet.extend(7_u32.to_be_bytes());
        packet.extend([event, if end { 0x8a } else { 0x0a }]);
        packet.extend(duration.to_be_bytes());
        packet
    };
    for (timestamp, event) in [(5_000, 5), (9_000, 5), (13_000, 11)] {
        for (end, duration) in [(false, 320), (false, 480), (true, 640), (true, 640)] {
            sequence += 1;
            let packet = key(sequence, timestamp, event, end, duration);
            phone.rtp.send_to(&packet, media).await.unwrap();
            phone.rtp.send_to(&packet, media).await.unwrap();
        }
    }
    let info = "Content-Type: application/dtmf-relay\r\n";
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The same `#` by INFO as well, and then a 7 only so.
    for (cseq, body) in [(2, "Signal=#\r\nDuration=80\r\n"), (3, "Signal=7\r\n")] {
        phone.send(&phone.message("INFO", cseq, info, body)).await;
        phone.expect("SIP/2.0 200").await;
    }
    phone.send(&phone.message("BYE", 4, "", "")).await;
    let mut digits = String::new();
    while let Some(event) = call.next_event().await {
        if let CallEvent::Digit { digit, .. } = event {
            digits.push(digit);
        }
    }
    assert_eq!(digits, "55#7");
}

#[tokio::test]
async fn two_callers_hear_only_themselves() {
    let server = server(config()).await;
    let mut one = Phone::new(&server, "one").await;
    let mut two = Phone::new(&server, "two").await;
    let _first = one.call(&server, AcceptOptions::new(echo())).await;
    let _second = two.call(&server, AcceptOptions::new(echo())).await;
    tokio::join!(one.speak(0.25, 50), two.speak(-0.5, 50));
    let (heard_one, heard_two) = tokio::join!(one.hear(SECOND), two.hear(SECOND));
    let (own, other) = (mulaw(&[0.25; 160]), mulaw(&[-0.5; 160]));
    let count = |heard: &[RtpPacket], sample: u8| {
        heard
            .iter()
            .filter(|packet| packet.payload.contains(&sample))
            .count()
    };
    assert!(count(&heard_one, own[0]) >= 45);
    assert_eq!(count(&heard_one, other[0]), 0);
    assert!(count(&heard_two, other[0]) >= 45);
    assert_eq!(count(&heard_two, own[0]), 0);
}

/// 47 minutes of a call at the speed of the machine: the sequence numbers
/// wrap twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_call_keeps_its_audio() {
    const PACKETS: u64 = 140_000;
    let server = server(config()).await;
    let mut phone = Phone::new(&server, "long").await;
    let nothing = Arc::new(Manifest {
        version: "v1".into(),
        ..Default::default()
    });
    let call = phone.call(&server, AcceptOptions::new(nothing)).await;
    let handle = call.handle();
    for sent in 1..=PACKETS {
        let packet = phone
            .packetizer
            .packetize_audio_datagram(&[0.25; 160])
            .unwrap();
        phone
            .rtp
            .send_to(&packet, phone.media.unwrap())
            .await
            .unwrap();
        // Never more under way than the socket holds.
        while sent - handle.stats().packets_in > 50 {
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
    }
    tokio::time::sleep(SECOND).await;
    let stats = handle.stats();
    assert_eq!(
        (stats.lost, stats.late, stats.duplicates, stats.restarts),
        (0, 0, 0, 0),
        "{stats:?}"
    );
    assert_eq!(stats.packets_in, PACKETS);
    let audio = Duration::from_millis(20) * PACKETS as u32;
    assert_eq!(stats.caller_audio, audio);
}

#[tokio::test]
async fn an_invite_without_sdp_gets_an_offer() {
    let server = server(config()).await;
    let mut phone = Phone::new(&server, "late-offer").await;
    phone.send(&phone.message("INVITE", 1, "", "")).await;
    phone.expect("SIP/2.0 100").await;
    let mut call = accept(&server, AcceptOptions::new(echo())).await;
    let offer = phone.expect("SIP/2.0 200").await;
    assert!(offer.contains("RTP/AVP 0 8 101"), "{offer}");
    phone.take_answer(&offer);
    assert_eq!(phone.hear(Duration::from_millis(200)).await.len(), 0);
    let sdp = phone.sdp("sendrecv");
    let content_type = "Content-Type: application/sdp\r\n";
    phone
        .send(&phone.message("ACK", 1, content_type, &sdp))
        .await;
    assert!(matches!(
        call.next_event().await,
        Some(CallEvent::Answered { .. })
    ));
    assert!(phone.hear(Duration::from_millis(500)).await.len() > 15);
}

#[tokio::test]
async fn a_transfer_ends_the_call_when_its_target_answers() {
    let server = server(config()).await;
    let mut phone = Phone::new(&server, "transfer").await;
    let mut call = phone.call(&server, AcceptOptions::new(echo())).await;
    assert!(matches!(
        call.handle().transfer("sip:a@b>\r\nX: y").await,
        Err(Error::Sip(_))
    ));
    let mut cseq = 1;
    for (outcome, state) in [("486 Busy Here", "terminated"), ("200 OK", "terminated")] {
        let handle = call.handle();
        let transfer = tokio::spawn(async move { handle.transfer("tel:+15550111").await });
        let refer = phone.expect("REFER sip:a@127.0.0.1").await;
        assert_eq!(header(&refer, "Refer-To"), "<tel:+15550111>");
        phone.answer(&refer, "202 Accepted").await;
        for (progress, state) in [("100 Trying", "active;expires=60"), (outcome, state)] {
            cseq += 1;
            let body = format!("SIP/2.0 {progress}\r\n");
            let headers = format!(
                "Event: refer\r\nSubscription-State: {state}\r\n\
                 Content-Type: message/sipfrag\r\n"
            );
            phone
                .send(&phone.message("NOTIFY", cseq, &headers, &body))
                .await;
            phone.expect("SIP/2.0 200").await;
        }
        let result = timeout(SECOND, transfer).await.unwrap().unwrap();
        if outcome.starts_with("486") {
            assert!(matches!(result, Err(Error::TransferFailed(486))));
            assert_eq!(server.active_calls(), 1);
        } else {
            result.unwrap();
        }
    }
    phone.expect("BYE").await;
    let report = end_of(&mut call).await;
    assert_eq!(report.cause, EndCause::Host("transferred".into()));
}

/// Whatever is thrown at the port, in and out of a call, the server and the
/// call stay up.
#[tokio::test(flavor = "multi_thread")]
async fn garbage_does_not_stop_the_server() {
    let mut config = config();
    config.media_timeout_ms = 0;
    let server = server(config).await;
    let mut phone = Phone::new(&server, "garbage").await;
    let call = phone.call(&server, AcceptOptions::new(echo())).await;
    let refusing = server.clone();
    tokio::spawn(async move { while refusing.next_call().await.is_some() {} });

    let sdp = phone.sdp("sendrecv");
    let mut stranger = Phone::new(&server, "stranger").await;
    let mut seeds = Vec::new();
    for method in [
        "INVITE", "ACK", "CANCEL", "OPTIONS", "UPDATE", "INFO", "NOTIFY",
    ] {
        let headers = "Content-Type: application/sdp\r\nRecord-Route: <sip:127.0.0.1;lr>\r\n\
                       Session-Expires: 90\r\nSupported: timer\r\n";
        seeds.push(phone.message(method, 50, headers, &sdp));
        seeds.push(stranger.message(method, 1, headers, &sdp));
    }
    stranger.to_tag = phone.to_tag.clone();
    seeds.push(stranger.message("BYE", 9, "", ""));
    // A repeatable random sequence.
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut random = move |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % below.max(1) as u64) as usize
    };
    let noise = b"\r\n\0;:,<>\"@=[]\\ %\xff9az";
    for round in 0..20_000 {
        let mut bytes = seeds[random(seeds.len())].clone().into_bytes();
        for _ in 0..=random(6) {
            let at = random(bytes.len());
            match random(4) {
                0 => bytes[at] = noise[random(noise.len())],
                1 => bytes.insert(at, noise[random(noise.len())]),
                2 => bytes.truncate(at.max(1)),
                _ => {
                    let end = (at + random(40)).min(bytes.len());
                    bytes.drain(at..end);
                }
            }
            if bytes.is_empty() {
                bytes.push(b'x');
            }
        }
        stranger.sip.send_to(&bytes, stranger.server).await.unwrap();
        let rtp = &bytes[..random(60).min(bytes.len())];
        phone.rtp.send_to(rtp, phone.media.unwrap()).await.unwrap();
        if round % 50 == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    tokio::time::sleep(SECOND).await;
    let after = Phone::new(&server, "after").await;
    after.send(&after.message("OPTIONS", 1, "", "")).await;
    after.expect("SIP/2.0 200").await;
    let hangup = tokio::spawn(async move { call.handle().ended().await });
    server.shutdown(Duration::from_millis(100)).await;
    let report = timeout(SECOND, hangup).await.unwrap().unwrap();
    assert_eq!(report.cause, EndCause::Host("server_shutdown".into()));
}

#[tokio::test]
async fn shutdown_says_goodbye_and_strangers_are_refused() {
    let server = server(config()).await;
    let mut phone = Phone::new(&server, "shutdown").await;
    let mut call = phone.call(&server, AcceptOptions::new(echo())).await;
    // A BYE of somebody who knows the Call-ID but not our tag.
    let mut stranger = Phone::new(&server, "shutdown").await;
    stranger.to_tag = "guess".into();
    stranger.cseq = 9;
    stranger
        .send(&stranger.message("BYE", stranger.cseq, "", ""))
        .await;
    stranger.expect("SIP/2.0 481").await;
    assert_eq!(server.active_calls(), 1);

    server.shutdown(Duration::from_millis(100)).await;
    phone.expect("BYE").await;
    let report = end_of(&mut call).await;
    assert_eq!(report.cause, EndCause::Host("server_shutdown".into()));
    assert!(server.next_call().await.is_none());
}
