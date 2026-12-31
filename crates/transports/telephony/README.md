# RemoteMedia Telephony Transport

`remotemedia-telephony` owns SIP/RTP network lifecycle outside the pipeline
node graph. SIP dialogs, SDP negotiation, RTP ports, jitter handling, SIPREC
association, and conference routing stay in the transport. Pipelines receive
decoded audio frames and emit audio for RTP packetization.

## Operational Notes

- Bind SIP on `sip_bind_address`; use `advertised_media_address` when the
  gateway is behind NAT or an SBC.
- Open the configured RTP UDP port range in the firewall.
- Use `allowed_peers` for SBC/PBX allow-listing.
- Keep trunk credentials outside manifests; inject them through deployment
  configuration or secret stores.
- Every call runs in an engine session of its own. Set `shared_session_key`
  only for conferences: all calls of that server then hear each other.
- `SipServer` is the way to run a service: the host decides on each call,
  gets its events (answered, keypad digits, hold, end) and a report for
  billing. `TelephonyTransport` only parses, negotiates and accepts; it has no
  retransmission, digits or counters.
- A full or draining server answers `503 Service Unavailable`, so a carrier
  tries the next one. Call `set_draining(true)` before an update.
- The billable time is `CallReport::duration`, from the answer to the BYE.
  `answer_proof` tells what shows that the caller had the answer: its ACK, a
  stream of audio from the address in its SDP, or its BYE. Without any of
  them the duration is zero.
- A call whose caller fell silent on the network (a lost BYE) ends after
  `media_timeout_ms`, 30 s by default. `last_caller_media_at` tells when the
  caller was last there.
- RTP is taken from the address in the caller's SDP and from the one it
  signals from. Name a carrier's other media addresses in
  `trusted_media_peers`.
- No SIP registration or digest authentication: admit carriers by address with
  `allowed_peers`.

## Encryption

With a `tls` section `SipServer` also takes SIP over TLS. An offer of SRTP
with the keys in the SDP (SDES) is answered with SRTP, one of plain RTP with
plain RTP, unless encryption is required for everybody or for a trunk:

```toml
allowed_peers = ["192.0.2.0/24", "198.51.100.7"]
encryption = "optional"

[tls]
bind_address = "0.0.0.0:5061"
cert_path = "/etc/sip/fullchain.pem"
key_path = "/etc/sip/privkey.pem"

[[trunks]]
peers = ["192.0.2.0/24"]
encryption = "required"
```

- `required` means both. A call without TLS gets `403`, one without SRTP
  `488`; nothing falls back to plain audio. A host can ask for the same with
  `AcceptOptions::require_encryption`, and `CallInfo::encryption` tells what a
  call has.
- An encrypted call stays so: a change to plain RTP, or one that comes over
  UDP, is refused. Without keys agreed on, nothing is sent and nothing is
  believed.
- Without TLS the keys of SRTP cross the network for everybody to read. That
  is accepted where encryption is optional, and is not protection.
- The certificate may be renewed in place; the new one is used within a
  minute, and running calls stay.
- A caller that closed its connection is called on for the BYE. Its
  certificate must then be good for the host in its Contact, by the public
  authorities or those in `ca_path`.
- TLS 1.2 and 1.3 by rustls, SRTP by webrtc-srtp with
  `AES_CM_128_HMAC_SHA1_80` and `_32`. There is no DTLS-SRTP, and no AES-256.
- Keys are never logged, and do not show in `Debug` output.

## Tried With

`cargo run --example echo_line` answers calls and says back what it hears.
Debug builds of it on one 4-core Linux machine (busy with other builds), all
over loopback, December 2026. Asterisk 20.6, baresip 1.0 and SIPp 3.7 called.
No call through a real carrier has been tried yet.

| What | Result |
|---|---|
| SIPp, 200 calls of 2 s, 20 new ones a second | 200 of 200 good |
| the same with SIPp losing 20 % of the messages each way | 200 of 200 good |
| SIPp, 100 calls hung up by the line, without loss and with 20 % | 100 of 100 good, both times |
| SIPp, 20 calls to a line with all 5 places taken | 20 times `503`, the 5 calls went on |
| SIPp, 5 calls cancelled while ringing; 5 answers never acknowledged | `487`; ended with BYE after 32 s, cause `NoAck` |
| Asterisk, 18 keypad presses (`0`-`9`, `*`, `A`-`D`, `5` twice, `#`), RFC 4733 | 18 events in order; the same with 5 % loss, 2 % duplicates and 50 ms of jitter |
| Asterisk, 30 s of speech through that network | all 30.28 s there and in order, the 73 lost packets concealed |
| Asterisk, two callers at once with different speech | each heard itself (correlation 1.0000) and nothing of the other (below 0.04) |
| Asterisk, one call of 67 minutes, debug build | 200,994 packets in, none lost; 4020.02 s billed. Both directions compared to the end in 20 ms frames: 17 of 201,001 from the caller and 20 of 200,994 to the caller were not the frame expected, most of them in the first quarter second, the rest short gaps or skips |
| Asterisk, one call of 66 minutes over TLS with SRTP, encryption required, debug build | 199,991 packets in, none lost or rejected; 4000.02 s billed. Compared the same way: 28 of 200,002 and 34 of 199,991 |
| baresip: hold for 3 s, resume, a key, hang up | one event each |
| baresip killed; Asterisk with every BYE lost (timeout set to 5 s) | ended with `MediaTimeout` 5.0 s after the last packet |
| Asterisk, transfer to an extension, and to one that does not exist | `transferred`; `404` and the call went on |
| Asterisk over TLS with SRTP: 30 s of speech, 18 keypad presses, hung up by either side | nothing lost, what came back is what was sent (correlation 1.0000), 18 events in order |
| Asterisk to a line that requires encryption: TLS with plain RTP, SRTP over UDP, both encrypted | refused, refused, taken |
| baresip over TLS with SRTP: hold for 4 s and resume | stays encrypted; no SIP to be read on the wire, and the audio looks random (7.999 bits a byte) |
| Asterisk, 40 encrypted calls of 30 s begun at once, optimized build, three runs of 40, 40 and 20 | every packet sent and none lost; 0.7 to 1.0 % of a core for a call, plain ones 0.8 % |

Of 600 calls of 2 s with 20 % loss, 572 were known to be answered by their
ACK and 28, whose ACKs were all lost, by their BYE; none went unbilled.

Both long calls ran on a machine busy with other builds (load about 6 on
4 cores). Use a release build for many calls: with 40 at once on that machine
a debug build skipped 7 % of the packets it had to send, and 29 % with SRTP.

The 47-minute test (`a_long_call_keeps_its_audio`) runs 140,000 packets
through one call in some seconds.

## Transport Boundary

Conference routing is transport-internal by default so echo suppression,
injected bot audio, SIPREC passive mode, and teardown stay tied to call legs.
Graph nodes remain responsible for STT, TTS, tool dispatch, splitting, mixing
utilities, and audio transformation.

## Hermes Boundary

Hermes receives call events containing call ID, participant role, transcription
context, and tool-call state. Hermes may send call-control commands such as
inspect, stop, join, inject response, mute, and unmute. The telephony transport
turns those commands into call-leg routing or teardown actions.
