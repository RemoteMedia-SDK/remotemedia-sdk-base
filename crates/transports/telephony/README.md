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
- SIP over UDP and plain RTP only: no TLS, no SRTP, and no SIP registration or
  digest authentication. Admit carriers by address with `allowed_peers`, over
  a private link or a firewall.

## Tried With

`cargo run --example echo_line` answers calls and says back what it hears.
Debug builds of it on one 4-core Linux machine (busy with other builds), all
over loopback, December 2026. Asterisk 20.6, baresip 1.0 and SIPp 3.7 called:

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
| Asterisk, one call of 30 minutes | 89,935 packets in, 1 lost; 1800.02 s billed. The line's recording, 22.7 minutes until the disk was full, has the speech intact in both directions from minute 20, across packet 65,536 |
| baresip: hold for 3 s, resume, a key, hang up | one event each |
| baresip killed; Asterisk with every BYE lost (timeout set to 5 s) | ended with `MediaTimeout` 5.0 s after the last packet |
| Asterisk, transfer to an extension, and to one that does not exist | `transferred`; `404` and the call went on |

Of 600 calls of 2 s with 20 % loss, 572 were known to be answered by their
ACK and 28, whose ACKs were all lost, by their BYE; none went unbilled.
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
