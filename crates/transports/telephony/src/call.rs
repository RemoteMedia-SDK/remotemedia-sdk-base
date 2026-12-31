//! One call as its host sees it: what it is, what happens in it, how it
//! ends, and what to bill.

use crate::media_loop::MediaUpdate;
use crate::metrics::{CallCounters, CallStats};
use crate::server::Signalling;
use crate::tap::CallTap;
use crate::{Error, Result};
use remotemedia_core::transport::session_control::SessionControl;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{mpsc, watch};
use tracing::warn;

/// Events a host may leave unread before new ones are dropped. The end of
/// the call is never among those.
pub(crate) const EVENT_CAPACITY: usize = 256;
/// The same key by RTP and by SIP INFO within this time is one press.
const SAME_PRESS: Duration = Duration::from_millis(500);

/// What the caller's INVITE said.
#[derive(Debug, Clone)]
pub struct CallInfo {
    /// The SIP Call-ID. The caller chooses it: never use it to keep calls
    /// apart.
    pub sip_call_id: String,
    /// The caller's number or name: the user part of `From`.
    pub from: String,
    /// The called number or name: the user part of the Request-URI.
    pub to: String,
    /// The whole `From` header.
    pub from_header: String,
    /// The whole `To` header.
    pub to_header: String,
    /// The Request-URI.
    pub request_uri: String,
    /// Where the INVITE came from.
    pub peer: SocketAddr,
    /// When it came.
    pub received_at: SystemTime,
    /// Every header in order, names in lower case.
    pub headers: Vec<(String, String)>,
}

impl CallInfo {
    /// The first header of this name.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

/// Something that happened in a running call.
#[derive(Debug, Clone, PartialEq)]
pub enum CallEvent {
    /// The caller acknowledged the answer: the call is up and billable.
    Answered {
        /// When the ACK arrived.
        at: SystemTime,
    },
    /// The caller pressed a key: `0`-`9`, `*`, `#` or `A`-`D`. Once per
    /// press, at its start.
    Digit {
        /// The key.
        digit: char,
        /// When its first packet arrived.
        at: SystemTime,
    },
    /// The caller put the call on hold or took it back.
    Hold {
        /// On hold now.
        on: bool,
        /// Since when.
        at: SystemTime,
    },
    /// The call is over. Always the last event.
    Ended(CallReport),
}

/// Why a call ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndCause {
    /// The caller hung up.
    CallerHangup,
    /// The host hung up, for the reason it gave.
    Host(String),
    /// Nothing came from the caller for the configured time.
    MediaTimeout,
    /// The call reached `AcceptOptions::max_duration`.
    MaxDuration,
    /// The pipeline session ended by itself.
    PipelineEnded,
    /// The caller never acknowledged the answer.
    NoAck,
    /// Signalling or media failed.
    Failed(String),
}

/// How a call went. Times come from one monotonic clock.
#[derive(Debug, Clone, PartialEq)]
pub struct CallReport {
    /// The host's id of the call.
    pub call_id: String,
    /// The SIP Call-ID.
    pub sip_call_id: String,
    /// Why it ended.
    pub cause: EndCause,
    /// When the caller acknowledged the answer; `None` if never.
    pub answered_at: Option<SystemTime>,
    /// When the caller's BYE came or ours was due.
    pub ended_at: SystemTime,
    /// From answer to end; zero if never answered.
    pub duration: Duration,
    /// When the caller's last RTP packet came.
    pub last_caller_media_at: Option<SystemTime>,
    /// What the call carried.
    pub stats: CallStats,
}

/// A moment on both clocks.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Moment {
    pub wall: SystemTime,
    pub mono: Instant,
}

impl Moment {
    pub fn now() -> Self {
        Self {
            wall: SystemTime::now(),
            mono: Instant::now(),
        }
    }
}

/// The state of one call, shared by its signalling, its media and its host.
pub(crate) struct Call {
    pub info: CallInfo,
    pub call_id: String,
    pub leg_id: String,
    pub session_id: String,
    pub control: Option<Arc<SessionControl>>,
    pub counters: Arc<CallCounters>,
    pub updates: mpsc::UnboundedSender<MediaUpdate>,
    events: mpsc::Sender<CallEvent>,
    pub answered: watch::Sender<Option<Moment>>,
    /// Set once, by whoever ends the call first.
    pub ending: watch::Sender<Option<(EndCause, Moment)>>,
    pub report: watch::Sender<Option<CallReport>>,
    /// Our BYE was answered or given up, or none was needed.
    pub closed: watch::Sender<bool>,
    last_digit: Mutex<Option<(char, bool, Instant)>>,
    /// Set when the call is answered; gone when it is over.
    pub signalling: OnceLock<Weak<Signalling>>,
}

impl Call {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        info: CallInfo,
        call_id: String,
        leg_id: String,
        session_id: String,
        control: Option<Arc<SessionControl>>,
        counters: Arc<CallCounters>,
        updates: mpsc::UnboundedSender<MediaUpdate>,
    ) -> (Arc<Self>, mpsc::Receiver<CallEvent>) {
        let (events, receiver) = mpsc::channel(EVENT_CAPACITY);
        let call = Arc::new(Self {
            info,
            call_id,
            leg_id,
            session_id,
            control,
            counters,
            updates,
            events,
            answered: watch::channel(None).0,
            ending: watch::channel(None).0,
            report: watch::channel(None).0,
            closed: watch::channel(false).0,
            last_digit: Mutex::new(None),
            signalling: OnceLock::new(),
        });
        (call, receiver)
    }

    /// End the call. The first cause is the call's cause.
    pub fn end(&self, cause: EndCause) {
        let moment = Moment::now();
        self.ending.send_if_modified(|ending| {
            let first = ending.is_none();
            if first {
                *ending = Some((cause, moment));
            }
            first
        });
    }

    pub fn is_ending(&self) -> bool {
        self.ending.borrow().is_some()
    }

    /// The caller's ACK of the answer arrived.
    pub fn answer_acknowledged(&self) {
        let moment = Moment::now();
        if self.is_ending() || self.answered.borrow().is_some() {
            return;
        }
        self.answered.send_replace(Some(moment));
        self.publish(CallEvent::Answered { at: moment.wall });
        let _ = self.updates.send(MediaUpdate::Answered);
        if let Some(control) = &self.control {
            control.publish_media_ready(&self.leg_id, "telephony", &self.call_id);
        }
    }

    /// The caller pressed a key.
    pub fn digit(&self, digit: char, by_info: bool) {
        let now = Instant::now();
        if let Ok(mut last) = self.last_digit.lock() {
            let repeated = last.is_some_and(|(key, info, at)| {
                key == digit && info != by_info && now.duration_since(at) < SAME_PRESS
            });
            if repeated {
                return;
            }
            *last = Some((digit, by_info, now));
        }
        self.publish(CallEvent::Digit {
            digit,
            at: SystemTime::now(),
        });
    }

    pub fn publish(&self, event: CallEvent) {
        if let Err(mpsc::error::TrySendError::Full(event)) = self.events.try_send(event) {
            warn!(
                "call {}: events are not read, dropped {event:?}",
                self.call_id
            );
        }
    }

    /// The final report, once the media has stopped.
    pub fn finish(&self) -> CallReport {
        let (cause, ended) = self
            .ending
            .borrow()
            .clone()
            .unwrap_or_else(|| (EndCause::Failed("media stopped".into()), Moment::now()));
        let answered = *self.answered.borrow();
        let report = CallReport {
            call_id: self.call_id.clone(),
            sip_call_id: self.info.sip_call_id.clone(),
            cause,
            answered_at: answered.map(|answered| answered.wall),
            ended_at: ended.wall,
            duration: answered.map_or(Duration::ZERO, |answered| {
                ended.mono.saturating_duration_since(answered.mono)
            }),
            last_caller_media_at: self.counters.last_heard().and_then(|heard| {
                ended
                    .wall
                    .checked_sub(ended.mono.saturating_duration_since(heard))
            }),
            stats: self.counters.snapshot(),
        };
        self.report.send_replace(Some(report.clone()));
        report
    }

    async fn wait_report(&self) -> CallReport {
        let mut report = self.report.subscribe();
        let ended = report.wait_for(Option::is_some).await;
        match ended.map(|report| report.clone()) {
            Ok(Some(report)) => report,
            // `self` holds the sender, so this does not happen.
            _ => self.finish(),
        }
    }
}

/// An answered call. Dropping it does not end the call; [`CallHandle::hangup`]
/// does.
pub struct ActiveCall {
    pub(crate) call: Arc<Call>,
    pub(crate) events: mpsc::Receiver<CallEvent>,
    pub(crate) tap: Option<CallTap>,
    pub(crate) ended: bool,
}

impl ActiveCall {
    /// For use from other tasks.
    pub fn handle(&self) -> CallHandle {
        CallHandle {
            call: Arc::clone(&self.call),
        }
    }

    /// The host's id of the call (`AcceptOptions::call_id`).
    pub fn call_id(&self) -> &str {
        &self.call.call_id
    }

    /// The caller's participant id: the member of `media_ready` and
    /// `audio_released`, and the name for `request_flush_audio_for`.
    pub fn leg_id(&self) -> &str {
        &self.call.leg_id
    }

    /// The engine session of the call.
    pub fn session_id(&self) -> &str {
        &self.call.session_id
    }

    /// The control bus of the call's session.
    pub fn session_control(&self) -> Option<Arc<SessionControl>> {
        self.call.control.clone()
    }

    /// Both directions of the call's audio, once, if
    /// `AcceptOptions::tap` was set.
    pub fn take_tap(&mut self) -> Option<CallTap> {
        self.tap.take()
    }

    /// The next event, [`CallEvent::Ended`] being the last; then `None`.
    pub async fn next_event(&mut self) -> Option<CallEvent> {
        if self.ended {
            return None;
        }
        tokio::select! {
            biased;
            Some(event) = self.events.recv() => Some(event),
            report = self.call.wait_report() => {
                // Everything before the end was published before it.
                if let Ok(event) = self.events.try_recv() {
                    return Some(event);
                }
                self.ended = true;
                Some(CallEvent::Ended(report))
            }
        }
    }
}

/// Controls a call from anywhere.
#[derive(Clone)]
pub struct CallHandle {
    pub(crate) call: Arc<Call>,
}

impl CallHandle {
    /// The host's id of the call.
    pub fn call_id(&self) -> &str {
        &self.call.call_id
    }

    /// What the INVITE said.
    pub fn info(&self) -> &CallInfo {
        &self.call.info
    }

    /// What the call has carried so far.
    pub fn stats(&self) -> CallStats {
        self.call.counters.snapshot()
    }

    /// When the caller acknowledged the answer.
    pub fn answered_at(&self) -> Option<SystemTime> {
        self.call.answered.borrow().map(|answered| answered.wall)
    }

    /// Hang up: the audio stops at once and the caller gets a BYE, repeated
    /// until answered (32 s at most). Returns when that is done. If the call
    /// was already ending, its own cause stays.
    pub async fn hangup(&self, cause: impl Into<String>) -> CallReport {
        self.call.end(EndCause::Host(cause.into()));
        let report = self.call.wait_report().await;
        let _ = self
            .call
            .closed
            .subscribe()
            .wait_for(|closed| *closed)
            .await;
        report
    }

    /// Have the caller's side call `target` (`sip:+4930123456@example.com`,
    /// `tel:+4930123456`) in place of this call: a blind transfer (REFER).
    /// The call goes on until the target answers and then ends with the
    /// cause `Host("transferred")`. On an error it just goes on: refused, not
    /// answered in 90 s, or not possible with this carrier
    /// ([`crate::Error::TransferFailed`]).
    pub async fn transfer(&self, target: &str) -> Result<()> {
        let signalling = self.call.signalling.get().and_then(Weak::upgrade);
        match signalling {
            Some(signalling) => signalling.transfer(target).await,
            None => Err(Error::Session("the call is over".into())),
        }
    }

    /// Wait for the call to end, whoever ends it.
    pub async fn ended(&self) -> CallReport {
        self.call.wait_report().await
    }
}
