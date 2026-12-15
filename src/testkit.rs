//! Akka TestKit-style [`LocalTestProbe<M>`] for asserting actor protocols under
//! `SimRuntime` deterministic simulation or single-shard Glommio tests.

use alloc::vec::Vec;
use core::{fmt, time::Duration};

use crate::{
    error::ExitReason,
    id::{ActorId, Incarnation},
    mailbox::{
        LocalMailboxRx, MailboxConfig, MailboxItem, MailboxMetrics, MailboxReceiver, local_mailbox,
    },
    refs::{LocalRecipient, LocalRef},
    runtime::{ActorRuntime, timeout},
};

/// Errors returned by test probe expectations (`expect_msg`, `expect_no_msg`, `fish_for_msg`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProbeError {
    /// Expected message(s) did not arrive before the deadline elapsed.
    TimedOut(Duration),
    /// The probe's mailbox was closed before the expectation completed.
    Closed,
    /// A message arrived during an `expect_no_msg` quiet window.
    UnexpectedMessage,
}

impl fmt::Display for ProbeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimedOut(dur) => write!(f, "test probe timed out after {dur:?}"),
            Self::Closed => f.write_str("test probe mailbox closed"),
            Self::UnexpectedMessage => {
                f.write_str("test probe received an unexpected message during quiet window")
            }
        }
    }
}

/// Intra-core test probe backed by a real [`LocalRef<M>`] mailbox (`!Send`).
///
/// Hand [`Self::actor_ref`] or [`Self::recipient`] to actors under test, then assert
/// message arrivals, silence windows, counts, or predicate matches with whole-operation
/// deadlines.
pub struct LocalTestProbe<M> {
    addr: LocalRef<M>,
    rx: LocalMailboxRx<M>,
}

impl<M> fmt::Debug for LocalTestProbe<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalTestProbe")
            .field("id", &self.addr.id())
            .field("queued", &self.rx.user_len())
            .finish()
    }
}

impl<M: 'static> LocalTestProbe<M> {
    /// Creates a new local test probe with default bounded [`MailboxConfig`].
    pub fn new(actor_id: ActorId) -> Self {
        Self::with_config(actor_id, MailboxConfig::default())
    }

    /// Creates a new local test probe with explicit [`MailboxConfig`].
    pub fn with_config(actor_id: ActorId, config: MailboxConfig) -> Self {
        let (tx, rx) = local_mailbox(actor_id, config);
        Self {
            addr: LocalRef::new(tx),
            rx,
        }
    }

    /// Returns this probe's logical [`ActorId`].
    #[inline]
    pub const fn id(&self) -> ActorId {
        self.addr.id()
    }

    /// Returns a cloneable [`LocalRef<M>`] that actors under test can send messages to.
    #[inline]
    pub fn actor_ref(&self) -> LocalRef<M> {
        self.addr.clone()
    }

    /// Returns a [`LocalRecipient<M>`] pointing to this probe.
    #[inline]
    pub fn recipient(&self) -> LocalRecipient<M> {
        LocalRecipient::from(self.addr.clone())
    }

    /// Returns a point-in-time [`MailboxMetrics`] snapshot for this probe.
    #[inline]
    pub fn metrics(&self) -> MailboxMetrics {
        self.addr.metrics()
    }

    /// Closes this probe's mailbox, notifying any watchers with [`ExitReason::Normal`].
    pub fn close(&self) {
        self.rx.close(Incarnation::INITIAL, ExitReason::Normal);
    }

    /// Non-blockingly dequeues the next user message, skipping any queued system signals.
    pub fn try_recv(&self) -> Option<M> {
        loop {
            match self.rx.try_recv()? {
                MailboxItem::System(_) => continue,
                MailboxItem::User(msg) => return Some(msg),
            }
        }
    }

    async fn recv_next_user(&self) -> Result<M, ProbeError> {
        loop {
            match self.rx.recv().await {
                Some(MailboxItem::System(_)) => continue,
                Some(MailboxItem::User(msg)) => return Ok(msg),
                None => return Err(ProbeError::Closed),
            }
        }
    }

    /// Awaits the next user message within `duration`.
    pub async fn expect_msg<R: ActorRuntime>(
        &self,
        runtime: &R,
        duration: Duration,
    ) -> Result<M, ProbeError> {
        match timeout(runtime, duration, self.recv_next_user()).await {
            Ok(res) => res,
            Err(dur) => Err(ProbeError::TimedOut(dur)),
        }
    }

    /// Asserts that no user message arrives during `duration`.
    pub async fn expect_no_msg<R: ActorRuntime>(
        &self,
        runtime: &R,
        duration: Duration,
    ) -> Result<(), ProbeError> {
        if self.try_recv().is_some() {
            return Err(ProbeError::UnexpectedMessage);
        }
        match timeout(runtime, duration, self.recv_next_user()).await {
            Ok(Ok(_)) => Err(ProbeError::UnexpectedMessage),
            Ok(Err(ProbeError::Closed)) => Err(ProbeError::Closed),
            Ok(Err(other)) => Err(other),
            Err(_) => Ok(()),
        }
    }

    /// Receives exactly `n` user messages within a whole-operation `total_timeout`.
    pub async fn receive_n<R: ActorRuntime>(
        &self,
        runtime: &R,
        n: usize,
        total_timeout: Duration,
    ) -> Result<Vec<M>, ProbeError> {
        let fut = async {
            let mut out = Vec::with_capacity(n);
            for _ in 0..n {
                out.push(self.recv_next_user().await?);
            }
            Ok(out)
        };
        match timeout(runtime, total_timeout, fut).await {
            Ok(res) => res,
            Err(dur) => Err(ProbeError::TimedOut(dur)),
        }
    }

    /// Drains user messages until `predicate` returns `Some(val)` within `total_timeout`.
    pub async fn fish_for_msg<R: ActorRuntime, T>(
        &self,
        runtime: &R,
        total_timeout: Duration,
        mut predicate: impl FnMut(M) -> Option<T>,
    ) -> Result<T, ProbeError> {
        let fut = async {
            loop {
                let msg = self.recv_next_user().await?;
                if let Some(found) = predicate(msg) {
                    return Ok(found);
                }
            }
        };
        match timeout(runtime, total_timeout, fut).await {
            Ok(res) => res,
            Err(dur) => Err(ProbeError::TimedOut(dur)),
        }
    }
}
