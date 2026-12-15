//! Supervision policies, restart windows, and actor spawn configuration.

use alloc::collections::VecDeque;
use core::time::Duration;

use crate::{
    error::PanicPolicy,
    mailbox::MailboxConfig,
    runtime::Instant,
};

/// Restart budget and backoff policy for [`SupervisionStrategy::Restart`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestartPolicy {
    /// Maximum restarts allowed within [`Self::within`].
    pub max_restarts: usize,
    /// Sliding time window over which restarts are counted.
    pub within: Duration,
    /// Delay before constructing and starting the replacement incarnation.
    pub backoff: Duration,
}

impl RestartPolicy {
    /// Creates a restart policy allowing up to `max_restarts` within `within`
    /// with zero initial backoff.
    #[inline]
    pub const fn new(max_restarts: usize, within: Duration) -> Self {
        Self {
            max_restarts,
            within,
            backoff: Duration::ZERO,
        }
    }

    /// Sets a fixed backoff delay before each restart attempt.
    #[inline]
    pub const fn with_backoff(mut self, backoff: Duration) -> Self {
        self.backoff = backoff;
        self
    }
}

impl Default for RestartPolicy {
    fn default() -> Self {
        Self {
            max_restarts: 3,
            within: Duration::from_secs(10),
            backoff: Duration::ZERO,
        }
    }
}

/// Supervision action taken when an actor fails (returns `Err` or panics under isolation).
///
/// Supervised restarts follow Akka/Pekko semantics: a fresh actor instance is
/// created from the actor factory, [`Incarnation`](crate::id::Incarnation) increments,
/// and the existing mailbox and actor references remain valid.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SupervisionStrategy {
    /// Stop the actor permanently without restarting (default for root actors).
    #[default]
    Stop,
    /// Restart the actor using its factory within the configured sliding budget.
    Restart(RestartPolicy),
}

/// Sliding-window restart budget tracker driven by the runtime's monotonic clock.
#[derive(Debug)]
pub(crate) struct RestartTracker {
    policy: RestartPolicy,
    timestamps: VecDeque<Instant>,
}

impl RestartTracker {
    pub(crate) fn new(policy: RestartPolicy) -> Self {
        Self {
            policy,
            timestamps: VecDeque::new(),
        }
    }

    /// Records a failure at `now` and returns `true` if another restart is permitted.
    pub(crate) fn allow_restart(&mut self, now: Instant) -> bool {
        if self.policy.max_restarts == 0 {
            return false;
        }
        let within_ns = self.policy.within.as_nanos();
        while let Some(&oldest) = self.timestamps.front() {
            if u128::from(now.as_nanos().saturating_sub(oldest.as_nanos())) > within_ns {
                self.timestamps.pop_front();
            } else {
                break;
            }
        }
        if self.timestamps.len() >= self.policy.max_restarts {
            return false;
        }
        self.timestamps.push_back(now);
        true
    }

    #[inline]
    pub(crate) const fn backoff(&self) -> Duration {
        self.policy.backoff
    }
}

/// Full configuration for spawning an actor.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ActorConfig {
    /// Dual-lane mailbox sizing, overflow, batching, and stash settings.
    pub mailbox: MailboxConfig,
    /// Supervision strategy applied on actor failure or isolated panic.
    pub supervision: SupervisionStrategy,
    /// Panic handling policy applied by `std` runtimes.
    pub panic_policy: PanicPolicy,
    /// Optional idle duration after which the actor requests passivation / stops.
    pub idle_timeout: Option<Duration>,
}

impl ActorConfig {
    /// Sets the mailbox configuration.
    #[inline]
    pub const fn with_mailbox(mut self, mailbox: MailboxConfig) -> Self {
        self.mailbox = mailbox;
        self
    }

    /// Sets the supervision strategy.
    #[inline]
    pub const fn with_supervision(mut self, supervision: SupervisionStrategy) -> Self {
        self.supervision = supervision;
        self
    }

    /// Sets the panic policy.
    #[inline]
    pub const fn with_panic_policy(mut self, panic_policy: PanicPolicy) -> Self {
        self.panic_policy = panic_policy;
        self
    }

    /// Sets an optional idle timeout triggering passivation / graceful stop.
    #[inline]
    pub const fn with_idle_timeout(mut self, idle_timeout: Option<Duration>) -> Self {
        self.idle_timeout = idle_timeout;
        self
    }
}
