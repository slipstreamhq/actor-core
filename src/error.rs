//! Error types, exit reasons, and panic policies for actors and mailboxes.

use alloc::{boxed::Box, string::String};
use core::{error::Error, fmt, time::Duration};

use crate::id::{ActorId, NodeId, ShardId};

/// Error returned when an asynchronous `tell` fails because the target mailbox
/// is closed or a remote transport became unavailable mid-flight.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SendError<M> {
    /// Target mailbox was closed before accepting the message.
    Closed(M),
    /// Remote transport or codec failed after consuming the message.
    Unavailable,
}

impl<M> SendError<M> {
    /// Extracts the unsent message, or returns `None` if it was consumed mid-flight (`Unavailable`).
    #[inline]
    pub fn into_inner(self) -> Option<M> {
        match self {
            Self::Closed(m) => Some(m),
            Self::Unavailable => None,
        }
    }

    /// Returns `true` if the send failed because the mailbox was closed.
    #[inline]
    pub const fn is_closed(&self) -> bool {
        matches!(self, Self::Closed(_))
    }

    /// Returns `true` if a remote transport failed after consuming the message.
    #[inline]
    pub const fn is_unavailable(&self) -> bool {
        matches!(self, Self::Unavailable)
    }
}

impl<M> fmt::Debug for SendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed(_) => f.write_str("SendError::Closed(..)"),
            Self::Unavailable => f.write_str("SendError::Unavailable"),
        }
    }
}

impl<M> fmt::Display for SendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed(_) => f.write_str("actor mailbox is closed"),
            Self::Unavailable => f.write_str("remote actor transport unavailable"),
        }
    }
}

impl<M> Error for SendError<M> {}

/// Error returned when a non-blocking `try_tell` cannot enqueue a message.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TrySendError<M> {
    /// The bounded user mailbox or remote credit window is full.
    Full(M),
    /// The target actor mailbox or remote link has closed before consuming `M`.
    Closed(M),
    /// Remote transport or codec failed after consuming the message.
    Unavailable,
}

impl<M> TrySendError<M> {
    /// Extracts the unsent message, or returns `None` if it was consumed mid-flight (`Unavailable`).
    #[inline]
    pub fn into_inner(self) -> Option<M> {
        match self {
            Self::Full(m) | Self::Closed(m) => Some(m),
            Self::Unavailable => None,
        }
    }

    /// Returns `true` if the send failed because the mailbox or credit window was full.
    #[inline]
    pub const fn is_full(&self) -> bool {
        matches!(self, Self::Full(_))
    }

    /// Returns `true` if the send failed because the mailbox was closed.
    #[inline]
    pub const fn is_closed(&self) -> bool {
        matches!(self, Self::Closed(_))
    }

    /// Returns `true` if a remote transport failed after consuming the message.
    #[inline]
    pub const fn is_unavailable(&self) -> bool {
        matches!(self, Self::Unavailable)
    }
}

impl<M> fmt::Debug for TrySendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("TrySendError::Full(..)"),
            Self::Closed(_) => f.write_str("TrySendError::Closed(..)"),
            Self::Unavailable => f.write_str("TrySendError::Unavailable"),
        }
    }
}

impl<M> fmt::Display for TrySendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("actor mailbox is full"),
            Self::Closed(_) => f.write_str("actor mailbox is closed"),
            Self::Unavailable => f.write_str("remote actor transport unavailable"),
        }
    }
}

impl<M> Error for TrySendError<M> {}

/// Error returned by request/reply (`ask`) operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AskError {
    /// The target actor stopped before sending a reply, or dropped its [`ReplyTo`](crate::reply::ReplyTo).
    Closed,
    /// The whole-operation deadline expired (waiting for mailbox capacity or waiting for a reply).
    TimedOut(Duration),
    /// A non-blocking `try_ask` encountered a full mailbox.
    Full,
}

impl fmt::Display for AskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("actor stopped before replying"),
            Self::TimedOut(dur) => write!(f, "actor ask timed out after {dur:?}"),
            Self::Full => f.write_str("actor mailbox is full"),
        }
    }
}

impl Error for AskError {}

/// Reason why an actor incarnation stopped or failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExitReason {
    /// Actor stopped gracefully via `ctx.stop()`, `SystemSignal::Stop`, or drained mailbox.
    Normal,
    /// Actor was forcefully terminated via `SystemSignal::Kill`.
    Killed,
    /// Entity actor was passivated by its shard region.
    Passivated,
    /// Actor returned a typed `Err(e)` from a lifecycle or message handler.
    Failed(String),
    /// Actor panicked and was isolated by [`PanicPolicy::Isolate`].
    Panicked(String),
    /// Supervised actor exceeded its configured restart budget.
    RestartLimitExceeded {
        /// The failure reason that triggered the final rejected restart.
        last_reason: Box<ExitReason>,
    },
    /// Actor terminated because a linked peer exited abnormally while `trap_exit` was false.
    LinkedExit {
        /// Identifier of the linked peer whose exit triggered this termination.
        source: ActorId,
        /// Termination reason reported by the linked peer.
        reason: Box<ExitReason>,
    },
    /// Remote cluster node hosting the watched actor was quarantined / declared down.
    NodeDown {
        /// Cluster node identifier that went down.
        node: NodeId,
        /// Monotonic boot epoch (`NodeEpoch::as_u64()`) of the quarantined node incarnation.
        node_epoch: u64,
    },
}

impl ExitReason {
    /// Returns `true` if the termination represents a failure rather than a graceful stop.
    #[inline]
    pub const fn is_failure(&self) -> bool {
        matches!(
            self,
            Self::Failed(_)
                | Self::Panicked(_)
                | Self::RestartLimitExceeded { .. }
                | Self::LinkedExit { .. }
                | Self::NodeDown { .. }
        )
    }
}

impl fmt::Display for ExitReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Normal => f.write_str("normal"),
            Self::Killed => f.write_str("killed"),
            Self::Passivated => f.write_str("passivated"),
            Self::Failed(msg) => write!(f, "failed: {msg}"),
            Self::Panicked(msg) => write!(f, "panicked: {msg}"),
            Self::RestartLimitExceeded { last_reason } => {
                write!(f, "restart limit exceeded (last: {last_reason})")
            }
            Self::LinkedExit { source, reason } => {
                write!(f, "linked peer {source} exited: {reason}")
            }
            Self::NodeDown { node, node_epoch } => {
                write!(f, "remote node {node} (epoch {node_epoch}) down")
            }
        }
    }
}

/// Reason a message was reported to a dead-letter observability hook.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadLetterReason {
    /// A send targeted a mailbox that was already closed or draining.
    MailboxClosed,
    /// An older queued message was evicted under [`OverflowPolicy::DropOldest`](crate::mailbox::OverflowPolicy::DropOldest).
    OverflowDropOldest,
    /// Unread user messages were dropped when the mailbox closed.
    UnreadOnClose(usize),
}

impl fmt::Display for DeadLetterReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MailboxClosed => f.write_str("mailbox closed"),
            Self::OverflowDropOldest => f.write_str("evicted by DropOldest overflow policy"),
            Self::UnreadOnClose(n) => write!(f, "{n} unread message(s) dropped on mailbox close"),
        }
    }
}

/// Event delivered to a dead-letter hook whenever messages cannot be delivered or are dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeadLetterEvent {
    /// Logical identifier of the actor whose mailbox experienced the dead letter.
    pub actor_id: ActorId,
    /// Specific reason the message(s) were not delivered.
    pub reason: DeadLetterReason,
}

/// Controls how panics inside an actor's async handlers are handled on `std` targets.
///
/// Glommio's task runner does not catch panics; an uncaught panic unwinds out of
/// `LocalExecutor::run` and terminates the entire shard. [`PanicPolicy::Isolate`]
/// catches panics at the actor poll boundary, drops the panicked actor's state
/// immediately, and converts the crash into [`ExitReason::Panicked`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PanicPolicy {
    /// Catch panics at the actor boundary and isolate the failure to that actor.
    #[default]
    Isolate,
    /// Allow panics to propagate out of the actor task (fail-fast / test debugging).
    Propagate,
}

/// Error returned when routing a message through a shard region fails.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ShardError<M> {
    /// Target entity mailbox or passivation buffer is full.
    Full(M),
    /// The shard region is shutting down or closed before accepting the message.
    Closed(M),
    /// The target shard coordinator or remote node became unavailable mid-flight
    /// after consuming the message.
    Unavailable,
    /// The configured partitioner returned a shard index outside `0..num_shards`.
    InvalidShard {
        /// Invalid shard identifier produced by the partitioner.
        shard: ShardId,
        /// Total number of shards in the region.
        num_shards: usize,
        /// Unsent message.
        msg: M,
    },
}

impl<M> ShardError<M> {
    /// Extracts the unsent message, or returns `None` if it was lost mid-flight (`Unavailable`).
    #[inline]
    pub fn into_inner(self) -> Option<M> {
        match self {
            Self::Full(m) | Self::Closed(m) | Self::InvalidShard { msg: m, .. } => Some(m),
            Self::Unavailable => None,
        }
    }
}

impl<M> fmt::Debug for ShardError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("ShardError::Full(..)"),
            Self::Closed(_) => f.write_str("ShardError::Closed(..)"),
            Self::Unavailable => f.write_str("ShardError::Unavailable"),
            Self::InvalidShard {
                shard, num_shards, ..
            } => f
                .debug_struct("ShardError::InvalidShard")
                .field("shard", shard)
                .field("num_shards", num_shards)
                .finish(),
        }
    }
}

impl<M> fmt::Display for ShardError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("entity mailbox or passivation buffer is full"),
            Self::Closed(_) => f.write_str("shard region is closed"),
            Self::Unavailable => f.write_str("target shard became unavailable mid-flight"),
            Self::InvalidShard {
                shard, num_shards, ..
            } => write!(f, "invalid shard {shard} (num_shards = {num_shards})"),
        }
    }
}

impl<M> Error for ShardError<M> {}
