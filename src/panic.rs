//! Panic isolation boundary (`catch_unwind`) for actors on `std` targets.

use alloc::{boxed::Box, string::String};
use std::panic::{AssertUnwindSafe, catch_unwind};

use crate::{error::PanicPolicy, runner::PollBoundary};

/// Poll boundary honoring [`PanicPolicy`] on `std` targets.
///
/// Under [`PanicPolicy::Isolate`], panics inside actor lifecycle or message handlers
/// are caught per poll so a single buggy actor never unwinds out of its shard executor
/// and tears down sibling actors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StdPanicBoundary {
    policy: PanicPolicy,
}

impl StdPanicBoundary {
    /// Creates a new boundary with the given [`PanicPolicy`].
    #[inline]
    pub const fn new(policy: PanicPolicy) -> Self {
        Self { policy }
    }

    /// Returns the configured [`PanicPolicy`].
    #[inline]
    pub const fn policy(self) -> PanicPolicy {
        self.policy
    }
}

fn format_panic_payload(payload: Box<dyn core::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        String::from(*s)
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        String::from("<non-string panic payload>")
    }
}

impl PollBoundary for StdPanicBoundary {
    #[inline]
    fn catch(&self, f: &mut dyn FnMut()) -> Result<(), String> {
        match self.policy {
            PanicPolicy::Propagate => {
                f();
                Ok(())
            }
            PanicPolicy::Isolate => {
                catch_unwind(AssertUnwindSafe(f)).map_err(format_panic_payload)
            }
        }
    }
}
