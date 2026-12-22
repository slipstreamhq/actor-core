//! W3C Trace Context Level 1 (`traceparent`) re-exported from the shared Tier 0
//! [`trace_core`] crate so `actor-core`, `glommio-http`, `glommio-http-client`,
//! `glommio-actors-http`, and `actors-tokio` share one [`TraceContext`] type
//! and one thread-local ambient propagation slot.

pub use trace_core::{
    SpanId, TRACE_CONTEXT_WIRE_LEN, TRACEPARENT_HEADER, TRACEPARENT_V0_LEN, TraceContext,
    TraceError, TraceFlags, TraceId, current_trace_context,
};
#[cfg(feature = "std")]
pub use trace_core::{
    TraceScopeGuard, WithTraceContext, clear_ambient_trace, enter_trace_context, fresh_span_id,
    fresh_trace_context, has_ambient_trace, with_trace_context,
};

/// Runs `fut` under `trace` when `feature = "std"` is enabled, or awaits `fut` directly under `#![no_std]`.
#[cfg(feature = "cluster")]
pub(crate) async fn with_ambient_trace<F: core::future::Future>(
    trace: Option<TraceContext>,
    fut: F,
) -> F::Output {
    #[cfg(feature = "std")]
    {
        with_trace_context(trace, fut).await
    }
    #[cfg(not(feature = "std"))]
    {
        let _ = trace;
        fut.await
    }
}

/// Executes synchronous `f` under `trace` when `feature = "std"` is enabled, or directly under `#![no_std]`.
#[cfg(feature = "cluster")]
#[inline]
pub(crate) fn in_ambient_trace<R>(trace: Option<TraceContext>, f: impl FnOnce() -> R) -> R {
    #[cfg(feature = "std")]
    {
        let _guard = enter_trace_context(trace);
        f()
    }
    #[cfg(not(feature = "std"))]
    {
        let _ = trace;
        f()
    }
}
