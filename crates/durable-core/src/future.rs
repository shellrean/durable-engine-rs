//! `Future` wrappers for durable workflow suspension interception and panic isolation.
//!
//! When a workflow calls [`WorkflowContext::sleep`], [`WorkflowContext::wait_signal`],
//! or [`WorkflowContext::wait_signal_timeout`] and the wait is not yet satisfied, the
//! context records a [`SuspendReason`] and parks via `std::future::pending()`.
//!
//! [`DurableFuture`] distinguishes real async I/O (`in_flight_io > 0`, e.g., HTTP calls
//! inside a step or SQLx queries) from durable waits (`in_flight_io == 0` with a recorded
//! [`SuspendReason`]). It also enforces sticky runtime/infrastructure errors recorded on
//! `WorkflowContext` so user code can never accidentally swallow `LeaseLost`,
//! `NonDeterminism`, `DuplicateSeq`, or `Storage` errors.

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::context::WorkflowContext;
use crate::error::DurableResult;
use crate::types::SuspendReason;

/// Result of driving a workflow future for a single worker or replay turn.
pub(crate) enum TurnOutcome<T> {
    /// Workflow returned a terminal result (`Ok(output)` or `Err(error)`).
    Finished(DurableResult<T>),
    /// Workflow parked on a durable timer or external signal.
    Suspended(SuspendReason),
    /// In partial replay mode, workflow replayed all recorded entries and reached
    /// the next unrecorded live operation without executing it.
    ReachedHistoryEnd {
        replayed_entries: usize,
        next_operation: String,
    },
}

/// Future interceptor that converts durable `Poll::Pending` parks into [`TurnOutcome::Suspended`]
/// and enforces sticky runtime errors.
pub(crate) struct DurableFuture<F> {
    ctx: WorkflowContext,
    inner: F,
}

impl<F> DurableFuture<F> {
    pub(crate) fn new(ctx: WorkflowContext, inner: F) -> Self {
        Self { ctx, inner }
    }
}

impl<F, T> Future for DurableFuture<F>
where
    F: Future<Output = DurableResult<T>> + Unpin,
{
    type Output = TurnOutcome<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(err) = self.ctx.take_fatal_error() {
            return Poll::Ready(TurnOutcome::Finished(Err(err)));
        }
        match Pin::new(&mut self.inner).poll(cx) {
            Poll::Ready(res) => {
                if let Some(err) = self.ctx.take_fatal_error() {
                    return Poll::Ready(TurnOutcome::Finished(Err(err)));
                }
                Poll::Ready(TurnOutcome::Finished(res))
            }
            Poll::Pending => {
                if let Some(err) = self.ctx.take_fatal_error() {
                    return Poll::Ready(TurnOutcome::Finished(Err(err)));
                }
                if let Some((replayed_entries, next_operation)) = self.ctx.take_history_end() {
                    return Poll::Ready(TurnOutcome::ReachedHistoryEnd {
                        replayed_entries,
                        next_operation,
                    });
                }
                if let Some(reason) = self.ctx.take_ready_suspend() {
                    return Poll::Ready(TurnOutcome::Suspended(reason));
                }
                Poll::Pending
            }
        }
    }
}

/// Minimal `Future` wrapper that catches unwinding panics during `poll` without
/// pulling in external crates.
pub(crate) struct CatchUnwind<F>(pub(crate) F);

impl<F: Future + Unpin> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match std::panic::catch_unwind(AssertUnwindSafe(|| Pin::new(&mut self.0).poll(cx))) {
            Ok(Poll::Ready(v)) => Poll::Ready(Ok(v)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

pub(crate) fn panic_payload_to_string(payload: Box<dyn Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}
