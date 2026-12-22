//! `Future` wrapper that intercepts `Poll::Pending` for durable workflow suspension.
//!
//! When a workflow calls [`WorkflowContext::sleep`], [`WorkflowContext::wait_signal`],
//! or [`WorkflowContext::wait_signal_timeout`] and the wait is not yet satisfied, the
//! context records a [`SuspendReason`] and parks via `std::future::pending()`.
//!
//! [`DurableFuture`] distinguishes real async I/O (`in_flight_io > 0`, e.g., HTTP calls
//! inside a step or SQLx queries) from durable waits (`in_flight_io == 0` with a recorded
//! [`SuspendReason`]). As soon as the workflow parks solely on a durable wait, this
//! wrapper resolves immediately to [`TurnOutcome::Suspended`] so the worker can drop the
//! in-memory state machine and release its concurrency slot.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::context::WorkflowContext;
use crate::error::DurableResult;
use crate::types::SuspendReason;

/// Result of driving a workflow future for a single worker turn.
pub(crate) enum TurnOutcome<T> {
    /// Workflow returned a terminal result (`Ok(output)` or `Err(error)`).
    Finished(DurableResult<T>),
    /// Workflow parked on a durable timer or external signal.
    Suspended(SuspendReason),
}

/// Future interceptor that converts durable `Poll::Pending` parks into [`TurnOutcome::Suspended`].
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
        match Pin::new(&mut self.inner).poll(cx) {
            Poll::Ready(res) => Poll::Ready(TurnOutcome::Finished(res)),
            Poll::Pending => {
                if let Some(reason) = self.ctx.take_ready_suspend() {
                    return Poll::Ready(TurnOutcome::Suspended(reason));
                }
                Poll::Pending
            }
        }
    }
}
