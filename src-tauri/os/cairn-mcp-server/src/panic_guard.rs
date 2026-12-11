//! A `tools/call` or `resources/read` request is answered even when its handler
//! panics: `call_tool` and `read_resource` are the two handlers guarded here.
//!
//! rmcp runs each request's handler on a task of its own and writes the reply
//! when the handler returns, whether it returns a result or an error. A handler
//! that panics unwinds that task before any reply is written: the process lives
//! on and answers later calls, but the client waits for ever on that one.
//! [`catch_panic`] is the boundary that turns such a panic into an answer for
//! the request it belongs to. It also reports whether the call had already
//! been handed to the [`CallbackSink`](crate::CallbackSink), because that
//! decides what the answer may claim: a call that never reached the runner did
//! nothing and is safe to retry; one that did has an unknown effect.
//!
//! The panic's location is not captured here. The process's panic hook
//! (`cairn_common::logging`) logs it as the panic happens.

use std::any::Any;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

tokio::task_local! {
    static DISPATCHED: Arc<AtomicBool>;
}

/// Record that the current request has been handed to its sink. Outside a
/// [`catch_panic`] scope (the `cairn` CLI, the shell) there is nothing to
/// record and this does nothing.
///
/// The flag is task-local, so it must be set on the handler's own task: if a
/// handler ever calls `callback` from a spawned task, this becomes a no-op and
/// a panic would be answered 'not sent, safe to retry' for a call that was
/// sent.
pub(crate) fn mark_dispatched() {
    let _ = DISPATCHED.try_with(|flag| flag.store(true, Ordering::SeqCst));
}

/// A handler that panicked instead of answering.
#[derive(Debug)]
pub(crate) struct HandlerPanic {
    /// The panic's message.
    pub message: String,
    /// Whether the call had been handed to the sink before the panic.
    pub dispatched: bool,
}

/// Drive `work` to its answer, or to the panic that ended it instead.
pub(crate) async fn catch_panic<F: Future>(work: F) -> Result<F::Output, HandlerPanic> {
    let dispatched = Arc::new(AtomicBool::new(false));
    let caught = CatchUnwind(Box::pin(DISPATCHED.scope(Arc::clone(&dispatched), work))).await;
    caught.map_err(|payload| HandlerPanic {
        message: panic_message(payload.as_ref()),
        dispatched: dispatched.load(Ordering::SeqCst),
    })
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|message| (*message).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "<non-string panic payload>".to_string())
}

/// Polls the inner future inside `catch_unwind`, completing with the panic's
/// payload if a poll unwinds. A future that panicked is never polled again;
/// it is dropped with this one. Whatever it shared (the sink, the server's
/// `Arc`s) is only read afterwards, never relied on to be mid-update, which is
/// what makes the `AssertUnwindSafe` sound here.
struct CatchUnwind<F>(Pin<Box<F>>);

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let inner = self.0.as_mut();
        match catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_panic_before_dispatch_is_caught_as_not_dispatched() {
        let caught = catch_panic(async {
            tokio::task::yield_now().await;
            panic!("before the sink");
        })
        .await;
        let panic = caught.expect_err("the panic is caught");
        assert_eq!(panic.message, "before the sink");
        assert!(!panic.dispatched);
    }

    #[tokio::test]
    async fn a_panic_after_dispatch_is_caught_as_dispatched() {
        let caught = catch_panic(async {
            mark_dispatched();
            tokio::task::yield_now().await;
            panic!("{} after the sink", "formatted");
        })
        .await;
        let panic = caught.expect_err("the panic is caught");
        assert_eq!(panic.message, "formatted after the sink");
        assert!(panic.dispatched);
    }

    #[tokio::test]
    async fn an_answer_passes_through_and_each_scope_has_its_own_flag() {
        let answered = catch_panic(async {
            mark_dispatched();
            7
        })
        .await;
        assert_eq!(answered.unwrap(), 7);
        let next = catch_panic(async { panic!("fresh") }).await;
        assert!(!next.expect_err("caught").dispatched);
        // Outside any scope, marking is a no-op rather than a panic.
        mark_dispatched();
    }
}
