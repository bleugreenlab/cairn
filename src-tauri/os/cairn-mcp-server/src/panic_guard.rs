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
//! nothing and is safe to retry; one that did has an unknown effect. A sent
//! call's outcome handle (`CallbackRequest.callback_id`) comes back with the
//! panic too, so the answer can name where the call's outcome is recorded.
//!
//! The panic's location is not captured here. The process's panic hook
//! (`cairn_common::logging`) logs it as the panic happens.

use std::any::Any;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

/// What one guarded request has recorded about its dispatch so far.
#[derive(Default)]
struct Dispatch {
    sent: bool,
    callback_id: Option<String>,
}

tokio::task_local! {
    static DISPATCH: Arc<Mutex<Dispatch>>;
}

/// Record that the current request has been handed to its sink, carrying
/// `callback_id`, the outcome handle it was sent with (if it has one). Outside
/// a [`catch_panic`] scope (the `cairn` CLI, the shell) there is nothing to
/// record and this does nothing.
///
/// The record is task-local, so it must be made on the handler's own task: if
/// a handler ever calls `callback` from a spawned task, this becomes a no-op,
/// and a panic would be answered 'not sent, safe to retry' for a call that was
/// sent, naming no outcome handle.
pub(crate) fn mark_dispatched(callback_id: Option<&str>) {
    let _ = DISPATCH.try_with(|dispatch| {
        let mut dispatch = dispatch.lock().unwrap_or_else(|e| e.into_inner());
        dispatch.sent = true;
        dispatch.callback_id = callback_id.map(str::to_string);
    });
}

/// A handler that panicked instead of answering.
#[derive(Debug)]
pub(crate) struct HandlerPanic {
    /// The panic's message.
    pub message: String,
    /// Whether the call had been handed to the sink before the panic.
    pub dispatched: bool,
    /// The outcome handle the call was sent with, when it was sent with one.
    pub callback_id: Option<String>,
}

/// Drive `work` to its answer, or to the panic that ended it instead.
pub(crate) async fn catch_panic<F: Future>(work: F) -> Result<F::Output, HandlerPanic> {
    let dispatch = Arc::new(Mutex::new(Dispatch::default()));
    let caught = CatchUnwind(Box::pin(DISPATCH.scope(Arc::clone(&dispatch), work))).await;
    caught.map_err(|payload| {
        // The panic may have unwound through a holder of this lock only if it
        // struck inside `mark_dispatched`, which leaves the record whole.
        let dispatch = dispatch.lock().unwrap_or_else(|e| e.into_inner());
        HandlerPanic {
            message: panic_message(payload.as_ref()),
            dispatched: dispatch.sent,
            callback_id: dispatch.callback_id.clone(),
        }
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
            mark_dispatched(None);
            tokio::task::yield_now().await;
            panic!("{} after the sink", "formatted");
        })
        .await;
        let panic = caught.expect_err("the panic is caught");
        assert_eq!(panic.message, "formatted after the sink");
        assert!(panic.dispatched);
        assert_eq!(panic.callback_id, None);
    }

    #[tokio::test]
    async fn a_dispatched_calls_outcome_handle_comes_back_with_its_panic() {
        let caught = catch_panic(async {
            mark_dispatched(Some("cb-1"));
            tokio::task::yield_now().await;
            panic!("after the sink");
        })
        .await;
        let panic = caught.expect_err("the panic is caught");
        assert!(panic.dispatched);
        assert_eq!(panic.callback_id.as_deref(), Some("cb-1"));
    }

    #[tokio::test]
    async fn an_answer_passes_through_and_each_scope_has_its_own_record() {
        let answered = catch_panic(async {
            mark_dispatched(Some("cb-earlier"));
            7
        })
        .await;
        assert_eq!(answered.unwrap(), 7);
        let next = catch_panic(async { panic!("fresh") })
            .await
            .expect_err("caught");
        assert!(!next.dispatched);
        assert_eq!(next.callback_id, None);
        // Two scopes in flight at once keep their own handles.
        let (a, b) = tokio::join!(
            catch_panic(async {
                mark_dispatched(Some("cb-a"));
                tokio::task::yield_now().await;
                panic!("a");
            }),
            catch_panic(async {
                tokio::task::yield_now().await;
                mark_dispatched(Some("cb-b"));
                panic!("b");
            }),
        );
        assert_eq!(a.expect_err("caught").callback_id.as_deref(), Some("cb-a"));
        assert_eq!(b.expect_err("caught").callback_id.as_deref(), Some("cb-b"));
        // Outside any scope, marking is a no-op rather than a panic.
        mark_dispatched(Some("cb-nowhere"));
    }
}
