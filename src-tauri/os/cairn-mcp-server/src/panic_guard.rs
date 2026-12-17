use std::any::Any;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

#[derive(Default)]
struct Dispatch {
    sent: bool,
    callback_id: Option<String>,
}

tokio::task_local! {
    static DISPATCH: Arc<Mutex<Dispatch>>;
}

pub(crate) fn mark_dispatched(callback_id: Option<&str>) {
    let _ = DISPATCH.try_with(|dispatch| {
        let mut dispatch = dispatch.lock().unwrap_or_else(|e| e.into_inner());
        dispatch.sent = true;
        dispatch.callback_id = callback_id.map(str::to_string);
    });
}

#[derive(Debug)]
pub(crate) struct HandlerPanic {
    pub message: String,
    pub dispatched: bool,
    pub callback_id: Option<String>,
}

pub(crate) async fn catch_panic<F: Future>(work: F) -> Result<F::Output, HandlerPanic> {
    let dispatch = Arc::new(Mutex::new(Dispatch::default()));
    let caught = CatchUnwind(Box::pin(DISPATCH.scope(Arc::clone(&dispatch), work))).await;
    caught.map_err(|payload| {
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

// WHY: AssertUnwindSafe holds because a panicked future is dropped unpolled and what it
// shared is only read afterwards.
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
        mark_dispatched(Some("cb-nowhere"));
    }
}
