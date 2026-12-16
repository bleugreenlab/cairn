//! Keeping large child futures out of an awaiting function's stack frame.
//!
//! An unoptimized build gives every temporary in a function its own stack slot
//! and never lets two temporaries share one. At an `.await`, the child future is
//! such a temporary: it is built on the awaiting function's stack and only then
//! moved into the parent's state. So the poll frame of an `async fn` in a debug
//! build is about twice the *sum* of every child future it awaits, not the
//! largest one, and each layer of a chain of 40–60 KB futures pays that again.
//! A tool call crosses a dozen such layers between `dispatch_tool` and a resource
//! handler, which is how a single served `write` came to need more than the
//! 2 MiB a libtest thread or a tokio worker gets.
//!
//! `Box::pin(child()).await` does not help. The argument is still built in the
//! caller's frame before it is moved to the heap, so it shrinks the caller's
//! state but not its frame. [`off_frame`] builds the child inside its own frame,
//! which has returned before the caller polls, and leaves the caller holding a
//! pointer in both its frame and its state.
//!
//! Use it on the spine of a deep call chain where a child future is large, on
//! every arm of a dispatcher that awaits children in sequence, whose frame
//! otherwise grows with each arm added, and on a leaf that nearly every path
//! awaits many times over, as `cairn-db`'s `LocalDb` entry points do. The cost
//! is one allocation per call.
//!
//! The result is erased to `dyn Future`. A concrete `Pin<Box<Fut>>` would
//! still name every child's future type inside the parent's, so a dispatcher
//! with hundreds of arms would carry all of them through its borrow check and
//! monomorphization graph; that, not code generation, dominated
//! `cairn-resources`' compile time. The vtable costs one pointer per call.
//! [`off_frame_local`] is the same for a future that is not `Send`, driven on
//! the calling thread by `block_on`.
//!
//! On a deep chain, the lowest large child is the one to cut first. A child
//! held inline is part of its parent's state, and so of every ancestor's, and
//! each ancestor pays for it again in its poll frame. A future's state must fit
//! its largest branch: without a cut, even callers that never file an upstream
//! contribution carry that branch of `create_issue_in_project` inline.
//!
//! A wrapper that takes a child future by value (to time it, scope a task
//! local around it, or race it against a timer) is the same cost again: the
//! caller builds the child before the wrapper holds it, so each wrapping layer
//! about doubles it. Such a wrapper takes the child as a closure and builds it
//! with [`off_frame`] itself, as `issues::status::settlement_step` does, or its
//! caller wraps the child in [`off_frame`] before handing it over.
//!
//! `cairn-core` holds deep paths to one stack budget (its `stack_headroom`
//! module), so a regression fails a guard by name instead of as an overflow in
//! whichever unrelated test happens to run deepest.
//! `cairn-resources/tests/main/stack_headroom.rs` guards the tool path, `execution::checks`'s `write_check_stack_headroom`
//! guards a write-check wave from its spawned task down to placement, and
//! `tests/main/pr_actions.rs`'s remote default-branch merge guards a public
//! merge from `merge_pr_for_job` through its landing, resolution and the
//! issue's settlement. The fork-sync test in `store_merge::tests::upstream_sync`
//! guards the automatic fast-forward, merge, and conflict paths.

use std::future::Future;
use std::pin::Pin;

/// The future an object-safe async trait method returns.
///
/// A trait whose implementations await deep `async fn` spines spells each
/// method as `fn name<'a>(&'a self, ..) -> BoxFuture<'a, T>` rather than using
/// `#[async_trait]`. The macro adds `'life0: 'async_trait` and
/// `Self: 'async_trait` bounds to every method, giving each one its own
/// `ParamEnv`. Proving the body `Send` then cannot reuse rustc's cache of
/// obligations proved under the empty `ParamEnv`, so every coroutine the body
/// reaches is walked again for each method, in borrow checking and in the
/// monomorphization graph walk as well; on `cairn-resources` that was two
/// thirds of its compile time. One lifetime and no bounds keep the method's
/// `ParamEnv` empty, and a forwarding method boxes its callee's future
/// directly instead of wrapping it in a second `async move` state machine.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Build `make`'s future in this function's own stack frame and return it
/// boxed.
///
/// The body is an ordinary `Box::pin`; `#[inline(never)]` is the mechanism.
/// It guarantees the separate frame that keeps `make()`'s temporary out of the
/// caller's. Inlined, this would be exactly the `Box::pin(child()).await` that
/// does not help, under whatever optimization level a profile happens to set.
///
/// A closure that only needs shared borrows can capture them directly. One
/// that passes `&mut` must reborrow outside and `move` the reference in,
/// because a closure capturing by mutable reference cannot let a borrow of it
/// escape through its result.
#[inline(never)]
pub fn off_frame<'a, Fut: Future + Send + 'a>(
    make: impl FnOnce() -> Fut,
) -> Pin<Box<dyn Future<Output = Fut::Output> + Send + 'a>> {
    off_frame_typed(make)
}

/// [`off_frame`] for a future that is not `Send`, such as one a caller drives
/// to completion on its own thread with `block_on`.
#[inline(never)]
pub fn off_frame_local<'a, Fut: Future + 'a>(
    make: impl FnOnce() -> Fut,
) -> Pin<Box<dyn Future<Output = Fut::Output> + 'a>> {
    off_frame_typed(make)
}

/// Construct off-frame when the caller needs the concrete future's auto traits.
/// A generic async caller can then be `Send` exactly when its inputs are.
#[inline(never)]
pub fn off_frame_typed<Fut: Future>(make: impl FnOnce() -> Fut) -> Pin<Box<Fut>> {
    Box::pin(make())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};

    fn poll_ready<F: Future + ?Sized>(mut future: Pin<&mut F>) -> F::Output {
        let mut cx = Context::from_waker(Waker::noop());
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("an immediately ready future returned Pending"),
        }
    }

    fn assert_send<T: Send>(_: &T) {}

    #[test]
    fn off_frame_erases_to_a_send_future_borrowing_its_captures() {
        let base = 40;
        let borrowed = &base;
        let mut future = off_frame(|| async move { *borrowed + 2 });
        assert_send(&future);
        assert_eq!(poll_ready(future.as_mut()), 42);
    }

    #[test]
    fn off_frame_local_accepts_a_future_that_is_not_send() {
        let shared = Rc::new(41);
        let mut future = off_frame_local(move || async move { *shared + 1 });
        assert_eq!(poll_ready(future.as_mut()), 42);
    }
}
