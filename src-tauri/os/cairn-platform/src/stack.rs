use std::future::Future;
use std::pin::Pin;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// WHY: `#[inline(never)]` is the mechanism: inlined, this becomes
// `Box::pin(child()).await`, which builds the child in the caller's frame. The
// `dyn` return keeps child future types out of a dispatcher's borrow check
// (docs/testing.md, docs/compile-time-map.md).
#[inline(never)]
pub fn off_frame<'a, Fut: Future + Send + 'a>(
    make: impl FnOnce() -> Fut,
) -> Pin<Box<dyn Future<Output = Fut::Output> + Send + 'a>> {
    off_frame_typed(make)
}

#[inline(never)]
pub fn off_frame_local<'a, Fut: Future + 'a>(
    make: impl FnOnce() -> Fut,
) -> Pin<Box<dyn Future<Output = Fut::Output> + 'a>> {
    off_frame_typed(make)
}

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
