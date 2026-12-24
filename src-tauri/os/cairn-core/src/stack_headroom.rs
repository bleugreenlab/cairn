use std::future::Future;

// WHY: half of the 2 MiB std gives a spawned thread and tokio a worker; an
// unoptimized async frame costs about twice its awaited children, so lost
// headroom fails a guard by name before it overflows a real thread.
pub const BUDGET: usize = 1024 * 1024;

pub fn within_budget<F: Future<Output = ()> + 'static>(
    path: &str,
    make: impl FnOnce() -> F + Send + 'static,
) {
    let joined = std::thread::Builder::new()
        .name(format!("{path} within a {BUDGET}-byte stack"))
        .stack_size(BUDGET)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let body = std::pin::pin!(make());
            runtime.block_on(body);
        })
        .unwrap()
        .join();
    if let Err(panic) = joined {
        std::panic::resume_unwind(panic);
    }
}

#[doc(hidden)]
pub fn assert_state(name: &str, limit: usize, future: &impl Future) {
    let bytes = std::mem::size_of_val(future);
    assert!(
        bytes <= limit,
        "{name} holds {bytes} bytes of future state (limit {limit})"
    );
}
