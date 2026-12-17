// WHY: not `spawn_blocking`: a detached blocking task would keep writing after a cancelled caller
// released its store writer guard. On a current-thread runtime `block_in_place` panics, and work
// that starts its own runtime cannot run on a thread already driving one.
pub fn in_place_blocking<T: Send>(work: impl FnOnce() -> T + Send) -> T {
    match tokio::runtime::Handle::try_current().map(|handle| handle.runtime_flavor()) {
        Ok(tokio::runtime::RuntimeFlavor::MultiThread) => {
            cairn_platform::runtime_regions::hand_off_and_block(work)
        }
        Ok(_) => std::thread::scope(|scope| scope.spawn(work).join())
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
        Err(_) => work(),
    }
}

#[cfg(test)]
mod tests {
    use super::in_place_blocking;

    fn starts_a_runtime() -> bool {
        let caller = std::thread::current().id();
        in_place_blocking(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async { std::thread::current().id() == caller })
        })
    }

    #[test]
    fn outside_a_runtime_the_work_runs_on_this_thread() {
        assert!(starts_a_runtime());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn on_a_current_thread_runtime_the_work_runs_on_a_joined_thread() {
        assert!(!starts_a_runtime());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn on_a_multi_thread_worker_the_work_runs_in_place() {
        assert!(tokio::spawn(async { starts_a_runtime() }).await.unwrap());
    }

    #[tokio::test(flavor = "current_thread")]
    #[should_panic(expected = "the work's own panic")]
    async fn a_panic_in_the_work_reaches_the_caller() {
        in_place_blocking(|| panic!("the work's own panic"));
    }
}
