#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keychain_calls_return_on_a_runtime_worker() {
    // WHY: under zbus's `tokio` feature this call panics inside a Tokio runtime, where the
    // inference deployment keys are read; returning at all is the assertion.
    let _ = keyring::Entry::new("cairn-keychain-runtime-probe", "TOKEN")
        .and_then(|entry| entry.get_password());
}
