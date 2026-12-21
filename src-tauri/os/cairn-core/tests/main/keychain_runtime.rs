use cairn_core::security::broker;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keychain_reads_resolve_on_a_runtime_worker() {
    // WHY: under zbus's `tokio` feature this keychain read panics inside a Tokio
    // runtime; returning at all is the assertion, whatever the OS store holds.
    let _ = broker::web_provider_key(
        "cairn-keychain-runtime-probe",
        "TOKEN",
        "keychain runtime-nesting regression test",
    );
}
