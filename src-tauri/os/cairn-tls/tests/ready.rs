// WHY: the load is process-global, so this test needs its own binary to start
// with the store unloaded.
#[test]
fn ready_loads_on_the_loader_thread_not_a_runtime_worker() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("tokio-runtime-worker")
        .build()
        .unwrap();
    assert!(cairn_tls::load_report().is_none());
    runtime.block_on(async {
        tokio::spawn(cairn_tls::ready()).await.unwrap();
    });
    let report = cairn_tls::load_report().expect("ready() resolves after the load");
    assert_eq!(report.thread.as_deref(), Some(cairn_tls::LOADER_THREAD));
    assert_eq!(cairn_tls::root_store_loads(), 1);

    runtime.block_on(cairn_tls::ready());
    assert_eq!(cairn_tls::root_store_loads(), 1);
}
