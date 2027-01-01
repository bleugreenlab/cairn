use std::time::Duration;

use cairn_core::internal::orchestrator::sweep_tick::SweepTick;

#[tokio::test(start_paused = true)]
async fn each_sub_sweeps_time_lands_under_its_own_name() {
    let capture = cairn_common::logging::ProfilerCapture::install();
    let tick = SweepTick::start();
    for _ in 0..2 {
        tick.time("slow_async", tokio::time::sleep(Duration::from_millis(250)))
            .await;
    }
    tick.time("quick_async", tokio::time::sleep(Duration::from_millis(5)))
        .await;
    tick.blocking(|tick| tick.run("blocking", || ()))
        .await
        .unwrap();
    drop(tick);

    let spans = capture.span_meta("process_sweep");
    assert_eq!(spans.len(), 1, "{spans:?}");
    assert_eq!(
        spans[0]["sweeps"],
        "slow_async=500.0,quick_async=5.0,blocking_pool_wait=0.0,blocking=0.0"
    );
    assert_eq!(spans[0]["slowest"], "slow_async");
    assert_eq!(spans[0]["slowest_ms"], 500);
}
