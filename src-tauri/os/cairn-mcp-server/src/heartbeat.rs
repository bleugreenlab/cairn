use std::future::Future;
use std::time::Duration;

use rmcp::model::{ProgressNotificationParam, ProgressToken};
use rmcp::service::Peer;
use rmcp::RoleServer;
use tokio::time::{Instant, MissedTickBehavior};

pub(crate) const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) async fn with_heartbeat<F: Future, C: Future<Output = ()>>(
    work: F,
    beat: Option<(Peer<RoleServer>, ProgressToken, C)>,
    every: Duration,
    tool: &str,
) -> F::Output {
    let Some((peer, token, cancelled)) = beat else {
        return work.await;
    };
    let start = Instant::now();
    let mut ticker = tokio::time::interval_at(start + every, every);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    tokio::pin!(work);
    tokio::pin!(cancelled);
    let mut beats: u32 = 0;
    loop {
        tokio::select! {
            biased;
            out = &mut work => return out,
            () = &mut cancelled => break,
            _ = ticker.tick() => {}
        }
        beats += 1;
        // WHY: MCP requires progress to rise with every notification, even without a total.
        let mut progress = ProgressNotificationParam::new(token.clone(), f64::from(beats));
        progress.message = Some(format!(
            "{tool} still running ({}s elapsed)",
            start.elapsed().as_secs()
        ));
        match tokio::time::timeout(every, peer.notify_progress(progress)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::debug!(%error, tool, "progress heartbeat not delivered"),
            Err(_) => tracing::debug!(tool, "progress heartbeat not taken within an interval"),
        }
    }
    // WHY: rmcp lets a cancelled handler run on and drops its response, so the work is still awaited.
    work.await
}
