use cairn_core_base::browsers::close_browsers_of_ended_jobs;

use crate::execution::checks::requests::withdraw_requests_of_ended_tasks;

fn sweep_sender() -> &'static std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<()>>> {
    static SENDER: std::sync::OnceLock<
        std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<()>>>,
    > = std::sync::OnceLock::new();
    SENDER.get_or_init(|| std::sync::Mutex::new(None))
}

fn notify_job_ended() {
    if let Ok(sender) = sweep_sender().lock() {
        if let Some(sender) = sender.as_ref() {
            let _ = sender.send(());
        }
    }
}

pub fn spawn_ended_job_sweeps(orch: crate::orchestrator::Orchestrator) {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    if let Ok(mut sender) = sweep_sender().lock() {
        *sender = Some(tx);
    }
    cairn_db::job_end_hint::install(notify_job_ended);
    cairn_common::task::spawn(async move {
        while rx.recv().await.is_some() {
            while rx.try_recv().is_ok() {}
            match close_browsers_of_ended_jobs(
                &orch.db.local,
                &orch.browser_network,
                orch.browser_command_tx.as_ref(),
                &*orch.services.emitter,
            )
            .await
            {
                Ok(0) => {}
                Ok(count) => log::info!("Closed {count} browser(s) of ended jobs"),
                Err(error) => log::warn!("Failed to close browsers of ended jobs: {error}"),
            }
            match withdraw_requests_of_ended_tasks(&orch).await {
                0 => {}
                count => log::info!("Withdrew {count} unplaced check request(s) of ended tasks"),
            }
        }
    });
}
