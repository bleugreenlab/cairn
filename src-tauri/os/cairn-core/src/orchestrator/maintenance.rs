use cairn_models::session::codex::retention::{unix_now, RetentionReport, RetentionStop};

use super::Orchestrator;
use crate::backends::codex::cairn_codex_home;
use crate::backends::codex::retention::{
    execute_pass, log_report, plan_pass, BACKLOG_INTERVAL, PASS_BUDGET, STEADY_INTERVAL,
};
use crate::vcs_maintenance::{run_pass, MEASURE_INTERVAL};

impl Orchestrator {
    pub fn spawn_claude_transcript_retention(&self) {
        use crate::backends::claude_transcript_retention::{BACKLOG_INTERVAL, STEADY_INTERVAL};
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            loop {
                let backlog = orch
                    .run_claude_transcript_retention(false)
                    .await
                    .is_some_and(|report| report.stopped_on_budget);
                tokio::time::sleep(if backlog {
                    BACKLOG_INTERVAL
                } else {
                    STEADY_INTERVAL
                })
                .await;
            }
        });
    }

    pub(crate) async fn run_claude_transcript_retention(
        &self,
        dry_run: bool,
    ) -> Option<crate::backends::claude_transcript_retention::RetentionReport> {
        use crate::backends::claude_transcript_retention::{
            apply, event_detail, judge, summary, walk, PASS_BUDGET,
        };
        use crate::backends::conversation_retention::facts_across;
        let root = self.credential_store_handle().config_dir().to_path_buf();
        if root.as_os_str().is_empty() {
            log::debug!("Claude transcript retention skipped: no configuration root");
            return None;
        }
        let started = std::time::Instant::now();
        let stores = cairn_common::claude_stores::claude_transcript_stores(&root).to_vec();
        let walked = tokio::task::spawn_blocking(move || walk(&stores))
            .await
            .map_err(|error| log::error!("Claude transcript walk ended abnormally: {error}"))
            .ok()?;
        let ids: Vec<String> = walked
            .entries
            .iter()
            .map(|entry| entry.id.clone())
            .collect();
        let facts = match facts_across(&self.db.all_dbs().await, &ids).await {
            Ok(facts) => facts,
            Err(error) => {
                log::warn!(
                    "Claude transcript retention skipped: Cairn's session record could not be read: {error}"
                );
                return None;
            }
        };
        let (mut report, deletions) = judge(walked, &facts, chrono::Utc::now().timestamp());
        report.dry_run = dry_run;
        if !dry_run {
            report = tokio::task::spawn_blocking(move || {
                apply(&mut report, deletions, PASS_BUDGET);
                report
            })
            .await
            .map_err(|error| log::error!("Claude transcript retention ended abnormally: {error}"))
            .ok()?;
        }
        report.elapsed = started.elapsed();
        let line = summary(&report);
        if report.failed > 0 {
            log::warn!("{line}; failures: {:?}", report.failure_samples);
        } else {
            log::info!("{line}");
        }
        if !dry_run {
            use cairn_fleet::runner_events::{RunnerEvent, RunnerEventKind};
            self.fleet.runner_events().record(
                RunnerEvent::new(RunnerEventKind::ClaudeTranscriptRetention)
                    .cause(line)
                    .detail(event_detail(&report)),
            );
        }
        Some(report)
    }

    pub fn spawn_codex_home_retention(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            loop {
                let backlog = orch
                    .run_codex_home_retention()
                    .await
                    .is_some_and(|report| report.stopped == Some(RetentionStop::Budget));
                tokio::time::sleep(if backlog {
                    BACKLOG_INTERVAL
                } else {
                    STEADY_INTERVAL
                })
                .await;
            }
        });
    }

    async fn run_codex_home_retention(&self) -> Option<RetentionReport> {
        let Some(installed) = self.models_runtime().managed.codex.installed() else {
            log::debug!("Codex home retention skipped: Codex is not installed");
            return None;
        };
        let dbs = self.db.all_dbs().await;
        let plan = plan_pass(&dbs, cairn_codex_home(), unix_now())
            .await
            .map_err(|error| log::warn!("Codex home retention skipped: {error}"))
            .ok()?;
        let codex = installed.path.to_string_lossy().into_owned();
        let report = execute_pass(dbs, codex, plan, PASS_BUDGET)
            .await
            .map_err(|error| log::error!("Codex home retention: {error}"))
            .ok()?;
        log_report(&report);
        Some(report)
    }

    pub fn spawn_ref_store_maintenance(&self) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            loop {
                let pass = orch.clone();
                let joined = crate::orchestrator::base_advance::supervised_sweep_pass(async move {
                    run_pass(&pass).await;
                })
                .await;
                if let Err(error) = joined {
                    log::error!("ref-store maintenance pass ended abnormally: {error}");
                }
                tokio::time::sleep(MEASURE_INTERVAL).await;
            }
        });
    }
}
