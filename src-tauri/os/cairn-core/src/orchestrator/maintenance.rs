use cairn_models::session::codex::retention::{unix_now, RetentionReport, RetentionStop};

use super::Orchestrator;
use crate::backends::agy::retention as agy_retention;
use crate::backends::codex::cairn_codex_home;
use crate::backends::codex::retention::{execute_pass, log_report, plan_pass, PASS_BUDGET};
use crate::backends::conversation_retention::repeat;
use crate::vcs_maintenance::{run_pass, MEASURE_INTERVAL};

impl Orchestrator {
    pub fn spawn_agy_conversation_retention(&self) {
        let orch = self.clone();
        repeat(move || {
            let orch = orch.clone();
            async move { orch.run_agy_conversation_retention().await }
        });
    }

    #[doc(hidden)]
    pub async fn run_agy_conversation_retention(&self) -> bool {
        let Some(installed) = self.models_runtime().managed.agy.installed() else {
            log::debug!("Antigravity conversation retention skipped: agy is not installed");
            return false;
        };
        let agy = installed.path.to_string_lossy().into_owned();
        let mut retry_soon = self
            .retire_agy_conversations(&agy, None, cairn_common::paths::agy_home())
            .await;
        for (account, home) in self.agy_profile_homes() {
            retry_soon |= self
                .retire_agy_conversations(&agy, Some(&account), home)
                .await;
        }
        retry_soon
    }

    async fn retire_agy_conversations(
        &self,
        agy: &str,
        account: Option<&str>,
        home: std::path::PathBuf,
    ) -> bool {
        let label = account.unwrap_or(cairn_common::paths::AGY_HOME_DIR);
        let lease = || {
            account
                .map(|account| self.lease_agy_profile_files(account))
                .transpose()
        };
        let held = match lease() {
            Ok(held) => held,
            Err(reason) => {
                log::info!("Antigravity conversation retention ({label}) skipped: {reason}");
                return true;
            }
        };
        let days = cairn_config::settings::load_log_retention_days(&self.config_dir);
        let max_age = std::time::Duration::from_secs(days * 24 * 60 * 60);
        let scanned_home = home.clone();
        let scanned = tokio::task::spawn_blocking(move || {
            let logs =
                agy_retention::prune_logs(&scanned_home, max_age, std::time::SystemTime::now());
            (logs, agy_retention::scan(&scanned_home))
        })
        .await;
        drop(held);
        let (logs, conversations) = match scanned {
            Ok((logs, Ok(conversations))) => (logs, conversations),
            Ok((_, Err(error))) => {
                log::warn!("Antigravity conversation retention ({label}) skipped: {error}");
                return false;
            }
            Err(error) => {
                log::error!("Antigravity conversation retention ({label}): {error}");
                return false;
            }
        };
        let logs = logs.unwrap_or_else(|error| {
            log::warn!("Old Antigravity logs ({label}) could not all be deleted: {error}");
            Default::default()
        });
        let dbs = self.db.all_dbs().await;
        let report = agy_retention::run(
            &agy_retention::Pass {
                dbs: &dbs,
                agy,
                home: &home,
                isolated: account.is_some(),
                now: unix_now(),
                budget: agy_retention::PASS_BUDGET,
                clean_timeout: agy_retention::CLEAN_TIMEOUT,
                deletions: self.agy_deletions(),
                in_use: &|| self.agy_conversations_in_use(),
                lease: &lease,
            },
            conversations,
        )
        .await;
        agy_retention::log_report(label, &report, logs);
        report.retry_soon()
    }

    pub fn spawn_claude_transcript_retention(&self) {
        let orch = self.clone();
        repeat(move || {
            let orch = orch.clone();
            async move {
                orch.run_claude_transcript_retention(false)
                    .await
                    .is_some_and(|report| report.stopped_on_budget)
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
        repeat(move || {
            let orch = orch.clone();
            async move {
                orch.run_codex_home_retention()
                    .await
                    .is_some_and(|report| report.stopped == Some(RetentionStop::Budget))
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
