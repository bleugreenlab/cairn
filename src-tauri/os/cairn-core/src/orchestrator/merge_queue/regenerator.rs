use std::sync::Arc;
use std::time::Duration;

use cairn_fleet::execution_lifetime::PlacementStop;
use tokio::time::{timeout_at, Instant};

use super::seal::{CandidateRegenerator, RegeneratedPaths};
use crate::config::project_settings::LandingRegenerateRule;
use crate::fleet::purpose::{RegenerationLease, RegenerationOwner};
use crate::orchestrator::base_advance::regenerate;
use crate::orchestrator::landing::transaction as landing;
use crate::orchestrator::Orchestrator;

pub(crate) struct FleetCandidateRegenerator {
    handle: tokio::runtime::Handle,
    orch: Orchestrator,
    project_id: String,
    slack: Duration,
}

impl FleetCandidateRegenerator {
    pub(crate) fn new(
        handle: tokio::runtime::Handle,
        orch: Orchestrator,
        project_id: &str,
    ) -> Self {
        Self {
            handle,
            orch,
            project_id: project_id.to_string(),
            slack: regenerate::BATCH_SLACK,
        }
    }
}

impl CandidateRegenerator for FleetCandidateRegenerator {
    fn regenerate(
        &self,
        rule: &LandingRegenerateRule,
        commit: &str,
    ) -> Result<RegeneratedPaths, String> {
        let bound = regenerate::rule_settle_bound(rule, self.slack);
        let timeout = || {
            format!(
                "regenerating {} at {commit} did not settle within {}s",
                rule.paths.join(", "),
                bound.as_secs_f64()
            )
        };
        self.handle.block_on(async {
            let deadline = Instant::now() + bound;
            let job = timeout_at(
                deadline,
                regenerate::candidate_job(&self.orch, &self.project_id),
            )
            .await
            .map_err(|_| timeout())??;
            let owner = format!("regen-{}", uuid::Uuid::new_v4());
            let pin = RegenerationPin {
                _hold: self.orch.fleet.hold_regeneration_owner(&owner),
                orch: self.orch.clone(),
                repository: job.repository.to_string_lossy().into_owned(),
                owner: owner.clone(),
                commit: commit.to_owned(),
            };
            // WHY: Landing may already have created the ref when acquisition fails, and
            // dropping its blocking await would let acquisition race retirement.
            let pin_started = Instant::now();
            let acquired = landing::pin_merge_queue_candidate(
                &pin.orch,
                &pin.repository,
                &pin.owner,
                &pin.commit,
            )
            .await;
            if let Err(error) = acquired {
                let error = format!(
                    "acquiring regeneration pin {} for {commit}: {error}",
                    pin.owner
                );
                return pin.finish(Err(error)).await;
            }

            let deadline = deadline + pin_started.elapsed();
            let planned = timeout_at(
                deadline,
                regenerate::prepare_candidate_lease(&self.orch, &job, rule, commit),
            )
            .await
            .unwrap_or_else(|_| Err(timeout()));
            let lease = match planned {
                Ok(lease) if Instant::now() < deadline => lease,
                Ok(_) => return pin.finish(Err(timeout())).await,
                Err(error) => return pin.finish(Err(error)).await,
            };

            let control = Arc::new(RegenerationLease {
                owner: owner.clone(),
                stop: PlacementStop::default(),
            });
            let (settled, completion) = tokio::sync::oneshot::channel();
            let lease_owner = cairn_common::task::spawn({
                let control = control.clone();
                let rule = rule.clone();
                async move {
                    let result = regenerate::regenerate_at(&pin.orch, lease, &rule, control).await;
                    let _ = settled.send(());
                    pin.finish(result).await
                }
            });
            if timeout_at(deadline, completion).await.is_err() {
                control.stop.stop();
                return Err(format!(
                    "{}; cancellation requested for pin {owner}",
                    timeout()
                ));
            }
            lease_owner.await.map_err(|error| {
                format!(
                    "regeneration lease owner for pin {owner} at {commit} did not finish: {error}"
                )
            })?
        })
    }
}

struct RegenerationPin {
    _hold: RegenerationOwner,
    orch: Orchestrator,
    repository: String,
    owner: String,
    commit: String,
}

impl RegenerationPin {
    async fn finish(
        self,
        result: Result<RegeneratedPaths, String>,
    ) -> Result<RegeneratedPaths, String> {
        let retired = landing::retire_merge_queue_pin(
            &self.orch,
            &self.repository,
            &self.owner,
            Some(&self.commit),
        )
        .await;
        match retired {
            Ok(()) => result,
            Err(error) => {
                let cleanup = format!(
                    "retiring regeneration pin {} for {}: {error}",
                    self.owner, self.commit
                );
                log::warn!("{cleanup}");
                Err(match result {
                    Ok(_) => cleanup,
                    Err(primary) => format!("{primary}; {cleanup}"),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests;
