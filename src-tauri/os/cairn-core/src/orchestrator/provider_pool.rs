use cairn_models::types::pool::{
    JobProviderHold, ProviderHold, ProviderHoldReason, ProviderPoolSnapshot,
};

use super::Orchestrator;
use cairn_core_base::storage::RowExt;

impl Orchestrator {
    pub fn provider_usage_pool(
        &self,
        backend: &str,
        project_id: Option<&str>,
    ) -> ProviderPoolSnapshot {
        let now = chrono::Utc::now().timestamp();
        match self.provider_metadata() {
            Ok(metadata) => cairn_models::usage::pool::provider_usage_pool(
                &self.provider_usage_snapshots,
                metadata.as_ref(),
                backend,
                project_id,
                now,
            ),
            Err(reason) => cairn_models::types::pool::build_provider_pool(
                backend,
                Vec::new(),
                None,
                None,
                Some(reason),
                now,
            ),
        }
    }

    pub async fn provider_usage_pool_with_holds(
        &self,
        backend: &str,
        project_id: Option<&str>,
    ) -> ProviderPoolSnapshot {
        let mut pool = self.provider_usage_pool(backend, project_id);
        let (holds, legacy_authentication_required) = self.provider_holds(backend).await;
        pool.provider_holds = holds;
        pool.legacy_authentication_required = legacy_authentication_required.then_some(true);
        pool
    }

    async fn provider_holds(&self, backend: &str) -> (Vec<ProviderHold>, bool) {
        let mut rows = Vec::new();
        let mut legacy_authentication_required = false;
        let is_agy = backend == cairn_models::types::catalog::AGY_BACKEND_KEY;
        for db in self.db.all_dbs().await {
            let backend = backend.to_string();
            let read = db
                .read(move |conn| {
                    let backend = backend.clone();
                    Box::pin(async move {
                        let mut found = conn
                            .query(
                                "SELECT resume_gate, retry_not_before, account_id IS NULL, subject FROM provider_limit_holds
                                 WHERE backend = ?1 AND state = 'active'
                                   AND boundary_source <> 'queue'
                                   AND COALESCE(subject, '') NOT LIKE 'pooled_recovery:%'",
                                (backend.as_str(),),
                            )
                            .await?;
                        let mut rows = Vec::new();
                        while let Some(row) = found.next().await? {
                            rows.push((
                                hold_reason(
                                    row.opt_text(0)?.as_deref(),
                                    row.opt_text(3)?.as_deref(),
                                ),
                                row.opt_i64(1)?.filter(|_| row.opt_text(0).ok().flatten().is_none()),
                                row.opt_i64(2)? == Some(1),
                            ));
                        }
                        Ok(rows)
                    })
                })
                .await;
            match read {
                Ok(found) => {
                    for (reason, reset, unassigned) in found {
                        legacy_authentication_required |= is_agy
                            && unassigned
                            && reason == ProviderHoldReason::AuthenticationRequired;
                        rows.push((reason, reset));
                    }
                }
                Err(error) => log::warn!("Could not read provider holds: {error}"),
            }
        }
        (summarize_holds(&rows), legacy_authentication_required)
    }

    pub async fn job_provider_hold(&self, job_id: &str) -> Option<JobProviderHold> {
        let db = match cairn_core_base::routing::owning_db_for_job(&self.db, job_id).await {
            Ok(db) => db,
            Err(error) => {
                log::warn!("Could not find job {job_id}'s database: {error}");
                return None;
            }
        };
        let hold = match cairn_attention::wakes::provider_limits::active_provider_hold(&db, job_id)
            .await
        {
            Ok(hold) => hold?,
            Err(error) => {
                log::warn!("Could not read job {job_id}'s provider hold: {error}");
                return None;
            }
        };
        if hold.recovers_pooled_session() {
            return None;
        }
        let account = hold.account_id.as_deref().and_then(|id| {
            self.provider_metadata()
                .ok()
                .flatten()?
                .store
                .accounts
                .into_iter()
                .find(|account| account.id == id)
        });
        let resumes_at = hold.retry_not_before.filter(|_| hold.resume_gate.is_none());
        Some(JobProviderHold {
            reason: hold_reason(hold.resume_gate.as_deref(), hold.subject.as_deref()),
            resumes_at,
            rechecks_at: resumes_at.is_none().then(|| hold.next_due_at()).flatten(),
            account_label: account.as_ref().map(|account| account.label.clone()),
            account_hold: account
                .and_then(|account| account.hold())
                .filter(|_| resumes_at.is_none()),
            backend: hold.backend,
        })
    }
}

#[doc(hidden)]
pub fn hold_reason(gate: Option<&str>, subject: Option<&str>) -> ProviderHoldReason {
    use cairn_attention::wakes::provider_limits::{
        sign_in_wait_model_ref, RESUME_GATE_AUTHENTICATION_REQUIRED, RESUME_GATE_UNDECLARED_RESET,
    };
    match gate {
        None if subject.and_then(sign_in_wait_model_ref).is_some() => {
            ProviderHoldReason::SignInsUnavailable
        }
        Some(RESUME_GATE_AUTHENTICATION_REQUIRED) => ProviderHoldReason::AuthenticationRequired,
        None | Some(RESUME_GATE_UNDECLARED_RESET) => ProviderHoldReason::UsageLimit,
        Some(_) => ProviderHoldReason::OperatorCheck,
    }
}

#[doc(hidden)]
pub fn summarize_holds(rows: &[(ProviderHoldReason, Option<i64>)]) -> Vec<ProviderHold> {
    let mut holds: Vec<ProviderHold> = Vec::new();
    for &(reason, resumes_at) in rows {
        match holds.iter_mut().find(|hold| hold.reason == reason) {
            Some(hold) => {
                hold.jobs += 1;
                hold.resumes_at = match (hold.resumes_at, resumes_at) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    _ => None,
                };
            }
            None => holds.push(ProviderHold {
                reason,
                jobs: 1,
                resumes_at,
            }),
        }
    }
    holds.sort_by_key(|hold| hold.reason as u8);
    holds
}
