use super::*;
use crate::push::Wake;
use crate::wakes::measurement_host::MeasurementRuntime;
use crate::wakes::store::subscribe_one_shot;
use crate::wakes::{Candidate, NewReceipt, Reached, Reason, ReceiptWrite};
use cairn_db::storage::RowExt;
use cairn_db::storage::{WakeMatch, WakeWindow};
use cairn_db::turso::params;
use std::time::Duration;

pub(super) const BOOT_DELIVERY_SPACING: Duration = Duration::from_secs(3);

pub(super) const FIRING_WINDOW: WakeWindow = WakeWindow {
    settle_ms: 0,
    max_window_ms: 60_000,
};

pub async fn issue_merge_commit(
    runtime: &MeasurementRuntime,
    project: &str,
    number: i32,
) -> Result<Option<String>, String> {
    runtime
        .host
        .database_for_project(project)
        .await
        .query_opt_text(
            "SELECT mr.merged_commit FROM merge_requests mr
               JOIN issues i ON i.id = mr.issue_id
               JOIN projects p ON p.id = i.project_id
              WHERE lower(p.key) = lower(?1) AND i.number = ?2
                AND mr.status = 'merged' AND mr.merged_commit IS NOT NULL
              ORDER BY COALESCE(mr.merged_at, mr.updated_at) DESC
              LIMIT 1",
            params![project, i64::from(number)],
        )
        .await
        .map_err(|error| format!("could not read {project}/{number}'s merge: {error}"))
}

pub async fn issue_exists(
    runtime: &MeasurementRuntime,
    project: &str,
    number: i32,
) -> Result<bool, String> {
    runtime
        .host
        .database_for_project(project)
        .await
        .query_opt_i64(
            "SELECT 1 FROM issues i JOIN projects p ON p.id = i.project_id
              WHERE lower(p.key) = lower(?1) AND i.number = ?2 LIMIT 1",
            params![project, i64::from(number)],
        )
        .await
        .map(|row| row.is_some())
        .map_err(|error| format!("could not read {project}/{number}: {error}"))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RebuildFiring {
    pub target: String,
    pub target_commit: String,
    pub boot_commit: String,
    pub booted_at: i64,
    pub version: String,
    pub build_id: String,
    pub at_subscribe: bool,
}

impl RebuildFiring {
    pub fn render(&self) -> String {
        let booted = cairn_platform::clock::stamp(self.booted_at)
            .unwrap_or_else(|| self.booted_at.to_string());
        let target = if self.target == self.target_commit {
            format!("`{}`", self.target_commit)
        } else {
            format!("{} (merged as `{}`)", self.target, self.target_commit)
        };
        let headline = if self.at_subscribe {
            format!(
                "[Rebuild] The runner's current boot already contains {target}, so this wake fired at once instead of waiting for another rebuild."
            )
        } else {
            format!("[Rebuild] The runner booted with a build that contains {target}.")
        };
        format!(
            "{headline}\n\n- Booted: {booted}\n- Version: {}\n- Build: {}\n- Source commit: `{}`\n\nThe subscription is spent; subscribe again to wait for a later commit.",
            self.version, self.build_id, self.boot_commit
        )
    }
}

pub fn render_rebuild_firing(fact_json: &str) -> Option<String> {
    serde_json::from_str::<RebuildFiring>(fact_json)
        .ok()
        .map(|firing| firing.render())
}

pub(super) async fn judge(
    runtime: &MeasurementRuntime,
    boot: &RunnerBoot,
    containment: &dyn Containment,
    clause: &RebuildClause,
    at_subscribe: bool,
) -> Result<Result<RebuildFiring, RebuildWait>, String> {
    if boot.source_commit.is_none() {
        return Ok(Err(RebuildWait::UnknownBootCommit));
    }
    let target_commit = match &clause.target {
        RebuildTarget::Commit(commit) => commit.clone(),
        RebuildTarget::Issue { project, number } => {
            match issue_merge_commit(runtime, project, *number).await? {
                Some(commit) => commit,
                None => return Ok(Err(RebuildWait::IssueNotMerged)),
            }
        }
    };
    match boot_containment(boot, containment, &clause.project, &target_commit).await {
        BootContainment::Contains { boot_commit } => Ok(Ok(RebuildFiring {
            target: clause.target.canonical(),
            target_commit,
            boot_commit,
            booted_at: boot.booted_at,
            version: boot.version.clone(),
            build_id: boot.build_id.clone(),
            at_subscribe,
        })),
        BootContainment::NotContained { boot_commit } => {
            Ok(Err(RebuildWait::NotContained { boot_commit }))
        }
        BootContainment::Unstamped => Ok(Err(RebuildWait::UnknownBootCommit)),
        BootContainment::Unanswered(error) => Ok(Err(RebuildWait::AncestryUnavailable(error))),
    }
}

pub(super) async fn subscriber_project(
    runtime: &MeasurementRuntime,
    job_id: &str,
) -> Option<(String, String)> {
    let db = runtime.host.database_for_job(job_id).await.ok()?;
    db.query_opt(
        "SELECT p.id, p.key FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
        params![job_id],
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .ok()
    .flatten()
}

pub(super) async fn boot_notice_fact(
    runtime: &MeasurementRuntime,
    boot: &RunnerBoot,
    project_id: &str,
    project_key: &str,
    mint: bool,
) -> Option<i64> {
    let change = boot.build_change.as_ref()?;
    let identity = notice_identity(change, project_id);
    let find = || async {
        runtime
            .private_db
            .query_opt_i64(
                "SELECT id FROM fact_log WHERE source = ?1 AND identity = ?2 LIMIT 1",
                params![crate::message_render::PROJECT_NOTICE, identity.as_str()],
            )
            .await
            .ok()
            .flatten()
    };
    if let Some(id) = find().await {
        return Some(id);
    }
    if !mint {
        return None;
    }
    match runtime
        .host
        .announce_build_change(change, project_id, project_key)
        .await
    {
        Ok(Some(id)) => Some(id),
        Ok(None) => find().await,
        Err(error) => {
            log::warn!("could not tell {project_key} about the rebuild: {error}");
            None
        }
    }
}

pub(super) async fn fire(
    runtime: &MeasurementRuntime,
    boot: &RunnerBoot,
    subscription: &WakeSubscription,
    firing: &RebuildFiring,
    not_before_ms: Option<i64>,
    mint_notice: bool,
) -> Result<RebuildEvaluation, String> {
    let db = &runtime.private_db;
    let recipient = crate::wakes::stable_recipient_for_job(db, &subscription.job_id).await?;
    let project = subscriber_project(runtime, &subscription.job_id).await;
    let notice_row = match &project {
        Some((id, key)) => boot_notice_fact(runtime, boot, id, key, mint_notice).await,
        None => None,
    };
    let muted = subscription.state == WakeSubscriptionState::Muted;
    let level = if muted { Wake::Passive } else { Wake::Wake };
    let candidate = Candidate {
        recipient,
        level,
        reasons: vec![Reached {
            reason: Reason::Subscription {
                id: subscription.id.clone(),
                muted,
            },
            level,
        }],
    };
    let project_id = project.map(|(id, _)| id);
    let matched = WakeMatch {
        recipient_key: candidate.recipient.key(),
        source: if notice_row.is_some() {
            crate::message_render::PROJECT_NOTICE.to_string()
        } else {
            REBUILD_WAKE_SOURCE.to_string()
        },
        clause_ref: subscription.source_ref.clone().unwrap_or_default(),
        level: level.as_str().to_string(),
        project_id: project_id.clone(),
        row_id: notice_row.unwrap_or(NO_FACT_ROW),
        at_ms: chrono::Utc::now().timestamp_millis(),
    };
    let fact_key = rebuild_wake_key(&subscription.id);
    let fact_json = serde_json::to_string(firing).map_err(|error| error.to_string())?;
    let subscription_id = subscription.id.clone();
    let written = db
        .write(move |conn| {
            let (subscription_id, fact_key, fact_json, candidate, project_id, matched) = (
                subscription_id.clone(),
                fact_key.clone(),
                fact_json.clone(),
                candidate.clone(),
                project_id.clone(),
                matched.clone(),
            );
            Box::pin(async move {
                let spent = conn
                    .execute(
                        "DELETE FROM wake_subscriptions WHERE id = ?1 AND one_shot = 1",
                        params![subscription_id.as_str()],
                    )
                    .await?;
                if spent == 0 {
                    return Ok(None);
                }
                let new = NewReceipt {
                    fact_key: &fact_key,
                    candidate: &candidate,
                    project_id: project_id.as_deref(),
                    fact_row_id: notice_row,
                    fact_json: Some(&fact_json),
                };
                let (write, _) = crate::wakes::queue_receipt_conn(
                    conn,
                    &new,
                    &matched,
                    FIRING_WINDOW,
                    not_before_ms,
                )
                .await?;
                Ok(Some(write))
            })
        })
        .await
        .map_err(|error| format!("could not fire rebuild wake {}: {error}", subscription.id))?;
    runtime
        .host
        .emit_db_change(serde_json::json!({"table": "wake_subscriptions", "action": "delete"}));
    Ok(match written {
        Some(ReceiptWrite::Inserted(_)) => {
            runtime.host.notify_fact_log();
            RebuildEvaluation::Fired
        }
        Some(_) | None => RebuildEvaluation::AlreadyFired,
    })
}

pub async fn evaluate_rebuild_subscription(
    runtime: &MeasurementRuntime,
    boot: &RunnerBoot,
    containment: &dyn Containment,
    subscription: &WakeSubscription,
    clause: &RebuildClause,
    at_subscribe: bool,
    not_before_ms: Option<i64>,
) -> Result<RebuildEvaluation, String> {
    match judge(runtime, boot, containment, clause, at_subscribe).await? {
        Ok(firing) => {
            fire(
                runtime,
                boot,
                subscription,
                &firing,
                not_before_ms,
                !at_subscribe,
            )
            .await
        }
        Err(wait) => Ok(RebuildEvaluation::Waiting(wait)),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RebuildSubscribeOutcome {
    FiredNow,
    Waiting(RebuildWait),
    NoBootRecorded,
}

impl RebuildSubscribeOutcome {
    pub fn describe(&self, clause: &RebuildClause) -> String {
        let target = clause.target.canonical();
        match self {
            Self::FiredNow => format!(
                "The runner's current boot already contains {target}; the rebuild wake fired now and is queued for turn end"
            ),
            Self::Waiting(wait @ RebuildWait::UnknownBootCommit) => format!(
                "Subscribed to a rebuild containing {target}. {} End your turn; it fires once, at the first runner boot whose source commit contains it",
                wait.describe()
            ),
            Self::Waiting(wait) => format!(
                "Subscribed to a rebuild containing {target}: {}. End your turn; it fires once, at the first runner boot whose source commit contains it",
                wait.describe()
            ),
            Self::NoBootRecorded => format!(
                "Subscribed to a rebuild containing {target}. This host recorded no runner boot, so the next runner boot decides"
            ),
        }
    }
}

pub async fn subscribe_rebuild_once(
    runtime: &MeasurementRuntime,
    subscriber_job_id: &str,
    clause: &RebuildClause,
    created_by: &str,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
) -> Result<RebuildSubscribeOutcome, String> {
    if let RebuildTarget::Issue { project, number } = &clause.target {
        if !issue_exists(runtime, project, *number).await? {
            return Err(format!(
                "no issue {} exists to wait for",
                clause.target.canonical()
            ));
        }
    }
    let clause_ref = clause.clause_ref()?;
    let subscription = subscribe_one_shot(
        &runtime.private_db,
        subscriber_job_id,
        SOURCE_KIND_FACT,
        Some(&clause_ref),
        Some(&[RUNNER_BOOTED.to_string()]),
        created_by,
    )
    .await?;
    let Some(boot) = boot else {
        return Ok(RebuildSubscribeOutcome::NoBootRecorded);
    };
    Ok(
        match evaluate_rebuild_subscription(
            runtime,
            boot,
            containment,
            &subscription,
            clause,
            true,
            None,
        )
        .await?
        {
            RebuildEvaluation::Fired | RebuildEvaluation::AlreadyFired => {
                RebuildSubscribeOutcome::FiredNow
            }
            RebuildEvaluation::Waiting(wait) => RebuildSubscribeOutcome::Waiting(wait),
        },
    )
}

pub(super) async fn pending_rebuild_subscriptions(
    runtime: &MeasurementRuntime,
) -> Result<Vec<WakeSubscription>, String> {
    runtime
        .private_db
        .query_all(
            "SELECT id, job_id, source_kind, source_ref, fact_kinds_json, state,
                    mute_until_kind, mute_until_ref, created_by, created_at, updated_at,
                    one_shot, match_phrase
               FROM wake_subscriptions
              WHERE source_kind = ?1 AND fact_kinds_json = ?2
                AND one_shot = 1 AND state != 'unsubscribed'
              ORDER BY created_at ASC, id ASC",
            params![
                SOURCE_KIND_FACT,
                fact_kinds_json(Some(&[RUNNER_BOOTED.to_string()]))
            ],
            subscription_from_row,
        )
        .await
        .map_err(|error| format!("could not list rebuild wakes: {error}"))
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct RebuildPass {
    pub fired: usize,
    pub waiting: usize,
    pub failures: usize,
}

pub async fn evaluate_rebuild_wakes(
    runtime: &MeasurementRuntime,
    boot: &RunnerBoot,
    containment: &dyn Containment,
    spacing: Duration,
) -> Result<RebuildPass, String> {
    let mut pass = RebuildPass::default();
    if boot.source_commit.is_none() {
        pass.waiting = pending_rebuild_subscriptions(runtime).await?.len();
        return Ok(pass);
    }
    let start_ms = chrono::Utc::now().timestamp_millis();
    let spacing_ms = i64::try_from(spacing.as_millis()).unwrap_or(i64::MAX);
    for subscription in pending_rebuild_subscriptions(runtime).await? {
        let Some(clause) = RebuildClause::from_subscription(&subscription) else {
            log::warn!(
                "rebuild wake {} has a clause this runner cannot read; leaving it",
                subscription.id
            );
            pass.failures += 1;
            continue;
        };
        let paced = i64::try_from(pass.fired).unwrap_or(i64::MAX);
        let not_before = start_ms.saturating_add(spacing_ms.saturating_mul(paced));
        match evaluate_rebuild_subscription(
            runtime,
            boot,
            containment,
            &subscription,
            &clause,
            false,
            Some(not_before),
        )
        .await
        {
            Ok(RebuildEvaluation::Fired) => pass.fired += 1,
            Ok(RebuildEvaluation::AlreadyFired) => {}
            Ok(RebuildEvaluation::Waiting(wait)) => {
                if let RebuildWait::AncestryUnavailable(error) = &wait {
                    log::info!(
                        "rebuild wake {} on {}: {error}",
                        subscription.id,
                        clause.target
                    );
                }
                pass.waiting += 1;
            }
            Err(error) => {
                log::warn!(
                    "rebuild wake {} on {}: {error}",
                    subscription.id,
                    clause.target
                );
                pass.failures += 1;
            }
        }
    }
    Ok(pass)
}

pub async fn evaluate_pending_rebuild_wakes(runtime: &MeasurementRuntime) {
    let Some(boot) = current_boot() else {
        return;
    };
    match evaluate_rebuild_wakes(
        runtime,
        boot,
        &*runtime.host.containment(),
        BOOT_DELIVERY_SPACING,
    )
    .await
    {
        Ok(pass) => log::info!(
            "rebuild wakes for boot source_commit={}: {} fired, {} waiting, {} failed",
            boot.source_commit.as_deref().unwrap_or("unknown"),
            pass.fired,
            pass.waiting,
            pass.failures
        ),
        Err(error) => log::warn!("rebuild wakes were not evaluated this boot: {error}"),
    }
}
