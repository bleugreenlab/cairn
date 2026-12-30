use super::rows::{
    row_to_check_result, run_checkpoint_cache_db, CheckResultCacheEntry, CheckResultCacheWrite,
    RowFamily, CHECK_RESULT_CACHE_KEY_INDEX,
};
use cairn_common::wire_vocabulary::PlatformSpec;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

fn numbered_placeholders(first: usize, n: usize) -> String {
    (0..n)
        .map(|index| format!("?{}", first + index))
        .collect::<Vec<_>>()
        .join(",")
}

pub(super) fn infra_rows_sql(scopes: usize) -> String {
    format!(
        "SELECT project_id, tree_hash, input_hash, check_name, exit_code,
                passed, output_tail, duration_ms, ran_at, target_results_json,
                job_id, cached, failure_kind, executor_id, executor_device_id,
                executor_connection_generation, executor_slot_id, executor_lease_epoch,
                executor_started_at_unix_ms, executor_finished_at_unix_ms,
                toolchain_fingerprint, infra_failure_streak, json_object('source',config_source,'commit',defined_by_commit_sha,'project',config_project_id,'store',config_store_sha),
                source_observation_id, source_observation_evicted, environment_fingerprint
           FROM check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND {} AND environment_fingerprint IN ({})",
        RowFamily::InfraSuppression.predicate("row_family"),
        numbered_placeholders(4, scopes),
    )
}

pub(super) fn claim_escalation_sql() -> String {
    format!(
        "UPDATE check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
            SET infra_escalated_at = ?5
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND {} AND environment_fingerprint = ?6
            AND infra_failure_streak >= ?4
            AND infra_escalated_at IS NULL",
        RowFamily::InfraSuppression.predicate("row_family"),
    )
}

pub(super) fn charge_streak_sql(scopes: usize) -> String {
    format!(
        "UPDATE check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
            SET infra_failure_streak = infra_failure_streak + 1
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND {} AND environment_fingerprint IN ({})
            AND infra_failure_streak >= 1
            AND infra_failure_streak < ?4",
        RowFamily::InfraSuppression.predicate("row_family"),
        numbered_placeholders(5, scopes),
    )
}

pub(super) fn reset_streak_sql(scopes: usize) -> String {
    format!(
        "UPDATE check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
            SET infra_failure_streak = 0, infra_escalated_at = NULL
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND environment_fingerprint IN ({})
            AND {}",
        numbered_placeholders(4, scopes),
        RowFamily::InfraSuppression.predicate("row_family"),
    )
}

pub const OBSERVED_INFRA_FAILURE_BOUND: i64 = 3;

pub fn infra_suppression_scope(job_id: &str, commit_sha: &str) -> String {
    format!("infra:{}:{job_id}:{commit_sha}", job_id.len())
}

pub fn infra_platform_head_scope(job_id: &str, commit_sha: &str, os: &str) -> String {
    format!("infra:platform:{os}:{}:{job_id}:{commit_sha}", job_id.len())
}

pub fn infra_env_scope(digest: &str) -> String {
    format!("infra:env:{digest}")
}

pub fn infra_fleet_scope(digest: &str) -> String {
    format!("{INFRA_FLEET_SCOPE_PREFIX}{digest}")
}

pub const INFRA_FLEET_SCOPE_PREFIX: &str = "infra:fleet:";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Copy)]
pub enum InfraRepairDomain {
    Head,
    HeadOnPlatform,
    Environment,
    Lane,
    Fleet,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InfraScopes {
    pub head: String,
    pub fleet: Option<String>,
    pub environments: Vec<(String, String)>,
    pub platform_heads: Vec<(String, String)>,
    pub fleet_blind: Vec<String>,
    pub lane_breaker: bool,
}

impl InfraScopes {
    pub fn head_only(job_id: &str, commit_sha: &str) -> Self {
        Self {
            head: infra_suppression_scope(job_id, commit_sha),
            fleet: None,
            environments: Vec::new(),
            platform_heads: Vec::new(),
            fleet_blind: Vec::new(),
            lane_breaker: false,
        }
    }

    pub fn placement_facts(&self) -> String {
        crate::lane_breaker::placement_facts(
            self.fleet.as_deref(),
            &self
                .environments
                .iter()
                .map(|(_, scope)| scope.as_str())
                .collect::<Vec<_>>(),
        )
    }

    pub fn platform_heads_for(
        job_id: &str,
        commit_sha: &str,
        verdict_platforms: &[String],
    ) -> Vec<(String, String)> {
        let mut platforms: Vec<String> = verdict_platforms
            .iter()
            .map(|platform| platform.to_ascii_lowercase())
            .collect();
        platforms.sort();
        platforms.dedup();
        platforms
            .into_iter()
            .map(|os| {
                let scope = infra_platform_head_scope(job_id, commit_sha, &os);
                (os, scope)
            })
            .collect()
    }

    fn platform_head(&self, platform: Option<&str>) -> Option<String> {
        let platform = PlatformSpec::of(platform?);
        self.platform_heads
            .iter()
            .find(|(counted, _)| PlatformSpec::of(counted).covers(platform))
            .map(|(_, scope)| scope.clone())
    }

    pub fn all(&self) -> Vec<&str> {
        let mut scopes = vec![self.head.as_str()];
        if let Some(fleet) = self.fleet.as_deref() {
            scopes.push(fleet);
        }
        scopes.extend(self.environments.iter().map(|(_, scope)| scope.as_str()));
        scopes.extend(self.platform_heads.iter().map(|(_, scope)| scope.as_str()));
        scopes
    }

    pub fn verdict_scopes(&self, executor_id: Option<&str>, platform: Option<&str>) -> Vec<String> {
        let mut scopes = vec![self.head.clone()];
        if let Some(scope) = self.platform_head(platform) {
            scopes.push(scope);
        }
        if let Some(fleet) = self.fleet.clone() {
            scopes.push(fleet);
        }
        if let Some(scope) = executor_id.and_then(|id| {
            self.environments
                .iter()
                .find(|(executor, _)| executor == id)
                .map(|(_, scope)| scope.clone())
        }) {
            scopes.push(scope);
        }
        scopes
    }

    pub fn scope_for(
        &self,
        domain: InfraRepairDomain,
        executor_id: Option<&str>,
        platform: Option<&str>,
    ) -> String {
        match domain {
            InfraRepairDomain::Head | InfraRepairDomain::Lane => self.head.clone(),
            InfraRepairDomain::HeadOnPlatform => self
                .platform_head(platform)
                .unwrap_or_else(|| self.head.clone()),
            InfraRepairDomain::Fleet => self.fleet.clone().unwrap_or_else(|| self.head.clone()),
            InfraRepairDomain::Environment => executor_id
                .and_then(|id| {
                    self.environments
                        .iter()
                        .find(|(executor, _)| executor == id)
                        .map(|(_, scope)| scope.clone())
                })
                .unwrap_or_else(|| self.head.clone()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InfraStreakOp {
    OpenStreak,
    ChargeArm,
    Reset,
    Hold,
}

impl InfraStreakOp {
    pub(super) fn as_param(self) -> i64 {
        match self {
            InfraStreakOp::ChargeArm => 2,
            InfraStreakOp::OpenStreak => 1,
            InfraStreakOp::Reset => 0,
            InfraStreakOp::Hold => -1,
        }
    }
}

impl CheckResultCacheWrite {
    pub fn is_infrastructure_failure(&self) -> bool {
        !self.passed
            && self
                .failure_kind
                .as_deref()
                .and_then(crate::failure::CheckFailureKind::from_stored)
                .is_some_and(crate::failure::CheckFailureKind::is_infrastructure)
    }

    pub fn infra_streak_op(&self) -> InfraStreakOp {
        if self.cached == Some(true) {
            return InfraStreakOp::Hold;
        }
        if self
            .failure_kind
            .as_deref()
            .and_then(crate::failure::CheckFailureKind::from_stored)
            .is_some_and(crate::failure::CheckFailureKind::attempted_nothing)
        {
            return InfraStreakOp::Hold;
        }
        if self.is_infrastructure_failure() {
            if self.transient_within_grace {
                return InfraStreakOp::Hold;
            }
            if self
                .environment_fingerprint
                .starts_with(INFRA_FLEET_SCOPE_PREFIX)
            {
                return InfraStreakOp::ChargeArm;
            }
            InfraStreakOp::OpenStreak
        } else {
            InfraStreakOp::Reset
        }
    }
}

async fn read_infra_scope_rows(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    scopes: &[&str],
) -> Result<Vec<(String, CheckResultCacheEntry)>, cairn_core_base::storage::DbError> {
    if scopes.is_empty() {
        return Ok(Vec::new());
    }
    let sql = infra_rows_sql(scopes.len());
    let mut values: Vec<cairn_db::turso::Value> = vec![
        project_id.to_string().into(),
        check_name.to_string().into(),
        input_hash.to_string().into(),
    ];
    values.extend(scopes.iter().map(|scope| (*scope).to_string().into()));
    let mut rows = conn.query(&sql, values).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push((row.text(25)?, row_to_check_result(&row)?));
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SuppressedScope {
    pub scope: String,
    pub executor_id: Option<String>,
    pub platform: Option<String>,
    pub entry: CheckResultCacheEntry,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SuppressedCheck {
    pub domain: InfraRepairDomain,
    pub scopes: Vec<SuppressedScope>,
    pub fleet_blind: Vec<String>,
}

impl SuppressedCheck {
    pub fn evidence(&self) -> &CheckResultCacheEntry {
        &self
            .scopes
            .first()
            .expect("a suppression is always some scope's row")
            .entry
    }

    pub fn streak(&self) -> i64 {
        self.evidence().infra_failure_streak
    }

    pub fn lane_signature(&self) -> Option<&str> {
        (self.domain == InfraRepairDomain::Lane)
            .then(|| {
                self.scopes.first().and_then(|scope| {
                    scope
                        .scope
                        .strip_prefix(crate::lane_breaker::LANE_SCOPE_PREFIX)
                })
            })
            .flatten()
    }
}

async fn bounding_suppression(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    scopes: &InfraScopes,
    rows: &[(String, CheckResultCacheEntry)],
) -> Result<Option<SuppressedCheck>, cairn_core_base::storage::DbError> {
    if let Some(suppressed) = bounding_domain(scopes, rows) {
        return Ok(Some(suppressed));
    }
    if !scopes.lane_breaker {
        return Ok(None);
    }
    crate::lane_breaker::lane_trip_conn(
        conn,
        project_id,
        check_name,
        input_hash,
        Some(&scopes.placement_facts()),
    )
    .await
}

fn bounding_domain(
    scopes: &InfraScopes,
    rows: &[(String, CheckResultCacheEntry)],
) -> Option<SuppressedCheck> {
    let at_bound = |scope: &str| {
        rows.iter().find(|(candidate, entry)| {
            candidate == scope && entry.infra_failure_streak >= OBSERVED_INFRA_FAILURE_BOUND
        })
    };
    let single = |domain, scope: &str, entry: &CheckResultCacheEntry| SuppressedCheck {
        domain,
        scopes: vec![SuppressedScope {
            scope: scope.to_string(),
            executor_id: None,
            platform: None,
            entry: entry.clone(),
        }],
        fleet_blind: Vec::new(),
    };
    if let Some((scope, entry)) = at_bound(&scopes.head) {
        return Some(single(InfraRepairDomain::Head, scope, entry));
    }
    if let Some((scope, entry)) = scopes.fleet.as_deref().and_then(at_bound) {
        return Some(SuppressedCheck {
            fleet_blind: scopes.fleet_blind.clone(),
            ..single(InfraRepairDomain::Fleet, scope, entry)
        });
    }
    if !scopes.platform_heads.is_empty() {
        let per_platform: Vec<SuppressedScope> = scopes
            .platform_heads
            .iter()
            .filter_map(|(os, scope)| {
                at_bound(scope).map(|(_, entry)| SuppressedScope {
                    scope: scope.clone(),
                    executor_id: None,
                    platform: Some(os.clone()),
                    entry: entry.clone(),
                })
            })
            .collect();
        if per_platform.len() == scopes.platform_heads.len() {
            return Some(SuppressedCheck {
                domain: InfraRepairDomain::HeadOnPlatform,
                scopes: per_platform,
                fleet_blind: Vec::new(),
            });
        }
    }
    if scopes.environments.is_empty() {
        return None;
    }
    let per_machine: Vec<SuppressedScope> = scopes
        .environments
        .iter()
        .filter_map(|(executor_id, scope)| {
            at_bound(scope).map(|(_, entry)| SuppressedScope {
                scope: scope.clone(),
                executor_id: Some(executor_id.clone()),
                platform: None,
                entry: entry.clone(),
            })
        })
        .collect();
    (per_machine.len() == scopes.environments.len()).then_some(SuppressedCheck {
        domain: InfraRepairDomain::Environment,
        scopes: per_machine,
        fleet_blind: Vec::new(),
    })
}

fn avoided_environments(
    scopes: &InfraScopes,
    rows: &[(String, CheckResultCacheEntry)],
) -> Vec<String> {
    scopes
        .environments
        .iter()
        .filter(|(_, scope)| {
            rows.iter().any(|(candidate, entry)| {
                candidate == scope && entry.infra_failure_streak >= OBSERVED_INFRA_FAILURE_BOUND
            })
        })
        .map(|(executor_id, _)| executor_id.clone())
        .collect()
}

fn avoided_platforms(
    scopes: &InfraScopes,
    rows: &[(String, CheckResultCacheEntry)],
) -> Vec<String> {
    scopes
        .platform_heads
        .iter()
        .filter(|(_, scope)| {
            rows.iter().any(|(candidate, entry)| {
                candidate == scope && entry.infra_failure_streak >= OBSERVED_INFRA_FAILURE_BOUND
            })
        })
        .map(|(os, _)| os.clone())
        .collect()
}

pub fn get_suppressed_check_result(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    scopes: &InfraScopes,
) -> Result<Option<SuppressedCheck>, String> {
    let project_id = project_id.to_string();
    let check_name = check_name.to_string();
    let input_hash = input_hash.to_string();
    let scopes = scopes.clone();

    run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let project_id = project_id.clone();
            let check_name = check_name.clone();
            let input_hash = input_hash.clone();
            let scopes = scopes.clone();
            Box::pin(async move {
                let rows = read_infra_scope_rows(
                    conn,
                    &project_id,
                    &check_name,
                    &input_hash,
                    &scopes.all(),
                )
                .await?;
                bounding_suppression(conn, &project_id, &check_name, &input_hash, &scopes, &rows)
                    .await
            })
        })
        .await
        .map_err(|e| format!("Failed to read check suppression state: {e}"))
    })
}

pub fn claim_infra_escalation(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    scope: &str,
) -> Result<bool, String> {
    let project_id = project_id.to_string();
    let check_name = check_name.to_string();
    let input_hash = input_hash.to_string();
    let scope = scope.to_string();

    run_checkpoint_cache_db(async move {
        db.write(|conn| {
            let project_id = project_id.clone();
            let check_name = check_name.clone();
            let input_hash = input_hash.clone();
            let scope = scope.clone();
            Box::pin(async move {
                let sql = claim_escalation_sql();
                let changed = conn
                    .execute(
                        &sql,
                        params![
                            project_id.as_str(),
                            check_name.as_str(),
                            input_hash.as_str(),
                            OBSERVED_INFRA_FAILURE_BOUND,
                            chrono::Utc::now().timestamp(),
                            scope.as_str()
                        ],
                    )
                    .await?;
                Ok(changed > 0)
            })
        })
        .await
        .map_err(|e| format!("Failed to claim check infrastructure escalation: {e}"))
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckExecutionClaim {
    Clear {
        avoid: Vec<String>,
        avoid_platforms: Vec<String>,
    },
    Suppressed(Box<SuppressedCheck>),
}

pub fn claim_check_execution(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    scopes: &InfraScopes,
) -> Result<CheckExecutionClaim, String> {
    let project_id = project_id.to_string();
    let check_name = check_name.to_string();
    let input_hash = input_hash.to_string();
    let scopes = scopes.clone();

    run_checkpoint_cache_db(async move {
        db.write(|conn| {
            let project_id = project_id.clone();
            let check_name = check_name.clone();
            let input_hash = input_hash.clone();
            let scopes = scopes.clone();
            Box::pin(async move {
                let rows = read_infra_scope_rows(
                    conn,
                    &project_id,
                    &check_name,
                    &input_hash,
                    &scopes.all(),
                )
                .await?;
                if let Some(suppressed) = bounding_suppression(
                    conn,
                    &project_id,
                    &check_name,
                    &input_hash,
                    &scopes,
                    &rows,
                )
                .await?
                {
                    return Ok(CheckExecutionClaim::Suppressed(Box::new(suppressed)));
                }
                let avoid = avoided_environments(&scopes, &rows);
                let avoid_platforms = avoided_platforms(&scopes, &rows);
                let chargeable: Vec<String> = scopes
                    .all()
                    .into_iter()
                    .filter(|scope| Some(*scope) != scopes.fleet.as_deref())
                    .filter(|scope| {
                        !scopes.environments.iter().any(|(executor_id, candidate)| {
                            candidate == scope && avoid.contains(executor_id)
                        }) && !scopes.platform_heads.iter().any(|(os, candidate)| {
                            candidate == scope && avoid_platforms.contains(os)
                        })
                    })
                    .map(str::to_string)
                    .collect();
                if !chargeable.is_empty() {
                    let update_sql = charge_streak_sql(chargeable.len());
                    let mut values: Vec<cairn_db::turso::Value> = vec![
                        project_id.clone().into(),
                        check_name.clone().into(),
                        input_hash.clone().into(),
                        OBSERVED_INFRA_FAILURE_BOUND.into(),
                    ];
                    values.extend(chargeable.into_iter().map(Into::into));
                    conn.execute(&update_sql, values).await?;
                }
                Ok(CheckExecutionClaim::Clear {
                    avoid,
                    avoid_platforms,
                })
            })
        })
        .await
        .map_err(|e| format!("Failed to claim check execution: {e}"))
    })
}
