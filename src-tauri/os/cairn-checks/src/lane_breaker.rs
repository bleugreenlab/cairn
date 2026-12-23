use cairn_db::turso::params;
use sha2::{Digest, Sha256};

use crate::cache::{CheckResultCacheEntry, SuppressedCheck, SuppressedScope};
use cairn_core_base::storage::{DbResult, RowExt};

pub const LANE_IDENTICAL_FAILURE_BOUND: i64 = 3;

pub const LANE_SCOPE_PREFIX: &str = "lane:";

pub fn failure_signature(
    failure_kind: &str,
    cause: &str,
    exit_code: i32,
    evidence: &str,
) -> String {
    let exit_code = exit_code.to_string();
    let evidence = normalize_evidence(evidence);
    digest([failure_kind, cause, exit_code.as_str(), evidence.as_str()])
}

pub fn placement_facts(fleet: Option<&str>, environments: &[&str]) -> String {
    let mut environments = environments.to_vec();
    environments.sort_unstable();
    let mut parts = vec![fleet.unwrap_or("")];
    parts.extend(environments);
    digest(parts)
}

fn digest<'a>(parts: impl IntoIterator<Item = &'a str>) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part.as_bytes());
        hasher.update([0x1f]);
    }
    format!("{:x}", hasher.finalize())
}

pub fn normalize_evidence(line: &str) -> String {
    use std::sync::LazyLock;
    static MARKER_HOST: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"^(CAIRN_[A-Z_]+_EXIT: .*? (?:exited -?[0-9]+|on PATH) on )[^\s:;]+")
            .expect("valid regex")
    });
    let line = MARKER_HOST.replace(line.trim(), "${1}<host>");
    static PATH: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r#"(^|[\s'"`(=])(?:[A-Za-z]:[\\/]|/)[^\s'"`)]+"#).expect("valid regex")
    });
    static HEX: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"\b[0-9a-fA-F]{7,}\b").expect("valid regex"));
    static DIGITS: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"[0-9]+").expect("valid regex"));
    static SPACE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"\s+").expect("valid regex"));
    let line = PATH.replace_all(&line, "${1}<path>");
    let line = HEX.replace_all(&line, "<hex>");
    let line = DIGITS.replace_all(&line, "#");
    SPACE.replace_all(&line, " ").into_owned()
}

pub fn evidence_excerpt(output_tail: &str) -> String {
    const LIMIT: usize = 160;
    let mut lines = output_tail
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty());
    let mut first = None;
    while let Some(line) = lines.next() {
        if line == "Failing step:" {
            if let Some(step) = lines.next() {
                first = Some(step);
            }
            break;
        }
        first.get_or_insert(line);
    }
    let line = first.unwrap_or("");
    if line.chars().count() <= LIMIT {
        line.to_string()
    } else {
        format!("{}\u{2026}", line.chars().take(LIMIT).collect::<String>())
    }
}

pub fn short_signature(signature: &str) -> &str {
    &signature[..signature.len().min(12)]
}

pub async fn lane_trip_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    placement_facts: Option<&str>,
) -> DbResult<Option<SuppressedCheck>> {
    let schema = crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    let runner_build = cairn_checkenv::implementation_identity();
    let mut verdicts = conn
        .query(
            "SELECT ran_at FROM check_result_observations
              INDEXED BY idx_check_result_observations_reusable_lookup
              WHERE project_id=?1 AND check_name=?2 AND input_hash=?3
                AND result_schema_version=?4
                AND complete=1 AND failure_kind IS NULL
              ORDER BY ran_at DESC LIMIT 1",
            params![project_id, check_name, input_hash, schema],
        )
        .await?;
    let since = match verdicts.next().await? {
        Some(row) => row.i64(0)?,
        None => i64::MIN,
    };
    drop(verdicts);
    let mut groups = conn
        .query(
            "SELECT failure_signature, COUNT(*), MAX(ran_at)
               FROM check_result_observations
              INDEXED BY idx_check_result_observations_reusable_lookup
              WHERE project_id=?1 AND check_name=?2 AND input_hash=?3
                AND result_schema_version=?4 AND ran_at > ?5
                AND cadence='review' AND failure_kind='infrastructure'
                AND runner_build_id=?6 AND placement_facts IS NOT NULL
                AND (?7 IS NULL OR placement_facts=?7)
                AND failure_signature IS NOT NULL
              GROUP BY verdict_environment_hash, failure_signature, placement_facts
             HAVING COUNT(*) >= ?8
              ORDER BY MAX(ran_at) DESC
              LIMIT 1",
            params![
                project_id,
                check_name,
                input_hash,
                schema,
                since,
                runner_build,
                placement_facts,
                LANE_IDENTICAL_FAILURE_BOUND
            ],
        )
        .await?;
    let Some(group) = groups.next().await? else {
        return Ok(None);
    };
    let (signature, count, newest) = (group.text(0)?, group.i64(1)?, group.i64(2)?);
    drop(groups);
    let mut rows = conn
        .query(
            "SELECT project_id, tree_hash, input_hash, check_name, exit_code, output_tail,
                    duration_ms, ran_at, job_id, failure_kind, executor_id, executor_device_id,
                    executor_connection_generation, executor_slot_id, executor_lease_epoch,
                    executor_started_at_unix_ms, executor_finished_at_unix_ms,
                    toolchain_fingerprint, defined_by_commit_sha, config_source, config_project_id, config_store_sha
               FROM check_result_observations
              INDEXED BY idx_check_result_observations_reusable_lookup
              WHERE project_id=?1 AND check_name=?2 AND input_hash=?3
                AND result_schema_version=?4 AND ran_at=?5 AND failure_signature=?6
              LIMIT 1",
            params![
                project_id,
                check_name,
                input_hash,
                schema,
                newest,
                signature.as_str()
            ],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let entry = CheckResultCacheEntry {
        source_observation_id: None,
        source_observation_evicted: false,
        project_id: row.text(0)?,
        tree_hash: row.text(1)?,
        input_hash: row.text(2)?,
        check_name: row.text(3)?,
        exit_code: row.i64(4)? as i32,
        passed: false,
        output_tail: row.text(5)?,
        duration_ms: row.i64(6)?,
        ran_at: row.i64(7)?,
        target_results_json: None,
        job_id: row.opt_text(8)?,
        cached: None,
        failure_kind: row.opt_text(9)?,
        infra_failure_streak: count,
        executor_id: row.opt_text(10)?,
        executor_device_id: row.opt_text(11)?,
        executor_connection_generation: row.opt_i64(12)?,
        executor_cell_id: row.opt_text(13)?,
        executor_lease_epoch: row.opt_i64(14)?,
        executor_started_at_unix_ms: row.opt_i64(15)?,
        executor_finished_at_unix_ms: row.opt_i64(16)?,
        toolchain_fingerprint: row.opt_text(17)?,
        defined_by_commit_sha: row.opt_text(18)?,
        governing_revision: cairn_config::project_source::ConfigRevision::from_storage(
            row.opt_text(19)?.as_deref(),
            row.opt_text(18)?.as_deref(),
            row.opt_text(20)?.as_deref(),
            row.opt_text(21)?.as_deref(),
        )
        .map_err(cairn_core_base::storage::DbError::internal)?,
    };
    Ok(Some(SuppressedCheck {
        domain: crate::cache::InfraRepairDomain::Lane,
        scopes: vec![SuppressedScope {
            scope: format!("{LANE_SCOPE_PREFIX}{signature}"),
            executor_id: None,
            platform: None,
            entry,
        }],
        fleet_blind: Vec::new(),
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReviewFailureFacts {
    pub placement_facts: Option<String>,
    pub answered_since: bool,
    pub substrate_shape: Option<crate::failure::SubstrateFailureShape>,
}

pub async fn newest_review_failure_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    failure_kind: &str,
) -> DbResult<Option<ReviewFailureFacts>> {
    let schema = crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    let mut failures = conn
        .query(
            "SELECT ran_at, runner_build_id, verdict_environment_hash, placement_facts,
                    substrate_shape
               FROM check_result_observations
              INDEXED BY idx_check_result_observations_reusable_lookup
              WHERE project_id=?1 AND check_name=?2 AND input_hash=?3
                AND result_schema_version=?4 AND failure_kind=?5 AND cadence='review'
              ORDER BY ran_at DESC LIMIT 1",
            params![project_id, check_name, input_hash, schema, failure_kind],
        )
        .await?;
    let Some(row) = failures.next().await? else {
        return Ok(None);
    };
    let (ran_at, runner_build, environment, placement_facts, substrate_shape) = (
        row.i64(0)?,
        row.opt_text(1)?,
        row.opt_text(2)?,
        row.opt_text(3)?,
        row.opt_text(4)?,
    );
    let substrate_shape = substrate_shape
        .as_deref()
        .and_then(crate::failure::SubstrateFailureShape::from_stored);
    drop(failures);
    let mut verdicts = conn
        .query(
            "SELECT 1 FROM check_result_observations
              INDEXED BY idx_check_result_observations_reusable_lookup
              WHERE project_id=?1 AND check_name=?2 AND input_hash=?3
                AND result_schema_version=?4 AND ran_at > ?5
                AND complete=1 AND failure_kind IS NULL
                AND runner_build_id IS ?6
                AND (?7 IS NULL OR verdict_environment_hash = ?7)
              LIMIT 1",
            params![
                project_id,
                check_name,
                input_hash,
                schema,
                ran_at,
                runner_build.as_deref(),
                environment.as_deref()
            ],
        )
        .await?;
    let answered_since = verdicts.next().await?.is_some();
    Ok(Some(ReviewFailureFacts {
        placement_facts,
        answered_since,
        substrate_shape,
    }))
}

pub async fn held_lane_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    restamped: bool,
) -> DbResult<Option<SuppressedCheck>> {
    if restamped {
        return lane_trip_conn(conn, project_id, check_name, input_hash, None).await;
    }
    let Some(failure) =
        newest_review_failure_conn(conn, project_id, check_name, input_hash, "infrastructure")
            .await?
    else {
        return Ok(None);
    };
    let Some(facts) = failure.placement_facts.filter(|_| !failure.answered_since) else {
        return Ok(None);
    };
    lane_trip_conn(conn, project_id, check_name, input_hash, Some(&facts)).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldLane {
    pub project: String,
    pub check_name: String,
    pub job_id: Option<String>,
    pub sentence: String,
}

pub async fn held_review_lanes(
    dbs: &cairn_core_base::db::DbState,
) -> Result<Vec<HeldLane>, String> {
    let mut held = Vec::new();
    for db in dbs.all_dbs().await {
        let lanes = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            concat!(
                                "SELECT c.project_id, COALESCE(p.key, c.project_id),
                                    c.check_name, c.input_hash, c.job_id,
                                    COALESCE(c.cached, 0)
                               FROM issues i
                              CROSS JOIN jobs j ON j.issue_id = i.id
                              CROSS JOIN check_result_cache c ON c.job_id = j.id
                               LEFT JOIN projects p ON p.id = c.project_id
                              WHERE i.status NOT IN (",
                                cairn_db::resolved_issue_statuses_sql!(),
                                ")
                                AND c.failure_kind = 'infrastructure'
                              ORDER BY c.ran_at DESC"
                            ),
                            (),
                        )
                        .await?;
                    let mut candidates = Vec::new();
                    while let Some(row) = rows.next().await? {
                        candidates.push((
                            row.text(0)?,
                            row.text(1)?,
                            row.text(2)?,
                            row.text(3)?,
                            row.opt_text(4)?,
                            row.i64(5)? != 0,
                        ));
                    }
                    drop(rows);
                    let mut held = Vec::new();
                    let mut seen = std::collections::HashSet::new();
                    for (project_id, project, check_name, input_hash, job_id, restamped) in
                        candidates
                    {
                        if !seen.insert((
                            project_id.clone(),
                            check_name.clone(),
                            input_hash.clone(),
                        )) {
                            continue;
                        }
                        if let Some(suppressed) =
                            held_lane_conn(conn, &project_id, &check_name, &input_hash, restamped)
                                .await?
                        {
                            held.push(HeldLane {
                                project,
                                check_name,
                                job_id,
                                sentence: lane_breaker_sentence(&suppressed),
                            });
                        }
                    }
                    Ok::<_, cairn_core_base::storage::DbError>(held)
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        held.extend(lanes);
    }
    held.sort_by(|a, b| (&a.project, &a.check_name).cmp(&(&b.project, &b.check_name)));
    Ok(held)
}

pub fn lane_breaker_sentence(suppressed: &SuppressedCheck) -> String {
    let signature = suppressed.lane_signature().unwrap_or_default();
    format!(
        "tripped after {} identical infrastructure failures (sig {}: \"{}\"); waits for a new input, a change in the machines that can run it, or a genuine verdict for this input",
        suppressed.streak(),
        short_signature(signature),
        evidence_excerpt(&suppressed.evidence().output_tail),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evidence_normalizes_the_noise_that_differs_per_run() {
        let one = normalize_evidence(
            "error: spawn /Users/a/.cairn/build-slots/7/target/debug/x failed after 1203ms (pid 4411, cell 9f3c2ab1d)",
        );
        let two = normalize_evidence(
            "error: spawn /home/b/.cairn/build-slots/12/target/debug/x failed after 87ms (pid 19, cell 0b77e1fa3)",
        );
        assert_eq!(one, two);
    }

    #[test]
    fn a_producer_marker_signs_the_same_on_every_machine() {
        for (one, two) in [
            (
                "CAIRN_INFRASTRUCTURE_EXIT: cargo nextest exited 101 on bgsrv-ub2 without a compiler diagnostic or test failure",
                "CAIRN_INFRASTRUCTURE_EXIT: cargo nextest exited 101 on Mitchs-MacBook-Pro.local without a compiler diagnostic or test failure",
            ),
            (
                "CAIRN_UNCLASSIFIED_EXIT: clippy exited 101 on bgsrv-ub2",
                "CAIRN_UNCLASSIFIED_EXIT: clippy exited 101 on bginf-studio",
            ),
            (
                "CAIRN_INFRASTRUCTURE_EXIT: clippy exited 101 on bgsrv-ub2: a compiler error without a source span names an I/O failure, not the code",
                "CAIRN_INFRASTRUCTURE_EXIT: clippy exited 101 on fedora: a compiler error without a source span names an I/O failure, not the code",
            ),
            (
                "CAIRN_INFRASTRUCTURE_EXIT: cargo-nextest is not on PATH on bgsrv-ub2; install it for this account: cargo install cargo-nextest --locked",
                "CAIRN_INFRASTRUCTURE_EXIT: cargo-nextest is not on PATH on bginf-sp2; install it for this account: cargo install cargo-nextest --locked",
            ),
        ] {
            assert_eq!(normalize_evidence(one), normalize_evidence(two), "{one}");
            assert!(normalize_evidence(one).contains(" on <host>"), "{one}");
        }
        assert_ne!(
            normalize_evidence("CAIRN_UNCLASSIFIED_EXIT: clippy exited 101 on a"),
            normalize_evidence("CAIRN_UNCLASSIFIED_EXIT: cargo nextest exited 101 on a"),
        );
    }

    #[test]
    fn a_signature_is_stable_across_noise_and_moves_with_the_failure() {
        let arb = |selector: &str| {
            failure_signature(
                "infrastructure",
                "substrate:Dispatch",
                -1,
                &format!(
                    "conflicting review check executor selector name: \"bbs\" vs \"{selector}\""
                ),
            )
        };
        assert_ne!(arb("local"), arb("remote"));
        assert_ne!(
            failure_signature("infrastructure", "a", 75, "x"),
            failure_signature("infrastructure", "a", 74, "x"),
            "the exit code is part of how it failed"
        );
    }

    #[test]
    fn placement_facts_ignore_order_and_move_with_any_machine() {
        let base = placement_facts(Some("infra:fleet:f1"), &["infra:env:a", "infra:env:b"]);
        assert_eq!(
            base,
            placement_facts(Some("infra:fleet:f1"), &["infra:env:b", "infra:env:a"])
        );
        assert_ne!(
            base,
            placement_facts(Some("infra:fleet:f1"), &["infra:env:a", "infra:env:c"])
        );
        assert_ne!(
            base,
            placement_facts(Some("infra:fleet:f2"), &["infra:env:a", "infra:env:b"])
        );
    }
}
