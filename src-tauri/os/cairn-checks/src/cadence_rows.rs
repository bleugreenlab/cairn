use std::collections::{BTreeMap, HashMap, HashSet};

use cairn_common::wire_vocabulary::PlatformSpec;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::check_lane_adoptions::RETIRED_CANDIDATE_CADENCE;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_domain::CheckCommand;

use crate::corroboration::{plain_passes_among, ExecutorNames, PER_TEST_WHOLE_SUITE};
use crate::failure::CheckFailureKind;
use crate::main_ancestry::MainChain;
use crate::main_bouts::LaneKey;
use crate::main_report::{
    AuditFinding, CadenceRow, CadenceVerdict, Failure, LaneVerdict, RowAudit, Span, TestOutcome,
};

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct CadenceLane {
    #[doc(hidden)]
    pub check: String,
    pub compile_evidence: bool,
    #[doc(hidden)]
    pub platform: String,
    // WHY: a lane is keyed by its OS because incidents and streaks are, so the architectures its
    // verdict counts from travel beside the key and restrict every row the lane reads.
    #[doc(hidden)]
    pub counts: Vec<String>,
    #[doc(hidden)]
    pub notify: String,
    #[doc(hidden)]
    pub verdict: LaneVerdict,
}

impl CadenceLane {
    #[doc(hidden)]
    pub fn key(&self) -> LaneKey {
        (self.check.clone(), self.platform.clone())
    }
}

pub fn lane_counts(check: &CheckCommand, os: &str) -> Vec<String> {
    crate::check_identity::verdict_platforms(check)
        .into_iter()
        .filter(|counted| {
            let counted = PlatformSpec::of(counted);
            counted.os == os && counted.arch.is_some()
        })
        .collect()
}

#[doc(hidden)]
pub fn cadence_lanes(checks: &HashMap<String, CheckCommand>) -> Vec<CadenceLane> {
    let mut lanes: Vec<CadenceLane> = checks
        .iter()
        .filter_map(|(name, check)| {
            check.main_cadence.as_ref().map(|cadence| {
                (
                    name,
                    LaneVerdict::of(check),
                    check.compile_evidence_enabled(),
                    cadence,
                    check,
                )
            })
        })
        .flat_map(|(name, verdict, compile_evidence, cadence, check)| {
            cadence.platforms.iter().map(move |platform| {
                let platform = platform.trim().to_ascii_lowercase();
                CadenceLane {
                    counts: lane_counts(check, &platform),
                    check: name.clone(),
                    compile_evidence,
                    platform,
                    notify: cadence.notify.clone(),
                    verdict,
                }
            })
        })
        .collect();
    lanes.sort_by(|a, b| (&a.check, &a.platform).cmp(&(&b.check, &b.platform)));
    lanes.dedup_by(|a, b| a.check == b.check && a.platform == b.platform);
    lanes
}

pub async fn observation_revision(
    db: &LocalDb,
    id: &str,
) -> Result<Option<ConfigRevision>, String> {
    let (project, source, commit, owner, store) = db.query_one(
        "SELECT project_id, config_source, defined_by_commit_sha, config_project_id, config_store_sha FROM check_result_observations WHERE id=?1",
        (id.to_string(),),
        |r| Ok((r.text(0)?, r.opt_text(1)?, r.opt_text(2)?, r.opt_text(3)?, r.opt_text(4)?)),
    ).await.map_err(|error| error.to_string())?;
    let revision = ConfigRevision::from_storage(
        source.as_deref(),
        commit.as_deref(),
        owner.as_deref(),
        store.as_deref(),
    )?;
    if let Some(revision) = &revision {
        revision.validate_for_project(&project)?;
    }
    Ok(revision)
}

#[doc(hidden)]
pub async fn load_row(
    db: &LocalDb,
    project_key: &str,
    observation_id: &str,
    names: ExecutorNames<'_>,
) -> Result<CadenceRow, String> {
    let head = db
        .query_opt(
            "SELECT id, CAST(number AS TEXT), commit_sha, COALESCE(verdict_platform, ''),
                    executor_id, ran_at, verdict, exit_code, complete, output_tail, cadence,
                    selection,
                    CASE WHEN phase_origin = 'executor' THEN executor_started_at_unix_ms END,
                    plan_audit_state, plan_audit_note, failure_kind, input_hash
               FROM check_result_observations WHERE id = ?1",
            (observation_id.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.opt_text(4)?,
                    row.i64(5)?,
                    row.text(6)?,
                    row.i64(7)?,
                    row.i64(8)?,
                    row.text(9)?,
                    row.text(10)?,
                    row.opt_text(11)?,
                    row.opt_i64(12)?,
                    row.opt_text(13)?,
                    row.opt_text(14)?,
                    row.opt_text(15)?,
                    row.text(16)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("observation {observation_id} does not exist"))?;
    let (
        id,
        handle,
        commit,
        platform,
        executor_id,
        ran_at,
        verdict,
        exit_code,
        complete,
        tail,
        cadence,
        selection,
        lane_started_at_ms,
        plan_audit_state,
        plan_audit_note,
        failure_kind,
        input_hash,
    ) = head;
    let plan_audit = match plan_audit_state {
        None => None,
        Some(state) => Some(RowAudit {
            evaluated: state == "evaluated",
            note: plan_audit_note,
            findings: db
                .query_all(
                    "SELECT finding_id, status, issue, excerpt
                       FROM check_audit_findings WHERE observation_id = ?1",
                    (id.clone(),),
                    |row| {
                        Ok((
                            row.text(0)?,
                            AuditFinding {
                                status: row.text(1)?,
                                issue: row.opt_text(2)?,
                                excerpt: row.opt_text(3)?,
                            },
                        ))
                    },
                )
                .await
                .map_err(|error| error.to_string())?
                .into_iter()
                .collect(),
        }),
    };
    let mut tests: BTreeMap<String, TestOutcome> = db
        .query_all(
            "SELECT test_id, status, failure_excerpt, started_offset_ms, duration_ms
               FROM check_test_results WHERE observation_id = ?1",
            (id.clone(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    Span::recorded(row.opt_i64(3)?, row.opt_i64(4)?),
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .map(|(test, status, excerpt, span)| {
            let outcome = match status.as_str() {
                "passed" => TestOutcome::Passed,
                "skipped" => TestOutcome::Skipped,
                _ => TestOutcome::Failed(
                    Failure::from_excerpt(excerpt.as_deref().unwrap_or("")).ran(span),
                ),
            };
            (test, outcome)
        })
        .collect();
    let passes = {
        let id = id.clone();
        db.read(move |conn| {
            Box::pin(
                async move { cairn_db::storage::check_passes::plain_passes_of(conn, &id).await },
            )
        })
        .await
        .map_err(|error| error.to_string())?
    };
    tests.extend(
        passes
            .into_iter()
            .map(|pass| (pass.test_id, TestOutcome::Passed)),
    );
    Ok(CadenceRow {
        reference: format!("cairn://p/{project_key}/check-observations/{handle}"),
        governing_revision: observation_revision(db, &id).await?,
        input_hash,
        id,
        commit,
        cadence,
        platform,
        executor: executor_id.as_deref().map(names),
        executor_id,
        ran_at_ms: ran_at,
        verdict_passed: verdict == "passed",
        exit_code,
        complete: complete != 0,
        selection,
        tests,
        output_tail: tail,
        failure_kind: failure_kind
            .as_deref()
            .and_then(CheckFailureKind::from_stored),
        lane_started_at_ms,
        plan_audit,
    })
}

#[derive(Clone, Copy, Default)]
#[doc(hidden)]
pub struct RowFilter<'a> {
    #[doc(hidden)]
    pub input_hash: Option<&'a str>,
    #[doc(hidden)]
    pub workspace_project: Option<&'a str>,
    #[doc(hidden)]
    pub workspace_target: Option<(&'a str, &'a str)>,
    #[doc(hidden)]
    pub workspace_completion: bool,
    #[doc(hidden)]
    pub executor_id: Option<&'a str>,
    #[doc(hidden)]
    pub excluding: Option<&'a str>,
    #[doc(hidden)]
    pub commit: Option<&'a str>,
    #[doc(hidden)]
    pub other_than_executor: Option<&'a str>,
    #[doc(hidden)]
    pub main_chain: Option<&'a MainChain>,
    #[doc(hidden)]
    pub adopted_observations: Option<&'a [String]>,
    #[doc(hidden)]
    pub chain_only: bool,
    #[doc(hidden)]
    pub main_armed_only: bool,
}

#[doc(hidden)]
pub const CANDIDATE_SCAN: i64 = 64;

#[doc(hidden)]
pub const CANDIDATE_READ_CONCURRENCY: usize = 4;

#[doc(hidden)]
pub static CANDIDATE_READS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(CANDIDATE_READ_CONCURRENCY);

#[doc(hidden)]
pub const BASE_CANDIDATE_SCAN: i64 = 256;

pub const EXIT_WHOLE_SUITE: &str =
    "COALESCE(selection, '') NOT IN ('empty', 'partial', 'filtered') AND COALESCE(deferred_count, 0) = 0";

#[doc(hidden)]
pub async fn latest_complete_row(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    lane: &CadenceLane,
    filter: RowFilter<'_>,
    names: ExecutorNames<'_>,
) -> Result<Option<CadenceRow>, String> {
    match candidate_row(db, project_id, project_key, lane, filter, names).await? {
        Candidate::Found(row) => Ok(Some(*row)),
        Candidate::Exhausted => Ok(None),
        Candidate::Saturated { scan } => Err(format!(
            "a read of the {scan} newest candidates held no complete whole-suite row, and older rows were not read"
        )),
    }
}

enum Candidate {
    Found(Box<CadenceRow>),
    Exhausted,
    Saturated { scan: i64 },
}

async fn candidate_row(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    lane: &CadenceLane,
    filter: RowFilter<'_>,
    names: ExecutorNames<'_>,
) -> Result<Candidate, String> {
    use cairn_db::sql::placeholders;
    use cairn_db::turso::Value as SqlValue;

    let _gate = CANDIDATE_READS
        .acquire()
        .await
        .expect("the candidate read gate is never closed");
    let adopted = filter.adopted_observations.unwrap_or_default();
    let query = CandidateRead::new(project_id, lane, &filter);
    let scan = query.scan;
    let read = |sql: String, bound: Vec<SqlValue>| async move {
        db.query_all(sql, bound, |row| {
            Ok(Found {
                id: row.text(0)?,
                commit: row.text(1)?,
                cadence: row.text(2)?,
                ran_at: row.i64(3)?,
            })
        })
        .await
        .map_err(|error| error.to_string())
    };
    let mut found = Vec::new();
    let mut saturated = false;
    if !filter.chain_only {
        let rows = read(query.main_sql(), query.params.clone()).await?;
        saturated |= rows.len() as i64 >= scan;
        found.extend(rows);
    }
    if let Some(chain) = filter.main_chain {
        // WHY: Turso walks the whole lane for `commit_sha IN (...)` instead of
        // seeking each commit, so each chain commit is its own equality seek.
        let sql = query.on_commit_sql();
        let reads: Vec<Vec<SqlValue>> = chain
            .commits()
            .map(|commit| {
                let mut bound = query.params.clone();
                bound.push(SqlValue::Text(commit.to_string()));
                bound
            })
            .collect();
        let (rows, full) = db
            .read(move |conn| {
                Box::pin(async move {
                    let (mut found, mut full) = (Vec::new(), false);
                    for bound in reads {
                        let mut rows = conn.query(&sql, bound).await?;
                        let mut read = 0;
                        while let Some(row) = rows.next().await? {
                            found.push(Found {
                                id: row.text(0)?,
                                commit: row.text(1)?,
                                cadence: row.text(2)?,
                                ran_at: row.i64(3)?,
                            });
                            read += 1;
                        }
                        full |= read >= scan;
                    }
                    Ok((found, full))
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        saturated |= full;
        found.extend(rows);
    }
    if filter.workspace_project.is_some() && !adopted.is_empty() && !filter.chain_only {
        let mut bound = query.params.clone();
        bound.extend(adopted.iter().cloned().map(SqlValue::Text));
        let sql = query.sql(&format!("id IN ({})", placeholders(adopted.len())));
        found.extend(read(sql, bound).await?);
    }
    let mut seen = HashSet::new();
    type Ranked = (String, (usize, std::cmp::Reverse<i64>));
    let mut candidates: Vec<Ranked> = found
        .into_iter()
        .filter(|row| seen.insert((row.id.clone(), row.commit.clone())))
        .filter_map(|row| {
            let depth = filter.main_chain.and_then(|chain| chain.depth(&row.commit));
            let accepted_workspace =
                filter.workspace_project.is_some() && adopted.contains(&row.id);
            if depth.is_none()
                && (filter.chain_only || (row.cadence != "main" && !accepted_workspace))
            {
                return None;
            }
            Some((
                row.id,
                (depth.unwrap_or(usize::MAX), std::cmp::Reverse(row.ran_at)),
            ))
        })
        .collect();
    candidates.sort_by_key(|(_, order)| *order);
    for (id, _) in candidates {
        let row = load_row(db, project_key, &id, names)
            .await
            .map_err(|error| format!("candidate {id} could not be read: {error}"))?;
        if let CadenceVerdict::Complete(row) = lane.verdict.classify(row) {
            return Ok(Candidate::Found(Box::new(row)));
        }
    }
    Ok(match saturated {
        true => Candidate::Saturated { scan },
        false => Candidate::Exhausted,
    })
}

struct Found {
    id: String,
    commit: String,
    cadence: String,
    ran_at: i64,
}

#[doc(hidden)]
pub struct CandidateRead {
    narrowing: String,
    #[doc(hidden)]
    pub params: Vec<cairn_db::turso::Value>,
    scan: i64,
}

impl CandidateRead {
    #[doc(hidden)]
    pub fn new(project_id: &str, lane: &CadenceLane, filter: &RowFilter<'_>) -> Self {
        use cairn_db::sql::placeholders;
        use cairn_db::turso::Value as SqlValue;

        let adopted = filter.adopted_observations.unwrap_or_default();
        let whole_suite = match lane.verdict {
            LaneVerdict::PerTest => PER_TEST_WHOLE_SUITE.to_string(),
            LaneVerdict::Exit => {
                let authority = if adopted.is_empty() {
                    "cadence IN ('main', 'manual')".to_string()
                } else {
                    format!(
                        "(cadence IN ('main', 'manual') OR id IN ({}))",
                        placeholders(adopted.len())
                    )
                };
                format!("{EXIT_WHOLE_SUITE} AND {authority}")
            }
        };
        // WHY: `complete = 1 AND failure_kind IS NULL` is the candidate indexes'
        // partial predicate; Turso uses them only when it is spelled identically.
        let mut narrowing = format!(
            "project_id = ? AND check_name = ? AND verdict_platform = ?
           AND complete = 1 AND failure_kind IS NULL AND {whole_suite}{}",
            cairn_db::sql::verdict_arch_clause("", &lane.platform, &lane.counts)
        );
        let mut params = vec![
            SqlValue::Text(project_id.to_string()),
            SqlValue::Text(lane.check.clone()),
            SqlValue::Text(lane.platform.clone()),
        ];
        if lane.verdict == LaneVerdict::Exit {
            params.extend(adopted.iter().cloned().map(SqlValue::Text));
        }
        narrowing.push_str(&format!(" AND cadence != '{RETIRED_CANDIDATE_CADENCE}'"));
        if filter.main_armed_only {
            narrowing.push_str(" AND cadence = 'main'");
        }
        for (clause, value) in [
            (" AND id != ?", filter.excluding),
            (" AND input_hash = ?", filter.input_hash),
            (" AND executor_id = ?", filter.executor_id),
            (" AND commit_sha = ?", filter.commit),
            (
                " AND executor_id IS NOT NULL AND executor_id != ?",
                filter.other_than_executor,
            ),
        ] {
            if let Some(value) = value {
                narrowing.push_str(clause);
                params.push(SqlValue::Text(value.to_string()));
            }
        }
        if let Some(project) = filter.workspace_project {
            narrowing.push_str(" AND config_source='workspace' AND config_project_id=? AND config_store_sha IS NOT NULL AND config_store_sha!='' AND defined_by_commit_sha IS NULL AND result_schema_version=?");
            params.push(SqlValue::Text(project.to_string()));
            params.push(SqlValue::Integer(
                crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
            ));
        }
        if filter.workspace_project.is_some() {
            if let Some((code, sha)) = filter
                .workspace_target
                .filter(|_| filter.workspace_completion)
            {
                narrowing.push_str(" AND (reusable=1 OR (commit_sha=? AND config_store_sha=?))");
                params.extend(
                    [code, sha]
                        .into_iter()
                        .map(|value| SqlValue::Text(value.to_string())),
                );
            } else {
                narrowing.push_str(" AND reusable=1");
            }
        }
        if let Some((code, sha)) = filter.workspace_target {
            narrowing.push_str(
            " AND ((commit_sha=? AND config_store_sha=?) OR EXISTS (
            SELECT 1 FROM check_result_workspace_aliases a
            WHERE check_result_observations.reusable=1 AND a.project_id=check_result_observations.project_id
              AND a.source_observation_id=check_result_observations.id
              AND a.check_name=check_result_observations.check_name
              AND a.commit_sha=? AND a.config_store_sha=?
              AND a.input_hash=check_result_observations.input_hash
              AND a.environment_fingerprint=check_result_observations.environment_fingerprint
              AND a.result_schema_version=check_result_observations.result_schema_version))",
        );
            params.extend(
                [code, sha, code, sha]
                    .into_iter()
                    .map(|value| SqlValue::Text(value.to_string())),
            );
        }
        let scan = if filter.chain_only {
            BASE_CANDIDATE_SCAN
        } else {
            CANDIDATE_SCAN
        };
        Self {
            narrowing,
            params,
            scan,
        }
    }

    fn sql(&self, predicate: &str) -> String {
        self.select("check_result_observations", predicate)
    }

    // WHY: without statistics, Turso prefers the main recovery index, which
    // includes incomplete and infrastructure-failure observations.
    #[doc(hidden)]
    pub fn main_sql(&self) -> String {
        self.select(
            "check_result_observations INDEXED BY idx_check_observations_main_candidates",
            "cadence = 'main'",
        )
    }

    // WHY: planning without statistics, Turso prefers the cadence index's lane
    // prefix and sorts the lane, so the commit index is named; under
    // `INDEXED BY` an `IN` list would scan the index, so the predicate is an equality.
    #[doc(hidden)]
    pub fn on_commit_sql(&self) -> String {
        self.select(
            "check_result_observations INDEXED BY idx_check_observations_commit_candidates",
            "commit_sha = ?",
        )
    }

    fn select(&self, from: &str, predicate: &str) -> String {
        let Self {
            narrowing, scan, ..
        } = self;
        format!(
            "SELECT id, commit_sha, cadence, ran_at FROM {from}
              WHERE {narrowing} AND {predicate}
              ORDER BY ran_at DESC LIMIT {scan}"
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub enum BaseMatch {
    Commit,
    Tree,
}

#[doc(hidden)]
pub const TREE_CANDIDATE_SCAN: i64 = 16;

#[derive(Debug)]
pub enum BaseRowRead {
    Found(Box<CadenceRow>, BaseMatch),
    Absent,
    Inconclusive { platforms: Vec<String> },
}

#[allow(clippy::too_many_arguments)]
pub async fn row_at_base(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    check: &str,
    platforms: &[String],
    base: &str,
    base_tree: Option<&str>,
    own_job: &str,
    names: ExecutorNames<'_>,
) -> Result<BaseRowRead, String> {
    let lane = |platform: &str| CadenceLane {
        counts: vec![platform.to_string()],
        compile_evidence: false,
        check: check.to_string(),
        platform: PlatformSpec::of(platform).os.to_string(),
        notify: String::new(),
        verdict: LaneVerdict::PerTest,
    };
    let chain = MainChain::from_log(base);
    let mut truncated: Vec<String> = Vec::new();
    for platform in platforms {
        let at_commit = candidate_row(
            db,
            project_id,
            project_key,
            &lane(platform),
            RowFilter {
                commit: Some(base),
                main_chain: Some(&chain),
                chain_only: true,
                ..RowFilter::default()
            },
            names,
        )
        .await?;
        match at_commit {
            Candidate::Found(row) => return Ok(BaseRowRead::Found(row, BaseMatch::Commit)),
            Candidate::Saturated { .. } => truncated.push(platform.clone()),
            Candidate::Exhausted => {}
        }
    }
    for platform in base_tree.map_or(&[][..], |_| platforms) {
        let tree = base_tree.unwrap_or_default();
        // WHY: Turso does not seek an `IN` list on a non-leading column, and uses
        // the partial index only when its predicate is spelled identically.
        let candidates = db
            .query_all(
                format!(
                    "SELECT id FROM check_result_observations
                       INDEXED BY idx_check_observations_tree_candidates
                      WHERE project_id = ?1 AND check_name = ?2 AND verdict_platform = ?3
                        AND tree_hash = ?4 AND complete = 1 AND failure_kind IS NULL
                        AND {PER_TEST_WHOLE_SUITE} AND COALESCE(job_id, '') != ?5
                        AND cadence != '{RETIRED_CANDIDATE_CADENCE}'{}
                      ORDER BY ran_at DESC LIMIT {TREE_CANDIDATE_SCAN}",
                    cairn_db::sql::verdict_arch_clause(
                        "",
                        PlatformSpec::of(platform).os,
                        std::slice::from_ref(platform),
                    )
                ),
                (
                    project_id.to_string(),
                    check.to_string(),
                    PlatformSpec::of(platform).os.to_string(),
                    tree.to_string(),
                    own_job.to_string(),
                ),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())?;
        let full = candidates.len() as i64 >= TREE_CANDIDATE_SCAN;
        for id in candidates {
            let row = load_row(db, project_key, &id, names)
                .await
                .map_err(|error| format!("candidate {id} could not be read: {error}"))?;
            if let CadenceVerdict::Complete(row) = LaneVerdict::PerTest.classify(row) {
                return Ok(BaseRowRead::Found(Box::new(row), BaseMatch::Tree));
            }
        }
        if full && !truncated.contains(platform) {
            truncated.push(platform.clone());
        }
    }
    Ok(match truncated.is_empty() {
        true => BaseRowRead::Absent,
        false => BaseRowRead::Inconclusive {
            platforms: truncated,
        },
    })
}

pub const MAIN_RATE_WINDOW: usize = 10;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct TestRate {
    #[doc(hidden)]
    pub red: usize,
    #[doc(hidden)]
    pub ran: usize,
}

#[doc(hidden)]
pub async fn rates_on_chain(
    db: &LocalDb,
    project_id: &str,
    check: &str,
    platform: &str,
    counted: &[String],
    chain: &MainChain,
    tests: &[String],
) -> Result<HashMap<String, TestRate>, String> {
    use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
    use cairn_db::turso::Value as SqlValue;

    let mut rates: HashMap<String, TestRate> = HashMap::new();
    if tests.is_empty() {
        return Ok(rates);
    }
    let candidates = db
        .query_all(
            format!(
                "SELECT o.id, o.commit_sha FROM check_result_observations o
                  WHERE o.project_id = ?1 AND o.check_name = ?2 AND o.verdict_platform = ?3
                    AND o.complete = 1 AND o.failure_kind IS NULL AND {PER_TEST_WHOLE_SUITE}
                    AND o.cadence != '{RETIRED_CANDIDATE_CADENCE}'
                    AND (EXISTS (
                        SELECT 1 FROM check_test_results t
                         WHERE t.observation_id = o.id
                           AND t.status = CASE WHEN o.verdict = 'passed'
                                               THEN 'passed' ELSE 'failed' END)
                      OR (o.verdict = 'passed' AND EXISTS (
                        SELECT 1 FROM check_observation_passes p
                         WHERE p.observation_id = o.id AND p.passed > 0))){}
                  ORDER BY o.ran_at DESC LIMIT ?4",
                cairn_db::sql::verdict_arch_clause("o.", platform, counted)
            ),
            (
                project_id.to_string(),
                check.to_string(),
                platform.to_string(),
                BASE_CANDIDATE_SCAN,
            ),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut seen = HashSet::new();
    let mut window: Vec<(String, usize)> = candidates
        .into_iter()
        .filter_map(|(id, commit)| chain.depth(&commit).map(|depth| (id, depth)))
        .collect();
    window.sort_by_key(|(_, depth)| *depth);
    window.retain(|(id, _)| seen.insert(id.clone()));
    window.sort_by_key(|(_, depth)| *depth);
    let window: Vec<String> = window
        .into_iter()
        .take(MAIN_RATE_WINDOW)
        .map(|(id, _)| id)
        .collect();
    if window.is_empty() {
        return Ok(rates);
    }
    for chunk in tests.chunks(IN_LIST_CHUNK - MAIN_RATE_WINDOW) {
        let params: Vec<SqlValue> = window
            .iter()
            .chain(chunk)
            .cloned()
            .map(SqlValue::Text)
            .collect();
        let outcomes = db
            .query_all(
                format!(
                    "SELECT test_id, status FROM check_test_results
                      WHERE observation_id IN ({}) AND test_id IN ({})
                        AND status IN ('passed', 'failed')",
                    placeholders(window.len()),
                    placeholders(chunk.len())
                ),
                params,
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        for (test, status) in outcomes {
            let rate = rates.entry(test).or_default();
            rate.ran += 1;
            if status == "failed" {
                rate.red += 1;
            }
        }
        let passes = plain_passes_among(db, project_id, check, window.clone(), chunk.to_vec())
            .await
            .map_err(|error| error.to_string())?;
        for (_, test) in passes {
            rates.entry(test).or_default().ran += 1;
        }
    }
    Ok(rates)
}
