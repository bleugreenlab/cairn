use crate::main_bouts::short_commit;
use crate::main_report::{host, BoundEnding, CadenceRow, Failure};
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use std::collections::{HashMap, HashSet};

#[doc(hidden)]
pub const CORROBORATION_BOUND_MS: i64 = 6 * 60 * 60 * 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum HoldReason {
    Duration,
    HostCondition,
}

#[derive(Clone, Copy)]
pub struct Subject<'a> {
    pub executor_id: Option<&'a str>,
    pub commit: &'a str,
    pub ran_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Sighting {
    #[doc(hidden)]
    pub reference: String,
    pub host: String,
    pub executor_id: Option<String>,
    pub commit: String,
    pub ran_at_ms: i64,
    pub passed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum WaitEnded {
    NextSameHostRow(Sighting),
    Bound,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum Release {
    GreenElsewhere(Sighting),
    GreenLater(Sighting),
    Superseded(Sighting),
    HostCondition(WaitEnded),
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum Decision {
    Held { until_ms: i64 },
    Corroborated(Sighting),
    Uncorroborated(WaitEnded),
    Released(Release),
}

pub fn decide(
    reason: HoldReason,
    row: Subject<'_>,
    sightings: &[Sighting],
    now_ms: i64,
) -> Decision {
    let same_host = |sighting: &Sighting| {
        row.executor_id.is_some() && sighting.executor_id.as_deref() == row.executor_id
    };
    let same_tree_elsewhere: Vec<&Sighting> = sightings
        .iter()
        .filter(|s| s.commit == row.commit && s.executor_id.is_some() && !same_host(s))
        .collect();
    if let Some(red) = same_tree_elsewhere.iter().find(|s| !s.passed) {
        return Decision::Corroborated((*red).clone());
    }
    if let Some(green) = same_tree_elsewhere.first() {
        return Decision::Released(Release::GreenElsewhere((*green).clone()));
    }
    let ended = |ended: WaitEnded| match reason {
        HoldReason::Duration => Decision::Uncorroborated(ended),
        HoldReason::HostCondition => Decision::Released(Release::HostCondition(ended)),
    };
    let next = sightings
        .iter()
        .filter(|s| s.ran_at_ms > row.ran_at_ms && (s.passed || s.commit != row.commit))
        .min_by(|a, b| (a.ran_at_ms, &a.reference).cmp(&(b.ran_at_ms, &b.reference)));
    if let Some(next) = next {
        return if next.passed {
            Decision::Released(Release::GreenLater(next.clone()))
        } else if same_host(next) {
            ended(WaitEnded::NextSameHostRow(next.clone()))
        } else {
            Decision::Released(Release::Superseded(next.clone()))
        };
    }
    let until_ms = row.ran_at_ms.saturating_add(CORROBORATION_BOUND_MS);
    if now_ms >= until_ms {
        ended(WaitEnded::Bound)
    } else {
        Decision::Held { until_ms }
    }
}

pub const PER_TEST_WHOLE_SUITE: &str = "selection = 'full' AND deferred_count = 0";
pub type ExecutorNames<'a> = &'a (dyn Fn(&str) -> String + Sync);

pub struct SightingSubject<'a> {
    pub id: &'a str,
    pub commit: &'a str,
    pub ran_at_ms: i64,
    pub governing_revision: Option<&'a ConfigRevision>,
}

#[derive(Clone, Copy)]
pub struct ReportSubject<'a> {
    pub host: &'a str,
    pub commit: &'a str,
    pub reference: &'a str,
}

impl<'a> From<&'a CadenceRow> for Subject<'a> {
    fn from(row: &'a CadenceRow) -> Self {
        Self {
            executor_id: row.executor_id.as_deref(),
            commit: &row.commit,
            ran_at_ms: row.ran_at_ms,
        }
    }
}

impl<'a> From<&'a CadenceRow> for SightingSubject<'a> {
    fn from(row: &'a CadenceRow) -> Self {
        Self {
            id: &row.id,
            commit: &row.commit,
            ran_at_ms: row.ran_at_ms,
            governing_revision: row.governing_revision.as_ref(),
        }
    }
}

impl<'a> From<&'a CadenceRow> for ReportSubject<'a> {
    fn from(row: &'a CadenceRow) -> Self {
        Self {
            host: host(row),
            commit: &row.commit,
            reference: &row.reference,
        }
    }
}

pub fn hold_reason(failure: Option<&Failure>, on_host: bool) -> Option<HoldReason> {
    if on_host {
        Some(HoldReason::HostCondition)
    } else if failure.is_some_and(|failure| failure.ending == Some(BoundEnding::Timeout)) {
        Some(HoldReason::Duration)
    } else {
        None
    }
}

const SIGHTED: &str = "(o.commit_sha = ?5
      OR EXISTS (SELECT 1 FROM check_main_promotions pm
                  WHERE pm.source_observation_id = o.id AND pm.landed_commit_sha = ?5)
      OR (o.ran_at > ?6 AND (o.cadence = 'main' OR EXISTS (
            SELECT 1 FROM check_main_promotions pm WHERE pm.source_observation_id = o.id))))";

const AT_COMMIT: &str = "CASE WHEN o.commit_sha != ?5 AND EXISTS (
      SELECT 1 FROM check_main_promotions pm
       WHERE pm.source_observation_id = o.id AND pm.landed_commit_sha = ?5)
    THEN ?5 ELSE o.commit_sha END";

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn sightings(
    db: &LocalDb,
    project: &str,
    key: &str,
    check: &str,
    platform: &str,
    counts: &[String],
    row: SightingSubject<'_>,
    tests: &[&str],
    names: ExecutorNames<'_>,
) -> DbResult<HashMap<String, Vec<Sighting>>> {
    use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
    use cairn_db::turso::Value as SqlValue;

    let mut fixed = vec![
        SqlValue::Text(project.to_string()),
        SqlValue::Text(check.to_string()),
        SqlValue::Text(platform.to_string()),
        SqlValue::Text(row.id.to_string()),
        SqlValue::Text(row.commit.to_string()),
        SqlValue::Integer(row.ran_at_ms),
    ];
    let configuration_filter =
        if let Some(ConfigRevision::WorkspaceCommit { project_id, sha }) = row.governing_revision {
            fixed.push(SqlValue::Text(project_id.clone()));
            fixed.push(SqlValue::Text(sha.clone()));
            "o.config_source = 'workspace' AND o.config_project_id = ?7 AND o.config_store_sha = ?8"
        } else {
            "1"
        };
    let arch = cairn_db::sql::verdict_arch_clause("o.", platform, counts);
    let mut found: HashMap<String, Vec<Sighting>> = HashMap::new();
    for chunk in tests.chunks(IN_LIST_CHUNK - fixed.len()) {
        let mut bound = fixed.clone();
        bound.extend(chunk.iter().map(|test| SqlValue::Text((*test).to_string())));
        let rows = db
            .query_all(
                format!(
                    "SELECT r.test_id, CAST(o.number AS TEXT), o.executor_id, {AT_COMMIT},
                            o.ran_at, r.status
                       FROM check_result_observations o
                       JOIN check_test_results r ON r.observation_id = o.id
                      WHERE o.project_id = ?1 AND o.check_name = ?2 AND o.verdict_platform = ?3{arch}
                        AND o.id != ?4 AND o.complete = 1 AND o.failure_kind IS NULL
                        AND {configuration_filter}
                        AND {PER_TEST_WHOLE_SUITE}
                        AND {SIGHTED}
                        AND r.status IN ('passed', 'failed')
                        AND r.test_id IN ({})",
                    placeholders(chunk.len())
                ),
                bound,
                |r| {
                    Ok((
                        r.text(0)?,
                        r.text(1)?,
                        r.opt_text(2)?,
                        r.text(3)?,
                        r.i64(4)?,
                        r.text(5)?,
                    ))
                },
            )
            .await?;
        for (test, handle, executor_id, commit, ran_at_ms, status) in rows {
            found.entry(test).or_default().push(Sighting {
                reference: format!("cairn://p/{key}/check-observations/{handle}"),
                host: executor_id
                    .as_deref()
                    .map(names)
                    .unwrap_or_else(|| "unknown".into()),
                executor_id,
                commit,
                ran_at_ms,
                passed: status == "passed",
            });
        }
    }
    let candidates = db
        .query_all(
            format!(
                "SELECT o.id, CAST(o.number AS TEXT), o.executor_id, {AT_COMMIT}, o.ran_at
                   FROM check_result_observations o
                  WHERE o.project_id = ?1 AND o.check_name = ?2 AND o.verdict_platform = ?3{arch}
                    AND o.id != ?4 AND o.complete = 1 AND o.failure_kind IS NULL
                        AND {configuration_filter}
                    AND {PER_TEST_WHOLE_SUITE}
                    AND {SIGHTED}
                    AND EXISTS (SELECT 1 FROM check_observation_passes p
                                 WHERE p.observation_id = o.id)"
            ),
            fixed,
            |r| {
                Ok((
                    r.text(0)?,
                    (r.text(1)?, r.opt_text(2)?, r.text(3)?, r.i64(4)?),
                ))
            },
        )
        .await?;
    if candidates.is_empty() {
        return Ok(found);
    }
    let candidates: HashMap<String, (String, Option<String>, String, i64)> =
        candidates.into_iter().collect();
    let passes = plain_passes_among(
        db,
        project,
        check,
        candidates.keys().cloned().collect(),
        tests.iter().map(|test| (*test).to_string()).collect(),
    )
    .await?;
    for (observation, test) in passes {
        let (handle, executor_id, commit, ran_at_ms) = candidates[&observation].clone();
        found.entry(test).or_default().push(Sighting {
            reference: format!("cairn://p/{key}/check-observations/{handle}"),
            host: executor_id
                .as_deref()
                .map(names)
                .unwrap_or_else(|| "unknown".into()),
            executor_id,
            commit,
            ran_at_ms,
            passed: true,
        });
    }
    Ok(found)
}

pub async fn plain_passes_among(
    db: &LocalDb,
    project_id: &str,
    check: &str,
    observations: Vec<String>,
    tests: Vec<String>,
) -> cairn_core_base::storage::DbResult<HashSet<(String, String)>> {
    let (project_id, check) = (project_id.to_string(), check.to_string());
    db.read(move |conn| {
        Box::pin(async move {
            let tests: Vec<&str> = tests.iter().map(String::as_str).collect();
            cairn_db::storage::check_passes::plain_passes_among(
                conn,
                &project_id,
                &check,
                &observations,
                &tests,
            )
            .await
        })
    })
    .await
}

pub fn stamp(unix_ms: i64) -> String {
    cairn_fleet::purpose::stamp(u64::try_from(unix_ms).unwrap_or(0))
}

pub fn plural(count: usize) -> &'static str {
    if count == 1 {
        ""
    } else {
        "s"
    }
}

pub fn filing_line(reason: HoldReason, decision: &Decision, row: ReportSubject<'_>) -> String {
    let why = match reason {
        HoldReason::Duration => "This red's verdict is a duration (a time or liveness bound ended the test), not an assertion",
        HoldReason::HostCondition => "The cadence held this red under a host condition on this row",
    };
    let how = match decision {
        Decision::Corroborated(red) => format!(
            "corroborated: `{}` failed it at the same commit ({}).",
            red.host, red.reference
        ),
        Decision::Uncorroborated(ended) => format!(
            "**single-host, uncorroborated**: {}, and no other host's row at `{}` observed it. Filed so it is not dropped; the host, not the tree, may be the cause.",
            wait_ended(ended, row),
            short_commit(row.commit)
        ),
        _ => String::new(),
    };
    format!("\nCorroboration: {why}, so it waited for a second host before filing; {how}\n")
}

fn wait_ended(ended: &WaitEnded, row: ReportSubject<'_>) -> String {
    match ended {
        WaitEnded::NextSameHostRow(next) => format!(
            "`{}`'s next row ({}, at `{}`) failed it again",
            row.host,
            next.reference,
            short_commit(&next.commit)
        ),
        WaitEnded::Bound => format!(
            "its {}h wait ended",
            CORROBORATION_BOUND_MS / (60 * 60 * 1000)
        ),
    }
}

#[derive(Debug, Default)]
pub struct Ledger {
    held: Vec<(String, HoldReason)>,
    decided: Vec<(String, String)>,
    until_ms: Option<i64>,
}

impl Ledger {
    pub fn hold(&mut self, test: &str, reason: HoldReason, until_ms: i64) {
        self.held.push((test.to_string(), reason));
        self.until_ms = Some(self.until_ms.map_or(until_ms, |until| until.min(until_ms)));
    }

    pub fn release(&mut self, test: &str, release: &Release, row: ReportSubject<'_>) {
        let how = match release {
            Release::GreenElsewhere(green) => format!(
                "released: passed on `{}` at the same commit ({}), a difference between hosts, not the tree",
                green.host, green.reference
            ),
            Release::GreenLater(green) => format!(
                "released: passed on `{}` at `{}` ({}), a later row",
                green.host,
                short_commit(&green.commit),
                green.reference
            ),
            Release::Superseded(red) => format!(
                "superseded: `{}`'s newer row at `{}` ({}) failed it, and that row's red is decided on its own",
                red.host,
                short_commit(&red.commit),
                red.reference
            ),
            Release::HostCondition(ended) => format!(
                "recorded as a host condition on `{}`, not filed as a test failure: {}",
                row.host,
                wait_ended(ended, row)
            ),
        };
        self.decided.push((test.to_string(), how));
    }

    pub fn filed(&mut self, test: &str, decision: &Decision, row: ReportSubject<'_>) {
        let how = match decision {
            Decision::Corroborated(red) => format!(
                "filed, corroborated: `{}` failed it at the same commit ({})",
                red.host, red.reference
            ),
            Decision::Uncorroborated(ended) => format!(
                "filed as single-host, uncorroborated: {}",
                wait_ended(ended, row)
            ),
            _ => return,
        };
        self.decided.push((test.to_string(), how));
    }

    pub fn until_ms(&self) -> Option<i64> {
        self.until_ms
    }

    pub fn render(&self, row: ReportSubject<'_>) -> String {
        const LISTED: usize = 10;
        let list = |out: &mut String, tests: &[&str]| {
            for test in tests.iter().take(LISTED) {
                out.push_str(&format!("- `{test}`\n"));
            }
            if tests.len() > LISTED {
                out.push_str(&format!("- and {} more\n", tests.len() - LISTED));
            }
        };
        let mut out = String::new();
        let timing: Vec<&str> = self
            .held
            .iter()
            .filter(|(_, reason)| *reason == HoldReason::Duration)
            .map(|(test, _)| test.as_str())
            .collect();
        let on_host: Vec<&str> = self
            .held
            .iter()
            .filter(|(_, reason)| *reason == HoldReason::HostCondition)
            .map(|(test, _)| test.as_str())
            .collect();
        let until = self
            .until_ms
            .map(|until| format!(" (until {} at the latest)", stamp(until)))
            .unwrap_or_default();
        if !timing.is_empty() {
            out.push_str(&format!(
                "\n**{} timing red{} held for corroboration** on `{}` at `{}`: no incident is filed yet. Another host's red at this commit files {}, its green releases {}, and without one {} filed as single-host, uncorroborated at `{}`'s next red row or when the wait ends{until}.\n",
                timing.len(),
                plural(timing.len()),
                row.host,
                short_commit(row.commit),
                if timing.len() == 1 { "it" } else { "them" },
                if timing.len() == 1 { "it" } else { "them" },
                if timing.len() == 1 { "it is" } else { "they are" },
                row.host,
            ));
            list(&mut out, &timing);
        }
        if !on_host.is_empty() {
            out.push_str(&format!(
                "\n**{} red{} inside a host condition held for corroboration** on `{}`: never filed as test failures on this host's word. Another host's red at this commit files {}; a green releases {}; otherwise {} recorded as the host's condition{until}.\n",
                on_host.len(),
                plural(on_host.len()),
                row.host,
                if on_host.len() == 1 { "it" } else { "them" },
                if on_host.len() == 1 { "it" } else { "them" },
                if on_host.len() == 1 { "it is" } else { "they are" },
            ));
            list(&mut out, &on_host);
        }
        if !self.decided.is_empty() {
            out.push_str(&format!(
                "\nCorroboration decided {} held red{} of {}:\n",
                self.decided.len(),
                plural(self.decided.len()),
                row.reference
            ));
            for (test, how) in self.decided.iter().take(LISTED) {
                out.push_str(&format!("- `{test}` — {how}\n"));
            }
            if self.decided.len() > LISTED {
                out.push_str(&format!("- and {} more\n", self.decided.len() - LISTED));
            }
        }
        out
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    const HOUR: i64 = 60 * 60 * 1000;
    fn held_row() -> Subject<'static> {
        Subject {
            executor_id: Some("fedora-id"),
            commit: "c1",
            ran_at_ms: 10 * HOUR,
        }
    }

    fn seen(id: &str, executor: &str, commit: &str, ran_at_ms: i64, passed: bool) -> Sighting {
        Sighting {
            reference: format!("cairn://p/cairn/check-observations/{id}"),
            host: executor.trim_end_matches("-id").into(),
            executor_id: Some(executor.into()),
            commit: commit.into(),
            ran_at_ms,
            passed,
        }
    }

    pub(crate) async fn promoted_green(name: &str) -> LocalDb {
        use cairn_db::storage::check_promotions::{
            promote_batch_landing, BatchLanding, LandedConfig,
        };
        let db = cairn_db::storage::migrated_test_db(name).await;
        db.execute(cairn_db::storage::TEST_PROJECT_SQL, ())
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO check_result_observations (
                 id, project_id, commit_sha, tree_hash, check_name, input_hash,
                 environment_fingerprint, exit_code, verdict, complete, reusable,
                 parser_version, result_schema_version, ran_at, duration_ms, cadence,
                 output_tail, verdict_platform, verdict_environment_hash, selection,
                 deferred_count, config_source, defined_by_commit_sha, executor_id)
             VALUES ('red', 'project', 'landed', 'tree', 'tests', 'input', 'env', 1, 'failed',
                     1, 0, 1, 1, 5, 1, 'main', '', 'macos', 'verdict-env', 'full', 0,
                     'in_tree', 'landed', 'one'),
                    ('green', 'project', 'tested', 'tree', 'tests', 'input', 'env', 0, 'passed',
                     1, 1, 1, 1, 7, 1, 'batch', '', 'macos', 'verdict-env', 'full', 0,
                     'in_tree', 'tested', 'two');
             INSERT INTO check_test_results (observation_id, test_id, status)
             VALUES ('red', 'a::case', 'failed'), ('green', 'a::case', 'passed');",
        )
        .await
        .unwrap();
        assert_eq!(
            promote_batch_landing(
                &db,
                BatchLanding {
                    project_id: "project",
                    tested_commit: "tested",
                    landed_commit: "landed",
                    landed_tree: "tree",
                    config: LandedConfig::InTree,
                    base_commit: "base",
                    publication_id: "publication",
                },
                9,
            )
            .await
            .unwrap(),
            1
        );
        db
    }

    #[tokio::test]
    async fn a_promoted_batch_run_is_sighted_at_the_commit_it_landed_as() {
        let db = promoted_green("corroborate-promoted").await;
        let found = sightings(
            &db,
            "project",
            "cairn",
            "tests",
            "macos",
            &[],
            SightingSubject {
                id: "red",
                commit: "landed",
                ran_at_ms: 5,
                governing_revision: None,
            },
            &["a::case"],
            &|executor| executor.to_string(),
        )
        .await
        .unwrap();
        let seen: Vec<_> = found["a::case"]
            .iter()
            .map(|sighting| {
                (
                    sighting.commit.as_str(),
                    sighting.host.as_str(),
                    sighting.passed,
                )
            })
            .collect();
        assert_eq!(seen, [("landed", "two", true)]);
    }

    #[test]
    fn the_same_tree_on_another_host_decides_first() {
        let row = held_row();
        let red = seen("sp2", "sp2-id", "c1", 9 * HOUR, false);
        let green = seen("sp1", "sp1-id", "c1", 11 * HOUR, true);
        assert_eq!(
            decide(
                HoldReason::Duration,
                row,
                &[green.clone(), red.clone()],
                10 * HOUR
            ),
            Decision::Corroborated(red.clone())
        );
        assert_eq!(
            decide(
                HoldReason::HostCondition,
                row,
                std::slice::from_ref(&red),
                10 * HOUR
            ),
            Decision::Corroborated(red)
        );
    }

    #[test]
    fn the_same_host_never_corroborates_and_its_next_red_ends_the_wait() {
        let row = held_row();
        let rerun = seen("rerun", "fedora-id", "c1", 11 * HOUR, false);
        assert_eq!(
            decide(
                HoldReason::Duration,
                row,
                std::slice::from_ref(&rerun),
                11 * HOUR
            ),
            Decision::Held {
                until_ms: 16 * HOUR
            }
        );
        let again = seen("again", "fedora-id", "c2", 12 * HOUR, false);
        assert_eq!(
            decide(
                HoldReason::HostCondition,
                row,
                std::slice::from_ref(&again),
                12 * HOUR
            ),
            Decision::Released(Release::HostCondition(WaitEnded::NextSameHostRow(again)))
        );
    }

    #[test]
    fn the_next_newer_row_decides_and_older_rows_do_not() {
        let row = held_row();
        let older_red = seen("older", "sp2-id", "c0", 9 * HOUR, false);
        let newer_green = seen("green", "sp2-id", "c2", 11 * HOUR, true);
        let newer_red = seen("red", "sp2-id", "c3", 12 * HOUR, false);
        assert_eq!(
            decide(
                HoldReason::Duration,
                row,
                std::slice::from_ref(&older_red),
                11 * HOUR
            ),
            Decision::Held {
                until_ms: 16 * HOUR
            }
        );
        assert_eq!(
            decide(
                HoldReason::Duration,
                row,
                &[newer_red.clone(), newer_green.clone()],
                12 * HOUR
            ),
            Decision::Released(Release::GreenLater(newer_green))
        );
        assert_eq!(
            decide(
                HoldReason::Duration,
                row,
                std::slice::from_ref(&newer_red),
                12 * HOUR
            ),
            Decision::Released(Release::Superseded(newer_red))
        );
    }

    #[test]
    fn only_a_duration_or_a_host_condition_waits() {
        let vitest = Failure::from_excerpt(
            "TIMEOUT: vitest terminated this test at its timeout bound (testTimeout/hookTimeout in vitest.config.ts, or the test's own)\nran 14991 ms before termination",
        );
        let liveness = Failure::from_excerpt(
            "admission: no progress within 30s on 2 runtime worker(s): the admission gate never answered",
        );
        let refused = Failure::from_excerpt(
            "no colocated executor is configured, enrolled, or being supervised",
        );
        for failure in [&vitest, &liveness] {
            assert_eq!(
                hold_reason(Some(failure), false),
                Some(HoldReason::Duration),
                "{failure:?}"
            );
        }
        assert_eq!(hold_reason(Some(&refused), false), None);
    }
}
