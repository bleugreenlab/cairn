//! A queued request whose question the ledger may already answer elsewhere.
//!
//! A verdict for the request's suite can land somewhere the request's own key
//! never finds: on the request's tree under another key (a review lane
//! measured against its own base, a related selection beside a whole-suite
//! run), or on its filer's own head after it filed. Reuse answers only an
//! identical key, and a different key can be a genuinely different question (a
//! base-subtracting lint measured against another base), so such a verdict is
//! told to the filer with the reason the keys differ, and the filer decides.
//! An identical key settles the request from the record.
//!
//! The filer hears it three ways: a note on the request (its page, its filing
//! reply, its settle notice), a checks wait parked on it resuming with
//! `answered_elsewhere`, or, once per request, a notice that wakes an idle node.
//! A request no machine has taken past [`NOT_PLACED_BOUND_MS`] tells its filer
//! once too, from the refusal that crosses the bound.

use super::*;
use crate::execution::checks_status::human_duration;

/// How long a request may go with no machine taking it before its filer is
/// told: the bound a checks wait answers `not_placed` at, and the one a filer
/// that ended its turn is notified at. Counted only over time with no lane
/// running. Nothing about the request changes when it passes: it stays queued.
pub(crate) const NOT_PLACED_BOUND_MS: i64 = 20 * 60 * 1000;

/// How a recorded verdict relates to the request it might answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Relation {
    /// Recorded on the request's own tree.
    SameTree,
    /// Recorded on its filer's own job after the request was filed.
    OwnHeadSince,
}

/// Why a recorded verdict is not this request's answer, read from the fields
/// both rows carry, first difference first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeyDifference {
    /// None: the input keys are identical, so the verdict is the request's.
    SameKey,
    /// It judged a later head of the filer's, not the request's commit.
    LaterHead {
        recorded_commit: String,
    },
    Selection {
        recorded: &'static str,
        requested: &'static str,
    },
    RunnerBuild {
        recorded: String,
    },
    ConfigSource {
        recorded: &'static str,
        requested: &'static str,
    },
    /// The same input key, but the ordinary reuse lookup refuses the verdict
    /// for this request (its verdict environment, runner build, definition,
    /// platform or machine).
    NotReusable,
    /// The same input key, but the request asked for a fresh run.
    RetryRequested,
    /// The keys differ in a part neither row records.
    Unexplained {
        exact: bool,
    },
}

impl KeyDifference {
    fn words(&self) -> String {
        match self {
            Self::SameKey => "none: it carries this request's own input key".into(),
            Self::LaterHead { recorded_commit } => format!(
                "it judged your later head `{}`, not the commit this request names",
                short(recorded_commit)
            ),
            Self::Selection {
                recorded,
                requested,
            } => format!("it ran {recorded}, and this request asks for {requested}"),
            Self::RunnerBuild { recorded } => format!(
                "it was recorded by runner build `{recorded}`, not the build that keyed this request"
            ),
            Self::ConfigSource {
                recorded,
                requested,
            } => format!("its checks were defined {recorded}, and this request's {requested}"),
            Self::NotReusable => "it carries this request's own input key, but the reuse check refuses it here: its verdict environment, runner build, definition, platform or machine is not one this request counts".into(),
            Self::RetryRequested => {
                "it carries this request's own input key, but this request asked for a fresh run (retry)".into()
            }
            Self::Unexplained { exact } => format!(
                "{}the keys differ in a part neither row records (the change or base each was measured against, or its verdict environment), so it may or may not answer the same question",
                if *exact { "this request is an exact snapshot of its commit; " } else { "" }
            ),
        }
    }
}

/// A verdict recorded elsewhere for a request's suite, and why it is or is
/// not the request's answer.
#[derive(Debug, Clone)]
pub(crate) struct AnsweredElsewhere {
    pub(crate) observation_uri: String,
    pub(crate) suite: String,
    pub(crate) commit_sha: String,
    pub(crate) passed: bool,
    pub(crate) cadence: String,
    pub(crate) selection: Option<String>,
    pub(crate) relation: Relation,
    pub(crate) difference: KeyDifference,
}

impl AnsweredElsewhere {
    /// The one sentence every surface shows.
    pub(crate) fn sentence(&self) -> String {
        let verdict = if self.passed { "passed" } else { "failed" };
        let selection = self.selection.as_deref().unwrap_or("selection unrecorded");
        let head = format!(
            "`{}` {verdict} at `{}` in {} ({}, {selection})",
            self.suite,
            short(&self.commit_sha),
            self.observation_uri,
            self.cadence
        );
        match self.difference {
            KeyDifference::SameKey => format!("{head}, under this request's own input key"),
            ref difference => format!(
                "{head}, but this request asks a different question: {}",
                difference.words()
            ),
        }
    }
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

/// What a request resolved to, beyond its row: its key, and the context its
/// resolution recorded.
struct RequestFacts {
    project_key: String,
    tree_hash: Option<String>,
    input_hash: Option<String>,
    context: serde_json::Value,
    /// An explicit revision that named its filer's head at filing.
    filed_at_own_head: bool,
}

async fn facts(db: &LocalDb, row: &CheckRequestRow) -> Result<Option<RequestFacts>, String> {
    db.query_opt(
        "SELECT p.key, r.tree_hash, r.input_hash, r.context_json, r.filed_at_own_head
           FROM check_requests r JOIN projects p ON p.id=r.project_id
          WHERE r.id=?1",
        (row.id.clone(),),
        |sql| {
            Ok(RequestFacts {
                project_key: sql.text(0)?,
                tree_hash: sql.opt_text(1)?,
                input_hash: sql.opt_text(2)?,
                context: sql
                    .opt_text(3)?
                    .and_then(|json| serde_json::from_str(&json).ok())
                    .unwrap_or(serde_json::Value::Null),
                filed_at_own_head: sql.i64(4)? != 0,
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

/// One recorded verdict, as much of it as the comparison reads.
#[derive(Debug, Clone)]
struct Recorded {
    number: u64,
    check_name: String,
    commit_sha: String,
    tree_hash: String,
    input_hash: String,
    passed: bool,
    cadence: String,
    selection: Option<String>,
    /// The check-semantics identity the verdict was keyed under, or a row's
    /// runner build id when it predates the identity: what the comparison
    /// reads.
    check_semantics: Option<String>,
    /// The build that recorded it: what the explanation names.
    runner_build: Option<String>,
    config_source: Option<String>,
    job_id: Option<String>,
    ran_at: i64,
    platform: Option<String>,
    executor_id: Option<String>,
}

/// Only a complete, reusable verdict with no failure kind answers anything:
/// an infrastructure stop, a timeout or an incomplete run is not a verdict.
const RECORDED: &str = "SELECT number,check_name,commit_sha,tree_hash,input_hash,verdict,cadence,
        selection,COALESCE(check_semantics_id,runner_build_id),config_source,job_id,ran_at,
        verdict_platform,executor_id,runner_build_id
   FROM check_result_observations
  WHERE complete=1 AND reusable=1 AND failure_kind IS NULL AND number IS NOT NULL";

fn recorded(row: &cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<Recorded> {
    Ok(Recorded {
        number: u64::try_from(row.i64(0)?).unwrap_or_default(),
        check_name: row.text(1)?,
        commit_sha: row.text(2)?,
        tree_hash: row.text(3)?,
        input_hash: row.text(4)?,
        passed: row.text(5)? == "passed",
        cadence: row.text(6)?,
        selection: row.opt_text(7)?,
        check_semantics: row.opt_text(8)?,
        config_source: row.opt_text(9)?,
        job_id: row.opt_text(10)?,
        ran_at: row.i64(11)?,
        platform: row.opt_text(12)?,
        executor_id: row.opt_text(13)?,
        runner_build: row.opt_text(14)?,
    })
}

/// Whether the request's placement counts a verdict from where this one ran:
/// one of its verdict platforms, and the named machine when it named one.
fn admitted(orch: &Orchestrator, facts: &RequestFacts, recorded: &Recorded) -> bool {
    let placement = &facts.context["placement"];
    let platforms: Vec<&str> = placement["verdict_platforms"]
        .as_array()
        .map(|platforms| platforms.iter().filter_map(|p| p.as_str()).collect())
        .unwrap_or_default();
    if !platforms.is_empty()
        && !recorded
            .platform
            .as_deref()
            .is_some_and(|platform| platforms.contains(&platform))
    {
        return false;
    }
    match placement["executor_name"].as_str() {
        Some(name) => recorded
            .executor_id
            .as_ref()
            .is_some_and(|id| orch.fleet.executor_ids_named(name).contains(id)),
        None => true,
    }
}

fn whole_or_related(selection: &str) -> Option<&'static str> {
    match selection {
        "full" => Some("the whole suite"),
        "partial" | "filtered" => Some("a related selection"),
        _ => None,
    }
}

fn assess(row: &CheckRequestRow, facts: &RequestFacts, recorded: Recorded) -> AnsweredElsewhere {
    let relation = if facts.tree_hash.as_deref() == Some(recorded.tree_hash.as_str()) {
        Relation::SameTree
    } else {
        Relation::OwnHeadSince
    };
    let requested_selection = if facts.context["related"].is_null() {
        "the whole suite"
    } else {
        "a related selection"
    };
    let requested_config = match &facts.context["governing_revision"] {
        serde_json::Value::Object(map) if map.contains_key("WorkspaceCommit") => "workspace",
        _ => "in_tree",
    };
    let config_words = |source: &str| match source {
        "workspace" => "by the workspace",
        _ => "in the tree",
    };
    let semantics = cairn_checkenv::check_semantics_identity();
    let difference = if facts.input_hash.as_deref() == Some(recorded.input_hash.as_str()) {
        KeyDifference::SameKey
    } else if relation == Relation::OwnHeadSince {
        KeyDifference::LaterHead {
            recorded_commit: recorded.commit_sha.clone(),
        }
    } else if let Some(recorded_selection) = recorded
        .selection
        .as_deref()
        .and_then(whole_or_related)
        .filter(|selection| *selection != requested_selection)
    {
        KeyDifference::Selection {
            recorded: recorded_selection,
            requested: requested_selection,
        }
    } else if let Some(other) = recorded
        .check_semantics
        .as_deref()
        .filter(|recorded| *recorded != semantics)
    {
        KeyDifference::RunnerBuild {
            recorded: recorded.runner_build.clone().unwrap_or(other.to_string()),
        }
    } else if let Some(source) = recorded
        .config_source
        .as_deref()
        .filter(|source| *source != requested_config)
    {
        KeyDifference::ConfigSource {
            recorded: config_words(source),
            requested: config_words(requested_config),
        }
    } else {
        KeyDifference::Unexplained {
            exact: facts.context["capture"]["authority"].as_str() == Some("exact"),
        }
    };
    AnsweredElsewhere {
        observation_uri: cairn_uri::build_project_check_observation_uri(
            &facts.project_key,
            recorded.number,
        ),
        suite: row.suite.clone(),
        commit_sha: recorded.commit_sha,
        passed: recorded.passed,
        cadence: recorded.cadence,
        selection: recorded.selection,
        relation,
        difference,
    }
}

/// Whether a request was filed for its filer's own head, so a verdict the
/// filer's later head recorded is news to it: no revision named, or the one
/// named was that head when it filed. A request about an older commit, named
/// on purpose, is not.
fn files_own_head(row: &CheckRequestRow, facts: &RequestFacts) -> bool {
    (row.revision_spec.is_none() || facts.filed_at_own_head)
        && row.requester_job_id.is_some()
        && row.requester_job_id == row.subject_job_id
}

/// The newest complete, reusable verdict for the request's suite that its
/// placement admits and that is on its tree, or on its filer's own job since it
/// filed, with why it is or is not the request's answer.
pub(crate) async fn answered_elsewhere(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
) -> Option<AnsweredElsewhere> {
    let facts = facts(db, row).await.ok().flatten()?;
    let own_job = files_own_head(row, &facts)
        .then(|| row.subject_job_id.clone())
        .flatten();
    let candidates = db
        .query_all(
            format!(
                "{RECORDED} AND project_id=?1 AND check_name=?2
                   AND (tree_hash=?3 OR (?4 IS NOT NULL AND job_id=?4 AND ran_at>=?5))
                 ORDER BY ran_at DESC, number DESC LIMIT 32"
            ),
            cairn_db::turso::params![
                row.project_id.as_str(),
                row.suite.as_str(),
                facts.tree_hash.clone(),
                own_job,
                row.accepted_at_ms,
            ],
            recorded,
        )
        .await
        .map_err(|error| {
            log::warn!(
                "check request {}: recorded verdicts unreadable: {error}",
                row.id
            )
        })
        .ok()?;
    let found = candidates
        .into_iter()
        .find(|recorded| admitted(orch, &facts, recorded))?;
    Some(assess(row, &facts, found))
}

/// The note an open request carries about a verdict recorded elsewhere, and
/// when it was written.
pub async fn reuse_note(db: &LocalDb, project_id: &str, id: &str) -> Option<(String, i64)> {
    db.query_opt(
        "SELECT reuse_note, COALESCE(reuse_note_ms,0) FROM check_requests
          WHERE project_id=?1 AND id=?2 AND reuse_note IS NOT NULL",
        (project_id.to_string(), id.to_string()),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
    .ok()
    .flatten()
}

/// What writing a note found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Noted {
    Written,
    /// The open request already carried this note.
    Already,
    /// The request had settled (or the write failed): it is told nothing.
    NotOpen,
}

/// Write `note` onto an open request, and tell any checks wait parked on it.
async fn write_note(db: &LocalDb, id: &str, note: &str) -> Noted {
    let written = db
        .execute(
            format!(
                "UPDATE check_requests SET reuse_note=?2, reuse_note_ms=?3, updated_ms=?3
                  WHERE id=?1 AND state IN {OPEN_STATES} AND reuse_note IS NOT ?2"
            ),
            cairn_db::turso::params![id, note, now_ms()],
        )
        .await;
    match written {
        Ok(count) if count > 0 => {
            SETTLED.send_modify(|generation| *generation += 1);
            Noted::Written
        }
        Ok(_) => match load_request_by_id(db, id).await {
            Ok(Some(current)) if current.is_open() => Noted::Already,
            _ => Noted::NotOpen,
        },
        Err(error) => {
            log::warn!(
                "check request {id}: its note about a recorded verdict was not written: {error}"
            );
            Noted::NotOpen
        }
    }
}

/// A same-key verdict is the request's answer only if it asked for no fresh
/// run and the ordinary reuse lookup admits it: then `Ok(source)` names what
/// reuse hands it. Otherwise the difference the filer is told.
async fn same_key_answer(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    row: &CheckRequestRow,
    facts: &RequestFacts,
) -> Result<String, KeyDifference> {
    if row.retry {
        return Err(KeyDifference::RetryRequested);
    }
    reusable_under_own_key(orch, db, row, facts)
        .await
        .ok_or(KeyDifference::NotReusable)
}

/// At resolution, before anything is placed (the resolution has already
/// written the request's key and the verdict environment it reuses under):
/// note a verdict on its own tree that is not its answer, so its filer is told
/// why it was not reused. That includes one under its own key that the reuse
/// lookup refuses, or that a `retry` filing declines; one it admits needs no
/// note, because the reuse path answers the request with it.
pub(crate) async fn note_at_resolution(orch: &Orchestrator, db: &Arc<LocalDb>, id: &str) {
    let Ok(Some(row)) = load_request_by_id(db, id).await else {
        return;
    };
    if row.cadence.as_deref() != Some(delivery::REQUESTED_CADENCE) {
        return;
    }
    let Some(mut found) = answered_elsewhere(orch, db, &row).await else {
        return;
    };
    if found.relation != Relation::SameTree {
        return;
    }
    if found.difference == KeyDifference::SameKey {
        let Ok(Some(facts)) = facts(db, &row).await else {
            return;
        };
        match same_key_answer(orch, db, &row, &facts).await {
            Ok(_) => return,
            Err(difference) => found.difference = difference,
        }
    }
    write_note(db, id, &found.sentence()).await;
}

/// The requests an observation might answer, decided off the recording path.
pub(crate) fn observation_recorded(orch: &Orchestrator, project_id: &str, observation_id: &str) {
    let (orch, project_id, observation_id) = (
        orch.clone(),
        project_id.to_string(),
        observation_id.to_string(),
    );
    cairn_common::task::spawn(async move {
        if let Err(error) = on_observation(&orch, &project_id, &observation_id).await {
            log::warn!("observation {observation_id}: open check requests not told of it: {error}");
        }
    });
}

/// Tell every open, unplaced request of the observation's suite that it
/// answers, or might: one on the same tree, or filed by the job that recorded
/// it before it ran. An identical key settles the request from the record;
/// any other leaves it queued with a note, and its filer is told once.
pub(crate) async fn on_observation(
    orch: &Orchestrator,
    project_id: &str,
    observation_id: &str,
) -> Result<(), String> {
    let db = request_db(orch, project_id).await?;
    let Some(observation) = db
        .query_opt(
            format!("{RECORDED} AND project_id=?1 AND id=?2"),
            (project_id.to_string(), observation_id.to_string()),
            recorded,
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    let rows = db
        .query_all(
            format!(
                "SELECT {ROW_COLUMNS} FROM check_requests
                  WHERE project_id=?1 AND suite=?2 AND cadence='requested' AND consumer='requested'
                    AND state IN ('accepted','queued') AND requester_job_id IS NOT NULL
                    AND cancel_requested_by IS NULL AND queued_replacement_reason IS NULL
                    AND (tree_hash=?3 OR (?4 IS NOT NULL AND subject_job_id=?4
                         AND requester_job_id=subject_job_id
                         AND (revision_spec IS NULL OR filed_at_own_head=1)
                         AND accepted_at_ms<=?5))
                  ORDER BY number"
            ),
            cairn_db::turso::params![
                project_id,
                observation.check_name.as_str(),
                observation.tree_hash.as_str(),
                observation.job_id.clone(),
                observation.ran_at,
            ],
            CheckRequestRow::from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    for row in rows {
        let Some(facts) = facts(&db, &row).await? else {
            continue;
        };
        if !admitted(orch, &facts, &observation) {
            continue;
        }
        let mut found = assess(&row, &facts, observation.clone());
        if found.difference == KeyDifference::SameKey {
            // Only what the ordinary reuse lookup would hand this request's own
            // execution settles it; a fresh run asked for is never answered.
            match same_key_answer(orch, &db, &row, &facts).await {
                Ok(source) => {
                    settle_from_record(orch, &db, &row, &source).await;
                    continue;
                }
                Err(difference) => found.difference = difference,
            }
        }
        let note = found.sentence();
        // A filer parked in a wait on the request is answered by the wait.
        // Asked on both sides of the write, as settlement does: the note wakes
        // the wait, which can resolve before a later look finds it. A request
        // that settled before the write is told nothing more here.
        let parked_before = delivery::requester_parked(orch, &row).await;
        let noted = write_note(&db, &row.id, &note).await;
        if noted == Noted::NotOpen || parked_before || delivery::requester_parked(orch, &row).await
        {
            continue;
        }
        let Some(job_id) = row.requester_job_id.as_deref() else {
            continue;
        };
        let uri = row.uri(&facts.project_key);
        let notice = answered_elsewhere_notice(&uri, &row, &note, now_ms());
        crate::orchestrator::wakes::route_check_request_notice(
            orch,
            job_id,
            &uri,
            "answered-elsewhere",
            notice,
        )
        .await;
    }
    Ok(())
}

/// The observation the ordinary reuse lookup hands this request under its own
/// input key, with the verdict environment its plan recorded at resolution,
/// its definition, and the platforms and machine it counts: exactly what its
/// execution would reuse once claimed. `None` when it would reuse nothing.
async fn reusable_under_own_key(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    row: &CheckRequestRow,
    facts: &RequestFacts,
) -> Option<String> {
    let environment = db
        .query_opt(
            "SELECT reuse_environment_hash FROM check_requests WHERE id=?1",
            (row.id.clone(),),
            |sql| sql.opt_text(0),
        )
        .await
        .ok()
        .flatten()
        .flatten()?;
    let input_hash = facts.input_hash.clone()?;
    let governing: cairn_config::project_source::ConfigRevision =
        serde_json::from_value(facts.context["governing_revision"].clone()).ok()?;
    let placement = &facts.context["placement"];
    let platforms: Vec<String> = placement["verdict_platforms"]
        .as_array()
        .map(|platforms| {
            platforms
                .iter()
                .filter_map(|p| p.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let executors = placement["executor_name"]
        .as_str()
        .map(|name| orch.fleet.executor_ids_named(name));
    crate::execution::cache::get_reusable_check_result(
        db.clone(),
        crate::execution::cache::ReusableCheckLookup {
            project_id: &row.project_id,
            check_name: &row.suite,
            input_hash: &input_hash,
            verdict_platforms: &platforms,
            executor_ids: executors.as_deref(),
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash: &environment,
            result_schema_version: crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION
                as i64,
            governing_revision: &governing,
        },
    )
    .map_err(|error| log::warn!("check request {}: reuse lookup failed: {error}", row.id))
    .ok()
    .flatten()
    .map(|reused| reused.source_observation_id)
}

fn cancel_line(uri: &str) -> String {
    format!(
        "write({{changes:[{{target:\"{uri}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})"
    )
}

fn answered_elsewhere_notice(uri: &str, row: &CheckRequestRow, note: &str, now: i64) -> String {
    let filed_at = row
        .commit_sha
        .as_deref()
        .or(row.filing_sha.as_deref())
        .or(row.revision_spec.as_deref())
        .map(|commit| format!("`{}`", short(commit)))
        .unwrap_or_else(|| "its node's head".into());
    let queued_since = row.queued_at_ms.unwrap_or(row.accepted_at_ms);
    format!(
        "[Check request answered elsewhere] Your queued request {uri} for `{}` (filed at {filed_at}, queued {}, {} refusals) is still waiting; {note}. If that answers you, cancel it: {}.",
        row.suite,
        human_duration(now.saturating_sub(queued_since).max(0) as u64),
        row.held_count,
        cancel_line(uri),
    )
}

/// Settle an open request whose exact key the ledger now holds: withdraw its
/// queued offer the way a superseding filing does, attach the observation,
/// and let whoever settles it (its live driver, or this) answer from it.
async fn settle_from_record(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    row: &CheckRequestRow,
    observation_id: &str,
) {
    let attach = |db: Arc<LocalDb>, id: String, observation_id: String| async move {
        db.execute(
            "UPDATE check_requests SET observation_id=?2, disposition='cached', updated_ms=?3
              WHERE id=?1 AND state IN ('accepted','queued') AND observation_id IS NULL
                AND cancel_requested_by IS NULL AND queued_replacement_reason IS NULL",
            cairn_db::turso::params![id, observation_id, now_ms()],
        )
        .await
        .map(|count| count > 0)
        .map_err(|error| error.to_string())
    };
    let withdrawn = orch
        .fleet
        .withdraw_queued_check_request(
            &row.id,
            attach(db.clone(), row.id.clone(), observation_id.to_string()),
        )
        .await;
    let attached = match withdrawn {
        Ok(true) => true,
        // Nothing of it is in the fleet: with no driver either, nothing will
        // submit it before the settlement below.
        Ok(false) if !driving(&row.id) => {
            attach(db.clone(), row.id.clone(), observation_id.to_string())
                .await
                .unwrap_or_else(|error| {
                    log::warn!(
                        "check request {}: recorded verdict not attached: {error}",
                        row.id
                    );
                    false
                })
        }
        Ok(false) => false,
        Err(error) => {
            log::warn!(
                "check request {}: queued offer not withdrawn: {error}",
                row.id
            );
            false
        }
    };
    // A live driver concludes with the attached observation itself.
    if !attached || driving(&row.id) {
        return;
    }
    let Ok(Some(current)) = load_request_by_id(db, &row.id).await else {
        return;
    };
    if !current.is_open() {
        return;
    }
    match request_answer(orch, db.clone(), &current).await {
        Ok(answer @ CheckRequestAnswer::Complete { .. }) => {
            settle(orch, db, &current, answer).await
        }
        Ok(_) => {}
        Err(error) => log::warn!(
            "check request {}: recorded answer unreadable: {error}",
            row.id
        ),
    }
}

/// Requests whose filer was already told, this process, that no machine has
/// taken them: the refusal path runs at the placement pass rate, and the
/// notice's receipt is what keeps it once across a restart.
static TOLD_NOT_PLACED: LazyLock<Mutex<std::collections::HashSet<String>>> =
    LazyLock::new(|| Mutex::new(std::collections::HashSet::new()));

/// On a refusal: once a requested check has gone [`NOT_PLACED_BOUND_MS`] with
/// no machine taking it, tell its filer once, unless a wait it is parked in
/// answers it. The refusal is the clock, so nothing else needs a timer.
pub(crate) async fn on_refusal(orch: &Orchestrator, db: &LocalDb, id: &str, now: i64) {
    if TOLD_NOT_PLACED.lock().unwrap().contains(id) {
        return;
    }
    let Ok(Some(row)) = load_request_by_id(db, id).await else {
        return;
    };
    let (Some(REQUESTED_CADENCE), Some(job_id), Some(since)) = (
        row.cadence.as_deref(),
        row.requester_job_id.clone(),
        row.unplaced_since_ms(),
    ) else {
        return;
    };
    if now.saturating_sub(since) < NOT_PLACED_BOUND_MS
        || delivery::requester_parked(orch, &row).await
    {
        return;
    }
    let Ok(Some(facts)) = facts(db, &row).await else {
        return;
    };
    let uri = row.uri(&facts.project_key);
    let notice = not_placed_notice(
        &delivery::Unplaced::of(&row, &facts.project_key, now),
        &uri,
        answered_elsewhere(orch, db, &row).await.as_ref(),
    );
    TOLD_NOT_PLACED.lock().unwrap().insert(id.to_string());
    crate::orchestrator::wakes::route_check_request_notice(
        orch,
        &job_id,
        &uri,
        "not-placed",
        notice,
    )
    .await;
}

fn not_placed_notice(
    unplaced: &delivery::Unplaced,
    uri: &str,
    elsewhere: Option<&AnsweredElsewhere>,
) -> String {
    let mut notice = format!(
        "[Check request not placed] {} It stays queued; proceed on what you have, cancel it ({}), or keep waiting: its verdict still wakes you when it settles.",
        unplaced.sentence(),
        cancel_line(uri)
    );
    if let Some(found) = elsewhere {
        notice.push_str(&format!(" Recorded meanwhile: {}.", found.sentence()));
    }
    notice
}

#[cfg(test)]
#[path = "answered_tests.rs"]
mod tests;
