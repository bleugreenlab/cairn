use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex};

use crate::config::project_settings::{
    BatchCadenceContext, BranchCadence, CheckCommand, CheckWhen,
};
use crate::execution::checks_turn_end::{checks_uri_for_job, resolve_job_coords, JobCoords};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

use super::requests::{self, CheckRequestAnswer, CheckRequestRow, CheckRequestSpec, FiledRequest};

mod batch_filing;
pub use batch_filing::{
    declares_batch_suites, file_missing_lanes, file_unrequested_batch_suites, member_batch_suites,
    missing_lanes,
};

#[doc(hidden)]
pub const HANDOFF: &str = "handoff";
#[doc(hidden)]
pub const CARRIED: &str = "carried";

#[doc(hidden)]
pub const BATCH: &str = cairn_db::storage::check_promotions::BATCH_CADENCE;

pub(crate) fn is_submission_cadence(cadence: Option<&str>) -> bool {
    matches!(cadence, Some(cadence) if cadence == HANDOFF || cadence == BATCH)
}

#[doc(hidden)]
pub fn requester_label(cadence: &str, home: &str) -> String {
    format!("{cadence}:{home}")
}

fn home_of(coords: &JobCoords) -> String {
    let checks = checks_uri_for_job(coords);
    checks
        .strip_suffix("/checks")
        .map(str::to_string)
        .unwrap_or(checks)
}

#[doc(hidden)]
pub fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

fn suites_of(
    checks: &HashMap<String, CheckCommand>,
    cadence: BranchCadence,
    context: BatchCadenceContext,
    applicable: Option<&HashSet<String>>,
) -> Vec<String> {
    let mut names: Vec<String> = checks
        .iter()
        .filter(|(name, check)| {
            check.when.on_branch(context) == cadence
                && applicable.is_none_or(|names| names.contains(*name))
        })
        .map(|(name, _)| name.clone())
        .collect();
    names.sort();
    names
}

#[doc(hidden)]
pub fn handoff_suites(
    checks: &HashMap<String, CheckCommand>,
    context: BatchCadenceContext,
    applicable: Option<&HashSet<String>>,
) -> Vec<String> {
    suites_of(checks, BranchCadence::Handoff, context, applicable)
}

#[doc(hidden)]
pub fn batch_suites(
    checks: &HashMap<String, CheckCommand>,
    context: BatchCadenceContext,
    applicable: Option<&HashSet<String>>,
) -> Vec<String> {
    suites_of(checks, BranchCadence::Batch, context, applicable)
}

#[doc(hidden)]
pub fn carried_head_suites(
    checks: &HashMap<String, CheckCommand>,
    applicable: Option<&HashSet<String>>,
) -> Vec<String> {
    suites_of(
        checks,
        BranchCadence::Write,
        BatchCadenceContext::default(),
        applicable,
    )
}

async fn job_ships_a_pr(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT recipe_node_id, execution_id FROM jobs WHERE id = ?1",
                    (job_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(false);
            };
            let (Some(node_id), Some(execution_id)) = (row.opt_text(0)?, row.opt_text(1)?) else {
                return cairn_db::db_records::is_branch_carrier_conn(conn, &job_id).await;
            };
            crate::execution::jobs::node_ships_a_pr_conn(conn, &node_id, &execution_id).await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug)]
pub enum Armed {
    NotShipping,
    Batched,
    NoHead(String),
    Wave {
        head: String,
        filed: Vec<FiledRequest>,
        superseded: Vec<String>,
        already: Vec<String>,
        kept: Vec<String>,
        owed: Vec<FiledRequest>,
    },
}

impl Armed {
    fn absorb(&mut self, other: Self) {
        if let (
            Self::Wave {
                filed,
                superseded,
                already,
                kept,
                ..
            },
            Self::Wave {
                filed: more_filed,
                superseded: more_superseded,
                already: more_already,
                kept: more_kept,
                ..
            },
        ) = (self, other)
        {
            filed.extend(more_filed);
            superseded.extend(more_superseded);
            already.extend(more_already);
            kept.extend(more_kept);
        }
    }

    pub fn summary(&self) -> String {
        match self {
            Self::NotShipping => "not armed: the node ships no pull request".into(),
            Self::Batched => "not armed: its pull request waits in a merge batch".into(),
            Self::NoHead(error) => format!("not armed: no readable head ({error})"),
            Self::Wave {
                head,
                filed,
                superseded,
                already,
                kept,
                owed,
            } => {
                let suites = |requests: &[FiledRequest]| {
                    requests
                        .iter()
                        .map(|request| request.suite.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                format!(
                    "at {}: filed [{}], superseded {}, already at this head [{}], kept running \
                     [{}], owed write lanes filed [{}]",
                    short(head),
                    suites(filed),
                    superseded.len(),
                    already.join(", "),
                    kept.join(", "),
                    suites(owed),
                )
            }
        }
    }
}

// WHY: The explicit Send bound breaks the inference cycle: filing can prepare a branch, which files its carried lanes.
pub(crate) type SendFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub fn arm_on_pr_artifact<'a>(
    orch: &'a Orchestrator,
    job_id: &'a str,
) -> SendFuture<'a, Result<Armed, String>> {
    Box::pin(arm(orch, job_id, CheckWhen::Handoff, None))
}

pub(crate) fn arm_at_submission<'a>(
    orch: &'a Orchestrator,
    job_id: &'a str,
    head: &'a str,
) -> SendFuture<'a, Result<Armed, String>> {
    Box::pin(arm(orch, job_id, CheckWhen::Handoff, Some(head)))
}

#[doc(hidden)]
pub fn file_carried_head_lanes<'a>(
    orch: &'a Orchestrator,
    job_id: &'a str,
) -> SendFuture<'a, Result<Armed, String>> {
    Box::pin(arm(orch, job_id, CheckWhen::Write, None))
}

async fn arm(
    orch: &Orchestrator,
    job_id: &str,
    when: CheckWhen,
    at: Option<&str>,
) -> Result<Armed, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    if !job_ships_a_pr(&db, job_id).await? {
        return Ok(Armed::NotShipping);
    }
    if crate::execution::queue::batched::holder_of_job(&db, job_id)
        .await?
        .is_some()
    {
        return Ok(Armed::Batched);
    }
    let coords = resolve_job_coords(&db, job_id)
        .await?
        .ok_or_else(|| format!("job {job_id} has no node coordinates"))?;
    let head = match at {
        Some(head) => head.to_string(),
        None => match crate::execution::cache::resolve_job_logical_head(orch, job_id).await {
            Ok(head) => head,
            Err(error) => return Ok(Armed::NoHead(error.to_string())),
        },
    };
    let (checks, applicable) = crate::execution::checks_status::declared_and_applicable_at(
        orch, &db, job_id, &coords, &head,
    )
    .await
    .ok_or_else(|| format!("the checks contract at {head} is unreadable"))?;
    if when != CheckWhen::Handoff {
        let suites = carried_head_suites(&checks, applicable.as_ref());
        return file_wave(
            orch,
            &db,
            &coords,
            job_id,
            &head,
            &suites,
            CARRIED,
            Refile::Open,
        )
        .await;
    }
    let context = super::batch_context::batch_cadence_context(orch, job_id).await;
    let suites = handoff_suites(&checks, context, applicable.as_ref());
    let mut armed = file_wave(
        orch,
        &db,
        &coords,
        job_id,
        &head,
        &suites,
        HANDOFF,
        Refile::Open,
    )
    .await?;
    let batch = batch_suites(&checks, context, applicable.as_ref());
    if !batch.is_empty() {
        armed.absorb(
            file_wave(
                orch,
                &db,
                &coords,
                job_id,
                &head,
                &batch,
                BATCH,
                Refile::Open,
            )
            .await?,
        );
    }
    let owed = match crate::execution::checks_status::node_check_statuses(orch, job_id).await {
        Some(statuses) => owed_write_lanes(
            &statuses,
            crate::execution::checks_status::wave_cadence(orch, job_id),
        ),
        None => Vec::new(),
    };
    if owed.is_empty() {
        return Ok(armed);
    }
    if let Armed::Wave {
        filed, superseded, ..
    } = file_wave(
        orch,
        &db,
        &coords,
        job_id,
        &head,
        &owed,
        CARRIED,
        Refile::Recorded,
    )
    .await?
    {
        if let Armed::Wave {
            owed,
            superseded: all,
            ..
        } = &mut armed
        {
            *owed = filed;
            all.extend(superseded);
        }
    }
    Ok(armed)
}

#[doc(hidden)]
pub fn owed_write_lanes(
    statuses: &[cairn_checks::status::lane::NodeCheckStatus],
    cadence: cairn_checks::status::lane::WaveCadence,
) -> Vec<String> {
    use cairn_checks::status::lane::lane_existence;
    use cairn_checks::verdict::LaneExistence;
    let mut names: Vec<String> = statuses
        .iter()
        .filter(|status| {
            status.when == CheckWhen::Write.as_str()
                && lane_existence(status, cadence) == Some(LaneExistence::Absent)
        })
        .map(|status| status.name.clone())
        .collect();
    names.sort();
    names
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Refile {
    Open,
    Recorded,
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum SuitePlan<'a> {
    AlreadyAtHead,
    Keep {
        running: &'a CheckRequestRow,
        supersede: Vec<&'a CheckRequestRow>,
    },
    File {
        supersede: Vec<&'a CheckRequestRow>,
    },
}

#[doc(hidden)]
pub fn plan_suite<'a>(
    rows: &'a [CheckRequestRow],
    suite: &str,
    head: &str,
    refile: Refile,
    inputs_changed: impl Fn(&str) -> bool,
) -> SuitePlan<'a> {
    let mut of_suite = rows.iter().filter(|row| row.suite == suite);
    if of_suite.clone().next().is_some_and(|newest| {
        newest.commit_sha.as_deref() == Some(head)
            && (newest.is_open() || (refile == Refile::Open && newest.state == "recorded"))
    }) {
        return SuitePlan::AlreadyAtHead;
    }
    let (unchanged, supersede): (Vec<_>, Vec<_>) = of_suite
        .by_ref()
        .filter(|row| row.is_open() && row.commit_sha.as_deref() != Some(head))
        .partition(|row| {
            row.commit_sha
                .as_deref()
                .is_some_and(|commit| !inputs_changed(commit))
        });
    match unchanged.first().copied() {
        Some(running) => SuitePlan::Keep { running, supersede },
        None => SuitePlan::File { supersede },
    }
}

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct Carries {
    pub unchanged: HashSet<String>,
    pub all: HashSet<String>,
}

impl Carries {
    async fn read(db: &LocalDb, coords: &JobCoords, head: &str) -> Result<Self, String> {
        use crate::execution::review_verdicts::{
            carried_predecessors, proven_unchanged_predecessors,
        };
        let (project, branch) = (&coords.project_id, &coords.branch);
        let heads = |steps: Vec<crate::execution::review_verdicts::ReplayPredecessor>| {
            steps.into_iter().map(|step| step.head).collect()
        };
        Ok(Self {
            unchanged: heads(proven_unchanged_predecessors(db, project, branch, head).await?),
            all: heads(carried_predecessors(db, project, branch, head).await?),
        })
    }
}

#[doc(hidden)]
pub fn plan_batch_suite<'a>(
    rows: &'a [CheckRequestRow],
    suite: &str,
    head: &str,
    carries: &Carries,
) -> SuitePlan<'a> {
    let answered = rows
        .iter()
        .filter(|row| row.suite == suite)
        .find(|row| {
            row.commit_sha
                .as_deref()
                .is_some_and(|commit| commit == head || carries.unchanged.contains(commit))
        })
        .is_some_and(|newest| newest.state == "recorded");
    if answered {
        return SuitePlan::AlreadyAtHead;
    }
    let mut plan = plan_suite(rows, suite, head, Refile::Open, |commit| {
        !carries.unchanged.contains(commit)
    });
    if let SuitePlan::Keep { supersede, .. } | SuitePlan::File { supersede } = &mut plan {
        supersede.retain(|row| {
            row.commit_sha
                .as_deref()
                .is_none_or(|commit| !carries.all.contains(commit))
        });
    }
    plan
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn file_wave(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    coords: &JobCoords,
    job_id: &str,
    head: &str,
    suites: &[String],
    cadence: &'static str,
    refile: Refile,
) -> Result<Armed, String> {
    let earlier = requests::requests_of_cadence(db, job_id, cadence, 200).await?;
    let carries = if cadence == BATCH {
        Some(Carries::read(db, coords, head).await?)
    } else {
        None
    };
    let mut changed_since: HashMap<String, Option<HashSet<String>>> = HashMap::new();
    for row in earlier
        .iter()
        .filter(|row| carries.is_none() && row.is_open())
    {
        let Some(commit) = row.commit_sha.as_deref().filter(|commit| *commit != head) else {
            continue;
        };
        if !changed_since.contains_key(commit) {
            let changed =
                crate::execution::checks_status::applicable_names_at(orch, coords, head, commit)
                    .await;
            changed_since.insert(commit.to_string(), changed);
        }
    }
    let inputs_changed = |suite: &str, commit: &str| {
        changed_since
            .get(commit)
            .and_then(Option::as_ref)
            .is_none_or(|changed| changed.contains(suite))
    };
    let selection = if cadence == BATCH {
        cairn_fleet::check_declaration::RequestedSelection::Full
    } else {
        cairn_fleet::check_declaration::RequestedSelection::Related
    };
    let requester = requester_label(cadence, &home_of(coords));
    let by = format!("the newer lane at {} that superseded it", short(head));
    let (mut filed, mut superseded, mut already, mut kept) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for suite in suites {
        let plan = match &carries {
            Some(carries) => plan_batch_suite(&earlier, suite, head, carries),
            None => plan_suite(&earlier, suite, head, refile, |commit| {
                inputs_changed(suite, commit)
            }),
        };
        let supersede = match plan {
            SuitePlan::AlreadyAtHead => {
                already.push(suite.clone());
                continue;
            }
            SuitePlan::Keep { running, supersede } => {
                log::debug!(
                    "{cadence} {suite} at {}: kept {}, whose inputs are unchanged",
                    short(head),
                    running.id
                );
                kept.push(suite.clone());
                supersede
            }
            SuitePlan::File { supersede } => {
                filed.push(
                    requests::file_check_request(
                        orch,
                        CheckRequestSpec {
                            consumer: cairn_checks::run::batch::CheckConsumer::Requested,
                            priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
                            project_id: coords.project_id.clone(),
                            project_key: coords.project_key.clone(),
                            suite: suite.clone(),
                            revision: Some(head.to_string()),
                            subject_job_id: job_id.to_string(),
                            placement: None,
                            retry: false,
                            requester_ref: requester.clone(),
                            requester_job_id: Some(job_id.to_string()),
                            cadence: Some(cadence),
                            selection,
                            paced_origin: false,
                        },
                    )
                    .await?,
                );
                supersede
            }
        };
        for older in supersede {
            let cancelled = requests::cancel_check_request(
                orch,
                db,
                older,
                &by,
                cairn_fleet::execution_lifetime::CancelCause::Superseded,
            )
            .await;
            match cancelled {
                Ok(_) => superseded.push(older.id.clone()),
                Err(error) => log::debug!("supersede {}: {error}", older.id),
            }
        }
    }
    orch.node_check_status_cache
        .invalidate(job_id, "handoff-cadence lanes filed");
    Ok(Armed::Wave {
        head: head.to_string(),
        filed,
        superseded,
        already,
        kept,
        owed: Vec::new(),
    })
}

pub(crate) async fn cancel_for_issue(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
    resolution: crate::transitions::Resolution,
) -> Result<(), String> {
    let rows = requests::open_cadence_requests_of_issue(db, issue_id)
        .await
        .map_err(|error| {
            log::warn!("resolution of issue {issue_id}: {error}");
            format!("open handoff checks are unreadable: {error}")
        })?;
    let mut failed = Vec::new();
    for row in rows {
        if let Err(error) = requests::cancel_check_request(
            orch,
            db,
            &row,
            "the resolution of its pull request",
            crate::fleet::resolution_cancel_cause(resolution),
        )
        .await
        {
            log::debug!("resolution of issue {issue_id}: {error}");
            failed.push(format!("{}: {error}", row.id));
        }
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "handoff checks not cancelled: {}",
            failed.join(", ")
        ))
    }
}

// WHY: Box delivery so request drivers do not carry its future state inline.
pub(crate) fn on_settled<'a>(
    orch: &'a Orchestrator,
    row: &'a CheckRequestRow,
    answer: &'a CheckRequestAnswer,
) -> SendFuture<'a, ()> {
    Box::pin(async move {
        let submission = is_submission_cadence(row.cadence.as_deref());
        if !submission && row.cadence.as_deref() != Some(CARRIED) {
            return;
        }
        let Some(job_id) = row.requester_job_id.as_deref() else {
            return;
        };
        orch.node_check_status_cache
            .invalidate(job_id, "handoff-cadence lane settled");
        let wake = if submission {
            deliver(orch, job_id, row, answer)
                .await
                .unwrap_or_else(|error| {
                    log::warn!("handoff lane {} of job {job_id}: {error}", row.id);
                    None
                })
        } else {
            None
        };
        // WHY: The nudge can resume the builder, and a live builder turn makes its issue unsettled,
        // which would withhold the reviewer's notice until that turn ends.
        if let Err(error) = tell_watchers(orch, job_id).await {
            log::warn!(
                "handoff lane {} of job {job_id}: watchers not told: {error}",
                row.id
            );
        }
        if wake == Some(cairn_attention::push::Wake::Wake) {
            if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
                orch,
                job_id,
                crate::messages::queued::DeliveryUrgency::Steer,
            ) {
                log::warn!(
                    "handoff lane {}: wake for job {job_id} failed: {error}",
                    row.id
                );
            }
        }
    })
}

async fn tell_watchers(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    if requests::job_has_open_handoff_lanes(&db, job_id).await? {
        return Ok(());
    }
    if let Some(issue_id) = crate::execution::checks_turn_end::issue_id_for_job(&db, job_id).await {
        crate::orchestrator::lifecycle::evaluate_review_readiness(orch, &issue_id).await;
    }
    crate::orchestrator::wakes::route_checks_settled_edge(orch, job_id).await
}

// WHY: Process-local on purpose. A restart files every current submission again, and until then a
// submission counts as filed only where its own head holds a settled lane for every suite.
static FILED_SUBMISSIONS: LazyLock<Mutex<HashMap<String, String>>> =
    LazyLock::new(Default::default);

pub(crate) fn note_submission_filed(job_id: &str, submission_id: &str) {
    FILED_SUBMISSIONS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(job_id.to_string(), submission_id.to_string());
}

fn submission_filed(job_id: &str, submission_id: &str) -> bool {
    FILED_SUBMISSIONS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(job_id)
        .is_some_and(|filed| filed == submission_id)
}

pub(crate) async fn lanes_outstanding(
    orch: &Orchestrator,
    db: &LocalDb,
    coords: &JobCoords,
    job_id: &str,
    head: &str,
    submission_id: Option<&str>,
) -> Result<bool, String> {
    // WHY: Read before the open lanes: filing opens every lane it owes before it is noted, so the
    // reverse order could miss lanes opened between the two reads.
    let filed = submission_id.is_none_or(|submission| submission_filed(job_id, submission));
    if requests::job_has_open_handoff_lanes(db, job_id).await? {
        return Ok(true);
    }
    if filed {
        return Ok(false);
    }
    let Some((checks, applicable)) =
        crate::execution::checks_status::declared_and_applicable_at(orch, db, job_id, coords, head)
            .await
    else {
        return Ok(false);
    };
    let context = super::batch_context::batch_cadence_context(orch, job_id).await;
    let applicable = applicable.as_ref();
    for (cadence, suites) in [
        (HANDOFF, handoff_suites(&checks, context, applicable)),
        (BATCH, batch_suites(&checks, context, applicable)),
    ] {
        if suites.is_empty() {
            continue;
        }
        let rows = requests::requests_of_cadence(db, job_id, cadence, 200).await?;
        if suites
            .iter()
            .any(|suite| !settled_at_head(&rows, suite, head))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[doc(hidden)]
pub fn settled_at_head(rows: &[CheckRequestRow], suite: &str, head: &str) -> bool {
    rows.iter()
        .find(|row| row.suite == suite)
        .is_some_and(|row| !row.is_open() && row.commit_sha.as_deref() == Some(head))
}

async fn deliver(
    orch: &Orchestrator,
    job_id: &str,
    row: &CheckRequestRow,
    answer: &CheckRequestAnswer,
) -> Result<Option<cairn_attention::push::Wake>, String> {
    let CheckRequestAnswer::Complete { result } = answer else {
        return Ok(None);
    };
    if row.cancel_requested_by.is_some()
        || result.no_verdict.is_some()
        || result.placement_unmet.is_some()
    {
        return Ok(None);
    }
    let db = requests::request_db(orch, &row.project_id).await?;
    if crate::messages::delivery::is_branch_carrier(&db, job_id).await? {
        return Ok(None);
    }
    let Some(coords) = resolve_job_coords(&db, job_id).await? else {
        return Ok(None);
    };
    let entry = {
        let (db, project, suite, input) = (
            db.clone(),
            row.project_id.clone(),
            row.suite.clone(),
            result.input_hash.clone(),
        );
        tokio::task::spawn_blocking(move || {
            crate::execution::cache::get_check_result(db, &project, &suite, &input)
        })
        .await
        .map_err(|error| error.to_string())??
    };
    let outcome = outcome_of(&row.suite, result, entry);
    crate::execution::checks_turn_end::deliver_handoff_outcome(
        &db,
        job_id,
        &checks_uri_for_job(&coords),
        &row.suite,
        &result.tree_hash,
        outcome,
    )
    .await
}

fn outcome_of(
    suite: &str,
    result: &cairn_checks::run::result::ManualConfiguredCheckResult,
    entry: Option<crate::execution::cache::CheckResultCacheEntry>,
) -> cairn_checks::outcome::CheckOutcome {
    let parsed = entry
        .as_ref()
        .and_then(|entry| entry.target_results_json.as_deref())
        .and_then(|json| serde_json::from_str(json).ok());
    cairn_checks::outcome::CheckOutcome {
        consumer_guard: None,
        cancelled: None,
        left_running: None,
        name: suite.to_string(),
        passed: result.passed,
        exit_code: result.exit_code,
        failure_kind: None,
        parsed,
        output_tail: result.output_tail.clone(),
        cached: result.disposition == "cached",
        duration_ms: entry.as_ref().map(|entry| entry.duration_ms).unwrap_or(0),
        suppressed_after: None,
        recorded: None,
        not_recorded: result.not_recorded.clone(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct HandoffStanding {
    pub commit: Option<String>,
    pub open: bool,
    pub uri: String,
    pub words: String,
}

#[derive(Debug, Clone, Default)]
#[doc(hidden)]
pub struct HandoffLanes {
    pub head: String,
    pub context: BatchCadenceContext,
    pub latest: HashMap<String, HandoffStanding>,
}

pub(crate) async fn handoff_lanes(
    db: &LocalDb,
    coords: &JobCoords,
    job_id: &str,
    head: &str,
    context: BatchCadenceContext,
) -> HandoffLanes {
    let cadences: &[&str] = if context.batched_merge_enabled && context.is_batch_issue {
        &[BATCH, HANDOFF]
    } else {
        &[HANDOFF]
    };
    let mut rows = Vec::new();
    for cadence in cadences {
        rows.extend(
            requests::requests_of_cadence(db, job_id, cadence, 200)
                .await
                .inspect_err(|error| log::debug!("{cadence} lanes of {job_id}: {error}"))
                .unwrap_or_default(),
        );
    }
    let mut latest = HashMap::new();
    for row in rows {
        latest
            .entry(row.suite.clone())
            .or_insert_with(|| HandoffStanding {
                commit: row.commit_sha.clone(),
                open: row.is_open(),
                uri: row.uri(&coords.project_key),
                words: match CheckRequestAnswer::of_settled(&row) {
                    Some(answer) if !row.is_open() => requests::verdict_words(&answer),
                    _ => requests::standing(&row),
                },
            });
    }
    HandoffLanes {
        head: head.to_string(),
        context,
        latest,
    }
}

pub(crate) const MEMBER_BATCH_NOTICE: &str =
    "runs on the batch pull request, not on this branch; a check request answers it here";

pub(crate) fn lane_notice(
    name: &str,
    cadence: &str,
    standing: Option<&HandoffStanding>,
    head: &str,
) -> String {
    match standing {
        None => format!(
            "runs at handoff: one lane is filed when this node writes its PR artifact; a check \
             request runs it sooner: append {{suite:\"{name}\"}} to cairn:~/checks"
        ),
        Some(standing) => {
            let at = standing
                .commit
                .as_deref()
                .map(short)
                .unwrap_or("an unresolved head");
            if standing.commit.as_deref() == Some(head) {
                if standing.open {
                    format!(
                        "{cadence} lane at {at}: {} ({})",
                        standing.words, standing.uri
                    )
                } else {
                    format!("{cadence} at {at}: {} ({})", standing.words, standing.uri)
                }
            } else {
                let there = if standing.open {
                    format!("its lane there is {}", standing.words)
                } else {
                    format!("there: {}", standing.words)
                };
                format!(
                    "not checked since handoff at {at} ({there}, {}); it runs again on the next \
                     PR-artifact write or on request",
                    standing.uri
                )
            }
        }
    }
}
