//! Learning a stewarded PR's state from GitHub without blocking a reader.
//!
//! Reading an issue that stewards an upstream PR starts at most one refresh a
//! minute per PR, off the read path and inside the GitHub read's deadline; the
//! read itself renders the last observed state and its observation time and
//! never waits. A refresh that sees the PR merged resolves the issue `done`,
//! and one that sees it closed resolves it `closed`, through the system's own
//! resolution door.
//!
//! Each round's resolution is its own settlement row, keyed by the round (the
//! execution its reservation promoted), with GitHub's observation (state,
//! merge commit, GitHub's merged or closed time, and when Cairn saw it)
//! snapshotted as its evidence. It is written as an intent before the issue
//! is resolved, and only while the contribution still names that round as
//! its steward's, then held by a resolution attempt of this process while the
//! attempt holds the issue's resolution hold; the write that resolves the
//! issue applies it ([`apply_cairn_resolution_conn`]). So the settlement is
//! applied exactly when Cairn's own resolution happened, whenever the daemon
//! stops: an intent left pending is completed by the next refresh while its
//! issue is unresolved, and dropped when someone else resolved the issue
//! meanwhile. A steward that is `failed` when the PR settles is left as it is
//! and recorded so, and its filer is told.
//!
//! Finishing a pending settlement and telling an untold filer need no GitHub
//! read, so three parties do both, of any round: every refresh, before
//! anything else depends on GitHub; a filing whose claim a pending
//! settlement refuses, which then claims once more ([`claim_for_filing`]);
//! and a sweep once startup recovery is done ([`spawn_owed_settlements`]),
//! which covers every intent and notice a stopped process left. A notice is
//! keyed by its settlement, so a repeat is never delivered twice. The store
//! still refuses to reserve the PR while a settlement is pending, and a new
//! round never writes an earlier round's settlement, so a PR reopened
//! upstream and filed again keeps its earlier settlement and notice, and its
//! next settlement resolves its new steward and tells that filer. A completed round is never a resolution: between
//! rounds the issue reads `complete` and the PR stays open. A refresh that
//! sees the PR's head at an `unconfirmed` update's pushed head settles that
//! update `done`.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use cairn_db::storage::upstream_contributions::{
    self as store, ContributionRow, ContributionSettlement, ContributionState,
};

use super::github;
use crate::github::cli::UpstreamRepo;
use crate::orchestrator::Orchestrator;
use crate::storage::{DbResult, LocalDb, TrackedConnection};
use crate::transitions::Resolution;

/// The least time between two refreshes of one PR.
pub const REFRESH_INTERVAL: Duration = Duration::from_secs(60);

static LAST_REFRESH: LazyLock<Mutex<HashMap<String, Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Whether a refresh of `contribution_id` may start at `now`, recording it
/// when it may.
fn due(contribution_id: &str, now: Instant) -> bool {
    let mut last = LAST_REFRESH.lock().unwrap_or_else(|e| e.into_inner());
    match last.get(contribution_id) {
        Some(at) if now.saturating_duration_since(*at) < REFRESH_INTERVAL => false,
        _ => {
            last.insert(contribution_id.to_string(), now);
            true
        }
    }
}

/// Start a refresh of `row`'s PR unless one started within the last minute.
/// Returns at once; the refresh runs on a counted task.
pub fn spawn_refresh(orch: &Orchestrator, row: &ContributionRow) {
    if row.pr_number.is_none() || !due(&row.id, Instant::now()) {
        return;
    }
    let orch = orch.clone();
    let row = row.clone();
    cairn_common::task::spawn(async move {
        if let Err(error) = refresh(&orch, &row).await {
            log::warn!(
                "upstream contribution {}#{:?} was not refreshed: {error}",
                row.upstream_full_name,
                row.pr_number
            );
        }
    });
}

async fn owning_db(orch: &Orchestrator, row: &ContributionRow) -> std::sync::Arc<LocalDb> {
    match row.filing_issue_id.as_deref() {
        Some(issue_id) => crate::issues::crud::owning_db_for_issue(&orch.db, issue_id)
            .await
            .unwrap_or_else(|_| orch.db.local.clone()),
        None => orch.db.local.clone(),
    }
}

async fn refresh(orch: &Orchestrator, row: &ContributionRow) -> Result<(), String> {
    let db = owning_db(orch, row).await;
    // Already observed settled: only a resolution or a notice that did not
    // land is left.
    let observed = if row.state.is_settled() {
        Ok(row.state)
    } else {
        observe(&db, row).await
    };
    // A pending settlement or an untold filer needs no GitHub read, so a
    // failed read still settles them.
    let state = observed.as_ref().copied().unwrap_or(row.state);
    settle(&OrchSteward { orch, db: &db }, &db, row, state).await?;
    observed.map(|_| ())
}

/// Read the PR from GitHub and record what it shows.
async fn observe(db: &LocalDb, row: &ContributionRow) -> Result<ContributionState, String> {
    let number = row.pr_number.ok_or("the contribution has no PR number")?;
    let upstream = UpstreamRepo::new(&row.upstream_full_name)?;
    // Stamped before the read, so this observation is older than any a
    // filing makes after it, and never overwrites one.
    let observed_at_ms = chrono::Utc::now().timestamp_millis();
    let pr = github::read_pr(&upstream, number)
        .await
        .map_err(|error| error.sentence(&row.upstream_full_name, number))?;
    let state = ContributionState::parse(&pr.state).map_err(|error| error.to_string())?;
    // A push GitHub had not shown when it was made is confirmed once the
    // PR's head is that push's head.
    store::confirm_update(db, &row.id, &pr.head_sha)
        .await
        .map_err(|error| error.to_string())?;
    store::observe_state(
        db,
        &row.id,
        state,
        pr.merge_commit_sha.as_deref(),
        pr.settled_at.as_deref(),
        observed_at_ms,
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(state)
}

/// The issue status an upstream PR's settled state resolves its steward to.
pub fn resolution_for(state: ContributionState) -> Option<&'static str> {
    match state {
        ContributionState::Merged => Some("done"),
        ContributionState::Closed => Some("closed"),
        ContributionState::Draft | ContributionState::Open => None,
    }
}

/// GitHub's observation, as the evidence the resolution carries.
pub fn observation_sentence(row: &ContributionRow, evidence: &ContributionSettlement) -> String {
    let pr = format!(
        "{}#{}",
        row.upstream_full_name,
        row.pr_number.unwrap_or_default()
    );
    let when = crate::clock::stamp(evidence.observed_at_ms / 1_000)
        .unwrap_or_else(|| "an unknown time".to_string());
    let at = evidence
        .settled_at
        .as_deref()
        .map(|at| format!(" at {at}"))
        .unwrap_or_default();
    match (evidence.state, evidence.merged_sha.as_deref()) {
        (ContributionState::Merged, Some(sha)) => {
            format!("GitHub reports {pr} merged as {sha}{at} (observed {when}).")
        }
        (state, _) => format!(
            "GitHub reports {pr} {}{at} (observed {when}).",
            state.as_str()
        ),
    }
}

/// The resolution attempts this process has under way. An intent is applied
/// only by the resolving write of an attempt still in this set, so an intent
/// whose attempt ended, here or in a process that stopped, is never applied by
/// a resolution someone else makes.
static ATTEMPTS: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

/// One resolution attempt: live from [`Attempt::begin`] until dropped.
struct Attempt {
    holder: String,
}

impl Attempt {
    fn begin() -> Self {
        let holder = uuid::Uuid::new_v4().to_string();
        ATTEMPTS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(holder.clone());
        Self { holder }
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        ATTEMPTS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.holder);
    }
}

fn attempt_is_live(holder: &str) -> bool {
    ATTEMPTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains(holder)
}

/// Apply, in the write that resolves `issue_id` to `resolution`, every
/// contribution settlement intent on it that a live attempt holds for that
/// status. Called by `issues::crud::resolve` when its write crosses the issue
/// into a terminal status; for an issue no attempt is resolving it is one
/// indexed lookup that finds nothing.
pub(crate) async fn apply_cairn_resolution_conn(
    conn: &TrackedConnection,
    issue_id: &str,
    resolution: Resolution,
    at_ms: i64,
) -> DbResult<()> {
    let status = match resolution {
        Resolution::Done => "done",
        Resolution::Closed => "closed",
        Resolution::Merged => return Ok(()),
    };
    for intent in store::held_intents_conn(conn, issue_id).await? {
        if intent.status == status && attempt_is_live(&intent.holder) {
            // The intent was read in this write transaction, held by
            // `holder` and unapplied, and only the live attempt `holder`
            // changes it, so this applies it. Were it ever not to, the
            // issue must not resolve without its settlement: the attempt
            // would release the intent and the next finish would drop it as
            // someone else's resolution, losing Cairn's record and the
            // filer's notice. Failing rolls the resolving write back and
            // leaves the intent pending.
            if !store::apply_settlement_conn(conn, &intent.settlement_id, &intent.holder, at_ms)
                .await?
            {
                return Err(cairn_db::storage::DbError::internal(format!(
                    "upstream contribution settlement {} was not applied by the write \
                     resolving {issue_id}",
                    intent.settlement_id
                )));
            }
        }
    }
    Ok(())
}

/// Where a steward stands when its PR settles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// Open: Cairn resolves it.
    Unresolved,
    /// Its work failed: Cairn leaves it and tells its filer.
    Failed,
    /// Merged, closed or done already.
    Resolved,
}

/// What resolving a settled PR's steward does outside the contribution
/// record: hold, read and resolve the issue, and tell its filer.
trait Steward {
    type Hold;
    /// The issue's resolution hold: no other resolution of the issue in this
    /// process runs until it is dropped.
    async fn hold(&self, issue_id: &str) -> Result<Self::Hold, String>;
    async fn standing(&self, issue_id: &str) -> Result<Standing, String>;
    /// Resolve the issue to `status` under `hold`, through the system's own
    /// resolution.
    async fn resolve(&self, hold: &Self::Hold, issue_id: &str, status: &str) -> Result<(), String>;
    /// Tell the filer of `issue_id` what Cairn did (`status`, a resolution or
    /// [`store::LEFT_UNRESOLVED`]), with `observation` as the evidence. An
    /// issue with no filer is told no one.
    async fn tell_filer(
        &self,
        issue_id: &str,
        status: &str,
        observation: &str,
        key: &str,
    ) -> Result<(), String>;
}

struct OrchSteward<'a> {
    orch: &'a Orchestrator,
    db: &'a LocalDb,
}

impl Steward for OrchSteward<'_> {
    type Hold = crate::issues::crud::IssueResolutionGuard;

    async fn hold(&self, issue_id: &str) -> Result<Self::Hold, String> {
        let db = crate::issues::crud::owning_db_for_issue(&self.orch.db, issue_id)
            .await
            .map_err(|error| error.to_string())?;
        Ok(crate::issues::crud::lock_resolution(&db, issue_id).await)
    }

    async fn standing(&self, issue_id: &str) -> Result<Standing, String> {
        let issue =
            crate::orchestrator::attention::read_issue_for_attention(self.db, issue_id).await?;
        Ok(match issue.status {
            crate::models::IssueStatus::Failed => Standing::Failed,
            status if status.is_terminal() => Standing::Resolved,
            _ => Standing::Unresolved,
        })
    }

    async fn resolve(&self, hold: &Self::Hold, issue_id: &str, status: &str) -> Result<(), String> {
        crate::issues::status::resolve_status_held(
            self.orch,
            issue_id,
            status,
            crate::issues::status::ResolutionActor::System,
            hold,
        )
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
    }

    async fn tell_filer(
        &self,
        issue_id: &str,
        status: &str,
        observation: &str,
        key: &str,
    ) -> Result<(), String> {
        let issue =
            crate::orchestrator::attention::read_issue_for_attention(self.db, issue_id).await?;
        let issue_uri = issue.issue_uri();
        let Some(filer) =
            crate::orchestrator::wakes::coordinating_job_for_child_issue(self.db, &issue_uri)
                .await?
        else {
            return Ok(());
        };
        let evidence = if status == store::LEFT_UNRESOLVED {
            format!(
                "{observation} {issue_uri}, which stewarded it, had failed; Cairn left its \
                 status as it is."
            )
        } else {
            format!("{observation} Cairn resolved {issue_uri}, which stewarded it, {status}.")
        };
        let orch = self.orch.clone();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || {
            crate::messages::delivery::queue_system_direct_once_to_job(
                &orch,
                &filer,
                &evidence,
                crate::messages::queued::DeliveryUrgency::Passive,
                &key,
            )
        })
        .await
        .map_err(|error| error.to_string())?
    }
}

/// Settle the PR's rounds: when upstream has settled the PR (`state`),
/// resolve its current round's steward once; then finish every settlement
/// still pending, of any round; then tell every filer not yet told, of any
/// round, once each.
async fn settle<S: Steward>(
    steward: &S,
    db: &LocalDb,
    row: &ContributionRow,
    state: ContributionState,
) -> Result<(), String> {
    if resolution_for(state).is_some() {
        resolve_round(steward, db, row).await?;
    }
    finish_pending(steward, db, row).await?;
    tell_filers(steward, db, row).await
}

fn db_error(error: cairn_db::storage::DbError) -> String {
    error.to_string()
}

/// Resolve the current round's steward under its resolution hold: write the
/// round's settlement as an intent and finish it. A round already settled is
/// left; one whose steward someone else resolved first records nothing.
async fn resolve_round<S: Steward>(
    steward: &S,
    db: &LocalDb,
    row: &ContributionRow,
) -> Result<(), String> {
    // `row` was read before the GitHub read; a filing may have moved the
    // steward since, and a reservation is never the steward.
    let Some(round) = store::settled_round(db, &row.id).await.map_err(db_error)? else {
        return Ok(());
    };
    let applied = |settlement: &Option<ContributionSettlement>| {
        settlement
            .as_ref()
            .is_some_and(|settlement| settlement.applied_at_ms.is_some())
    };
    let existing = store::round_settlement(db, &row.id, &round.round_execution_id)
        .await
        .map_err(db_error)?;
    if applied(&existing) {
        return Ok(());
    }
    let hold = steward.hold(&round.steward).await?;
    // A concurrent refresh may have settled it while this one waited.
    let existing = store::round_settlement(db, &row.id, &round.round_execution_id)
        .await
        .map_err(db_error)?;
    if applied(&existing) {
        return Ok(());
    }
    if existing.is_none() && steward.standing(&round.steward).await? == Standing::Resolved {
        // Resolved by someone else before Cairn meant to: nothing to record.
        return Ok(());
    }
    let now = chrono::Utc::now().timestamp_millis();
    let Some(settlement) = store::open_settlement(db, &round, now)
        .await
        .map_err(db_error)?
    else {
        // The PR reopened, or a later round owns it, since the round was
        // read: nothing was written, and that round settles itself.
        return Ok(());
    };
    finish_held(steward, db, &hold, &settlement.id).await
}

/// Finish every pending settlement of the PR, of any round: an intent whose
/// attempt failed or whose daemon stopped before its issue resolved.
async fn finish_pending<S: Steward>(
    steward: &S,
    db: &LocalDb,
    row: &ContributionRow,
) -> Result<(), String> {
    for settlement in store::pending_settlements(db, &row.id)
        .await
        .map_err(db_error)?
    {
        let hold = steward.hold(&settlement.issue_id).await?;
        finish_held(steward, db, &hold, &settlement.id).await?;
    }
    Ok(())
}

/// Finish the intent `settlement_id` under its issue's resolution `hold`.
/// Cairn resolves an unresolved issue, and its resolving write applies the
/// intent; an issue someone else resolved has its intent dropped, since
/// Cairn's resolution never applied it; a failed issue is left and recorded
/// so. A write that changes no row means the settlement was applied or
/// dropped since it was read, which is only another process finishing it,
/// and what that left stands: its filer is told from it.
async fn finish_held<S: Steward>(
    steward: &S,
    db: &LocalDb,
    hold: &S::Hold,
    settlement_id: &str,
) -> Result<(), String> {
    let Some(settlement) = store::settlement(db, settlement_id)
        .await
        .map_err(db_error)?
    else {
        return Ok(());
    };
    if settlement.applied_at_ms.is_some() {
        return Ok(());
    }
    let finished_elsewhere = || {
        log::info!(
            "upstream contribution settlement {settlement_id} was finished by another refresh"
        );
        Ok(())
    };
    match steward.standing(&settlement.issue_id).await? {
        Standing::Resolved => {
            if !store::abandon_settlement(db, settlement_id)
                .await
                .map_err(db_error)?
            {
                return finished_elsewhere();
            }
            return Ok(());
        }
        Standing::Failed => {
            let now = chrono::Utc::now().timestamp_millis();
            if !store::record_left_unresolved(db, settlement_id, now)
                .await
                .map_err(db_error)?
            {
                return finished_elsewhere();
            }
            return Ok(());
        }
        Standing::Unresolved => {}
    }
    let attempt = Attempt::begin();
    if !store::take_settlement(db, settlement_id, &attempt.holder)
        .await
        .map_err(db_error)?
    {
        return finished_elsewhere();
    }
    let resolved = steward
        .resolve(hold, &settlement.issue_id, &settlement.status)
        .await;
    if let Err(error) = store::release_settlement(db, settlement_id, &attempt.holder).await {
        // Inert once the attempt ends below: no later write applies it.
        log::warn!("the settlement intent {settlement_id} was not released: {error}");
    }
    drop(attempt);
    resolved
}

/// How a filing's claim came out once the settlements refusing it were
/// finished.
#[derive(Debug)]
pub(crate) enum ClaimOutcome {
    /// The store's answer, after finishing any pending settlement that
    /// refused the first claim; `unfinished` says why finishing failed.
    Claimed {
        claim: store::Claim,
        unfinished: Option<String>,
    },
    /// Finishing an earlier round's settlement resolved the filing issue
    /// itself to `status`. An execution filed on a resolved issue never
    /// starts, so nothing was claimed.
    FilingIssueResolved { status: String },
}

/// Claim `pr` for `execution_id` on the filing's database, finishing what
/// refuses it: see [`claim_round`].
pub(crate) async fn claim_for_filing(
    orch: &Orchestrator,
    db: &LocalDb,
    pr: &store::ImportedPr,
    execution_id: &str,
) -> Result<ClaimOutcome, String> {
    claim_round(&OrchSteward { orch, db }, db, pr, execution_id).await
}

/// Claim `pr` for `execution_id`. A claim refused by a pending settlement
/// finishes the PR's pending settlements here, which needs no GitHub read,
/// and claims once more; a second refusal is returned as it is. The stored
/// state is not re-resolved: the filer has just read the PR open, which is
/// newer than any settled state on the row. Every call then tells the untold
/// filers of the PR's applied settlements, of any round; a notice that fails
/// is logged and left for the next filing, read or boot.
async fn claim_round<S: Steward>(
    steward: &S,
    db: &LocalDb,
    pr: &store::ImportedPr,
    execution_id: &str,
) -> Result<ClaimOutcome, String> {
    let claim = store::claim(db, pr, execution_id).await.map_err(db_error)?;
    // `pr.id` names the row only when the claim created it.
    let row = store::find_by_pr(db, &pr.project_id, &pr.upstream_full_name, pr.pr_number)
        .await
        .map_err(db_error);
    let outcome = match (claim, &row) {
        (store::Claim::Settling { .. }, Ok(Some(row))) => {
            finish_then_claim(steward, db, row, pr, execution_id).await?
        }
        (claim @ store::Claim::Settling { .. }, Ok(None)) => ClaimOutcome::Claimed {
            claim,
            unfinished: Some("the contribution's record was not found".into()),
        },
        (claim @ store::Claim::Settling { .. }, Err(error)) => ClaimOutcome::Claimed {
            claim,
            unfinished: Some(error.clone()),
        },
        (claim, _) => ClaimOutcome::Claimed {
            claim,
            unfinished: None,
        },
    };
    if let Ok(Some(row)) = &row {
        if let Err(error) = tell_filers(steward, db, row).await {
            log::warn!(
                "a filing of {}#{} could not tell every filer owed a notice: {error}",
                pr.upstream_full_name,
                pr.pr_number
            );
        }
    }
    Ok(outcome)
}

/// Finish `row`'s pending settlements, each under its own issue's resolution
/// hold, then claim once more, unless finishing resolved the filing issue.
async fn finish_then_claim<S: Steward>(
    steward: &S,
    db: &LocalDb,
    row: &ContributionRow,
    pr: &store::ImportedPr,
    execution_id: &str,
) -> Result<ClaimOutcome, String> {
    let on_filing_issue: Vec<String> = store::pending_settlements(db, &row.id)
        .await
        .map_err(db_error)?
        .into_iter()
        .filter(|settlement| settlement.issue_id == pr.filing_issue_id)
        .map(|settlement| settlement.id)
        .collect();
    let unfinished = finish_pending(steward, db, row).await.err();
    for settlement_id in &on_filing_issue {
        let Some(settlement) = store::settlement(db, settlement_id)
            .await
            .map_err(db_error)?
        else {
            continue;
        };
        if settlement.applied_at_ms.is_some() && settlement.status != store::LEFT_UNRESOLVED {
            return Ok(ClaimOutcome::FilingIssueResolved {
                status: settlement.status,
            });
        }
    }
    let claim = store::claim(db, pr, execution_id).await.map_err(db_error)?;
    Ok(ClaimOutcome::Claimed { claim, unfinished })
}

/// Once startup recovery is done, finish every pending settlement and tell
/// every untold filer, of every PR on every database. Every intent and notice
/// a stopped process left is followed by a boot, so this settles them even
/// when no one files or reads again. No GitHub read; runs on one counted
/// task, and an error is logged and skips only its row or database.
pub fn spawn_owed_settlements(orch: &Orchestrator) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        for db in orch.db.all_dbs().await {
            let owed = match store::owed(&db).await {
                Ok(owed) => owed,
                Err(error) => {
                    log::warn!(
                        "upstream contribution settlements owed at startup were not read: {error}"
                    );
                    continue;
                }
            };
            let steward = OrchSteward {
                orch: &orch,
                db: &db,
            };
            for row in owed {
                if let Err(error) = settle_owed(&steward, &db, &row).await {
                    log::warn!(
                        "upstream contribution {}#{:?} still owes a settlement: {error}",
                        row.upstream_full_name,
                        row.pr_number
                    );
                }
            }
        }
    });
}

/// Finish `row`'s pending settlements and tell its untold filers.
async fn settle_owed<S: Steward>(
    steward: &S,
    db: &LocalDb,
    row: &ContributionRow,
) -> Result<(), String> {
    let finished = finish_pending(steward, db, row).await;
    let told = tell_filers(steward, db, row).await;
    finished.and(told)
}

/// The key of a settlement's notice: one notice per settlement, however
/// often it is sent.
fn notice_key(settlement: &ContributionSettlement) -> String {
    format!("upstream-contribution-settlement:{}", settlement.id)
}

/// Tell the filer of every applied settlement of the PR not yet told, of any
/// round. A notice that fails leaves its settlement untold for the next
/// refresh and does not hold back the others.
async fn tell_filers<S: Steward>(
    steward: &S,
    db: &LocalDb,
    row: &ContributionRow,
) -> Result<(), String> {
    let mut outcome = Ok(());
    for settlement in store::untold_settlements(db, &row.id)
        .await
        .map_err(db_error)?
    {
        let told = steward
            .tell_filer(
                &settlement.issue_id,
                &settlement.status,
                &observation_sentence(row, &settlement),
                &notice_key(&settlement),
            )
            .await;
        if let Err(error) = told {
            outcome = outcome.and(Err(error));
            continue;
        }
        let now = chrono::Utc::now().timestamp_millis();
        if !store::mark_filer_told(db, &settlement.id, now)
            .await
            .map_err(db_error)?
        {
            // A concurrent refresh marked it first; the keyed notice was
            // delivered once.
            log::info!(
                "upstream contribution settlement {} was already marked told",
                settlement.id
            );
        }
    }
    outcome
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};

    use super::*;

    #[test]
    fn a_refresh_runs_at_most_once_a_minute_per_pr() {
        let start = Instant::now();
        assert!(due("refresh-test-a", start));
        assert!(!due("refresh-test-a", start + Duration::from_secs(59)));
        assert!(due("refresh-test-b", start + Duration::from_secs(1)));
        assert!(due("refresh-test-a", start + REFRESH_INTERVAL));
    }

    /// Only upstream's merge or close resolves the steward; an open PR, which
    /// is what a completed round leaves, resolves nothing.
    #[test]
    fn only_a_settled_pr_resolves_its_steward() {
        assert_eq!(resolution_for(ContributionState::Merged), Some("done"));
        assert_eq!(resolution_for(ContributionState::Closed), Some("closed"));
        assert_eq!(resolution_for(ContributionState::Open), None);
        assert_eq!(resolution_for(ContributionState::Draft), None);
    }

    /// The issue and filer, as a refresh sees them. Resolving flips the issue
    /// the way `issues::crud::resolve` does, applying a live attempt's intent
    /// in the resolving write. `stop_after_resolve` makes the next resolution
    /// land and then fail, as a daemon stopping right after it would;
    /// `fail_tells` notices fail before one goes through; `fail_resolve` makes
    /// every resolution fail without resolving. `claim_when_intended`
    /// files a round of the PR the first time the issue's standing is read
    /// while a settlement is pending: between the intent and the resolution.
    struct Fake<'a> {
        db: &'a LocalDb,
        standing: Cell<Standing>,
        resolved: RefCell<Vec<(String, String)>>,
        stop_after_resolve: Cell<bool>,
        fail_tells: Cell<u32>,
        fail_resolve: Cell<bool>,
        told: RefCell<Vec<String>>,
        keys: RefCell<Vec<String>>,
        claim_when_intended: RefCell<Option<(store::ImportedPr, String)>>,
        claims: RefCell<Vec<store::Claim>>,
    }

    impl<'a> Fake<'a> {
        fn new(db: &'a LocalDb) -> Self {
            Self {
                db,
                standing: Cell::new(Standing::Unresolved),
                resolved: RefCell::default(),
                stop_after_resolve: Cell::new(false),
                fail_tells: Cell::new(0),
                fail_resolve: Cell::new(false),
                told: RefCell::default(),
                keys: RefCell::default(),
                claim_when_intended: RefCell::default(),
                claims: RefCell::default(),
            }
        }

        /// Someone else resolves the issue: the same resolving write, made by
        /// no attempt of Cairn's.
        async fn resolved_by_someone_else(&self, issue_id: &str, status: &str) {
            flip(self.db, issue_id, status).await;
            self.standing.set(Standing::Resolved);
        }
    }

    /// The resolving write's part in the record, as `issues::crud::resolve`
    /// runs it.
    async fn flip(db: &LocalDb, issue_id: &str, status: &str) {
        let resolution = match status {
            "done" => Resolution::Done,
            "closed" => Resolution::Closed,
            _ => Resolution::Merged,
        };
        let issue_id = issue_id.to_string();
        db.write(move |conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                apply_cairn_resolution_conn(conn, &issue_id, resolution, 1_765_500_100_000).await
            })
        })
        .await
        .unwrap();
    }

    impl Steward for Fake<'_> {
        type Hold = ();

        async fn hold(&self, _issue_id: &str) -> Result<(), String> {
            Ok(())
        }

        async fn standing(&self, _issue_id: &str) -> Result<Standing, String> {
            let pending = !store::pending_settlements(self.db, "row")
                .await
                .unwrap()
                .is_empty();
            if pending {
                let filing = self.claim_when_intended.borrow_mut().take();
                if let Some((pr, execution_id)) = filing {
                    let claim = store::claim(self.db, &pr, &execution_id).await.unwrap();
                    self.claims.borrow_mut().push(claim);
                }
            }
            Ok(self.standing.get())
        }

        async fn resolve(&self, _hold: &(), issue_id: &str, status: &str) -> Result<(), String> {
            if self.fail_resolve.get() {
                return Err("the issue could not be resolved".into());
            }
            self.resolved
                .borrow_mut()
                .push((issue_id.to_string(), status.to_string()));
            flip(self.db, issue_id, status).await;
            self.standing.set(Standing::Resolved);
            if self.stop_after_resolve.replace(false) {
                return Err("the daemon stopped".into());
            }
            Ok(())
        }

        async fn tell_filer(
            &self,
            issue_id: &str,
            status: &str,
            observation: &str,
            key: &str,
        ) -> Result<(), String> {
            if self.fail_tells.get() > 0 {
                self.fail_tells.set(self.fail_tells.get() - 1);
                return Err("the filer's run could not be reached".into());
            }
            self.told
                .borrow_mut()
                .push(format!("{issue_id} {status}: {observation}"));
            self.keys.borrow_mut().push(key.to_string());
            Ok(())
        }
    }

    fn filed_from(issue_id: &str, observed_at_ms: i64) -> store::ImportedPr {
        store::ImportedPr {
            id: "row".into(),
            project_id: "project".into(),
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            head_repository: "bleugreen/omlx".into(),
            head_ref: "perf/x".into(),
            base_ref: "main".into(),
            head_sha: "a".repeat(40),
            state: ContributionState::Open,
            filing_issue_id: issue_id.into(),
            observed_at_ms,
        }
    }

    /// `issue_id` files a round of PR 5780 and becomes its steward.
    async fn steward(db: &LocalDb, issue_id: &str, execution_id: &str, observed_at_ms: i64) {
        let claim = store::claim(db, &filed_from(issue_id, observed_at_ms), execution_id)
            .await
            .unwrap();
        assert!(matches!(claim, store::Claim::Reserved { .. }), "{claim:?}");
        assert!(store::settle_claim(db, "row", execution_id).await.unwrap());
    }

    async fn observe(db: &LocalDb, state: ContributionState, at_ms: i64) -> ContributionRow {
        let merged = state == ContributionState::Merged;
        assert!(store::observe_state(
            db,
            "row",
            state,
            merged.then(|| "m".repeat(40)).as_deref(),
            Some(if merged {
                "2026-12-01T10:00:00Z"
            } else {
                "2026-11-01T10:00:00Z"
            }),
            at_ms,
        )
        .await
        .unwrap());
        store::get(db, "row").await.unwrap().unwrap()
    }

    /// When `issue-a`'s round sees PR 5780 merged.
    const A_SETTLED: i64 = 1_765_500_000_000;
    /// When `issue-b` files the reopened PR.
    const B_FILED: i64 = 1_765_550_000_000;
    /// When `issue-b`'s round sees it settle.
    const B_SETTLED: i64 = 1_765_600_000_000;

    /// PR 5780 stewarded by `issue-a`'s round `execution-a`, observed merged
    /// by GitHub.
    async fn merged() -> (tempfile::TempDir, LocalDb, ContributionRow) {
        let root = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(root.path().join("refresh.db"))
            .await
            .unwrap();
        for statement in [
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','W',1,1)",
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) \
             VALUES('project','workspace','P','project','/tmp/refresh',1,1)",
        ] {
            db.execute(statement, ()).await.unwrap();
        }
        steward(&db, "issue-a", "execution-a", 1).await;
        let row = observe(&db, ContributionState::Merged, A_SETTLED).await;
        (root, db, row)
    }

    /// The settlement of `execution_id`'s round.
    async fn round(db: &LocalDb, execution_id: &str) -> Option<ContributionSettlement> {
        store::round_settlement(db, "row", execution_id)
            .await
            .unwrap()
    }

    /// `issue-a`'s round's settlement, intended and held by `holder`, as a
    /// refresh that stopped before resolving the issue leaves it.
    async fn intended(db: &LocalDb, holder: &str) -> ContributionSettlement {
        let read = store::settled_round(db, "row").await.unwrap().unwrap();
        let settlement = store::open_settlement(db, &read, A_SETTLED)
            .await
            .unwrap()
            .unwrap();
        assert!(store::take_settlement(db, &settlement.id, holder)
            .await
            .unwrap());
        settlement
    }

    /// The settlement is recorded with GitHub's observation as its evidence:
    /// the state, the merge commit, GitHub's merge time and when Cairn saw it.
    #[tokio::test]
    async fn a_resolution_records_githubs_observation_as_its_evidence() {
        let (_root, db, row) = merged().await;
        let fake = Fake::new(&db);
        settle(&fake, &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        assert_eq!(
            *fake.resolved.borrow(),
            vec![("issue-a".to_string(), "done".to_string())]
        );
        let recorded = round(&db, "execution-a").await.unwrap();
        assert_eq!(
            (
                recorded.issue_id.as_str(),
                recorded.status.as_str(),
                recorded.applied_at_ms,
                recorded.state,
                recorded.merged_sha.as_deref(),
                recorded.settled_at.as_deref(),
                recorded.observed_at_ms,
            ),
            (
                "issue-a",
                "done",
                Some(1_765_500_100_000),
                ContributionState::Merged,
                Some("m".repeat(40).as_str()),
                Some("2026-12-01T10:00:00Z"),
                A_SETTLED,
            )
        );
        assert!(recorded.filer_told_at_ms.is_some());
        let told = fake.told.borrow();
        assert_eq!(told.len(), 1);
        assert!(
            told[0].contains(&format!("jundot/omlx#5780 merged as {}", "m".repeat(40)))
                && told[0].contains("2026-12-01T10:00:00Z"),
            "{}",
            told[0]
        );
        assert_eq!(
            *fake.keys.borrow(),
            vec!["upstream-contribution-settlement:row:execution-a".to_string()]
        );
    }

    /// A notice that failed is sent on the next refresh, although the issue
    /// is terminal by then, and the issue is not resolved a second time.
    #[tokio::test]
    async fn a_failed_notice_is_sent_on_the_next_refresh() {
        let (_root, db, row) = merged().await;
        let fake = Fake::new(&db);
        fake.fail_tells.set(1);
        assert!(settle(&fake, &db, &row, ContributionState::Merged)
            .await
            .is_err());
        let recorded = round(&db, "execution-a").await.unwrap();
        assert!(recorded.applied_at_ms.is_some());
        assert_eq!(recorded.filer_told_at_ms, None);
        assert!(fake.told.borrow().is_empty());

        settle(&fake, &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        assert_eq!(fake.told.borrow().len(), 1);
        assert_eq!(fake.resolved.borrow().len(), 1);
        let recorded = round(&db, "execution-a").await.unwrap();
        assert!(recorded.filer_told_at_ms.is_some());
    }

    /// A notice that went out is never sent again.
    #[tokio::test]
    async fn a_sent_notice_is_not_repeated() {
        let (_root, db, row) = merged().await;
        let fake = Fake::new(&db);
        for _ in 0..3 {
            settle(&fake, &db, &row, ContributionState::Merged)
                .await
                .unwrap();
        }
        assert_eq!(fake.told.borrow().len(), 1);
        assert_eq!(fake.resolved.borrow().len(), 1);
    }

    /// An issue someone else resolved first is not claimed as Cairn's
    /// resolution, and its filer hears nothing from Cairn.
    #[tokio::test]
    async fn an_issue_resolved_by_someone_else_records_no_resolution() {
        let (_root, db, row) = merged().await;
        let fake = Fake::new(&db);
        fake.resolved_by_someone_else("issue-a", "done").await;
        settle(&fake, &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        assert!(fake.resolved.borrow().is_empty());
        assert!(fake.told.borrow().is_empty());
        assert!(store::settlements(&db, "row").await.unwrap().is_empty());
    }

    /// The daemon stops right after the issue resolved, before anything else
    /// runs. The resolving write applied the settlement, so the next refresh
    /// tells the filer once and does not resolve again.
    #[tokio::test]
    async fn a_resolution_interrupted_after_the_issue_resolved_keeps_its_record() {
        let (_root, db, row) = merged().await;
        let fake = Fake::new(&db);
        fake.stop_after_resolve.set(true);
        assert!(settle(&fake, &db, &row, ContributionState::Merged)
            .await
            .is_err());
        let recorded = round(&db, "execution-a").await.unwrap();
        assert_eq!(
            (
                recorded.issue_id.as_str(),
                recorded.status.as_str(),
                recorded.applied_at_ms.is_some()
            ),
            ("issue-a", "done", true)
        );
        assert!(fake.told.borrow().is_empty());

        settle(&fake, &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        assert_eq!(fake.resolved.borrow().len(), 1);
        assert_eq!(fake.told.borrow().len(), 1);
    }

    /// The daemon stopped after writing the intent and before the issue
    /// resolved: the next refresh finishes that resolution, records it and
    /// tells the filer.
    #[tokio::test]
    async fn an_intent_left_before_the_issue_resolved_is_completed() {
        let (_root, db, row) = merged().await;
        intended(&db, "a-stopped-daemon").await;
        let fake = Fake::new(&db);
        settle(&fake, &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        assert_eq!(
            *fake.resolved.borrow(),
            vec![("issue-a".to_string(), "done".to_string())]
        );
        let recorded = round(&db, "execution-a").await.unwrap();
        assert_eq!(
            (recorded.status.as_str(), recorded.applied_at_ms.is_some()),
            ("done", true)
        );
        assert_eq!(fake.told.borrow().len(), 1);
    }

    /// An intent whose daemon stopped before the issue resolved, after which
    /// someone else resolved it: their resolution does not apply Cairn's
    /// intent, and the next refresh drops it, records nothing and tells no
    /// one.
    #[tokio::test]
    async fn someone_elses_resolution_after_a_stopped_intent_is_not_cairns() {
        let (_root, db, row) = merged().await;
        intended(&db, "a-stopped-daemon").await;
        let fake = Fake::new(&db);
        fake.resolved_by_someone_else("issue-a", "done").await;
        settle(&fake, &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        assert!(fake.resolved.borrow().is_empty());
        assert!(fake.told.borrow().is_empty());
        assert!(store::settlements(&db, "row").await.unwrap().is_empty());
    }

    /// A steward whose work failed is left failed when upstream merges, and
    /// its filer is told once that Cairn left it.
    #[tokio::test]
    async fn a_failed_steward_is_left_and_its_filer_told() {
        let (_root, db, row) = merged().await;
        let fake = Fake::new(&db);
        fake.standing.set(Standing::Failed);
        for _ in 0..2 {
            settle(&fake, &db, &row, ContributionState::Merged)
                .await
                .unwrap();
        }
        assert!(fake.resolved.borrow().is_empty());
        let recorded = round(&db, "execution-a").await.unwrap();
        assert_eq!(
            (recorded.issue_id.as_str(), recorded.status.as_str()),
            ("issue-a", store::LEFT_UNRESOLVED)
        );
        assert_eq!(fake.told.borrow().len(), 1);
        assert!(
            fake.told.borrow()[0].starts_with("issue-a unresolved: "),
            "{}",
            fake.told.borrow()[0]
        );
    }

    /// Upstream merges `issue-a`'s round, then reopens the PR; a new round is
    /// filed from `issue-b`, and upstream closes it. The second settlement
    /// resolves the new steward and tells its filer once, and the first
    /// round's settlement stays as it was, with its own evidence.
    #[tokio::test]
    async fn a_reopened_pr_resolves_its_next_steward() {
        let (_root, db, row) = merged().await;
        let first = Fake::new(&db);
        settle(&first, &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        let a = round(&db, "execution-a").await.unwrap();
        assert_eq!(first.told.borrow().len(), 1);

        steward(&db, "issue-b", "execution-b", B_FILED).await;
        let closed = observe(&db, ContributionState::Closed, B_SETTLED).await;
        let second = Fake::new(&db);
        for _ in 0..2 {
            settle(&second, &db, &closed, ContributionState::Closed)
                .await
                .unwrap();
        }
        assert_eq!(
            *second.resolved.borrow(),
            vec![("issue-b".to_string(), "closed".to_string())]
        );
        assert_eq!(second.told.borrow().len(), 1);
        assert!(
            second.told.borrow()[0].starts_with("issue-b closed: "),
            "{}",
            second.told.borrow()[0]
        );
        assert_ne!(first.keys.borrow()[0], second.keys.borrow()[0]);
        assert_eq!(round(&db, "execution-a").await.unwrap(), a);
        let b = round(&db, "execution-b").await.unwrap();
        assert_eq!(
            (b.issue_id.as_str(), b.status.as_str(), b.state),
            ("issue-b", "closed", ContributionState::Closed)
        );
    }

    /// General's first ordering: a refresh writes `issue-a`'s intent, and a
    /// filing of the reopened PR from `issue-b` claims it before the issue
    /// resolves. The claim is refused while the intent is pending, so the
    /// intent stands: `issue-a` is resolved and recorded, and its filer told
    /// once. Filed again, `issue-b`'s round is its own and settles on its
    /// own.
    #[tokio::test]
    async fn a_claim_between_an_intent_and_its_resolution_leaves_the_intent() {
        let (_root, db, row) = merged().await;
        let first = Fake::new(&db);
        first
            .claim_when_intended
            .replace(Some((filed_from("issue-b", B_FILED), "execution-b".into())));
        settle(&first, &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        let claims = first.claims.take();
        assert!(
            matches!(
                claims.as_slice(),
                [store::Claim::Settling { issue_id, .. }] if issue_id == "issue-a"
            ),
            "{claims:?}"
        );
        assert_eq!(
            *first.resolved.borrow(),
            vec![("issue-a".to_string(), "done".to_string())]
        );
        assert_eq!(first.told.borrow().len(), 1);
        let a = round(&db, "execution-a").await.unwrap();
        assert!(a.applied_at_ms.is_some() && a.filer_told_at_ms.is_some());

        steward(&db, "issue-b", "execution-b", B_FILED).await;
        assert_eq!(round(&db, "execution-b").await, None);
        let closed = observe(&db, ContributionState::Closed, B_SETTLED).await;
        let second = Fake::new(&db);
        settle(&second, &db, &closed, ContributionState::Closed)
            .await
            .unwrap();
        assert_eq!(
            *second.resolved.borrow(),
            vec![("issue-b".to_string(), "closed".to_string())]
        );
        assert_eq!(second.told.borrow().len(), 1);
        assert_eq!(first.told.borrow().len(), 1);
        assert_eq!(round(&db, "execution-a").await.unwrap(), a);
    }

    /// The first ordering with a failed steward: the claim lands between the
    /// intent and the record that Cairn left `issue-a` failed. It is refused,
    /// the record is made, the status is untouched and the filer told once.
    #[tokio::test]
    async fn a_claim_between_an_intent_and_a_failed_record_leaves_the_intent() {
        let (_root, db, row) = merged().await;
        let first = Fake::new(&db);
        first.standing.set(Standing::Failed);
        first
            .claim_when_intended
            .replace(Some((filed_from("issue-b", B_FILED), "execution-b".into())));
        settle(&first, &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        assert!(matches!(
            first.claims.take().as_slice(),
            [store::Claim::Settling { .. }]
        ));
        assert!(first.resolved.borrow().is_empty());
        let a = round(&db, "execution-a").await.unwrap();
        assert_eq!(a.status, store::LEFT_UNRESOLVED);
        assert!(a.applied_at_ms.is_some() && a.filer_told_at_ms.is_some());
        assert_eq!(first.told.borrow().len(), 1);

        steward(&db, "issue-b", "execution-b", B_FILED).await;
        let merged = observe(&db, ContributionState::Merged, B_SETTLED).await;
        let second = Fake::new(&db);
        settle(&second, &db, &merged, ContributionState::Merged)
            .await
            .unwrap();
        assert_eq!(
            *second.resolved.borrow(),
            vec![("issue-b".to_string(), "done".to_string())]
        );
        assert_eq!(second.told.borrow().len(), 1);
        assert_eq!(first.told.borrow().len(), 1);
    }

    /// A refused claim waits only for the next refresh: an intent left by a
    /// stopped daemon is finished by a refresh that reads the PR open again,
    /// and the claim then succeeds.
    #[tokio::test]
    async fn a_pending_settlement_refuses_a_claim_until_a_refresh_finishes_it() {
        let (_root, db, _) = merged().await;
        intended(&db, "a-stopped-daemon").await;
        let refused = store::claim(&db, &filed_from("issue-b", B_FILED), "execution-b")
            .await
            .unwrap();
        assert!(
            matches!(&refused, store::Claim::Settling { issue_id, .. } if issue_id == "issue-a"),
            "{refused:?}"
        );
        let open = observe(&db, ContributionState::Open, B_FILED).await;
        let fake = Fake::new(&db);
        settle(&fake, &db, &open, ContributionState::Open)
            .await
            .unwrap();
        assert_eq!(
            *fake.resolved.borrow(),
            vec![("issue-a".to_string(), "done".to_string())]
        );
        assert_eq!(fake.told.borrow().len(), 1);
        steward(&db, "issue-b", "execution-b", B_FILED + 1).await;
    }

    /// A refresh reads PR 5780 settled with `issue-a`'s round stewarding,
    /// then pauses. Upstream reopens it, `issue-b` files a round and becomes
    /// the steward, and upstream merges. The paused refresh's settlement of
    /// `issue-a`'s round, as an intent or as a failed-steward record (both are
    /// written by this one write), is refused: it neither resolves the wrong
    /// issue nor touches `issue-b`'s round, which still resolves.
    #[tokio::test]
    async fn a_settlement_from_before_a_reopen_is_refused() {
        let (_root, db, _) = merged().await;
        let stale = store::settled_round(&db, "row").await.unwrap().unwrap();
        steward(&db, "issue-b", "execution-b", B_FILED).await;
        assert_eq!(
            store::open_settlement(&db, &stale, B_FILED).await.unwrap(),
            None
        );
        let merged = observe(&db, ContributionState::Merged, B_SETTLED).await;
        assert_eq!(
            store::open_settlement(&db, &stale, B_SETTLED)
                .await
                .unwrap(),
            None
        );
        assert!(store::settlements(&db, "row").await.unwrap().is_empty());
        let fake = Fake::new(&db);
        settle(&fake, &db, &merged, ContributionState::Merged)
            .await
            .unwrap();
        assert_eq!(
            *fake.resolved.borrow(),
            vec![("issue-b".to_string(), "done".to_string())]
        );
        assert_eq!(fake.told.borrow().len(), 1);
    }

    /// General's second ordering: `issue-a`'s settlement is applied and its
    /// notice fails (or the daemon stops before the message is inserted).
    /// Upstream reopens the PR, `issue-b` claims it, and its round settles.
    /// The next refresh tells `issue-a`'s filer once, from `issue-a`'s own
    /// settlement, and settles `issue-b`'s independently; an acknowledgement
    /// of `issue-a`'s notice marks only its own settlement.
    #[tokio::test]
    async fn a_notice_owed_across_a_reopen_is_still_sent_once() {
        let (_root, db, row) = merged().await;
        let first = Fake::new(&db);
        first.fail_tells.set(1);
        assert!(settle(&first, &db, &row, ContributionState::Merged)
            .await
            .is_err());
        assert!(first.told.borrow().is_empty());
        let a = round(&db, "execution-a").await.unwrap();
        assert!(a.applied_at_ms.is_some() && a.filer_told_at_ms.is_none());

        // An applied settlement, told or not, does not hold the PR.
        steward(&db, "issue-b", "execution-b", B_FILED).await;
        assert_eq!(round(&db, "execution-a").await.unwrap(), a);
        let closed = observe(&db, ContributionState::Closed, B_SETTLED).await;
        let second = Fake::new(&db);
        for _ in 0..2 {
            settle(&second, &db, &closed, ContributionState::Closed)
                .await
                .unwrap();
        }
        assert_eq!(
            *second.resolved.borrow(),
            vec![("issue-b".to_string(), "closed".to_string())]
        );
        let told = second.told.borrow().clone();
        assert_eq!(told.len(), 2, "{told:?}");
        assert!(told[0].starts_with("issue-a done: "), "{}", told[0]);
        assert!(told[1].starts_with("issue-b closed: "), "{}", told[1]);
        assert_eq!(
            *second.keys.borrow(),
            vec![
                "upstream-contribution-settlement:row:execution-a".to_string(),
                "upstream-contribution-settlement:row:execution-b".to_string(),
            ]
        );
        for execution in ["execution-a", "execution-b"] {
            assert!(round(&db, execution)
                .await
                .unwrap()
                .filer_told_at_ms
                .is_some());
        }
        // A late acknowledgement of the first notice changes nothing.
        assert!(!store::mark_filer_told(&db, &a.id, B_SETTLED).await.unwrap());
    }

    /// An abandonment drops only an intent: an applied settlement is never
    /// dropped, so a refresh that finds its issue resolved cannot erase
    /// Cairn's own resolution.
    #[tokio::test]
    async fn an_abandonment_never_drops_an_applied_settlement() {
        let (_root, db, row) = merged().await;
        let pending = intended(&db, "first").await;
        assert!(store::take_settlement(&db, &pending.id, "second")
            .await
            .unwrap());
        settle(&Fake::new(&db), &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        let applied = round(&db, "execution-a").await.unwrap();
        assert!(applied.applied_at_ms.is_some());
        assert!(!store::abandon_settlement(&db, &applied.id).await.unwrap());
        assert!(!store::take_settlement(&db, &applied.id, "third")
            .await
            .unwrap());
        assert_eq!(round(&db, "execution-a").await.unwrap(), applied);
    }

    /// The claim a filing makes, as [`claim_round`] decides it.
    async fn file_round(fake: &Fake<'_>, issue_id: &str, execution_id: &str) -> ClaimOutcome {
        claim_round(fake, fake.db, &filed_from(issue_id, B_FILED), execution_id)
            .await
            .unwrap()
    }

    fn reserved(outcome: &ClaimOutcome) -> bool {
        matches!(
            outcome,
            ClaimOutcome::Claimed {
                claim: store::Claim::Reserved { .. },
                unfinished: None
            }
        )
    }

    /// The issue's case: an intent left by a stopped daemon, the PR reopened,
    /// and no one reads `issue-a`. The filing from `issue-b` finishes the
    /// settlement and reserves the PR on this one call; the settlement keeps
    /// its evidence and its filer is told once, here and never again.
    #[tokio::test]
    async fn a_filing_finishes_the_settlement_that_refuses_it_and_reserves() {
        let (_root, db, _) = merged().await;
        intended(&db, "a-stopped-daemon").await;
        let fake = Fake::new(&db);
        let outcome = file_round(&fake, "issue-b", "execution-b").await;
        assert!(reserved(&outcome), "{outcome:?}");
        assert_eq!(
            *fake.resolved.borrow(),
            vec![("issue-a".to_string(), "done".to_string())]
        );
        let a = round(&db, "execution-a").await.unwrap();
        assert_eq!(
            (
                a.status.as_str(),
                a.applied_at_ms.is_some(),
                a.merged_sha.as_deref(),
                a.observed_at_ms
            ),
            ("done", true, Some("m".repeat(40).as_str()), A_SETTLED)
        );
        assert_eq!(fake.told.borrow().len(), 1);
        assert!(fake.told.borrow()[0].starts_with("issue-a done: "));
        assert!(store::settle_claim(&db, "row", "execution-b")
            .await
            .unwrap());

        let closed = observe(&db, ContributionState::Closed, B_SETTLED).await;
        let second = Fake::new(&db);
        settle(&second, &db, &closed, ContributionState::Closed)
            .await
            .unwrap();
        assert_eq!(
            *second.resolved.borrow(),
            vec![("issue-b".to_string(), "closed".to_string())]
        );
        assert_eq!(second.told.borrow().len(), 1);
        assert!(second.told.borrow()[0].starts_with("issue-b closed: "));
        assert_eq!(round(&db, "execution-a").await.unwrap(), a);
    }

    /// As above with `issue-a` failed: the filing records that Cairn left it,
    /// leaves its status, tells its filer once and reserves.
    #[tokio::test]
    async fn a_filing_records_a_failed_steward_and_reserves() {
        let (_root, db, _) = merged().await;
        intended(&db, "a-stopped-daemon").await;
        let fake = Fake::new(&db);
        fake.standing.set(Standing::Failed);
        let outcome = file_round(&fake, "issue-b", "execution-b").await;
        assert!(reserved(&outcome), "{outcome:?}");
        assert!(fake.resolved.borrow().is_empty());
        let a = round(&db, "execution-a").await.unwrap();
        assert_eq!(
            (a.status.as_str(), a.applied_at_ms.is_some()),
            (store::LEFT_UNRESOLVED, true)
        );
        assert_eq!(fake.told.borrow().len(), 1);
        assert!(fake.told.borrow()[0].starts_with("issue-a unresolved: "));
    }

    /// `issue-a`'s settlement is applied and its notice failed. With no read
    /// of `issue-a`, the filing of the reopened PR tells that filer once,
    /// under that settlement's key.
    #[tokio::test]
    async fn a_filing_sends_a_notice_owed_from_an_earlier_round() {
        let (_root, db, row) = merged().await;
        let first = Fake::new(&db);
        first.fail_tells.set(1);
        assert!(settle(&first, &db, &row, ContributionState::Merged)
            .await
            .is_err());
        let fake = Fake::new(&db);
        let outcome = file_round(&fake, "issue-b", "execution-b").await;
        assert!(reserved(&outcome), "{outcome:?}");
        assert!(fake.resolved.borrow().is_empty());
        assert_eq!(
            *fake.keys.borrow(),
            vec!["upstream-contribution-settlement:row:execution-a".to_string()]
        );
        assert!(fake.told.borrow()[0].starts_with("issue-a done: "));
        let again = Fake::new(&db);
        file_round(&again, "issue-c", "execution-c").await;
        assert!(again.told.borrow().is_empty());
    }

    /// A settlement the filing cannot finish refuses it with the reason, and
    /// stays pending for the next filing, read or boot.
    #[tokio::test]
    async fn a_settlement_a_filing_cannot_finish_stays_pending() {
        let (_root, db, _) = merged().await;
        intended(&db, "a-stopped-daemon").await;
        let fake = Fake::new(&db);
        fake.fail_resolve.set(true);
        let outcome = file_round(&fake, "issue-b", "execution-b").await;
        assert!(
            matches!(
                &outcome,
                ClaimOutcome::Claimed {
                    claim: store::Claim::Settling { issue_id, .. },
                    unfinished: Some(error),
                } if issue_id == "issue-a" && error.contains("could not be resolved")
            ),
            "{outcome:?}"
        );
        let a = round(&db, "execution-a").await.unwrap();
        assert_eq!((a.applied_at_ms, a.holder), (None, None));
        assert!(fake.told.borrow().is_empty());

        let retry = Fake::new(&db);
        assert!(reserved(
            &file_round(&retry, "issue-b", "execution-b").await
        ));
        assert_eq!(retry.told.borrow().len(), 1);
    }

    /// The pending settlement is on the filing issue itself. Finishing it
    /// resolves that issue, so the filing claims nothing (an execution filed
    /// on a resolved issue never starts): no reservation is left behind, the
    /// settlement stands with its evidence, and its filer is told once.
    #[tokio::test]
    async fn a_filing_on_the_issue_its_settlement_resolves_claims_nothing() {
        let (_root, db, _) = merged().await;
        intended(&db, "a-stopped-daemon").await;
        let fake = Fake::new(&db);
        let outcome = file_round(&fake, "issue-a", "execution-a2").await;
        assert!(
            matches!(&outcome, ClaimOutcome::FilingIssueResolved { status } if status == "done"),
            "{outcome:?}"
        );
        assert_eq!(
            *fake.resolved.borrow(),
            vec![("issue-a".to_string(), "done".to_string())]
        );
        let a = round(&db, "execution-a").await.unwrap();
        assert!(a.applied_at_ms.is_some() && a.filer_told_at_ms.is_some());
        assert_eq!(fake.told.borrow().len(), 1);
        let row = store::get(&db, "row").await.unwrap().unwrap();
        assert_eq!(row.filing_issue_id.as_deref(), Some("issue-a"));
        // Nothing holds the PR: another issue's filing reserves it at once.
        let other = Fake::new(&db);
        assert!(reserved(
            &file_round(&other, "issue-b", "execution-b").await
        ));
        assert!(other.told.borrow().is_empty());
        assert_eq!(round(&db, "execution-a").await.unwrap(), a);
    }

    /// What the boot sweep visits: a PR with a pending intent or an untold
    /// applied settlement, and not one whose settlements are all told.
    #[tokio::test]
    async fn the_boot_sweep_visits_only_prs_owed_a_settlement() {
        let (_root, db, row) = merged().await;
        assert!(store::owed(&db).await.unwrap().is_empty());
        intended(&db, "a-stopped-daemon").await;
        assert_eq!(store::owed(&db).await.unwrap(), vec![row.clone()]);

        let fake = Fake::new(&db);
        fake.fail_tells.set(1);
        assert!(settle_owed(&fake, &db, &row).await.is_err());
        assert!(round(&db, "execution-a")
            .await
            .unwrap()
            .applied_at_ms
            .is_some());
        assert_eq!(store::owed(&db).await.unwrap().len(), 1);

        settle_owed(&fake, &db, &row).await.unwrap();
        assert_eq!(fake.told.borrow().len(), 1);
        assert_eq!(fake.resolved.borrow().len(), 1);
        assert!(store::owed(&db).await.unwrap().is_empty());
    }

    /// A GitHub read begun before a filing read the PR reopened lands after
    /// that filing's claim: its stale settled state changes nothing, so the
    /// new round never inherits the previous round's settlement.
    #[tokio::test]
    async fn a_stale_observation_does_not_overwrite_a_newer_claim() {
        let (_root, db, _) = merged().await;
        let fake = Fake::new(&db);
        let row = store::get(&db, "row").await.unwrap().unwrap();
        settle(&fake, &db, &row, ContributionState::Merged)
            .await
            .unwrap();
        steward(&db, "issue-b", "execution-b", B_FILED).await;
        assert!(!store::observe_state(
            &db,
            "row",
            ContributionState::Merged,
            Some(&"m".repeat(40)),
            Some("2026-12-01T10:00:00Z"),
            B_FILED - 1,
        )
        .await
        .unwrap());
        let row = store::get(&db, "row").await.unwrap().unwrap();
        assert_eq!(
            (row.state, row.state_observed_at_ms),
            (ContributionState::Open, B_FILED)
        );
        assert_eq!(store::settled_round(&db, "row").await.unwrap(), None);
    }
}
