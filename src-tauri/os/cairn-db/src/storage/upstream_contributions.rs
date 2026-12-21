//! The record of each pull request a fork project contributes to its upstream
//! repository, and the journal of operator-accepted acts on it.
//!
//! A row is one PR's identity (upstream repository and number, head repository
//! and branch), its base, its provenance and its last observed state. An
//! `imported` row is a PR that existed on a fork branch before Cairn stewarded
//! it: the head observed at import is recorded, and nothing here claims those
//! commits came from a Cairn job. `opened` rows are written by the `open` act
//! (cairn/8590). Rows are written by filing (import), by an act's report, and
//! by a GitHub observation of the PR's state; never by an agent payload.
//!
//! `upstream_contribution_acts` holds one row per act request, keyed by the
//! request: what the act moved the head from and to, and how it settled.
//!
//! `upstream_contribution_settlements` holds one row per round whose PR
//! upstream settled: Cairn's resolution of that round's steward, its evidence
//! and whether its filer was told. A round is the execution a reservation
//! promoted ([`settle_claim_conn`]), so a later round never writes an earlier
//! round's settlement.

use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;

/// A PR's state as last observed on GitHub.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContributionState {
    Draft,
    Open,
    Merged,
    Closed,
}

impl ContributionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Draft => "draft",
            Self::Open => "open",
            Self::Merged => "merged",
            Self::Closed => "closed",
        }
    }

    pub fn parse(value: &str) -> DbResult<Self> {
        match value {
            "draft" => Ok(Self::Draft),
            "open" => Ok(Self::Open),
            "merged" => Ok(Self::Merged),
            "closed" => Ok(Self::Closed),
            other => Err(DbError::internal(format!(
                "unreadable upstream contribution state {other}"
            ))),
        }
    }

    /// Upstream has settled the PR; no further act can change it.
    pub fn is_settled(self) -> bool {
        matches!(self, Self::Merged | Self::Closed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContributionRow {
    pub id: String,
    pub project_id: String,
    pub upstream_full_name: String,
    pub pr_number: Option<i64>,
    pub head_repository: String,
    pub head_ref: String,
    pub base_ref: String,
    pub base_sha_at_open: Option<String>,
    /// `imported` or `opened`.
    pub provenance: String,
    pub opened_by_request_id: Option<String>,
    pub opened_acceptance_id: Option<String>,
    pub imported_head_sha: Option<String>,
    pub imported_verified_at_ms: Option<i64>,
    pub filing_issue_id: Option<String>,
    pub state: ContributionState,
    pub state_observed_at_ms: i64,
    pub merged_sha: Option<String>,
    pub last_known_head_sha: Option<String>,
    pub last_update_request_id: Option<String>,
    pub created_at_ms: i64,
}

const COLUMNS: &str = "id,project_id,upstream_full_name,pr_number,head_repository,head_ref,\
     base_ref,base_sha_at_open,provenance,opened_by_request_id,opened_acceptance_id,\
     imported_head_sha,imported_verified_at_ms,filing_issue_id,state,state_observed_at_ms,\
     merged_sha,last_known_head_sha,last_update_request_id,created_at_ms";

fn row(r: &crate::turso::Row) -> DbResult<ContributionRow> {
    Ok(ContributionRow {
        id: r.text(0)?,
        project_id: r.text(1)?,
        upstream_full_name: r.text(2)?,
        pr_number: r.opt_i64(3)?,
        head_repository: r.text(4)?,
        head_ref: r.text(5)?,
        base_ref: r.text(6)?,
        base_sha_at_open: r.opt_text(7)?,
        provenance: r.text(8)?,
        opened_by_request_id: r.opt_text(9)?,
        opened_acceptance_id: r.opt_text(10)?,
        imported_head_sha: r.opt_text(11)?,
        imported_verified_at_ms: r.opt_i64(12)?,
        filing_issue_id: r.opt_text(13)?,
        state: ContributionState::parse(&r.text(14)?)?,
        state_observed_at_ms: r.i64(15)?,
        merged_sha: r.opt_text(16)?,
        last_known_head_sha: r.opt_text(17)?,
        last_update_request_id: r.opt_text(18)?,
        created_at_ms: r.i64(19)?,
    })
}

pub async fn get(db: &LocalDb, id: &str) -> DbResult<Option<ContributionRow>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM upstream_contributions WHERE id=?1"),
        (id.to_string(),),
        row,
    )
    .await
}

pub async fn find_by_pr(
    db: &LocalDb,
    project_id: &str,
    upstream_full_name: &str,
    pr_number: i64,
) -> DbResult<Option<ContributionRow>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM upstream_contributions \
             WHERE project_id=?1 AND upstream_full_name=?2 AND pr_number=?3"
        ),
        (
            project_id.to_string(),
            upstream_full_name.to_string(),
            pr_number,
        ),
        row,
    )
    .await
}

/// The contribution an issue stewards, if it stewards one.
pub async fn stackable(
    db: &LocalDb,
    project_id: &str,
    upstream_full_name: &str,
) -> DbResult<Vec<ContributionRow>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM upstream_contributions \
             WHERE project_id=?1 AND upstream_full_name=?2 COLLATE NOCASE \
               AND state IN ('draft','open') AND pr_number IS NOT NULL \
               AND last_known_head_sha IS NOT NULL AND last_known_head_sha != '' \
             ORDER BY created_at_ms, id"
        ),
        (project_id.to_string(), upstream_full_name.to_string()),
        row,
    )
    .await
}

pub async fn for_issue(db: &LocalDb, issue_id: &str) -> DbResult<Option<ContributionRow>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM upstream_contributions WHERE filing_issue_id=?1 \
             ORDER BY created_at_ms DESC LIMIT 1"
        ),
        (issue_id.to_string(),),
        row,
    )
    .await
}

/// An upstream PR as GitHub reported it at filing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedPr {
    pub id: String,
    pub project_id: String,
    pub upstream_full_name: String,
    pub pr_number: i64,
    pub head_repository: String,
    pub head_ref: String,
    pub base_ref: String,
    pub head_sha: String,
    pub state: ContributionState,
    pub filing_issue_id: String,
    pub observed_at_ms: i64,
}

/// A new imported row: `?8` is both the imported and the last known head,
/// `?9` both the observation and creation time.
fn insert_imported_sql() -> String {
    format!(
        "INSERT INTO upstream_contributions ({COLUMNS},activity_since_ms) VALUES \
         (?1,?2,?3,?4,?5,?6,?7,NULL,'imported',NULL,NULL,?8,?9,?10,?11,?9,NULL,?8,NULL,?9,?9)"
    )
}

/// A running or held execution stewarding a PR: one round of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveRound {
    pub issue_id: String,
    pub project_key: String,
    pub issue_number: i64,
    /// The execution's sequence on its issue.
    pub execution_seq: i64,
    /// `running` or `held`.
    pub status: String,
}

/// The latest running or held execution, on any issue, stewarding the
/// contribution `?1` names (as a snapshot `LIKE` pattern).
const LIVE_ROUND: &str = "SELECT e.issue_id, p.key, i.number, e.seq, e.status FROM executions e
       JOIN issues i ON i.id = e.issue_id
       JOIN projects p ON p.id = i.project_id
      WHERE e.status IN ('running', 'held')
        AND e.snapshot LIKE ?1
      ORDER BY e.started_at DESC LIMIT 1";

fn live_round_params(contribution_id: &str) -> (String,) {
    (format!("%\"contributionId\":\"{contribution_id}\"%"),)
}

fn live_round_row(r: &crate::turso::Row) -> DbResult<LiveRound> {
    Ok(LiveRound {
        issue_id: r.text(0)?,
        project_key: r.text(1)?,
        issue_number: r.i64(2)?,
        execution_seq: r.i64(3)?,
        status: r.text(4)?,
    })
}

/// The live round of `contribution_id`, on whichever issue runs it. A PR has
/// at most one live round, the filing issue's own included.
pub async fn live_round(db: &LocalDb, contribution_id: &str) -> DbResult<Option<LiveRound>> {
    db.query_opt(
        LIVE_ROUND,
        live_round_params(contribution_id),
        live_round_row,
    )
    .await
}

/// How long a reservation whose execution never appeared holds a PR: past
/// it, another filing may take the reservation over. The filing it was
/// taken from can then never start its execution, because an execution is
/// inserted only in a transaction that finds its own reservation
/// ([`settle_claim_conn`]).
pub const RESERVATION_TTL_MS: i64 = 10 * 60 * 1000;

/// How a filing's claim on a PR came out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    /// The filing holds the PR's reservation for its execution.
    Reserved { row: Box<ContributionRow> },
    /// A round of the PR is live, on this filing's issue or another.
    Live { round: LiveRound },
    /// Another filing, from the issue named (possibly this filing's own),
    /// holds the PR's reservation for `execution_id` and has not started that
    /// execution yet.
    Held {
        execution_id: String,
        issue_id: Option<String>,
        project_key: Option<String>,
        issue_number: Option<i64>,
    },
    /// Cairn is resolving the issue named for an earlier round's settlement
    /// and has not applied it yet. A refresh of the PR, a filing that meets
    /// it, or the sweep after startup recovery finishes it.
    Settling {
        issue_id: String,
        project_key: Option<String>,
        issue_number: Option<i64>,
    },
}

fn select_by_pr_sql() -> String {
    format!(
        "SELECT {COLUMNS} FROM upstream_contributions \
         WHERE project_id=?1 AND upstream_full_name=?2 AND pr_number=?3"
    )
}

/// The steward a reservation hands over as its execution comes into existence.
/// That execution becomes the steward's round: every execution id is minted
/// fresh for its filing, so a round is unique even when the same issue
/// stewards the PR again.
const PROMOTE_RESERVATION: &str = "UPDATE upstream_contributions SET \
     filing_issue_id=claim_issue_id, steward_execution_id=claim_execution_id, \
     claim_issue_id=NULL, claim_execution_id=NULL, claimed_at_ms=NULL \
     WHERE id=?1 AND claim_execution_id=?2";

/// A reservation names an execution that does not exist yet: the launch that
/// inserts it settles the reservation in the same transaction. A new
/// reservation is for an open PR; earlier rounds' settlements are rows of
/// their own and are not touched.
const RESERVE: &str = "UPDATE upstream_contributions SET head_repository=?2, head_ref=?3, \
     base_ref=?4, state=?5, state_observed_at_ms=?6, claim_issue_id=?7, claim_execution_id=?8, \
     claimed_at_ms=?6, merged_sha=NULL, settled_at=NULL WHERE id=?1";

/// A settlement of contribution `?1` Cairn has intended and not applied, with
/// its issue's address.
const PENDING_SETTLEMENT: &str = "SELECT s.issue_id, p.key, i.number \
       FROM upstream_contribution_settlements s \
       LEFT JOIN issues i ON i.id = s.issue_id \
       LEFT JOIN projects p ON p.id = i.project_id \
      WHERE s.contribution_id = ?1 AND s.applied_at_ms IS NULL LIMIT 1";

/// Reserve `pr` for `pr.filing_issue_id` and the execution `execution_id`
/// it is about to start, recording the PR as imported or refreshing its row.
///
/// One exclusive transaction reads the reservation, checks that no round of
/// the PR is live on any issue (the filing issue's own included, so one issue
/// never runs two rounds at once) and that no earlier round's settlement is
/// still being applied, and reserves it. A pending settlement refuses the
/// claim rather than carrying over, because applying it resolves an issue,
/// possibly the filing issue itself, underneath the new round. A held reservation
/// refuses every other filing, from any issue, until its execution is
/// inserted, it is released, or it is older than [`RESERVATION_TTL_MS`]. The
/// steward (`filing_issue_id`) does not move here: the transaction that
/// inserts the execution moves it ([`settle_claim_conn`]).
pub async fn claim(db: &LocalDb, pr: &ImportedPr, execution_id: &str) -> DbResult<Claim> {
    let execution_id = execution_id.to_string();
    db.exclusive(move |conn| {
        let pr = pr.clone();
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let by_pr = || {
                params![
                    pr.project_id.clone(),
                    pr.upstream_full_name.clone(),
                    pr.pr_number
                ]
            };
            let existing = {
                let mut rows = conn.query(select_by_pr_sql(), by_pr()).await?;
                rows.next().await?.map(|r| row(&r)).transpose()?
            };
            let id = match existing {
                Some(existing) => existing.id,
                None => {
                    // A new row has no steward until its first execution exists.
                    conn.execute(
                        insert_imported_sql(),
                        params![
                            pr.id.clone(),
                            pr.project_id.clone(),
                            pr.upstream_full_name.clone(),
                            pr.pr_number,
                            pr.head_repository.clone(),
                            pr.head_ref.clone(),
                            pr.base_ref.clone(),
                            pr.head_sha.clone(),
                            pr.observed_at_ms,
                            None::<String>,
                            pr.state.as_str()
                        ],
                    )
                    .await?;
                    pr.id.clone()
                }
            };
            let held = {
                let mut rows = conn
                    .query(
                        "SELECT c.claim_execution_id, c.claimed_at_ms, p.key, i.number, \
                                c.claim_issue_id \
                           FROM upstream_contributions c \
                           LEFT JOIN issues i ON i.id = c.claim_issue_id \
                           LEFT JOIN projects p ON p.id = i.project_id \
                          WHERE c.id = ?1 AND c.claim_execution_id IS NOT NULL",
                        (id.clone(),),
                    )
                    .await?;
                match rows.next().await? {
                    Some(r) => Some((
                        r.text(0)?,
                        r.opt_i64(1)?.unwrap_or_default(),
                        r.opt_text(2)?,
                        r.opt_i64(3)?,
                        r.opt_text(4)?,
                    )),
                    None => None,
                }
            };
            if let Some((held_execution, claimed_at_ms, project_key, issue_number, issue_id)) = held
            {
                // Past its lifetime the reservation is taken over below; the
                // filing that held it can no longer insert its execution.
                if pr.observed_at_ms < claimed_at_ms + RESERVATION_TTL_MS {
                    return Ok(Claim::Held {
                        execution_id: held_execution,
                        issue_id,
                        project_key,
                        issue_number,
                    });
                }
            }
            let live = {
                let mut rows = conn.query(LIVE_ROUND, live_round_params(&id)).await?;
                rows.next().await?.map(|r| live_round_row(&r)).transpose()?
            };
            if let Some(round) = live {
                return Ok(Claim::Live { round });
            }
            let settling = {
                let mut rows = conn.query(PENDING_SETTLEMENT, (id.clone(),)).await?;
                match rows.next().await? {
                    Some(r) => Some((r.text(0)?, r.opt_text(1)?, r.opt_i64(2)?)),
                    None => None,
                }
            };
            if let Some((issue_id, project_key, issue_number)) = settling {
                return Ok(Claim::Settling {
                    issue_id,
                    project_key,
                    issue_number,
                });
            }
            conn.execute(
                RESERVE,
                params![
                    id.clone(),
                    pr.head_repository.clone(),
                    pr.head_ref.clone(),
                    pr.base_ref.clone(),
                    pr.state.as_str(),
                    pr.observed_at_ms,
                    pr.filing_issue_id.clone(),
                    execution_id.clone()
                ],
            )
            .await?;
            let mut rows = conn.query(select_by_pr_sql(), by_pr()).await?;
            let reserved = rows
                .next()
                .await?
                .map(|r| row(&r))
                .transpose()?
                .ok_or_else(|| DbError::internal("upstream contribution vanished in its claim"))?;
            Ok(Claim::Reserved {
                row: Box::new(reserved),
            })
        })
    })
    .await
}

/// The refusal a launch meets when its reservation is no longer its own.
pub const RESERVATION_LOST: &str = "this filing no longer holds the pull request's reservation: \
     it expired and another filing took it over, or it was released. No execution was started.";

/// Settle the reservation for `execution_id` inside the transaction that
/// inserts that execution: its issue becomes the steward in the same write
/// the execution comes into existence. A reservation that is no longer this
/// execution's (taken over after it expired, or released) refuses with
/// [`RESERVATION_LOST`], which rolls the insert back, so only the filing
/// holding the reservation ever starts a round. A reservation whose issue was
/// resolved after the filing checked it was open (by Cairn finishing an
/// earlier round's settlement on it, or by anyone) refuses with
/// [`RESERVED_ISSUE_RESOLVED`]: an execution held on a resolved issue never
/// starts, and the round must not move to it.
pub async fn settle_claim_conn(
    conn: &TrackedConnection,
    id: &str,
    execution_id: &str,
) -> DbResult<()> {
    let resolved = {
        let mut rows = conn
            .query(
                "SELECT i.merged_at IS NOT NULL OR i.closed_at IS NOT NULL \
                        OR i.done_at IS NOT NULL \
                   FROM upstream_contributions c JOIN issues i ON i.id = c.claim_issue_id \
                  WHERE c.id = ?1 AND c.claim_execution_id = ?2",
                (id.to_string(), execution_id.to_string()),
            )
            .await?;
        match rows.next().await? {
            Some(r) => r.i64(0)? != 0,
            None => false,
        }
    };
    if resolved {
        return Err(DbError::internal(RESERVED_ISSUE_RESOLVED));
    }
    let settled = conn
        .execute(
            PROMOTE_RESERVATION,
            (id.to_string(), execution_id.to_string()),
        )
        .await?;
    if settled == 0 {
        return Err(DbError::internal(RESERVATION_LOST));
    }
    Ok(())
}

/// The refusal a launch meets when its reservation's issue was resolved
/// before the execution existed.
pub const RESERVED_ISSUE_RESOLVED: &str = "the filing issue was resolved before its execution \
     existed, and an execution on a resolved issue never starts, so none was started. File a new \
     issue with `execution.contribution` to steward the pull request.";

/// [`settle_claim_conn`] in a transaction of its own, for a reservation whose
/// execution is inserted elsewhere. Returns whether the reservation was still
/// held.
pub async fn settle_claim(db: &LocalDb, id: &str, execution_id: &str) -> DbResult<bool> {
    let settled = db
        .execute(
            PROMOTE_RESERVATION,
            (id.to_string(), execution_id.to_string()),
        )
        .await?;
    Ok(settled > 0)
}

/// Drop the reservation for `execution_id`, whose filing failed, leaving the
/// steward as it was. A reservation another filing has taken since is not
/// touched. Returns whether it was dropped.
pub async fn release_claim(db: &LocalDb, id: &str, execution_id: &str) -> DbResult<bool> {
    let released = db
        .execute(
            "UPDATE upstream_contributions SET claim_issue_id=NULL, claim_execution_id=NULL, \
             claimed_at_ms=NULL WHERE id=?1 AND claim_execution_id=?2",
            (id.to_string(), execution_id.to_string()),
        )
        .await?;
    Ok(released > 0)
}

/// Where an execution stands as a round of the contribution `id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundStanding {
    /// The execution exists and is running or held. Only the holder of the
    /// PR's reservation can have inserted it, and no filing can take the PR
    /// over while it is live.
    Live,
    /// The execution does not exist yet, and its filing holds the PR's
    /// reservation within [`RESERVATION_TTL_MS`].
    Reserved,
    /// The execution exists and has ended.
    Ended,
    /// The execution does not exist and its filing's reservation is gone or
    /// past its lifetime: another filing took the PR over, or may at any
    /// moment, so the execution may never be inserted.
    Lost,
}

/// Where `execution_id` stands as a round of contribution `id` at `now_ms`.
pub async fn round_standing(
    db: &LocalDb,
    id: &str,
    execution_id: &str,
    now_ms: i64,
) -> DbResult<RoundStanding> {
    let (status, claimed_at_ms) = db
        .query_opt(
            "SELECT (SELECT status FROM executions WHERE id = ?2), \
                    (SELECT claimed_at_ms FROM upstream_contributions \
                      WHERE id = ?1 AND claim_execution_id = ?2)",
            (id.to_string(), execution_id.to_string()),
            |r| Ok((r.opt_text(0)?, r.opt_i64(1)?)),
        )
        .await?
        .unwrap_or_default();
    Ok(match (status.as_deref(), claimed_at_ms) {
        (Some("running" | "held"), _) => RoundStanding::Live,
        (Some(_), _) => RoundStanding::Ended,
        (None, Some(claimed)) if now_ms < claimed + RESERVATION_TTL_MS => RoundStanding::Reserved,
        (None, _) => RoundStanding::Lost,
    })
}

/// The issue that stewards the PR as committed now. A reservation is
/// provisional and never names the steward: the steward moves only in the
/// transaction that inserts the reservation's execution.
pub async fn committed_steward(db: &LocalDb, id: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT filing_issue_id FROM upstream_contributions WHERE id = ?1",
        (id.to_string(),),
        |r| r.opt_text(0),
    )
    .await
    .map(Option::flatten)
}

/// Record a GitHub observation of the PR's state, made by a read that began
/// at `observed_at_ms`. `settled_at` is GitHub's `merged_at` or `closed_at`
/// for a settled PR, as GitHub reports it. An observation older than the
/// row's latest (a read begun before a filing read the PR reopened, say)
/// changes nothing, so a round never inherits the settlement of the round
/// before it. Returns whether the state changed.
pub async fn observe_state(
    db: &LocalDb,
    id: &str,
    state: ContributionState,
    merged_sha: Option<&str>,
    settled_at: Option<&str>,
    observed_at_ms: i64,
) -> DbResult<bool> {
    let changed = db
        .execute(
            "UPDATE upstream_contributions SET state=?2, merged_sha=COALESCE(?3, merged_sha), \
             settled_at=COALESCE(?5, settled_at), state_observed_at_ms=?4, \
             final_activity_due_at_ms=CASE WHEN pr_number IS NOT NULL \
               AND state IN ('draft','open') AND ?2 IN ('merged','closed') THEN ?4 \
               WHEN ?2 IN ('draft','open') THEN NULL ELSE final_activity_due_at_ms END \
             WHERE id=?1 AND state<>?2 AND state_observed_at_ms<=?4",
            params![
                id.to_string(),
                state.as_str(),
                merged_sha.map(str::to_string),
                observed_at_ms,
                settled_at.map(str::to_string)
            ],
        )
        .await?;
    if changed == 0 {
        db.execute(
            "UPDATE upstream_contributions SET state_observed_at_ms=?3 \
             WHERE id=?1 AND state=?2 AND state_observed_at_ms<=?3",
            params![id.to_string(), state.as_str(), observed_at_ms],
        )
        .await?;
    }
    Ok(changed > 0)
}

/// The status a settlement records when the steward was `failed` as the PR
/// settled: Cairn left the issue as it was and only told its filer.
pub const LEFT_UNRESOLVED: &str = "unresolved";

/// Cairn's resolution of one round's steward after upstream settled the PR,
/// with GitHub's observation as its evidence. It is written as an intent and
/// applied by the write that resolves the issue. The observation is
/// snapshotted into it, so a later observation of the PR never rewrites an
/// applied settlement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContributionSettlement {
    pub id: String,
    pub contribution_id: String,
    /// The round this settles: the execution its reservation promoted.
    pub round_execution_id: String,
    /// The issue Cairn resolves: the round's steward.
    pub issue_id: String,
    /// `done` (upstream merged the PR), `closed`, or [`LEFT_UNRESOLVED`].
    pub status: String,
    pub state: ContributionState,
    pub merged_sha: Option<String>,
    /// GitHub's `merged_at` or `closed_at`, as GitHub reports it.
    pub settled_at: Option<String>,
    /// When Cairn observed the PR settled.
    pub observed_at_ms: i64,
    /// The resolution attempt holding the intent; `None` once it is applied
    /// or its attempt released it.
    pub holder: Option<String>,
    /// When the issue's resolving write applied it; `None` while it is an
    /// intent.
    pub applied_at_ms: Option<i64>,
    /// When the filer was told; `None` until a notice has gone out.
    pub filer_told_at_ms: Option<i64>,
}

const SETTLEMENT_COLUMNS: &str = "id,contribution_id,round_execution_id,issue_id,status,state,\
     merged_sha,settled_at,observed_at_ms,holder,applied_at_ms,filer_told_at_ms";

fn settlement_row(r: &crate::turso::Row) -> DbResult<ContributionSettlement> {
    Ok(ContributionSettlement {
        id: r.text(0)?,
        contribution_id: r.text(1)?,
        round_execution_id: r.text(2)?,
        issue_id: r.text(3)?,
        status: r.text(4)?,
        state: ContributionState::parse(&r.text(5)?)?,
        merged_sha: r.opt_text(6)?,
        settled_at: r.opt_text(7)?,
        observed_at_ms: r.i64(8)?,
        holder: r.opt_text(9)?,
        applied_at_ms: r.opt_i64(10)?,
        filer_told_at_ms: r.opt_i64(11)?,
    })
}

/// A settled PR's current round, as read: the execution that round is and
/// the issue that stewards it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledRound {
    pub contribution_id: String,
    pub round_execution_id: String,
    pub steward: String,
}

/// The PR's current round, if upstream has settled the PR and a round
/// stewards it.
pub async fn settled_round(db: &LocalDb, id: &str) -> DbResult<Option<SettledRound>> {
    let contribution_id = id.to_string();
    db.query_opt(
        "SELECT steward_execution_id, filing_issue_id FROM upstream_contributions \
          WHERE id=?1 AND state IN ('merged','closed') \
            AND steward_execution_id IS NOT NULL AND filing_issue_id IS NOT NULL",
        (id.to_string(),),
        move |r| {
            Ok(SettledRound {
                contribution_id: contribution_id.clone(),
                round_execution_id: r.text(0)?,
                steward: r.text(1)?,
            })
        },
    )
    .await
}

/// The settlement with this id.
pub async fn settlement(
    db: &LocalDb,
    settlement_id: &str,
) -> DbResult<Option<ContributionSettlement>> {
    db.query_opt(
        format!("SELECT {SETTLEMENT_COLUMNS} FROM upstream_contribution_settlements WHERE id=?1"),
        (settlement_id.to_string(),),
        settlement_row,
    )
    .await
}

/// The settlement of `round_execution_id`'s round of the contribution, if it
/// has one.
pub async fn round_settlement(
    db: &LocalDb,
    contribution_id: &str,
    round_execution_id: &str,
) -> DbResult<Option<ContributionSettlement>> {
    db.query_opt(
        format!(
            "SELECT {SETTLEMENT_COLUMNS} FROM upstream_contribution_settlements \
             WHERE contribution_id=?1 AND round_execution_id=?2"
        ),
        (contribution_id.to_string(), round_execution_id.to_string()),
        settlement_row,
    )
    .await
}

/// Every settlement of the contribution, oldest first.
pub async fn settlements(
    db: &LocalDb,
    contribution_id: &str,
) -> DbResult<Vec<ContributionSettlement>> {
    db.query_all(
        format!(
            "SELECT {SETTLEMENT_COLUMNS} FROM upstream_contribution_settlements \
             WHERE contribution_id=?1 ORDER BY created_at_ms, id"
        ),
        (contribution_id.to_string(),),
        settlement_row,
    )
    .await
}

/// The contribution's settlements Cairn has intended and not applied, of any
/// round.
pub async fn pending_settlements(
    db: &LocalDb,
    contribution_id: &str,
) -> DbResult<Vec<ContributionSettlement>> {
    db.query_all(
        format!(
            "SELECT {SETTLEMENT_COLUMNS} FROM upstream_contribution_settlements \
             WHERE contribution_id=?1 AND applied_at_ms IS NULL ORDER BY created_at_ms, id"
        ),
        (contribution_id.to_string(),),
        settlement_row,
    )
    .await
}

/// The contribution's applied settlements whose filer has not been told, of
/// any round.
pub async fn untold_settlements(
    db: &LocalDb,
    contribution_id: &str,
) -> DbResult<Vec<ContributionSettlement>> {
    db.query_all(
        format!(
            "SELECT {SETTLEMENT_COLUMNS} FROM upstream_contribution_settlements \
             WHERE contribution_id=?1 AND applied_at_ms IS NOT NULL \
               AND filer_told_at_ms IS NULL ORDER BY applied_at_ms, id"
        ),
        (contribution_id.to_string(),),
        settlement_row,
    )
    .await
}

/// The id of `round_execution_id`'s settlement of the contribution. A round
/// has at most one, so the id is its notice's stable key.
fn settlement_id(contribution_id: &str, round_execution_id: &str) -> String {
    format!("{contribution_id}:{round_execution_id}")
}

/// Write `round`'s settlement as an intent to resolve its steward to the
/// status the PR's settled state gives (`done` for a merge, `closed` for a
/// close), snapshotting GitHub's observation as its evidence. It is held by
/// no attempt until one takes it ([`take_settlement`]), and the write that
/// resolves the issue applies it ([`apply_settlement_conn`]).
///
/// One exclusive transaction writes it, and only while the contribution
/// still names `round` as its steward's round and is settled; a claim, which
/// is exclusive too, either finds it and refuses or comes first and leaves
/// nothing to write. An intent already written for the round takes the
/// latest observation; an applied settlement is left as it is. Returns the
/// round's settlement, or `None` when another round owns the PR or it is
/// open again, and nothing was written.
pub async fn open_settlement(
    db: &LocalDb,
    round: &SettledRound,
    at_ms: i64,
) -> DbResult<Option<ContributionSettlement>> {
    let round = round.clone();
    db.exclusive(move |conn| {
        let round = round.clone();
        Box::pin(async move {
            let observed = {
                let mut rows = conn
                    .query(
                        "SELECT state, merged_sha, settled_at, state_observed_at_ms \
                           FROM upstream_contributions \
                          WHERE id=?1 AND steward_execution_id=?2 AND filing_issue_id=?3 \
                            AND state IN ('merged','closed')",
                        params![
                            round.contribution_id.clone(),
                            round.round_execution_id.clone(),
                            round.steward.clone()
                        ],
                    )
                    .await?;
                match rows.next().await? {
                    Some(r) => Some((
                        ContributionState::parse(&r.text(0)?)?,
                        r.opt_text(1)?,
                        r.opt_text(2)?,
                        r.i64(3)?,
                    )),
                    None => None,
                }
            };
            let Some((state, merged_sha, settled_at, observed_at_ms)) = observed else {
                return Ok(None);
            };
            let status = match state {
                ContributionState::Merged => "done",
                _ => "closed",
            };
            let id = settlement_id(&round.contribution_id, &round.round_execution_id);
            let refreshed = conn
                .execute(
                    "UPDATE upstream_contribution_settlements SET status=?2, state=?3, \
                     merged_sha=?4, settled_at=?5, observed_at_ms=?6 \
                     WHERE id=?1 AND applied_at_ms IS NULL",
                    params![
                        id.clone(),
                        status,
                        state.as_str(),
                        merged_sha.clone(),
                        settled_at.clone(),
                        observed_at_ms
                    ],
                )
                .await?;
            if refreshed == 0 {
                // No intent yet, or the round's settlement is applied and
                // stays as it is.
                conn.execute(
                    format!(
                        "INSERT INTO upstream_contribution_settlements \
                         ({SETTLEMENT_COLUMNS},created_at_ms) \
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,NULL,NULL,NULL,?10) \
                         ON CONFLICT(id) DO NOTHING"
                    ),
                    params![
                        id.clone(),
                        round.contribution_id.clone(),
                        round.round_execution_id.clone(),
                        round.steward.clone(),
                        status,
                        state.as_str(),
                        merged_sha,
                        settled_at,
                        observed_at_ms,
                        at_ms
                    ],
                )
                .await?;
            }
            let mut rows = conn
                .query(
                    format!(
                        "SELECT {SETTLEMENT_COLUMNS} FROM upstream_contribution_settlements \
                         WHERE id=?1"
                    ),
                    (id,),
                )
                .await?;
            rows.next().await?.map(|r| settlement_row(&r)).transpose()
        })
    })
    .await
}

/// Hand the intent `settlement_id` to the resolution attempt `holder`,
/// replacing an attempt that ended without applying it. Returns whether
/// `holder` now holds it: `false` when it was applied or dropped meanwhile.
pub async fn take_settlement(db: &LocalDb, settlement_id: &str, holder: &str) -> DbResult<bool> {
    let held = db
        .execute(
            "UPDATE upstream_contribution_settlements SET holder=?2 \
             WHERE id=?1 AND applied_at_ms IS NULL",
            (settlement_id.to_string(), holder.to_string()),
        )
        .await?;
    Ok(held > 0)
}

/// An intent on an issue, held by a resolution attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldIntent {
    pub settlement_id: String,
    pub status: String,
    pub holder: String,
}

/// The intents on `issue_id` that an attempt holds, read by the write that
/// resolves the issue. One indexed lookup that finds nothing for an issue
/// no attempt is resolving.
pub async fn held_intents_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Vec<HeldIntent>> {
    let mut rows = conn
        .query(
            "SELECT id, status, holder FROM upstream_contribution_settlements \
              WHERE issue_id=?1 AND holder IS NOT NULL AND applied_at_ms IS NULL",
            (issue_id.to_string(),),
        )
        .await?;
    let mut held = Vec::new();
    while let Some(r) = rows.next().await? {
        held.push(HeldIntent {
            settlement_id: r.text(0)?,
            status: r.text(1)?,
            holder: r.text(2)?,
        });
    }
    Ok(held)
}

/// Apply `holder`'s intent in the write that resolves its issue, so the
/// settlement is recorded exactly when Cairn's own resolution happened.
pub async fn apply_settlement_conn(
    conn: &TrackedConnection,
    settlement_id: &str,
    holder: &str,
    at_ms: i64,
) -> DbResult<bool> {
    let applied = conn
        .execute(
            "UPDATE upstream_contribution_settlements SET applied_at_ms=?3, holder=NULL \
             WHERE id=?1 AND holder=?2 AND applied_at_ms IS NULL",
            params![settlement_id.to_string(), holder.to_string(), at_ms],
        )
        .await?;
    Ok(applied > 0)
}

/// The attempt `holder` has ended; an intent it did not apply stays pending
/// for the next refresh, held by no one.
pub async fn release_settlement(db: &LocalDb, settlement_id: &str, holder: &str) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contribution_settlements SET holder=NULL WHERE id=?1 AND holder=?2",
        (settlement_id.to_string(), holder.to_string()),
    )
    .await?;
    Ok(())
}

/// Drop the intent `settlement_id`, whose issue someone else resolved: Cairn
/// records no resolution of that round. An applied settlement is never
/// dropped. Returns whether it was dropped.
pub async fn abandon_settlement(db: &LocalDb, settlement_id: &str) -> DbResult<bool> {
    let dropped = db
        .execute(
            "DELETE FROM upstream_contribution_settlements \
             WHERE id=?1 AND applied_at_ms IS NULL",
            (settlement_id.to_string(),),
        )
        .await?;
    Ok(dropped > 0)
}

/// Record the intent `settlement_id` as [`LEFT_UNRESOLVED`]: its steward was
/// `failed` as the PR settled and Cairn left it so. Nothing resolves, so it
/// is applied at once. Returns whether this call recorded it: `false` when
/// it was applied or dropped meanwhile.
pub async fn record_left_unresolved(
    db: &LocalDb,
    settlement_id: &str,
    at_ms: i64,
) -> DbResult<bool> {
    let recorded = db
        .execute(
            format!(
                "UPDATE upstream_contribution_settlements SET status='{LEFT_UNRESOLVED}', \
                 holder=NULL, applied_at_ms=?2 WHERE id=?1 AND applied_at_ms IS NULL"
            ),
            params![settlement_id.to_string(), at_ms],
        )
        .await?;
    Ok(recorded > 0)
}

/// The filer of the applied settlement `settlement_id` has been told; the
/// first time stands. Returns whether the marker was set.
pub async fn mark_filer_told(db: &LocalDb, settlement_id: &str, at_ms: i64) -> DbResult<bool> {
    let marked = db
        .execute(
            "UPDATE upstream_contribution_settlements SET filer_told_at_ms=?2 \
             WHERE id=?1 AND applied_at_ms IS NOT NULL AND filer_told_at_ms IS NULL",
            params![settlement_id.to_string(), at_ms],
        )
        .await?;
    Ok(marked > 0)
}

/// An `update` act pushed the PR's head on origin. `confirmed_head` is the
/// head when GitHub showed it on the PR, and only then does the row's known
/// head move; an unconfirmed push leaves it where GitHub last confirmed it.
pub async fn record_update(
    db: &LocalDb,
    id: &str,
    request_id: &str,
    confirmed_head: Option<&str>,
) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contributions SET last_update_request_id=?2, \
         last_known_head_sha=COALESCE(?3, last_known_head_sha) WHERE id=?1",
        params![
            id.to_string(),
            request_id.to_string(),
            confirmed_head.map(str::to_string)
        ],
    )
    .await?;
    Ok(())
}

/// GitHub shows `head` as the PR's head: an `update` whose push origin took
/// but GitHub had not shown is confirmed `done`, and the row's known head
/// moves to it. Returns whether one was confirmed.
pub async fn confirm_update(db: &LocalDb, id: &str, head: &str) -> DbResult<bool> {
    let confirmed = db
        .execute(
            "UPDATE upstream_contribution_acts SET outcome='done' WHERE contribution_id=?1 \
             AND act='update' AND outcome='unconfirmed' AND new_head=?2",
            params![id.to_string(), head.to_string()],
        )
        .await?;
    if confirmed > 0 {
        db.execute(
            "UPDATE upstream_contributions SET last_known_head_sha=?2 WHERE id=?1",
            params![id.to_string(), head.to_string()],
        )
        .await?;
    }
    Ok(confirmed > 0)
}

/// Whether an act with this outcome put its head on origin: `done`, or an
/// `unconfirmed` update GitHub had not yet shown on the PR.
pub fn reached_origin(outcome: Option<&str>) -> bool {
    matches!(outcome, Some("done" | "unconfirmed"))
}

/// One operator-accepted act on a contribution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContributionActRow {
    pub id: String,
    pub contribution_id: String,
    pub request_id: String,
    pub acceptance_id: Option<String>,
    /// The execution the act serves: the round an `adopt` starts, or the
    /// round whose head an `update` pushes.
    pub execution_id: Option<String>,
    /// `adopt`, `update`, `open` or `comment`.
    pub act: String,
    pub old_head: Option<String>,
    pub new_head: Option<String>,
    pub title_sha256: Option<String>,
    pub body_sha256: Option<String>,
    pub in_reply_to: Option<String>,
    /// `done`, `unconfirmed` (an `update` origin took that GitHub has not yet
    /// shown on the PR), `failed` or `inconclusive`; `None` until it settles.
    pub outcome: Option<String>,
    /// Which credential acted, described; never an account Cairn did not verify.
    pub credential: Option<String>,
    /// What GitHub later reported as the actor, as GitHub's report.
    pub observed_github_actor: Option<String>,
    pub at_ms: i64,
}

const ACT_COLUMNS: &str = "id,contribution_id,request_id,acceptance_id,execution_id,act,\
     old_head,new_head,outcome,credential,observed_github_actor,at_ms,title_sha256,body_sha256,\
     in_reply_to";

fn act_row(r: &crate::turso::Row) -> DbResult<ContributionActRow> {
    Ok(ContributionActRow {
        id: r.text(0)?,
        contribution_id: r.text(1)?,
        request_id: r.text(2)?,
        acceptance_id: r.opt_text(3)?,
        execution_id: r.opt_text(4)?,
        act: r.text(5)?,
        old_head: r.opt_text(6)?,
        new_head: r.opt_text(7)?,
        outcome: r.opt_text(8)?,
        credential: r.opt_text(9)?,
        observed_github_actor: r.opt_text(10)?,
        at_ms: r.i64(11)?,
        title_sha256: r.opt_text(12)?,
        body_sha256: r.opt_text(13)?,
        in_reply_to: r.opt_text(14)?,
    })
}

/// The settled `adopt` act that started `execution_id`'s round, if the
/// operator has accepted one and it is done. `new_head` is the fork tip the
/// round's branch starts at, verified against GitHub at acceptance.
pub async fn adopted_for_execution(
    db: &LocalDb,
    execution_id: &str,
) -> DbResult<Option<ContributionActRow>> {
    db.query_opt(
        format!(
            "SELECT {ACT_COLUMNS} FROM upstream_contribution_acts \
             WHERE execution_id=?1 AND act='adopt' AND outcome='done' \
             ORDER BY at_ms DESC, id DESC LIMIT 1"
        ),
        (execution_id.to_string(),),
        act_row,
    )
    .await
}

/// Journal an act once per request; a second record for the same request
/// (a retried dispatch) leaves the first.
pub async fn record_act(db: &LocalDb, act: &ContributionActRow) -> DbResult<()> {
    db.execute(
        format!(
            "INSERT INTO upstream_contribution_acts ({ACT_COLUMNS}) VALUES \
             (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15) ON CONFLICT(request_id) DO NOTHING"
        ),
        params![
            act.id.clone(),
            act.contribution_id.clone(),
            act.request_id.clone(),
            act.acceptance_id.clone(),
            act.execution_id.clone(),
            act.act.clone(),
            act.old_head.clone(),
            act.new_head.clone(),
            act.outcome.clone(),
            act.credential.clone(),
            act.observed_github_actor.clone(),
            act.at_ms,
            act.title_sha256.clone(),
            act.body_sha256.clone(),
            act.in_reply_to.clone()
        ],
    )
    .await?;
    Ok(())
}

pub async fn settle_act(
    db: &LocalDb,
    request_id: &str,
    outcome: &str,
    observed_github_actor: Option<&str>,
) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contribution_acts SET outcome=?2, \
         observed_github_actor=COALESCE(?3, observed_github_actor) WHERE request_id=?1",
        params![
            request_id.to_string(),
            outcome.to_string(),
            observed_github_actor.map(str::to_string)
        ],
    )
    .await?;
    Ok(())
}

/// Every act on a contribution, oldest first.
pub async fn acts(db: &LocalDb, contribution_id: &str) -> DbResult<Vec<ContributionActRow>> {
    db.query_all(
        format!(
            "SELECT {ACT_COLUMNS} FROM upstream_contribution_acts WHERE contribution_id=?1 \
             ORDER BY at_ms, id"
        ),
        (contribution_id.to_string(),),
        act_row,
    )
    .await
}

/// Whether an `update` on this contribution has ever settled done, confirmed
/// on the PR. The first update of an imported PR carries the grandfathering
/// sentence.
pub async fn has_done_update(db: &LocalDb, contribution_id: &str) -> DbResult<bool> {
    Ok(pushed_done(&acts(db, contribution_id).await?))
}

fn pushed_done(acts: &[ContributionActRow]) -> bool {
    acts.iter().any(|act| {
        act.act == "update" && act.new_head.is_some() && act.outcome.as_deref() == Some("done")
    })
}

#[cfg(test)]
mod pushed_done_tests {
    use super::*;

    #[test]
    fn an_edit_before_the_first_push_keeps_the_imported_pr_grandfathered() {
        let act = |new_head: Option<&str>, outcome: &str| ContributionActRow {
            id: "a".into(),
            contribution_id: "c".into(),
            request_id: "r".into(),
            acceptance_id: None,
            execution_id: None,
            act: "update".into(),
            old_head: Some("o".into()),
            new_head: new_head.map(str::to_string),
            title_sha256: Some("t".into()),
            body_sha256: None,
            in_reply_to: None,
            outcome: Some(outcome.into()),
            credential: None,
            observed_github_actor: None,
            at_ms: 0,
        };
        assert!(!pushed_done(&[act(None, "done")]));
        assert!(!pushed_done(&[act(Some("h"), "unconfirmed")]));
        assert!(pushed_done(&[act(None, "done"), act(Some("h"), "done")]));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActivityKind {
    Review,
    ReviewComment,
    IssueComment,
}

impl ActivityKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Review => "review",
            Self::ReviewComment => "review_comment",
            Self::IssueComment => "issue_comment",
        }
    }
}

#[derive(Clone, Debug)]
pub struct ActivityItem {
    pub kind: ActivityKind,
    pub github_id: i64,
    pub author: String,
    pub author_association: Option<String>,
    pub review_state: Option<String>,
    pub url: String,
    pub created_at: String,
    pub created_at_ms: i64,
    pub excerpt: String,
}

#[derive(Debug)]
pub struct ActivityBatch {
    pub key: String,
    pub recipient: Option<String>,
    pub items: Vec<ActivityItem>,
}

/// Observe every item atomically. An existing item cannot seed a new batch key.
pub async fn record_activity(
    db: &LocalDb,
    id: &str,
    items: Vec<ActivityItem>,
    now: i64,
) -> DbResult<()> {
    let id = id.to_string();
    db.write(move |conn| {
        let (id, items) = (id.clone(), items.clone());
        Box::pin(async move {
            conn.execute(
                "UPDATE upstream_contributions SET activity_since_ms=?2
                 WHERE id=?1 AND activity_since_ms IS NULL",
                params![id.as_str(), now],
            )
            .await?;
            let since = {
                let mut rows = conn
                    .query(
                        "SELECT activity_since_ms FROM upstream_contributions WHERE id=?1",
                        params![id.as_str()],
                    )
                    .await?;
                let Some(r) = rows.next().await? else {
                    return Ok(());
                };
                r.i64(0)?
            };
            let mut batch_key = None;
            for item in items {
                let baseline = item.created_at_ms < since;
                let key = (!baseline).then(|| {
                    batch_key.clone().unwrap_or_else(|| {
                        format!(
                            "upstream-activity:{id}:{}:{}",
                            item.kind.as_str(),
                            item.github_id
                        )
                    })
                });
                let excerpt: String = item.excerpt.chars().take(2_000).collect();
                let inserted = conn
                    .execute(
                        "INSERT INTO upstream_contribution_activity
                     (contribution_id,kind,github_id,author,author_association,review_state,
                      url,created_at,excerpt,baseline,batch_key,observed_at_ms)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)
                     ON CONFLICT(contribution_id,kind,github_id) DO NOTHING",
                        params![
                            id.as_str(),
                            item.kind.as_str(),
                            item.github_id,
                            item.author,
                            item.author_association,
                            item.review_state,
                            item.url,
                            item.created_at,
                            excerpt,
                            i64::from(baseline),
                            key.clone(),
                            now
                        ],
                    )
                    .await?;
                if inserted != 0 && key.is_some() {
                    batch_key = key;
                }
            }
            conn.execute(
                "UPDATE upstream_contributions SET final_activity_due_at_ms=NULL
                 WHERE id=?1 AND final_activity_due_at_ms<=?2",
                params![id.as_str(), now],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

pub async fn owed_activity_batches(db: &LocalDb, id: &str) -> DbResult<Vec<ActivityBatch>> {
    let rows = db.query_all(
        "SELECT batch_key,recipient,kind,github_id,author,author_association,review_state,url,created_at,excerpt
         FROM upstream_contribution_activity
         WHERE contribution_id=?1 AND delivered_at_ms IS NULL AND batch_key IS NOT NULL
         ORDER BY batch_key,created_at,kind,github_id",
        params![id],
        |r| {
            let kind = match r.text(2)?.as_str() {
                "review" => ActivityKind::Review,
                "review_comment" => ActivityKind::ReviewComment,
                "issue_comment" => ActivityKind::IssueComment,
                other => return Err(DbError::internal(format!("unknown upstream activity kind {other}"))),
            };
            Ok((r.text(0)?, r.opt_text(1)?, ActivityItem {
                kind, github_id: r.i64(3)?, author: r.text(4)?, author_association: r.opt_text(5)?,
                review_state: r.opt_text(6)?, url: r.text(7)?, created_at: r.text(8)?,
                created_at_ms: 0, excerpt: r.text(9)?,
            }))
        },
    ).await?;
    let mut batches: Vec<ActivityBatch> = Vec::new();
    for (key, recipient, item) in rows {
        if let Some(batch) = batches.last_mut().filter(|batch| batch.key == key) {
            batch.items.push(item);
        } else {
            batches.push(ActivityBatch {
                key,
                recipient,
                items: vec![item],
            });
        }
    }
    Ok(batches)
}

/// Pin the address before the push so a replay cannot switch jobs when the
/// contribution has settled or moved to another steward round meanwhile.
pub async fn address_activity_batch(db: &LocalDb, key: &str, recipient: &str) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contribution_activity SET recipient=?2
         WHERE batch_key=?1 AND recipient IS NULL",
        params![key, recipient],
    )
    .await?;
    Ok(())
}

pub async fn mark_batch_delivered(
    db: &LocalDb,
    key: &str,
    recipient: &str,
    now: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contribution_activity SET recipient=?2, delivered_at_ms=?3
         WHERE batch_key=?1 AND delivered_at_ms IS NULL",
        params![key, recipient, now],
    )
    .await?;
    Ok(())
}

pub async fn settled_at_ms(db: &LocalDb, id: &str) -> DbResult<Option<i64>> {
    Ok(db
        .query_opt(
            "SELECT settled_at FROM upstream_contributions WHERE id=?1",
            (id.to_string(),),
            |r| r.opt_text(0),
        )
        .await?
        .flatten()
        .and_then(|at| chrono::DateTime::parse_from_rfc3339(&at).ok())
        .map(|at| at.timestamp_millis()))
}

pub async fn final_activity_due(db: &LocalDb, id: &str) -> DbResult<bool> {
    db.query_opt(
        "SELECT final_activity_due_at_ms IS NOT NULL FROM upstream_contributions WHERE id=?1",
        (id.to_string(),),
        |r| Ok(r.i64(0)? != 0),
    )
    .await
    .map(|value| value.unwrap_or_default())
}

/// Rows requiring a GitHub read or local reconciliation. Settled source
/// contributions still need their record marks and issue references retried.
pub async fn pollable(db: &LocalDb) -> DbResult<Vec<ContributionRow>> {
    use super::fork_ledger::{OWED_REFERENCE, UNMARKED};

    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM upstream_contributions c
             WHERE (pr_number IS NOT NULL AND state IN ('draft','open'))
                OR final_activity_due_at_ms IS NOT NULL
                OR EXISTS (SELECT 1 FROM upstream_contribution_settlements s
                 WHERE s.contribution_id=c.id AND (s.applied_at_ms IS NULL OR s.filer_told_at_ms IS NULL))
                OR EXISTS (SELECT 1 FROM upstream_contribution_activity a
                 WHERE a.contribution_id=c.id AND a.delivered_at_ms IS NULL AND a.batch_key IS NOT NULL)
                OR (state IN ('merged','closed') AND pr_number IS NOT NULL
                    AND opened_by_request_id IS NOT NULL AND EXISTS (
                 SELECT 1 FROM upstream_contribution_sources s
                 WHERE s.contribution_id=c.id AND {OWED_REFERENCE}))
                OR (state='merged' AND pr_number IS NOT NULL AND merged_sha IS NOT NULL AND EXISTS (
                 SELECT 1 FROM upstream_contribution_sources s
                 WHERE s.contribution_id=c.id AND {UNMARKED}))
             ORDER BY c.created_at_ms,c.id"
        ),
        (),
        row,
    ).await
}
