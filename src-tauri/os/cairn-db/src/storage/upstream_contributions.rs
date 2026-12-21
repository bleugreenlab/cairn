use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;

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

fn insert_imported_sql() -> String {
    format!(
        "INSERT INTO upstream_contributions ({COLUMNS},activity_since_ms) VALUES \
         (?1,?2,?3,?4,?5,?6,?7,NULL,'imported',NULL,NULL,?8,?9,?10,?11,?9,NULL,?8,NULL,?9,?9)"
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveRound {
    pub issue_id: String,
    pub project_key: String,
    pub issue_number: i64,
    pub execution_seq: i64,
    pub status: String,
}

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

pub async fn live_round(db: &LocalDb, contribution_id: &str) -> DbResult<Option<LiveRound>> {
    db.query_opt(
        LIVE_ROUND,
        live_round_params(contribution_id),
        live_round_row,
    )
    .await
}

pub const RESERVATION_TTL_MS: i64 = 10 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    Reserved {
        row: Box<ContributionRow>,
    },
    Live {
        round: LiveRound,
    },
    Held {
        execution_id: String,
        issue_id: Option<String>,
        project_key: Option<String>,
        issue_number: Option<i64>,
    },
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

const PROMOTE_RESERVATION: &str = "UPDATE upstream_contributions SET \
     filing_issue_id=claim_issue_id, steward_execution_id=claim_execution_id, \
     claim_issue_id=NULL, claim_execution_id=NULL, claimed_at_ms=NULL \
     WHERE id=?1 AND claim_execution_id=?2";

const RESERVE: &str = "UPDATE upstream_contributions SET head_repository=?2, head_ref=?3, \
     base_ref=?4, state=?5, state_observed_at_ms=?6, claim_issue_id=?7, claim_execution_id=?8, \
     claimed_at_ms=?6, merged_sha=NULL, settled_at=NULL WHERE id=?1";

const PENDING_SETTLEMENT: &str = "SELECT s.issue_id, p.key, i.number \
       FROM upstream_contribution_settlements s \
       LEFT JOIN issues i ON i.id = s.issue_id \
       LEFT JOIN projects p ON p.id = i.project_id \
      WHERE s.contribution_id = ?1 AND s.applied_at_ms IS NULL LIMIT 1";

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

pub const RESERVATION_LOST: &str = "this filing no longer holds the pull request's reservation: \
     it expired and another filing took it over, or it was released. No execution was started.";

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

pub const RESERVED_ISSUE_RESOLVED: &str = "the filing issue was resolved before its execution \
     existed, and an execution on a resolved issue never starts, so none was started. File a new \
     issue with `execution.contribution` to steward the pull request.";

pub async fn settle_claim(db: &LocalDb, id: &str, execution_id: &str) -> DbResult<bool> {
    let settled = db
        .execute(
            PROMOTE_RESERVATION,
            (id.to_string(), execution_id.to_string()),
        )
        .await?;
    Ok(settled > 0)
}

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundStanding {
    Live,
    Reserved,
    Ended,
    Lost,
}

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

pub async fn committed_steward(db: &LocalDb, id: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT filing_issue_id FROM upstream_contributions WHERE id = ?1",
        (id.to_string(),),
        |r| r.opt_text(0),
    )
    .await
    .map(Option::flatten)
}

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

pub const LEFT_UNRESOLVED: &str = "unresolved";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContributionSettlement {
    pub id: String,
    pub contribution_id: String,
    pub round_execution_id: String,
    pub issue_id: String,
    pub status: String,
    pub state: ContributionState,
    pub merged_sha: Option<String>,
    pub settled_at: Option<String>,
    pub observed_at_ms: i64,
    pub holder: Option<String>,
    pub applied_at_ms: Option<i64>,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledRound {
    pub contribution_id: String,
    pub round_execution_id: String,
    pub steward: String,
}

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

fn settlement_id(contribution_id: &str, round_execution_id: &str) -> String {
    format!("{contribution_id}:{round_execution_id}")
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldIntent {
    pub settlement_id: String,
    pub status: String,
    pub holder: String,
}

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

pub async fn release_settlement(db: &LocalDb, settlement_id: &str, holder: &str) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contribution_settlements SET holder=NULL WHERE id=?1 AND holder=?2",
        (settlement_id.to_string(), holder.to_string()),
    )
    .await?;
    Ok(())
}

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

pub fn reached_origin(outcome: Option<&str>) -> bool {
    matches!(outcome, Some("done" | "unconfirmed"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContributionActRow {
    pub id: String,
    pub contribution_id: String,
    pub request_id: String,
    pub acceptance_id: Option<String>,
    pub execution_id: Option<String>,
    pub act: String,
    pub old_head: Option<String>,
    pub new_head: Option<String>,
    pub title_sha256: Option<String>,
    pub body_sha256: Option<String>,
    pub in_reply_to: Option<String>,
    pub outcome: Option<String>,
    pub credential: Option<String>,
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
