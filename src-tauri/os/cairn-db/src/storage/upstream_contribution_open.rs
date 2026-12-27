use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::upstream_contributions::{ContributionRow, ContributionState};
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;

fn error(message: impl Into<String>) -> DbError {
    DbError::internal(message)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Draft {
    pub id: String,
    pub request_id: String,
    pub contribution_id: String,
    pub title: String,
    pub body: String,
    pub created_at: i64,
}

pub async fn record_draft(db: &LocalDb, draft: &Draft) -> DbResult<()> {
    db.execute(
        "INSERT INTO upstream_contribution_drafts(id,request_id,contribution_id,title,body,created_at)
         VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(contribution_id) DO NOTHING",
        params![
            draft.id.clone(),
            draft.request_id.clone(),
            draft.contribution_id.clone(),
            draft.title.clone(),
            draft.body.clone(),
            draft.created_at
        ],
    )
    .await?;
    Ok(())
}

pub async fn drafts(db: &LocalDb, request_id: &str) -> DbResult<Vec<Draft>> {
    db.query_all(
        "SELECT id,request_id,contribution_id,title,body,created_at
           FROM upstream_contribution_drafts WHERE request_id=?1
          ORDER BY created_at DESC, id DESC",
        (request_id.to_string(),),
        |r| {
            Ok(Draft {
                id: r.text(0)?,
                request_id: r.text(1)?,
                contribution_id: r.text(2)?,
                title: r.text(3)?,
                body: r.text(4)?,
                created_at: r.i64(5)?,
            })
        },
    )
    .await
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SuppliedField {
    pub name: String,
    pub sha256: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldSupply {
    pub id: String,
    pub request_id: String,
    pub produced_revision: i64,
    pub operator_json: String,
    pub appearance_json: String,
    pub verification_json: String,
    pub fields: Vec<SuppliedField>,
    pub created_at: i64,
}

const SUPPLY_COLUMNS: &str = "id,request_id,produced_revision,operator_json,appearance_json,\
     verification_json,fields_json,created_at";

fn supply_row(r: &crate::turso::Row) -> DbResult<FieldSupply> {
    Ok(FieldSupply {
        id: r.text(0)?,
        request_id: r.text(1)?,
        produced_revision: r.i64(2)?,
        operator_json: r.text(3)?,
        appearance_json: r.text(4)?,
        verification_json: r.text(5)?,
        fields: serde_json::from_str(&r.text(6)?)
            .map_err(|e| error(format!("unreadable field supply: {e}")))?,
        created_at: r.i64(7)?,
    })
}

pub(crate) async fn insert_supply_conn(
    conn: &TrackedConnection,
    supply: &FieldSupply,
) -> DbResult<()> {
    let fields = serde_json::to_string(&supply.fields)
        .map_err(|e| error(format!("unencodable field supply: {e}")))?;
    conn.execute(
        &format!(
            "INSERT INTO upstream_contribution_field_supplies({SUPPLY_COLUMNS})
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)"
        ),
        params![
            supply.id.clone(),
            supply.request_id.clone(),
            supply.produced_revision,
            supply.operator_json.clone(),
            supply.appearance_json.clone(),
            supply.verification_json.clone(),
            fields,
            supply.created_at
        ],
    )
    .await?;
    Ok(())
}

pub async fn field_supplies(db: &LocalDb, request_id: &str) -> DbResult<Vec<FieldSupply>> {
    db.query_all(
        format!(
            "SELECT {SUPPLY_COLUMNS} FROM upstream_contribution_field_supplies
              WHERE request_id=?1 ORDER BY created_at, rowid"
        ),
        (request_id.to_string(),),
        supply_row,
    )
    .await
}

pub(crate) async fn field_supplies_conn(
    conn: &TrackedConnection,
    request_id: &str,
) -> DbResult<Vec<FieldSupply>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT {SUPPLY_COLUMNS} FROM upstream_contribution_field_supplies
                  WHERE request_id=?1 ORDER BY created_at, rowid"
            ),
            params![request_id.to_string()],
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(supply_row(&row)?);
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CurrentField {
    pub event_id: String,
    pub field: SuppliedField,
    pub supplied_at: i64,
}

pub fn newest_fields(supplies: &[FieldSupply]) -> BTreeMap<String, CurrentField> {
    let mut fields = BTreeMap::new();
    for supply in supplies {
        for field in &supply.fields {
            fields.insert(
                field.name.clone(),
                CurrentField {
                    event_id: supply.id.clone(),
                    field: field.clone(),
                    supplied_at: supply.created_at,
                },
            );
        }
    }
    fields
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StackChoiceRow {
    pub request_id: String,
    pub execution_id: String,
    pub choice: cairn_common::requests::StackChoice,
    pub chosen_facts_version: i64,
    pub chosen_at_ms: i64,
    pub replay_released: bool,
    pub appearance: Option<cairn_common::identity::AppearanceSnapshot>,
}

fn stack_choice_row(r: &crate::turso::Row) -> DbResult<StackChoiceRow> {
    Ok(StackChoiceRow {
        request_id: r.text(0)?,
        execution_id: r.text(1)?,
        choice: cairn_common::requests::StackChoice::parse(&r.text(2)?).map_err(error)?,
        chosen_facts_version: r.i64(3)?,
        chosen_at_ms: r.i64(4)?,
        replay_released: r.opt_i64(5)?.is_some(),
        appearance: r
            .opt_text(6)?
            .map(|value| serde_json::from_str(&value).map_err(|e| error(e.to_string())))
            .transpose()?,
    })
}

const STACK_CHOICE_COLUMNS: &str = "request_id,execution_id,choice,chosen_facts_version,\
     chosen_at_ms,replay_released_at_ms,appearance_json";

const STACK_CHOICE_LIVE: &str = "SELECT request_id,execution_id,choice,chosen_facts_version,\
     chosen_at_ms,replay_released_at_ms,appearance_json
       FROM upstream_contribution_stack_choices
      WHERE request_id=?1 AND cleared_at_ms IS NULL";

pub async fn waiting_stack_choices(db: &LocalDb) -> DbResult<Vec<StackChoiceRow>> {
    db.query_all(
        format!(
            "SELECT {STACK_CHOICE_COLUMNS} FROM upstream_contribution_stack_choices
              WHERE choice='wait' AND cleared_at_ms IS NULL ORDER BY chosen_at_ms"
        ),
        (),
        stack_choice_row,
    )
    .await
}

pub async fn stack_settled(db: &LocalDb, execution_id: &str) -> DbResult<bool> {
    Ok(db
        .query_opt(
            "SELECT 1 FROM upstream_contribution_stack_choices
              WHERE execution_id=?1 AND choice='wait' AND cleared_at_ms IS NOT NULL LIMIT 1",
            (execution_id.to_string(),),
            |r| r.i64(0),
        )
        .await?
        .is_some())
}

pub async fn stack_replay_released(db: &LocalDb, execution_id: &str) -> DbResult<bool> {
    Ok(db
        .query_opt(
            "SELECT 1 FROM upstream_contribution_stack_choices
              WHERE execution_id=?1 AND choice='wait' AND cleared_at_ms IS NULL
                AND replay_released_at_ms IS NOT NULL LIMIT 1",
            (execution_id.to_string(),),
            |r| r.i64(0),
        )
        .await?
        .is_some())
}

pub async fn release_stack_replay(db: &LocalDb, request_id: &str, at_ms: i64) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contribution_stack_choices SET replay_released_at_ms=?2
          WHERE request_id=?1 AND cleared_at_ms IS NULL AND replay_released_at_ms IS NULL",
        params![request_id.to_string(), at_ms],
    )
    .await?;
    Ok(())
}

pub async fn stack_choice(db: &LocalDb, request_id: &str) -> DbResult<Option<StackChoiceRow>> {
    db.query_opt(
        STACK_CHOICE_LIVE,
        (request_id.to_string(),),
        stack_choice_row,
    )
    .await
}

pub(crate) async fn stack_choice_conn(
    conn: &TrackedConnection,
    request_id: &str,
) -> DbResult<Option<StackChoiceRow>> {
    let mut rows = conn
        .query(STACK_CHOICE_LIVE, params![request_id.to_string()])
        .await?;
    match rows.next().await? {
        Some(row) => stack_choice_row(&row).map(Some),
        None => Ok(None),
    }
}

pub(crate) async fn record_stack_choice_conn(
    conn: &TrackedConnection,
    row: &StackChoiceRow,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO upstream_contribution_stack_choices
           (request_id,execution_id,choice,chosen_facts_version,chosen_at_ms,cleared_at_ms,appearance_json)
         VALUES(?1,?2,?3,?4,?5,NULL,?6)
         ON CONFLICT(request_id) DO UPDATE SET choice=excluded.choice,
           chosen_facts_version=excluded.chosen_facts_version,
           chosen_at_ms=excluded.chosen_at_ms, cleared_at_ms=NULL,
           replay_released_at_ms=NULL, appearance_json=excluded.appearance_json",
        params![
            row.request_id.clone(),
            row.execution_id.clone(),
            row.choice.as_str(),
            row.chosen_facts_version,
            row.chosen_at_ms,
            row.appearance.as_ref().map(serde_json::to_string).transpose().map_err(|e| error(e.to_string()))?
        ],
    )
    .await?;
    Ok(())
}

pub async fn clear_stack_choice(db: &LocalDb, request_id: &str, at_ms: i64) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contribution_stack_choices SET cleared_at_ms=?2
          WHERE request_id=?1 AND cleared_at_ms IS NULL",
        params![request_id.to_string(), at_ms],
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkPush {
    pub request_id: String,
    pub execution_id: String,
    pub origin_repository: String,
    pub head_branch: String,
    pub commit: String,
    pub intended_at_ms: i64,
    pub pushed_at_ms: Option<i64>,
    pub released_at_ms: Option<i64>,
    pub create_attempt_id: Option<String>,
}

const PUSH_COLUMNS: &str = "request_id,execution_id,origin_repository,head_branch,commit_sha,\
     intended_at_ms,pushed_at_ms,released_at_ms,create_attempt_id";

fn push_row(r: &crate::turso::Row) -> DbResult<ForkPush> {
    Ok(ForkPush {
        request_id: r.text(0)?,
        execution_id: r.text(1)?,
        origin_repository: r.text(2)?,
        head_branch: r.text(3)?,
        commit: r.text(4)?,
        intended_at_ms: r.i64(5)?,
        pushed_at_ms: r.opt_i64(6)?,
        released_at_ms: r.opt_i64(7)?,
        create_attempt_id: r.opt_text(8)?,
    })
}

pub async fn intend_create(
    db: &LocalDb,
    request_id: &str,
    commit: &str,
    attempt_id: &str,
) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contribution_fork_pushes SET create_attempt_id=?3
          WHERE request_id=?1 AND commit_sha=?2",
        params![
            request_id.to_string(),
            commit.to_string(),
            attempt_id.to_string()
        ],
    )
    .await?;
    Ok(())
}

pub async fn intend_fork_push(db: &LocalDb, push: &ForkPush) -> DbResult<()> {
    db.execute(
        format!(
            "INSERT INTO upstream_contribution_fork_pushes({PUSH_COLUMNS})
             VALUES(?1,?2,?3,?4,?5,?6,NULL,NULL,NULL)
             ON CONFLICT(request_id,commit_sha) DO UPDATE SET released_at_ms=NULL"
        ),
        params![
            push.request_id.clone(),
            push.execution_id.clone(),
            push.origin_repository.clone(),
            push.head_branch.clone(),
            push.commit.clone(),
            push.intended_at_ms
        ],
    )
    .await?;
    Ok(())
}

pub async fn mark_fork_pushed(
    db: &LocalDb,
    request_id: &str,
    commit: &str,
    at_ms: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE upstream_contribution_fork_pushes SET pushed_at_ms=COALESCE(pushed_at_ms,?3)
          WHERE request_id=?1 AND commit_sha=?2",
        params![request_id.to_string(), commit.to_string(), at_ms],
    )
    .await?;
    Ok(())
}

pub async fn fork_pushes(db: &LocalDb, request_id: &str) -> DbResult<Vec<ForkPush>> {
    db.query_all(
        format!(
            "SELECT {PUSH_COLUMNS} FROM upstream_contribution_fork_pushes
              WHERE request_id=?1 ORDER BY intended_at_ms, commit_sha"
        ),
        (request_id.to_string(),),
        push_row,
    )
    .await
}

pub async fn unreleased_fork_push(db: &LocalDb, execution_id: &str) -> DbResult<Option<ForkPush>> {
    db.query_opt(
        format!(
            "SELECT {PUSH_COLUMNS} FROM upstream_contribution_fork_pushes
              WHERE execution_id=?1 AND released_at_ms IS NULL
              ORDER BY intended_at_ms DESC LIMIT 1"
        ),
        (execution_id.to_string(),),
        push_row,
    )
    .await
}

pub async fn release_fork_pushes(
    db: &LocalDb,
    request_id: &str,
    at_ms: i64,
) -> DbResult<Vec<ForkPush>> {
    let released = db
        .query_all(
            format!(
                "SELECT {PUSH_COLUMNS} FROM upstream_contribution_fork_pushes
                  WHERE request_id=?1 AND released_at_ms IS NULL ORDER BY intended_at_ms"
            ),
            (request_id.to_string(),),
            push_row,
        )
        .await?;
    db.execute(
        "UPDATE upstream_contribution_fork_pushes SET released_at_ms=?2
          WHERE request_id=?1 AND released_at_ms IS NULL",
        params![request_id.to_string(), at_ms],
    )
    .await?;
    Ok(released)
}

#[derive(Debug, Clone)]
pub struct Opened {
    pub id: String,
    pub project_id: String,
    pub upstream_full_name: String,
    pub pr_number: i64,
    pub head_repository: String,
    pub head_ref: String,
    pub base_ref: String,
    pub base_sha_at_open: String,
    pub request_id: String,
    pub acceptance_id: String,
    pub execution_id: String,
    pub filing_issue_id: Option<String>,
    pub state: ContributionState,
    pub head_sha: String,
    pub title_sha256: String,
    pub body_sha256: String,
    pub credential: String,
    pub observed_github_actor: String,
    pub sources: Vec<super::fork_ledger::Source>,
    pub at_ms: i64,
}

pub async fn record_opened(db: &LocalDb, opened: &Opened) -> DbResult<ContributionRow> {
    let opened = opened.clone();
    let id = db
        .exclusive(move |conn| {
            let o = opened.clone();
            Box::pin(async move {
                let mut existing = conn
                    .query(
                        "SELECT id FROM upstream_contributions WHERE opened_by_request_id=?1",
                        params![o.request_id.clone()],
                    )
                    .await?;
                if let Some(row) = existing.next().await? {
                    return row.text(0);
                }
                drop(existing);
                conn.execute(
                    "INSERT INTO upstream_contributions (id,project_id,upstream_full_name,pr_number,
                       head_repository,head_ref,base_ref,base_sha_at_open,provenance,
                       opened_by_request_id,opened_acceptance_id,filing_issue_id,state,
                       state_observed_at_ms,last_known_head_sha,created_at_ms,activity_since_ms)
                     VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'opened',?9,?10,?11,?12,?13,?14,?13,?13)",
                    params![
                        o.id.clone(),
                        o.project_id.clone(),
                        o.upstream_full_name.clone(),
                        o.pr_number,
                        o.head_repository.clone(),
                        o.head_ref.clone(),
                        o.base_ref.clone(),
                        o.base_sha_at_open.clone(),
                        o.request_id.clone(),
                        o.acceptance_id.clone(),
                        o.filing_issue_id.clone(),
                        o.state.as_str(),
                        o.at_ms,
                        o.head_sha.clone()
                    ],
                )
                .await?;
                conn.execute(
                    "INSERT INTO upstream_contribution_acts (id,contribution_id,request_id,
                       acceptance_id,execution_id,act,old_head,new_head,title_sha256,body_sha256,
                       outcome,credential,observed_github_actor,at_ms)
                     VALUES(?1,?2,?3,?4,?5,'open',NULL,?6,?7,?8,'done',?9,?10,?11)",
                    params![
                        uuid::Uuid::new_v4().to_string(),
                        o.id.clone(),
                        o.request_id.clone(),
                        o.acceptance_id.clone(),
                        o.execution_id.clone(),
                        o.head_sha.clone(),
                        o.title_sha256.clone(),
                        o.body_sha256.clone(),
                        o.credential.clone(),
                        o.observed_github_actor.clone(),
                        o.at_ms
                    ],
                )
                .await?;
                super::fork_ledger::record_sources_conn(conn, &o.id, &o.sources).await?;
                Ok(o.id.clone())
            })
        })
        .await?;
    super::upstream_contributions::get(db, &id)
        .await?
        .ok_or_else(|| error("the opened contribution disappeared"))
}

pub async fn opened_by_request(db: &LocalDb, request_id: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT id FROM upstream_contributions WHERE opened_by_request_id=?1",
        (request_id.to_string(),),
        |r| r.text(0),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn supply(id: &str, at: i64, fields: &[(&str, &str)]) -> FieldSupply {
        FieldSupply {
            id: id.into(),
            request_id: "r".into(),
            produced_revision: at,
            operator_json: "{}".into(),
            appearance_json: "{}".into(),
            verification_json: "{}".into(),
            fields: fields
                .iter()
                .map(|(name, text)| SuppliedField {
                    name: (*name).into(),
                    sha256: String::new(),
                    text: (*text).into(),
                })
                .collect(),
            created_at: at,
        }
    }

    #[test]
    fn each_field_reads_its_newest_supply() {
        let supplies = [
            supply("a", 1, &[("tldr", "first"), ("testing", "ran it")]),
            supply("b", 2, &[("tldr", "second")]),
        ];
        let fields = newest_fields(&supplies);
        assert_eq!(fields["tldr"].event_id, "b");
        assert_eq!(fields["tldr"].field.text, "second");
        assert_eq!(fields["testing"].event_id, "a");
    }
}
