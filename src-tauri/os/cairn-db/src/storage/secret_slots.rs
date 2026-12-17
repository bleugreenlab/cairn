use cairn_common::secret_slot::{SlotField, SlotScope, SlotSource};

use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretSlotRow {
    pub slot_ref: String,
    pub workspace_id: String,
    pub scope: SlotScope,
    pub name: String,
    pub description: Option<String>,
    pub fields: Vec<SlotField>,
    pub grant_id: String,
    pub requester_run_id: String,
    pub source: SlotSource,
    pub source_path: Option<String>,
    pub request_id: String,
    pub created_at: i64,
}

const COLUMNS: &str = "slot_ref,workspace_id,scope,name,description,fields_json,grant_id,\
     requester_run_id,source,source_path,request_id,created_at";

fn decode<T: serde::de::DeserializeOwned>(what: &str, json: &str) -> DbResult<T> {
    serde_json::from_str(json)
        .map_err(|e| DbError::internal(format!("unreadable secret slot {what}: {e}")))
}

fn encode<T: serde::Serialize>(value: &T) -> DbResult<String> {
    serde_json::to_string(value).map_err(|e| DbError::internal(e.to_string()))
}

fn row(r: &crate::turso::Row) -> DbResult<SecretSlotRow> {
    let scope_key = r.text(2)?;
    let source = match r.text(8)?.as_str() {
        "typed" => SlotSource::Typed,
        "file" => SlotSource::File,
        other => {
            return Err(DbError::internal(format!(
                "unreadable secret slot source {other}"
            )))
        }
    };
    Ok(SecretSlotRow {
        slot_ref: r.text(0)?,
        workspace_id: r.text(1)?,
        scope: SlotScope::from_key(&scope_key).ok_or_else(|| {
            DbError::internal(format!("unreadable secret slot scope {scope_key}"))
        })?,
        name: r.text(3)?,
        description: r.opt_text(4)?,
        fields: decode("fields", &r.text(5)?)?,
        grant_id: r.text(6)?,
        requester_run_id: r.text(7)?,
        source,
        source_path: r.opt_text(9)?,
        request_id: r.text(10)?,
        created_at: r.i64(11)?,
    })
}

pub async fn get_slot(
    db: &LocalDb,
    workspace_id: &str,
    scope: &SlotScope,
    name: &str,
) -> DbResult<Option<SecretSlotRow>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM secret_slots WHERE workspace_id=?1 AND scope=?2 AND name=?3"
        ),
        (workspace_id.to_string(), scope.key(), name.to_string()),
        row,
    )
    .await
}

pub async fn list_slots(db: &LocalDb, workspace_id: &str) -> DbResult<Vec<SecretSlotRow>> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM secret_slots WHERE workspace_id=?1 ORDER BY scope, name"),
        (workspace_id.to_string(),),
        row,
    )
    .await
}

pub(super) async fn slot_conn(
    conn: &TrackedConnection,
    workspace_id: &str,
    scope: &SlotScope,
    name: &str,
) -> DbResult<Option<SecretSlotRow>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT {COLUMNS} FROM secret_slots WHERE workspace_id=?1 AND scope=?2 AND name=?3"
            ),
            params![workspace_id, scope.key(), name],
        )
        .await?;
    match rows.next().await? {
        Some(r) => Ok(Some(row(&r)?)),
        None => Ok(None),
    }
}

pub(super) async fn upsert_conn(conn: &TrackedConnection, slot: &SecretSlotRow) -> DbResult<()> {
    conn.execute(
        "DELETE FROM secret_slots WHERE workspace_id=?1 AND scope=?2 AND name=?3",
        params![
            slot.workspace_id.clone(),
            slot.scope.key(),
            slot.name.clone()
        ],
    )
    .await?;
    conn.execute(
        &format!(
            "INSERT INTO secret_slots ({COLUMNS}) VALUES \
             (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)"
        ),
        params![
            slot.slot_ref.clone(),
            slot.workspace_id.clone(),
            slot.scope.key(),
            slot.name.clone(),
            slot.description.clone(),
            encode(&slot.fields)?,
            slot.grant_id.clone(),
            slot.requester_run_id.clone(),
            slot.source.as_str(),
            slot.source_path.clone(),
            slot.request_id.clone(),
            slot.created_at
        ],
    )
    .await?;
    Ok(())
}
