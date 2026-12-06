//! The non-secret record of each secret slot the operator has supplied.
//!
//! A row holds only what the sealed secret store does not: the slot's minted
//! reference (the join to its store slot and its grant's place), its scope and
//! name, the card's field spec, the grant that carries the binding, the request
//! it came from, the asking run, and whether the value was typed or read from a
//! file. The binding itself (consumer, audience, generation) lives only in the
//! grant; the label, generation and provenance live in the store. A row never
//! holds a value, and it is written only inside the supply transaction
//! ([`super::requests::supply_secret_slot`]), beside the grant and the
//! request's settlement, so the three can never disagree.

use cairn_common::secret_slot::{SlotField, SlotScope, SlotSource};

use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;

/// One supplied slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretSlotRow {
    /// `secret-store/sl_<32 hex>`, the store's reference for the slot: minted
    /// at the first supply and kept across rotation; a slot deleted and
    /// recreated gets a new one.
    pub slot_ref: String,
    pub workspace_id: String,
    pub scope: SlotScope,
    pub name: String,
    pub description: Option<String>,
    pub fields: Vec<SlotField>,
    pub grant_id: String,
    /// The first filer's run: an operational join, not attribution (the
    /// store's provenance names the requesting principal).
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

/// The slot named `name` in `scope`, if it was ever supplied.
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

/// Every supplied slot, by scope and name.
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

/// Insert or replace the slot's row in the caller's transaction. The row's
/// reference and creation time are kept by the caller across rotation.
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
