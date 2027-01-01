use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

pub const VERIFYING: &str = "verifying";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PinMove {
    pub id: String,
    pub profile: String,
    pub candidate: String,
    pub pool: String,
    pub template: String,
    pub from: String,
    pub to: String,
    pub profile_digest: String,
    pub candidate_digest: String,
    pub surface_digest: String,
    pub governed: bool,
    pub approved_by: Option<String>,
    pub approved_at: Option<i64>,
    pub verification: Option<String>,
    pub state: String,
    pub reason: Option<String>,
    pub started_at: i64,
    pub finished_at: Option<i64>,
}

pub const PIN_MOVE_COLUMNS: &str =
    "id, profile_id, candidate_id, pool_id, template_id, from_engine, to_engine,
    profile_digest, candidate_digest, surface_digest, governed, approved_by, approved_at,
    verification_id, state, reason, started_at, finished_at";

fn move_of(row: &cairn_db::turso::Row) -> DbResult<PinMove> {
    Ok(PinMove {
        id: row.text(0)?,
        profile: row.text(1)?,
        candidate: row.text(2)?,
        pool: row.text(3)?,
        template: row.text(4)?,
        from: row.text(5)?,
        to: row.text(6)?,
        profile_digest: row.text(7)?,
        candidate_digest: row.text(8)?,
        surface_digest: row.text(9)?,
        governed: row.i64(10)? != 0,
        approved_by: row.opt_text(11)?,
        approved_at: row.opt_i64(12)?,
        verification: row.opt_text(13)?,
        state: row.text(14)?,
        reason: row.opt_text(15)?,
        started_at: row.i64(16)?,
        finished_at: row.opt_i64(17)?,
    })
}

pub async fn load_moves(db: &LocalDb) -> Result<Vec<PinMove>, String> {
    db.query_all(
        format!(
            "SELECT {PIN_MOVE_COLUMNS} FROM inference_pin_moves ORDER BY started_at DESC, id DESC"
        ),
        (),
        move_of,
    )
    .await
    .map_err(|error| format!("read inference_pin_moves: {error}"))
}
