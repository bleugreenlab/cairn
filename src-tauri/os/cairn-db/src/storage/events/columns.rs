// WHY: the parser lives in storage, not runs, so the storage search index reads events without an
// upward edge into the runs module.

use turso::Row;

use crate::models::Event;
use crate::storage::{DbResult, RowExt};

pub const EVENT_COLUMNS: &str = "id, run_id, session_id, sequence, timestamp, event_type, data,
    parent_tool_use_id, created_at, input_tokens, cache_read_tokens, cache_create_tokens,
    output_tokens, turn_id, thinking_tokens, storage_mode, content_commit, content_render_sha,
    data_blob, codec, content_change_id, cost_usd";

// WHY: keep in lockstep with EVENT_COLUMNS: this is the index of any column a caller appends after
// the projection, so a column added there without bumping this reads the wrong index.
pub const EVENT_COLUMN_COUNT: usize = 22;

pub fn event_from_row(row: &Row) -> DbResult<Event> {
    event_from_row_at(row, 0)
}

pub fn event_from_row_at(row: &Row, offset: usize) -> DbResult<Event> {
    Ok(Event {
        id: row.text(offset)?,
        run_id: row.text(offset + 1)?,
        session_id: row.opt_text(offset + 2)?,
        sequence: row.i64(offset + 3)? as i32,
        timestamp: row.i64(offset + 4)?,
        event_type: row.text(offset + 5)?,
        data: row.text(offset + 6)?,
        parent_tool_use_id: row.opt_text(offset + 7)?,
        created_at: row.i64(offset + 8)?,
        input_tokens: row.opt_i64(offset + 9)?.map(|value| value as i32),
        cache_read_tokens: row.opt_i64(offset + 10)?.map(|value| value as i32),
        cache_create_tokens: row.opt_i64(offset + 11)?.map(|value| value as i32),
        output_tokens: row.opt_i64(offset + 12)?.map(|value| value as i32),
        turn_id: row.opt_text(offset + 13)?,
        thinking_tokens: row.opt_i64(offset + 14)?.map(|value| value as i32),
        storage_mode: row.opt_text(offset + 15)?,
        content_commit: row.opt_text(offset + 16)?,
        content_render_sha: row.opt_text(offset + 17)?,
        data_blob: row.opt_blob(offset + 18)?,
        codec: row.opt_text(offset + 19)?,
        content_change_id: row.opt_text(offset + 20)?,
        cost_usd: row.opt_f64(offset + 21)?,
        read_segments: None,
    })
}

// WHY: Turso substitutes idx_events_home_prose only while a query's WHERE text implies the index
// predicate, so every reader repeats this text verbatim; prose_shape_matches_its_index pins the two
// spellings together. The CASE cannot become an AND chain: Turso's AND does not short-circuit, so
// json_type would meet an unparseable body, and on the index's write path that refuses the insert.
pub const PROSE_SHAPE: &str = "((CASE WHEN json_valid(e.data) AND (e.storage_mode IS NULL OR e.storage_mode='full') THEN json_type(e.data,'$.content')='text' AND trim(json_extract(e.data,'$.content'))<>'' ELSE 0 END) OR (e.storage_mode='zstd' AND e.data_blob IS NOT NULL AND e.codec IS NOT NULL))";

const SYNTHETIC_MODEL: &str = "<synthetic>";

pub fn reported_model(data: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(data).ok()?;
    [
        "/model",
        "/raw/model",
        "/raw/message/model",
        "/raw/response/model",
        "/raw/turn/model",
    ]
    .into_iter()
    .filter_map(|pointer| value.pointer(pointer).and_then(serde_json::Value::as_str))
    .find(|model| !model.is_empty() && *model != SYNTHETIC_MODEL)
    .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::{reported_model, PROSE_SHAPE};

    #[test]
    fn reported_model_reads_each_provider_shape_and_skips_synthetic() {
        assert_eq!(
            reported_model(r#"{"raw":{"message":{"model":"claude-opus-5-5"}}}"#).as_deref(),
            Some("claude-opus-5-5")
        );
        assert_eq!(
            reported_model(r#"{"raw":{"response":{"model":"gpt-6-astra"}}}"#).as_deref(),
            Some("gpt-6-astra")
        );
        assert_eq!(
            reported_model(r#"{"raw":{"message":{"model":"<synthetic>"}}}"#),
            None
        );
        assert_eq!(reported_model("not json"), None);
    }

    #[test]
    fn prose_shape_matches_its_index() {
        let migration = include_str!("../../../../../turso_migrations/0225_home_prose_index.sql");
        let unaliased = PROSE_SHAPE.replace("e.", "");
        assert!(
            migration.contains(&unaliased),
            "idx_events_home_prose must carry the query's prose predicate \
             verbatim, or Turso silently stops substituting it.\n\
             query wants: {unaliased}\nmigration has: {migration}"
        );
    }
}
