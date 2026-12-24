use serde_json::Value;

use crate::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

pub const CONTEXT: &str = "context";
pub const OUTCOME: &str = "outcome";
const CHECKPOINTS: &[&str] = &[
    "returned",
    "recorded",
    "local_observation",
    "fold",
    "final_recording",
    "terminal",
    "delivery_refused",
];

fn projection(request: &str, slot: &str, legacy_column: &str) -> String {
    format!(
        "coalesce((SELECT p.payload_json FROM check_request_payloads p
                    WHERE p.request_id={request}.id AND p.slot='{slot}'), {request}.{legacy_column})"
    )
}

pub fn context_base(request: &str) -> String {
    projection(request, CONTEXT, "context_json")
}

pub fn outcome(request: &str) -> String {
    projection(request, OUTCOME, "outcome_json")
}

fn invalid_json(error: serde_json::Error) -> DbError {
    DbError::Row(format!("invalid check request payload: {error}"))
}

pub fn assemble(context: Option<String>, checkpoints: &str) -> DbResult<Option<String>> {
    let Some(context) = context else {
        return Ok(None);
    };
    if checkpoints == "{}" {
        return Ok(Some(context));
    }
    let mut base: Value = serde_json::from_str(&context).map_err(invalid_json)?;
    let fields = serde_json::from_str::<serde_json::Map<String, Value>>(checkpoints)
        .map_err(invalid_json)?;
    base.as_object_mut()
        .ok_or_else(|| DbError::Row("check request checkpoints have no context object".into()))?
        .extend(fields);
    Ok(Some(base.to_string()))
}

pub fn checkpoints(request: &str) -> String {
    format!(
        "(SELECT json_group_object(p.slot,json(p.payload_json))
            FROM check_request_payloads p WHERE p.request_id={request}.id
              AND p.slot NOT IN ('context','outcome'))"
    )
}

pub async fn read_context(db: &LocalDb, id: &str) -> DbResult<Option<String>> {
    let row = db
        .query_opt(
            format!(
                "SELECT {},{} FROM check_requests WHERE id=?1",
                context_base("check_requests"),
                checkpoints("check_requests")
            ),
            (id.to_owned(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await?;
    match row {
        Some((base, fields)) => assemble(base, fields.as_deref().unwrap_or("{}")),
        None => Ok(None),
    }
}

pub async fn put(conn: &TrackedConnection, id: &str, slot: &str, value: &str) -> DbResult<()> {
    conn.execute(
        "INSERT INTO check_request_payloads(request_id,slot,payload_json) VALUES(?1,?2,?3)
         ON CONFLICT(request_id,slot) DO UPDATE SET payload_json=excluded.payload_json
         WHERE payload_json IS NOT excluded.payload_json",
        (id, slot, value),
    )
    .await?;
    Ok(())
}

pub async fn put_context(conn: &TrackedConnection, id: &str, context: &str) -> DbResult<()> {
    let base = serde_json::from_str::<Value>(context).ok();
    if let Some(mut base) = base.filter(|base| base.get("write_lane").is_some()) {
        let object = base
            .as_object_mut()
            .ok_or_else(|| DbError::Row("write check request context is not an object".into()))?;
        for &slot in CHECKPOINTS {
            if let Some(value) = object.remove(slot).filter(|v| !v.is_null()) {
                put(conn, id, slot, &value.to_string()).await?;
            }
        }
        put(conn, id, CONTEXT, &base.to_string()).await
    } else {
        put(conn, id, CONTEXT, context).await
    }
}

pub async fn normalize(conn: &TrackedConnection, id: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT context_json,outcome_json FROM check_requests WHERE id=?1
             AND (context_json IS NOT NULL OR outcome_json IS NOT NULL)",
            (id,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    let context = row.opt_text(0)?;
    let outcome = row.opt_text(1)?;
    drop(rows);
    if let Some(context) = context {
        put_context(conn, id, &context).await?;
    }
    if let Some(outcome) = outcome {
        put(conn, id, OUTCOME, &outcome).await?;
    }
    conn.execute(
        "UPDATE check_requests SET context_json=NULL,outcome_json=NULL WHERE id=?1",
        (id,),
    )
    .await?;
    Ok(true)
}
