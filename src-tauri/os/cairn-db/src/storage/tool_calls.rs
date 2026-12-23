use serde::{Deserialize, Serialize};

use super::quarantine::{quarantine, TOOL_CALL_PAYLOAD_SINK};
use super::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::params;

pub const PAYLOAD_CAP_BYTES: usize = 256 * 1024;
pub const SUCCEEDED_AGE_MS: i64 = 2 * 86_400_000;
pub const UNSUCCESSFUL_AGE_MS: i64 = 14 * 86_400_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verb {
    Read,
    Search,
    Write,
    Run,
}

impl Verb {
    pub fn of_tool(tool: &str) -> Option<Self> {
        match tool {
            "read" | "read_batch" => Some(Self::Read),
            "search" => Some(Self::Search),
            "write" => Some(Self::Write),
            "run" => Some(Self::Run),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Search => "search",
            Self::Write => "write",
            Self::Run => "run",
        }
    }

    pub fn items_key(self) -> &'static str {
        match self {
            Self::Read => "paths",
            Self::Search => "items",
            Self::Write => "changes",
            Self::Run => "commands",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallStatus {
    Open,
    Succeeded,
    Partial,
    Failed,
    Refused,
    Interrupted,
}

impl CallStatus {
    const ALL: [Self; 6] = [
        Self::Open,
        Self::Succeeded,
        Self::Partial,
        Self::Failed,
        Self::Refused,
        Self::Interrupted,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Succeeded => "succeeded",
            Self::Partial => "partial",
            Self::Failed => "failed",
            Self::Refused => "refused",
            Self::Interrupted => "interrupted",
        }
    }

    fn parse(text: &str) -> DbResult<Self> {
        Self::ALL
            .into_iter()
            .find(|status| status.as_str() == text)
            .ok_or_else(|| DbError::Row(format!("unknown tool call status `{text}`")))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemOutcome {
    Applied,
    Succeeded,
    Failed,
    NotStarted,
    Unconfirmed,
}

impl ItemOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::NotStarted => "not started",
            Self::Unconfirmed => "unconfirmed",
        }
    }
}

pub fn status_of(items: &[ItemOutcome]) -> CallStatus {
    let done = items
        .iter()
        .filter(|item| matches!(item, ItemOutcome::Applied | ItemOutcome::Succeeded))
        .count();
    match done {
        done if done == items.len() => CallStatus::Succeeded,
        0 => CallStatus::Failed,
        _ => CallStatus::Partial,
    }
}

#[derive(Debug, Clone)]
pub struct NewCall {
    pub id: String,
    pub job_id: String,
    pub run_id: String,
    pub tool_use_id: Option<String>,
    pub verb: Verb,
    pub payload: Option<serde_json::Value>,
    pub source_uri: Option<String>,
    pub received_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolCall {
    pub id: String,
    pub job_id: String,
    pub run_id: String,
    pub number: i64,
    pub verb: String,
    pub payload: StoredPayload,
    pub payload_bytes: i64,
    pub status: CallStatus,
    pub items: Vec<ItemOutcome>,
    pub changed_state: bool,
    pub source_uri: Option<String>,
    pub batch_request_id: Option<String>,
    pub received_ms: i64,
    pub settled_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum StoredPayload {
    Stored(serde_json::Value),
    OnBatch(String),
    OverCap,
    CarriedCredential,
    Quarantined(String),
}

const COLUMNS: &str = "id, job_id, run_id, number, verb, payload_json, payload_bytes, withheld, \
     status, items_json, changed_state, source_uri, batch_request_id, received_ms, settled_ms";

fn decode(row: &turso::Row) -> DbResult<ToolCall> {
    let id = row.text(0)?;
    let batch_request_id = row.opt_text(12)?;
    let withheld_by = quarantine()
        .snapshot()
        .withheld_by(TOOL_CALL_PAYLOAD_SINK, &id)
        .map(str::to_owned);
    let payload = if let Some(incident) = withheld_by {
        StoredPayload::Quarantined(incident)
    } else if let Some(json) = row.opt_text(5)? {
        StoredPayload::Stored(
            serde_json::from_str(&json)
                .map_err(|error| DbError::Row(format!("tool call {id} payload: {error}")))?,
        )
    } else if row.i64(7)? != 0 {
        StoredPayload::CarriedCredential
    } else if let Some(batch) = &batch_request_id {
        StoredPayload::OnBatch(batch.clone())
    } else {
        StoredPayload::OverCap
    };
    let items = row
        .opt_text(9)?
        .map(|json| serde_json::from_str(&json))
        .transpose()
        .map_err(|error| DbError::Row(format!("tool call {id} items: {error}")))?
        .unwrap_or_default();
    Ok(ToolCall {
        job_id: row.text(1)?,
        run_id: row.text(2)?,
        number: row.i64(3)?,
        verb: row.text(4)?,
        payload,
        payload_bytes: row.i64(6)?,
        status: CallStatus::parse(&row.text(8)?)?,
        items,
        changed_state: row.i64(10)? != 0,
        source_uri: row.opt_text(11)?,
        batch_request_id,
        received_ms: row.i64(13)?,
        settled_ms: row.opt_i64(14)?,
        id,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Opened {
    New(i64),
    Redelivered(i64),
}

impl Opened {
    pub fn number(self) -> i64 {
        match self {
            Self::New(number) | Self::Redelivered(number) => number,
        }
    }
}

pub async fn open(db: &LocalDb, call: &NewCall) -> DbResult<Opened> {
    let json = call.payload.as_ref().map(ToString::to_string);
    let bytes = json.as_ref().map_or(0, String::len) as i64;
    let withheld = i64::from(call.payload.is_none());
    let json = json.filter(|json| json.len() <= PAYLOAD_CAP_BYTES);
    let call = call.clone();
    db.write(move |conn| {
        let (call, json) = (call.clone(), json.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT number FROM tool_calls WHERE id = ?1",
                    params![call.id.as_str()],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                return Ok(Opened::Redelivered(row.i64(0)?));
            }
            drop(rows);
            conn.execute(
                "INSERT INTO address_counters (kind, scope, last)
                 SELECT 'tool_call', ?1, 0
                  WHERE NOT EXISTS (SELECT 1 FROM address_counters
                                     WHERE kind = 'tool_call' AND scope = ?1)",
                params![call.job_id.as_str()],
            )
            .await?;
            conn.execute(
                "UPDATE address_counters SET last = last + 1
                  WHERE kind = 'tool_call' AND scope = ?1",
                params![call.job_id.as_str()],
            )
            .await?;
            let mut rows = conn
                .query(
                    "SELECT last FROM address_counters WHERE kind = 'tool_call' AND scope = ?1",
                    params![call.job_id.as_str()],
                )
                .await?;
            let number = rows
                .next()
                .await?
                .ok_or_else(|| DbError::internal("tool call counter vanished"))?
                .i64(0)?;
            drop(rows);
            conn.execute(
                "INSERT INTO tool_calls (id, job_id, run_id, tool_use_id, number, verb, payload_json,
                     payload_bytes, withheld, source_uri, received_ms, expires_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                params![
                    call.id.as_str(),
                    call.job_id.as_str(),
                    call.run_id.as_str(),
                    call.tool_use_id.as_deref(),
                    number,
                    call.verb.as_str(),
                    json.as_deref(),
                    bytes,
                    withheld,
                    call.source_uri.as_deref(),
                    call.received_ms,
                    call.received_ms + UNSUCCESSFUL_AGE_MS,
                ],
            )
            .await?;
            Ok(Opened::New(number))
        })
    })
    .await
}

pub async fn settle(
    db: &LocalDb,
    id: &str,
    status: CallStatus,
    items: &[ItemOutcome],
    settled_ms: i64,
) -> DbResult<()> {
    let items = (!items.is_empty())
        .then(|| serde_json::to_string(items))
        .transpose()
        .map_err(|error| DbError::internal(format!("unencodable item outcomes: {error}")))?;
    let age = if status == CallStatus::Succeeded {
        SUCCEEDED_AGE_MS
    } else {
        UNSUCCESSFUL_AGE_MS
    };
    db.execute(
        "UPDATE tool_calls
            SET status = ?2, items_json = ?3, settled_ms = ?4, expires_ms = received_ms + ?5
          WHERE id = ?1 AND status IN ('open', 'interrupted')",
        params![id, status.as_str(), items, settled_ms, age],
    )
    .await
    .map(drop)
}

pub async fn note_items(db: &LocalDb, id: &str, items: &[ItemOutcome]) -> DbResult<()> {
    let items = serde_json::to_string(items)
        .map_err(|error| DbError::internal(format!("unencodable item outcomes: {error}")))?;
    db.execute(
        "UPDATE tool_calls SET items_json = ?2 WHERE id = ?1 AND status = 'open'",
        params![id, items],
    )
    .await
    .map(drop)
}

pub async fn mark_changed_state(db: &LocalDb, id: &str) -> DbResult<()> {
    db.execute(
        "UPDATE tool_calls SET changed_state = 1 WHERE id = ?1",
        params![id],
    )
    .await
    .map(drop)
}

pub async fn link_batch(db: &LocalDb, id: &str, request_id: &str) -> DbResult<()> {
    db.execute(
        "UPDATE tool_calls
            SET batch_request_id = ?2,
                payload_json = CASE
                    WHEN EXISTS (SELECT 1 FROM run_batch_payloads
                                  WHERE request_id = ?2 AND payload_json IS NOT NULL) THEN NULL
                    ELSE payload_json END
          WHERE id = ?1",
        params![id, request_id],
    )
    .await
    .map(drop)
}

pub async fn by_number(db: &LocalDb, job_id: &str, number: i64) -> DbResult<Option<ToolCall>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM tool_calls WHERE job_id = ?1 AND number = ?2"),
        (job_id.to_string(), number),
        decode,
    )
    .await
}

pub async fn by_tool_use(
    db: &LocalDb,
    run_id: &str,
    tool_use_id: &str,
) -> DbResult<Option<ToolCall>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM tool_calls WHERE run_id = ?1 AND tool_use_id = ?2 \
             ORDER BY number DESC LIMIT 1"
        ),
        (run_id.to_string(), tool_use_id.to_string()),
        decode,
    )
    .await
}

pub async fn by_batch(db: &LocalDb, request_id: &str) -> DbResult<Option<ToolCall>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM tool_calls              WHERE batch_request_id = ?1 AND batch_request_id IS NOT NULL LIMIT 1"
        ),
        (request_id.to_string(),),
        decode,
    )
    .await
}

pub async fn recent(db: &LocalDb, job_id: &str, limit: usize) -> DbResult<Vec<ToolCall>> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM tool_calls WHERE job_id = ?1 ORDER BY number DESC LIMIT ?2"),
        (job_id.to_string(), limit as i64),
        decode,
    )
    .await
}

pub async fn highest_number(db: &LocalDb, job_id: &str) -> DbResult<i64> {
    Ok(db
        .query_opt_i64(
            "SELECT last FROM address_counters WHERE kind = 'tool_call' AND scope = ?1",
            (job_id.to_string(),),
        )
        .await?
        .unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn call(id: &str, payload: Option<serde_json::Value>) -> NewCall {
        NewCall {
            id: id.into(),
            job_id: "j".into(),
            run_id: "r".into(),
            tool_use_id: Some(format!("use-{id}")),
            verb: Verb::Write,
            payload,
            source_uri: None,
            received_ms: 1_000,
        }
    }

    async fn expires(db: &LocalDb, id: &str) -> i64 {
        db.query_opt_i64(
            "SELECT expires_ms FROM tool_calls WHERE id = ?1",
            (id.to_string(),),
        )
        .await
        .unwrap()
        .unwrap()
    }

    #[tokio::test]
    async fn a_call_keeps_one_number_through_redelivery_and_its_number_outlives_it() {
        let db = crate::storage::migrated_test_db("tool-calls-number.db").await;
        let first = call("a", Some(json!({"changes": []})));
        assert_eq!(open(&db, &first).await.unwrap(), Opened::New(1));
        assert_eq!(open(&db, &first).await.unwrap(), Opened::Redelivered(1));
        db.execute("DELETE FROM tool_calls", ()).await.unwrap();
        assert_eq!(open(&db, &call("b", None)).await.unwrap(), Opened::New(2));
        assert_eq!(highest_number(&db, "j").await.unwrap(), 2);
        assert_eq!(by_number(&db, "j", 1).await.unwrap(), None);
    }

    #[tokio::test]
    async fn only_a_fully_successful_call_expires_early() {
        let db = crate::storage::migrated_test_db("tool-calls-expiry.db").await;
        use ItemOutcome::*;
        for (id, items, status, age) in [
            (
                "done",
                vec![Applied, Applied],
                CallStatus::Succeeded,
                SUCCEEDED_AGE_MS,
            ),
            (
                "part",
                vec![Applied, Failed],
                CallStatus::Partial,
                UNSUCCESSFUL_AGE_MS,
            ),
            (
                "none",
                vec![Failed, NotStarted],
                CallStatus::Failed,
                UNSUCCESSFUL_AGE_MS,
            ),
        ] {
            open(&db, &call(id, Some(json!({})))).await.unwrap();
            assert_eq!(status_of(&items), status);
            settle(&db, id, status, &items, 2_000).await.unwrap();
            assert_eq!(expires(&db, id).await, 1_000 + age, "{id}");
            let stored = by_tool_use(&db, "r", &format!("use-{id}"))
                .await
                .unwrap()
                .unwrap();
            assert_eq!((stored.status, stored.items), (status, items));
        }
    }

    #[tokio::test]
    async fn a_payload_says_why_it_is_absent() {
        let db = crate::storage::migrated_test_db("tool-calls-payload.db").await;
        open(&db, &call("secret", None)).await.unwrap();
        let large = json!({"changes": "x".repeat(PAYLOAD_CAP_BYTES)});
        open(&db, &call("large", Some(large))).await.unwrap();
        open(&db, &call("batch", Some(json!({"commands": []}))))
            .await
            .unwrap();
        link_batch(&db, "batch", "req").await.unwrap();
        let payload = |number| {
            let db = &db;
            async move { by_number(db, "j", number).await.unwrap().unwrap().payload }
        };
        assert_eq!(payload(1).await, StoredPayload::CarriedCredential);
        assert_eq!(payload(2).await, StoredPayload::OverCap);
        assert_eq!(
            payload(3).await,
            StoredPayload::Stored(json!({"commands": []})),
            "a batch with no stored payload leaves the call its own"
        );
        db.execute(
            "INSERT INTO run_batch_payloads (request_id, job_id, payload_json, payload_bytes, received_ms)
             VALUES ('req', 'j', '{}', 2, 1)",
            (),
        )
        .await
        .unwrap();
        link_batch(&db, "batch", "req").await.unwrap();
        assert_eq!(payload(3).await, StoredPayload::OnBatch("req".into()));
    }
}
