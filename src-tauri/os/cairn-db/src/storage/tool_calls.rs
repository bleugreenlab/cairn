use serde::{Deserialize, Serialize};

use super::quarantine::{quarantine, TOOL_CALL_PAYLOAD_SINK};
use super::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::params;

pub const PAYLOAD_CAP_BYTES: usize = 256 * 1024;
pub const SUCCEEDED_AGE_MS: i64 = 2 * 86_400_000;
pub const UNSUCCESSFUL_AGE_MS: i64 = 14 * 86_400_000;
pub const BATCH_AGE_MS: i64 = super::retention::BATCH_PAYLOAD_AGE_S * 1000;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Caller {
    Model,
    Cell,
    Script,
}

impl Caller {
    const ALL: [Self; 3] = [Self::Model, Self::Cell, Self::Script];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Cell => "cell",
            Self::Script => "script",
        }
    }

    fn parse(text: &str) -> DbResult<Self> {
        Self::ALL
            .into_iter()
            .find(|caller| caller.as_str() == text)
            .ok_or_else(|| DbError::Row(format!("unknown tool call caller `{text}`")))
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
    pub caller: Caller,
    pub parent_number: Option<i64>,
    pub received_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolCall {
    pub id: String,
    pub job_id: String,
    pub run_id: String,
    pub tool_use_id: Option<String>,
    pub number: i64,
    pub verb: String,
    pub payload: StoredPayload,
    pub payload_bytes: i64,
    pub status: CallStatus,
    pub items: Vec<ItemOutcome>,
    pub changed_state: bool,
    pub source_uri: Option<String>,
    pub batch_request_id: Option<String>,
    pub caller: Caller,
    pub parent_number: Option<i64>,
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
     status, items_json, changed_state, source_uri, batch_request_id, received_ms, settled_ms, \
     caller, parent_number, tool_use_id";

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
        caller: Caller::parse(&row.text(15)?)?,
        parent_number: row.opt_i64(16)?,
        tool_use_id: row.opt_text(17)?,
        id,
    })
}

pub struct CallReceipt {
    pub id: String,
    pub owner: String,
    pub verb: String,
    pub received_ms: i64,
    pub target: Option<String>,
}

pub async fn receipt_rows(
    conn: &super::TrackedConnection,
    ids: Vec<String>,
) -> DbResult<Vec<CallReceipt>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let binds = crate::sql::placeholders(ids.len());
    let mut rows = conn.query(&format!(
        "SELECT c.id, substr(COALESCE(t.name, j.uri_segment, c.job_id),1,100), c.verb, c.received_ms,
                CASE WHEN c.withheld=0 THEN substr(c.source_uri, 1, 512) END,
                c.batch_request_id IS NOT NULL,
                CASE WHEN c.withheld=0 AND json_valid(c.payload_json) THEN substr(
                    CASE c.verb WHEN 'read' THEN json_extract(c.payload_json, '$.paths[0]')
                                WHEN 'write' THEN json_extract(c.payload_json, '$.changes[0].target')
                                WHEN 'run' THEN json_extract(c.payload_json, '$.commands[0].target')
                    END, 1, 512)
                END
           FROM tool_calls c LEFT JOIN jobs j ON j.id=c.job_id
           LEFT JOIN threads t ON t.id=j.thread_id AND t.session_job_id=j.id
          WHERE c.id IN ({binds})"
    ), ids).await?;
    let quarantined = quarantine().snapshot();
    let kind = |address: String| {
        let identity = address.split('?').next()?;
        cairn_uri::parse_uri(identity).map(|resource| resource.kind().slug())
    };
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        let id = row.text(0)?;
        let target = if row.i64(5)? != 0 {
            Some("run batch".into())
        } else if quarantined
            .withheld_by(TOOL_CALL_PAYLOAD_SINK, &id)
            .is_some()
        {
            None
        } else if let Some(target) = row.opt_text(6)?.and_then(kind) {
            Some(format!("target {target}"))
        } else {
            row.opt_text(4)?
                .and_then(kind)
                .map(|kind| format!("replay of {kind}"))
        };
        out.push(CallReceipt {
            id,
            owner: row.text(1)?,
            verb: row.text(2)?,
            received_ms: row.i64(3)?,
            target,
        });
    }
    Ok(out)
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
                     payload_bytes, withheld, source_uri, received_ms, expires_ms, caller,
                     parent_number)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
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
                    call.caller.as_str(),
                    call.parent_number,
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
            SET status = ?2, items_json = ?3, settled_ms = ?4,
                expires_ms = received_ms + CASE WHEN batch_request_id IS NULL THEN ?5 ELSE ?6 END
          WHERE id = ?1 AND status IN ('open', 'interrupted')",
        params![id, status.as_str(), items, settled_ms, age, BATCH_AGE_MS],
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

pub async fn write_by_sent_id(
    db: &LocalDb,
    job_id: &str,
    sent: &str,
) -> DbResult<Option<ToolCall>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM tool_calls \
             WHERE id = ?1 AND +job_id = ?2 AND +verb = 'write'"
        ),
        (sent.to_string(), job_id.to_string()),
        decode,
    )
    .await
}

pub async fn write_by_tool_use(
    db: &LocalDb,
    job_id: &str,
    tool_use_id: &str,
) -> DbResult<Option<ToolCall>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM tool_calls \
             WHERE run_id IN (SELECT id FROM runs WHERE job_id = ?1) AND tool_use_id = ?2 \
               AND +verb = 'write' \
             ORDER BY number DESC LIMIT 1"
        ),
        (job_id.to_string(), tool_use_id.to_string()),
        decode,
    )
    .await
}

// WHY: a batch that outlived the process that started it settles with no task left to settle its
// call, so its call takes the batch's verdict. One already settled keeps its item outcomes.
pub async fn settle_batch(
    conn: &super::TrackedConnection,
    request_id: &str,
    status: CallStatus,
    settled_ms: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE tool_calls SET status = ?2, settled_ms = ?3
          WHERE batch_request_id = ?1 AND batch_request_id IS NOT NULL AND status = 'open'",
        params![request_id, status.as_str(), settled_ms],
    )
    .await?;
    Ok(())
}

const MAX_TOUCHING: usize = 2000;

pub async fn touching(db: &LocalDb, job_id: &str, since_ms: i64) -> DbResult<Vec<ToolCall>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM tool_calls \
             WHERE job_id = ?1 AND +received_ms >= ?2 AND +verb IN ('read', 'write') \
               AND +status NOT IN ('refused', 'failed') \
             ORDER BY number DESC LIMIT {MAX_TOUCHING}"
        ),
        (job_id.to_string(), since_ms),
        decode,
    )
    .await
}

pub async fn running(db: &LocalDb, job_id: &str) -> DbResult<Vec<ToolCall>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM tool_calls \
             WHERE job_id = ?1 AND status = 'open' AND +batch_request_id IS NOT NULL \
             ORDER BY number DESC"
        ),
        (job_id.to_string(),),
        decode,
    )
    .await
}

pub async fn batch_of_call(db: &LocalDb, job_id: &str, number: i64) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT request_id FROM run_batch_requests WHERE job_id = ?1 AND call_number = ?2",
        (job_id.to_string(), number),
        |row| row.text(0),
    )
    .await
}

pub async fn call_of_batch(db: &LocalDb, request_id: &str) -> DbResult<Option<i64>> {
    Ok(db
        .query_opt(
            "SELECT call_number FROM run_batch_requests WHERE request_id = ?1",
            (request_id.to_string(),),
            |row| row.opt_i64(0),
        )
        .await?
        .flatten())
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
            caller: Caller::Model,
            parent_number: None,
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
    async fn a_batch_keeps_its_calls_number_and_its_call_as_long_as_its_payload() {
        let db = crate::storage::migrated_test_db("tool-calls-batch-link.db").await;
        open(&db, &call("run", Some(json!({"commands": []}))))
            .await
            .unwrap();
        db.execute(
            "INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, call_number)
             VALUES('req', 'j', 'r', 'p', 1000, 1)",
            (),
        )
        .await
        .unwrap();
        link_batch(&db, "run", "req").await.unwrap();
        settle(
            &db,
            "run",
            CallStatus::Succeeded,
            &[ItemOutcome::Succeeded],
            2_000,
        )
        .await
        .unwrap();
        assert_eq!(expires(&db, "run").await, 1_000 + BATCH_AGE_MS);

        db.execute("DELETE FROM tool_calls", ()).await.unwrap();
        assert_eq!(
            batch_of_call(&db, "j", 1).await.unwrap().as_deref(),
            Some("req"),
            "the link outlives the call row"
        );
        assert_eq!(batch_of_call(&db, "other", 1).await.unwrap(), None);
        assert_eq!(call_of_batch(&db, "req").await.unwrap(), Some(1));
    }

    #[tokio::test]
    async fn the_upgrade_links_each_batch_to_its_call_and_numbers_no_more_batches() {
        use crate::storage::{MigrationRunner, TURSO_MIGRATIONS};
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("call-addresses.db"))
            .await
            .unwrap();
        let (before, after) = TURSO_MIGRATIONS.split_at(
            TURSO_MIGRATIONS
                .iter()
                .position(|migration| migration.name() == "call_addresses")
                .unwrap(),
        );
        MigrationRunner::new(before.to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
               VALUES('unlinked','j','r','p',1), ('linked','j','r','p',2), ('other','k','r','p',3);
             INSERT INTO tool_calls(id, job_id, run_id, number, verb, payload_bytes, status,
                                    batch_request_id, received_ms, expires_ms)
               VALUES('a','j','r',40,'run',0,'succeeded','linked',1000,172801000),
                     ('b','k','r',40,'run',0,'open','other',1000,1209601000),
                     ('c','j','r',41,'read',0,'succeeded',NULL,1000,172801000);",
        )
        .await
        .unwrap();
        MigrationRunner::new(after.to_vec()).run(&db).await.unwrap();

        let mut links = Vec::new();
        for id in ["unlinked", "linked", "other"] {
            links.push(call_of_batch(&db, id).await.unwrap());
        }
        assert_eq!(links, [None, Some(40), Some(40)]);
        assert_eq!(
            expires(&db, "a").await,
            1_000 + BATCH_AGE_MS,
            "a run's call lasts as long as its batch's payload"
        );
        assert_eq!(expires(&db, "c").await, 1_000 + SUCCEEDED_AGE_MS);
        let call = by_number(&db, "j", 40).await.unwrap().unwrap();
        assert_eq!((call.caller, call.parent_number), (Caller::Model, None));

        db.execute(
            "INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, call_number)
             VALUES('new','j','r','p',4,42)",
            (),
        )
        .await
        .unwrap();
        let number = |id: &'static str| {
            let db = &db;
            async move {
                db.query_opt(
                    "SELECT number FROM run_batch_requests WHERE request_id = ?1",
                    (id.to_string(),),
                    |row| row.opt_i64(0),
                )
                .await
                .unwrap()
                .flatten()
            }
        };
        assert_eq!(number("linked").await, Some(2), "an old number stays");
        assert_eq!(number("new").await, None, "no new batch is numbered");
    }

    #[tokio::test]
    async fn a_sent_id_finds_only_its_own_jobs_call() {
        let db = crate::storage::migrated_test_db("tool-calls-sent.db").await;
        open(&db, &call("cb-1", Some(json!({})))).await.unwrap();
        let read = NewCall {
            verb: Verb::Read,
            ..call("cb-read", Some(json!({})))
        };
        open(&db, &read).await.unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'w', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES('j', 'p', 'running', 1, 1);
             INSERT INTO runs(id, job_id, created_at, updated_at) VALUES('r', 'j', 1, 1);",
        )
        .await
        .unwrap();
        for (job, sent, expected) in [
            ("j", "cb-1", Some(1)),
            ("other", "cb-1", None),
            ("j", "cb-2", None),
            ("j", "cb-read", None),
            ("j", "use-cb-read", None),
            ("j", "use-cb-1", None),
        ] {
            let found = write_by_sent_id(&db, job, sent).await.unwrap();
            assert_eq!(found.map(|call| call.number), expected, "{job} {sent}");
        }
        let older = write_by_tool_use(&db, "j", "use-cb-1").await.unwrap();
        assert_eq!(older.map(|call| call.number), Some(1));
        let read = write_by_tool_use(&db, "j", "use-cb-read").await.unwrap();
        assert_eq!(read, None);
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
