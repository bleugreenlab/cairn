use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::{params, Row};
use serde_json::{json, Value};

pub const SETUP: &str = "setup";
pub const CONNECTED: &str = "connected";
pub const NEEDS_SIGN_IN: &str = "needs_sign_in";
pub const DISCONNECTED: &str = "disconnected";

pub fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
    pub project_id: String,
    pub status: String,
    pub client_id: Option<String>,
    pub endpoint_id: Option<String>,
    pub webhook_secret_set: bool,
    pub organization_id: Option<String>,
    pub organization_name: Option<String>,
    pub organization_url_key: Option<String>,
    pub app_user_id: Option<String>,
    pub handler_thread_id: Option<String>,
    pub token_expires_at: Option<i64>,
    pub last_error: Option<String>,
    pub last_error_at: Option<i64>,
    pub connected_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallationKey {
    pub client_id: String,
    pub organization_id: String,
}

// WHY: `connected_at` identifies the sign-in, so every completed one raises it past the last even
// within a second or after the clock moves back, and a disconnect keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignIn {
    pub installation: InstallationKey,
    pub connected_at: Option<i64>,
}

impl Connection {
    pub fn is_installation(&self, key: &InstallationKey) -> bool {
        self.client_id.as_deref() == Some(key.client_id.as_str())
            && self.organization_id.as_deref() == Some(key.organization_id.as_str())
    }
}

const CONNECTION_SQL: &str =
    "SELECT project_id, status, client_id, endpoint_id, webhook_secret_set, organization_id,
            organization_name, organization_url_key, app_user_id, handler_thread_id,
            token_expires_at, last_error, last_error_at, connected_at
       FROM project_linear_connections WHERE project_id = ?1";

fn connection_row(row: &Row) -> DbResult<Connection> {
    Ok(Connection {
        project_id: row.text(0)?,
        status: row.text(1)?,
        client_id: row.opt_text(2)?,
        endpoint_id: row.opt_text(3)?,
        webhook_secret_set: row.i64(4)? != 0,
        organization_id: row.opt_text(5)?,
        organization_name: row.opt_text(6)?,
        organization_url_key: row.opt_text(7)?,
        app_user_id: row.opt_text(8)?,
        handler_thread_id: row.opt_text(9)?,
        token_expires_at: row.opt_i64(10)?,
        last_error: row.opt_text(11)?,
        last_error_at: row.opt_i64(12)?,
        connected_at: row.opt_i64(13)?,
    })
}

pub async fn connection(db: &LocalDb, project_id: &str) -> Result<Option<Connection>, String> {
    db.query_opt(CONNECTION_SQL, (project_id.to_string(),), connection_row)
        .await
        .map_err(|error| error.to_string())
}

pub async fn ensure_connection(db: &LocalDb, project_id: &str) -> Result<Connection, String> {
    db.execute(
        "INSERT INTO project_linear_connections (project_id, status, created_at, updated_at)
         VALUES (?1, 'setup', ?2, ?2) ON CONFLICT(project_id) DO NOTHING",
        params![project_id, now()],
    )
    .await
    .map_err(|error| error.to_string())?;
    connection(db, project_id)
        .await?
        .ok_or_else(|| "the Linear connection was not recorded".to_string())
}

pub async fn set_status(
    db: &LocalDb,
    project_id: &str,
    status: &str,
    error: Option<&str>,
) -> Result<(), String> {
    db.execute(
        "UPDATE project_linear_connections
            SET status = ?2, last_error = ?3,
                last_error_at = CASE WHEN ?3 IS NULL THEN NULL ELSE ?4 END, updated_at = ?4
          WHERE project_id = ?1",
        params![project_id, status, error, now()],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

// WHY: a request can outlive the sign-in it was sent under, and its result says nothing about the
// one that replaced it.
pub async fn set_send_error_conn(
    conn: &TrackedConnection,
    project_id: &str,
    sign_in: &SignIn,
    error: Option<&str>,
) -> DbResult<()> {
    conn.execute(
        "UPDATE project_linear_connections
            SET last_error = ?4, last_error_at = CASE WHEN ?4 IS NULL THEN NULL ELSE ?5 END,
                updated_at = ?5
          WHERE project_id = ?1 AND client_id = ?2 AND organization_id = ?3
            AND connected_at IS ?6 AND status = 'connected'
            AND (?4 IS NOT NULL OR last_error IS NOT NULL)",
        params![
            project_id,
            sign_in.installation.client_id.as_str(),
            sign_in.installation.organization_id.as_str(),
            error,
            now(),
            sign_in.connected_at
        ],
    )
    .await?;
    Ok(())
}

pub async fn set_token_expiry(
    db: &LocalDb,
    project_id: &str,
    expires_at: Option<i64>,
) -> Result<(), String> {
    db.execute(
        "UPDATE project_linear_connections SET token_expires_at = ?2, updated_at = ?3
          WHERE project_id = ?1",
        params![project_id, expires_at, now()],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

// WHY: run before the new installation's tokens are stored, so that a crash in between leaves a
// connection that sends nothing instead of one pairing old sessions with new tokens.
pub async fn retire_other_installations(
    db: &LocalDb,
    project_id: &str,
    key: &InstallationKey,
) -> Result<(), String> {
    db.write(|conn| {
        let (project_id, key) = (project_id.to_string(), key.clone());
        Box::pin(async move {
            conn.execute(
                "UPDATE project_linear_connections SET status = 'setup', organization_id = NULL
                  WHERE project_id = ?1 AND organization_id <> ?2",
                params![project_id.as_str(), key.organization_id.as_str()],
            )
            .await?;
            for retire in [
                "UPDATE linear_outbound
                    SET state = 'failed', next_attempt_at = NULL,
                        last_error = 'the project was connected to another Linear app or workspace'
                  WHERE project_id = ?1 AND state = 'pending' AND session_id IN (
                        SELECT id FROM linear_sessions
                         WHERE project_id = ?1 AND (client_id <> ?2 OR organization_id <> ?3))",
                "UPDATE linear_inbound
                    SET state = 'failed', next_attempt_at = NULL,
                        last_error = 'the project was connected to another Linear app or workspace'
                  WHERE project_id = ?1 AND state = 'pending' AND session_id IN (
                        SELECT id FROM linear_sessions
                         WHERE project_id = ?1 AND (client_id <> ?2 OR organization_id <> ?3))",
            ] {
                conn.execute(
                    retire,
                    params![
                        project_id.as_str(),
                        key.client_id.as_str(),
                        key.organization_id.as_str()
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    pub id: String,
    pub number: i64,
    pub project_id: String,
    pub linear_issue_id: Option<String>,
    pub linear_issue_identifier: Option<String>,
    pub linear_issue_title: Option<String>,
    pub linear_issue_url: Option<String>,
    pub actor_id: Option<String>,
    pub actor_name: Option<String>,
    pub thread_id: Option<String>,
    pub issue_id: Option<String>,
    pub issue_number: Option<i64>,
    pub attached_at: Option<i64>,
    pub stopped_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

macro_rules! session_sql {
    ($tail:literal) => {
        concat!(
            "SELECT s.id, s.project_id, s.linear_issue_id, s.linear_issue_identifier,
                    s.linear_issue_title, s.linear_issue_url, s.actor_id, s.actor_name,
                    s.thread_id, s.issue_id, i.number, s.attached_at, s.stopped_at,
                    s.created_at, s.updated_at, s.number
               FROM linear_sessions s LEFT JOIN issues i ON i.id = s.issue_id ",
            $tail
        )
    };
}

fn session_row(row: &Row) -> DbResult<Session> {
    Ok(Session {
        id: row.text(0)?,
        project_id: row.text(1)?,
        linear_issue_id: row.opt_text(2)?,
        linear_issue_identifier: row.opt_text(3)?,
        linear_issue_title: row.opt_text(4)?,
        linear_issue_url: row.opt_text(5)?,
        actor_id: row.opt_text(6)?,
        actor_name: row.opt_text(7)?,
        thread_id: row.opt_text(8)?,
        issue_id: row.opt_text(9)?,
        issue_number: row.opt_i64(10)?,
        attached_at: row.opt_i64(11)?,
        stopped_at: row.opt_i64(12)?,
        created_at: row.i64(13)?,
        updated_at: row.i64(14)?,
        number: row.i64(15)?,
    })
}

pub async fn session(db: &LocalDb, project_id: &str, id: &str) -> Result<Option<Session>, String> {
    db.query_opt(
        session_sql!("WHERE s.id = ?1 AND +s.project_id = ?2"),
        (id.to_string(), project_id.to_string()),
        session_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn session_numbered(
    db: &LocalDb,
    project_id: &str,
    number: i64,
) -> Result<Option<Session>, String> {
    db.query_opt(
        session_sql!("WHERE s.project_id = ?1 AND s.number = ?2"),
        (project_id.to_string(), number),
        session_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn recent_sessions(
    db: &LocalDb,
    project_id: &str,
    limit: i64,
) -> Result<Vec<Session>, String> {
    db.query_all(
        session_sql!("WHERE s.project_id = ?1 ORDER BY s.updated_at DESC LIMIT ?2"),
        (project_id.to_string(), limit),
        session_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub struct Outgoing {
    pub dedupe_key: String,
    pub content: Value,
    pub major: bool,
    pub progress: bool,
    pub ephemeral: bool,
}

impl Outgoing {
    pub fn thought(dedupe_key: impl Into<String>, body: impl Into<String>) -> Self {
        Self::typed("thought", dedupe_key, body)
    }

    pub fn response(dedupe_key: impl Into<String>, body: impl Into<String>) -> Self {
        Self::typed("response", dedupe_key, body)
    }

    pub fn error(dedupe_key: impl Into<String>, body: impl Into<String>) -> Self {
        Self::typed("error", dedupe_key, body)
    }

    pub fn typed(kind: &str, dedupe_key: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            dedupe_key: dedupe_key.into(),
            content: json!({ "type": kind, "body": body.into() }),
            major: false,
            progress: false,
            ephemeral: false,
        }
    }

    pub fn major(self) -> Self {
        Self {
            major: true,
            ..self
        }
    }
}

pub async fn admits_conn(
    conn: &TrackedConnection,
    session_id: &str,
    progress: bool,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT s.stopped_at FROM linear_sessions s
               JOIN project_linear_connections c ON c.project_id = s.project_id
                AND c.client_id = s.client_id AND c.organization_id = s.organization_id
              WHERE s.id = ?1",
            params![session_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(!(progress && row.opt_i64(0)?.is_some())),
        None => Ok(false),
    }
}

pub async fn enqueue_conn(
    conn: &TrackedConnection,
    project_id: &str,
    session_id: &str,
    outgoing: &Outgoing,
) -> DbResult<bool> {
    if !admits_conn(conn, session_id, outgoing.progress).await? {
        return Ok(false);
    }
    let queued = conn
        .execute(
            "INSERT INTO linear_outbound
                 (id, project_id, session_id, dedupe_key, kind, content_json, major, progress, ephemeral, created_at)
             VALUES (?1, ?2, ?3, ?4, 'activity', ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(session_id, dedupe_key) DO NOTHING",
            params![
                uuid::Uuid::new_v4().to_string(),
                project_id,
                session_id,
                outgoing.dedupe_key.as_str(),
                outgoing.content.to_string(),
                i64::from(outgoing.major),
                i64::from(outgoing.progress),
                i64::from(outgoing.ephemeral),
                now()
            ],
        )
        .await?;
    if queued > 0 {
        withdraw_previews_conn(conn, session_id).await?;
    }
    Ok(queued > 0)
}

pub async fn withdraw_previews_conn(conn: &TrackedConnection, session_id: &str) -> DbResult<()> {
    conn.execute(
        "DELETE FROM linear_outbound
          WHERE session_id = ?1 AND state = 'pending' AND progress = 1 AND ephemeral = 1",
        params![session_id],
    )
    .await?;
    Ok(())
}

pub async fn withdraw(db: &LocalDb, outbound_id: &str) -> Result<(), String> {
    db.execute(
        "DELETE FROM linear_outbound WHERE id = ?1 AND state = 'pending'",
        (outbound_id.to_string(),),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn previewed_issue(db: &LocalDb, session_id: &str) -> Result<Option<String>, String> {
    db.query_text(OPEN_FOR_PREVIEWS, (session_id.to_string(),))
        .await
        .map_err(|error| error.to_string())
}

pub async fn preview_sent_at(db: &LocalDb, session_id: &str) -> Result<Option<i64>, String> {
    db.query_opt(
        "SELECT preview_sent_at FROM linear_sessions WHERE id = ?1",
        (session_id.to_string(),),
        |row| row.opt_i64(0),
    )
    .await
    .map(Option::flatten)
    .map_err(|error| error.to_string())
}

pub async fn note_preview_sent(db: &LocalDb, session_id: &str) -> Result<(), String> {
    db.execute(
        "UPDATE linear_sessions SET preview_sent_at = ?2 WHERE id = ?1",
        params![session_id, now()],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

const OPEN_FOR_PREVIEWS: &str = "SELECT s.issue_id FROM linear_sessions s
       JOIN project_linear_connections c ON c.project_id = s.project_id
        AND c.client_id = s.client_id AND c.organization_id = s.organization_id
       JOIN issues i ON i.id = s.issue_id
      WHERE s.id = ?1 AND s.stopped_at IS NULL AND c.status = 'connected'
        AND i.status NOT IN ('merged', 'closed', 'done', 'failed')";

// WHY: Linear takes a session's state from its latest activity, so a preview sent after a question
// would show the session working while it is waiting for that answer.
const AWAITS_ANSWER: &str = "SELECT 1 FROM linear_outbound o
      WHERE o.seq = (SELECT MAX(seq) FROM linear_outbound WHERE session_id = ?1 AND ephemeral = 0)
        AND json_extract(o.content_json, '$.type') = 'elicitation'
        AND NOT EXISTS (SELECT 1 FROM linear_inbound r
                         WHERE r.session_id = ?1 AND r.action = 'prompted' AND r.created_at >= o.created_at)";

// WHY: a waiting preview is replaced by a new row, never edited, because its send may already be
// under way and Linear must get a fresh id for different words. The new row keeps the old one's
// backoff, so replacing it cannot outrun a rate limit.
pub async fn replace_preview(
    db: &LocalDb,
    project_id: &str,
    session_id: &str,
    issue_id: &str,
    content: &Value,
) -> Result<bool, String> {
    let content = content.to_string();
    db.write(|conn| {
        let (project_id, session_id) = (project_id.to_string(), session_id.to_string());
        let (issue_id, content) = (issue_id.to_string(), content.clone());
        Box::pin(async move {
            let session = session_id.as_str();
            let mut rows = conn.query(OPEN_FOR_PREVIEWS, params![session]).await?;
            let open = match rows.next().await? {
                Some(row) => row.text(0)? == issue_id,
                None => false,
            };
            drop(rows);
            let mut rows = conn.query(AWAITS_ANSWER, params![session]).await?;
            if !open || rows.next().await?.is_some() {
                return Ok(false);
            }
            drop(rows);
            let mut rows = conn
                .query(
                    "SELECT progress = 1 AND ephemeral = 1, state, content_json, attempts, next_attempt_at
                       FROM linear_outbound WHERE session_id = ?1 ORDER BY seq DESC LIMIT 1",
                    params![session],
                )
                .await?;
            let (mut attempts, mut next_attempt_at) = (0, None);
            if let Some(row) = rows.next().await? {
                if row.i64(0)? != 0 {
                    if row.text(2)? == content {
                        return Ok(false);
                    }
                    if row.text(1)? == "pending" {
                        (attempts, next_attempt_at) = (row.i64(3)?, row.opt_i64(4)?);
                    }
                }
            }
            drop(rows);
            conn.execute(
                "DELETE FROM linear_outbound WHERE session_id = ?1 AND progress = 1 AND ephemeral = 1",
                params![session],
            )
            .await?;
            let id = uuid::Uuid::new_v4().to_string();
            conn.execute(
                "INSERT INTO linear_outbound
                     (id, project_id, session_id, dedupe_key, kind, content_json, progress, ephemeral,
                      attempts, next_attempt_at, created_at)
                 VALUES (?1, ?2, ?3, 'preview:' || ?1, 'activity', ?4, 1, 1, ?5, ?6, ?7)",
                params![
                    id.as_str(),
                    project_id.as_str(),
                    session,
                    content.as_str(),
                    attempts,
                    next_attempt_at,
                    now()
                ],
            )
            .await?;
            Ok(true)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn enqueue(
    db: &LocalDb,
    project_id: &str,
    session_id: &str,
    outgoing: Outgoing,
) -> Result<bool, String> {
    let outgoing = std::sync::Arc::new(outgoing);
    db.write(|conn| {
        let project_id = project_id.to_string();
        let session_id = session_id.to_string();
        let outgoing = outgoing.clone();
        Box::pin(async move { enqueue_conn(conn, &project_id, &session_id, &outgoing).await })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundRow {
    pub id: String,
    pub kind: String,
    pub content_json: String,
    pub major: bool,
    pub state: String,
    pub attempts: i64,
    pub next_attempt_at: Option<i64>,
    pub last_error: Option<String>,
    pub created_at: i64,
    pub sent_at: Option<i64>,
    pub progress: bool,
    pub ephemeral: bool,
}

impl OutboundRow {
    pub fn is_preview(&self) -> bool {
        self.progress && self.ephemeral
    }
}

macro_rules! outbound_sql {
    ($tail:literal) => {
        concat!(
            "SELECT id, kind, content_json, major, state, attempts, next_attempt_at, last_error,
                    created_at, sent_at, progress, ephemeral FROM linear_outbound ",
            $tail
        )
    };
}

fn outbound_row(row: &Row) -> DbResult<OutboundRow> {
    Ok(OutboundRow {
        id: row.text(0)?,
        kind: row.text(1)?,
        content_json: row.text(2)?,
        major: row.i64(3)? != 0,
        state: row.text(4)?,
        attempts: row.i64(5)?,
        next_attempt_at: row.opt_i64(6)?,
        last_error: row.opt_text(7)?,
        created_at: row.i64(8)?,
        sent_at: row.opt_i64(9)?,
        progress: row.i64(10)? != 0,
        ephemeral: row.i64(11)? != 0,
    })
}

pub async fn next_outbound(db: &LocalDb, session_id: &str) -> Result<Option<OutboundRow>, String> {
    db.query_opt(
        outbound_sql!(
            "WHERE session_id = ?1 AND state = 'pending'
              ORDER BY progress = 1 AND ephemeral = 1, seq LIMIT 1"
        ),
        (session_id.to_string(),),
        outbound_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn is_waiting(db: &LocalDb, outbound_id: &str) -> Result<bool, String> {
    db.query_text(
        "SELECT id FROM linear_outbound WHERE id = ?1 AND state = 'pending'",
        (outbound_id.to_string(),),
    )
    .await
    .map(|found| found.is_some())
    .map_err(|error| error.to_string())
}

pub async fn recent_outbound(
    db: &LocalDb,
    session_id: &str,
    limit: i64,
) -> Result<Vec<OutboundRow>, String> {
    db.query_all(
        outbound_sql!("WHERE session_id = ?1 ORDER BY seq DESC LIMIT ?2"),
        (session_id.to_string(), limit),
        outbound_row,
    )
    .await
    .map_err(|error| error.to_string())
}
