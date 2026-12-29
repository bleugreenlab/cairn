pub mod channel;
pub mod consume;
pub mod custody;
pub mod endpoints;
pub mod relay_keys;
pub mod seal;
pub mod sync;
pub mod ws;

use std::sync::OnceLock;

use cairn_db::turso::params;

use cairn_core_base::storage::{LocalDb, RowExt};

pub fn relay_url() -> String {
    cairn_core_base::api::ApiConfig::default().relay_url()
}

pub(crate) async fn relay_client() -> Result<&'static reqwest::Client, String> {
    static CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    if CLIENT.get().is_none() {
        cairn_tls::ready().await;
    }
    CLIENT
        .get_or_init(|| {
            cairn_tls::client_builder()
                .build()
                .map_err(|error| format!("could not build the relay client: {error}"))
        })
        .as_ref()
        .map_err(Clone::clone)
}

pub const MAX_BODY_CHARS: usize = 1024 * 1024;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EndpointRecord {
    pub id: String,
    pub channel_id: String,
    pub project_id: Option<String>,
    pub name: String,
    pub provider: String,
    pub topic: Option<String>,
    pub status: String,
    pub granted_at: Option<String>,
    pub created_at: i64,
    pub revoked_at: Option<i64>,
    pub url: Option<String>,
    pub rejected_count: i64,
    pub orphaned_at: Option<i64>,
}

impl EndpointRecord {
    pub fn is_active(&self) -> bool {
        self.status == "active"
    }

    pub fn is_github_app(&self) -> bool {
        self.provider == "github" && self.project_id.is_none()
    }
}

const ENDPOINT_COLUMNS: &str = "id,channel_id,project_id,name,provider,topic,status,granted_at,created_at,revoked_at,url,rejected_count,orphaned_at";

fn endpoint_from_row(
    row: &cairn_db::turso::Row,
) -> cairn_core_base::storage::DbResult<EndpointRecord> {
    Ok(EndpointRecord {
        id: row.text(0)?,
        channel_id: row.text(1)?,
        project_id: row.opt_text(2)?,
        name: row.text(3)?,
        provider: row.text(4)?,
        topic: row.opt_text(5)?,
        status: row.text(6)?,
        granted_at: row.opt_text(7)?,
        created_at: row.i64(8)?,
        revoked_at: row.opt_i64(9)?,
        url: row.opt_text(10)?,
        rejected_count: row.opt_i64(11)?.unwrap_or(0),
        orphaned_at: row.opt_i64(12)?,
    })
}

pub async fn get_endpoint(db: &LocalDb, id: &str) -> Result<Option<EndpointRecord>, String> {
    db.query_opt(
        format!("SELECT {ENDPOINT_COLUMNS} FROM ingress_endpoints WHERE id = ?1"),
        (id.to_string(),),
        endpoint_from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn active_endpoint_named(
    db: &LocalDb,
    project_id: &str,
    name: &str,
) -> Result<Option<EndpointRecord>, String> {
    db.query_opt(
        format!(
            "SELECT {ENDPOINT_COLUMNS} FROM ingress_endpoints WHERE project_id = ?1 AND name = ?2 AND status = 'active' LIMIT 1"
        ),
        (project_id.to_string(), name.to_string()),
        endpoint_from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn endpoint_named(
    db: &LocalDb,
    project_id: &str,
    name: &str,
) -> Result<Option<EndpointRecord>, String> {
    let (project, name) = (project_id.to_string(), name.to_string());
    db.read(move |conn| {
        let (project, name) = (project.clone(), name.clone());
        Box::pin(async move {
            let live = cairn_db::storage::address_lookup::INGRESS_ENDPOINT_BY_NAME
                .fetch_one(conn, (project.as_str(), name.as_str()))
                .await?
                .map(|row| row.text(0))
                .transpose()?;
            let mut rows = match live {
                Some(id) => {
                    conn.query(
                        format!("SELECT {ENDPOINT_COLUMNS} FROM ingress_endpoints WHERE id = ?1"),
                        (id.as_str(),),
                    )
                    .await?
                }
                None => {
                    conn.query(
                        format!(
                            "SELECT {ENDPOINT_COLUMNS} FROM ingress_endpoints \
                             WHERE project_id = ?1 AND name = ?2 AND status = 'revoked' \
                             ORDER BY created_at DESC LIMIT 1"
                        ),
                        (project.as_str(), name.as_str()),
                    )
                    .await?
                }
            };
            rows.next()
                .await?
                .map(|row| endpoint_from_row(&row))
                .transpose()
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn set_event_fact(db: &LocalDb, event_id: i64, fact_id: i64) -> Result<(), String> {
    db.execute(
        "UPDATE ingress_events SET fact_id = ?2 WHERE id = ?1 AND fact_id IS NULL",
        (event_id, fact_id),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn event_fact_id(db: &LocalDb, event_id: i64) -> Result<Option<i64>, String> {
    db.read(move |conn| {
        Box::pin(async move {
            Ok(cairn_db::storage::address_lookup::INGRESS_EVENT_BY_ID
                .fetch_one(conn, (event_id,))
                .await?
                .map(|row| row.opt_i64(0))
                .transpose()?
                .flatten())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn all_endpoints(db: &LocalDb) -> Result<Vec<EndpointRecord>, String> {
    db.query_all(
        format!(
            "SELECT {ENDPOINT_COLUMNS} FROM ingress_endpoints ORDER BY status = 'active' DESC, project_id, name, created_at"
        ),
        (),
        endpoint_from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn active_endpoints(db: &LocalDb) -> Result<Vec<EndpointRecord>, String> {
    db.query_all(
        format!(
            "SELECT {ENDPOINT_COLUMNS} FROM ingress_endpoints WHERE status = 'active' ORDER BY project_id, name, created_at"
        ),
        (),
        endpoint_from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn project_endpoints(
    db: &LocalDb,
    project_id: &str,
) -> Result<Vec<EndpointRecord>, String> {
    db.query_all(
        format!(
            "SELECT {ENDPOINT_COLUMNS} FROM ingress_endpoints WHERE project_id = ?1 ORDER BY status = 'active' DESC, name, created_at"
        ),
        (project_id.to_string(),),
        endpoint_from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn upsert_endpoint(db: &LocalDb, endpoint: &EndpointRecord) -> Result<(), String> {
    let endpoint = endpoint.clone();
    db.execute(
        "INSERT INTO ingress_endpoints (id, channel_id, project_id, name, provider, topic, status, granted_at, created_at, revoked_at, url, rejected_count, orphaned_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(id) DO UPDATE SET
            status = excluded.status,
            granted_at = excluded.granted_at,
            revoked_at = excluded.revoked_at,
            url = COALESCE(excluded.url, ingress_endpoints.url),
            rejected_count = excluded.rejected_count,
            orphaned_at = COALESCE(excluded.orphaned_at, ingress_endpoints.orphaned_at)",
        params![
            endpoint.id,
            endpoint.channel_id,
            endpoint.project_id,
            endpoint.name,
            endpoint.provider,
            endpoint.topic,
            endpoint.status,
            endpoint.granted_at,
            endpoint.created_at,
            endpoint.revoked_at,
            endpoint.url,
            endpoint.rejected_count,
            endpoint.orphaned_at
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn retire_endpoints_off_channel(
    db: &LocalDb,
    channel_id: &str,
) -> Result<Vec<EndpointRecord>, String> {
    let now = chrono::Utc::now().timestamp_millis();
    let mut orphaned = Vec::new();
    for endpoint in active_endpoints(db).await? {
        if endpoint.channel_id == channel_id {
            continue;
        }
        let derived = endpoint.is_github_app();
        let retired = EndpointRecord {
            status: "revoked".into(),
            revoked_at: Some(now),
            orphaned_at: (!derived).then_some(now),
            ..endpoint
        };
        upsert_endpoint(db, &retired).await?;
        if retired.provider != "first-party" {
            if let Err(error) = custody::forget(&retired.id) {
                log::warn!(
                    "retired endpoint {} but could not delete its stored secret: {error}",
                    retired.id
                );
            }
        }
        if !derived {
            orphaned.push(retired);
        }
    }
    Ok(orphaned)
}

pub async fn delete_orphaned_endpoint(
    db: &LocalDb,
    id: &str,
) -> Result<Option<EndpointRecord>, String> {
    let Some(endpoint) = get_endpoint(db, id)
        .await?
        .filter(|endpoint| endpoint.orphaned_at.is_some())
    else {
        return Ok(None);
    };
    db.execute(
        "DELETE FROM ingress_endpoints WHERE id = ?1 AND orphaned_at IS NOT NULL",
        (id.to_string(),),
    )
    .await
    .map_err(|error| error.to_string())?;
    if endpoint.provider != "first-party" {
        if let Err(error) = custody::forget(&endpoint.id) {
            log::warn!(
                "deleted orphaned endpoint {} but could not delete its stored secret: {error}",
                endpoint.id
            );
        }
    }
    Ok(Some(endpoint))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EndpointStats {
    pub delivered: i64,
    pub undeliverable: i64,
    pub last_event_at: Option<i64>,
}

pub async fn endpoint_stats(db: &LocalDb, endpoint_id: &str) -> Result<EndpointStats, String> {
    db.query_one(
        "SELECT COALESCE(SUM(status = 'ok'), 0), COALESCE(SUM(status = 'undeliverable'), 0), MAX(recorded_at)
         FROM ingress_events WHERE endpoint_id = ?1",
        (endpoint_id.to_string(),),
        |row| {
            Ok(EndpointStats {
                delivered: row.i64(0)?,
                undeliverable: row.i64(1)?,
                last_event_at: row.opt_i64(2)?,
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngressEventRow {
    pub id: i64,
    pub endpoint_id: String,
    pub endpoint_name: Option<String>,
    pub project_id: Option<String>,
    pub relay_event_id: i64,
    pub delivery_id: Option<String>,
    pub delivery_key: String,
    pub event_type: String,
    pub verification: Option<String>,
    pub sender_json: Option<String>,
    pub body: Option<String>,
    pub received_at: String,
    pub recorded_at: i64,
    pub status: String,
    pub note: Option<String>,
}

const EVENT_COLUMNS: &str = "id,endpoint_id,endpoint_name,project_id,relay_event_id,delivery_id,delivery_key,type,verification,sender_json,body,received_at,recorded_at,status,note";

fn event_from_row(
    row: &cairn_db::turso::Row,
) -> cairn_core_base::storage::DbResult<IngressEventRow> {
    Ok(IngressEventRow {
        id: row.i64(0)?,
        endpoint_id: row.text(1)?,
        endpoint_name: row.opt_text(2)?,
        project_id: row.opt_text(3)?,
        relay_event_id: row.i64(4)?,
        delivery_id: row.opt_text(5)?,
        delivery_key: row.text(6)?,
        event_type: row.text(7)?,
        verification: row.opt_text(8)?,
        sender_json: row.opt_text(9)?,
        body: row.opt_text(10)?,
        received_at: row.text(11)?,
        recorded_at: row.i64(12)?,
        status: row.text(13)?,
        note: row.opt_text(14)?,
    })
}

pub type NewIngressEvent = IngressEventRow;

pub async fn record_event(db: &LocalDb, event: NewIngressEvent) -> Result<(i64, bool), String> {
    let lookup = (event.endpoint_id.clone(), event.delivery_key.clone());
    let inserted = db
        .write(move |conn| {
            let event = event.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "INSERT INTO ingress_events (endpoint_id, endpoint_name, project_id, relay_event_id, delivery_id, delivery_key, type, verification, sender_json, body, received_at, recorded_at, status, note)
                         SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14
                         WHERE NOT EXISTS (SELECT 1 FROM ingress_events WHERE endpoint_id = ?1 AND delivery_key = ?6)
                         RETURNING id",
                        params![
                            event.endpoint_id,
                            event.endpoint_name,
                            event.project_id,
                            event.relay_event_id,
                            event.delivery_id,
                            event.delivery_key,
                            event.event_type,
                            event.verification,
                            event.sender_json,
                            event.body,
                            event.received_at,
                            event.recorded_at,
                            event.status,
                            event.note
                        ],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some(row.i64(0)?)),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if let Some(id) = inserted {
        return Ok((id, true));
    }
    let existing = db
        .query_opt_i64(
            "SELECT id FROM ingress_events WHERE endpoint_id = ?1 AND delivery_key = ?2",
            lookup,
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or("an ingress event neither inserted nor found")?;
    Ok((existing, false))
}

pub async fn mark_undeliverable(db: &LocalDb, id: i64, note: &str) -> Result<(), String> {
    db.execute(
        "UPDATE ingress_events SET status = 'undeliverable', note = ?2 WHERE id = ?1",
        params![id, note.to_string()],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub async fn get_event(db: &LocalDb, id: i64) -> Result<Option<IngressEventRow>, String> {
    db.query_opt(
        format!("SELECT {EVENT_COLUMNS} FROM ingress_events WHERE id = ?1"),
        (id,),
        event_from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn event_body(db: &LocalDb, id: i64) -> Result<Option<String>, String> {
    Ok(get_event(db, id)
        .await?
        .map(|event| event.body.unwrap_or_default()))
}

pub async fn recent_events(
    db: &LocalDb,
    endpoint_id: &str,
    limit: i64,
) -> Result<Vec<IngressEventRow>, String> {
    db.query_all(
        format!(
            "SELECT {EVENT_COLUMNS} FROM ingress_events WHERE endpoint_id = ?1 ORDER BY id DESC LIMIT ?2"
        ),
        (endpoint_id.to_string(), limit),
        event_from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn prune_events(db: &LocalDb, older_than_ms: i64, batch: i64) -> Result<u64, String> {
    db.execute(
        "DELETE FROM ingress_events WHERE id IN (SELECT id FROM ingress_events WHERE recorded_at < ?1 ORDER BY id LIMIT ?2)",
        params![older_than_ms, batch],
    )
    .await
    .map_err(|error| error.to_string())
}
