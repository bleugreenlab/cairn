use cairn_db::storage::{DbResult, LocalDb, RowExt};

use super::inventory::AffectedRecord;
use super::sink::Disposition;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscoveredVia {
    Crossing,
    Declared,
}

impl DiscoveredVia {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Crossing => "crossing",
            Self::Declared => "declared",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncidentStatus {
    Open,
    Inventoried,
    Contained,
    ActionRequired,
    Resolved,
}

impl IncidentStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Inventoried => "inventoried",
            Self::Contained => "contained",
            Self::ActionRequired => "action_required",
            Self::Resolved => "resolved",
        }
    }

    pub fn parse(value: &str) -> Self {
        match value {
            "inventoried" => Self::Inventoried,
            "contained" => Self::Contained,
            "action_required" => Self::ActionRequired,
            "resolved" => Self::Resolved,
            _ => Self::Open,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncidentRecord {
    pub id: String,
    pub secret_id: String,
    pub category: Option<String>,
    pub discovered_via: DiscoveredVia,
    pub crossing: Option<String>,
    pub note: Option<String>,
    pub status: IncidentStatus,
    pub leases_revoked: i64,
    pub grants_revoked: i64,
    pub rotation_required: bool,
    pub rotation_confirmed_at: Option<i64>,
    pub discovered_at: i64,
    pub updated_at: i64,
}

#[allow(clippy::too_many_arguments)]
pub async fn open_incident(
    db: &LocalDb,
    secret_id: &str,
    category: Option<&str>,
    discovered_via: DiscoveredVia,
    crossing: Option<&str>,
    note: Option<&str>,
    at: i64,
) -> DbResult<String> {
    let id = uuid::Uuid::new_v4().to_string();
    db.execute(
        "INSERT INTO disclosure_incidents \
         (id, secret_id, category, discovered_via, crossing, note, status, discovered_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'open', ?7, ?7)",
        (
            id.as_str(),
            secret_id,
            category,
            discovered_via.as_str(),
            crossing,
            note,
            at,
        ),
    )
    .await?;
    Ok(id)
}

pub async fn set_status(
    db: &LocalDb,
    incident_id: &str,
    status: IncidentStatus,
    at: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE disclosure_incidents SET status = ?1, updated_at = ?2 WHERE id = ?3",
        (status.as_str(), at, incident_id),
    )
    .await?;
    Ok(())
}

pub async fn record_revocation(
    db: &LocalDb,
    incident_id: &str,
    leases: usize,
    grants: usize,
    at: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE disclosure_incidents SET leases_revoked = ?1, grants_revoked = ?2, updated_at = ?3 \
         WHERE id = ?4",
        (leases as i64, grants as i64, at, incident_id),
    )
    .await?;
    Ok(())
}

pub async fn confirm_rotation(
    db: &LocalDb,
    incident_id: &str,
    actor: &str,
    at: i64,
) -> DbResult<bool> {
    let changed = db
        .execute(
            "UPDATE disclosure_incidents \
             SET rotation_required = 0, rotation_confirmed_at = ?1, status = 'resolved', \
                 updated_at = ?1 \
             WHERE id = ?2 AND rotation_confirmed_at IS NULL",
            (at, incident_id),
        )
        .await?;
    if changed > 0 {
        journal(db, incident_id, "rotation_confirmed", actor, None, at).await?;
    }
    Ok(changed > 0)
}

pub async fn record_affected(
    db: &LocalDb,
    incident_id: &str,
    record: &AffectedRecord,
    disposition: Disposition,
    settled: bool,
    at: i64,
) -> DbResult<()> {
    db.execute(
        "INSERT INTO disclosure_affected_records \
         (id, incident_id, sink, locator, record_class, occurrences, disposition, found_at, settled_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        (
            uuid::Uuid::new_v4().to_string(),
            incident_id,
            record.sink.as_str(),
            record.locator.as_str(),
            record.sink.record_class().as_str(),
            record.occurrences as i64,
            disposition.as_str(),
            at,
            settled.then_some(at),
        ),
    )
    .await?;
    Ok(())
}

pub async fn journal(
    db: &LocalDb,
    incident_id: &str,
    action: &str,
    actor: &str,
    detail: Option<&str>,
    at: i64,
) -> DbResult<()> {
    let incident = incident_id.to_string();
    let next: i64 = db
        .read(move |conn| {
            let incident = incident.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COALESCE(MAX(seq), 0) + 1 FROM disclosure_actions \
                         WHERE incident_id = ?1",
                        (incident,),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => DbResult::Ok(row.i64(0)?),
                    None => DbResult::Ok(1),
                }
            })
        })
        .await?;

    db.execute(
        "INSERT INTO disclosure_actions (id, incident_id, seq, action, actor, detail, created_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        (
            uuid::Uuid::new_v4().to_string(),
            incident_id,
            next,
            action,
            actor,
            detail,
            at,
        ),
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionRecord {
    pub seq: i64,
    pub action: String,
    pub actor: String,
    pub detail: Option<String>,
    pub created_at: i64,
}

pub async fn list_incidents(db: &LocalDb, limit: i64) -> DbResult<Vec<IncidentRecord>> {
    db.read(move |conn| {
        Box::pin(async move {
            let mut out = Vec::new();
            let mut rows = conn
                .query(
                    "SELECT id, secret_id, category, discovered_via, crossing, note, status, \
                            leases_revoked, grants_revoked, rotation_required, \
                            rotation_confirmed_at, discovered_at, updated_at \
                     FROM disclosure_incidents ORDER BY discovered_at DESC LIMIT ?1",
                    (limit,),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                out.push(IncidentRecord {
                    id: row.text(0)?,
                    secret_id: row.text(1)?,
                    category: row.opt_text(2)?,
                    discovered_via: if row.text(3)? == "declared" {
                        DiscoveredVia::Declared
                    } else {
                        DiscoveredVia::Crossing
                    },
                    crossing: row.opt_text(4)?,
                    note: row.opt_text(5)?,
                    status: IncidentStatus::parse(&row.text(6)?),
                    leases_revoked: row.i64(7)?,
                    grants_revoked: row.i64(8)?,
                    rotation_required: row.i64(9)? != 0,
                    rotation_confirmed_at: row.opt_i64(10)?,
                    discovered_at: row.i64(11)?,
                    updated_at: row.i64(12)?,
                });
            }
            DbResult::Ok(out)
        })
    })
    .await
}

pub async fn get_incident(db: &LocalDb, id: &str) -> DbResult<Option<IncidentRecord>> {
    let wanted = id.to_string();
    Ok(list_incidents(db, 10_000)
        .await?
        .into_iter()
        .find(|incident| incident.id == wanted))
}

pub async fn affected_for(
    db: &LocalDb,
    incident_id: &str,
) -> DbResult<Vec<(String, String, i64, String)>> {
    let incident = incident_id.to_string();
    db.read(move |conn| {
        let incident = incident.clone();
        Box::pin(async move {
            let mut out = Vec::new();
            let mut rows = conn
                .query(
                    "SELECT sink, locator, occurrences, disposition FROM disclosure_affected_records \
                     WHERE incident_id = ?1 ORDER BY sink, locator",
                    (incident,),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                out.push((row.text(0)?, row.text(1)?, row.i64(2)?, row.text(3)?));
            }
            DbResult::Ok(out)
        })
    })
    .await
}

pub async fn actions_for(db: &LocalDb, incident_id: &str) -> DbResult<Vec<ActionRecord>> {
    let incident = incident_id.to_string();
    db.read(move |conn| {
        let incident = incident.clone();
        Box::pin(async move {
            let mut out = Vec::new();
            let mut rows = conn
                .query(
                    "SELECT seq, action, actor, detail, created_at FROM disclosure_actions \
                     WHERE incident_id = ?1 ORDER BY seq",
                    (incident,),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                out.push(ActionRecord {
                    seq: row.i64(0)?,
                    action: row.text(1)?,
                    actor: row.text(2)?,
                    detail: row.opt_text(3)?,
                    created_at: row.i64(4)?,
                });
            }
            DbResult::Ok(out)
        })
    })
    .await
}
