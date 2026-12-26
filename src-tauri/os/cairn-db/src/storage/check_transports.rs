use sha2::{Digest, Sha256};

use crate::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

pub type Transport = Vec<(String, String)>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportPayload {
    digest: String,
    json: String,
}

impl TransportPayload {
    pub fn encode(entries: &[(String, String)]) -> Self {
        let json = serde_json::to_string(entries).expect("string pairs always serialize");
        Self {
            digest: digest_of(&json),
            json,
        }
    }

    pub fn digest(&self) -> &str {
        &self.digest
    }

    pub fn byte_len(&self) -> usize {
        self.json.len()
    }
}

fn digest_of(json: &str) -> String {
    Sha256::digest(json.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnerKind {
    Request,
    Wave,
}

impl OwnerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Wave => "wave",
        }
    }

    fn parse(kind: &str) -> Option<Self> {
        match kind {
            "request" => Some(Self::Request),
            "wave" => Some(Self::Wave),
            _ => None,
        }
    }
}

pub fn rekey_slot(index: usize) -> i64 {
    index as i64 + 1
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Attached {
    New,
    Held,
    Conflict { held: String },
}

pub(crate) const PAYLOAD_EXISTS: &str =
    "SELECT 1 FROM check_transport_payloads WHERE project_id = ?1 AND digest = ?2";
pub(crate) const PAYLOAD_INSERT: &str = "INSERT INTO check_transport_payloads \
     (project_id, digest, byte_len, created_at_ms, payload_json) VALUES (?1, ?2, ?3, ?4, ?5)";
pub(crate) const PAYLOAD_READ: &str =
    "SELECT payload_json FROM check_transport_payloads WHERE project_id = ?1 AND digest = ?2";
pub(crate) const PAYLOAD_DELETE: &str =
    "DELETE FROM check_transport_payloads WHERE project_id = ?1 AND digest = ?2";
// WHY: under BEGIN CONCURRENT two transactions conflict only on a row both write; attachment and
// collection both write the pin row, so a racing release cannot delete a payload an attachment has
// just named.
pub(crate) const PIN_TOUCH: &str =
    "UPDATE check_transport_pins SET attached_at_ms = ?3 WHERE project_id = ?1 AND digest = ?2";
pub(crate) const PIN_INSERT: &str =
    "INSERT INTO check_transport_pins (project_id, digest, attached_at_ms) VALUES (?1, ?2, ?3)";
pub(crate) const PIN_DELETE: &str =
    "DELETE FROM check_transport_pins WHERE project_id = ?1 AND digest = ?2";
pub(crate) const OWNER_SLOT: &str = "SELECT digest FROM check_transport_owners \
     WHERE project_id = ?1 AND owner_kind = ?2 AND owner_id = ?3 AND slot = ?4";
pub(crate) const OWNER_INSERT: &str = "INSERT INTO check_transport_owners \
     (project_id, owner_kind, owner_id, slot, digest) VALUES (?1, ?2, ?3, ?4, ?5)";
pub(crate) const OWNER_EDGES: &str = "SELECT digest FROM check_transport_owners \
     WHERE project_id = ?1 AND owner_kind = ?2 AND owner_id = ?3";
pub(crate) const OWNER_RELEASE: &str = "DELETE FROM check_transport_owners \
     WHERE project_id = ?1 AND owner_kind = ?2 AND owner_id = ?3";
pub(crate) const DIGEST_OWNED: &str =
    "SELECT 1 FROM check_transport_owners WHERE digest = ?2 AND project_id = ?1 LIMIT 1";

pub async fn attach(
    conn: &TrackedConnection,
    project_id: &str,
    kind: OwnerKind,
    owner_id: &str,
    slot: i64,
    payload: &TransportPayload,
    now_ms: i64,
) -> DbResult<Attached> {
    let mut rows = conn
        .query(OWNER_SLOT, (project_id, kind.as_str(), owner_id, slot))
        .await?;
    let held = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    if let Some(held) = held {
        return Ok(if held == payload.digest {
            Attached::Held
        } else {
            Attached::Conflict { held }
        });
    }
    pin(conn, project_id, payload, now_ms).await?;
    conn.execute(
        OWNER_INSERT,
        (
            project_id,
            kind.as_str(),
            owner_id,
            slot,
            payload.digest.as_str(),
        ),
    )
    .await?;
    Ok(Attached::New)
}

async fn pin(
    conn: &TrackedConnection,
    project_id: &str,
    payload: &TransportPayload,
    now_ms: i64,
) -> DbResult<()> {
    let digest = payload.digest.as_str();
    let mut rows = conn.query(PAYLOAD_EXISTS, (project_id, digest)).await?;
    let present = rows.next().await?.is_some();
    drop(rows);
    if !present {
        conn.execute(
            PAYLOAD_INSERT,
            (
                project_id,
                digest,
                payload.json.len() as i64,
                now_ms,
                payload.json.as_str(),
            ),
        )
        .await?;
        conn.execute(PIN_INSERT, (project_id, digest, now_ms))
            .await?;
    } else if conn
        .execute(PIN_TOUCH, (project_id, digest, now_ms))
        .await?
        == 0
    {
        conn.execute(PIN_INSERT, (project_id, digest, now_ms))
            .await?;
    }
    Ok(())
}

pub async fn release(
    conn: &TrackedConnection,
    project_id: &str,
    kind: OwnerKind,
    owner_id: &str,
) -> DbResult<u64> {
    let mut rows = conn
        .query(OWNER_EDGES, (project_id, kind.as_str(), owner_id))
        .await?;
    let mut digests = Vec::new();
    while let Some(row) = rows.next().await? {
        digests.push(row.text(0)?);
    }
    drop(rows);
    if digests.is_empty() {
        return Ok(0);
    }
    digests.sort();
    digests.dedup();
    conn.execute(OWNER_RELEASE, (project_id, kind.as_str(), owner_id))
        .await?;
    let mut collected = 0;
    for digest in digests {
        if collect_if_unowned(conn, project_id, &digest).await? {
            collected += 1;
        }
    }
    Ok(collected)
}

pub async fn collect_if_unowned(
    conn: &TrackedConnection,
    project_id: &str,
    digest: &str,
) -> DbResult<bool> {
    let mut rows = conn.query(DIGEST_OWNED, (project_id, digest)).await?;
    let owned = rows.next().await?.is_some();
    drop(rows);
    if owned {
        return Ok(false);
    }
    conn.execute(PIN_DELETE, (project_id, digest)).await?;
    Ok(conn.execute(PAYLOAD_DELETE, (project_id, digest)).await? > 0)
}

#[derive(Debug, thiserror::Error)]
pub enum TransportReadError {
    #[error("no launch transport is named for it in project {project_id}")]
    Unnamed { project_id: String },
    #[error("launch transport {digest} is missing from project {project_id}")]
    Missing { project_id: String, digest: String },
    #[error("launch transport {digest} of project {project_id} is corrupt: {reason}")]
    Corrupt {
        project_id: String,
        digest: String,
        reason: String,
    },
    #[error("launch transport {digest} could not be read: {source}")]
    Db {
        digest: String,
        #[source]
        source: DbError,
    },
}

pub async fn load(
    db: &LocalDb,
    project_id: &str,
    digest: &str,
) -> Result<Transport, TransportReadError> {
    let json = db
        .query_opt_text(PAYLOAD_READ, (project_id.to_string(), digest.to_string()))
        .await
        .map_err(|source| TransportReadError::Db {
            digest: digest.to_string(),
            source,
        })?
        .ok_or_else(|| TransportReadError::Missing {
            project_id: project_id.to_string(),
            digest: digest.to_string(),
        })?;
    let corrupt = |reason: String| TransportReadError::Corrupt {
        project_id: project_id.to_string(),
        digest: digest.to_string(),
        reason,
    };
    if digest_of(&json) != digest {
        return Err(corrupt("its bytes do not hash to its digest".into()));
    }
    serde_json::from_str(&json).map_err(|error| corrupt(error.to_string()))
}

pub async fn load_named(
    db: &LocalDb,
    project_id: &str,
    digest: Option<&str>,
) -> Result<Transport, TransportReadError> {
    match digest {
        Some(digest) => load(db, project_id, digest).await,
        None => Err(TransportReadError::Unnamed {
            project_id: project_id.to_string(),
        }),
    }
}

pub async fn release_owner_rows(
    conn: &TrackedConnection,
    table: &str,
    rowids: &[i64],
) -> DbResult<()> {
    let (kind, sql) = match table {
        "check_requests" => (
            OwnerKind::Request,
            "SELECT id, project_id FROM check_requests WHERE rowid = ?1",
        ),
        "write_check_waves" => (
            OwnerKind::Wave,
            "SELECT id, project_id FROM write_check_waves WHERE rowid = ?1",
        ),
        _ => return Ok(()),
    };
    for rowid in rowids {
        let mut rows = conn.query(sql, (*rowid,)).await?;
        let owner = match rows.next().await? {
            Some(row) => Some((row.text(0)?, row.text(1)?)),
            None => None,
        };
        drop(rows);
        if let Some((id, project_id)) = owner {
            release(conn, &project_id, kind, &id).await?;
        }
    }
    Ok(())
}

pub(crate) const STALE_EDGE_WALK: &str = "SELECT rowid, project_id, owner_kind, owner_id, digest \
     FROM check_transport_owners WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
// WHY: `state` precedes `context_json` in the row, so this probe reads no overflow page.
pub(crate) const REQUEST_OWNER_OPEN: &str = "SELECT 1 FROM check_requests \
     WHERE id = ?1 AND state IN ('accepted','queued','granted','running')";
pub(crate) const WAVE_OWNER_PENDING: &str =
    "SELECT 1 FROM write_check_waves WHERE id = ?1 AND delivered = 0";
pub(crate) const EDGE_DELETE: &str = "DELETE FROM check_transport_owners WHERE rowid = ?1";
// WHY: every column read precedes the payload, so the walk reads no overflow page.
pub(crate) const PAYLOAD_WALK: &str = "SELECT rowid, project_id, digest, byte_len \
     FROM check_transport_payloads WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";

pub const SWEEP_PAGE_ROWS: usize = 32;
pub const SWEEP_PAGE_BYTES: i64 = 4 * 1024 * 1024;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SweepPage {
    pub rows: usize,
    pub bytes: u64,
    pub last: i64,
    pub finished: bool,
}

async fn owner_may_launch(
    conn: &TrackedConnection,
    kind: Option<OwnerKind>,
    owner_id: &str,
) -> DbResult<bool> {
    let sql = match kind {
        Some(OwnerKind::Request) => REQUEST_OWNER_OPEN,
        Some(OwnerKind::Wave) => WAVE_OWNER_PENDING,
        None => return Ok(false),
    };
    let mut rows = conn.query(sql, (owner_id,)).await?;
    let live = rows.next().await?.is_some();
    drop(rows);
    Ok(live)
}

pub async fn sweep_stale_edges(db: &LocalDb, after: i64) -> DbResult<SweepPage> {
    let (stale, last, finished) = db
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(STALE_EDGE_WALK, (after, SWEEP_PAGE_ROWS as i64))
                    .await?;
                let mut walked = Vec::new();
                while let Some(row) = rows.next().await? {
                    walked.push((
                        row.i64(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.text(4)?,
                    ));
                }
                drop(rows);
                let mut finished = walked.len() < SWEEP_PAGE_ROWS;
                let mut last = after;
                let mut stale = Vec::new();
                let mut bytes = 0i64;
                for (rowid, project_id, kind, owner_id, digest) in walked {
                    if !owner_may_launch(conn, OwnerKind::parse(&kind), &owner_id).await? {
                        let mut sized = conn
                            .query(
                                "SELECT byte_len FROM check_transport_payloads \
                                 WHERE project_id = ?1 AND digest = ?2",
                                (project_id.as_str(), digest.as_str()),
                            )
                            .await?;
                        let size = match sized.next().await? {
                            Some(row) => row.i64(0)?,
                            None => 0,
                        };
                        drop(sized);
                        if !stale.is_empty() && bytes + size > SWEEP_PAGE_BYTES {
                            finished = false;
                            break;
                        }
                        bytes += size;
                        stale.push((rowid, project_id, kind, owner_id, digest));
                    }
                    last = rowid;
                }
                Ok((stale, last, finished))
            })
        })
        .await?;
    if stale.is_empty() {
        return Ok(SweepPage {
            rows: 0,
            bytes: 0,
            last,
            finished,
        });
    }
    let (rows, bytes) = db
        .write(move |conn| {
            let stale = stale.clone();
            Box::pin(async move {
                let mut deleted = 0usize;
                let mut bytes = 0u64;
                for (rowid, project_id, kind, owner_id, digest) in &stale {
                    if owner_may_launch(conn, OwnerKind::parse(kind), owner_id).await? {
                        continue;
                    }
                    let removed = conn.execute(EDGE_DELETE, (*rowid,)).await?;
                    if removed == 0 {
                        continue;
                    }
                    deleted += removed as usize;
                    bytes += collect_measured(conn, project_id, digest).await?;
                }
                Ok((deleted, bytes))
            })
        })
        .await?;
    Ok(SweepPage {
        rows,
        bytes,
        last,
        finished,
    })
}

async fn collect_measured(
    conn: &TrackedConnection,
    project_id: &str,
    digest: &str,
) -> DbResult<u64> {
    let mut rows = conn
        .query(
            "SELECT byte_len FROM check_transport_payloads WHERE project_id = ?1 AND digest = ?2",
            (project_id, digest),
        )
        .await?;
    let size = match rows.next().await? {
        Some(row) => row.i64(0)?,
        None => return Ok(0),
    };
    drop(rows);
    Ok(if collect_if_unowned(conn, project_id, digest).await? {
        size.max(0) as u64
    } else {
        0
    })
}

pub async fn sweep_unowned_payloads(db: &LocalDb, after: i64) -> DbResult<SweepPage> {
    let walked = db
        .query_all(PAYLOAD_WALK, (after, SWEEP_PAGE_ROWS as i64), |row| {
            Ok((row.i64(0)?, row.text(1)?, row.text(2)?, row.i64(3)?))
        })
        .await?;
    let mut finished = walked.len() < SWEEP_PAGE_ROWS;
    let mut last = after;
    let mut selected = Vec::new();
    let mut bytes = 0i64;
    for (rowid, project_id, digest, size) in walked {
        let owned = db
            .query_opt(DIGEST_OWNED, (project_id.clone(), digest.clone()), |row| {
                row.i64(0)
            })
            .await?
            .is_some();
        if !owned {
            if !selected.is_empty() && bytes + size > SWEEP_PAGE_BYTES {
                finished = false;
                break;
            }
            bytes += size;
            selected.push((project_id, digest));
        }
        last = rowid;
    }
    if selected.is_empty() {
        return Ok(SweepPage {
            rows: 0,
            bytes: 0,
            last,
            finished,
        });
    }
    let (rows, bytes) = db
        .write(move |conn| {
            let selected = selected.clone();
            Box::pin(async move {
                let mut rows = 0usize;
                let mut bytes = 0u64;
                for (project_id, digest) in &selected {
                    let freed = collect_measured(conn, project_id, digest).await?;
                    if freed > 0 {
                        rows += 1;
                        bytes += freed;
                    }
                }
                Ok((rows, bytes))
            })
        })
        .await?;
    Ok(SweepPage {
        rows,
        bytes,
        last,
        finished,
    })
}

#[cfg(test)]
mod tests;
