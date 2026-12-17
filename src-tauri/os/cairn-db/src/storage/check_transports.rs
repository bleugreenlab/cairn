//! A write-check lane's launch transport, stored once per distinct content and
//! held by reference (cairn/8783).
//!
//! The transport is the `*_CONTENT` part of a lane's process environment: the
//! wave's changed-file list, the executor's base-content bundle when the wave
//! plans the executor-protocol suite (1.7 to 2.8 MB), and the lint baseline.
//! Every suite of a wave launches with the same transport, and a restarted
//! runner must relaunch an open request, a pending wave or a cached rekey with
//! exactly the bytes it was planned with, never a recomputation against the
//! checkout as it stands then. So the bytes are durable, and they used to be
//! durable inline: in each request's `context_json`, the wave's `snapshot_json`
//! and every entry of `rekeys_json`. Under MVCC an UPDATE logs the whole new
//! row, so every checkpoint of an in-flight request logged the bundle again.
//!
//! Three tables, in the migration `check_transport_payloads`:
//!
//! - `check_transport_payloads`: the exact serialization of the ordered
//!   `(name, value)` pairs, keyed by `(project_id, sha256 of those bytes)`.
//!   Inserted once, never updated.
//! - `check_transport_owners`: one edge per durable owner slot that may still
//!   launch from a payload: a request (slot 0), a wave (slot 0 for its initial
//!   plan, `1 + i` for the rekey after fixer fold `i`).
//! - `check_transport_pins`: one small row per payload that every attachment
//!   rewrites and every collection deletes (see below).
//!
//! # Lifecycle
//!
//! An owner attaches in the transaction that writes its own row ([`attach`]):
//! the payload if absent, its pin, its edge. It releases in the transaction
//! that ends its ability to launch ([`release`]): a request when it settles, a
//! wave when it is delivered. A release collects each payload it held that no
//! other edge holds ([`collect_if_unowned`]). Retention deleting an owner row
//! releases it in the same transaction ([`release_owner_rows`]). The evictor's
//! two sweeps ([`STALE_EDGE_WALK`], [`PAYLOAD_WALK`]) are the backstop for an
//! owner deleted by a cascade and for a payload two concurrent releases each
//! left to the other; neither is the ordinary path.
//!
//! # Why the pin
//!
//! A `LocalDb::write` is `BEGIN CONCURRENT`: two transactions conflict only on
//! a shared row or unique key (`docs/database.md`, "Write skew"). An attachment
//! to a payload that already exists writes only its new edge, and a collection
//! of that payload deletes only the payload. Each would see the condition it
//! relies on in its own snapshot, both would commit, and the edge would name a
//! deleted payload. Rewriting the payload row to make them collide would log
//! the whole bundle again, the cost this module exists to remove; an exclusive
//! collector alone is not enough either, because a concurrent transaction that
//! began before it still commits after it. Both writing the payload's pin,
//! a row of a few dozen bytes, makes the engine abort one of them, and the
//! retry sees the other's outcome. The foreign keys from pins and edges to the
//! payload are a second guard: a collector whose snapshot already shows an
//! edge cannot delete the payload under it.

use sha2::{Digest, Sha256};

use crate::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

/// The ordered `(name, value)` pairs a lane's processes receive.
pub type Transport = Vec<(String, String)>;

/// A transport in its stored form: the one serialization of its pairs, and
/// the digest of exactly those bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportPayload {
    digest: String,
    json: String,
}

impl TransportPayload {
    /// The stored form of `entries`, in their order. Nothing is sorted,
    /// normalized or filtered: the bytes read back are the bytes given.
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

/// Which kind of durable row holds an edge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnerKind {
    /// A `check_requests` row, by `id`.
    Request,
    /// A `write_check_waves` row, by `id`.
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

/// The slot of a wave's rekey after fixer fold `index`; slot 0 is its
/// initial plan, and a request's only slot.
pub fn rekey_slot(index: usize) -> i64 {
    index as i64 + 1
}

/// What [`attach`] found in the owner's slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Attached {
    /// The slot was empty and now holds the payload.
    New,
    /// The slot already held this payload: an idempotent repeat.
    Held,
    /// The slot holds a different payload, which stays. Sealed bytes are
    /// never replaced.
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
/// Whether any edge holds a payload: one seek of the digest index.
pub(crate) const DIGEST_OWNED: &str =
    "SELECT 1 FROM check_transport_owners WHERE digest = ?2 AND project_id = ?1 LIMIT 1";

/// Hold `payload` in `owner`'s `slot`, inside the caller's write transaction:
/// the payload if this project has no copy yet, its pin, then the edge.
///
/// An owner attaches in the transaction that writes its own row, so a crash
/// leaves the row with its edge and payload or neither.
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

/// Make `payload` present and pinned. An existing payload is only sought,
/// never rewritten; its pin is what this transaction writes.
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

/// Drop every edge `owner` holds, inside the caller's write transaction, and
/// collect each payload that no other edge holds. Returns the payloads
/// collected.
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

/// Delete a payload and its pin when no edge holds it, inside the caller's
/// write transaction. Deleting the pin is what an attachment racing this
/// collection conflicts with.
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

/// Why a referenced transport cannot be read back.
#[derive(Debug, thiserror::Error)]
pub enum TransportReadError {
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

/// The exact pairs a payload holds. A payload that is absent, or whose bytes
/// no longer hash to the digest that names them, is an error: a caller
/// launches from the stored bytes or not at all.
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

/// Release the owners among `rowids` of `table` (`check_requests` or
/// `write_check_waves`), inside the transaction about to delete those rows.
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

// --- the evictor's backstop sweeps ------------------------------------------

/// Edges in rowid order, each with what its owner probe needs.
pub(crate) const STALE_EDGE_WALK: &str = "SELECT rowid, project_id, owner_kind, owner_id, digest \
     FROM check_transport_owners WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
/// Whether a request may still launch: it exists and is open. `state`
/// precedes `context_json`, so the probe reads no overflow.
pub(crate) const REQUEST_OWNER_OPEN: &str = "SELECT 1 FROM check_requests \
     WHERE id = ?1 AND state IN ('accepted','queued','granted','running')";
/// Whether a wave may still launch or replay: it exists and is undelivered.
pub(crate) const WAVE_OWNER_PENDING: &str =
    "SELECT 1 FROM write_check_waves WHERE id = ?1 AND delivered = 0";
pub(crate) const EDGE_DELETE: &str = "DELETE FROM check_transport_owners WHERE rowid = ?1";
/// Payloads in rowid order, with their size. Every column read precedes the
/// payload.
pub(crate) const PAYLOAD_WALK: &str = "SELECT rowid, project_id, digest, byte_len \
     FROM check_transport_payloads WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";

/// Rows one sweep page reads.
pub const SWEEP_PAGE_ROWS: usize = 32;
/// Payload bytes one sweep page deletes. A single payload larger than this
/// still goes, alone in its page.
pub const SWEEP_PAGE_BYTES: i64 = 4 * 1024 * 1024;

/// One page of a backstop sweep.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SweepPage {
    /// Rows deleted: edges in the edge phase, payloads in the payload phase.
    pub rows: usize,
    /// Payload bytes deleted.
    pub bytes: u64,
    /// The last rowid read, from which the next page continues.
    pub last: i64,
    /// The walk reached the end of its table.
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

/// Delete the edges after `after` whose owner is gone, settled or delivered,
/// with any payload that leaves unowned. Eligibility is read again inside
/// the deleting transaction, so an owner that is live there keeps its edge.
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
                // Releasing an edge may free its payload in the same write, so
                // the page is bounded by the payload bytes it could free: at
                // most SWEEP_PAGE_BYTES, or one payload larger than that.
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
                            // The next page starts at this edge.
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

/// [`collect_if_unowned`], answering the bytes it freed.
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

/// Delete the payloads after `after` that no edge holds, at most
/// [`SWEEP_PAGE_BYTES`] a page. Ownership is read again inside the deleting
/// transaction, which also deletes the pin an attachment would write.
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
                // The next page starts at this payload.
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
