//! The publication ledger (cairn/5962): one row per publication and one per
//! (publication, target, leg). Rows update in place until they settle; a
//! settled row never moves again, which the schema's triggers enforce.
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The reason a leg found `running` at boot is failed with.
pub const RESTARTED_MID_LEG: &str = "runner restarted mid-leg";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LegAsset {
    pub name: String,
    pub sha256: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Publication {
    pub id: String,
    pub project_id: String,
    /// `executor`, `toolPin` or `desktopRelease`.
    pub kind: String,
    pub commit: Option<String>,
    pub protocol: Option<i64>,
    /// `merge`, `heartbeat`, `manual`, or `accepted` (a desktop release the
    /// operator accepted; the only trigger a desktop release has).
    pub trigger: String,
    pub requested_by: Option<String>,
    pub force_targets: Vec<String>,
    pub tool: Option<String>,
    pub plan: Option<Value>,
    /// `shadow` or `live`.
    pub mode: String,
    /// `queued`, `running` or `settled`.
    pub state: String,
    pub summary: Option<String>,
    pub created_at: i64,
    pub ended_at: Option<i64>,
    /// The targets whose legs run live, as the commit declared at start.
    pub live_targets: Vec<String>,
    /// A desktop release's accepting operator request attempt; set exactly
    /// for kind `desktopRelease`.
    pub act_id: Option<String>,
    /// The `X.Y.Z` a desktop release publishes; set exactly for kind
    /// `desktopRelease`.
    pub version: Option<String>,
    /// The accepted effect that started it, unique: replaying that effect
    /// finds this row instead of starting another. A re-queue's row has none.
    pub start_key: Option<String>,
    /// `stable`, or `dev` for a desktop release of main to the rolling dev
    /// prerelease.
    pub channel: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PublicationLeg {
    pub publication_id: String,
    pub target: String,
    /// `plan`, `tag`, `build`, `sign`, `publish`, `mirror`, `combine` or
    /// `verify`.
    pub leg: String,
    /// The order legs were laid out in, for display.
    pub seq: i64,
    pub builder: Option<String>,
    /// `fleet` or `hosted`.
    pub builder_kind: String,
    /// `queued`, `running`, `succeeded`, `failed`, `deferred` or `refused`.
    pub state: String,
    pub reason: Option<String>,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    pub assets: Vec<LegAsset>,
    pub artifact_location: Option<String>,
    pub signer: Option<Value>,
    pub verifier: Option<Value>,
    pub build_jobs: Option<Value>,
    pub log_ref: Option<String>,
    pub request_id: Option<String>,
    /// `shadow` (uploads nothing, ever) or `live`. Fixed when laid out.
    pub mode: String,
}

impl PublicationLeg {
    pub fn is_terminal(&self) -> bool {
        is_terminal_leg_state(&self.state)
    }
}

pub fn is_terminal_leg_state(state: &str) -> bool {
    matches!(state, "succeeded" | "failed" | "deferred" | "refused")
}

/// What a start asks for. The ledger assigns nothing but its row.
#[derive(Debug, Clone)]
pub struct NewPublication {
    pub id: String,
    pub project_id: String,
    pub kind: String,
    pub commit: Option<String>,
    pub trigger: String,
    pub requested_by: Option<String>,
    pub force_targets: Vec<String>,
    pub tool: Option<String>,
    pub mode: String,
    pub live_targets: Vec<String>,
    pub created_at: i64,
    pub act_id: Option<String>,
    pub version: Option<String>,
    pub start_key: Option<String>,
    pub channel: String,
}

/// A start's effect: the new publication, and the queued one it replaced.
#[derive(Debug, Clone)]
pub struct Started {
    pub publication: Publication,
    pub replaced: Option<String>,
}

/// The terminal (or running) facts one leg update writes. `None` leaves the
/// column as it is.
#[derive(Debug, Clone, Default)]
pub struct LegUpdate {
    pub state: Option<String>,
    pub reason: Option<String>,
    pub builder: Option<String>,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    pub assets: Option<Vec<LegAsset>>,
    pub artifact_location: Option<String>,
    pub signer: Option<Value>,
    pub verifier: Option<Value>,
    pub build_jobs: Option<Value>,
    pub log_ref: Option<String>,
    pub request_id: Option<String>,
}

/// What the ledger says about one target's executor at one protocol, for the
/// rebuild gate (cairn/6236) and anyone else asking "is it there yet".
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum TargetState {
    /// A live publish leg for it succeeded. Shadow legs never count.
    Live,
    /// A publication that would publish it has not settled.
    InFlight,
    /// The most recent settled attempt failed at this leg.
    Failed { leg: String, reason: String },
    /// The ledger knows nothing about it.
    None,
}

fn json_err(error: serde_json::Error) -> DbError {
    DbError::Row(error.to_string())
}

fn opt_json(row: &crate::turso::Row, idx: usize) -> DbResult<Option<Value>> {
    row.opt_text(idx)?
        .map(|text| serde_json::from_str(&text).map_err(json_err))
        .transpose()
}

fn to_json(value: &impl Serialize) -> DbResult<String> {
    serde_json::to_string(value).map_err(json_err)
}

const PUBLICATION_COLUMNS: &str = "id,project_id,kind,\"commit\",protocol,trigger,requested_by,force_targets_json,tool,plan_json,mode,state,summary,created_at,ended_at,live_targets_json,act_id,version,start_key,channel";

fn decode_publication(row: &crate::turso::Row) -> DbResult<Publication> {
    Ok(Publication {
        id: row.text(0)?,
        project_id: row.text(1)?,
        kind: row.text(2)?,
        commit: row.opt_text(3)?,
        protocol: row.opt_i64(4)?,
        trigger: row.text(5)?,
        requested_by: row.opt_text(6)?,
        force_targets: serde_json::from_str(&row.text(7)?).map_err(json_err)?,
        tool: row.opt_text(8)?,
        plan: opt_json(row, 9)?,
        mode: row.text(10)?,
        state: row.text(11)?,
        summary: row.opt_text(12)?,
        created_at: row.i64(13)?,
        ended_at: row.opt_i64(14)?,
        live_targets: serde_json::from_str(&row.text(15)?).map_err(json_err)?,
        act_id: row.opt_text(16)?,
        version: row.opt_text(17)?,
        start_key: row.opt_text(18)?,
        channel: row.text(19)?,
    })
}

const LEG_COLUMNS: &str = "publication_id,target,leg,seq,builder,builder_kind,state,reason,started_at,ended_at,assets_json,artifact_location,signer_json,verifier_json,build_jobs_json,log_ref,request_id,mode";

fn decode_leg(row: &crate::turso::Row) -> DbResult<PublicationLeg> {
    Ok(PublicationLeg {
        publication_id: row.text(0)?,
        target: row.text(1)?,
        leg: row.text(2)?,
        seq: row.i64(3)?,
        builder: row.opt_text(4)?,
        builder_kind: row.text(5)?,
        state: row.text(6)?,
        reason: row.opt_text(7)?,
        started_at: row.opt_i64(8)?,
        ended_at: row.opt_i64(9)?,
        assets: serde_json::from_str(&row.text(10)?).map_err(json_err)?,
        artifact_location: row.opt_text(11)?,
        signer: opt_json(row, 12)?,
        verifier: opt_json(row, 13)?,
        build_jobs: opt_json(row, 14)?,
        log_ref: row.opt_text(15)?,
        request_id: row.opt_text(16)?,
        mode: row.text(17)?,
    })
}

async fn load_publication(conn: &TrackedConnection, id: &str) -> DbResult<Option<Publication>> {
    let mut rows = conn
        .query(
            &format!("SELECT {PUBLICATION_COLUMNS} FROM publications WHERE id=?1"),
            (id.to_string(),),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(decode_publication(&row)?)),
        None => Ok(None),
    }
}

/// The force list that names every target.
pub const FORCE_ALL: &str = "all";

/// The union of force lists, first appearance first, with no repeats; `all`
/// absorbs every list it meets.
pub fn union_forced<'a>(lists: impl IntoIterator<Item = &'a [String]>) -> Vec<String> {
    let mut union: Vec<String> = Vec::new();
    for target in lists.into_iter().flatten() {
        if target == FORCE_ALL {
            return vec![FORCE_ALL.to_string()];
        }
        if !union.contains(target) {
            union.push(target.clone());
        }
    }
    union
}

/// Record a start. One pending publication per project and kind (tenet 653):
/// a start replaces the still-queued ones of its own kind (and, for `toolPin`,
/// its own tool), settling each with the reason, and never touches a running
/// one, behind which the new one queues. A publication of another kind is never
/// replaced; whether it is waited on is its lane's question (`claim_next`).
///
/// Replacing never loses a forced rebuild: the new row forces the union of its
/// own targets and every replaced row's, and each replaced row's summary names
/// the id its forced targets carried into. So a forced target survives
/// replacement until a publication carrying it runs. The union is computed
/// before the insert because a row's force list never changes once written.
pub async fn start(db: &LocalDb, new: NewPublication, why_replaced: &str) -> DbResult<Started> {
    let why_replaced = why_replaced.to_string();
    db.write(move |conn| {
        let new = new.clone();
        let why_replaced = why_replaced.clone();
        Box::pin(async move { start_in(conn, &new, &why_replaced).await })
    })
    .await
}

async fn start_in(
    conn: &TrackedConnection,
    new: &NewPublication,
    why_replaced: &str,
) -> DbResult<Started> {
    if let Some(key) = &new.start_key {
        if let Some(existing) = load_by_start_key(conn, key).await? {
            return Ok(Started {
                publication: existing,
                replaced: None,
            });
        }
    }
    // Each desktop release is its own accepted effect (a version, or a
    // rehearsal), never a newer copy of a queued one: they queue in order and
    // none replaces another.
    let mut rows = conn
        .query(
            "SELECT id, force_targets_json FROM publications
             WHERE project_id=?1 AND state='queued' AND kind=?2 AND kind<>'desktopRelease'
               AND COALESCE(tool,'')=COALESCE(?3,'')
             ORDER BY created_at, id",
            params![new.project_id.clone(), new.kind.clone(), new.tool.clone()],
        )
        .await?;
    let mut replaced: Vec<(String, Vec<String>)> = Vec::new();
    while let Some(row) = rows.next().await? {
        let forced = serde_json::from_str(&row.text(1)?).map_err(json_err)?;
        replaced.push((row.text(0)?, forced));
    }
    drop(rows);
    let force_targets = union_forced(
        replaced
            .iter()
            .map(|(_, forced)| forced.as_slice())
            .chain([new.force_targets.as_slice()]),
    );
    for (id, forced) in &replaced {
        let carried = if forced.is_empty() {
            String::new()
        } else {
            format!(
                "; its forced targets ({}) carry into {}",
                forced.join(", "),
                new.id
            )
        };
        conn.execute(
            "UPDATE publications SET state='settled', ended_at=?2, summary=?3 WHERE id=?1",
            params![
                id.clone(),
                new.created_at,
                format!(
                    "replaced by {} before it ran: {why_replaced}{carried}",
                    new.id
                )
            ],
        )
        .await?;
    }
    conn.execute(
        "INSERT INTO publications (id,project_id,kind,\"commit\",trigger,requested_by,force_targets_json,tool,mode,state,created_at,live_targets_json,act_id,version,start_key,channel) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,'queued',?10,?11,?12,?13,?14,?15)",
        params![
            new.id.clone(),
            new.project_id.clone(),
            new.kind.clone(),
            new.commit.clone(),
            new.trigger.clone(),
            new.requested_by.clone(),
            to_json(&force_targets)?,
            new.tool.clone(),
            new.mode.clone(),
            new.created_at,
            to_json(&new.live_targets)?,
            new.act_id.clone(),
            new.version.clone(),
            new.start_key.clone(),
            new.channel.clone()
        ],
    )
    .await?;
    let publication = load_publication(conn, &new.id)
        .await?
        .expect("inserted publication");
    Ok(Started {
        publication,
        replaced: replaced.into_iter().next().map(|(id, _)| id),
    })
}

/// The lane a publication kind runs in. Executor publications and tool pins
/// share one: a tool pin attaches its tool to the executor-protocol release
/// (tenet 1349), so the two must never write that release at once. A desktop
/// release is its own lane, so an hours-long release holds back neither.
pub fn lane_of(kind: &str) -> &'static str {
    if kind == "desktopRelease" {
        "desktopRelease"
    } else {
        "shared"
    }
}

/// [`lane_of`] in SQL, over a row's `kind`.
const LANE_SQL: &str =
    "(CASE WHEN kind = 'desktopRelease' THEN 'desktopRelease' ELSE 'shared' END)";

/// Claim the oldest queued publication of `kind`'s lane ([`lane_of`]) for
/// running, unless one of that lane is already running there. Returns the
/// claimed row, which may be of another kind in the same lane.
///
/// A lane runs one publication at a time, oldest first: executor publications
/// and tool pins one after the other, desktop releases one after the other,
/// and a desktop release beside either.
pub async fn claim_next(
    db: &LocalDb,
    project_id: &str,
    kind: &str,
) -> DbResult<Option<Publication>> {
    let (project_id, lane) = (project_id.to_string(), lane_of(kind).to_string());
    db.write(move |conn| {
        let (project_id, lane) = (project_id.clone(), lane.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!("SELECT COUNT(*) FROM publications WHERE project_id=?1 AND {LANE_SQL}=?2 AND state='running'"),
                    (project_id.clone(), lane.clone()),
                )
                .await?;
            let running = match rows.next().await? {
                Some(row) => row.i64(0)?,
                None => 0,
            };
            drop(rows);
            if running > 0 {
                return Ok(None);
            }
            let mut rows = conn
                .query(
                    &format!("SELECT id FROM publications WHERE project_id=?1 AND {LANE_SQL}=?2 AND state='queued' ORDER BY created_at, id LIMIT 1"),
                    (project_id.clone(), lane.clone()),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let id = row.text(0)?;
            drop(rows);
            conn.execute(
                "UPDATE publications SET state='running' WHERE id=?1 AND state='queued'",
                (id.clone(),),
            )
            .await?;
            load_publication(conn, &id).await
        })
    })
    .await
}

/// The lanes with a queued publication and none of their lane running, as
/// `(project_id, kind)` with the oldest queued row's kind: what `claim_next`
/// would claim from, one entry per project and lane.
pub async fn queued_lanes(db: &LocalDb) -> DbResult<Vec<(String, String)>> {
    let lane = |table: &str| LANE_SQL.replace("kind", &format!("{table}.kind"));
    let (p, r, q) = (lane("p"), lane("r"), lane("q"));
    db.query_all(
        format!(
            "SELECT p.project_id, p.kind FROM publications p
              WHERE p.state='queued'
                AND NOT EXISTS (SELECT 1 FROM publications r
                                 WHERE r.project_id=p.project_id AND {r}={p} AND r.state='running')
                AND NOT EXISTS (SELECT 1 FROM publications q
                                 WHERE q.project_id=p.project_id AND {q}={p} AND q.state='queued'
                                   AND (q.created_at < p.created_at OR (q.created_at = p.created_at AND q.id < p.id)))
              ORDER BY p.project_id, p.kind"
        ),
        (),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
}

/// Record what the publication's plan resolved: the commit, the protocol, and
/// the plan document verbatim.
pub async fn record_plan(
    db: &LocalDb,
    id: &str,
    commit: Option<&str>,
    protocol: Option<i64>,
    plan: Option<&Value>,
) -> DbResult<()> {
    let plan = plan.map(to_json).transpose()?;
    db.execute(
        "UPDATE publications SET \"commit\"=COALESCE(?2,\"commit\"), protocol=COALESCE(?3,protocol), plan_json=COALESCE(?4,plan_json) WHERE id=?1",
        params![id.to_string(), commit.map(str::to_string), protocol, plan],
    )
    .await?;
    Ok(())
}

pub async fn settle(db: &LocalDb, id: &str, summary: &str, at: i64) -> DbResult<()> {
    db.execute(
        "UPDATE publications SET state='settled', summary=?2, ended_at=?3 WHERE id=?1 AND state<>'settled'",
        params![id.to_string(), summary.to_string(), at],
    )
    .await?;
    Ok(())
}

/// Lay out a leg as queued, `shadow` or `live`. Laying out an existing leg is
/// a no-op.
pub async fn add_leg(
    db: &LocalDb,
    publication_id: &str,
    target: &str,
    leg: &str,
    seq: i64,
    mode: &str,
) -> DbResult<()> {
    db.execute(
        "INSERT INTO publication_legs (publication_id,target,leg,seq,builder_kind,state,mode) VALUES (?1,?2,?3,?4,'fleet','queued',?5) ON CONFLICT DO NOTHING",
        params![
            publication_id.to_string(),
            target.to_string(),
            leg.to_string(),
            seq,
            mode.to_string()
        ],
    )
    .await?;
    Ok(())
}

/// Apply one update to a leg. A settled leg refuses it (the schema's trigger).
pub async fn update_leg(
    db: &LocalDb,
    publication_id: &str,
    target: &str,
    leg: &str,
    update: LegUpdate,
) -> DbResult<()> {
    let assets = update.assets.as_ref().map(to_json).transpose()?;
    let signer = update.signer.as_ref().map(to_json).transpose()?;
    let verifier = update.verifier.as_ref().map(to_json).transpose()?;
    let build_jobs = update.build_jobs.as_ref().map(to_json).transpose()?;
    db.execute(
        "UPDATE publication_legs SET
            state=COALESCE(?4,state), reason=COALESCE(?5,reason), builder=COALESCE(?6,builder),
            started_at=COALESCE(?7,started_at), ended_at=COALESCE(?8,ended_at),
            assets_json=COALESCE(?9,assets_json), artifact_location=COALESCE(?10,artifact_location),
            signer_json=COALESCE(?11,signer_json), verifier_json=COALESCE(?12,verifier_json),
            build_jobs_json=COALESCE(?13,build_jobs_json), log_ref=COALESCE(?14,log_ref),
            request_id=COALESCE(?15,request_id)
         WHERE publication_id=?1 AND target=?2 AND leg=?3",
        params![
            publication_id.to_string(),
            target.to_string(),
            leg.to_string(),
            update.state,
            update.reason,
            update.builder,
            update.started_at,
            update.ended_at,
            assets,
            update.artifact_location,
            signer,
            verifier,
            build_jobs,
            update.log_ref,
            update.request_id
        ],
    )
    .await?;
    Ok(())
}

pub async fn get(db: &LocalDb, id: &str) -> DbResult<Option<Publication>> {
    db.query_opt(
        format!("SELECT {PUBLICATION_COLUMNS} FROM publications WHERE id=?1"),
        (id.to_string(),),
        decode_publication,
    )
    .await
}

/// A project's publications newest first; `limit: None` lists every row
/// past `offset`.
pub async fn list(
    db: &LocalDb,
    project_id: &str,
    limit: Option<usize>,
    offset: usize,
) -> DbResult<Vec<Publication>> {
    db.query_all(
        format!("SELECT {PUBLICATION_COLUMNS} FROM publications WHERE project_id=?1 ORDER BY created_at DESC, id DESC LIMIT ?2 OFFSET ?3"),
        (
            project_id.to_string(),
            super::sql_limit(limit),
            offset.min(i64::MAX as usize) as i64,
        ),
        decode_publication,
    )
    .await
}

/// The newest publications of every project on this install.
pub async fn list_recent(db: &LocalDb, limit: usize) -> DbResult<Vec<Publication>> {
    db.query_all(
        format!("SELECT {PUBLICATION_COLUMNS} FROM publications ORDER BY created_at DESC, id DESC LIMIT ?1"),
        (limit.min(50) as i64,),
        decode_publication,
    )
    .await
}

pub async fn legs(db: &LocalDb, publication_id: &str) -> DbResult<Vec<PublicationLeg>> {
    db.query_all(
        format!("SELECT {LEG_COLUMNS} FROM publication_legs WHERE publication_id=?1 ORDER BY seq, target, leg"),
        (publication_id.to_string(),),
        decode_leg,
    )
    .await
}

async fn load_by_start_key(conn: &TrackedConnection, key: &str) -> DbResult<Option<Publication>> {
    let mut rows = conn
        .query(
            &format!("SELECT {PUBLICATION_COLUMNS} FROM publications WHERE start_key=?1"),
            (key.to_string(),),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(decode_publication(&row)?)),
        None => Ok(None),
    }
}

/// The publication an accepted effect started, by its start key: how a
/// replayed effect recovers what it already did.
pub async fn by_start_key(db: &LocalDb, key: &str) -> DbResult<Option<Publication>> {
    db.query_opt(
        format!("SELECT {PUBLICATION_COLUMNS} FROM publications WHERE start_key=?1"),
        (key.to_string(),),
        decode_publication,
    )
    .await
}

/// When the first publication of an accepted desktop release act was
/// created: its re-queues keep the act, so a deadline measured from here
/// survives a runner restart.
pub async fn act_started_at(db: &LocalDb, act_id: &str) -> DbResult<Option<i64>> {
    db.query_opt(
        "SELECT MIN(created_at) FROM publications WHERE kind='desktopRelease' AND act_id=?1",
        (act_id.to_string(),),
        |row| row.opt_i64(0),
    )
    .await
    .map(Option::flatten)
}

/// Whether a live desktop release of `version` in `project_id` was verified
/// public (a succeeded `verify` on `all`), and whether one is queued or
/// running.
pub async fn version_release_state(
    db: &LocalDb,
    project_id: &str,
    version: &str,
) -> DbResult<(bool, bool)> {
    db.query_opt(
        "SELECT
           EXISTS (SELECT 1 FROM publications p JOIN publication_legs l ON l.publication_id = p.id
                    WHERE p.project_id = ?1 AND p.kind = 'desktopRelease' AND p.mode = 'live'
                      AND p.channel = 'stable'
                      AND p.version = ?2 AND l.target = 'all' AND l.leg = 'verify'
                      AND l.state = 'succeeded'),
           EXISTS (SELECT 1 FROM publications
                    WHERE project_id = ?1 AND kind = 'desktopRelease' AND mode = 'live'
                      AND channel = 'stable'
                      AND version = ?2 AND state IN ('queued', 'running'))",
        (project_id.to_string(), version.to_string()),
        |row| Ok((row.i64(0)? != 0, row.i64(1)? != 0)),
    )
    .await
    .map(Option::unwrap_or_default)
}

/// One target an earlier desktop release already published.
#[derive(Debug, Clone, PartialEq)]
pub struct CarriedPublish {
    pub target: String,
    pub publication_id: String,
    pub assets: Vec<LegAsset>,
    pub artifact_location: Option<String>,
}

/// The targets earlier live desktop releases of `version` at `commit`
/// published (a succeeded per-target `publish` row), newest first, one per
/// target, excluding `publication_id` itself. A retry of the release builds
/// only the targets this does not name: their assets are already on the draft.
pub async fn earlier_desktop_publishes(
    db: &LocalDb,
    project_id: &str,
    version: &str,
    commit: &str,
    publication_id: &str,
) -> DbResult<Vec<CarriedPublish>> {
    let rows = db
        .query_all(
            "SELECT l.target, l.publication_id, l.assets_json, l.artifact_location
             FROM publication_legs l JOIN publications p ON p.id = l.publication_id
             WHERE p.project_id = ?1 AND p.kind = 'desktopRelease' AND p.mode = 'live'
               AND p.version = ?2 AND p.\"commit\" = ?3 AND p.id <> ?4
               AND l.leg = 'publish' AND l.target <> 'all' AND l.state = 'succeeded'
             ORDER BY p.created_at DESC, p.id DESC",
            (
                project_id.to_string(),
                version.to_string(),
                commit.to_string(),
                publication_id.to_string(),
            ),
            |row| {
                Ok(CarriedPublish {
                    target: row.text(0)?,
                    publication_id: row.text(1)?,
                    assets: serde_json::from_str(&row.text(2)?).map_err(json_err)?,
                    artifact_location: row.opt_text(3)?,
                })
            },
        )
        .await?;
    let mut seen = std::collections::BTreeSet::new();
    Ok(rows
        .into_iter()
        .filter(|carried| !carried.assets.is_empty() && seen.insert(carried.target.clone()))
        .collect())
}

async fn abandon_in(
    conn: &TrackedConnection,
    id: &str,
    running_reason: &str,
    queued_reason: &str,
    summary: &str,
    at: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE publication_legs SET state='failed', reason=?2, ended_at=?3 WHERE publication_id=?1 AND state='running'",
        params![id.to_string(), running_reason.to_string(), at],
    )
    .await?;
    conn.execute(
        "UPDATE publication_legs SET state='failed', reason=?2, ended_at=?3 WHERE publication_id=?1 AND state='queued'",
        params![id.to_string(), queued_reason.to_string(), at],
    )
    .await?;
    conn.execute(
        "UPDATE publications SET state='settled', summary=?2, ended_at=?3 WHERE id=?1 AND state<>'settled'",
        params![id.to_string(), summary.to_string(), at],
    )
    .await?;
    Ok(())
}

/// Settle a publication whose actor stopped before it finished: every leg not
/// yet settled fails, naming `reason`, and the publication settles with it.
pub async fn abandon(db: &LocalDb, id: &str, reason: &str, at: i64) -> DbResult<()> {
    let (id, reason) = (id.to_string(), reason.to_string());
    db.write(move |conn| {
        let (id, reason) = (id.clone(), reason.clone());
        Box::pin(async move {
            abandon_in(
                conn,
                &id,
                &reason,
                &format!("never ran: {reason}"),
                &reason,
                at,
            )
            .await
        })
    })
    .await
}

const NEVER_RAN_RESTARTED: &str = "never ran: the runner restarted before this leg's turn";

/// The publications a runner stop or restart interrupted: every row still
/// `running`, oldest first. At boot no actor is running any of them. A
/// publication whose leg the stop cancelled is left `running` by its actor
/// for exactly this read, so both doors arrive here.
pub async fn interrupted(db: &LocalDb) -> DbResult<Vec<Publication>> {
    db.query_all(
        format!("SELECT {PUBLICATION_COLUMNS} FROM publications WHERE state='running' ORDER BY created_at, id"),
        (),
        decode_publication,
    )
    .await
}

/// Settle what a restart interrupted and re-queue what it asked for as `new`,
/// in one transaction. A leg found `running` has no live batch behind it any
/// more, so it fails; a queued leg never ran and fails with it; the
/// publication settles naming the new id. The new row goes through the same
/// start as any other (`start`), so it unions with whatever of its kind is
/// already queued. Nothing is resumed: the new publication re-plans from the
/// live release. `None`, with nothing written, when the row is no longer
/// running.
pub async fn requeue_interrupted(
    db: &LocalDb,
    interrupted: &str,
    new: NewPublication,
    at: i64,
) -> DbResult<Option<Started>> {
    let interrupted = interrupted.to_string();
    db.write(move |conn| {
        let (interrupted, new) = (interrupted.clone(), new.clone());
        Box::pin(async move {
            match load_publication(conn, &interrupted).await? {
                Some(row) if row.state == "running" => {}
                _ => return Ok(None),
            }
            abandon_in(
                conn,
                &interrupted,
                RESTARTED_MID_LEG,
                NEVER_RAN_RESTARTED,
                &format!("{RESTARTED_MID_LEG}; re-queued as {}", new.id),
                at,
            )
            .await?;
            let why = format!("the re-queue of {interrupted}, which a runner restart interrupted");
            start_in(conn, &new, &why).await.map(Some)
        })
    })
    .await
}

/// Settle what a restart interrupted without re-queueing it, for a row whose
/// re-queue could not be formed (its project is gone or unresolvable).
pub async fn settle_interrupted(db: &LocalDb, id: &str, at: i64) -> DbResult<()> {
    let id = id.to_string();
    db.write(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            abandon_in(
                conn,
                &id,
                RESTARTED_MID_LEG,
                NEVER_RAN_RESTARTED,
                RESTARTED_MID_LEG,
                at,
            )
            .await
        })
    })
    .await
}

/// The ledger's answer for one target's executor at one protocol: live if any
/// publication's publish leg for it succeeded, in flight if an unsettled
/// publication at that protocol (or one not yet planned) still carries a leg
/// for it, failed with the leg and reason of the newest settled failure, and
/// none otherwise. Only live legs count: a shadow leg uploads nothing, even
/// inside a live publication, so it never reads as live, in flight or failed.
pub async fn target_state(db: &LocalDb, protocol: i64, target: &str) -> DbResult<TargetState> {
    let live = db
        .query_opt_i64(
            "SELECT 1 FROM publication_legs l JOIN publications p ON p.id=l.publication_id
             WHERE p.kind='executor' AND p.protocol=?1 AND l.target=?2 AND l.leg='publish' AND l.mode='live' AND l.state='succeeded' LIMIT 1",
            (protocol, target.to_string()),
        )
        .await?;
    if live.is_some() {
        return Ok(TargetState::Live);
    }
    let in_flight = db
        .query_opt_i64(
            "SELECT 1 FROM publications p WHERE p.kind='executor' AND p.mode='live' AND p.state<>'settled'
               AND (p.protocol IS NULL OR (p.protocol=?1 AND EXISTS (
                    SELECT 1 FROM publication_legs l WHERE l.publication_id=p.id AND l.target=?2 AND l.mode='live' AND l.state IN ('queued','running'))))
             LIMIT 1",
            (protocol, target.to_string()),
        )
        .await?;
    if in_flight.is_some() {
        return Ok(TargetState::InFlight);
    }
    let failed = db
        .query_opt(
            "SELECT l.leg, l.reason FROM publication_legs l JOIN publications p ON p.id=l.publication_id
             WHERE p.kind='executor' AND l.mode='live' AND p.protocol=?1 AND l.target=?2 AND l.state IN ('failed','refused','deferred')
             ORDER BY l.ended_at DESC LIMIT 1",
            (protocol, target.to_string()),
            |row| Ok((row.text(0)?, row.opt_text(1)?.unwrap_or_default())),
        )
        .await?;
    Ok(match failed {
        Some((leg, reason)) => TargetState::Failed { leg, reason },
        None => TargetState::None,
    })
}

impl LocalDb {
    pub async fn list_publications(
        &self,
        project_id: &str,
        limit: Option<usize>,
        offset: usize,
    ) -> DbResult<Vec<Publication>> {
        list(self, project_id, limit, offset).await
    }

    pub async fn get_publication(&self, id: &str) -> DbResult<Option<Publication>> {
        get(self, id).await
    }

    pub async fn publication_legs(&self, id: &str) -> DbResult<Vec<PublicationLeg>> {
        legs(self, id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::migrated_test_db;

    fn new(id: &str, at: i64, mode: &str) -> NewPublication {
        NewPublication {
            id: id.into(),
            project_id: "p".into(),
            kind: "executor".into(),
            commit: Some("a".repeat(40)),
            trigger: "manual".into(),
            requested_by: None,
            force_targets: vec![],
            tool: None,
            mode: mode.into(),
            live_targets: if mode == "live" {
                vec!["x86_64-unknown-linux-gnu".into()]
            } else {
                vec![]
            },
            created_at: at,
            act_id: None,
            version: None,
            start_key: None,
            channel: "stable".into(),
        }
    }

    const DESKTOP: &str = "desktopRelease";

    fn desktop(id: &str, at: i64, version: &str) -> NewPublication {
        NewPublication {
            kind: DESKTOP.into(),
            trigger: "accepted".into(),
            act_id: Some(format!("act-{id}")),
            version: Some(version.into()),
            live_targets: vec![],
            ..new(id, at, "live")
        }
    }

    #[tokio::test]
    async fn a_start_replaces_a_queued_one_and_queues_behind_a_running_one() {
        let db = migrated_test_db("publications-start").await;
        start(&db, new("one", 1, "shadow"), "x").await.unwrap();
        let second = start(&db, new("two", 2, "shadow"), "a newer start")
            .await
            .unwrap();
        assert_eq!(second.replaced.as_deref(), Some("one"));
        let one = get(&db, "one").await.unwrap().unwrap();
        assert_eq!(one.state, "settled");
        let claimed = claim_next(&db, "p", "executor").await.unwrap().unwrap();
        assert_eq!(
            (claimed.id.as_str(), claimed.state.as_str()),
            ("two", "running")
        );
        let third = start(&db, new("three", 3, "shadow"), "y").await.unwrap();
        assert!(
            third.replaced.is_none(),
            "a running publication is never replaced"
        );
        assert_eq!(get(&db, "two").await.unwrap().unwrap().state, "running");
        assert!(claim_next(&db, "p", "executor").await.unwrap().is_none());
        assert!(queued_lanes(&db).await.unwrap().is_empty());
        settle(&db, "two", "done", 4).await.unwrap();
        assert_eq!(
            queued_lanes(&db).await.unwrap(),
            vec![("p".to_string(), "executor".to_string())]
        );
        assert_eq!(
            claim_next(&db, "p", "executor").await.unwrap().unwrap().id,
            "three"
        );
        let recent: Vec<String> = list_recent(&db, 2)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect();
        assert_eq!(recent, ["three", "two"]);
    }

    #[tokio::test]
    async fn settled_rows_are_immutable() {
        let db = migrated_test_db("publications-immutable").await;
        start(&db, new("one", 1, "live"), "").await.unwrap();
        add_leg(&db, "one", "t", "build", 1, "live").await.unwrap();
        update_leg(
            &db,
            "one",
            "t",
            "build",
            LegUpdate {
                state: Some("deferred".into()),
                reason: Some("deferred: no eligible builder for t".into()),
                ended_at: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let moved = update_leg(
            &db,
            "one",
            "t",
            "build",
            LegUpdate {
                state: Some("running".into()),
                ..Default::default()
            },
        )
        .await;
        assert!(moved.unwrap_err().to_string().contains("immutable"));
        settle(&db, "one", "done", 3).await.unwrap();
        let raw = db
            .execute("UPDATE publications SET summary='x' WHERE id='one'", ())
            .await;
        assert!(raw.unwrap_err().to_string().contains("immutable"));
    }

    #[tokio::test]
    async fn a_shadow_publication_never_records_an_upload() {
        let db = migrated_test_db("publications-shadow").await;
        start(&db, new("s", 1, "shadow"), "").await.unwrap();
        add_leg(&db, "s", "t", "build", 1, "shadow").await.unwrap();
        let refused = update_leg(
            &db,
            "s",
            "t",
            "build",
            LegUpdate {
                artifact_location: Some("https://example.invalid/a".into()),
                ..Default::default()
            },
        )
        .await;
        assert!(refused.unwrap_err().to_string().contains("never uploads"));
        let reason_missing = update_leg(
            &db,
            "s",
            "t",
            "build",
            LegUpdate {
                state: Some("failed".into()),
                ended_at: Some(2),
                ..Default::default()
            },
        )
        .await;
        assert!(reason_missing.is_err(), "a failed leg names its reason");
    }

    fn forced(id: &str, at: i64, targets: &[&str]) -> NewPublication {
        NewPublication {
            force_targets: targets.iter().map(|t| t.to_string()).collect(),
            ..new(id, at, "shadow")
        }
    }

    fn tool_pin(id: &str, at: i64, tool: &str) -> NewPublication {
        NewPublication {
            kind: "toolPin".into(),
            tool: Some(tool.into()),
            ..new(id, at, "shadow")
        }
    }

    const X86: &str = "x86_64-unknown-linux-gnu";
    const ARM: &str = "aarch64-unknown-linux-gnu";

    /// A forced queued start replaced by unforced ones keeps its targets
    /// through every replacement, accumulating with any forced later, and each
    /// replaced row names where its targets went.
    #[tokio::test]
    async fn a_replaced_start_carries_its_forced_targets_forward() {
        let db = migrated_test_db("publications-carry").await;
        start(&db, forced("manual", 1, &[X86, ARM]), "")
            .await
            .unwrap();
        let merge = NewPublication {
            trigger: "merge".into(),
            ..new("merge", 2, "shadow")
        };
        let merge = start(&db, merge, "a newer merge start").await.unwrap();
        assert_eq!(merge.replaced.as_deref(), Some("manual"));
        assert_eq!(merge.publication.force_targets, [X86, ARM]);
        assert_eq!(merge.publication.trigger, "merge", "the new start's own");
        let summary = get(&db, "manual").await.unwrap().unwrap().summary.unwrap();
        assert!(summary.starts_with("replaced by merge before it ran: a newer merge start"));
        assert!(
            summary.contains(&format!(
                "its forced targets ({X86}, {ARM}) carry into merge"
            )),
            "{summary}"
        );
        let more = start(&db, forced("more", 3, &[ARM, "aarch64-apple-darwin"]), "")
            .await
            .unwrap();
        assert_eq!(
            more.publication.force_targets,
            [X86, ARM, "aarch64-apple-darwin"],
            "accumulated, deduplicated, first appearance first"
        );
        let all = start(&db, forced("all", 4, &[FORCE_ALL]), "")
            .await
            .unwrap();
        assert_eq!(all.publication.force_targets, [FORCE_ALL]);
        let after_all = start(&db, forced("after", 5, &[X86]), "").await.unwrap();
        assert_eq!(
            after_all.publication.force_targets,
            [FORCE_ALL],
            "all absorbs"
        );
        let queued: Vec<String> = list(&db, "p", None, 0)
            .await
            .unwrap()
            .into_iter()
            .filter(|row| row.state == "queued")
            .map(|row| row.id)
            .collect();
        assert_eq!(queued, ["after"]);
    }

    /// A start replaces only its own kind (and tool): a queued tool pin and a
    /// queued executor publication stand side by side, each in its own lane,
    /// so a running executor publication holds back no tool pin; a running
    /// row is never touched and its force is not carried.
    #[tokio::test]
    async fn a_start_replaces_only_its_own_kind_and_tool() {
        let db = migrated_test_db("publications-kind").await;
        start(&db, forced("running", 1, &[X86]), "").await.unwrap();
        claim_next(&db, "p", "executor").await.unwrap().unwrap();
        start(&db, tool_pin("codex", 2, "codex"), "").await.unwrap();
        let executor = start(&db, new("exec", 3, "shadow"), "").await.unwrap();
        assert!(executor.replaced.is_none(), "a tool pin is other work");
        assert!(
            executor.publication.force_targets.is_empty(),
            "a running row's force is its own"
        );
        let claude = start(&db, tool_pin("claude", 4, "claude"), "")
            .await
            .unwrap();
        assert!(claude.replaced.is_none(), "another tool is other work");
        let codex = start(&db, tool_pin("codex2", 5, "codex"), "")
            .await
            .unwrap();
        assert_eq!(codex.replaced.as_deref(), Some("codex"));
        let exec2 = start(&db, new("exec2", 6, "shadow"), "").await.unwrap();
        assert_eq!(exec2.replaced.as_deref(), Some("exec"));
        assert_eq!(get(&db, "running").await.unwrap().unwrap().state, "running");
        // Executor publications and tool pins share one lane: nothing of
        // either kind runs beside the running executor publication.
        assert!(claim_next(&db, "p", "executor").await.unwrap().is_none());
        assert!(claim_next(&db, "p", "toolPin").await.unwrap().is_none());
        settle(&db, "running", "done", 7).await.unwrap();
        let mut order = Vec::new();
        while let Some(row) = claim_next(&db, "p", "toolPin").await.unwrap() {
            assert!(
                claim_next(&db, "p", "executor").await.unwrap().is_none(),
                "one running in the shared lane"
            );
            order.push(row.id.clone());
            settle(&db, &row.id, "done", 8).await.unwrap();
        }
        assert_eq!(
            order,
            ["claude", "codex2", "exec2"],
            "oldest first across the shared lane"
        );
    }

    /// A queued tool pin waits behind a running executor publication, the
    /// two sharing a lane, while a desktop release runs beside both.
    #[tokio::test]
    async fn a_tool_pin_waits_behind_an_executor_publication_while_a_desktop_release_runs() {
        let db = migrated_test_db("publications-shared-lane").await;
        start(&db, new("exec", 1, "shadow"), "").await.unwrap();
        assert_eq!(
            claim_next(&db, "p", "executor").await.unwrap().unwrap().id,
            "exec"
        );
        start(&db, tool_pin("pin", 2, "codex"), "").await.unwrap();
        start(&db, desktop("d1", 3, "1.2.3"), "").await.unwrap();
        assert_eq!(
            queued_lanes(&db).await.unwrap(),
            vec![("p".to_string(), DESKTOP.to_string())],
            "the shared lane is busy; the desktop lane is free"
        );
        assert!(claim_next(&db, "p", "toolPin").await.unwrap().is_none());
        assert_eq!(
            claim_next(&db, "p", DESKTOP).await.unwrap().unwrap().id,
            "d1",
            "a desktop release runs beside the executor publication"
        );
        settle(&db, "exec", "done", 4).await.unwrap();
        assert_eq!(
            queued_lanes(&db).await.unwrap(),
            vec![("p".to_string(), "toolPin".to_string())]
        );
        assert_eq!(
            claim_next(&db, "p", "toolPin").await.unwrap().unwrap().id,
            "pin"
        );
        assert_eq!(get(&db, "d1").await.unwrap().unwrap().state, "running");
    }

    /// A merge-started executor publication neither replaces nor queues
    /// behind a running desktop release, which runs in its own lane, while a
    /// second desktop release queues behind the first.
    #[tokio::test]
    async fn a_running_desktop_release_holds_back_only_desktop_releases() {
        let db = migrated_test_db("publications-desktop-lane").await;
        start(&db, desktop("d1", 1, "1.2.3"), "").await.unwrap();
        assert_eq!(
            claim_next(&db, "p", DESKTOP).await.unwrap().unwrap().id,
            "d1"
        );
        let merge = start(
            &db,
            NewPublication {
                trigger: "merge".into(),
                ..new("merge", 2, "live")
            },
            "a newer merge start",
        )
        .await
        .unwrap();
        assert!(merge.replaced.is_none(), "a desktop release is other work");
        assert_eq!(
            queued_lanes(&db).await.unwrap(),
            vec![("p".to_string(), "executor".to_string())]
        );
        assert_eq!(
            claim_next(&db, "p", "executor").await.unwrap().unwrap().id,
            "merge",
            "an executor publication does not queue behind a desktop release"
        );
        let second = start(&db, desktop("d2", 3, "1.2.4"), "").await.unwrap();
        assert!(
            second.replaced.is_none(),
            "a running release is never replaced"
        );
        assert!(claim_next(&db, "p", DESKTOP).await.unwrap().is_none());
        assert!(queued_lanes(&db).await.unwrap().is_empty());
        let first = get(&db, "d1").await.unwrap().unwrap();
        assert_eq!(
            (
                first.state.as_str(),
                first.act_id.as_deref(),
                first.version.as_deref()
            ),
            ("running", Some("act-d1"), Some("1.2.3"))
        );
        settle(&db, "d1", "released", 4).await.unwrap();
        assert_eq!(
            queued_lanes(&db).await.unwrap(),
            vec![("p".to_string(), DESKTOP.to_string())]
        );
        let next = claim_next(&db, "p", DESKTOP).await.unwrap().unwrap();
        assert_eq!(
            (next.id.as_str(), next.version.as_deref()),
            ("d2", Some("1.2.4"))
        );
        assert_eq!(get(&db, "merge").await.unwrap().unwrap().state, "running");
    }

    /// A desktop release is bound to an accepting act and a version, and
    /// starts only from an acceptance; the schema refuses one without them.
    #[tokio::test]
    async fn a_desktop_release_without_its_act_version_or_acceptance_is_refused() {
        let db = migrated_test_db("publications-desktop-check").await;
        let refusals = [
            NewPublication {
                act_id: None,
                ..desktop("no-act", 1, "1.2.3")
            },
            NewPublication {
                version: None,
                ..desktop("no-version", 2, "1.2.3")
            },
            NewPublication {
                trigger: "manual".into(),
                ..desktop("manual", 3, "1.2.3")
            },
        ];
        for refused in refusals {
            let id = refused.id.clone();
            let error = start(&db, refused, "").await.unwrap_err();
            assert!(error.to_string().contains("CHECK"), "{id}: {error}");
            assert!(get(&db, &id).await.unwrap().is_none());
        }
        let ok = start(&db, desktop("ok", 4, "1.2.3"), "").await.unwrap();
        assert_eq!(ok.publication.trigger, "accepted");
        add_leg(&db, "ok", "all", "tag", 1, "live").await.unwrap();
        add_leg(&db, "ok", "all", "mirror", 2, "live")
            .await
            .unwrap();
        let raw = db
            .execute("UPDATE publications SET version='9.9.9' WHERE id='ok'", ())
            .await;
        assert!(raw.unwrap_err().to_string().contains("immutable"));
    }

    /// A stable desktop release is plain X.Y.Z, only a desktop release has a
    /// dev channel, and the channel is part of a publication's identity.
    #[tokio::test]
    async fn the_dev_channel_carries_prereleases_and_stable_never_does() {
        let db = migrated_test_db("publications-channel").await;
        let stable_prerelease = desktop("stable-pre", 1, "1.2.4-dev.7");
        let error = start(&db, stable_prerelease, "").await.unwrap_err();
        assert!(error.to_string().contains("plain X.Y.Z"), "{error}");
        let dev_executor = NewPublication {
            channel: "dev".into(),
            ..new("dev-executor", 2, "shadow")
        };
        let error = start(&db, dev_executor, "").await.unwrap_err();
        assert!(error.to_string().contains("dev channel"), "{error}");
        let dev = NewPublication {
            channel: "dev".into(),
            ..desktop("dev", 3, "1.2.4-dev.7")
        };
        let started = start(&db, dev, "").await.unwrap();
        assert_eq!(started.publication.channel, "dev");
        assert_eq!(started.publication.version.as_deref(), Some("1.2.4-dev.7"));
        let raw = db
            .execute(
                "UPDATE publications SET channel='stable' WHERE id='dev'",
                (),
            )
            .await;
        assert!(raw.unwrap_err().to_string().contains("immutable"));
        // The lag backstop reads stable releases only.
        assert_eq!(
            version_release_state(&db, "p", "1.2.4-dev.7")
                .await
                .unwrap(),
            (false, false)
        );
    }

    /// The rebuild carries every publication and leg across unchanged, with
    /// no act or version, and keeps the triggers that guard them.
    #[tokio::test]
    async fn the_desktop_release_rebuild_keeps_every_row_and_trigger() {
        use crate::storage::{MigrationRunner, TURSO_MIGRATIONS};
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open(temp.path().join("migration.db"))
            .await
            .unwrap();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|m| m.name() == "publications_desktop_release")
            .unwrap();
        let prior = TURSO_MIGRATIONS
            .iter()
            .filter(|m| m.version() < migration.version())
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(prior).run(&db).await.unwrap();
        db.execute_batch(
            "INSERT INTO publications (id,project_id,kind,\"commit\",protocol,trigger,requested_by,force_targets_json,tool,plan_json,mode,state,summary,created_at,ended_at,live_targets_json)
               VALUES ('old','p','executor','c',171,'merge','op','[\"x\"]',NULL,'{\"protocolVersion\":171}','live','settled','done',1,2,'[\"x\"]');
             INSERT INTO publications (id,project_id,kind,trigger,tool,mode,state,created_at)
               VALUES ('pin','p','toolPin','manual','codex','shadow','running',3);
             INSERT INTO publication_legs (publication_id,target,leg,seq,builder,builder_kind,state,reason,started_at,ended_at,assets_json,artifact_location,log_ref,request_id,mode)
               VALUES ('old','x','publish',2,'cairn-publish','fleet','succeeded',NULL,1,2,'[]','https://example.invalid/x','log','req','live');
             INSERT INTO publication_legs (publication_id,target,leg,seq,builder_kind,state,mode)
               VALUES ('pin','codex','verify',0,'fleet','running','shadow');",
        )
        .await
        .unwrap();
        // The columns the rows had before the rebuild, read raw: the ledger's
        // own reads name act_id and version, which do not exist yet.
        const OLD_COLUMNS: &str = "id,project_id,kind,\"commit\",protocol,trigger,requested_by,force_targets_json,tool,plan_json,mode,state,summary,created_at,ended_at,live_targets_json";
        async fn raw(db: &LocalDb) -> DbResult<Vec<Vec<String>>> {
            db.query_all(
                format!("SELECT {OLD_COLUMNS} FROM publications ORDER BY id"),
                (),
                |row| {
                    (0..16)
                        .map(|i| Ok(format!("{:?}", row.get_value(i)?)))
                        .collect::<DbResult<Vec<_>>>()
                },
            )
            .await
        }
        let before = (
            raw(&db).await.unwrap(),
            legs(&db, "old").await.unwrap(),
            legs(&db, "pin").await.unwrap(),
        );
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();
        let after = (
            raw(&db).await.unwrap(),
            legs(&db, "old").await.unwrap(),
            legs(&db, "pin").await.unwrap(),
        );
        assert_eq!(before, after);
        assert_eq!(after.0.len(), 2);
        // The ledger's own reads name every later column, so migrate on.
        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();
        let rows = list(&db, "p", None, 0).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows
            .iter()
            .all(|row| row.act_id.is_none() && row.version.is_none()));
        for (sql, refusal) in [
            ("UPDATE publications SET summary='x' WHERE id='old'", "immutable"),
            ("UPDATE publications SET tool='claude' WHERE id='pin'", "immutable"),
            (
                "UPDATE publication_legs SET state='queued' WHERE publication_id='old'",
                "immutable",
            ),
            (
                "UPDATE publication_legs SET artifact_location='https://example.invalid/y' WHERE publication_id='pin'",
                "never uploads",
            ),
        ] {
            let error = db.execute(sql, ()).await.unwrap_err();
            assert!(error.to_string().contains(refusal), "{sql}: {error}");
        }
    }

    /// A publication interrupted mid-run is settled naming its re-queue, which
    /// keeps its kind, tool and forced targets and unions with what is queued;
    /// one that settled normally is not interrupted and is not re-queued.
    #[tokio::test]
    async fn an_interrupted_publication_is_requeued_with_its_force_and_kind() {
        let db = migrated_test_db("publications-requeue").await;
        start(&db, forced("done", 1, &[X86]), "").await.unwrap();
        claim_next(&db, "p", "executor").await.unwrap().unwrap();
        settle(&db, "done", "live publication of 1 target(s)", 2)
            .await
            .unwrap();
        start(&db, forced("cut", 3, &[X86, ARM]), "").await.unwrap();
        claim_next(&db, "p", "executor").await.unwrap().unwrap();
        add_leg(&db, "cut", X86, "build", 1, "shadow")
            .await
            .unwrap();
        start(&db, forced("waiting", 4, &["aarch64-apple-darwin"]), "")
            .await
            .unwrap();
        let found: Vec<String> = interrupted(&db)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect();
        assert_eq!(found, ["cut"], "a normally settled row is not interrupted");
        let requeued = requeue_interrupted(
            &db,
            "cut",
            NewPublication {
                trigger: "merge".into(),
                ..forced("again", 9, &[X86, ARM])
            },
            9,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(requeued.replaced.as_deref(), Some("waiting"));
        assert_eq!(
            (
                requeued.publication.kind.as_str(),
                requeued.publication.state.as_str()
            ),
            ("executor", "queued")
        );
        assert_eq!(
            requeued.publication.force_targets,
            ["aarch64-apple-darwin", X86, ARM]
        );
        let cut = get(&db, "cut").await.unwrap().unwrap();
        assert_eq!(cut.state, "settled");
        assert_eq!(
            cut.summary.as_deref(),
            Some("runner restarted mid-leg; re-queued as again")
        );
        assert_eq!(legs(&db, "cut").await.unwrap()[0].state, "failed");
        assert!(interrupted(&db).await.unwrap().is_empty());
        assert!(
            requeue_interrupted(&db, "cut", forced("twice", 10, &[]), 10)
                .await
                .unwrap()
                .is_none(),
            "a settled row is never re-queued"
        );
        assert!(get(&db, "twice").await.unwrap().is_none());
        start(&db, tool_pin("pin", 11, "codex"), "").await.unwrap();
        assert_eq!(
            claim_next(&db, "p", "executor").await.unwrap().unwrap().id,
            "again"
        );
        let pin = requeue_interrupted(&db, "again", tool_pin("pin2", 12, "codex"), 12)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pin.replaced.as_deref(), Some("pin"));
        assert_eq!(pin.publication.tool.as_deref(), Some("codex"));
    }

    #[tokio::test]
    async fn boot_fails_a_running_leg_and_settles_its_publication() {
        let db = migrated_test_db("publications-boot").await;
        start(&db, new("r", 1, "shadow"), "").await.unwrap();
        claim_next(&db, "p", "executor").await.unwrap();
        add_leg(&db, "r", "all", "plan", 0, "shadow").await.unwrap();
        add_leg(&db, "r", "t", "build", 1, "shadow").await.unwrap();
        update_leg(
            &db,
            "r",
            "all",
            "plan",
            LegUpdate {
                state: Some("running".into()),
                started_at: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(interrupted(&db).await.unwrap()[0].id, "r");
        settle_interrupted(&db, "r", 9).await.unwrap();
        let legs = legs(&db, "r").await.unwrap();
        assert_eq!(legs[0].state, "failed");
        assert_eq!(legs[0].reason.as_deref(), Some(RESTARTED_MID_LEG));
        assert_eq!(legs[1].state, "failed");
        let row = get(&db, "r").await.unwrap().unwrap();
        assert_eq!((row.state.as_str(), row.ended_at), ("settled", Some(9)));
    }

    #[tokio::test]
    async fn target_state_reads_live_in_flight_failed_and_none() {
        let db = migrated_test_db("publications-target").await;
        let t = "x86_64-unknown-linux-gnu";
        assert_eq!(target_state(&db, 7, t).await.unwrap(), TargetState::None);
        start(&db, new("a", 1, "live"), "").await.unwrap();
        assert_eq!(
            target_state(&db, 7, t).await.unwrap(),
            TargetState::InFlight
        );
        record_plan(&db, "a", None, Some(7), None).await.unwrap();
        add_leg(&db, "a", t, "publish", 3, "live").await.unwrap();
        assert_eq!(
            target_state(&db, 7, t).await.unwrap(),
            TargetState::InFlight
        );
        update_leg(
            &db,
            "a",
            t,
            "publish",
            LegUpdate {
                state: Some("failed".into()),
                reason: Some("upload refused".into()),
                ended_at: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        settle(&db, "a", "failed", 3).await.unwrap();
        assert_eq!(
            target_state(&db, 7, t).await.unwrap(),
            TargetState::Failed {
                leg: "publish".into(),
                reason: "upload refused".into()
            }
        );
        start(&db, new("b", 4, "live"), "").await.unwrap();
        record_plan(&db, "b", None, Some(7), None).await.unwrap();
        add_leg(&db, "b", t, "publish", 3, "live").await.unwrap();
        update_leg(
            &db,
            "b",
            t,
            "publish",
            LegUpdate {
                state: Some("succeeded".into()),
                ended_at: Some(5),
                artifact_location: Some("https://example.invalid/v7".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(target_state(&db, 7, t).await.unwrap(), TargetState::Live);
        assert_eq!(target_state(&db, 8, t).await.unwrap(), TargetState::None);
    }

    /// The never-uploads rule follows the leg: in a live publication a shadow
    /// leg still refuses an artifact location and a live one records it, a
    /// leg's mode never changes, and only a live publish reads as live.
    #[tokio::test]
    async fn a_shadow_leg_never_uploads_even_inside_a_live_publication() {
        let db = migrated_test_db("publications-leg-mode").await;
        let (live, shadow) = ("x86_64-unknown-linux-gnu", "aarch64-apple-darwin");
        start(&db, new("m", 1, "live"), "").await.unwrap();
        record_plan(&db, "m", None, Some(7), None).await.unwrap();
        add_leg(&db, "m", live, "publish", 1, "live").await.unwrap();
        add_leg(&db, "m", shadow, "publish", 2, "shadow")
            .await
            .unwrap();
        let uploaded = |target: &'static str| LegUpdate {
            state: Some("succeeded".into()),
            ended_at: Some(2),
            artifact_location: Some(format!("https://example.invalid/{target}")),
            ..Default::default()
        };
        let refused = update_leg(&db, "m", shadow, "publish", uploaded(shadow)).await;
        assert!(refused.unwrap_err().to_string().contains("never uploads"));
        let flipped = db
            .execute(
                "UPDATE publication_legs SET mode='live' WHERE publication_id='m' AND target=?1",
                (shadow.to_string(),),
            )
            .await;
        assert!(flipped.unwrap_err().to_string().contains("immutable"));
        update_leg(
            &db,
            "m",
            shadow,
            "publish",
            LegUpdate {
                state: Some("succeeded".into()),
                ended_at: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            target_state(&db, 7, shadow).await.unwrap(),
            TargetState::None,
            "a shadow publish that succeeded uploaded nothing"
        );
        update_leg(&db, "m", live, "publish", uploaded(live))
            .await
            .unwrap();
        assert_eq!(target_state(&db, 7, live).await.unwrap(), TargetState::Live);
        let row = get(&db, "m").await.unwrap().unwrap();
        assert_eq!(row.live_targets, [live]);
        let legs = legs(&db, "m").await.unwrap();
        assert_eq!(
            legs.iter().map(|leg| leg.mode.as_str()).collect::<Vec<_>>(),
            ["live", "shadow"]
        );
        let renamed = db
            .execute(
                "UPDATE publications SET live_targets_json='[]' WHERE id='m'",
                (),
            )
            .await;
        assert!(renamed.unwrap_err().to_string().contains("immutable"));
    }
}
