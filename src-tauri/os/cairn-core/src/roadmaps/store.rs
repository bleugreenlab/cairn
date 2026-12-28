use std::collections::HashMap;

use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use cairn_domain::roadmap::{slice_states, RoadmapProgress, RoadmapStatus, SliceFacts, SliceState};
use cairn_domain::IssueStatus;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadRef {
    pub id: String,
    pub name: String,
    pub uri: String,
    pub active: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SliceIssue {
    pub id: String,
    pub uri: String,
    pub number: i32,
    pub title: String,
    pub status: IssueStatus,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Slice {
    pub id: String,
    pub slug: String,
    pub title: String,
    pub description: String,
    pub owner: ThreadRef,
    pub seq: i64,
    pub dropped: bool,
    pub dropped_reason: Option<String>,
    pub ready_since: Option<i64>,
    pub ready_notified_at: Option<i64>,
    pub owner_stalled_at: Option<i64>,
    pub lead_escalated_at: Option<i64>,
    pub upstream: Vec<usize>,
    pub issues: Vec<SliceIssue>,
    pub state: SliceState,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Roadmap {
    pub id: String,
    pub project_id: String,
    pub project_key: String,
    pub slug: String,
    pub title: String,
    pub goal: String,
    pub lead: ThreadRef,
    pub status: RoadmapStatus,
    pub idle_after_seconds: i64,
    pub created_at: i64,
    pub updated_at: i64,
    pub ended_at: Option<i64>,
    pub completion_notified_at: Option<i64>,
    pub slices: Vec<Slice>,
}

impl Roadmap {
    pub fn uri(&self) -> String {
        cairn_uri::build_project_roadmap_uri(&self.project_key, &self.slug)
    }

    pub fn progress(&self) -> RoadmapProgress {
        let states: Vec<SliceState> = self.slices.iter().map(|slice| slice.state).collect();
        RoadmapProgress::of(&states)
    }

    pub fn upstream_slugs(&self, slice: &Slice) -> Vec<&str> {
        slice
            .upstream
            .iter()
            .map(|index| self.slices[*index].slug.as_str())
            .collect()
    }
}

async fn thread_refs_conn(
    conn: &TrackedConnection,
    ids: impl IntoIterator<Item = String>,
) -> DbResult<HashMap<String, ThreadRef>> {
    let mut threads = HashMap::new();
    for id in ids {
        if threads.contains_key(&id) {
            continue;
        }
        let (project, home) = cairn_db::lineage::home_for_thread_conn(conn, &id)
            .await?
            .ok_or_else(|| DbError::internal("a roadmap names a thread that does not exist"))?;
        let active = cairn_db::lineage::thread_status_conn(conn, &id)
            .await?
            .is_some_and(|status| status.is_active());
        threads.insert(
            id.clone(),
            ThreadRef {
                id,
                name: home.path(),
                uri: cairn_uri::build_thread_uri(&project, &home),
                active,
            },
        );
    }
    Ok(threads)
}

pub(super) async fn load_conn(conn: &TrackedConnection, id: &str) -> DbResult<Option<Roadmap>> {
    let mut rows = conn
        .query(
            "SELECT r.project_id, p.key, r.slug, r.title, r.goal, r.lead_thread_id, r.status,
                    r.idle_after_seconds, r.created_at, r.updated_at, r.ended_at,
                    r.completion_notified_at
               FROM roadmaps r JOIN projects p ON p.id = r.project_id
              WHERE r.id = ?1",
            params![id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let lead_id = row.text(5)?;
    let mut roadmap = Roadmap {
        id: id.to_string(),
        project_id: row.text(0)?,
        project_key: row.text(1)?,
        slug: row.text(2)?,
        title: row.text(3)?,
        goal: row.text(4)?,
        lead: ThreadRef {
            id: lead_id.clone(),
            name: String::new(),
            uri: String::new(),
            active: false,
        },
        status: RoadmapStatus::parse(&row.text(6)?).map_err(DbError::Row)?,
        idle_after_seconds: row.i64(7)?,
        created_at: row.i64(8)?,
        updated_at: row.i64(9)?,
        ended_at: row.opt_i64(10)?,
        completion_notified_at: row.opt_i64(11)?,
        slices: Vec::new(),
    };
    drop(rows);

    let mut owners = Vec::new();
    let mut rows = conn
        .query(
            "SELECT id, slug, title, description, owner_thread_id, seq, dropped, dropped_reason,
                    ready_since, ready_notified_at, owner_stalled_at, lead_escalated_at
               FROM roadmap_slices WHERE roadmap_id = ?1 ORDER BY seq, slug",
            params![id],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        owners.push(row.text(4)?);
        roadmap.slices.push(Slice {
            id: row.text(0)?,
            slug: row.text(1)?,
            title: row.text(2)?,
            description: row.text(3)?,
            owner: roadmap.lead.clone(),
            seq: row.i64(5)?,
            dropped: row.i64(6)? != 0,
            dropped_reason: row.opt_text(7)?,
            ready_since: row.opt_i64(8)?,
            ready_notified_at: row.opt_i64(9)?,
            owner_stalled_at: row.opt_i64(10)?,
            lead_escalated_at: row.opt_i64(11)?,
            upstream: Vec::new(),
            issues: Vec::new(),
            state: SliceState::Ready,
        });
    }
    drop(rows);

    let threads = thread_refs_conn(
        conn,
        std::iter::once(lead_id.clone()).chain(owners.iter().cloned()),
    )
    .await?;
    roadmap.lead = threads[&lead_id].clone();
    for (slice, owner) in roadmap.slices.iter_mut().zip(&owners) {
        slice.owner = threads[owner].clone();
    }

    let index: HashMap<String, usize> = roadmap
        .slices
        .iter()
        .enumerate()
        .map(|(index, slice)| (slice.id.clone(), index))
        .collect();
    let at = |id: String| {
        index
            .get(&id)
            .copied()
            .ok_or_else(|| DbError::internal("a slice edge leaves its roadmap"))
    };
    // WHY: Turso keeps no statistics; CROSS JOIN holds the order that seeks from the slices.
    let mut rows = conn
        .query(
            "SELECT d.slice_id, d.depends_on_slice_id
               FROM roadmap_slices s
               CROSS JOIN roadmap_slice_dependencies d ON d.slice_id = s.id
              WHERE s.roadmap_id = ?1",
            params![id],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        let (slice, upstream) = (at(row.text(0)?)?, at(row.text(1)?)?);
        roadmap.slices[slice].upstream.push(upstream);
    }
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT a.slice_id, i.id, i.number, i.title, i.status
               FROM roadmap_slices s
               CROSS JOIN roadmap_slice_issues a ON a.slice_id = s.id
               CROSS JOIN issues i ON i.id = a.issue_id
              WHERE s.roadmap_id = ?1",
            params![id],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        let slice = at(row.text(0)?)?;
        let number = i32::try_from(row.i64(2)?)
            .map_err(|_| DbError::internal("an attached issue has an invalid number"))?;
        roadmap.slices[slice].issues.push(SliceIssue {
            id: row.text(1)?,
            uri: cairn_uri::build_issue_uri(&roadmap.project_key, number),
            number,
            title: row.text(3)?,
            status: match row.opt_text(4)? {
                Some(status) => status.parse().map_err(DbError::Row)?,
                None => IssueStatus::Backlog,
            },
        });
    }
    for slice in &mut roadmap.slices {
        slice.upstream.sort_unstable();
        slice.issues.sort_by_key(|issue| issue.number);
    }

    let facts: Vec<SliceFacts> = roadmap
        .slices
        .iter()
        .map(|slice| SliceFacts {
            dropped: slice.dropped,
            upstream: slice.upstream.clone(),
            issues: slice
                .issues
                .iter()
                .map(|issue| issue.status.clone())
                .collect(),
        })
        .collect();
    for (slice, state) in roadmap.slices.iter_mut().zip(slice_states(&facts)) {
        slice.state = state;
    }
    Ok(Some(roadmap))
}

pub(super) async fn id_by_slug_conn(
    conn: &TrackedConnection,
    project_id: &str,
    slug: &str,
) -> DbResult<Option<String>> {
    cairn_db::storage::address_lookup::ROADMAP_BY_SLUG
        .fetch_one(conn, (project_id, slug))
        .await?
        .map(|row| row.text(0))
        .transpose()
}

pub(super) async fn ids_conn(
    conn: &TrackedConnection,
    sql: &str,
    params: impl cairn_db::turso::IntoParams,
) -> DbResult<Vec<String>> {
    let mut rows = conn.query(sql, params).await?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await? {
        ids.push(row.text(0)?);
    }
    Ok(ids)
}

pub async fn load_by_ids_conn(
    conn: &TrackedConnection,
    ids: Vec<String>,
) -> DbResult<Vec<Roadmap>> {
    let mut roadmaps = Vec::with_capacity(ids.len());
    for id in ids {
        roadmaps.extend(load_conn(conn, &id).await?);
    }
    Ok(roadmaps)
}

pub async fn load_by_slug(db: &LocalDb, project_id: &str, slug: &str) -> DbResult<Option<Roadmap>> {
    let (project_id, slug) = (project_id.to_string(), slug.to_string());
    db.read(move |conn| {
        let (project_id, slug) = (project_id.clone(), slug.clone());
        Box::pin(async move {
            match id_by_slug_conn(conn, &project_id, &slug).await? {
                Some(id) => load_conn(conn, &id).await,
                None => Ok(None),
            }
        })
    })
    .await
}

#[derive(Debug, Clone, Default)]
pub struct RoadmapFilter {
    pub status: Option<RoadmapStatus>,
    pub lead_thread_id: Option<String>,
    pub owner_thread_id: Option<String>,
    pub after: Option<String>,
    pub limit: usize,
}

pub async fn list(
    db: &LocalDb,
    project_id: &str,
    filter: RoadmapFilter,
) -> DbResult<(Vec<Roadmap>, bool)> {
    let project_id = project_id.to_string();
    db.read(move |conn| {
        let (project_id, filter) = (project_id.clone(), filter.clone());
        Box::pin(async move {
            let mut ids = ids_conn(
                conn,
                "SELECT r.id FROM roadmaps r
                  WHERE r.project_id = ?1
                    AND (?2 IS NULL OR r.status = ?2)
                    AND (?3 IS NULL OR r.lead_thread_id = ?3)
                    AND (?4 IS NULL OR EXISTS (
                          SELECT 1 FROM roadmap_slices s
                           WHERE s.roadmap_id = r.id AND s.owner_thread_id = ?4))
                    AND (?5 IS NULL OR r.slug > ?5)
                  ORDER BY r.slug LIMIT ?6",
                params![
                    project_id,
                    filter.status.map(RoadmapStatus::as_str),
                    filter.lead_thread_id,
                    filter.owner_thread_id,
                    filter.after,
                    filter.limit as i64 + 1
                ],
            )
            .await?;
            let more = ids.len() > filter.limit;
            ids.truncate(filter.limit);
            Ok((load_by_ids_conn(conn, ids).await?, more))
        })
    })
    .await
}

pub async fn load_for_thread(db: &LocalDb, thread_id: &str) -> DbResult<Vec<Roadmap>> {
    let thread_id = thread_id.to_string();
    db.read(move |conn| {
        let thread_id = thread_id.clone();
        Box::pin(async move {
            let mut ids = ids_conn(
                conn,
                "SELECT id FROM roadmaps WHERE lead_thread_id = ?1 AND +status = 'active'",
                params![thread_id.as_str()],
            )
            .await?;
            ids.extend(
                ids_conn(
                    conn,
                    "SELECT DISTINCT s.roadmap_id FROM roadmap_slices s
                       CROSS JOIN roadmaps r ON r.id = s.roadmap_id
                      WHERE s.owner_thread_id = ?1 AND r.status = 'active'",
                    params![thread_id.as_str()],
                )
                .await?,
            );
            ids.sort();
            ids.dedup();
            let mut roadmaps = load_by_ids_conn(conn, ids).await?;
            roadmaps.sort_by(|a, b| a.slug.cmp(&b.slug));
            Ok(roadmaps)
        })
    })
    .await
}
