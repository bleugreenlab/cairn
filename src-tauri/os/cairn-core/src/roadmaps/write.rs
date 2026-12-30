use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use cairn_domain::roadmap::dependency_cycle;
use cairn_uri::CairnResource;

use super::evaluate::{announce, clear_episode_conn, settle_conn, wake_key, Nudge};
use super::payload::DEFAULT_IDLE_SECONDS;
use super::store::{id_by_slug_conn, ids_conn, load_conn, Roadmap};
use super::{Actor, RoadmapPatch, RoadmapSpec, RoadmapStatus, SliceSpec};
use crate::orchestrator::Orchestrator;
use cairn_attention::wakes::metrics::deliver_to_thread_conn;

const MAX_SLICES: usize = 100;
const MAX_SLICE_ISSUES: usize = 50;

#[derive(Clone)]
enum Edit {
    Create(RoadmapSpec),
    Patch { slug: String, patch: RoadmapPatch },
}

struct Scope<'a> {
    conn: &'a TrackedConnection,
    project_id: &'a str,
    project_key: &'a str,
    now: i64,
}

fn refused<T>(why: impl Into<String>) -> DbResult<T> {
    Err(DbError::Internal(why.into()))
}

impl Scope<'_> {
    async fn active_thread(&self, raw: &str, role: &str) -> DbResult<String> {
        let named = if raw.contains("://") {
            cairn_uri::parse_uri(raw)
                .as_ref()
                .and_then(cairn_uri::thread_root)
        } else {
            cairn_uri::parse_thread_mention(&format!("{}/{raw}", self.project_key))
        };
        let Some((project, home)) = named else {
            return refused(format!(
                "{role} `{raw}` is not a thread address; write cairn://p/{}/t/<thread>",
                self.project_key
            ));
        };
        if cairn_uri::canonical_project(&project) != cairn_uri::canonical_project(self.project_key)
        {
            return refused(format!(
                "{role} {raw} is a thread of another project; a roadmap's threads are threads of {}",
                self.project_key
            ));
        }
        let Some(id) = cairn_db::lineage::thread_id_for_home_in_project_conn(
            self.conn,
            self.project_id,
            &home,
        )
        .await?
        else {
            return refused(format!("{role} {raw} names no thread"));
        };
        let active = cairn_db::lineage::thread_status_conn(self.conn, &id)
            .await?
            .is_some_and(|status| status.is_active());
        if !active {
            return refused(format!("{role} {raw} is closed; name an active thread"));
        }
        Ok(id)
    }

    async fn issue(&self, raw: &str) -> DbResult<String> {
        let Some(CairnResource::Issue { project, number }) = cairn_uri::parse_uri(raw) else {
            return refused(format!(
                "`{raw}` is not an issue address; write cairn://p/{}/<number>",
                self.project_key
            ));
        };
        if cairn_uri::canonical_project(&project) != cairn_uri::canonical_project(self.project_key)
        {
            return refused(format!(
                "{raw} is an issue of another project; a slice holds issues of {}",
                self.project_key
            ));
        }
        match cairn_db::storage::address_lookup::ISSUE_BY_NUMBER
            .fetch_one(self.conn, (self.project_id, i64::from(number)))
            .await?
        {
            Some(row) => row.text(0),
            None => refused(format!("{raw} names no issue")),
        }
    }

    async fn apply_slices(&self, roadmap_id: &str, specs: &[SliceSpec]) -> DbResult<()> {
        let mut known = HashMap::new();
        let mut next_seq = 1_i64;
        let mut rows = self
            .conn
            .query(
                "SELECT slug, id, owner_thread_id, seq FROM roadmap_slices WHERE roadmap_id = ?1",
                params![roadmap_id],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            next_seq = next_seq.max(row.i64(3)?.saturating_add(1));
            known.insert(row.text(0)?, (row.text(1)?, row.text(2)?));
        }
        drop(rows);
        for spec in specs {
            let owner = match &spec.owner {
                Some(owner) => Some(
                    self.active_thread(owner, &format!("slice `{}` owner", spec.slug))
                        .await?,
                ),
                None => None,
            };
            match known.get(&spec.slug) {
                Some((id, current)) => {
                    if !spec.issues.is_empty() {
                        return refused(format!(
                            "slice `{}` exists; change its issues with attach and detach",
                            spec.slug
                        ));
                    }
                    self.conn
                        .execute(
                            "UPDATE roadmap_slices SET title = COALESCE(?1, title),
                                    description = COALESCE(?2, description),
                                    owner_thread_id = COALESCE(?3, owner_thread_id),
                                    seq = COALESCE(?4, seq), updated_at = ?5
                              WHERE id = ?6",
                            params![
                                spec.title.clone(),
                                spec.description.clone(),
                                owner.clone(),
                                spec.seq,
                                self.now,
                                id.as_str()
                            ],
                        )
                        .await?;
                    if owner.is_some_and(|owner| owner != *current) {
                        clear_episode_conn(self.conn, id).await?;
                    }
                }
                None => {
                    let (Some(title), Some(owner)) = (spec.title.clone(), owner) else {
                        return refused(format!(
                            "this roadmap has no slice `{}`; a new slice needs title and owner",
                            spec.slug
                        ));
                    };
                    if !spec.detach.is_empty() {
                        return refused(format!(
                            "slice `{}` is new; it has no issue to detach",
                            spec.slug
                        ));
                    }
                    let id = uuid::Uuid::new_v4().to_string();
                    let seq = spec.seq.unwrap_or(next_seq);
                    next_seq = next_seq.max(seq.saturating_add(1));
                    self.conn
                        .execute(
                            "INSERT INTO roadmap_slices(id, roadmap_id, slug, title, description,
                                    owner_thread_id, seq, created_at, updated_at)
                             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)",
                            params![
                                id.as_str(),
                                roadmap_id,
                                spec.slug.as_str(),
                                title,
                                spec.description.clone().unwrap_or_default(),
                                owner.as_str(),
                                seq,
                                self.now
                            ],
                        )
                        .await?;
                    known.insert(spec.slug.clone(), (id, owner));
                }
            }
        }
        if known.len() > MAX_SLICES {
            return refused(format!("a roadmap holds at most {MAX_SLICES} slices"));
        }
        for spec in specs {
            let id = &known[&spec.slug].0;
            if let Some(dropped) = spec.dropped {
                self.conn
                    .execute(
                        "UPDATE roadmap_slices SET dropped = ?1, dropped_reason = ?2 WHERE id = ?3",
                        params![i64::from(dropped), spec.reason.clone(), id.as_str()],
                    )
                    .await?;
            }
            if let Some(after) = &spec.after {
                self.set_upstream(&spec.slug, id, after, &known).await?;
            }
            self.set_issues(spec, id).await?;
        }
        Ok(())
    }

    async fn set_upstream(
        &self,
        slug: &str,
        id: &str,
        after: &[String],
        known: &HashMap<String, (String, String)>,
    ) -> DbResult<()> {
        self.conn
            .execute(
                "DELETE FROM roadmap_slice_dependencies WHERE slice_id = ?1",
                params![id],
            )
            .await?;
        for upstream in after {
            if upstream == slug {
                return refused(format!("slice `{slug}` cannot wait on itself"));
            }
            let Some((upstream_id, _)) = known.get(upstream) else {
                return refused(format!(
                    "slice `{slug}` waits on `{upstream}`, which is not a slice of this roadmap"
                ));
            };
            self.conn
                .execute(
                    "INSERT INTO roadmap_slice_dependencies(slice_id, depends_on_slice_id) VALUES(?1, ?2)",
                    params![id, upstream_id.as_str()],
                )
                .await?;
        }
        Ok(())
    }

    async fn set_issues(&self, spec: &SliceSpec, id: &str) -> DbResult<()> {
        for uri in &spec.detach {
            let issue = self.issue(uri).await?;
            let removed = self
                .conn
                .execute(
                    "DELETE FROM roadmap_slice_issues WHERE slice_id = ?1 AND issue_id = ?2",
                    params![id, issue],
                )
                .await?;
            if removed == 0 {
                return refused(format!("{uri} is not attached to slice `{}`", spec.slug));
            }
        }
        for uri in spec.issues.iter().chain(&spec.attach) {
            let issue = self.issue(uri).await?;
            self.conn
                .execute(
                    "INSERT INTO roadmap_slice_issues(slice_id, issue_id, attached_at)
                     VALUES(?1, ?2, ?3) ON CONFLICT(slice_id, issue_id) DO NOTHING",
                    params![id, issue, self.now],
                )
                .await?;
        }
        Ok(())
    }

    async fn create(&self, actor: &Actor, spec: &RoadmapSpec) -> DbResult<String> {
        let lead = match (&spec.lead, actor) {
            (Some(lead), _) => self.active_thread(lead, "lead").await?,
            (None, Actor::Thread { id, .. }) => {
                let active = cairn_db::lineage::thread_status_conn(self.conn, id)
                    .await?
                    .is_some_and(|status| status.is_active());
                if !active {
                    return refused("your thread is closed; name an active lead");
                }
                id.clone()
            }
            (None, Actor::Operator) => {
                return refused(format!(
                    "name the lead thread: lead:\"cairn://p/{}/t/<thread>\"",
                    self.project_key
                ))
            }
        };
        if id_by_slug_conn(self.conn, self.project_id, &spec.slug)
            .await?
            .is_some()
        {
            return refused(format!(
                "{} already exists; patch it, or choose another slug",
                cairn_uri::build_project_roadmap_uri(self.project_key, &spec.slug)
            ));
        }
        let id = uuid::Uuid::new_v4().to_string();
        self.conn
            .execute(
                "INSERT INTO roadmaps(id, project_id, slug, title, goal, lead_thread_id, status,
                        idle_after_seconds, created_at, updated_at)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, 'active', ?7, ?8, ?8)",
                params![
                    id.as_str(),
                    self.project_id,
                    spec.slug.as_str(),
                    spec.title.as_str(),
                    spec.goal.as_str(),
                    lead,
                    spec.idle_after_seconds.unwrap_or(DEFAULT_IDLE_SECONDS),
                    self.now
                ],
            )
            .await?;
        self.apply_slices(&id, &spec.slices).await?;
        self.checked(&id).await?;
        Ok(id)
    }

    async fn patch(
        &self,
        actor: &Actor,
        slug: &str,
        patch: &RoadmapPatch,
        nudges: &mut Vec<Nudge>,
    ) -> DbResult<String> {
        let uri = cairn_uri::build_project_roadmap_uri(self.project_key, slug);
        let Some(id) = id_by_slug_conn(self.conn, self.project_id, slug).await? else {
            return refused(format!("{uri} does not exist"));
        };
        // WHY: every edit writes the roadmap row first, so two edits that would each add half of
        // a dependency cycle conflict and the second one sees the first.
        self.conn
            .execute(
                "UPDATE roadmaps SET title = COALESCE(?1, title), goal = COALESCE(?2, goal),
                        idle_after_seconds = COALESCE(?3, idle_after_seconds), updated_at = ?4
                  WHERE id = ?5",
                params![
                    patch.title.clone(),
                    patch.goal.clone(),
                    patch.idle_after_seconds,
                    self.now,
                    id.as_str()
                ],
            )
            .await?;
        let before = self.checked(&id).await?;
        if let Some(expected) = patch.expected_status {
            let current =
                if before.status == RoadmapStatus::Active && before.progress().is_complete() {
                    RoadmapStatus::Done
                } else {
                    before.status
                };
            if current != expected {
                return refused(format!(
                    "This roadmap is {} now, so it was left as it is",
                    current.as_str()
                ));
            }
        }
        let status = patch.status.unwrap_or(before.status);
        if !patch.slices.is_empty() && status.is_ended() && before.status.is_ended() {
            return refused(format!(
                "{uri} is {}; patch status:\"active\" with the slices to reopen it",
                before.status.as_str()
            ));
        }
        if let Some(lead) = &patch.lead {
            let lead = self.active_thread(lead, "lead").await?;
            self.conn
                .execute(
                    "UPDATE roadmaps SET lead_thread_id = ?1 WHERE id = ?2",
                    params![lead, id.as_str()],
                )
                .await?;
        }
        self.apply_slices(&id, &patch.slices).await?;
        let after = self.checked(&id).await?;
        if status != before.status {
            self.change_status(
                actor,
                &before,
                &after,
                status,
                patch.reason.as_deref(),
                nudges,
            )
            .await?;
        }
        Ok(id)
    }

    async fn change_status(
        &self,
        actor: &Actor,
        before: &Roadmap,
        after: &Roadmap,
        status: RoadmapStatus,
        reason: Option<&str>,
        nudges: &mut Vec<Nudge>,
    ) -> DbResult<()> {
        let uri = after.uri();
        let progress = after.progress();
        if status == RoadmapStatus::Done && !progress.is_complete() {
            return refused(format!(
                "{uri} is not done: {}/{} slices have landed. It becomes done by itself when every slice that is not dropped lands; drop the slices you are cutting, or patch status:\"closed\" to end it unfinished",
                progress.done, progress.total
            ));
        }
        if status == RoadmapStatus::Active
            && before.status == RoadmapStatus::Done
            && progress.is_complete()
        {
            return refused(format!(
                "every slice of {uri} has landed; add or restore a slice in the same patch to reopen it"
            ));
        }
        // WHY: only the evaluator completes a roadmap, because it also records the notice owed to
        // the lead; a requested `done` is stored as active and settles in this same write.
        let stored = match status {
            RoadmapStatus::Done => RoadmapStatus::Active,
            other => other,
        };
        let ended = stored.is_ended().then_some(self.now);
        self.conn
            .execute(
                "UPDATE roadmaps SET status = ?1, ended_at = ?2, completion_notified_at = NULL
                  WHERE id = ?3",
                params![stored.as_str(), ended, after.id.as_str()],
            )
            .await?;
        let by_lead = matches!(actor, Actor::Thread { id, .. } if *id == before.lead.id);
        if by_lead || !matches!(status, RoadmapStatus::Paused | RoadmapStatus::Closed) {
            return Ok(());
        }
        let who = match actor {
            Actor::Operator => "The operator".to_string(),
            Actor::Thread { id, .. } => {
                if reason.is_none() {
                    return refused(format!(
                        "{} leads {uri}; say why you are changing it with reason:\"...\", which the lead is told",
                        before.lead.uri
                    ));
                }
                match cairn_db::lineage::home_for_thread_conn(self.conn, id).await? {
                    Some((project, home)) => cairn_uri::build_thread_uri(&project, &home),
                    None => "A thread".to_string(),
                }
            }
        };
        let verb = match status {
            RoadmapStatus::Paused => "paused",
            _ => "closed",
        };
        let why = reason.map_or(String::new(), |reason| format!(" Reason: {reason}"));
        nudges.extend(
            deliver_to_thread_conn(
                &crate::attention_host::CoreRecipients,
                self.conn,
                &before.lead.id,
                &format!(
                    "{who} {verb} the roadmap you lead: {} ({uri}).{why}",
                    after.title
                ),
                false,
                &wake_key(&after.id, verb),
            )
            .await?,
        );
        Ok(())
    }

    async fn checked(&self, id: &str) -> DbResult<Roadmap> {
        let roadmap = load_conn(self.conn, id)
            .await?
            .ok_or_else(|| DbError::internal("a roadmap vanished while it was written"))?;
        let upstream: Vec<Vec<usize>> = roadmap
            .slices
            .iter()
            .map(|slice| slice.upstream.clone())
            .collect();
        if let Some(cycle) = dependency_cycle(&upstream) {
            let chain = cycle
                .iter()
                .map(|index| format!("`{}`", roadmap.slices[*index].slug))
                .collect::<Vec<_>>()
                .join(" waits on ");
            return refused(format!("the slices would wait on each other: {chain}"));
        }
        if let Some(slice) = roadmap
            .slices
            .iter()
            .find(|slice| slice.issues.len() > MAX_SLICE_ISSUES)
        {
            return refused(format!(
                "slice `{}` holds at most {MAX_SLICE_ISSUES} issues",
                slice.slug
            ));
        }
        Ok(roadmap)
    }
}

#[derive(Clone)]
struct Written {
    roadmap: Roadmap,
    nudges: Vec<Nudge>,
}

async fn write_conn(scope: &Scope<'_>, actor: &Actor, edit: &Edit) -> DbResult<Written> {
    let mut nudges = Vec::new();
    let id = match edit {
        Edit::Create(spec) => scope.create(actor, spec).await?,
        Edit::Patch { slug, patch } => scope.patch(actor, slug, patch, &mut nudges).await?,
    };
    let acting = match actor {
        Actor::Operator => None,
        Actor::Thread { id, .. } => Some(id.as_str()),
    };
    let (roadmap, woken) = settle_conn(scope.conn, &id, scope.now, acting)
        .await?
        .ok_or_else(|| DbError::internal("a roadmap vanished while it was written"))?;
    nudges.extend(woken);
    Ok(Written { roadmap, nudges })
}

async fn commit(
    orch: &Orchestrator,
    project_key: &str,
    actor: &Actor,
    edit: Edit,
    dry_run: bool,
) -> Result<Roadmap, String> {
    let db: Arc<LocalDb> = orch.db.for_project(project_key).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&db, project_key).await?;
    let now = orch.services.clock.now();
    let preview: Arc<Mutex<Option<Written>>> = Arc::default();
    let (key, actor, slot) = (project_key.to_string(), actor.clone(), preview.clone());
    let result = db
        .write(move |conn| {
            let (project_id, key, actor, edit, slot) = (
                project_id.clone(),
                key.clone(),
                actor.clone(),
                edit.clone(),
                slot.clone(),
            );
            Box::pin(async move {
                let scope = Scope {
                    conn,
                    project_id: &project_id,
                    project_key: &key,
                    now,
                };
                let written = write_conn(&scope, &actor, &edit).await?;
                if dry_run {
                    *slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(written);
                    return refused("a preview is rolled back");
                }
                Ok(written)
            })
        })
        .await;
    if let Some(written) = preview
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
    {
        return Ok(written.roadmap);
    }
    let Written { roadmap, nudges } = result.map_err(|error| error.to_string())?;
    announce(orch, &roadmap.project_id, nudges);
    Ok(roadmap)
}

fn describe(roadmap: &Roadmap) -> String {
    let progress = roadmap.progress();
    let mut parts = vec![format!("{}/{} done", progress.done, progress.total)];
    for (count, name) in [
        (progress.in_progress, "in progress"),
        (progress.ready, "ready"),
        (progress.blocked, "blocked"),
        (progress.dropped, "dropped"),
    ] {
        if count > 0 {
            parts.push(format!("{count} {name}"));
        }
    }
    format!(
        "{}, led by {}: {} ({})",
        roadmap.uri(),
        roadmap.lead.name,
        roadmap.status.as_str(),
        parts.join(", ")
    )
}

pub async fn create(
    orch: &Orchestrator,
    project_key: &str,
    actor: &Actor,
    spec: RoadmapSpec,
    dry_run: bool,
) -> Result<String, String> {
    let roadmap = commit(orch, project_key, actor, Edit::Create(spec), dry_run).await?;
    let verb = if dry_run { "Would create" } else { "Created" };
    Ok(format!("{verb} {}", describe(&roadmap)))
}

pub async fn patch(
    orch: &Orchestrator,
    project_key: &str,
    slug: &str,
    actor: &Actor,
    patch: RoadmapPatch,
    dry_run: bool,
) -> Result<String, String> {
    let edit = Edit::Patch {
        slug: slug.to_string(),
        patch,
    };
    let roadmap = commit(orch, project_key, actor, edit, dry_run).await?;
    let verb = if dry_run { "Would update" } else { "Updated" };
    Ok(format!("{verb} {}", describe(&roadmap)))
}

pub(crate) async fn release_deleted_thread_conn(
    conn: &TrackedConnection,
    thread_id: &str,
    parent_thread_id: Option<&str>,
    deleted: &[String],
    now: i64,
) -> DbResult<()> {
    let gone = |id: &str| deleted.iter().any(|deleted| deleted == id);
    let led = ids_conn(
        conn,
        "SELECT id FROM roadmaps WHERE lead_thread_id = ?1",
        params![thread_id],
    )
    .await?;
    for id in led {
        let Some(roadmap) = load_conn(conn, &id).await? else {
            continue;
        };
        let heir = parent_thread_id
            .filter(|parent| !gone(parent))
            .map(str::to_string)
            .or_else(|| {
                roadmap
                    .slices
                    .iter()
                    .map(|slice| &slice.owner.id)
                    .find(|owner| !gone(owner))
                    .cloned()
            });
        match heir {
            Some(heir) => {
                conn.execute(
                    "UPDATE roadmaps SET lead_thread_id = ?1, updated_at = ?2 WHERE id = ?3",
                    params![heir, now, id.as_str()],
                )
                .await?;
            }
            None => {
                for table in ["roadmap_slice_dependencies", "roadmap_slice_issues"] {
                    conn.execute(
                        &format!(
                            "DELETE FROM {table} WHERE slice_id IN
                               (SELECT id FROM roadmap_slices WHERE roadmap_id = ?1)"
                        ),
                        params![id.as_str()],
                    )
                    .await?;
                }
                conn.execute(
                    "DELETE FROM roadmap_slices WHERE roadmap_id = ?1",
                    params![id.as_str()],
                )
                .await?;
                conn.execute("DELETE FROM roadmaps WHERE id = ?1", params![id.as_str()])
                    .await?;
            }
        }
    }
    conn.execute(
        "UPDATE roadmap_slices
            SET owner_thread_id = (SELECT r.lead_thread_id FROM roadmaps r
                                    WHERE r.id = roadmap_slices.roadmap_id),
                ready_since = NULL, ready_notified_at = NULL, owner_stalled_at = NULL,
                lead_escalated_at = NULL, updated_at = ?2
          WHERE owner_thread_id = ?1",
        params![thread_id, now],
    )
    .await?;
    Ok(())
}
