//! The resource-recall corpus, and the sweep that keeps it embedded.
//!
//! `resource_embeddings` holds one vector per resource, keyed by its canonical
//! URI. Each family has one producer that embeds it as it changes, and one
//! text builder here that producer and sweep share, so a re-embed writes
//! exactly the vector the producer would have:
//!
//! | Family | Producer | Rebuilt by |
//! |---|---|---|
//! | issue `cairn://p/K/N` | issue create and update (title or description) | this sweep |
//! | node or task artifact (latest version of each) | artifact write | this sweep |
//! | tenet `cairn://p/K/tenets/N` (approved) | the tenet evidence worker, lazily | this sweep |
//! | skill `cairn://skills/ID` | skill create and update (description) | this sweep, with consent |
//! | node summary (owner centroid) | the embed worker, from live events | live events only |
//!
//! A node summary is folded from event vectors that are discarded once
//! folded, so it cannot be rebuilt; after a model switch it regrows from the
//! node's next events and is not counted as progress.
//!
//! ## The sweep
//!
//! After a switch every vector is gone, and an idle install would otherwise
//! never get its corpus back: producers only fire on change. The sweep walks
//! the corpus kind by kind, prioritizing live then open issues, and embeds
//! whatever has no vector in the active space, plus stale issue text hashes for
//! live-execution issues only. It is resumable: a walk holds its position in memory,
//! each embedding call is persisted before the next is sent, and a failed
//! call leaves the walk where it was, so a failure costs one call. Once a
//! walk finishes it counts the corpus for status, and the next one starts
//! after `REWALK_SECS`, which catches anything a producer missed.
//!
//! It answers the same two questions the turn sweep does (see
//! [`super::turns::Scope`]): without consent only resources created at or
//! after this install's boundary are embedded, and skills, which carry no
//! timestamp, only with consent.
//!
//! A resource whose text is empty gets a `dims = 0` marker, model-independent
//! like a turn tombstone, so it is not reconsidered while it stays empty.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use cairn_db::turso::{params, Value};

use super::embedder::{Corpus, EmbedFailure, Embedded, Lane, Purpose, VectorKey};
use super::space::{Reconciled, ResourceProgress, SpaceKeeper, Trigger};
use super::turns::{gate_wait, install_boundary};
use super::{queries, vector};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

/// Resources considered per step.
const PAGE: usize = 64;
/// Ceiling on resources per embedding call.
const CHUNK: usize = 64;
/// Ceiling on characters per embedding call: the unit a failure costs.
const CHUNK_CHARS: usize = 48_000;
/// The wait once a walk has nothing left to do.
const IDLE_SECS: u64 = 60;
/// The wait between steps that embedded something, so a re-embed does not
/// monopolise the provider live embedding shares.
const BACKLOG_PAUSE_SECS: u64 = 2;
/// How long a finished walk stands before the corpus is walked again.
const REWALK_SECS: u64 = 1800;
/// The wait after a storage failure or an unreadable boundary.
const RETRY_SECS: u64 = 300;

/// One resource as it is embedded: where its vector is stored, and the text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceTarget {
    pub uri: String,
    pub text: String,
}

// ===== the one text and URI builder per kind =====

/// One shared issue vector for overlap retrieval and seed tenet relevance.
/// Keep the full description: only the embedding door applies an offer's cap.
pub fn issue_embed_text(title: &str, description: Option<&str>) -> String {
    crate::execution::placement::context::sanitize(&format!(
        "{title}\n{}",
        description.unwrap_or_default()
    ))
}

/// An artifact's vector lives at its producing job's home plus the name it is
/// stored under (its type when it was written through the generic alias).
pub fn artifact_embed_uri_at(home: &str, output_name: Option<&str>, artifact_type: &str) -> String {
    format!("{home}/{}", output_name.unwrap_or(artifact_type))
}

/// [`artifact_embed_uri_at`] from the job's home, when the job is addressable.
pub async fn artifact_embed_uri(
    db: &LocalDb,
    job_id: &str,
    output_name: Option<&str>,
    artifact_type: &str,
) -> DbResult<Option<String>> {
    Ok(cairn_core_base::jobs::queries::home_uri_for_job(db, job_id)
        .await?
        .map(|home| artifact_embed_uri_at(&home, output_name, artifact_type)))
}

/// An artifact embeds the prose fields its type carries; empty when none.
pub fn artifact_text(artifact_type: &str, data: &serde_json::Value) -> String {
    super::artifact_embed_text(artifact_type, data).unwrap_or_default()
}

/// A skill embeds its description.
pub fn skill_embed_text(description: &str) -> String {
    description.to_string()
}

/// A workspace skill's vector lives at `cairn://skills/{id}`.
pub fn skill_embed_target(skill_id: &str, description: &str) -> ResourceTarget {
    ResourceTarget {
        uri: cairn_uri::build_skill_uri(skill_id, &[]),
        text: skill_embed_text(description),
    }
}

// ===== where the corpus lives =====

/// What the sweep walks: the databases holding issues, artifacts and tenets,
/// and the skills on disk. The orchestrator in production.
#[async_trait]
pub trait ResourceSource: Send + Sync {
    /// The private database and every open team replica.
    async fn corpus_dbs(&self) -> Vec<Arc<LocalDb>>;
    /// Every workspace skill, as it is embedded.
    fn skills(&self) -> Vec<ResourceTarget>;
    /// Canonical issue ingress; the sweep never owns an issue provider call.
    fn issue_sender(&self) -> Option<super::worker::EmbedSender>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Issues,
    Artifacts,
    Tenets,
    Skills,
}

const KINDS: [Kind; 4] = [Kind::Issues, Kind::Artifacts, Kind::Tenets, Kind::Skills];

/// What remains of the current kind in the current database, newest first:
/// row ids still to be read, or targets already built.
enum Queue {
    Ids(VecDeque<String>),
    Targets(VecDeque<ResourceTarget>),
}

impl Queue {
    fn is_empty(&self) -> bool {
        match self {
            Self::Ids(ids) => ids.is_empty(),
            Self::Targets(targets) => targets.is_empty(),
        }
    }

    fn pop(&mut self, count: usize) {
        match self {
            Self::Ids(ids) => drop(ids.drain(..count.min(ids.len()))),
            Self::Targets(targets) => drop(targets.drain(..count.min(targets.len()))),
        }
    }
}

/// One walk over the corpus, in one space and one consent scope.
struct Walk {
    generation: u64,
    since: Option<i64>,
    dbs: Vec<Arc<LocalDb>>,
    db: usize,
    kind: usize,
    queue: Option<Queue>,
    /// Job homes already resolved this walk; many artifacts share a job.
    homes: HashMap<String, Option<String>>,
    tally: ResourceProgress,
    /// Live issue URIs read from the owning database for the current page.
    live_issues: HashSet<String>,
}

fn in_list(values: &[String]) -> (String, Vec<Value>) {
    let placeholders = (1..=values.len())
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let values = values.iter().map(|id| Value::Text(id.clone())).collect();
    (placeholders, values)
}

const LIVE_ISSUE_SQL: &str = concat!(
    "EXISTS (SELECT 1 FROM executions e WHERE e.issue_id = i.id AND ((",
    cairn_db::runnable_execution_status_sql!(),
    " AND ",
    cairn_db::live_execution_sql!(),
    ") OR (e.status = 'held' AND ",
    cairn_db::awaiting_release_sql!(),
    ")))"
);

impl Walk {
    fn new(generation: u64, since: Option<i64>, dbs: Vec<Arc<LocalDb>>) -> Self {
        Self {
            generation,
            since,
            dbs,
            db: 0,
            kind: 0,
            queue: None,
            homes: HashMap::new(),
            tally: ResourceProgress::default(),
            live_issues: HashSet::new(),
        }
    }

    /// The next page of targets and how many queue entries it consumed, or
    /// `None` once every kind of every database has been walked.
    async fn page(
        &mut self,
        source: &dyn ResourceSource,
    ) -> DbResult<Option<(Vec<ResourceTarget>, usize)>> {
        self.live_issues.clear();
        loop {
            if self.db >= self.dbs.len() {
                return Ok(None);
            }
            let db = self.dbs[self.db].clone();
            let kind = KINDS[self.kind];
            if self.queue.is_none() {
                self.queue = Some(self.load(&db, kind, source).await?);
            }
            if self.queue.as_ref().is_some_and(Queue::is_empty) {
                self.queue = None;
                self.kind += 1;
                if self.kind == KINDS.len() {
                    self.kind = 0;
                    self.db += 1;
                }
                continue;
            }
            let page = match self.queue.as_ref() {
                Some(Queue::Targets(targets)) => {
                    let page: Vec<ResourceTarget> = targets.iter().take(PAGE).cloned().collect();
                    let taken = page.len();
                    (page, taken)
                }
                Some(Queue::Ids(ids)) => {
                    let ids: Vec<String> = ids.iter().take(PAGE).cloned().collect();
                    let taken = ids.len();
                    (self.targets(&db, kind, &ids).await?, taken)
                }
                None => unreachable!("loaded above"),
            };
            return Ok(Some(page));
        }
    }

    /// Consume what the last page took.
    fn advance(&mut self, taken: usize) {
        if let Some(queue) = self.queue.as_mut() {
            queue.pop(taken);
        }
    }

    /// Everything of `kind` in `db` within the walk's scope, newest first.
    async fn load(
        &mut self,
        db: &LocalDb,
        kind: Kind,
        source: &dyn ResourceSource,
    ) -> DbResult<Queue> {
        let since = self.since.unwrap_or(i64::MIN);
        let ids = |row: &cairn_db::turso::Row| row.text(0);
        Ok(match kind {
            Kind::Issues => Queue::Ids(
                db.query_all(
                    format!(
                        "SELECT i.id FROM issues i WHERE i.created_at >= ?1 ORDER BY CASE WHEN {LIVE_ISSUE_SQL} THEN 0 WHEN i.status NOT IN ({}) THEN 1 ELSE 2 END, i.created_at DESC, i.id DESC",
                        cairn_db::resolved_issue_statuses_sql!(),
                    ),
                    params![since],
                    ids,
                )
                .await?
                .into(),
            ),
            Kind::Artifacts => Queue::Ids(latest_artifacts(db, since).await?.into()),
            Kind::Tenets => Queue::Targets(approved_tenets(db, self.since).await?.into()),
            // Skills are files, not rows: walked once, with the private
            // database, and only with consent, having no timestamp.
            Kind::Skills if self.db == 0 && self.since.is_none() => {
                Queue::Targets(source.skills().into())
            }
            Kind::Skills => Queue::Targets(VecDeque::new()),
        })
    }

    /// The targets for `ids` of `kind`, in `ids`' order. A row whose URI
    /// cannot be built (its job no longer addressable) is left out.
    async fn targets(
        &mut self,
        db: &LocalDb,
        kind: Kind,
        ids: &[String],
    ) -> DbResult<Vec<ResourceTarget>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let (placeholders, values) = in_list(ids);
        let mut by_id: HashMap<String, ResourceTarget> = HashMap::new();
        match kind {
            Kind::Issues => {
                let rows = db
                    .query_all(
                        format!(
                            "SELECT i.id, p.key, i.number, i.title, i.description,
                                    CASE WHEN {LIVE_ISSUE_SQL} THEN 1 ELSE 0 END
                               FROM issues i JOIN projects p ON p.id = i.project_id
                              WHERE i.id IN ({placeholders})"
                        ),
                        values,
                        |row| {
                            Ok((
                                row.text(0)?,
                                row.text(1)?,
                                row.i64(2)?,
                                row.text(3)?,
                                row.opt_text(4)?,
                                row.i64(5)? != 0,
                            ))
                        },
                    )
                    .await?;
                for (id, key, number, title, description, live) in rows {
                    let uri = cairn_uri::build_issue_uri(&key, number as i32);
                    if live {
                        self.live_issues.insert(uri.clone());
                    }
                    by_id.insert(
                        id,
                        ResourceTarget {
                            uri,
                            text: issue_embed_text(&title, description.as_deref()),
                        },
                    );
                }
            }
            Kind::Artifacts => {
                let rows = db
                    .query_all(
                        format!(
                            "SELECT id, job_id, output_name, artifact_type, data
                               FROM artifacts WHERE id IN ({placeholders})"
                        ),
                        values,
                        |row| {
                            Ok((
                                row.text(0)?,
                                row.text(1)?,
                                row.opt_text(2)?,
                                row.text(3)?,
                                row.text(4)?,
                            ))
                        },
                    )
                    .await?;
                for (id, job_id, output_name, artifact_type, data) in rows {
                    let home = match self.homes.get(&job_id) {
                        Some(home) => home.clone(),
                        None => {
                            let home =
                                cairn_core_base::jobs::queries::home_uri_for_job(db, &job_id)
                                    .await?;
                            self.homes.insert(job_id.clone(), home.clone());
                            home
                        }
                    };
                    let Some(home) = home else { continue };
                    let data = serde_json::from_str(&data).unwrap_or(serde_json::Value::Null);
                    by_id.insert(
                        id,
                        ResourceTarget {
                            uri: artifact_embed_uri_at(
                                &home,
                                output_name.as_deref(),
                                &artifact_type,
                            ),
                            text: artifact_text(&artifact_type, &data),
                        },
                    );
                }
            }
            Kind::Tenets | Kind::Skills => {}
        }
        Ok(ids.iter().filter_map(|id| by_id.remove(id)).collect())
    }
}

/// Every job-bound artifact version, read wholly from the covering index
/// `idx_artifacts_embedding_scan` (named, so a plan that reads the wide table
/// rows cannot return silently). `storage::migrations` pins this text's plan
/// and bytecode on a fresh and an upgraded database, and the
/// `latest_artifacts_*` tests here pin it too.
const ARTIFACT_VERSIONS_SQL: &str =
    "SELECT id, job_id, COALESCE(output_name, artifact_type), version, created_at, rowid
       FROM artifacts INDEXED BY idx_artifacts_embedding_scan
      WHERE job_id IS NOT NULL";

/// The head of every artifact chain, keyed by job and
/// `COALESCE(output_name, artifact_type)`, that was created at or after
/// `since`, newest first.
///
/// The head is chosen over all history and only then tested against `since`:
/// a chain whose highest version predates the boundary contributes nothing,
/// even if a lower version was written after it. Picking heads in Rust over
/// one index-only walk is cheaper on this engine than a correlated "no higher
/// version" probe per row, which fetches table columns for each outer row.
/// Equal versions go to the lower rowid whatever order the index yields them
/// in; rowid is only this database's tie-break, not an artifact identity.
async fn latest_artifacts(db: &LocalDb, since: i64) -> DbResult<Vec<String>> {
    let rows = db
        .query_all(ARTIFACT_VERSIONS_SQL, (), |row| {
            Ok((
                row.text(0)?,
                row.text(1)?,
                row.text(2)?,
                row.i64(3)?,
                row.i64(4)?,
                row.i64(5)?,
            ))
        })
        .await?;
    // (version, rowid, created_at, id) of each chain's head so far.
    let mut latest: HashMap<(String, String), (i64, i64, i64, String)> = HashMap::new();
    for (id, job_id, name, version, created_at, rowid) in rows {
        let candidate = (version, rowid, created_at, id);
        match latest.entry((job_id, name)) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(candidate);
            }
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                let head = slot.get();
                if (version, std::cmp::Reverse(rowid)) > (head.0, std::cmp::Reverse(head.1)) {
                    slot.insert(candidate);
                }
            }
        }
    }
    let mut kept: Vec<(i64, String)> = latest
        .into_values()
        .filter(|(_, _, created_at, _)| *created_at >= since)
        .map(|(_, _, created_at, id)| (created_at, id))
        .collect();
    kept.sort_by(|a, b| b.cmp(a));
    Ok(kept.into_iter().map(|(_, id)| id).collect())
}

/// Every approved tenet in `db`, newest first, as the evidence worker embeds
/// it.
async fn approved_tenets(db: &LocalDb, since: Option<i64>) -> DbResult<Vec<ResourceTarget>> {
    let projects = db
        .query_all("SELECT id FROM projects", (), |row| row.text(0))
        .await?;
    let mut tenets = Vec::new();
    for project_id in projects {
        let views = crate::tenets::list(
            db,
            &project_id,
            &crate::tenets::TenetFilter {
                statuses: vec![crate::tenets::TenetStatus::Approved],
                ..Default::default()
            },
        )
        .await
        .map_err(cairn_core_base::storage::DbError::Row)?;
        tenets.extend(
            views
                .into_iter()
                .filter(|view| since.is_none_or(|since| view.row.created_at >= since))
                .map(|view| {
                    (
                        view.row.created_at,
                        ResourceTarget {
                            text: crate::tenets::evidence::vectors::tenet_embed_text(&view),
                            uri: view.uri,
                        },
                    )
                }),
        );
    }
    tenets.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.uri.cmp(&a.1.uri)));
    Ok(tenets.into_iter().map(|(_, target)| target).collect())
}

/// What one page came to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Settled {
    /// Resources with text: the ones progress counts.
    eligible: u64,
    /// Of those, holding a vector of the space now.
    embedded: u64,
    /// Embedded by this page.
    sent: u64,
    /// Keep the bounded page until its canonical worker writes are visible.
    pending: bool,
}

/// Why a page stopped short.
#[derive(Debug, Clone, PartialEq)]
enum PageFailure {
    /// Not configured, paused, or the provider failed: the gate decides.
    Gate,
    Storage(String),
}

pub(crate) fn is_issue_uri(uri: &str) -> bool {
    uri.strip_prefix("cairn://p/").is_some_and(|tail| {
        let mut parts = tail.split('/');
        parts.next().is_some()
            && parts
                .next()
                .is_some_and(|number| number.parse::<i32>().is_ok())
            && parts.next().is_none()
    })
}

/// Bring one page into `key`'s space: mark the empty, embed the rest that
/// have no vector there, persisting each call as it returns.
async fn settle_page(
    keeper: &SpaceKeeper,
    generation: u64,
    key: &VectorKey,
    targets: Vec<ResourceTarget>,
    live_issues: &HashSet<String>,
    issue_sender: Option<&super::worker::EmbedSender>,
) -> Result<Settled, PageFailure> {
    let db = keeper.db();
    let storage =
        |error: cairn_core_base::storage::DbError| PageFailure::Storage(error.to_string());
    let uris: Vec<String> = targets.iter().map(|target| target.uri.clone()).collect();
    let existing: HashMap<String, (String, i64, Option<String>)> = if uris.is_empty() {
        HashMap::new()
    } else {
        let (placeholders, values) = in_list(&uris);
        db.query_all(
            format!(
                "SELECT uri, model, dims, text_hash FROM resource_embeddings WHERE uri IN ({placeholders})"
            ),
            values,
            |row| Ok((row.text(0)?, (row.text(1)?, row.i64(2)?, row.opt_text(3)?))),
        )
        .await
        .map_err(storage)?
        .into_iter()
        .collect()
    };

    let guard = keeper.guard(generation).await.ok_or(PageFailure::Gate)?;
    let mut settled = Settled::default();
    let mut missing: Vec<ResourceTarget> = Vec::new();
    for target in targets {
        let row = existing.get(&target.uri);
        if target.text.trim().is_empty() {
            if row.is_none_or(|(_, dims, _)| *dims != 0) {
                queries::upsert_resource_embedding_async(db, &target.uri, &[], &key.model, 0)
                    .await
                    .map_err(storage)?;
            }
            continue;
        }
        settled.eligible += 1;
        // Inactive issue vectors remain usable; only live work spends provider
        // capacity refreshing an existing vector's source hash. Missing vectors
        // in this space are still populated for the entire corpus.
        let in_space = row.is_some_and(|(model, dims, text_hash)| {
            *model == key.model
                && *dims > 0
                && key.dims.is_none_or(|width| i64::from(width) == *dims)
                && (!is_issue_uri(&target.uri)
                    || !live_issues.contains(&target.uri)
                    || text_hash.as_deref()
                        == Some(queries::resource_text_hash(&target.text).as_str()))
        });
        if in_space {
            settled.embedded += 1;
        } else if let Some(sender) = issue_sender.filter(|_| is_issue_uri(&target.uri)) {
            sender
                .send_background(super::worker::EmbedJob::resource(&target.uri, target.text))
                .map_err(|error| PageFailure::Storage(error.to_string()))?;
            settled.pending = true;
        } else {
            // Direct issue embedding is only available to isolated text/sweep tests.
            #[cfg(not(test))]
            if is_issue_uri(&target.uri) {
                return Err(PageFailure::Storage(
                    "issue embedding worker unavailable".into(),
                ));
            }
            missing.push(target);
        }
    }

    drop(guard);
    let embed = |texts: Vec<String>| async move {
        if keeper.generation() != generation {
            return Err(EmbedFailure::Superseded);
        }
        keeper
            .embedder()
            .embed_at(
                generation,
                Lane::Background,
                Corpus::Resources,
                Purpose::Document,
                texts,
            )
            .await
    };
    for chunk in chunks(&missing) {
        let texts: Vec<String> = chunk.iter().map(|target| target.text.clone()).collect();
        match embed(texts).await {
            Ok(embedded) => store(keeper, generation, chunk, &embedded, &mut settled).await?,
            // A text the provider will not take, however the facet cuts it,
            // must hold up neither the resources batched with it nor the walk.
            // The call is asked again resource by resource, and one refused on
            // its own stays without a vector until the next walk asks again.
            Err(EmbedFailure::Rejected(reason)) => {
                for target in chunk {
                    let alone = if chunk.len() == 1 {
                        Err(EmbedFailure::Rejected(reason.clone()))
                    } else {
                        embed(vec![target.text.clone()]).await
                    };
                    match alone {
                        Ok(embedded) => {
                            store(
                                keeper,
                                generation,
                                std::slice::from_ref(target),
                                &embedded,
                                &mut settled,
                            )
                            .await?
                        }
                        Err(EmbedFailure::Rejected(reason)) => log::warn!(
                            "resource embeddings: {} was refused and waits for the next walk: {reason}",
                            target.uri
                        ),
                        Err(_) => return Err(PageFailure::Gate),
                    }
                }
            }
            Err(_) => return Err(PageFailure::Gate),
        }
    }
    Ok(settled)
}

/// Write each target's vector from `embedded`, with the hash of the text it
/// was embedded from, in order, and count them.
async fn store(
    keeper: &SpaceKeeper,
    generation: u64,
    targets: &[ResourceTarget],
    embedded: &Embedded,
    settled: &mut Settled,
) -> Result<(), PageFailure> {
    let _guard = keeper.guard(generation).await.ok_or(PageFailure::Gate)?;
    for (target, embedding) in targets.iter().zip(embedded.vectors.iter()) {
        queries::upsert_resource_embedding_for_text_async(
            keeper.db(),
            &target.uri,
            &vector::to_bytes(embedding),
            &embedded.model,
            embedded.dims as i32,
            &target.text,
        )
        .await
        .map_err(|error| PageFailure::Storage(error.to_string()))?;
    }
    let count = targets.len() as u64;
    settled.embedded += count;
    settled.sent += count;
    keeper.note_resources_embedded(generation, count);
    Ok(())
}

/// Split targets into calls bounded by count and by characters. A single
/// target always forms a call: the door caps each text.
fn chunks(targets: &[ResourceTarget]) -> Vec<&[ResourceTarget]> {
    let mut out = Vec::new();
    let (mut start, mut chars) = (0, 0);
    for (index, target) in targets.iter().enumerate() {
        let length = target.text.len().min(super::EMBED_TEXT_BUDGET);
        if index - start >= CHUNK || (index > start && chars + length > CHUNK_CHARS) {
            out.push(&targets[start..index]);
            start = index;
            chars = 0;
        }
        chars += length;
    }
    if start < targets.len() {
        out.push(&targets[start..]);
    }
    out
}

/// What one step of the sweep did, and so how long to wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// A page was settled; `sent` resources were embedded by it.
    Worked { sent: u64 },
    /// A walk finished and counted the corpus.
    Finished,
    /// Nothing to do now.
    Idle,
    /// The operator paused the backfill. The walk keeps its place.
    Paused,
    /// Wait this long, in seconds.
    Wait(u64),
}

/// The sweep's state between steps. Held by its task; a test drives it
/// step by step.
pub(crate) struct ResourceSweep {
    keeper: Arc<SpaceKeeper>,
    source: Arc<dyn ResourceSource>,
    walk: Option<Walk>,
    /// When the last walk finished, and in which space and scope.
    finished: Option<(u64, Option<i64>, Instant)>,
}

impl ResourceSweep {
    pub(crate) fn new(keeper: Arc<SpaceKeeper>, source: Arc<dyn ResourceSource>) -> Self {
        Self {
            keeper,
            source,
            walk: None,
            finished: None,
        }
    }

    /// Settle one page of the walk, starting a walk when one is due.
    pub(crate) async fn step(&mut self, consented: bool) -> Step {
        // Every resource this walks to is history, the issue page it sends
        // the worker included; producers embed what changes now.
        if self.keeper.holds_backfill().await {
            return Step::Paused;
        }
        let embedder = self.keeper.embedder().clone();
        if !embedder.ready() {
            return if embedder.health().configured {
                Step::Wait(gate_wait(embedder.as_ref()))
            } else {
                Step::Idle
            };
        }
        let generation = self.keeper.generation();
        let Some(key) = embedder.active(Corpus::Resources) else {
            return Step::Idle;
        };
        let Some(boundary) = install_boundary(self.keeper.db()).await else {
            return Step::Wait(RETRY_SECS);
        };
        let since = (!consented).then_some(boundary);

        if self
            .walk
            .as_ref()
            .is_some_and(|walk| walk.generation != generation || walk.since != since)
        {
            self.walk = None;
        }
        if self.walk.is_none() {
            let rested = self.finished.is_some_and(|(at_generation, at_since, at)| {
                at_generation == generation
                    && at_since == since
                    && at.elapsed() < Duration::from_secs(REWALK_SECS)
            });
            if rested {
                return Step::Idle;
            }
            self.walk = Some(Walk::new(generation, since, self.source.corpus_dbs().await));
        }
        let walk = self.walk.as_mut().expect("started above");

        let (targets, taken) = match walk.page(self.source.as_ref()).await {
            Ok(Some(page)) => page,
            Ok(None) => {
                self.keeper.set_resource_progress(generation, walk.tally);
                self.finished = Some((generation, since, Instant::now()));
                self.walk = None;
                return Step::Finished;
            }
            Err(error) => {
                log::warn!("resource embeddings: reading the corpus failed: {error}");
                return Step::Wait(RETRY_SECS);
            }
        };

        let issue_sender = self.source.issue_sender();
        match settle_page(
            &self.keeper,
            generation,
            &key,
            targets,
            &walk.live_issues,
            issue_sender.as_ref(),
        )
        .await
        {
            Ok(settled) if settled.pending => Step::Wait(BACKLOG_PAUSE_SECS),
            Ok(settled) => {
                walk.advance(taken);
                walk.tally.eligible += settled.eligible;
                walk.tally.embedded += settled.embedded;
                Step::Worked { sent: settled.sent }
            }
            Err(PageFailure::Gate) => Step::Wait(gate_wait(embedder.as_ref())),
            Err(PageFailure::Storage(error)) => {
                log::warn!("resource embeddings: writing a page failed: {error}");
                Step::Wait(BACKLOG_PAUSE_SECS)
            }
        }
    }
}

/// Run the resource sweep forever on the current tokio runtime. Each loop
/// reconciles the space first, like the turn sweep, so a switch starts the
/// walk over within one step.
pub fn spawn_resource_sweep(
    keeper: Arc<SpaceKeeper>,
    consented: Arc<dyn Fn() -> bool + Send + Sync>,
    source: Arc<dyn ResourceSource>,
) {
    cairn_common::task::spawn(async move {
        let mut sweep = ResourceSweep::new(keeper.clone(), source);
        loop {
            match keeper.reconcile(Trigger::Sweep).await {
                Ok(Reconciled::Unresolved) => {
                    tokio::time::sleep(Duration::from_secs(IDLE_SECS)).await;
                    continue;
                }
                Ok(_) => {}
                Err(error) => {
                    log::warn!(
                        "resource embeddings: reconciling the embedding space failed: {error}"
                    );
                    tokio::time::sleep(Duration::from_secs(RETRY_SECS)).await;
                    continue;
                }
            }
            let wait = match sweep.step(consented()).await {
                Step::Worked { sent: 0 } => 0,
                Step::Worked { .. } => BACKLOG_PAUSE_SECS,
                Step::Finished | Step::Idle | Step::Paused => IDLE_SECS,
                Step::Wait(seconds) => seconds,
            };
            if wait == 0 {
                tokio::task::yield_now().await;
            } else {
                keeper.rest(Duration::from_secs(wait)).await;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::embeddings::embedder::stub::StubEmbed;
    use crate::embeddings::embedder::Embed;
    use crate::embeddings::space::tests::{count, keeper};

    struct Fixed {
        dbs: Vec<Arc<LocalDb>>,
        skills: Vec<ResourceTarget>,
    }

    #[async_trait]
    impl ResourceSource for Fixed {
        fn issue_sender(&self) -> Option<super::super::worker::EmbedSender> {
            None
        }
        async fn corpus_dbs(&self) -> Vec<Arc<LocalDb>> {
            self.dbs.clone()
        }
        fn skills(&self) -> Vec<ResourceTarget> {
            self.skills.clone()
        }
    }

    const HOME: &str = "cairn://p/prj/42/1/builder";

    /// A project with an addressable node, three described issues, a plan in
    /// two versions and an empty return.
    async fn corpus(name: &str) -> Arc<LocalDb> {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project-1', 'default', 'Project', 'prj', '/tmp/prj', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue-main', 'project-1', 42, '', 'active', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, description, created_at, updated_at)
               VALUES ('i1', 'project-1', 1, 'One', 'active', 'one', 100, 100),
                      ('i2', 'project-1', 2, 'Two', 'active', 'two', 200, 200),
                      ('i3', 'project-1', 3, 'Three', 'active', 'three', 300, 300);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('exec-main', 'recipe', 'issue-main', 'project-1', 'running', 1, 1);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at)
               VALUES ('job-main', 'exec-main', 'issue-main', 'project-1', 'running', 'builder', 'builder', 1, 1);
             INSERT INTO artifacts (id, job_id, artifact_type, data, version, parent_version_id, output_name, created_at, updated_at)
               VALUES ('a1', 'job-main', 'plan', '{\"title\":\"old\"}', 1, NULL, 'plan', 150, 150),
                      ('a2', 'job-main', 'plan', '{\"title\":\"new\"}', 2, 'a1', 'plan', 250, 250),
                      ('a3', 'job-main', 'return', '{\"content\":\"\"}', 1, NULL, 'return', 260, 260);",
        )
        .await
        .unwrap();
        db
    }

    fn sweep_over(db: Arc<LocalDb>, stub: Arc<StubEmbed>) -> (ResourceSweep, Arc<SpaceKeeper>) {
        let (keeper, _worker) = keeper(db.clone(), stub);
        let keeper = Arc::new(keeper);
        let source = Arc::new(Fixed {
            dbs: vec![db],
            skills: vec![skill_embed_target("s1", "skill desc")],
        });
        (ResourceSweep::new(keeper.clone(), source), keeper)
    }

    /// Step until the walk finishes, returning every step.
    async fn walk(sweep: &mut ResourceSweep, consented: bool) -> Vec<Step> {
        let mut steps = Vec::new();
        for _ in 0..50 {
            let step = sweep.step(consented).await;
            steps.push(step);
            if matches!(step, Step::Finished | Step::Idle | Step::Wait(_)) {
                return steps;
            }
        }
        panic!("the walk never finished: {steps:?}");
    }

    async fn stored(db: &LocalDb) -> Vec<(String, String, i64)> {
        db.query_all(
            "SELECT uri, model, dims FROM resource_embeddings ORDER BY uri",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
        )
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_walk_embeds_each_kind_newest_first_as_its_producer_would() {
        let db = corpus("resources-walk.db").await;
        let stub = Arc::new(StubEmbed::new("m", 4));
        let (mut sweep, keeper) = sweep_over(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();

        let steps = walk(&mut sweep, true).await;
        assert_eq!(steps.last(), Some(&Step::Finished), "{steps:?}");
        let sent: Vec<Vec<String>> = stub.calls().into_iter().map(|call| call.texts).collect();
        assert_eq!(
            sent,
            [
                vec!["Three\nthree", "Two\ntwo", "One\none"],
                vec!["new"],
                vec!["skill desc"],
            ]
            .map(|texts| texts.into_iter().map(str::to_string).collect::<Vec<_>>()),
            "newest first within a kind; only the plan's latest version"
        );
        assert!(stub
            .calls()
            .iter()
            .all(|call| (call.corpus, call.purpose) == (Corpus::Resources, Purpose::Document)));

        // Each URI is the one its producer's builder derives.
        assert_eq!(
            artifact_embed_uri(&db, "job-main", Some("plan"), "plan")
                .await
                .unwrap()
                .as_deref(),
            Some(format!("{HOME}/plan").as_str())
        );
        assert_eq!(
            artifact_text("plan", &serde_json::json!({"title": "new"})),
            "new"
        );
        // In URI order, as `stored` reads them.
        let expected = vec![
            ("cairn://p/prj/1".to_string(), "m".to_string(), 4),
            ("cairn://p/prj/2".to_string(), "m".to_string(), 4),
            ("cairn://p/prj/3".to_string(), "m".to_string(), 4),
            ("cairn://p/prj/42".to_string(), "m".to_string(), 0),
            (format!("{HOME}/plan"), "m".to_string(), 4),
            (format!("{HOME}/return"), "m".to_string(), 0),
            ("cairn://skills/s1".to_string(), "m".to_string(), 4),
        ];
        assert_eq!(stored(&db).await, expected);
        assert_eq!(
            keeper.resource_progress(),
            Some(ResourceProgress {
                embedded: 5,
                eligible: 5
            }),
            "the empty return is not eligible"
        );

        // A finished walk rests; a fresh one finds nothing to send, and the
        // empty artifact's marker is not retried.
        assert_eq!(sweep.step(true).await, Step::Idle);
        let (mut again, again_keeper) = sweep_over(db.clone(), stub.clone());
        assert_eq!(walk(&mut again, true).await.last(), Some(&Step::Finished));
        assert_eq!(stub.calls().len(), 3);
        assert_eq!(stored(&db).await, expected);
        assert_eq!(
            again_keeper
                .resource_progress()
                .map(|p| (p.embedded, p.eligible)),
            Some((5, 5))
        );
    }

    /// The operator's pause holds the sweep between pages, and resuming
    /// continues the same walk rather than starting it again.
    #[tokio::test(flavor = "current_thread")]
    async fn a_paused_backfill_holds_the_walk_and_resumes_where_it_stopped() {
        let db = corpus("resources-paused.db").await;
        let stub = Arc::new(StubEmbed::new("m", 4));
        let (mut sweep, keeper) = sweep_over(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();

        assert_eq!(sweep.step(true).await, Step::Worked { sent: 3 });
        keeper.set_backfill_paused(true).await.unwrap();
        for _ in 0..3 {
            assert_eq!(sweep.step(true).await, Step::Paused);
        }
        assert_eq!(stub.calls().len(), 1, "nothing sent while paused");

        keeper.set_backfill_paused(false).await.unwrap();
        assert_eq!(walk(&mut sweep, true).await.last(), Some(&Step::Finished));
        let sent: Vec<Vec<String>> = stub.calls().into_iter().map(|call| call.texts).collect();
        assert_eq!(
            sent,
            [
                vec!["Three\nthree", "Two\ntwo", "One\none"],
                vec!["new"],
                vec!["skill desc"],
            ]
            .map(|texts| texts.into_iter().map(str::to_string).collect::<Vec<_>>()),
            "the issues are not embedded again"
        );
        assert!(stub
            .calls()
            .iter()
            .all(|call| call.lane == crate::embeddings::Lane::Background));
    }

    /// While every deployment of the selected model is down the catalog has
    /// no offer for it. The resources its producers could not embed meanwhile
    /// wait: nothing is purged, nothing is embedded with another model, and
    /// the sweep embeds them with the selected model once it is back.
    #[tokio::test(flavor = "current_thread")]
    async fn resources_wait_while_the_selected_model_is_down_and_embed_with_it_when_it_returns() {
        let db = corpus("resources-outage.db").await;
        let stub = Arc::new(StubEmbed::new("nemotron", 4));
        let (mut sweep, keeper) = sweep_over(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();

        stub.set_unresolved();
        assert_eq!(
            keeper.reconcile(Trigger::Sweep).await.unwrap(),
            Reconciled::Unresolved
        );
        assert_eq!(sweep.step(true).await, Step::Idle);
        assert!(stub.calls().is_empty());
        assert!(stored(&db).await.is_empty());

        stub.set_space("cairn", "nemotron", 4);
        assert_eq!(
            keeper.reconcile(Trigger::Sweep).await.unwrap(),
            Reconciled::Unchanged
        );
        assert_eq!(walk(&mut sweep, true).await.last(), Some(&Step::Finished));
        let stored = stored(&db).await;
        assert_eq!(stored.iter().filter(|(_, _, dims)| *dims > 0).count(), 5);
        assert!(
            stored.iter().all(|(_, model, _)| model == "nemotron"),
            "{stored:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_call_keeps_the_calls_before_it_and_resumes_where_it_stopped() {
        let db = corpus("resources-fail.db").await;
        for (id, number) in [("big-1", 11), ("big-2", 12), ("big-3", 13), ("big-4", 14)] {
            db.execute(
                "INSERT INTO issues (id, project_id, number, title, status, description, created_at, updated_at)
                 VALUES (?1, 'project-1', ?2, 'Big', 'active', ?3, ?4, ?4)",
                params![id, number, "x".repeat(20_000), 1000 + number],
            )
            .await
            .unwrap();
        }
        let stub = Arc::new(StubEmbed::new("m", 4));
        // The first page's calls: three bounded texts, then the fourth.
        stub.script(vec![None, Some(EmbedFailure::Failed("HTTP 500".into()))]);
        let (mut sweep, keeper) = sweep_over(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();

        assert!(matches!(sweep.step(true).await, Step::Wait(_)));
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM resource_embeddings WHERE dims > 0"
            )
            .await,
            3,
            "the first call's vectors are kept"
        );
        let sent_before = stub.calls().len();
        assert_eq!(sweep.step(true).await, Step::Worked { sent: 4 });
        let resumed = &stub.calls()[sent_before..];
        assert_eq!(
            resumed
                .iter()
                .map(|call| call.texts.len())
                .collect::<Vec<_>>(),
            [4],
            "only what had no vector is sent again: the last big issue and the three small ones"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn without_consent_only_this_installs_own_region_is_walked() {
        let db = corpus("resources-consent.db").await;
        db.execute(
            "UPDATE embedding_state SET install_boundary = 200 WHERE id = 1",
            (),
        )
        .await
        .unwrap();
        let stub = Arc::new(StubEmbed::new("m", 4));
        let (mut sweep, keeper) = sweep_over(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();
        assert_eq!(walk(&mut sweep, false).await.last(), Some(&Step::Finished));
        let sent: Vec<String> = stub
            .calls()
            .into_iter()
            .flat_map(|call| call.texts)
            .collect();
        assert_eq!(
            sent,
            ["Three\nthree", "Two\ntwo", "new"],
            "no pre-boundary issue, no skill"
        );
        assert_eq!(
            keeper.resource_progress().map(|p| (p.embedded, p.eligible)),
            Some((3, 3))
        );

        // Consent widens the scope at once, without waiting out the rest.
        assert_eq!(walk(&mut sweep, true).await.last(), Some(&Step::Finished));
        // The narrow walk made one call per kind: issues, artifacts.
        let widened: Vec<String> = stub.calls()[2..]
            .iter()
            .flat_map(|call| call.texts.clone())
            .collect();
        assert_eq!(widened, ["One\none", "skill desc"]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_switch_starts_the_walk_over_in_the_new_space() {
        let db = corpus("resources-switch.db").await;
        let stub = Arc::new(StubEmbed::new("m1", 4));
        let (mut sweep, keeper) = sweep_over(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();
        assert_eq!(walk(&mut sweep, true).await.last(), Some(&Step::Finished));

        stub.set_space("cairn", "m2", 4);
        assert_eq!(
            keeper.reconcile(Trigger::SettingsChange).await.unwrap(),
            Reconciled::Switched
        );
        assert_eq!(keeper.resource_progress(), None);
        assert_eq!(walk(&mut sweep, true).await.last(), Some(&Step::Finished));
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM resource_embeddings WHERE dims > 0 AND model = 'm2'"
            )
            .await,
            5
        );
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM resource_embeddings WHERE model = 'm1' AND dims > 0"
            )
            .await,
            0
        );
        assert_eq!(
            keeper.resource_progress().map(|p| (p.embedded, p.eligible)),
            Some((5, 5))
        );
    }

    /// `corpus` plus a second job and the chains `latest_artifacts` has to
    /// tell apart. Rows are inserted in this order, so each later row has a
    /// larger rowid.
    async fn chains(name: &str) -> Arc<LocalDb> {
        let db = corpus(name).await;
        db.execute_script(
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at)
               VALUES ('job-b', 'exec-main', 'issue-main', 'project-1', 'running', 'other', 'other', 1, 1);
             INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at)
               VALUES
                 -- An old higher version suppresses a recent lower one.
                 ('doc-v3', 'job-main', 'doc', '{}', 3, 'doc', 100, 100),
                 ('doc-v1', 'job-main', 'doc', '{}', 1, 'doc', 400, 400),
                 -- Exactly at the bound.
                 ('edge', 'job-main', 'edge', '{}', 1, 'edge', 300, 300),
                 -- A NULL name falls back to the type and joins the chain of
                 -- that name on another type; an empty name is its own chain.
                 ('note-null', 'job-main', 'note', '{}', 1, NULL, 310, 310),
                 ('note-other-type', 'job-main', 'other', '{}', 2, 'note', 305, 305),
                 ('note-empty', 'job-main', 'note', '{}', 1, '', 320, 320),
                 -- The same name on another job is another chain.
                 ('b-plan', 'job-b', 'plan', '{}', 1, 'plan', 330, 330),
                 -- Two heads at one instant order by id, descending.
                 ('tie-1', 'job-b', 'tie', '{}', 1, 'tie-a', 340, 340),
                 ('tie-2', 'job-b', 'tie', '{}', 1, 'tie-b', 340, 340),
                 -- The head is the highest version even when an older
                 -- version was written later.
                 ('dup-first', 'job-b', 'dup', '{}', 2, 'dup', 600, 600),
                 ('dup-old', 'job-b', 'dup', '{}', 1, 'dup', 700, 700),
                 -- Not job-bound: never a target.
                 ('orphan', NULL, 'plan', '{}', 9, 'plan', 800, 800);",
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test(flavor = "current_thread")]
    async fn latest_artifacts_bounds_heads_inclusively_and_never_promotes_a_lower_version() {
        let db = chains("resources-latest-bounded.db").await;
        assert_eq!(
            latest_artifacts(&db, 300).await.unwrap(),
            [
                "dup-first",
                "tie-2",
                "tie-1",
                "b-plan",
                "note-empty",
                "note-other-type",
                "edge",
            ],
            "doc-v1 is after the bound but doc-v3 heads its chain"
        );
        assert_eq!(
            latest_artifacts(&db, 500).await.unwrap(),
            ["dup-first"],
            "dup-first, version 2, heads its chain; dup-old, version 1 created \
             later at 700, is never promoted"
        );
    }

    /// The walk reads index entries only: no cursor on the `artifacts` table,
    /// no seek from an index entry into it, no sorter.
    #[tokio::test(flavor = "current_thread")]
    async fn latest_artifacts_reads_only_its_covering_index() {
        let db = corpus("resources-latest-plan.db").await;
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {ARTIFACT_VERSIONS_SQL}"),
                (),
                |row| row.text(3),
            )
            .await
            .unwrap();
        assert_eq!(
            plan,
            ["SCAN artifacts USING COVERING INDEX idx_artifacts_embedding_scan"]
        );
        let program = db
            .query_all(format!("EXPLAIN {ARTIFACT_VERSIONS_SQL}"), (), |row| {
                Ok((row.text(1)?, row.text(7)?))
            })
            .await
            .unwrap();
        let opens: Vec<&str> = program
            .iter()
            .filter(|(opcode, _)| opcode == "OpenRead")
            .map(|(_, comment)| comment.as_str())
            .collect();
        assert!(
            opens.len() == 1 && opens[0].starts_with("index=idx_artifacts_embedding_scan"),
            "only the covering index is opened: {program:#?}"
        );
        assert!(
            !program.iter().any(|(opcode, _)| matches!(
                opcode.as_str(),
                "DeferredSeek" | "SeekRowid" | "NotExists" | "SorterOpen"
            )),
            "no table seek and no sort: {program:#?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn issue_documents_scrub_secrets_without_shortening_the_description() {
        let db = corpus("resources-issue-text.db").await;
        let stub = Arc::new(StubEmbed::new("m", 4));
        let (_sweep, keeper) = sweep_over(db, stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();
        let description = format!(
            "{}\nAuthorization: Bearer abcdefghijklmnop\nend",
            "x".repeat(5000)
        );
        let text = issue_embed_text("The title", Some(&description));
        let key = VectorKey {
            model: "m".into(),
            dims: Some(4),
        };
        settle_page(
            &keeper,
            keeper.generation(),
            &key,
            vec![ResourceTarget {
                uri: "cairn://p/prj/1".into(),
                text: text.clone(),
            }],
            &HashSet::new(),
            None,
        )
        .await
        .unwrap();
        let calls = stub.calls();
        assert_eq!(calls[0].texts, [text]);
        let sent = &calls[0].texts[0];
        assert!(sent.starts_with(&format!("The title\n{}", "x".repeat(5000))));
        assert!(sent.ends_with("\nend"));
        assert!(!sent.contains("abcdefghijklmnop"));
        assert_eq!(issue_embed_text("Title only", None), "Title only\n");
    }

    /// Hold the provider open while a second reader looks at the stored row.
    struct HeldEmbed {
        stub: StubEmbed,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait]
    impl Embed for HeldEmbed {
        async fn embed(
            &self,
            lane: Lane,
            corpus: Corpus,
            purpose: Purpose,
            texts: Vec<String>,
        ) -> Result<super::super::embedder::Embedded, EmbedFailure> {
            self.entered.notify_one();
            self.release.notified().await;
            self.stub.embed(lane, corpus, purpose, texts).await
        }
        fn active(&self, corpus: Corpus) -> Option<VectorKey> {
            self.stub.active(corpus)
        }
        fn space(&self) -> Option<super::super::embedder::EmbedSpace> {
            self.stub.space()
        }
        fn ready(&self) -> bool {
            self.stub.ready()
        }
        fn health(&self) -> super::super::embedder::EmbedHealth {
            self.stub.health()
        }
        fn reset_health(&self) {
            self.stub.reset_health();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stale_issue_vectors_remain_readable_in_flight_and_after_failure() {
        let db = corpus("resources-safe-backfill.db").await;
        let stub = StubEmbed::new("m", 2)
            .with_vectors(HashMap::from([("Title\nnew".into(), vec![0.0, 1.0])]));
        stub.script(vec![Some(EmbedFailure::Failed("offline".into())), None]);
        let held = Arc::new(HeldEmbed {
            stub,
            entered: Default::default(),
            release: Default::default(),
        });
        let keeper = SpaceKeeper::new(
            db.clone(),
            held.clone(),
            Arc::new(std::sync::Mutex::new(None)),
        );
        keeper.reconcile(Trigger::Startup).await.unwrap();
        let uri = "cairn://p/prj/1";
        let old = vector::to_bytes(&[1.0, 0.0]);
        queries::upsert_resource_embedding_async(&db, uri, &old, "m", 2)
            .await
            .unwrap();
        let key = VectorKey {
            model: "m".into(),
            dims: Some(2),
        };
        let target = ResourceTarget {
            uri: uri.into(),
            text: "Title\nnew".into(),
        };
        db.execute(
            "UPDATE executions SET issue_id='i1' WHERE id='exec-main'",
            (),
        )
        .await
        .unwrap();
        let mut walk = Walk::new(keeper.generation(), None, vec![db.clone()]);
        walk.targets(&db, Kind::Issues, &["i1".into()])
            .await
            .unwrap();
        let live_issues = walk.live_issues;
        assert!(live_issues.contains(uri));
        for fail in [true, false] {
            let work = settle_page(
                &keeper,
                keeper.generation(),
                &key,
                vec![target.clone()],
                &live_issues,
                None,
            );
            let reader = async {
                held.entered.notified().await;
                let row = queries::get_resource_embedding_async(&db, uri)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(row.embedding, old);
                assert_eq!(row.text_hash, None);
                held.release.notify_one();
            };
            let (result, ()) = tokio::join!(work, reader);
            let row = queries::get_resource_embedding_async(&db, uri)
                .await
                .unwrap()
                .unwrap();
            if fail {
                assert_eq!(result, Err(PageFailure::Gate));
                assert_eq!(row.embedding, old);
                assert_eq!(row.text_hash, None);
            } else {
                assert_eq!(result.unwrap().sent, 1);
                assert_eq!(row.embedding, vector::to_bytes(&[0.0, 1.0]));
                assert_eq!(
                    row.text_hash,
                    Some(queries::resource_text_hash(&target.text))
                );
            }
        }
        // Fresh source hashes skip provider calls. A changed title invalidates it.
        assert_eq!(
            settle_page(
                &keeper,
                keeper.generation(),
                &key,
                vec![target.clone()],
                &live_issues,
                None
            )
            .await
            .unwrap()
            .sent,
            0
        );
        let changed = ResourceTarget {
            text: "Renamed\nnew".into(),
            ..target
        };
        let (result, ()) = tokio::join!(
            settle_page(
                &keeper,
                keeper.generation(),
                &key,
                vec![changed],
                &live_issues,
                None
            ),
            async {
                held.entered.notified().await;
                held.release.notify_one();
            }
        );
        assert_eq!(result.unwrap().sent, 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn inactive_stale_vectors_stay_but_missing_or_wrong_space_vectors_are_filled() {
        let db = corpus("resources-inactive-backfill.db").await;
        let stub = Arc::new(StubEmbed::new("m", 2));
        let (_, keeper) = sweep_over(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();
        // Running is not enough: superseded, withdrawn and resolved work is not live.
        db.execute_script(
            "INSERT INTO executions(id,recipe_id,issue_id,status,lifecycle,started_at,seq)
             VALUES ('superseded','recipe','i1','running','superseded',1,1),
                    ('withdrawn','recipe','i2','paused','withdrawn',1,1),
                    ('resolved','recipe','i3','running','canonical',1,1);
             UPDATE issues SET done_at=1 WHERE id='i3';",
        )
        .await
        .unwrap();
        let mut walk = Walk::new(keeper.generation(), None, vec![db.clone()]);
        let targets = walk
            .targets(&db, Kind::Issues, &["i1".into(), "i2".into(), "i3".into()])
            .await
            .unwrap();
        assert!(walk.live_issues.is_empty());
        let old = vector::to_bytes(&[1.0, 0.0]);
        let key = VectorKey {
            model: "m".into(),
            dims: Some(2),
        };
        // Null and mismatched hashes both remain unchanged on inactive issues.
        for (index, target) in targets.iter().enumerate() {
            if index == 0 {
                queries::upsert_resource_embedding_async(&db, &target.uri, &old, "m", 2)
                    .await
                    .unwrap();
            } else {
                queries::upsert_resource_embedding_for_text_async(
                    &db,
                    &target.uri,
                    &old,
                    "m",
                    2,
                    "old text",
                )
                .await
                .unwrap();
            }
        }
        let settled = settle_page(
            &keeper,
            keeper.generation(),
            &key,
            targets.clone(),
            &walk.live_issues,
            None,
        )
        .await
        .unwrap();
        assert_eq!(settled.sent, 0);
        assert_eq!(settled.embedded, 3);
        assert!(stub.calls().is_empty());
        for (index, target) in targets.iter().enumerate() {
            let row = queries::get_resource_embedding_async(&db, &target.uri)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.embedding, old);
            assert_eq!(
                row.text_hash,
                if index == 0 {
                    None
                } else {
                    Some(queries::resource_text_hash("old text"))
                }
            );
        }
        // All these cases still require a vector, regardless of issue liveness.
        for (number, existing) in [
            (101, None),
            (102, Some(("old-model", 2))),
            (103, Some(("m", 3))),
            (104, Some(("m", 0))),
        ] {
            let uri = format!("cairn://p/prj/{number}");
            if let Some((model, dims)) = existing {
                queries::upsert_resource_embedding_async(
                    &db,
                    &uri,
                    &vector::to_bytes(&vec![0.0; dims as usize]),
                    model,
                    dims,
                )
                .await
                .unwrap();
            }
            let text = format!("Title {number}\nfull description");
            let settled = settle_page(
                &keeper,
                keeper.generation(),
                &key,
                vec![ResourceTarget {
                    uri: uri.clone(),
                    text: text.clone(),
                }],
                &HashSet::new(),
                None,
            )
            .await
            .unwrap();
            assert_eq!(settled.sent, 1);
            let row = queries::get_resource_embedding_async(&db, &uri)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.model, "m");
            assert_eq!(row.dims, 2);
            assert_eq!(row.text_hash, Some(queries::resource_text_hash(&text)));
        }
        assert_eq!(stub.calls().len(), 4);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn canonical_worker_coalesces_sweep_and_explicit_requests_beyond_reader_deadlines() {
        use crate::embeddings::worker::{spawn_embed_worker, EmbedJob, EmbedSender};
        let db = corpus("resources-canonical-worker.db").await;
        let held = Arc::new(HeldEmbed {
            stub: StubEmbed::new("m", 2),
            entered: Default::default(),
            release: Default::default(),
        });
        let keeper = SpaceKeeper::new(
            db.clone(),
            held.clone(),
            Arc::new(std::sync::Mutex::new(None)),
        );
        keeper.reconcile(Trigger::Startup).await.unwrap();
        let index = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(
                tempfile::tempdir().unwrap().keep(),
            )
            .unwrap(),
        );
        let dbs = Arc::new(cairn_core_base::db::DbState::new(db.clone(), index));
        let emitter: Arc<dyn cairn_core_base::services::EventEmitter> =
            Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
        let (sender, rx) = EmbedSender::channel();
        spawn_embed_worker(rx, held.clone(), dbs, None, emitter);
        let target = ResourceTarget {
            uri: "cairn://p/prj/1".into(),
            text: issue_embed_text("One", Some("one")),
        };
        let key = VectorKey {
            model: "m".into(),
            dims: Some(2),
        };
        let live = HashSet::from([target.uri.clone()]);
        sender
            .send(EmbedJob::resource(&target.uri, target.text.clone()))
            .unwrap();
        held.entered.notified().await;
        // A timed-out reader does not cancel the worker's request.
        tokio::time::pause();
        let started = tokio::time::Instant::now();
        for _ in 0..4 {
            let settled = settle_page(
                &keeper,
                keeper.generation(),
                &key,
                vec![target.clone()],
                &live,
                Some(&sender),
            )
            .await
            .unwrap();
            assert!(settled.pending);
            sender
                .send(EmbedJob::resource(&target.uri, target.text.clone()))
                .unwrap();
            tokio::time::advance(Duration::from_secs(5)).await;
        }
        assert!(started.elapsed() >= Duration::from_secs(20));
        tokio::time::resume();
        held.release.notify_one();
        for _ in 0..1000 {
            if queries::get_resource_embedding_async(&db, &target.uri)
                .await
                .unwrap()
                .is_some_and(|row| row.text_hash == Some(queries::resource_text_hash(&target.text)))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(held.stub.calls().len(), 1);
        assert!(
            !settle_page(
                &keeper,
                keeper.generation(),
                &key,
                vec![target.clone()],
                &live,
                Some(&sender)
            )
            .await
            .unwrap()
            .pending
        );

        // An edit queued while the old call is held prevents its stale write.
        db.execute(
            "UPDATE issues SET title='Old',description='edit' WHERE id='i1'",
            (),
        )
        .await
        .unwrap();
        let old = ResourceTarget {
            text: issue_embed_text("Old", Some("edit")),
            ..target.clone()
        };
        sender
            .send(EmbedJob::resource(&old.uri, old.text.clone()))
            .unwrap();
        held.entered.notified().await;
        db.execute(
            "UPDATE issues SET title='New',description='edit' WHERE id='i1'",
            (),
        )
        .await
        .unwrap();
        sender
            .send(EmbedJob::resource(
                &target.uri,
                issue_embed_text("New", Some("edit")),
            ))
            .unwrap();
        // A stale sweep snapshot arriving after B must not suppress B.
        sender
            .send(EmbedJob::resource(&old.uri, old.text.clone()))
            .unwrap();
        held.release.notify_one();
        held.entered.notified().await;
        let row = queries::get_resource_embedding_async(&db, &target.uri)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.text_hash,
            Some(queries::resource_text_hash(&target.text))
        );
        held.release.notify_one();
        for _ in 0..1000 {
            if queries::get_resource_embedding_async(&db, &target.uri)
                .await
                .unwrap()
                .is_some_and(|row| {
                    row.text_hash
                        == Some(queries::resource_text_hash(&issue_embed_text(
                            "New",
                            Some("edit"),
                        )))
                })
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        let row = queries::get_resource_embedding_async(&db, &target.uri)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.text_hash,
            Some(queries::resource_text_hash(&issue_embed_text(
                "New",
                Some("edit")
            )))
        );
        assert_eq!(held.stub.calls().len(), 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn issue_backfill_pages_live_then_open_then_resolved_including_title_only() {
        let db = corpus("resources-backfill-priority.db").await;
        db.execute("UPDATE issues SET status='done' WHERE id='i3'", ())
            .await
            .unwrap();
        db.execute("UPDATE issues SET description=NULL WHERE id='i2'", ())
            .await
            .unwrap();
        // More than a page of open issues: the old live issue must still lead.
        for n in 0..PAGE {
            db.execute("INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES (?1,'project-1',?2,'Open','active',1000,1000)", params![format!("extra-{n}"), n as i64 + 100]).await.unwrap();
        }
        db.execute_script(
            "INSERT INTO executions(id,recipe_id,issue_id,status,started_at,seq)
             VALUES ('held-two','recipe','i2','held',1,1);
             INSERT INTO execution_gates(id,execution_id,seq,predicate_json,created_at)
             VALUES ('two-gate','held-two',0,'{}',1);",
        )
        .await
        .unwrap();
        let source = Fixed {
            dbs: vec![db.clone()],
            skills: vec![],
        };
        let mut walk = Walk::new(0, None, vec![db]);
        let (first, taken) = walk.page(&source).await.unwrap().unwrap();
        assert_eq!(taken, PAGE);
        assert_eq!(first.len(), PAGE);
        assert_eq!(first[0].uri, "cairn://p/prj/2");
        assert_eq!(first[1].uri, "cairn://p/prj/42");
        assert_eq!(
            walk.live_issues,
            HashSet::from([
                "cairn://p/prj/2".to_string(),
                "cairn://p/prj/42".to_string()
            ])
        );
        walk.advance(taken);
        let (second, _) = walk.page(&source).await.unwrap().unwrap();
        assert_eq!(second.last().unwrap().uri, "cairn://p/prj/3");
        assert!(walk.live_issues.is_empty());
        assert!(first
            .iter()
            .any(|t| t.uri == "cairn://p/prj/2" && t.text == "Two\n"));
    }

    #[test]
    fn calls_are_bounded_by_count_and_characters() {
        let target = |chars: usize| ResourceTarget {
            uri: String::new(),
            text: "x".repeat(chars),
        };
        let big: Vec<ResourceTarget> = (0..4).map(|_| target(20_000)).collect();
        assert_eq!(
            chunks(&big).iter().map(|c| c.len()).collect::<Vec<_>>(),
            [3, 1],
            "each text counts at most the budget the door cuts it to"
        );
        let many: Vec<ResourceTarget> = (0..CHUNK + 1).map(|_| target(1)).collect();
        assert_eq!(
            chunks(&many).iter().map(|c| c.len()).collect::<Vec<_>>(),
            [CHUNK, 1]
        );
    }
}
