use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cairn_db::turso::{params, Value};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};

use cairn_core_base::storage::events::history::{
    archived_run_sql, EventFilter, HistoryReader, HotRow,
};

use super::embedder::{Corpus, Embed, EmbedFailure, Lane, Purpose};
use super::space::{Reconciled, SpaceKeeper, Trigger};
use super::turns::{gate_wait, install_boundary, REJECTED_PAUSE_SECS};
use super::vibe_axes::{
    compute_axes, run_positions, AxesError, ClassCounts, RunPosition, Sample, Side,
};
use super::vibes::{AxisSet, VibeState};
use super::{extract_embeddable_text, vector};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

pub const VIBES_TARGET: &str = "embeddings::vibes";
const IDLE_SECS: u64 = 60;
const RETRY_SECS: u64 = 300;
const NOT_ENOUGH_RETRY_SECS: u64 = 3600;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budget {
    pub per_class: usize,
    pub distribution: usize,
    pub min_per_class: u64,
    pub min_runs: usize,
    pub max_runs: usize,
    pub chunk: usize,
    pub pause: Duration,
}

impl Budget {
    pub const DEFAULT: Self = Self {
        per_class: 400,
        distribution: 1000,
        min_per_class: 100,
        min_runs: 150,
        max_runs: 1500,
        chunk: 32,
        pause: Duration::from_secs(2),
    };
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum VibeAxesProgress {
    Ready,
    Sampling,
    Embedding {
        embedded: u64,
        total: u64,
    },
    #[serde(rename_all = "camelCase")]
    NotEnoughHistory {
        counts: ClassCounts,
        needed: u64,
        retry_at: i64,
    },
}

pub fn spawn_vibe_axes_recompute(
    keeper: Arc<SpaceKeeper>,
    vibes: Arc<VibeState>,
    consented: Arc<dyn Fn() -> bool + Send + Sync>,
) {
    cairn_common::task::spawn(async move {
        let mut rng = StdRng::from_entropy();
        loop {
            let wait = step(&keeper, &vibes, consented(), Budget::DEFAULT, &mut rng).await;
            keeper.rest(Duration::from_secs(wait)).await;
        }
    });
}

pub async fn learn_until_settled(
    keeper: &SpaceKeeper,
    vibes: &VibeState,
    consented: bool,
    budget: Budget,
    seed: u64,
) -> Option<VibeAxesProgress> {
    let mut rng = StdRng::seed_from_u64(seed);
    loop {
        let wait = step(keeper, vibes, consented, budget, &mut rng).await;
        match keeper.vibe_progress() {
            settled @ Some(VibeAxesProgress::Ready | VibeAxesProgress::NotEnoughHistory { .. }) => {
                return settled;
            }
            progress
                if keeper.embedder().space().is_none()
                    || keeper.embedder().health().retry_at.is_some() =>
            {
                return progress;
            }
            _ => tokio::time::sleep(Duration::from_secs(wait.min(IDLE_SECS))).await,
        }
    }
}

pub async fn embed_sample(
    keeper: &SpaceKeeper,
    consented: bool,
    budget: Budget,
    seed: u64,
) -> Result<Vec<Sample>, String> {
    let mut rng = StdRng::seed_from_u64(seed);
    keeper
        .reconcile(Trigger::Sweep)
        .await
        .map_err(|error| error.to_string())?;
    let embedder = keeper.embedder().clone();
    let space = embedder.space().ok_or("no embedding offer resolves")?;
    let since = if consented {
        None
    } else {
        Some(
            install_boundary(keeper.db())
                .await
                .ok_or("the install boundary is not established")?,
        )
    };
    let axes_key = super::vibes::axis_key(&space.provider, &space.model, space.resource_dims);
    let target = Target {
        axes_key: &axes_key,
        embedder: embedder.as_ref(),
        generation: keeper.generation(),
        model: &space.model,
    };
    let outcome = recompute(keeper, target, since, budget, &mut rng, Finish::Return)
        .await
        .map_err(|error| error.to_string())?;
    match outcome {
        Outcome::Embedded(samples) => Ok(samples),
        Outcome::NotEnough(counts) => Err(AxesError::TooFew {
            counts,
            needed: budget.min_per_class,
        }
        .to_string()),
        Outcome::Wait(_) => Err(format!(
            "stopped at the first provider failure, without retrying: {}",
            embedder.health().last_error.unwrap_or_default()
        )),
        Outcome::Superseded | Outcome::Stored(_) => {
            Err("the embedding space changed under the sample".to_string())
        }
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as i64)
}

pub(crate) async fn step(
    keeper: &SpaceKeeper,
    vibes: &VibeState,
    consented: bool,
    budget: Budget,
    rng: &mut StdRng,
) -> u64 {
    match keeper.reconcile(Trigger::Sweep).await {
        Ok(Reconciled::Unresolved) => return IDLE_SECS,
        Ok(_) => {}
        Err(error) => {
            log::warn!(target: VIBES_TARGET, "vibe axes: reconciling the embedding space failed: {error}");
            return RETRY_SECS;
        }
    }
    let generation = keeper.generation();
    let embedder = keeper.embedder().clone();
    let Some(space) = embedder.space() else {
        return IDLE_SECS;
    };
    if vibes.covers(
        &super::vibes::axis_key(&space.provider, &space.model, space.resource_dims),
        space.resource_dims,
    ) {
        keeper.set_vibe_progress(generation, VibeAxesProgress::Ready);
        return IDLE_SECS;
    }
    if let Some(VibeAxesProgress::NotEnoughHistory { retry_at, .. }) = keeper.vibe_progress() {
        let left = retry_at - now_millis();
        if left > 0 {
            return (left as u64 / 1000).max(1);
        }
    }
    let health = embedder.health();
    if !health.configured {
        return IDLE_SECS;
    }
    if !embedder.ready() {
        return gate_wait(embedder.as_ref());
    }
    let since = if consented {
        None
    } else {
        match install_boundary(keeper.db()).await {
            Some(boundary) => Some(boundary),
            None => return RETRY_SECS,
        }
    };

    let axes_key = super::vibes::axis_key(&space.provider, &space.model, space.resource_dims);
    let target = Target {
        axes_key: &axes_key,
        embedder: embedder.as_ref(),
        generation,
        model: &space.model,
    };
    match recompute(keeper, target, since, budget, rng, Finish::Store).await {
        Ok(Outcome::Stored(set)) => {
            log::info!(
                target: VIBES_TARGET,
                "vibe axes: learned for {} at {} from this workspace's history",
                set.model,
                set.dims
            );
            vibes.insert(set);
            keeper.set_vibe_progress(generation, VibeAxesProgress::Ready);
            IDLE_SECS
        }
        Ok(Outcome::NotEnough(counts)) => {
            log::info!(
                target: VIBES_TARGET,
                "vibe axes: {} for {}; colours stay neutral and history is sampled again in {}s",
                AxesError::TooFew { counts, needed: budget.min_per_class },
                space.model,
                NOT_ENOUGH_RETRY_SECS
            );
            keeper.set_vibe_progress(
                generation,
                VibeAxesProgress::NotEnoughHistory {
                    counts,
                    needed: budget.min_per_class,
                    retry_at: now_millis() + (NOT_ENOUGH_RETRY_SECS * 1000) as i64,
                },
            );
            NOT_ENOUGH_RETRY_SECS
        }
        Ok(Outcome::Wait(seconds)) => seconds,
        Ok(Outcome::Superseded | Outcome::Embedded(_)) => 1,
        Err(error) => {
            log::warn!(target: VIBES_TARGET, "vibe axes: storage failed: {error}");
            RETRY_SECS
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Finish {
    Store,
    Return,
}

enum Outcome {
    Stored(AxisSet),
    Embedded(Vec<Sample>),
    NotEnough(ClassCounts),
    Wait(u64),
    Superseded,
}

#[derive(Debug, Clone, PartialEq)]
struct SampleRow {
    event_id: String,
    position: RunPosition,
    in_distribution: bool,
    vector: Option<Vec<f32>>,
    dims: Option<u32>,
}

struct Target<'a> {
    axes_key: &'a str,
    embedder: &'a dyn Embed,
    generation: u64,
    model: &'a str,
}

async fn recompute(
    keeper: &SpaceKeeper,
    target: Target<'_>,
    since: Option<i64>,
    budget: Budget,
    rng: &mut StdRng,
    finish: Finish,
) -> DbResult<Outcome> {
    let Target {
        axes_key,
        embedder,
        generation,
        model,
    } = target;
    let db = keeper.db().as_ref();
    let mut rows = load_samples(db, axes_key).await?;
    if rows.is_empty() {
        keeper.set_vibe_progress(generation, VibeAxesProgress::Sampling);
        log::info!(target: VIBES_TARGET, "vibe axes: sampling history to learn axes for {model}");
        rows = draw_sample(db, since, budget, rng).await?;
        let counts = ClassCounts::of(rows.iter().map(|row| (&row.position, row.in_distribution)));
        if !counts.enough(budget.min_per_class) {
            return Ok(Outcome::NotEnough(counts));
        }
        let Some(_guard) = keeper.guard(generation).await else {
            return Ok(Outcome::Superseded);
        };
        insert_samples(db, axes_key, &rows).await?;
    }

    loop {
        let total = rows.len() as u64;
        let embedded = rows.iter().filter(|row| row.vector.is_some()).count() as u64;
        keeper.set_vibe_progress(generation, VibeAxesProgress::Embedding { embedded, total });
        let pending: Vec<String> = rows
            .iter()
            .filter(|row| row.vector.is_none())
            .take(budget.chunk)
            .map(|row| row.event_id.clone())
            .collect();
        if pending.is_empty() {
            break;
        }

        let texts = load_texts(db, &pending).await?;
        let (ids, texts): (Vec<String>, Vec<String>) = pending
            .iter()
            .filter_map(|id| texts.get(id).map(|text| (id.clone(), text.clone())))
            .unzip();
        let unreadable: Vec<String> = pending.into_iter().filter(|id| !ids.contains(id)).collect();
        if !unreadable.is_empty() {
            let Some(_guard) = keeper.guard(generation).await else {
                return Ok(Outcome::Superseded);
            };
            delete_samples(db, axes_key, &unreadable).await?;
            rows.retain(|row| !unreadable.contains(&row.event_id));
        }
        if ids.is_empty() {
            continue;
        }

        if keeper.generation() != generation {
            return Ok(Outcome::Superseded);
        }
        match embedder
            .embed_at(
                generation,
                Lane::Background,
                Corpus::Resources,
                Purpose::Document,
                texts,
            )
            .await
        {
            Ok(reply) => {
                let Some(guard) = keeper.guard(generation).await else {
                    return Ok(Outcome::Superseded);
                };
                if reply.model != model {
                    return Ok(Outcome::Superseded);
                }
                if rows
                    .iter()
                    .any(|row| row.dims.is_some_and(|dims| dims != reply.dims))
                {
                    clear_samples(db, axes_key).await?;
                    return Ok(Outcome::Superseded);
                }
                store_vectors(db, axes_key, &ids, &reply.vectors, reply.dims).await?;
                let vectors: HashMap<&String, &Vec<f32>> = ids.iter().zip(&reply.vectors).collect();
                for row in rows.iter_mut() {
                    if let Some(vector) = vectors.get(&row.event_id) {
                        row.vector = Some((*vector).clone());
                        row.dims = Some(reply.dims);
                    }
                }
                drop(guard);
                tokio::time::sleep(budget.pause).await;
            }
            Err(EmbedFailure::Superseded) => return Ok(Outcome::Superseded),
            Err(EmbedFailure::Unconfigured) => return Ok(Outcome::Wait(IDLE_SECS)),
            Err(
                EmbedFailure::Paused { .. }
                | EmbedFailure::Failed(_)
                | EmbedFailure::NotReady(_)
                | EmbedFailure::TimedOut(_),
            ) => {
                return Ok(Outcome::Wait(gate_wait(embedder)));
            }
            Err(EmbedFailure::Rejected(reason)) => {
                log::warn!(
                    target: VIBES_TARGET,
                    "vibe axes: {} sampled events were refused and leave the sample: {reason}",
                    ids.len()
                );
                let Some(_guard) = keeper.guard(generation).await else {
                    return Ok(Outcome::Superseded);
                };
                delete_samples(db, axes_key, &ids).await?;
                rows.retain(|row| !ids.contains(&row.event_id));
                return Ok(Outcome::Wait(REJECTED_PAUSE_SECS));
            }
        }
    }

    let samples: Vec<Sample> = rows
        .into_iter()
        .filter_map(|row| {
            Some(Sample {
                vector: row.vector?,
                position: row.position,
                in_distribution: row.in_distribution,
            })
        })
        .collect();
    if finish == Finish::Return {
        return Ok(Outcome::Embedded(samples));
    }
    let axes = compute_axes(axes_key, &samples, budget.min_per_class);
    let Some(_guard) = keeper.guard(generation).await else {
        return Ok(Outcome::Superseded);
    };
    match axes {
        Ok(set) => {
            let counts = ClassCounts::of(samples.iter().map(|s| (&s.position, s.in_distribution)));
            store_axes(db, &set, &counts).await?;
            Ok(Outcome::Stored(set))
        }
        Err(AxesError::TooFew { counts, .. }) => {
            clear_samples(db, axes_key).await?;
            Ok(Outcome::NotEnough(counts))
        }
        Err(AxesError::MixedWidths) => {
            clear_samples(db, axes_key).await?;
            Ok(Outcome::Superseded)
        }
    }
}

struct Reservoir<T> {
    cap: usize,
    seen: usize,
    kept: Vec<T>,
}

impl<T> Reservoir<T> {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            seen: 0,
            kept: Vec::new(),
        }
    }

    fn offer(&mut self, item: T, rng: &mut StdRng) {
        self.seen += 1;
        if self.kept.len() < self.cap {
            self.kept.push(item);
        } else {
            let slot = rng.gen_range(0..self.seen);
            if slot < self.cap {
                self.kept[slot] = item;
            }
        }
    }

    fn full(&self) -> bool {
        self.seen >= self.cap
    }
}

struct Step {
    id: String,
    is_error: bool,
    candidate: bool,
}

async fn draw_sample(
    db: &LocalDb,
    since: Option<i64>,
    budget: Budget,
    rng: &mut StdRng,
) -> DbResult<Vec<SampleRow>> {
    let archived = |run: &str| {
        if db.has_evicted_history() {
            archived_run_sql(db, run)
        } else {
            "0".to_string()
        }
    };
    let mut runs: Vec<String> = match since {
        None => {
            db.query_all(
                format!("SELECT id FROM runs WHERE NOT {}", archived("runs.id")),
                (),
                |row| row.text(0),
            )
            .await?
        }
        Some(since) => {
            db.query_all(
                format!(
                    "SELECT DISTINCT run_id FROM turns
                      WHERE created_at >= ?1 AND run_id IS NOT NULL AND NOT {}",
                    archived("turns.run_id")
                ),
                params![since],
                |row| row.text(0),
            )
            .await?
        }
    };
    runs.shuffle(rng);

    let mut classes: [Reservoir<(String, RunPosition)>; 4] =
        std::array::from_fn(|_| Reservoir::new(budget.per_class));
    let mut distribution = Reservoir::new(budget.distribution);
    for (visited, run_id) in runs.iter().take(budget.max_runs).enumerate() {
        let steps = run_steps(db, run_id).await?;
        let errors: Vec<bool> = steps.iter().map(|step| step.is_error).collect();
        for (step, position) in steps.into_iter().zip(run_positions(&errors)) {
            if !step.candidate {
                continue;
            }
            let class = |side: Option<Side>, positive: usize| match side {
                Some(Side::Positive) => Some(positive),
                Some(Side::Negative) => Some(positive + 1),
                None => None,
            };
            for slot in [class(position.phase(), 0), class(position.friction(), 2)]
                .into_iter()
                .flatten()
            {
                classes[slot].offer((step.id.clone(), position), rng);
            }
            distribution.offer((step.id, position), rng);
        }
        if visited + 1 >= budget.min_runs
            && distribution.full()
            && classes.iter().all(Reservoir::full)
        {
            break;
        }
        tokio::task::yield_now().await;
    }

    let mut chosen: HashMap<String, (RunPosition, bool)> = HashMap::new();
    for (event_id, position) in classes.into_iter().flat_map(|reservoir| reservoir.kept) {
        chosen.entry(event_id).or_insert((position, false));
    }
    for (event_id, position) in distribution.kept {
        chosen.insert(event_id, (position, true));
    }
    let mut rows: Vec<SampleRow> = chosen
        .into_iter()
        .map(|(event_id, (position, in_distribution))| SampleRow {
            event_id,
            position,
            in_distribution,
            vector: None,
            dims: None,
        })
        .collect();
    rows.sort_by(|a, b| a.event_id.cmp(&b.event_id));
    Ok(rows)
}

async fn run_steps(db: &LocalDb, run_id: &str) -> DbResult<Vec<Step>> {
    let rows = db
        .query_all(
            "SELECT id, event_type,
                    COALESCE(storage_mode, 'full') = 'full',
                    CASE WHEN event_type = 'tool_result' AND COALESCE(storage_mode, 'full') = 'full'
                              AND json_valid(data)
                         THEN COALESCE(json_extract(data, '$.isError') = 1, 0) ELSE 0 END,
                    CASE WHEN event_type = 'assistant' AND COALESCE(storage_mode, 'full') = 'full'
                              AND json_valid(data)
                         THEN COALESCE(length(json_extract(data, '$.content')), 0)
                            + COALESCE(length(json_extract(data, '$.thinking')), 0)
                         ELSE 0 END
               FROM events WHERE run_id = ?1 ORDER BY sequence",
            params![run_id],
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.i64(2)? != 0,
                    row.i64(3)? != 0,
                    row.i64(4)? > 0,
                ))
            },
        )
        .await?;
    let archived: Vec<String> = rows
        .iter()
        .filter(|(_, kind, stored, _, _)| !stored && (kind == "tool_result" || kind == "assistant"))
        .map(|(id, ..)| id.clone())
        .collect();
    let mut restored_errors = std::collections::HashSet::new();
    let mut restored_prose = std::collections::HashSet::new();
    for event in load_events(db, &mut HistoryReader::new(db), &archived).await? {
        let is_error = serde_json::from_str::<serde_json::Value>(&event.data)
            .ok()
            .and_then(|data| data.get("isError").and_then(|flag| flag.as_bool()))
            .unwrap_or(false);
        let has_prose =
            extract_embeddable_text(&event.data).is_some_and(|text| !text.trim().is_empty());
        if event.event_type == "tool_result" && is_error {
            restored_errors.insert(event.id);
        } else if event.event_type == "assistant" && has_prose {
            restored_prose.insert(event.id);
        }
    }
    Ok(rows
        .into_iter()
        .map(|(id, kind, _, is_error, has_prose)| Step {
            is_error: is_error || restored_errors.contains(&id),
            candidate: kind == "assistant" && (has_prose || restored_prose.contains(&id)),
            id,
        })
        .collect())
}

fn vibe_events_sql(count: usize) -> String {
    let placeholders = (1..=count)
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT {} FROM events WHERE id IN ({placeholders})",
        HotRow::columns(None)
    )
}

async fn load_events(
    db: &LocalDb,
    reader: &mut HistoryReader<'_>,
    ids: &[String],
) -> DbResult<Vec<crate::models::Event>> {
    let mut selected = Vec::new();
    for page in ids.chunks(256) {
        let values: Vec<Value> = page.iter().map(|id| Value::Text(id.clone())).collect();
        selected.extend(
            db.query_all(vibe_events_sql(page.len()), values, |row| {
                HotRow::from_row_at(row, 0)
            })
            .await?,
        );
    }
    let rows = reader
        .hydrate_selected_hot_rows(selected, EventFilter::default())
        .await?;
    Ok(rows
        .into_iter()
        .filter(|row| row.reconstruction != cairn_core_base::storage::Reconstruction::Undecodable)
        .map(|row| row.event)
        .collect())
}

async fn load_texts(db: &LocalDb, ids: &[String]) -> DbResult<HashMap<String, String>> {
    let mut texts = HashMap::new();
    let mut history = HistoryReader::new(db);
    for event in load_events(db, &mut history, ids).await? {
        if let Some(text) = extract_embeddable_text(&event.data) {
            let text = text.trim().to_string();
            if !text.is_empty() {
                texts.insert(event.id, text);
            }
        }
    }
    Ok(texts)
}

async fn load_samples(db: &LocalDb, model: &str) -> DbResult<Vec<SampleRow>> {
    db.query_all(
        "SELECT event_id, run_progress, dist_prev_error, in_distribution, embedding, dims
           FROM vibe_axis_samples WHERE model = ?1 ORDER BY event_id",
        params![model],
        |row| {
            Ok(SampleRow {
                event_id: row.text(0)?,
                position: RunPosition {
                    run_progress: row.f64(1)?,
                    dist_prev_error: row.opt_i64(2)?,
                    dist_next_error: None,
                },
                in_distribution: row.i64(3)? != 0,
                vector: row.opt_blob(4)?.map(|bytes| vector::from_bytes(&bytes)),
                dims: row.opt_i64(5)?.map(|dims| dims as u32),
            })
        },
    )
    .await
}

async fn insert_samples(db: &LocalDb, model: &str, rows: &[SampleRow]) -> DbResult<()> {
    let model = model.to_string();
    let rows = rows.to_vec();
    db.write(move |conn| {
        let (model, rows) = (model.clone(), rows.clone());
        Box::pin(async move {
            for row in rows {
                conn.execute(
                    "INSERT OR REPLACE INTO vibe_axis_samples(model, event_id, run_progress,
                                                              dist_prev_error, in_distribution)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        model.as_str(),
                        row.event_id.as_str(),
                        row.position.run_progress,
                        row.position.dist_prev_error,
                        row.in_distribution as i64
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

async fn store_vectors(
    db: &LocalDb,
    model: &str,
    ids: &[String],
    vectors: &[Vec<f32>],
    dims: u32,
) -> DbResult<()> {
    let model = model.to_string();
    let rows: Vec<(String, Vec<u8>)> = ids
        .iter()
        .zip(vectors)
        .map(|(id, v)| (id.clone(), vector::to_bytes(v)))
        .collect();
    db.write(move |conn| {
        let (model, rows) = (model.clone(), rows.clone());
        Box::pin(async move {
            for (id, bytes) in rows {
                conn.execute(
                    "UPDATE vibe_axis_samples SET embedding = ?1, dims = ?2
                      WHERE model = ?3 AND event_id = ?4",
                    params![bytes, dims as i64, model.as_str(), id.as_str()],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

async fn delete_samples(db: &LocalDb, model: &str, ids: &[String]) -> DbResult<()> {
    for id in ids {
        db.execute(
            "DELETE FROM vibe_axis_samples WHERE model = ?1 AND event_id = ?2",
            params![model, id.as_str()],
        )
        .await?;
    }
    Ok(())
}

async fn clear_samples(db: &LocalDb, model: &str) -> DbResult<()> {
    db.execute(
        "DELETE FROM vibe_axis_samples WHERE model = ?1",
        params![model],
    )
    .await?;
    Ok(())
}

async fn store_axes(db: &LocalDb, set: &AxisSet, counts: &ClassCounts) -> DbResult<()> {
    let axes = serde_json::to_string(set).unwrap_or_default();
    let counts = serde_json::to_string(counts).unwrap_or_default();
    let model = set.model.clone();
    let dims = set.dims as i64;
    let now = now_millis() / 1000;
    db.write(move |conn| {
        let (axes, counts, model) = (axes.clone(), counts.clone(), model.clone());
        Box::pin(async move {
            conn.execute(
                "INSERT OR REPLACE INTO vibe_axes(model, dims, axes, counts, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![model.as_str(), dims, axes.as_str(), counts.as_str(), now],
            )
            .await?;
            conn.execute(
                "DELETE FROM vibe_axis_samples WHERE model = ?1",
                params![model.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

pub async fn load_stored_axes(db: &LocalDb) -> DbResult<Vec<AxisSet>> {
    let rows = db
        .query_all("SELECT model, dims, axes FROM vibe_axes", (), |row| {
            Ok((row.text(0)?, row.i64(1)?, row.text(2)?))
        })
        .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(model, dims, axes)| match serde_json::from_str::<AxisSet>(&axes) {
            Ok(mut set) => {
                set.model = model;
                Some(set)
            },
            Err(error) => {
                log::warn!(target: VIBES_TARGET, "vibe axes: the stored set for {model} at {dims} does not parse: {error}");
                None
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::embeddings::embedder::stub::StubEmbed;
    use crate::embeddings::space::tests::{count, keeper};

    const BUDGET: Budget = Budget {
        per_class: 8,
        distribution: 10,
        min_per_class: 4,
        min_runs: 3,
        max_runs: 100,
        chunk: 5,
        pause: Duration::ZERO,
    };

    fn rng() -> StdRng {
        StdRng::seed_from_u64(7)
    }

    async fn db(name: &str) -> Arc<LocalDb> {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
              VALUES ('workspace-1', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('project-1', 'workspace-1', 'Project', 'proj', '/tmp/project', 1, 1);",
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_sample_is_drawn_from_runs_that_were_not_archived() {
        use cairn_db::storage::history_pack::testing::{
            archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
            seed_hot_tail,
        };
        let db = cairn_core_base::storage::migrated_test_db("vibe-sample-archived.db").await;
        seed_fixture_execution(&db, "sample").await;
        resolve_fixture_issue(&db, 1).await;
        publish_for_test(&db, "exec-1").await;
        archive_for_test(&db).await;
        seed_hot_tail(&db, "sample").await;

        let budget = Budget {
            min_runs: 1,
            max_runs: 1,
            ..BUDGET
        };
        for since in [None, Some(0)] {
            for seed in 0..16 {
                let sample = draw_sample(&db, since, budget, &mut StdRng::seed_from_u64(seed))
                    .await
                    .unwrap();
                let ids: Vec<&str> = sample.iter().map(|row| row.event_id.as_str()).collect();
                assert_eq!(
                    ids,
                    ["sample-tail", "sample-tail-runless"],
                    "since {since:?}, seed {seed}"
                );
            }
        }
    }

    async fn seed_run(db: &LocalDb, run_id: &str, events: &[(&str, serde_json::Value)]) {
        db.execute(
            "INSERT INTO runs(id, project_id, status, session_id, created_at, updated_at)
             VALUES (?1, 'project-1', 'live', ?1, 10, 10)",
            params![run_id],
        )
        .await
        .unwrap();
        for (index, (event_type, data)) in events.iter().enumerate() {
            db.execute(
                "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                    created_at)
                 VALUES (?1, ?2, ?2, ?3, 10, ?4, ?5, 10)",
                params![
                    format!("{run_id}-{index}"),
                    run_id,
                    index as i64,
                    *event_type,
                    data.to_string()
                ],
            )
            .await
            .unwrap();
        }
    }

    async fn seed_history(db: &LocalDb, runs: usize) {
        for run in 0..runs {
            let events: Vec<(&str, serde_json::Value)> = (0..40)
                .map(|i| {
                    if i % 2 == 0 {
                        let content = format!("run {run} step {i} {}", "x".repeat(i));
                        ("assistant", serde_json::json!({ "content": content }))
                    } else {
                        let error = i == 11 || i == 31;
                        (
                            "tool_result",
                            serde_json::json!({ "isError": error, "toolResult": "r" }),
                        )
                    }
                })
                .collect();
            seed_run(db, &format!("run-{run}"), &events).await;
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn thin_history_stores_nothing_and_says_so() {
        let db = db("vibes-thin.db").await;
        seed_history(&db, 1).await;
        let stub = Arc::new(StubEmbed::new("local-m", 4));
        let (keeper, _worker) = keeper(db.clone(), stub.clone());
        let vibes = VibeState::from_bundled();

        assert_eq!(
            step(&keeper, &vibes, true, BUDGET, &mut rng()).await,
            NOT_ENOUGH_RETRY_SECS
        );
        let Some(VibeAxesProgress::NotEnoughHistory { counts, needed, .. }) =
            keeper.vibe_progress()
        else {
            panic!("{:?}", keeper.vibe_progress());
        };
        assert_eq!(needed, BUDGET.min_per_class);
        assert_eq!(counts.friction_positive, 2);
        assert_eq!(counts.phase_positive, 3);
        assert!(!vibes.covers("local-m", Some(4)));
        assert!(stub.calls().is_empty(), "nothing is embedded for a refusal");
        assert_eq!(count(&db, "SELECT COUNT(*) FROM vibe_axes").await, 0);
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM vibe_axis_samples").await,
            0
        );

        let wait = step(&keeper, &vibes, true, BUDGET, &mut rng()).await;
        assert!(wait > 60 && wait <= NOT_ENOUGH_RETRY_SECS, "{wait}");
    }

    #[tokio::test]
    async fn vibe_selected_ids_keep_pack_and_quarantine_parity() {
        use cairn_core_base::storage::history_pack::testing::{
            publish_for_test, read_both, seed_fixture_execution,
        };
        use cairn_core_base::storage::quarantine::{
            quarantine, QuarantineSet, TRANSCRIPT_EVENT_SINK,
        };
        let db = cairn_core_base::storage::migrated_test_db("vibe-selected-parity").await;
        let events = seed_fixture_execution(&db, "vibe-selected-parity").await;
        let ids = vec![events.restored.clone(), events.second_run];
        publish_for_test(&db, "exec-1").await;
        let (hot, pack) = read_both(&db, || load_texts(&db, &ids)).await;
        let hot = hot.unwrap();
        assert_eq!(hot, pack.unwrap());
        assert_eq!(hot[&events.restored], "the restored body");
        let source = tempfile::tempdir().unwrap();
        quarantine().install_for(
            source.path(),
            QuarantineSet::from_entries([(
                TRANSCRIPT_EVENT_SINK.to_string(),
                events.restored.clone(),
                "vibe-test".to_string(),
            )]),
        );
        let (hot, pack) = read_both(&db, || load_texts(&db, &ids)).await;
        quarantine().install_for(source.path(), QuarantineSet::default());
        let hot = hot.unwrap();
        assert_eq!(hot, pack.unwrap());
        assert!(!hot.values().any(|text| text.contains("the restored body")));
    }

    #[tokio::test]
    async fn vibe_metadata_and_body_id_plan_uses_primary_key_at_production_size() {
        let db = cairn_core_base::storage::migrated_test_db("vibe-id-plan").await;
        let binds = (0..256)
            .map(|n| Value::Text(format!("event-{n}")))
            .collect();
        let plan = cairn_core_base::storage::query_plan(&db, &vibe_events_sql(256), binds).await;
        assert!(
            plan.contains("SEARCH events") && plan.contains("sqlite_autoindex_events"),
            "{plan}"
        );
        assert!(
            !plan.contains("SCAN events") && !cairn_core_base::storage::plan_has_sort(&plan),
            "{plan}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_run_is_labelled_from_sql_without_loading_its_results() {
        let db = db("vibes-steps.db").await;
        seed_run(
            &db,
            "r",
            &[
                ("assistant", serde_json::json!({ "content": "hello" })),
                ("assistant", serde_json::json!({ "thinking": "hmm" })),
                ("assistant", serde_json::json!({ "toolUses": [] })),
                ("tool_result", serde_json::json!({ "isError": true })),
                ("tool_result", serde_json::json!({ "isError": false })),
                ("tool_result", serde_json::json!({})),
                ("user", serde_json::json!({ "content": "hi" })),
            ],
        )
        .await;
        let steps = run_steps(&db, "r").await.unwrap();
        let errors: Vec<bool> = steps.iter().map(|step| step.is_error).collect();
        let candidates: Vec<bool> = steps.iter().map(|step| step.candidate).collect();
        assert_eq!(errors, [false, false, false, true, false, false, false]);
        assert_eq!(candidates, [true, true, false, false, false, false, false]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_archived_event_that_does_not_decode_is_not_drawn() {
        let db = db("vibes-archived.db").await;
        seed_run(
            &db,
            "r",
            &[
                ("assistant", serde_json::json!({ "content": "stub" })),
                ("tool_result", serde_json::json!({ "isError": true })),
            ],
        )
        .await;
        db.execute("UPDATE events SET storage_mode = 'zstd'", ())
            .await
            .unwrap();
        let steps = run_steps(&db, "r").await.unwrap();
        assert!(steps.iter().all(|step| !step.candidate && !step.is_error));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stored_axes_are_keyed_by_model_and_dims() {
        let db = db("vibes-store.db").await;
        let set = |model: &str, dims: u32, first: f32| AxisSet {
            model: model.into(),
            dims,
            axes: vec![crate::embeddings::vibes::VibeAxis {
                name: "phase".into(),
                vector: vec![first; dims as usize],
                percentiles: vec![0.0; 101],
            }],
        };
        let counts = ClassCounts::default();
        for stored in [
            set("m", 4, 1.0),
            set("m", 8, 1.0),
            set("n", 4, 1.0),
            set("m", 4, 2.0),
        ] {
            store_axes(&db, &stored, &counts).await.unwrap();
        }
        let mut loaded = load_stored_axes(&db).await.unwrap();
        loaded.sort_by(|a, b| (&a.model, a.dims).cmp(&(&b.model, b.dims)));
        let keys: Vec<(&str, u32)> = loaded.iter().map(|s| (s.model.as_str(), s.dims)).collect();
        assert_eq!(keys, [("m", 4), ("m", 8), ("n", 4)]);
        assert_eq!(loaded[0], set("m", 4, 2.0), "the same space is replaced");

        let stub = Arc::new(StubEmbed::new("m", 4));
        stub.set_space("local", "m", 4);
        let (first, _worker) = keeper(db.clone(), stub.clone());
        first.reconcile(Trigger::Startup).await.unwrap();
        drop(first);

        let (reopened, _worker) = keeper(db.clone(), stub);
        reopened.reconcile(Trigger::Startup).await.unwrap();
        let vibes = VibeState::empty();
        for axes in load_stored_axes(&db).await.unwrap() {
            vibes.insert(axes);
        }
        step(&reopened, &vibes, true, BUDGET, &mut rng()).await;
        assert_eq!(reopened.vibe_progress(), Some(VibeAxesProgress::Ready));
        assert!(!vibes.covers(
            &super::super::vibes::axis_key("other", "m", Some(4)),
            Some(4)
        ));
    }
}
