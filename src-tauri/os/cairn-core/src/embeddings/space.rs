use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use cairn_db::turso::params;

use super::embedder::{Embed, EmbedSpace, VectorKey};
use super::turns::TurnProgress;
use super::vibe_recompute::VibeAxesProgress;
use super::worker::EmbedSender;
use super::EmbedJob;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

pub const SPACE_TARGET: &str = "embeddings::space";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    Startup,
    SettingsChange,
    Sweep,
}

impl fmt::Display for Trigger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Startup => "startup",
            Self::SettingsChange => "settings change",
            Self::Sweep => "sweep",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reconciled {
    Unchanged,
    Recorded,
    Switched,
    Unresolved,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceProgress {
    pub embedded: u64,
    pub eligible: u64,
}

impl fmt::Display for EmbedSpace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let width = |dims: Option<u32>| dims.map_or("?".to_string(), |dims| dims.to_string());
        write!(
            f,
            "{}/{} (turns {}, resources {})",
            self.provider,
            self.model,
            width(self.turn_dims),
            width(self.resource_dims)
        )
    }
}

fn same_space(recorded: &EmbedSpace, active: &EmbedSpace) -> bool {
    let width = |a: Option<u32>, b: Option<u32>| a.zip(b).is_none_or(|(a, b)| a == b);
    recorded.provider == active.provider
        && recorded.model == active.model
        && width(recorded.turn_dims, active.turn_dims)
        && width(recorded.resource_dims, active.resource_dims)
}

pub async fn recorded_space(db: &LocalDb) -> DbResult<Option<EmbedSpace>> {
    let row = db
        .query_opt(
            "SELECT provider, model, turn_dims, resource_dims FROM embedding_state WHERE id = 1",
            (),
            |row| {
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.opt_i64(2)?,
                    row.opt_i64(3)?,
                ))
            },
        )
        .await?;
    Ok(match row {
        Some((Some(provider), Some(model), turn_dims, resource_dims)) => Some(EmbedSpace {
            provider,
            model,
            turn_dims: turn_dims.map(|dims| dims as u32),
            resource_dims: resource_dims.map(|dims| dims as u32),
        }),
        _ => None,
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Purged {
    turns: u64,
    resources: u64,
    positions: u64,
}

impl Purged {
    fn any(&self) -> bool {
        self.turns + self.resources + self.positions > 0
    }
}

async fn qualify_legacy_axes(db: &LocalDb, space: &EmbedSpace) -> DbResult<()> {
    let Some(width) = space.resource_dims else {
        return Ok(());
    };
    let model = space.model.clone();
    let key = super::vibes::axis_key(&space.provider, &model, Some(width));
    let width = i64::from(width);
    db.write(move |conn| {
        let (model, key) = (model.clone(), key.clone());
        Box::pin(async move {
            conn.execute(
                "UPDATE OR IGNORE vibe_axes SET model = ?1 WHERE model = ?2 AND dims = ?3",
                params![key.as_str(), model.as_str(), width],
            )
            .await?;
            conn.execute(
                "UPDATE OR IGNORE vibe_axis_samples SET model = ?1
                 WHERE model = ?2 AND (dims IS NULL OR dims = ?3)",
                params![key.as_str(), model.as_str(), width],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

async fn purge_and_record(
    db: &LocalDb,
    space: &EmbedSpace,
    provider_changed: bool,
) -> DbResult<Purged> {
    let model = space.model.clone();
    let provider = space.provider.clone();
    let turn_dims = space.turn_dims.map(i64::from);
    let resource_dims = space.resource_dims.map(i64::from);
    db.write(move |conn| {
        let (model, provider) = (model.clone(), provider.clone());
        Box::pin(async move {
            let turns = conn
                .execute(
                    "DELETE FROM turn_embeddings
                      WHERE dims > 0 AND (?3 OR model != ?1 OR (?2 IS NOT NULL AND dims != ?2))",
                    params![model.as_str(), turn_dims, provider_changed],
                )
                .await?;
            let resources = conn
                .execute(
                    "DELETE FROM resource_embeddings
                      WHERE dims > 0 AND (?3 OR model != ?1 OR (?2 IS NOT NULL AND dims != ?2))",
                    params![model.as_str(), resource_dims, provider_changed],
                )
                .await?;
            let positions = conn
                .execute(
                    "DELETE FROM session_positions
                      WHERE ?3 OR model != ?1 OR (?2 IS NOT NULL AND dims != ?2)",
                    params![model.as_str(), resource_dims, provider_changed],
                )
                .await?;
            conn.execute(
                "UPDATE embedding_state
                    SET provider = ?1, model = ?2, turn_dims = ?3, resource_dims = ?4,
                        turn_walk_head = NULL, turn_walk_tail = NULL,
                        turn_walk_open = '[]', turn_walk_epoch = turn_walk_epoch + 1
                  WHERE id = 1",
                params![provider.as_str(), model.as_str(), turn_dims, resource_dims],
            )
            .await?;
            Ok(Purged {
                turns,
                resources,
                positions,
            })
        })
    })
    .await
}

// WHY: The orchestrator owns the shared state, not a keeper whose embedder holds the orchestrator.
#[derive(Debug, Default)]
pub struct SpaceState {
    pub(crate) lock: Arc<tokio::sync::Mutex<()>>,
    generation: AtomicU64,
    resources: Mutex<Option<ResourceProgress>>,
    turns: Mutex<Option<CachedTurns>>,
    vibes: Mutex<Option<VibeAxesProgress>>,
    resumed: tokio::sync::Notify,
}

impl SpaceState {
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    pub(crate) fn retire(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) async fn guard(&self, generation: u64) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let guard = self.lock.clone().lock_owned().await;
        (self.generation() == generation).then_some(guard)
    }
}

const TURN_COUNT_TTL: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Debug, Clone)]
struct CachedTurns {
    generation: u64,
    key: VectorKey,
    since: Option<i64>,
    at: std::time::Instant,
    progress: TurnProgress,
}

pub struct SpaceKeeper {
    db: Arc<LocalDb>,
    embedder: Arc<dyn Embed>,
    worker: Arc<Mutex<Option<EmbedSender>>>,
    state: Arc<SpaceState>,
}

impl SpaceKeeper {
    pub fn new(
        db: Arc<LocalDb>,
        embedder: Arc<dyn Embed>,
        worker: Arc<Mutex<Option<EmbedSender>>>,
    ) -> Self {
        Self::with_state(db, embedder, worker, Arc::default())
    }

    pub fn with_state(
        db: Arc<LocalDb>,
        embedder: Arc<dyn Embed>,
        worker: Arc<Mutex<Option<EmbedSender>>>,
        state: Arc<SpaceState>,
    ) -> Self {
        Self {
            db,
            embedder,
            worker,
            state,
        }
    }

    pub fn embedder(&self) -> &Arc<dyn Embed> {
        &self.embedder
    }

    pub fn db(&self) -> &Arc<LocalDb> {
        &self.db
    }

    pub fn generation(&self) -> u64 {
        self.state.generation()
    }

    pub(crate) async fn guard(&self, generation: u64) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.state.guard(generation).await
    }

    pub async fn reconcile(&self, trigger: Trigger) -> DbResult<Reconciled> {
        let _one_at_a_time = self.state.lock.lock().await;
        let Some(active) = self.embedder.space() else {
            return Ok(Reconciled::Unresolved);
        };
        self.reconcile_locked(active, trigger).await
    }

    pub(crate) async fn reconcile_locked(
        &self,
        active: EmbedSpace,
        trigger: Trigger,
    ) -> DbResult<Reconciled> {
        let recorded = recorded_space(&self.db).await?;
        if let Some(recorded) = &recorded {
            if trigger != Trigger::Sweep {
                qualify_legacy_axes(&self.db, recorded).await?;
            }
            if same_space(recorded, &active) {
                let learned = (recorded.turn_dims.is_none() && active.turn_dims.is_some())
                    || (recorded.resource_dims.is_none() && active.resource_dims.is_some());
                if learned {
                    self.db
                        .execute(
                            "UPDATE embedding_state
                                SET turn_dims = COALESCE(turn_dims, ?1),
                                    resource_dims = COALESCE(resource_dims, ?2)
                              WHERE id = 1",
                            params![
                                active.turn_dims.map(i64::from),
                                active.resource_dims.map(i64::from)
                            ],
                        )
                        .await?;
                }
                return Ok(Reconciled::Unchanged);
            }
        }

        // WHY: Stored vectors omit the provider, so a provider switch must also purge matching rows.
        let provider_changed = recorded
            .as_ref()
            .is_some_and(|old| old.provider != active.provider);
        let purged = purge_and_record(&self.db, &active, provider_changed).await?;
        self.state.retire();
        *self
            .state
            .resources
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        *self.state.vibes.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.embedder.reset_health();
        if let Ok(worker) = self.worker.lock() {
            if let Some(worker) = worker.as_ref() {
                let _ = worker.send(EmbedJob::ResetSpace);
            }
        }

        match &recorded {
            Some(old) => {
                log::warn!(
                    target: SPACE_TARGET,
                    "embeddings: switched from {old} to {active} on {trigger}: deleted {} turn, {} resource and {} position vectors; history re-embeds",
                    purged.turns,
                    purged.resources,
                    purged.positions
                );
                Ok(Reconciled::Switched)
            }
            None if purged.any() => {
                log::warn!(
                    target: SPACE_TARGET,
                    "embeddings: recorded {active} on {trigger}: deleted {} turn, {} resource and {} position vectors from another space",
                    purged.turns,
                    purged.resources,
                    purged.positions
                );
                Ok(Reconciled::Recorded)
            }
            None => {
                log::info!(target: SPACE_TARGET, "embeddings: recorded {active} on {trigger}");
                Ok(Reconciled::Recorded)
            }
        }
    }

    pub(crate) fn wake_sweeps(&self) {
        self.state.resumed.notify_waiters();
    }

    pub async fn turn_progress(
        &self,
        key: &VectorKey,
        since: Option<i64>,
    ) -> DbResult<TurnProgress> {
        let generation = self.generation();
        let cached = self
            .state
            .turns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(cached) = cached.filter(|cached| {
            cached.generation == generation
                && cached.key == *key
                && cached.since == since
                && cached.at.elapsed() < TURN_COUNT_TTL
        }) {
            return Ok(cached.progress);
        }
        let progress = super::turns::turn_progress(&self.db, key, since).await?;
        *self.state.turns.lock().unwrap_or_else(|e| e.into_inner()) = Some(CachedTurns {
            generation,
            key: key.clone(),
            since,
            at: std::time::Instant::now(),
            progress,
        });
        Ok(progress)
    }

    pub fn resource_progress(&self) -> Option<ResourceProgress> {
        *self
            .state
            .resources
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn set_resource_progress(&self, generation: u64, progress: ResourceProgress) {
        let mut current = self
            .state
            .resources
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.generation() == generation {
            *current = Some(progress);
        }
    }

    pub fn vibe_progress(&self) -> Option<VibeAxesProgress> {
        self.state
            .vibes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn set_vibe_progress(&self, generation: u64, progress: VibeAxesProgress) {
        let mut current = self.state.vibes.lock().unwrap_or_else(|e| e.into_inner());
        if self.generation() == generation {
            *current = Some(progress);
        }
    }

    pub async fn backfill_paused(&self) -> DbResult<bool> {
        self.db
            .query_one(
                "SELECT backfill_paused FROM embedding_state WHERE id = 1",
                (),
                |row| Ok(row.i64(0)? != 0),
            )
            .await
    }

    pub async fn set_backfill_paused(&self, paused: bool) -> DbResult<()> {
        self.db
            .execute(
                "UPDATE embedding_state SET backfill_paused = ?1 WHERE id = 1",
                params![i64::from(paused)],
            )
            .await?;
        if !paused {
            self.state.resumed.notify_waiters();
        }
        Ok(())
    }

    pub(crate) async fn holds_backfill(&self) -> bool {
        self.backfill_paused().await.unwrap_or_else(|error| {
            log::warn!("embeddings: reading whether the backfill is paused failed: {error}");
            false
        })
    }

    #[doc(hidden)]
    pub async fn rest(&self, wait: std::time::Duration) {
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = self.state.resumed.notified() => {}
        }
    }

    pub(crate) fn note_resources_embedded(&self, generation: u64, embedded: u64) {
        if self.generation() != generation {
            return;
        }
        if let Some(progress) = self
            .state
            .resources
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            progress.embedded = (progress.embedded + embedded).min(progress.eligible);
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn keeper(
    db: Arc<LocalDb>,
    embedder: Arc<super::embedder::stub::StubEmbed>,
) -> (SpaceKeeper, tokio::sync::mpsc::UnboundedReceiver<EmbedJob>) {
    let (tx, rx) = EmbedSender::channel();
    (
        SpaceKeeper::new(db, embedder, Arc::new(Mutex::new(Some(tx)))),
        rx.jobs,
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::embeddings::embedder::stub::StubEmbed;
    use crate::embeddings::vector;
    use crate::log_capture::{capture_log, captured_log};

    pub(crate) async fn count(db: &LocalDb, sql: &str) -> i64 {
        db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
    }

    pub(crate) async fn seed_space(db: &LocalDb, tag: &str, model: &str, dims: u32) {
        let blob = vector::to_bytes(&vec![1.0; dims as usize]);
        for (suffix, dims, embedding) in [
            ("vec", dims as i64, blob.clone()),
            ("tomb", 0, Vec::new()),
            ("defer", -1, Vec::new()),
        ] {
            db.execute(
                "INSERT INTO turn_embeddings(turn_id, session_id, sequence, embedding, model,
                                             dims, created_at, updated_at)
                 VALUES (?1, 's', 1, ?2, ?3, ?4, 1, 1)",
                params![format!("{tag}-{suffix}"), embedding, model, dims],
            )
            .await
            .unwrap();
        }
        for (uri, dims, embedding) in [
            (format!("cairn://p/k/{tag}"), dims as i64, blob.clone()),
            (format!("cairn://p/k/{tag}-empty"), 0, Vec::new()),
        ] {
            db.execute(
                "INSERT INTO resource_embeddings(uri, embedding, model, dims, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, 1, 1)",
                params![uri, embedding, model, dims],
            )
            .await
            .unwrap();
        }
        db.execute(
            "INSERT INTO session_positions(session_id, embedding, model, dims, updated_at)
             VALUES (?1, ?2, ?3, ?4, 1)",
            params![format!("session-{tag}"), blob.clone(), model, dims as i64],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO vibe_axis_samples(model, event_id, run_progress, in_distribution,
                                           embedding, dims)
             VALUES (?1, ?2, 0.5, 1, ?3, ?4)",
            params![model, format!("event-{tag}"), blob, dims as i64],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT OR REPLACE INTO vibe_axes(model, dims, axes, counts, created_at)
             VALUES (?1, ?2, '{}', '{}', 1)",
            params![model, dims as i64],
        )
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_first_reconcile_on_a_fresh_install_records_the_space() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("space-fresh.db").await);
        let stub = Arc::new(StubEmbed::new("m1", 8));
        let (keeper, mut worker) = keeper(db.clone(), stub);
        assert_eq!(
            keeper.reconcile(Trigger::Startup).await.unwrap(),
            Reconciled::Recorded
        );
        assert_eq!(
            recorded_space(&db).await.unwrap(),
            Some(EmbedSpace {
                provider: "cairn".into(),
                model: "m1".into(),
                turn_dims: Some(8),
                resource_dims: Some(8),
            })
        );
        assert_eq!(worker.try_recv(), Ok(EmbedJob::ResetSpace));
        assert_eq!(
            keeper.reconcile(Trigger::Sweep).await.unwrap(),
            Reconciled::Unchanged
        );
        assert!(
            worker.try_recv().is_err(),
            "an unchanged space resets nothing"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_provider_switch_at_the_same_model_and_width_purges_vectors_and_keeps_markers() {
        capture_log(SPACE_TARGET);
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("space-switch.db").await);
        let stub = Arc::new(StubEmbed::new("m1", 1536));
        stub.set_space("a", "m1", 1536);
        let (keeper, mut worker) = keeper(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();
        let _ = worker.try_recv();
        seed_space(&db, "old", "m1", 1536).await;
        keeper.set_resource_progress(
            keeper.generation(),
            ResourceProgress {
                embedded: 1,
                eligible: 1,
            },
        );
        stub.set_paused(true);
        let generation = keeper.generation();
        keeper.set_vibe_progress(generation, VibeAxesProgress::Ready);

        stub.set_space("b", "m1", 1536);
        assert_eq!(
            keeper.reconcile(Trigger::SettingsChange).await.unwrap(),
            Reconciled::Switched
        );

        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM turn_embeddings WHERE dims > 0").await,
            0
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM turn_embeddings WHERE dims <= 0").await,
            2,
            "tombstones and deferral markers are model-independent"
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM resource_embeddings").await,
            1,
            "only the empty-text marker survives"
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM session_positions").await,
            0
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM vibe_axis_samples").await,
            1,
            "the attributable sample remains available if the offer is selected again"
        );
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM vibe_axes WHERE model = 'axis:v1:1:a:m1:1536'"
            )
            .await,
            1,
            "learned axes stay, keyed by their space"
        );
        assert_eq!(
            recorded_space(&db).await.unwrap().unwrap().provider,
            "b".to_string()
        );
        assert!(stub.health().retry_at.is_none(), "the gate is reset");
        assert_eq!(worker.try_recv(), Ok(EmbedJob::ResetSpace));
        assert_eq!(keeper.resource_progress(), None);
        assert_eq!(
            keeper.vibe_progress(),
            None,
            "the new space has not been looked at"
        );
        assert!(keeper.generation() > generation);

        let logged: Vec<String> = captured_log(SPACE_TARGET)
            .into_iter()
            .filter(|line| line.contains("b/m1"))
            .collect();
        assert_eq!(logged.len(), 1, "{logged:?}");

        keeper.set_resource_progress(generation, ResourceProgress::default());
        assert_eq!(keeper.resource_progress(), None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_unresolved_selection_touches_nothing() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("space-unresolved.db").await);
        let stub = Arc::new(StubEmbed::new("m1", 1536));
        let (keeper, mut worker) = keeper(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();
        let _ = worker.try_recv();
        seed_space(&db, "kept", "m1", 1536).await;

        stub.set_unresolved();
        assert_eq!(
            keeper.reconcile(Trigger::Sweep).await.unwrap(),
            Reconciled::Unresolved
        );
        assert_eq!(count(&db, "SELECT COUNT(*) FROM turn_embeddings").await, 3);
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM resource_embeddings").await,
            2
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM session_positions").await,
            1
        );
        assert_eq!(recorded_space(&db).await.unwrap().unwrap().model, "m1");
        assert!(worker.try_recv().is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_width_change_alone_is_a_switch() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("space-width.db").await);
        let stub = Arc::new(StubEmbed::new("m1", 1536));
        let (keeper, _worker) = keeper(db.clone(), stub.clone());
        keeper.reconcile(Trigger::Startup).await.unwrap();
        seed_space(&db, "wide", "m1", 1536).await;
        stub.set_space("cairn", "m1", 256);
        assert_eq!(
            keeper.reconcile(Trigger::Sweep).await.unwrap(),
            Reconciled::Switched
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM turn_embeddings WHERE dims > 0").await,
            0
        );
    }

    #[test]
    fn an_unknown_width_is_never_a_difference() {
        let known = EmbedSpace {
            provider: "p".into(),
            model: "m".into(),
            turn_dims: Some(1536),
            resource_dims: Some(1536),
        };
        let unknown = EmbedSpace {
            turn_dims: None,
            resource_dims: None,
            ..known.clone()
        };
        assert!(same_space(&known, &unknown));
        assert!(same_space(&unknown, &known));
        assert!(!same_space(
            &known,
            &EmbedSpace {
                provider: "q".into(),
                ..known.clone()
            }
        ));
    }
}
