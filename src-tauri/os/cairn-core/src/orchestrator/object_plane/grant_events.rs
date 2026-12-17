//! The `object_grant_events` journal and the `cairn.object_mirror` counters.
//!
//! Every row reaches the database through one off-path writer task fed by a
//! bounded queue of [`GRANT_EVENT_QUEUE`] rows, written in batches. Nothing on
//! the dispatch path waits on that queue: every call here is synchronous and
//! either takes a free slot or does without.
//!
//! What may be lost on a full queue is decided by kind:
//!
//! * An `issued` row is never dropped. The grant's minter first reserves a
//!   slot ([`GrantEventJournal::reserve_issued`]); with none free it mints no
//!   grant, and the executor fetches from the orchestrator instead. The slot
//!   is committed once the link send that carries the grant succeeds, and
//!   released (dropped) if it fails, so a failed send leaves no row.
//! * A `proof_key_registered` row is never dropped either: a registration is
//!   applied only once its row has a slot ([`GrantEventJournal::record_proof_key`]).
//!   With none free the key stays unregistered, so no grant can bind it and
//!   the executor fetches from the orchestrator; the refusal is counted under
//!   `dropped`. A re-registration of an unchanged key writes no row.
//! * A mirror's reported `served` and `refused` rows, and the `fallback` rows
//!   an executor's fallback header produces, are dropped on a full queue and
//!   counted per kind. The writer then adds a `report_dropped` gap row naming
//!   the counts, so a missing outcome reads as a dropped report rather than as
//!   a grant that was never used.
//!
//! A row is `first_hand` only when it records the orchestrator's own act
//! (issuing a grant, registering a key, writing a gap row) and is asserted by
//! the orchestrator's principal. Every other row is `reported`, asserted by
//! the link-authenticated Machine whose word it is: a mirror's serve report by
//! that mirror, and a fallback by the requester whose fallback header named
//! the grant and the reason. The orchestrator witnessed only that the
//! requester fetched from it; why it fell back is the requester's claim. The
//! callers of [`GrantEventJournal::record_serve_report`] and
//! [`GrantEventJournal::record_fallback`] pass the principal their link
//! authenticated, and only a link to an assigned mirror may report serves.
//!
//! The counters are kept whether or not a row is dropped: the per-minute
//! `cairn.object_mirror` summary and [`ObjectMirrorCounters`] describe the
//! traffic, the journal the evidence.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use cairn_common::executor_protocol::{
    ObjectPackBuild, ObjectServeEvent, ObjectServeOutcome, RepositoryIdentity,
};
use cairn_common::identity::PrincipalRef;
use cairn_common::object_grant::{
    MirrorFallbackReason, ObjectGrantScope, UnsignedObjectGrant, EXPIRY_SKEW_SECS,
};
use cairn_db::turso::Value;
use tokio::sync::mpsc;

use cairn_core_base::storage::{DbResult, LocalDb};

/// Rows the journal queue holds before reported rows drop and no grant can
/// be issued.
pub const GRANT_EVENT_QUEUE: usize = 4_096;
/// The most rows the writer takes from the queue for one transaction.
const WRITE_BATCH: usize = 256;
/// Rows per INSERT statement (15 binds each).
const INSERT_ROWS: usize = 64;
const WRITE_ATTEMPTS: u32 = 3;
/// How often the `cairn.object_mirror` summary is logged.
pub const SUMMARY_INTERVAL: Duration = Duration::from_secs(60);
pub const SUMMARY_TARGET: &str = "cairn.object_mirror";
/// Build times kept per tally for its percentiles.
const BUILD_MS_SAMPLES: usize = 1_024;

const COLUMNS: &str = "grant_id, kind, asserted_by_json, observed, principal_json, \
     audience_json, scope_json, request_id, attempt_id, expires_at, reason, bytes, build, \
     build_ms, occurred_at";
const COLUMN_COUNT: usize = 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum GrantEventKind {
    Issued,
    Served,
    Refused,
    Fallback,
    ProofKeyRegistered,
    ReportDropped,
}

impl GrantEventKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Issued => "issued",
            Self::Served => "served",
            Self::Refused => "refused",
            Self::Fallback => "fallback",
            Self::ProofKeyRegistered => "proof_key_registered",
            Self::ReportDropped => "report_dropped",
        }
    }
}

/// Whose word a row is. Resolved to a principal by the writer, so a row queued
/// before the writer starts is still asserted by the orchestrator.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Asserter {
    /// The orchestrator's own act: `first_hand`.
    Orchestrator,
    /// Another link-authenticated principal's claim: `reported`.
    Reported(PrincipalRef),
}

#[derive(Debug, Clone)]
pub(crate) struct GrantEventRow {
    grant_id: Option<String>,
    kind: GrantEventKind,
    asserter: Asserter,
    principal: Option<PrincipalRef>,
    audience: Option<PrincipalRef>,
    scope_json: Option<String>,
    request_id: Option<String>,
    attempt_id: Option<String>,
    expires_at: Option<i64>,
    reason: Option<String>,
    bytes: Option<u64>,
    build: Option<ObjectPackBuild>,
    build_ms: Option<u64>,
    occurred_at_ms: i64,
}

impl GrantEventRow {
    fn new(kind: GrantEventKind, asserter: Asserter, grant_id: Option<String>) -> Self {
        Self {
            grant_id,
            kind,
            asserter,
            principal: None,
            audience: None,
            scope_json: None,
            request_id: None,
            attempt_id: None,
            expires_at: None,
            reason: None,
            bytes: None,
            build: None,
            build_ms: None,
            occurred_at_ms: now_ms(),
        }
    }

    fn values(&self, orchestrator: &PrincipalRef) -> Vec<Value> {
        let (asserted_by, observed) = match &self.asserter {
            Asserter::Orchestrator => (orchestrator, "first_hand"),
            Asserter::Reported(principal) => (principal, "reported"),
        };
        vec![
            text(self.grant_id.clone()),
            Value::Text(self.kind.as_str().to_owned()),
            Value::Text(principal_json(asserted_by)),
            Value::Text(observed.to_owned()),
            text(self.principal.as_ref().map(principal_json)),
            text(self.audience.as_ref().map(principal_json)),
            text(self.scope_json.clone()),
            text(self.request_id.clone()),
            text(self.attempt_id.clone()),
            integer(self.expires_at),
            text(self.reason.clone()),
            integer(self.bytes.map(saturating_i64)),
            text(self.build.map(|build| build.as_str().to_owned())),
            integer(self.build_ms.map(saturating_i64)),
            Value::Integer(self.occurred_at_ms),
        ]
    }
}

pub use cairn_common::executor_protocol::ObjectMirrorCounters;

#[derive(Debug, Default)]
struct Tally {
    issued: u64,
    routed: u64,
    unrouted_queue_full: u64,
    fallbacks: BTreeMap<&'static str, u64>,
    built: u64,
    coalesced: u64,
    cached: u64,
    refused: BTreeMap<&'static str, u64>,
    bytes: u64,
    build_ms: VecDeque<u64>,
    dropped: BTreeMap<&'static str, u64>,
    write_failed: u64,
}

impl Tally {
    fn snapshot(&self) -> ObjectMirrorCounters {
        let owned = |map: &BTreeMap<&'static str, u64>| {
            map.iter()
                .map(|(key, count)| ((*key).to_owned(), *count))
                .collect()
        };
        let samples: Vec<u64> = self.build_ms.iter().copied().collect();
        let percentile = |q: f64| {
            (!samples.is_empty())
                .then(|| cairn_core_base::storage::retention::quantile(&samples, q))
        };
        ObjectMirrorCounters {
            issued: self.issued,
            routed: self.routed,
            unrouted_queue_full: self.unrouted_queue_full,
            fallbacks: owned(&self.fallbacks),
            served: self.built + self.coalesced + self.cached,
            built: self.built,
            coalesced: self.coalesced,
            cached: self.cached,
            refused: owned(&self.refused),
            bytes: self.bytes,
            build_ms_p50: percentile(0.5),
            build_ms_p95: percentile(0.95),
            dropped: owned(&self.dropped),
            write_failed: self.write_failed,
        }
    }

    fn served(&mut self, bytes: u64, build: ObjectPackBuild, build_ms: Option<u64>) {
        match build {
            ObjectPackBuild::Built => self.built += 1,
            ObjectPackBuild::Coalesced => self.coalesced += 1,
            ObjectPackBuild::Cached => self.cached += 1,
        }
        self.bytes = self.bytes.saturating_add(bytes);
        if let Some(build_ms) = build_ms {
            if self.build_ms.len() == BUILD_MS_SAMPLES {
                self.build_ms.pop_front();
            }
            self.build_ms.push_back(build_ms);
        }
    }
}

#[derive(Debug, Default)]
struct Stats {
    total: Tally,
    /// Since the last summary line.
    window: Tally,
    mirrors: HashMap<String, Tally>,
    /// Each live issued grant's mirror and expiry, so a fallback naming only
    /// the grant is charged to its mirror. Pruned past expiry at each summary.
    grant_mirrors: HashMap<String, LiveGrant>,
}

#[derive(Debug)]
struct LiveGrant {
    mirror: String,
    expires_at: i64,
    fetch: Option<(RepositoryIdentity, String)>,
}

impl Stats {
    /// Apply `count` to the journal-wide tallies and to `mirror`'s, if any.
    fn count(&mut self, mirror: Option<&str>, count: impl Fn(&mut Tally)) {
        count(&mut self.total);
        count(&mut self.window);
        if let Some(mirror) = mirror {
            count(self.mirrors.entry(mirror.to_owned()).or_default());
        }
    }
}

/// Reported rows dropped since the writer last wrote a gap row.
#[derive(Debug, Default)]
struct Dropped {
    counts: BTreeMap<&'static str, u64>,
    first_at_ms: Option<i64>,
}

#[derive(Debug, Default)]
struct Shared {
    dropped: Mutex<Dropped>,
    stats: Mutex<Stats>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Shared {
    /// The gap row for every reported row dropped since the last one.
    fn take_gap(&self) -> Option<GrantEventRow> {
        let dropped = std::mem::take(&mut *lock(&self.dropped));
        let first_at_ms = dropped.first_at_ms?;
        let mut row =
            GrantEventRow::new(GrantEventKind::ReportDropped, Asserter::Orchestrator, None);
        row.reason = serde_json::to_string(&dropped.counts).ok();
        row.occurred_at_ms = first_at_ms;
        Some(row)
    }

    fn summarize(&self) {
        let now_secs = now_ms() / 1_000;
        let window = {
            let mut stats = lock(&self.stats);
            stats
                .grant_mirrors
                .retain(|_, grant| grant.expires_at + EXPIRY_SKEW_SECS >= now_secs);
            std::mem::take(&mut stats.window)
        };
        let counters = window.snapshot();
        if counters == ObjectMirrorCounters::default() {
            return;
        }
        log::info!(
            target: SUMMARY_TARGET,
            "object mirror: issued={} routed={} unrouted_queue_full={} fallbacks={:?} \
             served={} built={} coalesced={} cached={} refused={:?} bytes={} \
             build_ms_p50={} build_ms_p95={} dropped={:?} write_failed={}",
            counters.issued,
            counters.routed,
            counters.unrouted_queue_full,
            counters.fallbacks,
            counters.served,
            counters.built,
            counters.coalesced,
            counters.cached,
            counters.refused,
            counters.bytes,
            counters.build_ms_p50.unwrap_or_default(),
            counters.build_ms_p95.unwrap_or_default(),
            counters.dropped,
            counters.write_failed,
        );
    }
}

/// The orchestrator's handle on the journal. Cheap to clone; every clone
/// feeds the same queue.
#[derive(Clone)]
pub struct GrantEventJournal {
    tx: mpsc::Sender<GrantEventRow>,
    rx: Arc<Mutex<Option<mpsc::Receiver<GrantEventRow>>>>,
    shared: Arc<Shared>,
}

impl Default for GrantEventJournal {
    fn default() -> Self {
        Self::with_capacity(GRANT_EVENT_QUEUE)
    }
}

impl GrantEventJournal {
    pub fn with_capacity(capacity: usize) -> Self {
        let (tx, rx) = mpsc::channel(capacity);
        Self {
            tx,
            rx: Arc::new(Mutex::new(Some(rx))),
            shared: Arc::default(),
        }
    }

    /// The writer that drains this journal into `db`, asserting first-hand
    /// rows as `orchestrator`. `None` once a writer has been taken.
    pub fn writer(&self, db: Arc<LocalDb>, orchestrator: PrincipalRef) -> Option<GrantEventWriter> {
        let rx = lock(&self.rx).take()?;
        Some(GrantEventWriter {
            rx,
            shared: self.shared.clone(),
            db,
            orchestrator,
        })
    }

    /// Reserve the queue slot an `issued` row will take. `None` when the queue
    /// is full or its writer is gone: mint no grant, and dispatch without a
    /// route.
    pub fn reserve_issued(&self) -> Option<IssuedSlot> {
        match self.tx.clone().try_reserve_owned() {
            Ok(permit) => Some(IssuedSlot {
                permit,
                shared: self.shared.clone(),
            }),
            Err(_) => {
                lock(&self.shared.stats).count(None, |tally| tally.unrouted_queue_full += 1);
                None
            }
        }
    }

    /// A dispatch carrying at least one route was sent.
    pub fn note_routed(&self, mirror: &PrincipalRef) {
        lock(&self.shared.stats).count(Some(&mirror_key(mirror)), |tally| tally.routed += 1);
    }

    /// A mirror's cache miss is evidence only for a live grant issued to
    /// that mirror. Take the scope once so repeated reports cannot queue a pull.
    pub(crate) fn take_reported_miss(
        &self,
        mirror: &PrincipalRef,
        grant_id: &str,
    ) -> Option<(RepositoryIdentity, String)> {
        let mut stats = lock(&self.shared.stats);
        let grant = stats.grant_mirrors.get_mut(grant_id)?;
        if grant.mirror != mirror_key(mirror)
            || grant.expires_at + EXPIRY_SKEW_SECS < now_ms() / 1_000
        {
            return None;
        }
        grant.fetch.take()
    }

    /// Journal `machine`'s new proof key, thumbprinted `jkt`. `false` when
    /// the queue has no slot for its row: the caller must not register the
    /// key, so no grant is ever bound to a key the journal has no row for.
    pub fn record_proof_key(&self, machine: &PrincipalRef, jkt: &str) -> bool {
        let mut row = GrantEventRow::new(
            GrantEventKind::ProofKeyRegistered,
            Asserter::Orchestrator,
            None,
        );
        row.principal = Some(machine.clone());
        row.reason = Some(jkt.to_owned());
        if self.tx.try_send(row).is_ok() {
            return true;
        }
        log::warn!(
            "object grant journal: no slot to register {}'s proof key; it gets no mirror route",
            mirror_key(machine)
        );
        lock(&self.shared.stats).count(None, |tally| {
            *tally
                .dropped
                .entry(GrantEventKind::ProofKeyRegistered.as_str())
                .or_default() += 1;
        });
        false
    }

    /// The executor `requester`, fetching for `request_id`/`attempt_id`, says
    /// it fell back to the orchestrator after the mirror failed `grant_id` for
    /// `reason`. `requester` must be the Machine its link authenticated: the
    /// row is that requester's claim, not the orchestrator's observation.
    pub fn record_fallback(
        &self,
        grant_id: &str,
        reason: MirrorFallbackReason,
        requester: &PrincipalRef,
        request_id: &str,
        attempt_id: &str,
    ) {
        {
            let mut stats = lock(&self.shared.stats);
            let mirror = stats
                .grant_mirrors
                .get(grant_id)
                .map(|grant| grant.mirror.clone());
            stats.count(mirror.as_deref(), |tally| {
                *tally.fallbacks.entry(reason.code()).or_default() += 1;
            });
        }
        let mut row = GrantEventRow::new(
            GrantEventKind::Fallback,
            Asserter::Reported(requester.clone()),
            Some(grant_id.to_owned()),
        );
        row.principal = Some(requester.clone());
        row.request_id = Some(request_id.to_owned());
        row.attempt_id = Some(attempt_id.to_owned());
        row.reason = Some(reason.code().to_owned());
        self.offer(row, None);
    }

    /// One `ObjectServeReport` from `mirror`, the Machine principal its link
    /// authenticated.
    pub fn record_serve_report(&self, mirror: &PrincipalRef, events: &[ObjectServeEvent]) {
        let key = mirror_key(mirror);
        for event in events {
            let kind = match &event.outcome {
                ObjectServeOutcome::Served { .. } => GrantEventKind::Served,
                ObjectServeOutcome::Refused { .. } => GrantEventKind::Refused,
            };
            let mut row = GrantEventRow::new(
                kind,
                Asserter::Reported(mirror.clone()),
                Some(event.grant_id.clone()),
            );
            row.audience = Some(mirror.clone());
            match &event.outcome {
                ObjectServeOutcome::Served {
                    bytes,
                    build,
                    build_ms,
                    ..
                } => {
                    lock(&self.shared.stats).count(Some(&key), |tally| {
                        tally.served(*bytes, *build, *build_ms);
                    });
                    row.bytes = Some(*bytes);
                    row.build = Some(*build);
                    row.build_ms = *build_ms;
                }
                ObjectServeOutcome::Refused { reason } => {
                    lock(&self.shared.stats).count(Some(&key), |tally| {
                        *tally.refused.entry(reason.code()).or_default() += 1;
                    });
                    row.reason = Some(reason.code().to_owned());
                }
            }
            self.offer(row, Some(&key));
        }
    }

    /// The journal-wide counters since this process started.
    pub fn counters(&self) -> ObjectMirrorCounters {
        lock(&self.shared.stats).total.snapshot()
    }

    /// One mirror's counters since this process started.
    pub fn mirror_counters(&self, mirror: &PrincipalRef) -> ObjectMirrorCounters {
        lock(&self.shared.stats)
            .mirrors
            .get(&mirror_key(mirror))
            .map(Tally::snapshot)
            .unwrap_or_default()
    }

    /// Queue a droppable row, or count it dropped.
    fn offer(&self, row: GrantEventRow, mirror: Option<&str>) {
        if let Err(error) = self.tx.try_send(row) {
            let row = error.into_inner();
            let kind = row.kind.as_str();
            {
                let mut dropped = lock(&self.shared.dropped);
                *dropped.counts.entry(kind).or_default() += 1;
                dropped.first_at_ms.get_or_insert(row.occurred_at_ms);
            }
            lock(&self.shared.stats).count(mirror, |tally| {
                *tally.dropped.entry(kind).or_default() += 1;
            });
        }
    }
}

/// A reserved queue slot for one grant's `issued` row. Dropping it releases
/// the slot.
pub struct IssuedSlot {
    permit: mpsc::OwnedPermit<GrantEventRow>,
    shared: Arc<Shared>,
}

impl IssuedSlot {
    /// The link send carrying `grant` succeeded: journal it.
    pub fn commit(self, grant: &UnsignedObjectGrant) {
        let mirror = mirror_key(&grant.audience);
        {
            let mut stats = lock(&self.shared.stats);
            let fetch = match &grant.scope {
                ObjectGrantScope::FetchCommit {
                    repository,
                    want_commit,
                } => Some((repository.clone(), want_commit.clone())),
                _ => None,
            };
            stats.grant_mirrors.insert(
                grant.grant_id.clone(),
                LiveGrant {
                    mirror: mirror.clone(),
                    expires_at: grant.expires_at,
                    fetch,
                },
            );
            stats.count(Some(&mirror), |tally| tally.issued += 1);
        }
        let mut row = GrantEventRow::new(
            GrantEventKind::Issued,
            Asserter::Orchestrator,
            Some(grant.grant_id.clone()),
        );
        row.principal = Some(grant.principal.clone());
        row.audience = Some(grant.audience.clone());
        row.scope_json = serde_json::to_string(&grant.scope).ok();
        row.request_id = Some(grant.request_id.clone());
        row.attempt_id = Some(grant.attempt_id.clone());
        row.expires_at = Some(grant.expires_at);
        self.permit.send(row);
    }

    /// The link send failed: the grant was never issued, and leaves no row.
    pub fn release(self) {
        drop(self);
    }
}

/// The task that drains a [`GrantEventJournal`] into `object_grant_events`
/// and logs its per-minute summary.
pub struct GrantEventWriter {
    rx: mpsc::Receiver<GrantEventRow>,
    shared: Arc<Shared>,
    db: Arc<LocalDb>,
    orchestrator: PrincipalRef,
}

impl GrantEventWriter {
    pub async fn run(mut self) {
        let mut batch = Vec::with_capacity(WRITE_BATCH);
        let mut summary = tokio::time::interval_at(
            tokio::time::Instant::now() + SUMMARY_INTERVAL,
            SUMMARY_INTERVAL,
        );
        summary.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                received = self.rx.recv_many(&mut batch, WRITE_BATCH) => {
                    self.write(&mut batch).await;
                    if received == 0 {
                        return;
                    }
                }
                _ = summary.tick() => {
                    // A gap row is written even when nothing new arrives to
                    // carry it.
                    self.write(&mut batch).await;
                    self.shared.summarize();
                }
            }
        }
    }

    /// Write every row queued now, without waiting for more. The number of
    /// rows written.
    #[cfg(test)]
    pub(crate) async fn drain(&mut self) -> usize {
        let mut batch = Vec::new();
        while let Ok(row) = self.rx.try_recv() {
            batch.push(row);
        }
        self.write(&mut batch).await
    }

    async fn write(&self, batch: &mut Vec<GrantEventRow>) -> usize {
        let mut rows = std::mem::take(batch);
        rows.extend(self.shared.take_gap());
        if rows.is_empty() {
            return 0;
        }
        let values: Vec<Vec<Value>> = rows
            .iter()
            .map(|row| row.values(&self.orchestrator))
            .collect();
        for attempt in 1..=WRITE_ATTEMPTS {
            match insert(&self.db, &values).await {
                Ok(()) => return rows.len(),
                Err(error) if attempt < WRITE_ATTEMPTS => {
                    log::warn!(
                        "object grant journal: writing {} rows failed (attempt {attempt}): {error}",
                        rows.len()
                    );
                    tokio::time::sleep(Duration::from_secs(u64::from(attempt))).await;
                }
                Err(error) => {
                    log::error!(
                        "object grant journal: {} rows lost after {WRITE_ATTEMPTS} attempts: {error}",
                        rows.len()
                    );
                    let lost = rows.len() as u64;
                    lock(&self.shared.stats).count(None, |tally| tally.write_failed += lost);
                }
            }
        }
        0
    }
}

async fn insert(db: &LocalDb, rows: &[Vec<Value>]) -> DbResult<()> {
    db.write(|conn| {
        let statements: Vec<(String, Vec<Value>)> = rows
            .chunks(INSERT_ROWS)
            .map(|chunk| {
                let row = format!("({})", cairn_db::sql::placeholders(COLUMN_COUNT));
                let sql = format!(
                    "INSERT INTO object_grant_events ({COLUMNS}) VALUES {}",
                    vec![row; chunk.len()].join(", ")
                );
                (sql, chunk.concat())
            })
            .collect();
        Box::pin(async move {
            for (sql, params) in statements {
                conn.execute(&sql, params).await?;
            }
            Ok(())
        })
    })
    .await
}

fn mirror_key(mirror: &PrincipalRef) -> String {
    match mirror {
        PrincipalRef::Machine { device_id } => device_id.clone(),
        other => principal_json(other),
    }
}

fn principal_json(principal: &PrincipalRef) -> String {
    serde_json::to_string(principal).unwrap_or_default()
}

fn text(value: Option<String>) -> Value {
    value.map_or(Value::Null, Value::Text)
}

fn integer(value: Option<i64>) -> Value {
    value.map_or(Value::Null, Value::Integer)
}

fn saturating_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| saturating_i64(elapsed.as_millis() as u64))
}

#[cfg(test)]
mod tests {
    use cairn_common::executor_protocol::{GitObjectFormat, RepositoryIdentity};
    use cairn_common::object_grant::{ObjectGrantRefusal, ObjectGrantScope};

    use super::*;

    fn machine(device_id: &str) -> PrincipalRef {
        PrincipalRef::Machine {
            device_id: device_id.to_owned(),
        }
    }

    fn grant(grant_id: &str) -> UnsignedObjectGrant {
        UnsignedObjectGrant {
            grant_id: grant_id.to_owned(),
            issuer: machine("orchestrator"),
            audience: machine("mirror"),
            principal: machine("executor"),
            jkt: "jkt".to_owned(),
            scope: ObjectGrantScope::FetchCommit {
                repository: RepositoryIdentity {
                    project_id: "project-1".to_owned(),
                    repository_id: "repo-1".to_owned(),
                    object_format: GitObjectFormat::Sha1,
                },
                want_commit: "a".repeat(40),
            },
            request_id: "request-1".to_owned(),
            attempt_id: "attempt-1".to_owned(),
            issued_at: 1_800_000_000,
            expires_at: now_ms() / 1_000 + 600,
        }
    }

    fn served(grant_id: &str, build_ms: u64) -> ObjectServeEvent {
        ObjectServeEvent {
            grant_id: grant_id.to_owned(),
            outcome: ObjectServeOutcome::Served {
                bytes: 1_000,
                packs: 1,
                build: ObjectPackBuild::Built,
                build_ms: Some(build_ms),
            },
        }
    }

    fn refused(grant_id: &str) -> ObjectServeEvent {
        ObjectServeEvent {
            grant_id: grant_id.to_owned(),
            outcome: ObjectServeOutcome::Refused {
                reason: ObjectGrantRefusal::NotHeld,
            },
        }
    }

    async fn writer(journal: &GrantEventJournal) -> (tempfile::TempDir, GrantEventWriter) {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("grants.db"))
            .await
            .unwrap();
        let writer = journal
            .writer(Arc::new(db), machine("orchestrator"))
            .unwrap();
        (temp, writer)
    }

    /// `(kind, grant_id, observed, asserted_by_json, reason)` of every row,
    /// in insertion order.
    async fn rows(
        writer: &GrantEventWriter,
    ) -> Vec<(String, Option<String>, String, String, Option<String>)> {
        writer
            .db
            .query_all(
                "SELECT kind, grant_id, observed, asserted_by_json, reason \
                 FROM object_grant_events ORDER BY id",
                (),
                |row| {
                    use cairn_core_base::storage::RowExt;
                    Ok((
                        row.text(0)?,
                        row.opt_text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.opt_text(4)?,
                    ))
                },
            )
            .await
            .unwrap()
    }

    /// A reserved slot holds its place until committed or released; with every
    /// slot taken there is no slot, and so no grant. A released slot leaves no
    /// row, and the slot is free again.
    #[tokio::test]
    async fn an_issued_row_takes_a_reserved_slot_and_a_released_one_leaves_none() {
        let journal = GrantEventJournal::with_capacity(2);
        let sent = journal.reserve_issued().unwrap();
        let failed = journal.reserve_issued().unwrap();
        assert!(journal.reserve_issued().is_none(), "the queue is full");
        assert_eq!(journal.counters().unrouted_queue_full, 1);

        failed.release();
        let issued = grant("sent");
        sent.commit(&issued);
        let reserved_again = journal.reserve_issued();
        assert!(reserved_again.is_some(), "releasing freed its slot");
        drop(reserved_again);

        let (_temp, mut writer) = writer(&journal).await;
        assert_eq!(writer.drain().await, 1);
        let orchestrator = principal_json(&machine("orchestrator"));
        assert_eq!(
            rows(&writer).await,
            [(
                "issued".to_owned(),
                Some("sent".to_owned()),
                "first_hand".to_owned(),
                orchestrator,
                None
            )]
        );
        let (audience, scope, request, expires): (String, String, String, i64) = writer
            .db
            .query_all(
                "SELECT audience_json, scope_json, request_id, expires_at FROM object_grant_events",
                (),
                |row| {
                    use cairn_core_base::storage::RowExt;
                    Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?))
                },
            )
            .await
            .unwrap()
            .remove(0);
        assert_eq!(audience, principal_json(&machine("mirror")));
        assert!(scope.contains("fetch_commit"), "{scope}");
        assert_eq!(request, "request-1");
        assert_eq!(expires, issued.expires_at);
        assert_eq!(journal.counters().issued, 1);
        assert_eq!(journal.mirror_counters(&machine("mirror")).issued, 1);
    }

    /// On a full queue a mirror's served and refused rows and a fallback drop,
    /// counted per kind; a key registration is refused, counted but leaving no
    /// gap since nothing was registered; issued rows keep their reserved slots.
    /// Once the writer frees space it writes one gap row naming what dropped.
    #[tokio::test]
    async fn a_full_queue_drops_only_reported_kinds_and_leaves_a_gap_row() {
        let journal = GrantEventJournal::with_capacity(2);
        let reserved = journal.reserve_issued().unwrap();
        journal.reserve_issued().unwrap().commit(&grant("first"));

        let mirror = machine("mirror");
        journal.record_serve_report(&mirror, &[served("first", 40), refused("second")]);
        journal.record_fallback(
            "first",
            MirrorFallbackReason::Unreachable,
            &machine("executor"),
            "request-1",
            "attempt-1",
        );
        assert!(!journal.record_proof_key(&machine("executor"), "thumbprint"));
        assert!(journal.reserve_issued().is_none());
        reserved.commit(&grant("second"));

        let counters = journal.counters();
        let expected_drops = BTreeMap::from([
            ("fallback".to_owned(), 1),
            ("refused".to_owned(), 1),
            ("served".to_owned(), 1),
        ]);
        let mut counted_drops = expected_drops.clone();
        counted_drops.insert("proof_key_registered".to_owned(), 1);
        assert_eq!(counters.dropped, counted_drops);
        // The traffic is counted even though its rows dropped.
        assert_eq!(
            (counters.served, counters.built, counters.bytes),
            (1, 1, 1_000)
        );
        assert_eq!(counters.refused.get("not_held"), Some(&1));
        assert_eq!(counters.fallbacks.get("unreachable"), Some(&1));
        let charged = journal.mirror_counters(&mirror);
        assert_eq!(
            charged.fallbacks.get("unreachable"),
            Some(&1),
            "by its grant"
        );
        assert_eq!(charged.build_ms_p50, Some(40));

        let (_temp, mut writer) = writer(&journal).await;
        assert_eq!(writer.drain().await, 3);
        let written = rows(&writer).await;
        let kinds: Vec<&str> = written.iter().map(|row| row.0.as_str()).collect();
        assert_eq!(kinds, ["issued", "issued", "report_dropped"]);
        let (_, grant_id, observed, _, reason) = &written[2];
        assert_eq!(grant_id, &None);
        assert_eq!(observed, "first_hand");
        assert_eq!(
            serde_json::from_str::<BTreeMap<String, u64>>(reason.as_deref().unwrap()).unwrap(),
            expected_drops
        );
        assert_eq!(writer.drain().await, 0, "the gap is written once");
    }

    /// A mirror's report is asserted by the mirror and a fallback by the
    /// requester that sent the header, both marked reported: neither is the
    /// orchestrator's first-hand observation.
    #[tokio::test]
    async fn reported_rows_carry_the_mirror_or_requester_that_asserted_them() {
        let journal = GrantEventJournal::default();
        let mirror = machine("mirror");
        let requester = machine("executor");
        journal.record_serve_report(&mirror, &[served("g", 5), refused("h")]);
        journal.record_fallback(
            "h",
            MirrorFallbackReason::Refused(ObjectGrantRefusal::NotHeld),
            &requester,
            "request-1",
            "attempt-1",
        );
        let (_temp, mut writer) = writer(&journal).await;
        assert_eq!(writer.drain().await, 3);
        let mirror_json = principal_json(&mirror);
        let requester_json = principal_json(&requester);
        assert_ne!(requester_json, principal_json(&machine("orchestrator")));
        let row = |kind: &str, grant: &str, observed: &str, by: &str, reason: Option<&str>| {
            (
                kind.to_owned(),
                Some(grant.to_owned()),
                observed.to_owned(),
                by.to_owned(),
                reason.map(str::to_owned),
            )
        };
        assert_eq!(
            rows(&writer).await,
            [
                row("served", "g", "reported", &mirror_json, None),
                row("refused", "h", "reported", &mirror_json, Some("not_held")),
                row(
                    "fallback",
                    "h",
                    "reported",
                    &requester_json,
                    Some("not_held")
                ),
            ]
        );
    }
}
