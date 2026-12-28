use crate::agent_process::process::{AgentProcessState, RunnerMemoryObserver};
use cairn_common::executor_protocol::MACHINE_SAMPLE_INTERVAL_MS;
use cairn_common::process_identity::ProcessAnchor;
use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};
use cairn_core_base::services::EventEmitter;
use cairn_procmem::{
    BatchObserver, ProcessIdentity, ProcessTreeSampler, ProcessTreeWatch, SamplingStatus, StartKey,
    TickBatch, TickClocks, WatchId, WatchOptions,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

pub const AGENT_MEMORY_SAMPLE_EVENT: &str = "agent-memory-sample";
const SAMPLE_INTERVAL: Duration = Duration::from_millis(MACHINE_SAMPLE_INTERVAL_MS);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentResident {
    #[serde(flatten)]
    pub subject: ResidentSubject,
    pub resident_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub physical_footprint_bytes: Option<u64>,
    pub members: u32,
    pub complete: bool,
}
pub type AgentMemoryReading = Measurement<Vec<AgentResident>>;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ResidentSubject {
    RunId(String),
    ServerId(String),
}

type ResidentBindings = HashMap<ResidentSubject, (ProcessAnchor, WatchId)>;

struct ServerBinding {
    anchor: ProcessAnchor,
    watch: Option<ProcessTreeWatch>,
}

pub(crate) struct ServerMemoryWatch {
    sampler: Weak<AgentMemorySampler>,
    server_id: String,
}

impl Drop for ServerMemoryWatch {
    fn drop(&mut self) {
        if let Some(sampler) = self.sampler.upgrade() {
            let binding = sampler.servers.lock().unwrap().remove(&self.server_id);
            drop(binding);
        }
    }
}

#[derive(Default)]
struct Published {
    reading: AgentMemoryReading,
    anchors: ResidentBindings,
}
#[derive(Default)]
pub struct AgentMemorySampler {
    latest: Mutex<Published>,
    state: OnceLock<Weak<AgentProcessState>>,
    emitter: OnceLock<Arc<dyn EventEmitter>>,
    engine: OnceLock<Arc<ProcessTreeSampler>>,
    servers: Mutex<HashMap<String, ServerBinding>>,
}
struct PublicationObserver(Weak<AgentMemorySampler>);
impl BatchObserver for PublicationObserver {
    fn tick(&self, batch: &TickBatch<'_>) {
        if let Some(publication) = self.0.upgrade() {
            publication.tick(batch);
        }
    }
    fn failed(&self, clocks: TickClocks, watches: &[(WatchId, SamplingStatus)]) {
        if watches
            .iter()
            .any(|(_, status)| matches!(status, SamplingStatus::Measured(_)))
        {
            return;
        }
        if let Some(publication) = self.0.upgrade() {
            publication.publish(
                Measurement::unavailable(clocks.unix_ms, MeasurementGap::SamplingFailed),
                HashMap::new(),
            );
        }
    }
    fn retired(&self, id: WatchId) {
        if let Some(publication) = self.0.upgrade() {
            if let Some(state) = publication.state.get().and_then(Weak::upgrade) {
                state.retire_memory_tick(id);
            }
            publication.retired();
        }
    }
    fn idle(&self, clocks: TickClocks) {
        if let Some(publication) = self.0.upgrade() {
            publication.publish_empty_once(clocks.unix_ms);
        }
    }
}
impl RunnerMemoryObserver for PublicationObserver {
    fn initially_empty(&self) {
        if let Some(publication) = self.0.upgrade() {
            if publication.servers.lock().unwrap().is_empty() {
                publication.publish_empty_once(unix_ms());
            }
        }
    }
    fn registration_failed(&self) {
        if let Some(publication) = self.0.upgrade() {
            publication.cache_gap(Measurement::unavailable_with(
                unix_ms(),
                MeasurementGap::SamplingFailed,
                "sampler thread did not start",
            ));
        }
    }
}
impl AgentMemorySampler {
    // WHY: Event consumers receive the reading directly; publication delivers it before updating this cache.
    pub fn latest(&self) -> AgentMemoryReading {
        self.latest
            .lock()
            .map(|latest| latest.reading.clone())
            .unwrap_or_default()
    }
    pub fn start(self: &Arc<Self>, state: Arc<AgentProcessState>, emitter: Arc<dyn EventEmitter>) {
        let observer = Arc::new(PublicationObserver(Arc::downgrade(self)));
        let engine = ProcessTreeSampler::new(SAMPLE_INTERVAL, observer.clone());
        self.bind(state, emitter, engine, observer);
    }
    #[cfg(feature = "test-utils")]
    pub fn bind_for_test(
        self: &Arc<Self>,
        state: Arc<AgentProcessState>,
        emitter: Arc<dyn EventEmitter>,
        engine: impl FnOnce(Arc<dyn BatchObserver>) -> Arc<ProcessTreeSampler>,
    ) -> Arc<ProcessTreeSampler> {
        let observer = Arc::new(PublicationObserver(Arc::downgrade(self)));
        let engine = engine(observer.clone());
        self.bind(state, emitter, engine.clone(), observer);
        engine
    }
    #[cfg(feature = "test-utils")]
    pub fn register_server_for_test(
        self: &Arc<Self>,
        server_id: &str,
        anchor: ProcessAnchor,
    ) -> Option<impl Sized> {
        self.register_server(server_id, anchor)
    }
    fn bind(
        self: &Arc<Self>,
        state: Arc<AgentProcessState>,
        emitter: Arc<dyn EventEmitter>,
        engine: Arc<ProcessTreeSampler>,
        observer: Arc<PublicationObserver>,
    ) {
        if self.state.set(Arc::downgrade(&state)).is_err() {
            return;
        }
        let _ = self.emitter.set(emitter);
        if !cairn_procmem::platform::MEMORY_SUPPORTED {
            self.cache_gap(Measurement::unavailable(
                unix_ms(),
                MeasurementGap::UnsupportedPlatform,
            ));
            return;
        }
        {
            let mut servers = self.servers.lock().unwrap();
            let _ = self.engine.set(engine.clone());
            for binding in servers.values_mut() {
                binding.watch = Self::watch_server(&engine, &binding.anchor);
            }
        }
        state.start_memory_sampling(engine, observer);
    }
    pub(crate) fn register_server(
        self: &Arc<Self>,
        server_id: &str,
        anchor: ProcessAnchor,
    ) -> Option<ServerMemoryWatch> {
        if !cairn_procmem::platform::MEMORY_SUPPORTED
            || StartKey::parse(&anchor.start_token).is_none()
        {
            return None;
        }
        let mut servers = self.servers.lock().unwrap();
        let std::collections::hash_map::Entry::Vacant(entry) = servers.entry(server_id.to_owned())
        else {
            return None;
        };
        let watch = self
            .engine
            .get()
            .and_then(|engine| Self::watch_server(engine, &anchor));
        entry.insert(ServerBinding { anchor, watch });
        Some(ServerMemoryWatch {
            sampler: Arc::downgrade(self),
            server_id: server_id.to_owned(),
        })
    }
    fn watch_server(
        engine: &Arc<ProcessTreeSampler>,
        anchor: &ProcessAnchor,
    ) -> Option<ProcessTreeWatch> {
        let start_time = StartKey::parse(&anchor.start_token)?;
        engine
            .watch(
                ProcessIdentity {
                    pid: anchor.pid,
                    start_time,
                },
                WatchOptions {
                    footprint: true,
                    ..WatchOptions::default()
                },
            )
            .inspect_err(|error| log::warn!("Codex server memory watch could not start: {error}"))
            .ok()
    }
    fn memory_bindings(&self, state: &AgentProcessState) -> ResidentBindings {
        let mut bindings: ResidentBindings = state
            .memory_bindings()
            .into_iter()
            .map(|(run, anchor, id)| (ResidentSubject::RunId(run), (anchor, id)))
            .collect();
        bindings.extend(
            self.servers
                .lock()
                .unwrap()
                .iter()
                .filter_map(|(server_id, binding)| {
                    Some((
                        ResidentSubject::ServerId(server_id.clone()),
                        (binding.anchor.clone(), binding.watch.as_ref()?.id()),
                    ))
                }),
        );
        bindings
    }
    fn tick(&self, batch: &TickBatch<'_>) {
        let Some(state) = self.state.get().and_then(Weak::upgrade) else {
            return;
        };
        state.cache_memory_tick(batch);
        if batch
            .watches
            .iter()
            .any(|w| matches!(w.status, SamplingStatus::FailedSampling))
        {
            // WHY: A failed census cannot refresh the age of the last successful reading.
            if self.latest().value().is_none() {
                self.publish(
                    Measurement::unavailable(batch.clocks.unix_ms, MeasurementGap::SamplingFailed),
                    HashMap::new(),
                );
            }
            return;
        }
        if batch
            .watches
            .iter()
            .any(|w| matches!(w.status, SamplingStatus::Unsupported))
        {
            self.publish(
                Measurement::unavailable(batch.clocks.unix_ms, MeasurementGap::UnsupportedPlatform),
                HashMap::new(),
            );
            return;
        }
        let mut anchors = HashMap::new();
        let mut rows = Vec::new();
        for (subject, (leader, id)) in self.memory_bindings(&state) {
            let Some(watch) = batch.watches.iter().find(|watch| watch.id == id) else {
                continue;
            };
            if let SamplingStatus::Measured(reading) = &watch.status {
                anchors.insert(subject.clone(), (leader, id));
                rows.push(AgentResident {
                    subject,
                    resident_bytes: reading.resident_bytes,
                    physical_footprint_bytes: reading.physical_footprint_bytes,
                    members: reading.members_total.min(u32::MAX as usize) as u32,
                    complete: !reading.incomplete,
                });
            }
        }
        rows.sort_by(|a, b| a.subject.cmp(&b.subject));
        self.publish(Measurement::measured(batch.clocks.unix_ms, rows), anchors);
    }
    fn retired(&self) {
        let Some(state) = self.state.get().and_then(Weak::upgrade) else {
            return;
        };
        let current = self.memory_bindings(&state);
        let (mut reading, mut anchors) = {
            let latest = self.latest.lock().unwrap();
            (latest.reading.clone(), latest.anchors.clone())
        };
        let Some(rows) = reading.value().cloned() else {
            return;
        };
        let retained: Vec<_> = rows
            .iter()
            .filter(|row| {
                anchors
                    .get(&row.subject)
                    .is_some_and(|anchor| current.get(&row.subject) == Some(anchor))
            })
            .cloned()
            .collect();
        if retained.len() == rows.len() {
            return;
        }
        anchors.retain(|id, anchor| current.get(id) == Some(anchor));
        // WHY: Retiring a watch does not refresh the evidence for surviving watches.
        reading = Measurement::measured(reading.measured_at_unix_ms, retained);
        if current.is_empty() {
            reading.measured_at_unix_ms = unix_ms();
        }
        self.publish(reading, anchors);
    }
    fn publish_empty_once(&self, time: u64) {
        if self.latest().value().is_some_and(|rows| rows.is_empty()) {
            return;
        }
        self.publish(Measurement::measured(time, Vec::new()), HashMap::new());
    }
    fn cache_gap(&self, reading: AgentMemoryReading) {
        if let Ok(mut latest) = self.latest.lock() {
            *latest = Published {
                reading,
                anchors: HashMap::new(),
            };
        }
    }
    fn publish(&self, reading: AgentMemoryReading, anchors: ResidentBindings) {
        if let Some(emitter) = self.emitter.get() {
            let _ = emitter.emit(
                AGENT_MEMORY_SAMPLE_EVENT,
                serde_json::to_value(&reading).unwrap_or(serde_json::Value::Null),
            );
        }
        if let Ok(mut latest) = self.latest.lock() {
            *latest = Published { reading, anchors };
        }
    }
}
fn unix_ms() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_process::process::RunHandle;
    use cairn_core_base::services::testing::CapturingEmitter;
    use cairn_procmem::{Census, StartKey};

    const GOLDEN_TIME: u64 = 1_700_000_000_123;

    fn anchor(pid: u32, start: u64) -> ProcessAnchor {
        ProcessAnchor {
            pid,
            start_token: StartKey(start, 0).token(),
        }
    }

    fn register(state: &AgentProcessState, run: &str, pid: u32, start: u64) {
        state
            .register_process(
                run.into(),
                RunHandle::test_handle(Some(run), None).with_leader(anchor(pid, start)),
            )
            .unwrap();
    }

    #[test]
    fn adapters_share_the_authoritative_parity_census_sequence() {
        use cairn_procmem::test_support::parity_census_steps;
        let steps = parity_census_steps();
        let current = Arc::new(Mutex::new(steps[0].clone()));
        let publication = Arc::new(AgentMemorySampler::default());
        let state = Arc::new(AgentProcessState::default());
        register(&state, "run-a", 10, 1);
        register(&state, "run-b", 11, 2);
        let observer = Arc::new(PublicationObserver(Arc::downgrade(&publication)));
        let source = current.clone();
        let clock = current.clone();
        let engine = ProcessTreeSampler::with_source(
            Duration::from_secs(5),
            observer.clone(),
            Arc::new(move |census| {
                assert!(
                    census.storage_wanted.is_empty(),
                    "runner watches do not request storage"
                );
                source.lock().unwrap().census(census)
            }),
            Arc::new(move || clock.lock().unwrap().clocks),
            false,
        );
        let emitter = Arc::new(CapturingEmitter::new());
        publication.bind(state.clone(), emitter.clone(), engine.clone(), observer);
        let mut last_time = 0;
        for step in steps {
            *current.lock().unwrap() = step.clone();
            let before = emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT).len();
            engine.sample_once(&mut Census::default());
            let reading = publication.latest();
            let (_, cached) = state.memory_diagnostic("run-a").unwrap();
            match step.root_memory {
                Some((rss, read, total, incomplete)) => {
                    let cached = cached.expect(step.name);
                    let expected: Vec<_> = step
                        .root_members
                        .iter()
                        .map(|pid| {
                            anchor(
                                *pid,
                                match pid {
                                    10 => 1,
                                    11 => 2,
                                    12 => 3,
                                    13 => 4,
                                    _ => panic!("unexpected fixture identity"),
                                },
                            )
                        })
                        .collect();
                    assert_eq!(cached.members, expected, "{}", step.name);
                    assert_eq!(
                        (
                            cached.resident_bytes,
                            cached.members_read as usize,
                            cached.members_total as usize,
                            cached.incomplete
                        ),
                        (rss, read, total, incomplete),
                        "{}",
                        step.name
                    );
                    let root = reading
                        .value()
                        .unwrap()
                        .iter()
                        .find(|r| r.subject == ResidentSubject::RunId("run-a".into()))
                        .unwrap();
                    assert_eq!(
                        (root.resident_bytes, root.members as usize, root.complete),
                        (rss, total, !incomplete),
                        "{}",
                        step.name
                    );
                }
                None => {
                    assert!(cached.is_none(), "{}", step.name);
                    assert!(reading
                        .value()
                        .unwrap()
                        .iter()
                        .all(|r| r.subject != ResidentSubject::RunId("run-a".into())));
                }
            }
            if step.success {
                last_time = step.clocks.unix_ms;
            } else {
                assert_eq!(
                    emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT).len(),
                    before
                );
            }
            assert_eq!(reading.measured_at_unix_ms, last_time, "{}", step.name);
        }
    }

    #[test]
    fn empty_startup_reconciliation_publishes_once_without_locks_or_a_census() {
        struct StartupEmitter {
            state: Arc<AgentProcessState>,
            events: Mutex<usize>,
        }
        impl EventEmitter for StartupEmitter {
            fn emit(&self, _: &str, _: serde_json::Value) -> Result<(), String> {
                assert!(self.state.memory_diagnostic("run-a").is_none());
                assert!(self.state.memory_bindings().is_empty());
                *self.events.lock().unwrap() += 1;
                Ok(())
            }
            fn emit_empty(&self, event: &str) -> Result<(), String> {
                self.emit(event, serde_json::Value::Null)
            }
        }
        let publication = Arc::new(AgentMemorySampler::default());
        let state = Arc::new(AgentProcessState::default());
        register(&state, "run-a", 41, 10);
        state.processes.lock().unwrap().remove("run-a");
        let observer = Arc::new(PublicationObserver(Arc::downgrade(&publication)));
        let engine = ProcessTreeSampler::with_source(
            Duration::from_secs(5),
            observer.clone(),
            Arc::new(|_| panic!("empty reconciliation must not sample")),
            Arc::new(|| TickClocks {
                monotonic_ms: 0,
                unix_ms: GOLDEN_TIME,
            }),
            false,
        );
        let emitter = Arc::new(StartupEmitter {
            state: state.clone(),
            events: Mutex::new(0),
        });
        publication.bind(state.clone(), emitter.clone(), engine, observer);
        assert!(publication.latest().value().unwrap().is_empty());
        for _ in 0..10 {
            state.transition_to_warm("absent");
        }
        assert_eq!(*emitter.events.lock().unwrap(), 1);
    }

    #[test]
    fn event_is_delivered_before_cache_replacement() {
        struct OrderingEmitter {
            publication: Weak<AgentMemorySampler>,
            seen: Mutex<Vec<AgentMemoryReading>>,
        }
        impl EventEmitter for OrderingEmitter {
            fn emit(&self, _: &str, _: serde_json::Value) -> Result<(), String> {
                self.seen
                    .lock()
                    .unwrap()
                    .push(self.publication.upgrade().unwrap().latest());
                Ok(())
            }
            fn emit_empty(&self, event: &str) -> Result<(), String> {
                self.emit(event, serde_json::Value::Null)
            }
        }
        let publication = Arc::new(AgentMemorySampler::default());
        let emitter = Arc::new(OrderingEmitter {
            publication: Arc::downgrade(&publication),
            seen: Mutex::new(Vec::new()),
        });
        publication.emitter.set(emitter.clone()).ok().unwrap();
        publication.publish(
            Measurement::measured(GOLDEN_TIME, Vec::new()),
            HashMap::new(),
        );
        assert_eq!(
            emitter.seen.lock().unwrap()[0].gap(),
            Some(MeasurementGap::NotSampled)
        );
        assert_eq!(publication.latest().value(), Some(&Vec::new()));
    }
}
