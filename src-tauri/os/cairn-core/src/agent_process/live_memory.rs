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
    #[cfg(feature = "test-utils")]
    pub fn publish_for_test(&self, emitter: Arc<dyn EventEmitter>, reading: AgentMemoryReading) {
        assert!(
            self.emitter.set(emitter).is_ok(),
            "the sampler is already bound"
        );
        self.publish(reading, HashMap::new());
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
