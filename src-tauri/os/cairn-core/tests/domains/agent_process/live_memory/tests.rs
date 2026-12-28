use cairn_common::process_identity::ProcessAnchor;
use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};
use cairn_core::internal::agent_process::live_memory::*;
use cairn_core::internal::agent_process::process::{AgentProcessState, RunHandle};
use cairn_core_base::services::testing::CapturingEmitter;
use cairn_procmem::{Census, CensusRow, KernelProcess, ProcessTreeSampler, StartKey, TickClocks};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const GOLDEN_TIME: u64 = 1_700_000_000_123;

const EMPTY_GOLDEN: &str =
    r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"measured","value":[]}}"#;

const PAIR_GOLDEN: &str = r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"measured","value":[{"runId":"run-a","residentBytes":123,"members":2,"complete":true}]}}"#;

const LEADER_GOLDEN: &str = r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"measured","value":[{"runId":"run-a","residentBytes":100,"members":1,"complete":true}]}}"#;

const SURVIVOR_GOLDEN: &str = r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"measured","value":[{"runId":"run-a","residentBytes":23,"members":1,"complete":true}]}}"#;

fn anchor(pid: u32, start: u64) -> ProcessAnchor {
    ProcessAnchor {
        pid,
        start_token: StartKey(start, 0).token(),
    }
}

fn row(pid: u32, parent: u32, bytes: Option<u64>) -> CensusRow {
    CensusRow {
        process: KernelProcess {
            pid,
            parent_pid: parent,
            process_group_id: pid,
            session_id: None,
            start: StartKey(10, 0),
        },
        resident_bytes: bytes,
        physical_footprint_bytes: None,
        cpu_ms: Some(1),
        uninterruptible: false,
        storage_io_bytes: Some(1),
        write_evidence: None,
        scheduling: None,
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

struct Script {
    rows: Vec<CensusRow>,
    unreadable: Vec<u32>,
    incomplete: bool,
    success: bool,
    gate: Option<(Arc<std::sync::Barrier>, Arc<std::sync::Barrier>)>,
}

struct Rig {
    publication: Arc<AgentMemorySampler>,
    state: Arc<AgentProcessState>,
    engine: Arc<ProcessTreeSampler>,
    emitter: Arc<CapturingEmitter>,
    script: Arc<Mutex<Script>>,
    reads: Arc<AtomicUsize>,
    time: Arc<AtomicU64>,
}

impl Rig {
    fn new(rows: Vec<CensusRow>, preregister: bool) -> Self {
        Self::configured(rows, preregister, false, false)
    }
    fn configured(rows: Vec<CensusRow>, preregister: bool, automatic: bool, fail: bool) -> Self {
        let publication = Arc::new(AgentMemorySampler::default());
        let state = Arc::new(AgentProcessState::default());
        if preregister {
            register(&state, "run-a", 41, 10);
        }
        let script = Arc::new(Mutex::new(Script {
            rows,
            unreadable: Vec::new(),
            incomplete: false,
            success: true,
            gate: None,
        }));
        let source = script.clone();
        let reads = Arc::new(AtomicUsize::new(0));
        let counter = reads.clone();
        let time = Arc::new(AtomicU64::new(GOLDEN_TIME));
        let clock = time.clone();
        let emitter = Arc::new(CapturingEmitter::new());
        let engine = publication.bind_for_test(state.clone(), emitter.clone(), |observer| {
            let engine = ProcessTreeSampler::with_source(
                Duration::from_secs(5),
                observer,
                Arc::new(move |out| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    let script = source.lock().unwrap();
                    if let Some((entered, release)) = &script.gate {
                        entered.wait();
                        release.wait();
                    }
                    out.rows.extend(script.rows.iter().copied());
                    out.unreadable.extend(script.unreadable.iter().copied());
                    out.enumeration_incomplete = script.incomplete;
                    script.success
                }),
                Arc::new(move || TickClocks {
                    unix_ms: clock.load(Ordering::SeqCst),
                    monotonic_ms: clock.load(Ordering::SeqCst),
                }),
                automatic,
            );
            if fail {
                engine.fail_next_spawn();
            }
            engine
        });
        Self {
            publication,
            state,
            engine,
            emitter,
            script,
            reads,
            time,
        }
    }
    fn tick(&self) {
        self.engine.sample_once(&mut Census::default());
    }
    fn golden(&self, golden: &str) {
        let reading = self.publication.latest();
        assert_eq!(serde_json::to_vec(&reading).unwrap(), golden.as_bytes());
        assert_eq!(
            self.emitter
                .events_named(AGENT_MEMORY_SAMPLE_EVENT)
                .last()
                .unwrap(),
            &serde_json::from_str::<serde_json::Value>(golden).unwrap()
        );
    }
    fn rows(&self) -> Vec<AgentResident> {
        self.publication
            .latest()
            .value()
            .cloned()
            .unwrap_or_default()
    }
}

#[test]
fn golden_runner_publication_from_shared_census() {
    for (rows, golden) in [
        (
            vec![row(41, 0, Some(100)), row(42, 41, Some(23))],
            PAIR_GOLDEN,
        ),
        (
            vec![row(41, 0, Some(100)), row(42, 41, None)],
            r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"measured","value":[{"runId":"run-a","residentBytes":100,"members":2,"complete":false}]}}"#,
        ),
        (
            vec![row(41, 0, Some(0))],
            r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"measured","value":[{"runId":"run-a","residentBytes":0,"members":1,"complete":true}]}}"#,
        ),
        (Vec::new(), EMPTY_GOLDEN),
        (
            {
                let mut recycled = row(41, 0, Some(100));
                recycled.process.start = StartKey(11, 0);
                vec![recycled]
            },
            EMPTY_GOLDEN,
        ),
    ] {
        let rig = Rig::new(rows, true);
        assert_eq!(rig.reads.load(Ordering::SeqCst), 0);
        rig.tick();
        rig.golden(golden);
        let before = rig.reads.load(Ordering::SeqCst);
        for _ in 0..1000 {
            let _ = rig.publication.latest();
            let _ = rig.state.memory_diagnostic("run-a");
        }
        assert_eq!(rig.reads.load(Ordering::SeqCst), before);
    }
}

#[test]
fn golden_footprint_rides_beside_rss_only_when_every_member_has_one() {
    let with = |mut row: CensusRow, footprint| {
        row.physical_footprint_bytes = footprint;
        row
    };
    let rig = Rig::new(
        vec![
            with(row(41, 0, Some(100)), Some(40)),
            with(row(42, 41, Some(23)), Some(5)),
        ],
        true,
    );
    rig.tick();
    rig.golden(
            r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"measured","value":[{"runId":"run-a","residentBytes":123,"physicalFootprintBytes":45,"members":2,"complete":true}]}}"#,
        );
    rig.script.lock().unwrap().rows[1].physical_footprint_bytes = None;
    rig.tick();
    rig.golden(PAIR_GOLDEN);
}

#[test]
fn golden_runner_approved_membership_corrections_use_real_censuses() {
    for mechanism in ["reparent", "group", "session"] {
        let child_parent = if mechanism == "reparent" { 41 } else { 0 };
        let mut child = row(42, child_parent, Some(23));
        if mechanism == "group" {
            child.process.process_group_id = 41;
        }
        if mechanism == "session" {
            child.process.session_id = Some(41);
        }
        let mut leader = row(41, 0, Some(100));
        if mechanism == "session" {
            leader.process.session_id = Some(41);
        }
        let rig = Rig::new(vec![leader, child], true);
        rig.tick();
        rig.golden(PAIR_GOLDEN);
        rig.script.lock().unwrap().rows[1].process.parent_pid = 0;
        rig.tick();
        rig.golden(PAIR_GOLDEN);
        assert_ne!(PAIR_GOLDEN, LEADER_GOLDEN);
        rig.script.lock().unwrap().rows.remove(0);
        rig.tick();
        rig.golden(SURVIVOR_GOLDEN);
        assert_ne!(SURVIVOR_GOLDEN, EMPTY_GOLDEN);
        rig.script.lock().unwrap().rows[0].process.start = StartKey(11, 0);
        rig.tick();
        rig.golden(EMPTY_GOLDEN);
    }
}

#[test]
fn failed_census_ages_instead_of_restamping_and_then_recovers() {
    let rig = Rig::new(vec![row(41, 0, Some(100))], true);
    rig.tick();
    rig.golden(LEADER_GOLDEN);
    rig.time.store(GOLDEN_TIME + 100, Ordering::SeqCst);
    rig.script.lock().unwrap().success = false;
    let count = rig.emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT).len();
    rig.tick();
    rig.golden(LEADER_GOLDEN);
    assert_eq!(
        rig.emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT).len(),
        count
    );
    assert_eq!(
        rig.state
            .memory_diagnostic("run-a")
            .unwrap()
            .1
            .unwrap()
            .tick_unix_ms,
        GOLDEN_TIME
    );
    rig.script.lock().unwrap().success = true;
    rig.tick();
    assert_eq!(
        rig.publication.latest().measured_at_unix_ms,
        GOLDEN_TIME + 100
    );
}

#[test]
fn registry_removal_replacement_displacement_and_warm_reuse_reconcile() {
    let rig = Rig::new(vec![row(41, 0, Some(100)), row(42, 41, Some(23))], true);
    rig.tick();
    rig.state.transition_to_warm("run-a");
    rig.script.lock().unwrap().rows[1].process.parent_pid = 0;
    rig.tick();
    rig.golden(PAIR_GOLDEN);
    register(&rig.state, "run-a", 43, 10);
    let reads = rig.reads.load(Ordering::SeqCst);
    rig.engine.flush_retirements_once();
    assert_eq!(rig.reads.load(Ordering::SeqCst), reads);
    assert!(
        rig.rows().is_empty(),
        "retirement callback removed the old anchor"
    );
    assert!(rig.state.memory_diagnostic("run-a").unwrap().1.is_none());
    rig.script.lock().unwrap().rows = vec![row(43, 0, Some(7))];
    rig.tick();
    assert_eq!(rig.rows()[0].resident_bytes, 7);
    rig.state
        .register_process(
            "run-b".into(),
            RunHandle::test_handle(Some("run-a"), None).with_leader(anchor(44, 10)),
        )
        .unwrap();
    assert!(
        rig.state.memory_diagnostic("run-a").is_none(),
        "session displacement removed old run"
    );
    rig.engine.flush_retirements_once();
    assert_eq!(rig.reads.load(Ordering::SeqCst), reads + 1);
    assert!(rig.rows().is_empty());
    rig.script.lock().unwrap().rows = vec![row(44, 0, Some(8))];
    rig.tick();
    assert_eq!(
        rig.rows()[0].subject,
        ResidentSubject::RunId("run-b".into())
    );
    rig.state.processes.lock().unwrap().remove("run-b");
    rig.engine.flush_retirements_once();
    assert_eq!(rig.reads.load(Ordering::SeqCst), reads + 2);
    assert!(
        rig.rows().is_empty(),
        "direct registry removal retired the watch"
    );
    let count = rig.emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT).len();
    rig.tick();
    assert_eq!(
        rig.emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT).len(),
        count
    );
}

#[test]
fn overlapping_watches_share_one_census_and_idle_publishes_once() {
    let rig = Rig::new(vec![row(41, 0, Some(100)), row(42, 41, Some(23))], false);
    assert_eq!(rig.emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT).len(), 1);
    assert_eq!(rig.reads.load(Ordering::SeqCst), 0);
    register(&rig.state, "run-a", 41, 10);
    register(&rig.state, "run-b", 42, 10);
    rig.tick();
    assert_eq!(rig.reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        rig.rows()
            .iter()
            .map(|r| r.resident_bytes)
            .collect::<Vec<_>>(),
        vec![123, 23]
    );
    rig.state.processes.lock().unwrap().remove("run-a");
    rig.engine.flush_retirements_once();
    assert_eq!(rig.reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        rig.rows()[0].subject,
        ResidentSubject::RunId("run-b".into())
    );
    rig.state.processes.lock().unwrap().remove("run-b");
    rig.engine.flush_retirements_once();
    assert_eq!(rig.reads.load(Ordering::SeqCst), 1);
    assert!(rig.rows().is_empty());
    let count = rig.emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT).len();
    for _ in 0..10 {
        rig.tick();
    }
    assert_eq!(
        rig.emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT).len(),
        count
    );
}

#[test]
fn golden_gaps_and_injected_spawn_failure() {
    let publication = Arc::new(AgentMemorySampler::default());
    assert_eq!(
        serde_json::to_string(&publication.latest()).unwrap(),
        r#"{"measuredAtUnixMs":0,"reading":{"kind":"unavailable","reason":"notSampled"}}"#
    );
    let rig = Rig::configured(Vec::new(), true, true, true);
    assert!(rig
        .emitter
        .events_named(AGENT_MEMORY_SAMPLE_EVENT)
        .is_empty());
    let mut failure = rig.publication.latest();
    failure.measured_at_unix_ms = GOLDEN_TIME;
    assert_eq!(
        serde_json::to_string(&failure).unwrap(),
        r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"unavailable","reason":"samplingFailed","detail":"sampler thread did not start"}}"#
    );
    let unsupported: AgentMemoryReading =
        Measurement::unavailable(GOLDEN_TIME, MeasurementGap::UnsupportedPlatform);
    assert_eq!(
        serde_json::to_string(&unsupported).unwrap(),
        r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"unavailable","reason":"unsupportedPlatform"}}"#
    );
}

#[test]
fn initially_failed_or_unverified_census_is_an_honest_gap() {
    let rig = Rig::new(Vec::new(), true);
    rig.script.lock().unwrap().success = false;
    rig.tick();
    assert_eq!(
        rig.publication.latest().gap(),
        Some(MeasurementGap::SamplingFailed)
    );
    assert!(rig.state.memory_diagnostic("run-a").unwrap().1.is_none());
    rig.script.lock().unwrap().success = true;
    rig.script.lock().unwrap().unreadable.push(41);
    rig.tick();
    rig.golden(EMPTY_GOLDEN);
    rig.script.lock().unwrap().unreadable.clear();
    rig.script.lock().unwrap().rows.push(row(41, 0, Some(100)));
    rig.tick();
    rig.golden(LEADER_GOLDEN);
}

#[test]
fn removal_or_replacement_fences_an_inflight_census_without_registry_deadlock() {
    for replacement in [None, Some(43), Some(41)] {
        let rig = Rig::new(vec![row(41, 0, Some(100))], true);
        rig.tick();
        let published = rig.emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT).len();
        let entered = Arc::new(std::sync::Barrier::new(2));
        let release = Arc::new(std::sync::Barrier::new(2));
        rig.script.lock().unwrap().gate = Some((entered.clone(), release.clone()));
        let engine = rig.engine.clone();
        let tick = std::thread::spawn(move || engine.sample_once(&mut Census::default()));
        entered.wait();
        let state = rig.state.clone();
        let (mutated, observed) = std::sync::mpsc::channel();
        let retire = std::thread::spawn(move || {
            let mut registry = state.processes.lock().unwrap();
            registry.remove("run-a");
            if let Some(pid) = replacement {
                registry.register(
                    "run-a".into(),
                    RunHandle::test_handle(Some("run-a"), None).with_leader(anchor(pid, 10)),
                );
            }
            drop(registry);
            mutated.send(()).unwrap();
        });
        let mutation_completed = observed.recv_timeout(Duration::from_secs(5));
        release.wait();
        tick.join().unwrap();
        retire.join().unwrap();
        mutation_completed.expect("registry mutation must finish before the census is released");
        rig.engine.flush_retirements_once();
        assert_eq!(rig.reads.load(Ordering::SeqCst), 2);
        let events = rig.emitter.events_named(AGENT_MEMORY_SAMPLE_EVENT);
        assert!(events.len() > published);
        for event in &events[published..] {
            let reading: AgentMemoryReading = serde_json::from_value(event.clone()).unwrap();
            assert!(
                reading.value().is_some_and(|rows| rows.is_empty()),
                "in-flight delivery and retirement must never publish the old binding"
            );
        }
        assert!(
            rig.rows().is_empty(),
            "retired tick cannot republish the old binding"
        );
        if replacement.is_some() {
            assert!(rig.state.memory_diagnostic("run-a").unwrap().1.is_none());
        } else {
            assert!(rig.state.memory_diagnostic("run-a").is_none());
        }
    }
}

#[test]
fn identical_anchors_keep_independent_sticky_histories_and_reinsert_generation() {
    let rig = Rig::new(vec![row(41, 0, Some(100)), row(42, 41, Some(23))], true);
    rig.tick();
    rig.script.lock().unwrap().rows[1].process.parent_pid = 0;
    register(&rig.state, "run-b", 41, 10);
    rig.tick();
    assert_eq!(
        rig.rows()
            .iter()
            .map(|r| r.resident_bytes)
            .collect::<Vec<_>>(),
        vec![123, 100]
    );
    assert_eq!(
        rig.state
            .memory_diagnostic("run-a")
            .unwrap()
            .1
            .unwrap()
            .members
            .len(),
        2
    );
    assert_eq!(
        rig.state
            .memory_diagnostic("run-b")
            .unwrap()
            .1
            .unwrap()
            .members
            .len(),
        1
    );
    register(&rig.state, "run-a", 41, 10);
    rig.engine.flush_retirements_once();
    assert_eq!(rig.reads.load(Ordering::SeqCst), 2);
    assert!(rig.state.memory_diagnostic("run-a").unwrap().1.is_none());
    assert!(rig
        .rows()
        .iter()
        .all(|r| r.subject != ResidentSubject::RunId("run-a".into())));
    rig.tick();
    assert_eq!(
        rig.rows()
            .iter()
            .map(|r| r.resident_bytes)
            .collect::<Vec<_>>(),
        vec![100, 100]
    );
}

#[test]
fn shared_codex_server_tree_is_measured_once_without_thread_rows() {
    let rig = Rig::new(
        vec![
            row(41, 0, Some(100)),
            row(51, 0, Some(200)),
            row(52, 51, Some(30)),
        ],
        true,
    );
    let watch = rig
        .publication
        .register_server_for_test("server-a", anchor(51, 10))
        .unwrap();
    for run in ["thread-a", "thread-b"] {
        rig.state
            .register_process(run.into(), RunHandle::test_handle(Some(run), None))
            .unwrap();
    }
    assert!(rig
        .publication
        .register_server_for_test("server-a", anchor(51, 10))
        .is_none());
    assert_eq!(rig.engine.watched(), 2);
    rig.tick();
    rig.golden(
        r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"measured","value":[{"runId":"run-a","residentBytes":100,"members":1,"complete":true},{"serverId":"server-a","residentBytes":230,"members":2,"complete":true}]}}"#,
    );
    let event = rig
        .emitter
        .events_named(AGENT_MEMORY_SAMPLE_EVENT)
        .pop()
        .unwrap();
    assert_eq!(
        serde_json::from_value::<AgentMemoryReading>(event).unwrap(),
        rig.publication.latest()
    );

    let mut registry = rig.state.processes.lock().unwrap();
    for run in ["run-a", "thread-a", "thread-b"] {
        registry.remove(run);
    }
    drop(registry);
    rig.engine.flush_retirements_once();
    rig.golden(
        r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"measured","value":[{"serverId":"server-a","residentBytes":230,"members":2,"complete":true}]}}"#,
    );
    drop(watch);
    rig.engine.flush_retirements_once();
    assert!(rig.rows().is_empty());
    assert_eq!(rig.engine.watched(), 0);
    assert_eq!(rig.reads.load(Ordering::SeqCst), 1);
}

#[test]
fn shared_codex_memory_never_counts_an_unverified_or_unreadable_member_as_measured() {
    let rig = Rig::new(vec![row(51, 0, Some(200)), row(52, 51, None)], false);
    let _watch = rig
        .publication
        .register_server_for_test("server-a", anchor(51, 10))
        .unwrap();
    let _stale = rig
        .publication
        .register_server_for_test("reused-pid", anchor(51, 9))
        .unwrap();
    rig.tick();
    rig.golden(
        r#"{"measuredAtUnixMs":1700000000123,"reading":{"kind":"measured","value":[{"serverId":"server-a","residentBytes":200,"members":2,"complete":false}]}}"#,
    );
}
