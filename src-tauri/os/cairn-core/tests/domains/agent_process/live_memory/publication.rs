use cairn_common::process_identity::ProcessAnchor;
use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};
use cairn_core::internal::agent_process::live_memory::*;
use cairn_core::internal::agent_process::process::{AgentProcessState, RunHandle};
use cairn_core_base::services::testing::CapturingEmitter;
use cairn_core_base::services::EventEmitter;
use cairn_procmem::{Census, ProcessTreeSampler, StartKey, TickClocks};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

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
    let source = current.clone();
    let clock = current.clone();
    let emitter = Arc::new(CapturingEmitter::new());
    let engine = publication.bind_for_test(state.clone(), emitter.clone(), |observer| {
        ProcessTreeSampler::with_source(
            Duration::from_secs(5),
            observer,
            Arc::new(move |census| {
                assert!(
                    census.storage_wanted.is_empty(),
                    "runner watches do not request storage"
                );
                source.lock().unwrap().census(census)
            }),
            Arc::new(move || clock.lock().unwrap().clocks),
            false,
        )
    });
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
    let emitter = Arc::new(StartupEmitter {
        state: state.clone(),
        events: Mutex::new(0),
    });
    let _engine = publication.bind_for_test(state.clone(), emitter.clone(), |observer| {
        ProcessTreeSampler::with_source(
            Duration::from_secs(5),
            observer,
            Arc::new(|_| panic!("empty reconciliation must not sample")),
            Arc::new(|| TickClocks {
                monotonic_ms: 0,
                unix_ms: GOLDEN_TIME,
            }),
            false,
        )
    });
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
    publication.publish_for_test(
        emitter.clone(),
        Measurement::measured(GOLDEN_TIME, Vec::new()),
    );
    assert_eq!(
        emitter.seen.lock().unwrap()[0].gap(),
        Some(MeasurementGap::NotSampled)
    );
    assert_eq!(publication.latest().value(), Some(&Vec::new()));
}
