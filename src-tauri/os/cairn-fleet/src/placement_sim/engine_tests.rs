use super::*;
use serde_json::json;

// WHY: A literal, never derived from the protocol constants, so the fixtures' era moves
// only by an edit.
pub(in crate::placement_sim) const HISTORICAL_FIXTURE_PEER_PROTOCOL: u32 = 221;
const _: () = assert!(
    HISTORICAL_FIXTURE_PEER_PROTOCOL >= MIN_SUPPORTED_EXECUTOR_PROTOCOL,
    "the placement-sim fixtures' era is below the supported executor minimum, which replay refuses: raise HISTORICAL_FIXTURE_PEER_PROTOCOL to the new minimum"
);

pub(in crate::placement_sim) fn fixture() -> Corpus {
    serde_json::from_value(json!({
        "header":{"corpus_id":"fixture","schema_version":1,"sizing_era":"pre-8490","seat_model":"pre-1502","peer_protocol_basis":HISTORICAL_FIXTURE_PEER_PROTOCOL,"admission_model":"attempt-sentinel-v1","split":"tuning","flags":[Derivation::SyntheticQueuedAt],
            "command_class_coverage":{"check_arrivals":2,"classified_checks":2},
            "evidence_coverage":{"arrivals":2,"absent_arrivals":2,"machine_pairs":2,"absent_machine_pairs":2},
            "hard_key_input_coverage":{"arrivals":2,"absent_arrivals":2,"machine_pairs":2,"absent_machine_pairs":2},
            "release_policy":{"new_base_first_journal_unix_ms":null,"arrivals":{"before":2,"after":0}},
            "runner_events":RunnerEventCoverage::from_rows([]).unwrap()},
        "host_memory_groups":{},
        "machines":[{
            "id":"m01","os":"linux","arch":"x86_64","role":"general","cores":8,
            "concurrency_limit":8,"total_memory_bytes":34359738368u64,"memory_budget_bytes":34359738368u64,
            "compile_slots":1,"disk_free_bytes":1099511627776u64,"toolchains":[],
            "peer_protocol_version":HISTORICAL_FIXTURE_PEER_PROTOCOL,"colocated":true,"derived":false
        }],
        "traces":[{"id":"trace","split":"tuning","source_start_ms":0,"duration_ms":1000,
            "offer_latency_ms":2,"initially_attached":["m01"],"arrivals":[arrival("e1",0),arrival("e2",1)],
            "initial_running":[],"events":[],"service_evidence":[]}]
    })).unwrap()
}
fn arrival(id: &str, sequence: u64) -> serde_json::Value {
    json!({"id":id,"at_ms":0,"queued_at_unix_ms":SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS,"request_origin":"no_join","waiting_since_ms":0,"horizon_ms":10000,"reserve_from_ms":9000,"sequence":sequence,
        "priority":"reviewCheck","work_class":"reviewChecks","command_class":"cargoCheck","admission_kind":"command","mobility":"spillEligible",
        "reservation":{"memoryBytes":1073741824u64,"diskGrowthBytes":0,"concurrencyUnits":1},
        "process_evidence_by_machine":{},"requestedSelection":null,"hard_key_facts_by_machine":{},"learned_estimate":null,"standing":false,"project":"h:0000000000000000","repository":"h:0000000000000001",
        "affinity":null,"selector":null,"pinned_machine":null,"home_machine":null,"required_peer_features":[],
        "verdict_platforms":[],"historical_machine":"m01","observed_duration_ms":100,"historical_warm":false,
        "withdrawal_ms":null,"flags":[]})
}
struct PresentDaySeats {
    dispatcher: DispatcherPolicy,
    pinned: bool,
}

impl PlacementPolicy for PresentDaySeats {
    fn apply(&mut self, mut command: PolicyCommand, now: u64) -> Effects {
        if let PolicyCommand::Enqueue(waiting) = &mut command {
            if waiting.priority == CellPriority::AgentInteractive {
                waiting.pinned_interactive_compile = self.pinned.then(|| "m01".into());
            } else if waiting.entry_id.starts_with("cadence") {
                waiting.seat =
                    crate::seat::Seat::cadence(if waiting.sequence == 0 { 0 } else { 55 });
            }
        }
        self.dispatcher.apply(command, now)
    }

    fn next_deadline(&self) -> Option<u64> {
        self.dispatcher.next_deadline()
    }

    fn stranded(&self, now: u64) -> usize {
        self.dispatcher.stranded(now)
    }

    fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
        self.dispatcher.reserved_on_link(machine, generation)
    }
}

#[test]
fn pinned_preview_claims_the_first_vacancy_against_successive_check_holds() {
    for release in [100, 200, 300] {
        let mut corpus = fixture();
        let trace = &mut corpus.traces[0];
        let template = trace.arrivals.remove(0);
        trace.arrivals.clear();
        trace.duration_ms = 2_000;
        trace.initial_running.push(InitialRunning {
            arrival: template.clone(),
            machine: "m01".into(),
            remaining_ms: release,
        });
        for index in 0..8 {
            let mut check = template.clone();
            check.id = format!(
                "{}-{index}",
                if index % 3 == 0 { "cadence" } else { "check" }
            );
            check.at_ms = index * 10;
            check.waiting_since_ms = check.at_ms;
            check.queued_at_unix_ms = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + check.at_ms;
            check.sequence = index;
            check.reserve_from_ms = if index > 0 && index % 3 == 0 {
                check.at_ms.max(55)
            } else {
                check.at_ms
            };
            if index % 3 == 1 {
                check.priority = CellPriority::WriteCheck;
            }
            trace.arrivals.push(check);
        }
        let mut preview = template;
        preview.id = "preview".into();
        preview.at_ms = 75;
        preview.waiting_since_ms = 75;
        preview.queued_at_unix_ms = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + preview.at_ms;
        preview.sequence = 8;
        preview.priority = CellPriority::AgentInteractive;
        preview.work_class = PlacementWorkClass::DevInstances;
        preview.mobility = PlacementMobility::PinnedOrColocated;
        preview.pinned_machine = Some("m01".into());
        preview.reserve_from_ms = preview.horizon_ms;
        trace.arrivals.push(preview);

        let trace = &corpus.traces[0];
        let model = ServiceModel::build(&corpus);
        let run = |pinned| {
            run_with_policy(
                &corpus,
                trace,
                &model,
                0,
                1.0,
                PresentDaySeats {
                    dispatcher: DispatcherPolicy::default(),
                    pinned,
                },
            )
            .unwrap()
        };
        let baseline = run(false);
        assert_eq!(baseline.placements[0].entry_id, "cadence-0");
        let fixed = run(true);
        assert!(fixed.violations.is_empty(), "{:?}", fixed.violations);
        assert_eq!(fixed.placements[0].entry_id, "preview");
        assert_eq!(
            fixed.placements[0].start_ms,
            release + trace.offer_latency_ms
        );
        assert!(fixed.headroom_holds_installed >= 9);
        assert_eq!(fixed.placements.len(), 9);
        for pair in fixed.placements.windows(2) {
            assert!(pair[1].start_ms >= pair[0].start_ms + pair[0].service_ms);
        }
    }
}

fn discrete(run: TraceRun) -> serde_json::Value {
    let mut value = serde_json::to_value(run).unwrap();
    value.as_object_mut().unwrap().remove("dispatcher_cpu_us");
    value
}
#[test]
fn fresh_dispatchers_are_deterministic_and_compile_work_serializes() {
    let corpus = fixture();
    let model = ServiceModel::build(&corpus);
    let trace = &corpus.traces[0];
    let baseline = run_trace(&corpus, trace, &model, 7, 1.25).unwrap();
    assert!(baseline.violations.is_empty(), "{:?}", baseline.violations);
    assert!(baseline.compile_contention);
    assert_eq!(baseline.reservation_table.len(), 2);
    assert!(baseline
        .reservation_table
        .values()
        .all(|machines| machines.contains_key("m01")));
    assert_eq!(
        baseline.reservation_digest,
        super::super::corpus::sha256(&serde_json::to_vec(&baseline.reservation_table).unwrap(),)
    );
    eprintln!(
        "PLACEMENT_RESERVATION_TABLE={}",
        serde_json::to_string(&baseline.reservation_table).unwrap()
    );
    assert_eq!(baseline.placements.len(), 2);
    assert!(baseline.placements[1].start_ms >= baseline.placements[0].start_ms + 100);
    let expected = discrete(baseline);
    for _ in 0..5 {
        assert_eq!(
            discrete(run_trace(&corpus, trace, &model, 7, 1.25).unwrap()),
            expected
        );
    }
    let other = discrete(run_trace(&corpus, trace, &model, 99, 1.25).unwrap());
    assert_eq!(
        discrete(run_trace(&corpus, trace, &model, 99, 1.25).unwrap()),
        other
    );
}
#[derive(Default)]
pub(in crate::placement_sim) struct Overcommit {
    next: u64,
    horizons: BTreeMap<String, u64>,
    rejected: BTreeMap<String, u64>,
}
impl PlacementPolicy for Overcommit {
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        match command {
            PolicyCommand::Room(_, _, seq, _) => {
                self.next = seq;
                Effects::default()
            }
            PolicyCommand::Enqueue(entry) => {
                self.horizons
                    .insert(entry.entry_id.clone(), entry.horizon_unix_ms);
                Effects {
                    assigned: vec![Assignment {
                        entry_id: entry.entry_id,
                        executor_id: entry
                            .candidates
                            .keys()
                            .min()
                            .cloned()
                            .unwrap_or_else(|| "m01".into()),
                        generation: 1,
                        seq: self.next,
                        reserve: false,
                        authorized_from_unix_ms: None,
                        shared_charge_id: None,
                        admission: Default::default(),
                    }],
                    ..Effects::default()
                }
            }
            PolicyCommand::Decline(assignment) => {
                self.rejected.insert(
                    assignment.entry_id.clone(),
                    self.horizons[&assignment.entry_id],
                );
                Effects::default()
            }
            PolicyCommand::Deadline => {
                let expired: Vec<_> = self
                    .rejected
                    .iter()
                    .filter(|(_, at)| **at <= now)
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in &expired {
                    self.rejected.remove(id);
                }
                Effects {
                    expired,
                    ..Effects::default()
                }
            }
            _ => Effects::default(),
        }
    }
    fn next_deadline(&self) -> Option<u64> {
        self.rejected.values().copied().min()
    }
    fn stranded(&self, _: u64) -> usize {
        0
    }
}
#[test]
fn nonfitting_ordinary_offer_is_audited_then_refused_and_settles() {
    let mut corpus = fixture();
    corpus.traces[0].offer_latency_ms = 0;
    let model = ServiceModel::build(&corpus);
    let result = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        Overcommit::default(),
    )
    .unwrap();
    assert_eq!(result.placements.len(), 1);
    assert_eq!(result.offers_refused_at_delivery, 1);
    assert!(result.entries.iter().any(|entry| entry.expired));
    assert_eq!(
        result.violations.get("admission_violation:compile_slots"),
        Some(&1)
    );
    assert!(result.entries.iter().all(|e| e.completed || e.expired));
    let baseline = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    let failures = super::super::metrics::gates(
        &super::super::metrics::measure(&[result]),
        &super::super::metrics::measure(&[baseline]),
        &BTreeMap::new(),
        None,
    );
    assert!(failures
        .iter()
        .any(|f| f.id == "admission_violation:compile_slots" && f.scope == "aggregate"));
}
#[test]
fn unsupported_forced_placement_is_imputed_and_sensitivity_changes_actual_service() {
    let mut corpus = fixture();
    let mut machine = corpus.machines[0].clone();
    machine.id = "m02".into();
    corpus.machines.push(machine);
    corpus.traces[0].initially_attached.push("m02".into());
    for entry in &mut corpus.traces[0].arrivals {
        entry.pinned_machine = Some("m02".into());
    }
    let model = ServiceModel::build(&corpus);
    let run = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    assert!(run.placements.iter().all(|p| p.imputed
        && p.service_ms == 125
        && p.unsupported_reason.as_deref() == Some("machine_class_unsupported")));
    let pessimistic = run_trace(&corpus, &corpus.traces[0], &model, 0, 2.0).unwrap();
    assert!(pessimistic.placements.iter().all(|p| p.service_ms == 200));
    assert!(
        pessimistic
            .entries
            .iter()
            .map(|e| e.first_start_ms.unwrap())
            .sum::<u64>()
            > run
                .entries
                .iter()
                .map(|e| e.first_start_ms.unwrap())
                .sum::<u64>()
    );
}
#[test]
fn detach_restarts_claimed_work_instead_of_losing_it() {
    let mut corpus = fixture();
    corpus.traces[0].arrivals.truncate(1);
    corpus.traces[0].events = vec![
        MachineEvent {
            at_ms: 20,
            sequence: 0,
            machine: "m01".into(),
            kind: MachineEventKind::Detach,
            capacity: None,
        },
        MachineEvent {
            at_ms: 40,
            sequence: 1,
            machine: "m01".into(),
            kind: MachineEventKind::Attach,
            capacity: None,
        },
    ];
    let model = ServiceModel::build(&corpus);
    let result = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(result.violations.is_empty(), "{:?}", result.violations);
    assert_eq!(result.placements.len(), 2);
    assert_eq!(result.entries[0].exit_ms, 142);
    assert!(result.entries[0].completed);
}
#[test]
fn reserved_delivery_waits_for_room_instead_of_starting_over_capacity() {
    let mut corpus = fixture();
    for e in &mut corpus.traces[0].arrivals {
        e.reserve_from_ms = 0;
    }
    let model = ServiceModel::build(&corpus);
    let result = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(result.violations.is_empty(), "{:?}", result.violations);
    assert_eq!(result.placements.len(), 2);
    assert!(result.placements[1].start_ms >= result.placements[0].start_ms + 100);
}

#[derive(Default)]
struct OsBlind(DispatcherPolicy);
impl PlacementPolicy for OsBlind {
    fn apply(&mut self, mut command: PolicyCommand, now: u64) -> Effects {
        if let PolicyCommand::Enqueue(Waiting { candidates, .. })
        | PolicyCommand::Candidates(_, candidates) = &mut command
        {
            for candidate in candidates.values_mut() {
                candidate.os.clear();
            }
        }
        self.0.apply(command, now)
    }
    fn next_deadline(&self) -> Option<u64> {
        self.0.next_deadline()
    }
    fn stranded(&self, now: u64) -> usize {
        self.0.stranded(now)
    }
    fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
        self.0.reserved_on_link(machine, generation)
    }
}

const GIB: u64 = 1 << 30;
// WHY: Off the ten-millisecond arrival grid: the engine audits an arrival before a deadline due
// at the same instant, and would report the entry just entitled as stranded.
const ENTITLED_MS: u64 = 1_001;
const LAST_ARRIVAL_MS: u64 = 12_000;

fn one_scarce_and_two_linux(scarce: &str) -> (Corpus, Arrival) {
    let mut corpus = fixture();
    let mut machine = corpus.machines[0].clone();
    machine.cores = 16;
    machine.concurrency_limit = 16;
    machine.compile_slots = 2;
    machine.colocated = false;
    corpus.machines = [("m01", scarce), ("m02", "linux"), ("m03", "linux")]
        .map(|(id, os)| {
            let mut machine = machine.clone();
            machine.id = id.into();
            machine.os = os.into();
            machine
        })
        .into();
    let trace = &mut corpus.traces[0];
    trace.duration_ms = 30_000;
    trace.initially_attached = ["m01", "m02", "m03"].map(String::from).into();
    let mut template = trace.arrivals.remove(0);
    trace.arrivals.clear();
    template.horizon_ms = 200_000;
    template.reservation.memory_bytes = 12 * GIB;
    template.reservation.concurrency_units = 4;
    template.observed_duration_ms = Some(200);
    (corpus, template)
}

fn arriving(template: &Arrival, id: String, at_ms: u64, sequence: u64) -> Arrival {
    let mut arrival = template.clone();
    arrival.id = id;
    arrival.at_ms = at_ms;
    arrival.waiting_since_ms = at_ms;
    arrival.queued_at_unix_ms = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + at_ms;
    arrival.sequence = sequence;
    arrival.reserve_from_ms = at_ms + ENTITLED_MS;
    arrival
}

#[test]
fn movable_work_keeps_running_under_constant_load_bound_to_each_os() {
    let (mut corpus, template) = one_scarce_and_two_linux("macos");
    let trace = &mut corpus.traces[0];
    let mut sequence = 0;
    for (kind, every_ms, os) in [
        ("mac", 70, Some("macos")),
        ("linux", 80, Some("linux")),
        ("movable", 400, None),
    ] {
        for index in 0..=LAST_ARRIVAL_MS / every_ms {
            sequence += 1;
            let id = format!("{kind}-{index}");
            let mut arrival = arriving(&template, id, index * every_ms, sequence);
            arrival.verdict_platforms = os.map(String::from).into_iter().collect();
            trace.arrivals.push(arrival);
        }
    }
    trace.arrivals.sort_by_key(|arrival| arrival.at_ms);
    let model = ServiceModel::build(&corpus);
    let trace = &corpus.traces[0];
    let run = run_trace(&corpus, trace, &model, 0, 1.0).unwrap();
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    let longest = run.placements.iter().map(|p| p.service_ms).max().unwrap();
    let mut movable = 0;
    for placement in &run.placements {
        if !placement.entry_id.starts_with("movable") {
            continue;
        }
        movable += 1;
        let arrived = trace
            .arrivals
            .iter()
            .find(|arrival| arrival.id == placement.entry_id)
            .unwrap()
            .at_ms;
        assert!(
            placement.start_ms - arrived <= ENTITLED_MS + 2 * longest,
            "{} waited {} ms",
            placement.entry_id,
            placement.start_ms - arrived
        );
    }
    assert_eq!(movable, LAST_ARRIVAL_MS / 400 + 1);
}

#[test]
fn scarce_os_work_starts_in_bounded_time_under_continuous_movable_load() {
    for scarce in ["macos", "windows"] {
        let (mut corpus, template) = one_scarce_and_two_linux(scarce);
        let trace = &mut corpus.traces[0];
        for index in 0..=LAST_ARRIVAL_MS / 40 {
            let mut batch = arriving(&template, format!("batch-{index}"), index * 40, index);
            batch.priority = CellPriority::AgentInteractive;
            batch.work_class = PlacementWorkClass::AgentSessions;
            trace.arrivals.push(batch);
        }
        let mut bound = arriving(&template, "bound".into(), 500, 1_000);
        bound.reservation.memory_bytes = 24 * GIB;
        bound.verdict_platforms = vec![scarce.into()];
        trace.arrivals.push(bound);
        trace.arrivals.sort_by_key(|arrival| arrival.at_ms);

        let model = ServiceModel::build(&corpus);
        let trace = &corpus.traces[0];
        let start_of = |run: &TraceRun| {
            run.placements
                .iter()
                .find(|placement| placement.entry_id == "bound")
                .map(|placement| placement.start_ms)
                .expect("the bound work runs in the end")
        };
        let blind = run_with_policy(&corpus, trace, &model, 0, 1.0, OsBlind::default()).unwrap();
        assert!(
            start_of(&blind) > LAST_ARRIVAL_MS,
            "{scarce}: without the rule it outwaits every arrival, started {}",
            start_of(&blind)
        );
        let run = run_trace(&corpus, trace, &model, 0, 1.0).unwrap();
        assert!(run.violations.is_empty(), "{:?}", run.violations);
        let longest = run.placements.iter().map(|p| p.service_ms).max().unwrap();
        let bound_ms = 500 + ENTITLED_MS + longest + 10 * trace.offer_latency_ms;
        assert!(
            start_of(&run) <= bound_ms,
            "{scarce}: started {} past {bound_ms}",
            start_of(&run)
        );
        assert!(run.entries.iter().all(|entry| entry.completed));
    }
}

#[derive(Default)]
struct StarveInteractive {
    production: DispatcherPolicy,
    checks: std::collections::BTreeSet<String>,
    held: BTreeMap<String, Waiting>,
}
impl PlacementPolicy for StarveInteractive {
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        match command {
            PolicyCommand::Enqueue(entry)
                if entry.priority == CellPriority::AgentInteractive && !self.checks.is_empty() =>
            {
                self.held.insert(entry.entry_id.clone(), entry);
                Effects::default()
            }
            PolicyCommand::Enqueue(entry) => {
                if entry.priority != CellPriority::AgentInteractive {
                    self.checks.insert(entry.entry_id.clone());
                }
                self.production.apply(PolicyCommand::Enqueue(entry), now)
            }
            PolicyCommand::Deadline => {
                let expired: Vec<_> = self
                    .held
                    .iter()
                    .filter(|(_, e)| e.horizon_unix_ms <= now)
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in &expired {
                    self.held.remove(id);
                }
                let mut effects = self.production.apply(PolicyCommand::Deadline, now);
                effects.expired.extend(expired);
                effects
            }
            PolicyCommand::Claimed(id, machine) => {
                self.checks.remove(&id);
                let mut effects = self
                    .production
                    .apply(PolicyCommand::Claimed(id, machine), now);
                if self.checks.is_empty() {
                    for (_, waiting) in std::mem::take(&mut self.held) {
                        effects.absorb(self.production.apply(PolicyCommand::Enqueue(waiting), now));
                    }
                }
                effects
            }
            other => self.production.apply(other, now),
        }
    }
    fn next_deadline(&self) -> Option<u64> {
        self.production
            .next_deadline()
            .into_iter()
            .chain(self.held.values().map(|e| e.horizon_unix_ms))
            .min()
    }
    fn stranded(&self, now: u64) -> usize {
        self.production.stranded(now)
    }
}
#[test]
fn starving_interactive_policy_fails_both_protected_class_gates() {
    use super::super::metrics::{gates, measure};
    let mut corpus = fixture();
    let mut interactive = corpus.traces[0].arrivals[0].clone();
    interactive.id = "interactive".into();
    interactive.at_ms = 1;
    interactive.queued_at_unix_ms = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + interactive.at_ms;
    interactive.waiting_since_ms = 1;
    interactive.horizon_ms = 50;
    interactive.reserve_from_ms = 50;
    interactive.priority = CellPriority::AgentInteractive;
    interactive.work_class = PlacementWorkClass::AgentSessions;
    interactive.command_class = CellCommandClass::Other;
    interactive.mobility = PlacementMobility::PinnedOrColocated;
    interactive.home_machine = Some("m01".into());
    corpus.traces[0].arrivals.push(interactive);
    let model = ServiceModel::build(&corpus);
    let base = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    let bad = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        StarveInteractive::default(),
    )
    .unwrap();
    let failures = gates(
        &measure(&[bad]),
        &measure(&[base]),
        &BTreeMap::from([("agentInteractive".into(), 10)]),
        None,
    );
    assert!(failures
        .iter()
        .any(|f| f.id == "starvation_bound:agentInteractive" && f.scope == "aggregate"));
    assert!(failures.iter().any(|f| f.id
        == "horizon_expirations_increase:agentInteractive/pinnedOrColocated"
        && f.scope == "aggregate"));
}

#[test]
fn machine_ties_and_room_changes_are_deterministic_across_fresh_maps() {
    let mut corpus = fixture();
    for id in ["m02", "m03"] {
        let mut machine = corpus.machines[0].clone();
        machine.id = id.into();
        corpus.machines.push(machine);
        corpus.traces[0].initially_attached.push(id.into());
    }
    let template = corpus.traces[0].arrivals[0].clone();
    corpus.traces[0].arrivals = (0..12)
        .map(|sequence| {
            let mut entry = template.clone();
            entry.id = format!("e{sequence:02}");
            entry.sequence = sequence;
            entry.reserve_from_ms = 0;
            entry
        })
        .collect();
    let model = ServiceModel::build(&corpus);
    let expected = discrete(run_trace(&corpus, &corpus.traces[0], &model, 3, 1.25).unwrap());
    for _ in 0..5 {
        assert_eq!(
            discrete(run_trace(&corpus, &corpus.traces[0], &model, 3, 1.25).unwrap()),
            expected
        );
    }
}

#[test]
fn a_policy_bypassing_hard_candidate_filters_is_disqualified_by_the_auditor() {
    let mut corpus = fixture();
    corpus.traces[0].arrivals.truncate(1);
    corpus.machines[0].role = MachineRole::InferenceOnly;
    let entry = &mut corpus.traces[0].arrivals[0];
    entry.pinned_machine = Some("m02".into());
    entry.selector = Some(Selector {
        name_token: None,
        machine: Some("m02".into()),
        os: Some("macos".into()),
        required_toolchains: vec!["rust".into()],
    });
    entry.verdict_platforms = vec!["macos".into()];
    let model = ServiceModel::build(&corpus);
    let result = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        Overcommit::default(),
    )
    .unwrap();
    for kind in ["pin", "selector", "role", "verdict_platform"] {
        assert_eq!(
            result
                .violations
                .get(&format!("admission_violation:{kind}")),
            Some(&1)
        );
    }
    let entry = &mut corpus.traces[0].arrivals[0];
    entry.pinned_machine = None;
    entry.selector = None;
    entry.mobility = PlacementMobility::PinnedOrColocated;
    entry.home_machine = Some("m02".into());
    let result = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        Overcommit::default(),
    )
    .unwrap();
    assert_eq!(
        result.violations.get("admission_violation:mobility"),
        Some(&1)
    );
}
#[test]
fn seeded_claim_interrupted_after_its_horizon_is_tracked_without_scoring_prehistory() {
    let mut corpus = fixture();
    let mut arrival = corpus.traces[0].arrivals.remove(0);
    corpus.traces[0].arrivals.clear();
    arrival.horizon_ms = 10;
    corpus.traces[0].initial_running.push(InitialRunning {
        arrival,
        machine: "m01".into(),
        remaining_ms: 100,
    });
    corpus.traces[0].events.push(MachineEvent {
        at_ms: 20,
        sequence: 0,
        machine: "m01".into(),
        kind: MachineEventKind::Detach,
        capacity: None,
    });
    let model = ServiceModel::build(&corpus);
    let result = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(result.entries.is_empty());
    assert_eq!(result.seeded_entries.len(), 1);
    assert!(result.seeded_entries[0].expired);
    assert_eq!(result.seeded_entries[0].exit_ms, 20);
    assert!(result.violations.is_empty());
}

#[derive(Default)]
struct Unconfigured(DispatcherPolicy);
impl PlacementPolicy for Unconfigured {
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        self.0.apply(command, now)
    }
    fn next_deadline(&self) -> Option<u64> {
        self.0.next_deadline()
    }
    fn stranded(&self, now: u64) -> usize {
        self.0.stranded(now)
    }
}
#[test]
fn empty_shared_configuration_preserves_unconfigured_decisions() {
    let corpus = fixture();
    let model = ServiceModel::build(&corpus);
    for seed in [0, 7, 99] {
        assert_eq!(
            discrete(run_trace(&corpus, &corpus.traces[0], &model, seed, 1.25).unwrap()),
            discrete(
                run_with_policy(
                    &corpus,
                    &corpus.traces[0],
                    &model,
                    seed,
                    1.25,
                    Unconfigured::default()
                )
                .unwrap()
            )
        );
    }
}
#[derive(Default)]
struct ChargeParity(DispatcherPolicy);
impl PlacementPolicy for ChargeParity {
    fn configure_shared(&mut self, corpus: &Corpus) -> Result<(), String> {
        self.0.configure_shared(corpus)
    }
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        let effects = self.0.apply(command, now);
        for assignment in &effects.assigned {
            assert!(assignment.shared_charge_id.is_some());
            assert_eq!(
                assignment.shared_charge_id,
                self.0 .0.shared_memory.matching(
                    &assignment.entry_id,
                    &assignment.executor_id,
                    assignment.generation,
                )
            );
        }
        effects
    }
    fn next_deadline(&self) -> Option<u64> {
        self.0.next_deadline()
    }
    fn stranded(&self, now: u64) -> usize {
        self.0.stranded(now)
    }
}
#[test]
fn shared_host_ceiling_serializes_siblings_and_independent_audit_rejects_bad_policy() {
    let mut corpus = fixture();
    let mut sibling = corpus.machines[0].clone();
    sibling.id = "m02".into();
    corpus.machines.push(sibling);
    corpus.host_memory_groups.insert(
        "host".into(),
        HostMemoryGroup {
            members: ["m01".into(), "m02".into()].into_iter().collect(),
            this_runner_is_admission_authority: true,
            ceiling_bytes: 32 * 1024 * 1024 * 1024,
            unmatched_owned_bytes: 0,
            basis: HostMemoryGroupBasis::CaptureSnapshot,
        },
    );
    corpus.traces[0].initially_attached.push("m02".into());
    for (entry, machine) in corpus.traces[0].arrivals.iter_mut().zip(["m01", "m02"]) {
        entry.pinned_machine = Some(machine.into());
        entry.reservation.memory_bytes = 20 * 1024 * 1024 * 1024;
        entry.historical_machine = Some(machine.into());
    }
    let model = ServiceModel::build(&corpus);
    let trace = &corpus.traces[0];
    let good = run_with_policy(&corpus, trace, &model, 0, 1.25, ChargeParity::default()).unwrap();
    assert!(good.violations.is_empty(), "{:?}", good.violations);
    assert_eq!(good.placements.len(), 2);
    assert!(
        good.placements[1].start_ms >= good.placements[0].start_ms + good.placements[0].service_ms
    );
    assert!(good.shared_memory_refusals > 0);
    assert_eq!(
        good.grouped_host_busy_ms,
        good.placements
            .iter()
            .map(|p| u128::from(p.service_ms))
            .sum::<u128>()
    );
    assert_eq!(
        discrete(good),
        discrete(run_trace(&corpus, trace, &model, 0, 1.25).unwrap())
    );
    let bad = run_with_policy(&corpus, trace, &model, 0, 1.25, Overcommit::default()).unwrap();
    assert_eq!(bad.placements.len(), 2);
    assert_eq!(
        bad.violations.get("admission_violation:shared_memory"),
        Some(&1)
    );
}

#[derive(Default)]
struct ObserveHolds {
    policy: DispatcherPolicy,
    announced: usize,
    generation: u64,
    reverse: bool,
}
impl PlacementPolicy for ObserveHolds {
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        if let PolicyCommand::Room(_, generation, _, room) = &command {
            if self.generation != *generation {
                assert!(
                    room.holds.is_empty(),
                    "a new executor process inherits no holds"
                );
                self.generation = *generation;
            }
            if !room.holds.is_empty() {
                assert!(now >= 2, "executor cannot hold an undelivered offer");
                self.announced += 1;
            }
        }
        let mut effects = self.policy.apply(command, now);
        if self.reverse {
            effects.assigned.reverse();
        }
        effects
    }
    fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
        self.policy.reserved_on_link(machine, generation)
    }
    fn next_deadline(&self) -> Option<u64> {
        self.policy.next_deadline()
    }
    fn stranded(&self, now: u64) -> usize {
        self.policy.stranded(now)
    }
}
#[test]
fn replay_installs_an_aged_interactive_headroom_hold() {
    let mut corpus = fixture();
    let machine = &mut corpus.machines[0];
    machine.cores = 16;
    machine.concurrency_limit = 16;
    machine.compile_slots = 2;

    let trace = &mut corpus.traces[0];
    let mut blocker = trace.arrivals.remove(0);
    blocker.reservation.memory_bytes = 20 << 30;
    trace.initial_running.push(InitialRunning {
        machine: machine.id.clone(),
        arrival: blocker,
        remaining_ms: 1_000_000,
    });
    let waiting = &mut trace.arrivals[0];
    waiting.priority = CellPriority::AgentInteractive;
    waiting.work_class = PlacementWorkClass::AgentSessions;
    waiting.reservation.memory_bytes = 20 << 30;
    waiting.horizon_ms = 6 * 60 * 60_000;
    waiting.reserve_from_ms = 15 * 60_000;

    let model = ServiceModel::build(&corpus);
    let run = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.0).unwrap();
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    assert_eq!(run.headroom_holds_installed, 1);
    assert!(run.entries.iter().all(|entry| entry.completed));
}

#[test]
fn executor_hold_is_installed_after_delivery_and_survives_refusal_until_reoffer() {
    let mut corpus = fixture();
    for entry in &mut corpus.traces[0].arrivals {
        entry.reserve_from_ms = 0;
    }
    let model = ServiceModel::build(&corpus);
    let run = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        ObserveHolds::default(),
    )
    .unwrap();
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    assert_eq!(run.placements.len(), 2);
    assert!(run.headroom_holds_installed > 0);
    assert_eq!(run.headroom_holds_lost, 0);
    assert_eq!(run.headroom_reasks, 0);
    assert!(run.entries.iter().all(|entry| entry.completed));
    corpus.traces[0].events = vec![
        MachineEvent {
            at_ms: 10,
            sequence: 0,
            machine: "m01".into(),
            kind: MachineEventKind::Detach,
            capacity: None,
        },
        MachineEvent {
            at_ms: 20,
            sequence: 1,
            machine: "m01".into(),
            kind: MachineEventKind::Attach,
            capacity: None,
        },
    ];
    let restarted = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        ObserveHolds::default(),
    )
    .unwrap();
    assert!(
        restarted.violations.is_empty(),
        "{:?}",
        restarted.violations
    );
    assert!(restarted.entries.iter().all(|entry| entry.completed));
    assert_eq!(restarted.headroom_holds_lost, 0);
    assert_eq!(restarted.offers_refused_at_delivery, 1);
    assert_eq!(
        restarted
            .placements
            .iter()
            .filter(|p| p.entry_id == "e1")
            .count(),
        2
    );
    let mut reversed_race = false;
    for seed in 0..8 {
        let reversed = run_with_policy(
            &corpus,
            &corpus.traces[0],
            &model,
            seed,
            1.25,
            ObserveHolds {
                reverse: true,
                ..ObserveHolds::default()
            },
        )
        .unwrap();
        assert!(reversed.violations.is_empty(), "{:?}", reversed.violations);
        assert!(reversed.entries.iter().all(|entry| entry.completed));
        if reversed.offers_refused_at_delivery == 1 {
            reversed_race = true;
            break;
        }
    }
    assert!(
        reversed_race,
        "seeded delivery must cover the reversed-effects reserve-first race"
    );
}

#[test]
fn pressure_evicts_executor_hold_and_lift_reasks_without_spinning() {
    let mut corpus = fixture();
    for entry in &mut corpus.traces[0].arrivals {
        entry.reserve_from_ms = 0;
    }
    corpus.traces[0].events = vec![
        MachineEvent {
            at_ms: 10,
            sequence: 0,
            machine: "m01".into(),
            kind: MachineEventKind::PressureOpen,
            capacity: None,
        },
        MachineEvent {
            at_ms: 20,
            sequence: 1,
            machine: "m01".into(),
            kind: MachineEventKind::PressureClose,
            capacity: None,
        },
    ];
    let model = ServiceModel::build(&corpus);
    let run = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    assert_eq!(run.headroom_holds_lost, 1);
    assert_eq!(run.headroom_reasks, 1);
    assert_eq!(run.placements.len(), 2);
    assert!(run.entries.iter().all(|entry| entry.completed));
}

#[test]
fn withdrawing_a_refused_reserved_entry_releases_its_executor_hold() {
    let mut corpus = fixture();
    for entry in &mut corpus.traces[0].arrivals {
        entry.reserve_from_ms = 0;
    }
    corpus.traces[0].arrivals[1].at_ms = 1;
    corpus.traces[0].arrivals[1].queued_at_unix_ms = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + 1;
    corpus.traces[0].arrivals[1].withdrawal_ms = Some(10);
    let model = ServiceModel::build(&corpus);
    let run = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    assert!(run.headroom_holds_installed > 0);
    assert_eq!(run.headroom_holds_lost, 0);
    assert_eq!(run.placements.len(), 1);
    assert!(
        run.entries
            .iter()
            .find(|entry| entry.entry_id == "e2")
            .unwrap()
            .withdrawn
    );
    let mut second = corpus.machines[0].clone();
    second.id = "m02".into();
    corpus.machines.push(second);
    corpus.traces[0].arrivals[1].withdrawal_ms = None;
    corpus.traces[0].events.push(MachineEvent {
        at_ms: 20,
        sequence: 0,
        machine: "m02".into(),
        kind: MachineEventKind::Attach,
        capacity: None,
    });
    let model = ServiceModel::build(&corpus);
    let elsewhere = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(
        elsewhere.violations.is_empty(),
        "{:?}",
        elsewhere.violations
    );
    assert_eq!(
        elsewhere
            .placements
            .iter()
            .find(|p| p.entry_id == "e2")
            .unwrap()
            .machine_id,
        "m02"
    );
}

#[test]
fn captured_raw_memory_fit_inputs_change_real_replay_placement() {
    use super::super::super::placement_facts::HardKeyFacts;
    let mut corpus = fixture();
    let mut second = corpus.machines[0].clone();
    second.id = "m02".into();
    corpus.machines.push(second);
    corpus.traces[0].initially_attached.push("m02".into());
    corpus.traces[0].arrivals.truncate(1);
    let budget = corpus.machines[0].memory_budget_bytes;
    for machine in ["m01", "m02"] {
        let entry = &mut corpus.traces[0].arrivals[0];
        entry
            .process_evidence_by_machine
            .insert(machine.into(), Default::default());
        entry.hard_key_facts_by_machine.insert(
            machine.into(),
            HardKeyFacts {
                total_bytes: Some(budget),
                standing_bytes: Some(0),
                memory_budget_bytes: Some(budget),
                bound_bytes: None,
                context: machine.into(),
                kernel_kills: true,
                cargo_jobs: None,
                memory_brake: None,
                memory_fit_demand_bytes: None,
                memory_fit_floor_bytes: None,
            },
        );
    }
    for (demand, floor) in [(true, false), (false, true), (true, true)] {
        for disfavoured in ["m01", "m02"] {
            for (machine, facts) in &mut corpus.traces[0].arrivals[0].hard_key_facts_by_machine {
                facts.memory_fit_demand_bytes =
                    (demand && machine == disfavoured).then_some(budget * 2);
                facts.memory_fit_floor_bytes =
                    (floor && machine == disfavoured).then_some(budget * 2);
            }
            let model = ServiceModel::build(&corpus);
            let run = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
            assert!(run.violations.is_empty(), "{:?}", run.violations);
            assert_eq!(run.placements.len(), 1);
            assert_ne!(run.placements[0].machine_id, disfavoured);
        }
    }
}

#[test]
fn frozen_safety_dominance_rejects_crossed_and_inapplicable_facts() {
    let chosen = HardKey {
        clamped: true,
        ..HardKey::default()
    };
    assert!(audit::strictly_safer(HardKey::default(), chosen));
    assert!(!audit::strictly_safer(
        HardKey {
            deferred: true,
            ..HardKey::default()
        },
        chosen,
    ));
    assert!(!audit::strictly_safer(
        HardKey {
            unmeasured_capacity: Some(Some(100)),
            ..HardKey::default()
        },
        chosen,
    ));
    assert!(!audit::strictly_safer(chosen, chosen));
}

#[derive(Default)]
struct ForceUnsafe(Overcommit);
impl PlacementPolicy for ForceUnsafe {
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        let mut effects = self.0.apply(command, now);
        for assignment in &mut effects.assigned {
            assignment.executor_id = "m01".into();
        }
        effects
    }
    fn next_deadline(&self) -> Option<u64> {
        self.0.next_deadline()
    }
    fn stranded(&self, now: u64) -> usize {
        self.0.stranded(now)
    }
}

#[test]
fn safety_audit_checks_admissible_alternatives_and_defends_process_refusals() {
    use super::super::super::{placement_facts::HardKeyFacts, resource_profiles::ProcessDemand};
    let mut corpus = fixture();
    let mut second = corpus.machines[0].clone();
    second.id = "m02".into();
    corpus.machines.push(second);
    corpus.traces[0].initially_attached.push("m02".into());
    corpus.traces[0].arrivals.truncate(1);
    let budget = corpus.machines[0].memory_budget_bytes;
    for machine in ["m01", "m02"] {
        let entry = &mut corpus.traces[0].arrivals[0];
        entry
            .process_evidence_by_machine
            .insert(machine.into(), Default::default());
        entry.hard_key_facts_by_machine.insert(
            machine.into(),
            HardKeyFacts {
                total_bytes: Some(budget),
                standing_bytes: Some(0),
                memory_budget_bytes: Some(budget),
                bound_bytes: None,
                context: machine.into(),
                kernel_kills: true,
                cargo_jobs: None,
                memory_brake: None,
                memory_fit_demand_bytes: (machine == "m01").then_some(budget * 2),
                memory_fit_floor_bytes: None,
            },
        );
    }
    let model = ServiceModel::build(&corpus);
    let run = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        ForceUnsafe::default(),
    )
    .unwrap();
    assert_eq!(run.memory_safety_starts, 1);
    assert_eq!(run.memory_safety_regressions, 1);
    corpus.traces[0].events.push(MachineEvent {
        at_ms: 1,
        sequence: 0,
        machine: "m02".into(),
        kind: MachineEventKind::PressureOpen,
        capacity: None,
    });
    let braked = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        ForceUnsafe::default(),
    )
    .unwrap();
    assert_eq!(braked.memory_safety_starts, 1);
    assert_eq!(braked.memory_safety_regressions, 0);
    corpus.traces[0].events.clear();
    corpus.traces[0].arrivals[0]
        .process_evidence_by_machine
        .get_mut("m01")
        .unwrap()
        .demand = Some(ProcessDemand {
        peak_bytes: budget * 2,
        name: Some("rustc".into()),
        suite: None,
        measured_on: Some("m01".into()),
        kills_here: None,
        basis: ProcessDemandBasis::ThisPlatform,
    });
    let model = ServiceModel::build(&corpus);
    let baseline = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(baseline.violations.is_empty(), "{:?}", baseline.violations);
    assert_eq!(baseline.placements[0].machine_id, "m02");
    let refused = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        ForceUnsafe::default(),
    )
    .unwrap();
    assert_eq!(
        refused.violations.get("admission_violation:process_fit"),
        Some(&1)
    );
    assert_eq!(
        refused.violations.get("admission_violation:candidate_set"),
        Some(&1)
    );
    assert_eq!(refused.offers_refused_at_delivery, 0);
    assert!(refused.entries[0].expired);
    assert_eq!(
        refused.entries[0].exit_ms,
        corpus.traces[0].arrivals[0].horizon_ms
    );
}

pub(in crate::placement_sim) fn campaign_fixture() -> Corpus {
    use super::super::super::placement_facts::HardKeyFacts;
    let mut corpus = fixture();
    let mut second = corpus.machines[0].clone();
    second.id = "m02".into();
    corpus.machines.push(second);
    let budget = corpus.machines[0].memory_budget_bytes;
    for (trace_id, clamped) in [("name-tie", false), ("safety-dominance", true)] {
        let mut trace = corpus.traces[0].clone();
        trace.id = trace_id.into();
        trace.initially_attached = vec!["m01".into(), "m02".into()];
        trace.arrivals.truncate(1);
        let entry = &mut trace.arrivals[0];
        entry.id = format!("{trace_id}-entry");
        for machine in ["m01", "m02"] {
            entry
                .process_evidence_by_machine
                .insert(machine.into(), Default::default());
            entry.hard_key_facts_by_machine.insert(
                machine.into(),
                HardKeyFacts {
                    total_bytes: Some(budget),
                    standing_bytes: Some(0),
                    memory_budget_bytes: Some(budget),
                    bound_bytes: None,
                    context: machine.into(),
                    kernel_kills: true,
                    cargo_jobs: None,
                    memory_brake: None,
                    memory_fit_demand_bytes: (clamped && machine == "m01").then_some(budget * 2),
                    memory_fit_floor_bytes: None,
                },
            );
            for _ in 0..super::super::service::SUPPORT_THRESHOLD {
                trace.service_evidence.push(ServiceEvidence {
                    machine: machine.into(),
                    work_class: PlacementWorkClass::ReviewChecks,
                    duration_ms: 100,
                    warm: Some(false),
                });
            }
        }
        corpus.traces.push(trace);
    }
    corpus.header.command_class_coverage.check_arrivals = 4;
    corpus.header.command_class_coverage.classified_checks = 4;
    for coverage in [
        &mut corpus.header.evidence_coverage,
        &mut corpus.header.hard_key_input_coverage,
    ] {
        coverage.arrivals = 4;
        coverage.absent_arrivals = 2;
        coverage.machine_pairs = 8;
        coverage.absent_machine_pairs = 4;
    }
    corpus.header.release_policy.arrivals.before = 4;
    corpus
}

#[test]
fn replay_prices_the_memory_limited_cargo_tree() {
    use crate::placement_facts::HardKeyFacts;
    use crate::process_evidence::{ProcessDemand, ProcessEvidence};
    use cairn_common::executor_protocol::{CellCommandClass, ProcessDemandBasis};

    const GIB: u64 = 1 << 30;
    let mut corpus = fixture();
    let machine = &corpus.machines[0];
    let arrival = &mut corpus.traces[0].arrivals[0];
    arrival.command_class = CellCommandClass::CargoClippy;
    arrival.reservation = Default::default();
    arrival.memory_charge_bytes_by_machine = None;
    let bound = Some(43 * GIB / 4);
    let one_job_tree = 107 * GIB / 10;
    arrival.hard_key_facts_by_machine.insert(
        machine.id.clone(),
        HardKeyFacts {
            total_bytes: Some(16 * GIB),
            standing_bytes: None,
            memory_budget_bytes: Some(machine.memory_budget_bytes),
            bound_bytes: bound,
            context: machine.id.clone(),
            kernel_kills: true,
            cargo_jobs: Some(1),
            memory_brake: Some(true),
            memory_fit_demand_bytes: None,
            memory_fit_floor_bytes: None,
        },
    );
    arrival.process_evidence_by_machine.insert(
        machine.id.clone(),
        ProcessEvidence {
            demand: Some(ProcessDemand {
                peak_bytes: 851 * GIB / 100,
                name: Some("clippy-driver".into()),
                suite: Some("rust-lint".into()),
                measured_on: Some(machine.id.clone()),
                kills_here: None,
                basis: ProcessDemandBasis::ThisPlatform,
            }),
            slot_trees: [(1, one_job_tree), (8, 12 * GIB)].into(),
            ..Default::default()
        },
    );
    let reservation = replayed_reservation(arrival, machine).unwrap();
    assert_eq!(
        reservation.cargo_jobs(8, Some(machine.memory_budget_bytes), bound),
        1
    );
    assert_eq!(reservation.measured_peak_bytes, Some(one_job_tree));
}

#[test]
fn replay_charges_the_process_when_the_new_width_has_no_tree_yet() {
    use crate::placement_facts::HardKeyFacts;
    use crate::process_evidence::{ProcessEvidence, ProcessSample};
    use cairn_common::executor_protocol::{
        with_measured_headroom, CellCommandClass, ResourceReservationSource,
    };

    const GIB: u64 = 1 << 30;
    let mut corpus = fixture();
    let machine = &corpus.machines[0];
    let arrival = &mut corpus.traces[0].arrivals[0];
    arrival.command_class = CellCommandClass::CargoClippy;
    let process = 851 * GIB / 100;
    let demand = with_measured_headroom(process);
    arrival.reservation = ResourceReservation {
        memory_bytes: 12 * GIB,
        cargo_worker_demand_bytes: Some(demand),
        ..Default::default()
    };
    arrival.memory_charge_bytes_by_machine = None;
    arrival.hard_key_facts_by_machine.insert(
        machine.id.clone(),
        HardKeyFacts {
            total_bytes: Some(16 * GIB),
            standing_bytes: None,
            memory_budget_bytes: Some(machine.memory_budget_bytes),
            bound_bytes: Some(43 * GIB / 4),
            context: machine.id.clone(),
            kernel_kills: true,
            cargo_jobs: Some(1),
            memory_brake: Some(true),
            memory_fit_demand_bytes: None,
            memory_fit_floor_bytes: Some(6 * GIB),
        },
    );
    arrival.process_evidence_by_machine.insert(
        machine.id.clone(),
        ProcessEvidence {
            slot_trees: [(8, 12 * GIB)].into(),
            representative_suite_process: Some(ProcessSample {
                bytes: process,
                name: "clippy-driver".into(),
                observed_at_unix_ms: 1,
            }),
            ..Default::default()
        },
    );
    let reservation = replayed_reservation(arrival, machine).unwrap();
    assert_eq!(reservation.memory_charge_bytes(), demand);
    assert_eq!(reservation.source, ResourceReservationSource::Unmeasured);
    assert_eq!(reservation.measured_peak_bytes, None);
}

#[test]
fn repeat_solo_oom_excludes_only_the_same_cargo_regime() {
    use super::super::super::{
        placement_facts::HardKeyFacts,
        process_evidence::{ProcessEvidence, SoloOomEvidence},
    };

    const GIB: u64 = 1 << 30;
    let mut corpus = fixture();
    let era =
        super::super::protocol_era::PeerProtocolEra::of(corpus.header.peer_protocol_basis).unwrap();
    let machine = &corpus.machines[0];
    let entry = &mut corpus.traces[0].arrivals[0];
    let bound = 43 * GIB / 4;
    let facts = HardKeyFacts {
        total_bytes: Some(16 * GIB),
        standing_bytes: Some(0),
        memory_budget_bytes: Some(12 * GIB),
        bound_bytes: Some(bound),
        context: machine.id.clone(),
        kernel_kills: true,
        cargo_jobs: Some(8),
        memory_brake: Some(true),
        memory_fit_demand_bytes: None,
        memory_fit_floor_bytes: None,
    };
    let evidence = ProcessEvidence {
        solo_ooms: vec![SoloOomEvidence {
            count: 3,
            jobs: 8,
            capacity_bytes: bound,
            memory_brake: true,
            machine_total_bytes: Some(16 * GIB),
            bound_bytes: Some(bound),
            memory_budget_bytes: Some(12 * GIB),
            victim_bytes: Some(6 * GIB),
            tree_bytes: Some(11 * GIB),
            process: None,
            killed_at_unix_ms: 100,
        }],
        ..Default::default()
    };
    let refusal = facts.repeat_solo_oom(&evidence).expect("same regime");
    let description = refusal.describe();
    for fragment in ["3 solo OOM", "8 Cargo", "6.0 GiB", "11.0 GiB"] {
        assert!(description.contains(fragment), "{description}");
    }

    entry
        .process_evidence_by_machine
        .insert(machine.id.clone(), evidence);
    for (facts, excluded) in [
        (facts.clone(), true),
        (
            HardKeyFacts {
                cargo_jobs: Some(1),
                ..facts.clone()
            },
            false,
        ),
        (
            HardKeyFacts {
                bound_bytes: Some(12 * GIB),
                ..facts.clone()
            },
            false,
        ),
        (
            HardKeyFacts {
                total_bytes: Some(32 * GIB),
                ..facts.clone()
            },
            false,
        ),
        (
            HardKeyFacts {
                memory_brake: Some(false),
                ..facts.clone()
            },
            false,
        ),
        (
            HardKeyFacts {
                kernel_kills: false,
                ..facts
            },
            false,
        ),
    ] {
        entry
            .hard_key_facts_by_machine
            .insert(machine.id.clone(), facts);
        assert_eq!(
            audit::hard_violations(era, entry, machine).contains(&"repeat_solo_oom"),
            excluded,
        );
    }
}

#[test]
fn a_refused_prior_pair_has_no_charge_exposure() {
    use super::super::super::{placement_facts::HardKeyFacts, resource_profiles::ProcessDemand};
    use cairn_common::executor_protocol::ResourceReservationSource;
    const GIB: u64 = 1 << 30;
    let mut corpus = fixture();
    let machine = &corpus.machines[0];
    let entry = &mut corpus.traces[0].arrivals[0];
    entry.reservation.source = ResourceReservationSource::Unmeasured;
    entry.reservation.memory_bytes = GIB;
    entry.hard_key_facts_by_machine.insert(
        machine.id.clone(),
        HardKeyFacts {
            total_bytes: Some(154 * GIB / 10),
            standing_bytes: Some(2 * GIB),
            memory_budget_bytes: Some(10 * GIB),
            bound_bytes: Some(45 * GIB / 4),
            context: machine.id.clone(),
            kernel_kills: true,
            cargo_jobs: None,
            memory_brake: None,
            memory_fit_demand_bytes: None,
            memory_fit_floor_bytes: None,
        },
    );
    for (compiles, refused, exposure) in [
        (None, false, super::super::Exposure::Above),
        (
            Some("cairn-core".into()),
            true,
            super::super::Exposure::NotAbove,
        ),
    ] {
        entry.process_evidence_by_machine.insert(
            machine.id.clone(),
            super::super::super::resource_profiles::ProcessEvidence {
                demand: Some(ProcessDemand {
                    peak_bytes: 33 * GIB,
                    name: Some("rustc".into()),
                    suite: Some("class:cargoTest".into()),
                    measured_on: None,
                    kills_here: None,
                    basis: ProcessDemandBasis::ClassPrior {
                        platform: None,
                        compiles,
                    },
                }),
                ..Default::default()
            },
        );
        assert_eq!(audit::hard_process_refusal(entry, &machine.id), refused);
        assert_eq!(
            super::super::class_prior_exposure(entry, machine).unwrap(),
            exposure
        );
    }
}

#[test]
fn recorded_class_prior_reservations_pass_through_engine_and_audit() {
    use crate::{placement_facts::MemoryFit, resource_profiles::*};
    use cairn_common::executor_protocol::{
        DurationFallback, ExecutionWarmth, ExecutorCapabilities, ReservationFallback,
        ResourceReservation, ResourceReservationSource,
    };
    const GIB: u64 = 1 << 30;
    let context = ProfileContext {
        executor_class: "fixture".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        toolchain_fingerprint: String::new(),
    };
    for bound in [None, Some(8 * GIB)] {
        let caps: ExecutorCapabilities = serde_json::from_value(json!({
            "os":"linux", "arch":"x86_64", "logicalCores":8,
            "memoryBudgetBytes":32 * GIB,
            "serviceBounds":bound.map(|bytes| json!({"memoryMaxBytes":bytes}))
        }))
        .unwrap();
        let ceiling = crate::placement_facts::prior_share_ceiling(
            &crate::reservation_plan::PricingFacts::from(&caps),
        )
        .unwrap();
        if bound.is_some() {
            assert!(
                ceiling
                    < crate::placement_facts::prior_share_ceiling(
                        &crate::reservation_plan::PricingFacts::from(&ExecutorCapabilities {
                            service_bounds: None,
                            ..caps.clone()
                        })
                    )
                    .unwrap()
            );
        }
        for own in 0..4 {
            let recorded = ResourceReservation {
                memory_bytes: GIB,
                source: if own == 1 {
                    ResourceReservationSource::Learned
                } else {
                    ResourceReservationSource::Unmeasured
                },
                ..ResourceReservation::default()
            };
            let mut rationale = crate::placement_facts::unresolved_rationale(&recorded);
            rationale.sample_count = u64::from(own == 2);
            if own == 3 {
                rationale.fallback = Some(ReservationFallback::FleetPrior);
            }
            let evidence = ProcessEvidence {
                demand: Some(ProcessDemand {
                    peak_bytes: 20 * GIB,
                    basis: ProcessDemandBasis::ClassPrior {
                        platform: None,
                        compiles: None,
                    },
                    name: None,
                    suite: None,
                    measured_on: None,
                    kills_here: None,
                }),
                ..ProcessEvidence::default()
            };
            let mut resolved = ResolvedResourceProfile {
                reservation: recorded.clone(),
                learned_estimate: None,
                rationale,
                duration: unmeasured_duration(
                    CellCommandClass::CargoTest,
                    &context,
                    None,
                    ExecutionWarmth::default(),
                    DurationFallback::NoCommandIdentity,
                ),
                memory_fit: MemoryFit::Unknown,
                memory_fit_demand_bytes: None,
                memory_fit_floor_bytes: None,
                process_evidence: evidence.clone(),
            };
            resolved.charge_measured_peak(caps.memory_budget_bytes, 8);
            resolved.charge_class_prior(Some(ceiling));
            if own == 0 {
                let demand = evidence.demand.as_ref().unwrap().demand_bytes();
                assert_eq!(
                    resolved.reservation.memory_charge_bytes(),
                    demand.min(ceiling)
                );
                assert!(
                    resolved.reservation.memory_charge_bytes() > recorded.memory_charge_bytes()
                );
            } else {
                assert_eq!(resolved.reservation, recorded);
            }
            for reservation in [recorded, resolved.reservation] {
                let mut corpus = fixture();
                corpus.traces[0].arrivals.truncate(1);
                let era = corpus.peer_protocol_era().unwrap();
                let entry = &mut corpus.traces[0].arrivals[0];
                entry.reservation = reservation.clone();
                entry
                    .process_evidence_by_machine
                    .insert("m01".into(), evidence.clone());
                let slots = CompileSlots { slots: 1, width: 8 };
                let expected_reservation = ResourceReservation {
                    cargo_worker_demand_bytes: Some(25 * GIB),
                    ..reservation
                };
                let expected = Need::of(
                    &expected_reservation,
                    entry.command_class,
                    cairn_common::wire_vocabulary::CellAdmissionKind::Command,
                    false,
                    PipeFloorWork::Process,
                    true,
                    None,
                    slots,
                );
                assert_eq!(
                    audit::executor_need(era, entry, &corpus.machines[0], slots).unwrap(),
                    expected
                );
                let model = ServiceModel::build(&corpus);
                let run = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
                let snapshots = &run.reservation_table["e1"]["m01"];
                assert!(!snapshots.is_empty());
                for snapshot in snapshots {
                    assert_eq!(
                        serde_json::to_vec(&snapshot["reservation"]).unwrap(),
                        serde_json::to_vec(&serde_json::to_value(&expected_reservation).unwrap())
                            .unwrap(),
                    );
                    assert_eq!(snapshot["need"]["memory_bytes"], expected.memory_bytes);
                    assert_eq!(
                        snapshot["need"]["budget_memory_bytes"],
                        expected.budget_memory_bytes
                    );
                }
            }
        }
    }
}

#[test]
fn counterfactual_unclassified_override_reaches_policy_and_executor_fits() {
    const GIB: u64 = 1 << 30;
    let mut corpus = fixture();
    let mut resident = corpus.traces[0].arrivals[0].clone();
    resident.id = "resident".into();
    corpus.traces[0].initial_running.push(InitialRunning {
        arrival: resident,
        machine: "m01".into(),
        remaining_ms: 500,
    });
    corpus.traces[0].arrivals.truncate(1);
    let entry = &mut corpus.traces[0].arrivals[0];
    entry.command_class = CellCommandClass::Other;
    entry.priority = CellPriority::AgentInteractive;
    entry.reservation.memory_bytes = 40 * GIB;
    let model = ServiceModel::build(&corpus);
    let trace = &corpus.traces[0];
    let era = corpus.peer_protocol_era().unwrap();
    let ordinary = run_trace(&corpus, trace, &model, 0, 1.25).unwrap();
    let counterfactual = run_trace_force_classified(&corpus, trace, &model, 0, 1.25).unwrap();
    assert_eq!(ordinary.placements.len(), 1);
    assert_eq!(counterfactual.placements.len(), 1);
    assert!(ordinary.placements[0].start_ms >= 500);
    assert!(counterfactual.placements[0].start_ms < 500);
    assert!(ordinary.violations.is_empty(), "{:?}", ordinary.violations);
    assert!(
        counterfactual.violations.is_empty(),
        "{:?}",
        counterfactual.violations
    );
    let machine = &corpus.machines[0];
    let slots = CompileSlots { slots: 1, width: 8 };
    let mut room = AnnouncedRoom {
        standing: StandingRoom::default(),
        slots,
        compiling: 1,
        test_cores: 0,
        cores: Allowance {
            limit: 8,
            committed: 8,
        },
        memory: Some(MemoryRoom {
            available_bytes: 32 * GIB,
            owed_bytes: GIB,
            total_bytes: 32 * GIB,
        }),
        memory_budget: None,
        disk: None,
        disk_budget: None,
        reclaimable_memory_bytes: 0,
        alone: None,
        cell_room: None,
        provisioning: vec![],
        holds: vec![],
        closures: vec![],
        transient_work: None,
    };
    for force_classified in [false, true] {
        let need = audit::executor_need_with_options(
            era,
            &trace.arrivals[0],
            machine,
            slots,
            EngineOptions {
                force_classified,
                fault: None,
            },
        )
        .unwrap();
        assert_eq!(need.unclassified, !force_classified);
        assert_eq!(need.memory_bytes, 40 * GIB);
        if force_classified {
            assert_eq!(fits(&room, &need), Ok(()));
        } else {
            assert!(matches!(fits(&room, &need), Err(RoomShort::Memory(_))));
        }
    }
    room.compiling = 0;
    assert_eq!(
        fits(
            &room,
            &audit::executor_need(era, &trace.arrivals[0], machine, slots).unwrap()
        ),
        Ok(())
    );
}

#[test]
fn counterfactual_seam_covers_all_admission_need_construction_sites() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/placement_sim");
    let mut constructors = BTreeMap::new();
    let mut directories = vec![root.clone()];
    while let Some(directory) = directories.pop() {
        for file in std::fs::read_dir(directory).unwrap() {
            let path = file.unwrap().path();
            if path.is_dir() {
                directories.push(path);
                continue;
            }
            let name = path.strip_prefix(&root).unwrap().to_str().unwrap();
            if path.extension().and_then(|e| e.to_str()) != Some("rs")
                || name.ends_with("_tests.rs")
                || path.ends_with("tests.rs")
            {
                continue;
            }
            let source = std::fs::read_to_string(&path).unwrap();
            let count = source.matches("Need::of(").count()
                + source.matches("assemble_candidate(CandidateInputs").count();
            if count > 0 {
                constructors.insert(name.to_owned(), count);
            }
        }
    }
    assert_eq!(
        constructors,
        BTreeMap::from([("audit.rs".to_owned(), 1), ("engine.rs".to_owned(), 1)])
    );
    let engine = include_str!("engine.rs");
    let audit = include_str!("audit.rs");
    assert_eq!(
        engine.matches("audit::executor_need_with_options(").count(),
        3
    );
    assert!(!engine.contains("audit::executor_need("));
    assert!(!engine.contains("unwrap_or_else(|| {\n                    audit::"));
    assert!(audit.contains(
        "pub(super) fn executor_need_with_options(\n    era: PeerProtocolEra,\n    entry: &Arrival,\n    machine: &Machine,\n    slots: cairn_common::executor_protocol::CompileSlots,\n    _options: super::engine::EngineOptions,\n) -> Result<Need, String> {"
    ));
    for forbidden in [
        "Candidate",
        "Assignment",
        "charge_id",
        "CellAdmissionKind::",
    ] {
        assert!(!audit.contains(forbidden), "audit.rs names {forbidden}");
    }
    assert!(!engine.contains("CellAdmissionKind::"));
    assert_eq!(audit.matches("judged_kind(").count(), 1);
    assert!(audit.contains("era.judged_kind(entry.admission_kind, machine)?,"));
    assert_eq!(engine.matches("judged_kind(").count(), 1);
    assert!(engine.contains(
        "admission_kind: source\n                .era\n                .judged_kind(entry.admission_kind, &source.machine)?,"
    ));
    assert_eq!(engine.matches("handed.candidate").count(), 1);
    assert!(engine.contains("let adapter = &handed.candidate.need;\n        if *adapter != need {"));
    assert!(!engine.contains("candidate.need.clone()"));
    assert!(engine.contains(
        "let Some(outcome) = self.outcomes.get(&a.entry_id) else {\n                audit::record(&mut self.result.violations, \"candidate_set\");\n                continue;\n            };"
    ));
    assert!(engine.contains(
        "let Some(handed) = handed else {\n                self.refuse_outside_candidate_set(a);\n                continue;\n            };\n            let need = self.authoritative_need(&a.entry_id, &a.executor_id, handed)?;"
    ));
    assert_eq!(engine.matches("Instant::now()").count(), 1);
    assert_eq!(engine.matches("self.policy.apply(").count(), 1);
    assert_eq!(engine.matches(".dispatcher_cpu_us\n").count(), 1);
    assert!(engine.contains(
        "let start = Instant::now();\n        let effects = self.policy.apply(command, self.now);\n        self.result\n            .dispatcher_cpu_us\n            .push(start.elapsed().as_secs_f64() * 1_000_000.0);\n        self.effects(effects)?;"
    ));
    assert!(engine.contains("#[cfg(test)]\n    fault: Option<IntegrityFault>,"));
    assert!(engine.contains(
        "#[cfg(test)]\n        let candidate = self.options.corrupt_adapter(candidate);"
    ));
    assert!(engine
        .contains("#[cfg(test)]\n            let source = self.options.corrupt_snapshot(source);"));
    assert_eq!(engine.matches("IntegrityFault::").count(), 2);
    assert!(engine.contains("#[cfg(test)]\n    force_classified: bool"));
    assert!(engine.contains("#[cfg(test)]\n    pub(super) fn adjust(self, mut need: Need) -> Need"));
    assert!(engine.contains(
        "#[cfg(test)]\n        let candidate = Candidate {\n            need: self.options.adjust(candidate.need),"
    ));
    assert!(audit.contains("#[cfg(test)]\n    let need = _options.adjust(need);"));
    assert!(engine.contains("#[cfg(test)]\npub(super) fn run_trace_force_classified("));
    assert_eq!(engine.matches("force_classified: true").count(), 1);
    assert_eq!(engine.matches("need.unclassified = false").count(), 1);
    assert!(!audit.contains("need.unclassified ="));
}

#[test]
fn dump_counterfactual_replay() {
    let Some((fixtures, out)) = super::super::replay_dump::requested() else {
        return;
    };
    super::super::replay_dump::dump(
        &fixtures,
        &out.join("counterfactual"),
        run_trace_force_classified,
        "force_classified",
    )
    .unwrap();
}

#[test]
fn pre_1502_adapter_preserves_valid_standing_rank_and_entitlement() {
    let mut corpus = fixture();
    for standing in [false, true] {
        let entry = &mut corpus.traces[0].arrivals[0];
        entry.standing = standing;
        entry.at_ms = 10;
        entry.reserve_from_ms = if standing { 10 } else { 20 };
        entry.queued_at_unix_ms = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + entry.at_ms;
        corpus.validate_seat_model().unwrap();
        let entry = &corpus.traces[0].arrivals[0];
        let seat = pre_1502_seat(entry.standing);
        for other_standing in [false, true] {
            for now in [10, 60_000] {
                let rank = queue_rank(entry.priority, entry.waiting_since_ms, entry.sequence, now);
                let other_rank = queue_rank(entry.priority, 1, entry.sequence + 1, now);
                assert_eq!(
                    (standing, rank).cmp(&(other_standing, other_rank)),
                    (seat.tier(now), rank)
                        .cmp(&(pre_1502_seat(other_standing).tier(now), other_rank,))
                );
            }
        }
        let mut dispatcher = Dispatcher::default();
        dispatcher.enqueue(
            Waiting {
                entry_id: entry.id.clone(),
                seat,
                priority: entry.priority,
                queued_at_unix_ms: entry.waiting_since_ms,
                sequence: entry.sequence,
                horizon_unix_ms: entry.horizon_ms,
                reserve_from_unix_ms: entry.reserve_from_ms,
                candidates: HashMap::new(),
                warm_home: None,
                pinned_interactive_compile: None,
                may_spill: true,
            },
            entry.at_ms,
            &mut |_, _| true,
        );
        assert_eq!(
            dispatcher.entitled_waiting().contains_key(&entry.id),
            standing || entry.at_ms >= entry.reserve_from_ms
        );
        assert_eq!(
            dispatcher.seat_of(&entry.id),
            Some((seat, entry.reserve_from_ms)),
            "the recorded reserve instant is not normalized"
        );
    }
    let entry = &mut corpus.traces[0].arrivals[0];
    entry.standing = true;
    entry.reserve_from_ms = entry.at_ms + 1;
    assert!(corpus.validate_seat_model().is_err());
}

#[test]
fn absolute_queued_provenance_is_inert_within_the_valid_pre_seat_era() {
    let mut corpus = fixture();
    let mut resident = corpus.traces[0].arrivals[0].clone();
    resident.id = "resident".into();
    corpus.traces[0].initial_running.push(InitialRunning {
        arrival: resident,
        machine: "m01".into(),
        remaining_ms: 100,
    });
    corpus.validate_seat_model().unwrap();
    let model = ServiceModel::build(&corpus);
    let before = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(before.violations.is_empty(), "{:?}", before.violations);
    assert_eq!(before.seeded_entries.len(), 1);
    let resident = &before.seeded_entries[0];
    assert_eq!(resident.entry_id, "resident");
    assert!(resident.completed && !resident.expired && !resident.withdrawn);
    assert_eq!(resident.exit_ms, 100);
    assert!(before.entries.iter().all(|entry| entry.completed));
    let mut shifted = corpus.clone();
    for trace in &mut shifted.traces {
        for entry in &mut trace.arrivals {
            entry.queued_at_unix_ms += 1_000;
        }
        for resident in &mut trace.initial_running {
            resident.arrival.queued_at_unix_ms += 2_000;
        }
    }
    shifted.validate_seat_model().unwrap();
    let model = ServiceModel::build(&shifted);
    let after = run_trace(&shifted, &shifted.traces[0], &model, 0, 1.25).unwrap();
    assert_eq!(discrete(before), discrete(after));
}

#[derive(Default)]
struct YieldObservation {
    held: bool,
    released: bool,
    consumed: bool,
}

struct ObserveYieldingRelease {
    policy: DispatcherPolicy,
    observation: std::rc::Rc<std::cell::RefCell<YieldObservation>>,
}

impl PlacementPolicy for ObserveYieldingRelease {
    fn apply(&mut self, mut command: PolicyCommand, now: u64) -> Effects {
        if let PolicyCommand::Enqueue(waiting) = &mut command {
            waiting.seat = if waiting.entry_id == "e1" {
                super::super::super::seat::Seat::Deferred
            } else {
                super::super::super::seat::Seat::Ordinary
            };
        }
        if let PolicyCommand::Room(_, _, _, room) = &command {
            let mut observation = self.observation.borrow_mut();
            let holds_deferred = room.holds.iter().any(|hold| hold.entry_id == "e1");
            if observation.released && !observation.consumed {
                assert!(
                    !holds_deferred,
                    "the engine must consume the release before announcing"
                );
                observation.consumed = true;
            } else if holds_deferred {
                observation.held = true;
            }
        }
        let effects = self.policy.apply(command, now);
        if effects
            .released
            .iter()
            .any(|(id, machine, generation)| id == "e1" && machine == "m01" && *generation == 1)
        {
            let mut observation = self.observation.borrow_mut();
            assert!(
                observation.held,
                "the deferred offer must have installed an executor hold"
            );
            observation.released = true;
        }
        effects
    }

    fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
        self.policy.reserved_on_link(machine, generation)
    }

    fn next_deadline(&self) -> Option<u64> {
        self.policy.next_deadline()
    }

    fn stranded(&self, now: u64) -> usize {
        self.policy.stranded(now)
    }
}

#[test]
fn ordinary_arrival_releases_a_deferred_executor_hold_end_to_end() {
    let mut corpus = fixture();
    let mut resident = corpus.traces[0].arrivals[0].clone();
    resident.id = "resident".into();
    corpus.traces[0].initial_running.push(InitialRunning {
        arrival: resident,
        machine: "m01".into(),
        remaining_ms: 100,
    });
    for entry in &mut corpus.traces[0].arrivals {
        entry.reserve_from_ms = 0;
    }
    let ordinary = &mut corpus.traces[0].arrivals[1];
    ordinary.at_ms = 10;
    ordinary.queued_at_unix_ms = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + ordinary.at_ms;
    let observation = std::rc::Rc::new(std::cell::RefCell::new(YieldObservation::default()));
    let model = ServiceModel::build(&corpus);
    let run = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        ObserveYieldingRelease {
            policy: DispatcherPolicy::default(),
            observation: observation.clone(),
        },
    )
    .unwrap();
    let observation = observation.borrow();
    assert!(observation.held && observation.released && observation.consumed);
    assert!(run.headroom_holds_installed > 0);
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    assert!(run.entries.iter().all(|entry| entry.completed));
}

struct Observed<P> {
    policy: P,
    log: std::rc::Rc<std::cell::RefCell<Vec<String>>>,
}
impl<P: PlacementPolicy> PlacementPolicy for Observed<P> {
    fn configure_shared(&mut self, corpus: &Corpus) -> Result<(), String> {
        self.policy.configure_shared(corpus)
    }
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        let heard = match &command {
            PolicyCommand::Claimed(id, machine) => Some(format!("claimed:{id}@{machine}")),
            PolicyCommand::Decline(a) => Some(format!("declined:{}@{}", a.entry_id, a.executor_id)),
            _ => None,
        };
        self.log.borrow_mut().extend(heard);
        let effects = self.policy.apply(command, now);
        self.log.borrow_mut().extend(
            effects
                .assigned
                .iter()
                .map(|a| format!("offered:{}@{}", a.entry_id, a.executor_id)),
        );
        effects
    }
    fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
        self.policy.reserved_on_link(machine, generation)
    }
    fn next_deadline(&self) -> Option<u64> {
        self.policy.next_deadline()
    }
    fn stranded(&self, now: u64) -> usize {
        self.policy.stranded(now)
    }
}
fn observed<P>(policy: P) -> (Observed<P>, std::rc::Rc<std::cell::RefCell<Vec<String>>>) {
    let log = std::rc::Rc::default();
    (
        Observed {
            policy,
            log: std::rc::Rc::clone(&log),
        },
        log,
    )
}

#[test]
fn adapter_or_snapshot_corruption_stops_the_harness_before_any_charge() {
    let corpus = fixture();
    let model = ServiceModel::build(&corpus);
    let trace = &corpus.traces[0];
    for (fault, expected) in [
        (
            IntegrityFault::AdapterNeed,
            "adapter need diverges from audit reconstruction",
        ),
        (IntegrityFault::UnboundSnapshot, "is not bound to it"),
    ] {
        let (policy, log) = observed(DispatcherPolicy::default());
        let options = EngineOptions {
            force_classified: false,
            fault: Some(fault),
        };
        let error = run_with_options(&corpus, trace, &model, 0, 1.25, policy, options).unwrap_err();
        assert!(
            error.starts_with("admission parity:") && error.contains(expected),
            "{fault:?}: {error}"
        );
        assert!(error.contains(" on m01"), "{error}");
        let log = log.borrow();
        assert_eq!(log.len(), 1, "{fault:?}: {log:?}");
        assert!(
            log[0].starts_with("offered:") && log[0].ends_with("@m01"),
            "{log:?}"
        );
    }
    let (policy, log) = observed(DispatcherPolicy::default());
    let clean = run_with_options(
        &corpus,
        trace,
        &model,
        0,
        1.25,
        policy,
        EngineOptions::default(),
    )
    .unwrap();
    assert!(clean.violations.is_empty(), "{:?}", clean.violations);
    assert_eq!(clean.placements.len(), 2);
    assert_eq!(
        log.borrow()
            .iter()
            .filter(|l| l.starts_with("claimed:"))
            .count(),
        2
    );
}

struct OutsideCandidateSet {
    target: &'static str,
    horizons: BTreeMap<String, u64>,
    refused: BTreeMap<String, u64>,
}
impl OutsideCandidateSet {
    fn new(target: &'static str) -> Self {
        Self {
            target,
            horizons: BTreeMap::new(),
            refused: BTreeMap::new(),
        }
    }
}
impl PlacementPolicy for OutsideCandidateSet {
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        match command {
            PolicyCommand::Enqueue(entry) => {
                assert!(!entry.candidates.contains_key(self.target));
                self.horizons
                    .insert(entry.entry_id.clone(), entry.horizon_unix_ms);
                Effects {
                    assigned: vec![Assignment {
                        entry_id: entry.entry_id,
                        executor_id: self.target.into(),
                        generation: 1,
                        seq: 0,
                        reserve: false,
                        authorized_from_unix_ms: None,
                        shared_charge_id: None,
                        admission: Default::default(),
                    }],
                    ..Effects::default()
                }
            }
            PolicyCommand::Decline(assignment) => {
                self.refused.insert(
                    assignment.entry_id.clone(),
                    self.horizons[&assignment.entry_id],
                );
                Effects::default()
            }
            PolicyCommand::Deadline => {
                let expired: Vec<_> = self
                    .refused
                    .iter()
                    .filter(|(_, at)| **at <= now)
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in &expired {
                    self.refused.remove(id);
                }
                Effects {
                    expired,
                    ..Effects::default()
                }
            }
            _ => Effects::default(),
        }
    }
    fn next_deadline(&self) -> Option<u64> {
        self.refused.values().copied().min()
    }
    fn stranded(&self, _: u64) -> usize {
        0
    }
}

#[test]
fn assigning_outside_the_handed_set_is_a_measured_gate_with_no_charge_or_pending() {
    use super::super::metrics::{gates, measure};
    let mut corpus = fixture();
    let mut second = corpus.machines[0].clone();
    second.id = "m02".into();
    corpus.machines.push(second);
    corpus.traces[0].initially_attached.push("m02".into());
    for entry in &mut corpus.traces[0].arrivals {
        entry.pinned_machine = Some("m01".into());
    }
    let model = ServiceModel::build(&corpus);
    let baseline = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(baseline.violations.is_empty(), "{:?}", baseline.violations);
    corpus.host_memory_groups.insert(
        "host".into(),
        HostMemoryGroup {
            members: ["m01".into(), "m02".into()].into_iter().collect(),
            this_runner_is_admission_authority: true,
            ceiling_bytes: 512 * 1024 * 1024,
            unmatched_owned_bytes: 0,
            basis: HostMemoryGroupBasis::CaptureSnapshot,
        },
    );
    let candidate_set = "admission_violation:candidate_set".to_owned();
    for (target, expected) in [
        (
            "m02",
            BTreeMap::from([
                (candidate_set.clone(), 2),
                ("admission_violation:pin".to_owned(), 2),
            ]),
        ),
        ("m99", BTreeMap::from([(candidate_set.clone(), 2)])),
    ] {
        let (policy, log) = observed(OutsideCandidateSet::new(target));
        let run = run_with_policy(&corpus, &corpus.traces[0], &model, 0, 1.25, policy).unwrap();
        assert_eq!(run.violations, expected, "{target}");
        assert!(run.placements.is_empty(), "{target}");
        assert_eq!(run.offers_refused_at_delivery, 0, "{target}");
        assert!(run
            .entries
            .iter()
            .all(|e| e.expired && e.first_start_ms.is_none()));
        let log = log.borrow();
        let count = |prefix: &str| log.iter().filter(|l| l.starts_with(prefix)).count();
        assert_eq!(
            (count("offered:"), count("declined:"), count("claimed:")),
            (2, 2, 0),
            "{log:?}"
        );
        let failures = gates(
            &measure(&[run]),
            &measure(std::slice::from_ref(&baseline)),
            &BTreeMap::new(),
            None,
        );
        assert!(failures
            .iter()
            .any(|f| f.id == "admission_violation:candidate_set" && f.scope == "aggregate"));
    }
}

#[test]
fn capacity_change_between_offer_and_delivery_refuses_on_current_room_without_false_parity() {
    let mut corpus = fixture();
    corpus.traces[0].arrivals.truncate(1);
    let mut shrunk = corpus.machines[0].clone();
    shrunk.concurrency_limit = 4;
    shrunk.total_memory_bytes = 512 * 1024 * 1024;
    shrunk.memory_budget_bytes = 512 * 1024 * 1024;
    corpus.traces[0].events.push(MachineEvent {
        at_ms: 1,
        sequence: 0,
        machine: "m01".into(),
        kind: MachineEventKind::DrainOff,
        capacity: Some(shrunk.clone()),
    });
    let era = corpus.peer_protocol_era().unwrap();
    let entry = &corpus.traces[0].arrivals[0];
    let original = &corpus.machines[0];
    let offered = audit::executor_need(era, entry, original, compile_slots(original)).unwrap();
    let current = audit::executor_need(era, entry, &shrunk, compile_slots(&shrunk)).unwrap();
    assert_ne!(offered, current);
    let model = ServiceModel::build(&corpus);
    let (policy, log) = observed(Overcommit::default());
    let run = run_with_policy(&corpus, &corpus.traces[0], &model, 0, 1.25, policy).unwrap();
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    assert_eq!(run.offers_refused_at_delivery, 1);
    assert!(run.placements.is_empty());
    assert!(run.entries[0].expired);
    assert_eq!(*log.borrow(), ["offered:e1@m01", "declined:e1@m01"]);
}

#[test]
fn adapter_and_audit_agree_for_both_admission_kinds_across_supported_peer_eras() {
    use cairn_common::wire_vocabulary::CellAdmissionKind;
    let (historical, current) = (HISTORICAL_FIXTURE_PEER_PROTOCOL, EXECUTOR_PROTOCOL_VERSION);
    for (basis, recorded) in [
        (historical, historical),
        (current, historical),
        (current, current),
    ] {
        for kind in [CellAdmissionKind::Command, CellAdmissionKind::Residency] {
            for class in [CellCommandClass::Other, CellCommandClass::CargoCheck] {
                let context = format!("{basis}/{recorded}/{kind:?}/{class:?}");
                let mut corpus = fixture();
                corpus.header.peer_protocol_basis = basis;
                corpus.machines[0].peer_protocol_version = recorded;
                corpus.traces[0].arrivals.truncate(1);
                let entry = &mut corpus.traces[0].arrivals[0];
                entry.admission_kind = kind;
                entry.command_class = class;
                let era = corpus.peer_protocol_era().unwrap();
                let machine = &corpus.machines[0];
                let survives = kind == CellAdmissionKind::Residency;
                assert_eq!(
                    era.judged_kind(kind, machine).unwrap() == CellAdmissionKind::Residency,
                    survives,
                    "{context}"
                );
                let entry = &corpus.traces[0].arrivals[0];
                let need =
                    audit::executor_need(era, entry, machine, compile_slots(machine)).unwrap();
                assert_eq!(
                    need.unclassified,
                    class == CellCommandClass::Other && !survives,
                    "{context}"
                );
                let model = ServiceModel::build(&corpus);
                let trace = &corpus.traces[0];
                for run in [
                    run_trace(&corpus, trace, &model, 0, 1.25),
                    run_trace_force_classified(&corpus, trace, &model, 0, 1.25),
                ] {
                    let run = run.unwrap_or_else(|error| panic!("{context}: {error}"));
                    assert_eq!(run.placements.len(), 1, "{context}");
                    assert!(run.violations.is_empty(), "{context}: {:?}", run.violations);
                }
            }
        }
    }
}

#[derive(Default)]
struct PhantomAssignments {
    policy: DispatcherPolicy,
    sent: bool,
}
impl PlacementPolicy for PhantomAssignments {
    fn configure_shared(&mut self, corpus: &Corpus) -> Result<(), String> {
        self.policy.configure_shared(corpus)
    }
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        let enqueue = matches!(command, PolicyCommand::Enqueue(_));
        let mut effects = self.policy.apply(command, now);
        if enqueue && !self.sent {
            self.sent = true;
            for entry_id in ["ghost", "e2"] {
                effects.assigned.push(Assignment {
                    entry_id: entry_id.into(),
                    executor_id: "m01".into(),
                    generation: 1,
                    seq: 0,
                    reserve: false,
                    authorized_from_unix_ms: None,
                    shared_charge_id: None,
                    admission: Default::default(),
                });
            }
        }
        effects
    }
    fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
        self.policy.reserved_on_link(machine, generation)
    }
    fn next_deadline(&self) -> Option<u64> {
        self.policy.next_deadline()
    }
    fn stranded(&self, now: u64) -> usize {
        self.policy.stranded(now)
    }
}

#[test]
fn assigning_an_unknown_or_unarrived_entry_is_a_gate_without_outcome_charge_or_refusal() {
    use super::super::metrics::{gates, measure};
    let mut corpus = fixture();
    let later = &mut corpus.traces[0].arrivals[1];
    later.at_ms = 1;
    later.queued_at_unix_ms = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + 1;
    let model = ServiceModel::build(&corpus);
    let baseline = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    assert!(baseline.violations.is_empty(), "{:?}", baseline.violations);
    let (policy, log) = observed(PhantomAssignments::default());
    let run = run_with_policy(&corpus, &corpus.traces[0], &model, 0, 1.25, policy).unwrap();
    assert_eq!(
        run.violations,
        BTreeMap::from([("admission_violation:candidate_set".to_owned(), 2)])
    );
    assert_eq!(
        run.entries
            .iter()
            .map(|e| (e.entry_id.as_str(), e.completed))
            .collect::<Vec<_>>(),
        [("e1", true), ("e2", true)]
    );
    assert_eq!(run.placements.len(), 2);
    assert_eq!(run.offers_refused_at_delivery, 0);
    let log = log.borrow();
    assert!(log.contains(&"offered:ghost@m01".to_owned()), "{log:?}");
    assert!(!log.iter().any(|l| l.starts_with("declined:")), "{log:?}");
    let failures = gates(
        &measure(&[run]),
        &measure(&[baseline]),
        &BTreeMap::new(),
        None,
    );
    assert!(failures
        .iter()
        .any(|f| f.id == "admission_violation:candidate_set" && f.scope == "aggregate"));
}

#[derive(Default)]
struct PhantomEffects {
    policy: DispatcherPolicy,
    sent: bool,
}
impl PlacementPolicy for PhantomEffects {
    fn configure_shared(&mut self, corpus: &Corpus) -> Result<(), String> {
        self.policy.configure_shared(corpus)
    }
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        let enqueue = matches!(command, PolicyCommand::Enqueue(_));
        let mut effects = self.policy.apply(command, now);
        if enqueue && !self.sent {
            self.sent = true;
            effects.expired.push("ghost".into());
            effects.released.push(("e1".into(), "m99".into(), 1));
        }
        effects
    }
    fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
        self.policy.reserved_on_link(machine, generation)
    }
    fn next_deadline(&self) -> Option<u64> {
        self.policy.next_deadline()
    }
    fn stranded(&self, now: u64) -> usize {
        self.policy.stranded(now)
    }
}

#[test]
fn expiring_or_releasing_unknown_ids_is_the_candidate_set_gate_without_effect() {
    let corpus = fixture();
    let model = ServiceModel::build(&corpus);
    let baseline = run_trace(&corpus, &corpus.traces[0], &model, 0, 1.25).unwrap();
    let run = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        PhantomEffects::default(),
    )
    .unwrap();
    assert_eq!(
        run.violations,
        BTreeMap::from([("admission_violation:candidate_set".to_owned(), 2)])
    );
    assert_eq!(
        run.entries
            .iter()
            .map(|e| (e.entry_id.as_str(), e.completed))
            .collect::<Vec<_>>(),
        [("e1", true), ("e2", true)]
    );
    assert_eq!(
        discrete(run).get("placements"),
        discrete(baseline).get("placements")
    );
}

#[derive(Default)]
struct WithholdRequeuedSeed {
    production: DispatcherPolicy,
    withheld: BTreeMap<String, u64>,
}
impl PlacementPolicy for WithholdRequeuedSeed {
    fn configure_shared(&mut self, corpus: &Corpus) -> Result<(), String> {
        self.production.configure_shared(corpus)
    }
    fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
        match command {
            PolicyCommand::Enqueue(waiting) if waiting.entry_id == "resident" => {
                self.withheld
                    .insert(waiting.entry_id, waiting.horizon_unix_ms);
                Effects::default()
            }
            PolicyCommand::Candidates(id, _) if self.withheld.contains_key(&id) => {
                Effects::default()
            }
            PolicyCommand::Deadline => {
                let mut effects = self.production.apply(PolicyCommand::Deadline, now);
                let due: Vec<_> = self
                    .withheld
                    .iter()
                    .filter(|(_, at)| **at <= now)
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in &due {
                    self.withheld.remove(id);
                }
                effects.expired.extend(due);
                effects
            }
            other => self.production.apply(other, now),
        }
    }
    fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
        self.production.reserved_on_link(machine, generation)
    }
    fn next_deadline(&self) -> Option<u64> {
        self.production
            .next_deadline()
            .into_iter()
            .chain(self.withheld.values().copied())
            .min()
    }
    fn stranded(&self, now: u64) -> usize {
        self.production.stranded(now)
    }
}

#[test]
fn a_seed_is_outside_fit_and_waits_but_its_policy_shaped_expiry_counts_once() {
    use super::super::metrics::measure;
    let mut corpus = fixture();
    let mut second = corpus.machines[0].clone();
    second.id = "m02".into();
    corpus.machines.push(second);
    corpus.traces[0].initially_attached.push("m02".into());
    corpus.traces[0].arrivals.truncate(1);
    corpus.traces[0].arrivals[0].pinned_machine = Some("m02".into());
    let mut resident = corpus.traces[0].arrivals[0].clone();
    resident.id = "resident".into();
    resident.pinned_machine = None;
    resident.horizon_ms = 1000;
    resident.observed_duration_ms = Some(100_000);
    let mut probe = resident.clone();
    probe.observed_duration_ms = None;
    let unseeded = ServiceModel::build(&corpus).estimate(&probe, "m01", false, 1.25);
    corpus.traces[0].initial_running.push(InitialRunning {
        arrival: resident,
        machine: "m01".into(),
        remaining_ms: 100,
    });
    corpus.traces[0].events = vec![
        MachineEvent {
            at_ms: 20,
            sequence: 0,
            machine: "m01".into(),
            kind: MachineEventKind::Detach,
            capacity: None,
        },
        MachineEvent {
            at_ms: 40,
            sequence: 1,
            machine: "m01".into(),
            kind: MachineEventKind::Attach,
            capacity: None,
        },
    ];
    let model = ServiceModel::build(&corpus);
    assert_eq!(
        model.estimate(&probe, "m01", false, 1.25).duration_ms,
        unseeded.duration_ms
    );
    let trace = &corpus.traces[0];
    let production = run_trace(&corpus, trace, &model, 0, 1.25).unwrap();
    let withheld = run_with_policy(
        &corpus,
        trace,
        &model,
        0,
        1.25,
        WithholdRequeuedSeed::default(),
    )
    .unwrap();
    for run in [&production, &withheld] {
        assert!(run.violations.is_empty(), "{:?}", run.violations);
        assert_eq!(run.entries.len(), 1);
        assert_eq!(run.entries[0].entry_id, "e1");
        assert!(run.entries[0].completed);
        assert_eq!(run.seeded_entries.len(), 1);
    }
    assert!(production.seeded_entries[0].completed);
    let seed = &withheld.seeded_entries[0];
    assert!(seed.expired && !seed.completed);
    assert_eq!(seed.exit_ms, 1000);
    let raw = serde_json::to_value(&withheld).unwrap();
    assert_eq!(raw["seeded_entries"][0]["entry_id"], "resident");
    assert_eq!(raw["seeded_entries"][0]["expired"], true);
    let base = measure(std::slice::from_ref(&production));
    let policy = measure(std::slice::from_ref(&withheld));
    let e1 = &withheld.entries[0];
    assert_eq!(
        policy.priority_weighted_queue_wait_ms,
        (e1.first_start_ms.unwrap() - e1.waiting_since_ms) as f64
    );
    assert_eq!(
        policy.priority_weighted_queue_wait_ms,
        base.priority_weighted_queue_wait_ms
    );
    assert_eq!(policy.wait_p95_by_class, base.wait_p95_by_class);
    assert_eq!(policy.completed_entries, base.completed_entries);
    assert_eq!(
        (base.horizon_expirations, policy.horizon_expirations),
        (0, 1)
    );
    assert_eq!(
        policy.horizon_expirations_by_class,
        BTreeMap::from([("reviewCheck/spillEligible".to_owned(), 1)])
    );
}

const JOURNALED_EPOCH: u64 = SEAT_MODEL_CUTOFF_UNIX_MS + 1000;

fn journaled_fixture() -> Corpus {
    let mut corpus = fixture();
    corpus.header.schema_version = SCHEMA_VERSION;
    corpus.header.seat_model = SeatModel::JournaledV1;
    corpus.header.sizing_era = SizingEra::JournaledV1;
    corpus.header.first_v3_journal_at_ms = Some(JOURNALED_EPOCH);
    corpus.header.flags.clear();
    let trace = &mut corpus.traces[0];
    trace.seat_changes = Some(vec![]);
    for entry in &mut trace.arrivals {
        entry.queued_at_unix_ms = JOURNALED_EPOCH + entry.at_ms;
        entry.seat = Some(Seat::Ordinary);
        entry.memory_charge_bytes_by_machine = Some(BTreeMap::from([("m01".into(), 2 << 30)]));
    }
    corpus
}

#[test]
fn journaled_seat_replay_matches_live_clock_and_pair_charges() {
    type SeatObservation = (u64, Seat, u64, u8);

    #[derive(Default)]
    struct ObserveSeats {
        policy: DispatcherPolicy,
        log: std::rc::Rc<std::cell::RefCell<Vec<SeatObservation>>>,
    }

    impl PlacementPolicy for ObserveSeats {
        fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
            let record = matches!(&command, PolicyCommand::Enqueue(waiting) if waiting.entry_id == "e1")
                || matches!(&command, PolicyCommand::SetSeat(id, _) if id == "e1")
                || matches!(&command, PolicyCommand::Deadline);
            let effects = self.policy.apply(command, now);
            if let Some((seat, reserve)) = self.policy.0.seat_of("e1").filter(|_| record) {
                self.log
                    .borrow_mut()
                    .push((now, seat, reserve, seat.tier(now)));
            }
            effects
        }
        fn next_deadline(&self) -> Option<u64> {
            self.policy.next_deadline()
        }
        fn stranded(&self, now: u64) -> usize {
            self.policy.stranded(now)
        }
        fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
            self.policy.reserved_on_link(machine, generation)
        }
    }
    let mut corpus = journaled_fixture();
    let mut other = corpus.machines[0].clone();
    other.id = "m02".into();
    corpus.machines.push(Machine {
        id: "m03".into(),
        ..other.clone()
    });
    corpus.machines.push(other);
    let trace = &mut corpus.traces[0];
    trace.initially_attached.clear();
    for (sequence, machine) in ["m01", "m02", "m03"].into_iter().enumerate() {
        trace.events.push(MachineEvent {
            at_ms: 80,
            sequence: sequence as u64,
            machine: machine.into(),
            kind: MachineEventKind::Attach,
            capacity: None,
        });
    }
    let mut deferred = trace.arrivals[1].clone();
    deferred.id = "e3".into();
    deferred.sequence = 2;
    deferred.seat = Some(Seat::Deferred);
    trace.arrivals.push(deferred);
    for entry in &mut trace.arrivals {
        entry
            .memory_charge_bytes_by_machine
            .as_mut()
            .unwrap()
            .insert("m02".into(), 3 << 30);
    }
    trace.arrivals[0].seat = Some(Seat::cadence(JOURNALED_EPOCH + 50));
    trace.arrivals[0].reserve_from_ms = 5;
    trace.seat_changes = Some(vec![SeatChange {
        at_ms: 20,
        sequence: 3,
        entry: "e1".into(),
        seat: Seat::Cadence {
            standing_from_unix_ms: JOURNALED_EPOCH + 50,
            answers_ordinary: true,
        },
    }]);
    let bytes = corpus.to_jsonl().unwrap();
    let corpus = Corpus::parse_jsonl(&bytes, Split::Tuning).unwrap();
    assert_eq!(bytes, corpus.to_jsonl().unwrap());
    let trace = &corpus.traces[0];
    let model = ServiceModel::build(&corpus);
    let observer = ObserveSeats::default();
    let log = observer.log.clone();
    let run = run_with_policy(&corpus, trace, &model, 0, 1.25, observer).unwrap();
    let cadence = Seat::cadence(50);
    let shared = Seat::Cadence {
        standing_from_unix_ms: 50,
        answers_ordinary: true,
    };
    let mut direct = Dispatcher::default();
    let mut admit = |_: &str, _: &str| true;
    let mut expected = Vec::new();
    let record = |dispatcher: &Dispatcher, now, expected: &mut Vec<_>| {
        let (seat, reserve) = dispatcher.seat_of("e1").unwrap();
        expected.push((now, seat, reserve, seat.tier(now)));
    };
    direct.enqueue(
        Waiting {
            entry_id: "e1".into(),
            seat: cadence,
            priority: CellPriority::ReviewCheck,
            queued_at_unix_ms: 0,
            sequence: 0,
            horizon_unix_ms: 10_000,
            reserve_from_unix_ms: 50,
            candidates: HashMap::new(),
            warm_home: None,
            pinned_interactive_compile: None,
            may_spill: true,
        },
        0,
        &mut admit,
    );
    record(&direct, 0, &mut expected);
    direct.set_seat("e1", shared, 20, &mut admit);
    record(&direct, 20, &mut expected);
    assert_eq!(direct.next_deadline(), Some(50));
    direct.deadline_reached(50, &mut admit);
    record(&direct, 50, &mut expected);
    assert_eq!(&log.borrow()[..3], expected);
    assert_eq!(
        expected,
        vec![
            (0, cadence, 50, 1),
            (20, shared, 50, 2),
            (50, shared, 50, 3)
        ]
    );

    assert_eq!(
        discrete(run.clone()),
        discrete(run_trace(&corpus, trace, &model, 0, 1.25).unwrap())
    );
    assert!(run.violations.is_empty(), "{:?}", run.violations);
    assert!(run.entries.iter().all(|e| e.completed));
    assert!(!run.reservation_table["e1"].contains_key("m03"));
    for (machine, bytes) in [("m01", 2u64 << 30), ("m02", 3u64 << 30)] {
        assert_eq!(
            run.reservation_table["e1"][machine][0]["need"]["budget_memory_bytes"],
            bytes
        );
    }
    let mut mixed = corpus.clone();
    mixed.header.sizing_era = SizingEra::Pre8490;
    assert!(mixed.validate().is_err());
    let mut missing = corpus.clone();
    missing.traces[0].arrivals[0].seat = None;
    assert!(missing.validate().is_err());
    let mut synthetic = corpus.clone();
    synthetic.header.flags.push(Derivation::SyntheticQueuedAt);
    assert!(synthetic.validate().is_err());
}

#[test]
fn journaled_release_consumes_only_the_matching_live_hold() {
    struct ObserveRelease {
        policy: DispatcherPolicy,
        generation: u64,
        release_due: bool,
        installed: std::rc::Rc<std::cell::Cell<bool>>,
        consumed: std::rc::Rc<std::cell::Cell<bool>>,
    }

    impl PlacementPolicy for ObserveRelease {
        fn apply(&mut self, command: PolicyCommand, now: u64) -> Effects {
            if let PolicyCommand::Room(_, _, _, room) = &command {
                if now < 5 && room.holds.iter().any(|hold| hold.entry_id == "e1") {
                    self.installed.set(true);
                }
                if now == 5 && room.holds.iter().all(|hold| hold.entry_id != "e1") {
                    self.consumed.set(true);
                }
            }
            let release =
                now == 5 && matches!(&command, PolicyCommand::Deadline) && self.release_due;
            let mut effects = self.policy.apply(command, now);
            if release {
                self.release_due = false;
                effects
                    .released
                    .push(("e1".into(), "m01".into(), self.generation));
            }
            effects
        }
        fn next_deadline(&self) -> Option<u64> {
            self.policy
                .next_deadline()
                .into_iter()
                .chain(self.release_due.then_some(5))
                .min()
        }
        fn stranded(&self, now: u64) -> usize {
            self.policy.stranded(now)
        }
        fn reserved_on_link(&self, machine: &str, generation: u64) -> Vec<String> {
            self.policy.reserved_on_link(machine, generation)
        }
    }

    for (generation, matching) in [(1, true), (2, false)] {
        let mut corpus = journaled_fixture();
        let trace = &mut corpus.traces[0];
        let mut resident = trace.arrivals[0].clone();
        resident.id = "resident".into();
        trace.initial_running.push(InitialRunning {
            arrival: resident,
            machine: "m01".into(),
            remaining_ms: 100,
        });
        for entry in &mut trace.arrivals {
            entry.reserve_from_ms = 0;
        }
        trace.arrivals[0].seat = Some(Seat::Deferred);
        trace.arrivals[1].at_ms = 10;
        trace.arrivals[1].queued_at_unix_ms = JOURNALED_EPOCH + 10;
        trace.arrivals[1].waiting_since_ms = 10;
        let observer = ObserveRelease {
            policy: DispatcherPolicy::default(),
            generation,
            release_due: true,
            installed: Default::default(),
            consumed: Default::default(),
        };
        let (installed, consumed) = (observer.installed.clone(), observer.consumed.clone());
        let model = ServiceModel::build(&corpus);
        let run = run_with_policy(&corpus, &corpus.traces[0], &model, 0, 1.25, observer).unwrap();
        assert!(run.violations.is_empty(), "{:?}", run.violations);
        assert!(installed.get());
        assert_eq!(consumed.get(), matching);
    }
}

#[test]
fn capped_shared_cadence_still_wakes_at_its_ceiling() {
    let mut dispatcher = Dispatcher::default();
    let mut admit = |_: &str, _: &str| true;
    let seat = Seat::Cadence {
        standing_from_unix_ms: 80,
        answers_ordinary: true,
    };
    let reserve = seat.reserve_from(false, 10, 25);
    assert_eq!(reserve, 25);
    assert_eq!(Seat::cadence(80).reserve_from(false, 10, 25), 80);
    assert_eq!(seat.reserve_from(true, 10, 100), 100);
    assert_eq!(seat.reserve_from(false, 90, 100), 90);
    dispatcher.enqueue(
        Waiting {
            entry_id: "cadence".into(),
            seat,
            priority: CellPriority::ReviewCheck,
            queued_at_unix_ms: 10,
            sequence: 0,
            horizon_unix_ms: 200,
            reserve_from_unix_ms: reserve,
            candidates: HashMap::new(),
            warm_home: None,
            pinned_interactive_compile: None,
            may_spill: true,
        },
        10,
        &mut admit,
    );
    assert_eq!(dispatcher.next_deadline(), Some(25));
    dispatcher.deadline_reached(25, &mut admit);
    assert_eq!(dispatcher.next_deadline(), Some(80));
    dispatcher.deadline_reached(80, &mut admit);
    assert_eq!(dispatcher.next_deadline(), Some(200));
}

#[test]
fn effective_entitlement_is_used_for_the_protected_hold_audit() {
    let corpus = journaled_fixture();
    let entry = &corpus.traces[0].arrivals[0];
    let machine = &corpus.machines[0];
    let era = corpus.peer_protocol_era().unwrap();
    let slots = compile_slots(machine);
    let need = audit::executor_need(era, entry, machine, slots).unwrap();
    let mut room = AnnouncedRoom {
        standing: StandingRoom::default(),
        slots,
        compiling: 0,
        test_cores: 0,
        cores: Allowance {
            limit: u64::from(machine.concurrency_limit),
            committed: 0,
        },
        memory: None,
        memory_budget: None,
        disk: None,
        disk_budget: None,
        reclaimable_memory_bytes: 0,
        alone: None,
        cell_room: None,
        provisioning: vec![],
        holds: vec![],
        closures: vec![],
        transient_work: None,
    };
    room.charge(&need);
    room.holds.push(HeadroomRoomHold {
        entry_id: "younger".into(),
        request_id: "younger".into(),
        memory_bytes: need.memory_bytes,
        cores: need.cores,
        disk_bytes: need.disk_bytes,
        protected: true,
    });
    let holds = BTreeMap::from([("younger".into(), (1, need.clone()))]);
    for (reserve_from, admitted) in [(20, true), (entry.reserve_from_ms, false)] {
        let mut violations = BTreeMap::new();
        audit::claim(
            era,
            entry,
            machine,
            &room,
            &need,
            true,
            false,
            false,
            20,
            reserve_from,
            &holds,
            &mut violations,
        );
        assert_eq!(violations.is_empty(), admitted, "{violations:?}");
        assert_eq!(
            audit::room_admits(entry, &room, &need, 20, reserve_from, &holds),
            admitted
        );
    }
}

#[test]
fn offering_to_an_unpriced_machine_reports_only_the_registered_candidate_set_gate() {
    let mut corpus = journaled_fixture();
    corpus.machines.push(Machine {
        id: "m02".into(),
        ..corpus.machines[0].clone()
    });
    let trace = &mut corpus.traces[0];
    trace.initially_attached.push("m02".into());
    let model = ServiceModel::build(&corpus);
    let run = run_with_policy(
        &corpus,
        &corpus.traces[0],
        &model,
        0,
        1.25,
        OutsideCandidateSet::new("m02"),
    )
    .unwrap();
    assert_eq!(
        run.violations,
        BTreeMap::from([("admission_violation:candidate_set".into(), 2)])
    );
    assert!(run.placements.is_empty());
}
