use super::super::corpus::*;
use super::super::sanitize::Sanitizer;
use super::arrivals::{is_check, Arrivals};
use super::attribution::{index_claims, time_range, ObservationIndex};
use super::capture::CaptureFacts;
use super::machines::{covered_runner_rows, retained_spans, Fleet};
use super::profiles::{add_profile_evidence, warmth_classes, ProfileIndex};
use super::regions::{rebase, seeded_machine};
use super::rows::{Res, OBS, RUNNER};
use cairn_common::executor_protocol::EXECUTOR_PROTOCOL_VERSION;
use cairn_db::turso::Value;
use std::collections::BTreeMap;

pub(super) struct SplitBuilder<'a> {
    pub(super) facts: &'a CaptureFacts,
    pub(super) observations: &'a ObservationIndex<'a>,
    pub(super) arrivals: &'a Arrivals,
    pub(super) fleet: &'a Fleet,
    pub(super) profiles: &'a [Vec<Value>],
    pub(super) profile_index: &'a ProfileIndex<'a>,
    pub(super) corpus_id: &'a str,
    pub(super) boundary: u64,
    pub(super) window_start: u64,
}

impl SplitBuilder<'_> {
    pub(super) fn build(
        &self,
        split: Split,
        windows: &[(u64, u64)],
        s: &mut Sanitizer,
    ) -> Res<Corpus> {
        let &Self {
            facts,
            observations,
            arrivals,
            fleet,
            profiles,
            profile_index,
            corpus_id,
            boundary,
            window_start,
        } = self;
        let &CaptureFacts {
            first_post_base_journal_at_ms,
            first_v3_journal_at_ms,
            ..
        } = facts;
        let &ObservationIndex {
            by_time: ref observations_by_time,
            time_order_changed,
            ..
        } = observations;
        let &Arrivals {
            ref history,
            ref unknown_residents,
            ref never_priced,
            writer_basis,
            ref seat_changes_by_entry,
        } = arrivals;
        let Fleet {
            machines,
            host_memory_groups,
            events,
            runner_rows,
        } = fleet;
        let mut traces = Vec::new();
        let mut coverage = Coverage::default();
        let mut exclusions = Exclusions::default();
        let dropped_unpriced = never_priced
            .iter()
            .filter(|&&at| (at < boundary) == (split == Split::Tuning))
            .count() as u64;
        if dropped_unpriced > 0 {
            exclusions.excluded_arrivals = dropped_unpriced;
            exclusions.by_reason.push(ExclusionCount {
                reason: ExclusionReason::NeverPriced,
                arrivals: dropped_unpriced,
                regions: 0,
                span_ms: 0,
            });
        }
        for (start, wait_end) in windows {
            let members: Vec<_> = history
                .iter()
                .filter(|h| h.known_arrival && h.queued >= *start && h.queued <= *wait_end)
                .collect();
            let trace_end = members
                .iter()
                .map(|h| h.end)
                .max()
                .unwrap_or(*wait_end)
                .max(*wait_end);
            let end = &trace_end;
            let reason = if unknown_residents
                .iter()
                .any(|r| r.start <= *end && r.end > *start)
            {
                Some(ExclusionReason::MissingInitialContext)
            } else if history.iter().any(|h| {
                !h.known_arrival
                    && h.arrival.observed_duration_ms.is_none()
                    && h.claim.is_some_and(|claim| claim < *start)
                    && h.end > *start
            }) {
                Some(ExclusionReason::UnknownInitialRemaining)
            } else {
                None
            };
            if let Some(reason) = reason {
                exclusions.excluded_arrivals += members.len() as u64;
                exclusions.excluded_regions += 1;
                exclusions.excluded_span_ms += end - start;
                if let Some(count) = exclusions.by_reason.iter_mut().find(|c| c.reason == reason) {
                    count.arrivals += members.len() as u64;
                    count.regions += 1;
                    count.span_ms += end - start;
                } else {
                    exclusions.by_reason.push(ExclusionCount {
                        reason,
                        arrivals: members.len() as u64,
                        regions: 1,
                        span_ms: end - start,
                    });
                }
                continue;
            }
            exclusions.retained_arrivals += members.len() as u64;
            exclusions.retained_regions += 1;
            exclusions.retained_span_ms += end - start;
            let mut arrivals = Vec::new();
            for h in &members {
                if is_check(h.arrival.priority) {
                    coverage.check_arrivals += 1;
                    if !h.arrival.flags.contains(&Derivation::CommandClassUnknown) {
                        coverage.classified_checks += 1;
                    }
                }
                arrivals.push(rebase(h.arrival.clone(), *start));
            }
            let initial_running: Vec<_> = history
                .iter()
                .filter_map(|h| {
                    seeded_machine(h, *start).map(|machine| {
                        let mut arrival = rebase(h.arrival.clone(), *start);
                        if let Some(changes) = seat_changes_by_entry.get(&arrival.id) {
                            let i = changes.partition_point(|change| change.at_ms < *start);
                            if let Some(change) = i.checked_sub(1).map(|i| &changes[i]) {
                                arrival.seat = Some(change.seat);
                            }
                        }
                        InitialRunning {
                            arrival,
                            machine: machine.to_owned(),
                            remaining_ms: h.end - *start,
                        }
                    })
                })
                .collect();
            let mut trace_events = Vec::new();
            let mut state: BTreeMap<(String, u8), MachineEvent> = BTreeMap::new();
            for e in events.iter().filter(|e| e.at_ms < *start) {
                let category = match e.kind {
                    MachineEventKind::Attach | MachineEventKind::Detach => 0,
                    MachineEventKind::Away | MachineEventKind::Back => 1,
                    MachineEventKind::DrainOn | MachineEventKind::DrainOff => 2,
                    MachineEventKind::PressureOpen | MachineEventKind::PressureClose => 3,
                    MachineEventKind::DiskOpen | MachineEventKind::DiskClose => 4,
                };
                state.insert((e.machine.clone(), category), e.clone());
            }
            let initially_attached = machines
                .iter()
                .filter(|m| {
                    let previous = state.get(&(m.id.clone(), 0));
                    let first = events.iter().find(|e| {
                        e.machine == m.id
                            && matches!(e.kind, MachineEventKind::Attach | MachineEventKind::Detach)
                    });
                    previous.is_some_and(|e| e.kind == MachineEventKind::Attach)
                        || (previous.is_none()
                            && !first.is_some_and(|e| e.kind == MachineEventKind::Attach))
                })
                .map(|m| m.id.clone())
                .collect();
            for ((_, category), mut e) in state {
                if category > 0 || (e.kind == MachineEventKind::Attach && e.capacity.is_some()) {
                    e.at_ms = 0;
                    trace_events.push(e);
                }
            }
            for e in events
                .iter()
                .filter(|e| e.at_ms >= *start && e.at_ms <= *end)
            {
                let mut e = e.clone();
                e.at_ms -= *start;
                trace_events.push(e);
            }
            let mut evidence = Vec::new();
            let member_claims = index_claims(members.iter().copied());
            let obs_range = time_range(observations_by_time, |(_, obs)| obs.at, *start, *end);
            let mut legacy_order = Vec::new();
            let window_observations = &observations_by_time[obs_range];
            let window_observations = if time_order_changed {
                legacy_order.extend_from_slice(window_observations);
                legacy_order.sort_unstable_by_key(|(i, _)| *i);
                legacy_order.as_slice()
            } else {
                window_observations
            };
            for (_, obs) in window_observations
                .iter()
                .filter(|(_, obs)| obs.at.saturating_add(obs.duration) <= *end)
            {
                if let Some(i) = member_claims
                    .get(&(obs.machine.as_str(), obs.generation))
                    .and_then(|series| series.first(obs.at))
                {
                    let h = members[i];
                    let machine = s.machine(&obs.machine);
                    s.source(&h.arrival.id, "check_result_observations", &obs.id, OBS);
                    evidence.push(ServiceEvidence {
                        machine,
                        work_class: h.arrival.work_class,
                        duration_ms: obs.duration,
                        warm: obs.warm,
                    });
                }
            }
            add_profile_evidence(profiles, *start, *end, profile_index, &mut evidence, s)?;
            let mut latency = Vec::new();
            for h in &members {
                let mut offer = None;
                for r in &h.rows {
                    if r.binding_transition("offered") {
                        offer = Some(r.at);
                    }
                    if r.binding_transition("claimed") {
                        if let Some(at) = offer.take() {
                            latency.push(r.at.saturating_sub(at));
                        }
                    }
                }
            }
            latency.sort_unstable();
            let latency = latency.get(latency.len() / 2).copied().unwrap_or(0);
            let seat_changes = first_v3_journal_at_ms.map(|_| {
                let mut changes: Vec<_> = arrivals
                    .iter()
                    .chain(initial_running.iter().map(|r| &r.arrival))
                    .flat_map(|a| {
                        let changes = &seat_changes_by_entry[&a.id];
                        &changes[time_range(changes, |change| change.at_ms, *start, *end)]
                    })
                    .cloned()
                    .map(|mut change| {
                        change.at_ms -= *start;
                        change
                    })
                    .collect();
                changes.sort_by_key(|change| (change.at_ms, change.sequence));
                changes
            });
            traces.push(Trace {
                id: s.token(&format!("trace:{start}:{end}")),
                split,
                source_start_ms: start - window_start,
                duration_ms: end - start,
                offer_latency_ms: latency,
                initially_attached,
                arrivals,
                initial_running,
                events: trace_events,
                service_evidence: evidence,
                seat_changes,
            });
        }
        exclusions.excluded_fraction = exclusions.excluded_share();
        let spans = retained_spans(&traces, window_start)?;
        let covered = covered_runner_rows(runner_rows, &spans);
        for &index in &covered {
            let row = &runner_rows[index];
            if let RunnerEventClass::Ignored(_) = runner_event_class(row.kind) {
                s.source(row.kind.as_str(), "runner_events", &row.id, RUNNER);
            }
        }
        let runner_events =
            RunnerEventCoverage::from_rows(covered.iter().map(|&index| runner_rows[index].kind))?;
        exclusions.retained_fraction =
            if exclusions.retained_arrivals + exclusions.excluded_arrivals > 0 {
                1.0 - exclusions.excluded_fraction
            } else {
                0.0
            };
        let evidence: Vec<_> = traces
            .iter()
            .flat_map(|t| t.service_evidence.iter().cloned())
            .collect();
        let supported_warmth = warmth_classes(&evidence);
        for trace in &mut traces {
            for arrival in &mut trace.arrivals {
                if !supported_warmth.contains(arrival.work_class.as_str()) {
                    arrival.flags.push(Derivation::MissingWarmthEvidence);
                }
            }
        }
        let mut evidence_coverage = EvidenceCoverage::default();
        let mut hard_key_input_coverage = EvidenceCoverage::default();
        let mut release_policy = ReleasePolicy {
            new_base_first_journal_unix_ms: first_post_base_journal_at_ms,
            arrivals: ReleaseArrivals::default(),
        };
        for trace in &mut traces {
            let origin = window_start.saturating_add(trace.source_start_ms);
            for arrival in &mut trace.arrivals {
                let hard_key_missing = machines
                    .iter()
                    .filter(|m| !arrival.hard_key_facts_by_machine.contains_key(&m.id))
                    .count() as u64;
                hard_key_input_coverage.arrivals += 1;
                hard_key_input_coverage.machine_pairs += machines.len() as u64;
                hard_key_input_coverage.absent_arrivals += u64::from(hard_key_missing > 0);
                hard_key_input_coverage.absent_machine_pairs += hard_key_missing;
                if hard_key_missing > 0 {
                    arrival.flags.push(Derivation::HardKeyInputAbsent);
                }
                evidence_coverage.arrivals += 1;
                evidence_coverage.machine_pairs += machines.len() as u64;
                let missing = machines
                    .iter()
                    .filter(|m| !arrival.process_evidence_by_machine.contains_key(&m.id))
                    .count() as u64;
                evidence_coverage.absent_arrivals += u64::from(missing > 0);
                evidence_coverage.absent_machine_pairs += missing;
                if missing > 0 {
                    arrival.flags.push(Derivation::ProcessEvidenceAbsent);
                }
                if release_policy
                    .new_base_first_journal_unix_ms
                    .is_some_and(|at| origin.saturating_add(arrival.at_ms) >= at)
                {
                    release_policy.arrivals.after += 1;
                } else {
                    release_policy.arrivals.before += 1;
                }
            }
        }
        let mut flags = vec![
            Derivation::StandingResidentsZero,
            Derivation::CapacitySnapshotAtExtraction,
        ];
        for trace in &traces {
            for arrival in &trace.arrivals {
                for flag in &arrival.flags {
                    if !flags.contains(flag) {
                        flags.push(*flag);
                    }
                }
            }
        }
        Ok(Corpus {
            header: CorpusHeader {
                corpus_id: corpus_id.to_owned(),
                schema_version: if first_v3_journal_at_ms.is_some() {
                    SCHEMA_VERSION
                } else {
                    HISTORICAL_SCHEMA_VERSION
                },
                sizing_era: if first_v3_journal_at_ms.is_some() {
                    SizingEra::JournaledV1
                } else {
                    SizingEra::Pre8490
                },
                seat_model: if first_v3_journal_at_ms.is_some() {
                    SeatModel::JournaledV1
                } else {
                    SeatModel::Pre1502
                },
                peer_protocol_basis: writer_basis.unwrap_or(EXECUTOR_PROTOCOL_VERSION),
                first_v3_journal_at_ms,
                admission_model: AdmissionModel::AttemptSentinelV1,
                split,
                flags,
                command_class_coverage: coverage,
                evidence_coverage,
                hard_key_input_coverage,
                release_policy,
                exclusions,
                runner_events,
            },
            machines: machines.clone(),
            host_memory_groups: host_memory_groups.clone(),
            traces,
        })
    }
}
