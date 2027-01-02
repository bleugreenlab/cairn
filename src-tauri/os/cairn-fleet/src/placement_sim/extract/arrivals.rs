use super::super::corpus::*;
use super::super::protocol_era::PeerProtocolEra;
use super::super::sanitize::Sanitizer;
use super::super::service::WarmthTracker;
use super::attribution::{claim_range, command, CommandCache, ObservationIndex};
use super::capture::CaptureFacts;
use super::machines::platform;
use super::rows::*;
use super::ExtractOptions;
use cairn_common::executor_protocol::{
    CellCommandClass, PlacementWorkClass, EXECUTOR_PROTOCOL_VERSION,
};
use cairn_common::wire_vocabulary::CellPriority;
use serde_json::Value as Json;
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Arrivals {
    pub(super) history: Vec<Historical>,
    pub(super) unknown_residents: Vec<UnknownResident>,
    pub(super) never_priced: Vec<u64>,
    pub(super) writer_basis: Option<u32>,
    pub(super) seat_changes_by_entry: BTreeMap<String, Vec<SeatChange>>,
}

pub(super) fn is_check(p: CellPriority) -> bool {
    matches!(p, CellPriority::ReviewCheck | CellPriority::WriteCheck)
}
pub(super) fn join_arrivals(
    o: &ExtractOptions,
    facts: &CaptureFacts,
    grouped: BTreeMap<String, Vec<Row>>,
    observations: &ObservationIndex<'_>,
    cache: &mut CommandCache,
    s: &mut Sanitizer,
) -> Res<Arrivals> {
    let &CaptureFacts {
        first_v3_journal_at_ms,
        window_end,
        ref repos,
        ref requests,
        ref names,
        ..
    } = facts;
    let &ObservationIndex {
        by_executor: ref observations_by_executor,
        time_order_changed,
        ..
    } = observations;
    let mut history = Vec::new();
    let mut unknown_residents = Vec::new();
    let mut never_priced = Vec::new();
    let mut writer_basis = None;
    let mut seat_changes_by_entry = BTreeMap::new();
    for rows in grouped.into_values() {
        let initial = rows.iter().find(|r| r.state == "queued" && r.sequence == 0);
        if let Some(cutoff) = first_v3_journal_at_ms {
            if initial.is_none()
                && rows.iter().all(|row| {
                    serde_json::from_str::<Json>(&row.scoring).is_ok_and(|scoring| {
                        scoring.get("placementDecision").is_some()
                            && scoring.get("waitingSinceUnixMs").is_none()
                    })
                })
            {
                continue;
            }
            let queued_at = initial.and_then(|r| {
                serde_json::from_str::<Json>(&r.scoring).ok()?["waitingSinceUnixMs"].as_u64()
            });
            if initial.is_none_or(|r| r.at < cutoff) || queued_at.is_some_and(|at| at < cutoff) {
                let end = rows
                    .iter()
                    .rev()
                    .find(|r| {
                        ["completed", "cancelled", "expired"]
                            .iter()
                            .any(|state| r.binding_transition(state))
                    })
                    .map_or(window_end, |r| r.at);
                if end > cutoff {
                    unknown_residents.push(UnknownResident { start: cutoff, end });
                }
                continue;
            }
        }
        let admission_kind = entry_admission_kind(&rows)?;
        let known_arrival = initial.is_some();
        let Some(first) = initial.or_else(|| rows.iter().find(|r| r.binding_transition("claimed")))
        else {
            if let Some(terminal) = rows.iter().find(|r| r.state == "completed") {
                unknown_residents.push(UnknownResident {
                    start: 0,
                    end: terminal.at,
                });
            }
            continue;
        };
        if !known_arrival && serde_json::from_str::<Scoring>(&first.scoring).is_err() {
            let end = rows
                .iter()
                .rev()
                .find(|r| matches!(r.state.as_str(), "completed" | "cancelled" | "expired"))
                .map(|r| r.at)
                .unwrap_or(window_end);
            unknown_residents.push(UnknownResident {
                start: first.at,
                end,
            });
            let id = s.token(&first.entry);
            for row in &rows {
                s.source(&id, "execution_queue", &row.event, QUEUE);
            }
            continue;
        }
        let c: Constraints =
            serde_json::from_str(&first.constraints).map_err(|e| format!("constraints: {e}"))?;
        let score: Scoring =
            serde_json::from_str(&first.scoring).map_err(|e| format!("arrival scoring: {e}"))?;
        let claim = rows.iter().rev().find(|r| r.binding_transition("claimed"));
        let terminal = rows
            .iter()
            .rev()
            .find(|r| matches!(r.state.as_str(), "completed" | "cancelled" | "expired"));
        let end = terminal.map(|r| r.at).unwrap_or(window_end);
        let duration = claim
            .zip(terminal.filter(|r| r.state == "completed"))
            .and_then(|(a, b)| b.at.checked_sub(a.at));
        let matched = claim
            .and_then(|cl| {
                let bucket =
                    observations_by_executor.get(&(cl.machine.as_deref()?, cl.generation))?;
                Some(&bucket[claim_range(bucket, |(_, obs)| obs.at, cl.at)])
            })
            .unwrap_or_default();
        let mut legacy_order = Vec::new();
        let matched = if time_order_changed {
            // WHY: non-integer SQL times decode to zero, but their SQL order still governs class ties.
            legacy_order.extend_from_slice(matched);
            legacy_order.sort_unstable_by_key(|(i, _)| *i);
            legacy_order.as_slice()
        } else {
            matched
        };
        let mut flags = Vec::new();
        let mut classified = score.command_class;
        if classified.is_none() {
            let mut classes = Vec::new();
            if let Some(joined) = requests.get(&first.request) {
                for request in joined {
                    if let Some(cmd) = command(
                        o,
                        repos,
                        cache,
                        &request.project,
                        &request.revision,
                        &request.suite,
                    ) {
                        classes.push(CellCommandClass::classify(&cmd.command));
                    }
                }
            }
            if classes.is_empty() {
                for (_, obs) in matched {
                    if let Some(cmd) =
                        command(o, repos, cache, &obs.project, &obs.revision, &obs.suite)
                    {
                        classes.push(CellCommandClass::classify(&cmd.command));
                    }
                }
            }
            classified = (!classes.is_empty())
                .then(|| crate::check_declaration::heaviest_command_class(classes));
            if matched.iter().any(|(_, v)| v.compile)
                && !classified.is_some_and(|c| c.is_compile_class())
            {
                classified = Some(CellCommandClass::CargoTest);
            }
            flags.push(if classified.is_some() {
                Derivation::CommandClass
            } else {
                Derivation::CommandClassUnknown
            });
        }
        let work_class = score.work_class.unwrap_or_else(|| {
            flags.push(Derivation::WorkClass);
            if is_check(score.priority) {
                crate::check_declaration::check_placement_work_class(score.priority)
            } else {
                PlacementWorkClass::AgentSessions
            }
        });
        let waiting_since = score
            .waiting_since_unix_ms
            .filter(|time| *time > 0)
            .unwrap_or(first.at)
            .min(first.at);
        if score.waiting_since_unix_ms != Some(waiting_since) {
            flags.push(Derivation::WaitingSince);
        }
        if c.required_peer_features.is_empty() {
            flags.push(Derivation::PeerFeatures);
        }
        let mut seat = None;
        let mut memory_charge_bytes_by_machine = None;
        if let Some(cutoff) = first_v3_journal_at_ms {
            let queued_at = score
                .waiting_since_unix_ms
                .filter(|at| *at >= cutoff && *at <= first.at)
                .ok_or("v3 arrival lacks causal, authoritative waitingSinceUnixMs")?;
            let mut charges = BTreeMap::new();
            let mut changes = Vec::new();
            for row in &rows {
                let scoring: Json =
                    serde_json::from_str(&row.scoring).map_err(|e| e.to_string())?;
                if scoring["placement_replay_schema_version"].as_u64() != Some(3) || row.at < cutoff
                {
                    return Err("mixed placement journal versions in v3 arrival".into());
                }
                let basis = scoring["peer_protocol_basis"]
                    .as_u64()
                    .and_then(|basis| u32::try_from(basis).ok())
                    .ok_or("v3 placement row lacks writer peer_protocol_basis")?;
                if *writer_basis.get_or_insert(basis) != basis {
                    return Err("mixed writer peer protocol bases in v3 capture".into());
                }
                if row.sequence == first.sequence || scoring["journalEvent"] == "seatChanged" {
                    if scoring["waitingSinceUnixMs"].as_u64() != Some(queued_at) {
                        return Err("v3 seat row changed the authoritative queue time".into());
                    }
                    let structured = serde_json::from_value(scoring["structuredSeat"].clone())
                        .map_err(|e| format!("v3 structuredSeat: {e}"))?;
                    if row.sequence == first.sequence {
                        seat = Some(structured);
                    } else {
                        changes.push(SeatChange {
                            at_ms: row.at,
                            sequence: row.source_order,
                            entry: s.token(&first.entry),
                            seat: structured,
                        });
                    }
                }
                if scoring["journalEvent"] == "memoryChargesResolved" {
                    let delta: BTreeMap<String, u64> =
                        serde_json::from_value(scoring["memoryChargeBytesByExecutor"].clone())
                            .map_err(|e| format!("v3 memoryChargeBytesByExecutor: {e}"))?;
                    charges.extend(
                        delta
                            .into_iter()
                            .map(|(machine, charge)| (s.machine(&machine), charge)),
                    );
                }
            }
            if rows
                .iter()
                .filter(|row| {
                    row.binding_transition("offered") || row.binding_transition("claimed")
                })
                .any(|row| {
                    row.machine
                        .as_deref()
                        .is_none_or(|machine| !charges.contains_key(&s.machine(machine)))
                })
            {
                return Err("v3 arrival lacks final machine charges".into());
            }
            if charges.is_empty() {
                let id = s.token(&first.entry);
                for row in &rows {
                    s.source(&id, "execution_queue", &row.event, QUEUE);
                }
                never_priced.push(queued_at);
                continue;
            }
            seat_changes_by_entry.insert(s.token(&first.entry), changes);
            memory_charge_bytes_by_machine = Some(charges);
        }
        let capture = PeerProtocolEra::of(writer_basis.unwrap_or(EXECUTOR_PROTOCOL_VERSION))?;
        capture.requirements(&c.required_peer_features)?;
        let id = s.token(&first.entry);
        for row in &rows {
            s.source(&id, "execution_queue", &row.event, QUEUE);
        }
        let selector = c
            .selector
            .map(|sel| -> Res<Selector> {
                Ok(Selector {
                    name_token:sel.name.as_deref().map(|name|s.token(name)),
                    machine:sel.name.as_deref().map(|name| {
                        let ids:BTreeSet<_>=names.iter().filter(|(_,candidate)|cairn_common::executor_protocol::executor_names_match(name,candidate)).map(|(id,_)|id.as_str()).collect();
                        if ids.len()!=1 {return Err("named selector does not resolve to exactly one frozen executor".to_owned());}
                        Ok(s.machine(ids.into_iter().next().unwrap()))
                    }).transpose()?,
                    os: sel.os.as_deref().map(platform).transpose()?,
                    required_toolchains: sel
                        .required_toolchains
                        .iter()
                        .map(|t| s.token(t))
                        .collect(),
                })
            })
            .transpose()?;
        let mut process_evidence_by_machine = BTreeMap::new();
        let mut hard_key_facts_by_machine = BTreeMap::new();
        for row in &rows {
            let raw: Json = serde_json::from_str(&row.scoring).map_err(|e| e.to_string())?;
            if let Some(map) = raw.get("hardKeyFactsByExecutor") {
                let map = map.as_object().ok_or("invalid hard-key facts map")?;
                for (machine, value) in map {
                    let key = s.machine(machine);
                    if let std::collections::btree_map::Entry::Vacant(entry) =
                        hard_key_facts_by_machine.entry(key)
                    {
                        let mut facts: crate::placement_facts::HardKeyFacts =
                            serde_json::from_value(value.clone())
                                .map_err(|e| format!("hard-key facts: {e}"))?;
                        facts.context = s.token(&facts.context);
                        entry.insert(facts);
                    }
                }
            }
            if let Some(map) = raw.get("processEvidenceByExecutor") {
                let map = map.as_object().ok_or("invalid process evidence map")?;
                for (machine, value) in map {
                    let key = s.machine(machine);
                    if let std::collections::btree_map::Entry::Vacant(entry) =
                        process_evidence_by_machine.entry(key)
                    {
                        let evidence = serde_json::from_value(value.clone())
                            .map_err(|e| format!("process evidence: {e}"))?;
                        entry.insert(s.process_evidence(evidence));
                    }
                }
            }
        }
        if let Some(charges) = &memory_charge_bytes_by_machine {
            process_evidence_by_machine.retain(|machine, _| charges.contains_key(machine));
            hard_key_facts_by_machine.retain(|machine, _| charges.contains_key(machine));
        }
        let mut selection = None;
        if let Some(joined) = requests.get(&first.request) {
            for request in joined {
                if selection.is_some_and(|previous| previous != request.selection) {
                    return Err("conflicting requested selections for one arrival".into());
                }
                selection = Some(request.selection);
            }
        }
        let arrival = Arrival {
            id,
            at_ms: first.at,
            queued_at_unix_ms: if first_v3_journal_at_ms.is_some() {
                waiting_since
            } else {
                first.at
            },
            request_origin: RequestOrigin::of_joined(
                requests
                    .get(&first.request)
                    .into_iter()
                    .flatten()
                    .map(|r| r.origin),
            ),
            waiting_since_ms: waiting_since,
            horizon_ms: first.horizon,
            reserve_from_ms: if first_v3_journal_at_ms.is_none() && score.standing {
                first.at
            } else {
                crate::queue::HeadroomPlan::new(waiting_since).reserve_from_unix_ms
            },
            sequence: first.source_order,
            priority: score.priority,
            work_class,
            command_class: classified.unwrap_or_default(),
            admission_kind,
            requested_selection: selection,
            mobility: c.mobility,
            reservation: score.reservation,
            learned_estimate: score.learned_estimate,
            process_evidence_by_machine,
            hard_key_facts_by_machine,
            standing: score.standing,
            seat,
            memory_charge_bytes_by_machine,
            project: s.token(&first.project),
            repository: s.token(&c.repository),
            affinity: score.affinity_key.as_deref().map(|v| s.token(v)),
            selector,
            pinned_machine: c.pinned_executor_id.as_deref().map(|v| s.machine(v)),
            home_machine: c
                .home_affinity
                .as_ref()
                .and_then(|h| h.previous_executor_id.as_ref())
                .map(|id| s.machine(id)),
            required_peer_features: c.required_peer_features.clone(),
            verdict_platforms: c
                .verdict_platforms
                .iter()
                .map(|v| platform(v))
                .collect::<Res<Vec<_>>>()?,
            historical_machine: claim
                .and_then(|r| r.machine.as_deref())
                .map(|m| s.machine(m)),
            observed_duration_ms: duration,
            historical_warm: false,
            withdrawal_ms: terminal.filter(|r| r.state == "cancelled").map(|r| r.at),
            flags,
        };
        history.push(Historical {
            known_arrival,
            arrival,
            queued: if first_v3_journal_at_ms.is_some() {
                waiting_since
            } else {
                first.at
            },
            claim: claim.map(|r| r.at),
            end,
            rows,
        });
    }
    history.sort_by_key(|h| (h.queued, h.arrival.id.clone()));
    let mut warmth = WarmthTracker::default();
    let mut starts: Vec<_> = history.iter_mut().filter(|h| h.claim.is_some()).collect();
    starts.sort_by_key(|h| (h.claim, h.arrival.id.clone()));
    for h in starts {
        if let Some(m) = &h.arrival.historical_machine {
            h.arrival.historical_warm = warmth.is_warm(m, &h.arrival.affinity);
            warmth.record(m, h.arrival.affinity.clone());
        }
    }
    Ok(Arrivals {
        history,
        unknown_residents,
        never_priced,
        writer_basis,
        seat_changes_by_entry,
    })
}
