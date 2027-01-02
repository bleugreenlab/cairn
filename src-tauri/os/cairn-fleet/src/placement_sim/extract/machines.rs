use super::super::corpus::*;
use super::super::sanitize::Sanitizer;
use super::rows::*;
use super::ExtractOptions;
use crate::runner_events::RunnerEventKind;
use cairn_db::turso::Value;
use serde_json::Value as Json;
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Fleet {
    pub(super) machines: Vec<Machine>,
    pub(super) host_memory_groups: BTreeMap<String, HostMemoryGroup>,
    pub(super) events: Vec<MachineEvent>,
    pub(super) runner_rows: Vec<RunnerRow>,
}

pub(super) fn runner_event_kind(raw: &str) -> Res<RunnerEventKind> {
    RunnerEventKind::ALL
        .into_iter()
        .find(|kind| kind.as_str() == raw)
        .ok_or_else(|| "runner_events row has an unregistered kind".into())
}
pub(super) fn self_update_effect(detail: &Json) -> Res<MachineEventKind> {
    if let Some(refusing) = detail.get("refusing") {
        return match refusing.as_bool() {
            Some(true) => Ok(MachineEventKind::Away),
            Some(false) => Ok(MachineEventKind::Back),
            None => Err("executor_self_update refusing flag is not a boolean".into()),
        };
    }
    match detail.get("phase") {
        Some(Json::String(phase)) => match phase.as_str() {
            "draining" | "directed" | "restarting" | "refusalStarted" => Ok(MachineEventKind::Away),
            "complete" | "restarted" | "idle" | "updated" | "halted" | "deferred" | "excluded"
            | "abandoned" | "refusalEnded" => Ok(MachineEventKind::Back),
            _ => Err("executor_self_update row has an unrecognized phase".into()),
        },
        Some(_) => Err("executor_self_update phase is not a string".into()),
        None => Err("executor_self_update row has neither a phase nor a refusing flag".into()),
    }
}
pub(super) fn modeled_executor(
    kind: RunnerEventKind,
    executor: Option<String>,
    ordinal: usize,
) -> Res<String> {
    executor.ok_or_else(|| format!("{} row {ordinal} names no executor", kind.as_str()))
}
pub(super) fn covered_runner_rows(rows: &[RunnerRow], spans: &[(u64, u64)]) -> Vec<usize> {
    rows.iter()
        .enumerate()
        .filter(|(_, row)| {
            spans
                .iter()
                .any(|(start, end)| row.at >= *start && row.at <= *end)
        })
        .map(|(index, _)| index)
        .collect()
}
pub(super) fn retained_spans<'a>(
    traces: impl IntoIterator<Item = &'a Trace>,
    origin_unix_ms: u64,
) -> Res<Vec<(u64, u64)>> {
    traces
        .into_iter()
        .map(|trace| absolute_retained_reach(trace, origin_unix_ms))
        .collect()
}
pub(super) fn platform(s: &str) -> Res<String> {
    match s {
        "macos" | "linux" | "windows" => Ok(s.into()),
        "darwin" => Ok("macos".into()),
        _ => Err("unknown OS".into()),
    }
}
fn sanitize_machine(mut m: Machine, s: &mut Sanitizer) -> Res<Machine> {
    m.id = s.machine(&m.id);
    m.os = platform(&m.os)?;
    if !["aarch64", "x86_64", "arm64", "x64"].contains(&m.arch.as_str()) {
        return Err("unknown architecture".into());
    }
    m.toolchains = m.toolchains.iter().map(|t| s.token(t)).collect();
    Ok(m)
}
pub(super) fn fleet_timeline(
    o: &ExtractOptions,
    runner_source: Vec<Vec<Value>>,
    history: &[Historical],
    s: &mut Sanitizer,
) -> Res<Fleet> {
    let mut machines = BTreeMap::new();
    for m in &o.capacity_snapshot.machines {
        let mut m = sanitize_machine(m.clone(), s)?;
        m.derived = true;
        machines.insert(m.id.clone(), m);
    }
    let host_memory_groups: BTreeMap<_, _> = o
        .capacity_snapshot
        .host_memory_groups
        .iter()
        .map(|(id, group)| {
            let mut group = group.clone();
            group.members = group
                .members
                .iter()
                .map(|member| s.machine(member))
                .collect();
            (s.token(id), group)
        })
        .collect();
    let mut events = Vec::new();
    let mut runner_rows = Vec::with_capacity(runner_source.len());
    let mut attributed = 0u64;
    for (ordinal, r) in runner_source.into_iter().enumerate() {
        let at = int(&r[2])?;
        let kind = runner_event_kind(&text(&r[1])?)
            .map_err(|e| format!("{e} (row {ordinal} of the runner_events read)"))?;
        let executor = nullable_text(&r[3])?;
        // WHY: events sort by (time, sequence), so only executor-attributed rows take a
        // sequence; reading null-executor rows must not reorder modeled events against
        // journal-derived ones at equal times.
        let seq = attributed;
        attributed += u64::from(executor.is_some());
        runner_rows.push(RunnerRow {
            at,
            kind,
            id: text(&r[0])?,
        });
        let modeled = match runner_event_class(kind) {
            RunnerEventClass::Modeled(modeled) => modeled,
            RunnerEventClass::Ignored(_) => continue,
        };
        let machine = s.machine(&modeled_executor(kind, executor, ordinal)?);
        let detail: Json = serde_json::from_str(&text(&r[4])?).map_err(|e| e.to_string())?;
        let mut capacity = None;
        let kind = match modeled {
            ModeledRunnerEvent::Attach => {
                if let Some(c) = detail.get("capacity") {
                    let fallback = machines
                        .get(&machine)
                        .ok_or("attach snapshot needs frozen disk/total-memory fallback")?;
                    let n = |key: &str| c.get(key).and_then(Json::as_u64);
                    let mut m = fallback.clone();
                    m.os = platform(c["os"].as_str().ok_or("missing capacity OS")?)?;
                    m.arch = c["arch"]
                        .as_str()
                        .filter(|arch| ["aarch64", "x86_64", "arm64", "x64"].contains(arch))
                        .ok_or("unknown capacity architecture")?
                        .into();
                    m.role =
                        serde_json::from_value(c["role"].clone()).map_err(|e| e.to_string())?;
                    m.cores = n("logicalCores")
                        .ok_or("missing cores")?
                        .try_into()
                        .map_err(|_| "cores overflow")?;
                    m.concurrency_limit = n("concurrencyLimit")
                        .ok_or("missing concurrency")?
                        .try_into()
                        .map_err(|_| "concurrency overflow")?;
                    m.total_memory_bytes = n("totalMemoryBytes").unwrap_or(m.total_memory_bytes);
                    m.memory_budget_bytes = n("memoryBudgetBytes").unwrap_or(m.memory_budget_bytes);
                    m.compile_slots = n("compileSlots")
                        .ok_or("missing compile slots")?
                        .try_into()
                        .map_err(|_| "slots overflow")?;
                    m.peer_protocol_version = n("peerProtocolVersion")
                        .ok_or("missing peer protocol")?
                        .try_into()
                        .map_err(|_| "protocol overflow")?;
                    m.colocated = c["colocated"].as_bool().ok_or("missing colocated")?;
                    m.derived = n("totalMemoryBytes").is_none();
                    capacity = Some(m);
                }
                MachineEventKind::Attach
            }
            ModeledRunnerEvent::Detach => MachineEventKind::Detach,
            ModeledRunnerEvent::Drain => {
                if detail["enabled"].as_bool().ok_or("missing drain state")? {
                    MachineEventKind::DrainOn
                } else {
                    MachineEventKind::DrainOff
                }
            }
            ModeledRunnerEvent::SelfUpdate => self_update_effect(&detail)?,
        };
        s.source(&machine, "runner_events", &text(&r[0])?, RUNNER);
        events.push(MachineEvent {
            at_ms: at,
            sequence: seq,
            machine,
            kind,
            capacity,
        });
    }
    let mut journal: Vec<_> = history.iter().flat_map(|h| h.rows.iter()).collect();
    journal.sort_by_key(|r| (r.at, r.entry.clone(), r.sequence));
    let mut closures = BTreeSet::new();
    for (seq, r) in journal.iter().enumerate() {
        let Some(raw) = &r.machine else {
            continue;
        };
        let machine = s.machine(raw);
        if r.binding_transition("claimed") {
            for disk in [false, true] {
                if closures.remove(&(machine.clone(), disk)) {
                    events.push(MachineEvent {
                        at_ms: r.at,
                        sequence: seq as u64,
                        machine: machine.clone(),
                        kind: if disk {
                            MachineEventKind::DiskClose
                        } else {
                            MachineEventKind::PressureClose
                        },
                        capacity: None,
                    });
                }
            }
        }
        if let Some(reason @ ("pressure" | "disk")) = r.decline.as_deref() {
            let disk = reason == "disk";
            if closures.insert((machine.clone(), disk)) {
                events.push(MachineEvent {
                    at_ms: r.at,
                    sequence: seq as u64,
                    machine,
                    kind: if disk {
                        MachineEventKind::DiskOpen
                    } else {
                        MachineEventKind::PressureOpen
                    },
                    capacity: None,
                });
            }
        }
    }
    events.sort_by_key(|e| (e.at_ms, e.sequence));
    for h in history {
        for id in h
            .arrival
            .historical_machine
            .iter()
            .chain(h.arrival.pinned_machine.iter())
            .chain(h.arrival.home_machine.iter())
            .chain(h.arrival.selector.iter().filter_map(|v| v.machine.as_ref()))
        {
            if !machines.contains_key(id) {
                return Err(format!("missing frozen capacity {id}"));
            }
        }
    }
    if machines.is_empty() {
        return Err("no frozen capacity".into());
    }
    let machines: Vec<_> = machines.into_values().collect();
    Ok(Fleet {
        machines,
        host_memory_groups,
        events,
        runner_rows,
    })
}
