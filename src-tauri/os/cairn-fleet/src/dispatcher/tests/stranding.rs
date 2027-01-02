use std::collections::{BTreeSet, HashMap, HashSet};

use cairn_common::executor_protocol::{fits, CompileSlots};
use rand::{Rng, SeedableRng};

use crate::seat::Seat;

use super::*;

fn os_of(machine: &str) -> &'static str {
    match machine {
        "a" | "b" => "linux",
        _ => "macos",
    }
}

#[test]
fn nothing_is_stranded_after_any_event() {
    let machines = ["a", "b", "c", "d"];
    for seed in 0..64 {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let mut dispatcher = Dispatcher::default();
        let mut generation: HashMap<&str, u64> = HashMap::new();
        let mut attached: HashSet<&str> = HashSet::new();
        let mut seq: HashMap<&str, u64> = HashMap::new();
        let mut refused_on: HashMap<(String, &str), u64> = HashMap::new();
        let mut admit_refused: HashSet<String> = HashSet::new();
        let mut installed: HashMap<&str, BTreeSet<usize>> = HashMap::new();
        let mut next_entry = 0;
        let mut now = 0;
        for step in 0..400u64 {
            now += rng.gen_range(0..60_000);
            let span = step / 16;
            let takes = |entry_id: &str, executor_id: &str| {
                use std::hash::{Hash, Hasher};
                let mut strict = std::hash::DefaultHasher::new();
                (seed, span, executor_id).hash(&mut strict);
                let mut pair = std::hash::DefaultHasher::new();
                (seed, span, entry_id, executor_id).hash(&mut pair);
                strict.finish().is_multiple_of(2) || !pair.finish().is_multiple_of(4)
            };
            let turned_on: std::cell::RefCell<HashSet<String>> = Default::default();
            let mut admit = |entry_id: &str, executor_id: &str| {
                let yes = takes(entry_id, executor_id);
                if !yes {
                    turned_on.borrow_mut().insert(executor_id.to_string());
                }
                yes
            };
            dispatcher.deadline_reached(now, &mut admit);
            admit_refused.extend(turned_on.take());
            let held = dispatcher.entitled_waiting();
            let machine = machines[rng.gen_range(0..machines.len())];
            let event = rng.gen_range(0..14);
            let mut frame = None;
            match event {
                0 => {
                    let g = generation.entry(machine).or_insert(0);
                    *g += 1;
                    seq.insert(machine, 0);
                    attached.insert(machine);
                    installed.remove(machine);
                    dispatcher.attach_link(machine, *g, now, &mut admit);
                }
                1 | 2 | 9 | 11 => {
                    let event = rng.gen_range(0..3);
                    let g = generation.get(machine).copied().unwrap_or(0);
                    let s = seq.entry(machine).or_insert(0);
                    *s += 1;
                    let mut r = room(rng.gen_range(1..33), rng.gen_range(1..128));
                    r.standing.cores = rng.gen_range(0..=r.cores.limit as u32);
                    r.slots = CompileSlots::net(r.cores.limit as u32, r.standing.cores);
                    r.compiling = rng.gen_range(0..=r.slots.slots);
                    r.cores.committed = rng.gen_range(u64::from(r.standing.cores)..=r.cores.limit);
                    match event {
                        0 => {
                            use cairn_common::executor_protocol::{
                                DeclineReason, RoomClosure, RoomScope,
                            };
                            r.closures.push(RoomClosure {
                                scope: RoomScope::NonInteractive,
                                reason: DeclineReason::Pressure,
                                detail: None,
                                disk: None,
                                conditions: Vec::new(),
                            });
                        }
                        1 => r.cores.committed = r.cores.limit,
                        _ => {}
                    }
                    let kept = installed.entry(machine).or_default();
                    kept.retain(|entry| {
                        dispatcher.reserved_on(&format!("e{entry}")) == Some(machine)
                            && !rng.gen_bool(0.2)
                    });
                    let mut holds: Vec<usize> = kept.iter().copied().collect();
                    if next_entry > 0 && rng.gen_bool(0.2) {
                        holds.push(rng.gen_range(0..next_entry));
                    }
                    for (i, entry) in holds.into_iter().enumerate() {
                        let held = need(rng.gen_range(1..17), rng.gen_range(1..64));
                        r = if i == 0 {
                            holding(r, entry, &held)
                        } else {
                            also_holding(r, entry, &held)
                        };
                    }
                    frame = Some((g, *s, r));
                }
                13 => {
                    if let Some((_, r, _)) = dispatcher.room(machine) {
                        let r = r.clone();
                        let g = generation.get(machine).copied().unwrap_or(0);
                        let s = seq.entry(machine).or_insert(0);
                        *s += 1;
                        frame = Some((g, *s, r));
                    }
                }
                3 | 4 => {
                    let eligible: Vec<&str> = machines
                        .iter()
                        .copied()
                        .filter(|_| rng.gen_bool(0.5))
                        .collect();
                    let mut w = waiting(
                        next_entry,
                        &eligible,
                        &need(rng.gen_range(1..17), rng.gen_range(1..64)),
                    );
                    w.queued_at_unix_ms = now;
                    w.horizon_unix_ms = now + rng.gen_range(1..HOUR);
                    w.reserve_from_unix_ms = now + rng.gen_range(0..HOUR);
                    w.seat = match rng.gen_range(0..10) {
                        0..=1 => Seat::Deferred,
                        2 => {
                            let standing_from_unix_ms = now.saturating_sub(rng.gen_range(0..HOUR));
                            w.reserve_from_unix_ms = now;
                            Seat::cadence(standing_from_unix_ms)
                        }
                        3 => {
                            let standing_from_unix_ms = now + rng.gen_range(0..HOUR);
                            let answers_ordinary = rng.gen_bool(0.5);
                            if !answers_ordinary {
                                w.reserve_from_unix_ms = standing_from_unix_ms;
                            }
                            Seat::Cadence {
                                standing_from_unix_ms,
                                answers_ordinary,
                            }
                        }
                        _ => Seat::Ordinary,
                    };
                    w.may_spill = rng.gen_bool(0.9);
                    let compile = rng.gen_bool(0.3);
                    for (on, candidate) in &mut w.candidates {
                        *candidate = random_candidate(&mut rng, compile, candidate.need.clone());
                        candidate.os = os_of(on).to_string();
                    }
                    next_entry += 1;
                    dispatcher.enqueue(w, now, &mut admit);
                }
                5 => {
                    let out = dispatcher.offered_on(machine);
                    let id = if !out.is_empty() && rng.gen_bool(0.7) {
                        out[rng.gen_range(0..out.len())].clone()
                    } else {
                        format!("e{}", rng.gen_range(0..next_entry.max(1)))
                    };
                    let s = seq.get(machine).copied().unwrap_or(0);
                    if attached.contains(machine) {
                        refused_on.insert((id.clone(), machine), generation[machine]);
                    }
                    let hold_offer =
                        out.contains(&id) && dispatcher.reserved_on(&id) == Some(machine);
                    dispatcher.decline(&id, machine, s, now, &mut admit);
                    if hold_offer && rng.gen_bool(0.5) {
                        installed
                            .entry(machine)
                            .or_default()
                            .insert(id[1..].parse().unwrap());
                    }
                }
                6 => {
                    let id = format!("e{}", rng.gen_range(0..next_entry.max(1)));
                    let on = machines
                        .into_iter()
                        .find(|m| dispatcher.offered_on(m).contains(&id));
                    match on {
                        Some(on) if rng.gen_bool(0.5) => {
                            dispatcher.claimed(&id, on, now, &mut admit);
                        }
                        _ => {
                            dispatcher.withdraw(&id, now, &mut admit);
                        }
                    }
                }
                7 => {
                    let id = format!("e{}", rng.gen_range(0..next_entry.max(1)));
                    let mut candidates = HashMap::new();
                    let compile = rng.gen_bool(0.3);
                    for m in machines {
                        if rng.gen_bool(0.5) {
                            let need = need(rng.gen_range(1..17), rng.gen_range(1..64));
                            let mut candidate = random_candidate(&mut rng, compile, need);
                            candidate.os = os_of(m).to_string();
                            candidates.insert(m.to_string(), candidate);
                        }
                    }
                    dispatcher.set_candidates(&id, candidates, now, &mut admit);
                }
                8 => {
                    let id = format!("e{}", rng.gen_range(0..next_entry.max(1)));
                    dispatcher.requeue(&id, now, &mut admit);
                }
                10 => {
                    let g = generation.get(machine).copied().unwrap_or(0);
                    attached.remove(machine);
                    installed.remove(machine);
                    if dispatcher.generation(machine) == Some(g) {
                        admit_refused.remove(machine);
                    }
                    let out = dispatcher.offered_on(machine);
                    dispatcher.detach(machine, g, now, &mut admit);
                    for id in out {
                        dispatcher.requeue(&id, now, &mut admit);
                    }
                }
                12 => {
                    if admit_refused.remove(machine) {
                        dispatcher.rewalk(machine, now, &mut admit);
                    }
                }
                _ => {
                    dispatcher.deadline_reached(now, &mut admit);
                }
            }
            if let Some((g, s, r)) = frame.filter(|_| attached.contains(machine)) {
                let turned_away = admit_refused.remove(machine);
                let repeats = dispatcher
                    .room(machine)
                    .is_some_and(|(_, held, _)| *held == r);
                dispatcher.set_room(machine, g, s, r, now, &mut admit);
                if turned_away && repeats {
                    dispatcher.rewalk(machine, now, &mut admit);
                }
            }
            admit_refused.extend(turned_on.take());
            assert_eq!(
                dispatcher.stranded(now),
                Vec::new(),
                "seed {seed}, step {step}: event {event} on {machine}"
            );
            let still = dispatcher.entitled_waiting();
            for (id, on) in &held {
                let (Some(on), Some(now_on)) = (on, still.get(id)) else {
                    continue;
                };
                let eligible = dispatcher.generation(on).is_some()
                    && dispatcher.candidates(id).is_some_and(|candidates| {
                        candidates.get(on).is_some_and(|candidate| {
                            !candidate.away
                                && dispatcher.room(on).is_none_or(|(_, room, _)| {
                                    fits(&room.capacity(), &candidate.need).is_ok()
                                })
                        })
                    });
                if now_on.as_ref() == Some(on) || !eligible {
                    continue;
                }
                if dispatcher.hold_lost(id, on).is_some() || (event == 0 && on.as_str() == machine)
                {
                    continue;
                }
                if dispatcher.hold_yields_on(&dispatcher.entries[id], on, now) {
                    continue;
                }
                let silent = |by: &str| {
                    dispatcher.machines[by].room.is_none()
                        || dispatcher.entries[id].waiting.candidates[by].away
                        || dispatcher.turned_away_stands(id, by)
                };
                let by = dispatcher.held_off_by(id, on, now);
                assert!(
                    by.is_some_and(|by| takes(id, by) || silent(by)),
                    "seed {seed}, step {step}: event {event} on {machine}: {id} gave up the room {on} held for it, kept off it by {by:?}"
                );
            }
            for id in 0..next_entry {
                let id = format!("e{id}");
                for machine in machines {
                    if dispatcher.turned_away_stands(&id, machine) {
                        assert!(
                            admit_refused.contains(machine),
                            "seed {seed}, step {step}: event {event}: {id} stands turned away on {machine}, and nothing will ask admit again"
                        );
                    }
                }
            }
            for id in 0..next_entry {
                let id = format!("e{id}");
                for machine in machines {
                    if dispatcher.refusal_stands(&id, machine) {
                        assert_eq!(
                            refused_on.get(&(id.clone(), machine)),
                            generation.get(machine),
                            "seed {seed}: {id}'s refusal on {machine} stands on a link that never gave it"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn stranded_reports_a_reservation_its_machine_does_not_hold() {
    let now = 6 * HOUR;
    let each = need(8, 8);
    let mut d = Dispatcher::default();
    d.attach("m", 1);
    d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
    d.enqueue(waiting(0, &["m"], &each), now, &mut yes());
    d.decline("e0", "m", 1, now, &mut yes());
    d.set_room("m", 1, 2, busy(32, 60), now, &mut yes());
    assert_eq!(d.reserved_on("e0"), None);
    assert!(d.stranded(now).is_empty());

    let entry = d.entries.get_mut("e0").unwrap();
    entry.reserved_on = Some(Reservation {
        executor_id: "m".into(),
        generation: 1,
        settles_after: Some(1),
        confirmed: false,
    });
    entry.hold_lost.clear();
    assert_eq!(d.stranded(now), vec![("e0".to_string(), "m".to_string())]);
}
