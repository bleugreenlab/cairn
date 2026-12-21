use std::collections::BTreeSet;

use cairn_domain::merge_queue::{BatchPurpose, BatchSizing, EntryWait, LaneVerdict, SizingSignal};

use crate::recovery::{Ejection, Settlement};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    Requeue,
    Eject,
    Park,
}

pub type ObservedEscalation = (String, Vec<String>, bool);

pub enum SettlementNotice<'a> {
    Confirmed(&'a Ejection),
    Escalate {
        entry_id: &'a str,
        terminal: bool,
        reason: String,
        history: &'a [String],
    },
}

pub struct SettlementStep<'a> {
    pub cap: Option<i64>,
    pub reason: String,
    pub notices: Vec<SettlementNotice<'a>>,
    pub waits: Vec<(&'a str, EntryWait, Option<&'a str>)>,
    pub incident_escalated: bool,
    pub batch_ejected: bool,
    pub entries: Vec<(&'a str, Disposition)>,
    pub attached: BTreeSet<&'a str>,
    pub shrink_after_fence: bool,
}

pub fn step_settlement<'a>(
    held: impl IntoIterator<Item = &'a str>,
    settlement: &'a Settlement,
    purpose: BatchPurpose,
    member_count: usize,
    persisted_cap: Option<i64>,
    sizing: BatchSizing,
    breaker: (bool, &'a [ObservedEscalation]),
) -> SettlementStep<'a> {
    let ordinary = purpose == BatchPurpose::Ordinary;
    let unresolved = ordinary && settlement.unresolved_interaction;
    let (cap, floor_reason) = if unresolved {
        let failed = u32::try_from(member_count).unwrap_or(u32::MAX);
        let next = sizing.next(
            sizing.current(persisted_cap).min(failed),
            SizingSignal::DeterministicRed,
        );
        if next < failed {
            (Some(i64::from(next)), None)
        } else {
            (None, Some(format!(
                "recovery could not attribute the red interaction in a batch of {failed}; the configured batch floor ({}) prevents a smaller retry",
                sizing.floor
            )))
        }
    } else {
        (None, None)
    };
    let mut attached: BTreeSet<_> = settlement
        .ejected
        .iter()
        .map(|entry| entry.entry_id.as_str())
        .collect();
    let held: Vec<_> = held.into_iter().collect();
    let entries: Vec<_> = held
        .iter()
        .copied()
        .map(|id| {
            let disposition = if floor_reason.is_some() {
                attached.insert(id);
                Disposition::Park
            } else if attached.contains(id) {
                Disposition::Eject
            } else {
                Disposition::Requeue
            };
            (id, disposition)
        })
        .collect();
    let mut notices = Vec::new();
    let (breaker_escalated, escalations) = breaker;
    for ejection in &settlement.ejected {
        let entry_id = ejection.entry_id.as_str();
        if !held.contains(&entry_id) {
            continue;
        }
        if ejection.escalated {
            let (reason, history) = escalations
                .iter()
                .find(|(_, _, breaker)| *breaker)
                .map_or(("the breaker tripped", &[][..]), |(reason, history, _)| {
                    (reason.as_str(), history.as_slice())
                });
            notices.push(SettlementNotice::Escalate {
                entry_id,
                terminal: false,
                reason: reason.into(),
                history,
            });
        } else {
            notices.push(SettlementNotice::Confirmed(ejection));
        }
    }
    let at_floor = floor_reason.is_some();
    for (reason, history, is_breaker) in escalations {
        if !is_breaker {
            for &entry_id in &held {
                notices.push(SettlementNotice::Escalate {
                    entry_id,
                    terminal: at_floor,
                    reason: floor_reason.as_ref().unwrap_or(reason).clone(),
                    history,
                });
            }
        }
    }
    let waits = settlement.wait.map_or(Vec::new(), |wait| {
        entries
            .iter()
            .filter(|(_, disposition)| *disposition == Disposition::Requeue)
            .map(|(entry_id, _)| (*entry_id, wait, settlement.wait_base.as_deref()))
            .collect()
    });
    SettlementStep {
        cap,
        reason: floor_reason.unwrap_or_else(|| settlement.reason.clone()),
        notices,
        waits,
        incident_escalated: breaker_escalated || at_floor,
        batch_ejected: !attached.is_empty() && !at_floor,
        entries,
        shrink_after_fence: ordinary && !unresolved && !attached.is_empty(),
        attached,
    }
}

pub struct ObservedLane<'a> {
    pub candidate: Option<&'a str>,
    pub verdict: &'a LaneVerdict,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Publication {
    Publish,
    Refuse,
}

pub fn survivor_publication<'a>(
    candidate: Option<&str>,
    mut lanes: impl Iterator<Item = ObservedLane<'a>>,
) -> Publication {
    let green = |lane: ObservedLane<'_>| {
        candidate.is_some()
            && lane.candidate == candidate
            && matches!(
                lane.verdict,
                LaneVerdict::StrictGreen | LaneVerdict::FlakyGreen { .. }
            )
    };
    if lanes.next().is_some_and(green) && lanes.all(green) {
        Publication::Publish
    } else {
        Publication::Refuse
    }
}
