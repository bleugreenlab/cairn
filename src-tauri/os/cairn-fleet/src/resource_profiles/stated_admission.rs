use super::charge::ResolvedResourceProfile;
use cairn_common::executor_protocol::{
    PlacementRejectionReason, ProcessBatch, ResourceReservation,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatedBatchAdmission {
    pub floor_bytes: Option<u64>,
    pub exclusive: bool,
    pub stated_class: Option<cairn_common::executor_protocol::CellCommandClass>,
    pub classified: cairn_common::executor_protocol::CellCommandClass,
    pub items: Vec<usize>,
}

impl StatedBatchAdmission {
    pub fn of(batch: &ProcessBatch) -> Option<Self> {
        use cairn_common::executor_protocol::CellCommandClass;
        let stated: Vec<(usize, cairn_common::executor_protocol::StatedAdmission)> = batch
            .items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| {
                item.stated_admission
                    .filter(|stated| !stated.is_empty())
                    .map(|stated| (index, stated))
            })
            .collect();
        if stated.is_empty() {
            return None;
        }
        let floors = stated.iter().filter_map(|(_, stated)| stated.memory_bytes);
        let floor_bytes = if batch.sequential {
            floors.max()
        } else {
            floors.reduce(u64::saturating_add)
        };
        Some(Self {
            floor_bytes,
            exclusive: stated.iter().any(|(_, stated)| stated.exclusive),
            stated_class: stated
                .iter()
                .filter_map(|(_, stated)| stated.class)
                .reduce(CellCommandClass::heavier),
            classified: batch
                .items
                .iter()
                .map(|item| item.inferred_command_class())
                .fold(CellCommandClass::Other, CellCommandClass::heavier),
            items: stated.iter().map(|(index, _)| *index).collect(),
        })
    }

    pub fn apply(&self, resolved: &mut ResolvedResourceProfile) {
        use cairn_common::executor_protocol::{
            StatedAdmissionRationale, StatedMemorySetBy, StatedReservation,
        };
        let resolved_bytes = resolved.reservation.memory_charge_bytes();
        let memory_set_by = match self.floor_bytes {
            Some(floor) if floor > resolved_bytes => {
                resolved.reservation.memory_bytes = resolved.reservation.memory_bytes.max(floor);
                StatedMemorySetBy::Floor
            }
            _ => StatedMemorySetBy::Resolved,
        };
        resolved.reservation.stated = Some(StatedReservation {
            floor_bytes: self.floor_bytes,
            exclusive: self.exclusive,
        });
        resolved.rationale.stated_admission = Some(StatedAdmissionRationale {
            classified: self.classified,
            stated_class: self.stated_class,
            floor_bytes: self.floor_bytes,
            resolved_bytes,
            memory_set_by,
            exclusive: self.exclusive,
            items: self.items.clone(),
        });
    }
}

pub fn admission_feedback(
    admission: Option<&StatedBatchAdmission>,
    class: cairn_common::executor_protocol::CellCommandClass,
    reservation: &ResourceReservation,
    metadata: &cairn_common::executor_protocol::CellExecutionMeta,
    machine: &str,
    placement_waited_ms: u64,
) -> Option<String> {
    const GIB: u64 = 1 << 30;
    const LINE_FACTOR: u64 = 4;
    let mut lines = Vec::new();
    if let Some(floor) = admission.and_then(|admission| admission.floor_bytes) {
        if placement_waited_ms >= 1_000 {
            lines.push(format!(
                "Waited {} for a machine with room for its {} stated memory floor.",
                spoken_duration(placement_waited_ms),
                cairn_common::executor_protocol::describe_gib(floor)
            ));
        }
    }
    let waited_ms = alone_waited_ms(metadata).unwrap_or(0);
    if waited_ms >= 1_000 {
        lines.push(format!(
            "Waited {} for {machine} to be alone before starting: its caller stated exclusive admission, and work admitted before it had to end first. The wait was not charged to any item's timeout.",
            spoken_duration(waited_ms)
        ));
    }
    let peak = metadata.peak_rss_bytes.unwrap_or(0);
    let charged = reservation.memory_charge_bytes();
    let gib = |bytes: u64| cairn_common::executor_protocol::describe_gib(bytes);
    let suggest = |bytes: u64| (bytes.saturating_mul(115) / 100).div_ceil(GIB).max(1);
    match admission {
        None if class == cairn_common::executor_protocol::CellCommandClass::Other
            && peak >= 4 * GIB
            && peak >= charged.saturating_mul(LINE_FACTOR) =>
        {
            let rustc = metadata
                .peak_process
                .as_ref()
                .and_then(|process| process.name.as_deref())
                == Some("rustc");
            let statement = if rustc {
                format!(
                    "admission: {{class: \"releaseBuild\", memory: \"{}GiB\"}}",
                    suggest(peak)
                )
            } else {
                format!("admission: {{memory: \"{}GiB\"}}", suggest(peak))
            };
            let class_note = if rustc {
                " Its largest process was rustc, so name the cargo class it runs (releaseBuild for a release build)."
            } else {
                ""
            };
            lines.push(format!(
                "This batch measured a {} peak but ran under a {} reservation: its command classifies as `other`, so Cairn could not see what it runs. State `{statement}` beside `commands` next time.{class_note}",
                gib(peak),
                gib(charged)
            ));
        }
        Some(admission) => {
            if let Some(floor) = admission
                .floor_bytes
                .filter(|floor| peak > 0 && *floor > peak.saturating_mul(LINE_FACTOR))
            {
                lines.push(format!(
                    "Its stated memory floor of {} is more than four times the {} it measured; state about `memory: \"{}GiB\"` next time rather than copying this one forward.",
                    gib(floor),
                    gib(peak),
                    suggest(peak)
                ));
            }
        }
        None => {}
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}

pub fn alone_waited_ms(
    metadata: &cairn_common::executor_protocol::CellExecutionMeta,
) -> Option<u64> {
    metadata
        .allocation
        .as_ref()
        .and_then(|allocation| allocation.build_jobs)
        .and_then(|jobs| jobs.alone_waited_ms)
}

fn spoken_duration(ms: u64) -> String {
    let seconds = ms / 1_000;
    match (seconds / 3_600, seconds / 60 % 60, seconds % 60) {
        (0, 0, s) => format!("{s} s"),
        (0, m, s) => format!("{m} m {s} s"),
        (h, m, _) => format!("{h} h {m} m"),
    }
}

pub fn stated_floor_rejection(
    budget_bytes: Option<u64>,
    demand: &ResourceReservation,
) -> Option<PlacementRejectionReason> {
    let floor_bytes = demand.stated.and_then(|stated| stated.floor_bytes)?;
    let budget_bytes = budget_bytes?;
    (floor_bytes > budget_bytes).then_some(PlacementRejectionReason::StatedFloorExceedsBudget {
        floor_bytes,
        budget_bytes,
    })
}
