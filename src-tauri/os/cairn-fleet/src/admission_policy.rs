use cairn_common::executor_protocol::{
    CellRequest, DrainBlocker, ExecutorDrainAdmissionEffect, ExecutorMessage, PlacementWorkClass,
};

/// The strictest effect among standing holds, `None` when nothing stands.
pub fn effective_effect(blockers: &[DrainBlocker]) -> Option<ExecutorDrainAdmissionEffect> {
    if blockers.is_empty() {
        None
    } else if blockers
        .iter()
        .any(|row| row.admission_effect == ExecutorDrainAdmissionEffect::RefuseAllNewAdmission)
    {
        Some(ExecutorDrainAdmissionEffect::RefuseAllNewAdmission)
    } else {
        Some(ExecutorDrainAdmissionEffect::RefuseNewEnvironments)
    }
}

/// The executor's own `DrainModeRequest` boolean. Only a hold refusing all new
/// admission sets it: the executor cannot tell resident work from new, so a
/// self-update hold alone is enforced by runner placement and leaves it false.
pub fn protocol_refusal(blockers: &[DrainBlocker]) -> bool {
    effective_effect(blockers) == Some(ExecutorDrainAdmissionEffect::RefuseAllNewAdmission)
}

/// Whether work placed on this machine runs in an environment already resident
/// there: a residency pin to it, for anything but a check lane. A check lane
/// builds its own cell, so it is a new environment even when pinned.
pub fn resident_scope(pinned_here: bool, work_class: PlacementWorkClass) -> bool {
    pinned_here && !work_class.is_check_lane()
}

pub fn resident_work(request: &CellRequest, executor_id: &str) -> bool {
    resident_scope(
        request.pinned_executor_id.as_deref() == Some(executor_id),
        request.placement_work_class,
    )
}

/// The standing holds that refuse this work. A `refuse_new_environments` hold
/// admits resident work; every other hold refuses everything new.
pub fn refusing(blockers: &[DrainBlocker], resident: bool) -> Vec<DrainBlocker> {
    blockers
        .iter()
        .filter(|row| {
            !(resident
                && row.admission_effect == ExecutorDrainAdmissionEffect::RefuseNewEnvironments)
        })
        .cloned()
        .collect()
}

/// Counts the same complete JSON value the link encoder sends, without copying assets.
#[derive(Default)]
pub struct FrameByteCount(pub usize);

impl std::io::Write for FrameByteCount {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| std::io::Error::other("launch frame byte count overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn serialized_frame_bytes(value: &impl serde::Serialize) -> Result<usize, String> {
    let mut count = FrameByteCount::default();
    // Do not include serializer errors: a custom serializer may expose input.
    serde_json::to_writer(&mut count, value).map_err(|_| {
        "cannot measure launch frame; serialization or byte counting failed".to_string()
    })?;
    Ok(count.0)
}

/// Escaped, bounded display only; never copy a whole untrusted path to truncate it.
fn launch_asset_path(path: &str) -> String {
    let mut display = String::new();
    for character in path.chars() {
        let escaped = character.escape_default().to_string();
        if display.len() + escaped.len() > 240 {
            display.push_str("...");
            break;
        }
        display.push_str(&escaped);
    }
    display
}

pub fn validate_launch_frame_limit(message: &ExecutorMessage, limit: usize) -> Result<(), String> {
    use cairn_common::executor_protocol::ResidencyOperation;
    use cairn_common::wire_vocabulary::ResidentRuntimeAsset;
    let (assets, packages): (&[ResidentRuntimeAsset], &[ResidentRuntimeAsset]) = match message {
        ExecutorMessage::Granted { batch, .. } => (
            &[],
            batch
                .as_ref()
                .map_or(&[], |batch| batch.runtime_packages.as_slice()),
        ),
        ExecutorMessage::ResidencyRequest {
            operation: ResidencyOperation::StartProcess { process, .. },
            ..
        } => (&process.runtime_assets, &process.runtime_packages),
        _ => return Ok(()),
    };
    let bytes = serialized_frame_bytes(message)?;
    if bytes <= limit {
        return Ok(());
    }
    let largest = assets
        .iter()
        .chain(packages.iter())
        .max_by_key(|asset| asset.data.len());
    let asset = largest.map_or_else(
        || "no runtime assets".to_string(),
        |asset| {
            format!(
                "largest runtime asset \"{}\": {} decoded payload bytes",
                launch_asset_path(&asset.path),
                asset.data.len()
            )
        },
    );
    Err(format!(
        "launch frame is {bytes} serialized bytes ({:.2} MiB), exceeding the {limit} byte ({:.2} MiB) link frame limit; {asset}",
        bytes as f64 / (1 << 20) as f64,
        limit as f64 / (1 << 20) as f64,
    ))
}

/// Preflight the final immutable launch before granting authority or binding relays.
/// The common send gate repeats this outside fleet locks to enforce the invariant.
pub fn validate_launch_frame(message: &ExecutorMessage) -> Result<(), String> {
    validate_launch_frame_limit(
        message,
        cairn_common::executor_protocol::LINK_FRAME_BYTE_LIMIT,
    )
}
