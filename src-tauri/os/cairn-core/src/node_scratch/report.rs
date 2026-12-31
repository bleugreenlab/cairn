use cairn_common::executor_protocol::{
    ScratchEntrySize, ScratchRefusal, ScratchSyncReport, ScratchWriteBackOutcome,
    SCRATCH_STAGE_CREDENTIAL_REFUSED, SCRATCH_STAGE_NO_CREDENTIAL, SCRATCH_STAGE_UNCONFIRMED,
};

use super::owner::{self, NodeScratch, Replica};
use crate::orchestrator::Orchestrator;

const WARN_AT_PERCENT: u64 = 80;

pub fn bytes(count: u64) -> String {
    const UNITS: [&str; 4] = ["KB", "MB", "GB", "TB"];
    if count < 1000 {
        return format!("{count} B");
    }
    let mut value = count as f64;
    let mut unit = "B";
    for next in UNITS {
        if value < 1000.0 {
            break;
        }
        value /= 1000.0;
        unit = next;
    }
    format!("{value:.1} {unit}")
}

pub fn ceiling(count: u64) -> String {
    const MIB: u64 = 1024 * 1024;
    if count >= MIB && count.is_multiple_of(MIB) {
        format!("{} MiB", count / MIB)
    } else {
        bytes(count)
    }
}

fn seconds(ms: u64) -> String {
    format!("{:.1} s", ms as f64 / 1000.0)
}

pub(super) fn named(entries: &[ScratchEntrySize]) -> String {
    entries
        .iter()
        .map(|entry| format!("`{}` ({})", entry.path, bytes(entry.bytes)))
        .collect::<Vec<_>>()
        .join(", ")
}

fn refusal_text(refusal: &ScratchRefusal, machine: &str) -> String {
    let mut text = if refusal.oversized.is_empty() {
        format!(
            "Scratch write-back refused: {} would hold {}, past its ceiling of {}.",
            refusal.owner_uri,
            bytes(refusal.merged_bytes),
            ceiling(refusal.ceiling_bytes)
        )
    } else {
        format!(
            "Scratch write-back refused: {} names files larger than one transfer can carry ({}), which no ceiling admits.",
            refusal.owner_uri,
            named(&refusal.oversized)
        )
    };
    if !refusal.largest.is_empty() {
        text.push_str(&format!(" Largest: {}.", named(&refusal.largest)));
    }
    if !refusal.largest_directories.is_empty() {
        text.push_str(&format!(
            " Largest directories: {}.",
            named(&refusal.largest_directories)
        ));
    }
    text.push_str(&format!(
        " Nothing was synced: your files stay in `$TMPDIR` on {machine}, and every later batch there is refused the same way until you delete enough to fit."
    ));
    text
}

fn failed_text(stage: &str, detail: &str, machine: &str) -> String {
    let stranded = format!("The changes exist only on {machine} until they reach the runner");
    match stage {
        SCRATCH_STAGE_NO_CREDENTIAL => format!(
            "Scratch write-back failed: {machine} holds no object-channel credential, so it is not attached to the runner. {stranded}; {machine} sends them as soon as it attaches."
        ),
        SCRATCH_STAGE_CREDENTIAL_REFUSED => format!(
            "Scratch write-back failed: the runner refused the newest object-channel credential {machine} holds ({detail}), because the runner restarted or that credential lapsed since {machine} last attached. {stranded}; {machine} sends them as soon as its re-attach brings a new credential."
        ),
        _ => format!(
            "Scratch write-back failed ({stage}: {detail}). {stranded}; {machine} retries every two minutes, and at once when its link returns."
        ),
    }
}

fn not_synced_text(report: &ScratchSyncReport) -> String {
    let mut paths: Vec<(&str, Option<u64>)> = report
        .not_synced
        .iter()
        .map(|path| {
            let size = report
                .not_synced_bytes
                .iter()
                .find(|sized| sized.path == *path)
                .map(|sized| sized.bytes);
            (path.as_str(), size)
        })
        .collect();
    paths.sort_by_key(|(_, size)| (size.is_none(), std::cmp::Reverse(*size)));
    paths
        .into_iter()
        .map(|(path, size)| match size {
            Some(size) => format!("`{path}` ({})", bytes(size)),
            None => format!("`{path}`"),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn some_of(paths: &[String]) -> String {
    const NAMED: usize = 8;
    let mut text = paths
        .iter()
        .take(NAMED)
        .map(|path| format!("`{path}`"))
        .collect::<Vec<_>>()
        .join(", ");
    if paths.len() > NAMED {
        text.push_str(&format!(" and {} more", paths.len() - NAMED));
    }
    text
}

pub fn compose(
    report: &ScratchSyncReport,
    machine: &str,
    from_machine: Option<&str>,
    ceiling_result: Result<u64, String>,
    held_elsewhere: &[(String, Replica)],
    earlier_refusal: Option<u64>,
) -> Option<String> {
    let mut lines = Vec::new();
    let private = report.execution_tree
        == Some(cairn_common::executor_protocol::ScratchExecutionTree::Private);
    let recovery = report
        .private_recovery_path
        .as_ref()
        .map(|path| format!("Private scratch output is retained on {machine} at `{path}`."));
    if let Some(unavailable) = &report.unavailable {
        lines.push(format!(
            "Scratch: unavailable on {machine} ({unavailable}); what this batch wrote to `$TMPDIR` stays on that machine and does not travel."
        ));
        lines.extend(recovery);
        return Some(lines.join("\n"));
    }
    let ceiling_bytes = ceiling_result.as_ref().ok().copied();
    let near_ceiling = ceiling_bytes.filter(|&limit| {
        limit > 0 && report.bytes.saturating_mul(100) > limit.saturating_mul(WARN_AT_PERCENT)
    });
    let refused_now = matches!(
        report.write_back.as_ref().map(|write| &write.outcome),
        Some(ScratchWriteBackOutcome::Refused(_))
    );
    let cleared = earlier_refusal.filter(|_| !refused_now && !report.dirty);
    if report.materialize.is_none()
        && report.write_back.is_none()
        && report.not_synced.is_empty()
        && report.unreadable.is_empty()
        && report.withheld.is_empty()
        && report.private_recovery_path.is_none()
        && held_elsewhere.is_empty()
        && cleared.is_none()
        && near_ceiling.is_none()
        && ceiling_result.is_ok()
    {
        return None;
    }
    let mut parts = Vec::new();
    match &report.materialize {
        Some(materialized) if private => parts.push(format!(
            "materialized the accepted snapshot privately on {machine} (+{} in {})",
            bytes(materialized.bytes),
            seconds(materialized.ms),
        )),
        Some(materialized) if !materialized.withheld.is_empty() => parts.push(format!(
            "only partly current on {machine} (+{} in {}; the command started without the newer {})",
            bytes(materialized.bytes),
            seconds(materialized.ms),
            some_of(&materialized.withheld)
        )),
        Some(materialized) if materialized.deferred_reason.is_none() => {
            let from = from_machine
                .map(|from| format!(" from {from}"))
                .unwrap_or_default();
            parts.push(format!(
                "brought current on {machine} (+{} in {}{from})",
                bytes(materialized.bytes),
                seconds(materialized.ms)
            ));
        }
        Some(_) => parts.push(format!("not brought current on {machine}")),
        None => parts.push(format!("already current on {machine}")),
    }
    match report
        .write_back
        .as_ref()
        .map(|write| (write, &write.outcome))
    {
        Some((write, ScratchWriteBackOutcome::Applied { .. })) => parts.push(format!(
            "wrote back {} in {}",
            bytes(write.bytes),
            seconds(write.ms)
        )),
        Some((_, ScratchWriteBackOutcome::Refused(_))) => parts.push("write-back refused".into()),
        Some((_, ScratchWriteBackOutcome::Failed { .. })) => parts.push("write-back failed".into()),
        None => parts.push("nothing to write back".into()),
    }
    let usage = bytes(report.bytes);
    let limit_text = ceiling_bytes.map(ceiling);
    parts.push(match &limit_text {
        Some(limit) => format!("{usage} of {limit}"),
        None => usage,
    });
    lines.push(format!("Scratch: {}.", parts.join("; ")));
    lines.extend(recovery);
    if let Err(error) = ceiling_result {
        lines.push(error);
    }

    if let Some(write) = &report.write_back {
        match &write.outcome {
            ScratchWriteBackOutcome::Applied { conflicts, .. } => {
                for conflict in conflicts {
                    let path = conflict.path.display();
                    lines.push(if conflict.path == conflict.written_as {
                        format!("Scratch conflict: `{path}` changed elsewhere and was not deleted.")
                    } else {
                        format!(
                            "Scratch conflict: `{path}` changed elsewhere; saved the incoming version at `{}`.",
                            conflict.written_as.display()
                        )
                    });
                }
            }
            ScratchWriteBackOutcome::Refused(refusal) => lines.push(refusal_text(refusal, machine)),
            ScratchWriteBackOutcome::Failed { stage, detail } if private => {
                lines.push(format!(
                    "Private scratch write-back was not confirmed ({stage}: {detail})."
                ));
            }
            ScratchWriteBackOutcome::Failed { stage, detail } => {
                lines.push(failed_text(stage, detail, machine))
            }
        }
    }
    if let Some(refused) = cleared {
        lines.push(format!(
            "Scratch write-back refusal cleared: an earlier write-back from {machine} was refused at {}, past the ceiling; the scratch fits now and nothing on {machine} is held back.",
            bytes(refused)
        ));
    }
    if let Some(reason) = report
        .materialize
        .as_ref()
        .and_then(|materialized| materialized.deferred_reason.as_ref())
    {
        lines.push(format!(
            "Scratch not brought current: {reason}. This batch ran against {machine}'s copy as it stood."
        ));
    }
    if !report.unreadable.is_empty() {
        lines.push(format!(
            "Not synced, because Cairn was denied permission to read it on {machine}: {}. Anything synced there earlier keeps its last synced version elsewhere. Make it readable or delete it on {machine} to sync the change.",
            some_of(&report.unreadable)
        ));
    }
    if !report.withheld.is_empty() {
        lines.push(format!(
            "Not updated on {machine}, because Cairn was denied permission there: {}. The node's scratch holds a newer version from elsewhere, and {machine} keeps the copy it had. A batch there brings the newer version once access is restored; if both copies changed, both are kept.",
            some_of(&report.withheld)
        ));
    }
    if !report.not_synced.is_empty() {
        lines.push(format!(
            "Not synced, so present only on {machine}: {}. Dependency trees, test temp roots, cache-tagged directories and nested repositories never travel; recreate them where they are needed, and delete them when done, since they stay on {machine}'s disk until you do.",
            not_synced_text(report)
        ));
    }
    for (other, replica) in held_elsewhere {
        match replica.refused_bytes {
            Some(refused) => {
                let usage = bytes(refused);
                let detail = match &limit_text {
                    Some(limit) => format!("{usage} of {limit}"),
                    None => usage,
                };
                lines.push(format!(
                    "Not included: {other}'s writes refused by the ceiling ({detail}); they are still only on {other}."
                ));
            }
            None => lines.push(format!(
                "Not included: {other} holds scratch contents the runner does not have, such as unfinished writes or files Cairn may not read there. A batch on {other} names any it cannot read."
            )),
        }
    }
    if let Some(ceiling_bytes) = near_ceiling.filter(|_| !refused_now) {
        lines.push(format!(
            "Scratch is at {}% of its ceiling. Largest: {}. Trim it before a write-back is refused.",
            report.bytes.saturating_mul(100) / ceiling_bytes,
            named(&report.largest)
        ));
    }
    Some(lines.join("\n"))
}

pub fn is_unconfirmed(report: &ScratchSyncReport) -> bool {
    matches!(
        report.write_back.as_ref().map(|write| &write.outcome),
        Some(ScratchWriteBackOutcome::Failed { stage, .. }) if stage == SCRATCH_STAGE_UNCONFIRMED
    )
}

pub fn unconfirmed_note(orch: &Orchestrator, executor_id: &str) -> String {
    let machine = orch
        .fleet
        .executor_display_name(executor_id)
        .unwrap_or_else(|| executor_id.to_owned());
    format!(
        "what the command wrote to `$TMPDIR` was not yet confirmed saved when Cairn stopped work on it; {machine} keeps those changes and retries saving them"
    )
}

pub async fn settle(
    orch: &Orchestrator,
    scratch: &NodeScratch,
    report: &ScratchSyncReport,
    executor_id: &str,
) -> Option<String> {
    // WHY: a retried write-back can land before this report settles, so an unconfirmed one must not
    // overwrite the replica's recorded state.
    if report.execution_tree == Some(cairn_common::executor_protocol::ScratchExecutionTree::Private)
    {
        let machine = orch
            .fleet
            .executor_display_name(executor_id)
            .unwrap_or_else(|| executor_id.to_owned());
        let ceiling = owner::ceiling_bytes(orch, &scratch.project_id).await;
        return compose(report, &machine, None, ceiling, &[], None);
    }
    if is_unconfirmed(report) {
        return Some(unconfirmed_note(orch, executor_id));
    }
    let local = &orch.db.local;
    let current = owner::load(local, &scratch.id)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| scratch.clone());
    let known = owner::replicas(local, &scratch.id)
        .await
        .unwrap_or_default();
    let earlier_refusal = known
        .iter()
        .find(|replica| replica.executor_id == executor_id)
        .and_then(|replica| replica.refused_bytes)
        .filter(|_| report.unavailable.is_none());
    if report.unavailable.is_none() {
        let mine = known
            .iter()
            .find(|replica| replica.executor_id == executor_id);
        let synced_written_bytes = match (&report.synced_commit, mine) {
            (Some(synced), _) if current.matches_head(Some(synced)) => current.written_bytes,
            (Some(synced), Some(mine)) if mine.synced_commit.as_ref() == Some(synced) => {
                mine.synced_written_bytes
            }
            (Some(synced), _) if scratch.matches_head(Some(synced)) => scratch.written_bytes,
            (_, Some(mine)) => mine.synced_written_bytes,
            _ => 0,
        };
        let refused_bytes = match report.write_back.as_ref().map(|write| &write.outcome) {
            Some(ScratchWriteBackOutcome::Refused(refusal)) => Some(refusal.merged_bytes),
            _ if report.dirty => mine.and_then(|mine| mine.refused_bytes),
            _ => None,
        };
        let _ = owner::record_replica(
            local,
            &Replica {
                scratch_id: scratch.id.clone(),
                executor_id: executor_id.to_owned(),
                synced_commit: report.synced_commit.clone(),
                synced_written_bytes,
                dirty: report.dirty,
                refused_bytes,
            },
        )
        .await;
        let moved: Vec<(u64, u64)> = report
            .materialize
            .iter()
            .map(|materialized| (materialized.bytes, materialized.ms))
            .chain(
                report
                    .write_back
                    .iter()
                    .map(|write| (write.bytes, write.ms)),
            )
            .collect();
        for (bytes, ms) in moved {
            orch.object_plane
                .scratch
                .observe_throughput(executor_id, bytes, ms);
        }
    }
    let machine = orch
        .fleet
        .executor_display_name(executor_id)
        .unwrap_or_else(|| executor_id.to_owned());
    let from_machine = scratch
        .head_executor_id
        .as_deref()
        .filter(|from| *from != executor_id)
        .map(|from| {
            orch.fleet
                .executor_display_name(from)
                .unwrap_or_else(|| from.to_owned())
        });
    let mut elsewhere: Vec<Replica> = known
        .into_iter()
        .filter(|replica| replica.executor_id != executor_id && replica.dirty)
        .collect();
    for advertised in orch.fleet.node_scratch_replicas(&scratch.id) {
        if advertised.executor_id != executor_id
            && advertised.replica.in_use
            && !elsewhere
                .iter()
                .any(|replica| replica.executor_id == advertised.executor_id)
        {
            elsewhere.push(Replica {
                scratch_id: scratch.id.clone(),
                executor_id: advertised.executor_id,
                synced_commit: advertised.replica.synced_commit,
                synced_written_bytes: 0,
                dirty: true,
                refused_bytes: None,
            });
        }
    }
    let held_elsewhere: Vec<(String, Replica)> = elsewhere
        .into_iter()
        .map(|replica| {
            let name = orch
                .fleet
                .executor_display_name(&replica.executor_id)
                .unwrap_or_else(|| replica.executor_id.clone());
            (name, replica)
        })
        .collect();
    let ceiling_bytes = owner::ceiling_bytes(orch, &scratch.project_id).await;
    compose(
        report,
        &machine,
        from_machine.as_deref(),
        ceiling_bytes,
        &held_elsewhere,
        earlier_refusal,
    )
}
