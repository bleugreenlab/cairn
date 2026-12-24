use cairn_common::executor_protocol::ScratchSyncEstimate;

use super::owner::{self, ResolvedScratch};
use crate::orchestrator::Orchestrator;

fn transfer_ms(bytes: u64, bytes_per_second: f64) -> u64 {
    if bytes == 0 || bytes_per_second <= 0.0 {
        return 0;
    }
    ((bytes as f64 / bytes_per_second) * 1000.0).ceil() as u64
}

pub fn missing_bytes(
    head_commit: Option<&str>,
    head_bytes: u64,
    written_bytes: u64,
    synced: Option<(&str, u64)>,
) -> u64 {
    let Some(head) = head_commit else {
        return 0;
    };
    match synced {
        Some((commit, _)) if commit == head => 0,
        Some((_, synced_written)) => written_bytes.saturating_sub(synced_written).min(head_bytes),
        None => head_bytes,
    }
}

pub async fn estimate(orch: &Orchestrator, resolved: &ResolvedScratch) -> ScratchSyncEstimate {
    let scratch = &resolved.scratch;
    let plane = &orch.object_plane.scratch;
    let uncovered_ms = transfer_ms(
        scratch.head_bytes,
        cairn_core_base::node_scratch::plane::UNMEASURED_REMOTE_BYTES_PER_SECOND,
    );
    if scratch.head_identity().is_none() {
        return ScratchSyncEstimate::default();
    }
    let recorded = owner::replicas(&orch.db.local, &scratch.id)
        .await
        .unwrap_or_default();
    let advertised = orch.fleet.node_scratch_replicas(&scratch.id);
    let mut estimate = ScratchSyncEstimate {
        uncovered_ms,
        ..ScratchSyncEstimate::default()
    };
    for (executor_id, colocated) in orch.fleet.connected_executors() {
        let recorded = recorded
            .iter()
            .find(|replica| replica.executor_id == executor_id);
        let advertised_current = advertised.iter().any(|replica| {
            replica.executor_id == executor_id
                && scratch.matches_head(replica.replica.synced_commit.as_deref())
        });
        let recorded_current =
            recorded.is_some_and(|replica| scratch.matches_head(replica.synced_commit.as_deref()));
        let missing = if advertised_current || recorded_current {
            0
        } else {
            missing_bytes(
                scratch.head_identity(),
                scratch.head_bytes,
                scratch.written_bytes,
                recorded.and_then(|replica| {
                    replica
                        .synced_commit
                        .as_deref()
                        .map(|commit| (commit, replica.synced_written_bytes))
                }),
            )
        };
        let ms = transfer_ms(missing, plane.throughput(&executor_id, colocated));
        estimate.per_executor_ms.insert(executor_id, ms);
    }
    estimate
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_bytes_are_zero_at_the_head_growth_since_the_last_sync_and_the_head_when_cold() {
        let head = "a".repeat(40);
        assert_eq!(missing_bytes(Some(&head), 100, 300, Some((&head, 300))), 0);
        assert_eq!(
            missing_bytes(Some(&head), 100, 300, Some((&"b".repeat(40), 260))),
            40
        );
        assert_eq!(
            missing_bytes(Some(&head), 100, 900, Some((&"b".repeat(40), 0))),
            100,
            "capped at the head's size"
        );
        assert_eq!(missing_bytes(Some(&head), 100, 300, None), 100);
        assert_eq!(missing_bytes(None, 0, 0, None), 0);
    }
}
