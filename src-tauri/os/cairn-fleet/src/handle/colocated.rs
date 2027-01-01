use super::publishers::PublishersFleetInternal;
use super::{Fleet, LinkStallCause, StalledLinkAbandonment};

pub trait ColocatedFleetExt {
    fn shut_down_colocated_generation(&self, generation: u64, reason: &str) -> bool;
    fn abandon_stalled_colocated_link(
        &self,
        executor_id: &str,
        generation: u64,
        cause: LinkStallCause,
    ) -> StalledLinkAbandonment;
    fn shutdown_advertised_executor(
        &self,
        executor_id: &str,
        device_id: &str,
        generation: u64,
        reason: impl Into<String>,
    ) -> bool;
    fn begin_runner_shutdown(&self) -> bool;
}

impl ColocatedFleetExt for Fleet {
    fn shut_down_colocated_generation(&self, generation: u64, reason: &str) -> bool {
        self.shut_down_colocated_generation_observed(generation, reason, |id| {
            self.windows_publisher_facts_posted(id)
        })
    }

    fn abandon_stalled_colocated_link(
        &self,
        executor_id: &str,
        generation: u64,
        cause: LinkStallCause,
    ) -> StalledLinkAbandonment {
        self.abandon_stalled_colocated_link_observed(executor_id, generation, cause, |id| {
            self.windows_publisher_facts_posted(id)
        })
    }

    fn shutdown_advertised_executor(
        &self,
        executor_id: &str,
        device_id: &str,
        generation: u64,
        reason: impl Into<String>,
    ) -> bool {
        self.shutdown_advertised_executor_observed(
            executor_id,
            device_id,
            generation,
            reason,
            |id| self.windows_publisher_facts_posted(id),
        )
    }

    fn begin_runner_shutdown(&self) -> bool {
        self.begin_runner_shutdown_observed(|id| self.windows_publisher_facts_posted(id))
    }
}
