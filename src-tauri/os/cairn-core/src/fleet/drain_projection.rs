use super::*;
use cairn_common::executor_protocol::DrainBlocker;

use cairn_fleet::drain_projection::AdmissionFenceToken;
pub(super) type DrainProjection = cairn_fleet::drain_projection::DrainProjection;

#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::runtime::AdmissionSendError;

pub trait DrainProjectionFleetExt {
    fn publish_drain_projection(&self, config: &FleetConfig);
    fn set_drain_initialization_error(&self, error: String);
    fn drain_initialization_error(&self) -> Option<String>;
    fn drain_projection_initialized(&self) -> bool;
    fn fence_admission(&self, executor_id: &str) -> AdmissionFenceToken;
    fn fence_admission_owned(
        &self,
        executor_id: &str,
        owner: String,
        reason: String,
    ) -> AdmissionFenceToken;
    fn fence_colocated_for_workspace_teardown(&self);
    fn lift_admission_fence(&self, token: &AdmissionFenceToken) -> bool;
    fn owned_drain_records(&self, executor_id: &str) -> Vec<cairn_config::drain::DrainRecord>;
    fn admission_fences(&self, executor_id: &str) -> Vec<DrainBlocker>;
    fn drain_blockers(&self, executor_id: &str) -> Vec<DrainBlocker>;
}

impl DrainProjectionFleetExt for Fleet {
    fn publish_drain_projection(&self, config: &FleetConfig) {
        self.observe_facts_change(cairn_fleet::host::FleetFactsChange::Drains);
        self.as_ref()
            .publish_drain_projection(config, || self.machine_facts_posted_all())
    }

    fn set_drain_initialization_error(&self, error: String) {
        self.as_ref()
            .set_drain_initialization_error(error, || self.machine_facts_posted_all())
    }

    fn drain_initialization_error(&self) -> Option<String> {
        self.as_ref().drain_initialization_error()
    }

    fn drain_projection_initialized(&self) -> bool {
        self.as_ref().drain_projection_initialized()
    }

    fn fence_admission(&self, executor_id: &str) -> AdmissionFenceToken {
        self.as_ref()
            .fence_admission(executor_id, || self.machine_facts_posted_all())
    }

    fn fence_admission_owned(
        &self,
        executor_id: &str,
        owner: String,
        reason: String,
    ) -> AdmissionFenceToken {
        self.as_ref()
            .fence_admission_owned(executor_id, owner, reason, || {
                self.machine_facts_posted_all()
            })
    }

    fn fence_colocated_for_workspace_teardown(&self) {
        self.as_ref()
            .fence_colocated_for_workspace_teardown(|| self.machine_facts_posted_all())
    }

    fn lift_admission_fence(&self, token: &AdmissionFenceToken) -> bool {
        self.as_ref()
            .lift_admission_fence(token, || self.machine_facts_posted_all())
    }

    fn owned_drain_records(&self, executor_id: &str) -> Vec<cairn_config::drain::DrainRecord> {
        self.as_ref().owned_drain_records(executor_id)
    }

    fn admission_fences(&self, executor_id: &str) -> Vec<DrainBlocker> {
        self.as_ref().admission_fences(executor_id)
    }

    fn drain_blockers(&self, executor_id: &str) -> Vec<DrainBlocker> {
        self.as_ref().drain_blockers(executor_id)
    }
}

#[doc(hidden)]
pub trait DrainProjectionFleetInternal {
    #[cfg(any(test, feature = "test-utils"))]
    fn send_new_admission(
        &self,
        selected: &SelectedExecutor,
        request: &CellRequest,
        resident: bool,
        message: ExecutorMessage,
    ) -> Result<(), Box<AdmissionSendError>>;
    fn with_committed_drain_records<R>(
        &self,
        read: impl FnOnce(&HashMap<String, Vec<cairn_config::drain::DrainRecord>>) -> R,
    ) -> R;
    fn stamp_drain_projection(&self, projection: &DrainProjection);
}

impl DrainProjectionFleetInternal for Fleet {
    #[cfg(any(test, feature = "test-utils"))]
    fn send_new_admission(
        &self,
        selected: &SelectedExecutor,
        request: &CellRequest,
        resident: bool,
        message: ExecutorMessage,
    ) -> Result<(), Box<AdmissionSendError>> {
        self.as_ref()
            .send_new_admission(selected, request, resident, message)
    }

    fn with_committed_drain_records<R>(
        &self,
        read: impl FnOnce(&HashMap<String, Vec<cairn_config::drain::DrainRecord>>) -> R,
    ) -> R {
        self.as_ref().with_committed_drain_records(read)
    }

    fn stamp_drain_projection(&self, projection: &DrainProjection) {
        self.as_ref().stamp_drain_projection(projection);
        self.machine_facts_posted_all();
    }
}
