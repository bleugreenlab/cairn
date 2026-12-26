use cairn_common::executor_protocol::{ExecutorMessage, RepositoryIdentity};
use cairn_common::identity::PrincipalRef;

use crate::orchestrator::Orchestrator;

impl Orchestrator {
    pub fn replicate_object_commit(&self, repository: &RepositoryIdentity, commit: &str) {
        self.residency_ports()
            .replicate_object_commit(repository, commit);
    }

    pub fn inspect_executors(
        &self,
        captured_at_unix_ms: u64,
    ) -> Vec<cairn_common::executor_protocol::ExecutorInspection> {
        let mut inspections = self.fleet.inspect_executors(captured_at_unix_ms);
        self.fleet
            .inspect_object_mirrors(&self.object_plane, &mut inspections);
        inspections
    }

    #[doc(hidden)]
    pub fn object_grant_issuer(&self) -> PrincipalRef {
        PrincipalRef::Machine {
            device_id: self.anon_device_manager.device_id(),
        }
    }

    pub fn handle_object_mirror_message(
        &self,
        executor_id: &str,
        generation: u64,
        message: &ExecutorMessage,
    ) -> bool {
        self.fleet.handle_object_message(
            &self.object_plane,
            executor_id,
            generation,
            message,
            |repository, commit| self.replicate_object_commit(repository, commit),
        )
    }

    pub fn refresh_object_mirror_assignments(&self, only: Option<(&str, u64)>) {
        self.fleet
            .refresh_object_mirror_assignments(&self.object_plane, only, || {
                match self.object_grant_signer.keys(&self.object_grant_issuer()) {
                    Ok(keys) => Some(keys),
                    Err(error) => {
                        log::warn!("Object mirror signing is unavailable: {error}");
                        None
                    }
                }
            });
    }
}
