use crate::orchestrator::Orchestrator;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::process_identity::ProcessAnchor;
use cairn_core_base::db::DbState;
use cairn_core_base::object_plane::ObjectPlaneState;
use cairn_core_base::services::Services;
use cairn_db::storage::security_keys::SecurityKeyScope;
use cairn_fleet::management::ManagementHost;
use futures_util::future::BoxFuture;
use std::path::Path;

impl ManagementHost for Orchestrator {
    fn fleet(&self) -> &cairn_fleet::Fleet {
        &self.fleet
    }

    fn databases(&self) -> &DbState {
        &self.db
    }

    fn config_dir(&self) -> &Path {
        &self.config_dir
    }

    fn services(&self) -> &Services {
        &self.services
    }

    fn runner_device_id(&self) -> String {
        self.anon_device_manager.device_id()
    }

    fn operator_scope(&self) -> Result<SecurityKeyScope, String> {
        crate::security::local_verification::operator_scope(self)
    }

    fn object_plane(&self) -> &ObjectPlaneState {
        &self.object_plane
    }

    fn is_service_run(&self, run_id: &str) -> bool {
        self.project_services.runs.get(run_id).is_some()
    }

    fn process_anchor(&self, run_id: &str) -> Option<ProcessAnchor> {
        self.process_state
            .memory_diagnostic(run_id)
            .map(|(anchor, _)| anchor)
    }

    fn pinned_check_executors<'a>(
        &'a self,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<Vec<(String, String)>, String>> {
        Box::pin(async move {
            let declared = crate::projects::declared_checks(self, project_id).await?;
            Ok(declared
                .checks
                .into_iter()
                .filter_map(|(suite, check)| Some((suite, check.executor?.name?)))
                .collect())
        })
    }

    fn decline_request_at_facts<'a>(
        &'a self,
        id: &'a str,
        revision: i64,
        facts_version: i64,
        reason: &'a str,
        principal: &'a PrincipalRef,
        appearance: &'a AppearanceSnapshot,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            crate::operator_requests::decline_at_facts(
                self,
                id,
                revision,
                facts_version,
                reason,
                principal,
                appearance,
            )
            .await
            .map(drop)
        })
    }

    fn refresh_object_mirrors(&self) {
        self.refresh_object_mirror_assignments(None);
    }

    fn rotate_grant_signer(&self) -> Result<(), String> {
        self.object_grant_signer
            .rotate(&self.object_grant_issuer())
            .map(drop)
    }

    fn apply_machine_services(&self, reason: &'static str) {
        crate::project_services::supervisor::machine::spawn_apply(self, reason);
    }

    fn announce_machine_services(&self) {
        self.emit_machine_service_change();
    }
}
