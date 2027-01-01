use crate::{fleet::residency, orchestrator::Orchestrator};
use async_trait::async_trait;
use cairn_common::executor_protocol::{ResidencyHolder, ResidentRelayGrant};
use cairn_common::wire_vocabulary::ResidentRuntimeAsset;
use cairn_fleet::lease_residency::LeaseResidency;
use cairn_fleet::project_services::{declaration::NativeLaunch, host::LeaseLaunchHost};
use cairn_fleet::resident_relay::RegisteredAuthority;
use std::sync::Arc;
use std::time::Duration;

#[async_trait]
impl LeaseLaunchHost for Orchestrator {
    fn residency(&self) -> Arc<dyn LeaseResidency> {
        self.residency_ports().clone()
    }

    fn runner_callback_url(&self) -> String {
        residency::runner_callback_url(self)
    }

    fn collect_sdk_assets(&self, assets: &mut Vec<ResidentRuntimeAsset>) -> Result<(), String> {
        crate::runtime::collect_runtime_package(
            "sdk",
            std::path::Path::new("service/node_modules/@cairn/sdk"),
            assets,
        )
    }

    fn refuse_runner_credentials(&self, env: &[(String, String)]) -> Result<(), String> {
        cairn_fleet::residency::refuse_runner_credentials(self, env)
    }

    fn register_relay(
        &self,
        executor_id: &str,
        holder: &ResidencyHolder,
        key: &str,
        authority: RegisteredAuthority,
    ) -> ResidentRelayGrant {
        self.fleet
            .resident_relays()
            .register(executor_id, holder, key, authority)
            .grant
    }

    fn machines(&self) -> Vec<cairn_fleet::project_services::types::MachineView> {
        super::supervisor::machine::attached_machines(self)
    }

    async fn wait_for_first_colocated_attach(&self, timeout: Duration) {
        self.fleet.wait_for_first_colocated_attach(timeout).await;
    }

    async fn record_native_launch(&self, service_key: &str, machine: &str, native: &NativeLaunch) {
        super::launches::record(
            self,
            super::launches::MachineServiceLaunch::resident(service_key, machine, native),
        )
        .await;
    }
}
