use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::process_identity::ProcessAnchor;
use cairn_core_base::db::DbState;
use cairn_core_base::object_plane::ObjectPlaneState;
use cairn_core_base::services::Services;
use cairn_db::storage::security_keys::SecurityKeyScope;
use futures_util::future::BoxFuture;
use std::path::Path;

pub trait ManagementHost: Send + Sync {
    fn fleet(&self) -> &crate::Fleet<()>;

    fn databases(&self) -> &DbState;

    fn config_dir(&self) -> &Path;

    fn services(&self) -> &Services;

    fn runner_device_id(&self) -> String;

    fn operator_scope(&self) -> Result<SecurityKeyScope, String>;

    fn object_plane(&self) -> &ObjectPlaneState;

    fn is_service_run(&self, run_id: &str) -> bool;

    fn process_anchor(&self, run_id: &str) -> Option<ProcessAnchor>;

    fn pinned_check_executors<'a>(
        &'a self,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<Vec<(String, String)>, String>>;

    #[allow(clippy::too_many_arguments)]
    fn decline_request_at_facts<'a>(
        &'a self,
        id: &'a str,
        revision: i64,
        facts_version: i64,
        reason: &'a str,
        principal: &'a PrincipalRef,
        appearance: &'a AppearanceSnapshot,
    ) -> BoxFuture<'a, Result<(), String>>;

    fn refresh_object_mirrors(&self);

    fn rotate_grant_signer(&self) -> Result<(), String>;

    fn apply_machine_services(&self, reason: &'static str);

    fn announce_machine_services(&self);
}
