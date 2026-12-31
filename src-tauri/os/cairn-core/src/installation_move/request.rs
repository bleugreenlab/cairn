use cairn_common::installation_move::{BoxOffer, MoveDirection, MoveTerms};
use serde::Deserialize;

use super::export::{self, NOT_QUIET};
use crate::orchestrator::Orchestrator;

// WHY: the caller names only the other machine. The move, this machine and the copy are read from the
// record here, so an approval cannot be asked for anything but the newest finished export.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApprovalRequest {
    target_name: String,
    target_home: String,
    offer: BoxOffer,
    ssh_host_key_fingerprints: Vec<String>,
    release_by_ms: i64,
}

impl ApprovalRequest {
    pub fn terms(self, orch: &Orchestrator) -> Result<MoveTerms, String> {
        if !orch.quiesce.is_moving() {
            return Err(NOT_QUIET.into());
        }
        let (move_id, snapshot) = export::newest(&orch.config_dir)?;
        Ok(MoveTerms {
            move_id,
            direction: MoveDirection::Outbound,
            target_name: self.target_name,
            target_home: self.target_home,
            source_machine: cairn_core_base::account::device::machine_device_name(),
            source_home: orch.config_dir.to_string_lossy().into_owned(),
            offer: self.offer,
            ssh_host_key_fingerprints: self.ssh_host_key_fingerprints,
            release_by_ms: self.release_by_ms,
            snapshot,
        })
    }
}
