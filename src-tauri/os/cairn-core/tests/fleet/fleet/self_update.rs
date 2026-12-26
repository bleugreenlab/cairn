pub(crate) mod tests;

use super::rollout::{NoticeKind, OwnerNotice, Resident, SelfUpdateDrain};
use super::FleetConfig;
use cairn_common::executor_protocol::{ResidencyHolder, ResidentNotice, ResidentProcessKind};
use cairn_common::identity::PrincipalRef;
use cairn_config::drain::{DrainOwner, RuntimeDrainKind};
pub(crate) use cairn_core::internal::fleet::self_update::*;
use cairn_core::internal::fleet::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;
use cairn_fleet::self_update::{apply_required_drains, holds_exact};
use std::collections::HashMap;
