pub(crate) mod tests;

use super::Fleet;
use base64::Engine as _;
use cairn_common::executor_protocol::{
    BlobServing, ExecutorMessage, GitObjectFormat, ObjectServeOutcome, RepositoryIdentity,
    EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use cairn_common::identity::PrincipalRef;
use cairn_common::object_grant::{ObjectGrantRefusal, ALG_ED25519};
use cairn_config::fleet::{FleetConfig, ObjectMirrorSettings};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_fleet::object_link::{Mirror, MirrorOptIn, Replication};
use cairn_fleet::unix_time_ms;
use std::collections::{BTreeMap, HashMap};
