pub(crate) mod tests;

use super::{FleetConfig, RemoteExecutorConfig, RemoteExecutorDeclaration};
use cairn_common::executor_protocol::{ExecutorRuntimePolicy, RemotePlatform};
use cairn_config::drain::RemovalApplication;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_fleet::handle::*;
pub(crate) use cairn_fleet::management::*;
