use serde::Deserialize;
use std::path::Path;

use super::load::{
    parse_project_config_root, source_config_path, untrusted_checkout, ProjectConfigError,
};
use super::schema::MaterializationSettings;
use crate::models::PopulateConfig;
use crate::project_source::ProjectConfigSource;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ExecutionProjectPolicy {
    pub setup_commands: Vec<String>,
    pub populate: PopulateConfig,
    pub requires: Vec<cairn_common::executor_protocol::ProjectCapability>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExecutionPolicySection {
    #[serde(default)]
    setup_commands: Option<Vec<String>>,
    #[serde(default)]
    materialization: Option<MaterializationSettings>,
    #[serde(default)]
    requires: Option<Vec<String>>,
}

pub fn load_execution_project_policy(
    source: &ProjectConfigSource<'_>,
) -> Result<ExecutionProjectPolicy, String> {
    let path = source_config_path(source);
    let bytes = crate::project_source::resolve(source, crate::project_source::Revision::Live)
        .map_err(|error| {
            ProjectConfigError::Read {
                path: path.clone(),
                source: error.to_string(),
            }
            .to_string()
        })?
        .bytes;
    load_execution_project_policy_bytes(source, bytes.as_deref())
}

pub fn load_execution_project_policy_bytes(
    source: &ProjectConfigSource<'_>,
    bytes: Option<&[u8]>,
) -> Result<ExecutionProjectPolicy, String> {
    let Some(bytes) = bytes else {
        return Ok(ExecutionProjectPolicy::default());
    };
    let mut policy = execution_project_policy_from(&source_config_path(source), bytes)?;
    if let Some(checkout) = untrusted_checkout(source).filter(|_| !policy.setup_commands.is_empty())
    {
        log::debug!(
            "{}",
            crate::library::untrusted_config_reason(checkout, "Its setup commands")
        );
        policy.setup_commands.clear();
    }
    Ok(policy)
}

pub(super) fn execution_project_policy_from(
    path: &Path,
    bytes: &[u8],
) -> Result<ExecutionProjectPolicy, String> {
    let (_, root) = parse_project_config_root(path, bytes).map_err(|error| error.to_string())?;
    let section = match root {
        serde_yaml::Value::Null => ExecutionPolicySection::default(),
        root => serde_yaml::from_value::<ExecutionPolicySection>(root).map_err(|error| {
            ProjectConfigError::Parse {
                path: path.to_path_buf(),
                source: error.to_string(),
            }
            .to_string()
        })?,
    };
    Ok(ExecutionProjectPolicy {
        setup_commands: section.setup_commands.unwrap_or_default(),
        populate: section.materialization.unwrap_or_default().populate,
        requires: section
            .requires
            .unwrap_or_default()
            .iter()
            .filter_map(|name| cairn_common::executor_protocol::ProjectCapability::parse(name))
            .collect(),
    })
}

pub fn load_setup_commands(source: &ProjectConfigSource<'_>) -> Result<Vec<String>, String> {
    load_execution_project_policy(source).map(|policy| policy.setup_commands)
}
