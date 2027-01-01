use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use cairn_common::executor_protocol::ExecutorSelector;
use cairn_common::run_contract::{validate_run_pins, RUN_BATCH_CEILING_MS};

use crate::runs::batches::types::RunAdmission;

use super::params::{validate_params, Params};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDefinition {
    pub description: String,
    pub command: Option<String>,
    pub code: Option<String>,
    pub interpreter: Option<String>,
    #[serde(default)]
    pub params: Params,
    #[serde(default)]
    pub defaults: ToolDefaults,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDefaults {
    pub executor: Option<ExecutorSelector>,
    pub grants: Option<Vec<String>>,
    #[serde(
        default,
        deserialize_with = "cairn_common::duration::deserialize_timeout"
    )]
    pub timeout: Option<u32>,
    pub admission: Option<RunAdmission>,
    pub pinned_metrics: Option<Vec<String>>,
}

impl ToolDefinition {
    pub fn parse(mut fields: Map<String, Value>) -> Result<Self, String> {
        for key in ["params", "defaults"] {
            if fields.get(key).is_some_and(Value::is_null) {
                fields.remove(key);
            }
        }
        if let Some(Value::Object(defaults)) = fields.get_mut("defaults") {
            if defaults.get("admission").is_some_and(Value::is_null) {
                defaults.remove("admission");
            }
            if let Some(Value::Object(admission)) = defaults.get("admission") {
                if admission
                    .keys()
                    .any(|key| !cairn_common::run_admission::ADMISSION_KEYS.contains(&key.as_str()))
                {
                    return Err("unknown admission default field".into());
                }
            }
            let mut adjustments = Vec::new();
            let mut findings = Vec::new();
            cairn_common::run_admission::normalize_call_admission(
                defaults,
                &[],
                true,
                &mut adjustments,
                &mut findings,
            );
            if !findings.is_empty() {
                return Err(findings.join("; "));
            }
        }
        let mut definition: Self =
            serde_json::from_value(Value::Object(fields)).map_err(|error| error.to_string())?;
        definition.description = definition
            .description
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if definition.description.is_empty() || definition.description.len() > 240 {
            return Err("description must contain 1–240 bytes".into());
        }
        match (
            &definition.command,
            &definition.code,
            &mut definition.interpreter,
        ) {
            (Some(command), None, None) if !command.trim().is_empty() => {}
            (None, Some(code), Some(interpreter)) if !code.trim().is_empty() => {
                *interpreter =
                    cairn_common::run_contract::canonical_inline_interpreter(interpreter)
                        .ok_or("interpreter must be typescript, javascript, python, or matlab")?
                        .into();
            }
            _ => return Err("define either command or code plus interpreter".into()),
        }
        validate_params(&definition.params)?;
        if let Some(executor) = &definition.defaults.executor {
            if executor.containment.is_some()
                || !executor.page_call_programs.is_empty()
                || executor.requires_macos_nested_sandbox_write
            {
                return Err("tool executor defaults accept os and requiredToolchains only".into());
            }
            if let Some(name) = &executor.name {
                return Err(format!(
                    "defaults.executor never names a machine ({{name:\"{name}\"}}): every run of the tool would queue behind that one host. Omit it and let Cairn place each run, set {{os:\"...\"}} or requiredToolchains when the tool genuinely needs a platform, bind defaults.grants when it needs a granted host, or pass executor:{{name:\"{name}\"}} on a single call for host-specific debugging"
                ));
            }
            executor.validate()?;
        }
        if definition
            .defaults
            .timeout
            .is_some_and(|timeout| timeout == 0 || timeout > RUN_BATCH_CEILING_MS)
        {
            return Err(format!(
                "timeout must be between 1 and {RUN_BATCH_CEILING_MS} milliseconds"
            ));
        }
        if definition
            .defaults
            .grants
            .as_ref()
            .is_some_and(|grants| grants.iter().any(|grant| grant.trim().is_empty()))
        {
            return Err("grant labels may not be empty".into());
        }
        definition.defaults.pinned_metrics = validate_run_pins(
            definition.defaults.pinned_metrics.as_deref(),
            false,
            false,
            true,
            None,
        )?;
        Ok(definition)
    }

    pub fn patched(&self, edits: Map<String, Value>) -> Result<Self, String> {
        let Value::Object(mut fields) =
            serde_json::to_value(self).map_err(|error| error.to_string())?
        else {
            unreachable!("tool definitions serialize as objects");
        };
        for (key, value) in edits {
            match (key.as_str(), fields.get_mut(&key), value) {
                ("defaults", Some(Value::Object(current)), Value::Object(update)) => {
                    current.extend(update)
                }
                (_, _, value) => {
                    fields.insert(key, value);
                }
            }
        }
        Self::parse(fields)
    }
}
