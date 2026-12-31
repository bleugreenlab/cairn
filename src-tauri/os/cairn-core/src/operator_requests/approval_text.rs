use cairn_common::remote_approval;
use cairn_common::requests::{
    ActorFacts, GrantFacts, ProjectPreferencesFacts, RequestKind, SettingsChangeFacts,
    SettingsValueChangeKind,
};
use cairn_common::secret_slot::{prompt_reason, SecretSlotBinding, SecretSlotSpec};
use serde::{Deserialize, Serialize};

pub(super) fn request(kind: RequestKind, facts: &ActorFacts) -> Result<String, String> {
    let text = match kind {
        RequestKind::FencedCommand => {
            let act = facts
                .fenced_command_facts()
                .map_err(|_| "This request's facts do not describe its command")?;
            let mut lines = vec![
                format!(
                    "Run a command on {} ({}) with the operator's access",
                    act.executor.name, act.executor.device_id
                ),
                format!("Commit: {}", act.commit.id),
                format!("Folder: {}", act.cwd),
                format!("Asked by: {}", act.node),
            ];
            if !act.interpreter.is_empty() {
                lines.push(format!("Runs with: {}", act.interpreter));
            }
            if let Some(declared) = &act.declaration {
                lines.push(format!("{}: {}", declared.label, declared.consequence));
            }
            lines.push(String::new());
            lines.push(act.command);
            lines.join("\n")
        }
        RequestKind::Rebuild => format!(
            "Rebuild Cairn at {}",
            facts
                .candidate_commit
                .as_deref()
                .ok_or("The rebuild facts name no candidate commit")?
        ),
        RequestKind::LiftDrain => {
            let drain = facts
                .drain
                .as_ref()
                .ok_or("The lift-drain facts name no drain")?;
            format!("Lift drain {} on {}", drain.drain_key, drain.executor_id)
        }
        RequestKind::UpstreamContribution => {
            if let Some(open) = &facts.upstream_contribution_open {
                format!(
                    "Open a pull request on {} as @{}\n\n{}",
                    open.upstream_full_name,
                    open.github_login,
                    pretty(open)?
                )
            } else {
                let act = facts
                    .upstream_contribution
                    .as_ref()
                    .ok_or("The contribution facts name no act")?;
                format!(
                    "Contribution to {} #{}: {}\n\n{}",
                    act.upstream_full_name,
                    act.pr_number,
                    act.act.as_str(),
                    pretty(act)?
                )
            }
        }
        RequestKind::Grant => {
            let grant = document::<GrantFacts>(facts)?;
            let mut lines = vec![
                format!(
                    "Grant {} to {} on {}",
                    grant.act.label, grant.act.project_key, grant.act.machine
                ),
                grant.act.lifetime_line(),
            ];
            lines.extend(grant.act.reach_lines());
            lines.join("\n")
        }
        RequestKind::SettingsChange => {
            let draft = document::<SettingsChangeFacts>(facts)?;
            let mut lines = vec![draft.summary];
            for change in draft.diff {
                let path = change.path.join(".");
                lines.push(match change.kind {
                    SettingsValueChangeKind::Added => format!("{path}: {} (new)", change.to),
                    SettingsValueChangeKind::Changed => {
                        format!("{path}: {} to {}", change.from, change.to)
                    }
                    SettingsValueChangeKind::Removed => {
                        format!("{path}: {} (removed)", change.from)
                    }
                });
            }
            lines.extend(draft.consequences);
            lines.join("\n")
        }
        RequestKind::ProjectPreferences => {
            let act = document::<ProjectPreferencesFacts>(facts)?.act;
            let body = if act.body.is_empty() {
                "(no preferences)"
            } else {
                &act.body
            };
            format!(
                "Change agent preferences for {} to:\n\n{body}",
                act.project_key
            )
        }
        RequestKind::CreateThread | RequestKind::SearchUpgrade | RequestKind::CreateBucket => {
            format!("Accept {}\n\n{}", kind.as_str(), pretty(&facts.document)?)
        }
        RequestKind::SecretSlot => {
            return Err("A secret is approved by supplying it, not by accepting its card".into())
        }
    };
    shown(&text)
}

pub(super) fn secret_slot(
    spec: &SecretSlotSpec,
    binding: &SecretSlotBinding,
    source_path: Option<&str>,
) -> Result<String, String> {
    let fields = spec
        .fields
        .iter()
        .map(|field| field.label.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    shown(&format!(
        "Approve: {}\nFields: {fields}\nUsed in: {}",
        prompt_reason(&spec.name, spec.fields.len(), binding, source_path),
        binding.scope.key()
    ))
}

fn shown(text: &str) -> Result<String, String> {
    let text = remote_approval::escape(text);
    remote_approval::check_text(&text).map_err(|error| error.to_string())?;
    Ok(text)
}

fn document<T: for<'de> Deserialize<'de>>(facts: &ActorFacts) -> Result<T, String> {
    T::deserialize(&facts.document)
        .map_err(|error| format!("The card's facts are unreadable: {error}"))
}

fn pretty(value: &impl Serialize) -> Result<String, String> {
    serde_json::to_string_pretty(value).map_err(|error| error.to_string())
}
