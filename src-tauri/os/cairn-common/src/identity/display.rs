use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use super::{Address, AppearanceSnapshot, PrincipalRef};
use cairn_uri::{parse_uri, CairnResource};

pub const UNATTRIBUTED: &str = "Unattributed";

const ELIDE_ABOVE: usize = 12;
const ELIDE_TO: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrincipalDisplay {
    pub label: String,
    pub detail: String,
}

impl PrincipalDisplay {
    pub fn inline(&self) -> String {
        let stem = self.label.trim_end_matches('…');
        if !stem.is_empty() && self.detail.starts_with(stem) {
            self.detail.clone()
        } else {
            format!("{} ({})", self.label, self.detail)
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PrincipalAliases {
    device_names: HashMap<String, String>,
}

impl PrincipalAliases {
    pub fn with_device(mut self, device_id: impl Into<String>, name: impl Into<String>) -> Self {
        let name = name.into();
        if !name.trim().is_empty() {
            self.device_names.insert(device_id.into(), name);
        }
        self
    }

    pub fn display(
        &self,
        principal: Option<&PrincipalRef>,
        appearance: Option<&AppearanceSnapshot>,
    ) -> PrincipalDisplay {
        let Some(principal) = principal else {
            return PrincipalDisplay {
                label: UNATTRIBUTED.to_string(),
                detail: UNATTRIBUTED.to_string(),
            };
        };
        match principal {
            PrincipalRef::Human {
                issuer,
                subject,
                organization,
            } => PrincipalDisplay {
                label: subject.clone(),
                detail: match organization {
                    Some(organization) => format!("{subject} ({issuer}, {organization})"),
                    None => format!("{subject} ({issuer})"),
                },
            },
            PrincipalRef::Agent { node, .. } => PrincipalDisplay {
                label: agent_label(node).unwrap_or_else(|| node.clone()),
                detail: node.clone(),
            },
            PrincipalRef::Machine { device_id } => PrincipalDisplay {
                label: self
                    .device_names
                    .get(device_id)
                    .cloned()
                    .unwrap_or_else(|| elide(device_id)),
                detail: device_id.clone(),
            },
            PrincipalRef::External {
                provider,
                namespace,
                id,
            } => PrincipalDisplay {
                label: observed_alias(principal, appearance)
                    .unwrap_or_else(|| format!("{provider}:{id}")),
                detail: format!("{provider}:{namespace}/{id}"),
            },
        }
    }
}

impl PrincipalAliases {
    pub fn appearance_label(&self, appearance: &AppearanceSnapshot) -> String {
        let principal = self
            .display(Some(appearance.principal()), Some(appearance))
            .label;
        match &appearance.evidence().address {
            Address::Device { enrollment_id } => format!(
                "{principal} via {}",
                self.device_names
                    .get(enrollment_id)
                    .cloned()
                    .unwrap_or_else(|| elide(enrollment_id))
            ),
            _ => principal,
        }
    }
}

pub const DEVICE_NAME_MAX_CHARS: usize = 40;

const RESERVED_LEADING_WORDS: [&str; 10] = [
    "human",
    "agent",
    "machine",
    "external",
    "operator",
    "system",
    "route",
    "cairn",
    "unattributed",
    "peer",
];

pub fn validate_device_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.trim() != name {
        return Err("A device name cannot be empty or start or end with a space".into());
    }
    if name.chars().count() > DEVICE_NAME_MAX_CHARS {
        return Err(format!(
            "A device name is at most {DEVICE_NAME_MAX_CHARS} characters"
        ));
    }
    if let Some(refused) = name
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, ' ' | '-' | '_' | '.' | '\'')))
    {
        return Err(format!(
            "A device name uses letters, digits, spaces, and - _ . ' only; {refused:?} is not allowed"
        ));
    }
    if name.contains("  ") {
        return Err("A device name cannot contain consecutive spaces".into());
    }
    let mut words = name
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_lowercase);
    if words
        .next()
        .is_some_and(|first| RESERVED_LEADING_WORDS.contains(&first.as_str()))
    {
        return Err(
            "A device name cannot begin with a principal kind such as Machine or Agent".into(),
        );
    }
    if name
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|word| word.eq_ignore_ascii_case("via"))
    {
        return Err("A device name cannot contain the word \"via\"".into());
    }
    Ok(())
}

fn elide(id: &str) -> String {
    if id.chars().count() <= ELIDE_ABOVE {
        return id.to_string();
    }
    let head: String = id.chars().take(ELIDE_TO).collect();
    format!("{head}…")
}

fn observed_alias(
    principal: &PrincipalRef,
    appearance: Option<&AppearanceSnapshot>,
) -> Option<String> {
    let appearance = appearance?;
    if appearance.principal() != principal {
        return None;
    }
    let PrincipalRef::External { provider, id, .. } = principal else {
        return None;
    };
    match &appearance.evidence().address {
        Address::Channel {
            provider: observed_provider,
            sender,
            observed_alias,
            ..
        } if observed_provider == provider && sender == id => observed_alias
            .clone()
            .filter(|alias| !alias.trim().is_empty()),
        _ => None,
    }
}

fn agent_label(node: &str) -> Option<String> {
    // WHY: Use the shared URI grammar so attribution and resource labels identify the same thread.
    let home = cairn_uri::canonical_home(node);
    match cairn_uri::delegate_thread_descendant(parse_uri(&home)?).ok()? {
        CairnResource::Task {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } if let cairn_uri::NodeAddress::Thread { home } =
            cairn_uri::NodeAddress::new(number, exec_seq, &node_id) =>
        {
            Some(format!(
                "{}/{} / {task_name}",
                project.to_lowercase(),
                home.path()
            ))
        }
        CairnResource::Node {
            project,
            number,
            node_id,
            ..
        } => Some(format!("{}/{number} / {node_id}", project.to_lowercase())),
        CairnResource::Task {
            project,
            number,
            node_id,
            task_name,
            ..
        } => Some(format!(
            "{}/{number} / {node_id} / {task_name}",
            project.to_lowercase()
        )),
        delegated => cairn_uri::thread_home_path(&delegated)
            .map(|(project, home, _)| format!("{}/{}", project.to_lowercase(), home.path())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::{
        AppearanceEvidence, AppearanceTransport, VerificationMethod, VerificationRecord,
        VerificationStatus, VerificationStrength,
    };

    const DEVICE: &str = "77bcd7b1-b309-45c2-936b-df0fa904379c";

    fn aliases() -> PrincipalAliases {
        PrincipalAliases::default().with_device(DEVICE, "studio (macos)")
    }

    fn external() -> PrincipalRef {
        PrincipalRef::External {
            provider: "telegram".into(),
            namespace: "-100003".into(),
            id: "sender-9".into(),
        }
    }

    fn channel_appearance(alias: Option<&str>, sender: &str) -> AppearanceSnapshot {
        let verification = VerificationRecord::new(
            VerificationMethod::ChannelAllowlist,
            VerificationStatus::Verified,
            None,
            None,
            None,
            None,
            VerificationStrength::new("allowlisted").unwrap(),
            10,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::ChannelReply,
            Address::Channel {
                provider: "telegram".into(),
                conversation: "-100003".into(),
                sender: sender.into(),
                observed_alias: alias.map(str::to_owned),
            },
            verification,
            11,
            None,
        )
        .unwrap();
        AppearanceSnapshot::new(external(), evidence, Vec::new(), None).unwrap()
    }

    #[test]
    fn an_external_correspondent_uses_the_alias_its_channel_observed() {
        let named = aliases().display(
            Some(&external()),
            Some(&channel_appearance(Some("mitch"), "sender-9")),
        );
        assert_eq!(named.label, "mitch");
    }

    #[test]
    fn device_names_that_could_read_as_another_principal_are_refused() {
        for accepted in ["Tablet", "mitch's DC-1", "kitchen_pi 2"] {
            assert_eq!(validate_device_name(accepted), Ok(()), "{accepted}");
        }
        for refused in [
            "",
            " Tablet",
            "Machine studio",
            "agent-7",
            "Tablet via studio",
            "Tablet (VIA) x",
            "Tablet\u{202e}",
            "T\u{430}blet",
            "a  b",
            &"x".repeat(DEVICE_NAME_MAX_CHARS + 1),
        ] {
            assert!(validate_device_name(refused).is_err(), "{refused:?}");
        }
    }

    #[test]
    fn an_alias_observed_for_another_sender_is_not_borrowed() {
        let display = aliases().display(
            Some(&external()),
            Some(&channel_appearance(Some("someone-else"), "sender-11")),
        );
        assert_eq!(display.label, "telegram:sender-9");
    }
}
