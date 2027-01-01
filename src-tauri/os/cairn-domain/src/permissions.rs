use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Fence {
    Deny,
    #[default]
    Ask,
    Allow,
}

impl Fence {
    pub fn widens(self, previous: Self) -> bool {
        matches!(
            (previous, self),
            (Self::Deny, Self::Ask | Self::Allow) | (Self::Ask, Self::Allow)
        )
    }

    pub const WIDENING_RULE: &'static str =
        "Only the operator can widen an agent's fence, network or MCP servers.";

    pub const WIDENING_REFUSAL: &'static str =
        "Only the operator can widen an agent's fence, network or MCP servers. Set them in Settings.";

    pub fn is_widening_refusal(error: &str) -> bool {
        error.starts_with(Self::WIDENING_RULE)
    }

    pub fn label(self) -> &'static str {
        match self {
            Fence::Deny => "deny",
            Fence::Ask => "ask",
            Fence::Allow => "allow",
        }
    }

    pub fn from_legacy(sandbox: Option<LegacySandbox>, on_escape: Option<LegacyOnEscape>) -> Self {
        match sandbox.unwrap_or_default() {
            LegacySandbox::Full => Fence::Allow,
            LegacySandbox::Worktree => match on_escape.unwrap_or_default() {
                LegacyOnEscape::Deny => Fence::Deny,
                LegacyOnEscape::Ask => Fence::Ask,
                LegacyOnEscape::Allow => Fence::Allow,
            },
        }
    }

    // WHY: these are the Claude CLI's permission-mode names, not Fence's vocabulary.
    pub fn to_legacy_permission_mode(self) -> &'static str {
        match self {
            Fence::Allow => "acceptEdits",
            Fence::Ask | Fence::Deny => "default",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AgentNetwork {
    #[default]
    Ambient,
    RelayOnly,
}

impl AgentNetwork {
    pub fn widens(self, previous: Self) -> bool {
        matches!((previous, self), (Self::RelayOnly, Self::Ambient))
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Ambient => "ambient",
            Self::RelayOnly => "relayOnly",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum McpReach {
    #[default]
    Every,
    Only(BTreeSet<String>),
}

impl McpReach {
    pub fn of(network: AgentNetwork, allowed: Option<&[String]>) -> Self {
        match (allowed, network) {
            (Some(allowed), _) => Self::Only(allowed.iter().cloned().collect()),
            (None, AgentNetwork::RelayOnly) => Self::Only(BTreeSet::new()),
            (None, AgentNetwork::Ambient) => Self::Every,
        }
    }

    pub fn is_every(&self) -> bool {
        matches!(self, Self::Every)
    }

    pub fn admits(&self, server: &str) -> bool {
        match self {
            Self::Every => true,
            Self::Only(allowed) => allowed.contains(server),
        }
    }

    pub fn widens(&self, previous: &Self) -> bool {
        match (previous, self) {
            (Self::Every, _) => false,
            (Self::Only(_), Self::Every) => true,
            (Self::Only(previous), Self::Only(next)) => !next.is_subset(previous),
        }
    }

    pub fn narrowest(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Every, reach) | (reach, Self::Every) => reach.clone(),
            (Self::Only(one), Self::Only(other)) => {
                Self::Only(one.intersection(other).cloned().collect())
            }
        }
    }

    pub fn label(&self) -> String {
        match self {
            Self::Every => "every MCP server".to_string(),
            Self::Only(allowed) if allowed.is_empty() => "no MCP server".to_string(),
            Self::Only(allowed) => {
                let names: Vec<_> = allowed.iter().map(|name| format!("`{name}`")).collect();
                format!("only the MCP servers {}", names.join(", "))
            }
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentReach {
    pub fence: Fence,
    pub network: AgentNetwork,
    #[serde(default, skip_serializing_if = "McpReach::is_every")]
    pub mcp_servers: McpReach,
}

impl AgentReach {
    pub const NARROWEST: Self = Self {
        fence: Fence::Deny,
        network: AgentNetwork::RelayOnly,
        mcp_servers: McpReach::Only(BTreeSet::new()),
    };

    pub const WIDEST: Self = Self {
        fence: Fence::Allow,
        network: AgentNetwork::Ambient,
        mcp_servers: McpReach::Every,
    };

    pub fn new(
        fence: Option<Fence>,
        network: Option<AgentNetwork>,
        allowed_mcp_servers: Option<&[String]>,
    ) -> Self {
        let network = network.unwrap_or_default();
        Self {
            fence: fence.unwrap_or_default(),
            network,
            mcp_servers: McpReach::of(network, allowed_mcp_servers),
        }
    }

    // WHY: the settings are independent, so narrowing one never pays for widening another.
    pub fn widens(&self, previous: &Self) -> bool {
        self.fence.widens(previous.fence)
            || self.network.widens(previous.network)
            || self.mcp_servers.widens(&previous.mcp_servers)
    }

    pub fn narrowest(&self, other: &Self) -> Self {
        Self {
            fence: if self.fence.widens(other.fence) {
                other.fence
            } else {
                self.fence
            },
            network: if self.network.widens(other.network) {
                other.network
            } else {
                self.network
            },
            mcp_servers: self.mcp_servers.narrowest(&other.mcp_servers),
        }
    }

    pub fn is_relay_only(&self) -> bool {
        self.network == AgentNetwork::RelayOnly
    }

    // WHY: only the sandbox confines a network, so a relay-only agent is sandboxed under every fence.
    pub fn is_sandboxed(&self) -> bool {
        self.fence != Fence::Allow || self.is_relay_only()
    }
}

impl From<Fence> for AgentReach {
    fn from(fence: Fence) -> Self {
        Self::new(Some(fence), None, None)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LegacySandbox {
    #[default]
    Worktree,
    Full,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LegacyOnEscape {
    #[default]
    Ask,
    Allow,
    Deny,
}

#[cfg(test)]
mod tests {
    use super::*;

    const FENCES: [Fence; 3] = [Fence::Deny, Fence::Ask, Fence::Allow];
    const NETWORKS: [AgentNetwork; 2] = [AgentNetwork::RelayOnly, AgentNetwork::Ambient];

    fn only(names: &[&str]) -> McpReach {
        McpReach::Only(names.iter().map(ToString::to_string).collect())
    }

    fn reaches() -> impl Iterator<Item = (usize, usize, u8, AgentReach)> {
        FENCES.into_iter().enumerate().flat_map(|(f, fence)| {
            NETWORKS
                .into_iter()
                .enumerate()
                .flat_map(move |(n, network)| {
                    [
                        (0b000, only(&[])),
                        (0b001, only(&["a"])),
                        (0b010, only(&["b"])),
                        (0b011, only(&["a", "b"])),
                        (0b111, McpReach::Every),
                    ]
                    .map(|(bits, mcp_servers)| {
                        let reach = AgentReach {
                            fence,
                            network,
                            mcp_servers,
                        };
                        (f, n, bits, reach)
                    })
                })
        })
    }

    #[test]
    fn a_reach_widens_when_either_setting_does_whatever_the_other_does() {
        for (f0, n0, m0, previous) in reaches() {
            for (f1, n1, m1, next) in reaches() {
                assert_eq!(
                    next.widens(&previous),
                    f1 > f0 || n1 > n0 || m1 & !m0 != 0,
                    "{previous:?} -> {next:?}"
                );
                let both = next.narrowest(&previous);
                assert_eq!(both, previous.narrowest(&next));
                assert!(!both.widens(&previous) && !both.widens(&next), "{both:?}");
            }
            assert!(!previous.widens(&AgentReach::WIDEST));
            assert!(!AgentReach::NARROWEST.widens(&previous));
        }
    }

    #[test]
    fn an_unstated_reach_is_ask_with_ambient_network() {
        let unstated = AgentReach::new(None, None, None);
        assert_eq!(unstated, AgentReach::default());
        assert_eq!(unstated.fence, Fence::Ask);
        assert!(!unstated.is_relay_only());
        assert!(AgentReach::new(None, Some(AgentNetwork::RelayOnly), None).is_relay_only());
    }

    #[test]
    fn an_absent_mcp_list_means_every_server_only_with_ambient_network() {
        let listed = ["a".to_string()];
        for (network, allowed, reach) in [
            (AgentNetwork::Ambient, None, McpReach::Every),
            (AgentNetwork::RelayOnly, None, only(&[])),
            (AgentNetwork::Ambient, Some(&[][..]), only(&[])),
            (AgentNetwork::RelayOnly, Some(&listed[..]), only(&["a"])),
        ] {
            assert_eq!(McpReach::of(network, allowed), reach);
            assert_eq!(
                ["a", "b"].map(|name| reach.admits(name)),
                [
                    reach.is_every() || allowed == Some(&listed[..]),
                    reach.is_every()
                ]
            );
        }
        let opened = AgentReach::new(None, Some(AgentNetwork::Ambient), None);
        let confined = AgentReach::new(None, Some(AgentNetwork::RelayOnly), None);
        assert!(opened.mcp_servers.widens(&confined.mcp_servers));
    }

    #[test]
    fn a_network_is_spelled_as_its_label() {
        for network in NETWORKS {
            assert_eq!(
                serde_json::to_value(network).unwrap(),
                serde_json::json!(network.label())
            );
        }
        serde_json::from_str::<AgentNetwork>("\"relay-only\"").unwrap_err();
    }

    #[test]
    fn legacy_mapping_collapses_to_fence() {
        assert_eq!(Fence::from_legacy(None, None), Fence::Ask);
        assert_eq!(
            Fence::from_legacy(Some(LegacySandbox::Worktree), Some(LegacyOnEscape::Deny)),
            Fence::Deny
        );
        assert_eq!(
            Fence::from_legacy(Some(LegacySandbox::Worktree), Some(LegacyOnEscape::Allow)),
            Fence::Allow
        );
        assert_eq!(
            Fence::from_legacy(Some(LegacySandbox::Full), Some(LegacyOnEscape::Deny)),
            Fence::Allow
        );
    }
}
