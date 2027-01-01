use serde::{Deserialize, Serialize};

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
        "Only the operator can widen an agent's fence or network.";

    pub const WIDENING_REFUSAL: &'static str =
        "Only the operator can widen an agent's fence or network. Set them in Settings.";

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentReach {
    pub fence: Fence,
    pub network: AgentNetwork,
}

impl AgentReach {
    pub const NARROWEST: Self = Self {
        fence: Fence::Deny,
        network: AgentNetwork::RelayOnly,
    };

    pub const WIDEST: Self = Self {
        fence: Fence::Allow,
        network: AgentNetwork::Ambient,
    };

    pub fn new(fence: Option<Fence>, network: Option<AgentNetwork>) -> Self {
        Self {
            fence: fence.unwrap_or_default(),
            network: network.unwrap_or_default(),
        }
    }

    // WHY: the two settings are independent, so narrowing one never pays for widening the other.
    pub fn widens(self, previous: Self) -> bool {
        self.fence.widens(previous.fence) || self.network.widens(previous.network)
    }

    pub fn narrowest(self, other: Self) -> Self {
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
        }
    }

    pub fn is_relay_only(self) -> bool {
        self.network == AgentNetwork::RelayOnly
    }

    // WHY: only the sandbox confines a network, so a relay-only agent is sandboxed under every fence.
    pub fn is_sandboxed(self) -> bool {
        self.fence != Fence::Allow || self.is_relay_only()
    }
}

impl From<Fence> for AgentReach {
    fn from(fence: Fence) -> Self {
        Self::new(Some(fence), None)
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

    fn reaches() -> impl Iterator<Item = (usize, usize, AgentReach)> {
        FENCES.into_iter().enumerate().flat_map(|(f, fence)| {
            NETWORKS
                .into_iter()
                .enumerate()
                .map(move |(n, network)| (f, n, AgentReach { fence, network }))
        })
    }

    #[test]
    fn a_reach_widens_when_either_setting_does_whatever_the_other_does() {
        for (f0, n0, previous) in reaches() {
            for (f1, n1, next) in reaches() {
                assert_eq!(
                    next.widens(previous),
                    f1 > f0 || n1 > n0,
                    "{previous:?} -> {next:?}"
                );
                let both = next.narrowest(previous);
                assert_eq!(both, previous.narrowest(next));
                assert!(!both.widens(previous) && !both.widens(next), "{both:?}");
            }
            assert!(!previous.widens(AgentReach::WIDEST));
            assert!(!AgentReach::NARROWEST.widens(previous));
        }
    }

    #[test]
    fn an_unstated_reach_is_ask_with_ambient_network() {
        let unstated = AgentReach::new(None, None);
        assert_eq!(unstated, AgentReach::default());
        assert_eq!(unstated.fence, Fence::Ask);
        assert!(!unstated.is_relay_only());
        assert!(AgentReach::new(None, Some(AgentNetwork::RelayOnly)).is_relay_only());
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
