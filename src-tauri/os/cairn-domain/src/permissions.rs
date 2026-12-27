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

    pub const WIDENING_RULE: &'static str = "Only the operator can widen an agent's fence.";

    pub const WIDENING_REFUSAL: &'static str =
        "Only the operator can widen an agent's fence. Set the fence in Settings.";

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
