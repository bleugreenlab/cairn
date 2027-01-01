use cairn_models::accounts::CredentialAccess;
use cairn_models::claude::feeds::ClaudeCredentialFeeds;

use super::Orchestrator;

impl Orchestrator {
    pub(crate) fn claude_feeds(&self) -> &ClaudeCredentialFeeds {
        &self.claude_feeds
    }

    pub(crate) fn claude_credential_rejected(&self, run_id: &str) {
        self.claude_feeds
            .rejected(self, self.subscriptions(), run_id);
    }

    pub(crate) fn claude_credential_acknowledged(&self, run_id: &str, generation: u64) {
        self.claude_feeds.acknowledged(run_id, generation);
    }

    pub(crate) fn sweep_claude_credentials(&self) {
        self.claude_feeds.sweep(self, self.subscriptions());
    }

    pub(crate) fn keep_codex_logins_alive(&self) {
        let renewed = self
            .subscriptions()
            .renew_codex_credentials(self, CredentialAccess::NoPrompt);
        if !renewed.is_empty() {
            log::info!("Kept idle Codex logins alive: {}", renewed.join(", "));
        }
    }

    pub(crate) fn claude_credentials_published(&self) {
        self.claude_feeds
            .published(self, self.subscriptions.clone());
    }

    pub(crate) fn migrate_claude_homes(&self) {
        self.claude_feeds.migrate_homes(self, self.subscriptions());
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn claude_feeds(orch: &Orchestrator) -> &ClaudeCredentialFeeds {
        orch.claude_feeds()
    }

    pub fn sweep_claude_credentials(orch: &Orchestrator) {
        orch.sweep_claude_credentials();
    }

    pub fn keep_codex_logins_alive(orch: &Orchestrator) {
        orch.keep_codex_logins_alive();
    }
}
