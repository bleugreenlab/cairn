use crate::auth::{CREDENTIAL_FILES, ENROLLED_CLIENT_DIR, SECRET_STORE_FILE};
use crate::claude_stores::{CLAUDE_API_KEY_HOME_DIR, CLAUDE_PROFILES_DIR};
use crate::paths::AGY_HOME_DIR;

const DATABASE: &str = "cairn.db";

pub use crate::auth::{PROVIDER_METADATA_FILE as PROVIDER_ACCOUNTS_FILE, PROVIDER_MIGRATION_FILE};

pub const LIVE_ENTRIES: [&str; 10] = [
    DATABASE,
    "cairn.db-wal",
    "cairn.db-log",
    "jj-stores",
    "archive",
    "bucket-blobs",
    "settings.yaml",
    PROVIDER_ACCOUNTS_FILE,
    SECRET_STORE_FILE,
    ".git",
];

pub const PROVIDER_HOMES: [&str; 5] = [
    AGY_HOME_DIR,
    "agy-profiles",
    CLAUDE_PROFILES_DIR,
    CLAUDE_API_KEY_HOME_DIR,
    "codex",
];

const MACHINE_STATE: [&str; 8] = [
    "state",
    "rebuilds",
    "agy-sessions",
    "jj-stores",
    "archive",
    "bucket-blobs",
    "backup-staging",
    "backup-state",
];

// WHY: compared without case, because a macOS home reads both spellings as one file.
pub fn holds_logins(name: &str) -> bool {
    let name = name.to_lowercase();
    let name = name.as_str();
    CREDENTIAL_FILES.contains(&name)
        || PROVIDER_HOMES.contains(&name)
        || name == ENROLLED_CLIENT_DIR
        // WHY: a store that a reset or restore set aside, and the database's side files, only add
        // to these names.
        || name.starts_with(SECRET_STORE_FILE)
        || name.starts_with(DATABASE)
}

pub fn never_in_a_checkout(name: &str) -> bool {
    holds_logins(name) || MACHINE_STATE.contains(&name.to_lowercase().as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn login_and_state_entries_are_recognized_in_any_case() {
        for name in [
            "MCP_auth_secret",
            "Secrets.Sealed",
            "secrets.sealed.replaced-1",
            "cairn.db-wal",
            "clients",
            "Codex",
            "credentials.yaml",
            "Provider-Accounts.yaml",
            "provider-migration.yaml",
        ] {
            assert!(holds_logins(name) && never_in_a_checkout(name), "{name}");
        }
        for name in ["state", "Rebuilds", "jj-stores"] {
            assert!(!holds_logins(name) && never_in_a_checkout(name), "{name}");
        }
        for name in ["settings.yaml", "agents", ".git", "AGENTS.md"] {
            assert!(!never_in_a_checkout(name), "{name}");
        }
    }
}
