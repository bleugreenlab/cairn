//! Where the Claude CLI keeps the conversations Cairn's sessions write.
//!
//! Every Claude CLI Cairn launches runs in a home under the configuration root,
//! and the CLI keeps each conversation it records as
//! `<home>/projects/<mangled cwd>/<session id>.jsonl`, with an optional
//! `<session id>/` side directory beside it. Two homes hold those records:
//!
//! - managed accounts share one transcript store, `claude-profiles/_transcripts`,
//!   which each profile's `projects` links to, so a conversation resumes on
//!   whichever account routing picks;
//! - API-key launches run in `claude-api-key`, whose `projects/` is its own.
//!
//! A fork, a resume, and transcript retention all ask the same question of
//! both stores, so this module is the one answer to where they are.

use std::path::{Path, PathBuf};

/// The directory under the configuration root that holds managed account homes.
pub const CLAUDE_PROFILES_DIR: &str = "claude-profiles";

/// The transcript store every managed account home's `projects` links to,
/// beside the homes under [`CLAUDE_PROFILES_DIR`].
pub const CLAUDE_TRANSCRIPTS_DIR: &str = "_transcripts";

/// The home every API-key launch runs in, under the configuration root.
pub const CLAUDE_API_KEY_HOME_DIR: &str = "claude-api-key";

/// The directory inside a Claude CLI home that holds its project transcripts.
pub const CLAUDE_PROJECTS_DIR: &str = "projects";

/// Every directory under `config_root` that holds Claude CLI project
/// directories: the managed accounts' shared store, then the API-key home's.
pub fn claude_transcript_stores(config_root: &Path) -> [PathBuf; 2] {
    [
        config_root
            .join(CLAUDE_PROFILES_DIR)
            .join(CLAUDE_TRANSCRIPTS_DIR),
        config_root
            .join(CLAUDE_API_KEY_HOME_DIR)
            .join(CLAUDE_PROJECTS_DIR),
    ]
}
