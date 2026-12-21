use std::path::{Path, PathBuf};

pub const CLAUDE_PROFILES_DIR: &str = "claude-profiles";

pub const CLAUDE_TRANSCRIPTS_DIR: &str = "_transcripts";

pub const CLAUDE_API_KEY_HOME_DIR: &str = "claude-api-key";

pub const CLAUDE_PROJECTS_DIR: &str = "projects";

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
