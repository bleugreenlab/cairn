use super::*;
use crate::project_source::ProjectConfigSource;
use std::path::Path;
use tempfile::TempDir;

mod approved_commands;
mod caches;
mod checks;
mod contribution;
mod landing;
mod loading;
mod mutation;
mod sections;
mod tiers;

fn live_repo_config() -> Option<String> {
    // WHY: the public mirror carries no .cairn/, so live-config tests skip there.
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../.cairn/config.yaml"),
    )
    .ok()
}

fn trusted(path: &Path) {
    crate::library::trust::set(path, "test", crate::library::ProjectTrust::Trusted);
}
