//! Archive reconstruction contracts that need the real file callback renderer.

mod classify;
mod durability;
mod offload;
mod roundtrip;
mod teardown;

use cairn_core::archival::testing::*;
use cairn_core::internal::storage::{DbResult, LocalDb, RowExt};
use cairn_core::models::Event;
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;
use std::process::Command;

async fn seed_chain(db: &LocalDb, repo_path: &str, with_task: bool) {
    cairn_core::archival::testing::seed_chain(db, repo_path, with_task).await;
    db.set_archived_file_renderer(crate::handlers::read::archived_file_renderer());
}

fn rendered(targets: &[(&str, &[u8])]) -> String {
    cairn_core::internal::storage::event_fixture::render_targets(
        crate::handlers::read::archived_file_renderer(),
        targets,
    )
}
