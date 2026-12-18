use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::config::pack::library::cache::{self, RefreshOutcome};
use crate::config::pack::library::git::GitPolicy;
use crate::config::pack::library::source::{self as library_source, CAIRN_LIBRARY_ID};
use crate::config::pack::library::{IndexEntry, LibrarySource, VerifiedIndex, MOVED_TO_LIBRARY};
use crate::config::pack::server_config::McpServerConfig;
use crate::config::pack::{self, ItemRuns, PackLock, PackSource, PackSourceKind};
use crate::orchestrator::Orchestrator;
use cairn_core_base::services::RealFileSystem;

#[cfg(feature = "test-utils")]
pub mod testing;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LibraryContext {
    pub sources: Vec<LibrarySource>,
    pub policy: GitPolicy,
}

impl LibraryContext {
    pub fn configured() -> Self {
        LibraryContext {
            sources: library_source::configured_sources(),
            policy: GitPolicy::production(),
        }
    }

    pub fn source_for_url(&self, url: &str) -> Option<&LibrarySource> {
        library_source::source_for_url(&self.sources, url)
    }
}

pub const REFRESH_TTL_MINUTES: i64 = 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackAuthority {
    Operator,
    Agent,
}

// WHY: The transport matches this phrase to return Forbidden for operator-only acts.
pub const OPERATOR_ONLY_PACK_ACT: &str = "changes what runs on this machine";

pub const ADD_SOURCE_REFUSAL: &str =
    "Adding library sources is not available. Third-party library \
     sources arrive in a later slice behind the operator-only 'Dangerously enable third-party \
     library sources' setting (tenet 1370); the Library reads only the bundled core and Cairn's \
     hosted library.";

pub fn source_key(payload: &serde_json::Value) -> Option<&'static str> {
    ["source", "url", "git"]
        .into_iter()
        .find(|key| payload.get(key).is_some())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeChange {
    pub kind: String,
    pub id: String,
    pub runs: ItemRuns,
    pub change: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<McpServerConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<McpServerConfig>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PendingUpdate {
    UpToDate,
    ContentOnly,
    NeedsReview(Vec<RuntimeChange>),
}

pub fn pending_update(config_dir: &Path, lock: &PackLock, entry: &IndexEntry) -> PendingUpdate {
    if lock.content_hash == entry.content_hash {
        return PendingUpdate::UpToDate;
    }
    let changes = runtime_changes(config_dir, lock, entry);
    if changes.is_empty() {
        PendingUpdate::ContentOnly
    } else {
        PendingUpdate::NeedsReview(changes)
    }
}

pub fn runtime_changes(
    config_dir: &Path,
    lock: &PackLock,
    entry: &IndexEntry,
) -> Vec<RuntimeChange> {
    let installed = installed_definitions(config_dir, &lock.id);
    let mut changes = Vec::new();
    for item in &entry.items {
        if !item.runs.is_runnable() || lock.is_removed(item.kind, &item.id) {
            continue;
        }
        let change = match lock.item(item.kind, &item.id) {
            Some(old) => match pack::installed_item_hash(config_dir, &lock.id, old) {
                Ok(pack::ContentHash::Present(hash)) if hash == item.hash => continue,
                _ => "changed",
            },
            None => "added",
        };
        changes.push(RuntimeChange {
            kind: item.kind.as_str().to_string(),
            id: item.id.clone(),
            runs: item.runs,
            change: change.to_string(),
            before: installed
                .get(&item.id)
                .cloned()
                .filter(|_| change == "changed"),
            after: item.definition.clone(),
        });
    }
    for old in &lock.items {
        if entry.item(old.kind, &old.id).is_some() {
            continue;
        }
        let before = installed.get(&old.id).cloned();
        let runs = ItemRuns::classify(old.kind, before.as_ref());
        if runs.is_runnable() {
            changes.push(RuntimeChange {
                kind: old.kind.as_str().to_string(),
                id: old.id.clone(),
                runs,
                change: "removed".to_string(),
                before,
                after: None,
            });
        }
    }
    changes
}

fn installed_definitions(config_dir: &Path, pack_id: &str) -> BTreeMap<String, McpServerConfig> {
    pack::mcp::parse_pack_mcp_file(&pack::lock::mcp_path(config_dir, pack_id))
        .map(|file| file.servers.into_iter().collect())
        .unwrap_or_default()
}

pub use cairn_packs::install::{snapshot_manifest, snapshot_root};

pub fn shipped_ids(config_dir: &Path) -> Option<Vec<String>> {
    pack::source_dir(config_dir).map(|root| {
        pack::discover_available_packs(&root)
            .into_iter()
            .map(|manifest| manifest.id)
            .collect()
    })
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceRefresh {
    pub id: String,
    pub label: String,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub applied: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub migrated: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub awaiting_review: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_updates: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RefreshReport {
    pub sources: Vec<SourceRefresh>,
}

pub fn refresh_library_sources(orch: &Orchestrator, force: bool) -> RefreshReport {
    let config_dir = &orch.config_dir;
    let mut report = RefreshReport::default();
    let mut changed = false;
    for source in &orch.library.sources {
        let mut refresh = SourceRefresh {
            id: source.id.clone(),
            label: source.label.clone(),
            ..Default::default()
        };
        let state = cache::read_state(config_dir, source);
        let recent = !force
            && state.last_error.is_none()
            && state
                .checked_at
                .as_deref()
                .and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok())
                .is_some_and(|at| {
                    chrono::Utc::now().signed_duration_since(at)
                        < chrono::Duration::minutes(REFRESH_TTL_MINUTES)
                });
        if recent {
            refresh.outcome = "recent".to_string();
            report.sources.push(refresh);
            continue;
        }
        changed = true;
        let verified = match cache::refresh_index(config_dir, source, orch.library.policy, force) {
            Ok(outcome) => {
                refresh.outcome = match outcome {
                    RefreshOutcome::Updated(_) => "updated",
                    RefreshOutcome::Unchanged(_) => "unchanged",
                }
                .to_string();
                Some(outcome.index().clone())
            }
            Err(error) => {
                log::warn!("Library source {} did not refresh: {error}", source.label);
                refresh.outcome = "failed".to_string();
                refresh.error = Some(error);
                None
            }
        };
        if let Some(verified) = verified {
            refresh.migrated = migrate_moved_packs(config_dir, source, &verified);
            apply_content_updates(orch, source, &verified, &mut refresh);
        }
        report.sources.push(refresh);
    }
    if changed {
        orch.emit_pack_registry_change();
    }
    report
}

fn apply_content_updates(
    orch: &Orchestrator,
    source: &LibrarySource,
    verified: &VerifiedIndex,
    refresh: &mut SourceRefresh,
) {
    for lock in pack::installed_packs(&orch.config_dir) {
        let from_here = lock.source.kind == PackSourceKind::Url
            && lock
                .source
                .url
                .as_deref()
                .is_some_and(|url| source.is_url(url));
        let Some(entry) = verified.entry(&lock.id).filter(|_| from_here) else {
            continue;
        };
        match pending_update(&orch.config_dir, &lock, entry) {
            PendingUpdate::UpToDate => {}
            PendingUpdate::NeedsReview(_) => refresh.awaiting_review.push(lock.id.clone()),
            PendingUpdate::ContentOnly => {
                match orch.resources().install_library_entry(
                    orch,
                    source,
                    verified,
                    &lock.id,
                    Some(&lock),
                ) {
                    Ok(_) => refresh.applied.push(lock.id.clone()),
                    Err(error) => {
                        log::warn!("Content update of pack `{}` failed: {error}", lock.id);
                        refresh.failed_updates.push(format!("{}: {error}", lock.id));
                    }
                }
            }
        }
    }
}

pub fn migrate_moved_packs(
    config_dir: &Path,
    source: &LibrarySource,
    verified: &VerifiedIndex,
) -> Vec<String> {
    if source.id != CAIRN_LIBRARY_ID {
        return Vec::new();
    }
    // WHY: Without a recorded bundle, a missing pack may simply not have synced yet.
    let Some(shipped) = shipped_ids(config_dir) else {
        return Vec::new();
    };
    let mut migrated = Vec::new();
    for mut lock in pack::installed_packs(config_dir) {
        if lock.source.kind != PackSourceKind::Bundled
            || !MOVED_TO_LIBRARY.contains(&lock.id.as_str())
            || shipped.contains(&lock.id)
        {
            continue;
        }
        let Some(entry) = verified.entry(&lock.id) else {
            continue;
        };
        lock.source = PackSource::library(
            source.url.clone(),
            source.git_ref.clone(),
            verified.index.source.commit.clone(),
            verified.signer.clone(),
            None,
            entry.format,
        );
        match pack::lock::rewrite_lock(&RealFileSystem, config_dir, &lock) {
            Ok(()) => migrated.push(lock.id.clone()),
            Err(error) => log::warn!("Failed to move pack `{}` to the library: {error}", lock.id),
        }
    }
    migrated
}
