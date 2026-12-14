//! Desktop updater installs, as the runner sees them.
//!
//! The desktop downloads and verifies an update, then asks the runner, with
//! the desktop operator credential, to install it. On macOS the runner hands
//! the verified payload to the rebuild actor's install mode, which stops the
//! runner and the desktop, swaps the bundle, and verifies the new runner and
//! the desktop's adoption of it exactly as a rebuild does (`docs/updater.md`).
//! This module holds the parts every platform reads: the request, its
//! validation, the install's outcome, and the migrations this install applied.

use cairn_db::storage::rebuilds as ledger;
pub use cairn_db::storage::rebuilds::MigrationRef;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use crate::orchestrator::Orchestrator;

/// The desktop's request to install an update the operator consented to.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateInstall {
    /// The verified payload, written by the desktop into
    /// `<home>/rebuilds/incoming/`.
    pub payload: PathBuf,
    pub version: String,
    pub channel: String,
    /// The migrations the manifest listed; `None` when it listed none.
    pub migrations: Option<Vec<MigrationRef>>,
    /// The pending migrations the prompt named.
    #[serde(default)]
    pub shown_pending: Vec<MigrationRef>,
}

fn numeric(part: &str) -> bool {
    !part.is_empty()
        && part.len() <= 9
        && part.bytes().all(|b| b.is_ascii_digit())
        && (part == "0" || !part.starts_with('0'))
}

/// `X.Y.Z` or `X.Y.Z-dev.N`, the only versions a desktop release carries.
pub fn is_desktop_version(version: &str) -> bool {
    let (core, pre) = match version.split_once('-') {
        Some((core, pre)) => (core, Some(pre)),
        None => (version, None),
    };
    let parts: Vec<&str> = core.split('.').collect();
    parts.len() == 3
        && parts.iter().all(|part| numeric(part))
        && pre.is_none_or(|pre| pre.strip_prefix("dev.").is_some_and(numeric))
}

fn identifier(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Refuse a request whose fields could not have come from a verified manifest
/// and the prompt that showed it. The payload's own checks belong to the
/// consumer, which owns the directory it must sit in.
pub fn validate_update_install(request: &UpdateInstall) -> Result<(), String> {
    if !is_desktop_version(&request.version) {
        return Err(format!(
            "refused: {:?} is not a desktop release version (X.Y.Z or X.Y.Z-dev.N)",
            request.version
        ));
    }
    match request.channel.as_str() {
        "stable" if request.version.contains('-') => {
            return Err(format!(
                "refused: the stable channel never installs the prerelease {}",
                request.version
            ))
        }
        "stable" | "dev" => {}
        other => return Err(format!("refused: unknown update channel {other:?}")),
    }
    let all = request
        .migrations
        .iter()
        .flatten()
        .chain(&request.shown_pending);
    for migration in all {
        if !identifier(&migration.version, 16) || !identifier(&migration.name, 200) {
            return Err(format!("refused: malformed migration {migration:?}"));
        }
    }
    if let Some(listed) = &request.migrations {
        if let Some(unlisted) = request
            .shown_pending
            .iter()
            .find(|shown| !listed.contains(shown))
        {
            return Err(format!(
                "refused: the prompt showed {}_{}, which the update does not list",
                unlisted.version, unlisted.name
            ));
        }
    }
    Ok(())
}

/// Hand a consented update to the rebuild actor's install mode. Returns the
/// install's ledger id (`cairn://rebuilds/<id>`).
pub async fn launch_update(orch: &Orchestrator, request: UpdateInstall) -> Result<String, String> {
    validate_update_install(&request)?;
    #[cfg(target_os = "macos")]
    {
        let consumer = crate::rebuilds::consumer::installed()
            .ok_or("this runner has no rebuild actor to install updates with")?;
        consumer.launch_update(orch, request).await
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = orch;
        Err("an update installs through the runner only on macOS".into())
    }
}

/// The newest updater install, as the desktop shows it after relaunching.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LastUpdateInstall {
    pub id: String,
    pub version: String,
    pub from_version: String,
    pub channel: String,
    /// `acting` until the actor is gone, then the journal's outcome.
    pub status: String,
    pub outcome: Option<String>,
    pub summary: Option<String>,
    pub last_phase: Option<String>,
    /// The actor's journal, which names every phase it ran.
    pub journal: PathBuf,
    pub recorded_at: i64,
    pub settled_at: Option<i64>,
    pub unshown_migrations: Option<Vec<MigrationRef>>,
}

pub async fn last_update_install(orch: &Orchestrator) -> Result<Option<LastUpdateInstall>, String> {
    let row = ledger::latest_update(&orch.db.local)
        .await
        .map_err(|error| error.to_string())?;
    Ok(row.and_then(|row| {
        let update = row.update.clone()?;
        let settled = update.settled.as_ref();
        Some(LastUpdateInstall {
            journal: orch
                .config_dir
                .join("rebuilds")
                .join(format!("{}.jsonl", row.id)),
            id: row.id,
            version: update.version.clone(),
            from_version: update.from_version.clone(),
            channel: update.channel.clone(),
            status: row.status,
            outcome: settled.map(|s| s.outcome.clone()).or(row.outcome),
            summary: settled.and_then(|s| s.summary.clone()).or(row.summary),
            last_phase: settled
                .and_then(|s| s.last_phase.clone())
                .or_else(|| row.phases.last().map(|phase| phase.name.clone())),
            recorded_at: update.recorded_at,
            settled_at: settled.map(|s| s.at),
            unshown_migrations: row.unshown_migrations,
        })
    }))
}

/// Every migration this install's database has applied.
pub async fn applied_migrations(orch: &Orchestrator) -> Result<Vec<MigrationRef>, String> {
    ledger::applied_migrations(&orch.db.local)
        .await
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn migration(version: &str) -> MigrationRef {
        MigrationRef {
            version: version.into(),
            name: format!("change_{version}"),
        }
    }

    fn request(version: &str, channel: &str) -> UpdateInstall {
        UpdateInstall {
            payload: "/home/rebuilds/incoming/x.app.tar.gz".into(),
            version: version.into(),
            channel: channel.into(),
            migrations: Some(vec![migration("0674"), migration("0675")]),
            shown_pending: vec![migration("0675")],
        }
    }

    #[test]
    fn only_release_and_dev_versions_on_their_channels_are_installed() {
        assert!(validate_update_install(&request("0.14.1", "stable")).is_ok());
        assert!(validate_update_install(&request("0.14.1-dev.4123", "dev")).is_ok());
        assert!(validate_update_install(&request("0.14.1", "dev")).is_ok());
        for (version, channel) in [
            ("0.14.1-dev.5", "stable"),
            ("0.14.1-rc.1", "dev"),
            ("0.14", "stable"),
            ("0.014.1", "stable"),
            ("0.14.1", "nightly"),
        ] {
            assert!(
                validate_update_install(&request(version, channel)).is_err(),
                "{version} on {channel}"
            );
        }
    }

    #[test]
    fn the_prompt_cannot_have_shown_a_migration_the_update_does_not_list() {
        let mut shown_unlisted = request("0.14.1", "stable");
        shown_unlisted.shown_pending.push(migration("0999"));
        assert!(validate_update_install(&shown_unlisted).is_err());
        let mut malformed = request("0.14.1", "stable");
        malformed.migrations = Some(vec![MigrationRef {
            version: "../x".into(),
            name: "n".into(),
        }]);
        assert!(validate_update_install(&malformed).is_err());
        let mut unlisted = request("0.14.1", "stable");
        unlisted.migrations = None;
        assert!(validate_update_install(&unlisted).is_ok());
    }
}
