use cairn_db::storage::rebuilds as ledger;
pub use cairn_db::storage::rebuilds::MigrationRef;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::OnceLock;

use crate::orchestrator::Orchestrator;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateInstall {
    pub payload: PathBuf,
    pub version: String,
    pub channel: String,
    pub migrations: Option<Vec<MigrationRef>>,
    #[serde(default)]
    pub shown_pending: Vec<MigrationRef>,
}

fn numeric(part: &str) -> bool {
    !part.is_empty()
        && part.len() <= 9
        && part.bytes().all(|b| b.is_ascii_digit())
        && (part == "0" || !part.starts_with('0'))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct DesktopVersion([u32; 4]);

pub fn desktop_version(version: &str) -> Option<DesktopVersion> {
    let number = |part: &str| numeric(part).then(|| part.parse::<u32>().ok()).flatten();
    let (core, build) = match version.split_once('-') {
        Some((core, pre)) => (core, number(pre.strip_prefix("dev.")?)?),
        None => (version, u32::MAX),
    };
    let mut parts = core.split('.').map(number);
    let version = [parts.next()??, parts.next()??, parts.next()??, build];
    parts.next().is_none().then_some(DesktopVersion(version))
}

pub fn is_desktop_version(version: &str) -> bool {
    desktop_version(version).is_some()
}

static RELEASE_TAG: OnceLock<Option<&'static str>> = OnceLock::new();

pub fn initialize_release_tag(tag: Option<&'static str>) {
    RELEASE_TAG.get_or_init(|| tag);
}

#[derive(Debug, Clone, Copy)]
pub struct RunningVersion<'a> {
    pub version: &'a str,
    // WHY: a self-built Cairn carries the last release's version over any commit, so only a build
    // the release pipeline stamped with its tag is known to contain that release's fixes.
    pub official: bool,
}

impl RunningVersion<'_> {
    pub fn has(&self, fixed: DesktopVersion) -> bool {
        self.official && desktop_version(self.version).is_some_and(|running| running >= fixed)
    }
}

pub fn running_version() -> RunningVersion<'static> {
    let version = env!("CARGO_PKG_VERSION");
    let tag = RELEASE_TAG.get().copied().flatten();
    RunningVersion {
        version,
        official: tag.and_then(|tag| tag.strip_prefix('v')) == Some(version),
    }
}

fn identifier(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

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

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LastUpdateInstall {
    pub id: String,
    pub version: String,
    pub from_version: String,
    pub channel: String,
    pub status: String,
    pub outcome: Option<String>,
    pub summary: Option<String>,
    pub last_phase: Option<String>,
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
    fn a_release_orders_after_its_dev_builds_and_before_the_next_ones() {
        let ordered = [
            "0.14.0",
            "0.14.1-dev.5",
            "0.14.1-dev.12",
            "0.14.1",
            "0.14.2-dev.3",
            "0.15.0",
        ];
        let versions: Vec<_> = ordered
            .map(|version| desktop_version(version).unwrap())
            .into();
        assert!(versions.is_sorted_by(|a, b| a < b));
        for refused in ["0.14", "0.14.1.2", "0.014.1", "0.14.1-rc.1", "v0.14.1", ""] {
            assert!(desktop_version(refused).is_none(), "{refused}");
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
