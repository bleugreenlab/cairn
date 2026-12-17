//! The desktop host reads its update channel straight from `settings.yaml` at
//! each check: the updater runs in the desktop, which never waits on the runner
//! to answer a settings read.
use cairn_common::update_channel::{UpdateChannel, UpdatesSettings};
use serde::Deserialize;
use std::path::Path;

#[derive(Default, Deserialize)]
struct UpdatesOnly {
    #[serde(default)]
    updates: Option<UpdatesSettings>,
}

/// The configured channel; a missing or malformed setting is `stable`.
pub fn load_update_channel(config_dir: &Path) -> UpdateChannel {
    std::fs::read_to_string(config_dir.join("settings.yaml"))
        .ok()
        .and_then(|source| serde_yaml::from_str::<UpdatesOnly>(&source).ok())
        .and_then(|settings| settings.updates)
        .map(|updates| updates.channel)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_channel_defaults_to_stable_and_reads_dev() {
        let home = tempfile::tempdir().unwrap();
        assert_eq!(load_update_channel(home.path()), UpdateChannel::Stable);
        for (source, expected) in [
            ("updates: {channel: dev}\n", UpdateChannel::Dev),
            (
                "updates: {channel: stable}\nvoice: nonsense\n",
                UpdateChannel::Stable,
            ),
            ("updates: {channel: nightly}\n", UpdateChannel::Stable),
            ("[invalid", UpdateChannel::Stable),
            ("logLevel: verbose\n", UpdateChannel::Stable),
        ] {
            std::fs::write(home.path().join("settings.yaml"), source).unwrap();
            assert_eq!(load_update_channel(home.path()), expected, "{source}");
        }
    }
}
