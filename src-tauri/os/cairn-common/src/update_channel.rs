//! The desktop update channel: which published builds an install is offered.
//!
//! `stable` follows the public latest release. `dev` also follows accepted dev
//! releases of main, published as `X.Y.(Z+1)-dev.N` to a rolling prerelease
//! (`src-tauri/update-channels.json`). See `docs/updater.md`.

use serde::{Deserialize, Serialize};

/// The rolling prerelease every dev build is published to, beside its
/// manifest. `src-tauri/update-channels.json` names the same tag; the
/// desktop's updater tests pin the two together.
pub const DEV_RELEASE_TAG: &str = "desktop-dev";

/// Whether `version` is a dev build (`X.Y.Z-dev.N`).
pub fn is_dev_version(version: &str) -> bool {
    version.contains("-dev.")
}

/// The release tag that carries `version`'s assets: `vX.Y.Z` for a release,
/// the rolling dev prerelease for a dev build.
pub fn release_tag(version: &str) -> String {
    if is_dev_version(version) {
        DEV_RELEASE_TAG.to_string()
    } else {
        format!("v{version}")
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UpdateChannel {
    #[default]
    Stable,
    Dev,
}

impl UpdateChannel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stable => "stable",
            Self::Dev => "dev",
        }
    }
}

/// `updates:` in `settings.yaml`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdatesSettings {
    #[serde(default)]
    pub channel: UpdateChannel,
}
