use serde::{Deserialize, Serialize};

// WHY: src-tauri/update-channels.json names the same tag; the desktop updater
// tests pin the two together.
pub const DEV_RELEASE_TAG: &str = "desktop-dev";

pub fn is_dev_version(version: &str) -> bool {
    version.contains("-dev.")
}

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdatesSettings {
    #[serde(default)]
    pub channel: UpdateChannel,
}
