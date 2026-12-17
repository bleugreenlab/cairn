use super::pin::ToolPin;

const CAIRN_RELEASES: &str = "https://github.com/bleugreenlab/cairn/releases/download";

pub const RELEASE_MARKER: &str = "cairn-release.json";

#[derive(Debug, Clone, Copy)]
pub enum Artifact {
    TarGzTree {
        manifest: &'static str,
    },
    Executable {
        file: fn(&str) -> &'static str,
    },
    TarGzExecutable {
        member: &'static str,
        file: fn(&str) -> &'static str,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToolLabel {
    pub name: &'static str,
    pub display_name: &'static str,
    pub publisher: &'static str,
}

pub struct ToolSpec {
    pub name: &'static str,
    pub display_name: &'static str,
    pub publisher: &'static str,
    pub integration: u32,
    pub embedded_pin: &'static str,
    pub supported_targets: &'static [&'static str],
    pub host_target: fn() -> Option<&'static str>,
    pub package_url: fn(&ToolPin, &str) -> String,
    pub asset_file_name: fn(&str) -> String,
    pub download_file_name: fn(&str, &str) -> String,
    pub check_tag: fn(&ToolPin) -> Result<(), String>,
    pub artifact: Artifact,
    pub probe_env: fn() -> Vec<(&'static str, &'static str)>,
    pub shim: bool,
}

impl ToolSpec {
    pub fn label(&self) -> ToolLabel {
        ToolLabel {
            name: self.name,
            display_name: self.display_name,
            publisher: self.publisher,
        }
    }

    pub fn embedded(&'static self) -> ToolPin {
        ToolPin::parse(self, self.embedded_pin).unwrap_or_else(|error| {
            panic!(
                "{}-pin.json is invalid ({error}); the managed:: tests assert it",
                self.name
            )
        })
    }

    pub fn release_tag(&self) -> String {
        format!("{}-integration-v{}", self.name, self.integration)
    }

    pub fn pin_file_name(&self) -> String {
        format!("{}-pin.json", self.name)
    }

    pub fn published_pin_url(&self) -> String {
        published_url(&self.release_tag(), &self.pin_file_name())
    }
}

pub fn published_url(tag: &str, file: &str) -> String {
    let base = std::env::var("CAIRN_RELEASE_BASE_URL")
        .ok()
        .map(|base| base.trim().trim_end_matches('/').to_string())
        .filter(|base| !base.is_empty())
        .unwrap_or_else(|| CAIRN_RELEASES.to_string());
    format!("{base}/{tag}/{file}")
}
