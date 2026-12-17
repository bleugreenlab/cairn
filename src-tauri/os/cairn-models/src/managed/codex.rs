use super::pin::ToolPin;
use super::spec::{Artifact, ToolSpec};

pub const CODEX_INTEGRATION: u32 = 1;

const CODEX_RELEASES: &str = "https://github.com/openai/codex/releases/download";

pub const CODEX_TARGETS: [&str; 6] = [
    "aarch64-apple-darwin",
    "x86_64-apple-darwin",
    "aarch64-unknown-linux-musl",
    "x86_64-unknown-linux-musl",
    "aarch64-pc-windows-msvc",
    "x86_64-pc-windows-msvc",
];

pub static CODEX: ToolSpec = ToolSpec {
    name: "codex",
    display_name: "Codex",
    publisher: "OpenAI",
    integration: CODEX_INTEGRATION,
    embedded_pin: include_str!("../../codex-pin.json"),
    supported_targets: &CODEX_TARGETS,
    host_target,
    package_url,
    asset_file_name: package_file_name,
    download_file_name,
    check_tag,
    artifact: Artifact::TarGzTree {
        manifest: "codex-package.json",
    },
    probe_env: Vec::new,
    shim: true,
};

pub fn host_target() -> Option<&'static str> {
    let target = if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        CODEX_TARGETS[0]
    } else if cfg!(all(target_os = "macos", target_arch = "x86_64")) {
        CODEX_TARGETS[1]
    } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
        CODEX_TARGETS[2]
    } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        CODEX_TARGETS[3]
    } else if cfg!(all(target_os = "windows", target_arch = "aarch64")) {
        CODEX_TARGETS[4]
    } else if cfg!(all(target_os = "windows", target_arch = "x86_64")) {
        CODEX_TARGETS[5]
    } else {
        return None;
    };
    Some(target)
}

pub fn package_file_name(target: &str) -> String {
    format!("codex-package-{target}.tar.gz")
}

fn download_file_name(target: &str, version: &str) -> String {
    format!("codex-package-{target}-{version}.tar.gz")
}

pub fn package_url(pin: &ToolPin, target: &str) -> String {
    format!(
        "{CODEX_RELEASES}/rust-v{}/{}",
        pin.version,
        package_file_name(target)
    )
}

pub fn release_page_url(version: &str) -> String {
    format!("https://github.com/openai/codex/releases/tag/rust-v{version}")
}

fn check_tag(pin: &ToolPin) -> Result<(), String> {
    let expected = format!("rust-v{}", pin.version);
    match &pin.tag {
        Some(tag) if *tag == expected => Ok(()),
        other => Err(format!("the pin's tag {other:?} is not {expected}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_package_url_is_always_openais_release_for_the_pinned_version() {
        let pin = CODEX.embedded();
        assert_eq!(
            package_url(&pin, "aarch64-apple-darwin"),
            format!(
                "https://github.com/openai/codex/releases/download/rust-v{}/codex-package-aarch64-apple-darwin.tar.gz",
                pin.version
            )
        );
    }

    #[test]
    fn the_codex_pin_is_published_where_older_runners_follow_it() {
        std::env::remove_var("CAIRN_RELEASE_BASE_URL");
        assert_eq!(
            CODEX.published_pin_url(),
            "https://github.com/bleugreenlab/cairn/releases/download/codex-integration-v1/codex-pin.json"
        );
    }
}
