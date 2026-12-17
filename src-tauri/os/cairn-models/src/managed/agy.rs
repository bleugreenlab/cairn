use super::pin::ToolPin;
use super::spec::{Artifact, ToolSpec};

pub const AGY_INTEGRATION: u32 = 3;

const AGY_RELEASES: &str =
    "https://github.com/google-antigravity/antigravity-cli/releases/download";

pub const AGY_TARGETS: [&str; 6] = [
    "mac_arm64",
    "mac_x64",
    "linux_arm64",
    "linux_x64",
    "linux_arm64_musl",
    "linux_x64_musl",
];

const ARCHIVE_MEMBER: &str = "antigravity";

pub static AGY: ToolSpec = ToolSpec {
    name: "agy",
    display_name: "Antigravity",
    publisher: "Google",
    integration: AGY_INTEGRATION,
    embedded_pin: include_str!("../../agy-pin.json"),
    supported_targets: &AGY_TARGETS,
    host_target,
    package_url,
    asset_file_name: package_file_name,
    download_file_name,
    check_tag,
    artifact: Artifact::TarGzExecutable {
        member: ARCHIVE_MEMBER,
        file: executable_name,
    },
    probe_env: launch_env,
    // WHY: a forwarder on agent PATH would run agy without the launch env,
    // leaving its self-updater live.
    shim: false,
};

fn executable_name(_target: &str) -> &'static str {
    "agy"
}

fn launch_env() -> Vec<(&'static str, &'static str)> {
    crate::session::agy::AGY_LAUNCH_ENV.to_vec()
}

pub fn host_target() -> Option<&'static str> {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        Some("mac_arm64")
    } else if cfg!(all(target_os = "macos", target_arch = "x86_64")) {
        Some("mac_x64")
    } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
        Some(linux_target(true, super::claude::host_is_musl()))
    } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Some(linux_target(false, super::claude::host_is_musl()))
    } else {
        None
    }
}

fn linux_target(arm64: bool, musl: bool) -> &'static str {
    match (arm64, musl) {
        (true, false) => "linux_arm64",
        (false, false) => "linux_x64",
        (true, true) => "linux_arm64_musl",
        (false, true) => "linux_x64_musl",
    }
}

pub fn package_file_name(target: &str) -> String {
    format!("agy_cli_{target}.tar.gz")
}

fn download_file_name(target: &str, version: &str) -> String {
    format!("agy_cli_{target}-{version}.tar.gz")
}

pub fn package_url(pin: &ToolPin, target: &str) -> String {
    format!(
        "{AGY_RELEASES}/{}/{}",
        pin.version,
        package_file_name(target)
    )
}

fn check_tag(pin: &ToolPin) -> Result<(), String> {
    match &pin.tag {
        None => Ok(()),
        Some(tag) => Err(format!(
            "the pin's tag {tag:?} is not used: Google tags each release with its bare version"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_archive_url_is_always_googles_release_for_the_pinned_version() {
        let pin = AGY.embedded();
        assert_eq!(
            package_url(&pin, "mac_arm64"),
            format!(
                "https://github.com/google-antigravity/antigravity-cli/releases/download/{}/agy_cli_mac_arm64.tar.gz",
                pin.version
            )
        );
        assert_eq!(
            download_file_name("linux_x64_musl", "1.5.21"),
            "agy_cli_linux_x64_musl-1.5.21.tar.gz"
        );
    }

    #[test]
    fn the_agy_pin_is_published_beside_claudes_and_codexs() {
        std::env::remove_var("CAIRN_RELEASE_BASE_URL");
        assert_eq!(
            AGY.published_pin_url(),
            "https://github.com/bleugreenlab/cairn/releases/download/agy-integration-v3/agy-pin.json"
        );
    }

    #[test]
    fn linux_picks_the_archive_for_its_c_library() {
        assert_eq!(linux_target(false, false), "linux_x64");
        assert_eq!(linux_target(true, false), "linux_arm64");
        assert_eq!(linux_target(false, true), "linux_x64_musl");
        assert_eq!(linux_target(true, true), "linux_arm64_musl");
    }

    #[test]
    fn the_version_probe_runs_with_the_updater_disabled() {
        assert_eq!(
            (AGY.probe_env)(),
            vec![("AGY_CLI_DISABLE_AUTO_UPDATE", "true")]
        );
    }
}
