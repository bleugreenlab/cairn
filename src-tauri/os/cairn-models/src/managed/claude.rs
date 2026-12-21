use std::path::Path;
use std::sync::OnceLock;

use super::pin::ToolPin;
use super::spec::{Artifact, ToolSpec};

pub const CLAUDE_INTEGRATION: u32 = 1;

const CLAUDE_RELEASES: &str = "https://downloads.claude.ai/claude-code-releases";

pub const CLAUDE_TARGETS: [&str; 8] = [
    "darwin-arm64",
    "darwin-x64",
    "linux-x64",
    "linux-arm64",
    "linux-x64-musl",
    "linux-arm64-musl",
    "win32-x64",
    "win32-arm64",
];

pub static CLAUDE: ToolSpec = ToolSpec {
    name: "claude",
    display_name: "Claude Code",
    publisher: "Anthropic",
    integration: CLAUDE_INTEGRATION,
    embedded_pin: include_str!("../../claude-pin.json"),
    supported_targets: &CLAUDE_TARGETS,
    host_target,
    package_url,
    asset_file_name,
    download_file_name,
    check_tag,
    artifact: Artifact::Executable {
        file: executable_name,
    },
    probe_env: hardening_env,
    // WHY: a forwarder on agent PATH would run claude without the launch env,
    // leaving its self-updater live.
    shim: false,
};

fn executable_name(target: &str) -> &'static str {
    if target.starts_with("win32-") {
        "claude.exe"
    } else {
        "claude"
    }
}

pub(super) fn contained_mode() -> bool {
    std::env::var_os("CAIRN_BENCH_CONTAINMENT").as_deref()
        == Some(std::ffi::OsStr::new("project-v1"))
}

pub(super) fn contained_release() -> Option<super::Resolved> {
    static RELEASE: OnceLock<Option<super::Resolved>> = OnceLock::new();
    RELEASE
        .get_or_init(|| {
            let pin = CLAUDE.embedded();
            let package = pin.package("linux-x64")?;
            let path = Path::new("/opt/cairn/runtime/claude");
            let metadata = path.symlink_metadata().ok()?;
            if !metadata.is_file()
                || metadata.len() != package.size
                || super::sha256_file(path).ok()? != package.sha256
            {
                return None;
            }
            Some(super::Resolved {
                path: path.into(),
                version: pin.version,
            })
        })
        .clone()
}

pub fn package_url(pin: &ToolPin, target: &str) -> String {
    format!(
        "{CLAUDE_RELEASES}/{}/{target}/{}",
        pin.version,
        executable_name(target)
    )
}

pub fn release_manifest_url(version: &str) -> String {
    format!("{CLAUDE_RELEASES}/{version}/manifest.json")
}

fn asset_file_name(target: &str) -> String {
    format!("{target}/{}", executable_name(target))
}

fn download_file_name(target: &str, version: &str) -> String {
    let extension = if target.starts_with("win32-") {
        ".exe"
    } else {
        ""
    };
    format!("claude-{target}-{version}{extension}")
}

fn check_tag(pin: &ToolPin) -> Result<(), String> {
    match &pin.tag {
        None => Ok(()),
        Some(tag) => Err(format!(
            "the pin's tag {tag:?} is not used: Anthropic's builds are addressed by version alone"
        )),
    }
}

fn hardening_env() -> Vec<(&'static str, &'static str)> {
    crate::session::claude::CLAUDE_HARDENING_ENV.to_vec()
}

pub fn host_target() -> Option<&'static str> {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        Some("darwin-arm64")
    } else if cfg!(all(target_os = "macos", target_arch = "x86_64")) {
        Some("darwin-x64")
    } else if cfg!(all(target_os = "windows", target_arch = "x86_64")) {
        Some("win32-x64")
    } else if cfg!(all(target_os = "windows", target_arch = "aarch64")) {
        Some("win32-arm64")
    } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Some(linux_target(false, host_is_musl()))
    } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
        Some(linux_target(true, host_is_musl()))
    } else {
        None
    }
}

fn linux_target(arm64: bool, musl: bool) -> &'static str {
    match (arm64, musl) {
        (false, false) => "linux-x64",
        (true, false) => "linux-arm64",
        (false, true) => "linux-x64-musl",
        (true, true) => "linux-arm64-musl",
    }
}

pub(super) fn host_is_musl() -> bool {
    static MUSL: OnceLock<bool> = OnceLock::new();
    *MUSL.get_or_init(|| {
        libc_is_musl(&|path| path.exists(), &|| {
            let output = cairn_common::spawn::command("ldd")
                .arg("/bin/ls")
                .stdin(std::process::Stdio::null())
                .output()
                .ok()?;
            let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
            text.push_str(&String::from_utf8_lossy(&output.stderr));
            Some(text)
        })
    })
}

fn libc_is_musl(exists: &dyn Fn(&Path) -> bool, ldd: &dyn Fn() -> Option<String>) -> bool {
    exists(Path::new("/lib/libc.musl-x86_64.so.1"))
        || exists(Path::new("/lib/libc.musl-aarch64.so.1"))
        || ldd().is_some_and(|output| output.contains("musl"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_build_url_is_always_anthropics_bucket_for_the_pinned_version() {
        let pin = CLAUDE.embedded();
        assert_eq!(
            package_url(&pin, "linux-x64"),
            format!(
                "https://downloads.claude.ai/claude-code-releases/{}/linux-x64/claude",
                pin.version
            )
        );
        assert_eq!(
            package_url(&pin, "win32-arm64"),
            format!(
                "https://downloads.claude.ai/claude-code-releases/{}/win32-arm64/claude.exe",
                pin.version
            )
        );
        assert_eq!(
            download_file_name("win32-x64", "2.1.311"),
            "claude-win32-x64-2.1.311.exe"
        );
        assert_eq!(
            download_file_name("darwin-arm64", "2.1.311"),
            "claude-darwin-arm64-2.1.311"
        );
    }

    #[test]
    fn the_claude_pin_is_published_beside_codexs() {
        std::env::remove_var("CAIRN_RELEASE_BASE_URL");
        assert_eq!(
            CLAUDE.published_pin_url(),
            "https://github.com/bleugreenlab/cairn/releases/download/claude-integration-v1/claude-pin.json"
        );
    }

    #[test]
    fn linux_picks_the_build_for_its_c_library() {
        let none = |_: &Path| false;
        let glibc = || Some("\tlinux-vdso.so.1\n\tlibc.so.6 => /lib64/libc.so.6\n".to_string());
        assert!(!libc_is_musl(&none, &glibc));
        assert!(!libc_is_musl(&none, &|| None));

        let alpine_loader = |path: &Path| path == Path::new("/lib/libc.musl-x86_64.so.1");
        assert!(libc_is_musl(&alpine_loader, &|| None));
        let arm_loader = |path: &Path| path == Path::new("/lib/libc.musl-aarch64.so.1");
        assert!(libc_is_musl(&arm_loader, &|| None));
        let musl_ldd = || Some("musl libc (x86_64)\nVersion 1.2.4\n".to_string());
        assert!(libc_is_musl(&none, &musl_ldd));

        assert_eq!(linux_target(false, false), "linux-x64");
        assert_eq!(linux_target(true, false), "linux-arm64");
        assert_eq!(linux_target(false, true), "linux-x64-musl");
        assert_eq!(linux_target(true, true), "linux-arm64-musl");
    }

    #[test]
    fn the_version_probe_runs_under_the_launch_hardening() {
        assert_eq!(
            (CLAUDE.probe_env)(),
            crate::session::claude::CLAUDE_HARDENING_ENV.to_vec()
        );
    }
}
