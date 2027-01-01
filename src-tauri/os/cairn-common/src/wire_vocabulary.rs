use serde::{Deserialize, Serialize};

pub const EXECUTOR_RUNNER_URL_ENV: &str = "CAIRN_EXECUTOR_RUNNER_URL";
pub const EXECUTOR_AUTH_TOKEN_ENV: &str = "CAIRN_MCP_AUTH_TOKEN";
pub const EXECUTOR_CAIRN_HOME_ENV: &str = "CAIRN_HOME";
pub const EXECUTOR_ID_ENV: &str = "CAIRN_EXECUTOR_ID";
pub const EXECUTOR_DEVICE_ID_ENV: &str = "CAIRN_EXECUTOR_DEVICE_ID";
pub const EXECUTOR_DISPLAY_NAME_ENV: &str = "CAIRN_EXECUTOR_DISPLAY_NAME";
pub const EXECUTOR_NAME_ENV: &str = "CAIRN_EXECUTOR_NAME";
pub const BATCH_PROGRESS_ENV: &str = "CAIRN_BATCH_PROGRESS";
pub const EXECUTOR_PROJECTS_ENV: &str = "CAIRN_EXECUTOR_PROJECTS";
pub const EXECUTOR_ENROLLMENT_TOKEN_ENV: &str = "CAIRN_EXECUTOR_ENROLLMENT_TOKEN";
pub const EXECUTOR_RUNNER_DEVICE_ID_ENV: &str = "CAIRN_EXECUTOR_RUNNER_DEVICE_ID";
pub const EXECUTOR_SUPERVISION_NONCE_ENV: &str = "CAIRN_EXECUTOR_SUPERVISION_NONCE";

// WHY: The box reports these about itself. They catch the wrong disk or an old system booting, and
// prove nothing about whether its software was modified.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BoxSetupAttestation {
    pub setup_id: String,
    pub measured_digest: String,
    pub system_disk_serial: String,
    pub role: crate::operator_act::CairnosRole,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ProcessSandboxMode {
    #[default]
    Unconfined,
    Confined,
    ReadOnlyCheckout,
    CredentialFloor,
    BranchCode,
    PageCall,
    OperatorUnsandboxed,
    // WHY: Retired and refused, kept so an older runner's preview work still decodes.
    Preview,
}

impl ProcessSandboxMode {
    pub const fn applies_fence(self) -> bool {
        match self {
            Self::Confined | Self::ReadOnlyCheckout | Self::PageCall | Self::Preview => true,
            Self::Unconfined
            | Self::CredentialFloor
            | Self::BranchCode
            | Self::OperatorUnsandboxed => false,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ProfileRefusalSignature {
    CannotRunWhileSandboxed,
    InvokedFromSandboxedProcess,
    NotPermittedFromSandbox,
    NestedSandboxApply,
    SetuidExec,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProfileRefusal {
    pub signature: ProfileRefusalSignature,
    pub line: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "scope", content = "path", rename_all = "camelCase")]
pub enum SandboxDenial {
    Path(String),
    Command,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SandboxDenialEvidence {
    pub denial: SandboxDenial,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    pub command: String,
    pub stream_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OperatorEnvironment {
    pub source: String,
    #[serde(default)]
    pub names: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum CommandCgroupEvidence {
    Available {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        controllers: Vec<String>,
    },
    Unavailable {
        reason: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        controllers: Vec<String>,
    },
}

impl CommandCgroupEvidence {
    pub fn describe(&self) -> String {
        let offered = |controllers: &[String]| {
            if controllers.is_empty() {
                String::new()
            } else {
                format!(" (unit offers {})", controllers.join(", "))
            }
        };
        match self {
            Self::Available { controllers } => format!(
                "one per command and resident: exact memory peak, own OOM count, whole-tree kill{}",
                offered(controllers)
            ),
            Self::Unavailable {
                reason,
                controllers,
            } => format!(
                "unavailable: {reason}; process sampling and signals are used{}",
                offered(controllers)
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ServiceBounds {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_max_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_max_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tasks_max: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watchdog_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_memory_bytes: Option<u64>,
}

impl ServiceBounds {
    pub fn is_empty(&self) -> bool {
        self.memory_max_bytes.is_none()
            && self.swap_max_bytes.is_none()
            && self.tasks_max.is_none()
            && self.watchdog_secs.is_none()
    }

    pub fn describe(&self) -> String {
        const GIB: f64 = (1u64 << 30) as f64;
        let mut parts = Vec::new();
        if let Some(max) = self.memory_max_bytes {
            let mut memory = format!("memory {:.2} GiB", max as f64 / GIB);
            if let Some(host) = self.host_memory_bytes {
                memory.push_str(&format!(" of {:.1} GiB", host as f64 / GIB));
            }
            match self.swap_max_bytes {
                Some(0) => memory.push_str(" (swap 0)"),
                Some(swap) => memory.push_str(&format!(" (swap {:.2} GiB)", swap as f64 / GIB)),
                None => {}
            }
            parts.push(memory);
        }
        if let Some(tasks) = self.tasks_max {
            parts.push(format!("tasks {tasks}"));
        }
        if let Some(secs) = self.watchdog_secs {
            parts.push(format!("watchdog {secs} s"));
        }
        parts.join(", ")
    }
}

pub fn describe_executor_bound(os: &str, bounds: Option<&ServiceBounds>) -> String {
    match bounds {
        Some(bounds) if !bounds.is_empty() => bounds.describe(),
        _ if os.eq_ignore_ascii_case("macos") => {
            "no service-level bound: launchd has no memory accounting; admission is the only bound"
                .to_string()
        }
        _ if os.eq_ignore_ascii_case("windows") => {
            "no service-level bound; admission only".to_string()
        }
        _ => "no unit bound (unbounded install or not under systemd)".to_string(),
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "camelCase")]
pub enum CellPriority {
    ReviewCheck,
    WriteCheck,
    AgentInteractive,
}

#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ResidentRelayId(pub String);

impl std::fmt::Debug for ResidentRelayId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ResidentRelayId(<redacted>)")
    }
}

impl ResidentRelayId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

pub const MAX_RESIDENT_RUNTIME_ASSET_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_RESIDENT_RUNTIME_ASSETS_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_RESIDENT_RUNTIME_ASSETS: usize = 256;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ResidentRuntimeAsset {
    pub path: String,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CellAdmissionKind {
    #[default]
    Command,
    Residency,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub enum MeasurementGap {
    UnsupportedPlatform,
    SamplingFailed,
    PermissionDenied,
    NotSampled,
    BuildVolumeAbsent,
}

impl MeasurementGap {
    pub fn describe(self) -> &'static str {
        match self {
            Self::UnsupportedPlatform => "this platform has no reading",
            Self::SamplingFailed => "sampling failed",
            Self::PermissionDenied => "permission denied",
            Self::NotSampled => "not sampled yet",
            Self::BuildVolumeAbsent => "the build volume is not mounted",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MeasurementReading<T> {
    Measured {
        value: T,
    },
    Unavailable {
        reason: MeasurementGap,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub struct Measurement<T> {
    pub measured_at_unix_ms: u64,
    pub reading: MeasurementReading<T>,
}

impl<T> Default for Measurement<T> {
    fn default() -> Self {
        Self {
            measured_at_unix_ms: 0,
            reading: MeasurementReading::Unavailable {
                reason: MeasurementGap::NotSampled,
                detail: None,
            },
        }
    }
}

impl<T> Measurement<T> {
    pub fn measured(measured_at_unix_ms: u64, value: T) -> Self {
        Self {
            measured_at_unix_ms,
            reading: MeasurementReading::Measured { value },
        }
    }

    pub fn unavailable(measured_at_unix_ms: u64, reason: MeasurementGap) -> Self {
        Self {
            measured_at_unix_ms,
            reading: MeasurementReading::Unavailable {
                reason,
                detail: None,
            },
        }
    }

    pub fn unavailable_with(
        measured_at_unix_ms: u64,
        reason: MeasurementGap,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            measured_at_unix_ms,
            reading: MeasurementReading::Unavailable {
                reason,
                detail: Some(detail.into()),
            },
        }
    }

    pub fn value(&self) -> Option<&T> {
        match &self.reading {
            MeasurementReading::Measured { value } => Some(value),
            MeasurementReading::Unavailable { .. } => None,
        }
    }

    pub fn gap(&self) -> Option<MeasurementGap> {
        match &self.reading {
            MeasurementReading::Measured { .. } => None,
            MeasurementReading::Unavailable { reason, .. } => Some(*reason),
        }
    }

    pub fn age_ms(&self, now_unix_ms: u64) -> u64 {
        now_unix_ms.saturating_sub(self.measured_at_unix_ms)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
pub enum PrepareStep {
    Source,
    Image,
    Runtime,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(
    tag = "cause",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CommandStop {
    Silent {
        quiet_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_output_unix_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cpu_ms_in_window: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_io_bytes_in_window: Option<u64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        tree: Vec<StoppedProcess>,
    },
    Cancelled,
    ExecutorStopping {
        reason: String,
    },
    OomKilled {
        pid: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rss_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        machine_total_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        process_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bound_bytes: Option<u64>,
        // WHY: the command's own cgroup counted the kill but no census saw the process, so `pid`
        // is the command's leader and not the victim.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        victim_unidentified: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StoppedProcess {
    pub pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wchan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_io_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TeardownSignal {
    #[serde(rename = "SIGTERM")]
    Term,
    #[serde(rename = "SIGKILL")]
    Kill,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandTeardown {
    pub at_unix_ms: u64,
    pub grace_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub signals: Vec<TeardownSignal>,
    pub exited_within_grace: bool,
    pub tree_confirmed_gone: bool,
}

pub const EXECUTOR_PLATFORMS: [&str; 3] = ["linux", "macos", "windows"];

pub const EXECUTOR_ARCHES: [&str; 2] = ["x86_64", "aarch64"];

pub const QUALIFIED_PLATFORMS: [&str; 4] = [
    "linux/x86_64",
    "linux/aarch64",
    "macos/aarch64",
    "windows/x86_64",
];

pub fn canonical_arch(arch: &str) -> Option<&'static str> {
    match arch.trim().to_ascii_lowercase().as_str() {
        "x86_64" | "amd64" | "x64" => Some("x86_64"),
        "aarch64" | "arm64" => Some("aarch64"),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlatformSpec<'a> {
    pub os: &'a str,
    pub arch: Option<&'a str>,
}

impl<'a> PlatformSpec<'a> {
    pub fn of(entry: &'a str) -> Self {
        match entry.split_once('/') {
            Some((os, arch)) => Self {
                os,
                arch: Some(arch),
            },
            None => Self {
                os: entry,
                arch: None,
            },
        }
    }

    pub fn admits(self, os: &str, arch: Option<&str>) -> bool {
        self.os.eq_ignore_ascii_case(os)
            && self
                .arch
                .is_none_or(|wanted| arch.is_some_and(|arch| wanted.eq_ignore_ascii_case(arch)))
    }

    pub fn covers(self, other: PlatformSpec<'_>) -> bool {
        self.admits(other.os, other.arch)
    }

    pub fn intersect(self, other: PlatformSpec<'a>) -> Option<Self> {
        if self.covers(other) {
            Some(other)
        } else if other.covers(self) {
            Some(self)
        } else {
            None
        }
    }
}

impl std::fmt::Display for PlatformSpec<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.arch {
            Some(arch) => write!(f, "{}/{arch}", self.os),
            None => f.write_str(self.os),
        }
    }
}

pub fn parse_platform(value: &str) -> Result<String, String> {
    let normalized = value.trim().to_ascii_lowercase();
    let spec = PlatformSpec::of(&normalized);
    let refusal = || {
        format!(
            "{value:?} is not a platform Cairn runs on; expected {}, or one of {} to require an architecture",
            EXECUTOR_PLATFORMS.join(", "),
            QUALIFIED_PLATFORMS.join(", ")
        )
    };
    let Some(arch) = spec.arch else {
        return EXECUTOR_PLATFORMS
            .contains(&spec.os)
            .then(|| normalized.clone())
            .ok_or_else(refusal);
    };
    canonical_arch(arch)
        .map(|arch| format!("{}/{arch}", spec.os))
        .filter(|platform| QUALIFIED_PLATFORMS.contains(&platform.as_str()))
        .ok_or_else(refusal)
}

pub fn platform_label(os: Option<&str>, arch: Option<&str>) -> Option<String> {
    os.map(|os| PlatformSpec { os, arch }.to_string())
}

pub fn platforms_admit(platforms: &[String], os: &str, arch: Option<&str>) -> bool {
    platforms
        .iter()
        .any(|platform| PlatformSpec::of(platform).admits(os, arch))
}

pub fn reduce_platforms(mut platforms: Vec<String>) -> Vec<String> {
    platforms.sort();
    platforms.dedup();
    let all = platforms.clone();
    platforms.retain(|platform| {
        !all.iter().any(|other| {
            other != platform && PlatformSpec::of(other).covers(PlatformSpec::of(platform))
        })
    });
    platforms
}

pub fn intersect_platforms(left: &[String], right: &[String]) -> Vec<String> {
    reduce_platforms(
        left.iter()
            .flat_map(|left| {
                right.iter().filter_map(move |right| {
                    PlatformSpec::of(left)
                        .intersect(PlatformSpec::of(right))
                        .map(|platform| platform.to_string())
                })
            })
            .collect(),
    )
}

#[cfg(test)]
mod platform_tests {
    use super::*;

    fn list(platforms: &[&str]) -> Vec<String> {
        platforms.iter().map(|p| p.to_string()).collect()
    }

    #[test]
    fn a_platform_is_an_os_with_an_optional_shipped_architecture() {
        for (raw, canonical) in [
            (" Linux ", "linux"),
            ("linux/x86_64", "linux/x86_64"),
            ("linux/amd64", "linux/x86_64"),
            ("Linux/X64", "linux/x86_64"),
            ("macos/arm64", "macos/aarch64"),
            ("windows/x86_64", "windows/x86_64"),
        ] {
            assert_eq!(parse_platform(raw).unwrap(), canonical, "{raw}");
        }
        for raw in [
            "",
            "plan9",
            "linux/",
            "/x86_64",
            "linux/riscv64",
            "macos/x86_64",
            "windows/aarch64",
            "linux/x86_64/gnu",
        ] {
            assert!(parse_platform(raw).unwrap_err().contains("linux/x86_64"));
        }
    }

    #[test]
    fn a_qualified_platform_admits_only_its_architecture() {
        let qualified = list(&["linux/x86_64"]);
        assert!(platforms_admit(&qualified, "linux", Some("x86_64")));
        assert!(!platforms_admit(&qualified, "linux", Some("aarch64")));
        assert!(!platforms_admit(&qualified, "linux", None));
        let bare = list(&["linux"]);
        for arch in [Some("x86_64"), Some("aarch64"), None] {
            assert!(platforms_admit(&bare, "linux", arch));
        }
        assert!(!platforms_admit(&bare, "macos", Some("aarch64")));
    }

    #[test]
    fn platform_lists_reduce_and_intersect() {
        assert_eq!(
            reduce_platforms(list(&["linux/x86_64", "macos", "linux", "macos"])),
            list(&["linux", "macos"])
        );
        for (left, right, shared) in [
            (
                &["linux", "macos"][..],
                &["linux/x86_64"][..],
                &["linux/x86_64"][..],
            ),
            (&["linux/x86_64"], &["linux"], &["linux/x86_64"]),
            (&["linux/x86_64"], &["linux/aarch64"], &[]),
            (&["linux"], &["macos"], &[]),
        ] {
            assert_eq!(intersect_platforms(&list(left), &list(right)), list(shared));
        }
    }
}
