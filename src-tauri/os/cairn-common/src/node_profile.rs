use std::collections::BTreeSet;
use std::io;
#[cfg(unix)]
use std::path::Path;

use serde::{Deserialize, Serialize};

pub const NODE_PROFILE_VERSION: u32 = 1;
// WHY: /run covers a host whose root filesystem is read-only; only root can create either file.
pub const INSTALLED_NODE_PROFILE_PATH: &str = "/etc/cairn/node.json";
pub const NODE_PROFILE_PATHS: [&str; 2] = [INSTALLED_NODE_PROFILE_PATH, "/run/cairn/node.json"];
pub const NODE_REPORT_PATH: &str = "/run/cairn/node-report.json";

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IdRange {
    pub start: u32,
    pub count: u32,
}

impl IdRange {
    fn end(self) -> Option<u32> {
        self.start.checked_add(self.count)
    }

    fn contains(self, id: u32) -> bool {
        id >= self.start && self.end().is_none_or(|end| id < end)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeAccount {
    pub account: String,
    pub uid: u32,
    pub gid: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subordinate_uids: Vec<IdRange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subordinate_gids: Vec<IdRange>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeOrchestrator {
    pub account: String,
    pub uid: u32,
    pub gid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeGroup {
    pub name: String,
    pub gid: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ResourceIsolation {
    pub control_memory_min_bytes: u64,
    pub control_memory_low_bytes: u64,
    pub work_memory_high_bytes: u64,
    pub work_memory_max_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_allowed_cpus: Option<String>,
    pub gpu_memory_reserve_gib: u64,
    pub work_tasks_max: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NodeProfile {
    pub version: u32,
    pub executor: NodeAccount,
    pub command: NodeAccount,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub command_launcher: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchestrator: Option<NodeOrchestrator>,
    pub checkout_group: NodeGroup,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub package_cache: Vec<std::net::SocketAddr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_isolation: Option<ResourceIsolation>,
}

fn invalid(reason: impl std::fmt::Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("node profile: {reason}"),
    )
}

impl NodeProfile {
    pub fn parse(bytes: &[u8]) -> io::Result<Self> {
        let profile: Self = serde_json::from_slice(bytes).map_err(invalid)?;
        profile.validate()?;
        Ok(profile)
    }

    pub fn validate(&self) -> io::Result<()> {
        if self.version != NODE_PROFILE_VERSION {
            return Err(invalid(format!("unsupported version {}", self.version)));
        }
        let mut uids = vec![self.executor.uid, self.command.uid];
        let mut gids = vec![self.executor.gid, self.command.gid, self.checkout_group.gid];
        if let Some(orchestrator) = &self.orchestrator {
            uids.push(orchestrator.uid);
            gids.push(orchestrator.gid);
        }
        for (kind, ids) in [("UID", &uids), ("GID", &gids)] {
            // WHY: u32::MAX is the kernel's "leave unchanged" value for setresuid and chown.
            if ids.iter().any(|&id| id == 0 || id == u32::MAX) {
                return Err(invalid(format!("a {kind} is root or reserved")));
            }
            if ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
                return Err(invalid(format!("two identities share a {kind}")));
            }
        }
        for (kind, ranges, ids) in [
            (
                "UID",
                [
                    &self.executor.subordinate_uids,
                    &self.command.subordinate_uids,
                ],
                &uids,
            ),
            (
                "GID",
                [
                    &self.executor.subordinate_gids,
                    &self.command.subordinate_gids,
                ],
                &gids,
            ),
        ] {
            let mut ranges = ranges.into_iter().flatten().copied().collect::<Vec<_>>();
            ranges.sort_by_key(|range| range.start);
            for range in &ranges {
                if range.start == 0 || range.count == 0 || range.end().is_none() {
                    return Err(invalid(format!("invalid subordinate {kind} range")));
                }
                if ids.iter().any(|&id| range.contains(id)) {
                    return Err(invalid(format!(
                        "a subordinate {kind} range contains a real account"
                    )));
                }
            }
            if ranges
                .windows(2)
                .any(|pair| pair[0].contains(pair[1].start))
            {
                return Err(invalid(format!("subordinate {kind} ranges overlap")));
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    pub fn load() -> io::Result<Self> {
        for path in NODE_PROFILE_PATHS {
            match Self::load_from(Path::new(path)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                result => return result,
            }
        }
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("no node profile at {}", NODE_PROFILE_PATHS.join(" or ")),
        ))
    }

    #[cfg(unix)]
    pub fn load_from(path: &Path) -> io::Result<Self> {
        Self::parse(&read_root_owned(path, None)?)
    }
    #[cfg(target_os = "linux")]
    pub fn load_installed() -> io::Result<Self> {
        Self::parse(&read_root_owned(
            Path::new(INSTALLED_NODE_PROFILE_PATH),
            Some(0o644),
        )?)
    }

    #[cfg(target_os = "linux")]
    pub fn load_for_command_launcher() -> io::Result<Self> {
        let profile = Self::load_installed()?;
        if !profile.command_launcher {
            return Err(invalid("the command launcher is not provisioned"));
        }
        profile.validate_launcher_accounts(&read_root_owned(Path::new("/etc/passwd"), None)?)?;
        Ok(profile)
    }

    #[cfg(target_os = "linux")]
    fn validate_launcher_accounts(&self, passwd: &[u8]) -> io::Result<()> {
        const RESERVED: &[&[u8]] = &[
            b"root",
            b"cairn-orch",
            b"cairn-publish",
            b"cairn-release",
            b"gha-runner",
        ];
        let command = self.command.account.as_bytes();
        let executor = self.executor.account.as_bytes();
        let orchestrator = self
            .orchestrator
            .as_ref()
            .map(|account| account.account.as_bytes());
        if RESERVED.contains(&command)
            || RESERVED.contains(&executor)
            || orchestrator == Some(command)
            || orchestrator == Some(executor)
        {
            return Err(invalid(
                "a reserved local account is named as executor or command",
            ));
        }
        let mut command_matches = 0;
        let mut executor_matches = 0;
        // WHY: The privileged launcher reads the local account file, without loading NSS plugins.
        for line in passwd.split(|&byte| byte == b'\n') {
            let mut fields = line.split(|&byte| byte == b':');
            let Some(name) = fields.next() else { continue };
            if name != command
                && name != executor
                && orchestrator != Some(name)
                && !RESERVED.contains(&name)
            {
                continue;
            }
            let id = |field: Option<&[u8]>| {
                field
                    .and_then(|bytes| std::str::from_utf8(bytes).ok())
                    .and_then(|digits| digits.parse::<u32>().ok())
                    .ok_or_else(|| invalid("invalid UID or GID in the local account file"))
            };
            let _password = fields.next();
            let uid = id(fields.next())?;
            let gid = id(fields.next())?;
            if name == command && (uid, gid) == (self.command.uid, self.command.gid) {
                command_matches += 1;
            } else if name == executor && (uid, gid) == (self.executor.uid, self.executor.gid) {
                executor_matches += 1;
            } else if name == command
                || name == executor
                || [self.command.uid, self.executor.uid].contains(&uid)
                || [self.command.gid, self.executor.gid, self.checkout_group.gid].contains(&gid)
            {
                return Err(invalid(
                    "a local account conflicts with the command launcher profile",
                ));
            }
        }
        if command_matches != 1 || executor_matches != 1 {
            return Err(invalid(
                "the command launcher profile does not match unique local accounts",
            ));
        }
        Ok(())
    }
}

#[cfg(unix)]
#[derive(Clone, Copy)]
struct PathFacts {
    directory: bool,
    uid: u32,
    mode: u32,
}

#[cfg(unix)]
fn require_root_ancestors(
    path: &Path,
    inspect: impl Fn(&Path) -> io::Result<PathFacts>,
    unmapped_owner: impl Fn() -> Option<u32>,
) -> io::Result<()> {
    let untrusted = |ancestor: &Path| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "{} must be a root-owned directory only root can write",
                ancestor.display()
            ),
        )
    };
    let mut unproven = None;
    // WHY: Validate from the root downward before opening through any ancestor.
    for ancestor in path
        .ancestors()
        .skip(1)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
    {
        let facts = inspect(ancestor)?;
        if !facts.directory || facts.mode & 0o022 != 0 {
            return Err(untrusted(ancestor));
        }
        if facts.uid != 0 {
            if unmapped_owner() != Some(facts.uid) {
                return Err(untrusted(ancestor));
            }
            unproven.get_or_insert(ancestor);
        }
    }
    // WHY: A user namespace that does not map the host's root hides who owns these directories.
    // They can still show that the file is absent, but never that a present file is root's.
    match unproven {
        Some(ancestor) => {
            inspect(path)?;
            Err(untrusted(ancestor))
        }
        None => Ok(()),
    }
}

#[cfg(target_os = "linux")]
fn unmapped_owner() -> Option<u32> {
    unmapped_owner_in(
        &std::fs::read_to_string("/proc/self/uid_map").ok()?,
        &std::fs::read_to_string("/proc/sys/kernel/overflowuid").ok()?,
    )
}

#[cfg(all(unix, not(target_os = "linux")))]
fn unmapped_owner() -> Option<u32> {
    None
}

#[cfg(any(target_os = "linux", all(test, unix)))]
fn unmapped_owner_in(uid_map: &str, overflow_uid: &str) -> Option<u32> {
    let overflow = overflow_uid.trim().parse::<u32>().ok()?;
    let mapped = uid_map
        .lines()
        .map(|line| {
            let fields = line
                .split_whitespace()
                .map(|field| field.parse::<u32>().ok())
                .collect::<Option<Vec<_>>>()?;
            match fields[..] {
                [start, _, count] => Some(IdRange { start, count }),
                _ => None,
            }
        })
        .collect::<Option<Vec<_>>>()?;
    // WHY: Where the overflow UID is mapped, it also names a real account.
    (!mapped.is_empty() && !mapped.iter().any(|range| range.contains(overflow))).then_some(overflow)
}

#[cfg(unix)]
fn read_root_owned(path: &Path, exact_mode: Option<u32>) -> io::Result<Vec<u8>> {
    use std::io::Read as _;
    use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};

    const MAX_BYTES: u64 = 64 * 1024;
    require_root_ancestors(
        path,
        |entry| {
            let metadata = std::fs::symlink_metadata(entry)?;
            Ok(PathFacts {
                directory: metadata.is_dir(),
                uid: metadata.uid(),
                mode: metadata.mode(),
            })
        },
        unmapped_owner,
    )?;
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file()
        || metadata.uid() != 0
        || metadata.mode() & 0o022 != 0
        || exact_mode.is_some_and(|mode| metadata.mode() & 0o7777 != mode)
        || metadata.len() > MAX_BYTES
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "{} has an untrusted owner, type, mode or size",
                path.display()
            ),
        ));
    }
    let mut bytes = Vec::new();
    file.by_ref().take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(invalid("trusted file exceeds its size limit"));
    }
    Ok(bytes)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum Measured {
    Yes,
    No,
    Unmeasured,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum FenceState {
    Enforced,
    Open,
    Unmeasured,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EgressReport {
    pub state: FenceState,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AccountPrivilege {
    pub account: String,
    pub sudo: Measured,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub admin_groups: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LocalSshReach {
    pub key: String,
    pub account: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostSetting {
    pub name: String,
    pub applied: Measured,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NodeReport {
    pub version: u32,
    pub boot_id: String,
    pub measured_at_unix_ms: u64,
    pub egress: EgressReport,
    pub privileges: Vec<AccountPrivilege>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_ssh_reach: Vec<LocalSshReach>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ssh_unmeasured: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub settings: Vec<HostSetting>,
}

impl NodeReport {
    #[cfg(unix)]
    pub fn load(boot_id: &str) -> io::Result<Self> {
        Self::parse(
            &read_root_owned(Path::new(NODE_REPORT_PATH), None)?,
            boot_id,
        )
    }

    pub fn parse(bytes: &[u8], boot_id: &str) -> io::Result<Self> {
        let report: Self = serde_json::from_slice(bytes).map_err(invalid)?;
        if report.version != NODE_PROFILE_VERSION {
            return Err(invalid(format!(
                "unsupported report version {}",
                report.version
            )));
        }
        if report.boot_id != boot_id {
            return Err(invalid("the report is from an earlier boot"));
        }
        Ok(report)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CommandIdentity {
    Provisioned,
    Active,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NodeStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<NodeProfile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_error: Option<String>,
    pub command_identity: CommandIdentity,
    pub commands_read_executor_credential: Measured,
    pub reflink: crate::cow::CowSupport,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<NodeReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_error: Option<String>,
}

impl NodeStatus {
    #[cfg(target_os = "linux")]
    pub fn refresh_report(&mut self) {
        let loaded = crate::process_identity::boot_id()
            .ok_or_else(|| io::Error::other("this boot has no readable identity"))
            .and_then(|boot| NodeReport::load(&boot));
        (self.report, self.report_error) = match loaded {
            Ok(report) => (Some(report), None),
            Err(error) => (None, Some(error.to_string())),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn profile() -> Value {
        json!({
            "version": 1,
            "executor": {"account": "dev", "uid": 1000, "gid": 1000,
                "subordinateUids": [{"start": 100000, "count": 65536}]},
            "command": {"account": "cairn-cmd", "uid": 971, "gid": 970,
                "subordinateUids": [{"start": 165536, "count": 65536}]},
            "orchestrator": {"account": "cairn-orch", "uid": 972, "gid": 972, "port": 3847},
            "checkoutGroup": {"name": "cairn-checkout", "gid": 969},
            "packageCache": ["10.0.0.5:80"]
        })
    }

    fn parse(value: &Value) -> io::Result<NodeProfile> {
        NodeProfile::parse(value.to_string().as_bytes())
    }

    #[test]
    fn resource_isolation_is_optional_and_round_trips() {
        let mut value = profile();
        let legacy = parse(&value).unwrap();
        assert!(legacy.resource_isolation.is_none());
        assert!(serde_json::to_value(legacy)
            .unwrap()
            .get("resourceIsolation")
            .is_none());

        let mut policy = json!({
            "controlMemoryMinBytes": 1073741824_u64,
            "controlMemoryLowBytes": 2147483648_u64,
            "workMemoryHighBytes": 8589934592_u64,
            "workMemoryMaxBytes": 10737418240_u64,
            "gpuMemoryReserveGib": 3,
            "workTasksMax": 4096
        });
        for cpus in [None, Some("2-5,8")] {
            if let Some(cpus) = cpus {
                policy["workAllowedCpus"] = json!(cpus);
            }
            value["resourceIsolation"] = policy.clone();
            let parsed = parse(&value).unwrap();
            let configured = parsed.resource_isolation.as_ref().unwrap();
            assert_eq!(configured.work_allowed_cpus.as_deref(), cpus);
            assert_eq!(configured.work_memory_max_bytes, 10737418240);
            assert_eq!(serde_json::to_value(parsed).unwrap(), value);
        }
    }

    #[test]
    fn a_profile_with_distinct_identities_round_trips() {
        let parsed = parse(&profile()).unwrap();
        assert_eq!(serde_json::to_value(&parsed).unwrap(), profile());
    }

    #[test]
    fn shared_root_or_overlapping_identities_are_refused() {
        for (pointer, value) in [
            ("/command/uid", json!(0)),
            ("/command/uid", json!(1000)),
            ("/command/uid", json!(u32::MAX)),
            ("/orchestrator/uid", json!(971)),
            ("/checkoutGroup/gid", json!(1000)),
            ("/command/subordinateUids/0/start", json!(100001)),
            ("/command/subordinateUids/0/start", json!(900)),
            ("/command/subordinateUids/0/count", json!(u32::MAX)),
            ("/version", json!(2)),
        ] {
            let mut changed = profile();
            *changed.pointer_mut(pointer).unwrap() = value.clone();
            assert!(parse(&changed).is_err(), "{pointer} = {value} was accepted");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn launcher_rejects_reserved_local_account_aliases_and_primary_groups() {
        let profile = parse(&profile()).unwrap();
        let accounts =
            b"root:x:0:0::/:/bin/sh\ndev:x:1000:1000::/:/bin/sh\ncairn-cmd:x:971:970::/:/bin/sh\n";
        assert!(profile.validate_launcher_accounts(accounts).is_ok());
        for reserved in [
            "cairn-orch:x:971:972",
            "cairn-publish:x:973:970",
            "gha-runner:x:974:969",
            "cairn-release:x:1000:975",
        ] {
            let mut passwd = accounts.to_vec();
            passwd.extend_from_slice(format!("{reserved}::/:/bin/sh\n").as_bytes());
            assert!(
                profile.validate_launcher_accounts(&passwd).is_err(),
                "{reserved}"
            );
        }
    }

    #[test]
    fn profile_only_does_not_opt_into_the_command_launcher() {
        let value = profile();
        let parsed = parse(&value).unwrap();
        assert!(!parsed.command_launcher);
        assert!(serde_json::to_value(parsed)
            .unwrap()
            .get("commandLauncher")
            .is_none());
        let mut enabled = value;
        enabled["commandLauncher"] = json!(true);
        assert!(parse(&enabled).unwrap().command_launcher);
    }

    #[cfg(unix)]
    #[test]
    fn a_profile_another_account_could_replace_is_refused() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("node.json");
        std::fs::write(&path, profile().to_string()).unwrap();
        assert_eq!(
            NodeProfile::load_from(&path).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[cfg(unix)]
    #[test]
    fn an_unmapped_root_can_prove_a_profile_absent_but_never_trusted() {
        use io::ErrorKind::{NotFound, PermissionDenied};

        const OVERFLOW: u32 = 65534;
        const EXECUTOR: u32 = 1000;
        type Entry = (&'static str, Result<(bool, u32, u32), io::ErrorKind>);

        let check = |entries: &[Entry], unmapped: Option<u32>| {
            require_root_ancestors(
                Path::new(INSTALLED_NODE_PROFILE_PATH),
                |path| {
                    let (_, facts) = entries
                        .iter()
                        .find(|(entry, _)| Path::new(entry) == path)
                        .unwrap_or_else(|| panic!("unexpected look at {}", path.display()));
                    facts
                        .map(|(directory, uid, mode)| PathFacts {
                            directory,
                            uid,
                            mode,
                        })
                        .map_err(io::Error::from)
                },
                || unmapped,
            )
            .map_err(|error| error.kind())
        };
        let directory = |uid| Ok((true, uid, 0o755));
        let file = |uid| Ok((false, uid, 0o644));
        let host = |uid, parent, profile| {
            [
                ("/", directory(uid)),
                ("/etc", directory(uid)),
                ("/etc/cairn", parent),
                (INSTALLED_NODE_PROFILE_PATH, profile),
            ]
        };
        let unmapped = Some(OVERFLOW);

        for absent in [
            host(OVERFLOW, Err(NotFound), Err(NotFound)),
            host(OVERFLOW, directory(OVERFLOW), Err(NotFound)),
        ] {
            assert_eq!(check(&absent, unmapped), Err(NotFound));
            assert_eq!(check(&absent, None), Err(PermissionDenied));
        }
        for indeterminate in [
            host(OVERFLOW, directory(OVERFLOW), file(OVERFLOW)),
            host(OVERFLOW, directory(OVERFLOW), file(0)),
            host(OVERFLOW, directory(OVERFLOW), Err(PermissionDenied)),
            host(OVERFLOW, Err(PermissionDenied), Err(NotFound)),
            host(OVERFLOW, directory(EXECUTOR), Err(NotFound)),
            host(OVERFLOW, Ok((true, OVERFLOW, 0o777)), Err(NotFound)),
            host(OVERFLOW, Ok((false, OVERFLOW, 0o755)), Err(NotFound)),
        ] {
            assert_eq!(check(&indeterminate, unmapped), Err(PermissionDenied));
        }
        assert_eq!(check(&host(0, directory(0), file(0)), None), Ok(()));
        assert_eq!(
            check(&host(0, Err(NotFound), Err(NotFound)), None),
            Err(NotFound)
        );
    }

    #[cfg(unix)]
    #[test]
    fn only_an_unmapped_overflow_uid_stands_for_a_hidden_owner() {
        for (uid_map, expected) in [
            ("0 0 4294967295\n", None),
            ("      1000       1000          1\n", Some(65534)),
            ("0 1000 1\n", Some(65534)),
            ("0 1000 1\n1 100000 65536\n", None),
            ("", None),
            ("1000 1000\n", None),
            ("0 0 many\n", None),
        ] {
            assert_eq!(unmapped_owner_in(uid_map, "65534\n"), expected, "{uid_map}");
        }
        assert_eq!(unmapped_owner_in("0 1000 1\n", ""), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn this_hosts_absent_profile_loads_as_absent() {
        let absent = std::fs::symlink_metadata(INSTALLED_NODE_PROFILE_PATH)
            .is_err_and(|error| error.kind() == io::ErrorKind::NotFound);
        if absent {
            assert_eq!(
                NodeProfile::load_installed().unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
        }
        if unmapped_owner().is_some() {
            assert_eq!(
                read_root_owned(Path::new("/etc/passwd"), None)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::PermissionDenied
            );
        }
    }

    #[test]
    fn a_report_from_an_earlier_boot_is_refused() {
        let report = json!({"version": 1, "bootId": "now", "measuredAtUnixMs": 1,
            "egress": {"state": "enforced", "detail": ""}, "privileges": []});
        assert!(NodeReport::parse(report.to_string().as_bytes(), "now").is_ok());
        assert!(NodeReport::parse(report.to_string().as_bytes(), "before").is_err());
    }

    #[test]
    fn a_key_reads_with_or_without_the_account_that_holds_it() {
        for reach in [
            json!({"key": "deploy", "account": "root"}),
            json!({"key": "deploy", "account": "root", "holder": "dev"}),
        ] {
            let parsed: LocalSshReach = serde_json::from_value(reach.clone()).unwrap();
            assert_eq!(serde_json::to_value(&parsed).unwrap(), reach);
        }
    }
}
