use std::path::{Path, PathBuf};

#[cfg(any(test, target_os = "macos"))]
use crate::OperatorCredentialFloor;

#[derive(Debug, Clone)]
pub struct IsolatedChild {
    pub program: PathBuf,
    pub readable: Vec<PathBuf>,
    pub scratch: PathBuf,
    pub limits: IsolatedLimits,
    pub violation_tag: crate::ViolationTag,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IsolatedLimits {
    pub cpu_seconds: u64,
    pub open_files: u64,
    pub file_bytes: u64,
}

impl Default for IsolatedLimits {
    fn default() -> Self {
        Self {
            cpu_seconds: 30,
            open_files: 256,
            file_bytes: 64 * 1024 * 1024,
        }
    }
}

impl IsolatedChild {
    pub fn new(program: &Path, readable: Vec<PathBuf>, scratch: &Path) -> Self {
        Self {
            program: program.to_path_buf(),
            readable,
            scratch: scratch.to_path_buf(),
            limits: IsolatedLimits::default(),
            violation_tag: crate::ViolationTag::fresh(),
        }
    }

    pub fn watch_violations(&self) -> crate::ViolationWatch {
        crate::watch_violations()
    }

    pub fn denials_since(&self, since: std::time::SystemTime) -> Vec<String> {
        #[cfg(target_os = "macos")]
        {
            crate::macos::denials_since(
                &self.violation_tag,
                since,
                std::time::Duration::from_millis(1500),
            )
        }
        #[cfg(not(target_os = "macos"))]
        {
            let _ = since;
            Vec::new()
        }
    }

    pub fn availability() -> Result<(), String> {
        #[cfg(target_os = "macos")]
        {
            if crate::current_process_is_confined() {
                return Err(
                    "this process already runs inside a Seatbelt profile, and macOS cannot apply a second one to its child"
                        .to_string(),
                );
            }
            Ok(())
        }
        #[cfg(target_os = "linux")]
        {
            linux::availability()
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            Err(
                "this platform has no kernel primitive Cairn uses to confine a process's reads and network"
                    .to_string(),
            )
        }
    }

    pub fn wrap_argv(&self, args: &[String]) -> (String, Vec<String>) {
        let program = self.program.to_string_lossy().into_owned();
        #[cfg(target_os = "macos")]
        {
            crate::macos::wrap_argv_with_profile(
                &program,
                args,
                self.sbpl_profile(&OperatorCredentialFloor::for_this_machine()),
            )
        }
        #[cfg(not(target_os = "macos"))]
        {
            (program, args.to_vec())
        }
    }

    #[cfg(unix)]
    pub fn install_pre_exec(&self, command: &mut std::process::Command) {
        use std::os::unix::process::CommandExt;
        let limits = self.limits;
        #[cfg(target_os = "linux")]
        let rules = linux::Rules::for_child(self);
        // SAFETY: runs in the forked child before exec. setrlimit, prctl and the
        // Landlock syscalls are async-signal-safe; the Landlock crate allocates,
        // exactly as the worktree fence's hook already does.
        unsafe {
            command.pre_exec(move || {
                // WHY: rules before limits: under a lowered RLIMIT_NOFILE, the busy parent's
                // inherited descriptors leave no slot for the ruleset.
                #[cfg(target_os = "linux")]
                rules.apply()?;
                apply_limits(limits)?;
                Ok(())
            });
        }
    }

    fn read_allow(&self) -> Vec<PathBuf> {
        let mut paths = vec![self.program.clone(), self.scratch.clone()];
        paths.extend(self.readable.iter().cloned());
        paths.extend(crate::system_read_roots());
        paths
    }

    #[cfg(any(test, target_os = "macos"))]
    pub(crate) fn sbpl_profile(&self, floor: &OperatorCredentialFloor) -> String {
        let mut out = String::from("(version 1)\n(allow default)\n");
        let report = format!("(with message \"{}\")", self.violation_tag.as_str());
        out.push_str(";; isolated child: no network, no IPC lookups, no new processes\n");
        out.push_str(&format!("(deny network* {report})\n"));
        out.push_str(&format!("(deny mach-lookup {report})\n"));
        out.push_str(&format!("(deny process-fork {report})\n"));
        out.push_str(&format!("(deny process-exec* {report})\n"));
        out.push_str(&format!(
            "(allow process-exec {})\n",
            literal(&self.program)
        ));
        out.push_str(
            ";; reads: nothing but the allow-list; metadata stays visible for path resolution\n",
        );
        out.push_str(&format!("(deny file-read* {report})\n"));
        out.push_str("(allow file-read-metadata)\n");
        let reads: Vec<String> = self.read_allow().iter().map(|path| subpath(path)).collect();
        out.push_str(&format!("(allow file-read* {})\n", reads.join(" ")));
        // WHY: bun aborts silently at startup when Seatbelt refuses the root node, so only the
        // literal "/" is granted, never its subtree.
        out.push_str("(allow file-read* (literal \"/\"))\n");
        out.push_str(";; writes: the scratch dir and /dev/null\n");
        out.push_str(&format!("(deny file-write* {report})\n"));
        out.push_str(&format!(
            "(allow file-write* {} (literal \"/dev/null\"))\n",
            subpath(&self.scratch)
        ));
        out.push_str(&floor.sbpl_rules());
        out
    }
}

#[cfg(any(test, target_os = "macos"))]
fn sbpl_string(path: &Path) -> String {
    let resolved = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    resolved
        .to_string_lossy()
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
}

#[cfg(any(test, target_os = "macos"))]
fn subpath(path: &Path) -> String {
    format!("(subpath \"{}\")", sbpl_string(path))
}

#[cfg(any(test, target_os = "macos"))]
fn literal(path: &Path) -> String {
    format!("(literal \"{}\")", sbpl_string(path))
}

#[cfg(unix)]
fn apply_limits(limits: IsolatedLimits) -> std::io::Result<()> {
    let set = |resource, value: u64| -> std::io::Result<()> {
        let limit = libc::rlimit {
            rlim_cur: value as libc::rlim_t,
            rlim_max: value as libc::rlim_t,
        };
        // SAFETY: setrlimit reads one initialized struct.
        if unsafe { libc::setrlimit(resource, &limit) } == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    };
    // WHY: no RLIMIT_AS: JavaScriptCore reserves far more address space than it uses, so a limit
    // stops the runtime starting.
    set(libc::RLIMIT_CPU, limits.cpu_seconds)?;
    set(libc::RLIMIT_NOFILE, limits.open_files)?;
    set(libc::RLIMIT_FSIZE, limits.file_bytes)?;
    set(libc::RLIMIT_CORE, 0)?;
    Ok(())
}

#[cfg(target_os = "linux")]
mod linux {

    use std::io;
    use std::path::PathBuf;

    use landlock::{
        Access, AccessFs, BitFlags, CompatLevel, Compatible, Ruleset, RulesetAttr,
        RulesetCreatedAttr, Scope, ABI,
    };

    use super::IsolatedChild;
    #[cfg(target_arch = "x86_64")]
    use crate::linux::seccomp::X32_SYSCALL_BIT;
    use crate::linux::seccomp::{
        data_arg_low, errno, install, jump, statement, AUDIT_ARCH, BPF_ABS, BPF_JEQ, BPF_JMP,
        BPF_JSET, BPF_K, BPF_LD, BPF_RET, BPF_W, DATA_ARCH, DATA_NR, SECCOMP_RET_ALLOW,
        SECCOMP_RET_KILL_PROCESS,
    };

    const FLOOR_ABI: ABI = ABI::V2;
    const TARGET_ABI: ABI = ABI::V9;

    pub(super) fn availability() -> Result<(), String> {
        let landlock = Ruleset::default()
            .set_compatibility(CompatLevel::HardRequirement)
            .handle_access(AccessFs::from_all(FLOOR_ABI))
            .and_then(|ruleset| ruleset.create());
        if let Err(error) = landlock {
            return Err(format!(
                "this kernel cannot confine a process's reads with Landlock (ABI 2 or later is required): {error}"
            ));
        }
        // SAFETY: PR_GET_SECCOMP reads the calling thread's mode.
        if unsafe { libc::prctl(libc::PR_GET_SECCOMP, 0, 0, 0, 0) } < 0 {
            return Err("this kernel does not support seccomp filters".to_string());
        }
        Ok(())
    }

    pub(super) struct Rules {
        readable: Vec<PathBuf>,
        writable: Vec<PathBuf>,
        filter: Vec<libc::sock_filter>,
    }

    impl Rules {
        pub(super) fn for_child(child: &IsolatedChild) -> Self {
            let mut readable = child.read_allow();
            readable.push(PathBuf::from("/proc/self"));
            Self {
                readable,
                writable: vec![child.scratch.clone(), PathBuf::from("/dev/null")],
                filter: seccomp_filter(),
            }
        }

        pub(super) fn apply(&self) -> io::Result<()> {
            restrict(&self.readable, &self.writable)?;
            install(&self.filter)
        }
    }

    fn read_grant() -> BitFlags<AccessFs> {
        AccessFs::from_read(TARGET_ABI)
    }

    fn write_grant() -> BitFlags<AccessFs> {
        AccessFs::from_all(TARGET_ABI) & !AccessFs::ResolveUnix
    }

    fn restrict(readable: &[PathBuf], writable: &[PathBuf]) -> io::Result<()> {
        let ruleset = Ruleset::default()
            .set_compatibility(CompatLevel::HardRequirement)
            .handle_access(AccessFs::from_all(FLOOR_ABI))
            .map_err(to_io)?
            .set_compatibility(CompatLevel::BestEffort)
            .handle_access(AccessFs::from_all(TARGET_ABI))
            .map_err(to_io)?
            .scope(Scope::AbstractUnixSocket | Scope::Signal)
            .map_err(to_io)?
            .create()
            .map_err(to_io)?;
        ruleset
            .add_rules(landlock::path_beneath_rules(readable, read_grant()))
            .map_err(to_io)?
            .add_rules(landlock::path_beneath_rules(writable, write_grant()))
            .map_err(to_io)?
            .restrict_self()
            .map_err(to_io)?;
        Ok(())
    }

    fn to_io<E: std::fmt::Display>(error: E) -> io::Error {
        io::Error::other(format!("landlock: {error}"))
    }

    const DATA_ARG0_LOW: u32 = data_arg_low(0);
    const CLONE_THREAD: u32 = libc::CLONE_THREAD as u32;

    pub(super) fn seccomp_filter() -> Vec<libc::sock_filter> {
        #[cfg_attr(not(target_arch = "x86_64"), allow(unused_mut))]
        let mut refused = vec![
            libc::SYS_socket,
            libc::SYS_socketpair,
            libc::SYS_setsid,
            libc::SYS_setpgid,
        ];
        #[cfg(target_arch = "x86_64")]
        refused.extend([libc::SYS_fork, libc::SYS_vfork]);
        // WHY: ENOSYS, not EPERM: a runtime that probes for these falls back to syscalls the filter
        // can judge.
        let unsupported = [
            libc::SYS_io_uring_setup,
            libc::SYS_io_uring_enter,
            libc::SYS_io_uring_register,
            libc::SYS_clone3,
        ];
        let mut program = vec![
            statement(BPF_LD | BPF_W | BPF_ABS, DATA_ARCH),
            jump(BPF_JMP | BPF_JEQ | BPF_K, AUDIT_ARCH, 1, 0),
            statement(BPF_RET | BPF_K, SECCOMP_RET_KILL_PROCESS),
            statement(BPF_LD | BPF_W | BPF_ABS, DATA_NR),
        ];
        #[cfg(target_arch = "x86_64")]
        {
            program.push(jump(BPF_JMP | BPF_JSET | BPF_K, X32_SYSCALL_BIT, 0, 1));
            program.push(statement(BPF_RET | BPF_K, errno(libc::EPERM)));
        }
        for nr in refused {
            program.push(jump(BPF_JMP | BPF_JEQ | BPF_K, nr as u32, 0, 1));
            program.push(statement(BPF_RET | BPF_K, errno(libc::EPERM)));
        }
        for nr in unsupported {
            program.push(jump(BPF_JMP | BPF_JEQ | BPF_K, nr as u32, 0, 1));
            program.push(statement(BPF_RET | BPF_K, errno(libc::ENOSYS)));
        }
        program.push(jump(
            BPF_JMP | BPF_JEQ | BPF_K,
            libc::SYS_clone as u32,
            0,
            4,
        ));
        program.push(statement(BPF_LD | BPF_W | BPF_ABS, DATA_ARG0_LOW));
        program.push(jump(BPF_JMP | BPF_JSET | BPF_K, CLONE_THREAD, 0, 1));
        program.push(statement(BPF_RET | BPF_K, SECCOMP_RET_ALLOW));
        program.push(statement(BPF_RET | BPF_K, errno(libc::EPERM)));
        program.push(statement(BPF_RET | BPF_K, SECCOMP_RET_ALLOW));
        program
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn child() -> IsolatedChild {
        IsolatedChild::new(
            Path::new("/opt/cairn/bun"),
            vec![PathBuf::from("/opt/cairn/page-render")],
            Path::new("/tmp/cairn-render-x"),
        )
    }

    #[test]
    fn the_profile_closes_reads_network_ipc_and_exec_then_ends_with_the_floor() {
        let floor = OperatorCredentialFloor::new(Some(PathBuf::from("/Users/op")), []);
        let child = child();
        let profile = child.sbpl_profile(&floor);
        let report = format!("(with message \"{}\")", child.violation_tag.as_str());
        for rule in [
            "network*",
            "mach-lookup",
            "process-fork",
            "process-exec*",
            "file-read*",
            "file-write*",
        ] {
            let deny = format!("(deny {rule} {report})");
            assert!(profile.contains(&deny), "{deny} missing from:\n{profile}");
        }
        assert!(profile.contains("(allow process-exec (literal \"/opt/cairn/bun\"))"));
        assert!(profile.contains("(subpath \"/opt/cairn/page-render\")"));
        let floor_at = profile
            .find(";; operator credential boundary")
            .expect("the floor is part of the profile");
        assert!(profile[floor_at..]
            .lines()
            .all(|line| !line.starts_with("(allow")));
    }

    #[cfg(target_os = "macos")]
    fn staged_bun() -> PathBuf {
        let binaries = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../binaries");
        let bun = std::fs::read_dir(&binaries)
            .unwrap_or_else(|error| panic!("{}: {error}", binaries.display()))
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("bun-") && !name.contains('.'))
            })
            .unwrap_or_else(|| panic!("no staged bun in {}", binaries.display()));
        bun.canonicalize().unwrap()
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn bun_starts_under_the_isolated_profile_live() {
        use std::process::Command;
        if crate::skip_without_nested_sandbox("bun_starts_under_the_isolated_profile_live") {
            return;
        }
        let bun = staged_bun();
        let scratch = tempfile::tempdir().unwrap();
        let scratch = scratch.path().canonicalize().unwrap();
        let isolated = IsolatedChild::new(&bun, Vec::new(), &scratch);
        let profile = isolated.sbpl_profile(&OperatorCredentialFloor::for_this_machine());
        let run = |profile: &str, limits: bool| -> String {
            let (program, args) = crate::macos::wrap_argv_with_profile(
                bun.to_str().unwrap(),
                &[
                    "-e".to_string(),
                    "console.log('alive ' + new Intl.NumberFormat('en-US').format(1234.5) + ' ' + new Date(0).toLocaleString('en-US'))".to_string(),
                ],
                profile.to_string(),
            );
            let mut command = Command::new(program);
            command
                .args(args)
                .env_clear()
                .env("HOME", &scratch)
                .env("TMPDIR", &scratch)
                .current_dir(&scratch);
            if limits {
                isolated.install_pre_exec(&mut command);
            }
            match command.output() {
                Ok(out) if String::from_utf8_lossy(&out.stdout).contains("alive") => {
                    "starts".to_string()
                }
                Ok(out) => format!(
                    "{} {}",
                    out.status,
                    String::from_utf8_lossy(&out.stderr)
                        .chars()
                        .take(300)
                        .collect::<String>()
                        .trim()
                ),
                Err(error) => format!("did not spawn: {error}"),
            }
        };
        let production = run(&profile, true);
        if production == "starts" {
            return;
        }
        let without = |rule: &str| -> String {
            profile
                .lines()
                .filter(|line| !line.starts_with(rule))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let mut report = vec![
            format!("production (profile and rlimits): {production}"),
            format!("profile without rlimits: {}", run(&profile, false)),
        ];
        for rule in [
            "(deny mach-lookup",
            "(deny file-read*",
            "(deny process-fork",
            "(deny process-exec*",
            "(deny network*",
            "(deny file-write*",
        ] {
            report.push(format!("without `{rule}`: {}", run(&without(rule), false)));
        }
        let floor_at = profile
            .find(";; operator credential boundary")
            .unwrap_or(profile.len());
        report.push(format!(
            "without the credential floor: {}",
            run(&profile[..floor_at], false)
        ));
        report.push(format!(
            "with `(allow default)` only: {}",
            run("(version 1)\n(allow default)\n", false)
        ));
        let with_grant = |grant: String| -> String {
            match profile.find(";; operator credential boundary") {
                Some(at) => format!("{}{grant}{}", &profile[..at], &profile[at..]),
                None => format!("{profile}{grant}"),
            }
        };
        let granting = |path: &Path| with_grant(format!("(allow file-read* {})\n", subpath(path)));
        let listing = |paths: &[PathBuf]| {
            let literals: Vec<String> = paths.iter().map(|path| literal(path)).collect();
            with_grant(format!("(allow file-read* {})\n", literals.join(" ")))
        };
        let cwd_ancestors: Vec<PathBuf> =
            scratch.ancestors().skip(1).map(Path::to_path_buf).collect();
        report.push(format!(
            "reading `/` itself: {}",
            run(&listing(&[PathBuf::from("/")]), false)
        ));
        report.push(format!(
            "reading the working directory's ancestors themselves ({}): {}",
            cwd_ancestors.len(),
            run(&listing(&cwd_ancestors), false)
        ));
        let mut needed = PathBuf::from("/");
        if run(&granting(&needed), false) == "starts" {
            for _ in 0..12 {
                let mut children: Vec<PathBuf> = match std::fs::read_dir(&needed) {
                    Ok(entries) => entries
                        .filter_map(Result::ok)
                        .map(|entry| entry.path())
                        .collect(),
                    Err(_) => break,
                };
                children.sort();
                match children
                    .into_iter()
                    .find(|child| run(&granting(child), false) == "starts")
                {
                    Some(child) => needed = child,
                    None => break,
                }
            }
            report.push(format!(
                "the smallest read grant that lets bun start: {}",
                needed.display()
            ));
        } else {
            report.push("no read grant alone lets bun start".to_string());
        }
        panic!(
            "bun does not start under the isolated profile:\n{}",
            report.join("\n")
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_confined_child_has_no_sockets_and_reads_only_its_allow_list_live() {
        use std::io::Read;
        use std::os::unix::process::CommandExt;

        if let Err(why) = IsolatedChild::availability() {
            eprintln!("skipping: {why}");
            cairn_common::skip_ledger::record_skip(
                "a_confined_child_has_no_sockets_and_reads_only_its_allow_list_live",
                "isolated-child-unavailable",
            );
            return;
        }
        let scratch = tempfile::tempdir().unwrap();
        let allowed = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(allowed.path().join("ok"), "inside").unwrap();
        std::fs::write(outside.path().join("canary"), "CANARY-5514").unwrap();
        let isolated = IsolatedChild::new(
            Path::new("/bin/true"),
            vec![allowed.path().to_path_buf()],
            scratch.path(),
        );
        let (mut reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
        let writer_fd = std::os::fd::AsRawFd::as_raw_fd(&writer);
        let canary =
            std::ffi::CString::new(outside.path().join("canary").to_str().unwrap()).unwrap();
        let ok = std::ffi::CString::new(allowed.path().join("ok").to_str().unwrap()).unwrap();
        let mut command = std::process::Command::new("/bin/true");
        isolated.install_pre_exec(&mut command);
        // SAFETY: raw syscalls only, after the confinement hook ran.
        unsafe {
            command.pre_exec(move || {
                let inet = libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0);
                let unix = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0);
                let mut pair = [0; 2];
                let paired =
                    libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, pair.as_mut_ptr());
                let canary_fd = libc::open(canary.as_ptr(), libc::O_RDONLY);
                let ok_fd = libc::open(ok.as_ptr(), libc::O_RDONLY);
                // WHY: raw SYS_clone, since libc's fork may route through clone3, which the filter
                // answers with ENOSYS.
                let forked = libc::syscall(
                    libc::SYS_clone,
                    libc::SIGCHLD as libc::c_long,
                    0 as libc::c_long,
                );
                if forked == 0 {
                    libc::_exit(0);
                }
                let left_group = libc::syscall(libc::SYS_setsid);
                let report = [
                    (inet < 0) as u8,
                    (unix < 0) as u8,
                    (paired < 0) as u8,
                    (canary_fd < 0) as u8,
                    (ok_fd >= 0) as u8,
                    (forked < 0) as u8,
                    (left_group < 0) as u8,
                ];
                libc::write(writer_fd, report.as_ptr().cast(), report.len());
                Ok(())
            });
        }
        let status = command.status().expect("the confined child spawns");
        assert!(status.success());
        drop(writer);
        let mut report = Vec::new();
        reader.read_to_end(&mut report).unwrap();
        assert_eq!(
            report,
            vec![1, 1, 1, 1, 1, 1, 1],
            "[inet refused, unix refused, socketpair refused, canary unreadable, allow-list readable, fork refused, setsid refused]"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_parent_holding_many_descriptors_still_spawns_a_confined_child_live() {
        if let Err(why) = IsolatedChild::availability() {
            eprintln!("skipping: {why}");
            cairn_common::skip_ledger::record_skip(
                "a_parent_holding_many_descriptors_still_spawns_a_confined_child_live",
                "isolated-child-unavailable",
            );
            return;
        }
        let scratch = tempfile::tempdir().unwrap();
        let isolated = IsolatedChild::new(Path::new("/bin/true"), Vec::new(), scratch.path());
        let held: Vec<std::fs::File> = (0..=isolated.limits.open_files + 44)
            .map(|_| std::fs::File::open("/dev/null").unwrap())
            .collect();
        let mut command = std::process::Command::new("/bin/true");
        isolated.install_pre_exec(&mut command);
        let status = command
            .status()
            .unwrap_or_else(|error| panic!("holding {} descriptors: {error}", held.len()));
        assert!(status.success());
    }
}
