//! launchd lifecycle (macOS), in the two registrations the executor may have
//! ([`Registration`]).
//!
//! The LaunchAgent: write the plist under `~/Library/LaunchAgents` and
//! bootstrap/bootout it in the per-user GUI domain. No elevation — a per-user
//! agent so it reads that user's `~/.cairn`. The runner is always one, and so
//! is the executor on an account with a login session.
//!
//! The executor's LaunchDaemon, for an account with none, is sequenced in
//! [`super::launchd_daemon`]; what lives here is [`SystemDaemonHost`], its real
//! launchd and `plutil`, and the dispatch that picks a registration per call.

use std::ffi::CStr;
use std::path::{Path, PathBuf};
use std::process::Command;

use super::launchd_daemon::{
    self, daemon_label, daemon_plist_path, launchd_registration, DaemonAccount, DaemonHost,
    DaemonWait, ExecutorDaemon, Registration,
};
use super::{
    parse_launchd_plist_json, plist_contents, resolved_unit_dir, LegacyIdentity, MacosAutostart,
    RegisteredUnit, RegistrationReport, ServiceChange, ServiceRegistration, ServiceSpec,
};

fn unit_dir() -> Result<PathBuf, String> {
    resolved_unit_dir(&["Library", "LaunchAgents"])
}

fn plist_path(label: &str) -> Result<PathBuf, String> {
    Ok(unit_dir()?.join(format!("{label}.plist")))
}

fn kickstart_command(target: &str, replace_running: bool) -> Command {
    let mut command = crate::spawn::command("launchctl");
    command.arg("kickstart");
    if replace_running {
        command.arg("-k");
    }
    command.arg(target);
    command
}

/// The per-user GUI domain target, e.g. `gui/501`.
fn gui_domain() -> String {
    // SAFETY: getuid() is infallible and has no preconditions.
    let uid = unsafe { libc::getuid() };
    format!("gui/{uid}")
}

/// This account as the password database and `confstr` describe it, never
/// `$HOME` or `$USER`, which a daemon is started without and a shell may set
/// to anything.
fn this_account() -> Result<DaemonAccount, String> {
    // SAFETY: getuid() is infallible and has no preconditions.
    let uid = unsafe { libc::getuid() };
    let mut buffer = vec![0 as libc::c_char; 16 * 1024];
    // SAFETY: an all-zero passwd is a valid value for getpwuid_r to fill.
    let mut entry: libc::passwd = unsafe { std::mem::zeroed() };
    let mut found: *mut libc::passwd = std::ptr::null_mut();
    // SAFETY: every pointer is to storage owned here, which outlives the call,
    // and `buffer.len()` is its true size.
    let status = unsafe {
        libc::getpwuid_r(
            uid,
            &mut entry,
            buffer.as_mut_ptr(),
            buffer.len(),
            &mut found,
        )
    };
    if status != 0 || found.is_null() || entry.pw_name.is_null() || entry.pw_dir.is_null() {
        return Err(format!(
            "uid {uid} has no password entry (getpwuid_r: {status})"
        ));
    }
    // SAFETY: on success both point at NUL-terminated strings inside `buffer`.
    let (name, home) = unsafe {
        (
            CStr::from_ptr(entry.pw_name).to_string_lossy().into_owned(),
            CStr::from_ptr(entry.pw_dir).to_string_lossy().into_owned(),
        )
    };
    Ok(DaemonAccount {
        name,
        group: group_name(entry.pw_gid)?,
        home: PathBuf::from(home),
        temp_dir: darwin_user_temp_dir()?,
    })
}

fn group_name(gid: libc::gid_t) -> Result<String, String> {
    let mut buffer = vec![0 as libc::c_char; 16 * 1024];
    // SAFETY: an all-zero group is a valid value for getgrgid_r to fill.
    let mut entry: libc::group = unsafe { std::mem::zeroed() };
    let mut found: *mut libc::group = std::ptr::null_mut();
    // SAFETY: as for getpwuid_r above.
    let status = unsafe {
        libc::getgrgid_r(
            gid,
            &mut entry,
            buffer.as_mut_ptr(),
            buffer.len(),
            &mut found,
        )
    };
    if status != 0 || found.is_null() || entry.gr_name.is_null() {
        return Err(format!(
            "gid {gid} has no group entry (getgrgid_r: {status})"
        ));
    }
    // SAFETY: on success `gr_name` points at a NUL-terminated string in `buffer`.
    Ok(unsafe { CStr::from_ptr(entry.gr_name) }
        .to_string_lossy()
        .into_owned())
}

/// `confstr(_CS_DARWIN_USER_TEMP_DIR)`, which `getconf DARWIN_USER_TEMP_DIR`
/// prints for the setup script: the same value, so the two renders agree.
fn darwin_user_temp_dir() -> Result<String, String> {
    let mut buffer = vec![0 as libc::c_char; libc::PATH_MAX as usize];
    // SAFETY: the buffer is writable for its stated length.
    let needed = unsafe {
        libc::confstr(
            libc::_CS_DARWIN_USER_TEMP_DIR,
            buffer.as_mut_ptr(),
            buffer.len(),
        )
    };
    if needed == 0 || needed > buffer.len() {
        return Err(format!(
            "confstr(_CS_DARWIN_USER_TEMP_DIR) failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: confstr wrote a NUL-terminated string that fits the buffer.
    Ok(unsafe { CStr::from_ptr(buffer.as_ptr()) }
        .to_string_lossy()
        .into_owned())
}

/// Which registration `spec` is under for this account right now.
enum Mode<'a> {
    Agent,
    Daemon(DaemonAccount, &'a Path),
    Unavailable(DaemonAccount, &'a Path),
}

fn mode(spec: &ServiceSpec) -> Mode<'_> {
    let MacosAutostart::AgentOrDaemon { config } = &spec.macos else {
        return Mode::Agent;
    };
    let account = match this_account() {
        Ok(account) => account,
        Err(error) => {
            tracing::warn!(%error, "cannot describe this account, so the executor's LaunchDaemon is not considered");
            return Mode::Agent;
        }
    };
    let present = daemon_plist_path(&daemon_label(&account.name)).exists();
    // Asked only when it can decide anything: a daemon wins regardless.
    let gui = !present && super::Launchctl::print(&SystemLaunchctl, &gui_domain()).is_some();
    match launchd_registration(&spec.macos, present, gui) {
        Registration::Agent => Mode::Agent,
        Registration::Daemon => Mode::Daemon(account, config),
        Registration::Unavailable => Mode::Unavailable(account, config),
    }
}

fn daemon<'a>(
    spec: &'a ServiceSpec,
    account: &'a DaemonAccount,
    config: &'a Path,
) -> ExecutorDaemon<'a> {
    ExecutorDaemon {
        account,
        executable: &spec.exe,
        config,
    }
}

pub fn install(spec: &ServiceSpec) -> Result<ServiceChange, String> {
    match mode(spec) {
        Mode::Daemon(account, config) => launchd_daemon::install(
            &daemon(spec, &account, config),
            &SystemDaemonHost,
            DaemonWait::default(),
        )
        .map(|()| ServiceChange::default()),
        Mode::Unavailable(account, config) => Err(launchd_daemon::unavailable_refusal(&daemon(
            spec, &account, config,
        ))),
        Mode::Agent => install_agent(spec).map(|()| ServiceChange::default()),
    }
}

fn install_agent(spec: &ServiceSpec) -> Result<(), String> {
    let dir = unit_dir()?;
    std::fs::create_dir_all(&dir).map_err(|e| format!("create {}: {e}", dir.display()))?;

    let domain = gui_domain();
    // Adoption ordering is load-bearing: stop and remove any pre-rename job
    // before launchd can start the new identity against the same data dir.
    if let Some(legacy) = spec.legacy.as_ref() {
        let _ = evict_legacy(legacy);
    }

    let path = plist_path(&spec.label)?;
    std::fs::write(&path, plist_contents(spec))
        .map_err(|e| format!("write {}: {e}", path.display()))?;

    let target = format!("{domain}/{}", spec.label);
    // Idempotent: replaces any instance already loaded.
    super::replace_launchd_job(&SystemLaunchctl, &domain, &target, &path.to_string_lossy())?;
    // RunAtLoad should start it, but a non-destructive kickstart makes "running
    // now" explicit if launchd has not scheduled it yet. Do not use `-k` here:
    // bootstrap may already have started the new process, and killing that fresh
    // process immediately puts its replacement behind launchd's crash throttle.
    let _ = kickstart_command(&target, false).output();
    Ok(())
}

/// The real `launchctl`, in this user's GUI domain.
struct SystemLaunchctl;

/// The real launchd and `plutil`, for the executor's LaunchDaemon. Nothing
/// here writes to the system domain.
struct SystemDaemonHost;

impl DaemonHost for SystemDaemonHost {
    fn read_plist(&self, path: &Path) -> Result<Option<serde_json::Value>, String> {
        if !path.exists() {
            return Ok(None);
        }
        let out = crate::spawn::command("plutil")
            .args(["-convert", "json", "-o", "-"])
            .arg(path)
            .output()
            .map_err(|error| format!("plutil {}: {error}", path.display()))?;
        if !out.status.success() {
            return Err(format!(
                "plutil could not read {}: {}",
                path.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        serde_json::from_slice(&out.stdout)
            .map(Some)
            .map_err(|error| format!("parse {} as plutil rendered it: {error}", path.display()))
    }

    fn print(&self, target: &str) -> Result<Option<String>, String> {
        let out = crate::spawn::command("launchctl")
            .args(["print", target])
            .output()
            .map_err(|error| format!("launchctl print {target} could not run: {error}"))?;
        if out.status.success() {
            return Ok(Some(String::from_utf8_lossy(&out.stdout).into_owned()));
        }
        // 113 is launchd's "Could not find service in domain": an answer, not
        // a failure to ask.
        if out.status.code() == Some(113) {
            return Ok(None);
        }
        Err(format!(
            "launchctl print {target} failed ({}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }

    fn terminate(&self, pid: u32) -> Result<(), String> {
        let pid = libc::pid_t::try_from(pid).map_err(|_| format!("pid {pid} is out of range"))?;
        // SAFETY: kill has no memory preconditions.
        if unsafe { libc::kill(pid, libc::SIGTERM) } == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            return Ok(());
        }
        Err(format!("SIGTERM pid {pid}: {error}"))
    }

    fn evict_agent(&self, label: &str) -> Result<bool, String> {
        let had = plist_path(label).is_ok_and(|path| path.exists())
            || super::Launchctl::print(&SystemLaunchctl, &format!("{}/{label}", gui_domain()))
                .is_some();
        if had {
            evict_legacy(&LegacyIdentity {
                label: Some(label.to_string()),
                ..LegacyIdentity::default()
            })?;
        }
        Ok(had)
    }

    fn sleep(&self, duration: std::time::Duration) {
        std::thread::sleep(duration);
    }
}

fn launchctl_outcome(
    verb: &str,
    output: std::io::Result<std::process::Output>,
) -> Result<(), String> {
    match output {
        Ok(out) if out.status.success() => Ok(()),
        Ok(out) => Err(String::from_utf8_lossy(&out.stderr).trim().to_string()),
        Err(error) => Err(format!("launchctl {verb} could not run: {error}")),
    }
}

impl super::Launchctl for SystemLaunchctl {
    fn bootout(&self, target: &str) -> Result<(), String> {
        launchctl_outcome(
            "bootout",
            crate::spawn::command("launchctl")
                .args(["bootout", target])
                .output(),
        )
    }

    fn print(&self, target: &str) -> Option<String> {
        crate::spawn::command("launchctl")
            .args(["print", target])
            .output()
            .ok()
            .filter(|out| out.status.success())
            .map(|out| String::from_utf8_lossy(&out.stdout).into_owned())
    }

    fn bootstrap(&self, domain: &str, plist: &str) -> Result<(), String> {
        launchctl_outcome(
            "bootstrap",
            crate::spawn::command("launchctl")
                .args(["bootstrap", domain, plist])
                .output(),
        )
    }

    fn pause(&self, interval: std::time::Duration) {
        std::thread::sleep(interval);
    }
}

/// File-only self-heal for template drift: when launchd spawned this process
/// from an installed plist whose contents no longer match what
/// [`plist_contents`] generates, rewrite the file in place. No
/// bootout/bootstrap — that would kill this very process — so the refreshed
/// plist (e.g. a `ProcessType` change) applies at the next launchd respawn
/// (reboot, crash, or explicit service restart).
///
/// Never runs for cargo/dev/manual invocations: those are not launchd children
/// (parent pid != 1), and must not clobber the installed service's plist with
/// their own exe path and environment.
///
/// The executor's LaunchDaemon is root's, so it is never rewritten: drift is
/// logged with the root command that renders it again, and the job keeps
/// running under the plist it has.
pub fn refresh_if_stale(spec: &ServiceSpec) {
    // SAFETY: getppid() is infallible and has no preconditions.
    if unsafe { libc::getppid() } != 1 {
        return;
    }
    match mode(spec) {
        Mode::Agent => {}
        Mode::Daemon(account, config) => {
            let drift = daemon_drift(&daemon(spec, &account, config));
            if !drift.is_empty() {
                tracing::warn!(
                    drift = %drift.join("; "),
                    "this executor's LaunchDaemon differs from what this build runs; it keeps running as registered"
                );
            }
            return;
        }
        Mode::Unavailable(..) => return,
    }
    let Ok(path) = plist_path(&spec.label) else {
        return;
    };
    let Ok(existing) = std::fs::read_to_string(&path) else {
        return; // not installed (or unreadable) — nothing to refresh
    };
    let desired = plist_contents(spec);
    if existing == desired {
        return;
    }
    match std::fs::write(&path, &desired) {
        Ok(()) => tracing::info!(
            "launchd plist template drifted; rewrote {} (takes effect at the next launchd respawn)",
            path.display()
        ),
        Err(e) => tracing::warn!("launchd plist refresh: write {}: {e}", path.display()),
    }
}

/// The plist's drift, plus a log file launchd would append to that this
/// account does not own: the root step creates both logs as the account, and
/// one owned by root (or a symlink) means it did not.
fn daemon_drift(daemon: &ExecutorDaemon<'_>) -> Vec<String> {
    use std::os::unix::fs::MetadataExt;
    let remedy = launchd_daemon::daemon_setup_remedy(
        &daemon.account.name,
        &launchd_daemon::daemon_setup_overrides(daemon),
    );
    let mut drift: Vec<String> = launchd_daemon::drift(daemon, &SystemDaemonHost)
        .into_iter()
        .map(|entry| format!("{entry}; to register it again, {remedy}"))
        .collect();
    // SAFETY: getuid() is infallible and has no preconditions.
    let uid = unsafe { libc::getuid() };
    for stream in ["out", "err"] {
        let log = daemon.log_file(stream);
        match std::fs::symlink_metadata(&log) {
            Ok(meta) if meta.file_type().is_symlink() => drift.push(format!(
                "the launchd log {} is a symlink; to recreate it, {remedy}",
                log.display()
            )),
            Ok(meta) if meta.uid() != uid => drift.push(format!(
                "the launchd log {} is owned by uid {}, not {}; to recreate it, {remedy}",
                log.display(),
                meta.uid(),
                daemon.account.name
            )),
            _ => {}
        }
    }
    drift
}

pub fn uninstall(spec: &ServiceSpec) -> Result<ServiceChange, String> {
    match mode(spec) {
        Mode::Daemon(account, config) => launchd_daemon::withdraw(
            &daemon(spec, &account, config),
            &SystemDaemonHost,
            DaemonWait::default(),
        )
        .map(|removal| ServiceChange {
            retained_registration: Some(removal),
            ..ServiceChange::default()
        }),
        Mode::Agent | Mode::Unavailable(..) => {
            uninstall_agent(spec).map(|()| ServiceChange::default())
        }
    }
}

pub fn unregister_from_within(spec: &ServiceSpec) -> Result<(), String> {
    match mode(spec) {
        Mode::Daemon(account, config) => launchd_daemon::unregister_from_within(
            &daemon(spec, &account, config),
            &SystemDaemonHost,
        ),
        Mode::Agent | Mode::Unavailable(..) => uninstall_agent(spec),
    }
}

pub fn registration_withdrawn(spec: &ServiceSpec) -> Option<String> {
    let Mode::Daemon(account, config) = mode(spec) else {
        return None;
    };
    let daemon = daemon(spec, &account, config);
    let marker = daemon.marker();
    (!marker.exists()).then(|| {
        format!(
            "this executor's LaunchDaemon {} is registered but its installed marker {} is absent, \
             so it is not installed; `cairn-exec service install` starts it",
            daemon.label(),
            marker.display()
        )
    })
}

pub fn registration_report(spec: &ServiceSpec) -> RegistrationReport {
    match mode(spec) {
        Mode::Daemon(account, config) => {
            let daemon = daemon(spec, &account, config);
            RegistrationReport {
                launchd_domain: Some("system".into()),
                registration: Some(ServiceRegistration {
                    label: daemon.label(),
                    path: daemon.plist_path(),
                }),
                drift: daemon_drift(&daemon),
            }
        }
        Mode::Agent => RegistrationReport {
            launchd_domain: Some(gui_domain()),
            registration: plist_path(&spec.label)
                .ok()
                .map(|path| ServiceRegistration {
                    label: spec.label.clone(),
                    path,
                }),
            drift: Vec::new(),
        },
        Mode::Unavailable(..) => RegistrationReport::default(),
    }
}

fn uninstall_agent(spec: &ServiceSpec) -> Result<(), String> {
    let target = format!("{}/{}", gui_domain(), spec.label);
    let _ = crate::spawn::command("launchctl")
        .args(["bootout", &target])
        .output();
    if let Ok(path) = plist_path(&spec.label) {
        if path.exists() {
            std::fs::remove_file(&path).map_err(|e| format!("remove {}: {e}", path.display()))?;
        }
    }
    Ok(())
}

/// `launchctl bootout` the job and its pre-rename label. Bootout both stops the
/// process and removes the job from the GUI domain, so `KeepAlive` has nothing
/// left to respawn until the next login or bootstrap.
///
/// The executor's LaunchDaemon cannot be booted out by its account; it is
/// stopped as an uninstall stops it, by withdrawing its marker.
pub fn stop(spec: &ServiceSpec) -> Result<(), String> {
    if let Mode::Daemon(account, config) = mode(spec) {
        return launchd_daemon::withdraw(
            &daemon(spec, &account, config),
            &SystemDaemonHost,
            DaemonWait::default(),
        )
        .map(|_| ());
    }
    let domain = gui_domain();
    let legacy = spec
        .legacy
        .as_ref()
        .and_then(|legacy| legacy.label.as_deref());
    super::stop_each(
        std::iter::once(spec.label.as_str()).chain(legacy),
        |label| {
            let target = format!("{domain}/{label}");
            let output = crate::spawn::command("launchctl")
                .args(["bootout", &target])
                .output()
                .map_err(|error| format!("launchctl bootout {target}: {error}"))?;
            if output.status.success() {
                return Ok(());
            }
            let stderr = String::from_utf8_lossy(&output.stderr);
            let lower = stderr.to_lowercase();
            if lower.contains("not bootstrapped")
                || lower.contains("no such process")
                || lower.contains("could not find")
            {
                Ok(())
            } else {
                Err(format!(
                    "launchctl bootout {target} failed: {}",
                    stderr.trim()
                ))
            }
        },
    )
}

/// Bounce the launchd job in place with `launchctl kickstart -k` — no plist
/// rewrite, no bootout/bootstrap flap. Falls back to a full [`install`] when the
/// job is on disk but not bootstrapped in this GUI domain (kickstart then fails
/// to resolve the service).
///
/// The executor's LaunchDaemon restarts through [`install`], which SIGTERMs
/// the running process and lets PathState start the next.
pub fn restart(spec: &ServiceSpec) -> Result<(), String> {
    if !matches!(mode(spec), Mode::Agent) {
        return install(spec).map(|_| ());
    }
    let target = format!("{}/{}", gui_domain(), spec.label);
    let out = kickstart_command(&target, true)
        .output()
        .map_err(|e| format!("launchctl kickstart {target}: {e}"))?;
    if out.status.success() {
        return Ok(());
    }
    tracing::info!(
        "launchctl kickstart {target} failed ({}); falling back to bootstrap via install",
        String::from_utf8_lossy(&out.stderr).trim()
    );
    install_agent(spec)
}

/// For the executor's LaunchDaemon: registered, and installed by `service
/// install` since the last uninstall. The registration outlives an uninstall,
/// so its existence alone would read every uninstalled executor as installed.
pub fn is_installed(spec: &ServiceSpec) -> bool {
    match mode(spec) {
        Mode::Daemon(account, config) => daemon(spec, &account, config).marker().is_file(),
        Mode::Agent | Mode::Unavailable(..) => {
            plist_path(&spec.label).map(|p| p.exists()).unwrap_or(false)
        }
    }
}

/// The `launchctl print` target `spec` is answered from.
fn print_target(spec: &ServiceSpec) -> String {
    match mode(spec) {
        Mode::Daemon(account, config) => daemon(spec, &account, config).target(),
        Mode::Agent | Mode::Unavailable(..) => format!("{}/{}", gui_domain(), spec.label),
    }
}

/// For the executor's LaunchDaemon: loaded in `system` and armed by its
/// installed marker, as the Windows task counts only while its marker stands.
/// A withdrawn daemon stays loaded, because only root can boot it out, yet
/// launchd runs nothing for it; reading it as loaded would make a rollback
/// that withdrew it look like one that failed.
pub fn is_loaded(spec: &ServiceSpec) -> bool {
    if let Mode::Daemon(account, config) = mode(spec) {
        let daemon = daemon(spec, &account, config);
        return daemon.marker().is_file()
            && super::Launchctl::print(&SystemLaunchctl, &daemon.target()).is_some();
    }
    super::Launchctl::print(&SystemLaunchctl, &print_target(spec)).is_some()
}

pub fn location(spec: &ServiceSpec) -> Option<PathBuf> {
    match mode(spec) {
        Mode::Daemon(account, config) => Some(daemon(spec, &account, config).plist_path()),
        Mode::Agent | Mode::Unavailable(..) => plist_path(&spec.label).ok(),
    }
}

pub fn runtime(spec: &ServiceSpec) -> Option<super::ServiceRuntime> {
    let target = print_target(spec);
    let out = crate::spawn::command("launchctl")
        .args(["print", &target])
        .output()
        .ok()
        .filter(|out| out.status.success())?;
    Some(super::parse_launchctl_print(&String::from_utf8_lossy(
        &out.stdout,
    )))
}

pub fn recent_log(spec: &ServiceSpec, lines: usize) -> Option<String> {
    let path = match mode(spec) {
        Mode::Daemon(account, config) => daemon(spec, &account, config).log_file("err"),
        Mode::Agent | Mode::Unavailable(..) => PathBuf::from(spec.log_path("err")),
    };
    let log = std::fs::read(path).ok()?;
    Some(super::tail_lines(&String::from_utf8_lossy(&log), lines))
}

/// The LaunchAgent registered under `identity`'s label: its plist, read through
/// `plutil` so every plist encoding parses the same way, and launchd's account
/// of its process.
pub fn describe_unit(identity: &LegacyIdentity) -> Result<Option<RegisteredUnit>, String> {
    let Some(label) = identity.label.as_deref() else {
        return Ok(None);
    };
    let path = plist_path(label)?;
    let target = format!("{}/{label}", gui_domain());
    let runtime = crate::spawn::command("launchctl")
        .args(["print", &target])
        .output()
        .ok()
        .filter(|out| out.status.success())
        .map(|out| super::parse_launchctl_print(&String::from_utf8_lossy(&out.stdout)));
    let present = path.exists();
    if !present && runtime.is_none() {
        return Ok(None);
    }
    let description = if present {
        let out = crate::spawn::command("plutil")
            .args(["-convert", "json", "-o", "-"])
            .arg(&path)
            .output()
            .map_err(|error| format!("plutil {}: {error}", path.display()))?;
        if !out.status.success() {
            return Err(format!(
                "plutil could not read {}: {}",
                path.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        parse_launchd_plist_json(&String::from_utf8_lossy(&out.stdout))?
    } else {
        Default::default()
    };
    Ok(Some(RegisteredUnit {
        name: label.to_string(),
        location: present.then_some(path),
        description,
        runtime,
        command_line: None,
    }))
}

/// Boot the job out of the GUI domain, which stops its process, and remove its
/// plist so nothing bootstraps it again at the next login.
pub fn evict_legacy(identity: &LegacyIdentity) -> Result<(), String> {
    let Some(label) = identity.label.as_deref() else {
        return Ok(());
    };
    let target = format!("{}/{label}", gui_domain());
    let booted_out = crate::spawn::command("launchctl")
        .args(["bootout", &target])
        .output();
    // Nothing loaded is an error from launchctl and not one here; a job still
    // loaded afterwards is, whatever bootout said, because it keeps respawning.
    let still_loaded = crate::spawn::command("launchctl")
        .args(["print", &target])
        .output()
        .is_ok_and(|out| out.status.success());
    if still_loaded {
        return Err(match booted_out {
            Ok(out) => format!(
                "launchctl bootout {target} left it loaded: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ),
            Err(error) => format!("launchctl bootout {target}: {error}"),
        });
    }
    let path = plist_path(label)?;
    if path.exists() {
        std::fs::remove_file(&path).map_err(|e| format!("remove {}: {e}", path.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(command: &Command) -> Vec<String> {
        command
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn install_kickstart_never_kills_the_freshly_bootstrapped_daemon() {
        assert_eq!(
            args(&kickstart_command("gui/501/computer.cairn.orch", false)),
            ["kickstart", "gui/501/computer.cairn.orch"]
        );
    }

    #[test]
    fn explicit_restart_still_replaces_the_running_process() {
        assert_eq!(
            args(&kickstart_command("gui/501/computer.cairn.orch", true)),
            ["kickstart", "-k", "gui/501/computer.cairn.orch"]
        );
    }
}
