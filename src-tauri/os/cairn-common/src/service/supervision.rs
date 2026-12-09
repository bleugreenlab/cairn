//! Positive proof that this process is the one its service manager supervises,
//! and that the manager will start it again after a failed exit.
//!
//! A runner may end itself deliberately only when something is certain to start
//! a successor; otherwise ending itself turns a degraded runner into no runner.
//! So the answer is [`SupervisionProof::Supervised`] only when every check
//! passes, and anything short of that (a disagreement, an error, a timeout)
//! is [`SupervisionProof::NotSupervised`] with the reason.
//!
//! Cheaper signals are deliberately not trusted. `XPC_SERVICE_NAME` is
//! inherited by every child of the job, agent shells and build-slot dev
//! instances included, and `getppid() == 1` is equally true of an orphan, which
//! is reparented to launchd. Only the manager's own account of which pid it
//! runs tells the installed runner from a hand-started one beside it.

use std::time::{Duration, Instant};

/// Whether a deliberate exit of this process would be followed by a fresh
/// one, and if not, why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SupervisionProof {
    Supervised,
    NotSupervised(String),
}

impl SupervisionProof {
    pub fn is_supervised(&self) -> bool {
        matches!(self, Self::Supervised)
    }

    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Supervised => None,
            Self::NotSupervised(reason) => Some(reason),
        }
    }
}

/// Asks whether this process is supervised. A trait so a test can stand one in.
pub trait SupervisorProbe: Send + Sync {
    fn probe(&self) -> SupervisionProof;
}

/// The most one probe may spend across every subprocess it runs.
pub const PROBE_BUDGET: Duration = Duration::from_secs(5);

/// The installed runner's probe: launchd's `computer.cairn.orch` job on macOS,
/// the `cairn-orch.service` user unit on Linux, and nothing on Windows, whose
/// Run-key autostart has no restart policy.
pub struct RunnerSupervisorProbe;

impl SupervisorProbe for RunnerSupervisorProbe {
    fn probe(&self) -> SupervisionProof {
        platform_probe(Instant::now() + PROBE_BUDGET)
    }
}

#[cfg(target_os = "macos")]
fn platform_probe(deadline: Instant) -> SupervisionProof {
    use std::process::Command;
    let label = super::RUNNER_LABEL;
    // SAFETY: getuid() is infallible and has no preconditions.
    let uid = unsafe { libc::getuid() };
    let target = format!("gui/{uid}/{label}");
    let print = match run_bounded(Command::new("launchctl").args(["print", &target]), deadline) {
        Ok(out) if out.status.success() => String::from_utf8_lossy(&out.stdout).into_owned(),
        Ok(_) => return SupervisionProof::NotSupervised(format!("launchd has no {label} job")),
        Err(error) => {
            return SupervisionProof::NotSupervised(format!("launchctl print {target}: {error}"))
        }
    };
    let plist = match super::resolved_unit_dir(&["Library", "LaunchAgents"]) {
        Ok(dir) => dir.join(format!("{label}.plist")),
        Err(error) => return SupervisionProof::NotSupervised(error),
    };
    let json = match run_bounded(
        Command::new("plutil")
            .args(["-convert", "json", "-o", "-"])
            .arg(&plist),
        deadline,
    ) {
        Ok(out) if out.status.success() => String::from_utf8_lossy(&out.stdout).into_owned(),
        Ok(out) => {
            return SupervisionProof::NotSupervised(format!(
                "plutil could not read {}: {}",
                plist.display(),
                String::from_utf8_lossy(&out.stderr).trim()
            ))
        }
        Err(error) => {
            return SupervisionProof::NotSupervised(format!("plutil {}: {error}", plist.display()))
        }
    };
    judge_launchd(&print, &json, std::process::id())
}

#[cfg(target_os = "linux")]
fn platform_probe(deadline: Instant) -> SupervisionProof {
    use std::process::Command;
    let unit = super::RUNNER_UNIT;
    let cgroup = match std::fs::read_to_string("/proc/self/cgroup") {
        Ok(cgroup) => cgroup,
        Err(error) => {
            return SupervisionProof::NotSupervised(format!("read /proc/self/cgroup: {error}"))
        }
    };
    let show = match run_bounded(
        Command::new("systemctl").args([
            "--user",
            "show",
            unit,
            &format!("--property={SYSTEMD_PROOF_PROPERTIES}"),
        ]),
        deadline,
    ) {
        Ok(out) if out.status.success() => String::from_utf8_lossy(&out.stdout).into_owned(),
        Ok(out) => {
            return SupervisionProof::NotSupervised(format!(
                "systemctl --user show {unit}: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ))
        }
        Err(error) => {
            return SupervisionProof::NotSupervised(format!(
                "systemctl --user show {unit}: {error}"
            ))
        }
    };
    judge_systemd(&cgroup, unit, &show, std::process::id())
}

#[cfg(target_os = "windows")]
fn platform_probe(_deadline: Instant) -> SupervisionProof {
    SupervisionProof::NotSupervised("no service manager restarts the runner on Windows".to_owned())
}

#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
fn platform_probe(_deadline: Instant) -> SupervisionProof {
    SupervisionProof::NotSupervised("no service manager is known on this platform".to_owned())
}

/// Judge launchd's account of the runner job (`launchctl print`) and its
/// installed plist (as `plutil -convert json` renders it) for `own_pid`.
#[cfg(any(target_os = "macos", test))]
pub fn judge_launchd(print: &str, plist_json: &str, own_pid: u32) -> SupervisionProof {
    let label = super::RUNNER_LABEL;
    let runtime = super::parse_launchctl_print(print);
    if !runtime.running {
        return SupervisionProof::NotSupervised(format!("launchd's {label} job is not running"));
    }
    match runtime.pid {
        Some(pid) if pid == own_pid => {}
        Some(pid) => {
            return SupervisionProof::NotSupervised(format!(
                "launchd's {label} job is pid {pid}, not this process (pid {own_pid})"
            ))
        }
        None => {
            return SupervisionProof::NotSupervised(format!("launchd's {label} job reports no pid"))
        }
    }
    match launchd_relaunches_failed_exit(plist_json) {
        Ok(()) => SupervisionProof::Supervised,
        Err(reason) => SupervisionProof::NotSupervised(reason),
    }
}

/// Whether a plist's `KeepAlive` relaunches a process that exits non-zero.
/// Only `true` and `{SuccessfulExit: false}` promise that; `false`,
/// `{SuccessfulExit: true}`, `PathState`, and every other shape do not.
pub fn launchd_relaunches_failed_exit(plist_json: &str) -> Result<(), String> {
    let plist: serde_json::Value = serde_json::from_str(plist_json)
        .map_err(|error| format!("the LaunchAgent plist could not be parsed: {error}"))?;
    match plist.get("KeepAlive") {
        Some(serde_json::Value::Bool(true)) => Ok(()),
        Some(serde_json::Value::Object(policy))
            if policy.len() == 1
                && policy.get("SuccessfulExit") == Some(&serde_json::Value::Bool(false)) =>
        {
            Ok(())
        }
        None | Some(serde_json::Value::Bool(false)) => Err(
            "the LaunchAgent does not keep the runner alive, so launchd would not relaunch it"
                .to_owned(),
        ),
        Some(other) => Err(format!(
            "the LaunchAgent's KeepAlive is {other}, which does not promise to relaunch a failed exit"
        )),
    }
}

/// The `systemctl show` properties [`judge_systemd`] reads.
pub const SYSTEMD_PROOF_PROPERTIES: &str = "ActiveState,SubState,MainPID,Restart";

/// Judge `/proc/self/cgroup` and `systemctl --user show <unit>
/// --property=`[`SYSTEMD_PROOF_PROPERTIES`] for `own_pid`: in the unit's
/// cgroup, the unit active and running (not stopping), its main pid this one,
/// and a `Restart=` that relaunches a non-zero exit.
#[cfg(any(target_os = "linux", test))]
pub fn judge_systemd(
    proc_self_cgroup: &str,
    unit: &str,
    show: &str,
    own_pid: u32,
) -> SupervisionProof {
    if !super::cgroup_is_unit(proc_self_cgroup, unit) {
        return SupervisionProof::NotSupervised(format!(
            "this process is not in the {unit} cgroup"
        ));
    }
    let property = |name: &str| {
        show.lines().find_map(|line| {
            line.trim()
                .split_once('=')
                .filter(|(key, _)| *key == name)
                .map(|(_, value)| value.to_owned())
        })
    };
    let active = property("ActiveState").unwrap_or_default();
    let sub = property("SubState").unwrap_or_default();
    if active != "active" || sub != "running" {
        return SupervisionProof::NotSupervised(format!(
            "systemd reports {unit} as {active}/{sub}, not active/running"
        ));
    }
    match property("MainPID").and_then(|pid| pid.parse::<u32>().ok()) {
        Some(pid) if pid == own_pid => {}
        Some(pid) => {
            return SupervisionProof::NotSupervised(format!(
                "systemd's {unit} main pid is {pid}, not this process (pid {own_pid})"
            ))
        }
        None => {
            return SupervisionProof::NotSupervised(format!(
                "systemd reports no main pid for {unit}"
            ))
        }
    }
    match property("Restart").as_deref() {
        Some("always" | "on-failure") => SupervisionProof::Supervised,
        Some(policy) => SupervisionProof::NotSupervised(format!(
            "{unit} has Restart={policy}, which does not relaunch a failed exit"
        )),
        None => SupervisionProof::NotSupervised(format!("systemd reports no Restart= for {unit}")),
    }
}

/// Run `command` to completion, or kill and reap it at `deadline`. Unlike
/// `Command::output`, which waits as long as the child does, a probe that asks
/// a hung service manager must still answer.
#[cfg(any(target_os = "macos", target_os = "linux", test))]
pub fn run_bounded(
    command: &mut std::process::Command,
    deadline: Instant,
) -> Result<std::process::Output, String> {
    use std::io::Read;
    use std::process::Stdio;
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("could not start: {error}"))?;
    // Drained on threads of their own so a child that fills a pipe cannot
    // block on it while this waits for it to exit.
    let drain = |pipe: Option<Box<dyn Read + Send>>| {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            if let Some(mut pipe) = pipe {
                let _ = pipe.read_to_end(&mut bytes);
            }
            let _ = sender.send(bytes);
        });
        receiver
    };
    let stdout = drain(child.stdout.take().map(|pipe| Box::new(pipe) as _));
    let stderr = drain(child.stderr.take().map(|pipe| Box::new(pipe) as _));
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("did not answer in time and was killed".to_owned());
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(10)),
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("could not be waited on: {error}"));
            }
        }
    };
    let collect = |receiver: std::sync::mpsc::Receiver<Vec<u8>>| {
        receiver
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_default()
    };
    Ok(std::process::Output {
        status,
        stdout: collect(stdout),
        stderr: collect(stderr),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const PRINT_RUNNING: &str = "gui/501/computer.cairn.orch = {\n\tactive count = 1\n\tpath = /Users/me/Library/LaunchAgents/computer.cairn.orch.plist\n\tstate = running\n\tprogram = /Applications/cairn.app/Contents/MacOS/cairn-orch\n\truns = 1\n\tpid = 53971\n\tlast exit code = (never exited)\n}\n";

    /// The operator's Mac on 12-09: launchd's job runs pid 53971 from the
    /// installed app, and a hand-started debug runner beside it (pid 41817)
    /// shares nothing with it but the binary's name.
    #[test]
    fn only_the_pid_launchd_runs_with_a_relaunching_keep_alive_is_supervised() {
        let keep_alive = r#"{"Label":"computer.cairn.orch","KeepAlive":true}"#;
        assert_eq!(
            judge_launchd(PRINT_RUNNING, keep_alive, 53971),
            SupervisionProof::Supervised
        );
        let other = judge_launchd(PRINT_RUNNING, keep_alive, 41817);
        assert!(
            other
                .reason()
                .unwrap()
                .contains("pid 53971, not this process"),
            "{other:?}"
        );
        let stopped = PRINT_RUNNING.replace("state = running", "state = not running");
        assert!(!judge_launchd(&stopped, keep_alive, 53971).is_supervised());
        let only_on_success = r#"{"KeepAlive":{"SuccessfulExit":true}}"#;
        assert!(!judge_launchd(PRINT_RUNNING, only_on_success, 53971).is_supervised());
    }

    #[test]
    fn keep_alive_shapes_that_relaunch_exit_75() {
        for accepted in [
            r#"{"KeepAlive":true}"#,
            r#"{"KeepAlive":{"SuccessfulExit":false}}"#,
        ] {
            assert_eq!(
                launchd_relaunches_failed_exit(accepted),
                Ok(()),
                "{accepted}"
            );
        }
        for rejected in [
            r#"{}"#,
            r#"{"KeepAlive":false}"#,
            r#"{"KeepAlive":{"SuccessfulExit":true}}"#,
            r#"{"KeepAlive":{"PathState":{"/tmp/x":true}}}"#,
            r#"{"KeepAlive":{"SuccessfulExit":false,"Crashed":true}}"#,
            "not json",
        ] {
            assert!(
                launchd_relaunches_failed_exit(rejected).is_err(),
                "{rejected}"
            );
        }
    }

    #[test]
    fn systemd_must_run_this_pid_in_its_cgroup_and_restart_a_failure() {
        let cgroup =
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/cairn-orch.service\n";
        let show = |active: &str, sub: &str, pid: u32, restart: &str| {
            format!("ActiveState={active}\nSubState={sub}\nMainPID={pid}\nRestart={restart}\n")
        };
        let unit = "cairn-orch.service";
        for restart in ["always", "on-failure"] {
            assert_eq!(
                judge_systemd(cgroup, unit, &show("active", "running", 10, restart), 10),
                SupervisionProof::Supervised
            );
        }
        for (cgroup, shown) in [
            (
                "0::/user.slice/session-2.scope\n",
                show("active", "running", 10, "always"),
            ),
            (cgroup, show("deactivating", "stop-sigterm", 10, "always")),
            (cgroup, show("active", "running", 11, "always")),
            (cgroup, show("active", "running", 10, "on-abnormal")),
            (cgroup, show("active", "running", 10, "on-abort")),
            (cgroup, show("active", "running", 10, "no")),
        ] {
            let judged = judge_systemd(cgroup, unit, &shown, 10);
            assert!(!judged.is_supervised(), "{shown}: {judged:?}");
        }
    }

    /// A child that outlives the deadline is killed and reaped, and the probe
    /// answers within the deadline rather than with the child.
    #[cfg(unix)]
    #[test]
    fn a_bounded_run_kills_and_reaps_a_child_past_its_deadline() {
        let started = Instant::now();
        let outcome = run_bounded(
            std::process::Command::new("sleep").arg("30"),
            started + Duration::from_millis(200),
        );
        assert!(outcome.unwrap_err().contains("killed"));
        assert!(started.elapsed() < PROBE_BUDGET);
        let echoed = run_bounded(
            std::process::Command::new("echo").arg("state = running"),
            Instant::now() + PROBE_BUDGET,
        )
        .unwrap();
        assert!(echoed.status.success());
        assert_eq!(String::from_utf8_lossy(&echoed.stdout), "state = running\n");
    }
}
