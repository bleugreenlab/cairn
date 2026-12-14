use std::cell::{Cell, RefCell};
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::*;
use crate::service::MacosAutostart;

const GOLDEN: &str = include_str!("../testdata/executor-daemon.golden.plist");

fn account() -> DaemonAccount {
    DaemonAccount {
        name: "cairnrelease".into(),
        group: "staff".into(),
        home: PathBuf::from("/Users/cairnrelease"),
        temp_dir: "/var/folders/zz/zyxvpxvq6csfxvn_n0000000000000/T/".into(),
    }
}

fn exe() -> PathBuf {
    PathBuf::from("/Users/cairnrelease/.local/bin/cairn-exec")
}

/// The golden fixture's config: a directory name with `&`, `<`, `>` and a
/// space, so both renderers' escaping is pinned by the one file.
fn odd_config() -> PathBuf {
    PathBuf::from("/Users/cairnrelease/R&D <ops>/executor.json")
}

fn render(account: &DaemonAccount, config: &Path) -> String {
    executor_daemon_plist(&ExecutorDaemon {
        account,
        executable: &exe(),
        config,
    })
}

#[test]
fn the_template_carries_exactly_the_placeholders_the_generator_fills() {
    let mut found: Vec<&str> = EXECUTOR_DAEMON_TEMPLATE
        .split('@')
        .skip(1)
        .step_by(2)
        .collect();
    found.sort_unstable();
    found.dedup();
    let mut wanted = EXECUTOR_DAEMON_PLACEHOLDERS.to_vec();
    wanted.sort_unstable();
    assert_eq!(found, wanted);
    let rendered = render(&account(), &odd_config());
    assert!(!rendered.contains('@'), "a placeholder was left unfilled");
    assert!(!rendered.contains('\r'));
}

/// The setup script's dry run is compared with the same file
/// (`scripts/setup-self-hosted-runner-macos.test.ts`), so the two renderers
/// cannot drift apart.
#[test]
fn the_render_is_the_golden_plist() {
    assert_eq!(render(&account(), &odd_config()), GOLDEN);
}

/// The shape the plan settled, read back through the parser the verifier uses.
#[test]
fn the_daemon_runs_as_the_account_in_its_own_session_while_the_marker_exists() {
    let plist = plist_to_json(GOLDEN).unwrap();
    let key = |name: &str| plist.get(name).cloned().unwrap_or(Value::Null);
    assert_eq!(key("Label"), "computer.cairn.exec.cairnrelease");
    assert_eq!(key("UserName"), "cairnrelease");
    assert_eq!(key("GroupName"), "staff");
    assert_eq!(key("InitGroups"), true);
    assert_eq!(key("SessionCreate"), true);
    assert_eq!(
        key("ProgramArguments"),
        serde_json::json!([
            "/Users/cairnrelease/.local/bin/cairn-exec",
            "run",
            "--config",
            "/Users/cairnrelease/R&D <ops>/executor.json"
        ])
    );
    assert_eq!(key("WorkingDirectory"), "/Users/cairnrelease");
    assert_eq!(
        key("EnvironmentVariables"),
        serde_json::json!({
            "HOME": "/Users/cairnrelease",
            "USER": "cairnrelease",
            "LOGNAME": "cairnrelease",
            "TMPDIR": "/var/folders/zz/zyxvpxvq6csfxvn_n0000000000000/T/"
        })
    );
    assert_eq!(
        key("KeepAlive"),
        serde_json::json!({"PathState": {"/Users/cairnrelease/R&D <ops>/exec.installed": true}})
    );
    assert_eq!(key("ThrottleInterval"), 5);
    assert_eq!(key("ExitTimeOut"), 15);
    assert_eq!(key("ProcessType"), "Interactive");
    assert_eq!(
        key("StandardErrorPath"),
        "/Users/cairnrelease/Library/Logs/computer.cairn.exec.cairnrelease/exec.err.log"
    );
    // launchd runs it only while the marker exists: never at load, and a
    // `SuccessfulExit` key would imply `RunAtLoad`.
    assert!(plist.get("RunAtLoad").is_none());
    assert!(plist.get("Program").is_none());
    assert!(!GOLDEN.contains("SuccessfulExit"));
}

#[test]
fn the_daemon_never_runs_as_root() {
    let plist = plist_to_json(EXECUTOR_DAEMON_TEMPLATE).unwrap();
    assert_eq!(plist.get("UserName"), Some(&Value::from("@USER@")));
    assert_eq!(plist.get("GroupName"), Some(&Value::from("@GROUP@")));
}

#[test]
fn labels_are_per_account_and_sanitized_bytewise() {
    assert_eq!(
        daemon_label("cairnrelease"),
        "computer.cairn.exec.cairnrelease"
    );
    assert_eq!(
        daemon_label("Ops.Team_1-a"),
        "computer.cairn.exec.Ops.Team_1-a"
    );
    assert_eq!(daemon_label("r&d ops/x"), "computer.cairn.exec.r_d_ops_x");
    // Each byte of a multibyte character, as `tr` in the C locale sees it.
    assert_eq!(daemon_label("é"), "computer.cairn.exec.__");
    assert_eq!(
        daemon_plist_path("computer.cairn.exec.cairnrelease"),
        Path::new("/Library/LaunchDaemons/computer.cairn.exec.cairnrelease.plist")
    );
}

#[test]
fn a_value_that_looks_like_a_placeholder_is_never_substituted_again() {
    let sneaky = DaemonAccount {
        home: PathBuf::from("/Users/@USER@"),
        ..account()
    };
    assert!(render(&sneaky, &odd_config()).contains("<string>/Users/@USER@</string>"));
}

/// Only the executor may run as a daemon, and a daemon, a deliberate root act,
/// wins over a login session.
#[test]
fn the_registration_is_detected_and_a_daemon_wins() {
    let executor = MacosAutostart::AgentOrDaemon {
        config: odd_config(),
    };
    let cases = [
        (true, true, Registration::Daemon),
        (true, false, Registration::Daemon),
        (false, true, Registration::Agent),
        (false, false, Registration::Unavailable),
    ];
    for (daemon, gui, wanted) in cases {
        assert_eq!(
            launchd_registration(&executor, daemon, gui),
            wanted,
            "{daemon} {gui}"
        );
        assert_eq!(
            launchd_registration(&MacosAutostart::LaunchAgent, daemon, gui),
            Registration::Agent,
            "the runner, {daemon} {gui}"
        );
    }
}

#[test]
fn the_installed_plist_as_plutil_renders_it_matches() {
    // `plutil -convert json` of the installed file: the same values, keys in
    // another order.
    let installed = serde_json::to_value(plist_to_json(GOLDEN).unwrap()).unwrap();
    let expected = plist_to_json(&render(&account(), &odd_config())).unwrap();
    assert_eq!(verify_executor_daemon(&expected, &installed), []);
}

#[test]
fn each_drifted_field_is_named_with_both_values() {
    let expected = plist_to_json(GOLDEN).unwrap();
    let mut installed = expected.clone();
    let map = installed.as_object_mut().unwrap();
    map.insert("SessionCreate".into(), Value::Bool(false));
    map.remove("GroupName");
    map.insert("RunAtLoad".into(), Value::Bool(true));

    let mismatches = verify_executor_daemon(&expected, &installed);
    let mut fields: Vec<&str> = mismatches.iter().map(|m| m.field.as_str()).collect();
    fields.sort_unstable();
    assert_eq!(fields, ["GroupName", "RunAtLoad", "SessionCreate"]);
    let shown: Vec<String> = mismatches.iter().map(ToString::to_string).collect();
    assert!(shown.contains(&"SessionCreate is `false`, expected `true`".to_string()));
    assert!(shown.contains(&"GroupName is (absent), expected `staff`".to_string()));
    assert!(shown.contains(&"RunAtLoad is `true`, expected (absent)".to_string()));
}

#[test]
fn the_remedy_names_only_the_paths_enrolment_did_not_default() {
    let account = account();
    let defaults = ExecutorDaemon {
        account: &account,
        executable: &exe(),
        config: Path::new("/Users/cairnrelease/.cairn-exec/executor.json"),
    };
    assert_eq!(daemon_setup_overrides(&defaults), Vec::<String>::new());
    let elsewhere = ExecutorDaemon {
        account: &account,
        executable: Path::new("/opt/it's/cairn-exec"),
        config: &odd_config(),
    };
    let overrides = daemon_setup_overrides(&elsewhere);
    assert_eq!(
        overrides,
        [
            "--executor-binary '/opt/it'\\''s/cairn-exec'",
            "--executor-config '/Users/cairnrelease/R&D <ops>/executor.json'",
        ]
    );
    let remedy = daemon_setup_remedy("cairnrelease", &overrides);
    assert!(remedy.contains("`sudo scripts/setup-self-hosted-runner-macos.sh --executor-daemon-user cairnrelease --executor-binary"));
    assert!(remedy.ends_with("then enroll the machine again"));
}

/// launchd as the account sees its daemon: loaded or not, and running a
/// process exactly while the marker exists (PathState), with a SIGTERMed
/// process replaced at the next look.
struct FakeLaunchd {
    plist: Option<Value>,
    loaded: bool,
    marker: PathBuf,
    pid: Cell<Option<u32>>,
    next_pid: Cell<u32>,
    /// Never starts a process, whatever the marker says.
    stuck: bool,
    /// Ignores SIGTERM.
    deaf: bool,
    /// `launchctl print` cannot be asked (from the start, or once a SIGTERM
    /// has been sent when `blind_after_terminate`).
    blind: Cell<bool>,
    blind_after_terminate: bool,
    /// Once armed, the home turns read-only, so the marker cannot be taken
    /// back.
    seal_home_when_armed: bool,
    calls: RefCell<Vec<String>>,
}

impl FakeLaunchd {
    fn new(config: &Path, running: Option<u32>) -> Self {
        Self {
            plist: Some(plist_to_json(&render_for(config)).unwrap()),
            loaded: true,
            marker: config.with_file_name(EXECUTOR_INSTALLED_MARKER),
            pid: Cell::new(running),
            next_pid: Cell::new(500),
            stuck: false,
            deaf: false,
            blind: Cell::new(false),
            blind_after_terminate: false,
            seal_home_when_armed: false,
            calls: RefCell::new(Vec::new()),
        }
    }

    fn calls(&self) -> Vec<String> {
        self.calls.borrow().clone()
    }
}

fn render_for(config: &Path) -> String {
    render(&account(), config)
}

impl DaemonHost for FakeLaunchd {
    fn read_plist(&self, _path: &Path) -> Result<Option<Value>, String> {
        Ok(self.plist.clone())
    }
    fn print(&self, target: &str) -> Result<Option<String>, String> {
        assert_eq!(target, "system/computer.cairn.exec.cairnrelease");
        if self.blind.get() {
            return Err("launchctl print could not run".into());
        }
        if !self.loaded {
            return Ok(None);
        }
        #[cfg(unix)]
        if self.seal_home_when_armed && self.marker.exists() {
            use std::os::unix::fs::PermissionsExt;
            let home = self.marker.parent().unwrap();
            std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o555)).unwrap();
        }
        if self.pid.get().is_none() && self.marker.exists() && !self.stuck {
            self.pid.set(Some(self.next_pid.get()));
            self.next_pid.set(self.next_pid.get() + 1);
        }
        Ok(Some(match self.pid.get() {
            Some(pid) => format!("{target} = {{\n\tstate = running\n\tpid = {pid}\n}}\n"),
            None => format!("{target} = {{\n\tstate = not running\n}}\n"),
        }))
    }
    fn terminate(&self, pid: u32) -> Result<(), String> {
        self.calls.borrow_mut().push(format!("terminate {pid}"));
        if self.blind_after_terminate {
            self.blind.set(true);
        }
        if !self.deaf && self.pid.get() == Some(pid) {
            self.pid.set(None);
        }
        Ok(())
    }
    fn evict_agent(&self, label: &str) -> Result<bool, String> {
        self.calls.borrow_mut().push(format!("evict {label}"));
        Ok(false)
    }
    fn sleep(&self, _duration: Duration) {}
}

const WAIT: DaemonWait = DaemonWait {
    poll: Duration::from_millis(1),
    timeout: Duration::from_millis(5),
};

struct Machine {
    _home: tempfile::TempDir,
    config: PathBuf,
    account: DaemonAccount,
}

impl Machine {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let config = home.path().join("executor.json");
        std::fs::write(&config, "{}").unwrap();
        Self {
            _home: home,
            config,
            account: account(),
        }
    }

    fn daemon(&self) -> ExecutorDaemon<'_> {
        ExecutorDaemon {
            account: &self.account,
            executable: Path::new("/Users/cairnrelease/.local/bin/cairn-exec"),
            config: &self.config,
        }
    }

    fn marker(&self) -> PathBuf {
        self.config.with_file_name(EXECUTOR_INSTALLED_MARKER)
    }
}

#[test]
fn install_starts_an_idle_daemon_by_writing_its_marker() {
    let machine = Machine::new();
    let launchd = FakeLaunchd::new(&machine.config, None);

    install(&machine.daemon(), &launchd, WAIT).unwrap();

    assert!(machine.marker().is_file());
    assert_eq!(launchd.pid.get(), Some(500));
    // Nothing to replace, and a LaunchAgent of this account is evicted so two
    // generations never run.
    assert_eq!(launchd.calls(), ["evict computer.cairn.exec"]);
}

/// A restart from the desktop and a re-enrolment both come here: the running
/// process is signalled, never kickstarted, and PathState starts the next.
#[test]
fn install_replaces_a_running_generation_by_signalling_it() {
    let machine = Machine::new();
    std::fs::write(machine.marker(), "").unwrap();
    let launchd = FakeLaunchd::new(&machine.config, Some(321));

    install(&machine.daemon(), &launchd, WAIT).unwrap();

    assert_eq!(
        launchd.calls(),
        ["evict computer.cairn.exec", "terminate 321"]
    );
    assert_eq!(launchd.pid.get(), Some(500));
}

#[test]
fn install_refuses_a_missing_drifted_or_unloaded_daemon_naming_the_root_step() {
    let machine = Machine::new();
    let remedy = "sudo scripts/setup-self-hosted-runner-macos.sh --executor-daemon-user cairnrelease --executor-config";

    let missing = FakeLaunchd {
        plist: None,
        ..FakeLaunchd::new(&machine.config, None)
    };
    let error = install(&machine.daemon(), &missing, WAIT).unwrap_err();
    assert!(
        error.contains("is not there") && error.contains(remedy),
        "{error}"
    );

    let mut drifted = FakeLaunchd::new(&machine.config, None);
    drifted.plist.as_mut().unwrap()["SessionCreate"] = Value::Bool(false);
    let error = install(&machine.daemon(), &drifted, WAIT).unwrap_err();
    assert!(
        error.contains("SessionCreate is `false`, expected `true`") && error.contains(remedy),
        "{error}"
    );

    let unloaded = FakeLaunchd {
        loaded: false,
        ..FakeLaunchd::new(&machine.config, None)
    };
    let error = install(&machine.daemon(), &unloaded, WAIT).unwrap_err();
    assert!(
        error.contains("not loaded") && error.contains(remedy),
        "{error}"
    );

    assert!(!machine.marker().exists(), "a refusal starts nothing");
}

/// A first install that times out leaves launchd nothing to start later; a
/// restart that times out keeps the marker that was already there.
#[test]
fn install_that_never_sees_the_process_names_the_log_and_takes_back_only_its_own_marker() {
    let machine = Machine::new();
    let launchd = FakeLaunchd {
        stuck: true,
        ..FakeLaunchd::new(&machine.config, None)
    };
    let error = install(&machine.daemon(), &launchd, WAIT).unwrap_err();
    assert!(
        error.contains(
            "/Users/cairnrelease/Library/Logs/computer.cairn.exec.cairnrelease/exec.err.log"
        ),
        "{error}"
    );
    assert!(
        !machine.marker().exists(),
        "the failed first install is undone"
    );

    std::fs::write(machine.marker(), "").unwrap();
    install(&machine.daemon(), &launchd, WAIT).unwrap_err();
    assert!(machine.marker().exists(), "a restart's marker stays");
}

/// The account cannot boot a system job out, and nothing tries: the host has
/// no such verb. The process stops because its marker is gone.
#[test]
fn withdraw_removes_the_marker_stops_the_process_and_names_the_root_removal() {
    let machine = Machine::new();
    std::fs::write(machine.marker(), "").unwrap();
    let launchd = FakeLaunchd::new(&machine.config, Some(321));

    let removal = withdraw(&machine.daemon(), &launchd, WAIT).unwrap();

    assert_eq!(
        removal,
        "sudo scripts/setup-self-hosted-runner-macos.sh --remove-executor-daemon-user cairnrelease"
    );
    assert!(!machine.marker().exists());
    assert_eq!(launchd.pid.get(), None, "and PathState started no other");
    assert_eq!(
        launchd.calls(),
        ["evict computer.cairn.exec", "terminate 321"]
    );
    // Withdrawing an idle, uninstalled daemon is the same act and not an error.
    assert!(withdraw(&machine.daemon(), &launchd, WAIT).is_ok());
}

#[test]
fn withdraw_reports_a_process_that_outlives_its_sigterm() {
    let machine = Machine::new();
    let launchd = FakeLaunchd {
        deaf: true,
        ..FakeLaunchd::new(&machine.config, Some(321))
    };
    let error = withdraw(&machine.daemon(), &launchd, WAIT).unwrap_err();
    assert!(error.contains("still runs pid 321"), "{error}");
}

/// A launchd that cannot be asked is never taken for a stopped job, before
/// the SIGTERM or after it.
#[test]
fn withdraw_refuses_to_call_an_unobserved_job_stopped() {
    let machine = Machine::new();
    let blind = FakeLaunchd::new(&machine.config, Some(321));
    blind.blind.set(true);
    let error = withdraw(&machine.daemon(), &blind, WAIT).unwrap_err();
    assert!(error.contains("still runs is unknown"), "{error}");
    assert!(blind
        .calls()
        .iter()
        .all(|call| !call.starts_with("terminate")));

    let blind_after = FakeLaunchd {
        blind_after_terminate: true,
        ..FakeLaunchd::new(&machine.config, Some(321))
    };
    let error = withdraw(&machine.daemon(), &blind_after, WAIT).unwrap_err();
    assert!(
        error.contains("stopped after SIGTERM to pid 321 is unknown"),
        "{error}"
    );
}

/// A first install that fails and cannot take its marker back says so, with
/// the way to disarm it, after the original reason.
#[cfg(unix)]
#[test]
fn a_failed_install_that_cannot_take_its_marker_back_says_how_to_disarm_it() {
    use std::os::unix::fs::PermissionsExt;
    // Root writes through a read-only directory, so the failure cannot be made.
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let machine = Machine::new();
    let launchd = FakeLaunchd {
        stuck: true,
        seal_home_when_armed: true,
        ..FakeLaunchd::new(&machine.config, None)
    };

    let error = install(&machine.daemon(), &launchd, WAIT).unwrap_err();
    let home = machine.config.parent().unwrap();
    std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(error.starts_with("launchd did not report"), "{error}");
    assert!(
        error.contains("Taking the start back also failed"),
        "{error}"
    );
    assert!(
        error.contains("cairn-exec service uninstall --config"),
        "{error}"
    );
    assert!(machine.marker().exists());
}

/// Revocation, from inside the daemon: the marker goes and nothing is
/// signalled, since the caller is the process and exits 0 itself.
#[test]
fn unregistering_from_within_withdraws_the_marker_and_signals_nothing() {
    let machine = Machine::new();
    std::fs::write(machine.marker(), "").unwrap();
    let launchd = FakeLaunchd::new(&machine.config, Some(321));

    unregister_from_within(&machine.daemon(), &launchd).unwrap();

    assert!(!machine.marker().exists());
    assert_eq!(launchd.calls(), ["evict computer.cairn.exec"]);
}

#[test]
fn drift_is_empty_for_the_registered_daemon_and_names_each_difference() {
    let machine = Machine::new();
    let launchd = FakeLaunchd::new(&machine.config, None);
    assert_eq!(drift(&machine.daemon(), &launchd), Vec::<String>::new());

    let mut drifted = FakeLaunchd::new(&machine.config, None);
    drifted.plist.as_mut().unwrap()["ThrottleInterval"] = Value::from(10);
    assert_eq!(
        drift(&machine.daemon(), &drifted),
        ["ThrottleInterval is `10`, expected `5`"]
    );
}

#[test]
fn the_unavailable_refusal_names_the_root_step() {
    let machine = Machine::new();
    let refusal = unavailable_refusal(&machine.daemon());
    assert!(refusal.contains("no launchd GUI domain"), "{refusal}");
    assert!(
        refusal.contains("/Library/LaunchDaemons/computer.cairn.exec.cairnrelease.plist"),
        "{refusal}"
    );
    assert!(
        refusal.contains("--executor-daemon-user cairnrelease"),
        "{refusal}"
    );
}
