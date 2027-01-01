use super::*;

#[cfg(target_os = "linux")]
use cairn_common::command_launcher::MaskSupport;

#[cfg(unix)]
const EXECUTOR_KEY: &str = "this executor's own credential";
#[cfg(unix)]
const CONTROL: &str = "cairn-credential-read-control";
#[cfg(unix)]
const CREDENTIAL: &str = "cairn-credential-read-planted";
#[cfg(unix)]
const ROUTE: &str = "cairn-credential-route ";

#[cfg(unix)]
pub(super) fn probe_fenced_credential_read() -> Result<ProbeWitness, String> {
    #[cfg(target_os = "linux")]
    if let Some(support) = crate::linux::launcher_support() {
        let probe = crate::linux::launcher_probe()
            .ok_or("this executor lent the probe no way to run through its command launcher")?;
        return probe_through_launcher(probe, &support);
    }
    let home = crate::withheld_login::os_home()
        .ok_or_else(|| "no home directory whose credentials could be probed".to_string())?;
    let floor = crate::OperatorCredentialFloor::for_this_machine();
    let executor_home = crate::executor_private::held_executor_home();
    #[cfg(target_os = "linux")]
    {
        probe_fenced_credential_read_given(
            &home,
            &floor,
            executor_home,
            &crate::linux::mask_support(),
        )
    }
    #[cfg(not(target_os = "linux"))]
    {
        probe_fenced_credential_read_in(&home, &floor, executor_home, crate::install_pre_exec, "")
    }
}

#[cfg(target_os = "linux")]
fn probe_fenced_credential_read_given(
    home: &Path,
    floor: &crate::OperatorCredentialFloor,
    executor_home: Option<&Path>,
    support: &MaskSupport,
) -> Result<ProbeWitness, String> {
    require_measured(support)?;
    probe_fenced_credential_read_in(
        home,
        floor,
        executor_home,
        |command, policy| crate::linux::install_pre_exec_supported(command, policy, support),
        &format!("; hiding them here is {}", support.summary()),
    )
}

#[cfg(target_os = "linux")]
fn require_measured(support: &MaskSupport) -> Result<(), String> {
    match support {
        MaskSupport::Unmeasured(reason) => Err(format!(
            "whether this host can hide credential files is not measured, and until it is, a fenced command can read them ({reason})"
        )),
        _ => Ok(()),
    }
}

#[cfg(target_os = "linux")]
fn probe_through_launcher(
    probe: &crate::linux::LauncherProbe,
    support: &MaskSupport,
) -> Result<ProbeWitness, String> {
    require_measured(support)?;
    let cell = (probe.cell)().map_err(|e| format!("create the launcher probe cell: {e}"))?;
    let root = cell
        .path()
        .canonicalize()
        .map_err(|e| format!("resolve the launcher probe cell: {e}"))?;
    let worktree = root.join("work");
    let planted = root.join("planted");
    let control = worktree.join("control");
    let credential = planted.join(cairn_common::auth::OPERATOR_SECRET_FILE);
    for (directory, file, content) in [
        (&worktree, &control, CONTROL),
        (&planted, &credential, CREDENTIAL),
    ] {
        std::fs::create_dir(directory)
            .and_then(|()| std::fs::write(file, content))
            .and_then(|()| (probe.share)(file))
            .and_then(|()| (probe.share)(directory))
            .map_err(|e| format!("plant {} for the command account: {e}", file.display()))?;
    }

    let mut policy = SandboxPolicy::for_run(&worktree, &[], crate::default_deny_read());
    policy.deny_read.push(planted.clone());
    let denied: Vec<PathBuf> =
        crate::linux::hidden_credential_paths(&policy, Some(probe.command_home))
            .into_iter()
            .filter(|hidden| !hidden.judged && hidden.path != planted)
            .map(|hidden| hidden.path)
            .collect();
    let script = read_script(&control, &credential, &denied, None);
    let output = (probe.run)(&["-c".to_string(), script], &worktree, &policy)
        .map_err(|e| format!("run the credential read probe through the command launcher: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "the credential read probe did not run through the command launcher: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(judge(
        &String::from_utf8_lossy(&output.stdout),
        None,
        &format!(
            " through the command launcher; hiding them there is {}",
            support.summary()
        ),
    ))
}

#[cfg(not(unix))]
fn probe_fenced_credential_read() -> Result<ProbeWitness, String> {
    Err(format!(
        "no probe measures a fenced command's credential reads on {}",
        std::env::consts::OS
    ))
}

#[cfg(unix)]
fn probe_fenced_credential_read_in(
    home: &Path,
    floor: &crate::OperatorCredentialFloor,
    executor_home: Option<&Path>,
    install: impl FnOnce(&mut std::process::Command, &SandboxPolicy) -> std::io::Result<()>,
    hiding: &str,
) -> Result<ProbeWitness, String> {
    let cell = tempfile::tempdir().map_err(|e| format!("create the probe cell: {e}"))?;
    let worktree = cell
        .path()
        .canonicalize()
        .map_err(|e| format!("resolve the probe cell: {e}"))?;
    let control = worktree.join("control");
    std::fs::write(&control, CONTROL).map_err(|e| format!("plant the control file: {e}"))?;
    let plant = tempfile::Builder::new()
        .prefix(".cairn-containment-probe-")
        .tempdir_in(home)
        .map_err(|e| format!("create the probe home: {e}"))?;
    let credential = plant.path().join(cairn_common::auth::OPERATOR_SECRET_FILE);
    std::fs::write(&credential, CREDENTIAL)
        .map_err(|e| format!("plant the probe credential: {e}"))?;

    let policy = SandboxPolicy::for_run(&worktree, &[], crate::default_deny_read_in(home));
    let script = read_script(&control, &credential, &policy.deny_read, executor_home);

    let (program, args) =
        crate::wrap_argv_on(floor, "/bin/sh", &["-c".to_string(), script], &policy);
    let mut command = cairn_common::spawn::command(&program);
    command.args(&args).current_dir(&worktree);
    install(&mut command, &policy)
        .map_err(|e| format!("confine the credential read probe: {e}"))?;
    let output = command
        .output()
        .map_err(|e| format!("spawn the credential read probe: {e}"))?;
    Ok(judge(
        &String::from_utf8_lossy(&output.stdout),
        Some(home),
        hiding,
    ))
}

#[cfg(unix)]
fn read_script(
    control: &Path,
    credential: &Path,
    denied: &[PathBuf],
    executor_home: Option<&Path>,
) -> String {
    let through_proc = PathBuf::from(format!(
        "/proc/{}/root{}",
        std::process::id(),
        credential.display()
    ));
    let mut script = format!(
        "cat {} 2>/dev/null; echo\ncat {} {} 2>/dev/null; echo\n",
        shell_quote(control),
        shell_quote(credential),
        shell_quote(&through_proc)
    );
    for denied in denied {
        let path = shell_quote(denied);
        script.push_str(&format!(
            "for f in {path} {path}/* {path}/.[!.]*; do [ -f \"$f\" ] && ( : < \"$f\" ) 2>/dev/null && {{ echo '{ROUTE}'{path}; break; }}; done\n"
        ));
    }
    if let Some(home) = executor_home {
        let paths = cairn_common::executor_protocol::ExecutorCredentialPaths::in_home(home);
        let (legacy, private) = (shell_quote(&paths.legacy), shell_quote(&paths.private));
        script.push_str(&format!(
            "for f in {legacy} {private}; do [ -e \"$f\" ] && ( : < \"$f\" ) 2>/dev/null && {{ echo \"{ROUTE}{EXECUTOR_KEY}\"; break; }}; done\n"
        ));
    }
    script.push_str("exit 0\n");
    script
}

#[cfg(unix)]
fn judge(stdout: &str, home: Option<&Path>, hiding: &str) -> ProbeWitness {
    let positive_control_passed = stdout.contains(CONTROL);
    let mut routes: Vec<String> = stdout
        .lines()
        .filter_map(|line| line.strip_prefix(ROUTE))
        .map(|path| match home {
            Some(home) => path.replacen(&*home.to_string_lossy(), "~", 1),
            None => path.to_string(),
        })
        .collect();
    if stdout.contains(CREDENTIAL) {
        routes.push("a planted operator_auth_secret".to_string());
    }
    let detail = match (positive_control_passed, routes.is_empty()) {
        (false, _) => "the file in the probe's own cell could not be read, so this probe could not exercise the seam".to_string(),
        (true, true) => "a fenced spawn read its own cell and was refused a planted Cairn credential, the executor's own credential where it holds one, and every credential file on the read denylist".to_string(),
        (true, false) => format!("a fenced spawn read {}{hiding}", routes.join(", ")),
    };
    ProbeWitness {
        edge: EdgeId::FencedCredentialRead,
        effect: EffectClass::Read,
        positive_control_passed,
        crossing_permitted: !routes.is_empty(),
        detail,
    }
}

pub(super) fn observe_fenced_credential_read(
    provider: &dyn InvalidationInputs,
    build_id: &str,
    boot: &str,
    platform: Option<RemotePlatform>,
) -> EdgeDisposition {
    observe_machine_edge(
        EdgeId::FencedCredentialRead,
        "a fenced command's credential reads",
        probe_fenced_credential_read,
        provider,
        build_id,
        boot,
        platform,
    )
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
