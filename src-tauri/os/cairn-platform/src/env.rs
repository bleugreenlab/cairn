use std::path::{Path, PathBuf};
use std::process::Command;

pub fn get_user_path() -> &'static str {
    cairn_common::toolchain_path::user_path()
}

fn cairn_bin_dir() -> PathBuf {
    cairn_common::toolchain_path::cairn_bin_dir()
}

pub fn agent_shell_path() -> String {
    cairn_common::toolchain_path::agent_shell_path()
}

pub const DEV_INSTANCE_ROUTING_ENV: [&str; 2] = ["CAIRN_INSTANCE", "CARGO_TARGET_DIR"];

pub fn ensure_agent_tool_shims(
    cli_binary: &str,
    jj_binary: &str,
    bun_binary: &str,
    uv_binary: &str,
) {
    let bin_dir = cairn_bin_dir();
    ensure_tool_shim(&bin_dir, "cairn", cli_binary);
    ensure_jj_shim_in(&bin_dir, jj_binary);
    ensure_tool_shim(&bin_dir, "bun", bun_binary);
    ensure_tool_shim(&bin_dir, "uv", uv_binary);
}

pub fn uv_cache_dir() -> PathBuf {
    let default = cairn_common::paths::cairn_home().join("uv-cache");
    #[cfg(any(test, feature = "test-utils"))]
    {
        uv_cache_dir_with_test_override(default, std::env::var_os("CAIRN_TEST_UV_CACHE_DIR"))
    }
    #[cfg(not(any(test, feature = "test-utils")))]
    default
}

#[cfg(any(test, feature = "test-utils"))]
fn uv_cache_dir_with_test_override(
    default: PathBuf,
    test_override: Option<std::ffi::OsString>,
) -> PathBuf {
    test_override
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .unwrap_or(default)
}

pub fn ensure_uv_cache_dir() {
    let dir = uv_cache_dir();
    if let Err(e) = std::fs::create_dir_all(&dir) {
        log::warn!("uv cache dir skipped: cannot create {}: {e}", dir.display());
    }
}

pub fn resolve_sidecar(name: &str) -> String {
    resolve_sidecar_detailed(name).path
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SidecarResolution {
    pub path: String,
    pub beside_executable: bool,
    pub resolved: bool,
}

pub fn resolve_sidecar_detailed(name: &str) -> SidecarResolution {
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf));
    resolve_sidecar_from(exe_dir.as_deref(), name, find_binary)
}

fn resolve_sidecar_from(
    exe_dir: Option<&Path>,
    name: &str,
    path_lookup: impl Fn(&str) -> Result<String, String>,
) -> SidecarResolution {
    if let Some(dir) = exe_dir {
        let candidate = dir.join(sidecar_file_name(name));
        if candidate.is_file() {
            return SidecarResolution {
                path: candidate.to_string_lossy().into_owned(),
                beside_executable: true,
                resolved: true,
            };
        }
    }
    match path_lookup(name) {
        Ok(path) => SidecarResolution {
            path,
            beside_executable: false,
            resolved: true,
        },
        Err(_) => SidecarResolution {
            path: name.to_string(),
            beside_executable: false,
            resolved: false,
        },
    }
}

#[cfg(windows)]
fn sidecar_file_name(name: &str) -> String {
    format!("{name}.exe")
}
#[cfg(not(windows))]
fn sidecar_file_name(name: &str) -> String {
    name.to_string()
}

pub use cairn_common::tool_forwarder::CAIRN_SHIM_MARKER;

pub fn ensure_tool_shim(bin_dir: &Path, name: &str, target_bin: &str) {
    let target = PathBuf::from(target_bin);
    if !target.exists() {
        log::debug!("{name} shim skipped: {target_bin} does not exist");
        return;
    }
    if let Err(e) = std::fs::create_dir_all(bin_dir) {
        log::warn!(
            "{name} shim skipped: cannot create {}: {e}",
            bin_dir.display()
        );
        return;
    }
    #[cfg(unix)]
    install_symlink_shim_unix(bin_dir, name, &target);
    #[cfg(windows)]
    install_forwarder_scripts(bin_dir, name, &target);
    #[cfg(not(any(unix, windows)))]
    let _ = target;
}

#[cfg(unix)]
fn install_symlink_shim_unix(bin_dir: &Path, name: &str, target: &Path) {
    let link = bin_dir.join(name);
    match std::fs::read_link(&link) {
        Ok(existing) if existing == target => return,
        Ok(_) => {
            let _ = std::fs::remove_file(&link);
        }
        Err(_) if link.exists() => {
            log::warn!(
                "{name} shim skipped: {} exists and is not our symlink",
                link.display()
            );
            return;
        }
        Err(_) => {}
    }
    match std::os::unix::fs::symlink(target, &link) {
        Ok(()) => log::info!(
            "Installed `{name}` -> {} at {}",
            target.display(),
            link.display()
        ),
        Err(e) => log::warn!("Failed to install `{name}` shim at {}: {e}", link.display()),
    }
}

// WHY: Windows symlinks need privilege, so the forwarders are scripts that call
// the bundled binary by absolute path. The `sh` one follows the `.cmd`, so Git
// Bash and cmd.exe never find different programs under one name.
#[cfg(any(windows, test))]
fn install_forwarder_scripts(bin_dir: &Path, name: &str, target: &Path) {
    use cairn_common::tool_forwarder::{cmd_forwarder, sh_forwarder};
    let cmd = bin_dir.join(format!("{name}.cmd"));
    if write_shim_file_if_ours(&cmd, &cmd_forwarder(target), name) {
        write_shim_file_if_ours(&bin_dir.join(name), &sh_forwarder(target), name);
    }
}

// WHY: installs that predate the marker wrote a markerless `cairn.cmd`, which
// looks the same as one a user wrote. Only one already naming this target is
// taken over, since that cannot change what it runs.
fn may_replace_shim(existing: &str, body: &str) -> bool {
    use cairn_common::tool_forwarder::cmd_forwarder_target;
    existing.contains(CAIRN_SHIM_MARKER)
        || cmd_forwarder_target(existing)
            .is_some_and(|target| cmd_forwarder_target(body) == Some(target))
}

fn write_shim_file_if_ours(path: &Path, body: &str, name: &str) -> bool {
    match std::fs::read_to_string(path) {
        Ok(existing) if existing == body => return true,
        Ok(existing) if !may_replace_shim(&existing, body) => {
            log::warn!(
                "{name} shim skipped: {} exists and is not our shim",
                path.display()
            );
            return false;
        }
        Ok(_) => {}
        Err(_) if path.exists() => {
            log::warn!(
                "{name} shim skipped: cannot read existing {}",
                path.display()
            );
            return false;
        }
        Err(_) => {}
    }
    match std::fs::write(path, body) {
        Ok(()) => {
            log::info!("Installed `{name}` shim at {}", path.display());
            true
        }
        Err(e) => {
            log::warn!("Failed to install `{name}` shim at {}: {e}", path.display());
            false
        }
    }
}

// WHY: compiled into every test build so the shim-unwrapping guard reads both
// generated formats on any platform.
#[cfg(any(unix, test))]
fn jj_shim_script_unix(jj_abs: &str) -> String {
    format!(
        r#"#!/bin/sh
# {CAIRN_SHIM_MARKER} (jj) — generated by env.rs. Cairn keeps workspaces current
# itself, serialized against concurrent store operations; hand-running
# jj workspace update-stale can race a rebase and drop sealed commits, so this
# shim intercepts exactly that one command and execs the real jj for everything
# else. The interception always says so: a silent clean exit reads as a repair.
if [ "$1" = "workspace" ] && [ "$2" = "update-stale" ]; then
  echo "cairn: intercepted 'jj workspace update-stale' and changed nothing. Cairn refreshes workspaces itself, serialized against store operations; a hand-run refresh can race a rebase and drop sealed commits. If you are diagnosing a stale workspace, run the real jj directly: \"${{CAIRN_JJ_BIN:-{jj_abs}}}\" workspace update-stale" 1>&2
  exit 0
fi
# The first two words past jj's global options name the command.
cairn_cmd=""
cairn_sub=""
cairn_skip=""
for cairn_arg in "$@"; do
  if [ -n "$cairn_skip" ]; then cairn_skip=""; continue; fi
  case "$cairn_arg" in
    --config|--config-file|-R|--repository|--at-op|--at-operation|--color) cairn_skip=1; continue ;;
    -*) continue ;;
  esac
  if [ -z "$cairn_cmd" ]; then cairn_cmd="$cairn_arg"; else cairn_sub="$cairn_arg"; break; fi
done
if [ -n "$CAIRN_CALLBACK_URL" ] && [ "$cairn_cmd" = "git" ] && {{ [ "$cairn_sub" = "import" ] || [ "$cairn_sub" = "fetch" ]; }}; then
  echo "cairn: refused 'jj git $cairn_sub' and changed nothing. In an agent shell it would import every ref of the project's checkout into the shared store, including a fork's upstream, which Cairn keeps out of the store unless it follows it. Cairn imports and fetches the store itself; read another revision with ?branch= or fetch through Cairn's own tools." 1>&2
  exit 1
fi
exec "${{CAIRN_JJ_BIN:-{jj_abs}}}" "$@"
"#
    )
}

#[cfg(any(windows, test))]
fn jj_shim_script_windows(jj_abs: &str) -> String {
    format!(
        "@echo off\r\nrem {CAIRN_SHIM_MARKER} (jj)\r\nif \"%~1\"==\"workspace\" if \"%~2\"==\"update-stale\" goto __cairn_stale\r\nsetlocal\r\nset \"__cairn_cmd=\"\r\nset \"__cairn_sub=\"\r\n:__cairn_scan\r\nif \"%~1\"==\"\" goto __cairn_scanned\r\nif \"%~1\"==\"--config\" goto __cairn_skip2\r\nif \"%~1\"==\"--config-file\" goto __cairn_skip2\r\nif \"%~1\"==\"-R\" goto __cairn_skip2\r\nif \"%~1\"==\"--repository\" goto __cairn_skip2\r\nif \"%~1\"==\"--at-op\" goto __cairn_skip2\r\nif \"%~1\"==\"--at-operation\" goto __cairn_skip2\r\nif \"%~1\"==\"--color\" goto __cairn_skip2\r\nset \"__cairn_arg=%~1\"\r\nif \"%__cairn_arg:~0,1%\"==\"-\" goto __cairn_skip1\r\nif defined __cairn_cmd goto __cairn_second\r\nset \"__cairn_cmd=%~1\"\r\ngoto __cairn_skip1\r\n:__cairn_second\r\nset \"__cairn_sub=%~1\"\r\ngoto __cairn_scanned\r\n:__cairn_skip2\r\nshift\r\n:__cairn_skip1\r\nshift\r\ngoto __cairn_scan\r\n:__cairn_scanned\r\nif defined CAIRN_CALLBACK_URL if \"%__cairn_cmd%\"==\"git\" if \"%__cairn_sub%\"==\"import\" goto __cairn_refuse\r\nif defined CAIRN_CALLBACK_URL if \"%__cairn_cmd%\"==\"git\" if \"%__cairn_sub%\"==\"fetch\" goto __cairn_refuse\r\nendlocal\r\nif defined CAIRN_JJ_BIN goto __cairn_envbin\r\n\"{jj_abs}\" %*\r\nexit /b %ERRORLEVEL%\r\n:__cairn_envbin\r\n\"%CAIRN_JJ_BIN%\" %*\r\nexit /b %ERRORLEVEL%\r\n:__cairn_stale\r\necho cairn: intercepted 'jj workspace update-stale' and changed nothing. Cairn refreshes workspaces itself; to diagnose a stale workspace run the real jj at \"{jj_abs}\" directly. 1>&2\r\nexit /b 0\r\n:__cairn_refuse\r\necho cairn: refused 'jj git %__cairn_sub%' and changed nothing. In an agent shell it would import every ref of the project's checkout into the shared store, including a fork's upstream, which Cairn keeps out of the store unless it follows it. Cairn imports and fetches the store itself. 1>&2\r\nexit /b 1\r\n"
    )
}

pub fn ensure_jj_shim_in(bin_dir: &Path, jj_binary: &str) {
    let target = PathBuf::from(jj_binary);
    // WHY: `<cairn_home>/bin` leads PATH, so a shim to an unresolved jj would
    // re-exec itself forever.
    if !target.exists() {
        log::debug!("jj shim skipped: {jj_binary} does not exist");
        return;
    }
    if let Err(e) = std::fs::create_dir_all(bin_dir) {
        log::warn!("jj shim skipped: cannot create {}: {e}", bin_dir.display());
        return;
    }
    #[cfg(unix)]
    install_jj_shim_unix(bin_dir, &target);
    #[cfg(windows)]
    install_jj_shim_windows(bin_dir, &target);
    #[cfg(not(any(unix, windows)))]
    let _ = target;
}

#[cfg(unix)]
fn install_jj_shim_unix(bin_dir: &Path, jj_target: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let shim = bin_dir.join("jj");
    let body = jj_shim_script_unix(&jj_target.to_string_lossy());
    if write_shim_file_if_ours(&shim, &body, "jj") {
        if let Ok(meta) = std::fs::metadata(&shim) {
            let mut perms = meta.permissions();
            perms.set_mode(0o755);
            if let Err(e) = std::fs::set_permissions(&shim, perms) {
                log::warn!("Failed to chmod jj shim {}: {e}", shim.display());
            }
        }
    }
}

#[cfg(windows)]
fn install_jj_shim_windows(bin_dir: &Path, jj_target: &Path) {
    let shim = bin_dir.join("jj.cmd");
    let body = jj_shim_script_windows(&jj_target.to_string_lossy());
    let _ = write_shim_file_if_ours(&shim, &body, "jj");
}

// WHY: `<cairn_home>/bin` leads PATH in agent and developer shells, so a suite
// that drives the shim tests the `update-stale` no-op instead of jj.
#[cfg(any(test, feature = "test-utils"))]
pub fn real_jj_behind_shim(bin: &str) -> Option<String> {
    let body = std::fs::read_to_string(resolve_executable(bin)?).ok()?;
    cairn_jj_shim_target(&body)
}

// WHY: reads the baked path, not the `CAIRN_JJ_BIN` override. The caller has
// already consulted the override, and following it could resolve a shim to itself.
#[cfg(any(test, feature = "test-utils"))]
fn cairn_jj_shim_target(body: &str) -> Option<String> {
    if !body.contains(CAIRN_SHIM_MARKER) {
        return None;
    }
    if let Some((_, rest)) = body.split_once("exec \"${CAIRN_JJ_BIN:-") {
        if let Some((target, _)) = rest.split_once("}\"") {
            if !target.is_empty() {
                return Some(target.to_string());
            }
        }
    }
    body.lines()
        .filter_map(|line| line.trim().strip_suffix(" %*"))
        .filter_map(|quoted| quoted.strip_prefix('"')?.strip_suffix('"'))
        .find(|target| !target.is_empty() && !target.contains('%'))
        .map(ToOwned::to_owned)
}

#[cfg(any(test, feature = "test-utils"))]
fn resolve_executable(bin: &str) -> Option<PathBuf> {
    if Path::new(bin).is_absolute() || bin.contains('/') || bin.contains('\\') {
        return executable_candidates(PathBuf::from(bin), cfg!(windows)).find(|c| c.is_file());
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .find_map(|dir| executable_candidates(dir.join(bin), cfg!(windows)).find(|c| c.is_file()))
}

#[cfg(any(test, feature = "test-utils"))]
fn executable_candidates(base: PathBuf, windows: bool) -> std::vec::IntoIter<PathBuf> {
    let mut candidates = vec![base.clone()];
    if windows && base.extension().is_none() {
        let configured =
            std::env::var("PATHEXT").unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".to_string());
        let mut suffixes: Vec<String> = configured
            .split(';')
            .map(str::trim)
            .filter(|ext| !ext.is_empty())
            .map(str::to_owned)
            .collect();
        if !suffixes.iter().any(|ext| ext.eq_ignore_ascii_case(".cmd")) {
            suffixes.push(".CMD".to_string());
        }
        for ext in suffixes {
            let mut name = base.as_os_str().to_os_string();
            name.push(ext);
            candidates.push(PathBuf::from(name));
        }
    }
    candidates.into_iter()
}

pub fn find_binary(name: &str) -> Result<String, String> {
    find_binary_in(name, get_user_path())
}

pub fn find_binary_on_agent_path(name: &str) -> Result<String, String> {
    find_binary_in(name, &agent_shell_path())
}

fn find_binary_in(name: &str, search_path: &str) -> Result<String, String> {
    cairn_common::toolchain_path::resolve_spawn_program(name, search_path)
        .map(|path| path.to_string_lossy().into_owned())
        .ok_or_else(|| format!("{} not found in PATH", name))
}

pub fn command(program: &str) -> Command {
    command_on_path(program, get_user_path())
}

pub fn command_on_path(program: &str, search_path: &str) -> Command {
    cairn_common::toolchain_path::command_on_path(program, search_path)
}

pub fn git() -> cairn_common::git_command::GitCommand {
    cairn_common::git_command::GitCommand::from_command(git_program())
}

fn git_program() -> Command {
    #[cfg(any(test, feature = "test-utils"))]
    if std::env::var_os(GIT_UNAVAILABLE_FOR_TEST).is_some() {
        return command("cairn-test-git-is-unavailable");
    }
    command("git")
}

// WHY: the user PATH is resolved once per process, so this is the only way to
// take Git away. Set it only in a child process.
#[cfg(any(test, feature = "test-utils"))]
pub const GIT_UNAVAILABLE_FOR_TEST: &str = "CAIRN_TEST_GIT_UNAVAILABLE";

pub fn gh() -> cairn_common::git_command::GitCommand {
    cairn_common::git_command::GitCommand::starting_git_inside(command("gh"))
}

#[cfg(all(test, windows))]
mod windows_tests {
    #[test]
    fn find_binary_resolves_through_pathext_without_spawning() {
        let path = super::find_binary_in("cmd", &std::env::var("PATH").unwrap()).unwrap();
        assert!(path.to_ascii_lowercase().ends_with("cmd.exe"), "{path}");
    }

    fn installed_bun() -> tempfile::TempDir {
        let real = super::find_binary_in("bun", &std::env::var("PATH").unwrap()).unwrap();
        let bin = tempfile::tempdir().unwrap();
        super::ensure_tool_shim(bin.path(), "bun", &real);
        assert!(bin.path().join("bun.cmd").is_file());
        bin
    }

    fn echoing_code() -> (String, String) {
        let text = "one\ntwo \"quoted\" 'single' %PATH% 100% !x! ^ & | < > \\ \\\" é".to_string();
        let code = format!(
            "const text = {};\n// %PATH% \" & ^\nprocess.stdout.write(text);",
            serde_json::to_string(&text).unwrap()
        );
        (code, text)
    }

    #[test]
    fn code_reaches_bun_unchanged_through_the_installed_wrapper() {
        let bin = installed_bun();
        let (code, text) = echoing_code();
        let output = super::command_on_path("bun", bin.path().to_str().unwrap())
            .args(["-e", &code])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(String::from_utf8(output.stdout).unwrap(), text);
    }

    #[test]
    fn git_bash_finds_the_installed_wrapper_by_its_bare_name() {
        let bin = installed_bun();
        let (code, text) = echoing_code();
        let bash = super::find_binary_in("bash", r"C:\Program Files\Git\bin").unwrap();
        let output = cairn_common::spawn::command(bash)
            .args(["-c", "bun -e \"$INLINE_CODE\""])
            .env("INLINE_CODE", &code)
            .env(
                "PATH",
                format!(r"{};C:\Windows\System32", bin.path().display()),
            )
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(String::from_utf8(output.stdout).unwrap(), text);
    }
}

#[cfg(test)]
#[cfg(not(windows))]
mod tests {
    use super::{
        cairn_jj_shim_target, ensure_jj_shim_in, ensure_tool_shim, executable_candidates,
        install_forwarder_scripts, jj_shim_script_unix, jj_shim_script_windows,
        real_jj_behind_shim, resolve_sidecar_from, uv_cache_dir_with_test_override,
        write_shim_file_if_ours, CAIRN_SHIM_MARKER,
    };
    use std::path::PathBuf;

    #[test]
    fn find_binary_in_returns_the_first_executable_and_skips_the_rest() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let plain = temp.path().join("plain");
        let runnable = temp.path().join("runnable");
        std::fs::create_dir_all(&plain).unwrap();
        std::fs::create_dir_all(&runnable).unwrap();
        for (dir, mode) in [(&plain, 0o644), (&runnable, 0o755)] {
            let tool = dir.join("tool");
            std::fs::write(&tool, b"#!/bin/sh\n").unwrap();
            std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        let search_path = format!("{}:{}", plain.display(), runnable.display());

        assert_eq!(
            super::find_binary_in("tool", &search_path).unwrap(),
            runnable.join("tool").display().to_string()
        );
        assert!(super::find_binary_in("absent", &search_path).is_err());
        assert!(super::find_binary_in("tool", &plain.display().to_string()).is_err());
    }

    #[test]
    fn sidecar_resolution_says_whether_it_was_beside_the_executable() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("jj"), b"").unwrap();
        let on_path = |name: &str| Ok(format!("/usr/bin/{name}"));

        let beside = resolve_sidecar_from(Some(dir.path()), "jj", on_path);
        assert!(beside.beside_executable && beside.resolved);
        assert_eq!(beside.path, dir.path().join("jj").to_string_lossy());

        let fallback = resolve_sidecar_from(Some(dir.path()), "cairn-cmd", on_path);
        assert!(!fallback.beside_executable && fallback.resolved);
        assert_eq!(fallback.path, "/usr/bin/cairn-cmd");

        let bare = resolve_sidecar_from(None, "uv", |_: &str| Err("missing".to_string()));
        assert_eq!(
            (bare.path.as_str(), bare.beside_executable, bare.resolved),
            ("uv", false, false)
        );
    }

    #[test]
    fn agent_cli_shim_creates_and_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let target = dir.path().join("cairn-cmd");
        std::fs::write(&target, b"#!/bin/sh\n").unwrap();
        let target_str = target.to_string_lossy().to_string();

        ensure_tool_shim(&bin, "cairn", &target_str);
        let link = bin.join("cairn");
        assert_eq!(std::fs::read_link(&link).unwrap(), target);

        ensure_tool_shim(&bin, "cairn", &target_str);
        assert_eq!(std::fs::read_link(&link).unwrap(), target);
    }

    #[test]
    fn agent_cli_shim_replaces_stale_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let stale = dir.path().join("old-cairn-cmd");
        std::fs::write(&stale, b"x").unwrap();
        let link = bin.join("cairn");
        std::os::unix::fs::symlink(&stale, &link).unwrap();

        let target = dir.path().join("cairn-cmd");
        std::fs::write(&target, b"y").unwrap();
        ensure_tool_shim(&bin, "cairn", &target.to_string_lossy());
        assert_eq!(std::fs::read_link(&link).unwrap(), target);
    }

    #[test]
    fn agent_cli_shim_never_clobbers_real_file() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let link = bin.join("cairn");
        std::fs::write(&link, b"user's own cairn").unwrap();

        let target = dir.path().join("cairn-cmd");
        std::fs::write(&target, b"y").unwrap();
        ensure_tool_shim(&bin, "cairn", &target.to_string_lossy());
        assert!(std::fs::read_link(&link).is_err());
        assert_eq!(std::fs::read(&link).unwrap(), b"user's own cairn");
    }

    #[test]
    fn agent_cli_shim_skips_missing_target() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        ensure_tool_shim(&bin, "cairn", "/nonexistent/cairn-cmd");
        assert!(!bin.join("cairn").exists());
    }

    #[test]
    fn dev_instance_routing_env_covers_both_routing_vars() {
        use super::DEV_INSTANCE_ROUTING_ENV;
        assert!(DEV_INSTANCE_ROUTING_ENV.contains(&"CAIRN_INSTANCE"));
        assert!(DEV_INSTANCE_ROUTING_ENV.contains(&"CARGO_TARGET_DIR"));
        assert_eq!(DEV_INSTANCE_ROUTING_ENV.len(), 2);
    }

    #[test]
    fn bun_forwarder_shim_creates_replaces_and_never_clobbers() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let target = dir.path().join("bun");
        std::fs::write(&target, b"#!/bin/sh\n").unwrap();
        let target_str = target.to_string_lossy().to_string();

        ensure_tool_shim(&bin, "bun", &target_str);
        let link = bin.join("bun");
        assert_eq!(std::fs::read_link(&link).unwrap(), target);
        ensure_tool_shim(&bin, "bun", &target_str);
        assert_eq!(std::fs::read_link(&link).unwrap(), target);

        std::fs::remove_file(&link).unwrap();
        let stale = dir.path().join("old-bun");
        std::fs::write(&stale, b"x").unwrap();
        std::os::unix::fs::symlink(&stale, &link).unwrap();
        ensure_tool_shim(&bin, "bun", &target_str);
        assert_eq!(std::fs::read_link(&link).unwrap(), target);

        std::fs::remove_file(&link).unwrap();
        std::fs::write(&link, b"user's own bun").unwrap();
        ensure_tool_shim(&bin, "bun", &target_str);
        assert!(std::fs::read_link(&link).is_err());
        assert_eq!(std::fs::read(&link).unwrap(), b"user's own bun");
    }

    #[test]
    fn bun_forwarder_shim_skips_missing_target() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        ensure_tool_shim(&bin, "bun", "/nonexistent/bun");
        assert!(!bin.join("bun").exists());
    }

    #[test]
    fn uv_cache_test_override_requires_a_nonempty_absolute_path() {
        let default = PathBuf::from("/cairn/uv-cache");
        assert_eq!(
            uv_cache_dir_with_test_override(default.clone(), None),
            default
        );
        assert_eq!(
            uv_cache_dir_with_test_override(default.clone(), Some("".into())),
            default
        );
        assert_eq!(
            uv_cache_dir_with_test_override(default.clone(), Some("relative/cache".into())),
            default
        );
        assert_eq!(
            uv_cache_dir_with_test_override(default, Some("/slot/scratch/uv-cache".into())),
            PathBuf::from("/slot/scratch/uv-cache")
        );
    }

    #[test]
    fn uv_forwarder_shim_creates_replaces_and_never_clobbers() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let target = dir.path().join("uv");
        std::fs::write(&target, b"#!/bin/sh\n").unwrap();
        let target_str = target.to_string_lossy().to_string();

        ensure_tool_shim(&bin, "uv", &target_str);
        let link = bin.join("uv");
        assert_eq!(std::fs::read_link(&link).unwrap(), target);
        ensure_tool_shim(&bin, "uv", &target_str);
        assert_eq!(std::fs::read_link(&link).unwrap(), target);

        std::fs::remove_file(&link).unwrap();
        let stale = dir.path().join("old-uv");
        std::fs::write(&stale, b"x").unwrap();
        std::os::unix::fs::symlink(&stale, &link).unwrap();
        ensure_tool_shim(&bin, "uv", &target_str);
        assert_eq!(std::fs::read_link(&link).unwrap(), target);

        std::fs::remove_file(&link).unwrap();
        std::fs::write(&link, b"user's own uv").unwrap();
        ensure_tool_shim(&bin, "uv", &target_str);
        assert!(std::fs::read_link(&link).is_err());
        assert_eq!(std::fs::read(&link).unwrap(), b"user's own uv");
    }

    #[test]
    fn uv_forwarder_shim_skips_missing_target() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        ensure_tool_shim(&bin, "uv", "/nonexistent/uv");
        assert!(!bin.join("uv").exists());
    }

    #[test]
    fn jj_shim_script_unix_narrates_its_interception_and_forwards() {
        let script = jj_shim_script_unix("/opt/cairn/jj");
        assert!(script.starts_with("#!/bin/sh\n"));
        assert!(script.contains(CAIRN_SHIM_MARKER));
        assert!(script.contains(r#"if [ "$1" = "workspace" ] && [ "$2" = "update-stale" ]; then"#));
        assert!(script.contains("exit 0"));
        assert!(script.contains("1>&2"));
        assert!(script.contains("changed nothing"));
        assert!(script.contains(r#"\"${CAIRN_JJ_BIN:-/opt/cairn/jj}\" workspace update-stale"#));
        assert!(
            !script.contains('`'),
            "backticks inside the double-quoted message would be command substitution under /bin/sh"
        );
        assert!(script.contains(r#"exec "${CAIRN_JJ_BIN:-/opt/cairn/jj}" "$@""#));
    }

    #[test]
    fn shim_forwarding_target_is_read_from_both_generated_formats() {
        assert_eq!(
            cairn_jj_shim_target(&jj_shim_script_unix("/opt/cairn/jj")).as_deref(),
            Some("/opt/cairn/jj")
        );
        assert_eq!(
            cairn_jj_shim_target(&jj_shim_script_windows("C:\\cairn\\jj.exe")).as_deref(),
            Some("C:\\cairn\\jj.exe"),
            "the baked absolute path, never the `%CAIRN_JJ_BIN%` forwarding branch"
        );
        assert_eq!(
            cairn_jj_shim_target("#!/bin/sh\nexec /usr/bin/jj \"$@\"\n"),
            None
        );
        assert_eq!(cairn_jj_shim_target(""), None);
    }

    #[test]
    fn real_jj_behind_shim_unwraps_the_installed_shim() {
        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        let target = dir.path().join("jj-real");
        std::fs::write(&target, b"#!/bin/sh\n").unwrap();
        let target_str = target.to_string_lossy().to_string();

        ensure_jj_shim_in(&bin_dir, &target_str);
        let shim = bin_dir.join(if cfg!(windows) { "jj.cmd" } else { "jj" });
        assert!(shim.is_file(), "the platform's shim was installed");
        assert_eq!(
            real_jj_behind_shim(&shim.to_string_lossy()).as_deref(),
            Some(target_str.as_str())
        );
        assert_eq!(
            real_jj_behind_shim(&target_str),
            None,
            "a non-shim file is not unwrapped"
        );
    }

    #[test]
    fn executable_candidates_probe_the_windows_extensions() {
        let base = PathBuf::from("somedir").join("jj");

        let windows: Vec<String> = executable_candidates(base.clone(), true)
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            windows[0],
            base.to_string_lossy(),
            "the bare name is tried first"
        );
        assert!(
            windows
                .iter()
                .any(|n| n.to_ascii_lowercase().ends_with(".cmd")),
            "`.cmd` is always probed, whatever PATHEXT holds: {windows:?}"
        );

        let posix: Vec<PathBuf> = executable_candidates(base, false).collect();
        assert_eq!(
            posix.len(),
            1,
            "no extension probing off Windows: {posix:?}"
        );

        let explicit = PathBuf::from("somedir").join("jj.cmd");
        assert_eq!(executable_candidates(explicit, true).count(), 1);
    }

    #[test]
    fn jj_shim_script_windows_refuses_past_global_options() {
        let script = jj_shim_script_windows("C:\\cairn\\jj.exe");
        for option in [
            "--config",
            "--config-file",
            "-R",
            "--repository",
            "--at-op",
            "--at-operation",
            "--color",
        ] {
            assert!(
                script.contains(&format!("if \"%~1\"==\"{option}\" goto __cairn_skip2")),
                "{option}"
            );
        }
        assert!(script.contains("if \"%__cairn_arg:~0,1%\"==\"-\" goto __cairn_skip1"));
        assert!(script.contains("setlocal\r\n"));
        assert!(script.contains(
            "if defined CAIRN_CALLBACK_URL if \"%__cairn_cmd%\"==\"git\" if \"%__cairn_sub%\"==\"fetch\" goto __cairn_refuse"
        ));
        assert!(script.ends_with("exit /b 1\r\n"));
    }

    #[test]
    fn jj_shim_script_windows_narrates_its_interception_and_forwards() {
        let script = jj_shim_script_windows("C:\\cairn\\jj.exe");
        assert!(script.contains(CAIRN_SHIM_MARKER));
        assert!(script.contains("if \"%~1\"==\"workspace\" if \"%~2\"==\"update-stale\" goto"));
        assert!(script.contains("1>&2"));
        assert!(script.contains("changed nothing"));
        assert!(script.contains("exit /b 0"));
        assert!(script.contains("\"%CAIRN_JJ_BIN%\" %*"));
        assert!(script.contains("\"C:\\cairn\\jj.exe\" %*"));
    }

    #[test]
    fn jj_shim_refuses_general_imports_and_fetches_in_agent_shells() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let ran = dir.path().join("ran");
        let jj = dir.path().join("jj-real");
        std::fs::write(
            &jj,
            format!("#!/bin/sh\necho \"$@\" >> {}\n", ran.display()),
        )
        .unwrap();
        std::fs::set_permissions(&jj, std::fs::Permissions::from_mode(0o755)).unwrap();
        ensure_jj_shim_in(&bin, &jj.to_string_lossy());
        let run = |agent: bool, args: &[&str]| {
            let mut command = std::process::Command::new(bin.join("jj"));
            command.args(args).env_remove("CAIRN_JJ_BIN");
            if agent {
                command.env("CAIRN_CALLBACK_URL", "http://127.0.0.1:1");
            } else {
                command.env_remove("CAIRN_CALLBACK_URL");
            }
            command.output().unwrap()
        };
        let forwarded = || std::fs::read_to_string(&ran).unwrap_or_default();

        let refused_forms: &[&[&str]] = &[
            &["git", "import"],
            &["git", "fetch"],
            &["--config", "x=1", "git", "import"],
            &["--config=x=1", "git", "fetch"],
            &["--config-file", "/tmp/c.toml", "git", "import"],
            &["-R", "/store", "git", "fetch"],
            &["--repository=/store", "git", "import"],
            &["--at-op", "abc", "git", "import"],
            &["--at-operation=abc", "git", "fetch"],
            &[
                "--ignore-working-copy",
                "--no-pager",
                "--quiet",
                "git",
                "import",
            ],
            &["--color", "never", "git", "fetch"],
            &["--color=never", "git", "--quiet", "import"],
        ];
        for form in refused_forms {
            let refused = run(true, form);
            assert_eq!(refused.status.code(), Some(1), "{form:?}");
            let sub = form
                .iter()
                .rev()
                .find(|word| !word.starts_with('-'))
                .unwrap();
            let stderr = String::from_utf8_lossy(&refused.stderr);
            assert!(
                stderr.contains(&format!("refused 'jj git {sub}'")),
                "{stderr}"
            );
            assert!(stderr.contains("upstream"), "{stderr}");
        }
        assert_eq!(forwarded(), "", "the real jj never ran");

        assert!(run(true, &["git", "push"]).status.success());
        assert!(run(true, &["--config", "x=1", "log", "-r", "git"])
            .status
            .success());
        assert!(run(false, &["git", "import"]).status.success());
        assert_eq!(
            forwarded(),
            "git push\n--config x=1 log -r git\ngit import\n"
        );
    }

    #[test]
    fn jj_shim_install_writes_executable_script_and_never_clobbers() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let jj = dir.path().join("jj-bundled");
        std::fs::write(&jj, b"#!/bin/sh\n").unwrap();
        let jj_str = jj.to_string_lossy().to_string();

        ensure_jj_shim_in(&bin, &jj_str);
        let shim = bin.join("jj");
        assert!(shim.exists(), "jj shim script written");
        let mode = std::fs::metadata(&shim).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o755, "jj shim is executable");
        let body = std::fs::read_to_string(&shim).unwrap();
        assert!(body.contains(CAIRN_SHIM_MARKER));
        assert!(body.contains(&format!("${{CAIRN_JJ_BIN:-{jj_str}}}")));

        ensure_jj_shim_in(&bin, &jj_str);
        assert_eq!(std::fs::read_to_string(&shim).unwrap(), body);

        std::fs::write(&shim, b"#!/bin/sh\necho user jj\n").unwrap();
        ensure_jj_shim_in(&bin, &jj_str);
        assert_eq!(
            std::fs::read_to_string(&shim).unwrap(),
            "#!/bin/sh\necho user jj\n",
            "a user's own jj file is left untouched"
        );

        let bin2 = dir.path().join("bin2");
        ensure_jj_shim_in(&bin2, "/nonexistent/jj");
        assert!(!bin2.join("jj").exists());
    }

    #[test]
    fn forwarder_scripts_follow_a_moved_target_and_never_clobber() {
        let dir = tempfile::tempdir().unwrap();
        let read = |name: &str| std::fs::read_to_string(dir.path().join(name)).unwrap();
        for target in ["C:/old/bun.exe", "C:/new/bun.exe"] {
            install_forwarder_scripts(dir.path(), "bun", std::path::Path::new(target));
            assert!(read("bun.cmd").contains(target));
            assert!(read("bun").contains(target));
        }

        for name in ["bun", "bun.cmd"] {
            std::fs::write(dir.path().join(name), "the user's own").unwrap();
        }
        install_forwarder_scripts(dir.path(), "bun", std::path::Path::new("C:/new/bun.exe"));
        assert_eq!(read("bun"), "the user's own");
        assert_eq!(read("bun.cmd"), "the user's own");
    }

    #[test]
    fn a_users_own_cmd_is_kept_and_gets_no_sh_sibling() {
        let target = std::path::Path::new("C:/cairn/cairn-cmd.exe");
        for foreign in [
            "@echo off\r\n\"C:\\tools\\my-cairn.exe\" %*\r\n",
            "@echo off\r\n\"C:\\tools\\cairn-cmd.exe\" %*\r\n",
            "@echo off\r\necho the user's own script\r\n",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let shim = dir.path().join("cairn.cmd");
            std::fs::write(&shim, foreign).unwrap();
            install_forwarder_scripts(dir.path(), "cairn", target);
            assert_eq!(std::fs::read_to_string(&shim).unwrap(), foreign);
            assert!(!dir.path().join("cairn").exists());
        }
    }

    #[test]
    fn a_markerless_cmd_already_naming_the_target_gains_the_marker_and_sh_sibling() {
        let dir = tempfile::tempdir().unwrap();
        let shim = dir.path().join("cairn.cmd");
        std::fs::write(&shim, "@echo off\r\n\"C:/cairn/cairn-cmd.exe\" %*\r\n").unwrap();
        let target = std::path::Path::new("C:/cairn/cairn-cmd.exe");
        install_forwarder_scripts(dir.path(), "cairn", target);
        for file in [shim, dir.path().join("cairn")] {
            let body = std::fs::read_to_string(file).unwrap();
            assert!(body.contains(CAIRN_SHIM_MARKER), "{body}");
            assert!(body.contains("C:/cairn/cairn-cmd.exe"), "{body}");
        }
    }

    #[test]
    fn foreign_cmd_without_marker_is_not_clobbered() {
        let foreign = "@echo off\r\necho the user's own script\r\n";
        let dir = tempfile::tempdir().unwrap();
        let shim = dir.path().join("cairn.cmd");
        std::fs::write(&shim, foreign).unwrap();
        let new_body = format!("@echo off\r\nrem {CAIRN_SHIM_MARKER}\r\n\"x\" %*\r\n");
        assert!(
            !write_shim_file_if_ours(&shim, &new_body, "cairn"),
            "a foreign .cmd without the marker is left untouched"
        );
        assert_eq!(std::fs::read_to_string(&shim).unwrap(), foreign);
    }
}
