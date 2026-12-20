//! The PATH a Cairn process gives the commands it runs.
//!
//! Every host Cairn runs on starts from a stunted PATH. A signed macOS app
//! inherits the launch services environment, a launchd daemon inherits
//! `/usr/bin:/bin:/usr/sbin:/sbin`, and a non-interactive `ssh` session gets
//! whatever sshd hands it — none of which include the user-installed toolchains
//! (`bun`, `node`, `cargo`, `gh`, `claude`) that project commands invoke by bare
//! name. This module composes the PATH a user's own login shell would give, so
//! a bare `bun i` resolves the same way no matter how the process that runs it
//! was started.
//!
//! It lives in `cairn-common` because the answer must not depend on which
//! binary asked, or on which machine asked on another machine's behalf. A PATH
//! is a fact about ONE host's filesystem: composing it here and shipping it to a
//! process elsewhere names directories that do not exist there. So each process
//! composes its own, on its own machine — the runner for what it spawns, and the
//! executor for everything it runs, cell setup commands and batch commands
//! alike. Nothing about a spawn path or a placement decision may decide what a
//! command can see.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

#[cfg(not(windows))]
use std::process::{Command, Output, Stdio};
#[cfg(not(windows))]
use std::time::{Duration, Instant};

/// Resolved once per process: the composition shells out to a login shell, and
/// the answer cannot change without the process restarting anyway.
static USER_PATH: OnceLock<String> = OnceLock::new();

#[cfg(windows)]
const PATH_SEP: char = ';';
#[cfg(not(windows))]
const PATH_SEP: char = ':';

/// cmd's default when the environment does not supply PATHEXT.
const DEFAULT_PATHEXT: &str = ".COM;.EXE;.BAT;.CMD";
#[cfg(not(windows))]
const EXECUTABLE_SUFFIX: &str = "";

fn executable_extensions() -> String {
    #[cfg(windows)]
    {
        std::env::var("PATHEXT").unwrap_or_else(|_| DEFAULT_PATHEXT.to_string())
    }
    #[cfg(not(windows))]
    {
        EXECUTABLE_SUFFIX.to_string()
    }
}

/// The OS account this process runs as — the identity whose home directory and
/// per-user tool installs [`user_path`] composes around.
///
/// This is load-bearing for toolchain detection rather than decoration. A
/// per-user install belongs to exactly one account, so a machine can carry a
/// perfectly good toolchain that the account Cairn logs in as cannot reach.
/// Naming the account is what lets "this machine has no Rust" and "this machine
/// has Rust, installed for somebody else" be told apart at the fleet surface,
/// instead of both arriving as an unexplained empty list.
pub fn account_name() -> String {
    #[cfg(windows)]
    {
        std::env::var("USERNAME").unwrap_or_else(|_| "unknown".to_string())
    }
    #[cfg(not(windows))]
    {
        std::env::var("USER")
            .or_else(|_| std::env::var("LOGNAME"))
            .unwrap_or_else(|_| "unknown".to_string())
    }
}

/// Where a spawn of `program` would find it, searching this process's own PATH
/// the way the platform's spawner does.
///
/// A diagnostic, not the spawn's own lookup: Windows also consults the
/// application directory and the system directories ahead of PATH, so `None`
/// here means "not on PATH", never "unspawnable". A caller that also ran the
/// command should believe the exit status over this answer and report both.
pub fn locate_program(program: &str) -> Option<PathBuf> {
    resolve_on_path(
        &std::env::var("PATH").unwrap_or_default(),
        PATH_SEP,
        &executable_extensions(),
        program,
    )
}

/// PATH resolution with explicit platform inputs, so Windows PATHEXT ordering
/// is tested on every host. Unix supplies an empty extension string and searches
/// for the literal name; Windows supplies its semicolon-separated PATHEXT.
fn resolve_on_path(
    path: &str,
    separator: char,
    executable_extensions: &str,
    program: &str,
) -> Option<PathBuf> {
    // A name carrying a path component is never searched for: the spawner uses
    // it as written, so reporting a PATH entry instead would name a directory
    // that had nothing to do with what ran.
    let given = Path::new(program);
    if given
        .parent()
        .is_some_and(|parent| !parent.as_os_str().is_empty())
    {
        return given.is_file().then(|| given.to_path_buf());
    }
    let file_names = if separator != ';' {
        vec![program.to_string()]
    } else {
        let extensions = if executable_extensions.is_empty() {
            DEFAULT_PATHEXT
        } else {
            executable_extensions
        };
        // CMD tries a dotted name exactly before appending extensions. A dot
        // alone does not make "some.tool.cmd" invisible to "some.tool".
        let mut names = if given.extension().is_some() {
            vec![program.to_string()]
        } else {
            Vec::new()
        };
        names.extend(
            extensions
                .split(';')
                .map(str::trim)
                .filter(|ext| ext.starts_with('.') && !ext.contains(['/', '\\', ':']))
                // Windows compares names case-insensitively. Normalize here so
                // the same fixtures exercise this algorithm on Unix hosts.
                .map(|ext| format!("{program}{}", ext.to_ascii_lowercase())),
        );
        names
    };
    // PATH directories take precedence over extensions: a managed npm.cmd in
    // the first directory must beat a host npm.exe in a later one.
    path.split(separator)
        .map(|entry| {
            if separator == ';' {
                entry.trim_matches('"')
            } else {
                entry
            }
        })
        .filter(|entry| !entry.is_empty())
        .find_map(|entry| {
            file_names
                .iter()
                .map(|name| Path::new(entry).join(name))
                .find(|candidate| candidate.is_file())
        })
}

/// Whether `execve` would run `candidate` for this process: a regular file the
/// *effective* user may execute. An execute bit for some other class of user is
/// not enough, and `execvp` passes over such a file and keeps walking PATH.
#[cfg(not(windows))]
fn executable_by_this_process(candidate: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    if !std::fs::metadata(candidate).is_ok_and(|meta| meta.is_file()) {
        return false;
    }
    let Ok(path) = std::ffi::CString::new(candidate.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: `path` is a valid NUL-terminated string for the duration of the call.
    unsafe { libc::faccessat(libc::AT_FDCWD, path.as_ptr(), libc::X_OK, libc::AT_EACCESS) == 0 }
}

/// What a PATH walk concluded.
#[cfg(not(windows))]
enum PathWalk {
    Found(PathBuf),
    NotFound,
    /// The walk reached a relative or empty entry (empty means the current
    /// directory) before any match, so the answer depends on a working
    /// directory this walk does not know.
    DependsOnWorkingDirectory,
}

/// `execvp`'s walk: entries in order, the first file this process may execute.
/// `relative_base` is the directory relative and empty entries are read
/// against; `None` stops the walk at the first such entry instead of guessing.
#[cfg(not(windows))]
fn walk_path(program: &str, search_path: &str, relative_base: Option<&Path>) -> PathWalk {
    for entry in search_path.split(PATH_SEP) {
        let entry = Path::new(if entry.is_empty() { "." } else { entry });
        let directory = if entry.is_absolute() {
            entry.to_path_buf()
        } else {
            match relative_base {
                Some(base) => base.join(entry),
                None => return PathWalk::DependsOnWorkingDirectory,
            }
        };
        let candidate = directory.join(program);
        if executable_by_this_process(&candidate) {
            return PathWalk::Found(candidate);
        }
    }
    PathWalk::NotFound
}

/// Where a lookup of `program` under `search_path`, made from this process and
/// its working directory, finds it: the answer `which` gives. A name carrying a
/// path component is taken as written. `None` means it is not found.
#[cfg(not(windows))]
pub fn resolve_spawn_program(program: &str, search_path: &str) -> Option<PathBuf> {
    if program.contains('/') {
        let given = Path::new(program);
        return executable_by_this_process(given).then(|| given.to_path_buf());
    }
    let cwd = std::env::current_dir().ok()?;
    match walk_path(program, search_path, Some(&cwd)) {
        PathWalk::Found(found) => Some(found),
        PathWalk::NotFound | PathWalk::DependsOnWorkingDirectory => None,
    }
}

#[cfg(windows)]
pub fn resolve_spawn_program(program: &str, search_path: &str) -> Option<PathBuf> {
    resolve_on_path(search_path, PATH_SEP, &executable_extensions(), program)
}

/// A command that runs `program` with `search_path` as its PATH.
///
/// Windows first tries PATH/PATHEXT, then retains std's native search on a
/// miss. Call `command_on_path_strict` on Windows when a miss must be an error
/// rather than allowing std's application/system-directory and .exe fallback.
///
/// On Unix a bare name is resolved up front, so the spawn names an absolute
/// program and stays on `posix_spawn`; `argv[0]` keeps the name the caller
/// gave. Rust's std can only use `posix_spawn` when it knows what to execute
/// before spawning; a bare name under a PATH the *child* is given has to be
/// searched for in the child, so std forks, and on macOS `fork()` holds every
/// malloc zone lock for as long as it takes to copy the address space, which in
/// a long-lived runner is long enough to stall every thread that allocates.
///
/// The resolution must pick exactly what the child's own `execvp` would, and
/// the child's working directory is set by the caller after this returns. So
/// only absolute PATH entries are walked: if a relative or empty entry comes
/// before any match, the name is left bare and the child resolves it itself,
/// paying the fork to stay correct. A name with a path component, or one that
/// is found nowhere, is also left as given.
pub fn command_on_path(program: &str, search_path: &str) -> std::process::Command {
    #[cfg(not(windows))]
    let mut command = match (!program.contains('/')).then(|| walk_path(program, search_path, None))
    {
        Some(PathWalk::Found(resolved)) => {
            use std::os::unix::process::CommandExt;
            let mut command = crate::spawn::command(resolved);
            command.arg0(program);
            command
        }
        _ => crate::spawn::command(program),
    };
    #[cfg(windows)]
    let mut command = command_on_path_strict(program, search_path)
        .unwrap_or_else(|_| crate::spawn::command(program));
    command.env("PATH", search_path);
    command
}

/// Windows argv spawning using this process's PATHEXT, with no native .exe
/// fallback on a bare-name miss. Use for measured probes and executor argv so
/// what runs agrees with the advertised PATH lookup.
#[cfg(windows)]
pub fn command_on_path_strict(
    program: &str,
    search_path: &str,
) -> std::io::Result<std::process::Command> {
    command_on_path_with_pathext(program, search_path, &executable_extensions())
}

/// Windows argv spawning under the same PATHEXT used by the child. Resolve
/// before spawning: Rust's bare-name lookup only appends .exe, while an explicit
/// .cmd or .bat is dispatched by std through the system cmd with batch argument
/// escaping. Do not turn direct argv into a shell command string.
///
/// Lookup is PATH-only, directory first, then PATHEXT order. Relative entries
/// are interpreted by this process, before the caller sets the child's cwd,
/// matching std's Windows lookup. Supply the effective child PATHEXT here;
/// changing it later on the returned command cannot redo this resolution.
#[cfg(windows)]
pub fn command_on_path_with_pathext(
    program: &str,
    search_path: &str,
    path_ext: &str,
) -> std::io::Result<std::process::Command> {
    let given = Path::new(program);
    // Explicit paths retain std's own handling, including extensionless .exe
    // paths. Only bare names are subject to the PATH/PATHEXT search policy.
    let resolved = if given
        .parent()
        .is_some_and(|parent| !parent.as_os_str().is_empty())
    {
        given.to_path_buf()
    } else {
        resolve_on_path(search_path, PATH_SEP, path_ext, program).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("program {program:?} was not found on PATH under PATHEXT {path_ext:?}"),
            )
        })?
    };
    let mut command = crate::spawn::command(resolved);
    command.env("PATH", search_path).env("PATHEXT", path_ext);
    Ok(command)
}

/// The user's home directory, as the platform names it.
pub fn user_home() -> String {
    #[cfg(windows)]
    {
        std::env::var("USERPROFILE")
            .or_else(|_| std::env::var("HOME"))
            .unwrap_or_else(|_| {
                dirs::home_dir()
                    .map(|p| p.to_string_lossy().to_string())
                    .unwrap_or_else(|| "C:\\Users".to_string())
            })
    }
    #[cfg(not(windows))]
    {
        std::env::var("HOME").unwrap_or_else(|_| {
            dirs::home_dir()
                .map(|p| p.to_string_lossy().to_string())
                .unwrap_or_else(|| "/Users".to_string())
        })
    }
}

/// The default shell for this user, used both to probe for a login PATH and to
/// open interactive terminals.
pub fn default_shell() -> String {
    std::env::var("SHELL")
        .or_else(|_| std::env::var("COMSPEC")) // Windows shell env var
        .unwrap_or_else(|_| {
            if cfg!(windows) {
                // Prefer PowerShell if available, fall back to cmd
                if std::path::Path::new(
                    "C:\\Windows\\System32\\WindowsPowerShell\\v1.0\\powershell.exe",
                )
                .exists()
                {
                    "powershell.exe".to_string()
                } else {
                    "cmd.exe".to_string()
                }
            } else {
                "/bin/bash".to_string()
            }
        })
}

#[cfg(not(windows))]
fn compose_unix_path(home: &str, shell_path: Option<&str>, inherited_path: &str) -> String {
    let user_paths = format!(
        "{home}/.claude/local/bin:{home}/.bun/bin:{home}/.local/bin:{home}/.npm/bin:{home}/.yarn/bin:{home}/.cargo/bin:/usr/local/bin:/opt/homebrew/bin"
    );
    let mut paths = vec![user_paths];
    if let Some(shell_path) = shell_path.filter(|path| !path.is_empty()) {
        paths.push(shell_path.to_string());
    }
    if !inherited_path.is_empty() {
        paths.push(inherited_path.to_string());
    }
    paths.push("/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin".to_string());
    paths.join(":")
}

/// A PATH for finding CLI tools on THIS machine: the common install locations
/// under this user's home, the PATH their login shell resolves, the PATH this
/// process inherited, and the standard system directories. Cached after the
/// first call, which is the only one that pays for the login-shell probe.
pub fn user_path() -> &'static str {
    USER_PATH.get_or_init(|| {
        #[cfg(any(test, feature = "test-utils"))]
        if let Ok(path) = std::env::var("CAIRN_TEST_USER_PATH") {
            return path;
        }

        let home = user_home();

        #[cfg(windows)]
        {
            // Windows common paths where CLI tools are installed
            let common_paths = [
                format!("{}\\.bun\\bin", home),
                format!("{}\\AppData\\Local\\Programs\\bun", home),
                format!("{}\\.cargo\\bin", home),
                format!("{}\\AppData\\Roaming\\npm", home),
                format!("{}\\AppData\\Local\\Yarn\\bin", home),
                format!("{}\\scoop\\shims", home),
                "C:\\Program Files\\nodejs".to_string(),
                "C:\\Program Files\\Git\\cmd".to_string(),
            ];

            // Get existing PATH and prepend common paths
            let existing_path = std::env::var("PATH").unwrap_or_default();
            let mut all_paths: Vec<&str> = common_paths.iter().map(|s| s.as_str()).collect();
            if !existing_path.is_empty() {
                all_paths.push(&existing_path);
            }

            all_paths.join(&PATH_SEP.to_string())
        }

        #[cfg(not(windows))]
        {
            compose_unix_path(
                &home,
                resolve_user_shell_path().as_deref(),
                &std::env::var("PATH").unwrap_or_default(),
            )
        }
    })
}

/// The host-owned bin directory (`<cairn_home>/bin`) that holds Cairn's own tool
/// shims (`cairn`, `jj`, `bun`, `uv`). Keyed off the resolved Cairn home, so a
/// dev instance's separate home gets its own shim dir.
pub fn cairn_bin_dir() -> PathBuf {
    crate::paths::cairn_home().join("bin")
}

/// Compose an agent-shell PATH by placing `bin_dir` ahead of `user_path`.
fn prepend_cairn_bin(bin_dir: &Path, user_path: &str) -> String {
    format!("{}{}{}", bin_dir.display(), PATH_SEP, user_path)
}

/// The PATH every command Cairn runs resolves against: the host-owned shim dir
/// ahead of [`user_path`]. Prepending the shim dir is what makes `cairn`, `jj`,
/// `bun`, and `uv` resolve regardless of how the user's own PATH is configured,
/// and lets Cairn's bundled copies win over a system install.
pub fn agent_shell_path() -> String {
    prepend_cairn_bin(&cairn_bin_dir(), user_path())
}

/// Adopt [`agent_shell_path`] as this process's own PATH, so every command it
/// spawns inherits it without each spawn site restating it. Returns the composed
/// value so the caller can log what its machine resolved.
///
/// Call this once, early, before any threads that read the environment exist.
pub fn install_process_path() -> String {
    let path = agent_shell_path();
    std::env::set_var("PATH", &path);
    path
}

/// The PATH an executor gives every command it runs: its own home's bin dir
/// first, then [`agent_shell_path`].
///
/// The executor's home is the one its launch named, not [`crate::paths::cairn_home`].
/// A resident executor is started by a service manager with `--config` and no
/// environment, so `cairn_home()` answers `~/.cairn` — a directory the executor
/// does not own, holding whatever `cairn` a person once installed there at
/// whatever version. The runner installs the CLI matching the executor's own
/// publication into `<executor home>/bin`, so that directory has to lead, or a
/// stale CLI that parses some subcommands and not others decides what a cell's
/// `cairn` is.
///
/// The default home's bin dir stays on the PATH behind it, because another Cairn
/// install on the same machine may hold `jj`/`bun`/`uv` shims a cell resolves;
/// it just never decides which `cairn` runs. A colocated executor's home is the
/// runner's own, so for it this is exactly [`agent_shell_path`].
pub fn executor_shell_path(executor_home: &Path) -> String {
    compose_executor_path(&executor_home.join("bin"), &cairn_bin_dir(), user_path())
}

fn compose_executor_path(executor_bin: &Path, default_bin: &Path, user_path: &str) -> String {
    if executor_bin == default_bin {
        prepend_cairn_bin(executor_bin, user_path)
    } else {
        prepend_cairn_bin(executor_bin, &prepend_cairn_bin(default_bin, user_path))
    }
}

/// Adopt [`executor_shell_path`] as this process's own PATH. The same
/// single-threaded precondition as [`install_process_path`] applies.
pub fn install_executor_process_path(executor_home: &Path) -> String {
    let path = executor_shell_path(executor_home);
    std::env::set_var("PATH", &path);
    path
}

/// The line a login-shell environment probe prints before `command env -0`,
/// so whatever the shell's rc files print first is never read as a variable.
pub const LOGIN_ENV_SENTINEL: &str = "__CAIRN_LOGIN_ENVIRONMENT_FOLLOWS__";

/// The script a shell runs, after `-ilc`, to print its environment behind
/// [`LOGIN_ENV_SENTINEL`] as NUL-terminated `NAME=value` records (GNU and
/// BSD `env -0`). Valid in bash, zsh and fish alike.
pub fn login_env_probe_script() -> String {
    format!("printf '%s\\n' {LOGIN_ENV_SENTINEL}; command env -0")
}

/// The environment a probe printed: every NUL-terminated `NAME=value` record
/// after the last sentinel. Records are unambiguous, so a value's own lines
/// can never be read as further variables; a value that spans lines is still
/// dropped, since the act's environment carries single-line values only.
/// Output with no NUL at all is an `env` that ignored `-0`, and reads as no
/// environment rather than a guess.
pub fn parse_login_env(output: &str) -> std::collections::BTreeMap<String, String> {
    let mut env = std::collections::BTreeMap::new();
    let Some((_, after)) = output.rsplit_once(&format!("{LOGIN_ENV_SENTINEL}\n")) else {
        return env;
    };
    if !after.contains('\0') {
        return env;
    }
    for record in after.split('\0') {
        let Some((name, value)) = record.split_once('=') else {
            continue;
        };
        if is_env_name(name) && !value.contains('\n') {
            env.insert(name.to_string(), value.to_string());
        }
    }
    env
}

fn is_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The environment `shell` builds as an interactive login shell, bounded by
/// `timeout`. The one probe of a user's login environment: the composed PATH
/// reads its `PATH`.
#[cfg(not(windows))]
pub fn resolve_user_shell_env(
    shell: &str,
    timeout: Duration,
) -> Result<std::collections::BTreeMap<String, String>, String> {
    shell_env(shell, "-ilc", timeout)
}

#[cfg(not(windows))]
fn shell_env(
    shell: &str,
    flags: &str,
    timeout: Duration,
) -> Result<std::collections::BTreeMap<String, String>, String> {
    let mut command = crate::spawn::command(shell);
    command.args([flags, &login_env_probe_script()]);
    let output = command_output_with_timeout(&mut command, timeout)
        .map_err(|error| format!("{shell} could not start: {error}"))?;
    let env = parse_login_env(&String::from_utf8_lossy(&output.stdout));
    if env.is_empty() {
        return Err(format!(
            "{shell} printed no environment within {} ms",
            timeout.as_millis()
        ));
    }
    Ok(env)
}

#[cfg(not(windows))]
fn resolve_user_shell_path() -> Option<String> {
    let shell = default_shell();
    #[cfg(any(test, feature = "test-utils"))]
    {
        // nextest processes share a run's temp directory, but not OnceLock.
        let cache = std::env::temp_dir().join(test_shell_path_cache_key(&shell, &user_home()));
        cached_test_shell_path(&cache, || probe_user_shell_path(&shell))
    }
    #[cfg(not(any(test, feature = "test-utils")))]
    probe_user_shell_path(&shell)
}

#[cfg(all(not(windows), any(test, feature = "test-utils")))]
fn test_shell_path_cache_key(shell: &str, home: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    // Length-prefix each input so field boundaries cannot alias.
    for input in [shell, home] {
        hash.update((input.len() as u64).to_le_bytes());
        hash.update(input.as_bytes());
    }
    format!("cairn-test-shell-path-{}", hex::encode(hash.finalize()))
}

#[cfg(all(not(windows), any(test, feature = "test-utils")))]
fn cached_test_shell_path(cache: &Path, probe: impl FnOnce() -> Option<String>) -> Option<String> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    if let Ok(encoded) = std::fs::read_to_string(cache) {
        if encoded == "0\n" {
            return None;
        }
        if let Some(path) = encoded.strip_prefix("1\n") {
            return Some(path.to_string());
        }
    }
    let resolved = probe();
    let encoded = match &resolved {
        Some(path) => format!("1\n{path}"),
        None => "0\n".to_string(),
    };
    let temporary = cache.with_extension(uuid::Uuid::new_v4().to_string());
    // Publish only complete files; simultaneous misses may probe independently.
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)
    {
        if file.write_all(encoded.as_bytes()).is_ok() {
            let _ = std::fs::rename(&temporary, cache);
        }
        let _ = std::fs::remove_file(&temporary);
    }
    resolved
}

#[cfg(not(windows))]
fn probe_user_shell_path(shell: &str) -> Option<String> {
    let path = |env: std::collections::BTreeMap<String, String>| {
        env.get("PATH").filter(|path| !path.is_empty()).cloned()
    };
    resolve_user_shell_env(shell, Duration::from_secs(3))
        .ok()
        .and_then(path)
        .or_else(|| {
            shell_env("sh", "-lc", Duration::from_secs(3))
                .ok()
                .and_then(path)
        })
}

#[cfg(not(windows))]
fn command_output_with_timeout(
    command: &mut Command,
    timeout: Duration,
) -> std::io::Result<Output> {
    let mut child = command
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()?;
    let deadline = Instant::now() + timeout;
    let mut poll = Duration::from_millis(1);

    loop {
        if child.try_wait()?.is_some() {
            return child.wait_with_output();
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            return child.wait_with_output();
        }
        std::thread::sleep(poll.min(deadline.saturating_duration_since(Instant::now())));
        poll = (poll * 2).min(Duration::from_millis(25));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(not(windows))]
    #[test]
    fn test_shell_path_cache_keys_include_shell_and_home() {
        let key = test_shell_path_cache_key("/bin/bash", "/home/one");
        assert_eq!(key, test_shell_path_cache_key("/bin/bash", "/home/one"));
        assert_ne!(key, test_shell_path_cache_key("/bin/zsh", "/home/one"));
        assert_ne!(key, test_shell_path_cache_key("/bin/bash", "/home/two"));
        assert_ne!(
            test_shell_path_cache_key("ab", "c"),
            test_shell_path_cache_key("a", "bc")
        );
    }

    #[cfg(not(windows))]
    #[test]
    fn test_shell_path_cache_preserves_optional_values_and_skips_the_probe() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("path");
        for value in [None, Some(String::new()), Some("/shell/bin:\n/bin".into())] {
            std::fs::write(&cache, "invalid").unwrap();
            assert_eq!(cached_test_shell_path(&cache, || value.clone()), value);
            assert_eq!(
                cached_test_shell_path(&cache, || panic!("cached value must avoid probing")),
                value
            );
        }
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
    }

    /// The bgsrv-ub shape: a resident executor whose home is `~/.cairn-exec`
    /// on a machine where `~/.cairn/bin/cairn` is somebody's old CLI. The
    /// runner-installed CLI's directory must come first, or the stale one runs.
    #[test]
    fn an_executor_home_bin_leads_ahead_of_the_default_cairn_bin() {
        let composed = compose_executor_path(
            Path::new("/home/dev/.cairn-exec/bin"),
            Path::new("/home/dev/.cairn/bin"),
            "/home/dev/.local/bin",
        );
        let entries: Vec<&str> = composed.split(PATH_SEP).collect();
        assert_eq!(
            entries,
            [
                "/home/dev/.cairn-exec/bin",
                "/home/dev/.cairn/bin",
                "/home/dev/.local/bin"
            ]
        );
    }

    /// npm's twin: `<home>/bin/npm` is the wrapper running the publication's
    /// tree, and a host's npm later on PATH must never answer for it.
    #[cfg(not(windows))]
    #[test]
    fn a_cells_bare_npm_is_the_executor_bins_wrapper() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let executor_bin = temp.path().join(".cairn-exec/bin");
        let default_bin = temp.path().join(".cairn/bin");
        let host_bin = temp.path().join("usr/bin");
        for dir in [&executor_bin, &default_bin, &host_bin] {
            std::fs::create_dir_all(dir).unwrap();
        }
        for dir in [&executor_bin, &default_bin, &host_bin] {
            let npm = dir.join("npm");
            std::fs::write(&npm, b"#!/bin/sh\n").unwrap();
            std::fs::set_permissions(&npm, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let composed =
            compose_executor_path(&executor_bin, &default_bin, host_bin.to_str().unwrap());
        assert_eq!(
            resolve_on_path(&composed, PATH_SEP, EXECUTABLE_SUFFIX, "npm"),
            Some(executor_bin.join("npm"))
        );
    }

    /// A colocated executor shares the runner's home, and its PATH is the
    /// runner's agent PATH with no duplicated entry.
    #[test]
    fn a_colocated_executor_path_is_the_agent_path() {
        let bin = Path::new("/home/dev/.cairn/bin");
        assert_eq!(
            compose_executor_path(bin, bin, "/usr/bin"),
            prepend_cairn_bin(bin, "/usr/bin")
        );
    }

    #[cfg(not(windows))]
    #[test]
    fn unix_path_keeps_resolved_shell_and_inherited_entries() {
        let path = compose_unix_path(
            "/home/dev",
            Some("/shell/bin:/shell/sbin"),
            "/inherited/bin",
        );
        assert!(path.contains(":/shell/bin:/shell/sbin:/inherited/bin:"));
        assert!(path.ends_with("/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"));
    }

    #[test]
    fn windows_resolution_honours_pathext_order_within_each_path_entry() {
        let temp = tempfile::tempdir().unwrap();
        let first = temp.path().join("managed bin");
        let second = temp.path().join("host");
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        std::fs::write(first.join("npm.cmd"), b"@echo 11.19.1\r\n").unwrap();
        std::fs::write(first.join("npm.exe"), b"").unwrap();
        std::fs::write(second.join("npm.com"), b"").unwrap();
        let path = format!("{};{}", first.display(), second.display());
        assert_eq!(
            resolve_on_path(&path, ';', ".CMD;.EXE;.COM", "npm"),
            Some(first.join("npm.cmd"))
        );
        assert_eq!(
            resolve_on_path(&path, ';', ".EXE;.CMD", "npm"),
            Some(first.join("npm.exe"))
        );
        assert_eq!(
            resolve_on_path(&path, ';', ".BAT;.CMD", "npm"),
            Some(first.join("npm.cmd"))
        );
        assert_eq!(resolve_on_path(&path, ';', ".BAT", "npm"), None);
    }

    #[test]
    fn windows_resolution_defaults_empty_pathext_and_tries_dotted_names() {
        let temp = tempfile::tempdir().unwrap();
        let bin = temp.path();
        std::fs::write(bin.join("npm.cmd"), b"").unwrap();
        std::fs::write(bin.join("some.tool.cmd"), b"").unwrap();
        let path = format!("\"{}\"", bin.display());
        assert_eq!(
            resolve_on_path(&path, ';', "", "npm"),
            Some(bin.join("npm.cmd"))
        );
        assert_eq!(
            resolve_on_path(&path, ';', ".CMD", "some.tool"),
            Some(bin.join("some.tool.cmd"))
        );
        std::fs::write(bin.join("some.tool"), b"").unwrap();
        assert_eq!(
            resolve_on_path(&path, ';', ".CMD", "some.tool"),
            Some(bin.join("some.tool"))
        );
        assert_eq!(
            resolve_on_path(&path, ';', ".EXE", "npm.cmd"),
            Some(bin.join("npm.cmd"))
        );
        assert_eq!(resolve_on_path(&path, ';', ".EXE", "npm"), None);
        assert_eq!(resolve_on_path(&path, ';', "CMD;../exe;.BAT", "npm"), None);
    }

    /// The Unix lookup is literal: a `cargo.exe` sitting on a Unix PATH is not
    /// the `cargo` a spawn would find, and claiming otherwise would advertise a
    /// toolchain that cannot run.
    #[test]
    fn unix_resolution_never_invents_an_executable_suffix() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("cargo.exe"), b"").unwrap();

        let path = format!("/usr/bin:{}", temp.path().display());
        assert_eq!(resolve_on_path(&path, ':', "", "cargo"), None);
    }

    /// The composed Windows PATH names install locations that need not exist;
    /// an absent directory is skipped, not treated as a resolution failure.
    #[test]
    fn resolution_skips_empty_and_absent_path_entries() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("cargo.exe"), b"").unwrap();

        let path = format!(";C:\\Users\\absent\\.cargo\\bin;;{}", temp.path().display());
        assert_eq!(
            resolve_on_path(&path, ';', ".exe", "cargo"),
            Some(temp.path().join("cargo.exe"))
        );
    }

    /// A directory named like the program is not the program. `is_file` is what
    /// keeps `.../cargo/` from being reported as a resolved `cargo`.
    #[test]
    fn resolution_ignores_a_directory_sharing_the_program_name() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join("cargo")).unwrap();

        let path = temp.path().display().to_string();
        assert_eq!(resolve_on_path(&path, ':', "", "cargo"), None);
    }

    /// A program named by path is used as given. Searching PATH for it would
    /// report a directory that had no part in running it.
    #[test]
    fn a_program_named_by_path_is_not_searched_for_on_path() {
        let temp = tempfile::tempdir().unwrap();
        let elsewhere = temp.path().join("elsewhere");
        std::fs::create_dir_all(&elsewhere).unwrap();
        let program = elsewhere.join("cargo");
        std::fs::write(&program, b"").unwrap();

        let program = program.display().to_string();
        assert_eq!(
            resolve_on_path("/usr/bin", ':', "", &program),
            Some(PathBuf::from(&program))
        );
        assert_eq!(
            resolve_on_path("", ':', "", &format!("{program}-absent")),
            None
        );
    }

    #[cfg(not(windows))]
    fn write_program(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, b"#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    /// `execvp` passes over a file it cannot execute and keeps walking PATH, so
    /// the in-process resolution must as well, or it would name a different
    /// program than the forked lookup it replaces.
    #[cfg(not(windows))]
    #[test]
    fn spawn_resolution_skips_files_without_an_execute_bit() {
        let temp = tempfile::tempdir().unwrap();
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        write_program(&first.join("tool"), 0o644);
        write_program(&second.join("tool"), 0o755);
        std::fs::create_dir_all(first.join("dir-tool")).unwrap();

        let path = format!("{}::{}", first.display(), second.display());
        assert_eq!(
            resolve_spawn_program("tool", &path),
            Some(second.join("tool"))
        );
        assert_eq!(resolve_spawn_program("dir-tool", &path), None);
        assert_eq!(resolve_spawn_program("absent", &path), None);
        let named = second.join("tool").display().to_string();
        assert_eq!(
            resolve_spawn_program(&named, ""),
            Some(PathBuf::from(&named))
        );
    }

    /// A file this user cannot execute is passed over even when some other
    /// class of user holds an execute bit on it, as `execvp` does after EACCES.
    #[cfg(not(windows))]
    #[test]
    fn resolution_requires_execute_permission_for_this_user() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        // Other-execute only, and owned by this user: an ordinary user may not
        // run it, while root may run any file carrying some execute bit.
        for (dir, mode, says) in [(&first, 0o645, "first"), (&second, 0o755, "second")] {
            let tool = dir.join("tool");
            std::fs::write(&tool, format!("#!/bin/sh\nprintf {says}\n")).unwrap();
            std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        let path = format!("{}:{}", first.display(), second.display());
        let (expected_dir, expected_output) = if unsafe { libc::geteuid() } == 0 {
            (&first, "first")
        } else {
            (&second, "second")
        };

        assert_eq!(
            resolve_spawn_program("tool", &path),
            Some(expected_dir.join("tool"))
        );
        let output = command_on_path("tool", &path).output().unwrap();
        assert_eq!(String::from_utf8(output.stdout).unwrap(), expected_output);
    }

    /// Relative and empty PATH entries are read against the *child's* working
    /// directory, which the caller sets after the command is built. The
    /// resolver must not answer for them from this process's directory: the
    /// child has to find `bin/tool` and `./tool` under its own cwd ahead of
    /// an absolute fallback later in PATH.
    #[cfg(not(windows))]
    #[test]
    fn relative_path_entries_resolve_against_the_childs_directory() {
        let temp = tempfile::tempdir().unwrap();
        let child = temp.path().join("child");
        let fallback = temp.path().join("fallback");
        std::fs::create_dir_all(child.join("bin")).unwrap();
        std::fs::create_dir_all(&fallback).unwrap();
        for (path, says) in [
            (child.join("bin/tool"), "child-bin"),
            (child.join("tool"), "child-cwd"),
            (fallback.join("tool"), "fallback"),
        ] {
            use std::os::unix::fs::PermissionsExt;
            std::fs::write(&path, format!("#!/bin/sh\nprintf {says}\n")).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let run = |search_path: String| {
            let output = command_on_path("tool", &search_path)
                .current_dir(&child)
                .output()
                .unwrap();
            String::from_utf8(output.stdout).unwrap()
        };

        assert_eq!(run(format!("bin:{}", fallback.display())), "child-bin");
        assert_eq!(run(format!(":{}", fallback.display())), "child-cwd");
        // An absolute entry ahead of any relative one decides on its own.
        assert_eq!(run(format!("{}:bin", fallback.display())), "fallback");
        assert_eq!(
            command_on_path("tool", &format!("{}:bin", fallback.display())).get_program(),
            fallback.join("tool").as_os_str()
        );
    }

    /// The resolved command runs the program it names while the child still
    /// sees the PATH it was given, and a name that resolves nowhere is left
    /// bare to fail exactly as an unresolved spawn would.
    #[cfg(not(windows))]
    #[test]
    fn command_on_path_resolves_the_program_under_the_given_path() {
        let temp = tempfile::tempdir().unwrap();
        let script = temp.path().join("probe-tool");
        std::fs::write(&script, b"#!/bin/sh\nprintf '%s' \"$PATH\"\n").unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let search_path = format!("{}:/usr/bin:/bin", temp.path().display());

        let mut command = command_on_path("probe-tool", &search_path);
        assert_eq!(command.get_program(), script.as_os_str());
        let output = command.output().unwrap();
        assert!(output.status.success());
        assert_eq!(String::from_utf8(output.stdout).unwrap(), search_path);

        let unresolved = command_on_path("no-such-tool-anywhere", &search_path);
        assert_eq!(unresolved.get_program(), "no-such-tool-anywhere");
    }

    /// rc-file chatter before the sentinel is never a variable, and a value
    /// that spans lines is dropped rather than passed truncated.
    #[test]
    fn the_login_env_is_read_after_the_sentinel_and_drops_multiline_values() {
        // A multiline value whose continuation looks like a variable must not
        // invent one or override a real one.
        let output = format!(
            "PATH=/from/rc/noise\nWelcome back!\n{LOGIN_ENV_SENTINEL}\n\
             PATH=/opt/homebrew/bin:/usr/bin\0GH_HOST=github.com\0\
             BANNER=hello\nGH_HOST=wrong.example\nPATH=/evil\0\
             EMPTY=\0EQ=a=b\0"
        );
        let env = parse_login_env(&output);
        assert_eq!(
            env.get("PATH").map(String::as_str),
            Some("/opt/homebrew/bin:/usr/bin")
        );
        assert_eq!(env.get("GH_HOST").map(String::as_str), Some("github.com"));
        assert_eq!(env.get("EMPTY").map(String::as_str), Some(""));
        assert_eq!(env.get("EQ").map(String::as_str), Some("a=b"));
        assert!(!env.contains_key("BANNER"));
        assert_eq!(env.len(), 4);
        assert!(parse_login_env("PATH=/no/sentinel\0").is_empty());
        // An `env` that ignored `-0` printed lines, which are not records.
        let lines = format!("{LOGIN_ENV_SENTINEL}\nPATH=/usr/bin\nGH_HOST=github.com\n");
        assert!(parse_login_env(&lines).is_empty());
    }
}
