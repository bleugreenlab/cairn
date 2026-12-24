use std::path::{Path, PathBuf};
use std::sync::OnceLock;

#[cfg(not(windows))]
use std::process::{Command, Output, Stdio};
#[cfg(not(windows))]
use std::time::{Duration, Instant};

static USER_PATH: OnceLock<String> = OnceLock::new();

#[cfg(windows)]
const PATH_SEP: char = ';';
#[cfg(not(windows))]
const PATH_SEP: char = ':';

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

// WHY: a diagnostic, not the spawn's lookup: Windows also searches the
// application and system directories ahead of PATH.
pub fn locate_program(program: &str) -> Option<PathBuf> {
    resolve_on_path(
        &std::env::var("PATH").unwrap_or_default(),
        PATH_SEP,
        &executable_extensions(),
        program,
    )
}

// WHY: CMD tries a dotted name as written before appending PATHEXT, and PATH
// directory order takes precedence over extension order.
fn resolve_on_path(
    path: &str,
    separator: char,
    executable_extensions: &str,
    program: &str,
) -> Option<PathBuf> {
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
                .map(|ext| format!("{program}{}", ext.to_ascii_lowercase())),
        );
        names
    };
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

// WHY: execvp passes over a file only another user class may execute (EACCES)
// and keeps walking PATH, so this asks about the effective user.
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

#[cfg(not(windows))]
enum PathWalk {
    Found(PathBuf),
    NotFound,
    DependsOnWorkingDirectory,
}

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

// WHY: on Unix a bare name is resolved up front so std can use posix_spawn;
// otherwise it forks, and macOS fork() holds every malloc zone lock while it
// copies a long-lived runner's address space.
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

#[cfg(windows)]
pub fn command_on_path_strict(
    program: &str,
    search_path: &str,
) -> std::io::Result<std::process::Command> {
    command_on_path_with_pathext(program, search_path, &executable_extensions())
}

// WHY: std's Windows bare-name lookup only appends .exe, and it dispatches an
// explicit .cmd or .bat through cmd with batch escaping.
#[cfg(windows)]
pub fn command_on_path_with_pathext(
    program: &str,
    search_path: &str,
    path_ext: &str,
) -> std::io::Result<std::process::Command> {
    let given = Path::new(program);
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
    let mut command = crate::spawn::command(crate::tool_forwarder::behind_cmd_forwarder(resolved));
    command.env("PATH", search_path).env("PATHEXT", path_ext);
    Ok(command)
}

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

pub fn default_shell() -> String {
    std::env::var("SHELL")
        .or_else(|_| std::env::var("COMSPEC"))
        .unwrap_or_else(|_| {
            if cfg!(windows) {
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

pub fn user_path() -> &'static str {
    USER_PATH.get_or_init(|| {
        #[cfg(any(test, feature = "test-utils"))]
        if let Ok(path) = std::env::var("CAIRN_TEST_USER_PATH") {
            return path;
        }

        let home = user_home();

        #[cfg(windows)]
        {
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

pub fn cairn_bin_dir() -> PathBuf {
    crate::paths::cairn_home().join("bin")
}

fn prepend_cairn_bin(bin_dir: &Path, user_path: &str) -> String {
    format!("{}{}{}", bin_dir.display(), PATH_SEP, user_path)
}

pub fn agent_shell_path() -> String {
    prepend_cairn_bin(&cairn_bin_dir(), user_path())
}

pub fn install_process_path() -> String {
    let path = agent_shell_path();
    std::env::set_var("PATH", &path);
    path
}

// WHY: a service manager starts a resident executor with no environment, so
// cairn_home() names ~/.cairn, whose `cairn` may be a stale CLI; the executor
// home's bin leads.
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

pub fn install_executor_process_path(executor_home: &Path) -> String {
    let path = executor_shell_path(executor_home);
    std::env::set_var("PATH", &path);
    path
}

// WHY: a login shell's rc files may print before the probe runs, so only the
// records after the last sentinel are read.
pub const LOGIN_ENV_SENTINEL: &str = "__CAIRN_LOGIN_ENVIRONMENT_FOLLOWS__";

pub fn login_env_probe_script() -> String {
    format!("printf '%s\\n' {LOGIN_ENV_SENTINEL}; command env -0")
}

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
    fn windows_resolution_passes_over_an_extensionless_sibling() {
        let temp = tempfile::tempdir().unwrap();
        let bin = temp.path();
        std::fs::write(bin.join("bun"), b"#!/bin/sh\n").unwrap();
        let path = bin.display().to_string();
        assert_eq!(resolve_on_path(&path, ';', "", "bun"), None);
        for name in ["bun.cmd", "bun.exe"] {
            std::fs::write(bin.join(name), b"").unwrap();
            assert_eq!(resolve_on_path(&path, ';', "", "bun"), Some(bin.join(name)));
        }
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

    #[test]
    fn unix_resolution_never_invents_an_executable_suffix() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("cargo.exe"), b"").unwrap();

        let path = format!("/usr/bin:{}", temp.path().display());
        assert_eq!(resolve_on_path(&path, ':', "", "cargo"), None);
    }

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

    #[test]
    fn resolution_ignores_a_directory_sharing_the_program_name() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join("cargo")).unwrap();

        let path = temp.path().display().to_string();
        assert_eq!(resolve_on_path(&path, ':', "", "cargo"), None);
    }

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

    #[cfg(not(windows))]
    #[test]
    fn resolution_requires_execute_permission_for_this_user() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(&second).unwrap();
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
        assert_eq!(run(format!("{}:bin", fallback.display())), "fallback");
        assert_eq!(
            command_on_path("tool", &format!("{}:bin", fallback.display())).get_program(),
            fallback.join("tool").as_os_str()
        );
    }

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

    #[test]
    fn the_login_env_is_read_after_the_sentinel_and_drops_multiline_values() {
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
        let lines = format!("{LOGIN_ENV_SENTINEL}\nPATH=/usr/bin\nGH_HOST=github.com\n");
        assert!(parse_login_env(&lines).is_empty());
    }
}
