use std::path::{Path, PathBuf};

pub fn path_within_any(full_path: &Path, dirs: &[PathBuf]) -> bool {
    path_within_resolved(full_path, &resolved_dirs(dirs))
}

pub fn resolved_dirs(dirs: &[PathBuf]) -> Vec<PathBuf> {
    dirs.iter()
        .map(|dir| dir.canonicalize().unwrap_or_else(|_| dir.clone()))
        .collect()
}

pub fn path_within_resolved(full_path: &Path, dirs: &[PathBuf]) -> bool {
    if dirs.is_empty() {
        return false;
    }
    let resolved = if full_path.exists() {
        full_path.canonicalize().ok()
    } else {
        full_path
            .ancestors()
            .find(|ancestor| ancestor.exists())
            .and_then(|ancestor| ancestor.canonicalize().ok())
    };
    let Some(resolved) = resolved else {
        return false;
    };
    dirs.iter().any(|dir| resolved.starts_with(dir))
}

// WHY: axum's default 2 MiB extractor limit rejects large file payloads with 413 before any handler
// runs; every MCP callback router raises it to this.
pub const MCP_CALLBACK_MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

const PROD_CALLBACK_PORT: u16 = 3847;
const DEV_CALLBACK_PORT: u16 = 3857;

// WHY: @cairn/sdk publishes this spelling (CAIRN_RUNNER_PORT, DEFAULT_RUNNER_PORT), so it stays
// frozen.
pub const DEFAULT_RUNNER_PORT: u16 = 3849;

// WHY: not 3850, where operators have put it by hand: that is dev-instance slot 1's runner port.
pub const DEFAULT_EXECUTOR_LISTENER_PORT: u16 = 3846;

pub const DEV_INSTANCE_EXECUTOR_LISTENER_PORT_BASE: u16 = 4700;

pub fn default_executor_listener_port(runner_port: u16) -> u16 {
    match runner_port.checked_sub(DEFAULT_RUNNER_PORT) {
        Some(0) | None => DEFAULT_EXECUTOR_LISTENER_PORT,
        Some(slot) => DEV_INSTANCE_EXECUTOR_LISTENER_PORT_BASE.saturating_add(slot),
    }
}

pub const DEFAULT_REMOTE_GUI_PORT: u16 = 3848;
pub const DEV_INSTANCE_REMOTE_GUI_PORT_BASE: u16 = 4800;

pub fn default_remote_gui_port(runner_port: u16) -> u16 {
    match runner_port.checked_sub(DEFAULT_RUNNER_PORT) {
        Some(0) | None => DEFAULT_REMOTE_GUI_PORT,
        Some(slot) => DEV_INSTANCE_REMOTE_GUI_PORT_BASE.saturating_add(slot),
    }
}

// WHY: cairn-cmd is built --release even when it serves a dev app, so CAIRN_ENV, not
// debug_assertions, decides the mode; the app propagates its resolved mode to every child.
pub fn is_dev() -> bool {
    match std::env::var("CAIRN_ENV") {
        Ok(value) if value.eq_ignore_ascii_case("dev") => true,
        Ok(value) if value.eq_ignore_ascii_case("prod") => false,
        _ => cfg!(debug_assertions),
    }
}

pub fn thread_db_dir() -> PathBuf {
    thread_db_dir_in(&cairn_home())
}

pub fn thread_db_dir_in(home: &Path) -> PathBuf {
    home.join("state").join("threads")
}

pub fn thread_db_path(thread_id: &str) -> PathBuf {
    thread_db_dir().join(format!("{thread_id}.db"))
}

pub fn env_str() -> &'static str {
    if is_dev() {
        "dev"
    } else {
        "prod"
    }
}

pub fn cairn_home() -> PathBuf {
    if let Some(path) = std::env::var_os("CAIRN_HOME").filter(|value| !value.is_empty()) {
        return PathBuf::from(path);
    }

    let suffix = if is_dev() { ".cairn-dev" } else { ".cairn" };
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join(suffix)
}

pub const AGY_HOME_DIR: &str = "agy-home";

// WHY: Existing provider conversation IDs are resident here. On macOS this
// home links to the operator's login keychains, unlike isolated profile homes.
pub fn agy_home() -> PathBuf {
    cairn_home().join(AGY_HOME_DIR)
}

pub const AGY_PROFILES_DIR: &str = "agy-profiles";
pub const AGY_SESSIONS_DIR: &str = "agy-sessions";

// WHY: agy runs unconfined and starts whatever its launch folder lists, so the folder must stay
// outside every directory an agent may write, its own scratch included.
pub fn agy_sessions_root() -> PathBuf {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(home) = crate::scratch::testing::pinned_home() {
        return home.join(AGY_SESSIONS_DIR);
    }
    cairn_home().join(AGY_SESSIONS_DIR)
}

pub const CODEX_PROBE_DIR: &str = "codex-probe";

// WHY: these homes hold the settings an unconfined Codex loads, and a fenced agent on macOS can write
// the account's temp folder.
pub fn codex_probe_homes() -> PathBuf {
    crate::agent_start::home().join("tmp").join(CODEX_PROBE_DIR)
}

pub fn parse_agy_account_id(account_id: &str) -> Option<uuid::Uuid> {
    let encoded = account_id.strip_prefix("acc_")?;
    let id = uuid::Uuid::parse_str(encoded).ok()?;
    (id.to_string() == encoded).then_some(id)
}

pub fn agy_profile_home(account_id: uuid::Uuid) -> PathBuf {
    cairn_home()
        .join(AGY_PROFILES_DIR)
        .join(account_id.to_string())
}

pub const AGY_KEYCHAIN_FILE: &str = "cairn-agy.keychain-db";
pub const AGY_LOGIN_NAMED_KEYCHAIN_FILE: &str = "login.keychain-db";

pub fn agy_profile_has_login_named_keychain(account_id: &str) -> bool {
    let keychains = |id| agy_profile_home(id).join("Library").join("Keychains");
    cfg!(target_os = "macos")
        && parse_agy_account_id(account_id)
            .map(keychains)
            .is_some_and(|dir| {
                dir.join(AGY_LOGIN_NAMED_KEYCHAIN_FILE).exists()
                    && !dir.join(AGY_KEYCHAIN_FILE).exists()
            })
}

#[cfg(unix)]
pub fn resolve_agy_profile_home(account_id: &str) -> Result<PathBuf, String> {
    let id = parse_agy_account_id(account_id).ok_or("Invalid Antigravity profile ID")?;
    let home = agy_profile_home(id);
    validate_agy_profile_dir(home.parent().ok_or("Antigravity profile root is missing")?)?;
    validate_agy_profile_dir(&home)?;
    Ok(home)
}

#[cfg(unix)]
pub fn validate_agy_profile_dir(path: &std::path::Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;

    let metadata = std::fs::symlink_metadata(path)
        .map_err(|error| format!("Antigravity profile directory is unavailable: {error}"))?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
        return Err("Antigravity profile directory must be private and must not be a link".into());
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn resolve_agy_profile_home(_account_id: &str) -> Result<PathBuf, String> {
    Err("Isolated Antigravity profiles are unavailable on this host".into())
}

pub const RUNNER_DB_FILENAME: &str = "cairn.db";

const DESKTOP_BUNDLE_IDENTIFIER: &str = "com.cairn.desktop";

pub fn legacy_appdata_db_path() -> Option<PathBuf> {
    let name = if is_dev() {
        "cairn-dev.turso.db"
    } else {
        "cairn.turso.db"
    };
    dirs::data_dir().map(|dir| dir.join(DESKTOP_BUNDLE_IDENTIFIER).join(name))
}

pub fn cairn_log_dir() -> PathBuf {
    if let Some(path) = std::env::var_os("CAIRN_LOG_DIR").filter(|value| !value.is_empty()) {
        return PathBuf::from(path);
    }

    cairn_home().join("logs")
}

pub fn callback_port() -> u16 {
    env_port("CAIRN_CALLBACK_PORT").unwrap_or_else(|| {
        if is_dev() {
            DEV_CALLBACK_PORT
        } else {
            PROD_CALLBACK_PORT
        }
    })
}

pub fn runner_port() -> u16 {
    env_port("CAIRN_RUNNER_PORT").unwrap_or(DEFAULT_RUNNER_PORT)
}

fn env_port(name: &str) -> Option<u16> {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .filter(|port| *port != 0)
}

// WHY: mirrors RUNNER_PORT_BASE in scripts/dev-instance-slots.ts.
pub const DEV_INSTANCE_RUNNER_PORT_BASE: u16 = DEFAULT_RUNNER_PORT;

pub const DEV_INSTANCE_HOME_PREFIX: &str = ".cairn-dev-";

pub const DEV_INSTANCE_DB_FILENAME: &str = RUNNER_DB_FILENAME;

const DEV_INSTANCE_REGISTRY_FILENAME: &str = ".cairn-dev-instances.json";

// WHY: dev:instance roots live under the real home even when the host app runs with a CAIRN_HOME
// override.
pub fn os_home_dir() -> Option<PathBuf> {
    dirs::home_dir()
}

// WHY: matches `branchKey` in scripts/rust-cache-env.ts, which dev:instance slugifies branches with.
pub fn dev_instance_slug(branch: &str) -> Option<String> {
    let mut slug = String::new();
    let mut pending_dash = false;
    for ch in branch.chars() {
        if ch.is_ascii_alphanumeric() {
            if pending_dash && !slug.is_empty() {
                slug.push('-');
            }
            pending_dash = false;
            slug.push(ch.to_ascii_lowercase());
        } else {
            pending_dash = true;
        }
    }
    if slug.is_empty() {
        None
    } else {
        Some(slug)
    }
}

pub fn dev_instance_registry_path() -> Option<PathBuf> {
    os_home_dir().map(|home| home.join(DEV_INSTANCE_REGISTRY_FILENAME))
}

// WHY: env!("CARGO_MANIFEST_DIR") names the checkout that compiled the artifact and Cargo does not
// track it, so an artifact reused from another build cell would read that cell's tree.
pub fn development_checkout_ancestor(holds: impl Fn(&std::path::Path) -> bool) -> Option<PathBuf> {
    let manifest = std::env::var_os("CARGO_MANIFEST_DIR").map(PathBuf::from);
    let executable = std::env::current_exe().ok();
    manifest.into_iter().chain(executable).find_map(|start| {
        start
            .ancestors()
            .find(|directory| holds(directory))
            .map(std::path::Path::to_path_buf)
    })
}

pub fn validate_bundle_file_path(path: &str) -> Result<(), String> {
    let valid = !path.is_empty()
        && path.split('/').all(|segment| {
            !segment.is_empty()
                && segment != "."
                && segment != ".."
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        });
    if valid {
        Ok(())
    } else {
        Err(format!(
            "file path `{path}` is not valid: use segments of letters, digits, '.', '_' and '-' joined by '/', with no '.' or '..' segment"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, OnceLock};

    #[test]
    fn path_within_any_matches_only_listed_subtrees() {
        let temp = tempfile::tempdir().unwrap();
        let secrets = temp.path().join("secrets");
        std::fs::create_dir_all(&secrets).unwrap();
        std::fs::write(secrets.join("creds"), "x").unwrap();
        let public = temp.path().join("public.txt");
        std::fs::write(&public, "y").unwrap();

        let dirs = vec![secrets.clone()];
        assert!(path_within_any(&secrets.join("creds"), &dirs));
        assert!(!path_within_any(&public, &dirs));
        assert!(path_within_any(&secrets.join("new/deep"), &dirs));
        assert!(!path_within_any(&public, &[]));
    }

    #[test]
    fn a_test_finds_its_checkout_from_the_runtime_manifest_dir() {
        let found = development_checkout_ancestor(|directory| {
            directory.join("os/cairn-common/Cargo.toml").is_file()
        })
        .expect("a test runs beneath its workspace");
        assert!(found.join("Cargo.toml").is_file());
        assert_eq!(development_checkout_ancestor(|_| false), None);
    }

    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

    fn clear_env() {
        std::env::remove_var("CAIRN_ENV");
        std::env::remove_var("CAIRN_HOME");
        std::env::remove_var("CAIRN_LOG_DIR");
        std::env::remove_var("CAIRN_CALLBACK_PORT");
        std::env::remove_var("CAIRN_RUNNER_PORT");
    }

    #[test]
    fn is_dev_honors_cairn_env() {
        let _guard = env_lock();
        clear_env();

        std::env::set_var("CAIRN_ENV", "DEV");
        assert!(is_dev());

        std::env::set_var("CAIRN_ENV", "PROD");
        assert!(!is_dev());

        clear_env();
    }

    #[test]
    fn is_dev_falls_back_to_build_profile_when_unset() {
        let _guard = env_lock();
        clear_env();

        assert_eq!(is_dev(), cfg!(debug_assertions));
        std::env::set_var("CAIRN_ENV", "nonsense");
        assert_eq!(is_dev(), cfg!(debug_assertions));

        clear_env();
    }

    #[test]
    fn env_str_matches_mode() {
        let _guard = env_lock();
        clear_env();

        std::env::set_var("CAIRN_ENV", "dev");
        assert_eq!(env_str(), "dev");
        std::env::set_var("CAIRN_ENV", "prod");
        assert_eq!(env_str(), "prod");

        clear_env();
    }

    #[test]
    fn cairn_home_suffix_per_mode() {
        let _guard = env_lock();
        clear_env();

        std::env::set_var("CAIRN_ENV", "dev");
        assert!(
            cairn_home().ends_with(".cairn-dev"),
            "dev home should end with .cairn-dev: {:?}",
            cairn_home()
        );

        std::env::set_var("CAIRN_ENV", "prod");
        assert!(
            cairn_home().ends_with(".cairn"),
            "prod home should end with .cairn: {:?}",
            cairn_home()
        );

        clear_env();
    }

    #[test]
    fn cairn_home_override_wins() {
        let _guard = env_lock();
        clear_env();

        let dir = tempfile::tempdir().unwrap();
        std::env::set_var("CAIRN_HOME", dir.path());
        std::env::set_var("CAIRN_ENV", "dev");
        assert_eq!(cairn_home(), dir.path());

        clear_env();
    }

    #[test]
    fn cairn_log_dir_override_wins() {
        let _guard = env_lock();
        clear_env();

        let home = tempfile::tempdir().unwrap();
        let logs = tempfile::tempdir().unwrap();
        std::env::set_var("CAIRN_HOME", home.path());
        std::env::set_var("CAIRN_LOG_DIR", logs.path());
        assert_eq!(cairn_log_dir(), logs.path());

        clear_env();
    }

    #[test]
    fn runner_port_uses_env_or_default() {
        let _guard = env_lock();
        clear_env();

        assert_eq!(runner_port(), DEFAULT_RUNNER_PORT);
        std::env::set_var("CAIRN_RUNNER_PORT", "3999");
        assert_eq!(runner_port(), 3999);
        std::env::set_var("CAIRN_RUNNER_PORT", "0");
        assert_eq!(runner_port(), DEFAULT_RUNNER_PORT);

        clear_env();
    }

    #[test]
    fn dev_instance_slug_matches_launcher_contract() {
        assert_eq!(
            dev_instance_slug("agent/CAIRN-1928-builder-0").as_deref(),
            Some("agent-cairn-1928-builder-0")
        );
        assert_eq!(
            dev_instance_slug("--weird//name--").as_deref(),
            Some("weird-name")
        );
        assert_eq!(dev_instance_slug("///"), None);
    }
}
