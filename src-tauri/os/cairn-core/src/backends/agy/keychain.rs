use std::ffi::{c_void, CString};
use std::fs::{self, DirBuilder, Metadata, OpenOptions, Permissions};
use std::io::{ErrorKind, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::ptr::{null, null_mut, NonNull};
use std::sync::Mutex;

use cairn_common::identity::PrincipalRef;
use cairn_common::paths::{AGY_KEYCHAIN_FILE, AGY_LOGIN_NAMED_KEYCHAIN_FILE};
use cairn_common::security::secret::BrokeredSecret;
use cairn_models::session::agy::launch::resolve_isolated_home;
use cairn_secret_store::{Family, Locator, Provenance, Scope, SlotKind, SlotValue, SlotWrite, Via};
use rand::{rngs::OsRng, RngCore};
use zeroize::Zeroizing;

use super::IsolatedFailure;
use crate::credentials::CredentialAccess;
use crate::security::broker::{store, CredentialSource};

const FIELD: &str = "password";
const PURPOSE: &str = "Antigravity isolated Keychain";
static OPERATIONS: Mutex<()> = Mutex::new(());

// WHY: Darwin 25.4 is macOS 26.4. On 26.6 and 27.2, unlocking a path that contains
// `login.keychain` makes macOS test the password against the user's own login, which fails
// and counts as a wrong login password. The first affected release is unmeasured.
const LAST_LOGIN_NAMED_DARWIN: (u32, u32) = (25, 4);

// WHY: agy uses its HOME's default keychain, and only a file named `login.keychain-db` is the
// default without this entry. The GUID is Apple's file-keychain module (gGuidAppleCSPDL).
const PREFERENCES: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>DLDBSearchList</key><array><dict>
<key>DbName</key><string>~/Library/Keychains/cairn-agy.keychain-db</string>
<key>GUID</key><string>{87191ca3-0fc9-11d4-849a-000502b52122}</string>
<key>SubserviceId</key><integer>0</integer><key>SubserviceType</key><integer>6</integer>
</dict></array>
<key>DefaultKeychain</key><array><dict>
<key>DbName</key><string>~/Library/Keychains/cairn-agy.keychain-db</string>
<key>GUID</key><string>{87191ca3-0fc9-11d4-849a-000502b52122}</string>
<key>SubserviceId</key><integer>0</integer><key>SubserviceType</key><integer>6</integer>
</dict></array>
</dict></plist>
"#;

const AUTH_FAILED: i32 = -25293;
const NO_SUCH_KEYCHAIN: i32 = -25294;
const INVALID_KEYCHAIN: i32 = -25295;

pub(super) fn install(account_id: &str, writer: PrincipalRef) -> Result<(), String> {
    let _guard = OPERATIONS
        .lock()
        .map_err(|_| "Antigravity Keychain operation failed")?;
    let paths = paths(account_id, true)?;
    let password = match stored_password(account_id, CredentialAccess::PromptAllowed)
        .map_err(|error| error.to_string())?
    {
        Some(password) => password,
        None => mint_password(account_id, writer)?,
    };
    install_container(&paths, password.expose()).map_err(|error| error.to_string())
}

pub(super) fn renew(account_id: &str, writer: PrincipalRef, unusable: bool) -> Result<(), String> {
    let login_named = paths(account_id, true)?.login_named;
    if unusable || private_file(&login_named)? {
        install(account_id, writer)?;
    }
    Ok(())
}

pub(super) fn unlock(account_id: &str, access: CredentialAccess) -> Result<(), IsolatedFailure> {
    let _guard = OPERATIONS
        .lock()
        .map_err(|_| "Antigravity Keychain operation failed")?;
    let paths = paths(account_id, false)?;
    let password = stored_password(account_id, access)?.ok_or(IsolatedFailure::KeychainUnusable)?;
    unlock_container(&paths, password.expose(), login_named_opens())
}

pub(super) fn password_unavailable(account_id: &str) -> Option<String> {
    match stored_password(account_id, CredentialAccess::NoPrompt) {
        Err(IsolatedFailure::Unavailable(reason)) => Some(reason),
        _ => None,
    }
}

pub(super) fn adopt_login_named(account_id: &str) -> Result<(), IsolatedFailure> {
    let _guard = OPERATIONS
        .lock()
        .map_err(|_| "Antigravity Keychain operation failed")?;
    let paths = paths(account_id, false)?;
    if login_named_opens() || !private_file(&paths.login_named)? {
        return Ok(());
    }
    move_login_named(&paths)?;
    let password = stored_password(account_id, CredentialAccess::PromptAllowed)?
        .ok_or(IsolatedFailure::KeychainUnusable)?;
    unlock_ordinary(&paths.installed, password.expose())?;
    keep_unlocked(&paths.installed).map_err(IsolatedFailure::from)
}

pub(super) fn forget_password(account_id: &str) -> Result<(), String> {
    let _guard = OPERATIONS
        .lock()
        .map_err(|_| "Antigravity Keychain operation failed")?;
    let (locator, _) = password_slot(account_id)?;
    store::delete(&locator, &[])
        .map(|_| ())
        .map_err(|e| e.to_string())
}

fn stored_password(
    account_id: &str,
    access: CredentialAccess,
) -> Result<Option<BrokeredSecret>, IsolatedFailure> {
    let (locator, source) = password_slot(account_id)?;
    store::read_named_with_access(&locator, &[FIELD], &|_| source.clone(), PURPOSE, access)
        .map(|values| values.and_then(|mut values| values.remove(FIELD)))
        .map_err(|error| IsolatedFailure::Unavailable(error.to_string()))
}

fn mint_password(account_id: &str, writer: PrincipalRef) -> Result<BrokeredSecret, String> {
    let (locator, source) = password_slot(account_id)?;
    let mut bytes = Zeroizing::new([0u8; 32]);
    OsRng
        .try_fill_bytes(&mut bytes[..])
        .map_err(|_| "Could not generate an Antigravity Keychain password")?;
    store::put(
        &source,
        SlotWrite {
            locator,
            kind: SlotKind::Secret,
            label: PURPOSE.into(),
            provenance: Provenance {
                requester: None,
                supplier: None,
                supplier_appearance: None,
                writer,
                supplied_at: (cairn_common::deliberate_exits::unix_time_ms() / 1000) as i64,
                via: Via::Minted,
            },
            audience: None,
            value: SlotValue::single(FIELD, Zeroizing::new(hex::encode(&bytes[..]))),
        },
        &[],
    )
    .map_err(|e| e.to_string())?;
    stored_password(account_id, CredentialAccess::PromptAllowed)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "Antigravity Keychain password is unavailable".to_string())
}

fn password_slot(account_id: &str) -> Result<(Locator, CredentialSource), String> {
    cairn_common::paths::parse_agy_account_id(account_id)
        .ok_or("Invalid Antigravity profile ID")?;
    let name = format!("agy-keychain/{account_id}");
    let locator =
        Locator::new(Family::Account, Scope::Workspace, &name, FIELD).map_err(|e| e.to_string())?;
    Ok((
        locator,
        CredentialSource::SecretSlot {
            scope: "ws".into(),
            name,
            field: FIELD.into(),
        },
    ))
}

struct KeychainPaths {
    installed: PathBuf,
    login_named: PathBuf,
    staging: PathBuf,
    preferences: PathBuf,
}

fn paths(account_id: &str, create: bool) -> Result<KeychainPaths, String> {
    let home = resolve_isolated_home(account_id)?;
    if home.canonicalize().map_err(|e| e.to_string())? != home {
        return Err("Antigravity profile home must be an absolute path without symlinks".into());
    }
    private_directory(&home, false)?;
    container_paths(&home, create)
}

fn container_paths(home: &Path, create: bool) -> Result<KeychainPaths, String> {
    let library = home.join("Library");
    private_directory(&library, create)?;
    let dir = library.join("Keychains");
    private_directory(&dir, create)?;
    let preferences = library.join("Preferences");
    if create {
        private_directory(&preferences, true)?;
    }
    if metadata(&dir.join("login.keychain"))?.is_some() {
        return Err("Unexpected legacy login.keychain in the isolated Antigravity profile".into());
    }
    Ok(KeychainPaths {
        installed: dir.join(AGY_KEYCHAIN_FILE),
        login_named: dir.join(AGY_LOGIN_NAMED_KEYCHAIN_FILE),
        staging: dir.join("cairn-staging.keychain-db"),
        preferences: preferences.join("com.apple.security.plist"),
    })
}

fn metadata(path: &Path) -> Result<Option<Metadata>, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

fn private_directory(path: &Path, create: bool) -> Result<(), String> {
    if create {
        match DirBuilder::new().mode(0o700).create(path) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    let meta = metadata(path)?.ok_or("Antigravity Keychain directory is missing")?;
    if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o077 != 0 {
        return Err("Antigravity Keychain directory must be privately owned and not a link".into());
    }
    Ok(())
}

fn private_file(path: &Path) -> Result<bool, String> {
    let Some(meta) = metadata(path)? else {
        return Ok(false);
    };
    if !meta.is_file()
        || meta.uid() != unsafe { libc::geteuid() }
        || meta.nlink() != 1
        || meta.mode() & 0o077 != 0
    {
        return Err("Antigravity Keychain must be a private regular file without links".into());
    }
    Ok(true)
}

fn c_path(path: &Path) -> Result<CString, String> {
    CString::new(path.as_os_str().as_bytes())
        .map_err(|_| "Invalid Antigravity Keychain path".into())
}

fn names_login_keychain(path: &Path) -> bool {
    path.to_string_lossy()
        .to_ascii_lowercase()
        .contains("login.keychain")
}

fn login_named_opens() -> bool {
    let mut names: libc::utsname = unsafe { std::mem::zeroed() };
    if unsafe { libc::uname(&mut names) } != 0 {
        return false;
    }
    let release = unsafe { std::ffi::CStr::from_ptr(names.release.as_ptr()) };
    login_named_opens_on(&release.to_string_lossy())
}

fn login_named_opens_on(darwin: &str) -> bool {
    let mut parts = darwin.split('.').map(|part| part.parse::<u32>().ok());
    match (parts.next().flatten(), parts.next().flatten()) {
        (Some(major), Some(minor)) => (major, minor) <= LAST_LOGIN_NAMED_DARWIN,
        _ => false,
    }
}

fn install_container(paths: &KeychainPaths, password: &str) -> Result<(), IsolatedFailure> {
    if private_file(&paths.staging)? {
        fs::remove_file(&paths.staging).map_err(|e| e.to_string())?;
    }
    create_staging(&paths.staging, password)?;
    unlock_ordinary(&paths.staging, password)?;
    keep_unlocked(&paths.staging)?;
    // WHY: preferences naming an absent keychain would send agy past a login-named one that
    // still works. Stopping after this rename is safe: the next unlock writes them.
    fs::rename(&paths.staging, &paths.installed)
        .map_err(|error| format!("Could not publish the Antigravity Keychain: {error}"))?;
    write_preferences(paths)?;
    if metadata(&paths.login_named)?.is_some() {
        fs::remove_file(&paths.login_named).map_err(|e| e.to_string())?;
    }
    unlock_ordinary(&paths.installed, password)
}

fn move_login_named(paths: &KeychainPaths) -> Result<(), String> {
    if private_file(&paths.installed)? {
        fs::remove_file(&paths.login_named).map_err(|e| e.to_string())?;
    } else {
        fs::rename(&paths.login_named, &paths.installed)
            .map_err(|error| format!("Could not rename the Antigravity Keychain: {error}"))?;
    }
    write_preferences(paths)
}

fn unlock_container(
    paths: &KeychainPaths,
    password: &str,
    login_named_opens: bool,
) -> Result<(), IsolatedFailure> {
    if private_file(&paths.installed)? {
        write_preferences(paths)?;
        return unlock_ordinary(&paths.installed, password);
    }
    if login_named_opens && private_file(&paths.login_named)? {
        return match unlock_status(&paths.login_named, password)? {
            0 => Ok(()),
            _ => Err(IsolatedFailure::KeychainUnusable),
        };
    }
    Err(IsolatedFailure::KeychainUnusable)
}

fn write_preferences(paths: &KeychainPaths) -> Result<(), String> {
    if private_file(&paths.preferences).unwrap_or(false)
        && fs::read_to_string(&paths.preferences).is_ok_and(|held| held == PREFERENCES)
    {
        return Ok(());
    }
    let dir = paths
        .preferences
        .parent()
        .ok_or("Antigravity preferences directory is missing")?;
    private_directory(dir, true)?;
    let mut staged = tempfile::NamedTempFile::new_in(dir).map_err(|e| e.to_string())?;
    staged
        .write_all(PREFERENCES.as_bytes())
        .map_err(|e| e.to_string())?;
    staged
        .persist(&paths.preferences)
        .map(|_| ())
        .map_err(|error| format!("Could not write Antigravity Keychain preferences: {error}"))
}

fn create_staging(path: &Path, password: &str) -> Result<(), String> {
    if names_login_keychain(path) {
        return Err("Antigravity staging path would register a login Keychain".into());
    }
    let c_path = c_path(path)?;
    let mut result = null_mut();
    let status = unsafe {
        SecKeychainCreate(
            c_path.as_ptr(),
            password.len() as u32,
            password.as_ptr().cast(),
            0,
            null(),
            &mut result,
        )
    };
    drop(keychain_result("create", status, result)?);
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| e.to_string())?;
    let meta = file.metadata().map_err(|e| e.to_string())?;
    if !meta.is_file() || meta.uid() != unsafe { libc::geteuid() } || meta.nlink() != 1 {
        return Err("Antigravity staging Keychain is not a privately owned regular file".into());
    }
    file.set_permissions(Permissions::from_mode(0o600))
        .map_err(|e| e.to_string())
}

// WHY: a new keychain locks when the Mac sleeps, and agy's next token refresh would then open
// a system password dialog in the middle of a session.
fn keep_unlocked(path: &Path) -> Result<(), String> {
    let keychain = open(path)?
        .map_err(|status| format!("Could not open the Antigravity Keychain (OSStatus {status})"))?;
    let settings = KeychainSettings {
        version: 1,
        lock_on_sleep: 0,
        use_lock_interval: 0,
        lock_interval: i32::MAX as u32,
    };
    match unsafe { SecKeychainSetSettings(keychain.0.as_ptr(), &settings) } {
        0 => Ok(()),
        status => Err(format!(
            "Could not configure the Antigravity Keychain (OSStatus {status})"
        )),
    }
}

fn unlock_ordinary(path: &Path, password: &str) -> Result<(), IsolatedFailure> {
    if names_login_keychain(path) {
        return Err("Refusing to open an Antigravity Keychain named as a login Keychain".into());
    }
    unlock_outcome(unlock_status(path, password)?)
}

fn unlock_outcome(status: i32) -> Result<(), IsolatedFailure> {
    match status {
        0 => Ok(()),
        AUTH_FAILED | NO_SUCH_KEYCHAIN | INVALID_KEYCHAIN => Err(IsolatedFailure::KeychainUnusable),
        status => {
            Err(format!("Could not unlock the Antigravity Keychain (OSStatus {status})").into())
        }
    }
}

fn unlock_status(path: &Path, password: &str) -> Result<i32, String> {
    if !private_file(path)? {
        return Err("Antigravity Keychain file is missing".into());
    }
    Ok(unlock_opened(open(path)?, password))
}

fn unlock_opened(opened: Result<Keychain, i32>, password: &str) -> i32 {
    match opened {
        Ok(keychain) => unsafe {
            SecKeychainUnlock(
                keychain.0.as_ptr(),
                password.len() as u32,
                password.as_ptr().cast(),
                1,
            )
        },
        Err(status) => status,
    }
}

fn open(path: &Path) -> Result<Result<Keychain, i32>, String> {
    let path = c_path(path)?;
    let mut result = null_mut();
    let status = unsafe { SecKeychainOpen(path.as_ptr(), &mut result) };
    let keychain = NonNull::new(result).map(Keychain);
    if status != 0 {
        return Ok(Err(status));
    }
    keychain
        .map(Ok)
        .ok_or_else(|| "Antigravity Keychain open returned no container".to_string())
}

struct Keychain(NonNull<c_void>);

impl Drop for Keychain {
    fn drop(&mut self) {
        unsafe { CFRelease(self.0.as_ptr()) };
    }
}

fn keychain_result(action: &str, status: i32, result: *mut c_void) -> Result<Keychain, String> {
    let keychain = NonNull::new(result).map(Keychain);
    if status == 0 {
        keychain.ok_or_else(|| format!("Antigravity Keychain {action} returned no container"))
    } else {
        Err(format!(
            "Could not {action} the Antigravity Keychain (OSStatus {status})"
        ))
    }
}

#[repr(C)]
struct KeychainSettings {
    version: u32,
    lock_on_sleep: u8,
    use_lock_interval: u8,
    lock_interval: u32,
}

#[link(name = "Security", kind = "framework")]
unsafe extern "C" {
    fn SecKeychainCreate(
        path: *const libc::c_char,
        len: u32,
        password: *const c_void,
        prompt: u8,
        access: *const c_void,
        result: *mut *mut c_void,
    ) -> i32;
    fn SecKeychainOpen(path: *const libc::c_char, result: *mut *mut c_void) -> i32;
    fn SecKeychainUnlock(
        keychain: *mut c_void,
        len: u32,
        password: *const c_void,
        use_password: u8,
    ) -> i32;
    fn SecKeychainSetSettings(keychain: *mut c_void, settings: *const KeychainSettings) -> i32;
}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    fn CFRelease(value: *const c_void);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;
    use std::os::unix::fs::symlink;
    use std::process::{Command, Output};

    const PASSWORD: &str = "fixture container password";
    const ITEM: [&str; 4] = ["-s", "cairn-agy-fixture", "-a", "fixture"];

    fn security(home: Option<&Path>, args: &[&OsStr]) -> Output {
        let mut command = Command::new("/usr/bin/security");
        if let Some(home) = home {
            command.env("HOME", home);
        }
        command.args(args).output().unwrap()
    }

    fn text(output: &Output) -> String {
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout.clone()).unwrap()
    }

    fn user_keychains() -> [Output; 2] {
        ["list-keychains", "default-keychain"].map(|query| security(None, &[query.as_ref()]))
    }

    fn lock(paths: &KeychainPaths) {
        assert!(!names_login_keychain(&paths.installed));
        text(&security(
            None,
            &["lock-keychain".as_ref(), paths.installed.as_os_str()],
        ));
    }

    // WHY: writing an item while no default keychain resolves opens a system dialog, and a
    // wrong default could be the user's own keychain.
    fn item(home: &Path, paths: &KeychainPaths, action: &str, extra: &[&str]) -> Output {
        let default = text(&security(Some(home), &["default-keychain".as_ref()]));
        assert_eq!(
            default.trim().trim_matches('"'),
            paths.installed.canonicalize().unwrap().to_str().unwrap()
        );
        let args: Vec<&OsStr> = std::iter::once(action)
            .chain(ITEM)
            .chain(extra.iter().copied())
            .map(OsStr::new)
            .collect();
        security(Some(home), &args)
    }

    fn home() -> (tempfile::TempDir, PathBuf, KeychainPaths) {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap();
        let paths = container_paths(&home, true).unwrap();
        (dir, home, paths)
    }

    #[test]
    fn separate_homes_keep_their_items_across_a_lock_and_leave_the_users_keychains_alone() {
        let before = user_keychains();
        let homes = [home(), home()];
        for (number, (_, home, paths)) in homes.iter().enumerate() {
            install_container(paths, PASSWORD).unwrap();
            let secret = format!("fixture-{number}");
            text(&item(home, paths, "add-generic-password", &["-w", &secret]));
        }
        for (number, (_, home, paths)) in homes.iter().enumerate() {
            lock(paths);
            unlock_container(paths, PASSWORD, false).unwrap();
            let found = text(&item(home, paths, "find-generic-password", &["-w"]));
            assert_eq!(found.trim(), format!("fixture-{number}"));
            assert!(private_file(&paths.installed).unwrap());
        }
        let args: Vec<&OsStr> = std::iter::once("find-generic-password")
            .chain(ITEM)
            .map(OsStr::new)
            .collect();
        assert!(!security(None, &args).status.success());
        assert_eq!(user_keychains(), before);
    }

    #[test]
    fn a_login_named_container_is_moved_and_never_opened_under_its_old_name() {
        let (_dir, home, paths) = home();
        install_container(&paths, PASSWORD).unwrap();
        text(&item(
            &home,
            &paths,
            "add-generic-password",
            &["-w", "kept"],
        ));
        lock(&paths);
        fs::remove_file(&paths.preferences).unwrap();
        fs::rename(&paths.installed, &paths.login_named).unwrap();

        assert_eq!(
            unlock_container(&paths, PASSWORD, false),
            Err(IsolatedFailure::KeychainUnusable)
        );
        assert!(paths.login_named.exists());
        assert!(unlock_ordinary(&paths.login_named, PASSWORD).is_err());

        move_login_named(&paths).unwrap();
        unlock_container(&paths, PASSWORD, false).unwrap();
        assert!(!paths.login_named.exists());
        let found = text(&item(&home, &paths, "find-generic-password", &["-w"]));
        assert_eq!(found.trim(), "kept");
    }

    #[test]
    fn an_interrupted_replacement_never_points_the_cli_at_an_absent_container() {
        let (_dir, home, paths) = home();
        fs::write(&paths.login_named, "still in use on macOS 26.4").unwrap();
        fs::set_permissions(&paths.login_named, Permissions::from_mode(0o600)).unwrap();
        fs::create_dir(&paths.installed).unwrap();
        assert!(install_container(&paths, PASSWORD).is_err());
        assert!(paths.login_named.exists() && !paths.preferences.exists());
        fs::remove_dir(&paths.installed).unwrap();

        install_container(&paths, PASSWORD).unwrap();
        fs::remove_file(&paths.preferences).unwrap();
        unlock_container(&paths, PASSWORD, false).unwrap();
        text(&item(&home, &paths, "add-generic-password", &["-w", "new"]));
    }

    #[test]
    fn an_unusable_container_is_refused_and_replaced_by_one_that_opens() {
        let (_dir, home, paths) = home();
        install_container(&paths, "a password Cairn does not hold").unwrap();
        text(&item(&home, &paths, "add-generic-password", &["-w", "old"]));
        lock(&paths);
        assert_eq!(
            unlock_container(&paths, PASSWORD, false),
            Err(IsolatedFailure::KeychainUnusable)
        );
        fs::write(&paths.login_named, "left by an interrupted replacement").unwrap();
        fs::write(&paths.staging, "left by an interrupted replacement").unwrap();
        for left in [&paths.login_named, &paths.staging] {
            fs::set_permissions(left, Permissions::from_mode(0o600)).unwrap();
        }

        install_container(&paths, PASSWORD).unwrap();
        assert!(!paths.login_named.exists() && !paths.staging.exists());
        assert!(!item(&home, &paths, "find-generic-password", &[])
            .status
            .success());
        text(&item(&home, &paths, "add-generic-password", &["-w", "new"]));
        lock(&paths);
        unlock_container(&paths, PASSWORD, false).unwrap();
        let found = text(&item(&home, &paths, "find-generic-password", &["-w"]));
        assert_eq!(found.trim(), "new");
    }

    #[test]
    fn a_container_refused_at_open_or_damaged_is_unusable_rather_than_retried() {
        for status in [AUTH_FAILED, NO_SUCH_KEYCHAIN, INVALID_KEYCHAIN] {
            assert_eq!(
                unlock_outcome(unlock_opened(Err(status), PASSWORD)),
                Err(IsolatedFailure::KeychainUnusable)
            );
        }
        for contents in ["", "not a keychain"] {
            let (_dir, _home, paths) = home();
            fs::write(&paths.installed, contents).unwrap();
            fs::set_permissions(&paths.installed, Permissions::from_mode(0o600)).unwrap();
            assert_eq!(
                unlock_container(&paths, PASSWORD, false),
                Err(IsolatedFailure::KeychainUnusable),
                "{contents:?}"
            );
            install_container(&paths, PASSWORD).unwrap();
        }
    }

    #[test]
    fn login_named_containers_open_only_through_macos_26_4() {
        for darwin in ["24.6.0", "25.0.0", "25.4.0"] {
            assert!(login_named_opens_on(darwin), "{darwin}");
        }
        for darwin in ["25.5.0", "25.6.0", "27.2.0", "", "25", "unknown"] {
            assert!(!login_named_opens_on(darwin), "{darwin}");
        }
    }

    #[test]
    fn preferences_name_the_installed_container() {
        assert_eq!(
            PREFERENCES
                .matches(&format!("~/Library/Keychains/{AGY_KEYCHAIN_FILE}<"))
                .count(),
            2
        );
    }

    #[tokio::test]
    #[ignore = "requires an operator-authorized macOS desktop and pinned Antigravity CLI"]
    async fn qualifies_isolated_keychain_on_macos() {
        use cairn_models::session::agy::launch::LOGIN_STATUS_ARGS;
        use std::time::Duration;

        let root = cairn_common::paths::cairn_home();
        let seal = std::path::PathBuf::from(
            std::env::var_os(cairn_common::test_seal::SEALED_ENV).unwrap(),
        );
        assert_eq!(root, seal.join("home"));
        assert_eq!(std::env::temp_dir(), seal.join("tmp"));
        assert!(fs::read_dir(&root).unwrap().next().is_none());
        let program = std::env::var("CAIRN_AGY_QUALIFICATION_BINARY").unwrap();
        assert!(Path::new(&program).is_absolute());
        let legacy = std::path::PathBuf::from(
            std::env::var_os("CAIRN_AGY_QUALIFICATION_LEGACY_HOME").unwrap(),
        );
        assert!(legacy.is_absolute() && !legacy.starts_with(&seal));
        let legacy_before = fs::symlink_metadata(&legacy)
            .ok()
            .and_then(|meta| meta.modified().ok());

        let keychains_before = user_keychains();
        crate::security::secret_store::open_for_test();
        let id = format!("acc_{}", uuid::Uuid::new_v4());
        let writer = PrincipalRef::Machine {
            device_id: "agy-local-qualification".into(),
        };
        super::super::initialize_isolated_home(&id, writer.clone()).unwrap();
        let home = resolve_isolated_home(&id).unwrap();
        let paths = container_paths(&home, false).unwrap();
        assert!(private_file(&paths.installed).unwrap());
        assert!(!paths.staging.exists());
        lock(&paths);
        unlock(&id, CredentialAccess::PromptAllowed).unwrap();

        let status = super::super::run_agy_command(
            &program,
            &home,
            LOGIN_STATUS_ARGS,
            Duration::from_secs(30),
            true,
        )
        .await
        .unwrap();
        let output = format!(
            "{}\n{}",
            String::from_utf8_lossy(&status.stdout),
            String::from_utf8_lossy(&status.stderr)
        )
        .to_ascii_lowercase();
        assert!(
            !output.contains("signed in as "),
            "empty profile used an identity"
        );
        assert!(
            ["not signed in", "not logged in", "signed out"]
                .iter()
                .any(|line| output.contains(*line)),
            "CLI did not explicitly report a signed-out state"
        );

        fs::rename(&paths.installed, &paths.login_named).unwrap();
        renew(&id, writer, false).unwrap();
        assert!(private_file(&paths.installed).unwrap() && !paths.login_named.exists());
        lock(&paths);
        unlock(&id, CredentialAccess::PromptAllowed).unwrap();

        super::super::finish_isolated_cleanup(&id).unwrap();
        assert!(!home.exists());
        assert!(store::lookup(&password_slot(&id).unwrap().0)
            .unwrap()
            .is_none());
        assert_eq!(
            fs::symlink_metadata(&legacy)
                .ok()
                .and_then(|meta| meta.modified().ok()),
            legacy_before
        );
        assert_eq!(user_keychains(), keychains_before);
    }

    #[test]
    fn refuses_legacy_keychain_aliases_and_linked_containers() {
        let home = tempfile::tempdir().unwrap();
        let paths = container_paths(home.path(), true).unwrap();
        let dir = paths.installed.parent().unwrap();
        let alias = dir.join("login.keychain");
        symlink("missing", &alias).unwrap();
        assert!(container_paths(home.path(), false).is_err());
        fs::remove_file(alias).unwrap();

        symlink("missing", &paths.installed).unwrap();
        assert!(private_file(&paths.installed).is_err());
        fs::remove_file(&paths.installed).unwrap();
        fs::remove_dir(dir).unwrap();
        symlink(home.path(), dir).unwrap();
        assert!(container_paths(home.path(), true).is_err());
    }
}
