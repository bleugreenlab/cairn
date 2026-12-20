use std::ffi::{c_void, CString};
use std::fs::{self, DirBuilder, Metadata, OpenOptions, Permissions};
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::ptr::{null, null_mut, NonNull};
use std::sync::Mutex;

use cairn_common::identity::PrincipalRef;
use cairn_models::session::agy::launch::resolve_isolated_home;
use cairn_secret_store::{Family, Locator, Provenance, Scope, SlotKind, SlotValue, SlotWrite, Via};
use rand::{rngs::OsRng, RngCore};
use zeroize::Zeroizing;

use crate::security::broker::{store, CredentialSource};

const FIELD: &str = "password";
const PURPOSE: &str = "Antigravity isolated Keychain";
static OPERATIONS: Mutex<()> = Mutex::new(());

pub(super) fn initialize(account_id: &str, writer: PrincipalRef) -> Result<(), String> {
    let _guard = OPERATIONS
        .lock()
        .map_err(|_| "Antigravity Keychain operation failed")?;
    let paths = paths(account_id, true)?;
    let (locator, source) = password_slot(account_id)?;
    let meta = store::lookup(&locator).map_err(|e| e.to_string())?;
    let installed = private_file(&paths.installed)?;
    if meta.is_none() && (installed || private_file(&paths.staging)?) {
        return Err("Antigravity Keychain exists without its sealed password".into());
    }
    let meta = match meta {
        Some(meta) => meta,
        None => {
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
            .map_err(|e| e.to_string())?
        }
    };
    let password = store::resolve(&source, &meta.slot_ref, FIELD, PURPOSE)
        .map_err(|e| e.to_string())?
        .ok_or("Antigravity Keychain password is unavailable")?;
    if installed {
        return unlock_file(&paths.installed, password.expose());
    }
    if !private_file(&paths.staging)? {
        create_staging(&paths.staging, password.expose())?;
    }
    unlock_file(&paths.staging, password.expose())?;
    let from = c_path(&paths.staging)?;
    let to = c_path(&paths.installed)?;
    if unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) } != 0 {
        return Err(format!(
            "Could not publish the Antigravity Keychain: {}",
            std::io::Error::last_os_error()
        ));
    }
    unlock_file(&paths.installed, password.expose())
}

pub(super) fn unlock(account_id: &str) -> Result<(), String> {
    let _guard = OPERATIONS
        .lock()
        .map_err(|_| "Antigravity Keychain operation failed")?;
    let paths = paths(account_id, false)?;
    let (locator, source) = password_slot(account_id)?;
    let meta = store::lookup(&locator)
        .map_err(|e| e.to_string())?
        .ok_or("Antigravity Keychain password is unavailable")?;
    let password = store::resolve(&source, &meta.slot_ref, FIELD, PURPOSE)
        .map_err(|e| e.to_string())?
        .ok_or("Antigravity Keychain password is unavailable")?;
    unlock_file(&paths.installed, password.expose())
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
    staging: PathBuf,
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
    if metadata(&dir.join("login.keychain"))?.is_some() {
        return Err("Unexpected legacy login.keychain in the isolated Antigravity profile".into());
    }
    Ok(KeychainPaths {
        installed: dir.join("login.keychain-db"),
        staging: dir.join("cairn-staging.keychain-db"),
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

fn create_staging(path: &Path, password: &str) -> Result<(), String> {
    // WHY: Security.framework automatically registers paths containing /login.keychain.
    // Create at a non-login path and publish the file without asking it to register anything.
    if path
        .as_os_str()
        .as_bytes()
        .windows(b"/login.keychain".len())
        .any(|s| s == b"/login.keychain")
    {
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

fn unlock_file(path: &Path, password: &str) -> Result<(), String> {
    if !private_file(path)? {
        return Err("Antigravity Keychain file is missing".into());
    }
    let path = c_path(path)?;
    let mut result = null_mut();
    let status = unsafe { SecKeychainOpen(path.as_ptr(), &mut result) };
    let keychain = keychain_result("open", status, result)?;
    let status = unsafe {
        SecKeychainUnlock(
            keychain.0.as_ptr(),
            password.len() as u32,
            password.as_ptr().cast(),
            1,
        )
    };
    if status != 0 {
        return Err(format!(
            "Could not unlock the Antigravity Keychain (OSStatus {status})"
        ));
    }
    Ok(())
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
}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    fn CFRelease(value: *const c_void);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[tokio::test]
    #[ignore = "requires an operator-authorized macOS desktop and pinned Antigravity CLI"]
    async fn qualifies_isolated_keychain_on_macos() {
        use cairn_models::session::agy::launch::LOGIN_STATUS_ARGS;
        use std::process::Command;
        use std::time::Duration;

        fn security(args: &[&std::ffi::OsStr]) {
            let result = Command::new("/usr/bin/security")
                .args(args)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "security {:?} failed ({}): {}",
                args[0],
                result.status,
                String::from_utf8_lossy(&result.stderr)
            );
        }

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

        crate::security::secret_store::open_for_test();
        let id = format!("acc_{}", uuid::Uuid::new_v4());
        let writer = PrincipalRef::Machine {
            device_id: "agy-local-qualification".into(),
        };
        super::super::initialize_isolated_home(&id, writer).unwrap();
        let home = resolve_isolated_home(&id).unwrap();
        let paths = container_paths(&home, false).unwrap();
        assert!(private_file(&paths.installed).unwrap());
        assert!(!paths.staging.exists());
        security(&["lock-keychain".as_ref(), paths.installed.as_os_str()]);
        unlock(&id).unwrap();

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
