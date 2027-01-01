use std::fs;
#[cfg(not(windows))]
use std::fs::OpenOptions;
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(windows)]
#[path = "private_file_windows.rs"]
mod windows;

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[cfg(any(windows, test))]
fn acl_grants_only_required_principals(
    allowed_aces: &[(Vec<u8>, u32)],
    current_user: &[u8],
    system: &[u8],
) -> bool {
    allowed_aces
        .iter()
        .all(|(sid, mask)| *mask == 0 || sid == current_user || sid == system)
}

#[cfg(windows)]
fn is_unsupported_allow_ace_type(ace_type: u8) -> bool {
    matches!(ace_type, 5 | 9 | 11)
}

pub fn read(path: &Path) -> io::Result<Vec<u8>> {
    #[cfg(windows)]
    let file = windows::open_validated(path)?;
    #[cfg(not(windows))]
    let file = {
        #[cfg(unix)]
        use std::os::unix::fs::OpenOptionsExt;
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        options.custom_flags(libc::O_NOFOLLOW);
        options.open(path)?
    };
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "private file is not a regular file",
        ));
    }
    #[cfg(unix)]
    {
        if metadata.uid() != unsafe { libc::geteuid() } {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "private file is not owned by the effective user",
            ));
        }
        if metadata.mode() & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "private file permissions must be 0600 or stricter",
            ));
        }
    }
    let mut bytes = Vec::new();
    let mut file = file;
    std::io::Read::read_to_end(&mut file, &mut bytes)?;
    Ok(bytes)
}

pub fn is_real_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir())
}

pub fn private_dir_present(path: &Path) -> io::Result<bool> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let refuse = |reason| Err(io::Error::new(io::ErrorKind::PermissionDenied, reason));
    if !metadata.is_dir() {
        return refuse("private directory is a link or not a directory");
    }
    #[cfg(unix)]
    {
        // SAFETY: geteuid() is infallible and has no preconditions.
        if metadata.uid() != unsafe { libc::geteuid() } {
            return refuse("private directory is not owned by the effective user");
        }
        if metadata.mode() & 0o077 != 0 {
            return refuse("private directory permissions must be 0700 or stricter");
        }
    }
    Ok(true)
}

pub fn create_private_dir(path: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path)
}

pub fn write_atomic(path: &Path, contents: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "private file has no parent"))?;
    fs::create_dir_all(parent)?;
    let temporary = temporary_path(path);
    let result = write_inner(&temporary, path, contents, parent);
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn write_inner(
    temporary: &Path,
    destination: &Path,
    contents: &[u8],
    parent: &Path,
) -> io::Result<()> {
    create(temporary, contents)?;
    #[cfg(windows)]
    windows::publish(temporary, destination)?;
    #[cfg(not(windows))]
    fs::rename(temporary, destination)?;
    #[cfg(unix)]
    fs::File::open(parent)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = parent;
    Ok(())
}

fn create(path: &Path, contents: &[u8]) -> io::Result<()> {
    #[cfg(windows)]
    let mut file = windows::create_scoped(path)?;
    #[cfg(not(windows))]
    let mut file = {
        #[cfg(unix)]
        use std::os::unix::fs::OpenOptionsExt;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        options.open(path)?
    };
    file.write_all(contents)?;
    file.sync_all()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecretOrigin {
    Kept,
    Created,
    ReplacedInvalid,
    ReplacedExposed,
}

fn is_exposed(error: &io::Error) -> bool {
    #[cfg(unix)]
    if error.raw_os_error() == Some(libc::ELOOP) {
        return true;
    }
    error.kind() == io::ErrorKind::PermissionDenied
}

// WHY: a value another account could already have read is replaced, not just hidden. It is
// written under its own name rather than renamed into place because the sandbox protects these
// files by name.
pub fn keep_or_replace_secret(
    path: &Path,
    is_valid: impl Fn(&[u8]) -> bool,
    generate: impl FnOnce() -> Vec<u8>,
) -> io::Result<(Vec<u8>, SecretOrigin)> {
    let origin = match read(path) {
        Ok(held) if is_valid(&held) => return Ok((held, SecretOrigin::Kept)),
        Ok(_) => SecretOrigin::ReplacedInvalid,
        Err(error) if error.kind() == io::ErrorKind::NotFound => SecretOrigin::Created,
        Err(error) if is_exposed(&error) => SecretOrigin::ReplacedExposed,
        Err(error) => return Err(error),
    };
    if origin != SecretOrigin::Created {
        fs::remove_file(path)?;
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let secret = generate();
    create(path, &secret)?;
    Ok((secret, origin))
}

// WHY: the sandbox protects a credential file's staged copies by this prefix, so whatever stages one beside itself must name it this way.
pub fn staged_prefix(file_name: &str) -> String {
    format!(".{file_name}.")
}

fn temporary_path(path: &Path) -> PathBuf {
    let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("private");
    path.with_file_name(format!(
        "{}tmp.{}.{sequence}",
        staged_prefix(name),
        std::process::id()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acl_policy_rejects_access_granted_to_unrelated_principals() {
        let user = vec![1, 2, 3];
        let system = vec![4, 5, 6];
        assert!(acl_grants_only_required_principals(
            &[(user.clone(), u32::MAX), (system.clone(), u32::MAX)],
            &user,
            &system,
        ));
        assert!(!acl_grants_only_required_principals(
            &[(vec![9, 9, 9], 1)],
            &user,
            &system,
        ));
        assert!(acl_grants_only_required_principals(
            &[(vec![9, 9, 9], 0)],
            &user,
            &system,
        ));
    }

    fn secret(path: &Path) -> (Vec<u8>, SecretOrigin) {
        keep_or_replace_secret(path, |held| held.len() == 4, || b"new!".to_vec()).unwrap()
    }

    #[test]
    fn a_secret_is_created_then_kept_and_a_corrupt_one_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("home/secret");
        assert_eq!(secret(&path), (b"new!".to_vec(), SecretOrigin::Created));
        assert_eq!(secret(&path), (b"new!".to_vec(), SecretOrigin::Kept));
        write_atomic(&path, b"short of four? no").unwrap();
        assert_eq!(
            secret(&path),
            (b"new!".to_vec(), SecretOrigin::ReplacedInvalid)
        );
        assert_eq!(read(&path).unwrap(), b"new!");
    }

    #[cfg(unix)]
    #[test]
    fn a_secret_other_accounts_could_read_is_replaced() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        for (mode, kept) in [(0o600, true), (0o400, true), (0o640, false), (0o604, false)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("secret");
            fs::write(&path, b"old!").unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            let expected = if kept {
                (b"old!".to_vec(), SecretOrigin::Kept)
            } else {
                (b"new!".to_vec(), SecretOrigin::ReplacedExposed)
            };
            assert_eq!(secret(&path), expected, "{mode:o}");
            read(&path).unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let elsewhere = dir.path().join("elsewhere");
        write_atomic(&elsewhere, b"old!").unwrap();
        let link = dir.path().join("link");
        symlink(&elsewhere, &link).unwrap();
        assert_eq!(secret(&link).1, SecretOrigin::ReplacedExposed);
        assert_eq!(read(&elsewhere).unwrap(), b"old!");
    }

    #[cfg(windows)]
    #[test]
    fn a_home_other_accounts_can_read_exposes_neither_a_new_nor_an_existing_secret() {
        const EVERYONE: &str = "*S-1-1-0";
        let icacls = |path: &Path, args: &[&str]| {
            let output = std::process::Command::new("icacls")
                .arg(path)
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8_lossy(&output.stdout).into_owned()
        };
        let dir = tempfile::tempdir().unwrap();
        icacls(dir.path(), &["/grant", &format!("{EVERYONE}:(OI)(CI)R")]);

        let existing = dir.path().join("existing");
        fs::write(&existing, b"old!").unwrap();
        assert_eq!(
            read(&existing).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            secret(&existing),
            (b"new!".to_vec(), SecretOrigin::ReplacedExposed)
        );

        let created = dir.path().join("created");
        assert_eq!(secret(&created).1, SecretOrigin::Created);
        for path in [&existing, &created] {
            assert_eq!(secret(path), (b"new!".to_vec(), SecretOrigin::Kept));
            let listed = icacls(path, &[]);
            assert!(!listed.contains("(I)"), "inherited access: {listed}");
            assert!(!listed.contains("Everyone"), "{listed}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn atomic_replacement_is_private_and_rejects_symlinks() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("record");
        write_atomic(&path, b"old").unwrap();
        write_atomic(&path, b"new").unwrap();
        assert_eq!(read(&path).unwrap(), b"new");
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);

        let link = dir.path().join("link");
        symlink(&path, &link).unwrap();
        assert!(read(&link).is_err());
    }
}
