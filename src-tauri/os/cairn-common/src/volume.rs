//! How much room the volume holding a path has: the one probe every Cairn
//! process that reclaims disk reads its pressure from.

use std::io;
use std::path::Path;

/// Cap the configured free-space watermark on small volumes.
pub fn floor_bytes(total: u64, watermark: u64) -> u64 {
    watermark.min(total / 10)
}

/// Extra free space required above the floor before readmitting work.
pub fn recovery_margin_bytes(total: u64) -> u64 {
    (1024 * 1024 * 1024).min(total / 100)
}

/// A volume's size and the bytes an unprivileged writer may still use on it,
/// with its inode table where the filesystem has one.
///
/// A filesystem can refuse every create while bytes remain: a tmpfs or ext4
/// sized with a fixed inode table runs out of inodes under many small files.
/// The inode pair is `None` where the filesystem keeps no fixed table (btrfs,
/// ZFS, many network filesystems report zero), which means the volume is not
/// inode-limited, not that it has none left; and on platforms with no such
/// reading at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VolumeSpace {
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub total_inodes: Option<u64>,
    pub free_inodes: Option<u64>,
}

/// The capacity of the volume `path` lives on, read through its nearest
/// existing ancestor so a directory that has not been created yet still
/// answers for the volume it will be on.
///
/// Blocking: a `statvfs` on a disk that has stopped completing I/O does not
/// return, so call it off an async runtime's workers.
pub fn space(path: &Path) -> io::Result<VolumeSpace> {
    let existing = path
        .ancestors()
        .find(|candidate| candidate.exists())
        .unwrap_or(path);
    platform_space(existing)
}

#[cfg(any(all(unix, not(target_os = "macos")), all(target_os = "macos", test)))]
fn statvfs_value<T: Into<u64>>(value: T) -> u64 {
    value.into()
}

/// The inode pair a 64-bit `statfs` reading stands for. APFS keeps no inode
/// table: XNU synthesizes its counts from free bytes, so they are no limit.
#[cfg(any(target_os = "macos", test))]
fn statfs_inodes(kind: &str, files: u64, free: u64) -> (Option<u64>, Option<u64>) {
    if files == 0 || kind == "apfs" {
        (None, None)
    } else {
        (Some(files), Some(free.min(files)))
    }
}

#[cfg(target_os = "macos")]
fn macos_statfs(path: &Path) -> io::Result<libc::statfs> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let value = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "storage path contains NUL"))?;
    let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
    if unsafe { libc::statfs(value.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { stats.assume_init() })
}

#[cfg(target_os = "macos")]
fn macos_fstypename(stats: &libc::statfs) -> String {
    let name = unsafe { std::ffi::CStr::from_ptr(stats.f_fstypename.as_ptr()) };
    name.to_string_lossy().trim().to_owned()
}

/// macOS reads `statfs`, not `statvfs`: Darwin's `statvfs` narrows its block
/// and inode counts to 32 bits, and APFS's synthesized inode count wraps there
/// to near zero once every 400 GiB or so of free space.
#[cfg(target_os = "macos")]
fn platform_space(path: &Path) -> io::Result<VolumeSpace> {
    let stats = macos_statfs(path)?;
    let block = u64::from(stats.f_bsize);
    let (total_inodes, free_inodes) =
        statfs_inodes(&macos_fstypename(&stats), stats.f_files, stats.f_ffree);
    Ok(VolumeSpace {
        total_bytes: stats.f_blocks.saturating_mul(block),
        free_bytes: stats.f_bavail.saturating_mul(block),
        total_inodes,
        free_inodes,
    })
}

#[cfg(all(unix, not(target_os = "macos")))]
fn platform_space(path: &Path) -> io::Result<VolumeSpace> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let value = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "storage path contains NUL"))?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    if unsafe { libc::statvfs(value.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let stats = unsafe { stats.assume_init() };
    let block = statvfs_value(stats.f_frsize);
    let total_inodes = statvfs_value(stats.f_files);
    let (total_inodes, free_inodes) = if total_inodes == 0 {
        (None, None)
    } else {
        (
            Some(total_inodes),
            Some(statvfs_value(stats.f_favail).min(total_inodes)),
        )
    };
    Ok(VolumeSpace {
        total_bytes: statvfs_value(stats.f_blocks).saturating_mul(block),
        free_bytes: statvfs_value(stats.f_bavail).saturating_mul(block),
        total_inodes,
        free_inodes,
    })
}

#[cfg(windows)]
fn platform_space(path: &Path) -> io::Result<VolumeSpace> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let wide = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect::<Vec<_>>();
    let mut caller_available = 0_u64;
    let mut total = 0_u64;
    if unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut caller_available,
            &mut total,
            std::ptr::null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(VolumeSpace {
        total_bytes: total,
        free_bytes: caller_available,
        total_inodes: None,
        free_inodes: None,
    })
}

#[cfg(not(any(unix, windows)))]
fn platform_space(_path: &Path) -> io::Result<VolumeSpace> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "volume capacity unavailable",
    ))
}

/// The kind of filesystem `path` lives on (`tmpfs`, `ext4`, `apfs`, ...), for
/// naming a volume to a reader. `None` where the platform does not say or the
/// kind is not one this table knows. Never used to decide anything.
///
/// Blocking, like [`space`].
pub fn filesystem_kind(path: &Path) -> Option<String> {
    let existing = path
        .ancestors()
        .find(|candidate| candidate.exists())
        .unwrap_or(path);
    platform_filesystem_kind(existing)
}

#[cfg(target_os = "linux")]
fn platform_filesystem_kind(path: &Path) -> Option<String> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let value = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
    if unsafe { libc::statfs(value.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return None;
    }
    let stats = unsafe { stats.assume_init() };
    // `f_type`'s width and signedness vary by target; every magic is 32 bits.
    #[allow(clippy::unnecessary_cast)]
    let magic = (stats.f_type as u64) & 0xffff_ffff;
    let kind = match magic {
        0x0102_1994 => "tmpfs",
        0xef53 => "ext4",
        0x5846_5342 => "xfs",
        0x9123_683e => "btrfs",
        0x794c_7630 => "overlay",
        0x2fc1_2fc1 => "zfs",
        0xf2f5_2010 => "f2fs",
        0x6969 => "nfs",
        _ => return None,
    };
    Some(kind.to_owned())
}

#[cfg(target_os = "macos")]
fn platform_filesystem_kind(path: &Path) -> Option<String> {
    let name = macos_fstypename(&macos_statfs(path).ok()?);
    (!name.is_empty()).then_some(name)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn platform_filesystem_kind(_path: &Path) -> Option<String> {
    None
}

/// Canonical nearest existing ancestor. Blocking, like [space].
pub fn existing_root(path: &Path) -> io::Result<std::path::PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()?.join(path)
    };
    for candidate in absolute.ancestors() {
        match std::fs::canonicalize(candidate) {
            Ok(root) => return Ok(root),
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "no existing volume ancestor",
    ))
}

/// Filesystem identity, not allocation-pool identity. APFS volumes sharing a
/// container remain separate, conservative observations. Blocking.
pub fn identity(path: &Path) -> io::Result<String> {
    platform_identity(&existing_root(path)?)
}
#[cfg(unix)]
fn platform_identity(path: &Path) -> io::Result<String> {
    use std::os::unix::fs::MetadataExt;
    Ok(format!("dev:{}", std::fs::metadata(path)?.dev()))
}
#[cfg(windows)]
fn platform_identity(path: &Path) -> io::Result<String> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        GetVolumeNameForVolumeMountPointW, GetVolumePathNameW,
    };
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut mount = vec![0u16; 32768];
    let mut name = vec![0u16; 32768];
    if unsafe { GetVolumePathNameW(wide.as_ptr(), mount.as_mut_ptr(), mount.len() as u32) } == 0
        || unsafe {
            GetVolumeNameForVolumeMountPointW(mount.as_ptr(), name.as_mut_ptr(), name.len() as u32)
        } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(String::from_utf16_lossy(
        &name[..name.iter().position(|c| *c == 0).unwrap_or(name.len())],
    ))
}
#[cfg(not(any(unix, windows)))]
fn platform_identity(_path: &Path) -> io::Result<String> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "volume identity unavailable",
    ))
}

/// Local mounted Windows volumes, including directory-only mounts. The
/// read-only filesystem flag is checked, not per-account create permission.
/// This is not exhaustive coverage of reachable UNC/network paths; register
/// discovered network roots explicitly. No write/create probe is performed.
#[cfg(windows)]
pub fn local_writable_roots() -> io::Result<Vec<std::path::PathBuf>> {
    use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
    use windows_sys::Win32::Storage::FileSystem::*;
    let mut name = vec![0u16; 32768];
    let handle = unsafe { FindFirstVolumeW(name.as_mut_ptr(), name.len() as u32) };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let mut roots = Vec::new();
    let result = loop {
        let mut paths = vec![0u16; 32768];
        let mut needed = 0;
        if unsafe {
            GetVolumePathNamesForVolumeNameW(
                name.as_ptr(),
                paths.as_mut_ptr(),
                paths.len() as u32,
                &mut needed,
            )
        } == 0
        {
            break Err(io::Error::last_os_error());
        }
        // An unknown mounted volume remains guarded. Its bounded per-root
        // probe reports the error without hiding observations of other volumes.
        if let Some(end) = paths.iter().position(|c| *c == 0).filter(|end| *end > 0) {
            let root = std::path::PathBuf::from(String::from_utf16_lossy(&paths[..end]));
            retain_writable_root(&mut roots, root, local_writable_status);
        }
        if unsafe { FindNextVolumeW(handle, name.as_mut_ptr(), name.len() as u32) } == 0 {
            let error = io::Error::last_os_error();
            break if error.raw_os_error() == Some(18) {
                Ok(roots)
            } else {
                Err(error)
            };
        }
    };
    unsafe {
        FindVolumeClose(handle);
    }
    result
}
#[cfg(not(windows))]
pub fn local_writable_roots() -> io::Result<Vec<std::path::PathBuf>> {
    Ok(Vec::new())
}

// A failed classification cannot establish that a mounted root is safe to omit.
#[cfg(any(windows, test))]
fn retain_writable_root(
    roots: &mut Vec<std::path::PathBuf>,
    root: std::path::PathBuf,
    classify: impl FnOnce(&Path) -> io::Result<bool>,
) {
    if classify(&root).unwrap_or(true) {
        roots.push(root);
    }
}

/// Observe a mounted root's local writable-volume classification. Errors are
/// root-specific unknown observations, never proof that the root is read-only.
/// Blocking: run within the same bounded worker as capacity/identity probes.
#[cfg(windows)]
pub fn local_writable_status(path: &Path) -> io::Result<bool> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        GetDriveTypeW, GetVolumeInformationW, GetVolumePathNameW,
    };
    use windows_sys::Win32::System::SystemServices::FILE_READ_ONLY_VOLUME;
    use windows_sys::Win32::System::WindowsProgramming::{
        DRIVE_FIXED, DRIVE_NO_ROOT_DIR, DRIVE_RAMDISK, DRIVE_REMOVABLE, DRIVE_UNKNOWN,
    };
    let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut mount = vec![0u16; 32768];
    if unsafe { GetVolumePathNameW(wide.as_ptr(), mount.as_mut_ptr(), mount.len() as u32) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let kind = unsafe { GetDriveTypeW(mount.as_ptr()) };
    if kind == DRIVE_UNKNOWN || kind == DRIVE_NO_ROOT_DIR {
        return Err(io::Error::other("mounted volume type unavailable"));
    }
    if kind != DRIVE_FIXED && kind != DRIVE_REMOVABLE && kind != DRIVE_RAMDISK {
        return Ok(false);
    }
    let mut flags = 0;
    if unsafe {
        GetVolumeInformationW(
            mount.as_ptr(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut flags,
            std::ptr::null_mut(),
            0,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(flags & FILE_READ_ONLY_VOLUME == 0)
}

#[cfg(test)]
mod inventory_tests {
    use super::*;

    #[test]
    fn unreadable_mounted_root_does_not_hide_other_roots_or_become_healthy() {
        let mut roots = Vec::new();
        retain_writable_root(&mut roots, "healthy".into(), |_| Ok(true));
        retain_writable_root(&mut roots, "unknown".into(), |_| {
            Err(io::Error::other("flags unavailable"))
        });
        retain_writable_root(&mut roots, "readonly".into(), |_| Ok(false));
        retain_writable_root(&mut roots, "healthy-later".into(), |_| Ok(true));
        assert_eq!(
            roots,
            ["healthy", "unknown", "healthy-later"].map(std::path::PathBuf::from)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_not_yet_created_answers_for_the_volume_it_will_be_on() {
        let temp = tempfile::tempdir().unwrap();
        let existing = space(temp.path()).unwrap();
        let future = space(&temp.path().join("not/yet/made")).unwrap();
        assert!(existing.total_bytes > 0);
        assert!(existing.free_bytes <= existing.total_bytes);
        assert_eq!(existing.total_bytes, future.total_bytes);
    }

    #[test]
    fn the_inode_pair_is_whole_and_consistent_or_absent() {
        let temp = tempfile::tempdir().unwrap();
        let space = space(temp.path()).unwrap();
        match (space.total_inodes, space.free_inodes) {
            (Some(total), Some(free)) => assert!(free <= total && total > 0, "{space:?}"),
            (None, None) => {}
            partial => panic!("inode reading is half present: {partial:?}"),
        }
    }

    #[test]
    fn a_statfs_inode_count_past_32_bits_is_kept_whole() {
        assert_eq!(
            statfs_inodes("hfs", 14_000_000_000, 13_729_927_240),
            (Some(14_000_000_000), Some(13_729_927_240))
        );
        assert_eq!(statfs_inodes("hfs", 10, 20), (Some(10), Some(10)));
        assert_eq!(statfs_inodes("msdos", 0, 0), (None, None));
        assert_eq!(statfs_inodes("apfs", 14_000_000_000, 12_832), (None, None));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_bytes_match_statvfs_and_apfs_reports_no_inode_table() {
        use std::os::unix::ffi::OsStrExt;
        let temp = tempfile::tempdir().unwrap();
        let space = space(temp.path()).unwrap();
        let path = std::ffi::CString::new(temp.path().as_os_str().as_bytes()).unwrap();
        let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
        assert_eq!(
            unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) },
            0
        );
        let stats = unsafe { stats.assume_init() };
        assert_eq!(
            space.total_bytes,
            statvfs_value(stats.f_blocks) * statvfs_value(stats.f_frsize),
            "{space:?}"
        );
        if filesystem_kind(temp.path()).as_deref() == Some("apfs") {
            assert_eq!((space.total_inodes, space.free_inodes), (None, None));
        }
    }
}
