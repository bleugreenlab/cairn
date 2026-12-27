use super::job_recovery::{self, Job};
use super::{profile::PackageSid, token};
use serde::{Deserialize, Serialize};
use std::ffi::{OsStr, OsString};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::mem::{size_of, zeroed};
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::AsRawHandle;
use std::path::{Component, Path, PathBuf, Prefix};
use std::ptr::{null, null_mut};
use uuid::Uuid;
use windows_sys::Win32::Foundation::{LocalFree, HANDLE};
use windows_sys::Win32::Security::Authorization::{
    ConvertStringSecurityDescriptorToSecurityDescriptorW, GetSecurityInfo, SetSecurityInfo,
    SDDL_REVISION_1, SE_FILE_OBJECT,
};
use windows_sys::Win32::Security::{
    AddAce, GetAce, GetLengthSid, GetSecurityDescriptorControl, GetSecurityDescriptorOwner,
    InitializeAcl, IsValidAcl, ACL, ACL_REVISION_DS, CONTAINER_INHERIT_ACE,
    DACL_SECURITY_INFORMATION, INHERITED_ACE, INHERIT_ONLY_ACE, LABEL_SECURITY_INFORMATION,
    OBJECT_INHERIT_ACE, OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES,
    SE_DACL_PROTECTED,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateDirectoryW, GetDriveTypeW, GetFileInformationByHandle, GetVolumeInformationByHandleW,
    BY_HANDLE_FILE_INFORMATION, DELETE, FILE_ALL_ACCESS, FILE_APPEND_DATA,
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_DELETE_CHILD,
    FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_GENERIC_EXECUTE,
    FILE_GENERIC_READ, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_WRITE_ATTRIBUTES,
    FILE_WRITE_DATA, FILE_WRITE_EA, READ_CONTROL, WRITE_DAC,
};

pub(super) const DRIVE_FIXED: u32 = 3;
const LOCK: &str = "filesystem-lease.lock";
const JOURNAL: &str = "filesystem-lease.json";
const MAX_JOURNAL: u64 = 1024 * 1024;
pub(super) const MAX_TREE_ENTRIES: usize = 200_000;
const ALLOW: u8 = 0;
pub(super) const DENY: u8 = 1;
const INHERIT: u8 = (OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE) as u8;
const READ: u32 = FILE_GENERIC_READ | FILE_GENERIC_EXECUTE;
const MODIFY: u32 =
    READ | FILE_WRITE_DATA | FILE_APPEND_DATA | FILE_WRITE_ATTRIBUTES | FILE_WRITE_EA;

pub(super) struct Lease {
    job: Job,
    lock: StateLock,
    journal: Journal,
    targets: Vec<Pinned>,
    restricting_sids: Vec<Vec<u8>>,
    cwd_scope: WorkingDirectoryScope,
}

#[derive(Default)]
enum WorkingDirectoryScope {
    #[default]
    Writable,
    ReadOnlyCheckout {
        id: ObjectId,
        owner: Vec<u8>,
    },
}

pub(super) struct IdleLease {
    _lock: StateLock,
}

impl IdleLease {
    pub(super) fn acquire(state_dir: &Path) -> io::Result<Self> {
        let lock = StateLock::acquire(state_dir)?;
        if lock.read()?.is_some() {
            return Err(refuse(
                "unsettled Windows workload blocks fence maintenance",
            ));
        }
        Ok(Self { _lock: lock })
    }
}

pub(super) fn inspect_startup_state(state_dir: &Path) -> io::Result<()> {
    let directory = Pinned::open(state_dir, 0)?;
    if !directory.info.directory {
        return Err(refuse("lease state is not a directory"));
    }
    let journal = directory.path.join(JOURNAL);
    match fs::symlink_metadata(&journal) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(at(&journal, error)),
        Ok(_) => Err(refuse(
            "unsettled Windows workload lease; automatic crash recovery is unavailable; keep the lease journal",
        )),
    }
}

struct StateLock {
    directory: Pinned,
    _exclusive: File,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) struct ObjectId {
    volume: u32,
    pub(super) index: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Journal {
    version: u32,
    job_name: String,
    account: Vec<u8>,
    restriction: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    package: Option<Vec<u8>>,
    changes: Vec<Change>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Change {
    path: Vec<u16>,
    id: ObjectId,
    recursive: bool,
    aces: Vec<Vec<u8>>,
}

pub(super) struct Pinned {
    pub(super) path: PathBuf,
    pub(super) file: File,
    info: ObjectInfo,
    ancestors: Vec<(ObjectId, File)>,
}

pub(super) struct ObjectInfo {
    pub(super) id: ObjectId,
    pub(super) directory: bool,
}

pub(super) fn refuse(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message)
}

fn at(path: &Path, error: io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

fn checked<T>(value: i32, result: T) -> io::Result<T> {
    if value == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(result)
    }
}

fn status(code: u32) -> io::Result<()> {
    if code == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(code as i32))
    }
}

pub(super) fn wide(value: &OsStr) -> Vec<u16> {
    value.encode_wide().collect()
}

fn nul_wide(value: &OsStr) -> Vec<u16> {
    value.encode_wide().chain([0]).collect()
}

pub(super) fn valid_component(value: &OsStr) -> bool {
    let units = wide(value);
    !units.is_empty()
        && !units
            .iter()
            .any(|&c| c < 32 || b":/\\*?\"<>|".contains(&(c as u8)) && c < 128)
        && !matches!(units.last(), Some(32 | 46))
        && !matches!(
            value
                .to_string_lossy()
                .split('.')
                .next()
                .unwrap_or_default()
                .to_ascii_uppercase()
                .as_str(),
            "CON"
                | "PRN"
                | "AUX"
                | "NUL"
                | "CONIN$"
                | "CONOUT$"
                | "COM0"
                | "COM1"
                | "COM2"
                | "COM3"
                | "COM4"
                | "COM5"
                | "COM6"
                | "COM7"
                | "COM8"
                | "COM9"
                | "LPT0"
                | "LPT1"
                | "LPT2"
                | "LPT3"
                | "LPT4"
                | "LPT5"
                | "LPT6"
                | "LPT7"
                | "LPT8"
                | "LPT9"
                | "COM¹"
                | "COM²"
                | "COM³"
                | "LPT¹"
                | "LPT²"
                | "LPT³"
        )
}

pub(super) fn inspect(file: &File) -> io::Result<ObjectInfo> {
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { zeroed() };
    checked(
        unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) },
        (),
    )?;
    let directory = info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0;
    if info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || (!directory && info.nNumberOfLinks != 1)
    {
        return Err(refuse(
            "reparse points and multiply linked files are unsupported",
        ));
    }
    let index = (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow);
    if index == 0 {
        return Err(refuse("filesystem did not supply a stable file identity"));
    }
    Ok(ObjectInfo {
        id: ObjectId {
            volume: info.dwVolumeSerialNumber,
            index,
        },
        directory,
    })
}

fn open_object(path: &Path, access: u32, pin: bool) -> io::Result<(File, ObjectInfo)> {
    let file = OpenOptions::new()
        .access_mode(access)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | if pin { 0 } else { FILE_SHARE_DELETE })
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let info = inspect(&file)?;
    Ok((file, info))
}

impl Pinned {
    pub(super) fn open(path: &Path, access: u32) -> io::Result<Self> {
        let mut components = path.components();
        let drive = match (components.next(), components.next()) {
            (Some(Component::Prefix(prefix)), Some(Component::RootDir)) => match prefix.kind() {
                Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => drive,
                _ => return Err(refuse("lease path must use a local drive")),
            },
            _ => return Err(refuse("lease path must be absolute")),
        };
        let mut normalized = PathBuf::from(format!("\\\\?\\{}:\\", char::from(drive)));
        let mut components = components.peekable();
        if components.peek().is_none() {
            return Err(refuse("a drive root is not a lease target"));
        }
        let drive_name: Vec<_> = format!("{}:\\\u{0}", char::from(drive))
            .encode_utf16()
            .collect();
        if unsafe { GetDriveTypeW(drive_name.as_ptr()) } != DRIVE_FIXED {
            return Err(refuse("lease path must be on a fixed local drive"));
        }
        let (drive_root, root_info) = open_object(&normalized, 0, true)?;
        let mut fs_name = [0u16; 16];
        checked(
            unsafe {
                GetVolumeInformationByHandleW(
                    drive_root.as_raw_handle(),
                    null_mut(),
                    0,
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    fs_name.as_mut_ptr(),
                    fs_name.len() as u32,
                )
            },
            (),
        )?;
        if fs_name[..5] != [78, 84, 70, 83, 0] {
            return Err(refuse("lease path must be on NTFS"));
        }
        let mut ancestors = vec![(root_info.id, drive_root)];
        while let Some(component) = components.next() {
            let Component::Normal(name) = component else {
                return Err(refuse("lease path is not a normal drive path"));
            };
            if !valid_component(name) {
                return Err(refuse("unsupported Windows path component"));
            }
            normalized.push(name);
            let leaf = components.peek().is_none();
            let (file, info) = open_object(&normalized, if leaf { access } else { 0 }, true)
                .map_err(|e| at(&normalized, e))?;
            if leaf {
                return Ok(Self {
                    path: normalized,
                    file,
                    info,
                    ancestors,
                });
            }
            if !info.directory {
                return Err(refuse("lease path ancestor is not a directory"));
            }
            ancestors.push((info.id, file));
        }
        Err(refuse("a drive root is not a lease target"))
    }

    pub(super) fn revalidate_directory(&self) -> io::Result<()> {
        let current = Self::open(&self.path, 0)?;
        let held = inspect(&self.file)?;
        if !held.directory
            || held.id != self.info.id
            || current.info.id != self.info.id
            || current.ancestors.len() != self.ancestors.len()
        {
            return Err(refuse("pinned directory identity changed"));
        }
        for ((expected, file), (actual, _)) in self.ancestors.iter().zip(&current.ancestors) {
            let held = inspect(file)?;
            if !held.directory || held.id != *expected || actual != expected {
                return Err(refuse("pinned directory ancestry changed"));
            }
        }
        Ok(())
    }

    fn contains(&self, other: &Self) -> bool {
        self.info.id == other.info.id || other.ancestors.iter().any(|(id, _)| *id == self.info.id)
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.contains(other) || other.contains(self)
    }
}

impl StateLock {
    fn acquire(directory: &Path) -> io::Result<Self> {
        let directory = Pinned::open(directory, 0)?;
        if !directory.info.directory {
            return Err(refuse("lease state is not a directory"));
        }
        let path = directory.path.join(LOCK);
        let exclusive = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .share_mode(0)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&path)
            .map_err(|e| at(&path, e))?;
        if inspect(&exclusive)?.directory {
            return Err(refuse("lease lock is not a single-link file"));
        }
        Ok(Self {
            directory,
            _exclusive: exclusive,
        })
    }

    fn read(&self) -> io::Result<Option<Journal>> {
        let path = self.directory.path.join(JOURNAL);
        let file = match open_object(&path, READ, false) {
            Ok((file, info)) if !info.directory => file,
            Ok(_) => return Err(refuse("lease journal is not a single-link file")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(at(&path, e)),
        };
        let mut data = Vec::new();
        file.take(MAX_JOURNAL + 1).read_to_end(&mut data)?;
        if data.len() as u64 > MAX_JOURNAL {
            return Err(refuse("oversized lease journal"));
        }
        serde_json::from_slice(&data)
            .map(Some)
            .map_err(io::Error::other)
    }

    fn publish(&self, journal: &Journal) -> io::Result<()> {
        let data = serde_json::to_vec(journal).map_err(io::Error::other)?;
        if data.len() as u64 > MAX_JOURNAL {
            return Err(refuse("oversized lease journal"));
        }
        let path = self.directory.path.join(JOURNAL);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .share_mode(0)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&path)?;
        file.write_all(&data)?;
        file.sync_all()
    }

    fn clear(&self) -> io::Result<()> {
        fs::remove_file(self.directory.path.join(JOURNAL))
    }
}

fn valid_sid(bytes: &[u8]) -> bool {
    bytes.len() >= 8
        && bytes[0] == 1
        && bytes[1] <= 15
        && bytes.len() == 8 + 4 * usize::from(bytes[1])
}

const RESTRICTION_PREFIX: [u8; 8] = [1, 4, 0, 0, 0, 0, 0, 0];

pub(super) fn is_restriction_sid(bytes: &[u8]) -> bool {
    bytes.len() == RESTRICTION_PREFIX.len() + 16 && bytes.starts_with(&RESTRICTION_PREFIX)
}

fn job_nonce(restriction: &[u8]) -> io::Result<Uuid> {
    let nonce = restriction
        .strip_prefix(&RESTRICTION_PREFIX)
        .and_then(|bytes| Uuid::from_slice(bytes).ok())
        .filter(|nonce| {
            nonce.get_version_num() == 4 && nonce.get_variant() == uuid::Variant::RFC4122
        })
        .ok_or_else(|| refuse("invalid lease job nonce"))?;
    Ok(nonce)
}

fn restriction_sid() -> Vec<u8> {
    let mut sid = RESTRICTION_PREFIX.to_vec();
    sid.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
    sid
}

fn ace(kind: u8, flags: u8, mask: u32, sid: &[u8]) -> Vec<u8> {
    let mut result = vec![kind, flags];
    result.extend_from_slice(&((8 + sid.len()) as u16).to_le_bytes());
    result.extend_from_slice(&mask.to_le_bytes());
    result.extend_from_slice(sid);
    result
}

pub(super) struct Descriptor(pub(super) PSECURITY_DESCRIPTOR);

impl Descriptor {
    pub(super) fn from_sddl(sddl: &str) -> io::Result<Self> {
        let mut descriptor = Self(null_mut());
        checked(
            unsafe {
                ConvertStringSecurityDescriptorToSecurityDescriptorW(
                    nul_wide(OsStr::new(sddl)).as_ptr(),
                    SDDL_REVISION_1,
                    &mut descriptor.0,
                    null_mut(),
                )
            },
            (),
        )?;
        Ok(descriptor)
    }

    pub(super) fn owner(&self) -> io::Result<Vec<u8>> {
        let mut owner = null_mut();
        let mut defaulted = 0;
        checked(
            unsafe { GetSecurityDescriptorOwner(self.0, &mut owner, &mut defaulted) },
            (),
        )?;
        if owner.is_null() {
            return Err(refuse("filesystem descriptor has no owner"));
        }
        Ok(
            unsafe { std::slice::from_raw_parts(owner.cast::<u8>(), GetLengthSid(owner) as usize) }
                .to_vec(),
        )
    }
}

impl Drop for Descriptor {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { LocalFree(self.0) };
        }
    }
}

struct Dacl {
    owner: Vec<u8>,
    aces: Vec<Vec<u8>>,
    protected: bool,
}

impl Dacl {
    fn read(file: &File) -> io::Result<Self> {
        let mut descriptor = Descriptor(null_mut());
        let mut acl = null_mut();
        let mut owner = null_mut();
        status(unsafe {
            GetSecurityInfo(
                file.as_raw_handle(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION | OWNER_SECURITY_INFORMATION,
                &mut owner,
                null_mut(),
                &mut acl,
                null_mut(),
                &mut descriptor.0,
            )
        })?;
        if owner.is_null() || acl.is_null() || unsafe { IsValidAcl(acl) } == 0 {
            return Err(refuse("missing or invalid DACL"));
        }
        let mut control = 0;
        let mut revision = 0;
        checked(
            unsafe { GetSecurityDescriptorControl(descriptor.0, &mut control, &mut revision) },
            (),
        )?;
        let count = unsafe { (*acl).AceCount };
        let mut aces = Vec::with_capacity(count.into());
        let mut order = 0;
        for index in 0..count {
            let mut raw = null_mut();
            checked(unsafe { GetAce(acl, u32::from(index), &mut raw) }, ())?;
            let header = unsafe { std::slice::from_raw_parts(raw.cast::<u8>(), 4) };
            let size = u16::from_le_bytes([header[2], header[3]]) as usize;
            let bytes = unsafe { std::slice::from_raw_parts(raw.cast::<u8>(), size) };
            if bytes.len() < 16 || !matches!(bytes[0], ALLOW | DENY) || !valid_sid(&bytes[8..]) {
                return Err(refuse("unsupported filesystem ACE shape"));
            }
            let rank = ace_rank(bytes);
            if rank < order {
                return Err(refuse("non-canonical filesystem DACL"));
            }
            order = rank;
            aces.push(bytes.to_vec());
        }
        let owner =
            unsafe { std::slice::from_raw_parts(owner.cast::<u8>(), GetLengthSid(owner) as usize) }
                .to_vec();
        Ok(Self {
            owner,
            aces,
            protected: control & SE_DACL_PROTECTED as u16 != 0,
        })
    }

    fn write(&self, handle: HANDLE) -> io::Result<()> {
        let bytes = size_of::<ACL>() + self.aces.iter().map(Vec::len).sum::<usize>();
        if bytes > u16::MAX as usize {
            return Err(refuse("filesystem DACL exceeds the supported size"));
        }
        let mut storage = vec![0u32; bytes.div_ceil(size_of::<u32>())];
        let acl = storage.as_mut_ptr().cast();
        checked(
            unsafe { InitializeAcl(acl, bytes as u32, ACL_REVISION_DS) },
            (),
        )?;
        for ace in &self.aces {
            checked(
                unsafe {
                    AddAce(
                        acl,
                        ACL_REVISION_DS,
                        u32::MAX,
                        ace.as_ptr().cast(),
                        ace.len() as u32,
                    )
                },
                (),
            )?;
        }
        status(unsafe {
            SetSecurityInfo(
                handle,
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                acl,
                null(),
            )
        })
    }

    fn contains_sid(&self, sid: &[u8]) -> bool {
        self.aces.iter().any(|ace| &ace[8..] == sid)
    }

    fn add(&mut self, additions: &[Vec<u8>]) -> io::Result<()> {
        if additions
            .iter()
            .any(|candidate| self.aces.contains(candidate))
        {
            return Err(refuse("lease ACE already exists"));
        }
        self.aces.extend_from_slice(additions);
        self.aces.sort_by_key(|ace| ace_rank(ace));
        Ok(())
    }

    fn remove(&mut self, additions: &[Vec<u8>]) -> bool {
        let initial = self.aces.len();
        self.aces.retain(|entry| !additions.contains(entry));
        self.aces.len() != initial
    }
}

fn ace_mask(ace: &[u8]) -> u32 {
    u32::from_le_bytes([ace[4], ace[5], ace[6], ace[7]])
}

fn ace_rank(ace: &[u8]) -> u8 {
    if ace[1] & INHERITED_ACE as u8 != 0 {
        2
    } else if ace[0] == DENY {
        0
    } else {
        1
    }
}

const MANDATORY_LABEL_NO_WRITE_UP: u32 = 1;
const MANDATORY_LABEL_ACE_TYPE: u8 = 0x11;
const LOW_SID: &[u8] = &[1, 1, 0, 0, 0, 0, 0, 16, 0, 16, 0, 0];
const OWNER_RIGHTS_SID: &[u8] = &[1, 1, 0, 0, 0, 0, 0, 3, 4, 0, 0, 0];
const SYSTEM_SID: &[u8] = &[1, 1, 0, 0, 0, 0, 0, 5, 18, 0, 0, 0];
const ADMINISTRATORS_SID: &[u8] = &[1, 2, 0, 0, 0, 0, 0, 5, 32, 0, 0, 0, 32, 2, 0, 0];

pub(super) struct PackagedRoot {
    root: Pinned,
    owner: Vec<u8>,
}

impl PackagedRoot {
    pub(super) fn create(staging: &Path, name: &OsStr) -> io::Result<Self> {
        if !valid_component(name) {
            return Err(refuse("invalid packaged root name"));
        }
        let staging = Pinned::open(staging, READ_CONTROL)?;
        let path = staging.path.join(name);
        let sid = token::broker_sid_text()?;
        // WHY: Protecting the SACL requires SeSecurityPrivilege even with only a mandatory label.
        let descriptor = Descriptor::from_sddl(&format!(
            "O:{sid}D:P(A;OICI;FA;;;{sid})(A;OICI;RC;;;OW)S:(ML;OICI;NW;;;LW)"
        ))?;
        let owner = descriptor.owner()?;
        let staging_dacl = Dacl::read(&staging.file)?;
        if !staging.info.directory
            || staging_dacl.owner != owner
            || staging_dacl.aces.iter().any(|entry| {
                entry[0] == ALLOW
                    && ![owner.as_slice(), SYSTEM_SID, ADMINISTRATORS_SID].contains(&&entry[8..])
                    && ace_mask(entry) & !READ != 0
            })
        {
            return Err(refuse(
                "packaged root staging is not private to the executor",
            ));
        }
        let attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor.0,
            bInheritHandle: 0,
        };
        checked(
            unsafe { CreateDirectoryW(nul_wide(path.as_os_str()).as_ptr(), &attributes) },
            (),
        )
        .map_err(|e| at(&path, e))?;
        let root = Pinned::open(&path, READ_CONTROL)?;
        audit_private_dacl(&root.file, &Dacl::read(&root.file)?, &owner, true, true)?;
        Ok(Self { root, owner })
    }

    pub(super) fn path(&self) -> &Path {
        &self.root.path
    }
}

fn require_low_label(file: &File, directory: bool) -> io::Result<()> {
    let mut descriptor = Descriptor(null_mut());
    let mut acl = null_mut();
    status(unsafe {
        GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            LABEL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            null_mut(),
            &mut acl,
            &mut descriptor.0,
        )
    })?;
    if acl.is_null() || unsafe { IsValidAcl(acl) == 0 || (*acl).AceCount != 1 } {
        return Err(refuse(
            "packaged writable object must have one explicit Low label",
        ));
    }
    let mut raw = null_mut();
    checked(unsafe { GetAce(acl, 0, &mut raw) }, ())?;
    let header = unsafe { std::slice::from_raw_parts(raw.cast::<u8>(), 4) };
    let size = u16::from_le_bytes([header[2], header[3]]) as usize;
    let expected_flags = if directory { INHERIT } else { 0 };
    if size != 8 + LOW_SID.len()
        || header[0] != MANDATORY_LABEL_ACE_TYPE
        || header[1] & !(INHERITED_ACE as u8) != expected_flags
    {
        return Err(refuse("unexpected mandatory label type or inheritance"));
    }
    let bytes = unsafe { std::slice::from_raw_parts(raw.cast::<u8>(), size) };
    if &bytes[8..] != LOW_SID || ace_mask(bytes) != MANDATORY_LABEL_NO_WRITE_UP {
        return Err(refuse(
            "packaged writable object lacks Low no-write-up label",
        ));
    }
    Ok(())
}

fn audit_private_dacl(
    file: &File,
    dacl: &Dacl,
    owner: &[u8],
    root: bool,
    directory: bool,
) -> io::Result<()> {
    require_private_dacl(dacl, owner, root, directory)?;
    require_low_label(file, directory)
}

fn require_private_dacl(dacl: &Dacl, owner: &[u8], root: bool, directory: bool) -> io::Result<()> {
    let inheritance = if directory { INHERIT } else { 0 };
    let inherited = if root { 0 } else { INHERITED_ACE as u8 };
    let flags = inheritance | inherited;
    let expected = [
        ace(ALLOW, flags, FILE_ALL_ACCESS, owner),
        ace(ALLOW, flags, READ_CONTROL, OWNER_RIGHTS_SID),
    ];
    if dacl.owner != owner
        || dacl.protected != root
        || dacl.aces.len() != expected.len()
        || expected.iter().any(|entry| !dacl.aces.contains(entry))
    {
        return Err(refuse(
            "filesystem object lacks the exact broker-private DACL",
        ));
    }
    Ok(())
}

enum Audit<'a> {
    Before,
    Installed(&'a [Vec<u8>]),
    Settled,
}

fn audit_tree(
    root: &Pinned,
    account: &[u8],
    restriction: &[u8],
    package: Option<&[u8]>,
    private_owner: Option<&[u8]>,
    audit: Audit<'_>,
) -> io::Result<()> {
    let inspect_dacl = |file: &File, directory| -> io::Result<()> {
        let dacl = Dacl::read(file)?;
        if let Some(owner) = private_owner {
            audit_private_dacl(file, &dacl, owner, false, directory)?;
        }
        match audit {
            Audit::Before
                if dacl.protected || dacl.owner == account || package == Some(&dacl.owner) =>
            {
                Err(refuse("protected or sandbox-owned descendant"))
            }
            Audit::Before | Audit::Settled
                if dacl.contains_sid(account)
                    || dacl.contains_sid(restriction)
                    || package.is_some_and(|sid| dacl.contains_sid(sid)) =>
            {
                Err(refuse(
                    "preexisting or residual lease trustee in descendant DACL",
                ))
            }
            Audit::Installed(expected)
                if expected.iter().any(|ace| {
                    let inherited_mask = dacl
                        .aces
                        .iter()
                        .filter(|entry| {
                            entry[0] == ace[0]
                                && entry[1] & INHERITED_ACE as u8 != 0
                                && entry[1] & INHERIT_ONLY_ACE as u8 == 0
                                && entry[8..] == ace[8..]
                        })
                        .fold(0, |mask, entry| mask | ace_mask(entry));
                    inherited_mask & ace_mask(ace) != ace_mask(ace)
                }) =>
            {
                Err(refuse("lease ACE failed to inherit"))
            }
            _ => Ok(()),
        }
    };
    let mut pending = vec![fs::read_dir(&root.path)?];
    let mut count = 0;
    while let Some(dir) = pending.last_mut() {
        let Some(entry) = dir.next().transpose()? else {
            pending.pop();
            continue;
        };
        count += 1;
        let path = entry.path();
        if count > MAX_TREE_ENTRIES || pending.len() > 256 || !valid_component(&entry.file_name()) {
            return Err(at(
                &path,
                refuse("unsupported lease tree size, depth or filename"),
            ));
        }
        let (file, info) = open_object(&path, READ_CONTROL, true).map_err(|e| at(&path, e))?;
        inspect_dacl(&file, info.directory).map_err(|e| at(&path, e))?;
        if info.directory {
            pending.push(fs::read_dir(&path)?);
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Write,
    Read,
    Deny,
    DeleteParent,
}

impl Scope {
    fn aces(
        self,
        directory: bool,
        account: &[u8],
        restriction: &[u8],
        package: Option<&[u8]>,
    ) -> Vec<Vec<u8>> {
        let flags = if directory { INHERIT } else { 0 };
        let mut result = match self {
            Self::Write => {
                let mut result = vec![
                    ace(ALLOW, flags, MODIFY, account),
                    ace(ALLOW, flags, MODIFY, restriction),
                ];
                if directory {
                    let descendants = flags | INHERIT_ONLY_ACE as u8;
                    result.push(ace(ALLOW, descendants, DELETE, account));
                    result.push(ace(ALLOW, descendants, DELETE, restriction));
                }
                result
            }
            Self::Read => vec![ace(ALLOW, flags, READ, account)],
            Self::Deny => vec![ace(DENY, flags, FILE_ALL_ACCESS, account)],
            Self::DeleteParent => vec![ace(DENY, 0, FILE_DELETE_CHILD, account)],
        };
        if let Some(package) = package {
            let package_aces: Vec<_> = result
                .iter()
                .filter(|entry| &entry[8..] == account)
                .map(|entry| ace(entry[0], entry[1], ace_mask(entry), package))
                .collect();
            result.extend(package_aces);
            if self == Self::Read {
                for sid in [account, package] {
                    result.push(ace(DENY, flags, FILE_ALL_ACCESS & !READ, sid));
                }
            }
        }
        result
    }
}

impl Lease {
    pub(super) fn prepare(
        state_dir: &Path,
        account_sid: &[u8],
        writable: &[PathBuf],
        readonly: &[PathBuf],
        denied: &[PathBuf],
    ) -> io::Result<Self> {
        Self::prepare_scopes(
            state_dir,
            account_sid,
            None,
            writable,
            readonly,
            denied,
            (&[], None),
        )
    }

    pub(super) fn prepare_packaged(
        state_dir: &Path,
        account_sid: &[u8],
        package: &PackageSid,
        writable: &[PackagedRoot],
        readonly: &[PathBuf],
        denied: &[PathBuf],
    ) -> io::Result<Self> {
        let paths: Vec<_> = writable
            .iter()
            .map(|root| root.path().to_path_buf())
            .collect();
        Self::prepare_scopes(
            state_dir,
            account_sid,
            Some(package.as_bytes()),
            &paths,
            readonly,
            denied,
            (writable, None),
        )
    }

    pub(super) fn prepare_readonly_checkout(
        state_dir: &Path,
        account_sid: &[u8],
        package: &PackageSid,
        checkout: &PackagedRoot,
        scratch: &PackagedRoot,
    ) -> io::Result<Self> {
        Self::prepare_scopes(
            state_dir,
            account_sid,
            Some(package.as_bytes()),
            &[scratch.path().to_path_buf()],
            &[checkout.path().to_path_buf()],
            &[],
            (std::slice::from_ref(scratch), Some(checkout)),
        )
    }

    fn prepare_scopes(
        state_dir: &Path,
        account_sid: &[u8],
        package: Option<&[u8]>,
        writable: &[PathBuf],
        readonly: &[PathBuf],
        denied: &[PathBuf],
        (private_roots, checkout): (&[PackagedRoot], Option<&PackagedRoot>),
    ) -> io::Result<Self> {
        if !valid_sid(account_sid) || writable.is_empty() || package == Some(account_sid) {
            return Err(refuse(
                "lease requires a valid account SID and a writable scope",
            ));
        }
        let lock = StateLock::acquire(state_dir)?;
        if lock.read()?.is_some() {
            return Err(refuse(
                "unsettled Windows ACL lease; verify job exit before recovery",
            ));
        }
        let restriction = restriction_sid();
        let nonce = job_nonce(&restriction)?;
        let mut targets: Vec<Pinned> = Vec::new();
        let mut changes: Vec<Change> = Vec::new();
        let scopes = [
            (Scope::Deny, denied),
            (Scope::Read, readonly),
            (Scope::Write, writable),
        ];
        for (scope, paths) in scopes {
            for (index, path) in paths.iter().enumerate() {
                let target = Pinned::open(path, READ_CONTROL | WRITE_DAC)?;
                if target.overlaps(&lock.directory)
                    || targets.iter().any(|other| target.overlaps(other))
                    || (scope == Scope::Write && !target.info.directory)
                {
                    return Err(at(
                        path,
                        refuse("overlapping lease scopes or non-directory writable scope"),
                    ));
                }
                let dacl = Dacl::read(&target.file)?;
                let owned_root = match scope {
                    Scope::Write if package.is_some() => Some(&private_roots[index]),
                    Scope::Read => checkout,
                    _ => None,
                };
                let private_owner = if let Some(root) = owned_root {
                    if root.root.info.id != target.info.id {
                        return Err(at(path, refuse("packaged root identity changed")));
                    }
                    audit_private_dacl(&target.file, &dacl, &root.owner, true, true)?;
                    Some(root.owner.as_slice())
                } else {
                    None
                };
                if dacl.owner == account_sid
                    || package.is_some_and(|sid| dacl.owner == sid || dacl.contains_sid(sid))
                    || dacl.contains_sid(account_sid)
                    || dacl.contains_sid(&restriction)
                {
                    return Err(at(
                        path,
                        refuse("lease trustee already present in target DACL"),
                    ));
                }
                if target.info.directory {
                    audit_tree(
                        &target,
                        account_sid,
                        &restriction,
                        package,
                        private_owner,
                        Audit::Before,
                    )?;
                }
                changes.push(Change {
                    path: wide(target.path.as_os_str()),
                    id: target.info.id,
                    recursive: target.info.directory,
                    aces: scope.aces(target.info.directory, account_sid, &restriction, package),
                });
                targets.push(target);
            }
        }
        let denied_parents: Vec<_> = targets
            [..denied.len() + if package.is_some() { readonly.len() } else { 0 }]
            .iter()
            .map(|target| {
                target
                    .path
                    .parent()
                    .map(Path::to_path_buf)
                    .ok_or_else(|| refuse("denied path has no parent"))
            })
            .collect::<io::Result<_>>()?;
        for parent in denied_parents {
            let target = Pinned::open(&parent, READ_CONTROL | WRITE_DAC)?;
            if lock.directory.contains(&target)
                || targets[denied.len()..denied.len() + readonly.len() + writable.len()]
                    .iter()
                    .any(|other| other.contains(&target))
            {
                return Err(at(
                    &parent,
                    refuse("denied parent overlaps a grant or state"),
                ));
            }
            if targets.iter().any(|other| other.info.id == target.info.id) {
                continue;
            }
            let aces = Scope::DeleteParent.aces(true, account_sid, &restriction, package);
            let dacl = Dacl::read(&target.file)?;
            if dacl.owner == account_sid
                || package.is_some_and(|sid| dacl.owner == sid || dacl.contains_sid(sid))
                || dacl.contains_sid(account_sid)
                || dacl.contains_sid(&restriction)
            {
                return Err(at(
                    &parent,
                    refuse("sandbox owner or lease trustee already present on denied parent"),
                ));
            }
            changes.push(Change {
                path: wide(target.path.as_os_str()),
                id: target.info.id,
                recursive: false,
                aces,
            });
            targets.push(target);
        }
        let job = Job::create(nonce)?;
        let journal = Journal {
            version: if package.is_some() { 3 } else { 2 },
            job_name: job_recovery::name(nonce),
            account: account_sid.to_vec(),
            restriction: restriction.clone(),
            package: package.map(<[u8]>::to_vec),
            changes,
        };
        lock.publish(&journal)?;
        let mut lease = Self {
            job,
            lock,
            journal,
            targets,
            restricting_sids: vec![restriction],
            cwd_scope: checkout.map_or(WorkingDirectoryScope::Writable, |checkout| {
                WorkingDirectoryScope::ReadOnlyCheckout {
                    id: checkout.root.info.id,
                    owner: checkout.owner.clone(),
                }
            }),
        };
        if let Err(prepare) = lease.install() {
            return match lease.settle() {
                Ok(()) => Err(prepare),
                Err(recovery) => Err(refuse(&format!(
                    "ACL lease install failed ({prepare}); settlement failed ({recovery})"
                ))),
            };
        }
        Ok(lease)
    }

    fn install(&mut self) -> io::Result<()> {
        for (target, change) in self.targets.iter().zip(&self.journal.changes) {
            let mut dacl = Dacl::read(&target.file)?;
            dacl.add(&change.aces)?;
            dacl.write(target.file.as_raw_handle())
                .map_err(|e| at(&target.path, e))?;
            let applied = Dacl::read(&target.file)?;
            if change
                .aces
                .iter()
                .any(|entry| !applied.aces.contains(entry))
            {
                return Err(at(&target.path, refuse("lease ACE did not persist")));
            }
            if change.recursive {
                audit_tree(
                    target,
                    &self.journal.account,
                    &self.journal.restriction,
                    self.journal.package.as_deref(),
                    None,
                    Audit::Installed(&change.aces),
                )?;
            }
        }
        Ok(())
    }

    pub(super) fn package(&self) -> Option<&[u8]> {
        self.journal.package.as_deref()
    }

    pub(super) fn pin_working_directory(
        &self,
        account: &[u8],
        package: Option<&[u8]>,
        path: &Path,
    ) -> io::Result<Pinned> {
        if account != self.journal.account || package != self.package() {
            return Err(refuse("Windows launch identity does not own the ACL lease"));
        }
        let cwd = Pinned::open(path, 0)?;
        let scope = match &self.cwd_scope {
            WorkingDirectoryScope::Writable => Scope::Write,
            WorkingDirectoryScope::ReadOnlyCheckout { .. } => Scope::Read,
        };
        let expected = scope.aces(true, account, &self.journal.restriction, package);
        for (change, target) in self.journal.changes.iter().zip(&self.targets) {
            if !cwd.info.directory || change.aces != expected || !target.contains(&cwd) {
                continue;
            }
            target.revalidate_directory()?;
            if let WorkingDirectoryScope::ReadOnlyCheckout { id, owner } = &self.cwd_scope {
                if cwd.info.id != *id || target.info.id != *id {
                    return Err(refuse(
                        "Windows launch directory is not the owned read-only checkout",
                    ));
                }
                let mut installed = Dacl::read(&target.file)?;
                if expected.iter().any(|entry| !installed.aces.contains(entry)) {
                    return Err(refuse("read-only checkout ACL receipt no longer matches"));
                }
                installed.remove(&expected);
                audit_private_dacl(&target.file, &installed, owner, true, true)?;

                let delete_child =
                    Scope::DeleteParent.aces(true, account, &self.journal.restriction, package);
                let parent_id = target.ancestors.last().map(|(id, _)| id);
                let parent = self
                    .targets
                    .iter()
                    .zip(&self.journal.changes)
                    .find_map(|(parent, receipt)| {
                        (Some(&parent.info.id) == parent_id && receipt.aces == delete_child)
                            .then_some(parent)
                    })
                    .ok_or_else(|| refuse("read-only checkout lacks a parent ACL receipt"))?;
                parent.revalidate_directory()?;
                let installed = Dacl::read(&parent.file)?;
                if delete_child
                    .iter()
                    .any(|entry| !installed.aces.contains(entry))
                {
                    return Err(refuse(
                        "read-only checkout parent ACL receipt no longer matches",
                    ));
                }
            }
            return Ok(cwd);
        }
        Err(refuse(
            "Windows launch directory is outside the lease's working directory scope",
        ))
    }

    pub(super) fn restricting_sids(&self) -> &[Vec<u8>] {
        &self.restricting_sids
    }

    pub(super) fn job_handle(&self) -> HANDLE {
        self.job.handle()
    }

    pub(super) fn settle(self) -> io::Result<()> {
        self.job.require_empty()?;
        remove(&self.lock, &self.journal, &self.targets)
    }

    #[cfg(test)]
    pub(super) fn recover(state_dir: &Path, account_sid: &[u8]) -> io::Result<bool> {
        let lock = StateLock::acquire(state_dir)?;
        let Some(journal) = lock.read()? else {
            return Ok(false);
        };
        let supported = match (journal.version, journal.package.as_deref()) {
            (2, None) => true,
            (3, Some(sid)) => PackageSid::from_bytes(sid).is_ok() && sid != account_sid,
            _ => false,
        };
        if !supported
            || journal.account != account_sid
            || !valid_sid(&journal.account)
            || !is_restriction_sid(&journal.restriction)
        {
            return Err(refuse("lease journal format or account mismatch"));
        }
        let nonce = job_nonce(&journal.restriction)?;
        if journal.job_name != job_recovery::name(nonce) {
            return Err(refuse("lease journal job identity mismatch"));
        }
        let job = Job::open(nonce)?;
        job.require_empty()?;
        let mut targets = Vec::new();
        for change in &journal.changes {
            let path = PathBuf::from(OsString::from_wide(&change.path));
            let target = Pinned::open(&path, READ_CONTROL | WRITE_DAC)?;
            if target.info.id != change.id || lock.directory.contains(&target) {
                return Err(at(
                    &path,
                    refuse("lease target identity changed; repair required"),
                ));
            }
            targets.push(target);
        }
        remove(&lock, &journal, &targets)?;
        Ok(true)
    }
}

fn remove(lock: &StateLock, journal: &Journal, targets: &[Pinned]) -> io::Result<()> {
    for (target, change) in targets.iter().zip(&journal.changes).rev() {
        let mut dacl = Dacl::read(&target.file)?;
        if dacl.remove(&change.aces) {
            dacl.write(target.file.as_raw_handle())
                .map_err(|e| at(&target.path, e))?;
        }
        let current = Dacl::read(&target.file)?;
        if change.aces.iter().any(|entry| current.aces.contains(entry)) {
            return Err(at(
                &target.path,
                refuse("lease ACE remains after settlement"),
            ));
        }
    }
    for (target, change) in targets.iter().zip(&journal.changes) {
        if change.recursive {
            audit_tree(
                target,
                &journal.account,
                &journal.restriction,
                journal.package.as_deref(),
                None,
                Audit::Settled,
            )?;
        }
    }
    lock.clear()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::windows::io::{FromRawHandle, OwnedHandle};
    use windows_sys::Win32::Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT};
    use windows_sys::Win32::System::JobObjects::AssignProcessToJobObject;
    use windows_sys::Win32::System::Threading::{
        CreateProcessW, TerminateProcess, WaitForSingleObject, CREATE_NO_WINDOW, CREATE_SUSPENDED,
        PROCESS_INFORMATION, STARTUPINFOW,
    };

    struct Fixture(OwnedHandle);

    impl Drop for Fixture {
        fn drop(&mut self) {
            unsafe { TerminateProcess(self.0.as_raw_handle(), 1) };
        }
    }

    impl Fixture {
        fn suspended() -> io::Result<Self> {
            let mut image = wide(std::env::current_exe()?.as_os_str());
            image.push(0);
            let mut startup: STARTUPINFOW = unsafe { zeroed() };
            startup.cb = size_of::<STARTUPINFOW>() as u32;
            let mut process: PROCESS_INFORMATION = unsafe { zeroed() };
            checked(
                unsafe {
                    CreateProcessW(
                        image.as_ptr(),
                        null_mut(),
                        null(),
                        null(),
                        0,
                        CREATE_SUSPENDED | CREATE_NO_WINDOW,
                        null(),
                        null(),
                        &startup,
                        &mut process,
                    )
                },
                (),
            )?;
            drop(unsafe { OwnedHandle::from_raw_handle(process.hThread) });
            Ok(Self(unsafe {
                OwnedHandle::from_raw_handle(process.hProcess)
            }))
        }
    }

    #[test]
    fn packaged_lease_accepts_existing_git_checkout_after_preparation() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let source = temp.path().join("source");
        let state = temp.path().join("state");
        let staging = temp.path().join("staging");
        for dir in [&source, &state, &staging] {
            fs::create_dir(dir)?;
        }
        let roots = [PackagedRoot::create(&staging, OsStr::new("checkout"))?];
        let checkout = roots[0].path();
        let git = |cwd: &Path, args: &[&OsStr]| -> io::Result<()> {
            let output = std::process::Command::new("git")
                .current_dir(cwd)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", temp.path().join("empty-config"))
                .env("GIT_CONFIG_COUNT", "0")
                .args(args)
                .output()?;
            if !output.status.success() {
                return Err(io::Error::other(format!(
                    "git {args:?}: {}",
                    String::from_utf8_lossy(&output.stderr)
                )));
            }
            Ok(())
        };
        let git_words = |cwd: &Path, words: &[&str]| {
            git(cwd, &words.iter().map(OsStr::new).collect::<Vec<_>>())
        };
        git_words(&source, &["init", "--template=", "--initial-branch=main"])?;
        fs::write(source.join("tracked.txt"), b"worktree fixture")?;
        git_words(&source, &["add", "tracked.txt"])?;
        git_words(
            &source,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@invalid",
                "commit",
                "-m",
                "fixture",
            ],
        )?;
        git(
            &source,
            &[
                OsStr::new("worktree"),
                OsStr::new("add"),
                OsStr::new("--detach"),
                OsStr::new("--no-checkout"),
                OsStr::new("../staging/checkout"),
                OsStr::new("HEAD"),
            ],
        )?;
        git_words(
            checkout,
            &["reset", "--hard", "--quiet", "--no-recurse-submodules"],
        )?;

        let account = restriction_sid();
        let package = PackageSid::derive("Cairn.Lease.Checkout.Test")?;
        let tracked = checkout.join("tracked.txt");
        let acl = |path: &Path| Dacl::read(&Pinned::open(path, READ_CONTROL)?.file);
        let backing = source.join(".git");
        assert_eq!(fs::read(&tracked)?, b"worktree fixture");
        assert!(!acl(&tracked)?.contains_sid(package.as_bytes()));
        let lease = Lease::prepare_packaged(&state, &account, &package, &roots, &[], &[])?;
        assert!(acl(&tracked)?.contains_sid(package.as_bytes()));
        assert!(!acl(&backing)?.contains_sid(package.as_bytes()));
        assert!(!acl(&backing.join("objects"))?.contains_sid(package.as_bytes()));
        lease.settle()?;
        assert!(!acl(&tracked)?.contains_sid(package.as_bytes()));
        Ok(())
    }

    #[test]
    fn packaged_lease_scopes_and_recovers_exact_package_aces() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let state = temp.path().join("state");
        let staging = temp.path().join("staging");
        let fixtures = temp.path().join("fixtures");
        fs::create_dir(&state)?;
        fs::create_dir(&staging)?;
        fs::create_dir(&fixtures)?;
        let roots = [PackagedRoot::create(&staging, OsStr::new("work"))?];
        assert!(PackagedRoot::create(&staging, OsStr::new("work")).is_err());
        let dir = roots[0].path().join("nested");
        fs::create_dir(&dir)?;
        fs::write(dir.join("existing.txt"), b"work")?;
        let readonly = fixtures.join("readonly");
        fs::create_dir(&readonly)?;
        let read_child = readonly.join("input.txt");
        let denied = fixtures.join("denied.txt");
        let untouched = fixtures.join("untouched.txt");
        for path in [&read_child, &denied, &untouched] {
            fs::write(path, b"fixture")?;
        }
        let account = restriction_sid();
        let package = PackageSid::derive("Cairn.Lease.Scope.Test")?;
        let package_bytes = package.as_bytes();
        let read_acl = |path: &Path| Dacl::read(&Pinned::open(path, READ_CONTROL)?.file);
        let lease = Lease::prepare_packaged(
            &state,
            &account,
            &package,
            &roots,
            std::slice::from_ref(&readonly),
            std::slice::from_ref(&denied),
        )?;
        let retained = Job::open(job_nonce(&lease.journal.restriction)?)?;
        lease.pin_working_directory(&account, Some(package_bytes), &dir)?;
        assert!(lease
            .pin_working_directory(&account, Some(package_bytes), &readonly)
            .is_err());
        assert!(lease.pin_working_directory(&account, None, &dir).is_err());
        assert!(lease
            .pin_working_directory(&restriction_sid(), Some(package_bytes), &dir)
            .is_err());
        assert!(read_acl(&dir.join("existing.txt"))?.contains_sid(package_bytes));
        let root_acl = read_acl(roots[0].path())?;
        assert!(root_acl
            .aces
            .contains(&ace(ALLOW, INHERIT, MODIFY, package_bytes)));
        assert!(!root_acl
            .aces
            .contains(&ace(ALLOW, INHERIT, DELETE, package_bytes)));
        let read_acl_entries = read_acl(&readonly)?.aces;
        assert!(read_acl_entries.contains(&ace(ALLOW, INHERIT, READ, package_bytes)));
        assert!(read_acl_entries.contains(&ace(
            DENY,
            INHERIT,
            FILE_ALL_ACCESS & !READ,
            package_bytes
        )));
        assert!(read_acl(&denied)?
            .aces
            .contains(&ace(DENY, 0, FILE_ALL_ACCESS, package_bytes)));
        assert!(read_acl(&fixtures)?.aces.contains(&ace(
            DENY,
            0,
            FILE_DELETE_CHILD,
            package_bytes
        )));
        assert!(read_acl(&read_child)?.aces.contains(&ace(
            DENY,
            INHERITED_ACE as u8,
            FILE_ALL_ACCESS & !READ,
            package_bytes
        )));
        assert!(!read_acl(&untouched)?.contains_sid(package_bytes));
        drop(lease);
        assert!(Lease::recover(&state, &account)?);
        drop(retained);
        for path in [
            roots[0].path(),
            &dir.join("existing.txt"),
            &readonly,
            &read_child,
            &denied,
            &fixtures,
        ] {
            assert!(!read_acl(path)?.contains_sid(package_bytes));
        }
        assert!(!state.join(JOURNAL).exists());
        Ok(())
    }

    #[test]
    fn packaged_lease_refuses_untrusted_staging_and_descendant_aces() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let staging = temp.path().join("staging");
        let state = temp.path().join("state");
        fs::create_dir(&staging)?;
        fs::create_dir(&state)?;
        let broad = [1, 1, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0];
        let staging_target = Pinned::open(&staging, READ_CONTROL | WRITE_DAC)?;
        assert!(require_low_label(&staging_target.file, true).is_err());
        let mut dacl = Dacl::read(&staging_target.file)?;
        let unsafe_ace = ace(ALLOW, 0, FILE_WRITE_DATA, &broad);
        dacl.add(std::slice::from_ref(&unsafe_ace))?;
        dacl.write(staging_target.file.as_raw_handle())?;
        assert!(PackagedRoot::create(&staging, OsStr::new("unsafe")).is_err());
        assert!(!staging.join("unsafe").exists());
        assert!(dacl.remove(&[unsafe_ace]));
        dacl.write(staging_target.file.as_raw_handle())?;
        let roots = [PackagedRoot::create(&staging, OsStr::new("work"))?];
        let child = roots[0].path().join("ambient.txt");
        fs::write(&child, b"fixture")?;
        let target = Pinned::open(&child, READ_CONTROL | WRITE_DAC)?;
        let mut dacl = Dacl::read(&target.file)?;
        dacl.add(&[ace(ALLOW, 0, READ, &broad)])?;
        dacl.write(target.file.as_raw_handle())?;
        let package = PackageSid::derive("Cairn.Lease.Refusal.Test")?;
        assert!(
            Lease::prepare_packaged(&state, &restriction_sid(), &package, &roots, &[], &[])
                .is_err()
        );
        assert!(!state.join(JOURNAL).exists());
        Ok(())
    }

    #[test]
    fn live_job_refuses_recovery_without_killing_fixture_or_removing_grants() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let state = temp.path().join("state");
        let root = temp.path().join("work");
        fs::create_dir(&state)?;
        fs::create_dir(&root)?;
        let account = restriction_sid();
        let lease = Lease::prepare(&state, &account, &[root.clone()], &[], &[])?;
        let nonce = job_nonce(&lease.journal.restriction)?;
        assert!(Job::create(nonce).is_err());
        let retained = Job::open(nonce)?;
        let fixture = Fixture::suspended()?;
        let process = fixture.0.as_raw_handle();
        checked(
            unsafe { AssignProcessToJobObject(lease.job_handle(), process) },
            (),
        )?;
        assert!(lease.settle().is_err());
        let error = Lease::recover(&state, &account).unwrap_err();
        assert!(error.to_string().contains("active processes"), "{error}");
        assert_eq!(unsafe { WaitForSingleObject(process, 0) }, WAIT_TIMEOUT);
        let target = Pinned::open(&root, READ_CONTROL)?;
        assert!(Dacl::read(&target.file)?.contains_sid(&account));
        assert!(state.join(JOURNAL).is_file());
        checked(unsafe { TerminateProcess(process, 1) }, ())?;
        assert_eq!(
            unsafe { WaitForSingleObject(process, 5_000) },
            WAIT_OBJECT_0
        );
        assert!(Lease::recover(&state, &account)?);
        assert!(!Dacl::read(&target.file)?.contains_sid(&account));
        assert!(!state.join(JOURNAL).exists());
        drop(retained);
        Ok(())
    }

    #[test]
    fn startup_inspection_does_not_take_a_lease() -> io::Result<()> {
        let state = tempfile::tempdir()?;
        inspect_startup_state(state.path())?;
        assert!(fs::read_dir(state.path())?.next().is_none());
        Ok(())
    }

    #[test]
    fn absent_or_unbound_job_preserves_acl_journal() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let state = temp.path().join("state");
        let root = temp.path().join("work");
        fs::create_dir(&state)?;
        fs::create_dir(&root)?;
        let account = restriction_sid();
        let lease = Lease::prepare(&state, &account, &[root.clone()], &[], &[])?;
        drop(lease);
        let journal = state.join(JOURNAL);
        let exact = fs::read(&journal)?;
        let startup = inspect_startup_state(&state).unwrap_err();
        assert!(startup.to_string().contains("keep the lease journal"));
        assert_eq!(fs::read(&journal)?, exact);
        let error = Lease::recover(&state, &account).unwrap_err();
        assert!(error.to_string().contains("absent"), "{error}");
        let mut value: serde_json::Value = serde_json::from_slice(&exact)?;
        value["job_name"] = job_recovery::name(Uuid::new_v4()).into();
        fs::write(&journal, serde_json::to_vec(&value)?)?;
        let error = Lease::recover(&state, &account).unwrap_err();
        assert!(error.to_string().contains("identity mismatch"), "{error}");
        value["version"] = 1.into();
        value.as_object_mut().unwrap().remove("job_name");
        fs::write(&journal, serde_json::to_vec(&value)?)?;
        assert!(Lease::recover(&state, &account).is_err());
        assert!(journal.is_file());
        let target = Pinned::open(&root, READ_CONTROL)?;
        assert!(Dacl::read(&target.file)?.contains_sid(&account));
        Ok(())
    }

    #[test]
    fn lease_serializes_then_recovers_without_rolling_back_unrelated_aces() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let state = temp.path().join("state");
        let root = temp.path().join("work");
        let protected = temp.path().join("protected.txt");
        fs::create_dir(&state)?;
        fs::create_dir(&root)?;
        fs::write(root.join("existing.txt"), b"work")?;
        fs::write(&protected, b"protected")?;

        let account = restriction_sid();
        let other = restriction_sid();
        let writable = [root.clone()];
        let denied = [protected];
        let idle = IdleLease::acquire(&state)?;
        assert!(Lease::prepare(&state, &account, &writable, &[], &denied).is_err());
        drop(idle);
        let lease = Lease::prepare(&state, &account, &writable, &[], &denied)?;
        assert!(IdleLease::acquire(&state).is_err());
        let restriction = lease.restricting_sids()[0].clone();
        assert!(Lease::prepare(&state, &account, &writable, &[], &denied).is_err());
        let retained = Job::open(job_nonce(&restriction)?)?;
        drop(lease);
        assert!(IdleLease::acquire(&state).is_err());
        assert!(Lease::prepare(&state, &account, &writable, &[], &denied).is_err());
        assert!(Lease::recover(&state, &other).is_err());

        let target = Pinned::open(&root, READ_CONTROL | WRITE_DAC)?;
        let unrelated = ace(ALLOW, 0, READ, &other);
        let mut acl = Dacl::read(&target.file)?;
        acl.add(std::slice::from_ref(&unrelated))?;
        acl.write(target.file.as_raw_handle())?;

        assert!(Lease::recover(&state, &account)?);
        drop(retained);
        assert!(!Lease::recover(&state, &account)?);
        drop(IdleLease::acquire(&state)?);
        let acl = Dacl::read(&target.file)?;
        assert!(acl.aces.contains(&unrelated));
        assert!(!acl.contains_sid(&account));
        assert!(!acl.contains_sid(&restriction));
        Lease::prepare(&state, &account, &writable, &[], &denied)?.settle()
    }

    #[test]
    fn lease_refuses_hard_links_before_journaling() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let state = temp.path().join("state");
        let root = temp.path().join("work");
        fs::create_dir(&state)?;
        fs::create_dir(&root)?;
        let outside = temp.path().join("outside.txt");
        fs::write(&outside, b"outside")?;
        fs::hard_link(&outside, root.join("alias.txt"))?;
        let account = restriction_sid();
        assert!(Lease::prepare(&state, &account, &[root], &[], &[]).is_err());
        assert!(!state.join(JOURNAL).exists());
        Ok(())
    }
}
