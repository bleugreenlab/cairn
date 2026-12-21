use std::ffi::{c_void, OsStr, OsString};
use std::fs::{File, OpenOptions};
use std::io;
use std::mem::{offset_of, size_of, MaybeUninit};
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::{Component, Path};
use std::ptr::{null, null_mut};

use windows_sys::Win32::Foundation::{LocalFree, HANDLE};
use windows_sys::Win32::Storage::FileSystem::{
    FileDispositionInfo, FileIdBothDirectoryInfo, FileIdBothDirectoryRestartInfo, FileIdInfo,
    GetFileInformationByHandleEx, GetVolumeInformationByHandleW, SetFileInformationByHandle,
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_DISPOSITION_INFO, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_OPEN_REPARSE_POINT, FILE_ID_BOTH_DIR_INFO, FILE_ID_INFO,
};

pub(super) type Dir = File;
pub(super) type Identity = (u64, [u8; 16]);

const LIST_DIRECTORY: u32 = 1;
const TRAVERSE: u32 = 0x20;
const READ_ATTRIBUTES: u32 = 0x80;
const DELETE: u32 = 0x10000;
const SYNCHRONIZE: u32 = 0x100000;
const SHARE_ALL: u32 = 7;
const FILE_OPEN: u32 = 1;
const FILE_CREATE: u32 = 2;
const DIRECTORY: u32 = 1;
const NON_DIRECTORY: u32 = 0x40;
const SYNCHRONOUS: u32 = 0x20;
const OPEN_REPARSE_POINT: u32 = 0x00200000;
const CASE_INSENSITIVE: u32 = 0x40;

#[repr(C)]
struct UnicodeString {
    length: u16,
    capacity: u16,
    buffer: *const u16,
}

#[repr(C)]
struct ObjectAttributes {
    length: u32,
    root: HANDLE,
    name: *const UnicodeString,
    attributes: u32,
    security_descriptor: *const c_void,
    security_qos: *const c_void,
}

#[repr(C)]
struct IoStatus {
    status_or_pointer: usize,
    information: usize,
}

#[repr(C)]
struct RenameInformation {
    replace: u32,
    root: HANDLE,
    length: u32,
    name: [u16; 1],
}

#[repr(C)]
struct Acl {
    revision: u8,
    reserved: u8,
    size: u16,
    ace_count: u16,
    reserved2: u16,
}

#[repr(C)]
struct AllowAce {
    kind: u8,
    flags: u8,
    size: u16,
    access: u32,
    sid_start: u32,
}

#[repr(C)]
struct TokenUser {
    sid: *mut c_void,
    attributes: u32,
}

#[link(name = "ntdll")]
extern "system" {
    fn NtCreateFile(
        file: *mut HANDLE,
        access: u32,
        attributes: *const ObjectAttributes,
        status: *mut IoStatus,
        allocation_size: *const i64,
        file_attributes: u32,
        sharing: u32,
        disposition: u32,
        options: u32,
        ea: *const c_void,
        ea_len: u32,
    ) -> i32;
    fn NtSetInformationFile(
        file: HANDLE,
        status: *mut IoStatus,
        data: *const c_void,
        size: u32,
        class: i32,
    ) -> i32;
    fn RtlNtStatusToDosError(status: i32) -> u32;
}

#[link(name = "kernel32")]
extern "system" {
    fn GetCurrentProcess() -> HANDLE;
}

#[link(name = "advapi32")]
extern "system" {
    fn OpenProcessToken(process: HANDLE, access: u32, token: *mut HANDLE) -> i32;
    fn GetTokenInformation(
        token: HANDLE,
        class: i32,
        output: *mut c_void,
        size: u32,
        needed: *mut u32,
    ) -> i32;
    fn GetSecurityInfo(
        handle: HANDLE,
        object_type: i32,
        requested: u32,
        owner: *mut *mut c_void,
        group: *mut *mut c_void,
        dacl: *mut *const Acl,
        sacl: *mut *const Acl,
        descriptor: *mut *mut c_void,
    ) -> u32;
    fn GetSecurityDescriptorControl(
        descriptor: *const c_void,
        control: *mut u16,
        revision: *mut u32,
    ) -> i32;
    fn GetAce(acl: *const Acl, index: u32, ace: *mut *const AllowAce) -> i32;
    fn EqualSid(first: *const c_void, second: *const c_void) -> i32;
    fn ConvertSidToStringSidW(sid: *mut c_void, output: *mut *mut u16) -> i32;
    fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
        input: *const u16,
        revision: u32,
        descriptor: *mut *mut c_void,
        size: *mut u32,
    ) -> i32;
}

struct LocalAllocation(*mut c_void);

impl Drop for LocalAllocation {
    fn drop(&mut self) {
        unsafe { LocalFree(self.0) };
    }
}

fn nt_result(status: i32) -> io::Result<()> {
    if status >= 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(
            unsafe { RtlNtStatusToDosError(status) } as i32,
        ))
    }
}

fn component(name: &OsStr) -> io::Result<Vec<u16>> {
    let units: Vec<_> = name.encode_wide().collect();
    if units.is_empty()
        || units.len() > 255
        || units.last().is_some_and(|c| *c == 32 || *c == 46)
        || units
            .iter()
            .any(|c| *c < 32 || [34, 42, 47, 58, 60, 62, 63, 92, 124].contains(c))
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(units)
}

fn relative(
    dir: &Dir,
    name: &OsStr,
    access: u32,
    disposition: u32,
    options: u32,
    descriptor: Option<&LocalAllocation>,
) -> io::Result<File> {
    let units = component(name)?;
    let len = (units.len() * size_of::<u16>()) as u16;
    let name = UnicodeString {
        length: len,
        capacity: len,
        buffer: units.as_ptr(),
    };
    let attr = ObjectAttributes {
        length: size_of::<ObjectAttributes>() as u32,
        root: dir.as_raw_handle(),
        name: &name,
        attributes: CASE_INSENSITIVE,
        security_descriptor: descriptor.map_or(null(), |d| d.0),
        security_qos: null(),
    };
    let mut out = null_mut();
    let mut status = MaybeUninit::<IoStatus>::uninit();
    let code = unsafe {
        NtCreateFile(
            &mut out,
            access | SYNCHRONIZE,
            &attr,
            status.as_mut_ptr(),
            null(),
            0,
            SHARE_ALL,
            disposition,
            options | SYNCHRONOUS | OPEN_REPARSE_POINT,
            null(),
            0,
        )
    };
    nt_result(code)?;
    Ok(unsafe { File::from_raw_handle(out) })
}

fn non_reparse(file: &File, is_dir: bool) -> io::Result<()> {
    let metadata = file.metadata()?;
    if metadata.is_dir() != is_dir || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

pub(super) fn identity(dir: &Dir) -> io::Result<Identity> {
    let mut info = MaybeUninit::<FILE_ID_INFO>::uninit();
    if unsafe {
        GetFileInformationByHandleEx(
            dir.as_raw_handle(),
            FileIdInfo,
            info.as_mut_ptr().cast(),
            size_of::<FILE_ID_INFO>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let info = unsafe { info.assume_init() };
    Ok((info.VolumeSerialNumber, info.FileId.Identifier))
}

pub(super) fn directory(dir: &Dir, name: &OsStr) -> io::Result<Dir> {
    let child = relative(
        dir,
        name,
        LIST_DIRECTORY | TRAVERSE | READ_ATTRIBUTES,
        FILE_OPEN,
        DIRECTORY,
        None,
    )?;
    non_reparse(&child, true)?;
    Ok(child)
}

pub(super) fn open_absolute(path: &Path) -> io::Result<Dir> {
    let mut components = path.components();
    let (Some(Component::Prefix(prefix)), Some(Component::RootDir)) =
        (components.next(), components.next())
    else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    let mut root = OsString::from(prefix.as_os_str());
    root.push("\\");
    let mut dir = OpenOptions::new()
        .access_mode(LIST_DIRECTORY | TRAVERSE | READ_ATTRIBUTES)
        .share_mode(SHARE_ALL)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(Path::new(&root))?;
    non_reparse(&dir, true)?;
    for item in components {
        let Component::Normal(name) = item else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        dir = directory(&dir, name)?;
    }
    Ok(dir)
}

pub(super) fn unoccupied(dir: &Dir, name: &OsStr) -> bool {
    matches!(relative(dir, name, READ_ATTRIBUTES, FILE_OPEN, 0, None), Err(e) if e.kind() == io::ErrorKind::NotFound)
}

fn owner_sid() -> io::Result<String> {
    let mut token = null_mut();
    if unsafe { OpenProcessToken(GetCurrentProcess(), 8, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let token = unsafe { std::os::windows::io::OwnedHandle::from_raw_handle(token) };
    let mut needed = 0;
    unsafe { GetTokenInformation(token.as_raw_handle(), 1, null_mut(), 0, &mut needed) };
    if needed < size_of::<TokenUser>() as u32 {
        return Err(io::Error::last_os_error());
    }
    let mut buffer = vec![0usize; (needed as usize).div_ceil(size_of::<usize>())];
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            1,
            buffer.as_mut_ptr().cast(),
            needed,
            &mut needed,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let sid = unsafe { (*buffer.as_ptr().cast::<TokenUser>()).sid };
    sid_string(sid)
}

fn sid_string(sid: *mut c_void) -> io::Result<String> {
    let mut text = null_mut();
    if unsafe { ConvertSidToStringSidW(sid, &mut text) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let _keep = LocalAllocation(text.cast());
    let length = unsafe {
        (0..)
            .find(|&index| *text.add(index) == 0)
            .expect("NUL-terminated SID")
    };
    Ok(String::from_utf16_lossy(unsafe {
        std::slice::from_raw_parts(text, length)
    }))
}

fn private_access(sid: &str) -> io::Result<LocalAllocation> {
    let sddl = format!("O:{sid}D:P(A;OICI;FA;;;{sid})");
    let wide: Vec<_> = sddl.encode_utf16().chain(Some(0)).collect();
    let mut descriptor = null_mut();
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            wide.as_ptr(),
            1,
            &mut descriptor,
            null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(LocalAllocation(descriptor))
}

pub(super) fn private_dir(dir: &Dir, name: &OsStr) -> io::Result<Dir> {
    let mut flags = 0;
    if unsafe {
        GetVolumeInformationByHandleW(
            dir.as_raw_handle(),
            null_mut(),
            0,
            null_mut(),
            null_mut(),
            &mut flags,
            null_mut(),
            0,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    const FILE_PERSISTENT_ACLS: u32 = 8;
    if flags & FILE_PERSISTENT_ACLS == 0 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    const READ_CONTROL: u32 = 0x20000;
    let owner = owner_sid()?;
    let child = relative(
        dir,
        name,
        LIST_DIRECTORY | TRAVERSE | READ_ATTRIBUTES | DELETE | READ_CONTROL,
        FILE_CREATE,
        DIRECTORY,
        Some(&private_access(&owner)?),
    )?;
    if let Err(error) = verify_private(&child, &owner) {
        let _ = delete(&child);
        return Err(error);
    }
    Ok(child)
}

fn verify_private(dir: &Dir, owner_sid: &str) -> io::Result<()> {
    let mut owner = null_mut();
    let mut dacl = null();
    let mut descriptor = null_mut();
    const SE_FILE_OBJECT: i32 = 1;
    const OWNER_AND_DACL: u32 = 0x5;
    let result = unsafe {
        GetSecurityInfo(
            dir.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_AND_DACL,
            &mut owner,
            null_mut(),
            &mut dacl,
            null_mut(),
            &mut descriptor,
        )
    };
    if result != 0 {
        return Err(io::Error::from_raw_os_error(result as i32));
    }
    let descriptor = LocalAllocation(descriptor);
    let mut control = 0;
    let mut revision = 0;
    const SE_DACL_PROTECTED: u16 = 0x1000;
    if unsafe { GetSecurityDescriptorControl(descriptor.0, &mut control, &mut revision) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if dacl.is_null()
        || owner.is_null()
        || control & SE_DACL_PROTECTED == 0
        || unsafe { (*dacl).ace_count } != 1
        || sid_string(owner)? != owner_sid
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let mut ace = null();
    if unsafe { GetAce(dacl, 0, &mut ace) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe {
        (*ace).kind != 0
            || (*ace).flags & 3 != 3
            || EqualSid(owner, std::ptr::addr_of!((*ace).sid_start).cast()) == 0
    } {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

pub(super) fn new_file(dir: &Dir, name: &OsStr) -> io::Result<File> {
    relative(dir, name, 0x40000000, FILE_CREATE, NON_DIRECTORY, None)
}

pub(super) fn open_input(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    non_reparse(&file, false)?;
    Ok(file)
}

fn entries(dir: &Dir) -> io::Result<Vec<OsString>> {
    let mut buffer = vec![0u64; 8192];
    let mut all = Vec::new();
    let capacity = buffer.len() * size_of::<u64>();
    let mut class = FileIdBothDirectoryRestartInfo;
    loop {
        if unsafe {
            GetFileInformationByHandleEx(
                dir.as_raw_handle(),
                class,
                buffer.as_mut_ptr().cast(),
                capacity as u32,
            )
        } == 0
        {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(18) {
                return Ok(all);
            }
            return Err(error);
        }
        class = FileIdBothDirectoryInfo;
        let raw = buffer.as_ptr().cast::<u8>();
        let mut pos = 0;
        let name_offset = offset_of!(FILE_ID_BOTH_DIR_INFO, FileName);
        loop {
            if pos + size_of::<FILE_ID_BOTH_DIR_INFO>() > capacity || pos % size_of::<u64>() != 0 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let entry = unsafe { &*raw.add(pos).cast::<FILE_ID_BOTH_DIR_INFO>() };
            let len = entry.FileNameLength as usize;
            if len % 2 != 0 || pos + name_offset + len > capacity {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let wide = unsafe {
                std::slice::from_raw_parts(raw.add(pos + name_offset).cast::<u16>(), len / 2)
            };
            if !matches!(wide, [46] | [46, 46]) {
                all.push(OsString::from_wide(wide));
            }
            if entry.NextEntryOffset == 0 {
                break;
            }
            pos += entry.NextEntryOffset as usize;
        }
    }
}

pub(super) fn is_empty(dir: &Dir) -> io::Result<bool> {
    Ok(entries(dir)?.is_empty())
}

fn delete(file: &File) -> io::Result<()> {
    let info = FILE_DISPOSITION_INFO { DeleteFile: 1 };
    if unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfo,
            (&info as *const FILE_DISPOSITION_INFO).cast(),
            size_of::<FILE_DISPOSITION_INFO>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(super) fn empty(dir: &Dir) -> io::Result<()> {
    for name in entries(dir)? {
        let file = relative(
            dir,
            &name,
            LIST_DIRECTORY | READ_ATTRIBUTES | DELETE,
            FILE_OPEN,
            0,
            None,
        )?;
        let metadata = file.metadata()?;
        if metadata.is_dir() && metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0 {
            empty(&file)?;
        }
        delete(&file)?;
    }
    Ok(())
}

pub(super) fn remove_when_current(_parent: &Dir, _name: &OsStr, dir: &Dir, _id: Identity) {
    let _ = delete(dir);
}

pub(super) fn rename_exclusive(from: &Dir, to: &Dir, name: &OsStr) -> io::Result<()> {
    let payload = relative(
        from,
        OsStr::new("payload"),
        DELETE | READ_ATTRIBUTES,
        FILE_OPEN,
        DIRECTORY,
        None,
    )?;
    non_reparse(&payload, true)?;
    let name = component(name)?;
    let length = name.len() * size_of::<u16>();
    let size = size_of::<RenameInformation>().max(offset_of!(RenameInformation, name) + length);
    let mut buffer = vec![0usize; size.div_ceil(size_of::<usize>())];
    let info = buffer.as_mut_ptr().cast::<RenameInformation>();
    unsafe {
        (*info).root = to.as_raw_handle();
        (*info).length = length as u32;
        std::ptr::copy_nonoverlapping(
            name.as_ptr(),
            std::ptr::addr_of_mut!((*info).name).cast::<u16>(),
            name.len(),
        );
    }
    let mut status = MaybeUninit::<IoStatus>::uninit();
    const FILE_RENAME_INFORMATION: i32 = 10;
    nt_result(unsafe {
        NtSetInformationFile(
            payload.as_raw_handle(),
            status.as_mut_ptr(),
            info.cast(),
            size as u32,
            FILE_RENAME_INFORMATION,
        )
    })
}
