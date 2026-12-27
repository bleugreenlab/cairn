use std::collections::BTreeSet;
use std::ffi::c_void;
use std::fs::File;
use std::io::{self, Read, Write};
use std::mem::{size_of, zeroed};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::{Component, Path, PathBuf, Prefix};
use std::ptr::{null, null_mut};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::lease::DRIVE_FIXED;
use super::profile::PackageSid;

use windows_sys::Win32::Foundation::{LocalFree, ERROR_INSUFFICIENT_BUFFER, INVALID_HANDLE_VALUE};
use windows_sys::Win32::NetworkManagement::NetManagement::*;
use windows_sys::Win32::Security::Authentication::Identity::*;
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
    ConvertStringSidToSidW, GetSecurityInfo, SDDL_REVISION_1, SE_FILE_OBJECT,
};
use windows_sys::Win32::Security::Cryptography::{
    BCryptGenRandom, CryptProtectData, CryptUnprotectData, BCRYPT_USE_SYSTEM_PREFERRED_RNG,
    CRYPTPROTECT_LOCAL_MACHINE, CRYPTPROTECT_UI_FORBIDDEN, CRYPT_INTEGER_BLOB,
};
use windows_sys::Win32::Security::*;
use windows_sys::Win32::Storage::FileSystem::*;

const ACCOUNT: &str = "CairnSandbox";
const ACCOUNT_FLAGS: u32 = UF_SCRIPT | UF_NORMAL_ACCOUNT | UF_DONT_EXPIRE_PASSWD | UF_NOT_DELEGATED;
const RIGHTS: &[&str] = &[
    "SeInteractiveLogonRight",
    "SeDenyBatchLogonRight",
    "SeDenyNetworkLogonRight",
    "SeDenyRemoteInteractiveLogonRight",
    "SeDenyServiceLogonRight",
];
const SECRET_WORDS: usize = 69;
const MAX_BLOB: usize = 8192;
const PROFILE_RECEIPT: &str = "profile-created.v1";
const PROVISION_FILE: &str = "provision.json";
const PROVISION_VERSION: u32 = 1;
const MAX_PROVISION_BYTES: usize = 1024;
const READ_CONTROL_MASK: u32 = 0x0002_0000;
const ADMINISTRATORS: &str = "S-1-5-32-544";
const USERS: &str = "S-1-5-32-545";

pub struct Setup {
    pub account: Vec<u16>,
    pub password: Password,
    pub sid: Vec<u8>,
    pub lease_path: PathBuf,
    _directories: Vec<File>,
}

pub struct Password(Box<[u16; SECRET_WORDS]>);

impl Password {
    pub(super) fn as_ptr(&self) -> *const u16 {
        self.0.as_ptr()
    }

    fn generate() -> io::Result<Self> {
        let mut random = Wipe([0; 32]);
        nt_result(unsafe {
            BCryptGenRandom(
                null_mut(),
                random.0.as_mut_ptr(),
                random.0.len() as u32,
                BCRYPT_USE_SYSTEM_PREFERRED_RNG,
            )
        })?;
        let mut password = Self(Box::new([0; SECRET_WORDS]));
        password.0[..4].copy_from_slice(&[b'C' as u16, b'a' as u16, b'7' as u16, b'!' as u16]);
        for (index, byte) in random.0.iter().enumerate() {
            let hex = b"0123456789abcdef";
            password.0[4 + 2 * index] = hex[(byte >> 4) as usize] as u16;
            password.0[5 + 2 * index] = hex[(byte & 15) as usize] as u16;
        }
        Ok(password)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != SECRET_WORDS * 2 {
            return Err(invalid("invalid Windows sandbox password length"));
        }
        let mut password = Self(Box::new([0; SECRET_WORDS]));
        for (slot, pair) in password.0.iter_mut().zip(bytes.chunks_exact(2)) {
            *slot = u16::from_le_bytes([pair[0], pair[1]]);
        }
        if password.0[SECRET_WORDS - 1] != 0 || password.0[..SECRET_WORDS - 1].contains(&0) {
            return Err(invalid("invalid Windows sandbox password termination"));
        }
        Ok(password)
    }
}

fn wipe<T: Copy + Default>(values: &mut [T]) {
    for value in values {
        unsafe { std::ptr::write_volatile(value, T::default()) };
    }
}

struct Wipe<const N: usize>([u8; N]);

impl<const N: usize> Drop for Wipe<N> {
    fn drop(&mut self) {
        wipe(&mut self.0);
    }
}

impl Drop for Password {
    fn drop(&mut self) {
        wipe(self.0.as_mut_slice());
    }
}

struct LocalAllocation(*mut c_void);

impl Drop for LocalAllocation {
    fn drop(&mut self) {
        unsafe { LocalFree(self.0) };
    }
}

struct NetAllocation(*mut u8);

impl Drop for NetAllocation {
    fn drop(&mut self) {
        unsafe { NetApiBufferFree(self.0.cast()) };
    }
}

struct Policy(LSA_HANDLE);

impl Drop for Policy {
    fn drop(&mut self) {
        unsafe { LsaClose(self.0) };
    }
}

struct PolicyAllocation(*mut c_void);

impl Drop for PolicyAllocation {
    fn drop(&mut self) {
        unsafe { LsaFreeMemory(self.0) };
    }
}

struct DpapiOutput {
    blob: CRYPT_INTEGER_BLOB,
    plaintext: bool,
}

impl DpapiOutput {
    fn bytes(&self) -> &[u8] {
        if self.blob.cbData == 0 {
            return &[];
        }
        unsafe { std::slice::from_raw_parts(self.blob.pbData, self.blob.cbData as usize) }
    }
}

impl Drop for DpapiOutput {
    fn drop(&mut self) {
        if !self.blob.pbData.is_null() {
            if self.plaintext {
                wipe(unsafe {
                    std::slice::from_raw_parts_mut(self.blob.pbData, self.blob.cbData as usize)
                });
            }
            unsafe { LocalFree(self.blob.pbData.cast()) };
        }
    }
}

fn protect(password: &Password, sid: &[u8]) -> io::Result<DpapiOutput> {
    let input = CRYPT_INTEGER_BLOB {
        cbData: (SECRET_WORDS * 2) as u32,
        pbData: password.as_ptr().cast_mut().cast(),
    };
    let entropy = blob(sid);
    let mut output = DpapiOutput {
        blob: unsafe { zeroed() },
        plaintext: false,
    };
    // WHY: Elevated setup and the scheduled executor run under different accounts; the protected DACL, not machine-scoped DPAPI, restricts which local users can obtain the blob.
    win_bool(unsafe {
        CryptProtectData(
            &input,
            null(),
            &entropy,
            null_mut(),
            null(),
            CRYPTPROTECT_LOCAL_MACHINE | CRYPTPROTECT_UI_FORBIDDEN,
            &mut output.blob,
        )
    })?;
    if output.bytes().is_empty() || output.bytes().len() > MAX_BLOB {
        return Err(invalid("unexpected Windows sandbox credential blob length"));
    }
    Ok(output)
}

fn unprotect(ciphertext: &[u8], sid: &[u8]) -> io::Result<Password> {
    let mut output = DpapiOutput {
        blob: unsafe { zeroed() },
        plaintext: true,
    };
    win_bool(unsafe {
        CryptUnprotectData(
            &blob(ciphertext),
            null_mut(),
            &blob(sid),
            null_mut(),
            null(),
            CRYPTPROTECT_UI_FORBIDDEN,
            &mut output.blob,
        )
    })?;
    Password::decode(output.bytes())
}

fn blob(bytes: &[u8]) -> CRYPT_INTEGER_BLOB {
    CRYPT_INTEGER_BLOB {
        cbData: bytes.len() as u32,
        pbData: bytes.as_ptr().cast_mut(),
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn win_status(status: u32) -> io::Result<()> {
    if status == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(status as i32))
    }
}

fn win_bool(success: i32) -> io::Result<()> {
    if success != 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn nt_result(status: i32) -> io::Result<()> {
    if status == 0 {
        Ok(())
    } else {
        win_status(unsafe { LsaNtStatusToWinError(status) })
    }
}

fn wide(value: &str) -> Vec<u16> {
    value.encode_utf16().chain([0]).collect()
}

fn path_wide(path: &Path) -> Vec<u16> {
    path.as_os_str().encode_wide().chain([0]).collect()
}

fn sid_from_string(value: &str) -> io::Result<LocalAllocation> {
    if value.contains('\0') {
        return Err(invalid("Windows SID contains a NUL"));
    }
    let mut sid = null_mut();
    win_bool(unsafe { ConvertStringSidToSidW(wide(value).as_ptr(), &mut sid) })?;
    Ok(LocalAllocation(sid))
}

fn executor_sid(value: &str) -> io::Result<(LocalAllocation, String)> {
    let sid = sid_from_string(value)?;
    if lookup_sid(&sid)?.1 != SidTypeUser {
        return Err(invalid("Windows sandbox executor SID must identify a user"));
    }
    let canonical = sid_string(sid.0)?;
    Ok((sid, canonical))
}

fn sid_string(sid: PSID) -> io::Result<String> {
    let mut name = null_mut();
    win_bool(unsafe { ConvertSidToStringSidW(sid, &mut name) })?;
    let _name = LocalAllocation(name.cast());
    let length = (0..)
        .take_while(|offset| unsafe { *name.add(*offset) != 0 })
        .count();
    String::from_utf16(unsafe { std::slice::from_raw_parts(name, length) })
        .map_err(|_| invalid("Windows returned a malformed SID string"))
}

fn lookup_sid(sid: &LocalAllocation) -> io::Result<(Vec<u16>, SID_NAME_USE)> {
    let mut name_len = 0;
    let mut domain_len = 0;
    let mut kind = 0;
    let result = unsafe {
        LookupAccountSidW(
            null(),
            sid.0,
            null_mut(),
            &mut name_len,
            null_mut(),
            &mut domain_len,
            &mut kind,
        )
    };
    if result != 0
        || io::Error::last_os_error().raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32)
    {
        return Err(invalid("could not resolve Windows account SID"));
    }
    let mut name = vec![0; name_len as usize];
    let mut domain = vec![0; domain_len as usize];
    win_bool(unsafe {
        LookupAccountSidW(
            null(),
            sid.0,
            name.as_mut_ptr(),
            &mut name_len,
            domain.as_mut_ptr(),
            &mut domain_len,
            &mut kind,
        )
    })?;
    name.truncate(
        name.iter()
            .position(|&unit| unit == 0)
            .unwrap_or(name_len as usize),
    );
    Ok((name, kind))
}

fn account_info(account: &[u16], disabled: bool) -> io::Result<Vec<u8>> {
    let mut buffer = null_mut();
    win_status(unsafe { NetUserGetInfo(null(), account.as_ptr(), 4, &mut buffer) })?;
    let _buffer = NetAllocation(buffer);
    let info = unsafe { &*buffer.cast::<USER_INFO_4>() };
    let required = ACCOUNT_FLAGS | if disabled { UF_ACCOUNTDISABLE } else { 0 };
    let forbidden = UF_PASSWD_NOTREQD
        | UF_LOCKOUT
        | UF_PASSWORD_EXPIRED
        | UF_ENCRYPTED_TEXT_PASSWORD_ALLOWED
        | UF_TRUSTED_FOR_DELEGATION
        | UF_TRUSTED_TO_AUTHENTICATE_FOR_DELEGATION
        | if disabled { 0 } else { UF_ACCOUNTDISABLE };
    if info.usri4_user_sid.is_null()
        || info.usri4_priv != USER_PRIV_USER
        || info.usri4_flags & required != required
        || info.usri4_flags & forbidden != 0
        || info.usri4_password_expired != 0
        || unsafe { IsValidSid(info.usri4_user_sid) } == 0
    {
        return Err(invalid(
            "Windows sandbox account flags or privilege level drifted",
        ));
    }
    let sid = unsafe {
        std::slice::from_raw_parts(
            info.usri4_user_sid.cast(),
            GetLengthSid(info.usri4_user_sid) as usize,
        )
    }
    .to_vec();
    verify_groups(account)?;
    Ok(sid)
}

fn verify_groups(account: &[u16]) -> io::Result<()> {
    let mut buffer = null_mut();
    let mut count = 0;
    let mut total = 0;
    let result = unsafe {
        NetUserGetLocalGroups(
            null(),
            account.as_ptr(),
            0,
            LG_INCLUDE_INDIRECT,
            &mut buffer,
            MAX_PREFERRED_LENGTH,
            &mut count,
            &mut total,
        )
    };
    let _buffer = NetAllocation(buffer);
    win_status(result)?;
    if total == 0 && count == 0 {
        return Ok(());
    }
    if total != 1 || count != 1 {
        return Err(invalid(
            "Windows sandbox account is in unexpected local groups",
        ));
    }
    let (users, _) = lookup_sid(&sid_from_string(USERS)?)?;
    let name = unsafe { (*buffer.cast::<LOCALGROUP_USERS_INFO_0>()).lgrui0_name };
    if name.is_null() {
        return Err(invalid(
            "Windows returned no name for the sandbox account group",
        ));
    }
    let matches = users
        .into_iter()
        .chain([0])
        .enumerate()
        .all(|(index, unit)| unsafe { *name.add(index) } == unit);
    if matches {
        Ok(())
    } else {
        Err(invalid(
            "Windows sandbox account is not limited to the local Users group",
        ))
    }
}

fn policy(access: i32) -> io::Result<Policy> {
    let mut handle = 0;
    let mut attributes: LSA_OBJECT_ATTRIBUTES = unsafe { zeroed() };
    attributes.Length = size_of::<LSA_OBJECT_ATTRIBUTES>() as u32;
    nt_result(unsafe { LsaOpenPolicy(null(), &attributes, access as u32, &mut handle) })?;
    Ok(Policy(handle))
}

fn install_rights(sid: &[u8]) -> io::Result<()> {
    let policy = policy(POLICY_LOOKUP_NAMES | POLICY_CREATE_ACCOUNT)?;
    let mut buffers: Vec<_> = RIGHTS.iter().map(|right| wide(right)).collect();
    let rights: Vec<_> = buffers
        .iter_mut()
        .map(|right| LSA_UNICODE_STRING {
            Length: ((right.len() - 1) * 2) as u16,
            MaximumLength: (right.len() * 2) as u16,
            Buffer: right.as_mut_ptr(),
        })
        .collect();
    nt_result(unsafe {
        LsaAddAccountRights(
            policy.0,
            sid.as_ptr().cast_mut().cast(),
            rights.as_ptr(),
            rights.len() as u32,
        )
    })
}

fn verify_rights(sid: &[u8]) -> io::Result<()> {
    let policy = policy(POLICY_LOOKUP_NAMES)?;
    let mut rights = null_mut();
    let mut count = 0;
    nt_result(unsafe {
        LsaEnumerateAccountRights(
            policy.0,
            sid.as_ptr().cast_mut().cast(),
            &mut rights,
            &mut count,
        )
    })?;
    let _rights = PolicyAllocation(rights.cast());
    if count as usize != RIGHTS.len() {
        return Err(invalid("Windows sandbox account logon rights drifted"));
    }
    let mut actual = BTreeSet::new();
    for right in unsafe { std::slice::from_raw_parts(rights, count as usize) } {
        let value =
            unsafe { std::slice::from_raw_parts(right.Buffer, (right.Length / 2) as usize) };
        actual.insert(value);
    }
    if !RIGHTS
        .iter()
        .all(|right| actual.contains(right.encode_utf16().collect::<Vec<_>>().as_slice()))
    {
        return Err(invalid("Windows sandbox account logon rights drifted"));
    }
    Ok(())
}

pub(super) fn require_local_admin() -> io::Result<()> {
    let admin = sid_from_string(ADMINISTRATORS)?;
    let mut elevated = 0;
    win_bool(unsafe { CheckTokenMembership(null_mut(), admin.0, &mut elevated) })?;
    if elevated == 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Windows sandbox provisioning requires an elevated administrator",
        ));
    }
    let mut buffer = null_mut();
    win_status(unsafe { NetServerGetInfo(null(), 101, &mut buffer) })?;
    let _buffer = NetAllocation(buffer);
    let info = unsafe { &*buffer.cast::<SERVER_INFO_101>() };
    if info.sv101_type & (SV_TYPE_DOMAIN_CTRL | SV_TYPE_DOMAIN_BAKCTRL) != 0 {
        return Err(invalid(
            "Windows sandbox provisioning is not supported on domain controllers",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Object<'a> {
    Root,
    Credential(&'a str),
    Provision,
    Lease,
}

impl Object<'_> {
    fn descriptor(self, executor: &str) -> io::Result<LocalAllocation> {
        let (admin, executor_access) = match self {
            Self::Root => ("(A;;FA;;;BA)", format!("(A;;FRFX;;;{executor})")),
            Self::Provision => ("(A;;FA;;;BA)", format!("(A;;FR;;;{executor})")),
            Self::Credential(account) => {
                return security_descriptor(&format!(
                    "O:BAD:P(D;;FA;;;{account})(A;;0x1f0116;;;BA)(A;;FR;;;{executor})"
                ));
            }
            Self::Lease => (
                "(A;OICI;FA;;;BA)",
                format!("(A;;FRFWFX;;;{executor})(A;OICIIO;0x1301bf;;;{executor})"),
            ),
        };
        security_descriptor(&format!("O:BAD:P{admin}{executor_access}"))
    }
}

fn security_descriptor(sddl: &str) -> io::Result<LocalAllocation> {
    let sddl = wide(sddl);
    let mut descriptor = null_mut();
    win_bool(unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        )
    })?;
    Ok(LocalAllocation(descriptor))
}

fn attributes(descriptor: &LocalAllocation) -> SECURITY_ATTRIBUTES {
    SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0,
        bInheritHandle: 0,
    }
}

fn descriptor_dacl(descriptor: &LocalAllocation) -> io::Result<*mut ACL> {
    let mut dacl = null_mut();
    let mut present = 0;
    let mut defaulted = 0;
    win_bool(unsafe {
        GetSecurityDescriptorDacl(descriptor.0, &mut present, &mut dacl, &mut defaulted)
    })?;
    if present == 0 || dacl.is_null() {
        return Err(invalid("Windows sandbox store object has no DACL"));
    }
    let mut control = 0;
    let mut revision = 0;
    win_bool(unsafe { GetSecurityDescriptorControl(descriptor.0, &mut control, &mut revision) })?;
    if control & SE_DACL_PROTECTED == 0 {
        return Err(invalid("Windows sandbox store object inherits its DACL"));
    }
    Ok(dacl)
}

fn verify_descriptor(file: &File, expected: &LocalAllocation) -> io::Result<()> {
    let mut owner = null_mut();
    let mut actual = null_mut();
    win_status(unsafe {
        GetSecurityInfo(
            file.as_raw_handle().cast(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            null_mut(),
            null_mut(),
            &mut actual,
        )
    })?;
    let actual = LocalAllocation(actual);
    let mut expected_owner = null_mut();
    let mut defaulted = 0;
    win_bool(unsafe {
        GetSecurityDescriptorOwner(expected.0, &mut expected_owner, &mut defaulted)
    })?;
    if owner.is_null()
        || expected_owner.is_null()
        || unsafe { EqualSid(owner, expected_owner) } == 0
    {
        return Err(invalid(
            "Windows sandbox store object has an unexpected owner",
        ));
    }
    let actual = descriptor_dacl(&actual)?;
    let expected = descriptor_dacl(expected)?;
    let count = unsafe { (*expected).AceCount };
    if unsafe { (*actual).AceCount } != count {
        return Err(invalid("Windows sandbox store object has unexpected ACEs"));
    }
    for index in 0..u32::from(count) {
        let mut actual_ace = null_mut();
        let mut expected_ace = null_mut();
        win_bool(unsafe { GetAce(actual, index, &mut actual_ace) })?;
        win_bool(unsafe { GetAce(expected, index, &mut expected_ace) })?;
        let actual_size = unsafe { (*actual_ace.cast::<ACE_HEADER>()).AceSize };
        let expected_size = unsafe { (*expected_ace.cast::<ACE_HEADER>()).AceSize };
        if actual_size != expected_size
            || unsafe {
                std::slice::from_raw_parts(actual_ace.cast::<u8>(), actual_size as usize)
                    != std::slice::from_raw_parts(expected_ace.cast::<u8>(), expected_size as usize)
            }
        {
            return Err(invalid("Windows sandbox store object has unexpected ACEs"));
        }
    }
    Ok(())
}

fn open_object(
    path: &Path,
    directory: bool,
    access: u32,
    create: Option<&LocalAllocation>,
) -> io::Result<File> {
    open_object_shared(
        path,
        directory,
        access,
        create,
        FILE_SHARE_READ | FILE_SHARE_WRITE,
    )
}

fn open_object_shared(
    path: &Path,
    directory: bool,
    access: u32,
    create: Option<&LocalAllocation>,
    share: u32,
) -> io::Result<File> {
    let security = create.map(attributes);
    let handle = unsafe {
        CreateFileW(
            path_wide(path).as_ptr(),
            access,
            share,
            security.as_ref().map_or(null(), std::ptr::from_ref),
            if create.is_none() {
                OPEN_EXISTING
            } else {
                CREATE_NEW
            },
            FILE_FLAG_OPEN_REPARSE_POINT
                | if directory {
                    FILE_FLAG_BACKUP_SEMANTICS
                } else {
                    FILE_ATTRIBUTE_NORMAL
                },
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let file = unsafe { File::from_raw_handle(handle.cast()) };
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { zeroed() };
    win_bool(unsafe { GetFileInformationByHandle(handle, &mut info) })?;
    if (info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0) != directory
        || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || (!directory && info.nNumberOfLinks != 1)
    {
        return Err(invalid(
            "Windows sandbox store has a reparse point, hard link, or unexpected object type",
        ));
    }
    Ok(file)
}

fn local_path(path: &Path) -> io::Result<()> {
    let mut components = path.components();
    let drive = matches!(components.next(), Some(Component::Prefix(prefix)) if matches!(prefix.kind(), Prefix::Disk(_)));
    if !drive || !matches!(components.next(), Some(Component::RootDir)) {
        return Err(invalid(
            "Windows sandbox store requires an absolute local drive path",
        ));
    }
    let mut count = 0;
    for component in components {
        let Component::Normal(name) = component else {
            return Err(invalid(
                "Windows sandbox store path contains a relative component",
            ));
        };
        let units: Vec<_> = name.encode_wide().collect();
        if units.iter().any(|&unit| matches!(unit, 0 | 58)) || matches!(units.last(), Some(32 | 46))
        {
            return Err(invalid(
                "Windows sandbox store path contains an ambiguous component",
            ));
        }
        count += 1;
    }
    if count == 0 {
        return Err(invalid("Windows sandbox store must not be a drive root"));
    }
    Ok(())
}

fn pin_ancestors(root: &Path) -> io::Result<Vec<File>> {
    local_path(root)?;
    let mut paths: Vec<_> = root.ancestors().skip(1).collect();
    paths.reverse();
    let drive = path_wide(paths[0]);
    if unsafe { GetDriveTypeW(drive.as_ptr()) } != DRIVE_FIXED {
        return Err(invalid(
            "Windows sandbox store requires a fixed local drive",
        ));
    }
    paths
        .into_iter()
        .map(|path| open_object(path, true, FILE_READ_ATTRIBUTES, None))
        .collect()
}

fn open_directory(path: &Path, descriptor: &LocalAllocation, create: bool) -> io::Result<File> {
    if create {
        win_bool(unsafe { CreateDirectoryW(path_wide(path).as_ptr(), &attributes(descriptor)) })?;
    }
    let directory = open_object(path, true, FILE_READ_ATTRIBUTES | READ_CONTROL_MASK, None)?;
    verify_descriptor(&directory, descriptor)?;
    Ok(directory)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct ProvisionRecord {
    version: u32,
    executor_sid: String,
    account_sid: String,
    profile: String,
    ipv4_port: u16,
    ipv6_port: u16,
    policy_generation: u32,
}

#[derive(PartialEq, Eq)]
pub(super) struct ProvisionConfig<'a> {
    pub profile: &'a str,
    pub ipv4_port: u16,
    pub ipv6_port: u16,
    pub policy_generation: u32,
}

pub(super) struct OwnedProvisionConfig {
    pub profile: String,
    pub ipv4_port: u16,
    pub ipv6_port: u16,
    pub policy_generation: u32,
}

impl OwnedProvisionConfig {
    pub(super) fn as_config(&self) -> ProvisionConfig<'_> {
        ProvisionConfig {
            profile: &self.profile,
            ipv4_port: self.ipv4_port,
            ipv6_port: self.ipv6_port,
            policy_generation: self.policy_generation,
        }
    }
}

pub(super) struct IdentityMetadata {
    pub lease_path: PathBuf,
    account_sid: String,
    executor_sid: String,
    _handles: Vec<File>,
}

impl IdentityMetadata {
    pub(super) fn account_sid(&self) -> &str {
        &self.account_sid
    }

    pub(super) fn workload_profile_name(&self) -> String {
        reserved_profile_name(&self.account_sid)
    }
}

fn receipt_descriptor(identity: &IdentityMetadata) -> io::Result<LocalAllocation> {
    security_descriptor(&format!(
        "O:{}D:P(D;;FA;;;{})(A;;FA;;;BA)(A;;FRFWSD;;;{})",
        identity.executor_sid, identity.account_sid, identity.executor_sid,
    ))
}

fn profile_receipt(identity: &IdentityMetadata) -> String {
    format!(
        "Cairn.ProfileCreated.v1\n{}\n{}\n{}\n",
        identity.executor_sid,
        identity.account_sid,
        identity.workload_profile_name(),
    )
}

fn read_exact_receipt(
    path: &Path,
    descriptor: &LocalAllocation,
    expected: &[u8],
) -> io::Result<()> {
    let file = open_object_shared(path, false, FILE_GENERIC_READ, None, FILE_SHARE_READ)?;
    verify_descriptor(&file, descriptor)?;
    let mut bytes = Vec::new();
    file.take((expected.len() + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes != expected {
        return Err(invalid(
            "profile creation receipt does not match the installed identity",
        ));
    }
    Ok(())
}

fn publish_exact_receipt(
    path: &Path,
    temporary: &Path,
    descriptor: &LocalAllocation,
    expected: &[u8],
) -> io::Result<()> {
    match read_exact_receipt(path, descriptor, expected) {
        Ok(()) => return Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut file = open_object_shared(
        temporary,
        false,
        FILE_GENERIC_WRITE | READ_CONTROL_MASK,
        Some(descriptor),
        0,
    )?;
    let staged = verify_descriptor(&file, descriptor)
        .and_then(|()| file.write_all(expected))
        .and_then(|()| file.sync_all());
    drop(file);
    let published = staged.and_then(|()| {
        win_bool(unsafe {
            MoveFileExW(
                path_wide(temporary).as_ptr(),
                path_wide(path).as_ptr(),
                MOVEFILE_WRITE_THROUGH,
            )
        })
    });
    if let Err(error) = published {
        let _ = std::fs::remove_file(temporary);
        if error.kind() != io::ErrorKind::AlreadyExists {
            return Err(error);
        }
    }
    read_exact_receipt(path, descriptor, expected)
}

fn receipt_error(error: io::Error) -> io::Error {
    let detail = if error.kind() == io::ErrorKind::NotFound {
        "missing profile creation receipt; provision the reserved profile using the dedicated helper before installing policy"
    } else {
        "profile creation receipt failed verification or publication"
    };
    repair(error.kind(), format_args!("{detail}: {error}"))
}

pub(super) fn write_profile_receipt(identity: &IdentityMetadata) -> io::Result<()> {
    let descriptor = receipt_descriptor(identity)?;
    let receipt = profile_receipt(identity);
    let temporary = identity
        .lease_path
        .join(format!(".profile-created-{}.tmp", uuid::Uuid::new_v4()));
    publish_exact_receipt(
        &identity.lease_path.join(PROFILE_RECEIPT),
        &temporary,
        &descriptor,
        receipt.as_bytes(),
    )
    .map_err(receipt_error)
}

pub(super) fn verify_profile_receipt(identity: &IdentityMetadata) -> io::Result<()> {
    let descriptor = receipt_descriptor(identity)?;
    read_exact_receipt(
        &identity.lease_path.join(PROFILE_RECEIPT),
        &descriptor,
        profile_receipt(identity).as_bytes(),
    )
    .map_err(receipt_error)
}

fn reserved_profile_name(account_sid: &str) -> String {
    let digest = format!("{:x}", Sha256::digest(account_sid.as_bytes()));
    format!("Cairn.Sandbox.{}", &digest[..40])
}

fn validate_config(config: &ProvisionConfig<'_>) -> io::Result<()> {
    if config.ipv4_port == 0 || config.ipv6_port == 0 || config.policy_generation == 0 {
        return Err(invalid("Windows sandbox provision requires two nonzero TCP ports and a nonzero policy generation"));
    }
    PackageSid::derive(config.profile).map(drop)
}

impl ProvisionRecord {
    fn validate(&self) -> io::Result<()> {
        if self.version != PROVISION_VERSION {
            return Err(invalid("unsupported provision record version"));
        }
        for value in [&self.executor_sid, &self.account_sid] {
            if sid_string(sid_from_string(value)?.0)? != *value {
                return Err(invalid("provision record SID is not canonical"));
            }
        }
        if self.executor_sid == self.account_sid {
            return Err(invalid(
                "provision record account must differ from the executor",
            ));
        }
        validate_config(&ProvisionConfig {
            profile: &self.profile,
            ipv4_port: self.ipv4_port,
            ipv6_port: self.ipv6_port,
            policy_generation: self.policy_generation,
        })
    }
}

fn repair(kind: io::ErrorKind, detail: impl std::fmt::Display) -> io::Error {
    io::Error::new(kind, format!(
        "Windows sandbox provision: {detail}; have an administrator inspect the protected identity store and rerun the approved setup after repairing it; existing state was not adopted or replaced"
    ))
}

fn decode_record(bytes: &[u8]) -> io::Result<ProvisionRecord> {
    if bytes.len() > MAX_PROVISION_BYTES {
        return Err(repair(
            io::ErrorKind::InvalidData,
            "malformed record: exceeds size limit",
        ));
    }
    let record: ProvisionRecord = serde_json::from_slice(bytes).map_err(|error| {
        repair(
            io::ErrorKind::InvalidData,
            format_args!("malformed record: {error}"),
        )
    })?;
    if record.version != PROVISION_VERSION {
        return Err(repair(
            io::ErrorKind::InvalidData,
            "stale record: unsupported version",
        ));
    }
    record.validate().map_err(|error| {
        repair(
            io::ErrorKind::InvalidData,
            format_args!("malformed record: {error}"),
        )
    })?;
    Ok(record)
}

fn read_record(root: &Path, executor: &str) -> io::Result<ProvisionRecord> {
    let descriptor = Object::Provision.descriptor(executor)?;
    let file = open_object_shared(
        &root.join(PROVISION_FILE),
        false,
        FILE_GENERIC_READ,
        None,
        FILE_SHARE_READ,
    )
    .map_err(|error| {
        let detail = if error.kind() == io::ErrorKind::NotFound {
            "missing record"
        } else {
            "record cannot be safely opened"
        };
        repair(error.kind(), format_args!("{detail}: {error}"))
    })?;
    verify_descriptor(&file, &descriptor).map_err(|error| {
        repair(
            error.kind(),
            format_args!("untrusted record descriptor: {error}"),
        )
    })?;
    let mut bytes = Vec::new();
    file.take((MAX_PROVISION_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    decode_record(&bytes)
}

fn check_record(actual: &ProvisionRecord, expected: &ProvisionRecord) -> io::Result<()> {
    if actual != expected {
        return Err(repair(
            io::ErrorKind::InvalidData,
            "stale record: installed identity, profile, relay ports or policy generation differ",
        ));
    }
    Ok(())
}

fn identity_metadata(
    root: &Path,
    executor_id: PSID,
    executor: String,
    mut handles: Vec<File>,
) -> io::Result<IdentityMetadata> {
    let lease_path = root.join("leases");
    handles.push(open_directory(
        &lease_path,
        &Object::Lease.descriptor(&executor)?,
        false,
    )?);
    let sid = account_info(&wide(ACCOUNT), false)?;
    let account_id = sid.as_ptr().cast_mut().cast();
    if unsafe { EqualSid(executor_id, account_id) } != 0 {
        return Err(invalid(
            "Windows sandbox account must differ from the executor",
        ));
    }
    verify_rights(&sid)?;
    let credential = open_object(
        &root.join("credential.dpapi"),
        false,
        READ_CONTROL_MASK,
        None,
    )?;
    let account_sid = sid_string(account_id)?;
    verify_descriptor(
        &credential,
        &Object::Credential(&account_sid).descriptor(&executor)?,
    )?;
    handles.push(credential);
    Ok(IdentityMetadata {
        lease_path,
        account_sid,
        executor_sid: executor,
        _handles: handles,
    })
}

fn identity_error(error: io::Error) -> io::Error {
    repair(
        error.kind(),
        format_args!("identity metadata failed verification: {error}"),
    )
}

pub(super) fn inspect_identity(root: &Path, executor: &str) -> io::Result<IdentityMetadata> {
    let (executor_id, executor) = executor_sid(executor)?;
    let mut handles = pin_ancestors(root)?;
    handles.push(
        open_directory(root, &Object::Root.descriptor(&executor)?, false).map_err(|error| {
            repair(
                error.kind(),
                format_args!("protected root unavailable: {error}"),
            )
        })?,
    );
    identity_metadata(root, executor_id.0, executor, handles).map_err(identity_error)
}

fn check_identity_binding(
    record: &ProvisionRecord,
    executor_sid: &str,
    account_sid: &str,
) -> io::Result<()> {
    if record.executor_sid != executor_sid || record.account_sid != account_sid {
        return Err(repair(
            io::ErrorKind::InvalidData,
            "stale record: identity binding differs",
        ));
    }
    Ok(())
}

fn read_bound_record(root: &Path, identity: &IdentityMetadata) -> io::Result<ProvisionRecord> {
    let record = read_record(root, &identity.executor_sid)?;
    check_identity_binding(&record, &identity.executor_sid, &identity.account_sid)?;
    if record.profile != identity.workload_profile_name() {
        return Err(repair(
            io::ErrorKind::InvalidData,
            "stale record: AppContainer profile is not reserved for this sandbox account",
        ));
    }
    Ok(record)
}

pub(super) fn read_provision(root: &Path, executor: &str) -> io::Result<OwnedProvisionConfig> {
    let identity = inspect_identity(root, executor)?;
    let record = read_bound_record(root, &identity)?;
    Ok(OwnedProvisionConfig {
        profile: record.profile,
        ipv4_port: record.ipv4_port,
        ipv6_port: record.ipv6_port,
        policy_generation: record.policy_generation,
    })
}

pub(super) fn verify_provision(
    root: &Path,
    executor: &str,
    config: &ProvisionConfig<'_>,
) -> io::Result<()> {
    validate_config(config)?;
    if read_provision(root, executor)?.as_config() != *config {
        return Err(repair(
            io::ErrorKind::InvalidData,
            "stale record: AppContainer profile, relay ports or policy generation differ",
        ));
    }
    Ok(())
}

pub(super) fn record_provision(
    root: &Path,
    executor: &str,
    config: &ProvisionConfig<'_>,
) -> io::Result<()> {
    require_local_admin()?;
    validate_config(config)?;
    let identity = inspect_identity(root, executor)?;
    if config.profile != identity.workload_profile_name() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Windows sandbox requires the AppContainer profile reserved for its account",
        ));
    }
    let expected = ProvisionRecord {
        version: PROVISION_VERSION,
        executor_sid: identity.executor_sid.clone(),
        account_sid: identity.account_sid.clone(),
        profile: config.profile.to_owned(),
        ipv4_port: config.ipv4_port,
        ipv6_port: config.ipv6_port,
        policy_generation: config.policy_generation,
    };
    let descriptor = Object::Provision.descriptor(&expected.executor_sid)?;
    let bytes = serde_json::to_vec(&expected).map_err(io::Error::other)?;
    if bytes.len() > MAX_PROVISION_BYTES {
        return Err(invalid(
            "Windows sandbox provision record exceeds size limit",
        ));
    }
    let mut file = match open_object_shared(
        &root.join(PROVISION_FILE),
        false,
        FILE_GENERIC_WRITE | READ_CONTROL_MASK,
        Some(&descriptor),
        0,
    ) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            return check_record(&read_record(root, &expected.executor_sid)?, &expected);
        }
        Err(error) => {
            return Err(repair(
                error.kind(),
                format_args!("cannot publish record: {error}"),
            ))
        }
    };
    verify_descriptor(&file, &descriptor)?;
    file.write_all(&bytes)?;
    file.sync_all()
}

pub(super) fn provision(root: &Path, executor: &str) -> io::Result<()> {
    require_local_admin()?;
    let (executor_id, executor) = executor_sid(executor)?;
    let account = wide(ACCOUNT);
    // WHY: The CLI must choose an administrator-trusted ancestor; the retained handles and identity checks do not prove its parent ACL policy.
    let mut parents = pin_ancestors(root)?;
    let descriptor = Object::Root.descriptor(&executor)?;
    match open_directory(root, &descriptor, false) {
        Ok(existing_root) => {
            parents.push(existing_root);
            let identity = identity_metadata(root, executor_id.0, executor, parents)
                .map_err(identity_error)?;
            return match read_bound_record(root, &identity) {
                Ok(_) => Ok(()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error),
            };
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(repair(
                error.kind(),
                format_args!("protected root unavailable: {error}"),
            ))
        }
    }
    let mut existing = null_mut();
    let status = unsafe { NetUserGetInfo(null(), account.as_ptr(), 0, &mut existing) };
    let _existing = NetAllocation(existing);
    if status != NERR_UserNotFound {
        return if status == 0 {
            Err(repair(
                io::ErrorKind::AlreadyExists,
                "dedicated account exists without a protected identity store",
            ))
        } else {
            win_status(status)
        };
    }
    let password = Password::generate()?;
    let _root = open_directory(root, &descriptor, true)?;
    let _lease = open_directory(
        &root.join("leases"),
        &Object::Lease.descriptor(&executor)?,
        true,
    )?;
    let user = USER_INFO_1 {
        usri1_name: account.as_ptr().cast_mut(),
        usri1_password: password.as_ptr().cast_mut(),
        usri1_priv: USER_PRIV_USER,
        usri1_flags: ACCOUNT_FLAGS | UF_ACCOUNTDISABLE,
        ..unsafe { zeroed() }
    };
    win_status(unsafe { NetUserAdd(null(), 1, std::ptr::from_ref(&user).cast(), null_mut()) })?;
    let sid = account_info(&account, true)?;
    if unsafe { EqualSid(executor_id.0, sid.as_ptr().cast_mut().cast()) } != 0 {
        return Err(invalid(
            "Windows sandbox account must differ from the executor",
        ));
    }
    install_rights(&sid)?;
    verify_rights(&sid)?;
    let encrypted = protect(&password, &sid)?;
    let account_sid = sid_string(sid.as_ptr().cast_mut().cast())?;
    let descriptor = Object::Credential(&account_sid).descriptor(&executor)?;
    let mut credential = open_object(
        &root.join("credential.dpapi"),
        false,
        FILE_GENERIC_WRITE | READ_CONTROL_MASK,
        Some(&descriptor),
    )?;
    verify_descriptor(&credential, &descriptor)?;
    credential.write_all(encrypted.bytes())?;
    credential.sync_all()?;
    let flags = USER_INFO_1008 {
        usri1008_flags: ACCOUNT_FLAGS,
    };
    win_status(unsafe {
        NetUserSetInfo(
            null(),
            account.as_ptr(),
            1008,
            std::ptr::from_ref(&flags).cast(),
            null_mut(),
        )
    })
}

pub(super) fn load(root: &Path, executor: &str) -> io::Result<Setup> {
    let (executor_id, executor) = executor_sid(executor)?;
    let mut directories = pin_ancestors(root)?;
    directories.push(open_directory(
        root,
        &Object::Root.descriptor(&executor)?,
        false,
    )?);
    let lease_path = root.join("leases");
    directories.push(open_directory(
        &lease_path,
        &Object::Lease.descriptor(&executor)?,
        false,
    )?);
    let account = wide(ACCOUNT);
    let sid = account_info(&account, false)?;
    if unsafe { EqualSid(executor_id.0, sid.as_ptr().cast_mut().cast()) } != 0 {
        return Err(invalid(
            "Windows sandbox account must differ from the executor",
        ));
    }
    verify_rights(&sid)?;
    let credential = open_object(
        &root.join("credential.dpapi"),
        false,
        FILE_GENERIC_READ,
        None,
    )?;
    let account_sid = sid_string(sid.as_ptr().cast_mut().cast())?;
    verify_descriptor(
        &credential,
        &Object::Credential(&account_sid).descriptor(&executor)?,
    )?;
    let mut ciphertext = Vec::new();
    credential
        .take((MAX_BLOB + 1) as u64)
        .read_to_end(&mut ciphertext)?;
    if ciphertext.is_empty() || ciphertext.len() > MAX_BLOB {
        return Err(invalid("invalid Windows sandbox credential blob length"));
    }
    let password = unprotect(&ciphertext, &sid)?;
    Ok(Setup {
        account,
        password,
        sid,
        lease_path,
        _directories: directories,
    })
}

pub(super) fn status(root: &Path, executor: &str) -> io::Result<()> {
    load(root, executor).map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn current_user_sid() -> String {
        use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

        let mut token = null_mut();
        win_bool(unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) })
            .unwrap();
        let token = unsafe { File::from_raw_handle(token.cast()) };
        let mut info = [0usize; 32];
        let mut returned = 0;
        win_bool(unsafe {
            GetTokenInformation(
                token.as_raw_handle().cast(),
                TokenUser,
                info.as_mut_ptr().cast(),
                size_of::<[usize; 32]>() as u32,
                &mut returned,
            )
        })
        .unwrap();
        sid_string(unsafe { (*info.as_ptr().cast::<TOKEN_USER>()).User.Sid }).unwrap()
    }

    #[test]
    fn profile_receipt_publication_is_exact_and_create_only() {
        let scratch = tempfile::tempdir().unwrap();
        let mut identity = IdentityMetadata {
            lease_path: scratch.path().to_owned(),
            account_sid: "S-1-5-21-11-22-33-1002".to_owned(),
            executor_sid: current_user_sid(),
            _handles: Vec::new(),
        };
        assert_eq!(
            verify_profile_receipt(&identity).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        write_profile_receipt(&identity).unwrap();
        verify_profile_receipt(&identity).unwrap();
        write_profile_receipt(&identity).unwrap();

        let original = std::fs::read(scratch.path().join(PROFILE_RECEIPT)).unwrap();
        identity.account_sid = "S-1-5-21-11-22-33-1003".to_owned();
        assert!(verify_profile_receipt(&identity).is_err());
        assert!(write_profile_receipt(&identity).is_err());
        assert_eq!(
            std::fs::read(scratch.path().join(PROFILE_RECEIPT)).unwrap(),
            original
        );

        let path = scratch.path().join("partial");
        std::fs::write(&path, b"partial").unwrap();
        let temporary = scratch.path().join("staged");
        let descriptor = receipt_descriptor(&identity).unwrap();
        assert!(publish_exact_receipt(&path, &temporary, &descriptor, b"complete").is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"partial");
        assert!(!temporary.exists());
    }

    #[test]
    fn workload_profile_is_stable_valid_and_account_specific() {
        let sid = "S-1-5-21-11-22-33-1002";
        let name = reserved_profile_name(sid);
        assert!(name.starts_with("Cairn.Sandbox."));
        assert_eq!(name.len(), 54);
        assert_eq!(name, reserved_profile_name(sid));
        assert_ne!(name, reserved_profile_name("S-1-5-21-11-22-33-1003"));
        PackageSid::derive(&name).unwrap();
    }

    fn sample_record() -> ProvisionRecord {
        ProvisionRecord {
            version: PROVISION_VERSION,
            executor_sid: "S-1-5-21-11-22-33-1001".to_owned(),
            account_sid: "S-1-5-21-11-22-33-1002".to_owned(),
            profile: reserved_profile_name("S-1-5-21-11-22-33-1002"),
            ipv4_port: 18001,
            ipv6_port: 18002,
            policy_generation: 1,
        }
    }

    #[test]
    fn provision_record_refuses_missing_untrusted_and_hardlinked_files() {
        let scratch = tempfile::tempdir().unwrap();
        let record = sample_record();
        let path = scratch.path().join(PROVISION_FILE);
        let missing = read_record(scratch.path(), &record.executor_sid).unwrap_err();
        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
        assert!(missing.to_string().contains("missing record"));

        std::fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
        open_object(&path, false, READ_CONTROL_MASK, None).unwrap();
        let untrusted = read_record(scratch.path(), &record.executor_sid).unwrap_err();
        assert!(untrusted
            .to_string()
            .contains("untrusted record descriptor"));

        std::fs::hard_link(&path, scratch.path().join("other.json")).unwrap();
        let linked = read_record(scratch.path(), &record.executor_sid).unwrap_err();
        assert!(linked.to_string().contains("hard link"));
    }

    #[test]
    fn provision_record_binds_each_installed_value() {
        let expected = sample_record();
        let bytes = serde_json::to_vec(&expected).unwrap();
        let record = decode_record(&bytes).unwrap();
        check_record(&record, &expected).unwrap();
        check_identity_binding(&record, &expected.executor_sid, &expected.account_sid).unwrap();
        assert!(
            check_identity_binding(&record, &expected.account_sid, &expected.executor_sid).is_err()
        );
        for drifted in [
            ProvisionRecord {
                executor_sid: "S-1-5-21-11-22-33-1003".to_owned(),
                ..record.clone()
            },
            ProvisionRecord {
                account_sid: "S-1-5-21-11-22-33-1004".to_owned(),
                ..record.clone()
            },
            ProvisionRecord {
                profile: "Cairn.Other".to_owned(),
                ..record.clone()
            },
            ProvisionRecord {
                ipv4_port: 18002,
                ..record.clone()
            },
            ProvisionRecord {
                ipv6_port: 18001,
                ..record.clone()
            },
            ProvisionRecord {
                policy_generation: 2,
                ..record.clone()
            },
        ] {
            assert!(check_record(&drifted, &expected)
                .unwrap_err()
                .to_string()
                .contains("stale record"));
        }
    }

    #[test]
    fn provision_record_rejects_malformed_and_stale_data() {
        let record = sample_record();
        let unknown = format!(
            "{},\"unknown\":true}}",
            serde_json::to_string(&record)
                .unwrap()
                .trim_end_matches('}')
        );
        for bytes in [
            vec![],
            vec![b' '; MAX_PROVISION_BYTES + 1],
            unknown.into_bytes(),
            serde_json::to_vec(&ProvisionRecord {
                account_sid: record.executor_sid.clone(),
                ..record.clone()
            })
            .unwrap(),
            serde_json::to_vec(&ProvisionRecord {
                ipv6_port: 0,
                ..record.clone()
            })
            .unwrap(),
            serde_json::to_vec(&ProvisionRecord {
                profile: "Cairn/Other".to_owned(),
                ..record.clone()
            })
            .unwrap(),
        ] {
            assert!(decode_record(&bytes)
                .unwrap_err()
                .to_string()
                .contains("malformed record"));
        }
        let stale = serde_json::to_vec(&ProvisionRecord {
            version: PROVISION_VERSION + 1,
            ..record
        })
        .unwrap();
        assert!(decode_record(&stale)
            .unwrap_err()
            .to_string()
            .contains("stale record"));
    }

    #[test]
    fn rejects_invalid_credential_encoding() {
        assert!(Password::decode(&[0; SECRET_WORDS * 2]).is_err());
        assert!(Password::decode(&[1; SECRET_WORDS * 2]).is_err());
        assert!(Password::decode(&[0; 2]).is_err());
    }

    #[test]
    fn machine_dpapi_round_trip_requires_the_original_account_binding() {
        let password = Password::generate().unwrap();
        let ciphertext = protect(&password, b"test-account-sid").unwrap();
        assert!(unprotect(ciphertext.bytes(), b"different-account-sid").is_err());
        let loaded = unprotect(ciphertext.bytes(), b"test-account-sid").unwrap();
        assert!(loaded.0.as_slice() == password.0.as_slice());
    }

    #[test]
    fn store_acl_separates_read_only_credentials_from_lease_writes() {
        let executor = "S-1-5-21-11-22-33-1001";
        let sid = sid_from_string(executor).unwrap();
        let account = "S-1-5-21-11-22-33-1002";
        for (object, expected) in [
            (
                Object::Root,
                &[(FILE_GENERIC_READ | FILE_GENERIC_EXECUTE, 0)][..],
            ),
            (Object::Credential(account), &[(FILE_GENERIC_READ, 0)][..]),
            (Object::Provision, &[(FILE_GENERIC_READ, 0)][..]),
            (
                Object::Lease,
                &[
                    (
                        FILE_GENERIC_READ | FILE_GENERIC_WRITE | FILE_GENERIC_EXECUTE,
                        0,
                    ),
                    (
                        FILE_GENERIC_READ | FILE_GENERIC_WRITE | FILE_GENERIC_EXECUTE | 0x1_0000,
                        11,
                    ),
                ][..],
            ),
        ] {
            let descriptor = object.descriptor(executor).unwrap();
            let acl = descriptor_dacl(&descriptor).unwrap();
            let executor_offset = if matches!(object, Object::Credential(_)) {
                let mut deny = null_mut();
                win_bool(unsafe { GetAce(acl, 0, &mut deny) }).unwrap();
                let deny = unsafe { &mut *deny.cast::<ACCESS_DENIED_ACE>() };
                assert_eq!(deny.Header.AceType, super::super::lease::DENY);
                assert_eq!(deny.Mask, FILE_ALL_ACCESS);
                let account = sid_from_string(account).unwrap();
                assert_ne!(
                    unsafe { EqualSid(std::ptr::from_mut(&mut deny.SidStart).cast(), account.0) },
                    0
                );

                let mut admin_ace = null_mut();
                win_bool(unsafe { GetAce(acl, 1, &mut admin_ace) }).unwrap();
                assert_eq!(
                    unsafe { (*admin_ace.cast::<ACCESS_ALLOWED_ACE>()).Mask } & FILE_READ_DATA,
                    0
                );
                2
            } else {
                1
            };
            assert_eq!(
                unsafe { (*acl).AceCount } as usize,
                executor_offset + expected.len()
            );
            for (i, &(mask, flags)) in expected.iter().enumerate() {
                let mut entry = null_mut();
                win_bool(unsafe { GetAce(acl, (i + executor_offset) as u32, &mut entry) }).unwrap();
                let entry = unsafe { &mut *entry.cast::<ACCESS_ALLOWED_ACE>() };
                assert_eq!(entry.Mask, mask);
                assert_eq!(entry.Header.AceFlags, flags);
                assert_ne!(
                    unsafe { EqualSid(std::ptr::from_mut(&mut entry.SidStart).cast(), sid.0) },
                    0
                );
            }
        }
    }

    #[test]
    fn store_path_rejects_unc_device_and_alternate_stream_names() {
        for name in [
            r"\\host\share\store",
            r"\\?\C:\store",
            r"C:\",
            r"C:\..\store",
            r"C:\store:stream",
            r"C:\store.",
            r"C:relative",
        ] {
            assert!(local_path(Path::new(name)).is_err(), "{name}");
        }
        assert!(local_path(Path::new(r"C:\ProgramData\CairnSandbox")).is_ok());
    }
}
