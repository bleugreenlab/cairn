use super::lease::{IdleLease, Lease};
use super::network::VerifiedPolicy;
use super::profile::{self, PackageSid, ProfileOperation, ProfileState};
use super::setup::Setup;
use std::ffi::{OsStr, OsString};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::mem::{offset_of, size_of, size_of_val, zeroed};
use std::num::NonZeroU32;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::path::Path;
use std::ptr::{null, null_mut};
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::*;
use windows_sys::Win32::Graphics::Gdi::{GetDC, ReleaseDC};
use windows_sys::Win32::Security::Authorization::*;
use windows_sys::Win32::Security::*;
use windows_sys::Win32::Storage::FileSystem::*;
use windows_sys::Win32::System::JobObjects::*;
use windows_sys::Win32::System::Pipes::*;
use windows_sys::Win32::System::StationsAndDesktops::*;
use windows_sys::Win32::System::Threading::*;

const HELPER: &str = "--cairn-windows-fence-helper";
const PROFILE_HELPER: &str = "--cairn-windows-profile-helper";
const PIPE_PREFIX: &str = r"\\.\pipe\cairn-fence-";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(20);
const DIAGNOSTIC_TIMEOUT: Duration = Duration::from_secs(30);
const WAIT_POLL: Duration = Duration::from_millis(10);
const MAX_CONFIG: usize = 262_144;
const LOGON_ID: u32 = 0xc000_0000;
const DENY_ONLY: u32 = 0x10;
const WRITE_RESTRICTED_FLAG: u32 = 0x8;
const WSF_VISIBLE: u32 = 0x0001;

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

fn checked(result: i32) -> io::Result<()> {
    if result == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn owned(raw: HANDLE) -> io::Result<OwnedHandle> {
    if raw.is_null() || raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

fn wide(value: impl AsRef<OsStr>) -> io::Result<Vec<u16>> {
    let units = value.as_ref().encode_wide().collect::<Vec<_>>();
    if units.contains(&0) {
        return Err(invalid("embedded NUL in Windows launch input"));
    }
    Ok(units.into_iter().chain([0]).collect())
}

struct Descriptor(PSECURITY_DESCRIPTOR);

impl Descriptor {
    fn new(sddl: &str) -> io::Result<Self> {
        let mut desc = null_mut();
        checked(unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                wide(sddl)?.as_ptr(),
                1,
                &mut desc,
                null_mut(),
            )
        })?;
        Ok(Self(desc))
    }

    fn attributes(&self, inherit: bool) -> SECURITY_ATTRIBUTES {
        SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: self.0,
            bInheritHandle: inherit as i32,
        }
    }
}

impl Drop for Descriptor {
    fn drop(&mut self) {
        unsafe { LocalFree(self.0) };
    }
}

struct Suspended {
    process: OwnedHandle,
    thread: OwnedHandle,
    pid: u32,
    armed: bool,
}

impl Suspended {
    fn new(pi: PROCESS_INFORMATION) -> io::Result<Self> {
        Ok(Self {
            process: owned(pi.hProcess)?,
            thread: owned(pi.hThread)?,
            pid: pi.dwProcessId,
            armed: true,
        })
    }

    fn assign_to_job(&mut self, job: HANDLE) -> io::Result<()> {
        if let Err(assignment) =
            checked(unsafe { AssignProcessToJobObject(job, self.process.as_raw_handle()) })
        {
            checked(unsafe { TerminateProcess(self.process.as_raw_handle(), 1) })?;
            wait_exit(
                self.process.as_raw_handle(),
                STARTUP_TIMEOUT.as_millis() as u32,
            )?;
            self.armed = false;
            return Err(assignment);
        }
        self.armed = false;
        Ok(())
    }
}

fn resume_suspended(thread: HANDLE, control: LaunchControl<'_>) -> io::Result<()> {
    control.wait_slice()?;
    let previous = unsafe { ResumeThread(thread) };
    if previous == u32::MAX {
        return Err(io::Error::last_os_error());
    }
    if previous != 1 {
        return Err(invalid("unexpected Windows workload suspend count"));
    }
    Ok(())
}

fn admit_and_resume(
    thread: HANDLE,
    startup: LaunchControl<'_>,
    admit: impl FnOnce() -> io::Result<()>,
    revalidate: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    startup.wait_slice()?;
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(admit))
        .map_err(|_| io::Error::other("Windows workload admission observer panicked"))??;
    revalidate()?;
    resume_suspended(thread, startup)
}

impl Drop for Suspended {
    fn drop(&mut self) {
        if self.armed {
            unsafe { TerminateProcess(self.process.as_raw_handle(), 1) };
        }
    }
}

fn process_token(process: HANDLE, access: u32) -> io::Result<OwnedHandle> {
    let mut token = null_mut();
    checked(unsafe { OpenProcessToken(process, access, &mut token) })?;
    owned(token)
}

pub(super) fn broker_sid_text() -> io::Result<String> {
    let broker = process_token(unsafe { GetCurrentProcess() }, TOKEN_QUERY)?;
    sid_text(&user_sid(broker.as_raw_handle())?)
}

fn token_info(token: HANDLE, class: TOKEN_INFORMATION_CLASS) -> io::Result<Vec<u8>> {
    let mut length = 0;
    unsafe { GetTokenInformation(token, class, null_mut(), 0, &mut length) };
    if length == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut buffer = vec![0; length as usize];
    checked(unsafe {
        GetTokenInformation(
            token,
            class,
            buffer.as_mut_ptr().cast(),
            length,
            &mut length,
        )
    })?;
    buffer.truncate(length as usize);
    Ok(buffer)
}

fn field<T: Copy>(buffer: &[u8], offset: usize) -> io::Result<T> {
    let bytes = buffer
        .get(offset..)
        .and_then(|bytes| bytes.get(..size_of::<T>()))
        .ok_or_else(|| invalid("truncated Windows token information"))?;
    Ok(unsafe { bytes.as_ptr().cast::<T>().read_unaligned() })
}

fn token_array<T: Copy>(buffer: &[u8], start: usize) -> io::Result<Vec<T>> {
    let count = field::<u32>(buffer, 0)? as usize;
    if count == 0 {
        return Ok(Vec::new());
    }
    if count > buffer.len().saturating_sub(start) / size_of::<T>() {
        return Err(invalid("truncated Windows token array"));
    }
    (0..count)
        .map(|i| field(buffer, start + i * size_of::<T>()))
        .collect()
}

fn token_groups(buffer: &[u8]) -> io::Result<Vec<SID_AND_ATTRIBUTES>> {
    token_array(buffer, offset_of!(TOKEN_GROUPS, Groups))
}

fn token_privileges(buffer: &[u8]) -> io::Result<Vec<LUID_AND_ATTRIBUTES>> {
    token_array(buffer, offset_of!(TOKEN_PRIVILEGES, Privileges))
}

fn sid_ptr(bytes: &[u8]) -> io::Result<PSID> {
    if bytes.len() < 8 || bytes.len() != 8 + usize::from(bytes[1]) * 4 {
        return Err(invalid("invalid Windows SID length"));
    }
    let sid = bytes.as_ptr().cast_mut().cast();
    checked(unsafe { IsValidSid(sid) })?;
    Ok(sid)
}

fn sid_bytes(sid: PSID, buffer: &[u8]) -> io::Result<&[u8]> {
    let delta = (sid as usize)
        .checked_sub(buffer.as_ptr() as usize)
        .ok_or_else(|| invalid("Windows token SID outside result buffer"))?;
    let rest = buffer
        .get(delta..)
        .ok_or_else(|| invalid("Windows token SID outside result buffer"))?;
    let count = *rest
        .get(1)
        .ok_or_else(|| invalid("truncated Windows SID"))?;
    let bytes = rest
        .get(..8 + usize::from(count) * 4)
        .ok_or_else(|| invalid("truncated Windows SID"))?;
    sid_ptr(bytes)?;
    Ok(bytes)
}

fn user_sid(token: HANDLE) -> io::Result<Vec<u8>> {
    let info = token_info(token, TokenUser)?;
    Ok(sid_bytes(field::<TOKEN_USER>(&info, 0)?.User.Sid, &info)?.to_vec())
}

pub(super) fn sid_text(sid: &[u8]) -> io::Result<String> {
    let mut text = null_mut();
    checked(unsafe { ConvertSidToStringSidW(sid_ptr(sid)?, &mut text) })?;
    let length = (0..).take_while(|i| unsafe { *text.add(*i) != 0 }).count();
    let result = String::from_utf16(unsafe { std::slice::from_raw_parts(text, length) });
    unsafe { LocalFree(text.cast()) };
    result.map_err(|_| invalid("invalid textual Windows SID"))
}

fn known_sid(kind: WELL_KNOWN_SID_TYPE) -> io::Result<Vec<u8>> {
    let mut bytes = vec![0; 68];
    let mut length = bytes.len() as u32;
    checked(unsafe {
        CreateWellKnownSid(kind, null_mut(), bytes.as_mut_ptr().cast(), &mut length)
    })?;
    bytes.truncate(length as usize);
    Ok(bytes)
}

fn restricted_sids(roots: &[Vec<u8>]) -> io::Result<Vec<Vec<u8>>> {
    if roots.is_empty() {
        return Err(invalid(
            "Windows fenced workload requires a root restriction SID",
        ));
    }
    let mut expected = Vec::with_capacity(roots.len());
    for root in roots {
        sid_ptr(root)?;
        if !super::lease::is_restriction_sid(root) || expected.contains(root) {
            return Err(invalid("duplicate or non-lease Windows restricting SID"));
        }
        expected.push(root.clone());
    }
    expected.sort();
    Ok(expected)
}

fn traverse_privilege() -> io::Result<LUID> {
    let mut luid = unsafe { zeroed() };
    checked(unsafe {
        LookupPrivilegeValueW(null(), wide("SeChangeNotifyPrivilege")?.as_ptr(), &mut luid)
    })?;
    Ok(luid)
}

fn same_luid(a: LUID, b: LUID) -> bool {
    a.LowPart == b.LowPart && a.HighPart == b.HighPart
}

fn verify_package_identity(token: HANDLE, package: Option<&PackageSid>) -> io::Result<()> {
    let app_container = field::<u32>(&token_info(token, TokenIsAppContainer)?, 0)?;
    if app_container != u32::from(package.is_some()) {
        return Err(invalid("unexpected Windows workload AppContainer state"));
    }
    if let Some(package) = package {
        let info = token_info(token, TokenAppContainerSid)?;
        let actual = field::<TOKEN_APPCONTAINER_INFORMATION>(&info, 0)?.TokenAppContainer;
        if sid_bytes(actual, &info)? != package.as_bytes()
            || !token_groups(&token_info(token, TokenCapabilities)?)?.is_empty()
        {
            return Err(invalid(
                "unexpected Windows workload package or capabilities",
            ));
        }
    }
    Ok(())
}

pub(super) fn verify_probe_network_identity(package: &PackageSid) -> io::Result<()> {
    let mut thread_token = null_mut();
    if unsafe { OpenThreadToken(GetCurrentThread(), TOKEN_QUERY, 1, &mut thread_token) } != 0 {
        drop(owned(thread_token)?);
        return Err(invalid(
            "Windows relay probe thread has an unexpected impersonation token",
        ));
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() != Some(ERROR_NO_TOKEN as i32) {
        return Err(error);
    }
    let process = process_token(unsafe { GetCurrentProcess() }, TOKEN_QUERY)?;
    verify_package_identity(process.as_raw_handle(), Some(package))
}

fn verify_token(
    token: HANDLE,
    user: &[u8],
    expected: &[Vec<u8>],
    package: Option<&PackageSid>,
) -> io::Result<()> {
    if field::<TOKEN_TYPE>(&token_info(token, TokenType)?, 0)? != TokenPrimary {
        return Err(invalid("Windows workload token is not primary"));
    }
    verify_package_identity(token, package)?;
    if user_sid(token)? != user {
        return Err(invalid("unexpected Windows workload identity"));
    }
    let access = token_info(token, TokenAccessInformation)?;
    if field::<TOKEN_ACCESS_INFORMATION>(&access, 0)?.Flags & WRITE_RESTRICTED_FLAG == 0 {
        return Err(invalid("Windows workload token is not write restricted"));
    }
    let restricted = token_info(token, TokenRestrictedSids)?;
    let mut got = token_groups(&restricted)?
        .into_iter()
        .map(|entry| sid_bytes(entry.Sid, &restricted).map(<[u8]>::to_vec))
        .collect::<io::Result<Vec<_>>>()?;
    got.sort();
    if got != expected {
        return Err(invalid("unexpected Windows workload restricting SIDs"));
    }
    let groups = token_info(token, TokenGroups)?;
    let admins = known_sid(WinBuiltinAdministratorsSid)?;
    for entry in token_groups(&groups)? {
        if (entry.Attributes & LOGON_ID == LOGON_ID || sid_bytes(entry.Sid, &groups)? == admins)
            && entry.Attributes & DENY_ONLY == 0
        {
            return Err(invalid(
                "Windows workload has an enabled administrative or logon SID",
            ));
        }
    }
    let integrity = token_info(token, TokenIntegrityLevel)?;
    let label = field::<TOKEN_MANDATORY_LABEL>(&integrity, 0)?.Label;
    let expected_integrity = if package.is_some() {
        WinLowLabelSid
    } else {
        WinMediumLabelSid
    };
    if sid_bytes(label.Sid, &integrity)? != known_sid(expected_integrity)? {
        return Err(invalid("unexpected Windows workload integrity"));
    }
    let traverse = traverse_privilege()?;
    let privileges = token_info(token, TokenPrivileges)?;
    if token_privileges(&privileges)?
        .iter()
        .any(|entry| !same_luid(entry.Luid, traverse))
    {
        return Err(invalid("unexpected Windows workload token privilege"));
    }
    Ok(())
}

fn make_token(base: HANDLE, user: &[u8], expected: &[Vec<u8>]) -> io::Result<OwnedHandle> {
    if user_sid(base)? != user || unsafe { IsTokenRestricted(base) } != 0 {
        return Err(invalid(
            "unexpected Windows launch-helper identity or restrictions",
        ));
    }
    let groups = token_info(base, TokenGroups)?;
    let admins = known_sid(WinBuiltinAdministratorsSid)?;
    let mut disabled = Vec::new();
    for entry in token_groups(&groups)? {
        if entry.Attributes & LOGON_ID == LOGON_ID || sid_bytes(entry.Sid, &groups)? == admins {
            disabled.push(SID_AND_ATTRIBUTES {
                Sid: entry.Sid,
                Attributes: 0,
            });
        }
    }
    let traverse = traverse_privilege()?;
    let mut deleted = token_privileges(&token_info(base, TokenPrivileges)?)?;
    deleted.retain(|entry| !same_luid(entry.Luid, traverse));
    let restricted = expected
        .iter()
        .map(|sid| {
            Ok(SID_AND_ATTRIBUTES {
                Sid: sid_ptr(sid)?,
                Attributes: 0,
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    let mut token = null_mut();
    checked(unsafe {
        CreateRestrictedToken(
            base,
            LUA_TOKEN | WRITE_RESTRICTED,
            disabled.len() as u32,
            disabled.as_ptr(),
            deleted.len() as u32,
            deleted.as_ptr(),
            restricted.len() as u32,
            restricted.as_ptr(),
            &mut token,
        )
    })?;
    let token = owned(token)?;
    let medium = known_sid(WinMediumLabelSid)?;
    let label = TOKEN_MANDATORY_LABEL {
        Label: SID_AND_ATTRIBUTES {
            Sid: sid_ptr(&medium)?,
            Attributes: 0x20,
        },
    };
    checked(unsafe {
        SetTokenInformation(
            token.as_raw_handle(),
            TokenIntegrityLevel,
            (&label as *const TOKEN_MANDATORY_LABEL).cast(),
            (size_of_val(&label) + medium.len()) as u32,
        )
    })?;
    let dacl = Descriptor::new(&format!("D:P(A;;GA;;;SY)(A;;GA;;;{})", sid_text(user)?))?;
    let acl = dacl.dacl()?;
    let default_dacl = TOKEN_DEFAULT_DACL { DefaultDacl: acl };
    checked(unsafe {
        SetTokenInformation(
            token.as_raw_handle(),
            TokenDefaultDacl,
            (&default_dacl as *const TOKEN_DEFAULT_DACL).cast(),
            size_of_val(&default_dacl) as u32,
        )
    })?;
    verify_token(token.as_raw_handle(), user, expected, None)?;
    Ok(token)
}

impl Descriptor {
    fn dacl(&self) -> io::Result<*mut ACL> {
        let (mut present, mut defaulted, mut acl) = (0, 0, null_mut());
        checked(unsafe {
            GetSecurityDescriptorDacl(self.0, &mut present, &mut acl, &mut defaulted)
        })?;
        if present == 0 || acl.is_null() {
            return Err(invalid("Windows security descriptor has no effective DACL"));
        }
        Ok(acl)
    }
}

struct Desktop(HDESK);

impl Desktop {
    fn new(
        name: &str,
        owner: &str,
        user: &str,
        roots: &[Vec<u8>],
        package: Option<&PackageSid>,
    ) -> io::Result<Self> {
        let mut sddl = format!("D:P(A;;GA;;;SY)(A;;GA;;;{owner})(A;;0x000200cf;;;{user})");
        for sid in roots
            .iter()
            .map(Vec::as_slice)
            .chain(package.map(PackageSid::as_bytes))
        {
            sddl.push_str(&format!("(A;;0x000200cf;;;{})", sid_text(sid)?));
        }
        let desc = Descriptor::new(&sddl)?;
        let desktop = unsafe {
            CreateDesktopW(
                wide(name)?.as_ptr(),
                null(),
                null(),
                0,
                0x000f01ff,
                &desc.attributes(false),
            )
        };
        if desktop.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(desktop))
    }
}

impl Drop for Desktop {
    fn drop(&mut self) {
        unsafe { CloseDesktop(self.0) };
    }
}

fn user_object_name(handle: HANDLE) -> io::Result<String> {
    if handle.is_null() {
        return Err(io::Error::last_os_error());
    }
    let mut name = [0u16; 256];
    let mut length = 0;
    checked(unsafe {
        GetUserObjectInformationW(
            handle,
            UOI_NAME,
            name.as_mut_ptr().cast(),
            size_of_val(&name) as u32,
            &mut length,
        )
    })?;
    let end = name
        .iter()
        .position(|unit| *unit == 0)
        .ok_or_else(|| invalid("unterminated Windows user object name"))?;
    let name = String::from_utf16(&name[..end])
        .map_err(|_| invalid("invalid Windows user object name"))?;
    if name.is_empty() || name.contains('\\') {
        return Err(invalid("unexpected Windows user object name"));
    }
    Ok(name)
}

fn noninteractive_station() -> io::Result<String> {
    let station = unsafe { GetProcessWindowStation() };
    let name = user_object_name(station.cast())?;
    let mut flags: USEROBJECTFLAGS = unsafe { zeroed() };
    let mut length = 0;
    checked(unsafe {
        GetUserObjectInformationW(
            station.cast(),
            UOI_FLAGS,
            (&mut flags as *mut USEROBJECTFLAGS).cast(),
            size_of_val(&flags) as u32,
            &mut length,
        )
    })?;
    if flags.dwFlags & WSF_VISIBLE != 0 || name.eq_ignore_ascii_case("WinSta0") {
        return Err(invalid(
            "Windows sandbox cannot use an interactive window station",
        ));
    }
    Ok(name)
}

fn logon_station_name(logon_sid: &str) -> io::Result<String> {
    let (high, low) = logon_sid
        .strip_prefix("S-1-5-5-")
        .and_then(|parts| parts.split_once('-'))
        .and_then(|(high, low)| Some((high.parse::<u32>().ok()?, low.parse::<u32>().ok()?)))
        .ok_or_else(|| invalid("invalid Windows logon SID for window station"))?;
    Ok(format!("Service-0x{high:x}-{low:x}$"))
}

fn broker_station(token: HANDLE) -> io::Result<String> {
    let groups = token_info(token, TokenGroups)?;
    let entries = token_groups(&groups)?;
    let mut logon = entries
        .iter()
        .filter(|entry| entry.Attributes & LOGON_ID == LOGON_ID);
    let entry = logon
        .next()
        .ok_or_else(|| invalid("Windows broker token has no logon SID"))?;
    if logon.next().is_some() {
        return Err(invalid("Windows broker token has ambiguous logon SIDs"));
    }
    let expected = logon_station_name(&sid_text(sid_bytes(entry.Sid, &groups)?)?)?;
    let station = noninteractive_station()?;
    if !station.eq_ignore_ascii_case(&expected) {
        return Err(invalid(
            "Windows sandbox requires the broker's noninteractive logon station",
        ));
    }
    Ok(station)
}

fn verify_helper_desktop(path: &str) -> io::Result<()> {
    let (station, desktop) = path
        .split_once('\\')
        .ok_or_else(|| invalid("Windows helper requires an explicit station and desktop"))?;
    if !noninteractive_station()?.eq_ignore_ascii_case(station) {
        return Err(invalid("Windows helper attached to the wrong station"));
    }
    // WHY: Windows establishes the USER/GDI connection lazily; querying station or desktop handles alone does not force it.
    let dc = unsafe { GetDC(null_mut()) };
    if dc.is_null() {
        return Err(io::Error::last_os_error());
    }
    checked(unsafe { ReleaseDC(null_mut(), dc) })?;
    let attached = user_object_name(unsafe { GetThreadDesktop(GetCurrentThreadId()) }.cast())?;
    if !noninteractive_station()?.eq_ignore_ascii_case(station)
        || !attached.eq_ignore_ascii_case(desktop)
    {
        return Err(invalid(
            "Windows helper did not attach to the requested station and desktop",
        ));
    }
    Ok(())
}

fn require_helper_desktop(pipe: &mut File, control: LaunchControl<'_>) -> io::Result<()> {
    let mut attached = [0];
    pipe_transfer(&mut attached, control, |bytes| pipe.read(bytes))?;
    if attached != [1] {
        return Err(invalid(
            "Windows dedicated helper could not attach to the broker station and private desktop",
        ));
    }
    Ok(())
}

fn create_helper_job() -> io::Result<OwnedHandle> {
    let job = owned(unsafe { CreateJobObjectW(null(), null()) })?;
    let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    checked(unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            size_of_val(&limits) as u32,
        )
    })?;
    Ok(job)
}

fn active_job_processes(job: HANDLE) -> io::Result<u32> {
    let mut accounting: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { zeroed() };
    checked(unsafe {
        QueryInformationJobObject(
            job,
            JobObjectBasicAccountingInformation,
            (&mut accounting as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
            size_of_val(&accounting) as u32,
            null_mut(),
        )
    })?;
    Ok(accounting.ActiveProcesses)
}

fn drain_job(job: HANDLE, processes: &[OwnedHandle]) -> io::Result<()> {
    let deadline = LaunchControl::until(Instant::now() + STARTUP_TIMEOUT);
    if active_job_processes(job)? != 0 {
        checked(unsafe { TerminateJobObject(job, 1) })?;
        while active_job_processes(job)? != 0 {
            deadline.pause()?;
        }
    }
    for process in processes {
        deadline.wait_exit(process.as_raw_handle())?;
    }
    Ok(())
}

#[derive(Debug)]
pub(super) struct UnprovenCleanup {
    source: io::Error,
    launch: Option<io::Error>,
}

impl From<UnprovenCleanup> for io::Error {
    fn from(error: UnprovenCleanup) -> Self {
        match error.launch {
            Some(launch) => io::Error::other(format!(
                "Windows launch cleanup unproven: {}; launch: {launch}",
                error.source
            )),
            None => io::Error::other(format!("Windows launch cleanup unproven: {}", error.source)),
        }
    }
}

pub(super) type LaunchResult = Result<SettledLaunch, UnprovenCleanup>;

#[derive(Debug)]
pub(super) enum SettledLaunch {
    Exited(u32),
    Cancelled(io::Error),
    TimedOut(io::Error),
    Failed(io::Error),
}

impl From<io::Result<u32>> for SettledLaunch {
    fn from(result: io::Result<u32>) -> Self {
        match result {
            Ok(code) => Self::Exited(code),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Self::Cancelled(error),
            Err(error) if error.kind() == io::ErrorKind::TimedOut => Self::TimedOut(error),
            Err(error) => Self::Failed(error),
        }
    }
}

impl SettledLaunch {
    pub(super) fn into_io(self) -> io::Result<u32> {
        match self {
            Self::Exited(code) => Ok(code),
            Self::Cancelled(error) | Self::TimedOut(error) | Self::Failed(error) => Err(error),
        }
    }
}

#[derive(Default)]
struct JobSettlement {
    processes: Vec<OwnedHandle>,
    unobserved_process: bool,
}

fn with_drained_job<T>(
    job: HANDLE,
    launch: impl FnOnce(&mut JobSettlement) -> io::Result<T>,
) -> Result<io::Result<T>, UnprovenCleanup> {
    let mut settlement = JobSettlement::default();
    let result = launch(&mut settlement);
    let proof = drain_job(job, &settlement.processes).and_then(|()| {
        if settlement.unobserved_process {
            Err(io::Error::other(
                "Windows launch may have created an unobserved process",
            ))
        } else {
            Ok(())
        }
    });
    match proof {
        Ok(()) => Ok(result),
        Err(source) => Err(UnprovenCleanup {
            source,
            launch: result.err(),
        }),
    }
}

#[derive(Clone, Copy)]
pub(super) struct LaunchControl<'a> {
    pub(super) stop_requested: &'a dyn Fn() -> bool,
    pub(super) deadline: Option<Instant>,
}

impl LaunchControl<'_> {
    pub(super) fn diagnostic() -> Self {
        Self::until(Instant::now() + DIAGNOSTIC_TIMEOUT)
    }

    pub(super) fn until(deadline: Instant) -> Self {
        Self {
            stop_requested: &|| false,
            deadline: Some(deadline),
        }
    }

    fn for_startup(self) -> Self {
        let startup_deadline = Instant::now() + STARTUP_TIMEOUT;
        Self {
            deadline: Some(
                self.deadline
                    .map_or(startup_deadline, |end| end.min(startup_deadline)),
            ),
            ..self
        }
    }

    fn wait_slice(self) -> io::Result<Duration> {
        if (self.stop_requested)() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "Windows launch cancelled",
            ));
        }
        match self.deadline {
            None => Ok(WAIT_POLL),
            Some(end) => {
                let remaining = end.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "Windows launch deadline elapsed",
                    ))
                } else {
                    Ok(remaining.min(WAIT_POLL))
                }
            }
        }
    }

    fn pause(self) -> io::Result<()> {
        std::thread::sleep(self.wait_slice()?);
        Ok(())
    }

    fn wait_exit(self, process: HANDLE) -> io::Result<u32> {
        loop {
            let slice = self.wait_slice()?;
            match wait_exit(process, (slice.as_nanos().div_ceil(1_000_000)) as u32) {
                Err(error) if error.kind() == io::ErrorKind::TimedOut => {}
                result => return result,
            }
        }
    }
}

fn wait_exit(process: HANDLE, timeout: u32) -> io::Result<u32> {
    match unsafe { WaitForSingleObject(process, timeout) } {
        WAIT_OBJECT_0 => {}
        WAIT_TIMEOUT => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Windows launch process did not exit",
            ))
        }
        _ => return Err(io::Error::last_os_error()),
    }
    let mut code = 0;
    checked(unsafe { GetExitCodeProcess(process, &mut code) })?;
    Ok(code)
}

fn kernel_dacl(handle: HANDLE, desc: &Descriptor) -> io::Result<()> {
    let result = unsafe {
        SetSecurityInfo(
            handle,
            SE_KERNEL_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            desc.dacl()?,
            null_mut(),
        )
    };
    if result != 0 {
        return Err(io::Error::from_raw_os_error(result as i32));
    }
    Ok(())
}

fn start_helper(
    setup: &Setup,
    pipe: &str,
    desktop_path: &str,
    load_profile: bool,
    operation: &str,
    settlement: &mut JobSettlement,
) -> io::Result<Suspended> {
    let terminated = |value: &[u16]| {
        value.len() > 1 && value.last() == Some(&0) && !value[..value.len() - 1].contains(&0)
    };
    if !terminated(&setup.account) {
        return Err(invalid("invalid local Windows sandbox credential encoding"));
    }
    let executable = std::env::current_exe()?;
    // WHY: keep the installed helper image from being replaced between path lookup and logon.
    let _image = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(&executable)?;
    let exe = wide(executable)?;
    let mut command = wide(format!(
        "cairn-exec {operation} {} {pipe} {desktop_path}",
        std::process::id()
    ))?;
    let system_root = system_root()?;
    let directory = wide(&system_root)?;
    let mut env = environment_block(&[(OsString::from("SystemRoot"), system_root)])?;
    let mut desktop = wide(desktop_path)?;
    let mut startup: STARTUPINFOW = unsafe { zeroed() };
    startup.cb = size_of_val(&startup) as u32;
    startup.lpDesktop = desktop.as_mut_ptr();
    let mut pi = unsafe { zeroed() };
    checked(unsafe {
        CreateProcessWithLogonW(
            setup.account.as_ptr(),
            wide(".")?.as_ptr(),
            setup.password.as_ptr(),
            if load_profile { LOGON_WITH_PROFILE } else { 0 },
            exe.as_ptr(),
            command.as_mut_ptr(),
            CREATE_SUSPENDED | CREATE_NO_WINDOW | CREATE_UNICODE_ENVIRONMENT,
            env.as_mut_ptr().cast(),
            directory.as_ptr(),
            &startup,
            &mut pi,
        )
    })?;
    settlement.unobserved_process = true;
    let helper = Suspended::new(pi)?;
    settlement.processes.push(helper.process.try_clone()?);
    settlement.unobserved_process = false;
    Ok(helper)
}

pub(super) fn system_root() -> io::Result<OsString> {
    std::env::var_os("SystemRoot")
        .filter(|path| Path::new(path).is_absolute())
        .ok_or_else(|| invalid("Windows SystemRoot must be absolute"))
}

fn workload_environment(
    entries: Vec<(OsString, OsString)>,
    system_root: OsString,
    local_app_data: Option<OsString>,
) -> io::Result<Vec<u16>> {
    let mut explicit = vec![("SystemRoot".into(), system_root)];
    if let Some(local_app_data) = local_app_data {
        explicit.push(("LOCALAPPDATA".into(), local_app_data));
    }
    for (key, value) in entries {
        if key.to_str().is_some_and(|key| {
            key.eq_ignore_ascii_case("SystemRoot") || key.eq_ignore_ascii_case("LOCALAPPDATA")
        }) {
            return Err(invalid(
                "Windows workload cannot override dedicated environment paths",
            ));
        }
        explicit.push((key, value));
    }
    environment_block(&explicit)
}

fn environment_block(entries: &[(OsString, OsString)]) -> io::Result<Vec<u16>> {
    let mut pairs = Vec::with_capacity(entries.len());
    for (name, value) in entries {
        let key = name
            .to_str()
            .ok_or_else(|| invalid("non-Unicode Windows environment name"))?;
        if key.is_empty() || !key.is_ascii() || key.contains('=') {
            return Err(invalid("unsupported Windows environment name"));
        }
        pairs.push((key.to_ascii_uppercase(), wide(name)?, wide(value)?));
    }
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    if pairs.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(invalid("duplicate Windows environment name"));
    }
    let mut block = Vec::new();
    for (_, mut key, value) in pairs {
        *key.last_mut().unwrap() = u16::from(b'=');
        block.extend(key);
        block.extend(value);
    }
    if block.is_empty() {
        block.push(0);
    }
    block.push(0);
    Ok(block)
}

pub(super) struct LaunchStdio<'a>([BorrowedHandle<'a>; 3]);

impl<'a> LaunchStdio<'a> {
    pub(super) fn new(
        stdin: BorrowedHandle<'a>,
        stdout: BorrowedHandle<'a>,
        stderr: BorrowedHandle<'a>,
    ) -> io::Result<Self> {
        let handles = [stdin, stdout, stderr];
        if handles
            .iter()
            .any(|handle| !is_pipe(handle.as_raw_handle()))
        {
            return Err(invalid("Windows fence requires three explicit stdio pipes"));
        }
        Ok(Self(handles))
    }

    fn duplicate_for_helper(&self, helper: HANDLE) -> io::Result<[usize; 3]> {
        let mut result = [0; 3];
        for (endpoint, slot) in self.0.iter().zip(&mut result) {
            let mut remote = null_mut();
            checked(unsafe {
                DuplicateHandle(
                    GetCurrentProcess(),
                    endpoint.as_raw_handle(),
                    helper,
                    &mut remote,
                    0,
                    1,
                    DUPLICATE_SAME_ACCESS,
                )
            })?;
            *slot = remote as usize;
        }
        Ok(result)
    }
}

fn is_pipe(raw: HANDLE) -> bool {
    !raw.is_null() && raw != INVALID_HANDLE_VALUE && unsafe { GetFileType(raw) } == FILE_TYPE_PIPE
}

fn verifier_pipe() -> io::Result<(File, File)> {
    let (mut reader, mut writer) = (null_mut(), null_mut());
    checked(unsafe { CreatePipe(&mut reader, &mut writer, null(), 0) })?;
    Ok((File::from(owned(reader)?), File::from(owned(writer)?)))
}

fn discard_available(pipe: &mut File) -> io::Result<bool> {
    let mut available = 0;
    if unsafe {
        PeekNamedPipe(
            pipe.as_raw_handle(),
            null_mut(),
            0,
            null_mut(),
            &mut available,
            null_mut(),
        )
    } == 0
    {
        let error = io::Error::last_os_error();
        return if error.raw_os_error() == Some(ERROR_BROKEN_PIPE as i32) {
            Ok(false)
        } else {
            Err(error)
        };
    }
    let mut buffer = [0; 8192];
    let count = (available as usize).min(buffer.len());
    if count == 0 {
        return Ok(false);
    }
    pipe.read(&mut buffer[..count]).map(|read| read != 0)
}

pub(super) fn with_verifier_stdio(
    launch: impl FnOnce(LaunchStdio<'_>) -> LaunchResult,
) -> LaunchResult {
    std::thread::scope(|scope| {
        let (stdin, input) = verifier_pipe()?;
        let (mut output, stdout) = verifier_pipe()?;
        let (mut errors, stderr) = verifier_pipe()?;
        drop(input);
        let stdio = LaunchStdio::new(stdin.as_handle(), stdout.as_handle(), stderr.as_handle())?;
        let (finished, completion) = std::sync::mpsc::channel::<()>();
        // WHY: unproven job emptiness can leave a writer open; verifier output is discarded, so EOF is not required.
        let drain =
            std::thread::Builder::new().spawn_scoped(scope, move || -> io::Result<()> {
                use std::sync::mpsc::{RecvTimeoutError, TryRecvError};
                while completion.try_recv() == Err(TryRecvError::Empty) {
                    let output = discard_available(&mut output)?;
                    let errors = discard_available(&mut errors)?;
                    if !output
                        && !errors
                        && completion.recv_timeout(WAIT_POLL) != Err(RecvTimeoutError::Timeout)
                    {
                        break;
                    }
                }
                Ok(())
            })?;
        let result = launch(stdio);
        drop(finished);
        let drained = drain
            .join()
            .map_err(|_| io::Error::other("Windows verifier output drain panicked"));
        Ok::<_, io::Error>(match result {
            Ok(SettledLaunch::Exited(code)) => Ok(SettledLaunch::from(
                drained.and_then(|drained| drained).map(|()| code),
            )),
            outcome => outcome,
        })
    })
    .unwrap_or_else(|error| Ok(SettledLaunch::Failed(error)))
}

type Request = (
    Vec<u16>,
    Vec<u16>,
    Vec<u16>,
    Vec<(OsString, OsString)>,
    Vec<u16>,
    Vec<u8>,
    Vec<u8>,
    Vec<Vec<u8>>,
    [usize; 3],
    Option<Vec<u8>>,
);

fn pipe_server(name: &str, owner: &str, user: &str) -> io::Result<File> {
    let desc = Descriptor::new(&format!("D:P(A;;GA;;;{owner})(A;;GRGW;;;{user})"))?;
    let pipe = owned(unsafe {
        CreateNamedPipeW(
            wide(name)?.as_ptr(),
            PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_NOWAIT | PIPE_REJECT_REMOTE_CLIENTS,
            1,
            MAX_CONFIG as u32 + 4,
            4096,
            0,
            &desc.attributes(false),
        )
    })?;
    Ok(File::from(pipe))
}

fn connect_expected(pipe: HANDLE, helper: u32, control: LaunchControl<'_>) -> io::Result<()> {
    loop {
        control.wait_slice()?;
        if unsafe { ConnectNamedPipe(pipe, null_mut()) } != 0 {
            break;
        }
        match io::Error::last_os_error()
            .raw_os_error()
            .map(|code| code as u32)
        {
            Some(ERROR_PIPE_CONNECTED) => break,
            Some(ERROR_PIPE_LISTENING) => control.pause()?,
            _ => return Err(io::Error::last_os_error()),
        }
    }
    let mut client = 0;
    checked(unsafe { GetNamedPipeClientProcessId(pipe, &mut client) })?;
    if client != helper {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unexpected Windows helper pipe client",
        ));
    }
    Ok(())
}

fn pipe_transfer(
    mut bytes: &mut [u8],
    control: LaunchControl<'_>,
    mut transfer: impl FnMut(&mut [u8]) -> io::Result<usize>,
) -> io::Result<()> {
    while !bytes.is_empty() {
        control.wait_slice()?;
        match transfer(bytes) {
            Ok(0) => control.pause()?,
            Ok(count) => bytes = &mut bytes[count..],
            Err(err) if err.raw_os_error() == Some(ERROR_NO_DATA as i32) => control.pause()?,
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

enum LaunchMode<'a> {
    Diagnostic {
        package: Option<&'a PackageSid>,
        lease: &'a Lease,
    },
    Workload {
        package: &'a PackageSid,
        policy: &'a VerifiedPolicy<'a>,
    },
}

impl LaunchMode<'_> {
    fn package(&self) -> Option<&PackageSid> {
        match self {
            Self::Diagnostic { package, .. } => *package,
            Self::Workload { package, .. } => Some(package),
        }
    }

    fn lease(&self) -> &Lease {
        match self {
            Self::Diagnostic { lease, .. } => lease,
            Self::Workload { policy, .. } => policy.lease(),
        }
    }

    fn revalidate_network(&self) -> io::Result<()> {
        match self {
            Self::Diagnostic { .. } => Ok(()),
            Self::Workload { package, policy } => policy.revalidate(package.as_bytes()),
        }
    }
}

pub(super) fn run_diagnostic(
    setup: &Setup,
    fixture_root: &Path,
    verifier: (u32, u32),
    cwd: &Path,
    lease: &Lease,
    package: Option<&PackageSid>,
) -> LaunchResult {
    run_diagnostic_prepared(setup, fixture_root, verifier, cwd, lease, package)
        .unwrap_or_else(|error| Ok(SettledLaunch::Failed(error)))
}

fn run_diagnostic_prepared(
    setup: &Setup,
    fixture_root: &Path,
    verifier: (u32, u32),
    cwd: &Path,
    lease: &Lease,
    package: Option<&PackageSid>,
) -> io::Result<LaunchResult> {
    let control = LaunchControl::diagnostic();
    let executable = std::env::current_exe()?;
    let _image = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(&executable)?;
    let command_line = super::probe::filesystem_command_line(&executable, fixture_root, verifier)?;
    Ok(with_verifier_stdio(|stdio| {
        run_launch(
            setup,
            &executable,
            &command_line,
            cwd,
            &[],
            LaunchMode::Diagnostic { package, lease },
            stdio,
            control,
            |_| Ok(()),
        )
    }))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_workload(
    setup: &Setup,
    executable: &Path,
    command_line: &[u16],
    cwd: &Path,
    environment: &[(OsString, OsString)],
    package: &PackageSid,
    policy: &VerifiedPolicy<'_>,
    stdio: LaunchStdio<'_>,
    control: LaunchControl<'_>,
    admit: impl FnOnce(NonZeroU32) -> io::Result<()>,
) -> LaunchResult {
    run_launch(
        setup,
        executable,
        command_line,
        cwd,
        environment,
        LaunchMode::Workload { package, policy },
        stdio,
        control,
        admit,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_launch(
    setup: &Setup,
    executable: &Path,
    command_line: &[u16],
    cwd: &Path,
    environment: &[(OsString, OsString)],
    mode: LaunchMode<'_>,
    stdio: LaunchStdio<'_>,
    control: LaunchControl<'_>,
    admit: impl FnOnce(NonZeroU32) -> io::Result<()>,
) -> LaunchResult {
    prepare_launch(
        setup,
        executable,
        command_line,
        cwd,
        environment,
        mode,
        stdio,
        control,
        admit,
    )
    .unwrap_or_else(|error| Ok(SettledLaunch::from(Err(error))))
}

#[allow(clippy::too_many_arguments)]
fn prepare_launch(
    setup: &Setup,
    executable: &Path,
    command_line: &[u16],
    cwd: &Path,
    environment: &[(OsString, OsString)],
    mode: LaunchMode<'_>,
    stdio: LaunchStdio<'_>,
    control: LaunchControl<'_>,
    admit: impl FnOnce(NonZeroU32) -> io::Result<()>,
) -> io::Result<LaunchResult> {
    let startup = control.for_startup();
    startup.wait_slice()?;
    mode.revalidate_network()?;
    let package = mode.package();
    if !executable.is_absolute() || !cwd.is_absolute() {
        return Err(invalid(
            "Windows launch requires absolute executable and working directory",
        ));
    }
    let cwd_pin = mode.lease().pin_working_directory(
        &setup.sid,
        package.map(|package| package.as_bytes()),
        cwd,
    )?;
    let line = command_line.strip_suffix(&[0]).unwrap_or(command_line);
    if line.is_empty() || line.contains(&0) || line.len() >= 32767 {
        return Err(invalid("invalid Windows launch command line"));
    }
    let broker = process_token(unsafe { GetCurrentProcess() }, TOKEN_QUERY)?;
    let broker_sid = user_sid(broker.as_raw_handle())?;
    if broker_sid == setup.sid {
        return Err(invalid(
            "Windows fence broker and workload identities must differ",
        ));
    }
    let broker_text = sid_text(&broker_sid)?;
    let user_text = sid_text(&setup.sid)?;
    let expected = restricted_sids(mode.lease().restricting_sids())?;
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let desktop_name = format!("CairnFence-{nonce}");
    let desktop_path = format!(
        "{}\\{desktop_name}",
        broker_station(broker.as_raw_handle())?
    );
    let _desktop = Desktop::new(&desktop_name, &broker_text, &user_text, &expected, package)?;
    let pipe_name = format!("{PIPE_PREFIX}{nonce}");
    let mut pipe = pipe_server(&pipe_name, &broker_text, &user_text)?;
    let job = mode.lease().job_handle();
    Ok(with_drained_job(job, |settlement| {
        startup.wait_slice()?;
        let mut helper = start_helper(
            setup,
            &pipe_name,
            &desktop_path,
            package.is_some(),
            HELPER,
            settlement,
        )?;
        helper.assign_to_job(job)?;
        let protective = Descriptor::new(&format!(
            "D:P(A;;GA;;;SY)(A;;GA;;;{broker_text})(A;;RC;;;OW)"
        ))?;
        kernel_dacl(helper.process.as_raw_handle(), &protective)?;
        kernel_dacl(helper.thread.as_raw_handle(), &protective)?;
        let request: Request = (
            wide(executable)?,
            line.iter().copied().chain([0]).collect(),
            wide(cwd)?,
            environment.to_vec(),
            wide(desktop_path)?,
            broker_sid,
            setup.sid.clone(),
            expected.clone(),
            stdio.duplicate_for_helper(helper.process.as_raw_handle())?,
            package.map(|package| package.as_bytes().to_vec()),
        );
        let mut config = serde_json::to_vec(&request)?;
        if config.len() > MAX_CONFIG {
            return Err(invalid("Windows launch configuration exceeds size limit"));
        }
        resume_suspended(helper.thread.as_raw_handle(), startup)?;
        connect_expected(pipe.as_raw_handle(), helper.pid, startup)?;
        require_helper_desktop(&mut pipe, startup)?;
        let mut length = (config.len() as u32).to_le_bytes();
        pipe_transfer(&mut length, startup, |bytes| pipe.write(bytes))?;
        // WHY: the helper can create the workload as soon as it reads the request, even if its reply is lost.
        settlement.unobserved_process = true;
        pipe_transfer(&mut config, startup, |bytes| pipe.write(bytes))?;
        let mut response = [0; 12];
        pipe_transfer(&mut response, startup, |bytes| pipe.read(bytes))?;
        let status = i32::from_le_bytes(response[..4].try_into().unwrap());
        if status != 0 {
            return Err(io::Error::other(format!(
                "Windows helper rejected the workload: {}",
                io::Error::from_raw_os_error(status)
            )));
        }
        let pid = NonZeroU32::new(u32::from_le_bytes(response[4..8].try_into().unwrap()))
            .ok_or_else(|| invalid("Windows helper did not create a suspended workload"))?;
        let tid = u32::from_le_bytes(response[8..].try_into().unwrap());
        if tid == 0 {
            return Err(invalid(
                "Windows helper did not create a suspended workload",
            ));
        }
        let process = owned(unsafe {
            OpenProcess(
                PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
                0,
                pid.get(),
            )
        })?;
        let mut member = 0;
        checked(unsafe { IsProcessInJob(process.as_raw_handle(), job, &mut member) })?;
        if member == 0 {
            return Err(invalid("Windows workload escaped launch job before resume"));
        }
        settlement.processes.push(process);
        settlement.unobserved_process = false;
        let process = settlement.processes.last().unwrap();
        let thread = owned(unsafe {
            OpenThread(
                THREAD_QUERY_LIMITED_INFORMATION | THREAD_SUSPEND_RESUME,
                0,
                tid,
            )
        })?;
        if unsafe { GetProcessIdOfThread(thread.as_raw_handle()) } != pid.get() {
            return Err(invalid(
                "Windows workload thread belongs to another process",
            ));
        }
        let token = process_token(process.as_raw_handle(), TOKEN_QUERY)?;
        verify_token(token.as_raw_handle(), &setup.sid, &expected, package)?;
        pipe_transfer(&mut [1], startup, |bytes| pipe.write(bytes))?;
        if startup.wait_exit(helper.process.as_raw_handle())? != 0 {
            return Err(invalid(
                "Windows launch helper failed before transferring workload",
            ));
        }
        admit_and_resume(
            thread.as_raw_handle(),
            startup,
            || admit(pid),
            || {
                mode.revalidate_network()?;
                cwd_pin.revalidate_directory()?;
                mode.lease().pin_working_directory(
                    &setup.sid,
                    package.map(|package| package.as_bytes()),
                    cwd,
                )?;
                Ok(())
            },
        )?;
        control.wait_exit(process.as_raw_handle())
    })
    .map(SettledLaunch::from))
}

struct LaunchAttributes {
    storage: Vec<usize>,
}

impl LaunchAttributes {
    fn new(
        handles: &mut [HANDLE],
        capabilities: Option<&mut SECURITY_CAPABILITIES>,
    ) -> io::Result<Self> {
        let count = 1 + u32::from(capabilities.is_some());
        let mut size = 0;
        unsafe { InitializeProcThreadAttributeList(null_mut(), count, 0, &mut size) };
        if size == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut storage = vec![0; size.div_ceil(size_of::<usize>())];
        checked(unsafe {
            InitializeProcThreadAttributeList(storage.as_mut_ptr().cast(), count, 0, &mut size)
        })?;
        let mut attributes = Self { storage };
        checked(unsafe {
            UpdateProcThreadAttribute(
                attributes.as_mut_ptr(),
                0,
                PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
                handles.as_mut_ptr().cast(),
                size_of_val(handles),
                null_mut(),
                null_mut(),
            )
        })?;
        if let Some(capabilities) = capabilities {
            checked(unsafe {
                UpdateProcThreadAttribute(
                    attributes.as_mut_ptr(),
                    0,
                    PROC_THREAD_ATTRIBUTE_SECURITY_CAPABILITIES as usize,
                    (capabilities as *mut SECURITY_CAPABILITIES).cast(),
                    size_of::<SECURITY_CAPABILITIES>(),
                    null_mut(),
                    null_mut(),
                )
            })?;
        }
        Ok(attributes)
    }

    fn as_mut_ptr(&mut self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.storage.as_mut_ptr().cast()
    }
}

impl Drop for LaunchAttributes {
    fn drop(&mut self) {
        unsafe { DeleteProcThreadAttributeList(self.as_mut_ptr()) };
    }
}

fn create_workload(pipe: &mut File) -> io::Result<(Suspended, u32)> {
    let mut length = [0; 4];
    pipe.read_exact(&mut length)?;
    let length = u32::from_le_bytes(length) as usize;
    if length > MAX_CONFIG {
        return Err(invalid("oversized Windows launch request"));
    }
    let mut data = vec![0; length];
    pipe.read_exact(&mut data)?;
    let (exe, mut command, cwd, entries, mut desktop, broker, user, roots, stdio, package): Request =
        serde_json::from_slice(&data)?;
    let current = process_token(unsafe { GetCurrentProcess() }, TOKEN_ALL_ACCESS)?;
    let expected = restricted_sids(&roots)?;
    let token = make_token(current.as_raw_handle(), &user, &expected)?;
    let broker = sid_text(&broker)?;
    let user = sid_text(&user)?;
    // WHY: the broker must reopen the specific suspended process and thread before acknowledging the handoff.
    let child = Descriptor::new(&format!(
        "D:P(A;;GA;;;SY)(A;;GA;;;{broker})(A;;0x00121000;;;{user})(A;;RC;;;OW)"
    ))?;
    let token_acl = Descriptor::new(&format!(
        "D:P(A;;GA;;;SY)(A;;GA;;;{user})(A;;0x0008;;;{broker})"
    ))?;
    kernel_dacl(token.as_raw_handle(), &token_acl)?;
    let mut handles = stdio.map(|handle| handle as HANDLE);
    for handle in handles {
        if !is_pipe(handle) {
            return Err(invalid(
                "Windows helper did not receive explicit stdio pipes",
            ));
        }
    }
    let package = package.as_deref().map(PackageSid::from_bytes).transpose()?;
    let local_app_data = package
        .as_ref()
        .map(PackageSid::profile_folder)
        .transpose()?
        .map(std::path::PathBuf::into_os_string);
    let env = workload_environment(entries, system_root()?, local_app_data)?;
    let mut capabilities = package.as_ref().map(|package| SECURITY_CAPABILITIES {
        AppContainerSid: package.as_ptr(),
        Capabilities: null_mut(),
        CapabilityCount: 0,
        Reserved: 0,
    });
    let mut attrs = LaunchAttributes::new(&mut handles, capabilities.as_mut())?;
    let mut startup: STARTUPINFOEXW = unsafe { zeroed() };
    startup.StartupInfo.cb = size_of_val(&startup) as u32;
    startup.StartupInfo.lpDesktop = desktop.as_mut_ptr();
    startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    startup.StartupInfo.hStdInput = handles[0];
    startup.StartupInfo.hStdOutput = handles[1];
    startup.StartupInfo.hStdError = handles[2];
    startup.lpAttributeList = attrs.as_mut_ptr();
    let mut pi: PROCESS_INFORMATION = unsafe { zeroed() };
    if [&exe, &command, &cwd, &desktop]
        .iter()
        .any(|buf| buf.last() != Some(&0) || buf[..buf.len() - 1].contains(&0))
    {
        return Err(invalid("invalid native Windows launch fields"));
    }
    let mut flags = CREATE_SUSPENDED | CREATE_UNICODE_ENVIRONMENT | EXTENDED_STARTUPINFO_PRESENT;
    // WHY: CREATE_NO_WINDOW prevented console-subsystem images from initializing under the packaged token.
    if package.is_none() {
        flags |= CREATE_NO_WINDOW;
    }
    checked(unsafe {
        CreateProcessAsUserW(
            token.as_raw_handle(),
            exe.as_ptr(),
            command.as_mut_ptr(),
            &child.attributes(false),
            &child.attributes(false),
            1,
            flags,
            env.as_ptr().cast(),
            cwd.as_ptr(),
            &startup.StartupInfo,
            &mut pi,
        )
    })?;
    let tid = pi.dwThreadId;
    Ok((Suspended::new(pi)?, tid))
}

fn launch_workload(pipe: &mut File) -> io::Result<()> {
    let (mut workload, tid) = match create_workload(pipe) {
        Ok(result) => result,
        Err(err) => {
            let mut response = [0u8; 12];
            let status = err.raw_os_error().unwrap_or(ERROR_INVALID_DATA as i32);
            response[..4].copy_from_slice(&status.to_le_bytes());
            let _ = pipe.write_all(&response);
            return Err(err);
        }
    };
    pipe.write_all(&0i32.to_le_bytes())?;
    pipe.write_all(&workload.pid.to_le_bytes())?;
    pipe.write_all(&tid.to_le_bytes())?;
    let mut ack = [0];
    pipe.read_exact(&mut ack)?;
    if ack != [1] {
        return Err(invalid("Windows broker refused the suspended workload"));
    }
    // WHY: the broker retains both handles and waits for this helper to exit before it resumes the workload.
    workload.armed = false;
    Ok(())
}

pub(super) fn run_profile_operation(
    setup: &Setup,
    _lease: &IdleLease,
    profile_name: &str,
    operation: ProfileOperation,
) -> io::Result<ProfileState> {
    PackageSid::derive(profile_name)?;
    let broker = process_token(unsafe { GetCurrentProcess() }, TOKEN_QUERY)?;
    let broker_sid = sid_text(&user_sid(broker.as_raw_handle())?)?;
    let user_sid = sid_text(&setup.sid)?;
    if broker_sid == user_sid {
        return Err(invalid(
            "Windows profile broker and dedicated identity must differ",
        ));
    }
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let desktop_name = format!("CairnProfile-{nonce}");
    let desktop_path = format!(
        "{}\\{desktop_name}",
        broker_station(broker.as_raw_handle())?
    );
    let _desktop = Desktop::new(&desktop_name, &broker_sid, &user_sid, &[], None)?;
    let pipe_name = format!("{PIPE_PREFIX}{nonce}");
    let mut pipe = pipe_server(&pipe_name, &broker_sid, &user_sid)?;
    let job = create_helper_job()?;
    let control = LaunchControl::diagnostic().for_startup();
    with_drained_job(job.as_raw_handle(), |settlement| {
        let mut helper = start_helper(
            setup,
            &pipe_name,
            &desktop_path,
            true,
            PROFILE_HELPER,
            settlement,
        )?;
        helper.assign_to_job(job.as_raw_handle())?;
        let mut config = serde_json::to_vec(&(profile_name, &setup.sid, operation))?;
        resume_suspended(helper.thread.as_raw_handle(), control)?;
        connect_expected(pipe.as_raw_handle(), helper.pid, control)?;
        require_helper_desktop(&mut pipe, control)?;
        pipe_transfer(&mut (config.len() as u32).to_le_bytes(), control, |bytes| {
            pipe.write(bytes)
        })?;
        pipe_transfer(&mut config, control, |bytes| pipe.write(bytes))?;
        let mut length = [0; 4];
        pipe_transfer(&mut length, control, |bytes| pipe.read(bytes))?;
        let length = u32::from_le_bytes(length) as usize;
        if length == 0 || length > MAX_CONFIG {
            return Err(invalid("invalid Windows profile helper response size"));
        }
        let mut response = vec![0; length];
        pipe_transfer(&mut response, control, |bytes| pipe.read(bytes))?;
        if control.wait_exit(helper.process.as_raw_handle())? != 0 {
            return Err(invalid("Windows profile helper did not exit successfully"));
        }
        let response: Result<ProfileState, String> = serde_json::from_slice(&response)?;
        response.map_err(io::Error::other)
    })?
}

fn launch_profile_operation(pipe: &mut File) -> io::Result<()> {
    let mut length = [0; 4];
    pipe.read_exact(&mut length)?;
    let length = u32::from_le_bytes(length) as usize;
    if length > MAX_CONFIG {
        return Err(invalid("oversized Windows profile helper request"));
    }
    let mut data = vec![0; length];
    pipe.read_exact(&mut data)?;
    let (name, expected_user, operation): (String, Vec<u8>, ProfileOperation) =
        serde_json::from_slice(&data)?;
    let result = (|| {
        let token = process_token(unsafe { GetCurrentProcess() }, TOKEN_QUERY)?;
        if user_sid(token.as_raw_handle())? != expected_user {
            return Err(invalid("unexpected dedicated profile helper identity"));
        }
        profile::operate(&name, operation)
    })();
    let response = serde_json::to_vec(&result.map_err(|error| error.to_string()))?;
    pipe.write_all(&(response.len() as u32).to_le_bytes())?;
    pipe.write_all(&response)
}

fn helper_dispatch(
    broker: u32,
    name: &str,
    desktop: &str,
    profile_operation: bool,
) -> io::Result<()> {
    let nonce = name
        .strip_prefix(PIPE_PREFIX)
        .ok_or_else(|| invalid("invalid Windows helper pipe"))?;
    if nonce.len() != 32 || !nonce.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(invalid("invalid Windows helper pipe nonce"));
    }
    let mut member = 0;
    checked(unsafe { IsProcessInJob(GetCurrentProcess(), null_mut(), &mut member) })?;
    if member == 0 {
        return Err(invalid("Windows helper was launched outside a job"));
    }
    let mut pipe = OpenOptions::new()
        .read(true)
        .write(true)
        .security_qos_flags(SECURITY_IDENTIFICATION)
        .open(name)?;
    let mut server = 0;
    checked(unsafe { GetNamedPipeServerProcessId(pipe.as_raw_handle(), &mut server) })?;
    if server != broker {
        return Err(invalid("unexpected Windows helper pipe server"));
    }
    let attached = verify_helper_desktop(desktop);
    pipe.write_all(&[u8::from(attached.is_ok())])?;
    attached?;
    if profile_operation {
        launch_profile_operation(&mut pipe)
    } else {
        launch_workload(&mut pipe)
    }
}

pub(crate) fn dispatch_helper() -> Option<i32> {
    let mut args = std::env::args_os().skip(1);
    let mode = args.next()?;
    let profile_operation = if mode == OsStr::new(PROFILE_HELPER) {
        true
    } else if mode == OsStr::new(HELPER) {
        false
    } else {
        return None;
    };
    let broker = args
        .next()
        .and_then(|arg| arg.to_str()?.parse::<u32>().ok());
    let pipe = args.next();
    let desktop = args.next();
    let result = match (
        broker,
        pipe.as_deref().and_then(OsStr::to_str),
        desktop.as_deref().and_then(OsStr::to_str),
        args.next(),
    ) {
        (Some(broker), Some(pipe), Some(desktop), None) if broker != 0 => {
            helper_dispatch(broker, pipe, desktop, profile_operation)
        }
        _ => Err(invalid("invalid internal Windows helper arguments")),
    };
    Some(if result.is_ok() { 0 } else { 1 })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn station_name_is_bound_to_the_logon_sid() {
        assert_eq!(
            logon_station_name("S-1-5-5-17-255").unwrap(),
            "Service-0x11-ff$"
        );
        for sid in ["S-1-5-18", "S-1-5-5-0", "S-1-5-5-0-4294967296", "WinSta0"] {
            assert!(logon_station_name(sid).is_err());
        }
    }

    fn duplicate_stdio_in_test_process(stdio: LaunchStdio<'_>) -> [File; 3] {
        stdio
            .duplicate_for_helper(unsafe { GetCurrentProcess() })
            .unwrap()
            .map(|handle| File::from(owned(handle as HANDLE).unwrap()))
    }

    #[test]
    fn broker_stdio_explicit_pipe_roundtrip() {
        let (stdin, mut input) = verifier_pipe().unwrap();
        let (output, stdout) = verifier_pipe().unwrap();
        let (errors, stderr) = verifier_pipe().unwrap();
        let stdio =
            LaunchStdio::new(stdin.as_handle(), stdout.as_handle(), stderr.as_handle()).unwrap();
        let [child_in, mut child_out, mut child_err] = duplicate_stdio_in_test_process(stdio);
        drop((stdin, stdout, stderr));
        input.write_all(b"in").unwrap();
        drop(input);
        child_out.write_all(b"out").unwrap();
        child_err.write_all(b"err").unwrap();
        drop((child_out, child_err));
        for (reader, expected) in [(child_in, &b"in"[..]), (output, b"out"), (errors, b"err")] {
            let mut actual = Vec::new();
            (&reader).read_to_end(&mut actual).unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn broker_stdio_rejects_a_disk_file_in_every_slot() {
        let (stdin, stdout) = verifier_pipe().unwrap();
        let file = File::open(std::env::current_exe().unwrap()).unwrap();
        for index in 0..3 {
            let mut handles = [stdin.as_handle(), stdout.as_handle(), stdout.as_handle()];
            handles[index] = file.as_handle();
            let [stdin, stdout, stderr] = handles;
            assert!(matches!(
                LaunchStdio::new(stdin, stdout, stderr),
                Err(error) if error.kind() == io::ErrorKind::InvalidData
            ));
        }
    }

    #[test]
    fn broker_stdio_verifier_gets_eof_and_drains_both_streams() {
        let (mut claim_reader, mut claim_writer) = verifier_pipe().unwrap();
        claim_writer.write_all(b"unrelated claim").unwrap();
        let status = with_verifier_stdio(|stdio| {
            Ok(SettledLaunch::from((|| {
                let [mut stdin, mut stdout, mut stderr] = duplicate_stdio_in_test_process(stdio);
                assert_eq!(stdin.read(&mut [0])?, 0);
                let payload = [42; 64 * 1024];
                stderr.write_all(&payload)?;
                stdout.write_all(&payload)?;
                Ok(17)
            })()))
        })
        .unwrap();
        assert!(matches!(status, SettledLaunch::Exited(17)));
        drop(claim_writer);
        let mut claim = Vec::new();
        claim_reader.read_to_end(&mut claim).unwrap();
        assert_eq!(claim, b"unrelated claim");
    }

    #[test]
    fn windows_environment_is_explicit_sorted_and_double_terminated() {
        let entries = [("z", ""), ("alpha", "value")].map(|(key, val)| (key.into(), val.into()));
        assert_eq!(
            environment_block(&entries).unwrap(),
            "alpha=value\0z=\0\0".encode_utf16().collect::<Vec<_>>()
        );
        let duplicate =
            [("Path", "one"), ("PATH", "two")].map(|(key, val)| (key.into(), val.into()));
        assert!(environment_block(&duplicate).is_err());
        assert_eq!(environment_block(&[]).unwrap(), [0, 0]);
    }

    #[test]
    fn package_environment_only_contains_explicit_entries_and_dedicated_paths() {
        let root = OsString::from(r"C:\Windows");
        let local = OsString::from(r"C:\Dedicated\Package\AC");
        let entries = vec![("CAIRN_FIXTURE".into(), "checked".into())];
        assert_eq!(
            workload_environment(entries, root.clone(), Some(local.clone())).unwrap(),
            "CAIRN_FIXTURE=checked\0LOCALAPPDATA=C:\\Dedicated\\Package\\AC\0SystemRoot=C:\\Windows\0\0"
                .encode_utf16()
                .collect::<Vec<_>>()
        );
        for key in ["SYSTEMROOT", "localappdata"] {
            assert!(workload_environment(
                vec![(key.into(), "parent".into())],
                root.clone(),
                Some(local.clone()),
            )
            .is_err());
        }
    }

    #[test]
    fn launch_pipe_checks_the_kernel_client_pid() {
        let current = process_token(unsafe { GetCurrentProcess() }, TOKEN_QUERY).unwrap();
        let user = sid_text(&user_sid(current.as_raw_handle()).unwrap()).unwrap();
        for expected in [std::process::id(), 0] {
            let name = format!("{PIPE_PREFIX}{}", uuid::Uuid::new_v4().simple());
            let server = pipe_server(&name, &user, &user).unwrap();
            let _client = OpenOptions::new()
                .read(true)
                .write(true)
                .security_qos_flags(SECURITY_IDENTIFICATION)
                .open(name)
                .unwrap();
            let result = connect_expected(
                server.as_raw_handle(),
                expected,
                LaunchControl::until(Instant::now() + Duration::from_secs(2)),
            );
            if expected == 0 {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
            } else {
                result.unwrap();
            }
        }
    }

    fn suspended_fixture(args: &str) -> Suspended {
        let environment =
            environment_block(&[("CAIRN_TEST_JOB_FIXTURE".into(), "1".into())]).unwrap();
        let mut pi: PROCESS_INFORMATION = unsafe { zeroed() };
        let mut startup: STARTUPINFOW = unsafe { zeroed() };
        startup.cb = size_of_val(&startup) as u32;
        let exe = wide(std::env::current_exe().unwrap()).unwrap();
        let mut command = wide(format!("cairn-token-test {args}")).unwrap();
        checked(unsafe {
            CreateProcessW(
                exe.as_ptr(),
                command.as_mut_ptr(),
                null(),
                null(),
                0,
                CREATE_SUSPENDED | CREATE_NO_WINDOW | CREATE_UNICODE_ENVIRONMENT,
                environment.as_ptr().cast(),
                null(),
                &startup,
                &mut pi,
            )
        })
        .unwrap();
        Suspended::new(pi).unwrap()
    }

    #[test]
    fn launch_fixture_body() {
        if std::env::var_os("CAIRN_TEST_JOB_FIXTURE").is_some() {
            // WHY: only the child process a job test starts sleeps here, so that the job has something to end.
            std::thread::sleep(Duration::from_secs(15));
        }
    }

    #[test]
    fn closing_the_job_terminates_its_suspended_fixture() {
        let mut fixture = suspended_fixture("--list");
        let job = create_helper_job().unwrap();
        fixture.assign_to_job(job.as_raw_handle()).unwrap();
        drop(job);
        wait_exit(fixture.process.as_raw_handle(), 5_000).unwrap();
    }

    #[test]
    fn launch_control_distinguishes_exit_stop_timeout_and_failed_start() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let mut unrelated = suspended_fixture("--list");
        let unrelated_job = create_helper_job().unwrap();
        unrelated
            .assign_to_job(unrelated_job.as_raw_handle())
            .unwrap();

        for expected in [
            None,
            Some(io::ErrorKind::Interrupted),
            Some(io::ErrorKind::TimedOut),
            Some(io::ErrorKind::InvalidData),
        ] {
            let args = if expected.is_none() {
                "--list".to_owned()
            } else {
                format!(
                    "--exact {}::launch_fixture_body",
                    module_path!().split_once("::").unwrap().1
                )
            };
            let job = create_helper_job().unwrap();
            let mut fixture = suspended_fixture(&args);
            let start = Instant::now();
            let stop = AtomicBool::new(false);
            let control = LaunchControl {
                stop_requested: &|| stop.load(Ordering::Acquire),
                deadline: Some(start + Duration::from_secs(5)),
            };
            let result = std::thread::scope(|scope| {
                with_drained_job(job.as_raw_handle(), |settlement| {
                    fixture.assign_to_job(job.as_raw_handle())?;
                    settlement.processes.push(fixture.process.try_clone()?);
                    assert_eq!(active_job_processes(job.as_raw_handle()).unwrap(), 1);
                    if expected == Some(io::ErrorKind::InvalidData) {
                        return Err(invalid("fixture refused before resume"));
                    }
                    resume_suspended(fixture.thread.as_raw_handle(), control)?;
                    if expected == Some(io::ErrorKind::Interrupted) {
                        scope.spawn(|| {
                            std::thread::sleep(Duration::from_millis(75));
                            stop.store(true, Ordering::Release);
                        });
                    }
                    let control = if expected == Some(io::ErrorKind::TimedOut) {
                        LaunchControl::until(Instant::now() + Duration::from_millis(75))
                    } else {
                        control
                    };
                    control.wait_exit(fixture.process.as_raw_handle())
                })
            });
            let outcome = result.map(SettledLaunch::from).unwrap();
            assert!(matches!(
                (expected, outcome),
                (None, SettledLaunch::Exited(0))
                    | (
                        Some(io::ErrorKind::Interrupted),
                        SettledLaunch::Cancelled(_)
                    )
                    | (Some(io::ErrorKind::TimedOut), SettledLaunch::TimedOut(_))
                    | (Some(io::ErrorKind::InvalidData), SettledLaunch::Failed(_))
            ));
            assert_eq!(active_job_processes(job.as_raw_handle()).unwrap(), 0);
            assert_eq!(
                unsafe { WaitForSingleObject(fixture.process.as_raw_handle(), 0) },
                WAIT_OBJECT_0
            );
            assert_eq!(
                active_job_processes(unrelated_job.as_raw_handle()).unwrap(),
                1
            );
            assert!(start.elapsed() < Duration::from_secs(5));
        }
        drain_job(
            unrelated_job.as_raw_handle(),
            std::slice::from_ref(&unrelated.process),
        )
        .unwrap();
    }

    #[test]
    fn launch_control_checks_stop_before_resuming() {
        let job = create_helper_job().unwrap();
        let mut fixture = suspended_fixture("--list");
        let error = with_drained_job(job.as_raw_handle(), |settlement| {
            fixture.assign_to_job(job.as_raw_handle())?;
            settlement.processes.push(fixture.process.try_clone()?);
            let control = LaunchControl {
                stop_requested: &|| true,
                deadline: None,
            };
            resume_suspended(fixture.thread.as_raw_handle(), control)
        })
        .unwrap()
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        assert_eq!(active_job_processes(job.as_raw_handle()).unwrap(), 0);
        assert_eq!(wait_exit(fixture.process.as_raw_handle(), 0).unwrap(), 1);
    }

    #[test]
    fn suspended_workload_refusal_settles_its_exact_job() {
        for refuse_admission in [true, false] {
            let job = create_helper_job().unwrap();
            let mut fixture = suspended_fixture("--list");
            let error = with_drained_job(job.as_raw_handle(), |settlement| {
                fixture.assign_to_job(job.as_raw_handle())?;
                settlement.processes.push(fixture.process.try_clone()?);
                admit_and_resume(
                    fixture.thread.as_raw_handle(),
                    LaunchControl::diagnostic(),
                    || {
                        if refuse_admission {
                            Err(io::ErrorKind::PermissionDenied.into())
                        } else {
                            Ok(())
                        }
                    },
                    || {
                        assert!(!refuse_admission);
                        Err(io::ErrorKind::InvalidData.into())
                    },
                )
            })
            .unwrap()
            .unwrap_err();
            let expected = if refuse_admission {
                io::ErrorKind::PermissionDenied
            } else {
                io::ErrorKind::InvalidData
            };
            assert_eq!(error.kind(), expected);
            assert_eq!(active_job_processes(job.as_raw_handle()).unwrap(), 0);
            assert_eq!(wait_exit(fixture.process.as_raw_handle(), 0).unwrap(), 1);
        }
    }

    #[test]
    fn broker_stdio_error_returns_even_if_a_writer_stays_open() {
        let mut retained = None;
        let start = Instant::now();
        let job = create_helper_job().unwrap();
        let result = with_verifier_stdio(|stdio| {
            retained = Some(duplicate_stdio_in_test_process(stdio));
            with_drained_job(job.as_raw_handle(), |settlement| {
                settlement.unobserved_process = true;
                Err(io::Error::new(io::ErrorKind::Interrupted, "stop"))
            })
            .map(SettledLaunch::from)
        });
        assert_eq!(active_job_processes(job.as_raw_handle()).unwrap(), 0);
        let error = result.unwrap_err();
        assert_eq!(error.launch.unwrap().kind(), io::ErrorKind::Interrupted);
        assert!(error.source.to_string().contains("unobserved process"));
        assert!(retained.is_some());
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn diagnostic_settles_cancelled_launch_only_with_cleanup_proof() -> io::Result<()> {
        for unobserved in [false, true] {
            let temp = tempfile::tempdir()?;
            let state = temp.path().join("state");
            std::fs::create_dir(&state)?;
            let fixture = super::super::probe::Fixture::new(temp.path())?;
            let root = fixture.root().to_owned();
            let lease = Lease::prepare(&state, &root_sid(), &[fixture.worktree()], &[], &[])?;
            let job = lease.job_handle();
            let mut process = suspended_fixture("--list");
            let launch = with_drained_job(job, |settlement| {
                process.assign_to_job(job)?;
                settlement.unobserved_process = unobserved;
                if !unobserved {
                    settlement.processes.push(process.process.try_clone()?);
                }
                Err(io::Error::new(io::ErrorKind::Interrupted, "stop"))
            })
            .map(SettledLaunch::from);
            assert_eq!(active_job_processes(job)?, 0);
            let error = super::super::settle_probe(fixture, lease, launch)
                .err()
                .unwrap();
            assert_eq!(wait_exit(process.process.as_raw_handle(), 5_000)?, 1);
            if unobserved {
                assert_eq!(error.kind(), io::ErrorKind::Other);
                assert!(IdleLease::acquire(&state).is_err());
                assert!(root.is_dir());
            } else {
                assert_eq!(error.kind(), io::ErrorKind::Interrupted);
                drop(IdleLease::acquire(&state)?);
                assert!(!root.exists());
            }
        }
        Ok(())
    }

    #[test]
    fn restrictions_are_read_back_from_the_kernel() {
        let original = process_token(unsafe { GetCurrentProcess() }, TOKEN_ALL_ACCESS).unwrap();
        let user = user_sid(original.as_raw_handle()).unwrap();
        let expected = restricted_sids(&[root_sid()]).unwrap();
        let restricted = make_token(original.as_raw_handle(), &user, &expected).unwrap();
        verify_token(restricted.as_raw_handle(), &user, &expected, None).unwrap();
        let package = PackageSid::derive("Cairn.Token-Test").unwrap();
        assert!(
            verify_token(restricted.as_raw_handle(), &user, &expected, Some(&package)).is_err()
        );
        assert!(verify_token(original.as_raw_handle(), &user, &expected, None).is_err());
    }

    fn root_sid() -> Vec<u8> {
        let mut bytes = vec![1, 4, 0, 0, 0, 0, 0, 0];
        bytes.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
        bytes
    }

    #[test]
    fn only_distinct_lease_sids_are_accepted() {
        let root = root_sid();
        assert!(restricted_sids(&[]).is_err());
        assert!(restricted_sids(&[root.clone(), root]).is_err());
        assert!(restricted_sids(&[vec![1, 255, 0, 0, 0, 0, 0, 0]]).is_err());
        for broad in [WinLocalServiceSid, WinWorldSid, WinRestrictedCodeSid] {
            assert!(restricted_sids(&[known_sid(broad).unwrap()]).is_err());
        }
        assert_eq!(restricted_sids(&[root_sid()]).unwrap().len(), 1);
    }
}
