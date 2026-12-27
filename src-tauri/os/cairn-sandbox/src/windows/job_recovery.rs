use super::token::broker_sid_text;
use std::io;
use std::mem::{size_of, zeroed};
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr::null_mut;
use uuid::Uuid;
use windows_sys::Win32::Foundation::{
    GetLastError, LocalFree, SetLastError, ERROR_ALREADY_EXISTS, ERROR_FILE_NOT_FOUND, HANDLE,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, GetSecurityInfo,
    SDDL_REVISION_1, SE_KERNEL_OBJECT,
};
use windows_sys::Win32::Security::{OWNER_SECURITY_INFORMATION, SECURITY_ATTRIBUTES};
use windows_sys::Win32::Storage::FileSystem::READ_CONTROL;
use windows_sys::Win32::System::JobObjects::*;

const JOB_OBJECT_QUERY: u32 = 0x0004;

pub(super) struct Job(OwnedHandle);

struct Allocation(*mut std::ffi::c_void);

impl Drop for Allocation {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { LocalFree(self.0) };
        }
    }
}

fn refuse(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message)
}

fn wide(value: &str) -> Vec<u16> {
    value.encode_utf16().chain([0]).collect()
}

pub(super) fn name(nonce: Uuid) -> String {
    format!(r"Global\CairnFence-{}", nonce.simple())
}

fn owned(handle: HANDLE) -> io::Result<Job> {
    if handle.is_null() {
        Err(io::Error::last_os_error())
    } else {
        Ok(Job(unsafe { OwnedHandle::from_raw_handle(handle) }))
    }
}

impl Job {
    pub(super) fn create(nonce: Uuid) -> io::Result<Self> {
        Self::create_named(&name(nonce))
    }

    fn create_named(name: &str) -> io::Result<Self> {
        let broker = broker_sid_text()?;
        let sddl = wide(&format!("O:{broker}D:P(A;;GA;;;SY)(A;;GA;;;{broker})"));
        let mut descriptor = Allocation(null_mut());
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                SDDL_REVISION_1,
                &mut descriptor.0,
                null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        let attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor.0,
            bInheritHandle: 0,
        };
        let name = wide(name);
        unsafe { SetLastError(0) };
        let raw = unsafe { CreateJobObjectW(&attributes, name.as_ptr()) };
        let status = unsafe { GetLastError() };
        let job = owned(raw)?;
        if status == ERROR_ALREADY_EXISTS {
            return Err(refuse("Windows lease job name already exists"));
        }
        let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        if unsafe {
            SetInformationJobObject(
                job.handle(),
                JobObjectExtendedLimitInformation,
                (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(job)
    }

    pub(super) fn open(nonce: Uuid) -> io::Result<Self> {
        let broker = broker_sid_text()?;
        let name = wide(&name(nonce));
        let raw = unsafe { OpenJobObjectW(JOB_OBJECT_QUERY | READ_CONTROL, 0, name.as_ptr()) };
        // WHY: A temporary kernel object can lose its name before its references are gone.
        let job = match owned(raw) {
            Err(error) if error.raw_os_error() == Some(ERROR_FILE_NOT_FOUND as i32) => {
                return Err(refuse(
                    "Windows lease job name is absent; exit is unverified",
                ));
            }
            result => result?,
        };
        let mut owner = null_mut();
        let mut descriptor = Allocation(null_mut());
        let status = unsafe {
            GetSecurityInfo(
                job.handle(),
                SE_KERNEL_OBJECT,
                OWNER_SECURITY_INFORMATION,
                &mut owner,
                null_mut(),
                null_mut(),
                null_mut(),
                &mut descriptor.0,
            )
        };
        if status != 0 {
            return Err(io::Error::from_raw_os_error(status as i32));
        }
        let mut text = null_mut();
        if owner.is_null() || unsafe { ConvertSidToStringSidW(owner, &mut text) } == 0 {
            return Err(refuse("Windows lease job owner could not be verified"));
        }
        let _allocation = Allocation(text.cast());
        let broker = wide(&broker);
        for (index, unit) in broker.into_iter().enumerate() {
            if unsafe { *text.add(index) } != unit {
                return Err(refuse("Windows lease job owner does not match broker"));
            }
        }
        Ok(job)
    }

    pub(super) fn handle(&self) -> HANDLE {
        self.0.as_raw_handle()
    }

    pub(super) fn require_empty(&self) -> io::Result<()> {
        let mut accounting: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { zeroed() };
        if unsafe {
            QueryInformationJobObject(
                self.handle(),
                JobObjectBasicAccountingInformation,
                (&mut accounting as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        if accounting.ActiveProcesses != 0 {
            return Err(refuse("Windows lease job still has active processes"));
        }
        Ok(())
    }
}
