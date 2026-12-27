use std::ffi::OsString;
use std::io;
use std::os::windows::ffi::OsStringExt;
use std::path::PathBuf;
use std::ptr::null_mut;

use windows_sys::Win32::Foundation::ERROR_ALREADY_EXISTS;
use windows_sys::Win32::Security::Isolation::{
    CreateAppContainerProfile, DeriveAppContainerSidFromAppContainerName, GetAppContainerFolderPath,
};
use windows_sys::Win32::Security::{EqualSid, FreeSid, GetLengthSid, IsValidSid, PSID};
use windows_sys::Win32::System::Com::CoTaskMemFree;

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
pub(super) enum ProfileOperation {
    Provision,
    Verify,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) enum ProfileState {
    Created,
    AlreadyExists,
    Verified,
}

pub(super) fn operate(name: &str, operation: ProfileOperation) -> io::Result<ProfileState> {
    let package = PackageSid::derive(name)?;
    if let ProfileOperation::Verify = operation {
        package.profile_folder()?;
        return Ok(ProfileState::Verified);
    }
    let name_utf16: Vec<u16> = name.encode_utf16().chain([0]).collect();
    let mut created = null_mut();
    let status = unsafe {
        CreateAppContainerProfile(
            name_utf16.as_ptr(),
            name_utf16.as_ptr(),
            name_utf16.as_ptr(),
            std::ptr::null(),
            0,
            &mut created,
        )
    };
    let matches = !created.is_null() && unsafe { EqualSid(created, package.as_ptr()) } != 0;
    if !created.is_null() {
        unsafe { FreeSid(created) };
    }
    let state = match status {
        0 if matches => ProfileState::Created,
        0 => {
            return Err(io::Error::other(format!(
            "AppContainer profile {name} was created with unverified identity; retained for review"
        )))
        }
        code if code as u32 == 0x8007_0000 | ERROR_ALREADY_EXISTS => ProfileState::AlreadyExists,
        code => {
            return Err(io::Error::other(format!(
                "create AppContainer profile {name}: HRESULT 0x{code:08x}"
            )))
        }
    };
    package.profile_folder().map_err(|error| io::Error::other(format!(
        "AppContainer profile {name} ({state:?}) could not be verified: {error}; retained for review"
    )))?;
    Ok(state)
}

#[derive(Clone, PartialEq, Eq)]
#[repr(align(4))]
pub(super) struct PackageSid([u8; 40]);

impl PackageSid {
    pub(super) fn derive(name: &str) -> io::Result<Self> {
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'-')
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid AppContainer profile name",
            ));
        }
        let name: Vec<_> = name.encode_utf16().chain([0]).collect();
        let mut sid = null_mut();
        let status = unsafe { DeriveAppContainerSidFromAppContainerName(name.as_ptr(), &mut sid) };
        if status < 0 {
            return Err(io::Error::other(format!(
                "derive AppContainer package SID: HRESULT 0x{status:08x}"
            )));
        }
        if sid.is_null() {
            return Err(io::Error::other("AppContainer package SID not returned"));
        }
        let result = if unsafe { IsValidSid(sid) } != 0 {
            Self::from_bytes(unsafe {
                std::slice::from_raw_parts(sid.cast(), GetLengthSid(sid) as usize)
            })
        } else {
            Err(io::Error::other("invalid derived AppContainer package SID"))
        };
        unsafe { FreeSid(sid) };
        result
    }

    pub(super) fn from_bytes(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != 40 || bytes[..12] != [1, 8, 0, 0, 0, 0, 0, 15, 2, 0, 0, 0] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected an AppContainer package SID",
            ));
        }
        Ok(Self(bytes.try_into().map_err(|_| {
            io::Error::other("invalid package SID length")
        })?))
    }

    pub(super) fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub(super) fn profile_folder(&self) -> io::Result<PathBuf> {
        let sid_text = super::token::sid_text(self.as_bytes())?;
        let sid_text: Vec<u16> = sid_text.encode_utf16().chain([0]).collect();
        let mut path = null_mut();
        let status = unsafe { GetAppContainerFolderPath(sid_text.as_ptr(), &mut path) };
        if status < 0 || path.is_null() {
            return Err(io::Error::other(format!(
                "resolve provisioned AppContainer profile folder: HRESULT 0x{status:08x}"
            )));
        }
        let len = (0..).take_while(|i| unsafe { *path.add(*i) != 0 }).count();
        let folder = PathBuf::from(OsString::from_wide(unsafe {
            std::slice::from_raw_parts(path, len)
        }));
        unsafe { CoTaskMemFree(path.cast()) };
        if !folder.is_absolute() || !folder.metadata()?.is_dir() {
            return Err(io::Error::other(
                "AppContainer profile folder is not provisioned",
            ));
        }
        Ok(folder)
    }

    pub(super) fn as_ptr(&self) -> PSID {
        self.0.as_ptr().cast_mut().cast()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_derivation_yields_one_exact_package_sid() {
        let sid = PackageSid::derive("Cairn.Test-Package").unwrap();
        assert!(sid == PackageSid::derive("Cairn.Test-Package").unwrap());
        assert!(sid != PackageSid::derive("Cairn.Other-Package").unwrap());
        assert!(PackageSid::from_bytes(&sid.as_bytes()[..39]).is_err());
        assert!(PackageSid::from_bytes(&[1, 1, 0, 0, 0, 0, 0, 15, 2, 0, 0, 0]).is_err());
        assert!(PackageSid::derive("Cairn\0Other").is_err());
    }
}
