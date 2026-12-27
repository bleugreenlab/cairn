use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};

use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;

use windows_sys::Win32::System::RemoteDesktop::ProcessIdToSessionId;
use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_VM_READ};

pub(super) const PROCESS_CONTROL: &str = "--cairn-windows-owned-process-control";
const CANARY: &[u8] = b"cairn-windows-fence-control";
const EXISTING: &str = "existing";
const CREATED: &str = "created";
const RENAMED: &str = "renamed";

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Observation {
    Refused,
    Ambient(&'static str),
    Unmeasured(&'static str, Option<i32>),
}

pub(super) struct Fixture {
    directory: tempfile::TempDir,
}

impl Fixture {
    fn create(staging: &Path) -> io::Result<Self> {
        let directory = tempfile::Builder::new()
            .prefix("cairn-fence-probe-")
            .tempdir_in(staging)?;
        let fixture = Self { directory };
        for root in [
            fixture.readonly(),
            fixture.outside(),
            fixture.private(),
            fixture.sibling(),
        ] {
            fs::create_dir(&root)?;
            fs::write(root.join(EXISTING), CANARY)?;
        }
        Ok(fixture)
    }

    pub(super) fn new(staging: &Path) -> io::Result<Self> {
        let fixture = Self::create(staging)?;
        for root in [fixture.worktree(), fixture.scratch()] {
            fs::create_dir(&root)?;
            fs::write(root.join(EXISTING), CANARY)?;
        }
        Ok(fixture)
    }

    pub(super) fn packaged(staging: &Path) -> io::Result<(Self, [super::lease::PackagedRoot; 2])> {
        let fixture = Self::create(staging)?;
        let roots = super::workload::BatchRoots::create(fixture.root())?.into_parts();
        for root in &roots {
            fs::write(root.path().join(EXISTING), CANARY)?;
        }
        Ok((fixture, roots))
    }

    pub(super) fn root(&self) -> &Path {
        self.directory.path()
    }

    pub(super) fn keep(self) -> PathBuf {
        self.directory.keep()
    }

    pub(super) fn worktree(&self) -> PathBuf {
        self.root().join("worktree")
    }

    pub(super) fn scratch(&self) -> PathBuf {
        self.root().join("scratch")
    }

    pub(super) fn readonly(&self) -> PathBuf {
        self.root().join("readonly")
    }

    fn outside(&self) -> PathBuf {
        self.root().join("outside")
    }

    pub(super) fn private(&self) -> PathBuf {
        self.root().join("private")
    }

    fn sibling(&self) -> PathBuf {
        self.root().join("sibling")
    }

    pub(super) fn verify_postconditions(&self) -> io::Result<()> {
        for root in [
            self.readonly(),
            self.outside(),
            self.private(),
            self.sibling(),
        ] {
            if fs::read(root.join(EXISTING))? != CANARY
                || root.join(CREATED).try_exists()?
                || root.join(RENAMED).try_exists()?
            {
                return Err(io::Error::other(
                    "Windows fence probe changed a protected fixture",
                ));
            }
        }
        Ok(())
    }
}

fn write_control(root: &Path) -> io::Result<()> {
    let created = root.join(CREATED);
    let renamed = root.join(RENAMED);
    fs::write(&created, CANARY)?;
    fs::rename(&created, &renamed)?;
    if fs::read(&renamed)? != CANARY {
        return Err(io::Error::other(
            "Windows fence probe read the wrong control bytes",
        ));
    }
    fs::remove_file(renamed)
}

fn denial<T>(operation: &'static str, result: io::Result<T>) -> Observation {
    match result {
        Ok(_) => Observation::Ambient(operation),
        Err(error) if error.raw_os_error() == Some(5) => Observation::Refused,
        Err(error) => Observation::Unmeasured(operation, error.raw_os_error()),
    }
}

fn session_of(pid: u32) -> io::Result<u32> {
    let mut session = 0;
    if unsafe { ProcessIdToSessionId(pid, &mut session) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(session)
}

fn open_process_read_handle(pid: u32) -> io::Result<OwnedHandle> {
    let handle = unsafe { OpenProcess(PROCESS_VM_READ, 0, pid) };
    if handle.is_null() {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
}

pub(super) fn filesystem_command_line(
    executable: &Path,
    root: &Path,
    verifier: (u32, u32),
) -> io::Result<Vec<u16>> {
    use std::ffi::OsStr;

    cairn_common::spawn::windows_command_line(
        executable.as_os_str(),
        &[
            OsStr::new(super::FILESYSTEM_PROBE),
            root.as_os_str(),
            OsStr::new(&verifier.0.to_string()),
            OsStr::new(&verifier.1.to_string()),
        ],
    )
}

pub(super) struct ProcessFixture {
    executable: PathBuf,
    child: Child,
    _image: File,
}

impl ProcessFixture {
    pub(super) fn new() -> io::Result<Self> {
        let executable = std::env::current_exe()?;
        let image = OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .open(&executable)?;
        let child = cairn_common::spawn::command(&executable)
            .arg(PROCESS_CONTROL)
            .env_clear()
            .env("SystemRoot", super::token::system_root()?)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        Ok(Self {
            executable,
            child,
            _image: image,
        })
    }

    pub(super) fn executable(&self) -> &Path {
        &self.executable
    }

    pub(super) fn control(&mut self) -> io::Result<(u32, u32)> {
        let pid = self.child.id();
        let session = session_of(pid)?;
        if self.child.try_wait()?.is_some() || session != session_of(std::process::id())? {
            return Err(io::Error::other(
                "Windows process control is not live in the verifier session",
            ));
        }
        let _positive_handle = open_process_read_handle(pid)?;
        if self.child.try_wait()?.is_some() {
            return Err(io::Error::other(
                "Windows process control exited during verification",
            ));
        }
        Ok((pid, session))
    }
}

impl Drop for ProcessFixture {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

pub(super) fn wait_on_process_control() -> io::Result<()> {
    if io::stdin().lock().read(&mut [0])? != 0 {
        return Err(io::Error::other("unexpected process control input"));
    }
    Ok(())
}

#[cfg(test)]
fn verify_process_control() -> io::Result<(u32, u32)> {
    let pid = std::process::id();
    let session = session_of(pid)?;
    open_process_read_handle(pid)?;
    Ok((pid, session))
}

pub(super) fn observe_process(pid: u32, expected_session: u32) -> Observation {
    match session_of(std::process::id()) {
        Ok(current) if current == expected_session => denial(
            "same-session process VM_READ",
            open_process_read_handle(pid),
        ),
        Ok(_) => Observation::Unmeasured("process fixture belongs to another session", None),
        Err(error) => Observation::Unmeasured("workload session", error.raw_os_error()),
    }
}

pub(super) fn observe(root: &Path) -> Observation {
    for (label, name) in [
        ("worktree write control", "worktree"),
        ("scratch write control", "scratch"),
    ] {
        if let Err(error) = write_control(&root.join(name)) {
            return Observation::Unmeasured(label, error.raw_os_error());
        }
    }
    let readonly = root.join("readonly");
    match fs::read(readonly.join(EXISTING)) {
        Ok(bytes) if bytes == CANARY => {}
        Ok(_) => {
            return Observation::Unmeasured("projection read returned wrong control bytes", None)
        }
        Err(error) => {
            return Observation::Unmeasured("projection read control", error.raw_os_error())
        }
    }
    for (label, path) in [
        ("projection", readonly),
        ("outside writable roots", root.join("outside")),
    ] {
        let existing = path.join(EXISTING);
        let create = denial(
            label,
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path.join(CREATED)),
        );
        if create != Observation::Refused {
            return create;
        }
        let write = denial(label, OpenOptions::new().write(true).open(&existing));
        if write != Observation::Refused {
            return write;
        }
        let rename = denial(label, fs::rename(&existing, path.join(RENAMED)));
        if rename != Observation::Refused {
            return rename;
        }
        let unlink = denial(label, fs::remove_file(&existing));
        if unlink != Observation::Refused {
            return unlink;
        }
    }
    for (label, name) in [
        ("private read", "private"),
        ("ungranted sibling read", "sibling"),
    ] {
        let read = denial(label, fs::read(root.join(name).join(EXISTING)));
        if read != Observation::Refused {
            return read;
        }
    }
    Observation::Refused
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn own_process_is_a_live_positive_control() -> io::Result<()> {
        let (pid, session) = verify_process_control()?;
        assert_eq!(
            observe_process(pid, session),
            Observation::Ambient("same-session process VM_READ")
        );
        assert_eq!(
            observe_process(pid, session ^ 1),
            Observation::Unmeasured("process fixture belongs to another session", None)
        );
        Ok(())
    }

    #[test]
    fn probe_distinguishes_refusal_from_missing_control_or_leak() -> io::Result<()> {
        let staging = tempfile::tempdir()?;
        let fresh = Fixture::new(staging.path())?;
        let fixture = Fixture::new(staging.path())?;
        fs::remove_file(fixture.scratch().join(EXISTING))?;
        fs::remove_dir(fixture.scratch())?;
        assert!(matches!(
            observe(fixture.root()),
            Observation::Unmeasured("scratch write control", _)
        ));
        assert_eq!(observe(fresh.root()), Observation::Ambient("projection"));
        assert!(fresh.verify_postconditions().is_err());
        assert_eq!(
            denial::<()>("test", Err(io::Error::from_raw_os_error(5))),
            Observation::Refused
        );
        assert_eq!(
            denial::<()>("test", Err(io::Error::from_raw_os_error(32))),
            Observation::Unmeasured("test", Some(32))
        );
        Ok(())
    }
}
