use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::net::UnixStream;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::disks::{still_there, DiskFacts, Drive};

const AUTHOPEN: &str = "/usr/libexec/authopen";
const DISKUTIL: &str = "/usr/sbin/diskutil";
const POLL: Duration = Duration::from_millis(250);

fn diskutil(args: &[&str]) -> Result<(), String> {
    let output = cairn_common::spawn::command(DISKUTIL)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| error.to_string())?;
    if output.status.success() {
        Ok(())
    } else {
        Err(
            "macOS could not release that USB drive. Close anything using it, then try again"
                .into(),
        )
    }
}

pub fn eject(drive: &Drive) -> Result<(), String> {
    diskutil(&["eject", &drive.device])
}

// WHY: macOS asks for the password itself and passes back one open disk, so Cairn has no helper running as root. The tool is told only the disk's path, never anything about the seed.
pub fn open(facts: &impl DiskFacts, drive: &Drive, cancelled: &AtomicBool) -> Result<File, String> {
    still_there(facts, drive)?;
    diskutil(&["unmountDisk", &drive.device])?;
    let path = format!("/dev/r{}", drive.device);
    let file = authopen(&path, cancelled)?;
    let same = file
        .metadata()
        .and_then(|opened| Ok((opened, std::fs::metadata(&path)?)))
        .is_ok_and(|(opened, named)| {
            opened.file_type().is_char_device() && opened.rdev() == named.rdev()
        });
    if !same {
        return Err("macOS opened a different disk. Nothing was erased".into());
    }
    // WHY: the password prompt can stay open for minutes, long enough to swap the stick.
    still_there(facts, drive)?;
    Ok(file)
}

struct Waiting(Child);

impl Drop for Waiting {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn authopen(path: &str, cancelled: &AtomicBool) -> Result<File, String> {
    let (ours, theirs) = UnixStream::pair().map_err(|error| error.to_string())?;
    ours.set_read_timeout(Some(POLL))
        .map_err(|error| error.to_string())?;
    let mut waiting = Waiting(
        cairn_common::spawn::command(AUTHOPEN)
            .args(["-stdoutpipe", "-o", &libc::O_RDWR.to_string(), path])
            .stdin(Stdio::null())
            .stdout(Stdio::from(OwnedFd::from(theirs)))
            .stderr(Stdio::null())
            .spawn()
            .map_err(|error| format!("macOS could not ask for permission: {error}"))?,
    );
    loop {
        if cancelled.load(Ordering::SeqCst) {
            return Err("Cancelled. Nothing was erased".into());
        }
        match received(ours.as_raw_fd()) {
            Ok(Some(file)) => return Ok(file),
            Ok(None) => {
                return Err(
                    "macOS did not allow Cairn to write that drive. Nothing was erased".into(),
                )
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) => {}
            Err(error) => return Err(error.to_string()),
        }
        if waiting
            .0
            .try_wait()
            .is_ok_and(|status| status.is_some_and(|status| !status.success()))
        {
            return Err("macOS did not allow Cairn to write that drive. Nothing was erased".into());
        }
    }
}

fn received(socket: RawFd) -> io::Result<Option<File>> {
    let mut byte = [0u8; 64];
    let mut control = [0u64; 8];
    let mut part = libc::iovec {
        iov_base: byte.as_mut_ptr().cast(),
        iov_len: byte.len(),
    };
    // SAFETY: every pointer in the message refers to a local buffer that outlives the call, with its true length. A received descriptor is owned by nobody else, so taking ownership of it once is sound.
    unsafe {
        let mut message: libc::msghdr = std::mem::zeroed();
        message.msg_iov = &mut part;
        message.msg_iovlen = 1;
        message.msg_control = control.as_mut_ptr().cast();
        message.msg_controllen = std::mem::size_of_val(&control) as _;
        if libc::recvmsg(socket, &mut message, 0) < 0 {
            return Err(io::Error::last_os_error());
        }
        let header = libc::CMSG_FIRSTHDR(&message);
        if header.is_null()
            || (*header).cmsg_level != libc::SOL_SOCKET
            || (*header).cmsg_type != libc::SCM_RIGHTS
        {
            return Ok(None);
        }
        let descriptor = std::ptr::read_unaligned(libc::CMSG_DATA(header).cast::<RawFd>());
        Ok(Some(File::from(OwnedFd::from_raw_fd(descriptor))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Seek, Write};

    fn send(socket: &UnixStream, descriptor: Option<RawFd>) {
        let mut byte = *b"x";
        let mut control = [0u64; 4];
        let mut part = libc::iovec {
            iov_base: byte.as_mut_ptr().cast(),
            iov_len: 1,
        };
        // SAFETY: as in `received`, every pointer refers to a live local buffer.
        unsafe {
            let mut message: libc::msghdr = std::mem::zeroed();
            message.msg_iov = &mut part;
            message.msg_iovlen = 1;
            if let Some(descriptor) = descriptor {
                message.msg_control = control.as_mut_ptr().cast();
                message.msg_controllen = libc::CMSG_SPACE(4) as _;
                let header = libc::CMSG_FIRSTHDR(&message);
                (*header).cmsg_level = libc::SOL_SOCKET;
                (*header).cmsg_type = libc::SCM_RIGHTS;
                (*header).cmsg_len = libc::CMSG_LEN(4) as _;
                std::ptr::write_unaligned(libc::CMSG_DATA(header).cast::<RawFd>(), descriptor);
            }
            assert_eq!(libc::sendmsg(socket.as_raw_fd(), &message, 0), 1);
        }
    }

    #[test]
    fn a_passed_disk_is_received_once_and_writable() {
        let (ours, theirs) = UnixStream::pair().unwrap();
        let mut file = tempfile::tempfile().unwrap();
        send(&theirs, Some(file.as_raw_fd()));
        let mut received = super::received(ours.as_raw_fd()).unwrap().unwrap();
        received.write_all(b"seed").unwrap();
        drop(received);
        file.rewind().unwrap();
        let mut text = String::new();
        file.read_to_string(&mut text).unwrap();
        assert_eq!(text, "seed");
        send(&theirs, None);
        assert!(super::received(ours.as_raw_fd()).unwrap().is_none());
        drop(theirs);
        assert!(super::received(ours.as_raw_fd()).unwrap().is_none());
    }
}
