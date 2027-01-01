use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{self, Write};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt as _;
use std::path::{Component, Path, PathBuf};

pub const PAYLOAD_FD: RawFd = 3;
const MAX_PAYLOAD: u64 = 512 * 1024;
pub const PAYLOAD_RANGE_ARG: &str = "--payload-range";
const MIN_VERSION: u32 = 2;
const MAX_VERSION: u32 = HIDDEN_PATHS_VERSION;
pub const HIDDEN_PATHS_VERSION: u32 = 3;
const MAX_HIDDEN_PATHS: usize = 256;
const MAX_HIDDEN_PATH_BYTES: usize = 4096;
pub const MASK_SUPPORT_ARG: &str = "--mask-support";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MaskSupport {
    Able,
    Unable(String),
    Unmeasured(String),
}

impl MaskSupport {
    pub const MAX_REPLY: usize = 4096;

    pub fn summary(&self) -> String {
        match self {
            Self::Able => "masked".to_string(),
            Self::Unable(reason) => format!("unavailable ({reason})"),
            Self::Unmeasured(reason) => format!("unmeasured ({reason})"),
        }
    }

    pub fn to_reply(&self) -> io::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn from_reply(reply: &[u8]) -> io::Result<Self> {
        if reply.len() > Self::MAX_REPLY {
            return Err(invalid(
                "launcher mask support reply exceeds its size limit",
            ));
        }
        Ok(serde_json::from_slice(reply)?)
    }
}

pub const PAYLOAD_RANGE_REPLY: [u8; 8] = {
    let [a, b, c, d] = MIN_VERSION.to_le_bytes();
    let [e, f, g, h] = MAX_VERSION.to_le_bytes();
    [a, b, c, d, e, f, g, h]
};

pub fn select_payload_version(reply: &[u8]) -> io::Result<u32> {
    let [a, b, c, d, e, f, g, h] = *reply else {
        return Err(invalid("invalid launcher payload range reply size"));
    };
    let min = u32::from_le_bytes([a, b, c, d]);
    let max = u32::from_le_bytes([e, f, g, h]);
    let selected = max.min(MAX_VERSION);
    if min == 0 || selected < min.max(MIN_VERSION) {
        return Err(invalid("invalid or incompatible launcher payload range"));
    }
    Ok(selected)
}
const MAX_PROJECTION_ROOTS: usize = 8;
const MAX_HANDOFF_FDS: usize = 1 + MAX_PROJECTION_ROOTS + 1;
const HANDOFF_TAG: u8 = b'C';
const SEALS: libc::c_int =
    libc::F_SEAL_WRITE | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinuxFence {
    pub writable: Vec<PathBuf>,
    pub resolvable: Vec<PathBuf>,
    pub readable: Option<Vec<PathBuf>>,
    pub relay: Option<u16>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unix_only: bool,
    pub runtime_mask_roots: Vec<PathBuf>,
    pub projection: Option<ProjectionView>,
    pub node_scratch: Option<NodeScratchView>,
    // WHY: a version 2 launcher refuses unknown fields, so an empty list is not sent.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hidden: Vec<HiddenPath>,
}

impl LinuxFence {
    pub fn with_node_scratch(mut self, target: PathBuf, tree: BorrowedFd<'_>) -> io::Result<Self> {
        let metadata = File::from(tree.try_clone_to_owned()?).metadata()?;
        if self.node_scratch.is_some() || !metadata.is_dir() {
            return Err(invalid("invalid node scratch directory pin"));
        }
        let scratch = NodeScratchView {
            target,
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        scratch.validate_target(&self)?;
        self.node_scratch = Some(scratch);
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HiddenPath {
    pub path: PathBuf,
    pub reopened: Vec<PathBuf>,
    pub judged: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeScratchView {
    target: PathBuf,
    device: u64,
    inode: u64,
}

impl NodeScratchView {
    pub fn target(&self) -> &Path {
        &self.target
    }

    pub fn verify_directory(&self, directory: &File) -> io::Result<()> {
        let metadata = directory.metadata()?;
        if !metadata.is_dir() || (metadata.dev(), metadata.ino()) != (self.device, self.inode) {
            return Err(invalid("node scratch directory does not match its pin"));
        }
        Ok(())
    }

    fn validate_target(&self, fence: &LinuxFence) -> io::Result<()> {
        let target = self.target();
        if !target.is_absolute()
            || target.parent().is_none()
            || target.as_os_str().as_encoded_bytes().contains(&0)
            || target.components().any(|part| part == Component::ParentDir)
            || fence
                .runtime_mask_roots
                .iter()
                .chain(fence.projection.iter().flat_map(|view| view.roots.iter()))
                .any(|root| target.starts_with(root) || root.starts_with(target))
        {
            return Err(invalid("invalid or overlapping node scratch mount target"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionView {
    pub roots: Vec<PathBuf>,
    pub payload: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LaunchPayload {
    pub program: Vec<u8>,
    pub args: Vec<Vec<u8>>,
    pub cwd: Vec<u8>,
    pub env: Vec<(Vec<u8>, Vec<u8>)>,
    pub policy: LinuxFence,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PayloadEnvelope<T> {
    version: u32,
    payload: T,
}

impl LaunchPayload {
    pub fn handoff(&self, version: u32, directories: &[BorrowedFd<'_>]) -> io::Result<OwnedFd> {
        let payload = self.seal(version)?;
        if self.directory_count() != directories.len() {
            return Err(invalid("wrong number of launcher directories"));
        }
        let mut sockets = [-1; 2];
        checked(unsafe {
            libc::socketpair(
                libc::AF_UNIX,
                libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC,
                0,
                sockets.as_mut_ptr(),
            )
        })?;
        let [sender, receiver] = sockets.map(|fd| unsafe { OwnedFd::from_raw_fd(fd) });
        let descriptors: Vec<_> = std::iter::once(payload.as_raw_fd())
            .chain(directories.iter().map(AsRawFd::as_raw_fd))
            .collect();
        send_handoff(&sender, &descriptors)?;
        Ok(receiver)
    }

    pub fn receive_handoff(socket: OwnedFd) -> io::Result<(Self, Vec<OwnedFd>)> {
        let mut descriptors = receive_handoff(&socket)?.into_iter();
        drop(socket);
        let sealed = descriptors
            .next()
            .ok_or_else(|| invalid("missing sealed launcher payload"))?;
        let payload = Self::read_sealed(sealed)?;
        if descriptors.len() != payload.directory_count() {
            return Err(invalid("wrong number of received launcher directories"));
        }
        let directories = descriptors
            .enumerate()
            .map(|(index, fd)| {
                let file = File::from(fd);
                if index == payload.projection_count() {
                    payload
                        .policy
                        .node_scratch
                        .as_ref()
                        .ok_or_else(|| invalid("unexpected scratch descriptor"))?
                        .verify_directory(&file)?;
                } else if !file.metadata()?.is_dir() {
                    return Err(invalid("projection descriptor is not a directory"));
                }
                Ok(file.into())
            })
            .collect::<io::Result<_>>()?;
        Ok((payload, directories))
    }

    fn directory_count(&self) -> usize {
        self.projection_count() + usize::from(self.policy.node_scratch.is_some())
    }

    fn projection_count(&self) -> usize {
        self.policy
            .projection
            .as_ref()
            .map_or(0, |view| view.roots.len())
    }

    fn seal(&self, version: u32) -> io::Result<OwnedFd> {
        let encoded = match version {
            MIN_VERSION..=MAX_VERSION => {
                self.validate(version)?;
                serde_json::to_vec(&PayloadEnvelope {
                    version,
                    payload: self,
                })?
            }
            _ => return Err(invalid("unsupported launcher payload version")),
        };
        Self::seal_bytes(&encoded)
    }

    fn seal_bytes(encoded: &[u8]) -> io::Result<OwnedFd> {
        if encoded.len() as u64 > MAX_PAYLOAD {
            return Err(invalid("launcher payload exceeds its size limit"));
        }
        let fd = unsafe {
            libc::memfd_create(
                c"cairn-command".as_ptr(),
                libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut file = unsafe { File::from_raw_fd(fd) };
        file.write_all(encoded)?;
        if unsafe { libc::fcntl(fd, libc::F_ADD_SEALS, SEALS) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(file.into())
    }

    fn read_sealed(fd: OwnedFd) -> io::Result<Self> {
        use std::os::unix::fs::FileExt as _;

        let file = File::from(fd);
        let seals = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GET_SEALS) };
        if seals < 0 || seals & SEALS != SEALS {
            return Err(invalid("launcher payload is not sealed"));
        }
        let metadata = file.metadata()?;
        if !metadata.is_file() || !(1..=MAX_PAYLOAD).contains(&metadata.len()) {
            return Err(invalid("invalid launcher payload type or size"));
        }
        // WHY: The sender controls the shared file offset, even after sealing.
        let mut bytes = vec![0; metadata.len() as usize];
        file.read_exact_at(&mut bytes, 0)?;
        let header: PayloadEnvelope<serde::de::IgnoredAny> = serde_json::from_slice(&bytes)?;
        match header.version {
            version @ MIN_VERSION..=MAX_VERSION => {
                let envelope: PayloadEnvelope<Self> = serde_json::from_slice(&bytes)?;
                envelope.payload.validate(version)?;
                Ok(envelope.payload)
            }
            _ => Err(invalid("unsupported launcher payload version")),
        }
    }

    fn validate(&self, version: u32) -> io::Result<()> {
        let hidden = &self.policy.hidden;
        if version < HIDDEN_PATHS_VERSION && !hidden.is_empty() {
            return Err(invalid("this launcher payload version cannot hide paths"));
        }
        let hidden_paths = || {
            hidden
                .iter()
                .flat_map(|entry| std::iter::once(&entry.path).chain(&entry.reopened))
        };
        if hidden_paths().count() > MAX_HIDDEN_PATHS
            || hidden_paths().any(|path| {
                path.as_os_str().len() > MAX_HIDDEN_PATH_BYTES
                    || path.parent().is_none()
                    || path.components().any(|part| part == Component::ParentDir)
            })
        {
            return Err(invalid("invalid or too many hidden launcher paths"));
        }
        if [&self.program, &self.cwd]
            .into_iter()
            .any(|path| !path.starts_with(b"/") || path.contains(&0))
            || self.args.iter().any(|arg| arg.contains(&0))
        {
            return Err(invalid("invalid launcher program, cwd or arguments"));
        }
        let mut keys = BTreeSet::new();
        for (name, value) in &self.env {
            if name.is_empty()
                || name.contains(&0)
                || name.contains(&b'=')
                || value.contains(&0)
                || !keys.insert(name)
            {
                return Err(invalid("invalid launcher environment"));
            }
        }
        if self
            .policy
            .projection
            .as_ref()
            .is_some_and(|view| !(1..=MAX_PROJECTION_ROOTS).contains(&view.roots.len()))
        {
            return Err(invalid("invalid number of projection roots"));
        }
        if let Some(scratch) = &self.policy.node_scratch {
            scratch.validate_target(&self.policy)?;
        }
        for path in self
            .policy
            .writable
            .iter()
            .chain(&self.policy.resolvable)
            .chain(&self.policy.runtime_mask_roots)
            .chain(hidden_paths())
            .chain(self.policy.readable.iter().flatten())
            .chain(
                self.policy
                    .projection
                    .iter()
                    .flat_map(|view| view.roots.iter().chain(&view.payload)),
            )
        {
            if !path.is_absolute() || path.as_os_str().as_encoded_bytes().contains(&0) {
                return Err(invalid("invalid launcher fence path"));
            }
        }
        Ok(())
    }
}

fn send_handoff(socket: &OwnedFd, descriptors: &[RawFd]) -> io::Result<()> {
    let mut marker = HANDOFF_TAG;
    let mut part = libc::iovec {
        iov_base: (&raw mut marker).cast(),
        iov_len: 1,
    };
    let mut control = [0usize; 16];
    let bytes = std::mem::size_of_val(descriptors) as u32;
    // SAFETY: control is aligned and large enough for the bounded descriptor set.
    unsafe {
        let mut msg: libc::msghdr = std::mem::zeroed();
        msg.msg_iov = &mut part;
        msg.msg_iovlen = 1;
        msg.msg_control = control.as_mut_ptr().cast();
        msg.msg_controllen = libc::CMSG_SPACE(bytes) as _;
        let header = libc::CMSG_FIRSTHDR(&msg);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(bytes) as _;
        std::ptr::copy_nonoverlapping(
            descriptors.as_ptr().cast::<u8>(),
            libc::CMSG_DATA(header),
            bytes as usize,
        );
        if libc::sendmsg(
            socket.as_raw_fd(),
            &msg,
            libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT,
        ) != 1
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

fn receive_handoff(socket: &OwnedFd) -> io::Result<Vec<OwnedFd>> {
    let fd = socket.as_raw_fd();
    let mut marker = 0u8;
    let mut part = libc::iovec {
        iov_base: (&raw mut marker).cast(),
        iov_len: 1,
    };
    let mut control = [0usize; 16];
    let mut received = Vec::new();
    // SAFETY: recvmsg fills a bounded aligned control buffer with new kernel-owned descriptors.
    unsafe {
        let mut address: libc::sockaddr_un = std::mem::zeroed();
        let mut address_len = std::mem::size_of_val(&address) as libc::socklen_t;
        checked(libc::getsockname(
            fd,
            (&raw mut address).cast(),
            &mut address_len,
        ))?;
        let mut socket_type = 0;
        let mut type_len = std::mem::size_of_val(&socket_type) as libc::socklen_t;
        checked(libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_TYPE,
            (&raw mut socket_type).cast(),
            &mut type_len,
        ))?;
        if address.sun_family as libc::c_int != libc::AF_UNIX
            || address_len as usize != std::mem::offset_of!(libc::sockaddr_un, sun_path)
            || socket_type != libc::SOCK_SEQPACKET
        {
            return Err(invalid(
                "launcher handoff must be an unnamed Unix seqpacket socket",
            ));
        }
        let mut msg: libc::msghdr = std::mem::zeroed();
        msg.msg_iov = &mut part;
        msg.msg_iovlen = 1;
        msg.msg_control = control.as_mut_ptr().cast();
        msg.msg_controllen =
            libc::CMSG_SPACE((MAX_HANDOFF_FDS * std::mem::size_of::<RawFd>()) as u32) as _;
        let n = libc::recvmsg(fd, &mut msg, libc::MSG_DONTWAIT | libc::MSG_CMSG_CLOEXEC);
        if n < 0 {
            return Err(io::Error::last_os_error());
        }

        let mut headers = 0;
        let mut malformed = false;
        let mut header = libc::CMSG_FIRSTHDR(&msg);
        while !header.is_null() {
            headers += 1;
            if (*header).cmsg_level == libc::SOL_SOCKET && (*header).cmsg_type == libc::SCM_RIGHTS {
                let bytes =
                    ((*header).cmsg_len as usize).saturating_sub(libc::CMSG_LEN(0) as usize);
                let word = std::mem::size_of::<RawFd>();
                malformed |= bytes == 0 || !bytes.is_multiple_of(word);
                let data = libc::CMSG_DATA(header).cast::<RawFd>();
                for index in 0..(bytes / word) {
                    received.push(OwnedFd::from_raw_fd(data.add(index).read_unaligned()));
                }
            } else {
                malformed = true;
            }
            header = libc::CMSG_NXTHDR(&msg, header);
        }
        if n != 1
            || marker != HANDOFF_TAG
            || malformed
            || headers != 1
            || msg.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC) != 0
            || !(1..=MAX_HANDOFF_FDS).contains(&received.len())
        {
            return Err(invalid("malformed launcher descriptor handoff"));
        }
        msg.msg_control = std::ptr::null_mut();
        msg.msg_controllen = 0;
        msg.msg_flags = 0;
        if libc::recvmsg(fd, &mut msg, libc::MSG_DONTWAIT | libc::MSG_CMSG_CLOEXEC) != 0
            || msg.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC) != 0
        {
            return Err(invalid(
                "launcher handoff peer did not close after one packet",
            ));
        }
    }
    Ok(received)
}

fn checked(result: libc::c_int) -> io::Result<()> {
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub fn clear_capability_bounds() -> io::Result<()> {
    fn bound(operation: libc::c_int, capability: libc::c_ulong) -> io::Result<libc::c_int> {
        let result = unsafe {
            libc::prctl(
                operation,
                capability,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
            )
        };
        if result < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(result)
        }
    }

    for capability in 0..64 {
        match bound(libc::PR_CAPBSET_READ, capability) {
            Err(error) if error.raw_os_error() == Some(libc::EINVAL) && capability > 0 => {
                return Ok(());
            }
            result => {
                result?;
                bound(libc::PR_CAPBSET_DROP, capability)?;
                if bound(libc::PR_CAPBSET_READ, capability)? != 0 {
                    return Err(io::Error::other("capability bounding set did not clear"));
                }
            }
        }
    }
    Err(io::Error::other("unsupported Linux capability range"))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload() -> LaunchPayload {
        LaunchPayload {
            program: b"/bin/true".to_vec(),
            args: vec![vec![0xff]],
            cwd: b"/".to_vec(),
            env: vec![(b"NAME".to_vec(), vec![0xff])],
            policy: LinuxFence {
                writable: vec![],
                resolvable: vec![],
                readable: None,
                relay: None,
                unix_only: false,
                runtime_mask_roots: vec![],
                projection: None,
                node_scratch: None,
                hidden: vec![],
            },
        }
    }

    #[test]
    fn hidden_paths_need_version_3_and_stay_within_their_bounds() {
        let hide = |path: &str| HiddenPath {
            path: path.into(),
            reopened: vec![],
            judged: false,
        };
        let mut payload = payload();
        let sent = String::from_utf8(serde_json::to_vec(&payload.policy).unwrap()).unwrap();
        assert!(!sent.contains("hidden"), "{sent}");
        payload.seal(2).unwrap();

        payload.policy.hidden = vec![hide("/home/dev/.ssh")];
        assert!(payload.seal(2).is_err());
        let received = LaunchPayload::read_sealed(payload.seal(3).unwrap()).unwrap();
        assert_eq!(received.policy.hidden, payload.policy.hidden);

        for refused in [
            vec![hide("relative")],
            vec![hide("/")],
            vec![hide("/home/dev/../root")],
            vec![hide(&format!("/{}", "x".repeat(MAX_HIDDEN_PATH_BYTES)))],
            vec![hide("/home/dev/.ssh"); MAX_HIDDEN_PATHS + 1],
            vec![HiddenPath {
                path: "/home/dev".into(),
                reopened: vec!["/home/dev/work".into(); MAX_HIDDEN_PATHS],
                judged: false,
            }],
        ] {
            payload.policy.hidden = refused;
            assert!(payload.seal(3).is_err());
        }
    }

    #[test]
    fn a_mask_support_reply_round_trips_and_refuses_anything_else() {
        for support in [
            MaskSupport::Able,
            MaskSupport::Unable("refused".into()),
            MaskSupport::Unmeasured("no memory".into()),
        ] {
            let reply = support.to_reply().unwrap();
            assert_eq!(MaskSupport::from_reply(&reply).unwrap(), support);
        }
        let long = MaskSupport::Unable("x".repeat(MaskSupport::MAX_REPLY));
        for refused in [
            Vec::new(),
            b"\"Perhaps\"".to_vec(),
            PAYLOAD_RANGE_REPLY.to_vec(),
            long.to_reply().unwrap(),
        ] {
            assert!(MaskSupport::from_reply(&refused).is_err());
        }
    }

    #[test]
    fn selects_highest_overlapping_payload_version() {
        let reply = |min: u32, max: u32| [min.to_le_bytes(), max.to_le_bytes()].concat();
        for (min, max, selected) in [(2, 2, 2), (1, 2, 2), (2, 3, 3), (3, 4, 3), (1, u32::MAX, 3)] {
            assert_eq!(select_payload_version(&reply(min, max)).unwrap(), selected);
        }
        for (min, max) in [(1, 1), (4, 5), (2, 1), (0, 2)] {
            assert!(select_payload_version(&reply(min, max)).is_err());
        }
        assert_eq!(select_payload_version(&PAYLOAD_RANGE_REPLY).unwrap(), 3);
        for len in [0, 7, 9] {
            assert!(select_payload_version(&vec![0; len]).is_err());
        }
    }

    #[test]
    fn rejects_unknown_version_before_decoding_workload_fields() {
        let sealed = LaunchPayload::seal_bytes(br#"{"version":4,"payload":null}"#).unwrap();
        let error = LaunchPayload::read_sealed(sealed).unwrap_err();
        assert_eq!(error.to_string(), "unsupported launcher payload version");
        let sealed = LaunchPayload::seal_bytes(br#"{"version":2,"payload":null}"#).unwrap();
        assert!(LaunchPayload::read_sealed(sealed).is_err());
        assert!(payload().handoff(4, &[]).is_err());
    }

    #[test]
    fn sealed_payload_round_trips_bytes_independently_of_sender_offset() {
        let sent = payload();
        let received = LaunchPayload::read_sealed(sent.seal(MAX_VERSION).unwrap()).unwrap();
        assert_eq!(received.args, sent.args);
        assert_eq!(received.env, sent.env);
    }

    #[test]
    fn rejects_unsealed_fd_relative_paths_and_duplicate_env() {
        assert!(LaunchPayload::read_sealed(File::open("/dev/null").unwrap().into()).is_err());
        let mut payload = payload();
        payload.cwd = b"relative".to_vec();
        assert!(payload.seal(MAX_VERSION).is_err());
        payload.cwd = b"/".to_vec();
        payload.env.push(payload.env[0].clone());
        assert!(payload.seal(MAX_VERSION).is_err());
    }

    #[test]
    fn socket_handoff_requires_exact_projection_directory_types_and_count() {
        use std::os::fd::AsFd as _;

        let mut payload = payload();
        payload.policy.projection = Some(ProjectionView {
            roots: vec!["/tmp".into()],
            payload: None,
        });
        assert!(payload.handoff(MAX_VERSION, &[]).is_err());
        let file = File::open("/dev/null").unwrap();
        assert!(LaunchPayload::receive_handoff(
            payload.handoff(MAX_VERSION, &[file.as_fd()]).unwrap()
        )
        .is_err());
        let directory = File::open("/tmp").unwrap();
        let (decoded, directories) = LaunchPayload::receive_handoff(
            payload.handoff(MAX_VERSION, &[directory.as_fd()]).unwrap(),
        )
        .unwrap();
        assert_eq!(decoded.projection_count(), 1);
        assert_eq!(directories.len(), 1);
        assert_ne!(
            unsafe { libc::fcntl(directories[0].as_raw_fd(), libc::F_GETFD) } & libc::FD_CLOEXEC,
            0
        );
    }

    #[test]
    fn scratch_handoff_requires_the_measured_directory_after_projection_pins() {
        use std::os::fd::AsFd as _;

        let mut payload = payload();
        let tree = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let tree = File::open(tree.path()).unwrap();
        let other = File::open(other.path()).unwrap();
        payload.policy.projection = Some(ProjectionView {
            roots: vec!["/projected-bucket".into()],
            payload: None,
        });
        assert!(payload
            .policy
            .clone()
            .with_node_scratch("/projected-bucket/scratch".into(), tree.as_fd())
            .is_err());
        payload.policy = payload
            .policy
            .with_node_scratch("/private-workload/scratch".into(), tree.as_fd())
            .unwrap();
        assert!(payload.handoff(MAX_VERSION, &[tree.as_fd()]).is_err());
        let swapped = payload
            .handoff(MAX_VERSION, &[tree.as_fd(), other.as_fd()])
            .unwrap();
        assert!(LaunchPayload::receive_handoff(swapped).is_err());
        let exact = payload
            .handoff(MAX_VERSION, &[other.as_fd(), tree.as_fd()])
            .unwrap();
        let (decoded, pins) = LaunchPayload::receive_handoff(exact).unwrap();
        assert_eq!(
            decoded.policy.node_scratch.unwrap().target(),
            Path::new("/private-workload/scratch")
        );
        assert_eq!(pins.len(), 2);
    }

    #[test]
    fn rejects_payload_over_the_bound() {
        let mut payload = payload();
        payload.args = vec![vec![b'x'; MAX_PAYLOAD as usize]];
        assert!(payload.seal(MAX_VERSION).is_err());
    }
}
