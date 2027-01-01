use std::io;
use std::os::unix::process::CommandExt;
use std::sync::OnceLock;

pub(crate) const BPF_LD: u16 = 0x00;
pub(crate) const BPF_W: u16 = 0x00;
pub(crate) const BPF_ABS: u16 = 0x20;
pub(crate) const BPF_JMP: u16 = 0x05;
pub(crate) const BPF_JEQ: u16 = 0x10;
pub(crate) const BPF_JSET: u16 = 0x40;
const BPF_ALU: u16 = 0x04;
const BPF_AND: u16 = 0x50;
pub(crate) const BPF_K: u16 = 0x00;
pub(crate) const BPF_RET: u16 = 0x06;
pub(crate) const SECCOMP_RET_KILL_PROCESS: u32 = 0x8000_0000;
pub(crate) const SECCOMP_RET_ERRNO: u32 = 0x0005_0000;
pub(crate) const SECCOMP_RET_ALLOW: u32 = 0x7fff_0000;
const SECCOMP_MODE_FILTER: libc::c_ulong = 2;
pub(crate) const DATA_NR: u32 = 0;
pub(crate) const DATA_ARCH: u32 = 4;

// WHY: x86_64 and aarch64 are little-endian, so the low word of each 64-bit argument sits first,
// at 16 + 8n.
pub(crate) const fn data_arg_low(index: u32) -> u32 {
    16 + 8 * index
}

#[cfg(target_arch = "x86_64")]
pub(crate) const AUDIT_ARCH: u32 = 0xC000_003E;
#[cfg(target_arch = "aarch64")]
pub(crate) const AUDIT_ARCH: u32 = 0xC000_00B7;

#[cfg(target_arch = "x86_64")]
const AUDIT_ARCH_COMPAT: u32 = 0x4000_0003;
#[cfg(target_arch = "aarch64")]
const AUDIT_ARCH_COMPAT: u32 = 0x4000_0028;

// WHY: x32 syscall numbers carry this bit, so a filter keyed on native numbers alone misses the
// x32 entry points.
#[cfg(target_arch = "x86_64")]
pub(crate) const X32_SYSCALL_BIT: u32 = 0x4000_0000;

// WHY: syscall_64.tbl wires x32 setsockopt only at 541; 54 is a 64-ABI entry that x32 cannot reach.
#[cfg(target_arch = "x86_64")]
const NATIVE_SETSOCKOPT: [u32; 2] = [libc::SYS_setsockopt as u32, X32_SYSCALL_BIT | 541];
#[cfg(target_arch = "aarch64")]
const NATIVE_SETSOCKOPT: [u32; 1] = [libc::SYS_setsockopt as u32];

// WHY: IA32 emulation's setsockopt is 366 in syscall_32.tbl; compat ARM's is 294, and arm64 runs
// no OABI, so compat ARM has no socketcall to filter.
#[cfg(target_arch = "x86_64")]
const COMPAT_SETSOCKOPT: u32 = 366;
#[cfg(target_arch = "aarch64")]
const COMPAT_SETSOCKOPT: u32 = 294;

// WHY: i386 socketcall (102) passes setsockopt's arguments behind a pointer the filter cannot
// read, so every socketcall setsockopt (14) is refused, whatever the option: a 32-bit program that
// routes socket options through socketcall loses all of them.
#[cfg(target_arch = "x86_64")]
const I386_SOCKETCALL: u32 = 102;
#[cfg(target_arch = "x86_64")]
const SOCKETCALL_SETSOCKOPT: u32 = 14;

// WHY: io_uring's socket commands (io_uring/cmd_net.c) set socket options without entering
// setsockopt, so the floor refuses io_uring whole. ENOSYS, not EPERM, so a runtime that probes for
// it falls back to the syscalls the filter judges. 425-427 are common to every table here.
#[cfg(target_arch = "x86_64")]
const NATIVE_IO_URING: [u32; 6] = [
    libc::SYS_io_uring_setup as u32,
    libc::SYS_io_uring_enter as u32,
    libc::SYS_io_uring_register as u32,
    X32_SYSCALL_BIT | 425,
    X32_SYSCALL_BIT | 426,
    X32_SYSCALL_BIT | 427,
];
#[cfg(target_arch = "aarch64")]
const NATIVE_IO_URING: [u32; 3] = [
    libc::SYS_io_uring_setup as u32,
    libc::SYS_io_uring_enter as u32,
    libc::SYS_io_uring_register as u32,
];
const COMPAT_IO_URING: [u32; 3] = [425, 426, 427];

pub(crate) const TCP_ULP: u32 = 31;

#[cfg(target_arch = "x86_64")]
const NATIVE_SOCKET: [u32; 2] = [
    libc::SYS_socket as u32,
    X32_SYSCALL_BIT | libc::SYS_socket as u32,
];
#[cfg(target_arch = "aarch64")]
const NATIVE_SOCKET: [u32; 1] = [libc::SYS_socket as u32];

// WHY: 359 in syscall_32.tbl and 281 in compat ARM's table.
#[cfg(target_arch = "x86_64")]
const COMPAT_SOCKET: u32 = 359;
#[cfg(target_arch = "aarch64")]
const COMPAT_SOCKET: u32 = 281;

#[cfg(target_arch = "x86_64")]
const SOCKETCALL_SOCKET: u32 = 1;

// WHY: the kernel keeps flags such as SOCK_CLOEXEC above the low four bits of a socket's type.
const SOCK_TYPE_MASK: u32 = 0xf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sockets {
    Any,
    UnixOnly,
    UnixAndTcp,
}

impl Sockets {
    pub(crate) fn describe(self) -> &'static str {
        match self {
            Self::Any => "any",
            Self::UnixOnly => "unix",
            Self::UnixAndTcp => "unix,tcp",
        }
    }
}

pub(crate) const KERNEL_FLOOR_DESCRIPTION: &str = "seccomp:deny-tcp-ulp,enosys-io-uring";

pub(crate) fn statement(code: u16, k: u32) -> libc::sock_filter {
    libc::sock_filter {
        code,
        jt: 0,
        jf: 0,
        k,
    }
}

pub(crate) fn jump(code: u16, k: u32, jt: u8, jf: u8) -> libc::sock_filter {
    libc::sock_filter { code, jt, jf, k }
}

pub(crate) fn errno(code: i32) -> u32 {
    SECCOMP_RET_ERRNO | (code as u32 & 0xffff)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Label {
    Native,
    Compat,
    #[cfg(target_arch = "x86_64")]
    Socketcall,
    Check,
    Socket,
    Tcp,
    Allow,
    Refuse,
    Unsupported,
}

enum Step {
    Load(u32),
    And(u32),
    JumpEq {
        k: u32,
        then: Option<Label>,
        otherwise: Option<Label>,
    },
    Return(u32),
    Mark(Label),
}

fn assemble(steps: &[Step]) -> Vec<libc::sock_filter> {
    let mut labels = Vec::new();
    let mut index = 0usize;
    for step in steps {
        match step {
            Step::Mark(label) => labels.push((*label, index)),
            _ => index += 1,
        }
    }
    let offset = |from: usize, to: Option<Label>| -> u8 {
        let Some(to) = to else { return 0 };
        let target = labels
            .iter()
            .find(|(label, _)| *label == to)
            .map(|(_, at)| *at)
            .unwrap_or_else(|| panic!("seccomp label {to:?} is never placed"));
        u8::try_from(
            target
                .checked_sub(from + 1)
                .expect("seccomp jumps only forward"),
        )
        .expect("seccomp jump fits in a byte")
    };
    let mut program = Vec::with_capacity(index);
    for step in steps {
        let at = program.len();
        match step {
            Step::Load(offset) => program.push(statement(BPF_LD | BPF_W | BPF_ABS, *offset)),
            Step::And(mask) => program.push(statement(BPF_ALU | BPF_AND | BPF_K, *mask)),
            Step::JumpEq { k, then, otherwise } => program.push(jump(
                BPF_JMP | BPF_JEQ | BPF_K,
                *k,
                offset(at, *then),
                offset(at, *otherwise),
            )),
            Step::Return(verdict) => program.push(statement(BPF_RET | BPF_K, *verdict)),
            Step::Mark(_) => {}
        }
    }
    program
}

fn refusing(numbers: &[u32], to: Label) -> impl Iterator<Item = Step> + '_ {
    numbers.iter().map(move |nr| Step::JumpEq {
        k: *nr,
        then: Some(to),
        otherwise: None,
    })
}

// WHY: only a listed family opens, so one the kernel gains later is refused. TCP is asked for by
// protocol as well, because MPTCP and SCTP are stream sockets that Landlock's TCP rules do not judge.
fn socket_steps(sockets: Sockets) -> Vec<Step> {
    use Label::*;
    let when = |k: libc::c_int, then, otherwise| Step::JumpEq {
        k: k as u32,
        then,
        otherwise,
    };
    let mut steps = vec![
        Step::Mark(Socket),
        Step::Load(data_arg_low(0)),
        when(libc::AF_UNIX, Some(Allow), None),
    ];
    if sockets == Sockets::UnixAndTcp {
        steps.extend([
            when(libc::AF_INET, Some(Tcp), None),
            when(libc::AF_INET6, Some(Tcp), Some(Refuse)),
            Step::Mark(Tcp),
            Step::Load(data_arg_low(1)),
            Step::And(SOCK_TYPE_MASK),
            when(libc::SOCK_STREAM, None, Some(Refuse)),
            Step::Load(data_arg_low(2)),
            when(0, Some(Allow), None),
            when(libc::IPPROTO_TCP, Some(Allow), Some(Refuse)),
        ]);
    } else {
        steps.push(Step::Return(errno(libc::EPERM)));
    }
    steps
}

pub(crate) fn floor_filter(sockets: Sockets) -> Vec<libc::sock_filter> {
    use Label::*;
    let judged: &[u32] = if sockets == Sockets::Any {
        &[]
    } else {
        &NATIVE_SOCKET
    };
    let mut steps = vec![
        Step::Load(DATA_ARCH),
        Step::JumpEq {
            k: AUDIT_ARCH,
            then: Some(Native),
            otherwise: None,
        },
        Step::JumpEq {
            k: AUDIT_ARCH_COMPAT,
            then: Some(Compat),
            otherwise: Some(Refuse),
        },
        Step::Mark(Native),
        Step::Load(DATA_NR),
    ];
    steps.extend(refusing(&NATIVE_SETSOCKOPT, Check));
    steps.extend(refusing(&NATIVE_IO_URING, Unsupported));
    steps.extend(refusing(judged, Socket));
    steps.extend([
        Step::Return(SECCOMP_RET_ALLOW),
        Step::Mark(Compat),
        Step::Load(DATA_NR),
    ]);
    steps.extend(refusing(&COMPAT_IO_URING, Unsupported));
    if sockets != Sockets::Any {
        steps.extend(refusing(&[COMPAT_SOCKET], Socket));
    }
    steps.extend([Step::JumpEq {
        k: COMPAT_SETSOCKOPT,
        then: Some(Check),
        otherwise: None,
    }]);
    #[cfg(target_arch = "x86_64")]
    steps.extend([
        Step::JumpEq {
            k: I386_SOCKETCALL,
            then: Some(Socketcall),
            otherwise: Some(Allow),
        },
        Step::Mark(Socketcall),
        Step::Load(data_arg_low(0)),
    ]);
    // WHY: socketcall hides socket's arguments behind a pointer too, so its family cannot be judged.
    #[cfg(target_arch = "x86_64")]
    if sockets != Sockets::Any {
        steps.extend(refusing(&[SOCKETCALL_SOCKET], Refuse));
    }
    #[cfg(target_arch = "x86_64")]
    steps.extend([Step::JumpEq {
        k: SOCKETCALL_SETSOCKOPT,
        then: Some(Refuse),
        otherwise: Some(Allow),
    }]);
    #[cfg(target_arch = "aarch64")]
    steps.push(Step::Return(SECCOMP_RET_ALLOW));
    if sockets != Sockets::Any {
        steps.extend(socket_steps(sockets));
    }
    // WHY: only the low word of level and optname is compared: the kernel truncates both to int,
    // so requiring a zero high word would let set high bits slip past.
    steps.extend([
        Step::Mark(Check),
        Step::Load(data_arg_low(1)),
        Step::JumpEq {
            k: libc::IPPROTO_TCP as u32,
            then: None,
            otherwise: Some(Allow),
        },
        Step::Load(data_arg_low(2)),
        Step::JumpEq {
            k: TCP_ULP,
            then: Some(Refuse),
            otherwise: Some(Allow),
        },
        Step::Mark(Allow),
        Step::Return(SECCOMP_RET_ALLOW),
        Step::Mark(Refuse),
        Step::Return(errno(libc::EPERM)),
        Step::Mark(Unsupported),
        Step::Return(errno(libc::ENOSYS)),
    ]);
    assemble(&steps)
}

pub(crate) fn floor_with(sockets: Sockets) -> &'static [libc::sock_filter] {
    static ANY: OnceLock<Vec<libc::sock_filter>> = OnceLock::new();
    static UNIX_ONLY: OnceLock<Vec<libc::sock_filter>> = OnceLock::new();
    static UNIX_AND_TCP: OnceLock<Vec<libc::sock_filter>> = OnceLock::new();
    match sockets {
        Sockets::Any => &ANY,
        Sockets::UnixOnly => &UNIX_ONLY,
        Sockets::UnixAndTcp => &UNIX_AND_TCP,
    }
    .get_or_init(|| floor_filter(sockets))
}

pub(crate) fn add_kernel_floor(command: &mut std::process::Command) {
    let program = floor_with(Sockets::Any);
    // SAFETY: runs in the forked child before exec. The program was built before the fork, so the
    // hook only makes the two prctl calls.
    unsafe {
        command.pre_exec(move || install(program));
    }
}

pub(crate) fn install(filter: &[libc::sock_filter]) -> io::Result<()> {
    let program = libc::sock_fprog {
        len: filter.len() as libc::c_ushort,
        filter: filter.as_ptr().cast_mut(),
    };
    // SAFETY: no_new_privs is set first, as unprivileged seccomp requires; the program pointer is
    // valid for the duration of the call, which copies it and never writes through it.
    unsafe {
        if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
            return Err(io::Error::last_os_error());
        }
        if libc::prctl(
            libc::PR_SET_SECCOMP,
            SECCOMP_MODE_FILTER,
            &program as *const libc::sock_fprog,
        ) != 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn evaluate(
        program: &[libc::sock_filter],
        arch: u32,
        nr: u32,
        args: [u64; 6],
    ) -> u32 {
        let mut data = Vec::with_capacity(64);
        data.extend(nr.to_le_bytes());
        data.extend(arch.to_le_bytes());
        data.extend(0u64.to_le_bytes());
        for arg in args {
            data.extend(arg.to_le_bytes());
        }
        let mut accumulator = 0u32;
        let mut pc = 0usize;
        loop {
            let insn = program[pc];
            pc += 1;
            let taken = |hit: bool| usize::from(if hit { insn.jt } else { insn.jf });
            match insn.code {
                code if code == BPF_LD | BPF_W | BPF_ABS => {
                    let at = insn.k as usize;
                    accumulator = u32::from_le_bytes(data[at..at + 4].try_into().unwrap());
                }
                code if code == BPF_JMP | BPF_JEQ | BPF_K => pc += taken(accumulator == insn.k),
                code if code == BPF_JMP | BPF_JSET | BPF_K => {
                    pc += taken(accumulator & insn.k != 0)
                }
                code if code == BPF_ALU | BPF_AND | BPF_K => accumulator &= insn.k,
                code if code == BPF_RET | BPF_K => return insn.k,
                code => panic!("the evaluator does not model BPF opcode {code:#x}"),
            }
        }
    }

    const HIGH: u64 = 0xdead_beef_0000_0000;

    fn sockopt(level: u64, name: u64) -> [u64; 6] {
        [3, level, name, 0, 0, 0]
    }

    #[test]
    fn the_kernel_floor_refuses_only_tcp_ulp() {
        let refuse = errno(libc::EPERM);
        let allow = SECCOMP_RET_ALLOW;
        let native = libc::SYS_setsockopt as u32;
        let mut cases: Vec<(&str, u32, u32, [u64; 6], u32)> = vec![
            ("native TCP_ULP", AUDIT_ARCH, native, sockopt(6, 31), refuse),
            (
                "high-word garbage",
                AUDIT_ARCH,
                native,
                sockopt(HIGH | 6, HIGH | 31),
                refuse,
            ),
            ("TCP_NODELAY", AUDIT_ARCH, native, sockopt(6, 1), allow),
            ("SO_REUSEADDR", AUDIT_ARCH, native, sockopt(1, 2), allow),
            ("SO_KEEPALIVE", AUDIT_ARCH, native, sockopt(1, 9), allow),
            (
                "splice",
                AUDIT_ARCH,
                libc::SYS_splice as u32,
                sockopt(6, 31),
                allow,
            ),
            (
                "getsockopt TCP_ULP",
                AUDIT_ARCH,
                libc::SYS_getsockopt as u32,
                sockopt(6, 31),
                allow,
            ),
            (
                "an unknown arch",
                0x4000_00F3,
                native,
                sockopt(1, 9),
                refuse,
            ),
        ];
        #[cfg(target_arch = "x86_64")]
        cases.extend([
            (
                "x32 TCP_ULP",
                AUDIT_ARCH,
                X32_SYSCALL_BIT | 541,
                sockopt(6, 31),
                refuse,
            ),
            (
                "x32 SO_KEEPALIVE",
                AUDIT_ARCH,
                X32_SYSCALL_BIT | 541,
                sockopt(1, 9),
                allow,
            ),
            ("i386 TCP_ULP", 0x4000_0003, 366, sockopt(6, 31), refuse),
            ("i386 TCP_NODELAY", 0x4000_0003, 366, sockopt(6, 1), allow),
            (
                "i386 socketcall setsockopt",
                0x4000_0003,
                102,
                [14, 0, 0, 0, 0, 0],
                refuse,
            ),
            (
                "i386 socketcall socket",
                0x4000_0003,
                102,
                [1, 0, 0, 0, 0, 0],
                allow,
            ),
            ("i386 splice", 0x4000_0003, 313, sockopt(6, 31), allow),
        ]);
        #[cfg(target_arch = "aarch64")]
        cases.extend([
            ("ARM TCP_ULP", 0x4000_0028, 294, sockopt(6, 31), refuse),
            ("ARM TCP_NODELAY", 0x4000_0028, 294, sockopt(6, 1), allow),
            ("ARM splice", 0x4000_0028, 340, sockopt(6, 31), allow),
        ]);
        let unsupported = errno(libc::ENOSYS);
        cases.extend([
            (
                "io_uring_setup",
                AUDIT_ARCH,
                libc::SYS_io_uring_setup as u32,
                [0; 6],
                unsupported,
            ),
            (
                "io_uring_enter",
                AUDIT_ARCH,
                libc::SYS_io_uring_enter as u32,
                [0; 6],
                unsupported,
            ),
            (
                "io_uring_register",
                AUDIT_ARCH,
                libc::SYS_io_uring_register as u32,
                [0; 6],
                unsupported,
            ),
            (
                "compat io_uring_setup",
                AUDIT_ARCH_COMPAT,
                425,
                [0; 6],
                unsupported,
            ),
            (
                "compat io_uring_register",
                AUDIT_ARCH_COMPAT,
                427,
                [0; 6],
                unsupported,
            ),
        ]);
        #[cfg(target_arch = "x86_64")]
        cases.push((
            "x32 io_uring_setup",
            AUDIT_ARCH,
            X32_SYSCALL_BIT | 425,
            [0; 6],
            unsupported,
        ));
        for sockets in [Sockets::Any, Sockets::UnixOnly, Sockets::UnixAndTcp] {
            let program = floor_filter(sockets);
            for (name, arch, nr, args, expected) in &cases {
                if sockets != Sockets::Any && *name == "i386 socketcall socket" {
                    continue;
                }
                assert_eq!(
                    evaluate(&program, *arch, *nr, *args),
                    *expected,
                    "{sockets:?} {name}: arch {arch:#x} nr {nr}"
                );
            }
        }
    }

    #[test]
    fn a_socket_rule_lists_what_opens_on_every_entry_point() {
        let refuse = errno(libc::EPERM);
        let mut entries = vec![(AUDIT_ARCH_COMPAT, COMPAT_SOCKET)];
        entries.extend(NATIVE_SOCKET.map(|nr| (AUDIT_ARCH, nr)));
        let (stream, dgram) = (libc::SOCK_STREAM as u64, libc::SOCK_DGRAM as u64);
        let cloexec = libc::SOCK_CLOEXEC as u64;
        for (arch, nr) in entries {
            for family in 0..64u64 {
                let args = [HIGH | family, HIGH | stream | cloexec, HIGH, 0, 0, 0];
                let opens =
                    |sockets| evaluate(&floor_filter(sockets), arch, nr, args) == SECCOMP_RET_ALLOW;
                let unix = family == libc::AF_UNIX as u64;
                let inet = [libc::AF_INET as u64, libc::AF_INET6 as u64].contains(&family);
                assert!(opens(Sockets::Any), "{arch:#x} {nr} family {family}");
                assert_eq!(
                    opens(Sockets::UnixOnly),
                    unix,
                    "{arch:#x} {nr} family {family}"
                );
                assert_eq!(
                    opens(Sockets::UnixAndTcp),
                    unix || inet,
                    "{arch:#x} {nr} family {family}"
                );
            }
            let tcp = floor_filter(Sockets::UnixAndTcp);
            for (kind, protocol) in [(dgram, 0), (stream, 132), (stream, 262), (3, 6), (5, 0)] {
                let args = [libc::AF_INET as u64, kind, protocol, 0, 0, 0];
                assert_eq!(evaluate(&tcp, arch, nr, args), refuse, "{kind} {protocol}");
            }
        }
        #[cfg(target_arch = "x86_64")]
        for sockets in [Sockets::UnixOnly, Sockets::UnixAndTcp] {
            let program = floor_filter(sockets);
            let socketcall =
                |call| evaluate(&program, AUDIT_ARCH_COMPAT, 102, [call, 0, 0, 0, 0, 0]);
            assert_eq!(socketcall(1), refuse);
            assert_eq!(socketcall(8), SECCOMP_RET_ALLOW);
        }
    }
}
