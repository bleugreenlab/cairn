use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use super::super::seccomp::tests::evaluate;
use super::*;

const ROLE: &str = "CAIRN_TEST_FENCED_ROLE";
const SUBJECT: &str = "CAIRN_TEST_FENCED_SUBJECT";
const REPORT: &str = "report:";
const EQUIPPED: Host = Host {
    nvidia: true,
    executor_unit: true,
    kernel_shortfall,
};

fn skip_without_thread_name_broker(test: &str) -> bool {
    let why = match kernel_shortfall() {
        Some(reason) => reason.to_string(),
        None => match std::fs::OpenOptions::new()
            .write(true)
            .open("/proc/self/comm")
        {
            Ok(_) => return false,
            Err(error) => format!("this process is itself fenced: {error}"),
        },
    };
    eprintln!("skipping {test}: {why}");
    cairn_common::skip_ledger::record_skip(test, "thread-name-broker-unavailable");
    true
}

fn skip_without_cuda(test: &str) -> bool {
    let unfenced = report(&child("cuda", "", false).output().unwrap());
    if unfenced == "cuInit=0" {
        return false;
    }
    eprintln!("skipping {test}: CUDA does not start here unfenced either: {unfenced}");
    cairn_common::skip_ledger::record_skip(test, "cuda-unavailable");
    true
}

fn child(role: &str, subject: &str, forked: bool) -> Command {
    let exe = std::env::current_exe().unwrap();
    let entry = [
        "--exact",
        "linux::thread_names::tests::fenced_child_entry",
        "--nocapture",
    ];
    let mut command = if forked {
        let mut shell = Command::new("/bin/sh");
        shell.args(["-c", "\"$0\" \"$@\"; exit $?"]).arg(exe);
        shell
    } else {
        Command::new(exe)
    };
    command
        .args(entry)
        .env(ROLE, role)
        .env(SUBJECT, subject)
        .stdin(Stdio::null());
    command
}

fn report(output: &Output) -> String {
    let text = String::from_utf8_lossy(&output.stdout);
    text.lines()
        .find_map(|line| line.split_once(REPORT))
        .map(|(_, report)| report.trim().to_string())
        .unwrap_or_else(|| panic!("the child reported nothing: {output:?}"))
}

fn fence(command: &mut Command, policy: &SandboxPolicy, host: Host) {
    super::super::install_pre_exec_given(command, policy, None, None, host, None)
        .expect("install the fence");
}

fn run_policy() -> (tempfile::TempDir, SandboxPolicy) {
    let worktree = tempfile::tempdir().unwrap();
    let policy = SandboxPolicy::for_run(worktree.path(), &[], Vec::new());
    (worktree, policy)
}

fn open_as_libcuda(path: &str) -> Result<OwnedFd, i32> {
    let path = std::ffi::CString::new(path).unwrap();
    // SAFETY: a NUL-terminated path; a returned descriptor is new.
    unsafe {
        let fd = libc::open(path.as_ptr(), NAMING_FLAGS, NAMING_MODE as libc::c_uint);
        if fd < 0 {
            Err(last_errno())
        } else {
            Ok(OwnedFd::from_raw_fd(fd))
        }
    }
}

fn parked_thread() -> i32 {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        // SAFETY: gettid cannot fail.
        sender.send(unsafe { libc::gettid() }).unwrap();
        loop {
            std::thread::park();
        }
    });
    receiver.recv().unwrap()
}

fn name_a_second_thread() -> String {
    let path = format!("/proc/self/task/{}/comm", parked_thread());
    match open_as_libcuda(&path) {
        Ok(comm) => {
            let mut comm = std::fs::File::from(comm);
            io::Write::write_all(&mut comm, b"cuda-helper").unwrap();
            std::fs::read_to_string(&path).unwrap().trim().to_string()
        }
        Err(errno) => format!("errno {errno}"),
    }
}

fn open_an_outside_process(pid: &str) -> String {
    let mut outcomes = Vec::new();
    let mut attempt = |path: String| {
        let plain = std::fs::OpenOptions::new().write(true).open(&path);
        for (how, errno) in [
            (
                "plain",
                plain.map_or_else(|error| error.raw_os_error().unwrap_or(-1), |_| 0),
            ),
            (
                "brokered",
                open_as_libcuda(&path).map_or_else(|errno| errno, |_| 0),
            ),
        ] {
            outcomes.push(format!("{path} {how} {errno}"));
        }
    };
    for file in ["comm", "oom_score_adj", "coredump_filter", "clear_refs"] {
        attempt(format!("/proc/{pid}/{file}"));
    }
    attempt(format!("/proc/{pid}/task/{pid}/comm"));
    attempt(format!("/proc/self/task/{pid}/comm"));
    attempt("/proc/self/oom_score_adj".to_string());
    outcomes.join(";")
}

static SIGNALS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

extern "C" fn count_signal(_: libc::c_int) {
    SIGNALS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

struct Storm {
    opens: u64,
    pace: Duration,
    signal_every: Duration,
    restart: bool,
    comm_too: bool,
}

fn open_under_signals(directory: &str, storm: Storm) -> String {
    // SAFETY: installs a handler that only touches an atomic.
    let worker = unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = count_signal as *const () as libc::sighandler_t;
        action.sa_flags = if storm.restart { libc::SA_RESTART } else { 0 };
        assert_eq!(
            libc::sigaction(libc::SIGUSR1, &action, std::ptr::null_mut()),
            0
        );
        libc::pthread_self()
    };
    let file = format!("{directory}/opened");
    // SAFETY: gettid cannot fail.
    let comm = format!("/proc/self/task/{}/comm", unsafe { libc::gettid() });
    let descriptors = || std::fs::read_dir("/proc/self/fd").unwrap().count();
    let before = descriptors();
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sender = {
        let done = done.clone();
        std::thread::spawn(move || {
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                std::thread::sleep(storm.signal_every);
                // SAFETY: the worker outlives this thread, which it joins.
                unsafe { libc::pthread_kill(worker, libc::SIGUSR1) };
            }
        })
    };
    let (mut interrupted, mut other) = (0u64, 0u64);
    let mut spent = Duration::ZERO;
    for turn in 0..storm.opens {
        let path = if storm.comm_too && turn % 2 == 1 {
            &comm
        } else {
            &file
        };
        let started = Instant::now();
        let opened = open_as_libcuda(path);
        spent += started.elapsed();
        match opened {
            Ok(_) => {}
            Err(libc::EINTR) => interrupted += 1,
            Err(_) => other += 1,
        }
        while started.elapsed() < storm.pace {
            std::hint::spin_loop();
        }
    }
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    sender.join().unwrap();
    format!(
        "signals={} interrupted={interrupted} other={other} leaked={} mean_open_us={:.1}",
        SIGNALS.load(std::sync::atomic::Ordering::Relaxed),
        descriptors() as i64 - before as i64,
        spent.as_secs_f64() * 1e6 / storm.opens as f64,
    )
}

fn field(report: &str, name: &str) -> i64 {
    report
        .split_whitespace()
        .find_map(|part| part.strip_prefix(name)?.strip_prefix('='))
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("no {name} in {report}"))
}

fn initialize_cuda() -> String {
    // SAFETY: cuInit takes one unsigned flag word and returns a status; the library stays loaded.
    unsafe {
        let library = libc::dlopen(c"libcuda.so.1".as_ptr(), libc::RTLD_NOW);
        if library.is_null() {
            return "no libcuda".to_string();
        }
        let symbol = libc::dlsym(library, c"cuInit".as_ptr());
        if symbol.is_null() {
            return "no cuInit".to_string();
        }
        let initialize: extern "C" fn(libc::c_uint) -> libc::c_int = std::mem::transmute(symbol);
        format!("cuInit={}", initialize(0))
    }
}

fn filter_count() -> String {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("Seccomp_filters:"))
        .unwrap()
        .trim()
        .to_string()
}

#[test]
fn fenced_child_entry() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    let subject = std::env::var(SUBJECT).unwrap();
    let storm = |restart| Storm {
        opens: 20_000,
        pace: Duration::ZERO,
        signal_every: Duration::from_millis(1),
        restart,
        comm_too: true,
    };
    let outcome = match role.as_str() {
        "name" => name_a_second_thread(),
        "outside" => open_an_outside_process(&subject),
        "interrupted" => open_under_signals(&subject, storm(false)),
        "restarted" => open_under_signals(&subject, storm(true)),
        "measured" => open_under_signals(
            &subject,
            Storm {
                opens: 60_000,
                pace: Duration::from_millis(1),
                signal_every: Duration::from_millis(10),
                restart: false,
                comm_too: false,
            },
        ),
        "cuda" => initialize_cuda(),
        "filters" => filter_count(),
        other => panic!("no role {other}"),
    };
    println!("{REPORT} {outcome}");
}

#[test]
fn the_filter_notifies_only_for_the_exact_open() {
    let filter = naming_filter();
    let openat = libc::SYS_openat as u32;
    let exact = [
        libc::AT_FDCWD as u32 as u64,
        0x1000,
        NAMING_FLAGS as u64,
        NAMING_MODE as u64,
        0,
        0,
    ];
    let with = |index: usize, value: u64| {
        let mut args = exact;
        args[index] = value;
        args
    };
    assert_eq!(
        evaluate(&filter, AUDIT_ARCH, openat, exact),
        SECCOMP_RET_USER_NOTIF
    );
    for (name, arch, nr, args) in [
        (
            "close-on-exec",
            AUDIT_ARCH,
            openat,
            with(2, (NAMING_FLAGS | libc::O_CLOEXEC) as u64),
        ),
        (
            "append",
            AUDIT_ARCH,
            openat,
            with(2, (libc::O_WRONLY | libc::O_CREAT | libc::O_APPEND) as u64),
        ),
        ("read", AUDIT_ARCH, openat, with(2, 0)),
        ("another mode", AUDIT_ARCH, openat, with(3, 0o644)),
        ("another syscall", AUDIT_ARCH, libc::SYS_read as u32, exact),
        ("another architecture", 0x4000_00f3, openat, exact),
    ] {
        assert_eq!(
            evaluate(&filter, arch, nr, args),
            SECCOMP_RET_ALLOW,
            "{name}"
        );
    }
}

#[test]
fn only_a_callers_own_numbered_thread_is_recognized() {
    assert_eq!(named_thread(b"/proc/self/task/4242/comm\0junk"), Some(4242));
    for refused in [
        &b"/proc/self/task/4242/comm"[..],
        b"/proc/self/task//comm\0",
        b"/proc/self/task/+42/comm\0",
        b"/proc/self/task/42/../43/comm\0",
        b"/proc/self/task/42/comm/\0",
        b"/proc/self/task/42/oom_score_adj\0",
        b"/proc/self/task/99999999999/comm\0",
        b"/proc/42/task/42/comm\0",
        b"/proc/self/comm\0",
    ] {
        assert_eq!(
            named_thread(refused),
            None,
            "{}",
            String::from_utf8_lossy(refused)
        );
    }
}

#[test]
fn a_fenced_process_names_its_own_second_thread_directly_and_when_forked_live() {
    if skip_without_thread_name_broker(
        "a_fenced_process_names_its_own_second_thread_directly_and_when_forked_live",
    ) {
        return;
    }
    let (_worktree, policy) = run_policy();
    for forked in [false, true] {
        let mut without = child("name", "", forked);
        fence(
            &mut without,
            &policy,
            Host {
                nvidia: false,
                ..EQUIPPED
            },
        );
        assert_eq!(
            report(&without.output().unwrap()),
            format!("errno {}", libc::EACCES),
            "the fence alone refuses it (forked: {forked})"
        );
        let mut with = child("name", "", forked);
        fence(&mut with, &policy, EQUIPPED);
        assert_eq!(
            report(&with.output().unwrap()),
            "cuda-helper",
            "forked: {forked}"
        );
    }
}

#[test]
fn an_outside_process_keeps_its_control_files_live() {
    let (_worktree, policy) = run_policy();
    let mut outside = Command::new("sleep").arg("60").spawn().unwrap();
    let mut command = child("outside", &outside.id().to_string(), true);
    fence(&mut command, &policy, EQUIPPED);
    let output = command.output();
    let _ = outside.kill();
    let _ = outside.wait();
    let outcomes = report(&output.unwrap());
    assert_eq!(outcomes.split(';').count(), 14, "{outcomes}");
    for outcome in outcomes.split(';') {
        let errno = outcome.rsplit(' ').next().unwrap().parse::<i32>().unwrap();
        let expected = if outcome.starts_with("/proc/self/task/") {
            libc::ENOENT
        } else {
            libc::EACCES
        };
        assert_eq!(errno, expected, "{outcome}");
    }
}

#[test]
fn an_ordinary_redirect_still_obeys_the_fence_live() {
    let (worktree, policy) = run_policy();
    let outside = tempfile::tempdir().unwrap();
    let (inside, refused) = (worktree.path().join("in"), outside.path().join("out"));
    let mut command = Command::new("/bin/sh");
    command.args([
        "-c",
        &format!(
            "echo kept > '{}'; echo lost > '{}'",
            inside.display(),
            refused.display()
        ),
    ]);
    fence(&mut command, &policy, EQUIPPED);
    let output = command.output().unwrap();
    assert_eq!(std::fs::read_to_string(&inside).unwrap(), "kept\n");
    assert!(!refused.exists());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("ermission denied"),
        "{output:?}"
    );
}

#[test]
fn only_an_ordinary_run_on_an_equipped_executor_carries_the_filter_live() {
    if skip_without_thread_name_broker(
        "only_an_ordinary_run_on_an_equipped_executor_carries_the_filter_live",
    ) {
        return;
    }
    let (worktree, run) = run_policy();
    let readonly = SandboxPolicy::for_readonly_checkout(worktree.path(), &[], Vec::new());
    let service = SandboxPolicy::for_service(worktree.path(), &[], Vec::new());
    let count = |policy: &SandboxPolicy, host: Host| {
        let mut command = child("filters", "", false);
        fence(&mut command, policy, host);
        report(&command.output().unwrap()).parse::<u32>().unwrap()
    };
    let no_device = Host {
        nvidia: false,
        ..EQUIPPED
    };
    let no_unit = Host {
        executor_unit: false,
        ..EQUIPPED
    };
    let floor = count(&run, no_device);
    assert_eq!(count(&run, EQUIPPED), floor + 1);
    assert_eq!(count(&readonly, EQUIPPED), floor + 1);
    assert_eq!(count(&run, no_unit), floor);
    assert_eq!(count(&service, EQUIPPED), floor);
    let page_call = SandboxPolicy::for_page_call(worktree.path(), &[], 4321);
    assert_eq!(
        withheld(&page_call, EQUIPPED).as_deref(),
        Some("not in this policy")
    );
}

#[test]
fn signals_leak_no_descriptor_and_fail_an_open_only_with_eintr_live() {
    if skip_without_thread_name_broker(
        "signals_leak_no_descriptor_and_fail_an_open_only_with_eintr_live",
    ) {
        return;
    }
    let (worktree, policy) = run_policy();
    let directory = worktree.path().to_string_lossy().into_owned();
    for role in ["interrupted", "restarted"] {
        let mut command = child(role, &directory, false);
        fence(&mut command, &policy, EQUIPPED);
        let report = report(&command.output().unwrap());
        eprintln!("{role}: {report}");
        assert!(field(&report, "signals") > 0, "{role}: {report}");
        assert_eq!(field(&report, "other"), 0, "{role}: {report}");
        assert_eq!(field(&report, "leaked"), 0, "{role}: {report}");
        if role == "restarted" {
            assert_eq!(field(&report, "interrupted"), 0, "{report}");
        }
    }
}

#[test]
fn a_listener_lost_in_transfer_refuses_the_spawn_instead_of_hanging_it() {
    let (ours, theirs) = UnixStream::pair().unwrap();
    theirs.set_read_timeout(Some(ACCEPTANCE_WAIT)).unwrap();
    std::thread::spawn(move || supervise(ours));
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut command = Command::new("/bin/true");
        // SAFETY: the hook makes only syscalls on data built before the fork.
        unsafe {
            command.pre_exec(move || {
                send(theirs.as_raw_fd(), 0, None)?;
                await_acceptance(theirs.as_raw_fd())
            });
        }
        sender.send(command.status()).unwrap();
    });
    let outcome = receiver
        .recv_timeout(ACCEPTANCE_WAIT / 2)
        .expect("the rejection ends the spawn well before the wait would");
    assert_eq!(
        outcome.expect_err("no listener, no spawn").raw_os_error(),
        Some(libc::EPIPE)
    );
}

#[test]
fn an_unanswered_handover_ends_by_itself() {
    let (ours, theirs) = UnixStream::pair().unwrap();
    theirs
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    // SAFETY: reads one byte from a live socket.
    assert!(unsafe { await_acceptance(theirs.as_raw_fd()) }.is_err());
    drop(ours);
}

#[test]
fn the_supervisor_ends_with_its_spawn_live() {
    let finishes = |supervisor: JoinHandle<()>| {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !supervisor.is_finished() {
            assert!(
                Instant::now() < deadline,
                "the supervisor outlived its spawn"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        supervisor.join().unwrap();
    };
    let mut never_spawned = Command::new("/bin/true");
    let supervisor = install(&mut never_spawned).unwrap();
    drop(never_spawned);
    finishes(supervisor);

    let mut command = Command::new("/bin/true");
    super::super::seccomp::add_kernel_floor(&mut command);
    let supervisor = install(&mut command).unwrap();
    assert!(command.status().unwrap().success());
    assert!(command.status().unwrap().success(), "a second spawn");
    drop(command);
    finishes(supervisor);
}

#[test]
fn cuda_initializes_under_the_fence_directly_and_when_forked_live() {
    if skip_without_thread_name_broker(
        "cuda_initializes_under_the_fence_directly_and_when_forked_live",
    ) {
        return;
    }
    if skip_without_cuda("cuda_initializes_under_the_fence_directly_and_when_forked_live") {
        return;
    }
    let (_worktree, policy) = run_policy();
    for forked in [false, true] {
        let mut command = child("cuda", "", forked);
        fence(&mut command, &policy, EQUIPPED);
        let fenced = report(&command.output().unwrap());
        eprintln!("fenced (forked: {forked}): {fenced}");
        assert_eq!(fenced, "cuInit=0", "forked: {forked}");
    }
}

#[test]
#[ignore = "a measurement: run it by name on the machine whose numbers are wanted"]
fn measure_interrupted_opens_and_added_delay() {
    let (worktree, policy) = run_policy();
    let directory = worktree.path().to_string_lossy().into_owned();
    for host in [
        Host {
            nvidia: false,
            ..EQUIPPED
        },
        EQUIPPED,
    ] {
        let mut command = child("measured", &directory, false);
        fence(&mut command, &policy, host);
        eprintln!(
            "{}: {}",
            describe(&policy, host),
            report(&command.output().unwrap())
        );
    }
}
