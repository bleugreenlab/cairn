use super::{LockHolder, LockProofError};
use cairn_procmem::platform::{
    list_all_pids, list_descriptors, read_short_info, vnode_identity, VnodeIdentity,
};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::Path;
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

// WHY: 401 of 402 processes read in parallel answered within 500 ms; the one with a file open on a
// stalled NFS mount had not answered after 60 s.
const QUIET_LIMIT: Duration = Duration::from_millis(500);
const SCAN_LIMIT: Duration = Duration::from_secs(2);
// WHY: a pause this long means the running looks may all be stalled, so more are started and a
// holder further down the list is still reached.
const PAUSE: Duration = Duration::from_millis(20);
const LOOKERS: usize = 8;
const WAITING_PER_PROCESS: usize = 4;

static KERNEL: LazyLock<Looks> = LazyLock::new(|| Looks::new(has_open));

// WHY: this names a holder for messages. Nothing is removed on its answer, which can miss one.
pub(super) fn holder(lock: &Path) -> Result<Option<LockHolder>, LockProofError> {
    let pids = list_all_pids().map_err(|error| withheld(lock, "list processes", &error))?;
    holder_among(&pids, lock, &KERNEL)
}

fn holder_among(
    pids: &[u32],
    lock: &Path,
    looks: &Looks,
) -> Result<Option<LockHolder>, LockProofError> {
    use std::os::unix::fs::MetadataExt;

    let target = match lock.metadata() {
        Ok(metadata) => VnodeIdentity {
            dev: metadata.dev() as u32,
            ino: metadata.ino(),
        },
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(LockProofError::Failed(format!(
                "inspect {}: {error}",
                lock.display()
            )));
        }
    };
    // WHY: the kernel refuses an ordinary user every process with another effective uid.
    let uid = unsafe { libc::geteuid() };
    let processes = pids
        .iter()
        .filter_map(|pid| Some((*pid, read_short_info(*pid).ok()?)))
        .filter(|(_, process)| uid == 0 || process.pbsi_uid == uid)
        .map(|(pid, process)| (pid, process.command()))
        .collect();
    scan(processes, lock, target, looks)
}

fn scan(
    mut unanswered: BTreeMap<u32, String>,
    lock: &Path,
    target: VnodeIdentity,
    looks: &Looks,
) -> Result<Option<LockHolder>, LockProofError> {
    let queue: Queue = Arc::new(Mutex::new(
        unanswered.keys().copied().collect::<Vec<_>>().into_iter(),
    ));
    let (send, answers) = channel();
    let start_lookers = || {
        (0..LOOKERS.min(locked(&queue).len()))
            .try_for_each(|_| looks.start(target, &queue, &send))
            .map_err(|error| withheld(lock, "start looking", &error))
    };
    start_lookers()?;
    let started = Instant::now();
    let mut last_answer = started;
    let mut unread = None;
    while !unanswered.is_empty() {
        match answers.recv_timeout(PAUSE) {
            Ok((pid, answer)) => {
                last_answer = Instant::now();
                let command = unanswered.remove(&pid).unwrap_or_default();
                match answer {
                    Ok(true) => {
                        return Ok(Some(LockHolder {
                            pid: pid.to_string(),
                            command,
                        }));
                    }
                    Ok(false) => {}
                    Err(error) => {
                        unread.get_or_insert((pid, command, error));
                    }
                }
            }
            Err(_) if locked(&queue).len() > 0 => start_lookers()?,
            Err(_) if last_answer.elapsed() >= QUIET_LIMIT => break,
            Err(_) => {}
        }
        if started.elapsed() >= SCAN_LIMIT {
            break;
        }
    }
    let unread = unread.or_else(|| {
        let (pid, command) = unanswered.pop_first()?;
        Some((pid, command, stalled()))
    });
    unread.map_or(Ok(None), |(pid, command, error)| {
        let what = format!("read what pid {pid} ({command}) has open");
        Err(withheld(lock, &what, &error))
    })
}

fn withheld(lock: &Path, what: &str, error: &io::Error) -> LockProofError {
    LockProofError::Withheld(format!(
        "ask the kernel who holds {}: {what}: {error}",
        lock.display()
    ))
}

fn has_open(pid: u32, target: VnodeIdentity) -> io::Result<bool> {
    let gone = |error: &io::Error| error.raw_os_error() == Some(libc::ESRCH);
    let descriptors = match list_descriptors(pid) {
        Ok(descriptors) => descriptors,
        Err(error) if gone(&error) => return Ok(false),
        Err(error) => return Err(error),
    };
    let mut unread = None;
    for descriptor in descriptors
        .iter()
        .filter(|descriptor| descriptor.proc_fdtype == libc::PROX_FDTYPE_VNODE as u32)
    {
        match vnode_identity(pid, descriptor.proc_fd) {
            Ok(held) if held == target => return Ok(true),
            Ok(_) => {}
            Err(error) if gone(&error) => return Ok(false),
            // WHY: the descriptor closed, its file was revoked, or the kernel would refuse us a
            // `stat` of that file, which it has just allowed for the lock.
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(libc::EBADF | libc::ENOENT | libc::EPERM | libc::EACCES)
                ) => {}
            Err(error) => {
                unread.get_or_insert(error);
            }
        }
    }
    unread.map_or(Ok(false), Err)
}

type Look = dyn Fn(u32, VnodeIdentity) -> io::Result<bool> + Send + Sync;
type Queue = Arc<Mutex<std::vec::IntoIter<u32>>>;

// WHY: the kernel asks a file's server for its attributes and nothing cancels that call, so a look
// that stalls keeps its thread. `waiting` bounds those threads across calls.
struct Looks {
    look: Arc<Look>,
    waiting: Arc<Mutex<HashMap<u32, usize>>>,
}

impl Looks {
    fn new(look: impl Fn(u32, VnodeIdentity) -> io::Result<bool> + Send + Sync + 'static) -> Self {
        Self {
            look: Arc::new(look),
            waiting: Arc::default(),
        }
    }

    fn start(
        &self,
        target: VnodeIdentity,
        queue: &Queue,
        send: &Sender<(u32, io::Result<bool>)>,
    ) -> io::Result<()> {
        let (queue, send) = (queue.clone(), send.clone());
        let (look, waiting) = (self.look.clone(), self.waiting.clone());
        std::thread::Builder::new()
            .name("lock-holder-look".into())
            .spawn(move || loop {
                let next = locked(&queue).next();
                let Some(pid) = next else {
                    return;
                };
                let answer = if admitted(&waiting, pid) {
                    let answer = look(pid, target);
                    ended(&waiting, pid);
                    answer
                } else {
                    Err(stalled())
                };
                if send.send((pid, answer)).is_err() {
                    return;
                }
            })
            .map(|_| ())
    }
}

fn admitted(waiting: &Mutex<HashMap<u32, usize>>, pid: u32) -> bool {
    let mut waiting = locked(waiting);
    let looks = waiting.entry(pid).or_default();
    let admitted = *looks < WAITING_PER_PROCESS;
    *looks += usize::from(admitted);
    admitted
}

fn ended(waiting: &Mutex<HashMap<u32, usize>>, pid: u32) {
    let mut waiting = locked(waiting);
    if let Some(looks) = waiting.get_mut(&pid) {
        *looks -= 1;
        if *looks == 0 {
            waiting.remove(&pid);
        }
    }
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn stalled() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "the kernel has not answered for one of its files",
    )
}

#[cfg(test)]
mod tests {
    use super::super::lock_holder;
    use super::*;
    use crate::test_child::TestChild;
    use std::fs::File;
    use std::path::PathBuf;
    use std::process::Command;
    use tempfile::TempDir;

    fn lock_in(temp: &TempDir) -> PathBuf {
        temp.path().join("index.lock")
    }

    fn sleeping(stdin: File) -> TestChild {
        TestChild::spawn(Command::new("/bin/sleep").arg("60").stdin(stdin))
    }

    #[test]
    fn a_lock_this_process_holds_is_named_until_it_is_closed() {
        let temp = TempDir::new().unwrap();
        let lock = lock_in(&temp);
        let held = File::create(&lock).unwrap();
        let holder = lock_holder(&lock).unwrap().unwrap();
        assert_eq!(holder.pid, std::process::id().to_string());
        assert!(!holder.command.is_empty());
        drop(held);
        let own = [std::process::id()];
        assert_eq!(holder_among(&own, &lock, &KERNEL).unwrap(), None);
        std::fs::remove_file(&lock).unwrap();
        assert_eq!(lock_holder(&lock).unwrap(), None);
    }

    #[test]
    fn a_lock_a_child_holds_is_named_until_the_child_is_killed() {
        let temp = TempDir::new().unwrap();
        let lock = lock_in(&temp);
        let child = sleeping(File::create(&lock).unwrap());
        // WHY: a child another test is starting in this process holds a copy of the lock until it
        // executes its program.
        let pids = [std::process::id(), child.id()];
        let holder = holder_among(&pids, &lock, &KERNEL).unwrap().unwrap();
        assert_eq!(holder.pid, child.id().to_string());
        assert_eq!(holder.command, "sleep");
        drop(child);
        assert_eq!(holder_among(&pids, &lock, &KERNEL).unwrap(), None);
    }

    const HOLDER: u32 = 1000;

    #[derive(Clone, Default)]
    struct Server {
        down: Arc<Mutex<()>>,
        asked: Arc<Mutex<usize>>,
    }

    impl Server {
        fn looks(&self) -> Looks {
            let server = self.clone();
            Looks::new(move |pid, _| {
                if pid == HOLDER {
                    return Ok(true);
                }
                *locked(&server.asked) += 1;
                drop(locked(&server.down));
                Ok(false)
            })
        }
    }

    fn scan_of(
        pids: impl IntoIterator<Item = u32>,
        looks: &Looks,
    ) -> Result<Option<LockHolder>, LockProofError> {
        let processes = pids.into_iter().map(|pid| (pid, "git".into())).collect();
        let target = VnodeIdentity { dev: 1, ino: 1 };
        scan(processes, Path::new("index.lock"), target, looks)
    }

    #[test]
    fn a_first_scan_reaches_a_holder_behind_more_stalled_processes_than_it_starts_with() {
        let server = Server::default();
        let looks = server.looks();
        let outage = locked(&server.down);
        let stalled = 1..=LOOKERS as u32 * 3;
        let bound = SCAN_LIMIT + Duration::from_secs(1);

        let started = Instant::now();
        let named = scan_of(stalled.clone().chain([HOLDER]), &looks).unwrap();
        assert_eq!(named.unwrap().pid, HOLDER.to_string());
        assert!(started.elapsed() < bound);
        assert_eq!(*locked(&server.asked), stalled.clone().count());

        let started = Instant::now();
        let error = scan_of(stalled, &looks).unwrap_err();
        assert!(matches!(error, LockProofError::Withheld(_)), "{error}");
        assert!(error.to_string().contains("(git)"), "{error}");
        assert!(started.elapsed() < bound);
        drop(outage);
    }

    #[test]
    fn repeated_scans_of_a_stalled_process_keep_few_threads() {
        let server = Server::default();
        let looks = server.looks();
        let outage = locked(&server.down);
        for _ in 0..WAITING_PER_PROCESS + 3 {
            assert!(scan_of([7], &looks).is_err());
        }
        assert_eq!(*locked(&server.asked), WAITING_PER_PROCESS);
        drop(outage);
    }

    #[test]
    fn a_file_we_may_not_stat_does_not_hide_the_lock_beside_it() {
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let acl = |change: &[&str], file: &Path| {
            let status = Command::new("/bin/chmod").args(change).arg(file).status();
            assert!(status.unwrap().success());
        };
        let temp = TempDir::new().unwrap();
        let lock = lock_in(&temp);
        let sealed = temp.path().join("sealed");
        let child = TestChild::spawn(
            Command::new("/bin/sleep")
                .arg("60")
                .stdin(File::create(&sealed).unwrap())
                .stdout(File::create(&lock).unwrap()),
        );
        acl(&["+a", "everyone deny readattr"], &sealed);
        let refused = vnode_identity(child.id(), 0);
        let holder = holder_among(&[child.id()], &lock, &KERNEL);
        acl(&["-N"], &sealed);
        assert!(refused.is_err());
        assert_eq!(holder.unwrap().unwrap().pid, child.id().to_string());
    }
}
