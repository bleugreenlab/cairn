use super::{LockHolder, LockProofError};
use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

// WHY: the kernel also refuses a process that is starting or exiting. Measured under a full test
// suite, each settled within 4 ms.
const SETTLE: Duration = Duration::from_millis(100);

pub(super) struct ProcessTable {
    root: PathBuf,
    uid: u32,
    settle: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    major: u32,
    minor: u32,
    ino: u64,
}

enum Holdings {
    Holds,
    DoesNotHold,
    Gone,
    Refused(io::Error),
    Failed(io::Error),
}

impl ProcessTable {
    pub(super) fn host() -> Self {
        Self {
            root: PathBuf::from("/proc"),
            uid: unsafe { libc::geteuid() },
            settle: SETTLE,
        }
    }

    pub(super) fn holder(&self, lock: &Path) -> Result<Option<LockHolder>, LockProofError> {
        self.holder_with(lock, |pid, target| self.holdings(pid, target))
    }

    fn holder_with(
        &self,
        lock: &Path,
        holdings: impl Fn(&str, FileIdentity) -> Holdings,
    ) -> Result<Option<LockHolder>, LockProofError> {
        let target = match file_identity(lock) {
            Ok(target) => target,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(LockProofError::Failed(question(
                    lock,
                    "inspect the lock",
                    &error,
                )));
            }
        };
        let entries = std::fs::read_dir(&self.root).map_err(|error| {
            LockProofError::Unavailable(question(lock, "list processes", &error))
        })?;
        let names = entries.map(|entry| entry.map(|entry| entry.file_name()));
        if let Some(holder) = self.holder_among(names, lock, target, holdings)? {
            return Ok(Some(holder));
        }
        // WHY: a mount that hides processes still shows some, so a visible holder is named first.
        let hidden = match std::fs::read_to_string(self.root.join("self/mountinfo")) {
            Ok(mounts) if shows_every_process(&mounts) => return Ok(None),
            Ok(_) => io::Error::other("no /proc mount here shows every process"),
            Err(error) => error,
        };
        Err(LockProofError::Withheld(question(
            lock,
            "list every process",
            &hidden,
        )))
    }

    fn holder_among(
        &self,
        names: impl IntoIterator<Item = io::Result<OsString>>,
        lock: &Path,
        target: FileIdentity,
        holdings: impl Fn(&str, FileIdentity) -> Holdings,
    ) -> Result<Option<LockHolder>, LockProofError> {
        let lineage = self.cgroup("self").ok().map(lineage_of);
        let mut unanswered = None;
        let mut deadline = None;
        for name in names {
            let name = match name {
                Ok(name) => name,
                Err(error) => {
                    unanswered.get_or_insert_with(|| {
                        LockProofError::Withheld(question(lock, "list every process", &error))
                    });
                    continue;
                }
            };
            let Some(pid) = name.to_str().filter(|name| name.parse::<u32>().is_ok()) else {
                continue;
            };
            let reading = || format!("read what pid {pid} ({}) has open", self.command(pid));
            let settled = loop {
                match holdings(pid, target) {
                    Holdings::Refused(_) if !self.may_hold_unseen(pid, lineage.as_deref()) => {
                        break Holdings::DoesNotHold;
                    }
                    Holdings::Refused(_)
                        if Instant::now()
                            < *deadline.get_or_insert_with(|| Instant::now() + self.settle) =>
                    {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    settled => break settled,
                }
            };
            match settled {
                Holdings::Holds => {
                    return Ok(Some(LockHolder {
                        pid: pid.to_string(),
                        command: self.command(pid),
                    }));
                }
                Holdings::DoesNotHold | Holdings::Gone => {}
                Holdings::Refused(error) => {
                    unanswered.get_or_insert_with(|| {
                        LockProofError::Withheld(question(lock, &reading(), &error))
                    });
                }
                Holdings::Failed(error) => {
                    unanswered.get_or_insert_with(|| {
                        LockProofError::Failed(question(lock, &reading(), &error))
                    });
                }
            }
        }
        unanswered.map_or(Ok(None), Err)
    }

    fn holdings(&self, pid: &str, target: FileIdentity) -> Holdings {
        let descriptors = match std::fs::read_dir(self.root.join(pid).join("fd")) {
            Ok(descriptors) => descriptors,
            Err(error) => return Holdings::from_error(error),
        };
        for descriptor in descriptors {
            let held = descriptor.and_then(|descriptor| file_identity(&descriptor.path()));
            match held {
                Ok(held) if held == target => return Holdings::Holds,
                Ok(_) => {}
                Err(error) if vanished(&error) => {}
                Err(error) => return Holdings::from_error(error),
            }
        }
        Holdings::DoesNotHold
    }

    // WHY: the kernel refuses a zombie's descriptors too, though it has none left.
    fn may_hold_unseen(&self, pid: &str, lineage: Option<&Path>) -> bool {
        match (self.cgroup(pid), lineage) {
            (Err(error), _) if vanished(&error) => return false,
            (Ok(group), Some(lineage)) if !group.starts_with(lineage) => return false,
            _ => {}
        }
        match std::fs::read_to_string(self.root.join(pid).join("status")) {
            Ok(status) => {
                let field = |name| status.lines().find_map(|line| line.strip_prefix(name));
                let ended =
                    field("State:").is_some_and(|state| state.trim_start().starts_with(['Z', 'X']));
                let ours = field("Uid:").is_none_or(|uids| {
                    uids.split_whitespace()
                        .any(|uid| uid.parse() == Ok(self.uid))
                });
                !ended && ours
            }
            Err(error) => !vanished(&error),
        }
    }

    fn cgroup(&self, pid: &str) -> io::Result<PathBuf> {
        let membership = std::fs::read_to_string(self.root.join(pid).join("cgroup"))?;
        crate::memory::unified_cgroup_path(&membership)
            .map(PathBuf::from)
            .ok_or_else(|| io::Error::other("no cgroup v2 membership"))
    }

    fn command(&self, pid: &str) -> String {
        std::fs::read_to_string(self.root.join(pid).join("comm"))
            .ok()
            .map(|command| command.trim().to_string())
            .filter(|command| !command.is_empty())
            .unwrap_or_else(|| "?".to_string())
    }
}

impl Holdings {
    fn from_error(error: io::Error) -> Self {
        if vanished(&error) {
            Self::Gone
        } else if matches!(error.raw_os_error(), Some(libc::EACCES | libc::EPERM)) {
            Self::Refused(error)
        } else {
            Self::Failed(error)
        }
    }
}

fn question(lock: &Path, what: &str, error: &io::Error) -> String {
    format!("ask /proc who holds {}: {what}: {error}", lock.display())
}

fn vanished(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::ENOENT | libc::ESRCH))
}

// WHY: the executor moves itself into a `supervisor` leaf and runs its commands in sibling groups.
fn lineage_of(own: PathBuf) -> PathBuf {
    match own.parent() {
        Some(unit) if own.ends_with("supervisor") => unit.to_path_buf(),
        _ => own,
    }
}

fn shows_every_process(mountinfo: &str) -> bool {
    mountinfo
        .lines()
        .filter_map(|line| {
            let (mount, filesystem) = line.split_once(" - ")?;
            (mount.split_whitespace().nth(4) == Some("/proc")).then_some(filesystem)
        })
        .next_back()
        .is_some_and(|filesystem| {
            let mut fields = filesystem.split_whitespace();
            fields.next() == Some("proc")
                && fields.nth(1).is_some_and(|options| {
                    options
                        .split(',')
                        .filter_map(|option| option.strip_prefix("hidepid="))
                        .all(|mode| matches!(mode, "0" | "off"))
                })
        })
}

// WHY: a plain stat of a descriptor on a dead network mount blocks forever; cached attributes
// already carry the device and inode.
fn file_identity(path: &Path) -> io::Result<FileIdentity> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let mut stat = std::mem::MaybeUninit::<libc::statx>::zeroed();
    let result = unsafe {
        libc::syscall(
            libc::SYS_statx,
            libc::AT_FDCWD,
            path.as_ptr(),
            libc::AT_STATX_DONT_SYNC,
            libc::STATX_INO,
            stat.as_mut_ptr(),
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    let stat = unsafe { stat.assume_init() };
    if stat.stx_mask & libc::STATX_INO == 0 {
        return Err(io::Error::other("statx reported no inode number"));
    }
    Ok(FileIdentity {
        major: stat.stx_dev_major,
        minor: stat.stx_dev_minor,
        ino: stat.stx_ino,
    })
}

#[cfg(test)]
mod tests {
    use super::super::{lock_holder, prove_abandoned, remove_proven};
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::time::Duration;
    use tempfile::TempDir;

    const UNIT: &str = "/user.slice/cairn-exec.service";
    const OURS: u32 = 1000;

    struct Fixture {
        temp: TempDir,
        lock: PathBuf,
        refused: Vec<String>,
    }

    impl Fixture {
        fn new(own_cgroup: &str) -> Self {
            let temp = TempDir::new().unwrap();
            let lock = temp.path().join("index.lock");
            std::fs::write(&lock, "").unwrap();
            let fixture = Self {
                temp,
                lock,
                refused: Vec::new(),
            };
            fixture.write("self", "cgroup", &format!("0::{own_cgroup}\n"));
            fixture.mount("rw");
            fixture
        }

        fn root(&self) -> PathBuf {
            self.temp.path().join("proc")
        }

        fn write(&self, process: &str, file: &str, contents: &str) {
            let directory = self.root().join(process);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(file), contents).unwrap();
        }

        fn mount(&self, options: &str) {
            self.write(
                "self",
                "mountinfo",
                &format!("55 46 0:27 / /proc rw,nosuid shared:13 - proc proc {options}\n"),
            );
        }

        fn process(&self, pid: &str, uid: u32, state: &str, cgroup: &str) -> PathBuf {
            self.write(pid, "comm", "git\n");
            self.write(
                pid,
                "status",
                &format!("Name:\tgit\nState:\t{state}\nUid:\t{uid}\t{uid}\t{uid}\t{uid}\n"),
            );
            self.write(pid, "cgroup", &format!("0::{cgroup}\n"));
            let descriptors = self.root().join(pid).join("fd");
            std::fs::create_dir(&descriptors).unwrap();
            descriptors
        }

        fn refusing(&mut self, pid: &str, uid: u32, state: &str, cgroup: &str) {
            self.process(pid, uid, state, cgroup);
            self.refused.push(pid.to_string());
        }

        fn table(&self, settle: Duration) -> ProcessTable {
            ProcessTable {
                root: self.root(),
                uid: OURS,
                settle,
            }
        }

        fn holder(&self) -> Result<Option<LockHolder>, LockProofError> {
            let table = self.table(Duration::ZERO);
            table.holder_with(&self.lock, |pid, target| {
                if self.refused.iter().any(|refused| refused == pid) {
                    Holdings::Refused(io::Error::from_raw_os_error(libc::EACCES))
                } else {
                    table.holdings(pid, target)
                }
            })
        }

        fn assert_withheld(&self, pid: &str) {
            let error = self.holder().unwrap_err();
            assert!(matches!(error, LockProofError::Withheld(_)), "{error}");
            assert!(
                error.to_string().contains(&format!("pid {pid} (git)")),
                "{error}"
            );
        }
    }

    #[test]
    fn a_lock_this_process_holds_is_named_until_it_is_closed() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("index.lock");
        let held = std::fs::File::create(&lock).unwrap();
        let holder = lock_holder(&lock).unwrap().unwrap();
        assert_eq!(holder.pid, std::process::id().to_string());
        assert_eq!(
            holder.command,
            std::fs::read_to_string("/proc/self/comm").unwrap().trim()
        );
        assert!(prove_abandoned(&lock, Duration::ZERO).unwrap().is_none());
        drop(held);
        assert_eq!(lock_holder(&lock).unwrap(), None);
        let identity = prove_abandoned(&lock, Duration::ZERO).unwrap().unwrap();
        assert!(remove_proven(&lock, identity).unwrap());
        assert!(!lock.exists());
        assert_eq!(lock_holder(&lock).unwrap(), None);
    }

    #[test]
    fn a_lock_a_child_holds_is_named_until_the_child_is_killed() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("index.lock");
        let mut child = std::process::Command::new("sleep")
            .arg("60")
            .stdin(std::fs::File::create(&lock).unwrap())
            .spawn()
            .unwrap();
        let holder = lock_holder(&lock);
        child.kill().unwrap();
        child.wait().unwrap();
        let holder = holder.unwrap().unwrap();
        assert_eq!(holder.pid, child.id().to_string());
        assert_eq!(holder.command, "sleep");
        assert!(prove_abandoned(&lock, Duration::ZERO).unwrap().is_some());
    }

    #[test]
    fn a_withheld_process_in_our_lineage_leaves_the_holder_unknown() {
        let mut fixture = Fixture::new(UNIT);
        fixture.refusing("41", OURS, "S (sleeping)", &format!("{UNIT}/work/run.1"));
        fixture.assert_withheld("41");
    }

    #[test]
    fn a_supervisor_counts_its_commands_as_its_lineage() {
        let mut fixture = Fixture::new(&format!("{UNIT}/supervisor"));
        fixture.refusing("41", OURS, "S (sleeping)", &format!("{UNIT}/work/run.1"));
        fixture.assert_withheld("41");
    }

    #[test]
    fn withheld_processes_that_cannot_be_ours_do_not_hide_an_abandoned_lock() {
        let mut fixture = Fixture::new(UNIT);
        fixture.refusing("41", OURS, "S (sleeping)", "/user.slice/session-4.scope");
        fixture.refusing("42", OURS, "S (sleeping)", &format!("{UNIT}-other"));
        fixture.refusing("43", OURS + 1, "S (sleeping)", UNIT);
        fixture.refusing("44", OURS, "Z (zombie)", UNIT);
        assert_eq!(fixture.holder().unwrap(), None);
    }

    #[test]
    fn a_withheld_process_is_never_excused_by_a_cgroup_that_cannot_be_read() {
        let mut fixture = Fixture::new(UNIT);
        fixture.refusing("41", OURS, "S (sleeping)", "/elsewhere");
        fixture.write("41", "cgroup", "1:cpu:/elsewhere\n");
        fixture.assert_withheld("41");

        let mut fixture = Fixture::new(UNIT);
        fixture.write("self", "cgroup", "1:cpu:/elsewhere\n");
        fixture.refusing("41", OURS, "S (sleeping)", "/elsewhere");
        fixture.assert_withheld("41");
    }

    #[test]
    fn a_visible_holder_is_named_beside_processes_that_withhold_theirs() {
        let mut fixture = Fixture::new(UNIT);
        fixture.refusing("41", OURS, "S (sleeping)", UNIT);
        fixture.refusing("43", OURS, "S (sleeping)", UNIT);
        let descriptors = fixture.process("42", OURS, "S (sleeping)", "/elsewhere");
        symlink("closed-since", descriptors.join("3")).unwrap();
        symlink(&fixture.lock, descriptors.join("4")).unwrap();
        assert_eq!(
            fixture.holder().unwrap(),
            Some(LockHolder {
                pid: "42".to_string(),
                command: "git".to_string(),
            })
        );
    }

    #[test]
    fn a_process_table_that_hides_processes_names_a_visible_holder_and_proves_nothing_else() {
        let fixture = Fixture::new(UNIT);
        let descriptors = fixture.process("42", OURS, "S (sleeping)", UNIT);
        for shown in ["rw", "rw,hidepid=0", "rw,hidepid=off"] {
            fixture.mount(shown);
            assert_eq!(fixture.holder().unwrap(), None, "{shown}");
        }
        let hiding = [
            "rw,hidepid=2",
            "rw,gid=9,hidepid=invisible",
            "hidepid=ptraceable",
        ];
        for hidden in hiding {
            fixture.mount(hidden);
            let error = fixture.holder().unwrap_err();
            assert!(matches!(error, LockProofError::Withheld(_)), "{error}");
        }
        fixture.write("self", "mountinfo", "");
        let error = fixture.holder().unwrap_err();
        assert!(matches!(error, LockProofError::Withheld(_)), "{error}");

        symlink(&fixture.lock, descriptors.join("3")).unwrap();
        for hidden in hiding {
            fixture.mount(hidden);
            assert_eq!(fixture.holder().unwrap().unwrap().pid, "42", "{hidden}");
        }
    }

    #[test]
    fn a_process_refused_while_it_starts_is_read_once_it_settles() {
        let fixture = Fixture::new(UNIT);
        let descriptors = fixture.process("41", OURS, "R (running)", UNIT);
        let table = fixture.table(Duration::from_secs(30));
        let probe = || {
            let refusals = std::cell::Cell::new(3);
            table.holder_with(&fixture.lock, |pid, target| {
                if refusals.get() == 0 {
                    return table.holdings(pid, target);
                }
                refusals.set(refusals.get() - 1);
                Holdings::Refused(io::Error::from_raw_os_error(libc::EACCES))
            })
        };
        assert_eq!(probe().unwrap(), None);
        symlink(&fixture.lock, descriptors.join("3")).unwrap();
        assert_eq!(probe().unwrap().unwrap().pid, "41");
    }

    #[test]
    fn a_process_that_never_settles_is_asked_again_and_stays_withheld() {
        let fixture = Fixture::new(UNIT);
        fixture.process("41", OURS, "S (sleeping)", UNIT);
        let asked = std::cell::Cell::new(0);
        let error = fixture
            .table(Duration::from_millis(50))
            .holder_with(&fixture.lock, |_, _| {
                asked.set(asked.get() + 1);
                Holdings::Refused(io::Error::from_raw_os_error(libc::EACCES))
            })
            .unwrap_err();
        assert!(matches!(error, LockProofError::Withheld(_)), "{error}");
        assert!(asked.get() > 1);
    }

    #[test]
    fn a_process_listing_cut_short_proves_nothing() {
        let fixture = Fixture::new(UNIT);
        let table = fixture.table(Duration::ZERO);
        let target = file_identity(&fixture.lock).unwrap();
        let cut_short = [Err(io::Error::from_raw_os_error(libc::EIO))];
        let error = table
            .holder_among(cut_short, &fixture.lock, target, |pid, target| {
                table.holdings(pid, target)
            })
            .unwrap_err();
        assert!(matches!(error, LockProofError::Withheld(_)), "{error}");
    }

    // WHY: CAP_DAC_OVERRIDE (1) and CAP_DAC_READ_SEARCH (2) make the child's program readable, so
    // it stays dumpable; CAP_SYS_PTRACE (19) reads a non-dumpable process anyway.
    fn reads_withheld_processes() -> bool {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let effective = status
            .lines()
            .find_map(|line| line.strip_prefix("CapEff:"))
            .unwrap();
        let effective = u64::from_str_radix(effective.trim(), 16).unwrap();
        effective & (1 << 1 | 1 << 2 | 1 << 19) != 0
    }

    // WHY: executing a file its user cannot read makes the process non-dumpable. Every lock proof
    // in this cgroup is refused while the child lives, so only the child is inspected.
    #[test]
    fn a_real_child_the_kernel_withholds_is_never_mistaken_for_no_holder() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("index.lock");
        let program = temp.path().join("sleep");
        let sleep = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .map(|directory| directory.join("sleep"))
            .find(|candidate| candidate.is_file())
            .unwrap();
        std::fs::copy(sleep, &program).unwrap();
        std::fs::set_permissions(&program, PermissionsExt::from_mode(0o111)).unwrap();
        let held = std::fs::File::create(&lock).unwrap();
        let target = file_identity(&lock).unwrap();
        let table = ProcessTable {
            settle: Duration::ZERO,
            ..ProcessTable::host()
        };

        let mut child = std::process::Command::new(&program)
            .arg("60")
            .stdin(held)
            .spawn()
            .unwrap();
        let pid = child.id().to_string();
        let probe = || {
            table.holder_among([Ok(OsString::from(&pid))], &lock, target, |pid, target| {
                table.holdings(pid, target)
            })
        };
        let seen = table.holdings(&pid, target);
        let answer = probe();
        child.kill().unwrap();
        child.wait().unwrap();

        if reads_withheld_processes() {
            assert_eq!(answer.unwrap().unwrap().pid, pid);
        } else {
            assert!(
                matches!(seen, Holdings::Refused(_)),
                "an unprivileged user must be refused a non-dumpable process"
            );
            let error = answer.unwrap_err();
            assert!(matches!(error, LockProofError::Withheld(_)), "{error}");
            assert!(
                error.to_string().contains(&format!("pid {pid} (sleep)")),
                "{error}"
            );
        }
        assert_eq!(probe().unwrap(), None);
    }

    #[test]
    fn a_lock_that_does_not_exist_has_no_holder_whatever_proc_shows() {
        let fixture = Fixture::new(UNIT);
        std::fs::remove_file(&fixture.lock).unwrap();
        fixture.mount("rw,hidepid=2");
        assert_eq!(fixture.holder().unwrap(), None);
        std::fs::remove_dir_all(fixture.root()).unwrap();
        assert_eq!(fixture.holder().unwrap(), None);
    }

    #[test]
    fn a_missing_process_table_proves_nothing() {
        let fixture = Fixture::new(UNIT);
        std::fs::remove_dir_all(fixture.root()).unwrap();
        let error = fixture.holder().unwrap_err();
        assert!(matches!(error, LockProofError::Unavailable(_)), "{error}");
    }
}
