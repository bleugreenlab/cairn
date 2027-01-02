use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_common::auth::BOX_SETUP_CUSTODY_FILE;

use crate::box_setup_custody::*;
use crate::custody::{KeyCustody, KeyRead, MemoryCustody};
use crate::*;

const BOUND: Duration = Duration::from_secs(10);
const START: i64 = 1_800_000_000_000;
const DAY: i64 = 24 * 60 * 60 * 1000;
const TOKEN: [u8; 32] = [0xA7; 32];

struct FakeMachine {
    boot: Mutex<Option<String>>,
    now: AtomicI64,
    since_boot: AtomicI64,
    born_ns: AtomicU64,
    no_birth_times: AtomicBool,
    #[cfg(unix)]
    seen: Mutex<Vec<std::fs::File>>,
}

impl FakeMachine {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            boot: Mutex::new(Some("boot-1".into())),
            now: AtomicI64::new(START),
            since_boot: AtomicI64::new(DAY),
            born_ns: AtomicU64::new(1),
            no_birth_times: AtomicBool::new(false),
            #[cfg(unix)]
            seen: Mutex::new(Vec::new()),
        })
    }

    fn restart(&self) {
        *self.boot.lock().unwrap() = Some("boot-2".into());
        self.since_boot.store(0, Ordering::SeqCst);
    }

    // WHY: a negative step is someone setting the clock, which does not move the time since boot.
    fn advance(&self, by: i64) {
        self.now.fetch_add(by, Ordering::SeqCst);
        self.since_boot.fetch_add(by.max(0), Ordering::SeqCst);
    }
}

impl Machine for FakeMachine {
    fn boot_id(&self) -> Option<String> {
        self.boot.lock().unwrap().clone()
    }

    // WHY: the inode is real, so a copied file is told apart by the filesystem; the birth time is set by the test because some test filesystems do not report one. Linux filesystems reuse a freed inode number, so every file seen stays open to keep its number taken.
    fn marks(&self, file: &std::fs::File) -> Option<FileMarks> {
        if self.no_birth_times.load(Ordering::SeqCst) {
            return None;
        }
        #[cfg(unix)]
        let inode = {
            self.seen.lock().unwrap().push(file.try_clone().unwrap());
            std::os::unix::fs::MetadataExt::ino(&file.metadata().ok()?)
        };
        #[cfg(not(unix))]
        let inode = file.metadata().ok()?.len();
        Some(FileMarks {
            inode,
            born_ns: self.born_ns.load(Ordering::SeqCst),
        })
    }

    fn now_ms(&self) -> i64 {
        self.now.load(Ordering::SeqCst)
    }

    fn ms_since_boot(&self) -> Option<i64> {
        Some(self.since_boot.load(Ordering::SeqCst))
    }
}

fn custody(home: &Path, key: &Arc<MemoryCustody>, machine: &Arc<FakeMachine>) -> BoxSetupCustody {
    SealedFileStore::open(home, key.clone(), BOUND).box_setup_custody(machine.clone())
}

fn open(custody: &BoxSetupCustody, id: &str) {
    custody
        .transact(|tx| {
            tx.open(
                id,
                Custody::opened(START + DAY, TokenDigest::new(TOKEN), "opened".into()),
            )
        })
        .unwrap();
}

fn pair(custody: &BoxSetupCustody, id: &str, expected: u64) {
    custody
        .transact(|tx| {
            tx.advance(id, expected, "paired".into(), |setup| {
                setup.paired = true;
                Ok(())
            })
        })
        .unwrap();
}

fn found(custody: &BoxSetupCustody) -> Found {
    custody.transact(|tx| Ok(tx.found())).unwrap()
}

fn holds_token(custody: &BoxSetupCustody, id: &str) -> bool {
    custody
        .transact(|tx| {
            Ok(tx
                .get(id)
                .and_then(|setup| setup.token.as_ref())
                .is_some_and(|token| token.matches(&TOKEN) && !token.matches(&[0; 32])))
        })
        .unwrap()
}

fn ended(custody: &BoxSetupCustody, id: &str) -> Option<Ended> {
    custody
        .transact(|tx| Ok(tx.get(id).and_then(Custody::ended)))
        .unwrap()
}

struct Fixture {
    home: tempfile::TempDir,
    key: Arc<MemoryCustody>,
    machine: Arc<FakeMachine>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            home: tempfile::tempdir().unwrap(),
            key: Arc::new(MemoryCustody::new()),
            machine: FakeMachine::new(),
        }
    }

    fn reopen(&self) -> BoxSetupCustody {
        custody(self.home.path(), &self.key, &self.machine)
    }

    fn path(&self) -> std::path::PathBuf {
        self.home.path().join(BOX_SETUP_CUSTODY_FILE)
    }
}

#[test]
fn a_token_survives_a_cairn_restart_and_its_hash_is_sealed() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    assert!(holds_token(&f.reopen(), "a"));
    assert_eq!(found(&f.reopen()), Found::Intact);

    use base64::{engine::general_purpose::STANDARD, Engine};
    let file = std::fs::read(f.path()).unwrap();
    for form in [
        TOKEN.to_vec(),
        hex::encode(TOKEN).into_bytes(),
        STANDARD.encode(TOKEN).into_bytes(),
    ] {
        assert!(!file.windows(form.len()).any(|window| window == form));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(f.path()).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

#[test]
fn the_sealed_store_backup_never_contains_box_setup_custody() {
    let f = Fixture::new();
    let store = SealedFileStore::open(f.home.path(), f.key.clone(), BOUND);
    open(&store.box_setup_custody(f.machine.clone()), "a");
    let backup = store.snapshot_bytes().unwrap();
    assert_eq!(backup, std::fs::read(store.path()).unwrap());
    let custody = std::fs::read(f.path()).unwrap();
    assert!(!backup.windows(custody.len()).any(|w| w == custody));
}

#[test]
fn a_copy_put_back_after_the_token_was_retired_is_discarded() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    let saved = f.home.path().join("saved");
    std::fs::copy(f.path(), &saved).unwrap();
    f.reopen()
        .transact(|tx| {
            tx.remove("a");
            Ok(())
        })
        .unwrap();

    let contents = std::fs::read(&saved).unwrap();
    let put_back: [&dyn Fn(); 2] = [
        &|| {
            std::fs::copy(&saved, f.home.path().join("again")).unwrap();
            std::fs::rename(f.home.path().join("again"), f.path()).unwrap();
        },
        &|| std::fs::write(f.path(), &contents).unwrap(),
    ];
    for put_back in put_back {
        open(&f.reopen(), "later");
        put_back();
        assert!(matches!(found(&f.reopen()), Found::Discarded(_)));
        assert!(!f.path().exists());
        assert!(!holds_token(&f.reopen(), "a"));
        assert!(!holds_token(&f.reopen(), "later"));
    }
}

#[test]
fn a_file_with_a_reused_inode_and_another_birth_time_is_discarded() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    f.machine.born_ns.store(2, Ordering::SeqCst);
    assert!(matches!(found(&f.reopen()), Found::Discarded(_)));
    assert!(!holds_token(&f.reopen(), "a"));
}

#[test]
fn a_host_restart_ends_every_setup_and_deletes_its_token() {
    let f = Fixture::new();
    open(&f.reopen(), "waiting");
    open(&f.reopen(), "installing");
    pair(&f.reopen(), "installing", 1);
    f.machine.restart();

    assert_eq!(found(&f.reopen()), Found::HostRestarted);
    assert_eq!(found(&f.reopen()), Found::Intact);
    for (id, revision) in [("waiting", 1), ("installing", 2)] {
        assert_eq!(ended(&f.reopen(), id), Some(Ended::HostRestarted));
        assert!(!holds_token(&f.reopen(), id));
        assert_eq!(
            f.reopen()
                .transact(|tx| tx.advance(id, revision, "late".into(), |_| Ok(()))),
            Err(CustodyError::NotOpen)
        );
        assert_eq!(
            f.reopen().transact(|tx| tx.record_activity(id, revision)),
            Err(CustodyError::NotOpen)
        );
    }
}

#[test]
fn a_last_step_still_waiting_for_the_database_outlives_a_host_restart() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    f.reopen()
        .transact(|tx| {
            tx.advance("a", 1, "joined".into(), |setup| {
                setup.token = None;
                Ok(())
            })
        })
        .unwrap();
    f.machine.restart();
    assert_eq!(ended(&f.reopen(), "a"), None);
    let change = f
        .reopen()
        .transact(|tx| Ok(tx.get("a").unwrap().change.clone()))
        .unwrap();
    assert_eq!(change, "joined");
}

#[test]
fn expiry_and_a_clock_that_went_back_delete_the_token() {
    for (step, why) in [(DAY, Ended::Expired), (-1, Ended::ClockWentBack)] {
        let f = Fixture::new();
        open(&f.reopen(), "a");
        f.machine.advance(step);
        assert!(!holds_token(&f.reopen(), "a"));
        assert_eq!(ended(&f.reopen(), "a"), Some(why));
        f.machine.advance(-step);
        assert!(!holds_token(&f.reopen(), "a"));
    }
}

#[test]
fn expiry_holds_when_the_clock_goes_back_before_anything_reads_the_file() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    f.machine.advance(DAY);
    f.machine.advance(10 - DAY);
    assert!(!holds_token(&f.reopen(), "a"));
    assert_eq!(ended(&f.reopen(), "a"), Some(Ended::Expired));
}

#[test]
fn a_paired_setup_ends_at_the_idle_limit_even_with_the_clock_set_back() {
    const MINUTE: i64 = 60_000;
    let f = Fixture::new();
    let idle = || {
        f.reopen()
            .transact(|tx| Ok(tx.now().since(tx.get("a").unwrap().active())))
            .unwrap()
    };
    open(&f.reopen(), "waiting");
    open(&f.reopen(), "a");
    pair(&f.reopen(), "a", 1);
    f.machine.advance(30 * MINUTE);
    assert_eq!(idle(), Some(30 * MINUTE));
    f.machine.advance(-29 * MINUTE);
    assert_eq!(idle(), Some(30 * MINUTE));
    f.machine.advance(90 * MINUTE - 1);
    assert_eq!(ended(&f.reopen(), "a"), None);
    f.machine.advance(1);
    assert_eq!(
        f.reopen().transact(|tx| tx.record_activity("a", 2)),
        Err(CustodyError::NotOpen)
    );
    assert_eq!(ended(&f.reopen(), "a"), Some(Ended::Idle));
    assert_eq!(ended(&f.reopen(), "waiting"), None);
}

#[test]
fn sixteen_setups_with_the_largest_rows_fit_and_close() {
    const LARGEST_ROW: usize = 4 * (65_536 + 8192) + 4096;
    let f = Fixture::new();
    let ids: Vec<String> = (0..16).map(|n| format!("setup-{n}")).collect();
    f.reopen()
        .transact(|tx| {
            for id in &ids {
                let row = "x".repeat(LARGEST_ROW);
                tx.open(
                    id,
                    Custody::opened(START + DAY, TokenDigest::new(TOKEN), row),
                )?;
            }
            Ok(())
        })
        .unwrap();
    f.reopen()
        .transact(|tx| {
            for id in &ids {
                tx.advance(id, 1, "x".repeat(LARGEST_ROW + 100), |setup| {
                    setup.token = None;
                    Ok(())
                })?;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(found(&f.reopen()), Found::Intact);
}

#[test]
fn a_full_file_refuses_a_new_step_but_never_a_close() {
    const LIMIT: usize = 8 * 1024 * 1024 - 64 * 1024;
    const BEFORE_BASE64: usize = LIMIT / 4 * 3;
    const STEP: usize = 20_000;
    let f = Fixture::new();
    let length = BEFORE_BASE64 - STEP / 2;
    f.reopen()
        .transact(|tx| {
            tx.open(
                "a",
                Custody::opened(START + DAY, TokenDigest::new(TOKEN), "x".repeat(length)),
            )
        })
        .unwrap();
    let advance = |close: bool| {
        f.reopen().transact(|tx| {
            tx.advance("a", 1, "x".repeat(length + STEP), |setup| {
                setup.paired = true;
                if close {
                    setup.token = None;
                }
                Ok(())
            })
        })
    };
    assert!(matches!(advance(false), Err(CustodyError::NotSaved(_))));
    assert!(holds_token(&f.reopen(), "a"));
    advance(true).unwrap();
    assert_eq!(found(&f.reopen()), Found::Intact);
}

#[test]
fn an_unavailable_key_keeps_the_file_and_a_replaced_key_discards_it() {
    struct Locked;
    impl KeyCustody for Locked {
        fn describe(&self) -> String {
            "a locked holder".into()
        }
        fn load(&self) -> KeyRead {
            KeyRead::Unavailable("locked".into())
        }
        fn create(&self, _: &Dek) -> Result<(), String> {
            Err("locked".into())
        }
        fn mint_lock(&self) -> Result<(std::path::PathBuf, String), String> {
            Err("locked".into())
        }
    }
    let f = Fixture::new();
    open(&f.reopen(), "a");
    let before = std::fs::read(f.path()).unwrap();
    let locked = SealedFileStore::open(f.home.path(), Arc::new(Locked), BOUND)
        .box_setup_custody(f.machine.clone());
    assert!(matches!(
        locked.transact(|tx| Ok(tx.found())),
        Err(CustodyError::Unavailable(_))
    ));
    assert_eq!(std::fs::read(f.path()).unwrap(), before);
    assert!(holds_token(&f.reopen(), "a"));

    std::fs::remove_file(f.home.path().join(SECRET_STORE_FILE)).unwrap();
    let other = custody(f.home.path(), &Arc::new(MemoryCustody::new()), &f.machine);
    assert!(matches!(found(&other), Found::Discarded(_)));
    assert!(!f.path().exists());
}

#[test]
fn a_missing_or_altered_file_holds_no_setup() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    std::fs::remove_file(f.path()).unwrap();
    assert_eq!(found(&f.reopen()), Found::Missing);
    assert!(!holds_token(&f.reopen(), "a"));

    open(&f.reopen(), "b");
    std::fs::File::options()
        .append(true)
        .open(f.path())
        .and_then(|mut file| std::io::Write::write_all(&mut file, b"x"))
        .unwrap();
    assert!(matches!(found(&f.reopen()), Found::Discarded(_)));
    assert!(!holds_token(&f.reopen(), "b"));
}

#[cfg(unix)]
#[test]
fn a_link_is_removed_without_touching_its_target() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    let target = f.home.path().join("elsewhere");
    std::fs::rename(f.path(), &target).unwrap();
    std::os::unix::fs::symlink(&target, f.path()).unwrap();
    assert!(matches!(found(&f.reopen()), Found::Discarded(_)));
    assert!(target.exists());
    assert!(std::fs::symlink_metadata(f.path()).is_err());
}

#[test]
fn an_interrupted_write_leaves_one_whole_state() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    let retire = |point| {
        let custody = f.reopen();
        *custody.crash.lock().unwrap() = Some(point);
        assert!(custody
            .transact(|tx| {
                tx.remove("a");
                Ok(())
            })
            .is_err());
    };
    let staged = || {
        std::fs::read_dir(f.home.path())
            .unwrap()
            .filter(|entry| {
                let name = entry.as_ref().unwrap().file_name();
                name.to_string_lossy().starts_with(".box-setup.sealed.")
            })
            .count()
    };
    retire(CrashPoint::BeforeRename);
    assert_eq!(staged(), 1);
    assert!(holds_token(&f.reopen(), "a"));
    assert_eq!(staged(), 0);
    retire(CrashPoint::AfterRename);
    assert!(!holds_token(&f.reopen(), "a"));
}

#[test]
fn one_of_many_racing_boxes_uses_the_token() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    let wins: usize = std::thread::scope(|scope| {
        let racers: Vec<_> = (0..8)
            .map(|_| {
                let custody = f.reopen();
                scope.spawn(move || {
                    custody
                        .transact(|tx| {
                            tx.advance("a", 1, "paired".into(), |setup| {
                                setup.paired = true;
                                Ok(())
                            })
                        })
                        .is_ok()
                })
            })
            .collect();
        racers
            .into_iter()
            .map(|racer| usize::from(racer.join().unwrap()))
            .sum()
    });
    assert_eq!(wins, 1);
}

#[test]
fn a_late_or_failed_change_leaves_newer_state_alone() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    pair(&f.reopen(), "a", 1);
    let late = f
        .reopen()
        .transact(|tx| tx.advance("a", 1, "charged".into(), |_| Ok(())));
    assert_eq!(late, Err(CustodyError::Stale));
    let failed: Result<(), _> = f.reopen().transact(|tx| {
        tx.remove("a");
        Err(CustodyError::NotOpen)
    });
    assert!(failed.is_err());
    assert!(holds_token(&f.reopen(), "a"));
}

#[test]
fn activity_needs_the_current_revision_and_a_clock_behind_it_ends_the_setup() {
    let f = Fixture::new();
    open(&f.reopen(), "a");
    pair(&f.reopen(), "a", 1);
    let record = |revision| f.reopen().transact(|tx| tx.record_activity("a", revision));
    let active = || {
        f.reopen()
            .transact(|tx| Ok(tx.get("a").unwrap().active().wall_ms))
            .unwrap()
    };
    assert_eq!(active(), START);
    f.machine.advance(10);
    assert_eq!(record(1), Err(CustodyError::Stale));
    assert_eq!(active(), START);
    record(2).unwrap();
    assert_eq!(active(), START + 10);
    f.machine.advance(-5);
    assert_eq!(record(2), Err(CustodyError::NotOpen));
    assert_eq!(ended(&f.reopen(), "a"), Some(Ended::ClockWentBack));
}

#[test]
fn a_disk_without_creation_times_or_a_host_without_a_boot_id_holds_no_token() {
    let f = Fixture::new();
    let attempt = || {
        f.reopen().transact(|tx| {
            tx.open(
                "a",
                Custody::opened(START + DAY, TokenDigest::new(TOKEN), "opened".into()),
            )
        })
    };
    f.machine.no_birth_times.store(true, Ordering::SeqCst);
    let refused = attempt().unwrap_err();
    assert!(matches!(refused, CustodyError::Unsupported(_)));
    assert!(refused.to_string().contains("when files were created"));
    f.machine.no_birth_times.store(false, Ordering::SeqCst);
    *f.machine.boot.lock().unwrap() = None;
    assert!(matches!(attempt(), Err(CustodyError::Unsupported(_))));
    assert!(!f.path().exists());
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn this_machine_tells_its_own_file_from_a_copy_or_says_it_cannot() {
    let home = tempfile::tempdir().unwrap();
    let key = Arc::new(MemoryCustody::new());
    let reopen = || {
        SealedFileStore::open(home.path(), key.clone(), BOUND)
            .box_setup_custody(Arc::new(ThisMachine))
    };
    let expires = ThisMachine.now_ms() + DAY;
    let opened = reopen().transact(|tx| {
        tx.open(
            "a",
            Custody::opened(expires, TokenDigest::new(TOKEN), "opened".into()),
        )
    });
    if std::fs::metadata(home.path()).unwrap().created().is_err() {
        assert!(matches!(opened, Err(CustodyError::Unsupported(_))));
        return;
    }
    opened.unwrap();
    assert!(holds_token(&reopen(), "a"));
    let path = home.path().join(BOX_SETUP_CUSTODY_FILE);
    std::fs::copy(&path, home.path().join("copy")).unwrap();
    std::fs::rename(home.path().join("copy"), &path).unwrap();
    assert!(matches!(found(&reopen()), Found::Discarded(_)));
}
