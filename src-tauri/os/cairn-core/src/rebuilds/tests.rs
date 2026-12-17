use super::*;
use serde_json::json;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};

fn root() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o755)).unwrap();
    dir
}

fn phase(id: &str, event: &str) -> Value {
    json!({"event":event,"rebuild":id,"at":"2026-11-07T13:00:00Z","type":"phase","name":"build","state":"started"})
}

fn write_events(root: &Path, id: &str, events: &[Value]) {
    let path = root.join(format!("{id}.jsonl"));
    let text = events.iter().map(|v| format!("{v}\n")).collect::<String>();
    fs::write(&path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
}

async fn db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("rebuild-ingestion").await
}

#[tokio::test]
async fn two_boots_and_live_append_are_idempotent() {
    let dir = root();
    let db = db().await;
    let mut historical_phase = phase("r1", "phase");
    historical_phase["name"] = json!("preview-seed");
    write_events(dir.path(), "r1", &[historical_phase]);
    assert_eq!(
        ingest_once(&db, dir.path(), ActorState::Running)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        ingest_once(&db, dir.path(), ActorState::Running)
            .await
            .unwrap(),
        0
    );
    let outcome = json!({"event":"outcome","rebuild":"r1","at":"2026-11-07T13:01:00Z","type":"outcome","outcome":"done","summary":"installed"});
    let mut file = OpenOptions::new()
        .append(true)
        .open(dir.path().join("r1.jsonl"))
        .unwrap();
    writeln!(file, "{outcome}").unwrap();
    assert_eq!(
        ingest_once(&db, dir.path(), ActorState::Absent)
            .await
            .unwrap(),
        1
    );
    let row = ledger::get(&db, "r1").await.unwrap().unwrap();
    assert_eq!(row.status, "done");
    assert_eq!(row.phases.len(), 1);
    assert_eq!(row.phases[0].name, "preview-seed");
    assert_eq!(row.events.len(), 2);
    assert!(row.faults.is_empty());
    assert_eq!(
        ingest_once(&db, dir.path(), ActorState::Absent)
            .await
            .unwrap(),
        0
    );
}

fn private_root() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

fn bundled(dir: &Path, bytes: &str) -> PathBuf {
    let path = dir.join("bundled-bun");
    fs::write(&path, bytes).unwrap();
    path
}

/// Every rebuild launches the same bun path, so macOS's grant to it lasts.
/// Identical bytes are left alone: same inode, same mtime.
#[test]
fn every_staging_shares_one_runtime_path_and_identical_bytes_are_not_rewritten() {
    let root = private_root();
    let app = tempfile::tempdir().unwrap();
    let bun = bundled(app.path(), "bun v1");
    let first = stage_actor_runtime(root.path(), &bun).unwrap();
    assert_eq!(first, root.path().join("runtime").join(ACTOR_RUNTIME));
    assert_eq!(fs::read_to_string(&first).unwrap(), "bun v1");
    assert_eq!(fs::metadata(&first).unwrap().mode() & 0o7777, 0o700);
    let before = fs::metadata(&first).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    let second = stage_actor_runtime(root.path(), &bun).unwrap();
    assert_eq!(second, first);
    let after = fs::metadata(&second).unwrap();
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.modified().unwrap(), before.modified().unwrap());
}

/// A new app's bun replaces the staged one by rename: a running actor keeps
/// the inode it mapped, and no temporary is left behind.
#[test]
fn differing_bytes_replace_the_runtime_atomically() {
    let root = private_root();
    let app = tempfile::tempdir().unwrap();
    let path = stage_actor_runtime(root.path(), &bundled(app.path(), "bun v1")).unwrap();
    let running = File::open(&path).unwrap();
    let old = fs::metadata(&path).unwrap().ino();
    for bytes in ["bun v2", "bun v2 but longer"] {
        let staged = stage_actor_runtime(root.path(), &bundled(app.path(), bytes)).unwrap();
        assert_eq!(staged, path);
        assert_eq!(fs::read_to_string(&path).unwrap(), bytes);
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o7777, 0o700);
    }
    assert_ne!(fs::metadata(&path).unwrap().ino(), old);
    let mut kept = String::new();
    (&running).read_to_string(&mut kept).unwrap();
    assert_eq!(kept, "bun v1");
    let names: Vec<_> = fs::read_dir(root.path().join("runtime"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(names, [ACTOR_RUNTIME]);
}

/// Only a regular file at the runtime path is ever replaced: a symlink (at
/// the file or its directory), a directory or a FIFO refuses the staging, and
/// nothing behind a link is written.
#[test]
fn the_runtime_path_is_never_followed_or_replaced_unless_a_regular_file() {
    let app = tempfile::tempdir().unwrap();
    let bun = bundled(app.path(), "bun");
    let elsewhere = tempfile::tempdir().unwrap();
    let target = elsewhere.path().join("bun");
    fs::write(&target, "precious").unwrap();

    let linked_file = private_root();
    fs::create_dir(linked_file.path().join("runtime")).unwrap();
    let runtime = linked_file.path().join("runtime").join(ACTOR_RUNTIME);
    symlink(&target, &runtime).unwrap();
    stage_actor_runtime(linked_file.path(), &bun).unwrap_err();
    assert!(fs::symlink_metadata(&runtime)
        .unwrap()
        .file_type()
        .is_symlink());

    let linked_directory = private_root();
    symlink(elsewhere.path(), linked_directory.path().join("runtime")).unwrap();
    stage_actor_runtime(linked_directory.path(), &bun).unwrap_err();

    let directory = private_root();
    fs::create_dir_all(directory.path().join("runtime").join(ACTOR_RUNTIME)).unwrap();
    stage_actor_runtime(directory.path(), &bun).unwrap_err();
    assert!(directory
        .path()
        .join("runtime")
        .join(ACTOR_RUNTIME)
        .is_dir());

    let fifo = private_root();
    fs::create_dir(fifo.path().join("runtime")).unwrap();
    let path = CString::new(
        fifo.path()
            .join("runtime")
            .join(ACTOR_RUNTIME)
            .as_os_str()
            .as_bytes(),
    )
    .unwrap();
    // SAFETY: the path is NUL-terminated.
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    stage_actor_runtime(fifo.path(), &bun).unwrap_err();

    assert_eq!(fs::read_to_string(&target).unwrap(), "precious");
}

fn phase_at(id: &str, event: &str, name: &str, at: chrono::DateTime<chrono::Utc>) -> Value {
    json!({"event":event,"rebuild":id,"at":at.to_rfc3339(),"type":"phase","name":name,"state":"started"})
}

/// A live actor silent in a phase that takes seconds is named on its ledger
/// row, and the name goes once the journal moves. A long build is not a stall.
#[tokio::test]
async fn a_live_actor_silent_in_a_quick_phase_is_named_stalled() {
    let dir = root();
    let db = db().await;
    let now = chrono::Utc::now();
    let quiet = now - chrono::Duration::minutes(7);
    write_events(
        dir.path(),
        "r1",
        &[phase_at("r1", "e1", "free-space", quiet)],
    );
    write_events(
        dir.path(),
        "r2",
        &[phase_at(
            "r2",
            "e1",
            "build",
            now - chrono::Duration::hours(2),
        )],
    );
    ingest_once(&db, dir.path(), ActorState::Running)
        .await
        .unwrap();
    let stall = ledger::get(&db, "r1")
        .await
        .unwrap()
        .unwrap()
        .stall
        .unwrap();
    assert_eq!(stall.phase, "free-space");
    assert_eq!(stall.since, quiet.to_rfc3339());
    assert!(
        stall.reason.contains("in free-space since"),
        "{}",
        stall.reason
    );
    assert!(stall.reason.contains("permission prompt on this Mac"));
    assert!(ledger::get(&db, "r2")
        .await
        .unwrap()
        .unwrap()
        .stall
        .is_none());

    // Unreadable liveness keeps what was observed; progress clears it.
    ingest_once(&db, dir.path(), ActorState::Unknown)
        .await
        .unwrap();
    assert!(ledger::get(&db, "r1")
        .await
        .unwrap()
        .unwrap()
        .stall
        .is_some());
    let mut file = OpenOptions::new()
        .append(true)
        .open(dir.path().join("r1.jsonl"))
        .unwrap();
    writeln!(file, "{}", phase_at("r1", "e2", "tree-lock", now)).unwrap();
    ingest_once(&db, dir.path(), ActorState::Running)
        .await
        .unwrap();
    assert!(ledger::get(&db, "r1")
        .await
        .unwrap()
        .unwrap()
        .stall
        .is_none());
}

#[test]
fn only_a_running_actor_in_an_open_quick_phase_past_the_bound_is_stalled() {
    let now = chrono::Utc::now();
    let row = |name: &str, minutes: i64, facts: Value| -> RebuildRecord {
        let at = (now - chrono::Duration::minutes(minutes)).to_rfc3339();
        serde_json::from_value(json!({
            "id": "r", "status": "acting", "outcome": null,
            "requests": [], "requesters": [], "waiting": [], "facts": facts, "faults": [],
            "phases": [{"name": name, "started": at, "ended": null, "outcome": null}],
            "events": [{"at": at}],
        }))
        .unwrap()
    };
    let stalled = |row: &RebuildRecord, actor| observe_stall(row, actor, now).is_some();
    let bound = STALL_AFTER_SECONDS / 60;
    for phase in ["free-space", "tree-lock", "preflight", "dependencies"] {
        assert!(
            stalled(&row(phase, bound, json!({})), ActorState::Running),
            "{phase}"
        );
        assert!(
            !stalled(&row(phase, bound - 1, json!({})), ActorState::Running),
            "{phase}"
        );
        for gone in [ActorState::Absent, ActorState::Exited] {
            assert!(
                !stalled(&row(phase, 60, json!({})), gone),
                "{phase} {gone:?}"
            );
        }
    }
    for phase in ["fetch", "build", "voice-engine", "install", "verify-runner"] {
        assert!(
            !stalled(&row(phase, 120, json!({})), ActorState::Running),
            "{phase}"
        );
    }
    // A tree-lock that named the build holding the tree is waiting by design.
    let held = row(
        "tree-lock",
        60,
        json!({"releaseTreeHeldBy": "a hand build"}),
    );
    assert!(!stalled(&held, ActorState::Running));
    let mut over = row("free-space", 60, json!({}));
    over.outcome = Some("failed".into());
    assert!(!stalled(&over, ActorState::Running));
}

#[tokio::test]
async fn conflicting_bytes_unknown_types_and_malformed_lines_are_faults() {
    let dir = root();
    let db = db().await;
    let first = phase("r1", "e1");
    write_events(dir.path(), "r1", std::slice::from_ref(&first));
    ingest_once(&db, dir.path(), ActorState::Running)
        .await
        .unwrap();
    let conflict = json!({"event":"e1","rebuild":"r1","at":"2026-11-07T13:00:00Z","type":"outcome","outcome":"done","summary":"forged"});
    let unknown =
        json!({"event":"e2","rebuild":"r1","at":"2026-11-07T13:00:00Z","type":"surprise"});
    write_events(dir.path(), "r1", &[conflict, unknown]);
    OpenOptions::new()
        .append(true)
        .open(dir.path().join("r1.jsonl"))
        .unwrap()
        .write_all(b"{torn")
        .unwrap();
    ingest_once(&db, dir.path(), ActorState::Unknown)
        .await
        .unwrap();
    let row = ledger::get(&db, "r1").await.unwrap().unwrap();
    assert_eq!(row.events, vec![first]);
    assert_eq!(row.status, "acting");
    for name in ["event_id_conflict", "unknown_event_type", "malformed_line"] {
        assert!(
            row.faults.iter().any(|f| f.name == name),
            "{name}: {:?}",
            row.faults
        );
    }
    ingest_once(&db, dir.path(), ActorState::Unknown)
        .await
        .unwrap();
    assert_eq!(
        ledger::get(&db, "r1").await.unwrap().unwrap().faults,
        row.faults
    );
}

#[tokio::test]
async fn absent_actor_fails_last_phase_but_unknown_liveness_stays_acting() {
    let dir = root();
    let db = db().await;
    write_events(dir.path(), "r1", &[phase("r1", "e1")]);
    ingest_once(&db, dir.path(), ActorState::Unknown)
        .await
        .unwrap();
    assert_eq!(
        ledger::get(&db, "r1").await.unwrap().unwrap().status,
        "acting"
    );
    ingest_once(&db, dir.path(), ActorState::Absent)
        .await
        .unwrap();
    let row = ledger::get(&db, "r1").await.unwrap().unwrap();
    assert_eq!(row.status, "failed");
}

/// Captured verbatim from `launchctl print` on bgsrv-mac (macOS 26.6): a
/// keepalive agent running, and a `RunAtLoad` one-shot that ran and exited,
/// the shape an unbooted rebuild actor leaves. Agent batches there are
/// Seatbelt-confined and launchd refuses their `bootstrap`, so these are live
/// jobs of other labels; the parser never reads the label. The killed print is
/// a jetsam-killed agent on macOS 26.4: it carries no `last exit code` at all.
const PRINT_RUNNING: &str = include_str!("fixtures/launchctl-print-running.txt");
const PRINT_EXITED: &str = include_str!("fixtures/launchctl-print-exited.txt");
const PRINT_KILLED: &str = include_str!("fixtures/launchctl-print-killed.txt");

#[test]
fn launchctl_print_tells_running_from_exited() {
    let running = job_state(Some(0), PRINT_RUNNING, "");
    assert_eq!(running.state, ActorState::Running);
    assert_eq!(running.pid, Some(556));
    assert_eq!(running.program.as_deref(), Some("/usr/bin/caffeinate"));
    assert_eq!(
        running.last_exit.as_deref(),
        Some("last exit code = (never exited)")
    );

    let exited = job_state(Some(0), PRINT_EXITED, "");
    assert_eq!(exited.state, ActorState::Exited);
    assert_eq!(exited.pid, None);
    assert_eq!(exited.program.as_deref(), Some("/opt/homebrew/bin/imsg"));
    // The argv block, and nothing from the environment blocks after it.
    assert_eq!(
        exited.arguments,
        [
            "/opt/homebrew/bin/imsg",
            "launch",
            "--dylib",
            "/opt/homebrew/opt/imsg/libexec/imsg-bridge-helper.dylib"
        ]
    );
    assert_eq!(exited.last_exit.as_deref(), Some("last exit code = 0"));
    assert!(exited.state.actor_gone() && !running.state.actor_gone());

    // A killed process prints no exit code; its exit reason or terminating
    // signal is the record. Nested coalitions print `state = active`.
    const JETSAM: &str = "\tlast exit reason = JETSAM_REASON_MEMORY_PERPROCESSLIMIT\n";
    assert!(!PRINT_KILLED.contains("last exit code"));
    let killed = job_state(Some(0), PRINT_KILLED, "");
    assert_eq!(killed.state, ActorState::Exited);
    assert_eq!(
        killed.last_exit.as_deref(),
        Some("last exit reason = JETSAM_REASON_MEMORY_PERPROCESSLIMIT")
    );
    let signalled = PRINT_KILLED.replacen(JETSAM, "\tlast terminating signal = Killed: 9\n", 1);
    assert_ne!(signalled, PRINT_KILLED);
    let signalled = job_state(Some(0), &signalled, "");
    assert_eq!(signalled.state, ActorState::Exited);
    assert_eq!(
        signalled.last_exit.as_deref(),
        Some("last terminating signal = Killed: 9")
    );
    let unrecorded = PRINT_KILLED.replacen(JETSAM, "", 1);
    assert_ne!(unrecorded, PRINT_KILLED);
    assert_eq!(
        job_state(Some(0), &unrecorded, "").state,
        ActorState::Unknown
    );

    // Exited needs every sign; anything less is unknown, never death. Nested
    // blocks print their own `state` and `active count`, which never count.
    for (from, to) in [
        ("\tstate = not running\n", ""),
        ("\tstate = not running\n", "\tstate = spawn scheduled\n"),
        (
            "\tlast exit code = 0\n",
            "\tlast exit code = (never exited)\n",
        ),
        ("\tlast exit code = 0\n", ""),
        ("\truns = 1\n", "\truns = 0\n"),
        ("\tactive count = 0\n", ""),
        ("\tactive count = 0\n", "\tactive count = 1\n"),
        ("\truns = 1\n", "\truns = 1\n\tpid = 77\n"),
    ] {
        let text = PRINT_EXITED.replacen(from, to, 1);
        assert_ne!(text, PRINT_EXITED, "{from:?}");
        assert_eq!(
            job_state(Some(0), &text, "").state,
            ActorState::Unknown,
            "{from:?} -> {to:?}"
        );
    }
}

#[test]
fn unreadable_launchctl_is_not_death_evidence() {
    assert_eq!(job_state(Some(0), "", "").state, ActorState::Unknown);
    assert_eq!(job_state(Some(113), "", "Bad request. Could not find service \"computer.cairn.rebuild\" in domain for user gui: 501").state, ActorState::Absent);
    for (code, stderr) in [
        (None, ""),
        (Some(1), "Operation not permitted"),
        (Some(113), "Could not find domain"),
        (Some(113), "permission denied"),
    ] {
        assert_eq!(job_state(code, "", stderr).state, ActorState::Unknown);
    }
}

#[test]
fn inode_ownership_modes_symlinks_and_hardlinks_are_checked() {
    let dir = root();
    write_events(dir.path(), "r1", &[phase("r1", "e1")]);
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    let directory = open_directory(dir.path(), uid).unwrap().unwrap();
    assert!(read_journal(&directory, "r1.jsonl", uid).is_ok());
    assert_eq!(
        check_metadata(&directory, uid.wrapping_add(1), true, "root")
            .unwrap_err()
            .name,
        "foreign_owner"
    );
    let journal = File::open(dir.path().join("r1.jsonl")).unwrap();
    assert_eq!(
        check_metadata(&journal, uid.wrapping_add(1), false, "r1.jsonl")
            .unwrap_err()
            .name,
        "foreign_owner"
    );
    fs::set_permissions(
        dir.path().join("r1.jsonl"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    fs::hard_link(dir.path().join("r1.jsonl"), dir.path().join("linked.jsonl")).unwrap();
    assert_eq!(
        read_journal(&directory, "r1.jsonl", uid).unwrap_err().name,
        "hardlink_refused"
    );
    let parent = root();
    symlink(dir.path(), parent.path().join("rebuilds")).unwrap();
    assert_eq!(
        open_directory(&parent.path().join("rebuilds"), uid)
            .unwrap_err()
            .name,
        "directory_symlink_refused"
    );
}

#[tokio::test]
async fn inode_refusals_are_named_on_the_ledger_row() {
    let dir = root();
    let db = db().await;
    write_events(dir.path(), "r1", &[phase("r1", "e1")]);
    fs::set_permissions(
        dir.path().join("r1.jsonl"),
        fs::Permissions::from_mode(0o666),
    )
    .unwrap();
    ingest_once(&db, dir.path(), ActorState::Unknown)
        .await
        .unwrap();
    let row = ledger::get(&db, "r1").await.unwrap().unwrap();
    assert!(row.events.is_empty());
    assert_eq!(row.faults[0].name, "unexpected_mode");
    fs::remove_file(dir.path().join("r1.jsonl")).unwrap();
    let other = root();
    write_events(other.path(), "outside", &[phase("r1", "e1")]);
    symlink(
        other.path().join("outside.jsonl"),
        dir.path().join("r1.jsonl"),
    )
    .unwrap();
    ingest_once(&db, dir.path(), ActorState::Unknown)
        .await
        .unwrap();
    let row = ledger::get(&db, "r1").await.unwrap().unwrap();
    assert!(row.faults.iter().any(|f| f.name == "symlink_refused"));
}

#[test]
fn validates_all_outcomes_and_refuses_wrong_rebuild_or_malformed_envelopes() {
    let value = phase("other", "e1");
    assert_eq!(validate_event(&value, "r1"), Err("invalid_event_envelope"));
    assert_eq!(parse_journal(b"\n", "r1").1[0].name, "malformed_line");
    assert_eq!(parse_journal(b"\xff\n", "r1").1[0].name, "malformed_line");
}

#[tokio::test]
async fn changed_directory_mode_is_refused_on_existing_rows() {
    let dir = root();
    let db = db().await;
    write_events(dir.path(), "r1", &[phase("r1", "e1")]);
    ingest_once(&db, dir.path(), ActorState::Running)
        .await
        .unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o777)).unwrap();
    ingest_once(&db, dir.path(), ActorState::Absent)
        .await
        .unwrap();
    let row = ledger::get(&db, "r1").await.unwrap().unwrap();
    assert_eq!(
        row.status, "acting",
        "a refused directory is not evidence that its actor died"
    );
    assert!(row.faults.iter().any(|f| f.name == "unexpected_mode"));
}

#[test]
fn unexpected_phases_and_non_regular_files_are_refused() {
    let mut value = phase("r1", "e1");
    value["name"] = json!("arbitrary-privileged-step");
    assert_eq!(validate_event(&value, "r1"), Err("unexpected_phase"));
    let dir = root();
    fs::create_dir(dir.path().join("directory.jsonl")).unwrap();
    fs::set_permissions(
        dir.path().join("directory.jsonl"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    let directory = open_directory(dir.path(), uid).unwrap().unwrap();
    assert_eq!(
        read_journal(&directory, "directory.jsonl", uid)
            .unwrap_err()
            .name,
        "not_regular_file"
    );
}

/// The actor is the journal's only writer: every phase it names is a
/// `journal.phase("…")` call or a `{ type: "phase", name: "…" }` append in
/// `scripts/rebuild.ts`.
#[test]
fn the_actor_journals_exactly_the_phases_the_ledger_accepts() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../scripts/rebuild.ts");
    let source = fs::read_to_string(&path).unwrap();
    // A name the scan cannot read as a literal is a phase it cannot check.
    let opaque =
        regex::Regex::new(r#"journal\.phase\(\s*[^"\s]|type:\s*"phase",\s*name:\s*[^"\s]"#)
            .unwrap();
    let opaque: Vec<&str> = opaque.find_iter(&source).map(|m| m.as_str()).collect();
    assert!(
        opaque.is_empty(),
        "scripts/rebuild.ts journals a phase whose name is not a string literal: {opaque:?}"
    );
    let literal =
        regex::Regex::new(r#"journal\.phase\(\s*"([^"]+)"|type:\s*"phase",\s*name:\s*"([^"]+)""#)
            .unwrap();
    let emitted: std::collections::BTreeSet<&str> = literal
        .captures_iter(&source)
        .map(|c| c.get(1).or(c.get(2)).unwrap().as_str())
        .collect();
    assert!(
        emitted.len() > 10,
        "the scan found too few phases in scripts/rebuild.ts: {emitted:?}"
    );

    for &name in RETIRED_REBUILD_PHASES {
        assert!(
            !REBUILD_PHASES.contains(&name),
            "{name} is both active and retired"
        );
        assert!(
            !emitted.contains(name),
            "scripts/rebuild.ts journals retired phase {name}"
        );
    }
    let inactive: Vec<&str> = emitted
        .iter()
        .copied()
        .filter(|name| !REBUILD_PHASES.contains(name))
        .collect();
    assert!(
        inactive.is_empty(),
        "scripts/rebuild.ts journals phases not on the active list: {inactive:?}"
    );
    let refused: Vec<&str> = emitted
        .iter()
        .copied()
        .filter(|name| {
            let mut value = phase("r1", "e1");
            value["name"] = json!(name);
            validate_event(&value, "r1").is_err()
        })
        .collect();
    assert!(
        refused.is_empty(),
        "scripts/rebuild.ts journals phases the ledger refuses as unexpected_phase: {refused:?}"
    );
    let unemitted: Vec<&str> = REBUILD_PHASES
        .iter()
        .copied()
        .filter(|name| !emitted.contains(name))
        .collect();
    assert!(
        unemitted.is_empty(),
        "active rebuild phases scripts/rebuild.ts does not journal: {unemitted:?}"
    );
}

#[test]
fn owner_only_umask_modes_are_valid_but_special_modes_are_not() {
    let dir = root();
    write_events(dir.path(), "r1", &[phase("r1", "e1")]);
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(
        dir.path().join("r1.jsonl"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    // SAFETY: geteuid has no preconditions.
    let uid = unsafe { libc::geteuid() };
    let directory = open_directory(dir.path(), uid).unwrap().unwrap();
    assert!(read_journal(&directory, "r1.jsonl", uid).is_ok());
    // Unprivileged macOS may silently clear setuid on chmod; the sticky bit
    // survives, so assert the kernel established the special-mode fixture.
    let path = dir.path().join("r1.jsonl");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o1644)).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o7777, 0o1644);
    assert_eq!(
        read_journal(&directory, "r1.jsonl", uid).unwrap_err().name,
        "unexpected_mode"
    );
}

#[tokio::test]
async fn observes_actor_after_snapshot_so_launch_cannot_fail_a_new_journal() {
    let dir = root();
    let db = db().await;
    // The observer simulates an actor launching after the snapshot was taken.
    // That journal must not be seen with an earlier absent-job observation.
    ingest_with_observation(&db, dir.path(), || async {
        write_events(dir.path(), "r1", &[phase("r1", "e1")]);
        ActorState::Absent
    })
    .await
    .unwrap();
    assert!(ledger::get(&db, "r1").await.unwrap().is_none());
    ingest_with_observation(&db, dir.path(), || async { ActorState::Running })
        .await
        .unwrap();
    assert_eq!(
        ledger::get(&db, "r1").await.unwrap().unwrap().status,
        "acting"
    );
}

#[tokio::test]
async fn unreadable_malformed_or_missing_journals_do_not_prove_missing_outcomes() {
    let dir = root();
    let db = db().await;
    write_events(dir.path(), "r1", &[phase("r1", "e1")]);
    fs::set_permissions(
        dir.path().join("r1.jsonl"),
        fs::Permissions::from_mode(0o666),
    )
    .unwrap();
    ingest_once(&db, dir.path(), ActorState::Absent)
        .await
        .unwrap();
    let row = ledger::get(&db, "r1").await.unwrap().unwrap();
    assert_eq!(row.status, "acting");
    assert!(row.outcome.is_none());
    fs::set_permissions(
        dir.path().join("r1.jsonl"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    OpenOptions::new()
        .append(true)
        .open(dir.path().join("r1.jsonl"))
        .unwrap()
        .write_all(b"{torn")
        .unwrap();
    ingest_once(&db, dir.path(), ActorState::Absent)
        .await
        .unwrap();
    assert_eq!(
        ledger::get(&db, "r1").await.unwrap().unwrap().status,
        "acting"
    );
    fs::remove_file(dir.path().join("r1.jsonl")).unwrap();
    ingest_once(&db, dir.path(), ActorState::Absent)
        .await
        .unwrap();
    let row = ledger::get(&db, "r1").await.unwrap().unwrap();
    assert_eq!(row.status, "acting");
    assert!(row.faults.iter().any(|f| f.name == "journal_missing"));
}
