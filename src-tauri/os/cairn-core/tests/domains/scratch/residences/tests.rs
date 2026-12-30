use cairn_common::executor_protocol::StoragePressureBand;
use cairn_core::internal::node_scratch::owner::OwnerFate;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::scratch::{encode_component, RESPONSE_SCRATCH_DIR, SCRATCH_MAP_DIR};
use cairn_core_base::db::DbState;
use cairn_core_base::storage::LocalDb;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_core::execution::check_log_retention::{
    remove_ended_check_logs, remove_quiet_logs, Pass,
};
use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::node_scratch::owner::{self as scratch_owner, Replica, ScratchOwner};
use cairn_core::scratch::residences::*;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;

const HOUR_MS: u64 = 60 * 60 * 1_000;
const DAY_MS: u64 = 24 * HOUR_MS;

fn now() -> u64 {
    chrono::Utc::now().timestamp_millis() as u64
}

fn candidate(registered: &[&str], unregistered: Option<&str>) -> Candidate {
    Candidate {
        name: "entry".into(),
        path: PathBuf::from("entry"),
        registered: registered.iter().map(|job| job.to_string()).collect(),
        unregistered_job: unregistered.map(str::to_owned),
    }
}

#[test]
fn an_entry_is_ended_only_when_every_job_it_answers_to_has_ended() {
    let fates: HashMap<String, JobFate> = [
        (
            "merged",
            JobFate::Owner(OwnerFate::Ended("its issue merged")),
        ),
        ("live", JobFate::Owner(OwnerFate::Live)),
        (
            "unjudged",
            JobFate::Owner(OwnerFate::Unknown("replica not open".into())),
        ),
        ("missing", JobFate::Missing),
    ]
    .into_iter()
    .map(|(job, fate)| (job.to_owned(), fate))
    .collect();
    let none = HashSet::new();
    let ended = |owner: Owner| matches!(owner, Owner::Ended { .. });

    assert_eq!(
        classify(&candidate(&["merged"], None), &fates, &none),
        Owner::Ended {
            jobs: vec!["merged".into()],
            reason: "its issue merged"
        }
    );
    assert!(ended(classify(
        &candidate(&["merged", "missing"], None),
        &fates,
        &none
    )));
    assert!(
        !ended(classify(
            &candidate(&["merged", "live"], None),
            &fates,
            &none
        )),
        "one live job keeps a shared residence"
    );
    assert!(
        !ended(classify(
            &candidate(&["merged", "unjudged"], None),
            &fates,
            &none
        )),
        "a job whose database could not be asked is never read as ended"
    );

    assert_eq!(
        classify(&candidate(&[], Some("missing")), &fates, &none),
        Owner::Unowned,
        "a name that is no job's id is nobody's"
    );
    assert_eq!(
        classify(&candidate(&[], None), &fates, &none),
        Owner::Unowned
    );
    assert!(
        ended(classify(&candidate(&[], Some("merged")), &fates, &none)),
        "a residence created before its URI resolved still answers to its job"
    );
}

#[test]
fn a_registration_spelled_in_another_case_owns_the_entry_only_when_the_volume_folds_case() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    std::fs::create_dir_all(root.join(SCRATCH_MAP_DIR)).unwrap();
    std::fs::write(
        root.join(SCRATCH_MAP_DIR).join(encode_component("job-1")),
        "cairn.thread-ux",
    )
    .unwrap();
    std::fs::create_dir_all(root.join("CAIRN.thread-ux")).unwrap();
    std::fs::create_dir_all(root.join("CAIRN.other")).unwrap();
    let folds = root.join("cairn.thread-ux").exists();

    let scan = scan(root);

    let registered = |name: &str| {
        scan.candidates
            .iter()
            .find(|candidate| candidate.name == name)
            .unwrap()
            .registered
            .clone()
    };
    if folds {
        assert_eq!(registered("CAIRN.thread-ux"), ["job-1"]);
    } else {
        assert!(registered("CAIRN.thread-ux").is_empty());
    }
    assert!(registered("CAIRN.other").is_empty());
}

#[test]
fn measuring_counts_the_tree_and_never_follows_a_link_out_of_it() {
    let temp = tempfile::tempdir().unwrap();
    let tree = temp.path().join("tree");
    std::fs::create_dir_all(tree.join("sub")).unwrap();
    std::fs::write(tree.join("a"), [0_u8; 10]).unwrap();
    std::fs::write(tree.join("sub/b"), [0_u8; 20]).unwrap();
    let outside = temp.path().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("big"), vec![1_u8; 8 * 1024 * 1024]).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, tree.join("link")).unwrap();

    let footprint = measure(&tree);
    assert_eq!(footprint.logical_bytes, 30);
    assert!(
        footprint.exclusive_bytes < 1024 * 1024,
        "the linked tree is not this one's: {footprint:?}"
    );
}

#[cfg(unix)]
#[test]
fn removing_a_link_entry_leaves_what_it_points_at() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("scratch");
    let target = temp.path().join("checkout");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir_all(&target).unwrap();
    std::fs::write(target.join("kept"), b"x").unwrap();
    std::os::unix::fs::symlink(&target, root.join("link")).unwrap();

    remove_for_test(&root, &root.join("link")).unwrap();

    assert!(std::fs::symlink_metadata(root.join("link")).is_err());
    assert!(target.join("kept").exists());
}

fn staged_entry(root: &Path, name: &str, owner: Owner, footprint: Footprint) -> Entry {
    let path = root.join(name);
    std::fs::create_dir_all(&path).unwrap();
    Entry {
        name: name.into(),
        path,
        owner,
        footprint: Some(footprint),
    }
}

fn footprint(exclusive_bytes: u64, newest_write_unix_ms: u64) -> Footprint {
    Footprint {
        logical_bytes: exclusive_bytes * 10,
        exclusive_bytes,
        newest_write_unix_ms,
    }
}

fn names(pass: &PressurePass) -> Vec<&str> {
    pass.removed
        .iter()
        .map(|removal| removal.name.as_str())
        .collect()
}

const MIB: u64 = 1024 * 1024;
const SMALL_LINES: Lines = Lines {
    pressure_free_bytes: 100 * MIB,
    critical_free_bytes: 5 * MIB,
};
const SMALL_FREE: u64 = 10 * MIB;

#[test]
fn pressure_takes_the_largest_cold_unowned_entries_until_their_exclusive_bytes_meet_the_ask() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let at = now();
    let mut entries = vec![
        staged_entry(
            root,
            "secrets",
            Owner::Unowned,
            footprint(8192, at - 21 * DAY_MS),
        ),
        staged_entry(
            root,
            "coldest",
            Owner::Unowned,
            footprint(40 * MIB, at - 3 * DAY_MS),
        ),
        staged_entry(
            root,
            "larger",
            Owner::Unowned,
            footprint(70 * MIB, at - 2 * DAY_MS),
        ),
        staged_entry(
            root,
            "large",
            Owner::Unowned,
            footprint(60 * MIB, at - 30 * HOUR_MS),
        ),
        staged_entry(
            root,
            "recent",
            Owner::Unowned,
            footprint(500 * MIB, at - HOUR_MS),
        ),
        staged_entry(
            root,
            "live",
            Owner::Live {
                jobs: vec!["j".into()],
            },
            footprint(900 * MIB, at - 9 * DAY_MS),
        ),
    ];

    let pass =
        pressure_pass_for_test(root, &mut entries, SMALL_LINES, at, &|| Some(SMALL_FREE)).unwrap();

    assert_eq!(pass.band, StoragePressureBand::Pressure);
    assert_eq!(pass.asked_bytes, 90 * MIB);
    assert_eq!(names(&pass), ["larger", "large"]);
    assert_eq!(pass.credited_bytes, 130 * MIB);
    assert!(!root.join("larger").exists() && !root.join("large").exists());
    for kept in ["secrets", "coldest", "recent", "live"] {
        assert!(root.join(kept).exists(), "{kept}");
    }
    assert_eq!(pass.kept_live.count, 1);
    assert_eq!(pass.kept_quiet.count, 1, "written an hour ago");
    assert_eq!(pass.kept_small.count, 1, "frees one block");
    assert_eq!(entries.len(), 4);

    let mut entries = vec![staged_entry(
        root,
        "above",
        Owner::Unowned,
        footprint(GIB, at - 9 * DAY_MS),
    )];
    assert!(
        pressure_pass_for_test(root, &mut entries, SMALL_LINES, at, &|| Some(101 * MIB)).is_none(),
        "above the line nothing unowned is taken"
    );
    assert!(root.join("above").exists());
}

struct World {
    temp: tempfile::TempDir,
    orch: Orchestrator,
}

impl World {
    fn root(&self) -> PathBuf {
        self.temp.path().join("scratch")
    }

    fn residence(&self, job: &str, name: &str) {
        let root = self.root();
        std::fs::create_dir_all(root.join(SCRATCH_MAP_DIR)).unwrap();
        std::fs::write(root.join(SCRATCH_MAP_DIR).join(encode_component(job)), name).unwrap();
        std::fs::create_dir_all(root.join(name)).unwrap();
        std::fs::write(root.join(name).join("notes.md"), b"x").unwrap();
    }

    fn exists(&self, name: &str) -> bool {
        std::fs::symlink_metadata(self.root().join(name)).is_ok()
    }

    fn registered(&self, job: &str) -> bool {
        self.root()
            .join(SCRATCH_MAP_DIR)
            .join(encode_component(job))
            .exists()
    }

    async fn scratch(
        &self,
        job: &str,
        uri: &str,
        issue: Option<&str>,
        thread: Option<&str>,
    ) -> String {
        let scratch = scratch_owner::open_for_owner(
            &self.orch.db.local,
            &ScratchOwner {
                job_id: job.into(),
                uri: uri.into(),
                project_id: "p".into(),
                thread_id: thread.map(str::to_owned),
                issue_id: issue.map(str::to_owned),
            },
        )
        .await
        .unwrap();
        scratch_owner::record_replica(
            &self.orch.db.local,
            &Replica {
                scratch_id: scratch.id.clone(),
                executor_id: "remote-a".into(),
                synced_commit: None,
                synced_written_bytes: 0,
                dirty: false,
                refused_bytes: None,
            },
        )
        .await
        .unwrap();
        scratch.id
    }

    async fn closed(&self, scratch_id: &str) -> bool {
        scratch_owner::load(&self.orch.db.local, scratch_id)
            .await
            .unwrap()
            .unwrap()
            .closed_at
            .is_some()
    }

    async fn replicas(&self, scratch_id: &str) -> usize {
        scratch_owner::replicas(&self.orch.db.local, scratch_id)
            .await
            .unwrap()
            .len()
    }

    fn hold(&self, run: &str, job: &str) {
        self.orch
            .process_state
            .processes
            .lock()
            .unwrap()
            .register(run.into(), RunHandle::test_handle(None, Some(job)));
    }

    fn release(&self, run: &str) {
        self.orch
            .process_state
            .processes
            .lock()
            .unwrap()
            .remove(run);
    }
}

async fn world() -> World {
    let temp = tempfile::tempdir().unwrap();
    let config_dir = temp.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(temp.path().join("scratch")).unwrap();
    let local = LocalDb::open_migrated_for_test(config_dir.join("db.turso.db"))
        .await
        .unwrap();
    local
        .execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'nsc', '/tmp/nsc', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('live-issue', 'p', 1, 'Live', 'active', 'none', 1, 1),
                      ('done-issue', 'p', 2, 'Done', 'merged', 'none', 1, 1);
             UPDATE issues SET merged_at = 1 WHERE id = 'done-issue';
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
               VALUES ('e1', 'r', 'live-issue', 'p', 'running', 1, 1, '{}', 'manual'),
                      ('e2', 'r', 'done-issue', 'p', 'complete', 1, 1, '{}', 'manual');
             INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('live-job', 'e1', 'live-issue', 'p', 'builder', 'running', 'builder', 1, 1),
                      ('done-job', 'e2', 'done-issue', 'p', 'builder', 'complete', 'builder', 1, 1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('done-task', 'e2', 'done-issue', 'p', 'done-job', 'review', 'complete', 'review', 1, 1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('open-thread', 'p', 'open', 'active', 'none', 1, 1),
                      ('closed-thread', 'p', 'shut', 'closed', 'none', 1, 1);
             INSERT INTO jobs(id, project_id, thread_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('open-session', 'p', 'open-thread', 'Thread', 'running', 'thread', 1, 1),
                      ('closed-session', 'p', 'closed-thread', 'Thread', 'idle', 'thread', 1, 1),
                      ('closed-held', 'p', 'closed-thread', 'Design', 'running', 'design', 1, 1);",
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    World { temp, orch }
}

// WHY: Incompressible fixtures keep exclusive-byte assertions independent of filesystem compression.
fn write_incompressible(path: &Path, len: u64) {
    use std::io::Write;
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let data: Vec<u8> = (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let mut file = std::fs::File::create(path).unwrap();
    file.write_all(&data).unwrap();
    file.sync_all().unwrap();
}

const GIB: u64 = 1024 * 1024 * 1024;
const LINES: Lines = Lines {
    pressure_free_bytes: 64 * GIB,
    critical_free_bytes: 16 * GIB,
};
const ABOVE: u64 = 128 * GIB;
const UNDER_PRESSURE: u64 = 32 * GIB;
const CRITICAL: u64 = GIB;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_critical_pass_reclaims_everything_ended_and_unowned_and_keeps_the_live_node() {
    let world = world().await;
    world.residence("live-job", "nsc.1.1.builder");
    world.residence("done-job", "nsc.2.1.builder");
    world.residence("done-task", "nsc.2.1.builder.task.review");
    world.residence("closed-session", "nsc.shut");
    world.residence("closed-held", "nsc.shut.task.design");
    world.residence("open-session", "nsc.open");
    world.residence("gone-job", "nsc.9.1.builder");
    let root = world.root();
    std::fs::create_dir_all(root.join("triome-45-measure/data")).unwrap();
    write_incompressible(
        &root.join("triome-45-measure/data/game.sqlite3"),
        2 * UNOWNED_SIZE_FLOOR,
    );
    std::fs::write(root.join("proto.html"), b"<html>").unwrap();
    std::fs::create_dir_all(root.join(RESPONSE_SCRATCH_DIR).join("r")).unwrap();
    let done_scratch = world
        .scratch(
            "done-job",
            "cairn://p/nsc/2/1/builder",
            Some("done-issue"),
            None,
        )
        .await;
    let shut_scratch = world
        .scratch(
            "closed-session",
            "cairn://p/nsc/t/shut",
            None,
            Some("closed-thread"),
        )
        .await;
    let live_scratch = world
        .scratch(
            "live-job",
            "cairn://p/nsc/1/1/builder",
            Some("live-issue"),
            None,
        )
        .await;
    world.hold("run-held", "closed-held");

    tick_for_test(&world.orch, root.clone(), LINES, now() + 2 * DAY_MS, || {
        Some(CRITICAL)
    })
    .await;

    for live in ["nsc.1.1.builder", "nsc.open", RESPONSE_SCRATCH_DIR] {
        assert!(world.exists(live), "{live} must survive a Critical pass");
    }
    assert!(
        world.exists("nsc.shut.task.design"),
        "a residence a live process holds is never taken"
    );
    for ended in [
        "nsc.2.1.builder",
        "nsc.2.1.builder.task.review",
        "nsc.shut",
        "nsc.9.1.builder",
        "triome-45-measure",
    ] {
        assert!(!world.exists(ended), "{ended} must be reclaimed");
    }
    assert!(
        world.exists("proto.html"),
        "an unowned entry under the size floor relieves nothing and is kept"
    );
    assert!(world.registered("live-job"));
    assert!(world.registered("closed-held"));
    assert!(!world.registered("done-job") && !world.registered("gone-job"));
    let leftovers = std::fs::read_dir(&root)
        .unwrap()
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with(RECLAIMING_PREFIX)
        })
        .count();
    assert_eq!(leftovers, 0);

    assert!(world.closed(&done_scratch).await && world.closed(&shut_scratch).await);
    assert_eq!(
        world.replicas(&done_scratch).await,
        1,
        "the replica stays recorded until its machine acknowledges the delete"
    );
    assert!(!world.closed(&live_scratch).await);

    let report = world.orch.host_scratch.report();
    let pass = report.pressure.expect("a pass ran under the line");
    assert_eq!(pass.band, StoragePressureBand::Critical);
    assert_eq!(pass.kept_live.count, 3);
    let taken: Vec<&str> = pass
        .removed
        .iter()
        .map(|removal| removal.name.as_str())
        .collect();
    assert_eq!(taken, ["triome-45-measure"]);
    assert_eq!(pass.kept_small.count, 1);
    assert!(report
        .removals
        .iter()
        .any(|removal| removal.name == "nsc.2.1.builder" && removal.why == "its issue merged"));
    assert!(report
        .removals
        .iter()
        .any(|removal| removal.name == "nsc.shut" && removal.why == "its thread closed"));
    let census = report.census.expect("a pass under pressure measures");
    assert!(census.entries.iter().all(|entry| match entry.owner {
        Owner::Live { .. } => true,
        Owner::Unowned => entry.name == "proto.html",
        Owner::Ended { .. } => false,
    }));

    world.release("run-held");
    tick_for_test(&world.orch, root, LINES, now(), || Some(ABOVE)).await;
    assert!(!world.exists("nsc.shut.task.design"));
    assert!(world.exists("nsc.1.1.builder"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unowned_workspace_in_use_is_left_alone() {
    let world = world().await;
    let root = world.root();
    std::fs::create_dir_all(root.join("measure")).unwrap();
    std::fs::write(root.join("measure/run.log"), b"still going").unwrap();

    tick_for_test(&world.orch, root.clone(), LINES, now(), || Some(ABOVE)).await;
    assert!(world.exists("measure"));
    let report = world.orch.host_scratch.report();
    assert!(report.pressure.is_none());
    let census = report.census.expect("the first pass measures");
    assert_eq!(census.entries.len(), 1);
    assert_eq!(census.entries[0].owner, Owner::Unowned);
    assert_eq!(census.entries[0].footprint.unwrap().logical_bytes, 11);

    tick_for_test(&world.orch, root, LINES, now(), || Some(UNDER_PRESSURE)).await;
    assert!(world.exists("measure"), "written an instant ago");
    let pass = world.orch.host_scratch.report().pressure.unwrap();
    assert_eq!(pass.band, StoragePressureBand::Pressure);
    assert!(pass.removed.is_empty());
    assert_eq!(pass.kept_quiet.count, 1);
}

const LAB_BYTES: u64 = 2 * 1024 * 1024;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_small_unowned_entry_survives_seven_quiet_days() {
    let world = world().await;
    let root = world.root();
    std::fs::write(root.join("api-key"), b"sk-not-a-real-key").unwrap();

    tick_for_test(&world.orch, root, LINES, now() + 30 * DAY_MS, || {
        Some(ABOVE)
    })
    .await;

    assert!(world.exists("api-key"));
    assert!(world.orch.host_scratch.report().quiet_removals.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unowned_entry_quiet_for_seven_days_is_reclaimed_without_pressure() {
    let world = world().await;
    world.residence("live-job", "nsc.1.1.builder");
    let root = world.root();
    std::fs::create_dir_all(root.join("lab")).unwrap();
    std::fs::write(root.join("lab/data.bin"), vec![3_u8; LAB_BYTES as usize]).unwrap();

    tick_for_test(&world.orch, root, LINES, now() + 8 * DAY_MS, || Some(ABOVE)).await;

    assert!(!world.exists("lab"), "seven days quiet and nobody's");
    assert!(world.exists("nsc.1.1.builder"));
    let report = world.orch.host_scratch.report();
    assert!(report.pressure.is_none(), "no pressure pass ran");
    let removal = report
        .quiet_removals
        .iter()
        .find(|removal| removal.name == "lab")
        .expect("the removal is reported");
    assert_eq!(removal.footprint.logical_bytes, LAB_BYTES);
    assert!(removal.footprint.newest_write_unix_ms > 0);
    assert_eq!(report.quiet_reclaimed.count, 1);
    assert_eq!(report.quiet_reclaimed.logical_bytes, LAB_BYTES);
    assert!(
        report.removals.iter().all(|removal| removal.name != "lab"),
        "kept apart from the ended-residence removals"
    );
    assert!(report
        .census
        .unwrap()
        .entries
        .iter()
        .all(|entry| entry.name != "lab"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_seven_day_rule_never_acts_on_carried_forward_sizes() {
    let world = world().await;
    let root = world.root();
    std::fs::create_dir_all(root.join("lab")).unwrap();
    std::fs::write(root.join("lab/data.bin"), vec![3_u8; LAB_BYTES as usize]).unwrap();
    let first = now() + 7 * DAY_MS - HOUR_MS;

    tick_for_test(&world.orch, root.clone(), LINES, first, || Some(ABOVE)).await;
    assert!(world.exists("lab"));

    tick_for_test(
        &world.orch,
        root.clone(),
        LINES,
        first + 2 * HOUR_MS,
        || Some(ABOVE),
    )
    .await;
    assert!(
        world.exists("lab"),
        "a carried-forward reading never removes"
    );
    assert!(world.orch.host_scratch.report().quiet_removals.is_empty());

    tick_for_test(&world.orch, root, LINES, first + 6 * HOUR_MS, || {
        Some(ABOVE)
    })
    .await;
    assert!(!world.exists("lab"));
    assert_eq!(world.orch.host_scratch.report().quiet_reclaimed.count, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_a_thread_removes_its_residences_and_closes_its_scratch() {
    let world = world().await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let session = format!("session-{suffix}");
    let held = format!("held-{suffix}");
    world
        .orch
        .db
        .local
        .execute_script(format!(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('thread-{suffix}', 'p', 'closing-{suffix}', 'active', 'none', 1, 1);
             INSERT INTO jobs(id, project_id, thread_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('{session}', 'p', 'thread-{suffix}', 'Thread', 'idle', 'thread', 1, 1),
                      ('{held}', 'p', 'thread-{suffix}', 'Task', 'running', 'task', 1, 1);"
        ))
        .await
        .unwrap();
    let uri = format!("cairn://p/nsc/t/closing-{suffix}");
    let session_dir = cairn_core::scratch::ensure_job_scratch_dir(&session, Some(&uri));
    let held_dir =
        cairn_core::scratch::ensure_job_scratch_dir(&held, Some(&format!("{uri}/task/task")));
    let scratch = world
        .scratch(&session, &uri, None, Some(&format!("thread-{suffix}")))
        .await;
    world.hold("run-held", &held);

    cairn_core::threads::crud::update_with_lifecycle(
        &world.orch,
        &world.orch.db.local,
        cairn_db::models::UpdateThread {
            id: format!("thread-{suffix}"),
            name: None,
            jurisdiction: None,
            definition: None,
            status: Some(cairn_db::models::ThreadStatus::Closed),
            model: None,
        },
        cairn_core::threads::crud::ThreadEditor::Agent,
    )
    .await
    .unwrap();

    assert!(!session_dir.exists(), "{}", session_dir.display());
    assert!(held_dir.exists(), "a live process's residence waits for it");
    assert!(world.closed(&scratch).await);
    assert_eq!(world.replicas(&scratch).await, 1);
    cairn_core::scratch::remove_job_scratch_dir(&held);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resolving_an_issue_removes_its_residences_and_marks_its_replicas() {
    let world = world().await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let job = format!("job-{suffix}");
    world
        .orch
        .db
        .local
        .execute_script(format!(
            "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('issue-{suffix}', 'p', 3, 'Resolving', 'merged', 'none', 1, 1);
             INSERT INTO jobs(id, project_id, issue_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('{job}', 'p', 'issue-{suffix}', 'builder', 'complete', 'builder', 1, 1);"
        ))
        .await
        .unwrap();
    let uri = format!("cairn://p/nsc-{suffix}/3/1/builder");
    let residence = cairn_core::scratch::ensure_job_scratch_dir(&job, Some(&uri));
    std::fs::write(residence.join("notes.md"), b"x").unwrap();
    let scratch = world
        .scratch(&job, &uri, Some(&format!("issue-{suffix}")), None)
        .await;

    let issue = format!("issue-{suffix}");
    let enrolled = issue.clone();
    world
        .orch
        .db
        .local
        .write(move |conn| {
            let issue = enrolled.clone();
            Box::pin(async move {
                cairn_core::execution::resolution_cleanups::record_issue(
                    conn,
                    &issue,
                    cairn_core::transitions::Resolution::Merged,
                )
                .await
            })
        })
        .await
        .unwrap();
    let token =
        cairn_core::execution::resolution_cleanups::issue_enrolment(&world.orch.db.local, &issue)
            .await
            .unwrap()
            .unwrap();
    cairn_core::execution::resolution_cleanups::mark_resources_settled(
        &world.orch.db.local,
        &issue,
        &token,
    )
    .await
    .unwrap();
    cairn_core::execution::resolution_cleanups::mark_tail_settled(&world.orch.db.local, &issue, 0)
        .await
        .unwrap();
    cairn_core::execution::teardown::cleanup_issue_jobs(
        &world.orch,
        cairn_core::execution::teardown::TeardownScope::Issue {
            issue_id: issue,
            generation: 0,
        },
        cairn_core::execution::teardown::TeardownReason::Merged,
    )
    .await
    .unwrap();

    assert!(!residence.exists(), "{}", residence.display());
    assert!(world.closed(&scratch).await);
    assert_eq!(world.replicas(&scratch).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_antigravity_launch_folder_goes_with_its_job() {
    let world = world().await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let [live, ended, held, missing, torn] =
        ["live", "ended", "held", "missing", "torn"].map(|name| format!("{name}-{suffix}"));
    world
        .orch
        .db
        .local
        .execute_script(format!(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('open-{suffix}', 'p', 'open-{suffix}', 'active', 'none', 1, 1),
                      ('closed-{suffix}', 'p', 'closed-{suffix}', 'closed', 'none', 1, 1);
             INSERT INTO jobs(id, project_id, thread_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('{live}', 'p', 'open-{suffix}', 'Thread', 'idle', 'live', 1, 1),
                      ('{ended}', 'p', 'closed-{suffix}', 'Thread', 'idle', 'ended', 1, 1),
                      ('{held}', 'p', 'closed-{suffix}', 'Task', 'running', 'held', 1, 1);"
        ))
        .await
        .unwrap();
    let root = world.temp.path().join("agy-sessions");
    let [live, ended, held_folder, missing] = [&live, &ended, &held, &missing].map(|job| {
        let folder = root.join(encode_component(job));
        std::fs::create_dir_all(folder.join(".agents")).unwrap();
        folder
    });
    world.hold("run-held", &held);

    remove_ended_agy_sessions(&world.orch, &root).await;

    assert!(live.exists());
    assert!(held_folder.exists(), "a live process keeps its folder");
    assert!(!ended.exists());
    assert!(!missing.exists());

    world.release("run-held");
    remove_ended_agy_sessions(&world.orch, &root).await;
    assert!(!held_folder.exists(), "the folder goes once it stops");

    let folder = launch_folder(&torn);
    assert!(cairn_core::scratch::remove_job_scratch_dir(&torn));
    assert!(!folder.exists());
}

fn check_logs(world: &World, job: &str) -> PathBuf {
    let dir = cairn_core::execution::checks_turn_end::turn_end_log_dir(&world.orch, job);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("rust-tests.log"), b"output").unwrap();
    dir
}

async fn resolve_done_issue(world: &World, status: &str, at_unix_ms: u64) {
    world
        .orch
        .db
        .local
        .execute_script(format!(
            "UPDATE issues SET status = '{status}', {status}_at = {} WHERE id = 'done-issue';",
            at_unix_ms / 1_000
        ))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_logs_go_a_week_after_their_owner_ended_and_stay_while_it_is_open() {
    let world = world().await;
    world
        .orch
        .db
        .local
        .execute(
            "UPDATE jobs SET status = 'complete' WHERE id = 'live-job'",
            (),
        )
        .await
        .unwrap();
    let [open_issue, open_thread] = ["live-job", "open-session"].map(|job| check_logs(&world, job));
    let ended =
        ["done-job", "done-task", "closed-session", "gone-job"].map(|job| check_logs(&world, job));
    let stray = ended[0].parent().unwrap().join(".DS_Store");
    std::fs::write(&stray, b"x").unwrap();

    let early = remove_ended_check_logs(&world.orch, now() + 6 * DAY_MS).await;
    assert_eq!(early, Pass::default());
    assert!(ended.iter().all(|dir| dir.exists()), "written this week");

    let pass = remove_ended_check_logs(&world.orch, now() + 8 * DAY_MS).await;
    assert_eq!(
        pass,
        Pass {
            removed: 4,
            removed_bytes: 24,
            failed: 0
        }
    );
    assert!(ended.iter().all(|dir| !dir.exists()));
    assert!(
        open_issue.join("rust-tests.log").exists(),
        "a complete job on an open issue can still be resumed"
    );
    assert!(open_thread.exists());
    assert!(stray.exists(), "only job directories are judged");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_logs_outlast_a_recent_resolution_however_old_they_are() {
    let world = world().await;
    let at = now() + 30 * DAY_MS;
    // WHY: earlier resolutions stay recorded, as they do when a resolved issue moves to another.
    for status in ["merged", "closed", "done"] {
        let logs = check_logs(&world, "done-job");
        resolve_done_issue(&world, status, at - 6 * DAY_MS).await;
        remove_ended_check_logs(&world.orch, at).await;
        assert!(logs.exists(), "{status} six days ago");
        resolve_done_issue(&world, status, at - 8 * DAY_MS).await;
        remove_ended_check_logs(&world.orch, at).await;
        assert!(!logs.exists(), "{status} eight days ago");
    }

    let logs = check_logs(&world, "done-job");
    world
        .orch
        .db
        .local
        .execute(
            "UPDATE issues SET done_at = NULL WHERE id = 'done-issue'",
            (),
        )
        .await
        .unwrap();
    remove_ended_check_logs(&world.orch, at).await;
    assert!(logs.exists(), "when it was done is not recorded");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_logs_written_after_their_job_was_judged_are_kept() {
    let world = world().await;
    let logs = check_logs(&world, "done-job");
    let root = logs.parent().unwrap().to_path_buf();
    let judged_at = now() + 1;
    std::thread::sleep(std::time::Duration::from_millis(20));
    std::fs::write(logs.join("rust-tests.log"), b"a resumed wave").unwrap();

    let kept = remove_quiet_logs(&world.orch, &root, "done-job", &logs, judged_at).unwrap();
    assert_eq!(kept, None);
    assert_eq!(
        std::fs::read(logs.join("rust-tests.log")).unwrap(),
        b"a resumed wave"
    );

    let removed =
        remove_quiet_logs(&world.orch, &root, "done-job", &logs, now() + HOUR_MS).unwrap();
    assert_eq!(removed, Some(14));
    assert!(!logs.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_logs_wait_for_a_live_process_and_a_wave_in_flight() {
    let world = world().await;
    let [held, checking] = ["closed-held", "done-job"].map(|job| check_logs(&world, job));
    let at = now() + 8 * DAY_MS;
    world.hold("run-held", "closed-held");
    let Ok(slot) = world.orch.try_begin_turn_end_checks("done-job", "attempt") else {
        panic!("no wave holds the slot yet");
    };

    remove_ended_check_logs(&world.orch, at).await;
    assert!(held.exists() && checking.exists());

    world.release("run-held");
    drop(slot);
    assert!(!world.orch.turn_end_checks_in_flight("done-job"));
    remove_ended_check_logs(&world.orch, at).await;
    assert!(!held.exists() && !checking.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_logs_stay_when_their_owner_cannot_be_read() {
    let world = world().await;
    let logs = check_logs(&world, "done-job");
    world
        .orch
        .db
        .local
        .execute_script("ALTER TABLE jobs RENAME TO jobs_unreadable;")
        .await
        .unwrap();

    let pass = remove_ended_check_logs(&world.orch, now() + 8 * DAY_MS).await;

    assert_eq!(pass, Pass::default());
    assert!(logs.exists());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_logs_that_cannot_be_removed_stop_nothing_else_and_are_retried() {
    use std::os::unix::fs::PermissionsExt;
    let world = world().await;
    let jobs = ["done-job", "done-task", "closed-session"];
    let dirs = jobs.map(|job| check_logs(&world, job));
    let root = dirs[0].parent().unwrap().to_path_buf();
    let stuck = dirs[1].join("stuck");
    std::fs::create_dir_all(stuck.join("inner")).unwrap();
    std::fs::set_permissions(&stuck, std::fs::Permissions::from_mode(0o555)).unwrap();
    let interrupted = root.join(format!("{RECLAIMING_PREFIX}interrupted"));
    std::fs::create_dir_all(interrupted.join("inner")).unwrap();
    let at = now() + 8 * DAY_MS;

    let first = remove_ended_check_logs(&world.orch, at).await;

    assert_eq!((first.removed, first.failed), (2, 1));
    assert!(!dirs[0].exists() && !dirs[2].exists());
    assert!(!interrupted.exists(), "an interrupted removal is finished");
    let left: Vec<PathBuf> = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(left.len(), 1, "{left:?}");

    std::fs::set_permissions(
        left[0].join("stuck"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    let second = remove_ended_check_logs(&world.orch, at).await;
    assert_eq!(second.failed, 0);
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
}

fn launch_folder(job: &str) -> PathBuf {
    let folder = cairn_core::scratch::agy_session_dir(job);
    std::fs::create_dir_all(folder.join(".agents")).unwrap();
    folder
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_a_project_keeps_the_launch_folder_of_a_process_that_would_not_stop() {
    use cairn_core::internal::agent_process::process::ProcessAdmissionClaim;
    let world = world().await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let [project, stuck, idle, run] =
        ["project", "stuck", "idle", "run"].map(|name| format!("{name}-{suffix}"));
    world
        .orch
        .db
        .local
        .execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('{project}', 'default', 'Deleted', 'del', '/tmp/del', 1, 1);
             INSERT INTO jobs(id, project_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('{stuck}', '{project}', 'builder', 'running', 'stuck', 1, 1),
                      ('{idle}', '{project}', 'builder', 'complete', 'idle', 1, 1);
             INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
               VALUES ('{run}', '{stuck}', '{project}', 'live', 1, 1);
             INSERT INTO runtime_admission_requests(request_id, workspace_key, resource_lane, launch_key, claim_json, priority, enqueue_seq, state, lease_owner, lease_generation, lease_expires_at, created_at, updated_at)
               VALUES ('request-{suffix}', 'private-runtime', 'agy', 'ordinary:{run}', '{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}', 0, 1, 'active', 'owner', 7, 9999999999, 1, 1);"
        ))
        .await
        .unwrap();
    world
        .orch
        .db
        .local
        .execute_batch(
            "CREATE TRIGGER refuse_releases BEFORE UPDATE ON runtime_admission_requests
             WHEN NEW.state = 'released'
             BEGIN SELECT RAISE(ABORT, 'no releases'); END",
        )
        .await
        .unwrap();
    world.orch.process_state.prepare_admission_claim(
        run.clone(),
        ProcessAdmissionClaim {
            request_id: format!("request-{suffix}"),
            workspace_key: "private-runtime".into(),
            launch_key: format!("ordinary:{run}"),
            owner: "owner".into(),
            generation: 7,
        },
    );
    world
        .orch
        .process_state
        .register_process(run.clone(), RunHandle::test_handle(None, Some(&stuck)))
        .unwrap();
    let [stuck_folder, idle_folder] = [&stuck, &idle].map(|job| launch_folder(job));

    cairn_core::execution::teardown::cleanup_project_jobs(&world.orch, &project)
        .await
        .unwrap();

    assert!(
        world.orch.process_state.live_job_ids().contains(&stuck),
        "the stop failed, so the process is still there"
    );
    assert!(stuck_folder.exists());
    assert!(!idle_folder.exists());
    cairn_core::scratch::remove_job_scratch_dir(&stuck);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_an_issue_keeps_the_launch_folder_of_a_live_process() {
    let world = world().await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let [issue, live, idle] = ["issue", "live", "idle"].map(|name| format!("{name}-{suffix}"));
    world
        .orch
        .db
        .local
        .execute_script(format!(
            "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('{issue}', 'p', 9, 'Deleted', 'active', 'none', 1, 1);
             INSERT INTO jobs(id, project_id, issue_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('{live}', 'p', '{issue}', 'builder', 'running', 'live', 1, 1),
                      ('{idle}', 'p', '{issue}', 'builder', 'complete', 'idle', 1, 1);"
        ))
        .await
        .unwrap();
    world.hold("run-live", &live);
    let [live_folder, idle_folder] = [&live, &idle].map(|job| launch_folder(job));
    let delete = || {
        cairn_core::execution::teardown::cleanup_issue_jobs(
            &world.orch,
            cairn_core::execution::teardown::TeardownScope::DeletedIssue(issue.clone()),
            cairn_core::execution::teardown::TeardownReason::Discarded,
        )
    };

    delete().await.unwrap();
    assert!(live_folder.exists());
    assert!(!idle_folder.exists());

    world.release("run-live");
    delete().await.unwrap();
    assert!(!live_folder.exists());
}
