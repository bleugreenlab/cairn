//! Portable node scratch acceptance that reaches the resource surface: a
//! terminal held through `write`, and a batch cancelled at its own address
//! (cairn/5253, cairn/5784, cairn/7097). The machines and node they run on are
//! cairn-core's `node_scratch_acceptance_fixtures`.

use crate::common;
use crate::node_scratch_acceptance_fixtures::*;

use std::sync::Arc;
use std::time::Duration;

use cairn_core::internal::mcp::handlers::write::handle_write;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::storage::LocalDb;
use cairn_db::storage::RowExt;
use serde_json::json;

/// The guess half (tenet 1395): a batch a holder's affinity sends to the
/// runner's machine founds its home under nothing, because a guess is not a
/// declaration, while the batch itself still goes where the guess said.
#[tokio::test(flavor = "multi_thread")]
async fn a_scratch_affinity_guess_places_the_batch_and_never_selects_its_home() {
    // The held terminal and the batch both spawn wrapped in a Seatbelt profile,
    // which a process that cannot nest one sees refused at `sandbox_apply`.
    if common::skip_if_fenced(
        "a_scratch_affinity_guess_places_the_batch_and_never_selects_its_home",
    ) || cairn_sandbox::skip_without_nested_sandbox(
        "a_scratch_affinity_guess_places_the_batch_and_never_selects_its_home",
    ) {
        return;
    }
    let node = node().await;
    node.attach_colocated().await;
    let task = node.add_task("side").await;
    node.start_terminal_of(
        &task,
        &format!("{OWNER}/task/side"),
        "held",
        Some("local"),
        "sleep 120",
    )
    .await;

    // Capture the home acquisition too: the batch's eventual pin can hide
    // the room hold that originally sent its home elsewhere.
    let candidates = node.orch().fleet.capture_placement_candidates_for_test();
    let guessed = node.shell("r-1", None, "echo \"tmp=$TMPDIR\"").await;
    assert!(
        guessed.starts_with("Ran on **local**"),
        "placement candidates: {:#?}\n\n{guessed}",
        candidates.lock().unwrap()
    );
    assert_eq!(
        node.home_acquisition_of("job-1").selector,
        None,
        "the home was acquired under no selector"
    );
}

// ── Cancelling a batch around its publication ──────────────────────────────

/// One `run_batch_detached` row, as the branch's hold reads it.
#[derive(Debug)]
struct DetachedRow {
    request_id: String,
    state: String,
    verdict: Option<String>,
    commit_id: Option<String>,
}

async fn detached_rows(db: &LocalDb) -> Vec<DetachedRow> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT request_id, state, verdict, commit_id, reason FROM run_batch_detached ORDER BY created_ms, rowid",
                    (),
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(DetachedRow {
                    request_id: row.text(0)?,
                    state: row.text(1)?,
                    verdict: row.opt_text(2)?,
                    commit_id: row.opt_text(3)?,
                });
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}

/// The first detached row matching `ready`, waiting up to a minute for one.
async fn detached_row(
    node: &Node,
    what: &str,
    ready: impl Fn(&DetachedRow) -> bool,
) -> DetachedRow {
    for _ in 0..1_200 {
        if let Some(row) = detached_rows(&node.machines.db)
            .await
            .into_iter()
            .find(|row| ready(row))
        {
            return row;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "timed out waiting for {what}: {:?}",
        detached_rows(&node.machines.db).await
    );
}

/// Cancel a batch at its own address, as its node does.
async fn cancel_batch(node: &Node, request_id: &str) -> String {
    handle_write(
        node.orch(),
        &McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: String::new(),
            run_id: Some(OWNER_RUN.to_string()),
            tool: "write".to_string(),
            payload: json!({ "changes": [{
                "target": format!("{OWNER}/batches/{request_id}"),
                "mode": "patch",
                "payload": { "action": "cancel" }
            }]}),
            tool_use_id: None,
            origin: None,
        },
    )
    .await
}

/// A committing batch on [`MACHINE_A`] whose call is dropped once `reached`
/// says the batch got where the test wants it, so it runs on detached, as
/// the batch in cairn/7097's specimen did. Returns its detached row.
async fn detach_once<F: std::future::Future<Output = ()>>(
    node: &Arc<Node>,
    command: String,
    reached: F,
) -> DetachedRow {
    let mut call = cairn_common::task::spawn({
        let node = node.clone();
        async move {
            node.run(
                OWNER_RUN,
                json!({
                    "commands": [{ "command": command }],
                    "commit_msg": "cancellation acceptance",
                    "executor": { "name": MACHINE_A },
                }),
            )
            .await
        }
    });
    tokio::select! {
        biased;
        reply = &mut call => {
            panic!("the batch answered before reaching its cancellation point: {reply:?}");
        }
        () = reached => {}
    }
    assert!(
        !call.is_finished(),
        "the batch answered before it was cancelled"
    );
    call.abort();
    let _ = call.await;
    detached_row(node, "the dropped call's batch to detach", |row| {
        row.state == "running"
    })
    .await
}

/// A cancel stops a batch whose command is still running and never one whose
/// result is already on its way to the runner (cairn/7097).
///
/// Everything runs for real on an isolated machine: the command, the seal of
/// its tree into a delta, the managed-object upload over HTTP, the runner's
/// cancel at the batch's own address, and publication onto the node's branch.
/// The one seam is the runner's delta route in this suite's object server,
/// which holds an upload that has reached it ([`DeltaGate`]) and then judges it
/// by the authority that stands once the cancel has happened.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_stops_a_running_batch_but_not_one_already_uploading_its_result() {
    if common::skip_if_fenced(
        "a_cancel_stops_a_running_batch_but_not_one_already_uploading_its_result",
    ) || cairn_sandbox::skip_without_nested_sandbox(
        "a_cancel_stops_a_running_batch_but_not_one_already_uploading_its_result",
    ) {
        return;
    }
    let marks_home = tempfile::tempdir().unwrap();
    let marks = marks_home.path();
    // Setup commands are always fenced, and their one temp grant is the cell's
    // own scratch: the command announces itself there, and the test finds it
    // under the machine's home. The release file only has to be read.
    let setup_released = marks.join("setup-released");
    let setup_started = format!("cairn-setup-started-{}", std::process::id());
    let config = format!(
        "setupCommands:\n  - 'if test ! -f \"{0}\"; then touch \"$TMPDIR/{1}\"; sleep 600; fi'\n",
        setup_released.display(),
        setup_started,
    );
    let node = Arc::new(node_with(Some(&config)).await);

    // The setup gate holds only this first occupancy, so the same fixture
    // exercises cancellation before an item and during one, then publication.
    let item_started = marks.join("prepared-item-started");
    let machines = node.machines.temp.path().to_path_buf();
    let preparing = detach_once(&node, format!("touch {}", item_started.display()), async {
        eventually("the setup command to start", || {
            holds_file_named(&machines, &setup_started)
        })
        .await;
    })
    .await;
    let cancel_started = std::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(20),
        cancel_batch(&node, &preparing.request_id),
    )
    .await
    .expect("cancellation must not wait out the setup command");
    let preparation_rows = detached_rows(&node.machines.db).await;
    let cancelled_preparation = preparation_rows
        .iter()
        .find(|row| row.request_id == preparing.request_id)
        .expect("the detached preparation retains its result");
    assert_eq!(cancelled_preparation.state, "settled");
    assert_eq!(
        cancelled_preparation.verdict.as_deref(),
        Some("it was cancelled")
    );
    assert_eq!(cancelled_preparation.commit_id, None);
    eprintln!(
        "setup cancellation settled and released its branch in {:?}",
        cancel_started.elapsed(),
    );
    assert!(
        !item_started.exists(),
        "a cancelled setup never launches its item"
    );
    assert!(
        preparation_rows
            .iter()
            .all(|row| row.state != "running" && row.state != "parked"),
        "preparation cancellation released the branch before answering",
    );
    std::fs::write(&setup_released, "").unwrap();

    // Mid-command: the cancel kills the command, and nothing it wrote is sealed
    // or uploaded.
    let started = marks.join("started");
    let running = detach_once(
        &node,
        format!(
            "printf partial > partial.txt && touch {} && sleep 600",
            started.display()
        ),
        async {
            for _ in 0..2_400 {
                if started.is_file() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("the command never started");
        },
    )
    .await;
    cancel_batch(&node, &running.request_id).await;
    let cancelled = detached_row(&node, "the cancelled batch to settle", |row| {
        row.request_id == running.request_id && row.state == "settled"
    })
    .await;
    assert_eq!(cancelled.commit_id, None, "{cancelled:?}");
    assert_eq!(
        node.machines.delta.arrived(),
        None,
        "a batch cancelled mid-command uploads nothing"
    );

    // Mid-upload: the cancel is recorded and the result lands anyway.
    node.machines.delta.close();
    let gate = node.machines.delta.clone();
    let uploading = detach_once(
        &node,
        "printf 'published\\n' > published.txt".to_string(),
        async move {
            gate.reached().await;
        },
    )
    .await;
    let upload = node.machines.delta.arrived().expect("the upload is held");
    assert_eq!(upload.request_id, uploading.request_id);
    cancel_batch(&node, &uploading.request_id).await;
    assert!(
        node.orch()
            .object_plane
            .authorizes(&upload, &node.machines.base),
        "a cancel after the upload began leaves its grant standing"
    );
    node.machines.delta.open();
    let landed = detached_row(&node, "the uploading batch to settle", |row| {
        row.request_id == uploading.request_id && row.state == "settled"
    })
    .await;
    let commit = landed
        .commit_id
        .clone()
        .unwrap_or_else(|| panic!("its commit stands: {landed:?}"));
    let repository = &node.machines.repository;
    assert_eq!(
        git(repository, &["rev-parse", &format!("refs/heads/{BRANCH}")]),
        commit
    );
    assert_eq!(
        git(repository, &["rev-parse", &format!("{commit}^")]),
        node.machines.base,
        "the cancelled batch published nothing before it"
    );
    assert_eq!(
        git(repository, &["show", &format!("{commit}:published.txt")]),
        "published"
    );
    assert!(
        git(repository, &["ls-tree", "--name-only", &commit])
            .lines()
            .all(|path| path != "partial.txt"),
        "nothing the killed command wrote was sealed"
    );
    assert!(
        detached_rows(&node.machines.db)
            .await
            .iter()
            .all(|row| row.state != "running" && row.state != "parked"),
        "settlement released the branch"
    );
}
