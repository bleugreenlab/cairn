use super::*;
use cairn_core_base::browsers::{BrowserNavEvent, NavPhase};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::RealGitClient;
use cairn_core_base::storage::SearchIndex;
use std::process::Command;

/// A 1x1 PNG, as the desktop's snapshot would answer.
const PNG_B64: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

const QUICK: CaptureBudgets = CaptureBudgets {
    open_ack: Duration::from_secs(2),
    load: Duration::from_secs(2),
    settle: Duration::from_millis(1),
    capture: Duration::from_secs(2),
};

fn route(path: &str, label: &str) -> Route {
    Route {
        path: path.into(),
        label: label.into(),
    }
}

fn git(repo: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

/// Write `path` and commit it; returns the new head.
fn commit(repo: &Path, path: &str, body: &str) -> String {
    let file = repo.join(path);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(file, body).unwrap();
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", path]);
    git(repo, &["rev-parse", "HEAD"])
}

fn repo() -> tempfile::TempDir {
    let repo = tempfile::tempdir().unwrap();
    git(repo.path(), &["init", "-q", "-b", "main"]);
    commit(repo.path(), "src/App.tsx", "export default 1;\n");
    commit(
        repo.path(),
        "packages/ui/src/Button.tsx",
        "export const b = 1;\n",
    );
    commit(repo.path(), "src-tauri/Cargo.toml", "[workspace]\n");
    repo
}

fn orchestrator(
    db: LocalDb,
    browser: Option<BrowserCommandTx>,
) -> (Orchestrator, tempfile::TempDir) {
    let config = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(config.path().join("search-index.db")).unwrap();
    let db_state = Arc::new(DbState::new(Arc::new(db), Arc::new(index)));
    let services = Arc::new(TestServicesBuilder::new().with_git(RealGitClient).build());
    let orch = Orchestrator::builder(
        db_state,
        services,
        config.path().to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .browser_command_tx(browser)
    .build();
    (orch, config)
}

/// Stand in for the desktop: an `OpenForRead` is acked and its page loads at
/// once, a `Capture` answers with a PNG, and every `Close` is noted.
fn fake_desktop(
    orch: &Orchestrator,
    mut commands: tokio::sync::mpsc::UnboundedReceiver<BrowserCommand>,
) -> Arc<StdMutex<(Vec<String>, Vec<String>)>> {
    let seen = Arc::new(StdMutex::new((Vec::new(), Vec::new())));
    let (responses, nav, noted) = (
        orch.browser_bridge_responses.clone(),
        orch.browser_nav_events.clone(),
        seen.clone(),
    );
    cairn_common::task::spawn(async move {
        while let Some(command) = commands.recv().await {
            match command {
                BrowserCommand::OpenForRead {
                    id,
                    url,
                    request_id,
                    ..
                } => {
                    let url = url.unwrap_or_default();
                    noted.lock().unwrap().0.push(url.clone());
                    let _ = responses.send((request_id, "{}".into()));
                    let _ = nav.send(BrowserNavEvent {
                        browser_id: id,
                        url,
                        phase: NavPhase::Finished,
                    });
                }
                BrowserCommand::Capture { request_id, .. } => {
                    let reply = serde_json::json!({ "ok": true, "dataB64": PNG_B64 });
                    let _ = responses.send((request_id, reply.to_string()));
                }
                BrowserCommand::Close { id, .. } => noted.lock().unwrap().1.push(id),
                _ => {}
            }
        }
    });
    seen
}

async fn project(db: &LocalDb, repo: &Path) {
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at) \
         VALUES ('proj-1', 'default', 'Project', 'proj', ?1, 'main', 1, 1)",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
}

fn ready(commit: &str) -> store::PreviewRecord {
    store::PreviewRecord {
        id: "preview-1".into(),
        project_id: "proj-1".into(),
        branch: "agent/ui".into(),
        issue_id: None,
        job_id: None,
        commit_id: Some(commit.into()),
        runner_kind: "shared".into(),
        runner_commit: None,
        backend_key: None,
        state: "ready".into(),
        failure_attribution: None,
        failure: None,
        routes: vec![route("/", "home"), route("p/proj/i/1", "issue")],
        vite_port: Some(47_101),
        runner_port: None,
        url: Some("http://localhost:47101".into()),
        seed_built_at: None,
        started_at: 1,
        ready_at: Some(2),
        stopped_at: None,
        stop_reason: None,
        touched_at: 2,
    }
}

#[test]
fn capture_runs_first_is_skipped_at_an_unchanged_hash_and_reruns_when_it_changes() {
    assert!(needs_capture(None, "a"), "nothing captured yet");
    assert!(!needs_capture(Some("a"), "a"), "the hash is unchanged");
    assert!(needs_capture(Some("a"), "b"), "the hash changed");
}

/// The hash covers `src/` and `packages/ui/` and nothing else, so a backend
/// commit neither retakes the screenshots nor invalidates them.
#[test]
fn the_ui_tree_hash_moves_with_the_frontend_only() {
    let repo = repo();
    let store = cairn_core_base::storage::ObjectStore::new(repo.path(), None).unwrap();
    let hash = |commit: &str| select::ui_tree_hash(&store, commit).unwrap();
    let base = git(repo.path(), &["rev-parse", "HEAD"]);
    let backend = commit(repo.path(), "src-tauri/lib.rs", "fn main() {}\n");
    assert_eq!(hash(&base), hash(&backend), "only src-tauri/ changed");
    let ui = commit(repo.path(), "src/App.tsx", "export default 2;\n");
    assert_ne!(hash(&backend), hash(&ui), "src/ changed");
    let package = commit(
        repo.path(),
        "packages/ui/src/Button.tsx",
        "export const b = 2;\n",
    );
    assert_ne!(hash(&ui), hash(&package), "packages/ui/ changed");
    assert_ne!(
        select::backend_tree_key(&store, &ui).unwrap(),
        hash(&ui),
        "the backend key is over other paths"
    );
}

/// A branch keeps one pass: recording at hash B after A leaves B's set, in
/// route order, and a route added since the last pass is not yet captured.
#[tokio::test]
async fn the_latest_pass_is_the_branch_s_captures() {
    let db = cairn_core_base::storage::migrated_test_db("preview-captures.db").await;
    project(&db, Path::new("/repo")).await;
    let routes = vec![route("/", "home"), route("/p/proj/i/1", "issue")];
    let pass = |hash: &str, at: u64| CapturePass {
        project_id: "proj-1".into(),
        branch: "agent/ui".into(),
        issue_id: None,
        commit_id: Some(format!("commit-{hash}")),
        ui_tree_hash: hash.into(),
        images: routes
            .iter()
            .enumerate()
            .map(|(n, route)| (route.clone(), format!("cairn://p/proj/images/{hash}{n}")))
            .collect(),
        captured_at: at,
    };
    assert!(list_captures(&db, "proj-1", "agent/ui")
        .await
        .unwrap()
        .is_empty());
    record_pass(&db, &pass("a", 10)).await.unwrap();
    record_pass(&db, &pass("b", 20)).await.unwrap();

    let captures = list_captures(&db, "proj-1", "agent/ui").await.unwrap();
    assert_eq!(
        captures,
        vec![
            RouteCapture {
                route_path: "/".into(),
                route_label: "home".into(),
                image_uri: "cairn://p/proj/images/b0".into(),
                ui_tree_hash: "b".into(),
                commit_id: Some("commit-b".into()),
                captured_at: 20,
            },
            RouteCapture {
                route_path: "/p/proj/i/1".into(),
                route_label: "issue".into(),
                image_uri: "cairn://p/proj/images/b1".into(),
                ui_tree_hash: "b".into(),
                commit_id: Some("commit-b".into()),
                captured_at: 20,
            },
        ]
    );
    let rows: i64 = db
        .query_opt("SELECT COUNT(*) FROM preview_captures", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows, 2, "the earlier pass is replaced");
    assert_eq!(
        last_captured_hash(&db, "proj-1", "agent/ui", &routes)
            .await
            .unwrap()
            .as_deref(),
        Some("b")
    );
    let mut renamed = routes.clone();
    renamed[0].label = "Changed home".into();
    assert_eq!(
        last_captured_hash(&db, "proj-1", "agent/ui", &renamed)
            .await
            .unwrap(),
        None,
        "a renamed route must be recaptured to satisfy the landing predicate"
    );
    let mut more = routes.clone();
    more.push(route("/settings", "settings"));
    assert_eq!(
        last_captured_hash(&db, "proj-1", "agent/ui", &more)
            .await
            .unwrap(),
        None
    );
    assert!(list_captures(&db, "proj-1", "agent/other")
        .await
        .unwrap()
        .is_empty());
}

/// The ready hook's own decision: the first ready captures every route in a
/// hidden webview it closes, a second at the same head or at a backend-only
/// commit is skipped, and a frontend commit captures again.
#[tokio::test]
async fn the_ready_hook_captures_once_per_ui_tree_hash() {
    let repo = repo();
    let db = cairn_core_base::storage::migrated_test_db("preview-capture-hook.db").await;
    project(&db, repo.path()).await;
    let (tx, commands) = tokio::sync::mpsc::unbounded_channel();
    let (orch, _config) = orchestrator(db, Some(tx));
    let desktop = fake_desktop(&orch, commands);
    let local = orch.db.local.clone();

    let first = git(repo.path(), &["rev-parse", "HEAD"]);
    store::save(&local, &ready(&first)).await.unwrap();
    let CaptureOutcome::Captured {
        ui_tree_hash,
        images,
    } = capture_if_needed(&orch, "preview-1", QUICK).await
    else {
        panic!("the first ready captures");
    };
    assert_eq!(images.len(), 2);
    assert!(
        images
            .iter()
            .all(|uri| uri.starts_with("cairn://p/proj/images/")),
        "{images:?}"
    );
    // The last Close is sent as the pass returns; let the desktop drain it.
    for _ in 0..100 {
        if desktop.lock().unwrap().1.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    {
        let (opened, closed) = &*desktop.lock().unwrap();
        assert_eq!(
            opened,
            &vec![
                "http://localhost:47101/".to_string(),
                "http://localhost:47101/p/proj/i/1".to_string()
            ]
        );
        assert_eq!(closed.len(), 2, "every capture webview is closed");
    }
    let captures = list_captures(&local, "proj-1", "agent/ui").await.unwrap();
    assert_eq!(captures.len(), 2);
    assert!(captures
        .iter()
        .all(|capture| capture.ui_tree_hash == ui_tree_hash
            && capture.commit_id.as_deref() == Some(first.as_str())));

    assert_eq!(
        capture_if_needed(&orch, "preview-1", QUICK).await,
        CaptureOutcome::Skipped {
            ui_tree_hash: ui_tree_hash.clone()
        }
    );
    let backend = commit(repo.path(), "src-tauri/lib.rs", "fn main() {}\n");
    store::save(&local, &ready(&backend)).await.unwrap();
    assert_eq!(
        capture_if_needed(&orch, "preview-1", QUICK).await,
        CaptureOutcome::Skipped {
            ui_tree_hash: ui_tree_hash.clone()
        }
    );
    assert_eq!(desktop.lock().unwrap().0.len(), 2, "no webview was opened");

    let ui = commit(repo.path(), "src/App.tsx", "export default 2;\n");
    store::save(&local, &ready(&ui)).await.unwrap();
    let CaptureOutcome::Captured {
        ui_tree_hash: changed,
        ..
    } = capture_if_needed(&orch, "preview-1", QUICK).await
    else {
        panic!("a frontend change captures again");
    };
    assert_ne!(changed, ui_tree_hash);
    let captures = list_captures(&local, "proj-1", "agent/ui").await.unwrap();
    assert!(captures
        .iter()
        .all(|capture| capture.ui_tree_hash == changed));
}

/// A runner with no webview layer records nothing, so a later ready retries,
/// and says why in words that name Cairn.
#[tokio::test]
async fn a_headless_runner_records_nothing() {
    let repo = repo();
    let db = cairn_core_base::storage::migrated_test_db("preview-capture-headless.db").await;
    project(&db, repo.path()).await;
    let (mut orch, _config) = orchestrator(db, None);
    let head = git(repo.path(), &["rev-parse", "HEAD"]);
    use crate::previews::lifecycle::{FailureSection, PreviewFailure};

    let mut prior = ready(&head);
    prior.failure = Some(PreviewFailure {
        summary: "Prior failure".into(),
        sections: vec![FailureSection {
            header: "preview log".into(),
            body: "first line\nlast line".into(),
        }],
    });
    store::save(&orch.db.local, &prior).await.unwrap();
    let loaded = store::load_by_id(&orch.db.local, &prior.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded.failure, prior.failure);

    let CaptureOutcome::Failed(reason) = capture_if_needed(&orch, "preview-1", QUICK).await else {
        panic!("a headless runner cannot capture");
    };
    assert!(reason.contains("headless"), "{reason}");
    let record = store::load_by_id(&orch.db.local, "preview-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        record.failure,
        Some(PreviewFailure {
            summary: reason.clone(),
            sections: Vec::new()
        })
    );
    assert_eq!(
        record.state, "ready",
        "capture failure does not stop the app"
    );
    assert_eq!(
        store::current_cairn_unavailable(&orch.db.local, &record)
            .await
            .unwrap(),
        Some(reason),
    );
    assert_eq!(
        store::event_kinds(&orch.db.local, "proj-1", "agent/ui")
            .await
            .unwrap(),
        vec!["cairn_unavailable"],
    );
    store::clear_capture_failure(&orch.db.local, &record)
        .await
        .unwrap();
    let recovered = store::load_by_id(&orch.db.local, "preview-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.failure, None);
    assert!(store::current_cairn_unavailable(&orch.db.local, &recovered)
        .await
        .unwrap()
        .is_none());
    // A late result for the old head must not change or release the new one.
    let mut next = record.clone();
    next.commit_id = Some("new-head".into());
    next.failure_attribution = None;
    next.failure = None;
    store::save(&orch.db.local, &next).await.unwrap();
    store::record_capture_failure(
        &orch.db.local,
        &record,
        "late snapshot failure",
        "resource",
        None,
        now_ms(),
    )
    .await
    .unwrap();
    let loaded = store::load_by_id(&orch.db.local, "preview-1")
        .await
        .unwrap()
        .unwrap();
    assert!(store::current_cairn_unavailable(&orch.db.local, &loaded)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        store::event_kinds(&orch.db.local, "proj-1", "agent/ui")
            .await
            .unwrap(),
        vec!["cairn_unavailable"],
    );
    // A branch that never loads a named route is not recorded as a Cairn outage.
    let (tx, mut commands) = tokio::sync::mpsc::unbounded_channel();
    orch.browser_command_tx = Some(tx);
    let responses = orch.browser_bridge_responses.clone();
    let nav = orch.browser_nav_events.clone();
    cairn_common::task::spawn(async move {
        while let Some(command) = commands.recv().await {
            if let BrowserCommand::OpenForRead {
                request_id,
                id,
                url,
                ..
            } = command
            {
                let _ = responses.send((request_id, "{}".into()));
                let url = url.unwrap_or_default();
                if url.ends_with("/snapshot-timeout") {
                    let _ = nav.send(BrowserNavEvent {
                        browser_id: id,
                        url,
                        phase: NavPhase::Finished,
                    });
                }
                // Other routes never load; snapshots never answer.
            }
        }
    });
    let unresponsive = ready(&head);
    store::save(&orch.db.local, &unresponsive).await.unwrap();
    assert!(matches!(
        capture_if_needed(
            &orch,
            "preview-1",
            CaptureBudgets {
                load: Duration::ZERO,
                ..QUICK
            }
        )
        .await,
        CaptureOutcome::BranchFailed(_),
    ));
    let unresponsive = store::load_by_id(&orch.db.local, "preview-1")
        .await
        .unwrap()
        .unwrap();
    assert!(
        store::current_cairn_unavailable(&orch.db.local, &unresponsive)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store::event_kinds(&orch.db.local, "proj-1", "agent/ui")
            .await
            .unwrap(),
        vec!["cairn_unavailable"],
        "a branch timeout must not record another Cairn event"
    );
    // Loaded branch content can also stall the renderer's snapshot response.
    let mut snapshot_stall = ready(&head);
    snapshot_stall.routes = vec![route("/snapshot-timeout", "stalled")];
    store::save(&orch.db.local, &snapshot_stall).await.unwrap();
    assert!(matches!(
        capture_if_needed(
            &orch,
            "preview-1",
            CaptureBudgets {
                capture: Duration::ZERO,
                settle: Duration::ZERO,
                ..QUICK
            }
        )
        .await,
        CaptureOutcome::BranchFailed(_),
    ));
    let snapshot_stall = store::load_by_id(&orch.db.local, "preview-1")
        .await
        .unwrap()
        .unwrap();
    assert!(
        store::current_cairn_unavailable(&orch.db.local, &snapshot_stall)
            .await
            .unwrap()
            .is_none()
    );
    // No routes is missing branch evidence, never a Cairn outage.
    next.routes.clear();
    store::save(&orch.db.local, &next).await.unwrap();
    assert_eq!(
        capture_if_needed(&orch, "preview-1", QUICK).await,
        CaptureOutcome::Superseded
    );
    assert!(list_captures(&orch.db.local, "proj-1", "agent/ui")
        .await
        .unwrap()
        .is_empty());
}
