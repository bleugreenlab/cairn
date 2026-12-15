#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use super::create_pr::prose_edit_seam;
use super::resolution::POST_MERGE_DRAFT_CHAIN;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::db::DbState;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::{MockGitClient, MockHttpClient, TestServicesBuilder};
use cairn_core::internal::services::{HttpClient, HttpMethod, HttpResponse};
use cairn_core::internal::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
pub const TEST_KEY: &str = include_str!("../../../cairn-core/tests/fixtures/test_rsa_key.pem");
pub const PR: i32 = 43;
pub const NODE: &str = "cairn://p/seal/1/1/builder";
pub const SNAPSHOT: &str = r#"{"recipe":{"id":"recipe-1","name":"R","description":null,"trigger":"manual","nodes":[],"edges":[]},"agents":{},"skills":{},"triggerContext":{"issueId":"issue-seal","projectId":"proj-seal","triggerType":"manual"},"createdAt":1}"#;
type Fut<'a> = Pin<
    Box<
        dyn Future<Output = Result<HttpResponse, cairn_core::internal::services::HttpError>>
            + Send
            + 'a,
    >,
>;
#[derive(Clone)]
pub struct GitHub(pub Arc<MockHttpClient>);
impl HttpClient for GitHub {
    fn get(&self, url: &str, headers: reqwest::header::HeaderMap) -> Fut<'_> {
        self.0.get(url, headers)
    }
    fn post(&self, url: &str, body: serde_json::Value, h: reqwest::header::HeaderMap) -> Fut<'_> {
        self.0.post(url, body, h)
    }
    fn put(&self, url: &str, body: serde_json::Value, h: reqwest::header::HeaderMap) -> Fut<'_> {
        self.0.put(url, body, h)
    }
    fn patch(&self, url: &str, body: serde_json::Value, h: reqwest::header::HeaderMap) -> Fut<'_> {
        self.0.patch(url, body, h)
    }
    fn delete(&self, url: &str, headers: reqwest::header::HeaderMap) -> Fut<'_> {
        self.0.delete(url, headers)
    }
}
impl GitHub {
    /// GETs of the pull request itself, not its reviews, files or listing.
    pub fn pull_fetches(&self) -> usize {
        let suffix = format!("/pulls/{PR}");
        self.0
            .requests()
            .iter()
            .filter(|r| r.method == HttpMethod::Get && r.url.ends_with(&suffix))
            .count()
    }

    fn listings(&self) -> usize {
        self.0
            .requests()
            .iter()
            .filter(|r| r.url.contains("/pulls?state=closed"))
            .count()
    }

    pub fn request_count(&self) -> usize {
        self.0.requests().len()
    }
}
pub fn json(status: u16, value: serde_json::Value) -> HttpResponse {
    HttpResponse::new(status, serde_json::to_vec(&value).unwrap())
}
/// The pull request as GitHub reports it.
pub struct Pull {
    merged_at: Option<&'static str>,
    closed: bool,
    title: &'static str,
    body: &'static str,
}
impl Pull {
    pub fn open() -> Self {
        Self {
            merged_at: None,
            closed: false,
            title: "Merged title",
            body: "Merged body",
        }
    }

    /// Closed without merging.
    pub fn closed() -> Self {
        Self {
            closed: true,
            ..Self::open()
        }
    }

    pub fn merged_at(at: &'static str) -> Self {
        Self {
            merged_at: Some(at),
            ..Self::open()
        }
    }

    pub fn saying(self, title: &'static str, body: &'static str) -> Self {
        Self {
            title,
            body,
            ..self
        }
    }

    fn response(&self) -> HttpResponse {
        let merged = self.merged_at.is_some();
        let closed_at = self
            .merged_at
            .or(self.closed.then_some("2020-01-01T00:00:00Z"));
        json(
            200,
            serde_json::json!({
                "title": self.title, "body": self.body,
                "state": if merged || self.closed { "closed" } else { "open" },
                "draft": false, "mergeable": true, "mergeable_state": "clean",
                "additions": 1, "deletions": 0, "merged": merged,
                "merge_commit_sha": merged.then_some("m".repeat(40)),
                "merged_at": self.merged_at, "closed_at": closed_at,
                "head": {"sha": "h".repeat(40)}
            }),
        )
    }
}
/// GitHub answering for PR #43 with `pulls` in order (the last repeats), and
/// listing `listed` as recently closed into `main`.
pub fn github(pulls: Vec<Pull>, listed: &[i32]) -> GitHub {
    let http = MockHttpClient::new()
        .respond_to(
            "access_tokens",
            json(
                201,
                serde_json::json!({"token": "ghs_test", "expires_at": "2099-01-01T00:00:00Z"}),
            ),
        )
        .respond_to("/pulls/43/reviews", json(200, serde_json::json!([])))
        .respond_to(
            "/check-runs",
            json(200, serde_json::json!({"check_runs": []})),
        )
        .respond_to(
            "/pulls?state=closed",
            json(
                200,
                serde_json::Value::Array(
                    listed
                        .iter()
                        .map(|number| serde_json::json!({"number": number}))
                        .collect(),
                ),
            ),
        )
        .respond_to_sequence(
            "/pulls/43",
            pulls.iter().map(Pull::response).collect::<Vec<_>>(),
        );
    GitHub(Arc::new(http))
}
pub struct Fixture {
    pub db: Arc<LocalDb>,
    pub repo: tempfile::TempDir,
    pub cfg: tempfile::TempDir,
}
pub async fn fixture(name: &str) -> Fixture {
    let repo = tempfile::tempdir().unwrap();
    let db = Arc::new(cairn_core::internal::storage::migrated_test_db(name).await);
    db.execute(
        "INSERT INTO github_app (id, app_id, private_key, installation_id) VALUES ('default', 123, ?1, 999)",
        params![TEST_KEY],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
         VALUES ('proj-seal', 'default', 'P', 'seal', ?1, 'main', 1, 1)",
        params![repo.path().to_str().unwrap()],
    )
    .await
    .unwrap();
    db.execute_script(format!(
        "INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
           VALUES ('issue-seal', 'proj-seal', 1, 'Issue', 'active', 'idle', 'none', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
           VALUES ('exec-seal', 'recipe-1', 'issue-seal', 'proj-seal', 'running', 1, 1, '{SNAPSHOT}');
         INSERT INTO jobs (id, project_id, issue_id, execution_id, recipe_node_id, node_name, uri_segment,
                           status, branch, created_at, updated_at)
           VALUES ('job-seal', 'proj-seal', 'issue-seal', 'exec-seal', 'builder', 'builder', 'builder',
                   'complete', 'feature', 1, 1);
         INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, body, source_branch, target_branch,
                                     status, merge_method, opened_at, updated_at, is_local, github_pr_number, github_pr_url)
           VALUES ('mr-seal', 'job-seal', 'proj-seal', 'issue-seal', 'Merged title', 'Merged body', 'feature', 'main',
                   'open', 'squash', 1, 1, 0, {PR}, 'https://github.com/octo/widget/pull/{PR}');"
    ))
    .await
    .unwrap();
    Fixture {
        db,
        repo,
        cfg: tempfile::tempdir().unwrap(),
    }
}
impl Fixture {
    /// A fresh orchestrator (and so a fresh snapshot cache) talking to `github`.
    pub fn orch(&self, github: &GitHub) -> Orchestrator {
        let mut git = MockGitClient::new();
        git.expect_status()
            .times(0..)
            .returning(|_| Ok(String::new()));
        git.expect_run().times(0..).returning(|_, _| {
            Ok(cairn_core::internal::services::GitOutput {
                success: true,
                stdout: String::new(),
                stderr: String::new(),
            })
        });
        let root = self.cfg.path().join(uuid::Uuid::new_v4().to_string());
        let state = Arc::new(DbState::new(
            self.db.clone(),
            Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap()),
        ));
        let services = TestServicesBuilder::new()
            .with_http(github.clone())
            .with_git(git)
            .build();
        Orchestrator::builder(
            state,
            Arc::new(services),
            root.join("config"),
            cairn_core::surface_testing::surface_ports(),
        )
        .build()
    }

    pub async fn version(&self, version: i64, title: &str, body: &str, created_at: i64) {
        let data = serde_json::json!({"title": title, "body": body}).to_string();
        self.db
            .execute(
                "INSERT INTO artifacts (id, job_id, artifact_type, schema_version, data, version,
                                        parent_version_id, output_name, confirmed, created_at, updated_at)
                 VALUES (?1, 'job-seal', 'create-pr', 1, ?2, ?3, NULL, 'create-pr', 1, ?4, ?4)",
                params![format!("artifact-v{version}"), data, version, created_at],
            )
            .await
            .unwrap();
    }

    /// `(version, title, body)` of every version in `chain`, oldest first.
    pub async fn chain(&self, chain: &str) -> Vec<(i64, String, String)> {
        self.db
            .query_all(
                "SELECT version, data FROM artifacts WHERE job_id = 'job-seal' AND output_name = ?1
                  ORDER BY version",
                params![chain.to_string()],
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
            .into_iter()
            .map(|(version, data)| {
                let data: serde_json::Value = serde_json::from_str(&data).unwrap();
                (
                    version,
                    data["title"].as_str().unwrap_or_default().to_string(),
                    data["body"].as_str().unwrap_or_default().to_string(),
                )
            })
            .collect()
    }

    pub async fn row(&self, column: &str) -> Option<String> {
        self.db
            .query_opt_text(
                format!("SELECT CAST({column} AS TEXT) FROM merge_requests WHERE id = 'mr-seal'"),
                (),
            )
            .await
            .unwrap()
    }

    pub async fn resolve_row(&self, status: &str) {
        self.db
            .execute(
                "UPDATE merge_requests SET status = ?1 WHERE id = 'mr-seal'",
                params![status.to_string()],
            )
            .await
            .unwrap();
    }
}
pub fn write_request(mode: &str, payload: serde_json::Value) -> McpCallbackRequest {
    write_request_to("create-pr", mode, payload)
}
pub fn write_request_to(name: &str, mode: &str, payload: serde_json::Value) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().to_string(),
        run_id: None,
        tool: "write".to_string(),
        payload: serde_json::json!({
            "changes": [{
                "target": format!("{NODE}/{name}"),
                "mode": mode,
                "payload": payload
            }]
        }),
        tool_use_id: None,
        origin: None,
    }
}
/// GitHub merged at t1. The record was edited at t2 > t1, before anyone saw
/// the merge, and Cairn pushed that edit to GitHub. The discovery restores the
/// record as of t1, keeps the t2 version as a labelled draft, and puts the
/// merged prose back on GitHub. Someone else's prose on GitHub is left alone,
/// and a record with nothing after t1 is left as it is.
#[tokio::test(flavor = "current_thread")]
async fn a_late_merge_discovery_restores_the_merged_version_and_keeps_the_post_merge_draft() {
    // t0 = 100, t1 = 200, t2 = 300.
    const T1: &str = "1970-01-01T00:03:20Z";
    for (case, with_draft, github_prose) in [
        ("cairn-pushed", true, ("Second PR", "A different change")),
        ("someone-else", true, ("A teammate's title", "Their body")),
        ("no-draft", false, ("Merged title", "Merged body")),
    ] {
        let fixture = fixture(&format!("seal-restore-{case}.db")).await;
        fixture.version(1, "Merged title", "Merged body", 100).await;
        if with_draft {
            fixture
                .version(2, "Second PR", "A different change", 300)
                .await;
        }
        let github = github(
            vec![Pull::merged_at(T1).saying(github_prose.0, github_prose.1)],
            &[],
        );
        let orch = fixture.orch(&github);
        let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));

        super::refresh::pr_snapshot_for_job(&orch, "job-seal", None)
            .await
            .unwrap();

        assert_eq!(fixture.row("status").await.as_deref(), Some("merged"));
        assert_eq!(
            fixture.row("merged_at").await.as_deref(),
            Some("200"),
            "{case}: merged_at is GitHub's merge time"
        );
        let chain = fixture.chain("create-pr").await;
        let drafts = fixture.chain(POST_MERGE_DRAFT_CHAIN).await;
        let probes = edits.probes();
        match case {
            "no-draft" => {
                assert_eq!(chain.len(), 1, "{case}: nothing to restore");
                assert!(drafts.is_empty(), "{case}");
                assert!(probes.is_empty(), "{case}");
            }
            _ => {
                assert_eq!(
                    chain.last().unwrap(),
                    &(3, "Merged title".to_string(), "Merged body".to_string()),
                    "{case}: v1 is restored as v3"
                );
                assert_eq!(
                    drafts,
                    vec![(1, "Second PR".to_string(), "A different change".to_string())],
                    "{case}: the post-merge version is kept as a labelled draft"
                );
                if case == "cairn-pushed" {
                    assert_eq!(probes.len(), 1, "{case}: {probes:?}");
                    assert_eq!(probes[0].pr_number, PR);
                    assert_eq!(probes[0].title, "Merged title");
                    assert_eq!(probes[0].body.as_deref(), Some("Merged body"));
                    assert_eq!(fixture.row("title").await.as_deref(), Some("Merged title"));
                } else {
                    assert!(probes.is_empty(), "{case}: their prose is theirs");
                }
            }
        }
    }
}
/// Origin's `main` advanced past the store with nobody reading PR #43. The
/// observer lists recently closed pull requests, finds #43, and its refresh
/// resolves the row on GitHub's word. A pull request the listing does not name
/// is not fetched.
#[tokio::test(flavor = "current_thread")]
async fn an_external_base_advance_observes_a_merge_without_a_reader() {
    for listed in [vec![41, PR], vec![41]] {
        let fixture = fixture(&format!("seal-observer-{}.db", listed.len())).await;
        let github = github(vec![Pull::merged_at("2020-01-01T00:00:00Z")], &listed);
        let orch = fixture.orch(&github);

        super::refresh::observe_external_resolutions(&orch, "proj-seal", "main").await;

        assert_eq!(github.listings(), 1, "one listing per advance");
        if listed.contains(&PR) {
            assert_eq!(fixture.row("status").await.as_deref(), Some("merged"));
            fixture
                .db
                .query_opt_text(
                    "SELECT surface FROM pr_resolution_attributions WHERE merge_request_id = 'mr-seal'",
                    (),
                )
                .await
                .unwrap();
        } else {
            assert_eq!(
                github.pull_fetches(),
                0,
                "an unlisted pull request is not read"
            );
            assert_eq!(fixture.row("status").await.as_deref(), Some("open"));
        }
    }
}

// --- GitHub unreachable (cairn/8618) ---------------------------------------

/// GitHub with no route to it: every request fails in transport.
pub fn unreachable() -> GitHub {
    GitHub(Arc::new(MockHttpClient::new().fail_to(
        "api.github.com",
        cairn_core::internal::services::TransportKind::NoRoute,
        RAW_TRANSPORT_ERROR,
    )))
}

/// The transport's own text, which no reply or stored reason may carry.
const RAW_TRANSPORT_ERROR: &str = "Request failed: error sending request for \
     https://user:secret@api.github.com/?sig=abc: Network is unreachable (os error 51)";

impl Fixture {
    /// Direct notices queued for `job` by the forge settlement.
    pub async fn forge_notices(&self, job: &str) -> i64 {
        self.db
            .query_one(
                "SELECT COUNT(*) FROM attention_pushes
                  WHERE recipient = ?1 AND key LIKE '%reconcile:forge-%'",
                params![job.to_string()],
                |row| row.i64(0),
            )
            .await
            .unwrap()
    }

    /// A coordinator job that spawned this fixture's issue.
    pub async fn with_parent(&self) {
        self.db
            .execute_script(
                "INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
                   VALUES ('issue-parent', 'proj-seal', 2, 'Parent', 'active', 'idle', 'none', 1, 1);
                 INSERT INTO jobs (id, project_id, issue_id, status, current_session_id, created_at, updated_at)
                   VALUES ('job-parent', 'proj-seal', 'issue-parent', 'complete', 'session-parent', 1, 1);
                 UPDATE issues SET parent_issue_id = 'issue-parent', parent_job_id = 'job-parent'
                  WHERE id = 'issue-seal';"
                    .to_string(),
            )
            .await
            .unwrap();
    }
}

/// A merge refused during the outage stays refused and opens with the typed
/// sentence; when a later forge call succeeds, the merging node is told once.
#[tokio::test(flavor = "current_thread")]
async fn a_merge_refused_in_an_outage_tells_the_merging_node_once_github_answers() {
    let fixture = fixture("forge-outage-merge.db").await;
    fixture.with_parent().await;
    let orch = fixture.orch(&unreachable());

    // What the merge's own read of the pull request answers in the outage.
    let error =
        super::refresh::pr_snapshot_for_job(&orch, "job-seal", Some(std::time::Instant::now()))
            .await
            .err()
            .expect("GitHub cannot be read");
    let reply = super::forge_wait::refused_for_unreachable_forge(
        &orch,
        "job-seal",
        Some("job-parent"),
        "merge",
        format!("Refusing to merge: {error}"),
    )
    .await;
    assert!(
        reply.starts_with("GitHub could not be reached from ")
            && reply.contains("Nothing was changed on GitHub.")
            && reply.contains("Refusing to merge")
            && reply.contains("told once, when GitHub next answers"),
        "{reply}"
    );
    assert!(
        super::forge_wait::wake_forge_waiters(&orch, &fixture.db, Some(0), false)
            .await
            .is_empty(),
        "no answer yet"
    );

    let answering = fixture.orch(&github(vec![Pull::open()], &[]));
    super::refresh::pr_snapshot_for_job(&answering, "job-seal", Some(std::time::Instant::now()))
        .await
        .expect("GitHub answers");
    let answered = cairn_core::github::reachability::last_answered_ms();
    assert_eq!(
        super::forge_wait::wake_forge_waiters(&answering, &fixture.db, answered, false).await,
        vec!["job-parent".to_string()]
    );
    assert!(
        super::forge_wait::wake_forge_waiters(&answering, &fixture.db, answered, false)
            .await
            .is_empty()
    );
    assert_eq!(fixture.forge_notices("job-parent").await, 1);
}

/// A `pr` node whose publication failed twice because GitHub could not be
/// reached is re-armed by the settlement once GitHub answers, with no agent
/// action; before its backoff runs out and with no answer since, it waits.
#[tokio::test(flavor = "current_thread")]
async fn a_publication_that_could_not_reach_github_retries_by_itself() {
    const CONNECT: &str = "fatal: unable to access 'https://github.com/octo/widget.git/': Failed \
         to connect to github.com port 443 after 75002 ms: Couldn't connect to server";
    let fixture = fixture("forge-pr-retry.db").await;
    let snapshot = serde_json::json!({
        "recipe": {"id": "recipe-1", "name": "R", "description": null, "trigger": "manual",
                   "nodes": [{"id": "pr", "nodeType": "pr", "name": "pr",
                              "position": {"x": 0.0, "y": 0.0}, "actionConfig": {}}],
                   "edges": []},
        "agents": {}, "skills": {},
        "triggerContext": {"issueId": "issue-seal", "projectId": "proj-seal", "triggerType": "manual"},
        "createdAt": 1
    });
    let db = &fixture.db;
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = 'exec-seal'",
        params![snapshot.to_string()],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO action_runs (id, execution_id, recipe_node_id, action_config_id, issue_id,
                                  project_id, status, parent_job_id, error_message, created_at)
         VALUES ('pr-run', 'exec-seal', 'pr', 'builtin:pr', 'issue-seal', 'proj-seal', 'failed',
                 'job-seal', ?1, 1)",
        params![CONNECT],
    )
    .await
    .unwrap();
    for (attempt, at) in [(1, 100), (2, 200)] {
        db.execute(
            "INSERT INTO pr_publish_attempts (id, action_run_id, cycle, attempt, started_at,
                                              outcome, detail, settled_at)
             VALUES (?1, 'pr-run', 1, ?2, ?3, 'failed', ?4, ?3)",
            params![format!("attempt-{attempt}"), attempt, at, CONNECT],
        )
        .await
        .unwrap();
    }
    let orch = fixture.orch(&github(vec![Pull::open()], &[]));

    assert!(
        super::forge_wait::retry_unreachable_pr_publications(&orch, db, 250, Some(150_000))
            .await
            .is_empty(),
        "the backoff after two failures has not run out, and GitHub last answered before them"
    );
    assert_eq!(
        super::forge_wait::retry_unreachable_pr_publications(&orch, db, 250, Some(210_000)).await,
        vec!["pr-run".to_string()],
        "GitHub answered after the last failure"
    );
    let status = db
        .query_opt_text("SELECT status FROM action_runs WHERE id = 'pr-run'", ())
        .await
        .unwrap();
    assert_eq!(status.as_deref(), Some("pending"), "re-armed to publish");
    let attempts = cairn_workflow::pr_publish_attempts::list_publish_attempts(db, "pr-run")
        .await
        .unwrap();
    assert_eq!(attempts.len(), 3, "a fresh attempt is journaled");
    assert!(
        super::forge_wait::retry_unreachable_pr_publications(&orch, db, 10_000, Some(i64::MAX))
            .await
            .is_empty(),
        "an attempt in flight is not retried again"
    );
}

/// With nothing owed to the forge, the settlement sleeps through any amount
/// of time: no timed pass, no request to GitHub. It asserts no timed pass and
/// no HTTP request, not a count of database queries.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn with_nothing_owed_the_settlement_sleeps_through_time() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let fixture = fixture("forge-idle.db").await;
    let github = github(vec![Pull::open()], &[]);
    let orch = fixture.orch(&github);
    let timed = Arc::new(AtomicUsize::new(0));
    let counted = timed.clone();
    let settlement = cairn_common::task::spawn(super::forge_wait::run_forge_settlement(
        orch,
        move |probe, _| {
            if probe {
                counted.fetch_add(1, Ordering::SeqCst);
            }
        },
    ));

    tokio::time::sleep(std::time::Duration::from_secs(6 * 3600)).await;
    settlement.abort();

    assert_eq!(timed.load(Ordering::SeqCst), 0, "no timed pass");
    assert_eq!(github.request_count(), 0, "no request to GitHub");
}

/// A prior settlement pass queued the writer's notice and stopped.
pub fn queue_writer_moot_notice(orch: &Orchestrator, artifact: &str) {
    cairn_core::messages::delivery::queue_system_direct_once_to_job(
        orch,
        "job-seal",
        "told before the stop",
        cairn_core::messages::queued::DeliveryUrgency::Passive,
        &super::forge_wait::moot_notice_key("mr-seal", artifact, "job-seal"),
    )
    .unwrap();
}

/// Claim the fixture's held version without letting the attempt proceed.
pub async fn claim_held_prose(db: &LocalDb) -> String {
    super::forge_wait::claim(db, "mr-seal")
        .await
        .expect("A claims")
}

/// Resume the fixture's claim, even if it was reclaimed in the meantime.
pub async fn resume_prose_claim(
    orch: &Orchestrator,
    db: &LocalDb,
    token: &str,
) -> super::forge_wait::HeldOutcome {
    super::forge_wait::settle_as_claimant(orch, db, "mr-seal", token).await
}
