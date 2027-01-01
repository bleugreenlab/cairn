use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use cairn_common::executor_protocol::{
    HeldScratchFailure, NodeScratchGrant, PeerProtocol, PreStartAttemptProof,
    ScratchWriteBackOutcome,
};
use cairn_common::requests::{HeldRunInputFailure, OperatorRequest, RequestAttempt};
use cairn_exec::node_scratch::{self as replica, Replicas, ScratchTransport};
use cairn_exec::result_retention::pre_start::{DispatchKind, PreStartAttempt};

use super::fenced_command_acceptance::{act, filed_with};
use super::*;
use cairn_core::execution::teardown::{cleanup_issue_jobs, TeardownReason, TeardownScope};
use cairn_core::internal::node_scratch::owner::{self, ScratchOwner};
use cairn_core::issues::status::{resolve_terminal, StopFailure};
use cairn_core::transitions::Resolution;
use cairn_core_base::jj::tests::{git, git_stdout, init_project};
use fenced_command::consumer::ScratchRefusal;

const NODE: &str = "cairn://p/project/1/1/builder";
const BRANCH: &str = "agent/project-1-builder-1";
const INPUT: &str = "query-vectors.json";
const VECTORS: &str = "[[0.1,0.2],[0.3,0.4]]\n";
const PROGRAM: &str = "set -eu\nvectors=$(cat \"$TMPDIR/query-vectors.json\")\nprintf 'ran\\n' >> \"$RUNS\"\nprintf 'vectors: %s\\n' \"$vectors\"\n";
const COMMAND: &str = "sh rank.sh";

struct Machine {
    root: PathBuf,
    replicas: Replicas,
    transport: ScratchTransport,
    writer: &'static str,
}

struct Queued {
    temp: tempfile::TempDir,
    orch: Orchestrator,
    consumer: Arc<TestConsumer>,
    repo: PathBuf,
    commit: String,
    scratch_id: String,
    head: String,
    head_seq: u64,
    request: OperatorRequest,
    attempt: RequestAttempt,
    claim: String,
    executor: Machine,
}

struct SeededScratch {
    orch: Orchestrator,
    temp: tempfile::TempDir,
    repo: PathBuf,
    commit: String,
    scratch: owner::NodeScratch,
    builder: Machine,
    executor: Machine,
    object_url: String,
}

async fn serve_scratch(orch: &Orchestrator) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = axum::Router::new().nest_service(
        "/scratch",
        cairn_core::internal::node_scratch::plane::router(orch.clone()),
    );
    cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

async fn seed_scratch() -> SeededScratch {
    let orch = fixture().await;
    let temp = tempfile::tempdir().unwrap();

    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    init_project(&repo);
    git(&repo, &["switch", "-q", "-c", BRANCH]);
    std::fs::write(repo.join("rank.sh"), PROGRAM).unwrap();
    git(&repo, &["add", "rank.sh"]);
    git(&repo, &["commit", "-q", "-m", "ranking evaluation"]);
    let commit = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["switch", "-q", "main"]);
    orch.db
        .local
        .execute(
            "UPDATE projects SET repo_path=?1 WHERE id='project'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();

    orch.db
        .local
        .execute(
            "UPDATE jobs SET branch=?1 WHERE issue_id='issue'",
            (BRANCH.to_string(),),
        )
        .await
        .unwrap();

    let scratch = owner::open_for_owner(
        &orch.db.local,
        &ScratchOwner {
            job_id: "job".into(),
            uri: NODE.into(),
            project_id: "project".into(),
            thread_id: None,
            issue_id: Some("issue".into()),
        },
    )
    .await
    .unwrap();
    let object_url = serve_scratch(&orch).await;
    let machine = |id: &'static str, writer: &'static str| {
        let (token, _) = orch
            .object_plane
            .issue_credential(
                id,
                &format!("{id}-device"),
                "runner",
                1,
                chrono::Utc::now().timestamp_millis() as u64,
            )
            .expect("a first generation is issued");
        orch.object_plane.scratch.authorize(id, 1, &scratch.id);
        let root = temp.path().join(id).join("node-scratch");
        Machine {
            replicas: Replicas::new(root.clone()),
            root,
            transport: ScratchTransport::new(object_url.clone(), token),
            writer,
        }
    };
    let builder = machine("builder-machine", "wa");
    let mut executor = machine("exec-1", "wb");
    executor.transport = executor
        .transport
        .with_protocol(Some(PeerProtocol::CURRENT));

    let ceiling = owner::ceiling_bytes(&orch, &scratch.project_id)
        .await
        .unwrap();
    let written = replica::prepare(
        &builder.replicas,
        Some(&builder.transport),
        &scratch.grant(ceiling),
        builder.writer,
    )
    .await
    .expect("prepare the builder's scratch");
    std::fs::write(written.tree.join(INPUT), VECTORS).unwrap();
    let report = replica::finish(
        &builder.replicas,
        Some(&builder.transport),
        written,
        builder.writer,
    )
    .await;
    assert!(
        matches!(
            report.write_back.as_ref().map(|back| &back.outcome),
            Some(ScratchWriteBackOutcome::Applied { .. })
        ),
        "{report:?}"
    );
    let scratch = owner::load(&orch.db.local, &scratch.id)
        .await
        .unwrap()
        .unwrap();
    SeededScratch {
        orch,
        temp,
        repo,
        commit,
        scratch,
        builder,
        executor,
        object_url,
    }
}

async fn queued() -> Queued {
    let q = queued_from(seed_scratch().await, NODE).await;
    let inputs = store::held_run_inputs(&q.orch.db.local, &q.attempt.id)
        .await
        .unwrap()
        .expect("acceptance holds the act's inputs");
    let held = inputs.scratch.as_ref().expect("the node had a scratch");
    assert_eq!(held.id, q.scratch_id);
    assert_eq!(held.head.as_deref(), Some(q.head.as_str()));
    assert_eq!(held.sequence, q.head_seq);
    assert_eq!(inputs.commit, q.commit);
    assert_eq!(
        git_stdout(
            &q.repo,
            &[
                "for-each-ref",
                "--format=%(objectname)",
                "refs/cairn/operator-requests/"
            ]
        ),
        q.commit,
        "acceptance staged a private root for the exact commit"
    );
    q
}

async fn queued_from(seed: SeededScratch, node: &str) -> Queued {
    let SeededScratch {
        orch,
        temp,
        repo,
        commit,
        scratch,
        executor,
        ..
    } = seed;
    let head = scratch
        .head_commit
        .clone()
        .expect("the write-back set a head");

    let mut filed = act();
    filed.node = node.into();
    filed.branch = BRANCH.into();
    filed.commit = commit.clone();
    filed.command = COMMAND.into();
    let (card, consumer) = filed_with(&orch, filed).await;
    consumer
        .facts
        .lock()
        .unwrap()
        .fenced_command
        .as_mut()
        .unwrap()
        .scratch_head = Some(head.clone());
    refresh_facts(&orch, &card.id).await.unwrap();
    let card = get(&orch, &card.id).await.unwrap().unwrap();
    let request = accept_as(
        &orch,
        &card,
        device_owner(chrono::Utc::now().timestamp_millis()),
    )
    .await
    .unwrap();
    let attempt = request.attempts[0].clone();

    dispatch_accepted(&orch, &attempt.authorization_event_id)
        .await
        .unwrap();
    let claim = store::get_attempt(&orch.db.local, &attempt.id)
        .await
        .unwrap()
        .unwrap()
        .claim_id
        .expect("dispatch claimed the attempt");
    Queued {
        orch,
        consumer,
        repo,
        commit,
        scratch_id: scratch.id,
        head,
        head_seq: scratch.head_seq,
        request,
        attempt,
        claim,
        executor,
        temp,
    }
}

impl Queued {
    async fn resolve(&self, resolution: Resolution, reason: TeardownReason) {
        let db = self.orch.db.local.clone();
        let report = resolve_terminal(&self.orch, &db, "issue", resolution, StopFailure::Escalates)
            .await
            .map_err(|refusal| refusal.to_string())
            .unwrap();
        cleanup_issue_jobs(
            &self.orch,
            TeardownScope::Issue {
                issue_id: "issue".into(),
                generation: report.generation.expect("issue resolution committed"),
            },
            reason,
        )
        .await
        .unwrap();
    }

    fn retire_branch(&self) {
        git(&self.repo, &["branch", "-D", BRANCH]);
        git(&self.repo, &["reflog", "expire", "--expire=now", "--all"]);
    }

    async fn maintain(&self) -> usize {
        let db = &self.orch.db.local;
        let removed = fenced_command::commit_pin::reconcile(&self.repo, |pin| async move {
            store::run_commit_is_held(db, &pin.request_id, &pin.acceptance_id, &pin.commit)
                .await
                .map_err(|error| error.to_string())
        })
        .await
        .unwrap();
        cairn_core_base::jj::reclaim_unreachable_objects(
            &self.repo.join(".git"),
            SystemTime::now() + Duration::from_secs(60),
            Duration::ZERO,
        )
        .unwrap();
        removed
    }

    fn commit_exists(&self) -> bool {
        std::process::Command::new("git")
            .current_dir(&self.repo)
            .args(["cat-file", "-e", &format!("{}^{{commit}}", self.commit)])
            .status()
            .unwrap()
            .success()
    }

    async fn scratch_row(&self) -> Option<owner::NodeScratch> {
        owner::load(&self.orch.db.local, &self.scratch_id)
            .await
            .unwrap()
    }

    async fn scratch_retired(&self) -> bool {
        self.orch
            .db
            .local
            .query_opt_i64(
                "SELECT retired_at FROM node_scratches WHERE id=?1 AND retired_at IS NOT NULL",
                (self.scratch_id.clone(),),
            )
            .await
            .unwrap()
            .is_some()
    }

    async fn retained_notices(&self) -> i64 {
        self.orch
            .db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM request_outbox
                 WHERE request_id=?1 AND json_extract(payload_json,'$.phase')='run_retained'",
                (self.request.id.clone(),),
                |row| row.i64(0),
            )
            .await
            .unwrap()
            .unwrap_or(0)
    }

    async fn replay_owner_notice(&self, phase: &str, urgency: &str, text: &str) {
        let db = &self.orch.db.local;
        let intent = db
            .query_opt(
                "SELECT id FROM request_outbox WHERE request_id=?1 AND kind='reference'
                 AND json_extract(payload_json,'$.phase')=?2",
                (self.request.id.clone(), phase.to_string()),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .unwrap();
        delivery::drain_once(&self.orch).await.unwrap();
        db.execute(
            "UPDATE request_outbox SET delivered_at=NULL WHERE id=?1",
            (intent.clone(),),
        )
        .await
        .unwrap();
        delivery::drain_once(&self.orch).await.unwrap();
        let notices = db
            .query_all(
                "SELECT r.recipient_job_id, m.urgency, m.content FROM messages m
                 JOIN message_recipients r ON r.message_id=m.id WHERE m.id=?1"
                    .to_string(),
                (format!("reconcile:operator-request:{intent}"),),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].0, "thread-job");
        assert_eq!(notices[0].1, urgency);
        assert!(notices[0].2.contains(&self.request.uri));
        assert!(notices[0].2.contains(text));
    }

    async fn consumer_grant(
        &self,
    ) -> Result<Option<(owner::NodeScratch, NodeScratchGrant)>, ScratchRefusal> {
        let accepted = self.attempt.acceptance.fenced_command.as_ref().unwrap();
        fenced_command::consumer::node_scratch(&self.orch, accepted, &self.attempt.id).await
    }

    async fn run_frozen(&self, grant: &NodeScratchGrant) {
        let checkout = self.temp.path().join("exec-1-checkout");
        std::fs::create_dir_all(&checkout).unwrap();
        git(&checkout, &["init", "-q", "-b", "main"]);
        git(
            &checkout,
            &[
                "fetch",
                "-q",
                "--no-tags",
                self.repo.to_str().unwrap(),
                &self.commit,
            ],
        );
        git(&checkout, &["switch", "-q", "--detach", &self.commit]);
        assert_eq!(git_stdout(&checkout, &["rev-parse", "HEAD"]), self.commit);
        let supplied = replica::prepare(
            &self.executor.replicas,
            Some(&self.executor.transport),
            grant,
            self.executor.writer,
        )
        .await
        .expect("the executor is supplied the accepted head");
        assert_eq!(
            std::fs::read_to_string(supplied.tree.join(INPUT)).unwrap(),
            VECTORS
        );
        let runs = self.temp.path().join("runs");
        let frozen = &self
            .attempt
            .acceptance
            .fenced_command
            .as_ref()
            .unwrap()
            .act
            .command;
        assert_eq!(frozen, COMMAND);
        let ran = std::process::Command::new("sh")
            .arg("-c")
            .arg(frozen)
            .current_dir(&checkout)
            .env("TMPDIR", &supplied.tree)
            .env("RUNS", &runs)
            .output()
            .unwrap();
        assert!(ran.status.success(), "{ran:?}");
        assert_eq!(
            String::from_utf8(ran.stdout).unwrap(),
            format!("vectors: {VECTORS}")
        );
        assert_eq!(std::fs::read_to_string(&runs).unwrap(), "ran\n");
        replica::finish(
            &self.executor.replicas,
            Some(&self.executor.transport),
            supplied,
            self.executor.writer,
        )
        .await;
    }

    async fn assert_still_owed(&self) {
        let current = get(&self.orch, &self.request.id).await.unwrap().unwrap();
        assert!(
            matches!(current.state, RequestState::Accepted | RequestState::Acting),
            "{:?}",
            current.state
        );
        assert_eq!(current.attempts.len(), 1);
        assert!(current.attempts[0].outcome.is_none());
        assert_eq!(
            current.attempts[0].authorization_event_id,
            self.attempt.authorization_event_id
        );
    }
}

fn holds_file(root: &Path, name: &str) -> bool {
    let Ok(entries) = std::fs::read_dir(root) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path();
        path.file_name().is_some_and(|file| file == name)
            || (path.is_dir() && holds_file(&path, name))
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merged_issues_queued_act_runs_on_its_exact_commit_and_scratch_then_releases_them() {
    let q = queued().await;
    let db = &q.orch.db.local;

    q.resolve(Resolution::Merged, TeardownReason::Merged).await;
    assert_eq!(
        db.query_opt_text("SELECT status FROM issues WHERE id='issue'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("merged")
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM jobs WHERE issue_id='issue'
             AND status NOT IN ('complete','failed','cancelled')",
            (),
        )
        .await
        .unwrap(),
        Some(0),
        "no job stays alive on account of the queued act"
    );
    q.assert_still_owed().await;
    assert!(q.scratch_retired().await);
    assert!(q.scratch_row().await.unwrap().closed_at.is_none());
    assert!(owner::open_by_uri(db, NODE).await.unwrap().is_none());

    q.retire_branch();
    assert_eq!(q.maintain().await, 0, "the held root is not reclaimed");
    assert!(
        q.commit_exists(),
        "the accepted commit survives reclamation"
    );
    cairn_core::internal::node_scratch::lifecycle::close_ended(&q.orch).await;
    assert!(q.scratch_row().await.unwrap().closed_at.is_none());
    q.assert_still_owed().await;
    assert_eq!(q.retained_notices().await, 1, "one continuation notice");
    q.replay_owner_notice("run_retained", "queue", "withdraw it before")
        .await;

    cairn_core::operator_requests::resolution::mark_granted(
        &q.orch,
        &q.attempt.id,
        &q.claim,
        now(),
    )
    .await
    .unwrap();

    q.resolve(Resolution::Closed, TeardownReason::Discarded)
        .await;
    q.assert_still_owed().await;
    assert!(store::attempt_granted(db, &q.attempt.id).await.unwrap());
    assert!(q.scratch_row().await.unwrap().closed_at.is_none());
    assert_eq!(q.maintain().await, 0);
    assert!(q.commit_exists());

    let (_, grant) = q
        .consumer_grant()
        .await
        .expect("the held scratch is supplied")
        .expect("the act carries its node's scratch");
    assert!(grant.require_exact_head);
    assert_eq!(grant.scratch_id, q.scratch_id);
    assert_eq!(grant.head_commit.as_deref(), Some(q.head.as_str()));
    assert_eq!(grant.head_seq, q.head_seq);

    q.run_frozen(&grant).await;

    q.consumer
        .context()
        .report(
            &q.orch,
            "ran-on-its-accepted-inputs",
            report(RequestAttemptOutcome::Done, true, true),
        )
        .await
        .unwrap();
    let settled = get(&q.orch, &q.request.id).await.unwrap().unwrap();
    assert_eq!(settled.state, RequestState::Done);
    assert_eq!(settled.attempts.len(), 1);
    q.replay_owner_notice("settled", "steer", "Operator request settled")
        .await;
    assert_eq!(
        std::fs::read_to_string(q.temp.path().join("runs")).unwrap(),
        "ran\n",
        "one execution"
    );

    assert_eq!(q.maintain().await, 1, "the settled act's root is removed");
    assert!(!q.commit_exists(), "and its commit is reclaimed");
    cairn_core::internal::node_scratch::lifecycle::close_ended(&q.orch).await;
    assert!(
        q.scratch_row()
            .await
            .is_none_or(|scratch| scratch.closed_at.is_some()),
        "the settled act's scratch is released"
    );
    assert_eq!(q.retained_notices().await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_filed_under_a_flat_thread_home_runs_on_its_migrated_scratch() {
    const FLAT: &str = "cairn://p/project/general";
    let seed = seed_scratch().await;
    let db = seed.orch.db.local.clone();
    db.execute(
        "UPDATE node_scratches SET owner_uri=?1 WHERE id=?2",
        (FLAT.to_string(), seed.scratch.id.clone()),
    )
    .await
    .unwrap();
    let migration = cairn_core_base::storage::TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == "thread_addresses_under_t")
        .unwrap();
    db.execute_batch(migration.sql()).await.unwrap();

    let q = queued_from(seed, FLAT).await;
    assert_eq!(
        q.scratch_row().await.unwrap().owner_uri,
        "cairn://p/project/t/general"
    );
    let act = &q.attempt.acceptance.fenced_command.as_ref().unwrap().act;
    assert_eq!(act.node, FLAT, "the accepted act keeps its bytes");
    let (_, grant) = q.consumer_grant().await.unwrap().unwrap();
    assert_eq!(grant.scratch_id, q.scratch_id);
    q.run_frozen(&grant).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn owning_thread_withdraws_a_retained_unsent_act_as_its_own_run() {
    let q = queued().await;
    let db = &q.orch.db.local;
    q.resolve(Resolution::Merged, TeardownReason::Merged).await;
    assert_eq!(
        store::retained_unsent_attempt(db, &q.request.id)
            .await
            .unwrap(),
        Some(q.attempt.id.clone())
    );

    let issue = "cairn://p/project/1";
    let thread = "cairn://p/project/t/devops";
    let reason = "the evaluation is no longer needed";
    let input =
        WithdrawalInput::parse(&json!({"withdraw":true, "origin":issue, "reason":reason})).unwrap();
    withdraw_with(&q.orch, &callback("thread-run"), &q.request.id, input)
        .await
        .unwrap();

    let settled = get(&q.orch, &q.request.id).await.unwrap().unwrap();
    assert_eq!(settled.state, RequestState::Failed);
    assert_eq!(settled.attempts.len(), 1);
    let attempt = &settled.attempts[0];
    assert_eq!(attempt.id, q.attempt.id);
    assert_eq!(attempt.outcome, Some(RequestAttemptOutcome::Failed));
    let report = attempt.report.as_ref().unwrap();
    assert_eq!(report["phase"], "before_dispatch");
    assert_eq!(report["not_run_reason"], "withdrawn_by_owner");
    assert!(!store::attempt_granted(db, &attempt.id).await.unwrap());

    assert_eq!(settled.requesters.len(), 1);
    let contribution = &settled.requesters[0];
    assert_eq!(contribution.origin_uri, issue);
    assert_withdrawing_agent(&q.orch, contribution, "thread-run").await;
    let withdrawal = contribution.withdrawal.as_ref().unwrap();
    assert_eq!(withdrawal.withdrawer_uri, thread);
    assert_eq!(withdrawal.reason.as_deref(), Some(reason));
    q.replay_owner_notice("settled", "passive", "withdrawn by you before it was sent")
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_act_whose_scratch_is_lost_is_refused_as_missing_before_any_command() {
    let q = queued().await;
    q.resolve(Resolution::Done, TeardownReason::Done).await;
    q.assert_still_owed().await;
    assert!(q.scratch_retired().await);
    assert!(q.scratch_row().await.unwrap().closed_at.is_none());

    q.orch
        .db
        .local
        .execute(
            "UPDATE node_scratches SET closed_at=?2 WHERE id=?1",
            (q.scratch_id.clone(), chrono::Utc::now().timestamp_millis()),
        )
        .await
        .unwrap();

    match q.consumer_grant().await {
        Err(ScratchRefusal::Held(failure, _)) => {
            assert_eq!(failure, HeldRunInputFailure::ScratchMissing)
        }
        Err(other) => panic!("refused for another reason: {other:?}"),
        Ok(_) => panic!("a lost scratch was supplied"),
    }

    let held = NodeScratchGrant {
        scratch_id: q.scratch_id.clone(),
        owner_uri: NODE.into(),
        head_commit: Some(q.head.clone()),
        manifest_digest: None,
        head_seq: q.head_seq,
        ceiling_bytes: 1 << 20,
        require_exact_head: true,
        holder_address: None,
        accepted_snapshot: None,
    };
    match replica::prepare(
        &q.executor.replicas,
        Some(&q.executor.transport),
        &held,
        q.executor.writer,
    )
    .await
    {
        Err(refusal) => assert_eq!(refusal.failure, HeldScratchFailure::Missing, "{refusal}"),
        Ok(_) => panic!("the executor prepared a lost scratch"),
    }
    assert!(!holds_file(&q.executor.root, INPUT));

    assert_eq!(q.maintain().await, 0);
    assert!(q.commit_exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blocked_scratch_settles_without_asking_the_operator_again() {
    let q = queued().await;
    q.consumer
        .context()
        .report(
            &q.orch,
            "scratch-blocked",
            ConsumerReport {
                outcome: RequestAttemptOutcome::Failed,
                document: json!({
                    "verified": true,
                    "ran": false,
                    "notRunReason": HeldRunInputFailure::ScratchBlocked,
                    "output": "",
                    "cellRequestId": "request",
                    "cellAttemptId": &q.attempt.id,
                    "detail": "sync or undo the changes to `stray.txt`",
                }),
                settled: true,
                built_commit: None,
            },
        )
        .await
        .unwrap();
    let settled = get(&q.orch, &q.request.id).await.unwrap().unwrap();
    assert_eq!(settled.state, RequestState::Failed);
    assert!(settled.requesters.iter().all(|filer| !filer.active));
    let text = wait::render_outcome(&settled);
    assert!(
        text.contains("`stray.txt`") && text.contains("Clear what is listed above"),
        "{text}"
    );
    assert!(!text.contains("reopened"), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn exact_scratch_contention_settles_and_refiling_requires_a_fresh_approval() {
    use cairn_common::executor_protocol::ExecutorMessage;
    let q = queued().await;
    let store = cairn_core_base::jj::project_store_dir(&q.orch.config_dir, &q.repo);
    let jj = cairn_core_base::jj::environment(&q.orch.jj_binary_path, &q.orch.config_dir);
    cairn_core_base::jj::ensure_store_initialized(&jj, &store, &q.repo).unwrap();
    let frozen = &q.attempt.acceptance.fenced_command.as_ref().unwrap().act;
    let filing = || {
        let mut filing = input(
            RequestKind::FencedCommand,
            None,
            "retry after scratch contention",
        );
        filing.target = Some(json!({"command":"printf fresh", "executor":frozen.executor_id}));
        filing
    };
    let callback = callback("run");
    let encoded = fenced_command::encode_act(frozen).unwrap();
    let (_, mut grant) = q.consumer_grant().await.unwrap().unwrap();
    grant.require_exact_head = false;
    let resident = replica::prepare(
        &q.executor.replicas,
        Some(&q.executor.transport),
        &grant,
        "writer",
    )
    .await
    .unwrap()
    .held_by_resident("terminal/vectors", "writer");
    grant.require_exact_head = true;
    let contention = replica::prepare(
        &q.executor.replicas,
        Some(&q.executor.transport),
        &grant,
        "exact",
    )
    .await
    .err()
    .expect("the accepted attempt races the resident");
    assert_eq!(contention.failure, HeldScratchFailure::InUse);

    let mut messages = q
        .orch
        .fleet
        .attach_reported_machine_for_test(&frozen.executor_id, &[]);
    let wrong_device = q
        .orch
        .fleet
        .probe_exact_scratch(&frozen.executor_id, "different-device", &q.scratch_id)
        .await
        .unwrap_err();
    assert!(wrong_device.contains("changed devices"), "{wrong_device}");
    q.orch
        .fleet
        .set_test_filing_floor(&frozen.executor_id, PeerProtocol::CURRENT);
    let mut answer_probe = async || loop {
        if let ExecutorMessage::ExactScratchProbe {
            correlation_id,
            scratch_id,
            executor_id,
            generation,
        } = tokio::time::timeout(Duration::from_secs(10), messages.recv())
            .await
            .expect("the filing sends its scratch probe")
            .unwrap()
        {
            assert_eq!(scratch_id, q.scratch_id);
            let probe = replica::scratch_filing_probe(&q.executor.replicas, &scratch_id).await;
            let finite_holders_only = probe.as_ref().is_ok_and(|probe| probe.finite_holders_only);
            q.orch.fleet.handle_executor_message(
                &executor_id,
                generation,
                ExecutorMessage::ExactScratchProbeResult {
                    correlation_id,
                    result: probe.map(|probe| probe.blockers),
                    scratch_id,
                    finite_holders_only,
                },
            );
            break;
        }
    };
    let (probe, ()) = tokio::join!(file(&q.orch, &callback, filing()), answer_probe());
    let refusal = probe.unwrap_err();
    assert!(
        refusal.contains("No approval was filed") && refusal.contains("terminal/vectors"),
        "{refusal}"
    );

    for _ in 0..2 {
        q.consumer
            .context()
            .report(
                &q.orch,
                "scratch-contention",
                ConsumerReport {
                    outcome: RequestAttemptOutcome::Failed,
                    document: json!({
                        "verified": true,
                        "ran": false,
                        "notRunReason": "scratchInUse",
                        "output": "",
                        "cellRequestId": "request",
                        "cellAttemptId": &q.attempt.id,
                        "detail": contention.to_string(),
                    }),
                    settled: true,
                    built_commit: None,
                },
            )
            .await
            .unwrap();
    }
    let settled = get(&q.orch, &q.request.id).await.unwrap().unwrap();
    assert_eq!(settled.state, RequestState::Failed);
    assert_eq!(settled.attempts.len(), 1);
    assert!(
        q.orch
            .db
            .local
            .query_opt(
                "SELECT settled FROM request_attempts WHERE id=?1",
                (q.attempt.id.clone(),),
                |row| row.i64(0),
            )
            .await
            .unwrap()
            == Some(1)
    );
    let open = store::list_requests(
        &q.orch.db.local,
        cairn_core::authorization::WORKSPACE_ID,
        &cairn_common::requests::RequestFilter {
            status: Some(RequestState::Open),
            kind: Some(RequestKind::FencedCommand),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert!(open.is_empty());
    assert!(settled.fulfilled_by_attempt.is_none());
    assert!(settled.requesters.iter().all(|filer| !filer.active));
    let text = wait::render_outcome(&settled);
    assert!(
        text.contains("Nothing ran") && text.contains("terminal/vectors"),
        "{text}"
    );
    assert!(!text.contains("reopened"), "{text}");
    let (blocked, ()) = tokio::join!(file(&q.orch, &callback, filing()), answer_probe());
    assert!(blocked.unwrap_err().contains("terminal/vectors"));
    let cards = store::list_requests(
        &q.orch.db.local,
        cairn_core::authorization::WORKSPACE_ID,
        &cairn_common::requests::RequestFilter {
            kind: Some(RequestKind::FencedCommand),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].id, settled.id);
    let wakes = q
        .orch
        .db
        .local
        .query_opt(
            "SELECT COUNT(*) FROM request_outbox WHERE request_id=?1 AND kind='wake'",
            (q.request.id.clone(),),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(wakes, Some(1));

    replica::finish(
        &q.executor.replicas,
        Some(&q.executor.transport),
        resident,
        "writer",
    )
    .await;
    let supplied = replica::prepare(
        &q.executor.replicas,
        Some(&q.executor.transport),
        &grant,
        "exact",
    )
    .await
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(supplied.tree.join(INPUT)).unwrap(),
        VECTORS
    );
    let tree = supplied.tree.clone();
    drop(supplied);

    std::fs::write(tree.join("stray.txt"), "never synced back").unwrap();
    let (dirty, ()) = tokio::join!(file(&q.orch, &callback, filing()), answer_probe());
    let dirty = dirty.unwrap_err();
    assert!(
        dirty.contains("No approval was filed") && dirty.contains("`stray.txt`"),
        "{dirty}"
    );
    std::fs::remove_file(tree.join("stray.txt")).unwrap();
    std::fs::create_dir_all(tree.join("clone/.git")).unwrap();

    let (refiled, ()) = tokio::join!(file(&q.orch, &callback, filing()), answer_probe());
    let publicly_filed = refiled.unwrap();
    assert!(publicly_filed.created);
    assert_eq!(publicly_filed.request.state, RequestState::Open);
    assert!(publicly_filed.request.attempts.is_empty());
    assert!(publicly_filed.scratch_notice.is_none());

    let mut ordinary = grant.clone();
    ordinary.require_exact_head = false;
    let holder = replica::prepare(
        &q.executor.replicas,
        Some(&q.executor.transport),
        &ordinary,
        "finite-batch",
    )
    .await
    .unwrap();
    let (while_held, ()) = tokio::join!(file(&q.orch, &callback, filing()), answer_probe());
    let while_held = while_held.unwrap();
    for reply in [
        wait::filed_summary(&while_held, &[]),
        wait::filed_reply(&while_held, &[]).0,
    ] {
        assert!(reply.contains("finite-batch"), "{reply}");
        assert!(reply.contains("command may wait"), "{reply}");
        assert!(reply.contains("private tree"), "{reply}");
    }
    drop(holder);
    let mut contribution = settled.requesters[0].clone();
    contribution.active = true;
    let fresh = store::file_request_from_issue(
        &q.orch.db.local,
        &store::NormalizedRequest {
            workspace_id: cairn_core::authorization::WORKSPACE_ID.into(),
            kind: RequestKind::FencedCommand,
            target: Some(encoded.clone()),
            target_identity: frozen.executor_id.clone(),
            coalescing_key: Some(fenced_command::coalescing_key(&encoded)),
            contribution,
        },
        Some(0),
        now(),
    )
    .await
    .unwrap();
    assert!(fresh.created);
    assert_ne!(fresh.request.id, settled.id);
    assert_eq!(fresh.request.state, RequestState::Open);
    assert!(fresh.request.attempts.is_empty());
    refresh_facts(&q.orch, &fresh.request.id).await.unwrap();
    let card = get(&q.orch, &fresh.request.id).await.unwrap().unwrap();
    let accepted = accept_as(
        &q.orch,
        &card,
        device_owner(chrono::Utc::now().timestamp_millis()),
    )
    .await
    .unwrap();
    let attempt = &accepted.attempts[0];
    assert_ne!(attempt.id, q.attempt.id);
    dispatch_accepted(&q.orch, &attempt.authorization_event_id)
        .await
        .unwrap();
    let context = q.consumer.context();
    assert_eq!(context.acceptance().attempt_id, attempt.id);
    context
        .report(
            &q.orch,
            "temporary-sync",
            ConsumerReport {
                outcome: RequestAttemptOutcome::Failed,
                document: json!({
                    "verified": true,
                    "ran": false,
                    "notRunReason": HeldRunInputFailure::TemporarySyncFailure,
                    "output": "",
                    "cellRequestId": "request",
                    "cellAttemptId": attempt.id,
                }),
                settled: true,
                built_commit: None,
            },
        )
        .await
        .unwrap();
    let reopened = get(&q.orch, &fresh.request.id).await.unwrap().unwrap();
    assert_eq!(reopened.state, RequestState::Open);
    assert!(reopened.requesters.iter().any(|filer| filer.active));

    let second = accept_as(
        &q.orch,
        &reopened,
        device_owner(chrono::Utc::now().timestamp_millis()),
    )
    .await
    .unwrap();
    let retry = second
        .attempts
        .iter()
        .find(|candidate| Some(&candidate.id) == second.current_attempt.as_ref())
        .unwrap();
    assert_ne!(retry.id, attempt.id);
    dispatch_accepted(&q.orch, &retry.authorization_event_id)
        .await
        .unwrap();
    let accepted = retry.acceptance.fenced_command.as_ref().unwrap();
    let (_, fresh_grant) = fenced_command::consumer::node_scratch(&q.orch, accepted, &retry.id)
        .await
        .unwrap()
        .unwrap();
    let prepared = replica::prepare(
        &q.executor.replicas,
        Some(&q.executor.transport),
        &fresh_grant,
        "fresh",
    )
    .await
    .unwrap();
    let output = std::process::Command::new("sh")
        .arg("-c")
        .arg(r#"cat "$TMPDIR/query-vectors.json""#)
        .env("TMPDIR", &prepared.tree)
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, VECTORS.as_bytes());
    replica::finish(
        &q.executor.replicas,
        Some(&q.executor.transport),
        prepared,
        "fresh",
    )
    .await;
    q.consumer
        .context()
        .report(
            &q.orch,
            "fresh-executed",
            report(RequestAttemptOutcome::Done, true, true),
        )
        .await
        .unwrap();
    assert_eq!(
        get(&q.orch, &fresh.request.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        RequestState::Done
    );
}

const ACCEPTED_EXECUTOR: &str = "accepted-scratch-executor";

#[derive(Clone, Default)]
struct GrantLog {
    received: Arc<Mutex<Vec<(PreStartAttemptProof, DispatchKind)>>>,
    unrun: Option<Arc<Mutex<Vec<PreStartAttempt>>>>,
}

impl GrantLog {
    fn holding_attempts_unrun() -> Self {
        Self {
            unrun: Some(Arc::default()),
            ..Self::default()
        }
    }

    fn received(&self) -> Vec<(PreStartAttemptProof, DispatchKind)> {
        self.received.lock().unwrap().clone()
    }

    fn unrun_count(&self) -> usize {
        self.unrun.as_ref().unwrap().lock().unwrap().len()
    }

    fn take_unrun(&self) -> Vec<PreStartAttempt> {
        std::mem::take(&mut *self.unrun.as_ref().unwrap().lock().unwrap())
    }
}

async fn attach_accepted_executor(seed: &SeededScratch, home: &Path) -> cairn_exec::Fleet {
    attach_logged_executor(seed, home, GrantLog::default()).await
}

async fn attach_logged_executor(
    seed: &SeededScratch,
    home: &Path,
    log: GrantLog,
) -> cairn_exec::Fleet {
    use cairn_common::executor_protocol::{
        accepted_scratch_pre_start_proof, ExecutorMessage, ObjectChannelCredential,
        ProcessSandboxMode, ResidencyRuntimeConfig,
    };
    use cairn_fleet::enrollment::ExecutorHello;
    use cairn_fleet::handle::ListenerFleetExt as _;
    use std::sync::atomic::{AtomicU64, Ordering};

    let orch = &seed.orch;
    let runner_device_id = orch.anon_device_manager.device_id();
    cairn_fleet::initialization::load_authoritative(orch).unwrap();
    let generation = Arc::new(AtomicU64::new(0));
    let snapshot_generation = generation.clone();
    let fleet = orch.fleet.clone();
    let executor_home = home.to_owned();
    let runtime = cairn_exec::blocking::offload(move || {
        cairn_exec::ExecutorRuntime::new(executor_home).with_established_occupancy_lineage()
    })
    .await
    .with_snapshot_callback(move |_, snapshot, health| {
        fleet.handle_executor_message(
            ACCEPTED_EXECUTOR,
            snapshot_generation.load(Ordering::Acquire),
            ExecutorMessage::SnapshotUpdated { snapshot, health },
        );
    });
    let pool = cairn_exec::blocking::offload(move || {
        cairn_exec::Fleet::with_durable_results(runtime).unwrap()
    })
    .await;
    let (_, machine) = cairn_fleet::testing::fleet_entry_at(
        ACCEPTED_EXECUTOR,
        std::env::consts::OS,
        0,
        &[],
        cairn_fleet::unix_time_ms(),
    );
    let identity = machine.identity.clone();
    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let link = orch
        .fleet
        .attach_advertised_executor(
            ExecutorHello::simulated((*machine.advertisement).clone()),
            send,
            true,
        )
        .unwrap();
    generation.store(link, Ordering::Release);
    orch.fleet
        .set_test_filing_floor(ACCEPTED_EXECUTOR, PeerProtocol::CURRENT);
    let (bearer_token, expires_at_unix_ms) = orch
        .object_plane
        .issue_credential(
            ACCEPTED_EXECUTOR,
            &identity.device_id,
            &runner_device_id,
            link,
            cairn_fleet::unix_time_ms(),
        )
        .unwrap();
    pool.configure_object_channel_for_peer(
        Some(ObjectChannelCredential {
            base_url: seed.object_url.clone(),
            bearer_token,
            expires_at_unix_ms,
        }),
        ACCEPTED_EXECUTOR.into(),
        link,
        Some(PeerProtocol::CURRENT),
    );
    let fleet = orch.fleet.clone();
    pool.spawn_room_publisher(move |seq, room| {
        fleet.handle_executor_message(ACCEPTED_EXECUTOR, link, ExecutorMessage::Room { seq, room });
        true
    });
    let executor = pool.clone();
    let fleet = orch.fleet.clone();
    cairn_common::task::spawn(async move {
        let post = move |message| fleet.handle_executor_message(ACCEPTED_EXECUTOR, link, message);
        while let Some(frame) = receive.recv().await {
            match frame {
                ExecutorMessage::Offer { entry_id, summary } => {
                    let executor = executor.clone();
                    let answer = cairn_exec::blocking::offload(move || {
                        executor.answer_offer(entry_id, &summary)
                    })
                    .await;
                    for frame in answer.frames() {
                        post(frame);
                    }
                }
                ExecutorMessage::Lost { entry_id } => {
                    if let Some(request_id) = executor.release_claim(&entry_id) {
                        executor.release_request_identity(&request_id);
                    }
                }
                ExecutorMessage::Granted {
                    entry_id,
                    config,
                    request,
                    mut batch,
                    ..
                } => {
                    let proof = accepted_scratch_pre_start_proof(
                        &runner_device_id,
                        ACCEPTED_EXECUTOR,
                        &config,
                        &request,
                        batch.as_ref(),
                    )
                    .unwrap();
                    assert!(
                        proof.is_some() || request.attempt_id.ends_with("-unsandboxed"),
                        "the accepted grant must carry a snapshot selector"
                    );
                    // WHY: only macOS applies a refusing profile, and a test process may already
                    // be inside one, so the floored run is stood in for and its refusal reported.
                    let floored = batch.as_mut().is_some_and(|batch| {
                        let floored = batch.sandbox_mode == ProcessSandboxMode::CredentialFloor;
                        if floored {
                            batch.sandbox_mode = ProcessSandboxMode::OperatorUnsandboxed;
                            batch.containment = None;
                        }
                        floored
                    });
                    let reserve = executor.clone();
                    let granted = request.clone();
                    let residency = batch
                        .as_ref()
                        .and_then(|batch| batch.execution_residency.clone());
                    let received = log.received.clone();
                    let pre_start = cairn_exec::blocking::offload(move || {
                        let claimed = reserve.consume_attempt_claim(&entry_id, &granted);
                        let kind = if claimed {
                            DispatchKind::Fresh
                        } else {
                            DispatchKind::Recovery
                        };
                        let attempt = proof.map(|proof| {
                            received.lock().unwrap().push((proof.clone(), kind));
                            reserve
                                .retained_results()
                                .pre_start()
                                .unwrap()
                                .engage(proof, kind)
                                .unwrap()
                                .expect("the durable account must admit this grant")
                        });
                        reserve.configure(config);
                        if !claimed {
                            assert!(reserve.bind_request_identity(&granted.request_id));
                            assert!(reserve
                                .admit_unclaimed_grant(&entry_id, &granted, residency.as_ref())
                                .is_ok());
                        }
                        attempt
                    })
                    .await;
                    if let Some(unrun) = &log.unrun {
                        unrun.lock().unwrap().extend(pre_start);
                        let executor = executor.clone();
                        cairn_exec::blocking::offload(move || {
                            executor.release_unrun_grant(&request);
                        })
                        .await;
                        continue;
                    }
                    let pre_start = pre_start.map(Arc::new);
                    let hold =
                        executor.hold_granted_attempt(&request.request_id, &request.attempt_id);
                    let executor = executor.clone();
                    let post = post.clone();
                    cairn_common::task::spawn(async move {
                        let request_id = request.request_id.clone();
                        let attempt_id = request.attempt_id.clone();
                        let repository = request.repository.identity();
                        let command = request.command.clone();
                        let mut outcome = executor
                            .run_granted_accounted(request, batch, pre_start.clone())
                            .await;
                        if floored {
                            report_profile_refusal(&command, &mut outcome);
                        }
                        let retained = outcome.clone();
                        cairn_exec::blocking::offload(move || {
                            if let Some(pre_start) = pre_start {
                                pre_start.finish_before_start().unwrap();
                            }
                            executor.retain_result(hold, repository, retained);
                        })
                        .await;
                        post(ExecutorMessage::Result {
                            request_id,
                            attempt_id,
                            outcome,
                        });
                    });
                }
                ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    config,
                    operation,
                    granted_entry_id,
                    ..
                } => {
                    let executor = executor.clone();
                    let post = post.clone();
                    cairn_common::task::spawn(async move {
                        if let ResidencyRuntimeConfig::Install(config) = config {
                            let executor = executor.clone();
                            cairn_exec::blocking::offload(move || executor.configure(config)).await;
                        }
                        let result = executor
                            .operate_residency(operation, granted_entry_id)
                            .await;
                        post(ExecutorMessage::ResidencyResponse {
                            correlation_id,
                            result,
                        });
                    });
                }
                ExecutorMessage::SnapshotRequest { correlation_id } => {
                    let executor = executor.clone();
                    let (snapshot, health) = cairn_exec::blocking::offload(move || {
                        (executor.snapshot(), executor.substrate_report())
                    })
                    .await;
                    post(ExecutorMessage::SnapshotResponse {
                        correlation_id,
                        snapshot,
                        health,
                    });
                }
                ExecutorMessage::CancelPreStart {
                    nonce,
                    request_id,
                    attempt_id,
                } => {
                    let executor = executor.clone();
                    let cancelled = cairn_exec::blocking::offload(move || {
                        executor.cancel_granted_before_start(&request_id, &attempt_id)
                    })
                    .await
                    .unwrap();
                    post(ExecutorMessage::PreStartCancelled { nonce, cancelled });
                }
                ExecutorMessage::Cancel { request_id, .. } => {
                    let executor = executor.clone();
                    cairn_exec::blocking::offload(move || executor.cancel_request(&request_id))
                        .await;
                }
                ExecutorMessage::ResultAck {
                    request_id,
                    attempt_id,
                } => {
                    let executor = executor.clone();
                    cairn_exec::blocking::offload(move || {
                        executor.acknowledge_result(&request_id, &attempt_id)
                    })
                    .await;
                }
                _ => {}
            }
        }
    });
    pool
}

fn report_profile_refusal(
    command: &str,
    outcome: &mut cairn_common::executor_protocol::CellOutcome,
) {
    use cairn_common::executor_protocol::{CellOutcome, ProcessBatchItemOutcome};
    let CellOutcome::Completed { output, .. } = outcome else {
        return;
    };
    let mut items: Vec<ProcessBatchItemOutcome> = serde_json::from_str(output).unwrap();
    for item in &mut items {
        item.profile_refusal =
            cairn_sandbox::recognize_refusal(command, item.exit_code, &item.body);
    }
    *output = serde_json::to_string(&items).unwrap();
}

async fn accept_scratch_command(seed: &SeededScratch, command: String) -> OperatorRequest {
    accept_scratch_act(seed, command, Some(FencedCommandSandbox::Unsandboxed)).await
}

async fn accept_scratch_act(
    seed: &SeededScratch,
    command: String,
    sandbox: Option<FencedCommandSandbox>,
) -> OperatorRequest {
    let mut target = act();
    target.node = NODE.into();
    target.branch = BRANCH.into();
    target.commit = seed.commit.clone();
    target.executor_id = ACCEPTED_EXECUTOR.into();
    target.device_id = format!("device-{ACCEPTED_EXECUTOR}");
    target.command = command;
    target.sandbox = sandbox;
    let card = super::fenced_command_acceptance::file_fenced_act(&seed.orch, target).await;
    accept_as(
        &seed.orch,
        &card,
        device_owner(chrono::Utc::now().timestamp_millis()),
    )
    .await
    .unwrap()
}

async fn observe_request(
    orch: &Orchestrator,
    accepted: &OperatorRequest,
    mut ready: impl FnMut(&OperatorRequest) -> bool,
) -> OperatorRequest {
    let mut next = tokio::time::interval(Duration::from_millis(10));
    let mut latest = accepted.clone();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            next.tick().await;
            latest = get(orch, &accepted.id).await.unwrap().unwrap();
            if ready(&latest) {
                break;
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        let standing = orch.fleet.operator_act_state(&accepted.attempts[0].id);
        panic!("request did not reach the expected state: {standing:?}\n{latest:#?}")
    });
    latest
}

async fn dispatch_scratch_command(orch: &Orchestrator, accepted: &OperatorRequest) {
    dispatch_accepted(orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
}

async fn wait_for_scratch_holder(
    orch: &Orchestrator,
    waiter: &OperatorRequest,
    holder: &OperatorRequest,
) {
    let attempt = &waiter.attempts[0];
    let waiting = observe_request(orch, waiter, |current| {
        current.attempts[0].outcome.is_some()
            || orch
                .fleet
                .operator_act_state(&attempt.id)
                .is_some_and(|state| {
                    state["state"] == "preparing"
                        && state["sentence"]
                            .as_str()
                            .is_some_and(|sentence| sentence.contains(&holder.uri))
                })
    })
    .await;
    if waiting.attempts[0].outcome.is_some() {
        let holder = get(orch, &holder.id).await.unwrap().unwrap();
        panic!(
            "waiter {} settled before reporting a scratch wait: {:?}; holder {}: {:?}",
            waiter.uri, waiting.report, holder.uri, holder.report
        );
    }
}

fn shell_path(path: &Path) -> String {
    format!("'{}'", path.to_str().unwrap().replace('\'', "'\"'\"'"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_default_sandbox_run_is_rerun_only_while_its_accepted_scratch_stands() {
    let seed = seed_scratch().await;
    let orch = &seed.orch;
    let store_dir = cairn_core_base::jj::project_store_dir(&orch.config_dir, &seed.repo);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    cairn_core_base::jj::ensure_store_initialized(&jj, &store_dir, &seed.repo).unwrap();
    orch.operator_requests
        .register(fenced_command::consumer::FencedCommandConsumer::new())
        .unwrap();
    let home = seed.temp.path().join(ACCEPTED_EXECUTOR);
    let _executor = attach_accepted_executor(&seed, &home).await;
    let runs = seed.temp.path().join("runs");
    let refused = |name: &str, body: &str| {
        format!(
            "set -eu; sleep 0; printf '{name}\\n' >> {runs}\n{body}\n\
             printf 'log: Cannot run while sandboxed\\n'; exit 64",
            runs = shell_path(&runs),
        )
    };

    let writes = accept_scratch_act(
        &seed,
        refused(
            "writes",
            r#"test ! -e "$TMPDIR/later.txt"; printf 'delta\n' > "$TMPDIR/writes.txt""#,
        ),
        None,
    )
    .await;
    let reads = accept_scratch_act(
        &seed,
        refused("reads", r#"test ! -e "$TMPDIR/later.txt""#),
        None,
    )
    .await;

    let accepted_head = owner::load(&orch.db.local, &seed.scratch.id)
        .await
        .unwrap()
        .unwrap();
    let ceiling = owner::ceiling_bytes(orch, &seed.scratch.project_id)
        .await
        .unwrap();
    let other = Replicas::new(seed.temp.path().join("other-writer"));
    let transport = seed
        .builder
        .transport
        .clone()
        .with_protocol(Some(PeerProtocol::CURRENT));
    let prepared = replica::prepare(
        &other,
        Some(&transport),
        &accepted_head.grant(ceiling),
        seed.builder.writer,
    )
    .await
    .unwrap();
    std::fs::write(prepared.tree.join("later.txt"), "unaccepted\n").unwrap();
    replica::finish(&other, Some(&transport), prepared, seed.builder.writer).await;
    let moved = owner::load(&orch.db.local, &seed.scratch.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(moved.head_seq, accepted_head.head_seq + 1);

    for (accepted, log) in [(&reads, "reads\n"), (&writes, "reads\nwrites\n")] {
        dispatch_scratch_command(orch, accepted).await;
        let done = observe_request(orch, accepted, |r| r.attempts[0].outcome.is_some()).await;
        assert_eq!(std::fs::read_to_string(&runs).unwrap(), log);
        let evidence = &done.attempts[0].report.as_ref().unwrap()["evidence"];
        assert_eq!(evidence["exitCode"], 64, "{evidence}");
        assert_eq!(evidence["sandbox"], "credentialFloor", "{evidence}");
        let detail = evidence["detail"].as_str().unwrap();
        assert!(
            detail.contains("did not run it again with no sandbox")
                && detail.contains("private copy"),
            "{detail}"
        );
    }

    let stands = accept_scratch_act(
        &seed,
        refused(
            "stands",
            r#"test -e "$TMPDIR/later.txt"
            if test -e "$TMPDIR/own.txt"; then exit 0; fi
            printf 'own\n' > "$TMPDIR/own.txt""#,
        ),
        None,
    )
    .await;
    dispatch_scratch_command(orch, &stands).await;
    let done = observe_request(orch, &stands, |r| r.attempts[0].outcome.is_some()).await;
    let evidence = &done.attempts[0].report.as_ref().unwrap()["evidence"];
    assert_eq!(evidence["exitCode"], 0, "{evidence}");
    assert_eq!(evidence["sandbox"], "operatorUnsandboxed", "{evidence}");
    assert_eq!(
        std::fs::read_to_string(&runs).unwrap(),
        "reads\nwrites\nstands\nstands\n"
    );
}

fn initialize_project_store(seed: &SeededScratch) {
    let orch = &seed.orch;
    let store_dir = cairn_core_base::jj::project_store_dir(&orch.config_dir, &seed.repo);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    cairn_core_base::jj::ensure_store_initialized(&jj, &store_dir, &seed.repo).unwrap();
}

async fn post_executor_account(
    orch: &Orchestrator,
    executor: &cairn_exec::Fleet,
) -> Vec<PreStartAttemptProof> {
    let executor = executor.clone();
    let (snapshot, health) =
        cairn_exec::blocking::offload(move || (executor.snapshot(), executor.substrate_report()))
            .await;
    let dormant = snapshot.pre_start_attempts.clone();
    orch.fleet.handle_executor_message(
        ACCEPTED_EXECUTOR,
        orch.fleet.link_generation(ACCEPTED_EXECUTOR).unwrap(),
        cairn_common::executor_protocol::ExecutorMessage::SnapshotUpdated { snapshot, health },
    );
    dormant
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_runner_resends_only_the_wait_whose_rebuilt_grant_matches_its_proof() {
    let mut seed = seed_scratch().await;
    initialize_project_store(&seed);
    let home = seed.temp.path().join(ACCEPTED_EXECUTOR);
    let runs = seed.temp.path().join("runs");
    seed.orch
        .operator_requests
        .register(fenced_command::consumer::FencedCommandConsumer::new())
        .unwrap();
    let sent = GrantLog::holding_attempts_unrun();
    attach_logged_executor(&seed, &home, sent.clone()).await;
    let waiting = accept_scratch_command(
        &seed,
        format!(
            r#"set -eu; printf 'waiting\n' >> {}; cat "$TMPDIR/{INPUT}""#,
            shell_path(&runs)
        ),
    )
    .await;
    let started = accept_scratch_command(
        &seed,
        format!("printf 'started\\n' >> {}", shell_path(&runs)),
    )
    .await;
    for (index, accepted) in [&waiting, &started].into_iter().enumerate() {
        dispatch_scratch_command(&seed.orch, accepted).await;
        observe_request(&seed.orch, accepted, |_| sent.unrun_count() == index + 1).await;
    }
    let (original, kind) = sent.received()[0].clone();
    assert_eq!(original.attempt_id, waiting.attempts[0].id);
    assert_eq!(kind, DispatchKind::Fresh);
    let mut unrun = sent.take_unrun();
    assert_eq!(unrun.len(), 2);
    let possibly_started = unrun.pop().unwrap();
    assert!(
        cairn_exec::blocking::offload(move || possibly_started.begin_start(|| false).unwrap())
            .await
    );
    drop(unrun);

    let ceiling = owner::ceiling_bytes(&seed.orch, &seed.scratch.project_id)
        .await
        .unwrap();
    let builder = &seed.builder;
    let later = replica::prepare(
        &builder.replicas,
        Some(&builder.transport),
        &seed.scratch.grant(ceiling),
        builder.writer,
    )
    .await
    .unwrap();
    std::fs::write(later.tree.join(INPUT), "moved after acceptance\n").unwrap();
    replica::finish(
        &builder.replicas,
        Some(&builder.transport),
        later,
        builder.writer,
    )
    .await;
    let moved = owner::load(&seed.orch.db.local, &seed.scratch.id)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(moved.head_identity(), seed.scratch.head_identity());

    assert!(seed.orch.fleet.begin_runner_shutdown());
    let (restarted, consumer) = super::raw_act_recovery::restart(seed.orch.clone()).await;
    seed.orch = restarted;
    seed.object_url = serve_scratch(&seed.orch).await;
    let orch = &seed.orch;
    let resent = GrantLog::default();
    let executor = attach_logged_executor(&seed, &home, resent.clone()).await;
    assert_eq!(
        post_executor_account(orch, &executor).await,
        vec![original.clone()],
        "only the attempt that cannot have started is offered for resending"
    );

    consumer.recover(orch).await.unwrap();
    consumer.recover(orch).await.unwrap();
    let attempt = &waiting.attempts[0];
    observe_request(orch, &waiting, |current| {
        current.attempts[0].outcome.is_some()
            || orch
                .fleet
                .operator_act_state(&attempt.id)
                .is_some_and(|state| state["state"] == "completed")
    })
    .await;
    post_executor_account(orch, &executor).await;
    consumer.recover(orch).await.unwrap();

    assert_eq!(resent.received(), vec![(original, DispatchKind::Recovery)]);
    assert_eq!(std::fs::read_to_string(&runs).unwrap(), "waiting\n");
    for (accepted, outcome) in [
        (&waiting, RequestAttemptOutcome::Done),
        (&started, RequestAttemptOutcome::Inconclusive),
    ] {
        let settled = get(orch, &accepted.id).await.unwrap().unwrap();
        assert_eq!(settled.attempts.len(), 1);
        assert_eq!(settled.attempts[0].id, accepted.attempts[0].id);
        assert_eq!(
            settled.attempts[0].authorization_event_id,
            accepted.attempts[0].authorization_event_id
        );
        assert_eq!(
            settled.attempts[0].outcome,
            Some(outcome),
            "{:?}",
            settled.report
        );
    }
    let done = get(orch, &waiting.id).await.unwrap().unwrap();
    let evidence = &done.attempts[0].report.as_ref().unwrap()["evidence"];
    assert_eq!(evidence["exitCode"], 0, "{evidence}");
    assert_eq!(evidence["output"], VECTORS, "{evidence}");
}

#[tokio::test(flavor = "multi_thread")]
async fn accepted_scratch_waiter_uses_its_pinned_tree_and_publishes_only_its_delta() {
    let seed = seed_scratch().await;
    initialize_project_store(&seed);
    let orch = &seed.orch;
    let home = seed.temp.path().join(ACCEPTED_EXECUTOR);
    let root = cairn_common::executor_paths::ExecutorPaths::new(&home).scratch_trees();
    let replicas = Replicas::new(root);
    let ceiling = owner::ceiling_bytes(orch, &seed.scratch.project_id)
        .await
        .unwrap();
    let warm = replica::prepare(
        &replicas,
        Some(&seed.builder.transport),
        &seed.scratch.grant(ceiling),
        ACCEPTED_EXECUTOR,
    )
    .await
    .unwrap();
    std::fs::create_dir(warm.tree.join("node_modules")).unwrap();
    std::fs::write(warm.tree.join("node_modules/local-only"), "shared\n").unwrap();
    drop(warm);
    orch.operator_requests
        .register(fenced_command::consumer::FencedCommandConsumer::new())
        .unwrap();
    let executor = attach_accepted_executor(&seed, &home).await;

    let runs = seed.temp.path().join("runs");
    let release = seed.temp.path().join("release");
    let first = accept_scratch_command(
        &seed,
        format!(
            r#"set -eu; test -f "$TMPDIR/node_modules/local-only"
        printf 'first\n' >> {runs}
        until test -f {release}; do sleep 0.01; done
        printf 'live\n' > "$TMPDIR/{INPUT}"
        printf 'first delta\n' > "$TMPDIR/first.txt"
        exit 23"#,
            runs = shell_path(&runs),
            release = shell_path(&release),
        ),
    )
    .await;
    let second = accept_scratch_command(
        &seed,
        format!(
            r#"set -eu; printf 'second\n' >> {runs}
        test ! -e "$TMPDIR/node_modules"
        test ! -e "$TMPDIR/first.txt"
        cat "$TMPDIR/{INPUT}"
        printf 'incoming\n' > "$TMPDIR/{INPUT}"
        printf 'second delta\n' > "$TMPDIR/second.txt""#,
            runs = shell_path(&runs),
        ),
    )
    .await;
    let withdrawn = accept_scratch_command(
        &seed,
        format!("printf 'withdrawn\\n' >> {}", shell_path(&runs)),
    )
    .await;
    for accepted in [&first, &second, &withdrawn] {
        let attempt = &accepted.attempts[0];
        assert_eq!(
            attempt
                .acceptance
                .fenced_command
                .as_ref()
                .unwrap()
                .scratch_head
                .as_deref(),
            seed.scratch.head_identity(),
        );
    }
    dispatch_scratch_command(orch, &first).await;
    let holder = observe_request(orch, &first, |current| {
        current.attempts[0].outcome.is_some()
            || std::fs::read_to_string(&runs).is_ok_and(|log| log == "first\n")
    })
    .await;
    assert!(holder.attempts[0].outcome.is_none(), "{:?}", holder.report);
    assert_eq!(std::fs::read_to_string(&runs).unwrap(), "first\n");
    dispatch_scratch_command(orch, &withdrawn).await;
    wait_for_scratch_holder(orch, &withdrawn, &first).await;
    assert_eq!(std::fs::read_to_string(&runs).unwrap(), "first\n");

    let refusal = withdraw_with(
        orch,
        &callback("run"),
        &first.id,
        WithdrawalInput::parse(&json!({"withdraw":true})).unwrap(),
    )
    .await
    .err()
    .expect("a running command cannot be withdrawn as never started");
    assert!(refusal.contains("before startup"), "{refusal}");
    let holder = get(orch, &first.id).await.unwrap().unwrap();
    assert!(holder.attempts[0].outcome.is_none());
    assert!(holder
        .requesters
        .iter()
        .all(|filer| filer.withdrawal.is_none()));

    withdraw_with(
        orch,
        &callback("run"),
        &withdrawn.id,
        WithdrawalInput::parse(&json!({"withdraw":true})).unwrap(),
    )
    .await
    .unwrap();
    let withdrawn_done =
        observe_request(orch, &withdrawn, |r| r.attempts[0].outcome.is_some()).await;
    dispatch_scratch_command(orch, &second).await;
    wait_for_scratch_holder(orch, &second, &first).await;
    assert_eq!(std::fs::read_to_string(&runs).unwrap(), "first\n");
    std::fs::write(&release, "").unwrap();

    let first_done = observe_request(orch, &first, |r| r.attempts[0].outcome.is_some()).await;
    let second_done = observe_request(orch, &second, |r| r.attempts[0].outcome.is_some()).await;
    for (accepted, settled) in [
        (&first, &first_done),
        (&second, &second_done),
        (&withdrawn, &withdrawn_done),
    ] {
        assert_eq!(settled.attempts.len(), 1);
        assert_eq!(settled.attempts[0].id, accepted.attempts[0].id);
    }
    assert_eq!(std::fs::read_to_string(&runs).unwrap(), "first\nsecond\n");

    let first_report = &first_done.attempts[0].report.as_ref().unwrap()["evidence"];
    let second_report = &second_done.attempts[0].report.as_ref().unwrap()["evidence"];
    assert_eq!(first_report["ran"], true, "{first_report}");
    assert_eq!(first_report["exitCode"], 23, "{first_report}");
    assert_eq!(second_report["ran"], true, "{second_report}");
    assert_eq!(second_report["exitCode"], 0, "{second_report}");
    assert_eq!(second_report["output"], VECTORS);
    let shared = wait::render_outcome(&first_done);
    let private = wait::render_outcome(&second_done);
    assert!(
        shared.contains("shared scratch") && shared.contains("node_modules"),
        "{shared}"
    );
    assert!(
        private.contains("private scratch")
            && private.contains("node_modules")
            && private.contains("did not see"),
        "{private}"
    );
    assert!(
        private.contains("conflict") && private.contains(INPUT),
        "{private}"
    );
    assert_eq!(withdrawn_done.state, RequestState::Withdrawn);
    let withdrawn_attempt = &withdrawn_done.attempts[0];
    assert_eq!(
        withdrawn_attempt.outcome,
        Some(RequestAttemptOutcome::Failed)
    );
    let withdrawal_report = withdrawn_attempt.report.as_ref().unwrap();
    assert_eq!(withdrawal_report["phase"], "before_start");
    assert_eq!(withdrawal_report["not_run_reason"], "withdrawn_by_filer");
    assert!(withdrawn_done
        .requesters
        .iter()
        .any(|filer| filer.withdrawal.is_some()));
    assert!(withdrawn_done.fulfilled_by_attempt.is_none());

    let current = owner::load(&orch.db.local, &seed.scratch.id)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(current.head_identity(), seed.scratch.head_identity());
    use cairn_core::internal::node_scratch::cas;
    let manifest = cas::load(orch, &current).await.unwrap();
    let live_input = manifest.get(INPUT.as_bytes()).unwrap();
    let live_bytes = cas::get_bytes(orch, &live_input.oid, live_input.size)
        .await
        .unwrap();
    assert_eq!(live_bytes.as_ref(), b"live\n");

    let reader = Replicas::new(seed.temp.path().join("published-scratch"));
    let transport = seed
        .builder
        .transport
        .clone()
        .with_protocol(Some(PeerProtocol::CURRENT));
    let mut grant = current.grant(ceiling);
    grant.require_exact_head = true;
    let published = replica::prepare(&reader, Some(&transport), &grant, seed.builder.writer)
        .await
        .unwrap();
    let read = |file: &str| std::fs::read_to_string(published.tree.join(file)).unwrap();
    assert_eq!(read(INPUT), "live\n");
    assert_eq!(read("first.txt"), "first delta\n");
    assert_eq!(read("second.txt"), "second delta\n");
    let sibling = std::fs::read_dir(&published.tree)
        .unwrap()
        .find_map(|entry| {
            let path = entry.unwrap().path();
            (std::fs::read_to_string(&path).as_deref().ok() == Some("incoming\n")).then_some(path)
        })
        .expect("the incoming conflicting content survived");
    assert!(
        private.contains(sibling.file_name().unwrap().to_str().unwrap()),
        "{private}"
    );

    let stopped = accept_scratch_command(
        &seed,
        format!(
            "printf 'stopped\\n' >> {}; while :; do sleep 1; done",
            shell_path(&runs)
        ),
    )
    .await;
    let after_stop = accept_scratch_command(
        &seed,
        format!("printf 'after stop\\n' >> {}", shell_path(&runs)),
    )
    .await;
    dispatch_scratch_command(orch, &stopped).await;
    observe_request(orch, &stopped, |r| {
        r.attempts[0].outcome.is_some()
            || std::fs::read_to_string(&runs).is_ok_and(|s| s.ends_with("stopped\n"))
    })
    .await;
    dispatch_scratch_command(orch, &after_stop).await;
    wait_for_scratch_holder(orch, &after_stop, &stopped).await;
    let holder_cell = fenced_command::consumer::receipt_id(&stopped.attempts[0].id);
    assert!(cairn_exec::blocking::offload(move || executor.cancel_request(&holder_cell)).await);
    let stopped_done = observe_request(orch, &stopped, |r| r.attempts[0].outcome.is_some()).await;
    assert_eq!(
        stopped_done.attempts[0].outcome,
        Some(RequestAttemptOutcome::Inconclusive)
    );
    let after_stop_done =
        observe_request(orch, &after_stop, |r| r.attempts[0].outcome.is_some()).await;
    let after_stop_report = &after_stop_done.attempts[0].report.as_ref().unwrap()["evidence"];
    assert_eq!(after_stop_done.attempts.len(), 1);
    assert_eq!(after_stop_done.attempts[0].id, after_stop.attempts[0].id);
    assert_eq!(after_stop_report["exitCode"], 0, "{after_stop_report}");
    assert_eq!(
        std::fs::read_to_string(&runs).unwrap(),
        "first\nsecond\nstopped\nafter stop\n",
    );
}
