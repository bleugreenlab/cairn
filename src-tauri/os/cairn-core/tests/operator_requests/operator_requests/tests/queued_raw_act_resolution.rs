use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use cairn_common::executor_protocol::{
    HeldScratchFailure, NodeScratchGrant, PeerProtocol, ScratchWriteBackOutcome,
};
use cairn_common::requests::{HeldRunInputFailure, OperatorRequest, RequestAttempt};
use cairn_exec::node_scratch::{self as replica, Replicas, ScratchTransport};

use super::fenced_command_acceptance::{accept_as, act, device_owner, filed_with};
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

async fn queued() -> Queued {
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = axum::Router::new().nest_service(
        "/scratch",
        cairn_core::internal::node_scratch::plane::router(orch.clone()),
    );
    cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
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
            transport: ScratchTransport::new(format!("http://{address}"), token),
            writer,
        }
    };
    let builder = machine("builder-machine", "wa");
    let mut executor = machine("exec-1", "wb");
    executor.transport = executor
        .transport
        .with_protocol(Some(PeerProtocol::CURRENT));

    let ceiling = owner::ceiling_bytes(&orch, &scratch.project_id).await;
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
    let head = scratch
        .head_commit
        .clone()
        .expect("the write-back set a head");

    let mut filed = act();
    filed.node = NODE.into();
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

    let inputs = store::held_run_inputs(&orch.db.local, &attempt.id)
        .await
        .unwrap()
        .expect("acceptance holds the act's inputs");
    let held = inputs.scratch.as_ref().expect("the node had a scratch");
    assert_eq!(held.id, scratch.id);
    assert_eq!(held.head.as_deref(), Some(head.as_str()));
    assert_eq!(held.sequence, scratch.head_seq);
    assert_eq!(inputs.commit, commit);
    assert_eq!(
        git_stdout(
            &repo,
            &[
                "for-each-ref",
                "--format=%(objectname)",
                "refs/cairn/operator-requests/"
            ]
        ),
        commit,
        "acceptance staged a private root for the exact commit"
    );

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

    let checkout = q.temp.path().join("exec-1-checkout");
    std::fs::create_dir_all(&checkout).unwrap();
    git(&checkout, &["init", "-q", "-b", "main"]);
    git(
        &checkout,
        &[
            "fetch",
            "-q",
            "--no-tags",
            q.repo.to_str().unwrap(),
            &q.commit,
        ],
    );
    git(&checkout, &["switch", "-q", "--detach", &q.commit]);
    assert_eq!(git_stdout(&checkout, &["rev-parse", "HEAD"]), q.commit);
    let supplied = replica::prepare(
        &q.executor.replicas,
        Some(&q.executor.transport),
        &grant,
        q.executor.writer,
    )
    .await
    .expect("the executor is supplied the accepted head");
    assert_eq!(
        std::fs::read_to_string(supplied.tree.join(INPUT)).unwrap(),
        VECTORS
    );
    let runs = q.temp.path().join("runs");
    let frozen = &q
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
        &q.executor.replicas,
        Some(&q.executor.transport),
        supplied,
        q.executor.writer,
    )
    .await;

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
    let thread = "cairn://p/project/devops";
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
            let result = replica::exact_blockers(&q.executor.replicas, &scratch_id).await;
            q.orch.fleet.handle_executor_message(
                &executor_id,
                generation,
                ExecutorMessage::ExactScratchProbeResult {
                    correlation_id,
                    result,
                    scratch_id,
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
