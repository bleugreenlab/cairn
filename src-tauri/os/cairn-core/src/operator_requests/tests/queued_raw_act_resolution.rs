//! Request 285 of cairn/9344, end to end against real inputs: a raw run
//! request filed from an issue's builder is accepted while its machine is
//! busy, outlives the issue's resolution and teardown with its exact commit
//! and its node scratch intact, and is then supplied exactly; once it settles,
//! both are released. A held request whose scratch is lost is refused, with
//! its typed reason, before any command could start.
//!
//! The repository is a real Git repository whose accepted commit is reachable
//! only from the filing branch. The scratch is written and read by two
//! `cairn_exec` replicas over loopback HTTP against the runner's own `scratch`
//! router, as `node_scratch::sync_tests` does. The stand-in consumer replaces
//! placement and the executor cell: the grant is the real consumer's, the
//! executor's preparation of it is the real one, and the frozen command runs
//! once in a plain `sh` with the cell's working directory and `$TMPDIR`. The
//! cell's own refusal before spawn is `cairn-exec`'s
//! `held_scratch_without_a_channel_refuses_before_shell_spawn`.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use cairn_common::executor_protocol::{
    HeldScratchFailure, NodeScratchGrant, ScratchWriteBackOutcome,
};
use cairn_common::requests::{HeldRunInputFailure, OperatorRequest, RequestAttempt};
use cairn_exec::node_scratch::{self as replica, Replicas, ScratchTransport};

use super::fenced_command_acceptance::{accept_as, act, device_owner, filed_with};
use super::*;
use crate::execution::teardown::{cleanup_issue_jobs, TeardownReason, TeardownScope};
use crate::issues::status::{resolve_terminal, StopFailure};
use crate::node_scratch::owner::{self, ScratchOwner};
use crate::transitions::Resolution;
use cairn_core_base::jj::tests::{git, git_stdout, init_project};
use fenced_command::consumer::ScratchRefusal;

const NODE: &str = "cairn://p/project/1/1/builder";
const BRANCH: &str = "agent/project-1-builder-1";
const INPUT: &str = "query-vectors.json";
const VECTORS: &str = "[[0.1,0.2],[0.3,0.4]]\n";
/// The accepted program. It reads its input from `$TMPDIR` before anything
/// else, and records each run in `$RUNS`, outside the scratch.
const PROGRAM: &str = "set -eu\nvectors=$(cat \"$TMPDIR/query-vectors.json\")\nprintf 'ran\\n' >> \"$RUNS\"\nprintf 'vectors: %s\\n' \"$vectors\"\n";
const COMMAND: &str = "sh rank.sh";

struct Machine {
    root: PathBuf,
    replicas: Replicas,
    transport: ScratchTransport,
    writer: &'static str,
}

/// An accepted raw act from issue 1's builder, claimed for placement and not
/// sent, with everything a test reads afterwards.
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
    /// The act's machine, which has never held this scratch.
    executor: Machine,
}

async fn queued() -> Queued {
    let orch = fixture().await;
    let temp = tempfile::tempdir().unwrap();

    // The accepted commit is reachable only from the filing branch.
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
    let app = axum::Router::new()
        .nest_service("/scratch", crate::node_scratch::plane::router(orch.clone()));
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
    let executor = machine("exec-1", "wb");

    // The builder's batch leaves the input in its `$TMPDIR`.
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
    // The press binds the scratch as it stands then.
    consumer
        .facts
        .lock()
        .unwrap()
        .fenced_command
        .as_mut()
        .unwrap()
        .scratch_head = Some(head.clone());
    // The operator sees the real head on the card it accepts. Otherwise
    // the head changing from empty to populated must ask again.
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

    // Its machine is busy: claimed for placement, never sent.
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
    /// The resolution a merge or a status write runs, then the teardown its
    /// caller runs after it.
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

    /// The branch goes, as retirement deletes it, and nothing else names the
    /// commit but the private root.
    fn retire_branch(&self) {
        git(&self.repo, &["branch", "-D", BRANCH]);
        git(&self.repo, &["reflog", "expire", "--expire=now", "--all"]);
    }

    /// Maintenance's root reconciliation, with its own ledger predicate, then
    /// an object reclamation of everything unreachable. The roots it removed.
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

    // Replay without deleting the delivery receipt, as after a crash between
    // inserting the direct message and acknowledging the outbox item.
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

    /// What the act's dispatch asks for: the real consumer's scratch grant.
    async fn consumer_grant(
        &self,
    ) -> Result<Option<(owner::NodeScratch, NodeScratchGrant)>, ScratchRefusal> {
        let accepted = self.attempt.acceptance.fenced_command.as_ref().unwrap();
        fenced_command::consumer::node_scratch(&self.orch, accepted, &self.attempt.id).await
    }

    /// The act is still owed, under the press the operator made.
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

/// Merged while the act waits for its machine: the issue, its jobs and its
/// branch end; maintenance and periodic cleanup run; the act keeps its press,
/// its exact commit and its exact scratch, and its owner is told once. Sent
/// after all of that, it also survives a close before its executor's first
/// input fetch. The machine checks out the accepted commit from an
/// independent object database and is supplied the accepted file, and the
/// frozen command runs once there, reading both. Once it settles, the root
/// and the scratch go.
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
    // Teardown reached the scratch: retired from its node, so nothing can
    // write it or rebind it, and kept for the act.
    assert!(q.scratch_retired().await);
    assert!(q.scratch_row().await.unwrap().closed_at.is_none());
    assert!(owner::open_by_uri(db, NODE).await.unwrap().is_none());

    q.retire_branch();
    assert_eq!(q.maintain().await, 0, "the held root is not reclaimed");
    assert!(
        q.commit_exists(),
        "the accepted commit survives reclamation"
    );
    crate::node_scratch::lifecycle::close_ended(&q.orch).await;
    assert!(q.scratch_row().await.unwrap().closed_at.is_none());
    q.assert_still_owed().await;
    assert_eq!(q.retained_notices().await, 1, "one continuation notice");
    q.replay_owner_notice("run_retained", "queue", "withdraw it before")
        .await;

    // The machine frees up: the send is fenced by the recorded resolution and
    // passes, because a merge keeps the press.
    crate::operator_requests::resolution::mark_granted(&q.orch, &q.attempt.id, &q.claim, now())
        .await
        .unwrap();

    // No scratch or repository fetch has taken place on this executor yet.
    // A close at this point must not revoke the marked attempt or its inputs.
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

    // The machine's checkout of the exact commit, from its own object store.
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
    // Its `$TMPDIR`, materialized at the accepted head from the authority.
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
    // The frozen command, once, in that checkout with that `$TMPDIR`.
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
    crate::node_scratch::lifecycle::close_ended(&q.orch).await;
    assert!(
        q.scratch_row()
            .await
            .is_none_or(|scratch| scratch.closed_at.is_some()),
        "the settled act's scratch is released"
    );
    assert_eq!(q.retained_notices().await, 1);
}

/// Done while the act waits, so it is kept; then the authority loses the
/// scratch it was holding. The consumer refuses the dispatch as a missing
/// input, and the executor, sent the held grant anyway, refuses it as missing
/// before its replica holds the file: no fallback to an empty `$TMPDIR`. That
/// a refused preparation spawns no shell is the cell's, tested in `cairn-exec`.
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

    // Refused is not settled: the root stays until the act's outcome does.
    assert_eq!(q.maintain().await, 0);
    assert!(q.commit_exists());
}
