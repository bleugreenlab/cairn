use cairn_core::operator_requests::fenced_command::commit_pin::reconcile;
use cairn_core::operator_requests::fenced_command::commit_pin::testing::*;
use std::future::Future;
use std::time::{Duration, SystemTime};

#[tokio::test]
async fn accepted_commit_checks_out_after_retirement_and_reclamation() {
    let source = tempfile::tempdir().unwrap();
    let repo = source.path();
    git(repo, &["init", "-b", "main"]).unwrap();
    git(repo, &["config", "user.name", "Cairn"]).unwrap();
    git(repo, &["config", "commit.gpgsign", "false"]).unwrap();
    git(repo, &["config", "user.email", "test@example.invalid"]).unwrap();
    git(repo, &["commit", "--allow-empty", "-m", "base"]).unwrap();
    let base = git(repo, &["rev-parse", "HEAD"]).unwrap().trim().to_owned();
    git(repo, &["switch", "-c", "filing"]).unwrap();
    std::fs::write(repo.join("accepted.txt"), "approved content").unwrap();
    git(repo, &["add", "accepted.txt"]).unwrap();
    git(repo, &["commit", "-m", "approved"]).unwrap();
    let commit = git(repo, &["rev-parse", "HEAD"]).unwrap().trim().to_owned();
    assert!(stage(repo, "request", "acceptance", "filing")
        .await
        .is_err());

    let staged = stage(repo, "request", "acceptance", &commit).await.unwrap();
    let mut cleanup = Box::pin(reconcile(repo, |_| async { Ok(false) }));
    assert!(
        std::future::poll_fn(|cx| {
            use std::task::Poll;
            Poll::Ready(cleanup.as_mut().poll(cx).is_pending())
        })
        .await
    );
    drop(cleanup);
    drop(staged);
    assert!(stage(repo, "request", "acceptance", &base).await.is_err());
    assert_eq!(
        reconcile(repo, |pin| {
            assert_eq!(pin.request_id, "request");
            assert_eq!(pin.acceptance_id, "acceptance");
            assert_eq!(pin.commit, commit);
            async { Ok(true) }
        })
        .await
        .unwrap(),
        0
    );
    git(repo, &["switch", "main"]).unwrap();
    git(repo, &["branch", "-D", "filing"]).unwrap();
    git(repo, &["reflog", "expire", "--expire=now", "--all"]).unwrap();
    let reclaim = || {
        cairn_core_base::jj::reclaim_unreachable_objects(
            &repo.join(".git"),
            SystemTime::now() + Duration::from_secs(60),
            Duration::ZERO,
        )
        .unwrap()
    };
    reclaim();

    let executor = tempfile::tempdir().unwrap();
    git(executor.path(), &["init", "-b", "main"]).unwrap();
    git(
        executor.path(),
        &["fetch", "--no-tags", repo.to_str().unwrap(), &commit],
    )
    .unwrap();
    git(executor.path(), &["switch", "--detach", &commit]).unwrap();
    assert_eq!(
        git(executor.path(), &["rev-parse", "HEAD"]).unwrap().trim(),
        commit
    );
    assert_eq!(
        std::fs::read_to_string(executor.path().join("accepted.txt")).unwrap(),
        "approved content"
    );

    assert!(
        reconcile(repo, |_| async { Err("ledger unavailable".into()) })
            .await
            .is_err()
    );
    assert_eq!(reconcile(repo, |_| async { Ok(false) }).await.unwrap(), 1);
    reclaim();
    assert!(git(repo, &["cat-file", "-t", &commit]).is_err());
}
