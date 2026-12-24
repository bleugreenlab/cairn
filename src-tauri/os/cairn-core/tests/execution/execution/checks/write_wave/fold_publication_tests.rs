use cairn_core::execution::checks::write_wave::{
    fold_fixer_delta, format_unpublished_fixes, FixerFold, FixerFoldFailure,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::runs::publication::testing::{orchestrator, straddle, Straddle, FEATURE_JOB};
use cairn_core_base::jj::tests::{git, git_stdout};
use cairn_core_base::run_context::RunContext;
use std::path::Path;

fn add_origin(fx: &Straddle, origin: &Path) {
    git(
        &fx.repository,
        &["remote", "add", "origin", &origin.to_string_lossy()],
    );
}

fn origin_tip(origin: &Path) -> String {
    git_stdout(
        origin,
        &[
            "for-each-ref",
            "--format=%(objectname)",
            "refs/heads/feature",
        ],
    )
}

async fn open_pull_request(orch: &Orchestrator) {
    orch.db
        .local
        .execute(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status,
                is_local, opened_at, updated_at)
             VALUES ('mr', ?1, 'project', 'issue-1', 'PR', 'feature', 'main', 'open', 0, 1, 1)",
            (FEATURE_JOB.to_string(),),
        )
        .await
        .unwrap();
}

async fn fold(
    orch: &Orchestrator,
    fx: &Straddle,
) -> cairn_core::runs::publication::PublishedSlotDelta {
    let run_context = RunContext {
        run_id: "run-feature".into(),
        job_id: FEATURE_JOB.into(),
        exec_seq: Some(1),
        issue_id: Some("issue-1".into()),
        issue_number: Some(1),
        thread_id: None,
        project_id: "project".into(),
        project_key: "proj".into(),
        job_name: None,
        agent_config_id: None,
    };
    let since = chrono::Utc::now().timestamp_millis();
    match fold_fixer_delta(
        orch,
        FixerFold {
            run_context: &run_context,
            repo_root: &fx.repository,
            cwd: "/unused",
            request: &fx.request,
            store_dir: fx.store(),
            delta: &fx.delta,
            fixer: "fmt",
        },
        since,
    )
    .await
    {
        Ok(published) => published,
        Err(FixerFoldFailure::Refused(why) | FixerFoldFailure::Retryable(why)) => {
            panic!("the fold lands: {why}")
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_fold_reaches_origin_only_for_an_open_pull_request() {
    for open in [true, false] {
        let Some(fx) = straddle(None, &[("mine.rs", "formatted\n")]).await else {
            eprintln!("skipping a_fold_reaches_origin: jj not resolvable");
            return;
        };
        let origin = tempfile::tempdir().unwrap();
        git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
        add_origin(&fx, origin.path());
        let orch = orchestrator(&fx).await;
        if open {
            open_pull_request(&orch).await;
        }

        let published = fold(&orch, &fx).await;
        assert_eq!(fx.bookmark(), published.commit);
        assert_eq!(published.unpublished, None);
        assert_eq!(
            format_unpublished_fixes(std::slice::from_ref(&published)),
            None
        );
        let expected = if open { published.commit.as_str() } else { "" };
        assert_eq!(origin_tip(origin.path()), expected, "open={open}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_fold_whose_push_fails_keeps_its_commit_and_says_so() {
    let Some(fx) = straddle(None, &[("mine.rs", "formatted\n")]).await else {
        eprintln!("skipping a_fold_whose_push_fails: jj not resolvable");
        return;
    };
    add_origin(&fx, &fx.repository.join("no-such-origin.git"));
    let orch = orchestrator(&fx).await;
    open_pull_request(&orch).await;

    let published = fold(&orch, &fx).await;
    assert_eq!(fx.bookmark(), published.commit, "the sealed fix stands");
    assert_eq!(fx.blob(&published.commit, "mine.rs"), "formatted");
    let line = format_unpublished_fixes(std::slice::from_ref(&published))
        .expect("the failed push is named");
    assert!(line.contains(&published.commit[..12]), "{line}");
    assert!(
        line.contains("open pull request does not have it"),
        "{line}"
    );

    let mut pushed = published.clone();
    pushed.unpublished = None;
    assert_eq!(
        format_unpublished_fixes(&[published.clone(), pushed.clone()]),
        None,
        "a later push carried it"
    );
    pushed.paths.clear();
    assert!(
        format_unpublished_fixes(&[published, pushed]).is_some(),
        "a fold that landed nothing pushed nothing"
    );
}
