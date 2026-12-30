use cairn_core::internal::env;
use cairn_core::internal::publication_port::StartRequest;
use cairn_publications::{
    desktop, live_targets_at, merge_starts_a_publication, new_publication, requeue_request,
    require_on_default_branch, validate, Publication, DESKTOP_RELEASE,
};

#[test]
fn a_start_is_validated_before_anything_is_written() {
    let ok = StartRequest {
        trigger: "manual".into(),
        ..StartRequest::default()
    };
    assert!(validate(&ok).is_ok());
    let cases = [
        (
            StartRequest {
                kind: Some("docker".into()),
                ..ok.clone()
            },
            "kind",
        ),
        (
            StartRequest {
                commit: Some("abc".into()),
                ..ok.clone()
            },
            "commit",
        ),
        (
            StartRequest {
                force: vec!["mips".into()],
                ..ok.clone()
            },
            "force",
        ),
        (
            StartRequest {
                tool: Some("codex".into()),
                ..ok.clone()
            },
            "tool",
        ),
        (
            StartRequest {
                kind: Some("toolPin".into()),
                ..ok.clone()
            },
            "tool",
        ),
        (
            StartRequest {
                kind: Some("toolPin".into()),
                tool: Some("rm".into()),
                ..ok.clone()
            },
            "tool",
        ),
    ];
    for (request, key) in cases {
        let error = validate(&request).unwrap_err();
        assert!(error.contains(key), "{error}");
    }
    assert!(validate(&StartRequest {
        kind: Some("toolPin".into()),
        tool: Some("codex".into()),
        ..ok
    })
    .is_ok());
}

#[tokio::test]
async fn live_targets_read_external_git_targets_at_commit() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repository");
    std::fs::create_dir(&repo).unwrap();
    let git = |args: &[&str]| {
        let out = env::git().current_dir(&repo).args(args).output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    git(&["init", "--initial-branch=main"]);
    std::fs::create_dir(repo.join(".cairn")).unwrap();
    let config = repo.join(".cairn/config.yaml");
    std::fs::write(
        &config,
        "publish:\n  liveTargets:\n    - x86_64-unknown-linux-gnu\n",
    )
    .unwrap();
    git(&["add", "."]);
    git(&[
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.invalid",
        "commit",
        "-m",
        "config",
    ]);
    let commit = git(&["rev-parse", "HEAD"]);
    std::fs::write(&config, "publish:\n  liveTargets: []\n").unwrap();
    let store = dir.path().join("store");
    let backend = store.join(".jj/repo/store");
    std::fs::create_dir_all(&backend).unwrap();
    for target in [
        repo.join(".git"),
        std::path::PathBuf::from("../../../../repository/.git"),
    ] {
        std::fs::write(backend.join("git_target"), target.to_str().unwrap()).unwrap();
        let in_tree = cairn_core::config::project_source_context::ProjectSourceContext {
            project_id: "project-1".into(),
            project_key: "P".into(),
            checkout: repo.clone(),
            workspace: None,
            stored_default_branch: None,
        };
        assert_eq!(
            live_targets_at(in_tree, &store, &commit).await.unwrap(),
            ["x86_64-unknown-linux-gnu"]
        );
    }
}

#[test]
fn only_a_commit_on_the_default_branch_is_ever_published() {
    let sha = "d".repeat(40);
    assert_eq!(require_on_default_branch(&sha, "main", Ok(true)), Ok(()));
    require_on_default_branch(&sha, "main", Ok(false)).unwrap_err();
    require_on_default_branch(&sha, "main", Err("unknown commit".into())).unwrap_err();
}

#[test]
fn a_requeued_desktop_release_keeps_its_accepted_commit_act_and_version() {
    let accepted = "a".repeat(40);
    let row = |mode: &str| Publication {
        id: "pub-d".into(),
        project_id: "p".into(),
        kind: DESKTOP_RELEASE.into(),
        commit: Some(accepted.clone()),
        protocol: None,
        trigger: "accepted".into(),
        requested_by: Some("operator".into()),
        force_targets: vec![],
        tool: None,
        plan: None,
        mode: mode.into(),
        state: "running".into(),
        summary: None,
        created_at: 1,
        ended_at: None,
        live_targets: vec![],
        act_id: Some("act-1".into()),
        version: Some("1.2.3".into()),
        start_key: None,
        channel: "stable".into(),
    };
    let request = requeue_request(&row("live"));
    assert_eq!(
        (
            request.kind.as_deref(),
            request.commit.as_deref(),
            request.act_id.as_deref(),
            request.version.as_deref(),
            request.trigger.as_str(),
            request.rehearsal,
        ),
        (
            Some(DESKTOP_RELEASE),
            Some(accepted.as_str()),
            Some("act-1"),
            Some("1.2.3"),
            "accepted",
            false
        )
    );
    validate(&request).unwrap();
    let again = new_publication("p", &request, accepted.clone(), vec![]);
    assert_eq!(
        (
            again.mode.as_str(),
            again.act_id.as_deref(),
            again.version.as_deref()
        ),
        ("live", Some("act-1"), Some("1.2.3"))
    );
    let rehearsal = requeue_request(&row("shadow"));
    assert!(rehearsal.rehearsal);
    assert_eq!(
        new_publication("p", &rehearsal, accepted, vec![]).mode,
        "shadow"
    );
}

#[test]
fn a_merge_starts_a_publication_only_when_its_commit_lists_live_targets() {
    const LINUX: &str = "x86_64-unknown-linux-gnu";
    assert!(!merge_starts_a_publication(&[]));
    assert!(merge_starts_a_publication(&[LINUX.to_string()]));
}

#[test]
fn the_release_lag_fires_when_the_clock_crosses_48_hours() {
    let hour = 60 * 60 * 1000;
    let landed = Some(1_000 * hour);
    let at = |hours: i64| 1_000 * hour + hours * hour;
    assert_eq!(
        desktop::release_lag("1.2.3", landed, false, false, at(47)),
        None
    );
    let notice = desktop::release_lag("1.2.3", landed, false, false, at(49)).unwrap();
    assert!(notice.contains("Cairn 1.2.3 for 49 hours"), "{notice}");
    assert_eq!(
        desktop::release_lag("1.2.3", landed, true, false, at(49)),
        None
    );
    assert_eq!(
        desktop::release_lag("1.2.3", landed, false, true, at(49)),
        None
    );
    assert_eq!(
        desktop::release_lag("1.2.3", None, false, false, at(500)),
        None
    );
}
