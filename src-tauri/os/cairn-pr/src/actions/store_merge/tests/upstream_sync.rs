use super::*;
use cairn_core::internal::orchestrator::upstream_merge;
use cairn_core_base::storage::RowExt as _;

const PROJECT: &str = "proj-1";

fn advance_upstream(fx: &MergeFixture, parent: &str, file: &str, content: &str) -> String {
    let commit = commit_on(
        fx,
        &[parent],
        &[(file, content)],
        &format!("upstream {file}"),
    );
    set_upstream(fx, &commit);
    commit
}

fn set_upstream(fx: &MergeFixture, commit: &str) {
    git(
        fx._proj.path(),
        &["update-ref", "refs/remotes/upstream/main", commit],
    );
    cairn_core_base::jj::import_remote_bookmark(&fx.jj, &fx.store, "upstream", "main")
        .unwrap()
        .expect("upstream's main imports");
    fx.orch.upstream_sync().observe_for_test(PROJECT, commit);
}

fn push_origin_main(fx: &MergeFixture, commit: &str) {
    git(
        fx._proj.path(),
        &["push", "-q", "origin", &format!("{commit}:refs/heads/main")],
    );
}

fn commit_on(fx: &MergeFixture, parents: &[&str], files: &[(&str, &str)], message: &str) -> String {
    commit_on_removing(fx, parents, files, &[], message)
}

fn commit_on_removing(
    fx: &MergeFixture,
    parents: &[&str],
    files: &[(&str, &str)],
    removed: &[&str],
    message: &str,
) -> String {
    let repo = fx._proj.path();
    let index = tempfile::tempdir().unwrap();
    let index = index.path().join("index");
    let plumb = |args: &[&str], input: Option<&str>| -> String {
        use std::io::Write as _;
        let mut child = cairn_core::internal::env::git()
            .args(args)
            .env("GIT_INDEX_FILE", &index)
            .env("GIT_AUTHOR_NAME", "Up")
            .env("GIT_AUTHOR_EMAIL", "up@e.com")
            .env("GIT_COMMITTER_NAME", "Up")
            .env("GIT_COMMITTER_EMAIL", "up@e.com")
            .current_dir(repo)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.unwrap_or_default().as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "git {args:?} failed");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    plumb(&["read-tree", parents[0]], None);
    for (file, content) in files {
        let blob = plumb(&["hash-object", "-w", "--stdin"], Some(content));
        plumb(
            &[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("100644,{blob},{file}"),
            ],
            None,
        );
    }
    for file in removed {
        plumb(&["update-index", "--force-remove", "--", file], None);
    }
    let tree = plumb(&["write-tree"], None);
    let mut args = vec!["commit-tree", tree.as_str()];
    for parent in parents {
        args.extend(["-p", *parent]);
    }
    args.extend(["-m", message]);
    plumb(&args, None)
}

fn push_and_observe_fork(fx: &MergeFixture, old: &str, new: &str) {
    push_origin_main(fx, new);
    cairn_vcs::record_origin_bookmarks(
        &fx.store,
        &[cairn_vcs::OriginRecord {
            branch: "main".into(),
            expected: Some(old.into()),
            target: Some(new.into()),
            advance_local_from: Some(vec![old.into()]),
        }],
        "test: observe moved fork",
    )
    .unwrap();
}

fn origin_main(fx: &MergeFixture) -> String {
    git_stdout(&fx.origin_path, &["rev-parse", "main"])
}

fn origin_parents(fx: &MergeFixture, commit: &str) -> Vec<String> {
    git_stdout(
        &fx.origin_path,
        &["rev-list", "--parents", "-n", "1", commit],
    )
    .split_whitespace()
    .skip(1)
    .map(str::to_string)
    .collect()
}

async fn count(fx: &MergeFixture, sql: &str) -> i64 {
    fx.orch
        .db
        .local
        .query_opt_i64(sql, ())
        .await
        .unwrap()
        .unwrap_or_default()
}

async fn sync(fx: &MergeFixture) {
    use cairn_config::library::{test_support, LibraryKind};

    test_support::write_item(
        &fx.orch.config_dir,
        LibraryKind::Agent,
        "agent",
        include_str!("../../../../../../packs/core/agents/agent.md"),
    );
    settled(fx).await;
    upstream_merge::attempt(&fx.orch, &fx.orch.db.local, PROJECT)
        .await
        .unwrap();
}

async fn settled(fx: &MergeFixture) {
    for _ in 0..600 {
        if !fx.orch.upstream_sync().sync_in_flight_for_test(PROJECT) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("a spawned upstream sync attempt never finished");
}

fn upstream_bookmarks(fx: &MergeFixture) -> String {
    fx.jj
        .run(
            &fx.store,
            &[
                "bookmark",
                "list",
                "--all-remotes",
                "--ignore-working-copy",
                "-T",
                "if(remote == \"upstream\", name ++ \"@upstream \" ++ tracked ++ \"\\n\", \"\")",
            ],
            "list upstream bookmarks",
        )
        .unwrap()
}

#[test]
#[serial_test::serial(jj)]
fn a_fork_syncs_by_fast_forward_or_merge_and_a_conflict_opens_one_issue() {
    let Some(bin) = jj_bin() else { return };
    cairn_core::internal::stack_headroom::within_budget(
        "upstream sync attempt",
        move || async move {
            let fx =
                setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
            let db = fx.orch.db.local.clone();
            db.execute(
            "UPDATE projects SET upstream_full_name = 'up/repo', upstream_default_branch = 'main',
                    upstream_tracking = 1 WHERE id = ?1",
            params![PROJECT],
        )
        .await
        .unwrap();
            cairn_core::threads::crud::create(
                &db,
                cairn_core::models::CreateThread {
                    parent_thread_id: None,
                    project_id: PROJECT.to_string(),
                    name: Some("release-train".to_string()),
                    jurisdiction: None,
                    definition: None,
                    model: None,
                },
            )
            .await
            .unwrap();
            let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();

            let first = advance_upstream(&fx, &base, "up1.rs", "one\n");
            sync(&fx).await;
            assert_eq!(origin_main(&fx), base, "auto-sync off lands nothing");

            fx.orch.upstream_sync().fail_for_test(PROJECT);
            cairn_core::internal::orchestrator::upstream_sync::set_auto_sync(
                &fx.orch, PROJECT, true,
            )
            .await
            .unwrap();
            sync(&fx).await;
            assert_eq!(origin_main(&fx), base, "an unobserved tip is not synced");
            fx.orch.upstream_sync().observe_for_test(PROJECT, &first);

            sync(&fx).await;
            assert_eq!(
                origin_main(&fx),
                first,
                "a behind-only fork mirrors upstream"
            );
            assert_eq!(origin_parents(&fx, &first), vec![base.clone()]);
            assert_eq!(
                upstream_bookmarks(&fx).trim(),
                "main@upstream false",
                "syncing never tracks upstream or adds a bookmark"
            );

            let fork = push_main_outside_cairn(&fx, "fork1.rs");
            let second = advance_upstream(&fx, &first, "up2.rs", "two\n");
            sync(&fx).await;
            let merged = origin_main(&fx);
            let episodes = db
                .query_all(
                    "SELECT state || ': ' || reason FROM upstream_sync_episodes",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(
                origin_parents(&fx, &merged),
                vec![fork.clone(), second.clone()],
                "origin main {merged}, fork {fork}; episodes: {episodes:?}"
            );
            assert_eq!(
                count(
                    &fx,
                    "SELECT COUNT(*) FROM merge_attempt_events WHERE state = 'executing'
                  AND detail LIKE '{\"publication\":%\"shape\":\"merge\"%'
                  AND detail LIKE '%\"subject\":{\"upstreamSync\":%'"
                )
                .await,
                1,
                "the merge is journaled as a merge publication of an upstream sync"
            );
            assert_eq!(
                count(&fx, "SELECT COUNT(*) FROM upstream_sync_episodes").await,
                0
            );
            sync(&fx).await;
            assert_eq!(origin_main(&fx), merged);

            let sync_title = "Sync with upstream: merge up/repo@main into main";
            let planted = cairn_core::issues::mutations::create_issue_in_project(
                &fx.orch,
                "proj",
                sync_title.to_string(),
                None,
                Some(vec![upstream_merge::SYNC_ISSUE_LABEL.to_string()]),
                None,
                None,
                None,
                cairn_core_base::issues::authorship::installation_machine_authorship(
                    "someone-else",
                    1,
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .issue_id;

            let clash = push_main_outside_cairn(&fx, "clash.rs");
            let third = advance_upstream(&fx, &second, "clash.rs", "upstream\n");
            sync(&fx).await;
            assert_eq!(
                origin_main(&fx),
                clash,
                "a conflicting sync leaves main alone"
            );
            let issues =
                "SELECT COUNT(*) FROM issues i JOIN upstream_sync_episodes e ON e.issue_id = i.id";
            let open_issues = "SELECT COUNT(DISTINCT i.id) FROM issues i
                             JOIN upstream_sync_episodes e ON e.issue_id = i.id
                            WHERE i.status NOT IN ('merged', 'closed', 'done')";
            let posts = "SELECT COUNT(*) FROM messages WHERE content LIKE 'Syncing `main` with%'";
            assert_eq!(count(&fx, issues).await, 1);
            assert_eq!(count(&fx, posts).await, 1);
            let issue = db
                .query_opt_text("SELECT issue_id FROM upstream_sync_episodes", ())
                .await
                .unwrap()
                .unwrap();
            let description = db
                .query_opt_text(
                    "SELECT description FROM issues WHERE id = ?1",
                    params![issue.as_str()],
                )
                .await
                .unwrap()
                .unwrap();
            assert!(
                description.contains(&third) && description.contains("`clash.rs`"),
                "{description}"
            );
            assert!(
                description.contains("`cairn:~/upstream-sync`"),
                "the builder can resolve the conflict through Cairn: {description}"
            );
            assert_ne!(issue, planted, "a planted issue is not adopted");
            assert!(
                upstream_merge::is_sync_issue(&db, PROJECT, &issue)
                    .await
                    .unwrap(),
                "its pull request lands merge-shaped"
            );

            let threads = "SELECT COUNT(*) FROM threads";
            let thread_count = count(&fx, threads).await;
            db.execute_script(
                "UPDATE threads SET status = 'closed';
             UPDATE upstream_sync_episodes SET posted_at = NULL;
             DELETE FROM messages WHERE content LIKE 'Syncing `main` with%';",
            )
            .await
            .unwrap();
            sync(&fx).await;
            sync(&fx).await;
            assert_eq!(count(&fx, posts).await, 0, "no open thread is told nothing");
            assert_eq!(
                count(
                    &fx,
                    "SELECT COUNT(*) FROM upstream_sync_episodes WHERE posted_at IS NOT NULL"
                )
                .await,
                1,
                "the episode keeps its claim rather than retrying"
            );
            assert_eq!(
                count(&fx, threads).await,
                thread_count,
                "no thread is created"
            );
            assert_eq!(
                count(&fx, "SELECT COUNT(*) FROM threads WHERE status != 'closed'").await,
                0,
                "no thread is reopened"
            );
            db.execute("UPDATE threads SET status = 'active'", ())
                .await
                .unwrap();

            let titled = format!("SELECT COUNT(*) FROM issues WHERE title = '{sync_title}'");
            db.execute(
                "UPDATE upstream_sync_episodes SET issue_id = NULL, posted_at = NULL",
                (),
            )
            .await
            .unwrap();
            db.execute(
                "DELETE FROM messages WHERE content LIKE 'Syncing `main` with%'",
                (),
            )
            .await
            .unwrap();
            sync(&fx).await;
            assert_eq!(
                count(&fx, &titled).await,
                2,
                "no second sync issue is filed"
            );
            assert_eq!(
                db.query_opt_text("SELECT issue_id FROM upstream_sync_episodes", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some(issue.as_str()),
                "the filed issue is linked"
            );
            assert_eq!(count(&fx, posts).await, 1, "the owed post is made");

            let comments = format!("SELECT COUNT(*) FROM comments WHERE issue_id = '{issue}'");
            let comments_before = count(&fx, &comments).await;
            let fourth = advance_upstream(&fx, &third, "up4.rs", "four\n");
            sync(&fx).await;
            let fifth = advance_upstream(&fx, &fourth, "up5.rs", "five\n");
            sync(&fx).await;
            fx.orch.upstream_sync().sync_forget_for_test(PROJECT);
            sync(&fx).await;
            assert_eq!(count(&fx, &comments).await, comments_before + 2);
            assert_eq!(count(&fx, open_issues).await, 1);
            assert_eq!(count(&fx, posts).await, 1);
            assert_eq!(origin_main(&fx), clash);
            assert_eq!(
                count(
                    &fx,
                    "SELECT COUNT(*) FROM upstream_sync_episodes WHERE closed_at IS NULL"
                )
                .await,
                1
            );

            db.execute(
                "UPDATE issues SET status = 'closed' WHERE id = ?1",
                params![issue.as_str()],
            )
            .await
            .unwrap();
            advance_upstream(&fx, &fifth, "up6.rs", "six\n");
            sync(&fx).await;
            assert_eq!(count(&fx, open_issues).await, 0);
            assert_eq!(count(&fx, &titled).await, 2, "no replacement build");

            db.execute(
                "UPDATE issues SET status = 'active' WHERE id = ?1",
                params![issue.as_str()],
            )
            .await
            .unwrap();
            assert!(upstream_merge::is_sync_issue(&db, PROJECT, &issue)
                .await
                .unwrap());
            cairn_core::internal::orchestrator::upstream_sync::set_auto_sync(
                &fx.orch, PROJECT, false,
            )
            .await
            .unwrap();
            assert_eq!(
                count(
                    &fx,
                    "SELECT COUNT(*) FROM upstream_sync_episodes WHERE closed_at IS NULL"
                )
                .await,
                0
            );
            assert_eq!(
                db.query_opt_text(
                    "SELECT status FROM issues WHERE id = ?1",
                    params![issue.as_str()]
                )
                .await
                .unwrap()
                .as_deref(),
                Some("closed")
            );
            assert!(
                !upstream_merge::is_sync_issue(&db, PROJECT, &issue)
                    .await
                    .unwrap(),
                "a closed episode's issue is an ordinary issue"
            );

            cairn_core::internal::orchestrator::upstream_sync::set_auto_sync(
                &fx.orch, PROJECT, true,
            )
            .await
            .unwrap();
            cairn_core::internal::orchestrator::upstream_sync::set_tracking(
                &fx.orch, PROJECT, false,
            )
            .await
            .unwrap();
            cairn_core::internal::orchestrator::upstream_sync::set_tracking(
                &fx.orch, PROJECT, true,
            )
            .await
            .unwrap();
            let project = cairn_core_base::projects::crud::get_db(&db, PROJECT)
                .await
                .unwrap()
                .unwrap();
            assert!(project.upstream_tracking && !project.upstream_auto_sync);
            let refused = cairn_core::internal::orchestrator::upstream_sync::set_auto_sync(
                &fx.orch, "missing", true,
            )
            .await
            .unwrap_err();
            assert!(refused.contains("not found"), "{refused}");
        },
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn unrelated_histories_and_the_approval_policy_block_without_landing() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    let db = fx.orch.db.local.clone();
    db.execute(
        "UPDATE projects SET upstream_full_name = 'up/repo', upstream_default_branch = 'main',
                upstream_tracking = 1, upstream_auto_sync = 1 WHERE id = ?1",
        params![PROJECT],
    )
    .await
    .unwrap();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();

    let repo = fx._proj.path();
    let empty = git_stdout(repo, &["hash-object", "-t", "tree", "-w", "/dev/null"]);
    let root = git_stdout(
        repo,
        &[
            "-c",
            "user.name=Up",
            "-c",
            "user.email=up@e.com",
            "commit-tree",
            &empty,
            "-m",
            "unrelated",
        ],
    );
    git(repo, &["update-ref", "refs/remotes/upstream/main", &root]);
    cairn_core_base::jj::import_remote_bookmark(&fx.jj, &fx.store, "upstream", "main")
        .unwrap()
        .unwrap();
    fx.orch.upstream_sync().observe_for_test(PROJECT, &root);
    sync(&fx).await;
    assert_eq!(origin_main(&fx), base);
    let (state, issue) = db
        .query_opt(
            "SELECT state, issue_id FROM upstream_sync_episodes WHERE closed_at IS NULL",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!((state.as_str(), issue), ("unrelated", None));

    db.execute("UPDATE upstream_sync_episodes SET closed_at = 1", ())
        .await
        .unwrap();
    let disabled = db
        .query_opt_text(
            "SELECT human_base_merge_policy FROM projects WHERE id = ?1",
            params![PROJECT],
        )
        .await
        .unwrap()
        .unwrap();
    db.execute(
        "UPDATE projects SET human_base_merge_policy =
           '{\"version\":1,\"state\":\"enabled\",\"approval_enrollment_id\":\"phone\"}'
          WHERE id = ?1",
        params![PROJECT],
    )
    .await
    .unwrap();
    let clash = push_main_outside_cairn(&fx, "clash.rs");
    advance_upstream(&fx, &base, "clash.rs", "upstream\n");
    sync(&fx).await;
    assert_eq!(origin_main(&fx), clash, "the policy lands nothing");
    let (state, posted) = db
        .query_opt(
            "SELECT state, posted_at FROM upstream_sync_episodes WHERE closed_at IS NULL",
            (),
            |row| Ok((row.text(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (state.as_str(), posted),
        ("policy", None),
        "a policy block is quiet"
    );
    assert_eq!(
        count(
            &fx,
            "SELECT COUNT(*) FROM upstream_sync_episodes WHERE issue_id IS NOT NULL"
        )
        .await,
        0,
        "no conflict work starts under the policy"
    );

    db.execute(
        "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = ?2",
        params![disabled.as_str(), PROJECT],
    )
    .await
    .unwrap();
    sync(&fx).await;
    let (state, issue) = db
        .query_opt(
            "SELECT state, issue_id FROM upstream_sync_episodes WHERE closed_at IS NULL",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state, "conflicted");
    assert!(issue.is_some(), "the conflict's issue is opened");
    assert_eq!(origin_main(&fx), clash);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_unsettled_sync_publication_is_recovered_by_its_merge_shape() {
    use crate::actions::landing_record::{
        begin_landing_publication, journal_publication_outcome, reconcile_pending_landings,
        LandingRecovery, Publication, PublicationOutcome, PublicationShape,
    };
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    git(fx._proj.path(), &["remote", "remove", "origin"]);
    cairn_core_base::jj::import_git(&fx.jj, &fx.store).unwrap();
    let db = fx.orch.db.local.clone();
    db.execute(
        "UPDATE projects SET upstream_full_name = 'up/repo', upstream_default_branch = 'main'
          WHERE id = ?1",
        params![PROJECT],
    )
    .await
    .unwrap();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let fork = advance_main(&fx, "fork.rs", "fork\n");
    let upstream = advance_upstream(&fx, &base, "up.rs", "up\n");

    for (attempt, lands) in [("sync-landed", true), ("sync-lost", false)] {
        let target = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
        let branch = cairn_core_base::jj::request_branch(attempt);
        let message = format!(
            "merge\n\n{}",
            cairn_core_base::jj::request_attempt_trailer(attempt)
        );
        let sealed =
            cairn_core::internal::orchestrator::landing::request_branch::seal_request_head(
                &fx.orch,
                PROJECT,
                &branch,
                "main",
                |jj, store, tip| match cairn_core_base::jj::plan_upstream_merge(
                    jj, store, tip, &upstream, &message,
                )? {
                    cairn_core_base::jj::UpstreamMerge::Clean { commit } => Ok(Ok::<_, ()>(commit)),
                    cairn_core_base::jj::UpstreamMerge::Conflicted { .. } => Ok(Err(())),
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            parents_of(&fx, &sealed.commit),
            vec![target.clone(), upstream.clone()]
        );
        if lands {
            fx.jj
                .run(
                    &fx.store,
                    &[
                        "bookmark",
                        "set",
                        "main",
                        "-r",
                        &sealed.commit,
                        "--ignore-working-copy",
                    ],
                    "install the landing",
                )
                .unwrap();
        }
        let tree = cairn_core_base::jj::sealed_tree_hash_via_git(&fx.jj, &fx.store, &sealed.commit)
            .unwrap();
        let publication_id = format!("{attempt}-gate-publication-1");
        let journal = MergeAttemptJournal {
            attempt_id: &publication_id,
            project_id: PROJECT,
            merge_request_id: None,
            job_id: attempt,
            target_ref: "main",
            source_ref: &branch,
            policy_json: "{}",
        };
        let publication = Publication {
            target_branch: "main".into(),
            expected_old: target.clone(),
            target_before: target.clone(),
            landing_commit: sealed.commit.clone(),
            landing_tree: tree,
            source_branch: branch.clone(),
            source_before: sealed.commit.clone(),
            source_after: sealed.commit.clone(),
            shape: PublicationShape::Merge,
            merge_parent: Some(upstream.clone()),
        };
        drop(
            begin_landing_publication(&db, &journal, publication.clone(), true, None)
                .await
                .unwrap(),
        );
        journal_publication_outcome(
            &db,
            &journal,
            &publication,
            &PublicationOutcome::Unknown("the process ended".into()),
        )
        .await
        .unwrap();
        assert!(
            cairn_core_base::merge_requests::landing_journal::sync_publication_pending(
                &db, attempt
            )
            .await
            .unwrap()
        );
        assert!(
            !cairn_core_base::merge_requests::landing_journal::request_publication_pending(
                &db, attempt
            )
            .await
            .unwrap()
        );

        let newer = commit_on(&fx, &[&upstream], &[("newer.rs", "n\n")], "newer");
        if lands {
            db.execute(
                "INSERT INTO upstream_sync_episodes
                    (id, project_id, opened_at, state, reason, upstream_tip, fork_tip,
                     last_attempt_fork, last_attempt_upstream)
                 VALUES ('newer', ?1, 1, 'conflicted', 'r', ?2, ?3, ?3, ?2)",
                params![PROJECT, newer.as_str(), target.as_str()],
            )
            .await
            .unwrap();
        }
        let open_episodes = "SELECT COUNT(*) FROM upstream_sync_episodes WHERE closed_at IS NULL";

        let recovered = reconcile_pending_landings(&fx.orch).await;
        if lands {
            assert!(
                recovered.contains(&LandingRecovery::Recorded(sealed.commit.clone())),
                "{recovered:?}"
            );
            assert_eq!(
                count(&fx, open_episodes).await,
                1,
                "recovering an older landing leaves the newer episode open"
            );
            db.execute(
                "UPDATE upstream_sync_episodes SET last_attempt_upstream = ?1",
                params![upstream.as_str()],
            )
            .await
            .unwrap();
            upstream_merge::after_recovered_landing(&fx.orch, &db, PROJECT, &sealed.commit).await;
            assert_eq!(count(&fx, open_episodes).await, 0);
        } else {
            assert!(
                recovered
                    .iter()
                    .any(|outcome| matches!(outcome, LandingRecovery::NotLanded(_))),
                "{recovered:?}"
            );
        }
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &branch),
            None,
            "the sync branch is retired or discarded"
        );
        let _ = &fork;
    }
}

fn sync_request(run: &str) -> cairn_core::internal::callback::types::McpCallbackRequest {
    cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run.into()),
        tool: "write".into(),
        payload: serde_json::Value::Null,
        tool_use_id: None,
        origin: None,
        callback_id: None,
    }
}

async fn sync_status(fx: &MergeFixture) -> serde_json::Value {
    let read = cairn_resources::testing::produce_cairn_resource(
        &fx.orch,
        &sync_request("run-sync"),
        "cairn:~/upstream-sync?format=json",
    )
    .await;
    assert!(!read.failed, "{}", read.content);
    serde_json::from_str(&read.content).unwrap()
}

async fn sync_coordinate(fx: &MergeFixture) -> serde_json::Value {
    let status = sync_status(fx).await;
    assert!(status["coordinate"].is_object(), "{status}");
    status["coordinate"].clone()
}

async fn apply_sync(
    fx: &MergeFixture,
    run: &str,
    target: &str,
    payload: serde_json::Value,
) -> Result<serde_json::Value, String> {
    use cairn_common::contract::ChangeItem;
    use cairn_core::internal::callback::types::ChangeMode;

    cairn_resources::testing::mutations::dispatch_resource_change(
        &fx.orch,
        &sync_request(run),
        0,
        &ChangeItem {
            target: target.into(),
            mode: ChangeMode::Patch,
            payload: Some(payload),
        },
        false,
    )
    .await
    .map(|change| change.data.expect("apply sends the sealed head"))
    .map_err(|failure| failure.error)
}

#[test]
#[serial_test::serial(jj)]
fn the_sync_issues_pull_request_lands_as_a_two_parent_merge() {
    let Some(bin) = jj_bin() else { return };
    cairn_core::internal::stack_headroom::within_budget(
        "upstream sync resource to landing",
        move || async move {
            use serde_json::json;

            let fx = setup_clean_merge_seeded(
                &bin,
                cairn_core_base::services::RealGitClient,
                &[
                    ("clash.rs", "base\n"),
                    ("other-clash.rs", "base\n"),
                    ("up-edit.rs", "old API\n"),
                    ("up-delete.rs", "obsolete\n"),
                ],
            )
            .await;
            let db = &fx.orch.db.local;
            db.execute(
                "UPDATE projects SET upstream_full_name = 'up/repo', upstream_default_branch = 'main',
                    upstream_tracking = 1, upstream_auto_sync = 1 WHERE id = ?1",
                params![PROJECT],
            )
            .await
            .unwrap();
            let base = origin_main(&fx);
            let first_fork = commit_on(
                &fx,
                &[&base],
                &[
                    ("clash.rs", "fork\n"),
                    ("other-clash.rs", "fork\n"),
                    ("caller.rs", "old API call\n"),
                ],
                "fork changes",
            );
            push_and_observe_fork(&fx, &base, &first_fork);
            let first_upstream = commit_on_removing(
                &fx,
                &[&base],
                &[
                    ("clash.rs", "upstream\n"),
                    ("other-clash.rs", "upstream\n"),
                    ("up-add.rs", "new API\n"),
                    ("up-edit.rs", "new implementation\n"),
                ],
                &["up-delete.rs"],
                "upstream changes",
            );
            set_upstream(&fx, &first_upstream);
            sync(&fx).await;
            let (episode, issue, number) = db
                .query_opt(
                    "SELECT e.id, i.id, i.number FROM upstream_sync_episodes e
                     JOIN issues i ON i.id = e.issue_id
                     WHERE e.state = 'conflicted' AND e.closed_at IS NULL",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
                )
                .await
                .unwrap()
                .expect("the conflict opens a linked issue");

            let (job, seq) = db
                .query_opt(
                    "SELECT j.id, e.seq FROM executions e JOIN jobs j ON j.execution_id = e.id
                      WHERE e.issue_id = ?1 AND e.lifecycle = 'canonical'
                        AND j.uri_segment = 'builder'",
                    params![issue.as_str()],
                    |row| Ok((row.text(0)?, row.i64(1)?)),
                )
                .await
                .unwrap()
                .expect("the sync issue has a canonical builder");
            let job = job.as_str();
            let branch = "agent/sync-builder";
            db.execute(
                "UPDATE jobs SET branch = ?1, base_branch = 'main', base_commit = ?2 WHERE id = ?3",
                params![branch, first_fork.as_str(), job],
            )
            .await
            .unwrap();
            cairn_core_base::jj::create_bookmark_at_commit(&fx.store, branch, &first_fork).unwrap();
            db.execute(
                "INSERT INTO runs (id, project_id, job_id, issue_id, status, created_at, updated_at)
                 VALUES ('run-sync', ?1, ?2, ?3, 'live', 1, 1),
                        ('run-outsider', ?1, 'job-int', NULL, 'live', 1, 1)",
                params![PROJECT, job, issue.as_str()],
            )
            .await
            .unwrap();

            let drafted = commit_on(
                &fx,
                &[&first_fork],
                &[
                    ("clash.rs", "combined\n"),
                    ("caller.rs", "prepared API call\n"),
                ],
                "prepare the conflict resolution and caller before sealing",
            );
            cairn_core_base::jj::advance_local_bookmark(
                &fx.jj,
                &fx.store,
                branch,
                &first_fork,
                &drafted,
                &[],
            )
            .unwrap();
            let target = "cairn:~/upstream-sync";
            let status = sync_status(&fx).await;
            assert_eq!(status["unsealedPaths"], json!(["caller.rs", "clash.rs"]));
            let read = status["coordinate"].clone();
            assert_eq!(read["episodeId"], episode);
            assert_eq!(read["issueHead"], drafted);
            assert_eq!(read["forkTip"], first_fork);
            assert_eq!(read["upstreamTip"], first_upstream);
            let mut initial = json!({
                "coordinate": read,
                "resolutions": {
                    "clash.rs": {"kind": "issueHead"},
                    "other-clash.rs": {"kind": "text", "content": "first combination\n"}
                }
            });
            let omitted = apply_sync(&fx, "run-sync", target, initial.clone())
                .await
                .unwrap_err();
            assert!(omitted.contains("caller.rs"), "{omitted}");
            assert_eq!(sync_coordinate(&fx).await, read);
            initial["edits"] = json!({
                "caller.rs": {
                    "decision": {"kind": "issueHead"},
                    "reason": "Prepare the fork caller for the upstream API"
                }
            });
            let canonical = format!("cairn://p/proj/{number}/{seq}/builder/upstream-sync");
            let denied = apply_sync(&fx, "run-outsider", &canonical, initial.clone())
                .await
                .unwrap_err();
            assert!(denied.contains("Unauthorized"), "{denied}");
            assert_eq!(sync_coordinate(&fx).await, read);

            let sealed = apply_sync(&fx, "run-sync", target, initial.clone())
                .await
                .unwrap();
            let head = |applied: &serde_json::Value| {
                applied["head"]
                    .as_str()
                    .unwrap_or_else(|| panic!("missing resulting head: {applied}"))
                    .to_owned()
            };
            assert_eq!(
                cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, branch).as_deref(),
                Some(head(&sealed).as_str()),
            );

            let fork = commit_on(
                &fx,
                &[&first_fork],
                &[("fork-add.rs", "moved fork\n")],
                "fork advances",
            );
            push_and_observe_fork(&fx, &first_fork, &fork);
            let upstream = commit_on(
                &fx,
                &[&first_upstream],
                &[
                    ("other-clash.rs", "changed conflict input\n"),
                    ("up-newer.rs", "adopted\n"),
                ],
                "upstream advances",
            );
            set_upstream(&fx, &upstream);
            sync(&fx).await;
            let read = sync_coordinate(&fx).await;
            assert_eq!(read["forkTip"], fork);
            assert_eq!(read["upstreamTip"], upstream);
            let stale = apply_sync(&fx, "run-sync", target, initial)
                .await
                .unwrap_err();
            assert!(stale.contains("coordinate changed"), "{stale}");
            assert_eq!(sync_coordinate(&fx).await, read);
            let invalidated = apply_sync(&fx, "run-sync", target, json!({"coordinate": read}))
                .await
                .unwrap_err();
            assert!(invalidated.contains("other-clash.rs"), "{invalidated}");
            assert!(
                !invalidated
                    .replace("other-clash.rs", "")
                    .contains("clash.rs"),
                "{invalidated}"
            );
            let sealed = apply_sync(
                &fx,
                "run-sync",
                target,
                json!({
                    "coordinate": read,
                    "resolutions": {
                        "other-clash.rs": {"kind": "text", "content": "second combination\n"}
                    }
                }),
            )
            .await
            .unwrap();

            assert_eq!(
                git_stdout(
                    fx._proj.path(),
                    &["show", &format!("{}:caller.rs", head(&sealed))],
                ),
                "prepared API call",
                "the reseal reuses the first declared edit while the automatic entry is unchanged",
            );

            let mut ctx = remote_default_context(&fx).await;
            ctx.issue_id = Some(issue.clone());
            ctx.mr.issue_id = Some(issue.clone());
            ctx.mr.job_id = job.into();
            ctx.source_branch = branch.into();
            db.execute(
                "UPDATE merge_requests SET source_branch = ?1, issue_id = ?2, is_local = 0, job_id = ?3
                 WHERE id = 'mr'",
                params![branch, issue.as_str(), job],
            )
            .await
            .unwrap();
            open_pull_request(&fx, &mut ctx);
            let source_ref = format!("refs/heads/{branch}");
            let journal = MergeAttemptJournal {
                job_id: job,
                source_ref: &source_ref,
                ..JOURNAL
            };
            let subject = LandingSubject::from(&ctx);
            let land = || async {
                crate::actions::default_landing::land_on_default(
                    &fx.orch,
                    job,
                    &subject,
                    crate::actions::default_landing::UPSTREAM_MERGE_METHOD,
                    None,
                    &journal,
                )
                .await
                .map_err(String::from)
            };

            let undeclared = commit_on_removing(
                &fx,
                &[&head(&sealed)],
                &[("caller.rs", "new API call\n")],
                &["up-add.rs"],
                "fix after checks",
            );
            cairn_core_base::jj::advance_local_bookmark(
                &fx.jj,
                &fx.store,
                branch,
                &head(&sealed),
                &undeclared,
                &[],
            )
            .unwrap();
            let Err(error) = land().await else {
                panic!("the undeclared edit landed")
            };
            assert!(
                error.contains("caller.rs")
                    && error.contains("up-add.rs")
                    && error.contains("cairn:~/upstream-sync"),
                "{error}"
            );
            assert_eq!(origin_main(&fx), fork);

            let read = sync_coordinate(&fx).await;
            assert_eq!(read["issueHead"], undeclared);
            assert_eq!(read["forkTip"], fork);
            assert_eq!(read["upstreamTip"], upstream);
            let reason = "Update the fork caller to use the new upstream API";
            let sealed = apply_sync(
                &fx,
                "run-sync",
                target,
                json!({
                    "coordinate": read,
                    "edits": {
                        "caller.rs": {"decision": {"kind": "issueHead"}, "reason": reason},
                        "up-add.rs": {"decision": {"kind": "automatic"}}
                    }
                }),
            )
            .await
            .unwrap();
            assert_eq!(
                cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, branch).as_deref(),
                Some(head(&sealed).as_str()),
            );

            let body = crate::action_node::upstream_sync_pr_body(
                &fx.orch,
                db,
                PROJECT,
                Some(&issue),
                fx._proj.path(),
                branch,
                Some("Synchronize fork with upstream."),
            )
            .await
            .unwrap()
            .unwrap();
            for expected in ["Synchronize fork with upstream.", "caller.rs", reason] {
                assert!(body.contains(expected), "{body}");
            }

            let later = commit_on(
                &fx,
                &[&upstream],
                &[
                    ("up-unadopted.rs", "not adopted\n"),
                    ("clash.rs", "new conflicting input\n"),
                ],
                "upstream advances after sealing",
            );
            set_upstream(&fx, &later);
            sync(&fx).await;
            assert_eq!(sync_coordinate(&fx).await["upstreamTip"], later);
            let landed = land().await.expect("the sealed sync still lands");
            let commit = landed.landed_commit.unwrap();
            assert_eq!(origin_main(&fx), commit);
            let sealed_merge = fx.forge.merges()[0]["sha"].as_str().unwrap().to_string();
            assert_eq!(fx.forge.merges()[0]["merge_method"], "merge");
            assert_eq!(
                origin_parents(&fx, &commit),
                vec![fork.clone(), sealed_merge.clone()]
            );
            assert_eq!(
                origin_parents(&fx, &sealed_merge),
                vec![fork, upstream.clone()],
                "upstream stays an ancestor of main"
            );
            for (path, content) in [
                ("seed.rs", "base"),
                ("clash.rs", "combined"),
                ("other-clash.rs", "second combination"),
                ("caller.rs", "new API call"),
                ("fork-add.rs", "moved fork"),
                ("up-add.rs", "new API"),
                ("up-edit.rs", "new implementation"),
                ("up-newer.rs", "adopted"),
            ] {
                assert_eq!(
                    git_stdout(&fx.origin_path, &["show", &format!("{commit}:{path}")]),
                    content,
                    "{path}",
                );
            }
            let files = git_stdout(&fx.origin_path, &["ls-tree", "--name-only", &commit]);
            assert!(!files
                .lines()
                .any(|path| ["up-delete.rs", "up-unadopted.rs"].contains(&path)));
            assert_eq!(
                git_stdout(fx._proj.path(), &["rev-parse", "upstream/main"]),
                later
            );
            assert_eq!(
                git_stdout(fx._proj.path(), &["rev-parse", "upstream/main^"]),
                upstream
            );

            db.execute(
                "UPDATE merge_requests SET status = 'merged', merged_commit = ?1, merged_at = 5
                 WHERE id = 'mr'",
                params![commit.as_str()],
            )
            .await
            .unwrap();
            db.execute(
                "UPDATE issues SET status = 'merged' WHERE id = ?1",
                params![issue.as_str()],
            )
            .await
            .unwrap();
            sync(&fx).await;
            sync(&fx).await;
            let open = db
                .query_all(
                    "SELECT id, issue_id, fork_tip, upstream_tip FROM upstream_sync_episodes
                 WHERE state = 'conflicted' AND closed_at IS NULL",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?)),
                )
                .await
                .unwrap();
            let [(new_episode, new_issue, new_fork, new_upstream)] = open.as_slice() else {
                panic!("expected one replacement conflict episode, got {open:?}");
            };
            assert_ne!(new_episode, &episode);
            assert_ne!(new_issue, &issue);
            assert_eq!(new_fork, &commit);
            assert_eq!(new_upstream, &later);
            assert_eq!(
                count(
                    &fx,
                    "SELECT COUNT(DISTINCT issue_id) FROM upstream_sync_episodes"
                )
                .await,
                2,
                "repeated observations open only one replacement issue",
            );
        },
    );
}

async fn consenting_fixture(bin: &str) -> MergeFixture {
    let fx = setup_clean_merge_with_git(bin, cairn_core_base::services::RealGitClient).await;
    fx.orch
        .db
        .local
        .execute(
            "UPDATE projects SET upstream_full_name = 'up/repo', upstream_default_branch = 'main',
                    upstream_tracking = 1, upstream_auto_sync = 1 WHERE id = ?1",
            params![PROJECT],
        )
        .await
        .unwrap();
    fx
}

async fn seal_merge(fx: &MergeFixture, attempt: &str, upstream: &str) -> String {
    let message = format!(
        "merge\n\n{}",
        cairn_core_base::jj::request_attempt_trailer(attempt)
    );
    cairn_core::internal::orchestrator::landing::request_branch::seal_request_head(
        &fx.orch,
        PROJECT,
        &cairn_core_base::jj::request_branch(attempt),
        "main",
        |jj, store, tip| match cairn_core_base::jj::plan_upstream_merge(
            jj, store, tip, upstream, &message,
        )? {
            cairn_core_base::jj::UpstreamMerge::Clean { commit } => Ok(Ok::<_, ()>(commit)),
            cairn_core_base::jj::UpstreamMerge::Conflicted { .. } => Ok(Err(())),
        },
    )
    .await
    .unwrap()
    .unwrap()
    .commit
}

async fn land_sync(
    fx: &MergeFixture,
    attempt: &str,
    upstream: &str,
    sealed: &str,
) -> Result<String, String> {
    cairn_core::internal::orchestrator::landing::transaction::land_upstream_sync(
        &fx.orch,
        PROJECT,
        attempt,
        &cairn_core_base::jj::request_branch(attempt),
        upstream,
        sealed,
        fx.orch.upstream_sync().generation_for_test(PROJECT),
        cairn_core::internal::orchestrator::landing::transaction::SyncShape::Merge,
        "sync",
    )
    .await
    .map(|landed| landed.landed_commit)
    .map_err(|error| format!("{error:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn only_the_sealed_merge_is_published() {
    let Some(bin) = jj_bin() else { return };
    let fx = consenting_fixture(&bin).await;
    let fork = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let upstream = advance_upstream(&fx, &fork, "up.rs", "up\n");

    let attempt = "sync-substituted";
    let branch = cairn_core_base::jj::request_branch(attempt);
    let sealed = seal_merge(&fx, attempt, &upstream).await;
    let look_alike = commit_on(
        &fx,
        &[&fork, &upstream],
        &[("planted.rs", "not the merge\n")],
        &format!(
            "merge\n\n{}",
            cairn_core_base::jj::request_attempt_trailer(attempt)
        ),
    );
    fx.jj
        .run(
            &fx.store,
            &["bookmark", "delete", &branch, "--ignore-working-copy"],
            "drop the sealed branch",
        )
        .unwrap();
    cairn_core_base::jj::create_bookmark_at_commit(&fx.store, &branch, &look_alike).unwrap();

    let repointed = land_sync(&fx, attempt, &upstream, &sealed)
        .await
        .unwrap_err();
    assert!(repointed.contains("not the commit"), "{repointed}");
    let presented = land_sync(&fx, attempt, &upstream, &look_alike)
        .await
        .unwrap_err();
    assert!(presented.contains("not the merge's"), "{presented}");
    assert_eq!(origin_main(&fx), fork, "nothing was published");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_switch_or_policy_change_before_publication_stops_the_push() {
    use upstream_merge::admission_barrier;
    let Some(bin) = jj_bin() else { return };
    let fx = consenting_fixture(&bin).await;
    let db = fx.orch.db.local.clone();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let upstream = advance_upstream(&fx, &base, "up.rs", "up\n");
    let intents = "SELECT COUNT(*) FROM merge_attempt_events WHERE state = 'executing'
                     AND detail LIKE '{\"publication\":%'";

    let registry = fx.orch.upstream_sync().clone();
    admission_barrier::set(PROJECT, move || registry.bump_generation_for_test(PROJECT));
    sync(&fx).await;
    admission_barrier::clear(PROJECT);
    assert_eq!(origin_main(&fx), base, "a switch change stops the push");
    assert_eq!(count(&fx, intents).await, 0, "no publication began");

    let disabled = db
        .query_opt_text(
            "SELECT human_base_merge_policy FROM projects WHERE id = ?1",
            params![PROJECT],
        )
        .await
        .unwrap()
        .unwrap();
    let enable = db.clone();
    admission_barrier::set(PROJECT, move || {
        let db = enable.clone();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(db.execute(
                    "UPDATE projects SET human_base_merge_policy =
                       '{\"version\":1,\"state\":\"enabled\",\"approval_enrollment_id\":\"phone\"}'",
                    (),
                ))
                .unwrap();
        })
        .join()
        .unwrap();
    });
    fx.orch.upstream_sync().sync_forget_for_test(PROJECT);
    db.execute("UPDATE upstream_sync_episodes SET closed_at = 1", ())
        .await
        .unwrap();
    sync(&fx).await;
    admission_barrier::clear(PROJECT);
    assert_eq!(origin_main(&fx), base, "an enabled policy stops the push");
    assert_eq!(count(&fx, intents).await, 0, "no publication began");

    db.execute(
        "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = ?2",
        params![disabled.as_str(), PROJECT],
    )
    .await
    .unwrap();
    db.execute("UPDATE upstream_sync_episodes SET closed_at = 1", ())
        .await
        .unwrap();
    fx.orch.upstream_sync().sync_forget_for_test(PROJECT);
    sync(&fx).await;
    assert_eq!(origin_main(&fx), upstream);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn merges_follow_the_history_they_are_given() {
    let Some(bin) = jj_bin() else { return };
    let fx = consenting_fixture(&bin).await;
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();

    let orphan = cairn_core_base::jj::request_branch("sync-orphan");
    let upstream_base = commit_on(&fx, &[&base], &[("u0.rs", "u0\n")], "u0");
    set_upstream(&fx, &upstream_base);
    seal_merge(&fx, "sync-orphan", &upstream_base).await;
    assert!(cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &orphan).is_some());
    db_set_auto_sync(&fx, false).await;
    db_set_auto_sync(&fx, true).await;
    sync(&fx).await;
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &orphan),
        None,
        "the orphan was swept"
    );
    let main = origin_main(&fx);
    assert_eq!(main, upstream_base, "a behind-only fork fast-forwarded");

    let a1 = commit_on(&fx, &[&main], &[("a.rs", "a\n")], "a1");
    let u1 = commit_on(&fx, &[&main], &[("u.rs", "u\n")], "u1");
    let fork = commit_on(
        &fx,
        &[&a1, &u1],
        &[("u.rs", "u\n"), ("f.rs", "f\n")],
        "fork merge",
    );
    let up = commit_on(
        &fx,
        &[&u1, &a1],
        &[("a.rs", "a\n"), ("g.rs", "g\n")],
        "up merge",
    );
    push_origin_main(&fx, &fork);
    set_upstream(&fx, &up);
    sync(&fx).await;
    let merged = origin_main(&fx);
    assert_eq!(origin_parents(&fx, &merged), vec![fork.clone(), up.clone()]);

    let mine = commit_on(&fx, &[&merged], &[("same.rs", "same\n")], "mine");
    push_origin_main(&fx, &mine);
    let theirs = commit_on(&fx, &[&up], &[("same.rs", "same\n")], "theirs");
    set_upstream(&fx, &theirs);
    sync(&fx).await;
    let zero = origin_main(&fx);
    assert_eq!(
        origin_parents(&fx, &zero),
        vec![mine.clone(), theirs.clone()]
    );
    assert_eq!(
        git_stdout(&fx.origin_path, &["rev-parse", &format!("{zero}^{{tree}}")]),
        git_stdout(&fx.origin_path, &["rev-parse", &format!("{mine}^{{tree}}")]),
        "the merge's tree is the fork's own"
    );

    set_upstream(&fx, &u1);
    sync(&fx).await;
    assert_eq!(origin_main(&fx), zero, "nothing rewinds or lands");
    assert_eq!(
        count(&fx, "SELECT COUNT(*) FROM upstream_sync_episodes").await,
        0
    );
}

async fn db_set_auto_sync(fx: &MergeFixture, on: bool) {
    cairn_core::internal::orchestrator::upstream_sync::set_auto_sync(&fx.orch, PROJECT, on)
        .await
        .unwrap();
    settled(fx).await;
}
