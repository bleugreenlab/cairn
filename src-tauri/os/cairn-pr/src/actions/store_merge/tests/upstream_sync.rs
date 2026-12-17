//! A fork's automatic sync with its upstream, end to end against a real store
//! and origin: a fork only behind upstream fast-forwards to upstream's tip; a
//! diverged fork takes one two-parent merge; a conflict leaves `main` alone and
//! opens exactly one Sync with upstream issue and one thread post per
//! episode, however often upstream advances; a pair is attempted once; and the
//! switch is the only consent.

use super::*;
use cairn_core::internal::orchestrator::upstream_merge;
use cairn_core::internal::storage::RowExt as _;

const PROJECT: &str = "proj-1";

/// A commit on upstream: `parent` with `file` set to `content`, written into
/// the project repository without touching its checkout, then published as
/// `refs/remotes/upstream/main` and imported into the store untracked, as the
/// poll's own fetch and import leave it.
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

/// Publish `commit` as upstream's main, imported untracked and observed by a
/// successful check, as the poll leaves it.
fn set_upstream(fx: &MergeFixture, commit: &str) {
    git(
        fx._proj.path(),
        &["update-ref", "refs/remotes/upstream/main", commit],
    );
    cairn_core::internal::jj::import_remote_bookmark(&fx.jj, &fx.store, "upstream", "main")
        .unwrap()
        .expect("upstream's main imports");
    fx.orch.upstream_sync().observe_for_test(PROJECT, commit);
}

/// Move origin's main to `commit`, a descendant of it, from the project
/// repository, which holds the commit.
fn push_origin_main(fx: &MergeFixture, commit: &str) {
    git(
        fx._proj.path(),
        &["push", "-q", "origin", &format!("{commit}:refs/heads/main")],
    );
}

/// A commit with `parents`, whose tree is the first parent's with `files`
/// set, written into the project repository without touching its checkout.
fn commit_on(fx: &MergeFixture, parents: &[&str], files: &[(&str, &str)], message: &str) -> String {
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
    let tree = plumb(&["write-tree"], None);
    let mut args = vec!["commit-tree", tree.as_str()];
    for parent in parents {
        args.extend(["-p", *parent]);
    }
    args.extend(["-m", message]);
    plumb(&args, None)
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

/// One attempt, after any the switch spawned has finished, so the two never
/// race for the same pair.
async fn sync(fx: &MergeFixture) {
    settled(fx).await;
    upstream_merge::attempt(&fx.orch, &fx.orch.db.local, PROJECT)
        .await
        .unwrap();
}

/// Wait for a spawned attempt to finish.
async fn settled(fx: &MergeFixture) {
    for _ in 0..600 {
        if !fx.orch.upstream_sync().sync_in_flight_for_test(PROJECT) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("a spawned upstream sync attempt never finished");
}

/// The store's `@upstream` bookmarks, and whether each is tracked.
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
                setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient)
                    .await;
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
                    // Any name: the notice goes to the oldest open thread.
                    name: Some("release-train".to_string()),
                    jurisdiction: None,
                    definition: None,
                    model: None,
                },
            )
            .await
            .unwrap();
            let base =
                cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();

            // Without the operator's consent nothing lands, however far behind.
            let first = advance_upstream(&fx, &base, "up1.rs", "one\n");
            sync(&fx).await;
            assert_eq!(origin_main(&fx), base, "auto-sync off lands nothing");

            // A failed check (the remote removed, say) leaves the imported bookmark
            // in the store; it is never synced, not even by the attempt turning the
            // switch on starts, until a check succeeds again.
            fx.orch.upstream_sync().fail_for_test(PROJECT);
            cairn_core::internal::orchestrator::upstream_sync::set_auto_sync(
                &fx.orch, PROJECT, true,
            )
            .await
            .unwrap();
            sync(&fx).await;
            assert_eq!(origin_main(&fx), base, "an unobserved tip is not synced");
            fx.orch.upstream_sync().observe_for_test(PROJECT, &first);

            // Only behind: upstream's tip itself, fast-forwarded, so main is upstream's.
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

            // Diverged and clean: one two-parent merge, published merge-shaped. The
            // fork's push lands after the pair was read, so the first seal is on the
            // old tip and the attempt seals again on the new one.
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
            // Nothing moved: the pair is not attempted again.
            sync(&fx).await;
            assert_eq!(origin_main(&fx), merged);

            // An issue someone else filed with the same label and title is never
            // taken as the sync's own: only this installation's authorship counts.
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
                cairn_core::issues::crud::installation_machine_authorship("someone-else", 1)
                    .unwrap(),
            )
            .await
            .unwrap()
            .issue_id;

            // A conflict: main is untouched, one episode, one issue, one post.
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
                description.contains("`jj new @ main`"),
                "the builder is told to merge a moved main: {description}"
            );
            assert_ne!(issue, planted, "a planted issue is not adopted");
            assert!(
                upstream_merge::is_sync_issue(&db, PROJECT, &issue)
                    .await
                    .unwrap(),
                "its pull request lands merge-shaped"
            );

            // A project with no open thread has no one to tell: the episode keeps its
            // claim, so no later pass retries, and no thread is created or reopened.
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

            // A pass that stopped after recording the episode, having filed the issue
            // but before linking it and before posting: the next pass, in the same
            // process, links that same issue and posts, and files nothing new.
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

            // Upstream advances twice more in the episode: comments, no new issue or
            // post, and nothing landed. A restart attempts no settled pair again.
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

            // The issue closed unmerged: one build per episode, so the next advance
            // files no replacement.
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

            // Consent withdrawn: the episode's open issue is closed (its build
            // stops), the episode closes, and its pull request loses the merge route.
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

            // Turning tracking off withdraws consent too, so turning it back on never
            // resumes merging.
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
            let project = cairn_core::projects::crud::get_db(&db, PROJECT)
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

/// Histories that share nothing are refused with the reason and open no
/// issue. A project whose base merges need the approval ceremony blocks even a
/// conflicting sync quietly, before any conflict work: no issue, no post,
/// nothing landed. Disabling the policy attempts the same pair again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn unrelated_histories_and_the_approval_policy_block_without_landing() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let db = fx.orch.db.local.clone();
    db.execute(
        "UPDATE projects SET upstream_full_name = 'up/repo', upstream_default_branch = 'main',
                upstream_tracking = 1, upstream_auto_sync = 1 WHERE id = ?1",
        params![PROJECT],
    )
    .await
    .unwrap();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();

    // An unrelated root commit as upstream's main.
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
    cairn_core::internal::jj::import_remote_bookmark(&fx.jj, &fx.store, "upstream", "main")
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

    // Related again and conflicting, but the policy requires the approval
    // ceremony.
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

    // The policy disabled with neither tip moved: the pair is attempted again,
    // and the conflict now opens its issue.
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

/// A merge publication that origin took but whose outcome was never
/// journaled is recovered by its parents and tree, its sync branch retired;
/// one origin never took settles failed and its branch is discarded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_unsettled_sync_publication_is_recovered_by_its_merge_shape() {
    use crate::actions::landing_record::{
        begin_landing_publication, journal_publication_outcome, reconcile_pending_landings,
        LandingRecovery, Publication, PublicationOutcome, PublicationShape,
    };
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let db = fx.orch.db.local.clone();
    db.execute(
        "UPDATE projects SET upstream_full_name = 'up/repo', upstream_default_branch = 'main'
          WHERE id = ?1",
        params![PROJECT],
    )
    .await
    .unwrap();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let fork = advance_main(&fx, "fork.rs", "fork\n");
    let upstream = advance_upstream(&fx, &base, "up.rs", "up\n");

    for (attempt, lands) in [("sync-landed", true), ("sync-lost", false)] {
        let target = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
        let branch = cairn_core::internal::jj::request_branch(attempt);
        let message = format!(
            "merge\n\n{}",
            cairn_core::internal::jj::request_attempt_trailer(attempt)
        );
        let sealed =
            cairn_core::internal::orchestrator::landing::request_branch::seal_request_head(
                &fx.orch,
                PROJECT,
                &branch,
                "main",
                |jj, store, tip| match cairn_core::internal::jj::plan_upstream_merge(
                    jj, store, tip, &upstream, &message,
                )? {
                    cairn_core::internal::jj::UpstreamMerge::Clean { commit } => {
                        Ok(Ok::<_, ()>(commit))
                    }
                    cairn_core::internal::jj::UpstreamMerge::Conflicted { .. } => Ok(Err(())),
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
            // Landed in the store, and the process ended before journaling.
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
        let tree =
            cairn_core::internal::jj::sealed_tree_hash_via_git(&fx.jj, &fx.store, &sealed.commit)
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
            cairn_core::merge_requests::landing_journal::sync_publication_pending(&db, attempt)
                .await
                .unwrap()
        );
        assert!(
            !cairn_core::merge_requests::landing_journal::request_publication_pending(&db, attempt)
                .await
                .unwrap()
        );

        // A newer upstream tip blocked meanwhile: its episode is not the one
        // this older landing settles.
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
            // The episode it does settle is closed.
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
            cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, &branch),
            None,
            "the sync branch is retired or discarded"
        );
        let _ = &fork;
    }
}

/// The Sync with upstream issue's pull request lands as one commit whose
/// parents are origin's `main` and the upstream commit its branch merged, with
/// the branch's tree. A branch that merged nothing of upstream is refused with
/// the `jj new` to run. (A branch that must first be carried onto a moved
/// `main` is refused by preparation today, because upstream's commits are
/// immutable in the store: cairn/8587's follow-up.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn the_sync_issues_pull_request_lands_as_a_two_parent_merge() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    fx.orch
        .db
        .local
        .execute(
            "UPDATE projects SET upstream_full_name = 'up/repo', upstream_default_branch = 'main',
                    upstream_tracking = 1 WHERE id = ?1",
            params![PROJECT],
        )
        .await
        .unwrap();
    let ctx = remote_default_context(&fx).await;
    let land = || async {
        crate::actions::default_landing::land_on_default(
            &fx.orch,
            "job-src",
            &LandingSubject::from(&ctx),
            crate::actions::default_landing::UPSTREAM_MERGE_METHOD,
            None,
            &JOURNAL,
        )
        .await
        .map_err(String::from)
    };
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let upstream = advance_upstream(&fx, &base, "up.rs", "up\n");

    let Err(refused) = land().await else {
        panic!("a branch without upstream is refused");
    };
    assert!(
        refused.contains(&format!("jj new @ {upstream}")),
        "{refused}"
    );

    // The builder merges upstream into the branch, then main moves on origin.
    let head =
        cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, &ctx.source_branch).unwrap();
    fx.jj
        .run(
            &fx.store,
            &[
                "new",
                "--no-edit",
                "--ignore-working-copy",
                &head,
                &upstream,
                "-m",
                "merge upstream",
            ],
            "merge upstream into the branch",
        )
        .unwrap();
    let merge = fx
        .jj
        .run(
            &fx.store,
            &[
                "log",
                "--no-graph",
                "--ignore-working-copy",
                "-r",
                &format!("children({head}) & children({upstream})"),
                "-T",
                "commit_id",
            ],
            "find the merge",
        )
        .unwrap();
    fx.jj
        .run(
            &fx.store,
            &[
                "bookmark",
                "set",
                &ctx.source_branch,
                "-r",
                merge.trim(),
                "--ignore-working-copy",
            ],
            "point the branch at the merge",
        )
        .unwrap();
    let landed = land().await.expect("the sync issue's pull request lands");
    let commit = landed.landed_commit.unwrap();
    assert_eq!(origin_main(&fx), commit);
    assert_eq!(origin_parents(&fx, &commit), vec![base, upstream.clone()]);
    let files = git_stdout(&fx.origin_path, &["ls-tree", "--name-only", &commit]);
    for file in ["up.rs", "shared.rs"] {
        assert!(files.lines().any(|line| line == file), "{file} in {files}");
    }
    assert_eq!(
        count(
            &fx,
            "SELECT COUNT(*) FROM merge_attempt_events WHERE state = 'executing'
              AND detail LIKE '{\"publication\":%\"shape\":\"merge\"%'"
        )
        .await,
        1
    );
}

/// Consent on, upstream recorded and tracked, for the landing tests below.
async fn consenting_fixture(bin: &str) -> MergeFixture {
    let fx = setup_clean_merge_with_git(bin, cairn_core::internal::services::RealGitClient).await;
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

/// Seal the clean merge of `main` and `upstream` on `attempt`'s sync branch,
/// as the driver does. The sealed commit.
async fn seal_merge(fx: &MergeFixture, attempt: &str, upstream: &str) -> String {
    let message = format!(
        "merge\n\n{}",
        cairn_core::internal::jj::request_attempt_trailer(attempt)
    );
    cairn_core::internal::orchestrator::landing::request_branch::seal_request_head(
        &fx.orch,
        PROJECT,
        &cairn_core::internal::jj::request_branch(attempt),
        "main",
        |jj, store, tip| match cairn_core::internal::jj::plan_upstream_merge(
            jj, store, tip, upstream, &message,
        )? {
            cairn_core::internal::jj::UpstreamMerge::Clean { commit } => Ok(Ok::<_, ()>(commit)),
            cairn_core::internal::jj::UpstreamMerge::Conflicted { .. } => Ok(Err(())),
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
        &cairn_core::internal::jj::request_branch(attempt),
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

/// What the sync branch names is published only if it is exactly the commit
/// the driver sealed: a look-alike with the same two parents and the attempt's
/// trailer but another tree is refused whether the branch was repointed to it
/// after the seal or it was presented as the sealed commit itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn only_the_sealed_merge_is_published() {
    let Some(bin) = jj_bin() else { return };
    let fx = consenting_fixture(&bin).await;
    let fork = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let upstream = advance_upstream(&fx, &fork, "up.rs", "up\n");

    let attempt = "sync-substituted";
    let branch = cairn_core::internal::jj::request_branch(attempt);
    let sealed = seal_merge(&fx, attempt, &upstream).await;
    let look_alike = commit_on(
        &fx,
        &[&fork, &upstream],
        &[("planted.rs", "not the merge\n")],
        &format!(
            "merge\n\n{}",
            cairn_core::internal::jj::request_attempt_trailer(attempt)
        ),
    );
    fx.jj
        .run(
            &fx.store,
            &["bookmark", "delete", &branch, "--ignore-working-copy"],
            "drop the sealed branch",
        )
        .unwrap();
    cairn_core::internal::jj::create_bookmark_at_commit(&fx.store, &branch, &look_alike).unwrap();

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

/// A switch turned, or the approval policy enabled, after every earlier check
/// of an attempt but before its publication intent: nothing is pushed. With
/// both restored the same pair lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_switch_or_policy_change_before_publication_stops_the_push() {
    use upstream_merge::admission_barrier;
    let Some(bin) = jj_bin() else { return };
    let fx = consenting_fixture(&bin).await;
    let db = fx.orch.db.local.clone();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let upstream = advance_upstream(&fx, &base, "up.rs", "up\n");
    let intents = "SELECT COUNT(*) FROM merge_attempt_events WHERE state = 'executing'
                     AND detail LIKE '{\"publication\":%'";

    // A switch change (its generation bump) at the last moment.
    let registry = fx.orch.upstream_sync().clone();
    admission_barrier::set(PROJECT, move || registry.bump_generation_for_test(PROJECT));
    sync(&fx).await;
    admission_barrier::clear(PROJECT);
    assert_eq!(origin_main(&fx), base, "a switch change stops the push");
    assert_eq!(count(&fx, intents).await, 0, "no publication began");

    // The policy enabled at the last moment.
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

    // Both restored: the same pair lands.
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

/// Histories a merge must handle as they are: a criss-cross (two merge bases)
/// merges, a merge whose tree is the fork's own (upstream's change already
/// taken) still lands two-parent, and upstream force-pushed back to a commit
/// the fork holds is current, so nothing lands. A sync branch an attempt left
/// behind without a publication is swept by the next attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn merges_follow_the_history_they_are_given() {
    let Some(bin) = jj_bin() else { return };
    let fx = consenting_fixture(&bin).await;
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();

    // A leftover sync branch with no publication is ended.
    let orphan = cairn_core::internal::jj::request_branch("sync-orphan");
    let upstream_base = commit_on(&fx, &[&base], &[("u0.rs", "u0\n")], "u0");
    set_upstream(&fx, &upstream_base);
    seal_merge(&fx, "sync-orphan", &upstream_base).await;
    assert!(cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, &orphan).is_some());
    db_set_auto_sync(&fx, false).await;
    db_set_auto_sync(&fx, true).await;
    sync(&fx).await;
    assert_eq!(
        cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, &orphan),
        None,
        "the orphan was swept"
    );
    let main = origin_main(&fx);
    assert_eq!(main, upstream_base, "a behind-only fork fast-forwarded");

    // Criss-cross: the fork and upstream each merged the other's side.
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

    // Zero change: upstream's commit makes a change the fork already has.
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

    // Upstream force-pushed back to a commit the fork already holds: current.
    set_upstream(&fx, &u1);
    sync(&fx).await;
    assert_eq!(origin_main(&fx), zero, "nothing rewinds or lands");
    assert_eq!(
        count(&fx, "SELECT COUNT(*) FROM upstream_sync_episodes").await,
        0
    );
}

/// Turn auto-sync on or off through the switch, then let any attempt it
/// started finish.
async fn db_set_auto_sync(fx: &MergeFixture, on: bool) {
    cairn_core::internal::orchestrator::upstream_sync::set_auto_sync(&fx.orch, PROJECT, on)
        .await
        .unwrap();
    settled(fx).await;
}
