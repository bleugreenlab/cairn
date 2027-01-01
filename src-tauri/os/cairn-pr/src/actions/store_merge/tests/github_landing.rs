use super::forge::Answer;
use super::*;
use cairn_core::internal::orchestrator::landing::head_seal;

const MIGRATIONS: &[(&str, &str)] = &[
    (
        ".cairn/config.yaml",
        "landing:\n  identifiers:\n    migration:\n      kind: numbered-file\n      directory: migrations\n      width: 4\n",
    ),
    ("migrations/0001_first.sql", "-- first\n"),
];

pub(super) async fn land(fx: &MergeFixture, ctx: &MergeMrContext) -> Result<String, String> {
    let attempt = format!("attempt-{}", fx.forge.merges().len());
    crate::actions::default_landing::land_on_default(
        &fx.orch,
        "job-src",
        &LandingSubject::from(ctx),
        "squash",
        None,
        &MergeAttemptJournal {
            attempt_id: &attempt,
            ..JOURNAL
        },
    )
    .await
    .map(|landed| landed.landed_commit.expect("the landing names its commit"))
    .map_err(String::from)
}

pub(super) fn origin(fx: &MergeFixture, rev: &str) -> String {
    git_stdout(&fx.origin_path, &["rev-parse", rev])
}

pub(super) fn bookmark(fx: &MergeFixture, name: &str) -> String {
    cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, name).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_base_reserved_during_the_wait_sends_only_the_operators_merge() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(&bin, MockGitClient::new(), MIGRATIONS).await;
    let ctx = remote_default_context(&fx).await;
    record_origin_main(&fx);
    let db = fx.orch.db.local.clone();
    db.execute(
        "UPDATE projects SET base_merge_authority = 'operator' WHERE id = 'proj-1'",
        (),
    )
    .await
    .unwrap();
    let refused = land(&fx, &ctx).await.unwrap_err();
    assert!(refused.contains("tell the operator"), "{refused}");
    assert!(fx.forge.merges().is_empty());

    db.execute(
        "INSERT INTO merge_attempt_events (event_id, attempt_id, sequence, project_id, job_id,
            state, target_ref, source_ref, policy_json, authority_decision_json, created_at)
         VALUES ('attempt-0', 'attempt-0', 0, 'proj-1', 'job-src', 'policy_disabled', 'main',
            'source', '{}', '{\"legacyActorKind\":\"operator-ui\"}', 1)",
        (),
    )
    .await
    .unwrap();
    land(&fx, &ctx).await.expect("the operator's merge lands");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_bound_landing_seals_the_pull_request_head_and_rebinds_after_a_refusal() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(&bin, MockGitClient::new(), MIGRATIONS).await;
    let source = fx.ctx.source_branch.clone();
    std::fs::create_dir_all(fx._wts.path().join("child/migrations")).unwrap();
    seal_in(
        &fx,
        "child",
        &source,
        "migrations/NEXT_mine.sql",
        "-- mine\n",
    );
    let ctx = remote_default_context(&fx).await;
    record_origin_main(&fx);
    let unbound = bookmark(&fx, &source);

    fx.forge
        .answer(Answer::Refuse(405, "Required status check is expected."));
    let refused = land(&fx, &ctx).await.unwrap_err();
    assert!(refused.contains("Required status check"), "{refused}");
    let sealed = origin(&fx, &source);
    assert_ne!(
        sealed, unbound,
        "GitHub was sent a head carrying the bound number"
    );
    assert_eq!(
        bookmark(&fx, &source),
        unbound,
        "the branch keeps its provisional name"
    );
    let db = fx.orch.db.local.clone();
    assert_eq!(
        head_seal::source_of(&db, "proj-1", &source, &sealed)
            .await
            .unwrap(),
        Some(unbound.clone())
    );

    fx.forge
        .answer(Answer::Refuse(405, "Required status check is expected."));
    let again = land(&fx, &ctx).await.unwrap_err();
    assert!(again.contains("Required status check"), "{again}");
    assert_eq!(
        origin(&fx, &source),
        sealed,
        "an unchanged retry keeps the head GitHub's checks ran on"
    );
    assert_eq!(fx.forge.merges().len(), 2);

    push_main_outside_cairn(&fx, "migrations/0002_theirs.sql");
    let landed = land(&fx, &ctx).await.expect("the third merge lands");
    assert_eq!(
        git_stdout(
            &fx.origin_path,
            &["ls-tree", "--name-only", &landed, "migrations/"]
        )
        .lines()
        .collect::<Vec<_>>(),
        [
            "migrations/0001_first.sql",
            "migrations/0002_theirs.sql",
            "migrations/0003_mine.sql"
        ],
        "the refused number was never kept"
    );
    assert_eq!(origin(&fx, "main"), landed);
    assert_eq!(fx.forge.other_writes(), Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn later_work_replaces_the_sealed_head_a_refused_merge_left() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(&bin, MockGitClient::new(), MIGRATIONS).await;
    let source = fx.ctx.source_branch.clone();
    std::fs::create_dir_all(fx._wts.path().join("child/migrations")).unwrap();
    seal_in(
        &fx,
        "child",
        &source,
        "migrations/NEXT_mine.sql",
        "-- mine\n",
    );
    let ctx = remote_default_context(&fx).await;
    record_origin_main(&fx);
    fx.forge
        .answer(Answer::Refuse(405, "Required status check is expected."));
    land(&fx, &ctx).await.unwrap_err();
    let sealed = origin(&fx, &source);
    let later = seal_in(&fx, "child", &source, "later.rs", "more work\n");

    cairn_core::internal::orchestrator::base_advance::publish_managed_branch(
        &fx.orch,
        &fx.store,
        &source,
        cairn_core::internal::orchestrator::BatchAdmission::None,
    )
    .await
    .expect("the branch publishes over Cairn's own seal");
    assert_eq!(origin(&fx, &source), later);
    assert_ne!(later, sealed);
    let landed = land(&fx, &ctx).await.expect("the new head lands");
    let files = git_stdout(&fx.origin_path, &["ls-tree", "-r", "--name-only", &landed]);
    assert!(
        files.contains("migrations/0002_mine.sql") && files.contains("later.rs"),
        "{files}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_plain_landing_merges_the_branch_head_and_lends_its_receipts() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    let head = bookmark(&fx, &ctx.source_branch);
    let landed = land(&fx, &ctx).await.unwrap();
    let sent = fx.forge.merges();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["sha"], head);
    assert_eq!(sent[0]["merge_method"], "squash");
    assert_eq!(sent[0]["commit_title"], format!("child PR (#{PR})"));
    assert_eq!(fx.forge.merged().as_deref(), Some(landed.as_str()));
    assert_eq!(bookmark(&fx, &ctx.source_branch), landed);
    let git_dir = cairn_core_base::jj::store_git_dir(&fx.store).unwrap();
    git_stdout(
        &git_dir,
        &[
            "rev-parse",
            "--verify",
            &format!("refs/cairn/landed/{landed}"),
        ],
    );
    assert_eq!(fx.forge.other_writes(), Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_lost_answer_lands_only_on_githubs_word_and_only_for_cairns_own_merge() {
    let Some(bin) = jj_bin() else { return };
    for answer in [
        Answer::LoseReply,
        Answer::LoseRequest,
        Answer::MergedBy("octocat"),
    ] {
        let fx = setup_clean_merge(&bin).await;
        let ctx = remote_default_context(&fx).await;
        fx.forge.answer(answer.clone());
        let landed = land(&fx, &ctx).await;
        assert_eq!(fx.forge.merges().len(), 1, "{answer:?} is sent once");
        let events = journal_events(&fx).await;
        match answer {
            Answer::LoseReply => {
                assert_eq!(landed.unwrap(), fx.forge.merged().unwrap());
            }
            Answer::LoseRequest => {
                assert!(landed.unwrap_err().contains("unknown outcome"));
                assert!(
                    events.ends_with("-publication-1:2:indeterminate"),
                    "{events}"
                );
            }
            Answer::MergedBy(login) => {
                let error = landed.unwrap_err();
                assert!(
                    error.contains(login) && error.contains("did not merge"),
                    "{error}"
                );
                assert!(events.ends_with("-publication-1:2:failed"), "{events}");
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_unstored_app_name_is_read_from_github_and_never_assumed() {
    let Some(bin) = jj_bin() else { return };
    for (merger, named) in [(None, true), (Some("octocat"), true), (None, false)] {
        let fx = setup_clean_merge(&bin).await;
        let ctx = remote_default_context(&fx).await;
        fx.orch
            .db
            .local
            .execute("UPDATE github_app SET app_slug = NULL", ())
            .await
            .unwrap();
        if let Some(login) = merger {
            fx.forge.answer(Answer::MergedBy(login));
        }
        if !named {
            fx.forge.hide_app_name();
        }
        let landed = land(&fx, &ctx).await;
        match (merger, named) {
            (None, true) => assert_eq!(landed.unwrap(), fx.forge.merged().unwrap()),
            (Some(login), _) => {
                let error = landed.unwrap_err();
                assert!(
                    error.contains(login) && error.contains("did not merge"),
                    "{error}"
                );
            }
            (None, false) => {
                let error = landed.unwrap_err();
                assert!(error.contains("did not name Cairn's App"), "{error}");
                assert!(fx.forge.merges().is_empty(), "nothing was sent");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_pull_request_retargeted_on_github_never_lands_as_the_default_branch() {
    let Some(bin) = jj_bin() else { return };
    for before_the_merge in [true, false] {
        let fx = setup_clean_merge(&bin).await;
        let ctx = remote_default_context(&fx).await;
        let main = origin(&fx, "main");
        if before_the_merge {
            fx.forge.retarget("release");
        } else {
            fx.forge.answer(Answer::MergedInto("release"));
        }
        let refused = land(&fx, &ctx).await.unwrap_err();
        assert!(refused.contains("into `release`"), "{refused}");
        assert_eq!(fx.forge.merges().is_empty(), before_the_merge);
        assert_eq!(origin(&fx, "main"), main);
        assert_eq!(bookmark(&fx, "main"), main);
        if !before_the_merge {
            let events = journal_events(&fx).await;
            assert!(events.ends_with("-publication-1:2:failed"), "{events}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_base_that_moves_before_a_retry_is_prepared_again() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    fx.forge
        .answer(Answer::RefuseAndMoveMain(409, "Head branch was modified."));
    let landed = crate::actions::default_landing::land_on_default(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&ctx),
        "squash",
        None,
        &JOURNAL,
    )
    .await
    .map_err(String::from)
    .unwrap();
    assert_eq!(
        landed.config_notice, None,
        "the combined result was validated on the moved base"
    );
    let events = journal_events(&fx).await;
    assert!(events.contains("-publication-1:2:failed"), "{events}");
    assert!(events.contains("-publication-2:"), "{events}");
    assert_eq!(fx.forge.merges().len(), 2);
    assert_eq!(origin(&fx, "main"), landed.landed_commit.unwrap());
}

// WHY: a ref named like the receipts' own directory makes git refuse every receipt under it.
fn block_receipts(git_dir: &Path, blocked: bool) {
    let args: &[&str] = if blocked {
        &["update-ref", "refs/cairn/landed", "refs/heads/main"]
    } else {
        &["update-ref", "-d", "refs/cairn/landed"]
    };
    git(git_dir, args);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_merge_whose_receipts_cannot_be_written_stays_pending_until_recovery_links_it() {
    use crate::actions::landing_record::{reconcile_landing_for, LandingRecovery};
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    let ctx = remote_default_context(&fx).await;
    let git_dir = cairn_core_base::jj::store_git_dir(&fx.store).unwrap();
    let refs =
        |prefix: &str| git_stdout(&git_dir, &["for-each-ref", "--format=%(refname)", prefix]);
    let published = || cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main").unwrap();
    let before = published();
    block_receipts(&git_dir, true);
    let landed = crate::actions::default_landing::land_on_default(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&ctx),
        "squash",
        None,
        &JOURNAL,
    )
    .await
    .map_err(String::from)
    .unwrap();
    let commit = landed.landed_commit.clone().unwrap();
    let pending = landed.published.as_ref().unwrap().recording_pending.clone();
    assert!(
        pending
            .as_deref()
            .is_some_and(|why| why.contains("receipts")),
        "{pending:?}"
    );
    assert_eq!(published(), before, "nothing builds on the merge yet");
    let pin = crate::actions::default_landing::landing_pin_ref("attempt-publication-1");
    assert_eq!(refs(&pin), pin);
    drop(landed);

    block_receipts(&git_dir, false);
    let db = fx.orch.db.local.clone();
    let outcomes = reconcile_landing_for(&fx.orch, &db, "mr").await.unwrap();
    assert!(
        matches!(&outcomes[..], [LandingRecovery::Recorded(at)] if *at == commit),
        "{outcomes:?}"
    );
    assert_eq!(
        refs("refs/cairn/landed/"),
        format!("refs/cairn/landed/{commit}")
    );
    assert_eq!(published(), Some(commit));
    assert_eq!(refs(&pin), "");
}

fn wrap_origin_fetch(repo: &Path, before: &str, after: &str) -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    let tools = tempfile::tempdir().unwrap();
    let serve = tools.path().join("upload-pack");
    std::fs::write(
        &serve,
        format!("#!/bin/sh\n{before}\ngit upload-pack \"$@\"\ncode=$?\n{after}\nexit $code\n"),
    )
    .unwrap();
    std::fs::set_permissions(&serve, std::fs::Permissions::from_mode(0o755)).unwrap();
    git(
        repo,
        &[
            "config",
            "remote.origin.uploadpack",
            &serve.to_string_lossy(),
        ],
    );
    tools
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_landing_pinned_and_merged_during_a_fetch_is_hidden_until_it_is_linked() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    let ctx = remote_default_context(&fx).await;
    fx.forge.answer(Answer::LoseRequest);
    land(&fx, &ctx).await.unwrap_err();
    let repo = fx._proj.path();
    let pin = crate::actions::default_landing::landing_pin_ref("attempt-0-publication-1");
    let validated = git_stdout(repo, &["rev-parse", &pin]);
    let base = origin(&fx, "main");
    let commit = fx.forge.finish_lost_merge();
    git(&fx.origin_path, &["update-ref", "refs/heads/main", &base]);
    git(repo, &["update-ref", "-d", &pin]);
    let pin_and_merge = format!(
        "env -u GIT_DIR git -C '{}' update-ref {pin} {validated}\nenv -u GIT_DIR git --git-dir='{}' update-ref refs/heads/main {commit}",
        repo.display(),
        fx.origin_path.display()
    );
    let _tools = wrap_origin_fetch(repo, &pin_and_merge, "");

    let git_dir = cairn_core_base::jj::store_git_dir(&fx.store).unwrap();
    let published = || cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main").unwrap();
    let tracking = || git_stdout(repo, &["rev-parse", "refs/remotes/origin/main"]);
    block_receipts(&git_dir, true);
    cairn_core::internal::orchestrator::base_branch_sync::sync(&fx.orch, "proj-1", "main").await;
    assert_eq!(origin(&fx, "main"), commit, "the fetch served the merge");
    assert_eq!(git_stdout(repo, &["rev-parse", &pin]), validated);
    assert_eq!(tracking(), base, "an unlinked merge reaches no shared ref");
    cairn_core_base::jj::import_git(&fx.jj, &fx.store).unwrap();
    assert_eq!(published(), Some(base), "another import cannot take it");

    block_receipts(&git_dir, false);
    cairn_core::internal::orchestrator::base_branch_sync::sync(&fx.orch, "proj-1", "main").await;
    assert_eq!(
        git_stdout(
            &git_dir,
            &["rev-parse", &format!("refs/cairn/landed/{commit}")]
        ),
        validated
    );
    assert_eq!(tracking(), commit);
    assert_eq!(published(), Some(commit));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_merge_that_arrives_while_a_sync_fetches_waits_for_the_next_one() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    let ctx = remote_default_context(&fx).await;
    fx.forge.answer(Answer::LoseRequest);
    land(&fx, &ctx).await.unwrap_err();
    let repo = fx._proj.path();
    let pin = crate::actions::default_landing::landing_pin_ref("attempt-0-publication-1");
    let validated = git_stdout(repo, &["rev-parse", &pin]);
    let base = origin(&fx, "main");
    let commit = fx.forge.finish_lost_merge();
    git(&fx.origin_path, &["update-ref", "refs/heads/main", &base]);

    let move_main = format!(
        "env -u GIT_DIR git --git-dir='{}' update-ref refs/heads/main {commit}",
        fx.origin_path.display()
    );
    let _tools = wrap_origin_fetch(repo, "", &move_main);

    let git_dir = cairn_core_base::jj::store_git_dir(&fx.store).unwrap();
    let published = || cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main").unwrap();
    cairn_core::internal::orchestrator::base_branch_sync::sync(&fx.orch, "proj-1", "main").await;
    assert_eq!(origin(&fx, "main"), commit, "the merge arrived mid-sync");
    assert_eq!(
        published(),
        Some(base.clone()),
        "only the tip that was checked is published"
    );
    assert_eq!(
        git_stdout(repo, &["rev-parse", "refs/remotes/origin/main"]),
        base
    );

    cairn_core::internal::orchestrator::base_branch_sync::sync(&fx.orch, "proj-1", "main").await;
    assert_eq!(published(), Some(commit.clone()));
    assert_eq!(
        git_stdout(
            &git_dir,
            &["rev-parse", &format!("refs/cairn/landed/{commit}")]
        ),
        validated
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn recovery_waits_until_the_store_holds_githubs_merge() {
    use crate::actions::landing_record::{reconcile_landing_for, LandingRecovery};
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    let ctx = remote_default_context(&fx).await;
    let db = fx.orch.db.local.clone();
    fx.forge.answer(Answer::LoseRequest);
    land(&fx, &ctx).await.unwrap_err();
    let commit = fx.forge.finish_lost_merge();
    let landing_pin = crate::actions::default_landing::landing_pin_ref("attempt-0-publication-1");
    let validated = git_stdout(fx._proj.path(), &["rev-parse", &landing_pin]);
    let twin = git_stdout(
        fx._proj.path(),
        &[
            "-c",
            "user.name=T",
            "-c",
            "user.email=t@e.com",
            "commit-tree",
            &format!("{validated}^{{tree}}"),
            "-p",
            &format!("{validated}^"),
            "-m",
            "another landing with the same result",
        ],
    );
    let twin_pin = crate::actions::default_landing::landing_pin_ref("twin");
    git(fx._proj.path(), &["update-ref", &twin_pin, &twin]);
    let status = || async {
        db.query_opt_text("SELECT status FROM merge_requests WHERE id = 'mr'", ())
            .await
            .unwrap()
            .unwrap()
    };
    let git_dir = cairn_core_base::jj::store_git_dir(&fx.store).unwrap();
    let refs =
        |prefix: &str| git_stdout(&git_dir, &["for-each-ref", "--format=%(refname)", prefix]);
    let repo = fx._proj.path();
    let url = git_stdout(repo, &["remote", "get-url", "origin"]);
    git(
        repo,
        &["remote", "set-url", "origin", "/nonexistent/origin"],
    );
    let outcomes = reconcile_landing_for(&fx.orch, &db, "mr").await.unwrap();
    assert!(
        matches!(&outcomes[..], [LandingRecovery::Undetermined(why)] if why.contains("deferred")),
        "{outcomes:?}"
    );
    assert_eq!(status().await, "open");
    let pin = crate::actions::default_landing::landing_pin_ref("attempt-0-publication-1");
    assert_eq!(refs(&pin), pin, "the validated squash stays pinned");
    assert_eq!(refs("refs/cairn/landed/"), "");

    git(repo, &["remote", "set-url", "origin", &url]);
    let published = || cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main").unwrap();
    let before = published();
    fx.forge.set_unreadable(true);
    cairn_core::internal::orchestrator::base_branch_sync::sync(&fx.orch, "proj-1", "main").await;
    assert_eq!(
        published(),
        before,
        "a sync publishes nothing while GitHub cannot say whose merge it is"
    );
    fx.forge.set_unreadable(false);
    block_receipts(&git_dir, true);
    cairn_core::internal::orchestrator::base_branch_sync::sync(&fx.orch, "proj-1", "main").await;
    assert_eq!(
        published(),
        before,
        "a sync publishes no landing it could not link"
    );
    let outcomes = reconcile_landing_for(&fx.orch, &db, "mr").await.unwrap();
    assert!(
        matches!(&outcomes[..], [LandingRecovery::Undetermined(why)] if why.contains("receipts")),
        "{outcomes:?}"
    );
    assert_eq!(
        published(),
        before,
        "recovery never publishes a landing it could not link"
    );
    assert_eq!(status().await, "open");
    assert_eq!(refs(&pin), pin);

    block_receipts(&git_dir, false);
    cairn_core::internal::orchestrator::base_branch_sync::sync(&fx.orch, "proj-1", "main").await;
    assert_eq!(published(), Some(commit.clone()));
    assert_eq!(
        git_stdout(
            &git_dir,
            &["rev-parse", &format!("refs/cairn/landed/{commit}")]
        ),
        validated,
        "a sync links the attempt GitHub names, not its twin"
    );
    let outcomes = reconcile_landing_for(&fx.orch, &db, "mr").await.unwrap();
    assert!(
        matches!(&outcomes[..], [LandingRecovery::Recorded(at)] if *at == commit),
        "{outcomes:?}"
    );
    assert_eq!(status().await, "merged");
    assert_eq!(
        refs("refs/cairn/landed/"),
        format!("refs/cairn/landed/{commit}")
    );
    assert_eq!(
        git_stdout(
            &git_dir,
            &["rev-parse", &format!("refs/cairn/landed/{commit}")]
        ),
        validated,
        "the receipts are the merged attempt's, not its twin's"
    );
    assert_eq!(refs(&pin), "");
    assert_eq!(fx.forge.merges().len(), 1, "recovery never merges");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_project_that_requires_phone_approval_never_merges_through_github() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    let before = origin(&fx, "main");
    fx.orch
        .db
        .local
        .execute(
            "UPDATE projects SET human_base_merge_policy =
               '{\"version\":1,\"state\":\"enabled\",\"approval_enrollment_id\":\"phone\"}'
              WHERE id = 'proj-1'",
            (),
        )
        .await
        .unwrap();
    let refused = land(&fx, &ctx).await.unwrap_err();
    assert!(refused.contains("requires phone approval"), "{refused}");
    assert!(fx.forge.merges().is_empty());
    assert_eq!(origin(&fx, "main"), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_target_that_moves_at_the_merge_still_records_what_github_landed() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let ctx = remote_default_context(&fx).await;
    let (origin_path, theirs) = (
        fx.origin_path.clone(),
        Arc::new(std::sync::Mutex::new(String::new())),
    );
    let moved = Arc::clone(&theirs);
    publication_barrier::set(&fx.store, move || {
        let base = git_stdout(&origin_path, &["rev-parse", "main"]);
        let commit = git_stdout(
            &origin_path,
            &[
                "-c",
                "user.name=O",
                "-c",
                "user.email=o@e.com",
                "commit-tree",
                &format!("{base}^{{tree}}"),
                "-p",
                &base,
                "-m",
                "raced",
            ],
        );
        git(&origin_path, &["update-ref", "refs/heads/main", &commit]);
        *moved.lock().unwrap() = commit;
    });
    let landed = crate::actions::default_landing::land_on_default(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&ctx),
        "squash",
        None,
        &JOURNAL,
    )
    .await;
    publication_barrier::clear(&fx.store);
    let landed = landed.map_err(String::from).unwrap();
    let commit = landed.landed_commit.unwrap();
    assert_eq!(origin(&fx, "main"), commit);
    assert_eq!(
        parents_of(&fx, &commit),
        vec![theirs.lock().unwrap().clone()]
    );
    let notice = landed.config_notice.expect("the reply says so");
    assert!(notice.contains("was not validated"), "{notice}");
    assert_eq!(
        landed.published.unwrap().recording_pending,
        None,
        "the landing is recorded even though its base moved"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_remote_merge_request_without_a_pull_request_never_pushes_the_default_branch() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge(&bin).await;
    let mut ctx = remote_default_context(&fx).await;
    ctx.mr.github_pr_number = None;
    let before = origin(&fx, "main");
    let refused = land(&fx, &ctx).await.unwrap_err();
    assert!(refused.contains("no pull request on GitHub"), "{refused}");
    assert_eq!(origin(&fx, "main"), before);
    assert!(fx.forge.merges().is_empty());
}
