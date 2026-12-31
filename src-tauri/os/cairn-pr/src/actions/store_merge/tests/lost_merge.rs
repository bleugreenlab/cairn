use super::forge::{age_merge_attempts, Answer, Forge, Moment};
use super::github_landing::{bookmark, land, origin};
use super::*;
use crate::actions::landing_record::{reconcile_landing_for, LandingRecovery};

async fn lose_a_merge(bin: &str) -> (MergeFixture, MergeMrContext, String) {
    let fx = setup_clean_merge_with_git(bin, cairn_core_base::services::RealGitClient).await;
    let ctx = remote_default_context(&fx).await;
    fx.forge.answer(Answer::Refuse(500, ""));
    let unknown = land(&fx, &ctx).await.unwrap_err();
    assert!(unknown.contains("unknown outcome"), "{unknown}");
    let sent = fx.forge.merges()[0]["sha"].as_str().unwrap().to_string();
    assert_eq!(origin(&fx, &ctx.source_branch), sent);
    (fx, ctx, sent)
}

async fn recover(fx: &MergeFixture) -> LandingRecovery {
    let db = fx.orch.db.local.clone();
    let mut outcomes = reconcile_landing_for(&fx.orch, &db, "mr").await.unwrap();
    assert_eq!(outcomes.len(), 1, "{outcomes:?}");
    outcomes.remove(0)
}

async fn publish(fx: &MergeFixture, branch: &str) {
    cairn_core::internal::orchestrator::base_advance::publish_managed_branch(
        &fx.orch,
        &fx.store,
        branch,
        cairn_core::internal::orchestrator::BatchAdmission::None,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_lost_merge_is_retired_and_the_pull_request_lands_once() {
    let Some(bin) = jj_bin() else { return };
    for conflicted in [false, true] {
        let (fx, ctx, lost) = lose_a_merge(&bin).await;
        let source = ctx.source_branch.as_str();
        if conflicted {
            push_main_outside_cairn(&fx, "shared.rs");
        }
        let events = journal_events(&fx).await;
        assert!(matches!(
            recover(&fx).await,
            LandingRecovery::Undetermined(_)
        ));
        assert_eq!(origin(&fx, source), lost, "a fresh answer decides nothing");
        assert_eq!(
            journal_events(&fx).await,
            events,
            "waiting journals nothing"
        );

        age_merge_attempts(&fx.orch.db.local, 120).await;
        let recovered = recover(&fx).await;
        assert!(
            matches!(recovered, LandingRecovery::NotLanded(_)),
            "{recovered:?}"
        );
        let retiring = origin(&fx, source);
        assert_ne!(retiring, lost);
        assert_eq!(origin(&fx, &format!("{source}^")), lost);
        assert_eq!(
            origin(&fx, &format!("{source}^{{tree}}")),
            origin(&fx, &format!("{lost}^{{tree}}"))
        );
        assert_eq!(
            bookmark(&fx, source),
            lost,
            "the branch and its verdicts stay"
        );
        assert!(fx.forge.deliver_lost_merge().is_err());

        publish(&fx, source).await;
        assert_eq!(origin(&fx, source), retiring, "the lost head stays retired");

        if conflicted {
            let resolved = seal_in(&fx, "child", source, "shared.rs", "pushed outside Cairn\n");
            let more = seal_in(&fx, "child", source, "more.rs", "more\n");
            assert_ne!(resolved, more);
            publish(&fx, source).await;
            assert_eq!(origin(&fx, source), more, "the resolution is published");
            continue;
        }
        fx.forge.answer(Answer::Refuse(500, ""));
        land(&fx, &ctx).await.unwrap_err();
        assert_eq!(fx.forge.merges()[1]["sha"], retiring, "a retry reuses it");
        age_merge_attempts(&fx.orch.db.local, 120).await;
        assert!(matches!(recover(&fx).await, LandingRecovery::NotLanded(_)));
        fx.orch
            .db
            .local
            .execute(
                "UPDATE landing_head_seals SET base_commit = 'another base'",
                (),
            )
            .await
            .unwrap();
        let landed = land(&fx, &ctx).await.expect("merge works again");
        assert_eq!(origin(&fx, "main"), landed);
        let sent = fx.forge.merges();
        assert_eq!(sent.len(), 3);
        assert!(
            sent[2]["sha"] != lost && sent[2]["sha"] != retiring,
            "a lost head is never sent again, even when no seal can be reused"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_lost_merge_that_lands_during_the_exit_is_recorded_as_exactly_what_landed() {
    let Some(bin) = jj_bin() else { return };
    for (moment, newer) in [
        (Moment::AfterRead(1), false),
        (Moment::BeforeRead(2), false),
        (Moment::BeforeRead(2), true),
    ] {
        let (fx, ctx, lost) = lose_a_merge(&bin).await;
        let source = ctx.source_branch.clone();
        age_merge_attempts(&fx.orch.db.local, 120).await;
        let later = newer.then(|| {
            let later = seal_in(&fx, "child", &source, "later.rs", "not merged\n");
            push_main_outside_cairn(&fx, "theirs.rs");
            git(
                fx._proj.path(),
                &[
                    "push",
                    "-q",
                    "origin",
                    &format!("{later}:refs/heads/later-objects"),
                ],
            );
            later
        });
        let (path, branch, shown) = (fx.origin_path.clone(), source.clone(), later.clone());
        fx.forge.at(moment, move |forge: &Forge| {
            if let Some(shown) = shown {
                git(
                    &path,
                    &["update-ref", &format!("refs/heads/{branch}"), &shown],
                );
            }
            forge.finish_lost_merge();
        });
        let recovered = recover(&fx).await;
        let merged = fx.forge.merged().expect("the lost merge landed");
        assert_eq!(
            recovered,
            LandingRecovery::Recorded(merged.clone()),
            "{moment:?} {newer}"
        );
        assert_eq!(origin(&fx, "main"), merged);
        assert_eq!(fx.forge.merges().len(), 1);
        let recorded = fx
            .orch
            .db
            .local
            .query_opt_text(
                "SELECT status || ' ' || merged_commit || ' ' || merged_source_commit
                   FROM merge_requests WHERE id = 'mr'",
                (),
            )
            .await
            .unwrap();
        let recorded = recorded.unwrap();
        assert!(
            recorded.starts_with(&format!("merged {merged} ")),
            "{recorded}"
        );
        assert_eq!(recorded.ends_with(&lost), !newer, "{recorded}");
        if let Some(later) = later {
            assert_eq!(bookmark(&fx, &source), later, "unlanded work is kept");
            let files = git_stdout(&fx.origin_path, &["ls-tree", "--name-only", &merged]);
            assert!(!files.contains("later.rs"), "{files}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn the_exit_waits_for_a_live_sender_and_says_when_github_refuses_the_push() {
    use crate::actions::default_landing::PublicationInFlight;
    use std::os::unix::fs::PermissionsExt;
    let Some(bin) = jj_bin() else { return };
    let (fx, ctx, lost) = lose_a_merge(&bin).await;
    let (db, source) = (fx.orch.db.local.clone(), ctx.source_branch.as_str());
    age_merge_attempts(&db, 120).await;

    let sending = PublicationInFlight::enter(&db, "attempt-0-publication-1").unwrap();
    assert_eq!(recover(&fx).await, LandingRecovery::Busy);
    assert_eq!(origin(&fx, source), lost);
    drop(sending);

    let hook = fx.origin_path.join("hooks/update");
    std::fs::write(&hook, "#!/bin/sh\necho 'branch is protected' >&2\nexit 1\n").unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    let events = journal_events(&fx).await;
    let blocked = recover(&fx).await;
    assert!(
        matches!(&blocked, LandingRecovery::Undetermined(why)
            if why.contains("let Cairn push") && why.contains("push any new commit")),
        "{blocked:?}"
    );
    let refusal = || {
        db.query_opt_text(
            "SELECT retire_error FROM landing_head_seals WHERE retires_head IS NOT NULL",
            (),
        )
    };
    assert!(refusal().await.unwrap().is_some());
    assert_eq!(
        journal_events(&fx).await,
        events,
        "a failed pass restarts no clock"
    );

    super::forge::protect_main(&fx.origin_path);
    fx.forge.set_unreadable(true);
    assert!(matches!(
        recover(&fx).await,
        LandingRecovery::Undetermined(_)
    ));
    fx.forge.set_unreadable(false);
    let newer = seal_in(&fx, "child", source, "later.rs", "later\n");
    let judged = Arc::new(std::sync::Mutex::new(String::new()));
    let (seen, path, branch) = (judged.clone(), fx.origin_path.clone(), source.to_string());
    fx.forge.at(Moment::BeforeRead(1), move |_: &Forge| {
        *seen.lock().unwrap() = git_stdout(&path, &["rev-parse", &branch]);
    });
    std::fs::write(
        &hook,
        format!("#!/bin/sh\n[ \"$3\" != {newer} ] || {{ echo refused >&2; exit 1; }}\n"),
    )
    .unwrap();
    let owed = recover(&fx).await;
    assert!(
        matches!(&owed, LandingRecovery::Undetermined(why) if why.contains("newer commits")),
        "{owed:?}"
    );
    assert_eq!(
        journal_events(&fx).await,
        events,
        "the attempt stays pending until its newer work is published"
    );
    assert_ne!(origin(&fx, source), newer);
    assert!(refusal().await.unwrap().is_some());
    super::forge::protect_main(&fx.origin_path);
    let settled = recover(&fx).await;
    assert!(
        matches!(settled, LandingRecovery::NotLanded(_)),
        "{settled:?}"
    );
    assert_eq!(refusal().await.unwrap(), None);
    assert_ne!(
        *judged.lock().unwrap(),
        newer,
        "newer work waits for the verdict"
    );
    assert_eq!(origin(&fx, source), newer, "and is published after it");
}
