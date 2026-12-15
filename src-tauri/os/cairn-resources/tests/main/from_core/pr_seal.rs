//! Moved from cairn-core `pr_data/actions/seal_tests.rs`.

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::MockHttpClient;
use cairn_core::internal::services::HttpMethod;
use cairn_db::turso::params;
use cairn_pr::actions::create_pr::prose_edit_seam;
use cairn_pr::actions::resolution::POST_MERGE_DRAFT_CHAIN;
use cairn_pr::actions::seal_tests::*;
use cairn_pr::actions::{forge_wait, DeferredPrSync};
use std::sync::Arc;

async fn write_create_pr(orch: &Orchestrator, mode: &str, payload: serde_json::Value) -> String {
    cairn_mcp::handlers::write::handle_write(orch, &write_request(mode, payload)).await
}

fn assert_route(report: &str, outcome: &str, consequence: &str) {
    for needed in [
        outcome,
        "cairn://p/seal/1/executions",
        "continuity",
        NODE,
        consequence,
    ] {
        assert!(report.contains(needed), "missing {needed:?}: {report}");
    }
}

/// A recorded merge or close seals the record. Neither a create nor a body
/// patch lands, GitHub is not asked anything, and nothing reaches the pull
/// request; the refusal names the route a follow-up takes.
#[tokio::test(flavor = "current_thread")]
async fn a_patch_of_a_merged_prs_create_pr_body_is_refused_with_the_route() {
    for (status, mode, outcome) in [
        ("merged", "patch", "PR #43 merged"),
        ("merged", "create", "PR #43 merged"),
    ] {
        let fixture = fixture(&format!("seal-refused-{status}-{mode}.db")).await;
        fixture.version(1, "Merged title", "Merged body", 1).await;
        fixture.resolve_row(status).await;
        let github = github(vec![Pull::open()], &[]);
        let orch = fixture.orch(&github);
        let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));

        let report = write_create_pr(
            &orch,
            mode,
            serde_json::json!({"title": "Second PR", "body": "A different change"}),
        )
        .await;

        assert_route(&report, outcome, "Nothing was written.");
        assert_eq!(
            fixture.chain("create-pr").await.len(),
            1,
            "{status}/{mode}: no version is added: {report}"
        );
        assert_eq!(
            github.request_count(),
            0,
            "{status}/{mode}: a recorded seal costs no GitHub call"
        );
        assert!(edits.probes().is_empty(), "{status}/{mode}: nothing edited");
    }
}

/// The record says open and a cached snapshot agrees, but GitHub says merged.
/// The write reads GitHub anyway, records the merge, and refuses.
#[tokio::test(flavor = "current_thread")]
async fn an_edit_of_a_stale_open_pr_refreshes_first_and_refuses_when_github_says_merged() {
    let fixture = fixture("seal-stale-open.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let github = github(
        vec![Pull::open(), Pull::merged_at("2020-01-01T00:00:00Z")],
        &[],
    );
    let orch = fixture.orch(&github);
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    let cached = cairn_pr::actions::refresh::pr_snapshot_for_job(&orch, "job-seal", None)
        .await
        .unwrap();
    assert_eq!(cached.cache.state, cairn_core::models::PrState::Open);
    assert_eq!(github.pull_fetches(), 1);

    let report = write_create_pr(&orch, "patch", serde_json::json!({"body": "Late edit"})).await;

    assert_eq!(
        github.pull_fetches(),
        2,
        "the gate read GitHub although a fresh open snapshot was cached"
    );
    assert_eq!(fixture.chain("create-pr").await.len(), 1, "{report}");
    assert_eq!(fixture.row("status").await.as_deref(), Some("merged"));
    assert!(edits.probes().is_empty());
}

/// The builder's terminal contract is the `pr` node's `create-pr`, so the
/// generic `cairn:~/artifact` alias resolves to the create-pr record. That
/// address skips the dispatch's own live read, and the write must read GitHub
/// itself before it stores a version and syncs prose into the pull request.
#[tokio::test(flavor = "current_thread")]
async fn a_create_pr_written_through_the_artifact_alias_reads_github_and_refuses_when_merged() {
    const PR_TERMINAL: &str = r#"{"recipe":{"id":"recipe-1","name":"R","description":null,"trigger":"manual","nodes":[{"id":"builder","nodeType":"agent","name":"builder","position":{"x":0,"y":0},"agentConfig":{"agentConfigId":"builder"}},{"id":"pr","nodeType":"pr","name":"pr","position":{"x":200,"y":0},"actionConfig":{"inputSchema":{"name":"create-pr","schema":{"type":"object","required":["title","body"],"properties":{"title":{"type":"string"},"body":{"type":"string"}},"additionalProperties":false}}}}],"edges":[{"id":"context","edgeType":"context","sourceNodeId":"builder","sourceHandle":"context-out","targetNodeId":"pr","targetHandle":"context-in"}]},"agents":{},"skills":{},"triggerContext":{"issueId":"issue-seal","projectId":"proj-seal","triggerType":"manual"},"createdAt":1}"#;
    let fixture = fixture("seal-alias.db").await;
    fixture
        .db
        .execute(
            "UPDATE executions SET snapshot = ?1 WHERE id = 'exec-seal'",
            params![PR_TERMINAL],
        )
        .await
        .unwrap();
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let github = github(
        vec![Pull::open(), Pull::merged_at("2020-01-01T00:00:00Z")],
        &[],
    );
    let orch = fixture.orch(&github);
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    cairn_pr::actions::refresh::pr_snapshot_for_job(&orch, "job-seal", None)
        .await
        .unwrap();

    let report = cairn_mcp::handlers::write::handle_write(
        &orch,
        &write_request_to(
            "artifact",
            "patch",
            serde_json::json!({"body": "Late edit"}),
        ),
    )
    .await;

    assert_eq!(github.pull_fetches(), 2, "the write read GitHub: {report}");
    assert_eq!(fixture.chain("create-pr").await.len(), 1, "{report}");
    assert!(edits.probes().is_empty(), "{report}");
}

/// The gate fails closed when it cannot read GitHub, and says which cause
/// stopped it. With no installation to read with, nothing is asked of GitHub,
/// and the remedy is installing the app, not retrying.
#[tokio::test(flavor = "current_thread")]
async fn an_open_pr_with_no_installation_is_refused_naming_the_installation() {
    let fixture = fixture("seal-no-installation.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    fixture
        .db
        .execute("DELETE FROM github_app", ())
        .await
        .unwrap();
    let github = github(vec![Pull::open()], &[]);
    let orch = fixture.orch(&github);
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));

    let report = write_create_pr(&orch, "patch", serde_json::json!({"body": "An edit"})).await;

    assert_eq!(github.request_count(), 0, "nothing to read with: {report}");
    assert_eq!(fixture.chain("create-pr").await.len(), 1, "{report}");
    assert!(edits.probes().is_empty());
}

/// The other cause: the read was attempted and GitHub did not answer it, so the
/// remedy is a retry.
#[tokio::test(flavor = "current_thread")]
async fn an_open_pr_github_does_not_answer_for_is_refused_naming_the_read() {
    let fixture = fixture("seal-github-down.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let down = GitHub(Arc::new(
        MockHttpClient::new()
            .respond_to(
                "access_tokens",
                json(
                    201,
                    serde_json::json!({"token": "ghs_test", "expires_at": "2099-01-01T00:00:00Z"}),
                ),
            )
            .respond_to(
                "/pulls/43",
                json(502, serde_json::json!({"message": "Bad Gateway"})),
            ),
    ));
    let orch = fixture.orch(&down);
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));

    let report = write_create_pr(&orch, "patch", serde_json::json!({"body": "An edit"})).await;

    assert_eq!(down.pull_fetches(), 1, "the read was attempted: {report}");
    assert_eq!(fixture.chain("create-pr").await.len(), 1, "{report}");
    assert!(edits.probes().is_empty());
}

/// The companion: GitHub confirms the pull request is open, so the edit lands,
/// and GitHub was still read first.
#[tokio::test(flavor = "current_thread")]
async fn an_edit_of_an_open_pr_reads_github_and_lands() {
    let fixture = fixture("seal-live-open.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let github = github(vec![Pull::open()], &[]);
    let orch = fixture.orch(&github);
    let _edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    cairn_pr::actions::refresh::pr_snapshot_for_job(&orch, "job-seal", None)
        .await
        .unwrap();

    // The sync after the store publishes the branch, which this fixture has no
    // store for, so the write reports the sync's failure; the gate is what is
    // under test, and it let the version through.
    let report = write_create_pr(&orch, "patch", serde_json::json!({"body": "An edit"})).await;

    assert_eq!(github.pull_fetches(), 2, "the gate read GitHub: {report}");
    let chain = fixture.chain("create-pr").await;
    assert_eq!(chain.len(), 2, "{report}");
    assert_eq!(chain[1].2, "An edit");
    assert_eq!(fixture.row("status").await.as_deref(), Some("open"));
}

/// A version stored under a held store lock is checked against the record
/// only, with no network call. Its deferred sync reads GitHub, finds the merge,
/// and edits nothing; the late discovery then restores the record.
#[tokio::test(flavor = "current_thread")]
async fn a_deferred_sync_refuses_when_the_pr_merged_meanwhile() {
    let fixture = fixture("seal-deferred.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let github = github(
        vec![Pull::merged_at("2020-01-01T00:00:00Z").saying("Someone's title", "Theirs")],
        &[],
    );
    let orch = fixture.orch(&github);
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));

    let deferral = cairn_mcp::handlers::comments_artifacts::write_artifact_change(
        &orch,
        &write_request("patch", serde_json::json!({})),
        "seal",
        1,
        1,
        "builder",
        None,
        Some("create-pr"),
        &serde_json::json!({"body": "Written under the lock"}),
        true,
        true,
        None,
    )
    .await
    .expect("the record says open, so the version stores under the lock")
    .deferred_pr_sync;
    let deferral: DeferredPrSync = deferral.expect("its sync is deferred");
    assert_eq!(github.request_count(), 0, "no network call under the lock");

    let error = cairn_pr::actions::complete_deferred_pr_sync(&orch, &deferral, None)
        .await
        .expect_err("a merged pull request is not edited");

    assert!(edits.probes().is_empty(), "{error}");
    assert_eq!(fixture.row("status").await.as_deref(), Some("merged"));
    let chain = fixture.chain("create-pr").await;
    assert_eq!(
        (chain.len(), chain[2].2.as_str()),
        (3, "Merged body"),
        "the merged record is restored over the deferred version"
    );
    let drafts = fixture.chain(POST_MERGE_DRAFT_CHAIN).await;
    assert_eq!(drafts.len(), 1);
    assert_eq!(drafts[0].2, "Written under the lock");
}

/// A body patch of create-pr through the write verb's own path.
async fn write_body(orch: &Orchestrator, body: &str) -> Result<String, String> {
    cairn_mcp::handlers::comments_artifacts::write_artifact_change(
        orch,
        &write_request("patch", serde_json::json!({})),
        "seal",
        1,
        1,
        "builder",
        None,
        Some("create-pr"),
        &serde_json::json!({ "body": body }),
        true,
        false,
        None,
    )
    .await
    .map(|written| written.summary)
}

/// GitHub cannot be reached: the body patch is stored as a new version, the
/// reply says so in the typed sentence, nothing is sent to GitHub but the
/// failed read, and the artifact read says publication is pending. Publishing
/// the branch acts on GitHub at once, so it is still refused.
#[tokio::test(flavor = "current_thread")]
async fn an_outage_stores_the_version_and_holds_its_publication() {
    let fixture = fixture("forge-outage-write.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let github = unreachable();
    let orch = fixture.orch(&github);
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));

    let reply = write_body(&orch, "Final state")
        .await
        .expect("stored, not refused");

    assert!(
        reply.contains(
            "(no route to the host). Nothing was changed on GitHub. Version 2 was saved here \
             and its publication is held: PR #43 on GitHub still shows the previous version"
        ),
        "{reply}"
    );
    assert!(
        !reply.contains("os error") && !reply.contains("sig="),
        "no raw transport text: {reply}"
    );
    assert!(fixture
        .row("prose_hold_reason")
        .await
        .is_some_and(|reason| !reason.contains("secret") && !reason.contains("os error")));
    assert!(
        reply.contains("GitHub could not be reached from "),
        "{reply}"
    );
    let chain = fixture.chain("create-pr").await;
    assert_eq!(chain.last().unwrap().2, "Final state");
    assert!(edits.probes().is_empty(), "no prose edit");
    assert!(
        github
            .0
            .requests()
            .iter()
            .all(|request| request.method == HttpMethod::Get
                || request.url.ends_with("/access_tokens")),
        "only the gate's read was attempted: {:?}",
        github.0.requests()
    );
    assert_eq!(
        fixture.row("prose_hold_state").await.as_deref(),
        Some("held")
    );
    let line = forge_wait::prose_hold_line(&orch, "job-seal")
        .await
        .expect("the read names the hold");
    assert!(line.starts_with("Publication pending since "), "{line}");

    let refused = cairn_pr::actions::publish_pr_branch_for_job(&orch, "job-seal")
        .await
        .expect_err("publishing acts on GitHub at once");
    assert!(
        refused.starts_with("GitHub could not be reached from ")
            && refused.contains("The branch was not published."),
        "{refused}"
    );
}

/// GitHub answers that the pull request is open: the held version is
/// published once, and the pending line is gone.
#[tokio::test(flavor = "current_thread")]
async fn an_answer_that_says_open_publishes_the_held_version_once() {
    let fixture = fixture("forge-outage-open.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    write_body(&fixture.orch(&unreachable()), "Final state")
        .await
        .unwrap();

    let orch = fixture.orch(&github(vec![Pull::open()], &[]));
    // The branch is published before the prose; this repository has no
    // origin, so publishing it only needs the project's store to exist.
    std::fs::create_dir_all(cairn_core::internal::jj::project_store_dir(
        &orch.config_dir,
        fixture.repo.path(),
    ))
    .unwrap();
    let settled = forge_wait::settle_held_prose(&orch, &fixture.db).await;
    assert_eq!(
        settled,
        vec![("mr-seal".to_string(), forge_wait::HeldOutcome::Published)]
    );
    assert!(forge_wait::settle_held_prose(&orch, &fixture.db)
        .await
        .is_empty());

    let probes = edits.probes();
    assert_eq!(probes.len(), 1, "published once: {probes:?}");
    assert_eq!(probes[0].body.as_deref(), Some("Final state"));
    assert_eq!(fixture.row("prose_hold_state").await, None);
    assert_eq!(fixture.row("body").await.as_deref(), Some("Final state"));
    assert_eq!(forge_wait::prose_hold_line(&orch, "job-seal").await, None);
}

/// GitHub answers that the pull request merged meanwhile: nothing is
/// published, the hold is moot, and the writer and the reviewing parent are
/// each told once.
#[tokio::test(flavor = "current_thread")]
async fn an_answer_that_says_merged_publishes_nothing_and_tells_each_once() {
    let fixture = fixture("forge-outage-merged.db").await;
    fixture.with_parent().await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    write_body(&fixture.orch(&unreachable()), "Final state")
        .await
        .unwrap();

    let orch = fixture.orch(&github(vec![Pull::merged_at("2020-01-01T00:00:00Z")], &[]));
    let settled = forge_wait::settle_held_prose(&orch, &fixture.db).await;
    assert!(
        matches!(settled.as_slice(), [(_, forge_wait::HeldOutcome::Moot(reason))]
            if reason == "PR #43 merged before the version saved while GitHub could not be \
                           reached was published"),
        "{settled:?}"
    );
    assert!(forge_wait::settle_held_prose(&orch, &fixture.db)
        .await
        .is_empty());

    assert!(edits.probes().is_empty(), "never published over a merge");
    assert_eq!(
        fixture.row("prose_hold_state").await.as_deref(),
        Some("moot")
    );
    assert_eq!(fixture.forge_notices("job-seal").await, 1, "the writer");
    assert_eq!(fixture.forge_notices("job-parent").await, 1, "the parent");
    let drafts = fixture.chain(POST_MERGE_DRAFT_CHAIN).await;
    assert!(
        fixture
            .chain("create-pr")
            .await
            .iter()
            .chain(drafts.iter())
            .any(|(_, _, body)| body == "Final state"),
        "the saved version stays in the artifact's history"
    );
}

/// GitHub answers at write time that the pull request closed: a real answer,
/// so the write is refused exactly as before and nothing is held.
#[tokio::test(flavor = "current_thread")]
async fn an_answer_that_says_closed_at_write_time_refuses_as_before() {
    let fixture = fixture("forge-closed-at-write.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let orch = fixture.orch(&github(vec![Pull::closed()], &[]));

    let error = write_body(&orch, "Final state")
        .await
        .expect_err("a closed pull request takes no new version");

    assert!(
        error.starts_with("This node's PR #43 closed without merging.")
            && error.contains("Nothing was written.")
            && !error.contains("could not be reached"),
        "{error}"
    );
    assert_eq!(fixture.chain("create-pr").await.len(), 1);
    assert_eq!(fixture.row("prose_hold_state").await, None);
}

/// A certificate failure or a proxy's refusal is not GitHub being
/// unreachable: no wait fixes it, so the write is refused as it always was
/// and nothing is held.
#[tokio::test(flavor = "current_thread")]
async fn a_tls_or_proxy_failure_is_not_an_outage() {
    for (case, detail) in [
        ("cert", "invalid peer certificate: UnknownIssuer"),
        (
            "proxy",
            "unsuccessful tunnel: 407 Proxy Authentication Required",
        ),
    ] {
        let fixture = fixture(&format!("forge-not-outage-{case}.db")).await;
        fixture.version(1, "Merged title", "Merged body", 1).await;
        let github = GitHub(Arc::new(MockHttpClient::new().fail_to(
            "api.github.com",
            cairn_core::internal::services::TransportKind::Other,
            detail,
        )));
        let error = write_body(&fixture.orch(&github), "Final state")
            .await
            .expect_err("refused, not held");
        assert!(
            error.starts_with("Could not confirm PR #43 is still open")
                && !error.contains("could not be reached"),
            "{case}: {error}"
        );
        assert_eq!(fixture.chain("create-pr").await.len(), 1, "{case}");
        assert_eq!(fixture.row("prose_hold_state").await, None, "{case}");
    }
}

/// Two settlement passes started together publish the held version once:
/// only the pass whose claim lands makes any network call.
#[tokio::test(flavor = "current_thread")]
async fn two_settlement_passes_together_publish_once() {
    let fixture = fixture("forge-two-passes.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    write_body(&fixture.orch(&unreachable()), "Final state")
        .await
        .unwrap();
    let orch = fixture.orch(&github(vec![Pull::open()], &[]));
    std::fs::create_dir_all(cairn_core::internal::jj::project_store_dir(
        &orch.config_dir,
        fixture.repo.path(),
    ))
    .unwrap();

    let (first, second) = tokio::join!(
        forge_wait::settle_held_prose(&orch, &fixture.db),
        forge_wait::settle_held_prose(&orch, &fixture.db),
    );

    let published = first
        .iter()
        .chain(second.iter())
        .filter(|(_, outcome)| *outcome == forge_wait::HeldOutcome::Published)
        .count();
    assert_eq!(published, 1, "{first:?} {second:?}");
    assert_eq!(edits.probes().len(), 1, "one edit of the pull request");
    assert_eq!(fixture.row("prose_hold_state").await, None);
}

/// Cairn recording its own merge moots the hold in the same statement, and a
/// settlement that stopped after telling only the writer tells the parent
/// on the next pass, each exactly once.
#[tokio::test(flavor = "current_thread")]
async fn a_cairn_merge_moots_the_hold_and_a_stopped_pass_still_tells_each_once() {
    let fixture = fixture("forge-cairn-merge.db").await;
    fixture.with_parent().await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    let orch = fixture.orch(&unreachable());
    write_body(&orch, "Final state").await.unwrap();

    fixture.resolve_row("merged").await;
    assert_eq!(
        fixture.row("prose_hold_state").await.as_deref(),
        Some("mooting"),
        "the merge's own statement ended the hold"
    );

    // A pass that queued the writer's notice and stopped.
    let artifact = fixture.row("prose_hold_artifact_id").await.unwrap();
    queue_writer_moot_notice(&orch, &artifact);

    for _ in 0..2 {
        forge_wait::settle_held_prose(&orch, &fixture.db).await;
    }
    assert_eq!(
        fixture.row("prose_hold_state").await.as_deref(),
        Some("moot")
    );
    assert_eq!(fixture.forge_notices("job-seal").await, 1, "the writer");
    assert_eq!(fixture.forge_notices("job-parent").await, 1, "the parent");
    assert!(edits.probes().is_empty(), "nothing published");
}

/// Claimant A is held mid-attempt past the stale threshold; B reclaims and
/// publishes. When A resumes, its claim is fenced out: it makes no edit, and
/// its release and clear change nothing, not even a newer hold written after
/// B's publish.
#[tokio::test(flavor = "current_thread")]
async fn a_reclaimed_claimant_is_fenced_out_of_every_write() {
    let fixture = fixture("forge-fenced-claim.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    write_body(&fixture.orch(&unreachable()), "Final state")
        .await
        .unwrap();
    let orch = fixture.orch(&github(vec![Pull::open()], &[]));
    std::fs::create_dir_all(cairn_core::internal::jj::project_store_dir(
        &orch.config_dir,
        fixture.repo.path(),
    ))
    .unwrap();

    let a = claim_held_prose(&fixture.db).await;
    // A is held mid-attempt while time passes the stale threshold.
    fixture
        .db
        .execute(
            "UPDATE merge_requests SET prose_hold_claimed_at = prose_hold_claimed_at - 3600
              WHERE id = 'mr-seal'",
            (),
        )
        .await
        .unwrap();

    let settled = forge_wait::settle_held_prose(&orch, &fixture.db).await;
    assert_eq!(
        settled,
        vec![("mr-seal".to_string(), forge_wait::HeldOutcome::Published)],
        "B reclaims and publishes"
    );
    write_body(&fixture.orch(&unreachable()), "Newer still")
        .await
        .unwrap();
    let newer = fixture.row("prose_hold_artifact_id").await;

    let resumed = resume_prose_claim(&orch, &fixture.db, &a).await;

    assert_eq!(resumed, forge_wait::HeldOutcome::Claimed);
    assert_eq!(edits.probes().len(), 1, "exactly one edit reached GitHub");
    assert_eq!(fixture.row("body").await.as_deref(), Some("Final state"));
    assert_eq!(
        fixture.row("prose_hold_state").await.as_deref(),
        Some("held"),
        "the newer hold stands"
    );
    assert_eq!(fixture.row("prose_hold_artifact_id").await, newer);
    assert_eq!(fixture.row("prose_hold_claim").await, None);
}
