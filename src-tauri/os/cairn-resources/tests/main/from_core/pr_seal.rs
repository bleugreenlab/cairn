use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::services::testing::MockHttpClient;
use cairn_core_base::services::HttpMethod;
use cairn_db::turso::params;
use cairn_pr::actions::create_pr::prose_edit_seam;
use cairn_pr::actions::resolution::POST_MERGE_DRAFT_CHAIN;
use cairn_pr::actions::seal_tests::*;
use cairn_pr::actions::{forge_wait, DeferredPrSync};
use std::sync::Arc;

async fn write_create_pr(orch: &Orchestrator, mode: &str, payload: serde_json::Value) -> String {
    cairn_mcp::handlers::write::handle_write(orch, &write_request(mode, payload)).await
}

#[tokio::test(flavor = "current_thread")]
async fn withdrawal_preview_keeps_the_branch_frozen_until_an_authorized_patch() {
    use cairn_common::protocol::{CallbackRequest, DispatchOrigin};
    use cairn_core::internal::callback::types::{ChangeItem, ChangeMode};
    use cairn_core::runs::branch::{publication_authority_in, PublicationAuthority};
    use cairn_db::storage::merge_queue as queue;
    use cairn_resources::testing::mutations::dispatch_resource_change;

    let fixture = fixture("seal-withdrawal.db").await;
    fixture.version(1, "Change", "Body", 1).await;
    fixture.db.execute_script(
        "INSERT INTO threads(id,project_id,name,created_at,updated_at)
           VALUES('thread-withdraw','proj-seal','withdraw-parent',1,1);
         UPDATE issues SET parent_thread_id='thread-withdraw' WHERE id='issue-seal';
         INSERT INTO jobs(id,project_id,thread_id,status,uri_segment,created_at,updated_at)
           VALUES('job-withdraw-parent','proj-seal','thread-withdraw','running','thread',1,1);
         INSERT INTO jobs(id,project_id,issue_id,execution_id,status,recipe_node_id,uri_segment,created_at,updated_at)
           VALUES('job-withdraw-other','proj-seal','issue-seal','exec-seal','running','other','other',1,1);
         INSERT INTO runs(id,job_id,project_id,issue_id,status,created_at,updated_at) VALUES
           ('run-withdraw-parent','job-withdraw-parent','proj-seal',NULL,'live',1,1),
           ('run-withdraw-builder','job-seal','proj-seal','issue-seal','live',1,1),
           ('run-withdraw-other','job-withdraw-other','proj-seal','issue-seal','live',1,1);",
    ).await.unwrap();
    let github = github(vec![Pull::open()], &[]);
    let orch = fixture.orch(&github);
    let entry = queue::NewEntry {
        project_id: "proj-seal".into(),
        issue_id: "issue-seal".into(),
        branch: "feature".into(),
        head_sha: "h".repeat(40),
        authorization_ref: "test".into(),
        priority: queue::EntryPriority::Ordinary,
        risk_tier: queue::RiskTier::Ordinary,
        risk_reason: None,
        scope_json: None,
        reentry_of: None,
        fix_round: 0,
        publication_id: None,
        execution_id: None,
        node_id: None,
        submission_id: None,
        precondition: None,
        now_ms: 1,
    };
    let queue::CheckIn::Inserted(entry_id) = queue::check_in(&fixture.db, &entry).await.unwrap()
    else {
        panic!("expected a new entry");
    };

    let operator = CallbackRequest {
        origin: Some(DispatchOrigin::DesktopOperator),
        ..Default::default()
    };
    let anonymous = CallbackRequest::default();
    let mut item = ChangeItem {
        target: NODE.into(),
        mode: ChangeMode::Patch,
        payload: Some(serde_json::json!({"action":"withdraw"})),
    };
    let caller = |run: &str| CallbackRequest {
        run_id: Some(run.to_string()),
        ..Default::default()
    };
    let unrelated = caller("run-withdraw-other");
    for suffix in ["/create-pr", "/artifact", ""] {
        item.target = format!("{NODE}{suffix}");
        for preview in [false, true] {
            assert!(
                dispatch_resource_change(&orch, &anonymous, 0, &item, preview)
                    .await
                    .is_err()
            );
        }
        for preview in [false, true] {
            let error = dispatch_resource_change(&orch, &unrelated, 0, &item, preview)
                .await
                .unwrap_err();
            assert!(format!("{error:?}").contains("current parent"), "{error:?}");
        }
        dispatch_resource_change(&orch, &operator, 0, &item, true)
            .await
            .unwrap();
        assert!(matches!(
            publication_authority_in(&fixture.db, "job-seal", None, Some("feature")).await,
            PublicationAuthority::Frozen(_)
        ));
    }
    assert_eq!(
        queue::assess_withdrawal(&fixture.db, &entry_id)
            .await
            .unwrap(),
        queue::Withdrawal::Withdrawn { live_batch: None }
    );

    fixture
        .db
        .execute(
            "UPDATE merge_requests SET source_branch='superseded' WHERE id='mr-seal'",
            (),
        )
        .await
        .unwrap();
    dispatch_resource_change(&orch, &operator, 0, &item, false)
        .await
        .unwrap();
    assert!(queue::active_entry_for_issue(&fixture.db, "issue-seal")
        .await
        .unwrap()
        .is_some());
    fixture
        .db
        .execute(
            "UPDATE merge_requests SET source_branch='feature' WHERE id='mr-seal'",
            (),
        )
        .await
        .unwrap();

    let artifact_uri = format!("{NODE}/create-pr");
    let rendered =
        cairn_pr::actions::render_live_pr_section(&orch, "job-seal", &artifact_uri, false, None)
            .await
            .unwrap();
    assert!(
        rendered.contains(&format!(
            "[withdraw]({artifact_uri}): patch with action:\"withdraw\""
        )),
        "{rendered}"
    );
    let reads = github.request_count();
    dispatch_resource_change(&orch, &operator, 0, &item, false)
        .await
        .unwrap();
    assert!(matches!(
        publication_authority_in(&fixture.db, "job-seal", None, Some("feature")).await,
        PublicationAuthority::Authorized
    ));
    let reason = fixture
        .db
        .query_text(
            "SELECT state_reason FROM merge_queue_entries WHERE id = ?1",
            params![entry_id],
        )
        .await
        .unwrap();
    assert_eq!(reason.as_deref(), Some("operator_requested"));
    for run in ["run-withdraw-parent", "run-withdraw-builder"] {
        let queue::CheckIn::Inserted(id) = queue::check_in(&fixture.db, &entry).await.unwrap()
        else {
            panic!("expected a fresh entry");
        };
        let caller = caller(run);
        dispatch_resource_change(&orch, &caller, 0, &item, true)
            .await
            .unwrap();
        dispatch_resource_change(&orch, &caller, 0, &item, false)
            .await
            .unwrap();
        assert_eq!(
            fixture
                .db
                .query_text(
                    "SELECT state_reason FROM merge_queue_entries WHERE id = ?1",
                    params![id],
                )
                .await
                .unwrap()
                .as_deref(),
            Some("filer_requested")
        );
    }
    assert_eq!(fixture.row("status").await.as_deref(), Some("open"));
    assert_eq!(github.request_count(), reads);
    let rendered =
        cairn_pr::actions::render_live_pr_section(&orch, "job-seal", &artifact_uri, false, None)
            .await
            .unwrap();
    assert!(!rendered.contains("[withdraw]"), "{rendered}");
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

    // WHY: the fixture has no store, so the sync after it fails; the gate let the version through.
    let report = write_create_pr(&orch, "patch", serde_json::json!({"body": "An edit"})).await;

    assert_eq!(github.pull_fetches(), 2, "the gate read GitHub: {report}");
    let chain = fixture.chain("create-pr").await;
    assert_eq!(chain.len(), 2, "{report}");
    assert_eq!(chain[1].2, "An edit");
    assert_eq!(fixture.row("status").await.as_deref(), Some("open"));
}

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

    let outcome = cairn_pr::actions::complete_deferred_pr_sync(&orch, &deferral, None)
        .await
        .unwrap();
    let cairn_pr::actions::DeferredPrSyncOutcome::Moot { reply } = outcome else {
        panic!("expected moot settlement, got {outcome:?}");
    };
    assert!(
        reply.contains("PR #43 merged") && reply.contains("Nothing was reopened"),
        "{reply}"
    );
    assert!(edits.probes().is_empty(), "{reply}");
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

#[tokio::test(flavor = "current_thread")]
async fn an_answer_that_says_open_publishes_the_held_version_once() {
    let fixture = fixture("forge-outage-open.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    write_body(&fixture.orch(&unreachable()), "Final state")
        .await
        .unwrap();

    let orch = fixture.orch(&github(vec![Pull::open()], &[]));
    std::fs::create_dir_all(cairn_core_base::jj::project_store_dir(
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
            cairn_core_base::services::TransportKind::Other,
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

#[tokio::test(flavor = "current_thread")]
async fn two_settlement_passes_together_publish_once() {
    let fixture = fixture("forge-two-passes.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    write_body(&fixture.orch(&unreachable()), "Final state")
        .await
        .unwrap();
    let orch = fixture.orch(&github(vec![Pull::open()], &[]));
    std::fs::create_dir_all(cairn_core_base::jj::project_store_dir(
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

#[tokio::test(flavor = "current_thread")]
async fn a_reclaimed_claimant_is_fenced_out_of_every_write() {
    let fixture = fixture("forge-fenced-claim.db").await;
    fixture.version(1, "Merged title", "Merged body", 1).await;
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    write_body(&fixture.orch(&unreachable()), "Final state")
        .await
        .unwrap();
    let orch = fixture.orch(&github(vec![Pull::open()], &[]));
    std::fs::create_dir_all(cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        fixture.repo.path(),
    ))
    .unwrap();

    let a = claim_held_prose(&fixture.db).await;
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

#[tokio::test(flavor = "current_thread")]
async fn a_managed_publish_hold_keeps_the_applied_patch_owed_until_origin_is_ready() {
    let fixture = fixture("forge-managed-hold.db").await;
    fixture.version(1, "Title", "Anchor", 1).await;
    let origin = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let git = |cwd: &std::path::Path, args: &[&str]| {
        let output = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
    };
    git(origin.path(), &["init", "--bare", "-b", "main"]);
    let repo = fixture.repo.path();
    git(repo, &["init", "-b", "main"]);
    git(
        repo,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "--allow-empty",
            "-m",
            "initial",
        ],
    );
    git(
        repo,
        &["remote", "add", "origin", origin.path().to_str().unwrap()],
    );

    let github = github(vec![Pull::open()], &[]);
    let orch = fixture.orch(&github);
    let layout = crate::common::provision_jj_workspace(
        &orch.config_dir,
        repo,
        &workspace.path().join("feature"),
        "feature",
    );
    fixture
        .db
        .execute(
            "INSERT INTO branch_regenerations
            (project_id, store_path, bookmark, install_group, rule_json, stale_json,
             installed_head, base_commit, state, created_ms, updated_ms)
         VALUES ('proj-seal', ?1, 'feature', 'group-1', ?2, '[]', 'head', 'base', 'pending', 1, 1)",
            params![
                layout.store_dir.to_string_lossy().as_ref(),
                r#"{"paths":["gen.rs"],"regenerate":"gen","check":"check"}"#,
            ],
        )
        .await
        .unwrap();

    let published = origin.path().to_owned();
    let edits = prose_edit_seam::install(repo, move |_| {
        let output = std::process::Command::new("git")
            .current_dir(&published)
            .args(["show-ref", "--verify", "refs/heads/feature"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "origin did not have the managed head before prose sync: {output:?}"
        );
        Ok(())
    });
    let report = write_create_pr(
        &orch,
        "patch",
        serde_json::json!({
            "old_string": "Anchor", "new_string": "New text. Anchor",
        }),
    )
    .await;
    let parsed: serde_json::Value = serde_json::Deserializer::from_str(&report)
        .into_iter()
        .next()
        .unwrap()
        .unwrap();
    let summary = parsed["applied"][0]["summary"].as_str().unwrap();
    assert!(
        summary.contains("version 2") && summary.contains("sync is pending"),
        "{report}"
    );
    assert!(
        summary.contains("retries automatically") && !report.contains("again"),
        "{report}"
    );
    assert!(parsed["failures"].is_null(), "{report}");
    let saved = fixture.chain("create-pr").await;
    assert_eq!(saved.len(), 2);
    assert_eq!(saved[1].2, "New text. Anchor");
    assert!(edits.probes().is_empty());

    let mut resumed = fixture.orch(&github);
    resumed.config_dir = orch.config_dir.clone();
    drop(orch);
    assert_eq!(
        forge_wait::settle_held_prose(&resumed, &fixture.db).await,
        vec![("mr-seal".to_string(), forge_wait::HeldOutcome::StillHeld)]
    );
    assert!(edits.probes().is_empty());
    assert_eq!(fixture.chain("create-pr").await, saved);

    fixture
        .db
        .execute(
            "UPDATE branch_regenerations SET state = 'failed' WHERE install_group = 'group-1'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        forge_wait::settle_held_prose(&resumed, &fixture.db).await,
        vec![("mr-seal".to_string(), forge_wait::HeldOutcome::Published)]
    );
    assert!(forge_wait::settle_held_prose(&resumed, &fixture.db)
        .await
        .is_empty());
    assert_eq!(edits.probes().len(), 1);
    assert_eq!(edits.probes()[0].body.as_deref(), Some("New text. Anchor"));
    assert_eq!(
        fixture.row("body").await.as_deref(),
        Some("New text. Anchor")
    );
    assert_eq!(fixture.chain("create-pr").await, saved);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_version_committed_during_the_forge_edit_stays_owed() {
    let fixture = fixture("forge-new-prose-during-settlement.db").await;
    fixture.version(1, "Title", "Original", 1).await;
    let writer = fixture.orch(&unreachable());
    write_body(&writer, "First saved").await.unwrap();

    let orch = fixture.orch(&github(vec![Pull::open()], &[]));
    std::fs::create_dir_all(cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        fixture.repo.path(),
    ))
    .unwrap();
    let edits = prose_edit_seam::install(fixture.repo.path(), move |probe| {
        if probe.body.as_deref() == Some("First saved") {
            cairn_platform::runtime_regions::hand_off_and_block(|| {
                tokio::runtime::Handle::current().block_on(async {
                    write_body(&writer, "Second saved").await.unwrap();
                })
            });
        }
        Ok(())
    });

    let published = vec![("mr-seal".to_string(), forge_wait::HeldOutcome::Published)];
    assert_eq!(
        forge_wait::settle_held_prose(&orch, &fixture.db).await,
        published
    );
    assert_eq!(fixture.row("body").await.as_deref(), Some("First saved"));
    assert_eq!(
        fixture.row("prose_hold_state").await.as_deref(),
        Some("held")
    );
    assert_eq!(fixture.chain("create-pr").await.len(), 3);
    assert_eq!(
        forge_wait::settle_held_prose(&orch, &fixture.db).await,
        published
    );
    assert_eq!(fixture.row("body").await.as_deref(), Some("Second saved"));
    assert!(forge_wait::settle_held_prose(&orch, &fixture.db)
        .await
        .is_empty());
    assert_eq!(edits.probes().len(), 2);
}

#[tokio::test(flavor = "current_thread")]
async fn refusing_the_prose_hold_rolls_back_the_artifact_version() {
    let fixture = fixture("forge-hold-rollback.db").await;
    fixture
        .version(1, "Merged title", "Keep this anchor", 1)
        .await;
    fixture.db.execute_script(
        "CREATE TRIGGER refuse_prose_hold BEFORE UPDATE OF prose_hold_artifact_id ON merge_requests
           WHEN NEW.prose_hold_artifact_id IS NOT NULL
           BEGIN SELECT RAISE(ABORT, 'scripted prose hold failure'); END;"
    ).await.unwrap();
    let orch = fixture.orch(&github(vec![Pull::open()], &[]));
    let edits = prose_edit_seam::install(fixture.repo.path(), |_| Ok(()));
    let report = write_create_pr(
        &orch,
        "patch",
        serde_json::json!({
            "old_string": "Keep this anchor",
            "new_string": "Added text. Keep this anchor",
        }),
    )
    .await;
    let report: serde_json::Value = serde_json::Deserializer::from_str(&report)
        .into_iter()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(report["applied"], serde_json::json!([]), "{report}");
    assert!(
        report["failures"][0]["error"]
            .as_str()
            .unwrap()
            .contains("scripted prose hold failure"),
        "{report}"
    );
    assert_eq!(
        fixture.chain("create-pr").await,
        vec![(
            1,
            "Merged title".to_string(),
            "Keep this anchor".to_string()
        )]
    );
    assert_eq!(fixture.row("prose_hold_state").await, None);
    assert!(edits.probes().is_empty());
}
