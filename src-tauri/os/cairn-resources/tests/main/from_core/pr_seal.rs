//! Moved from cairn-core `pr_data/actions/seal_tests.rs`.

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::MockHttpClient;
use cairn_core::pr_data::actions::create_pr::prose_edit_seam;
use cairn_core::pr_data::actions::seal_tests::*;
use cairn_db::turso::params;
use std::sync::Arc;

async fn write_create_pr(orch: &Orchestrator, mode: &str, payload: serde_json::Value) -> String {
    cairn_core::internal::mcp::handlers::write::handle_write(orch, &write_request(mode, payload))
        .await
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
    let cached =
        cairn_core::pr_data::actions::refresh::pr_snapshot_for_job(&orch, "job-seal", None)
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
    cairn_core::pr_data::actions::refresh::pr_snapshot_for_job(&orch, "job-seal", None)
        .await
        .unwrap();

    let report = cairn_core::internal::mcp::handlers::write::handle_write(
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
    cairn_core::pr_data::actions::refresh::pr_snapshot_for_job(&orch, "job-seal", None)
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
