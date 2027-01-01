use cairn_core::internal::orchestrator::landing::store_merge::testing::{
    exact_coordinate, resolved_sync_source,
};
use cairn_core::internal::orchestrator::landing::store_merge::{
    prepare_landing_source, prepared_landing_holds, SourceRefusal,
};
use cairn_core::internal::orchestrator::landing::transaction::Store;
use cairn_core::internal::orchestrator::{Orchestrator, StoreLockClass};
use cairn_core_base::db::DbState;
use cairn_core_base::merge_requests::context::{
    LandingJournal, LandingSubject, UpstreamSyncLanding,
};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, SearchIndex};
use std::path::Path;
use std::sync::Arc;

const HUB: &str = "agent/PROJ-1-coordinator-0";
const SOURCE: &str = "agent/PROJ-2-builder-0";

async fn orchestrator(root: &Path) -> Orchestrator {
    let db = migrated_test_db("landing-refusals.db").await;
    db.execute_script(format!(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch,
                               created_at, updated_at)
         VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1);
         INSERT INTO jobs (id, project_id, status, branch, base_branch, created_at, updated_at)
         VALUES ('job-int', 'proj-1', 'running', '{HUB}', 'main', 1, 1),
                ('job-src', 'proj-1', 'running', '{SOURCE}', '{HUB}', 1, 1);
         INSERT INTO merge_requests (id, job_id, project_id, title, source_branch,
                                     target_branch, opened_at, updated_at)
         VALUES ('mr', 'job-src', 'proj-1', 'PR', '{SOURCE}', '{HUB}', 1, 1),
                ('mr-int', 'job-int', 'proj-1', 'PR', '{HUB}', 'main', 1, 1);"
    ))
    .await
    .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(db), search)),
        Arc::new(TestServicesBuilder::new().build()),
        root.join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();
    orch
}

fn subject(journal: LandingJournal) -> LandingSubject {
    LandingSubject {
        project_id: "proj-1".into(),
        repo_path: "/repo".into(),
        is_local: false,
        source_branch: SOURCE.into(),
        target_branch: HUB.into(),
        default_branch: "main".into(),
        issue_id: None,
        title: "PR".into(),
        journal,
        pull_request: None,
        preserves_commits: false,
    }
}

fn request() -> LandingJournal {
    LandingJournal::OperatorRequest {
        attempt_id: "attempt".into(),
    }
}

fn sync() -> LandingJournal {
    LandingJournal::UpstreamSync(UpstreamSyncLanding {
        attempt_id: "attempt".into(),
        upstream_tip: "upstream".into(),
        sealed: "sealed".into(),
        generation: 0,
    })
}

#[tokio::test]
async fn a_landing_on_a_branch_that_is_not_its_own_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let orch = orchestrator(root.path()).await;
    let store = root.path().join("store");
    let reservation = Arc::new(
        orch.reserve_branches(
            &store,
            &[SOURCE, HUB],
            "test landing",
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap(),
    );
    for (journal, why) in [
        (request(), "an operator request lands only its own"),
        (sync(), "an upstream sync lands only its own"),
    ] {
        let refusal = prepare_landing_source(&orch, "attempt", &subject(journal), &reservation)
            .await
            .expect_err(why);
        assert!(
            matches!(&refusal, SourceRefusal::Refused(text) if text.contains(why)),
            "{refusal:?}"
        );
    }

    let store = Store {
        jj: cairn_core_base::jj::environment("jj", root.path()),
        path: store,
    };
    let refusal = resolved_sync_source(&store, &subject(sync()))
        .expect_err("a sync onto a branch other than the default");
    assert!(
        refusal.contains("can only land on the fork's default branch"),
        "{refusal}"
    );
}

#[tokio::test]
async fn a_prepared_landing_whose_target_changed_or_already_merged_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let orch = orchestrator(root.path()).await;
    let store = root.path().join("store");
    let guard = orch
        .acquire_jj_store_lock(&store, StoreLockClass::Foreground, "landing refusal test")
        .await;
    let pull_request = subject(LandingJournal::MergeRequest {
        mr_id: "mr".into(),
        job_id: "job-src".into(),
    });
    let prepared = exact_coordinate(
        &pull_request,
        store,
        "head".into(),
        "tree".into(),
        "tip".into(),
    );
    let refusal = |subject: LandingSubject| {
        let (orch, prepared, guard) = (&orch, &prepared, &guard);
        async move {
            prepared_landing_holds(orch, &subject, prepared, guard)
                .await
                .expect_err("the landing must be refused")
        }
    };
    let db = &orch.db.local;

    db.execute_script("UPDATE merge_requests SET target_branch = 'other' WHERE id = 'mr'")
        .await
        .unwrap();
    let retargeted = refusal(pull_request.clone()).await;
    assert!(
        retargeted.contains("its pull request now targets `other`"),
        "{retargeted}"
    );

    db.execute_script(format!(
        "UPDATE merge_requests SET target_branch = '{HUB}' WHERE id = 'mr';
         UPDATE merge_requests SET status = 'merged' WHERE id = 'mr-int';"
    ))
    .await
    .unwrap();
    let merged = refusal(pull_request).await;
    assert!(
        merged.contains(&format!("`{HUB}` has itself already merged")),
        "{merged}"
    );

    let mut elsewhere = subject(request());
    elsewhere.target_branch = "main".into();
    let admitted = refusal(elsewhere).await;
    assert!(
        admitted.contains(&format!("it was admitted against `{HUB}`, not `main`")),
        "{admitted}"
    );
}
