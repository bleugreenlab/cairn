use cairn_common::authorization::{
    AuthorityAudience, AuthorityConstraintSet, AuthorityContext, AuthorityDecision,
    AuthorityLifetime, AuthorityPrincipal, AuthorityProvenance, AuthorityReason,
};
use cairn_common::authorization::{AuthorityConstraint, AuthorityGrant, AuthorityRequest};
use cairn_common::bucket_place::{BucketAct, BucketMode, BucketPlace};
use cairn_common::standing_grant::{issue_holder_key, GrantHolder, HolderFacts};
use cairn_core::authorization::buckets::*;
use cairn_core::authorization::thread_delegation::holder_context;
use cairn_core::authorization::WORKSPACE_ID;
use cairn_core::authorization::{authorize, AuthorityActor};
use cairn_core_base::run_context::AuthenticatedAgent;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::authority::{self as store, GrantEndReason, GrantEnding};
use std::sync::Arc;

const OWNER_HOME: &str = "cairn://p/pk/t/owner";
const OTHER_HOME: &str = "cairn://p/pk/t/other";

async fn fixture(name: &str) -> Arc<LocalDb> {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'pk', '/tmp/pk', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
             VALUES ('t-owner', 'p', 'owner', 1, 1), ('t-other', 'p', 'other', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_thread_id, created_at, updated_at)
             VALUES ('i-child', 'p', 1, 'child', 'backlog', 'backlog', 'none', 't-owner', 1, 1),
                    ('i-stranger', 'p', 2, 'stranger', 'backlog', 'backlog', 'none', 't-other', 1, 1),
                    ('i-sub', 'p', 3, 'sub', 'backlog', 'backlog', 'none', NULL, 1, 1);
             UPDATE issues SET parent_issue_id = 'i-child' WHERE id = 'i-sub';
             INSERT INTO jobs(id, project_id, thread_id, status, created_at, updated_at)
             VALUES ('j-owner', 'p', 't-owner', 'running', 1, 1), ('j-other', 'p', 't-other', 'running', 1, 1);
             INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
             VALUES ('j-child', 'p', 'i-child', 'running', 1, 1), ('j-child2', 'p', 'i-child', 'running', 1, 1),
                    ('j-stranger', 'p', 'i-stranger', 'running', 1, 1), ('j-sub', 'p', 'i-sub', 'running', 1, 1);
             INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
             VALUES ('r-owner', 'j-owner', 'p', 'exited', 1, 1), ('r-other', 'j-other', 'p', 'exited', 1, 1),
                    ('r-child', 'j-child', 'p', 'exited', 1, 1), ('r-child2', 'j-child2', 'p', 'exited', 1, 1),
                    ('r-stranger', 'j-stranger', 'p', 'exited', 1, 1), ('r-sub', 'j-sub', 'p', 'exited', 1, 1);",
        )
        .await
        .unwrap();
    Arc::new(db)
}

fn place(path: &[&str]) -> BucketPlace {
    BucketPlace::new(
        "p",
        "t-owner",
        "bkt",
        path.iter().map(|s| s.to_string()).collect(),
    )
    .unwrap()
}

fn agent(run: &str) -> AuthenticatedAgent {
    let (home, job) = match run {
        "r-owner" => (OWNER_HOME, "j-owner"),
        "r-other" => (OTHER_HOME, "j-other"),
        _ => ("cairn://p/pk/1/1/builder", "j-child"),
    };
    AuthenticatedAgent {
        home: home.to_string(),
        run_id: run.to_string(),
        job_id: job.to_string(),
    }
}

async fn ask(db: &Arc<LocalDb>, run: &str, at: &BucketPlace, act: BucketAct) -> AuthorityDecision {
    let facts = facts_for(db, run).await.unwrap();
    let request =
        AuthorityRequest::bucket(at, act, facts, format!("{} bucket", act.as_str())).unwrap();
    let actor = AuthorityActor {
        principal: AuthorityPrincipal {
            node_uri: Some(format!("cairn://node/{run}")),
            run_id: Some(run.to_string()),
            ..Default::default()
        },
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        context: AuthorityContext {
            audience: Some(AuthorityAudience::workspace(WORKSPACE_ID)),
            run_id: Some(run.to_string()),
            ..Default::default()
        },
        db: db.clone(),
    };
    authorize(&actor, &request).await.unwrap()
}

fn needs_grant() -> AuthorityDecision {
    AuthorityDecision::ApprovalRequired(AuthorityReason::BucketAccess)
}

async fn ended_reason(db: &LocalDb, id: &str) -> Option<String> {
    store::grant_end_record(db, id)
        .await
        .unwrap()
        .unwrap()
        .reason
}

async fn outcomes(db: &LocalDb, id: &str) -> Vec<String> {
    store::events_citing_grant(db, id)
        .await
        .unwrap()
        .into_iter()
        .map(|event| event.outcome)
        .collect()
}

#[test]
fn table_delegation_matches_only_exact_rows_with_current_child_facts() {
    use cairn_common::authorization::{AuthorityAction, AuthorityMutation, AuthorityScope};
    use cairn_common::standing_grant::{HolderIssue, ParentThread};
    use cairn_core::authorization::thread_delegation::{matches_standing, prepare_thread_db_grant};

    let scope = AuthorityScope::thread_db_rows("p", "t-owner", "Notes");
    let (grant, event) = prepare_thread_db_grant(
        scope.clone(),
        "i-child",
        agent("r-owner").appearance(2).unwrap(),
        2,
    )
    .unwrap();
    assert_eq!(grant.scope, scope);
    assert_eq!(event.grant_id.as_deref(), Some(grant.id.as_str()));
    assert_eq!(event.decision_actor, grant.provenance.decision_actor);
    assert!(event.appearance_snapshot.is_some());
    assert!(grant.provenance.delegated_from.is_empty());
    assert_eq!(scope.candidate_keys(), vec![scope.shorthand()]);
    let facts = HolderFacts {
        project_id: "p".into(),
        run_id: "r-child".into(),
        thread_id: None,
        issue: Some(HolderIssue {
            issue_id: "i-child".into(),
            resolved: false,
            parent_thread: Some(ParentThread {
                thread_id: "t-owner".into(),
                active: true,
            }),
        }),
    };
    let covers = |scope, facts: HolderFacts| {
        let context = holder_context(&facts);
        let request = AuthorityRequest::new(scope, AuthorityMutation::Update, String::new())
            .with_holder(facts);
        matches_standing(&grant, &request, &context, 2)
    };
    assert!(covers(
        AuthorityScope::thread_db_rows("p", "t-owner", "NOTES"),
        facts.clone(),
    ));
    for (project, thread, table) in [
        ("q", "t-owner", "notes"),
        ("p", "t-other", "notes"),
        ("p", "t-owner", "other"),
    ] {
        assert!(!covers(
            AuthorityScope::thread_db_rows(project, thread, table),
            facts.clone(),
        ));
    }
    assert!(!covers(
        AuthorityScope::new(scope.place.clone(), AuthorityAction::Read),
        facts.clone(),
    ));
    let mut changed = facts.clone();
    changed.issue.as_mut().unwrap().resolved = true;
    assert!(!covers(scope.clone(), changed));
    let mut changed = facts.clone();
    let parent = changed
        .issue
        .as_mut()
        .unwrap()
        .parent_thread
        .as_mut()
        .unwrap();
    parent.thread_id = "t-other".into();
    assert!(!covers(scope.clone(), changed));
    let mut changed = facts;
    changed
        .issue
        .as_mut()
        .unwrap()
        .parent_thread
        .as_mut()
        .unwrap()
        .active = false;
    assert!(!covers(scope, changed));
}

#[tokio::test]
async fn the_owner_works_directly_and_everyone_else_needs_a_grant() {
    let db = fixture("bucket-owner").await;
    for act in BucketAct::ALL {
        assert_eq!(
            ask(&db, "r-owner", &place(&["x"]), act).await,
            AuthorityDecision::Direct
        );
        for run in ["r-other", "r-child"] {
            assert_eq!(
                ask(&db, run, &place(&["x"]), act).await,
                needs_grant(),
                "{run}"
            );
        }
    }
    let mut foreign = facts_for(&db, "r-other").await.unwrap();
    foreign.project_id = "elsewhere".into();
    assert!(
        AuthorityRequest::bucket(&place(&[]), BucketAct::Read, foreign, String::new())
            .unwrap_err()
            .contains("cairn/9186")
    );
}

#[tokio::test]
async fn a_thread_delegates_to_its_child_issue_and_every_run_of_it_acts_as_itself() {
    let db = fixture("bucket-delegate").await;
    let data = place(&["data"]);
    let grants = delegate(
        &db,
        &db,
        &agent("r-owner"),
        &data,
        "i-child",
        BucketMode::ReadWrite,
    )
    .await
    .unwrap();
    assert_eq!(grants.len(), 2);
    for grant in &grants {
        assert_eq!(outcomes(&db, &grant.id).await, vec!["grant_delegated"]);
        assert!(
            grant.provenance.delegated_from.is_empty(),
            "owner delegations have no source"
        );
    }
    for run in ["r-child", "r-child2"] {
        for act in BucketAct::ALL {
            assert!(
                matches!(
                    ask(&db, run, &place(&["data", "x"]), act).await,
                    AuthorityDecision::AllowedByGrant { .. }
                ),
                "{run} {act:?}"
            );
        }
    }
    assert_eq!(
        ask(&db, "r-child", &place(&["database"]), BucketAct::Read).await,
        needs_grant()
    );
    assert_eq!(
        ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
        needs_grant()
    );
    assert_eq!(
        ask(&db, "r-stranger", &place(&["data"]), BucketAct::Read).await,
        needs_grant()
    );
    let write = grants
        .iter()
        .find(|grant| grant.scope.action == cairn_common::authorization::AuthorityAction::Write)
        .unwrap();
    let allowed: Vec<_> = store::events_citing_grant(&db, &write.id)
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.outcome == "allowed_by_grant")
        .collect();
    assert!(!allowed.is_empty());
    for event in allowed {
        assert!(matches!(
            event.principal.run_id.as_deref(),
            Some("r-child" | "r-child2")
        ));
        assert!(matches!(
            event.decision_actor,
            Some(cairn_common::identity::PrincipalRef::Agent { ref node, .. }) if node == OWNER_HOME
        ));
    }
}

#[tokio::test]
async fn append_creates_and_never_overwrites_deletes_or_reads() {
    let db = fixture("bucket-append").await;
    delegate(
        &db,
        &db,
        &agent("r-owner"),
        &place(&[]),
        "i-child",
        BucketMode::Append,
    )
    .await
    .unwrap();
    assert!(matches!(
        ask(&db, "r-child", &place(&["new"]), BucketAct::Create).await,
        AuthorityDecision::AllowedByGrant { .. }
    ));
    for act in [BucketAct::Update, BucketAct::Delete, BucketAct::Read] {
        assert_eq!(
            ask(&db, "r-child", &place(&["new"]), act).await,
            needs_grant(),
            "{act:?}"
        );
    }
}

#[tokio::test]
async fn delegation_is_capped_and_only_to_a_child_from_an_open_thread() {
    let db = fixture("bucket-delegate-refusals").await;
    let at = place(&["data"]);
    let error = delegate(
        &db,
        &db,
        &agent("r-owner"),
        &at,
        "i-stranger",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap_err();
    assert!(error.contains("own child issues"), "{error}");
    let error = delegate(
        &db,
        &db,
        &agent("r-child"),
        &at,
        "i-sub",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap_err();
    assert!(error.contains("acts for no thread"), "{error}");

    let source = AuthorityGrant {
        id: "g-ro".into(),
        scope: at.scope(cairn_common::authorization::AuthorityAction::Read),
        principal: AuthorityPrincipal::default(),
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        lifetime: AuthorityLifetime::Standing,
        constraints: AuthorityConstraintSet::new(vec![AuthorityConstraint::Holder {
            holder: GrantHolder::Thread {
                project_id: "p".into(),
                thread_id: "t-other".into(),
            },
        }]),
        provenance: AuthorityProvenance {
            issuer: "operator_prompt".into(),
            ..Default::default()
        },
        created_at: 1,
        expires_at: None,
        consumed_at: None,
        revoked_at: None,
        lapsed_at: None,
    };
    store::insert_grant(&db, &source).await.unwrap();
    let error = delegate(
        &db,
        &db,
        &agent("r-other"),
        &at,
        "i-stranger",
        BucketMode::ReadWrite,
    )
    .await
    .unwrap_err();
    assert!(error.contains("holds read"), "{error}");
    let handed = delegate(
        &db,
        &db,
        &agent("r-other"),
        &at,
        "i-stranger",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap();
    assert_eq!(
        handed[0].provenance.delegated_from,
        vec!["g-ro".to_string()]
    );
    assert!(matches!(
        ask(&db, "r-stranger", &place(&["data", "f"]), BucketAct::Read).await,
        AuthorityDecision::AllowedByGrant { .. }
    ));
    store::revoke_grant(&db, "g-ro", Some("operator"), 2)
        .await
        .unwrap();
    assert_eq!(
        ended_reason(&db, &handed[0].id).await.as_deref(),
        Some("source_revoked")
    );
    assert!(outcomes(&db, &handed[0].id)
        .await
        .contains(&"grant_lapsed".to_string()));
    assert_eq!(
        ask(&db, "r-stranger", &place(&["data"]), BucketAct::Read).await,
        needs_grant()
    );

    db.execute(
        "UPDATE threads SET status = 'closed' WHERE id = 't-owner'",
        (),
    )
    .await
    .unwrap();
    let error = delegate(
        &db,
        &db,
        &agent("r-owner"),
        &at,
        "i-child",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap_err();
    assert!(error.contains("closed thread"), "{error}");
}

fn thread_read(id: &str, at: &BucketPlace) -> AuthorityGrant {
    AuthorityGrant {
        id: id.into(),
        scope: at.scope(cairn_common::authorization::AuthorityAction::Read),
        principal: AuthorityPrincipal::default(),
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        lifetime: AuthorityLifetime::Standing,
        constraints: AuthorityConstraintSet::new(vec![AuthorityConstraint::Holder {
            holder: GrantHolder::Thread {
                project_id: "p".into(),
                thread_id: "t-other".into(),
            },
        }]),
        provenance: AuthorityProvenance {
            issuer: "operator_prompt".into(),
            ..Default::default()
        },
        created_at: 1,
        expires_at: None,
        consumed_at: None,
        revoked_at: None,
        lapsed_at: None,
    }
}

#[tokio::test]
async fn a_delegation_never_outlives_its_source_whichever_commits_first() {
    let db = fixture("bucket-source-race").await;
    let at = place(&["data"]);
    store::insert_grant(&db, &thread_read("g-ro", &at))
        .await
        .unwrap();
    let handed = delegate(
        &db,
        &db,
        &agent("r-other"),
        &at,
        "i-stranger",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE authority_grants SET revoked_at = 2 WHERE id = 'g-ro'",
        (),
    )
    .await
    .unwrap();
    assert!(store::get_grant(&db, &handed[0].id)
        .await
        .unwrap()
        .unwrap()
        .lapsed_at
        .is_none());
    assert_eq!(
        ask(&db, "r-stranger", &place(&["data"]), BucketAct::Read).await,
        needs_grant()
    );

    let mut child = thread_read("g-child", &at);
    child.constraints = AuthorityConstraintSet::new(vec![AuthorityConstraint::Holder {
        holder: GrantHolder::Issue {
            project_id: "p".into(),
            issue_id: "i-stranger".into(),
            under_thread: Some("t-other".into()),
        },
    }]);
    child.provenance.delegated_from = vec!["g-ro".into()];
    let delegation = store::Delegation {
        holder_key: issue_holder_key("p", "i-stranger"),
        issuer_thread_id: "t-other".into(),
        place: at.place(),
        sources: vec!["g-ro".into()],
        grants: vec![child.clone()],
        events: Vec::new(),
        replaced_by: GrantEnding::system(GrantEndReason::Revoked),
    };
    assert!(store::delegate_grants(&db, delegation, 3).await.is_err());
    assert!(store::get_grant(&db, "g-child").await.unwrap().is_none());

    store::insert_grant(&db, &thread_read("g-ro2", &at))
        .await
        .unwrap();
    let first = delegate(
        &db,
        &db,
        &agent("r-other"),
        &at,
        "i-stranger",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap();
    let mut twin = first[0].clone();
    twin.id = "g-twin".into();
    assert!(store::insert_grant(&db, &twin).await.is_err());
}

#[tokio::test]
async fn resolution_ends_a_delegation_and_reopening_revives_nothing() {
    let db = fixture("bucket-resolution").await;
    let grants = delegate(
        &db,
        &db,
        &agent("r-owner"),
        &place(&[]),
        "i-child",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE issues SET status = 'closed' WHERE id = 'i-child'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
        needs_grant()
    );
    db.execute(
        "UPDATE issues SET status = 'backlog' WHERE id = 'i-child'",
        (),
    )
    .await
    .unwrap();
    cairn_core::issues::crud::resolve(
        &db,
        &cairn_core_base::services::RealClock,
        "i-child",
        cairn_core::transitions::Resolution::Closed,
        "test-device",
    )
    .await
    .unwrap();
    assert_eq!(
        ended_reason(&db, &grants[0].id).await.as_deref(),
        Some("issue_resolved")
    );
    assert!(outcomes(&db, &grants[0].id)
        .await
        .contains(&"grant_lapsed".to_string()));
    cairn_core::issues::crud::unresolve(&db, &cairn_core_base::services::RealClock, "i-child")
        .await
        .unwrap();
    assert_eq!(
        ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
        needs_grant()
    );
}

#[tokio::test]
async fn closing_the_thread_ends_its_delegations_for_good() {
    let db = fixture("bucket-closure").await;
    let grants = delegate(
        &db,
        &db,
        &agent("r-owner"),
        &place(&[]),
        "i-child",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap();
    let close = |status| cairn_core::models::UpdateThread {
        id: "t-owner".into(),
        name: None,
        jurisdiction: None,
        definition: None,
        status: Some(status),
        model: None,
    };
    cairn_core::threads::crud::update(&db, close(cairn_core::models::ThreadStatus::Closed))
        .await
        .unwrap();
    assert_eq!(
        ended_reason(&db, &grants[0].id).await.as_deref(),
        Some("thread_closed")
    );
    assert_eq!(
        ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
        needs_grant()
    );
    cairn_core::threads::crud::update(&db, close(cairn_core::models::ThreadStatus::Active))
        .await
        .unwrap();
    assert_eq!(
        ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
        needs_grant()
    );
}

#[tokio::test]
async fn moving_an_issue_away_ends_its_and_its_subtrees_delegations() {
    let db = fixture("bucket-reparent").await;
    let child = delegate(
        &db,
        &db,
        &agent("r-owner"),
        &place(&[]),
        "i-child",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap();
    let sub = delegate(
        &db,
        &db,
        &agent("r-owner"),
        &place(&[]),
        "i-sub",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap();
    assert!(matches!(
        ask(&db, "r-sub", &place(&[]), BucketAct::Read).await,
        AuthorityDecision::AllowedByGrant { .. }
    ));
    db.execute(
        "UPDATE issues SET parent_thread_id = 't-other' WHERE id = 'i-child'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
        needs_grant()
    );
    assert_eq!(
        ask(&db, "r-sub", &place(&[]), BucketAct::Read).await,
        needs_grant()
    );
    db.write(|conn| Box::pin(async move { lapse_reparented_conn(conn, "p", "i-child", 5).await }))
        .await
        .unwrap();
    for grant in [&child[0], &sub[0]] {
        assert_eq!(
            ended_reason(&db, &grant.id).await.as_deref(),
            Some("reparented")
        );
    }
}

#[tokio::test]
async fn only_the_delegating_thread_revokes_and_the_revocation_names_it() {
    let db = fixture("bucket-revoke").await;
    let grants = delegate(
        &db,
        &db,
        &agent("r-owner"),
        &place(&[]),
        "i-child",
        BucketMode::ReadOnly,
    )
    .await
    .unwrap();
    let error = revoke_delegated(&db, &db, &agent("r-other"), &grants[0].id)
        .await
        .unwrap_err();
    assert!(error.contains("only the thread"), "{error}");
    revoke_delegated(&db, &db, &agent("r-owner"), &grants[0].id)
        .await
        .unwrap();
    let record = store::grant_end_record(&db, &grants[0].id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.reason.as_deref(), Some("revoked"));
    assert!(matches!(
        record.by,
        Some(cairn_common::identity::PrincipalRef::Agent { ref node, .. }) if node == OWNER_HOME
    ));
    let revoked = store::events_citing_grant(&db, &grants[0].id)
        .await
        .unwrap()
        .into_iter()
        .find(|event| event.outcome == "grant_revoked")
        .unwrap();
    assert!(revoked.appearance_snapshot.is_some());
    assert_eq!(
        ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
        needs_grant()
    );
}
