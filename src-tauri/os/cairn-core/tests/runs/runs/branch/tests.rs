use super::{
    map_own_coordinate_error, publication_authority_in, resolve_job_rev, BranchRefResolutionError,
    PublicationAuthority, RetirementCause,
};

#[test]
fn a_conflicting_capture_says_who_was_told() {
    use cairn_core::internal::orchestrator::base_advance::preparation::{
        BaseConflict, ConflictRecord, PreparationRefusal,
    };
    use cairn_core_base::merge_requests::conflict_notice::{NoticeDelivery, OwnerNotice};
    let refusal = |owner_notice: Option<OwnerNotice>| {
        super::RevisionCaptureError::Preparation {
            branch: "agent/b".into(),
            refusal: Box::new(PreparationRefusal::Conflict(Box::new(BaseConflict {
                branch: "agent/b".into(),
                head: "e19aaa2f9b5487122fb1".into(),
                base_branch: "main".into(),
                base_commit: "43a201093337308ff876".into(),
                paths: vec!["src-tauri/os/cairn-workspace-hack/Cargo.toml".into()],
                record: ConflictRecord::CheckEvidence {
                    intent_id: "intent".into(),
                    owner_notice,
                },
            }))),
        }
        .to_string()
    };
    let delivered = refusal(Some(OwnerNotice {
        delivery: NoticeDelivery::Delivered,
        reason: None,
    }));
    assert!(
        delivered.contains("The branch's owner has received a waking conflict notice"),
        "{delivered}"
    );
    assert!(!delivered.contains("nobody was woken"), "{delivered}");
    assert!(
        delivered.contains("(conflicting paths: src-tauri/os/cairn-workspace-hack/Cargo.toml)"),
        "{delivered}"
    );
    let untold = refusal(None);
    assert!(untold.contains("Nobody was told"), "{untold}");
}

async fn authority_db(issue_status: &str, job_status: &str) -> cairn_core_base::storage::LocalDb {
    let db = cairn_core_base::storage::migrated_test_db("publication-authority.db").await;
    db.execute_script(format!(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p-1', 'w', 'Proj', 'proj', '/tmp/proj', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('issue-1', 'p-1', 7, 'Issue', '{issue_status}', 'idle', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, node_name, status, branch, created_at, updated_at)
             VALUES('job-1', 'p-1', 'issue-1', 'builder', '{job_status}', 'agent/proj-7-builder-0', 1, 1);
            "
        ))
        .await
        .unwrap();
    db
}

#[tokio::test]
async fn a_resolved_issue_retires_the_branch_with_its_resolution_as_cause() {
    for (status, job_status, cause) in [
        ("merged", "cancelled", RetirementCause::IssueMerged),
        ("closed", "running", RetirementCause::IssueClosed),
    ] {
        let db = authority_db(status, job_status).await;
        let PublicationAuthority::Retired(retired) =
            publication_authority_in(&db, "job-1", None, Some("agent/proj-7-builder-0")).await
        else {
            panic!("{status}/{job_status}: expected the branch to be retired");
        };
        assert_eq!(retired.cause, cause, "{status}/{job_status}");
        assert_eq!(retired.issue.as_deref(), Some("proj/7"));
    }
}

#[tokio::test]
async fn a_recorded_landing_retires_only_its_issue_generation() {
    let db = authority_db("active", "running").await;
    db.execute_script(
        "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                status, opened_at, updated_at, issue_resolution_generation)
             SELECT 'mr-landed', 'job-1', 'p-1', 'issue-1', 'Landed',
                    'agent/proj-7-builder-0', 'main', 'merged', 1, 1, resolution_generation
               FROM issues WHERE id = 'issue-1';"
            .to_string(),
    )
    .await
    .unwrap();
    assert!(matches!(
        publication_authority_in(&db, "job-1", None, None).await,
        PublicationAuthority::Retired(retired) if retired.cause == RetirementCause::IssueMerged
    ));
    db.execute(
        "UPDATE issues SET resolution_generation = resolution_generation + 1 WHERE id = 'issue-1'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        publication_authority_in(&db, "job-1", None, None).await,
        PublicationAuthority::Authorized
    );
}

#[tokio::test]
async fn an_unsettled_merge_refuses_commits_without_calling_the_issue_merged() {
    let db = authority_db("waiting", "running").await;
    db.execute_script(
        r#"INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                status, opened_at, updated_at)
             VALUES ('mr', 'job-1', 'p-1', 'issue-1', 'PR', 'agent/proj-7-builder-0', 'main',
                     'open', 1, 1);
           INSERT INTO merge_attempt_events
               (event_id, attempt_id, sequence, project_id, merge_request_id, job_id, state,
                target_ref, source_ref, policy_json, detail, created_at)
             VALUES ('e1', 'a', 1, 'p-1', 'mr', 'job-1', 'executing', 't', 's', '{}',
                     '{"publication":{},"pullRequest":{"head":"h1"}}', 1),
                    ('e2', 'a', 2, 'p-1', 'mr', 'job-1', 'indeterminate', 't', 's', '{}',
                     'lost', 2);"#
            .to_string(),
    )
    .await
    .unwrap();
    let refusal = || async {
        match publication_authority_in(&db, "job-1", None, None).await {
            PublicationAuthority::Unsettled(unsettled) => unsettled.to_string(),
            other => panic!("{other:?}"),
        }
    };
    let waiting = refusal().await;
    for wrong in ["was merged", "end your turn", "Retrying will not"] {
        assert!(!waiting.contains(wrong), "{waiting}");
    }
    assert!(waiting.contains("same commit again"), "{waiting}");

    db.execute_script(
        "INSERT INTO landing_head_seals
               (project_id, branch, sealed_head, source_head, base_commit, tree, sealed_at,
                retires_head, retire_error)
             VALUES ('p-1', 'agent/proj-7-builder-0', 'r', 'h1', 'b', 't', 1, 'h1',
                     'branch is protected');"
            .to_string(),
    )
    .await
    .unwrap();
    let blocked = refusal().await;
    assert!(
        blocked.contains("branch is protected") && blocked.contains("on GitHub"),
        "{blocked}"
    );

    db.execute(
        "INSERT INTO merge_attempt_events
               (event_id, attempt_id, sequence, project_id, merge_request_id, job_id, state,
                target_ref, source_ref, policy_json, created_at)
             VALUES ('e3', 'a', 3, 'p-1', 'mr', 'job-1', 'failed', 't', 's', '{}', 3)",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        publication_authority_in(&db, "job-1", None, None).await,
        PublicationAuthority::Authorized
    );
}

#[tokio::test]
async fn a_cancelled_job_on_an_open_issue_is_refused() {
    let db = authority_db("active", "cancelled").await;
    let PublicationAuthority::Retired(retired) =
        publication_authority_in(&db, "job-1", None, Some("agent/proj-7-builder-0")).await
    else {
        panic!("a cancelled job must not publish");
    };
    assert_eq!(retired.cause, RetirementCause::JobCancelled);
}

#[tokio::test]
async fn an_unknown_job_is_not_refused() {
    let db = authority_db("active", "running").await;
    assert_eq!(
        publication_authority_in(&db, "job-missing", None, Some("main")).await,
        PublicationAuthority::Authorized
    );
}

#[test]
fn pure_branch_read_resolution_never_repairs_names() {
    let source = include_str!("../../../../src/runs/branch.rs");
    for (start, end) in [
        (
            "pub async fn resolve_current_for_read(",
            "pub async fn current_base_branch(",
        ),
        (
            "async fn resolve_default_for_read(",
            "struct TypedRevision {",
        ),
        (
            "async fn resolve_read_in_project(",
            "pub async fn capture_for_run(",
        ),
    ] {
        let body = source
            .split_once(start)
            .unwrap()
            .1
            .split_once(end)
            .unwrap()
            .0;
        assert!(
            body.contains("cairn_vcs::resolve_coordinate(") || body.contains("read_default_base("),
            "{start}"
        );
        for forbidden in [
            "resolve_coordinate_repairing_conflicts(",
            "acquire_jj_store_lock(",
            "repair_conflicted_branch_name(",
            "coordinate_repository(",
            "ensure_store_initialized(",
            "reconcile_siblings",
        ] {
            assert!(!body.contains(forbidden), "{start} gained {forbidden}");
        }
    }
}

#[test]
fn timeout_and_cooldown_refusals_are_preparation_outcomes_not_verdicts() {
    use cairn_core::internal::orchestrator::base_advance::preparation::PreparationRefusal;
    for refusal in [
        PreparationRefusal::TimedOut {
            head: "h".repeat(40),
            base_branch: "main".into(),
            base_commit: "b".repeat(40),
            budget: std::time::Duration::from_secs(30),
            blocker: None,
        },
        PreparationRefusal::Cooldown {
            fingerprint: "tip:destination".into(),
            retry_at: 1_793_926_013,
        },
    ] {
        let error = super::RevisionCaptureError::Preparation {
            branch: "agent/x".into(),
            refusal: Box::new(refusal),
        };
        assert!(error.base_conflict().is_none());
    }
}

#[test]
fn capturing_delivers_nothing_itself() {
    let source = include_str!("../../../../src/runs/branch.rs");
    for start in [
        "async fn capture_revision(",
        "pub async fn capture_for_run(",
    ] {
        let body = source
            .split_once(start)
            .unwrap()
            .1
            .split_once("\n}\n")
            .unwrap()
            .0;
        for forbidden in [
            "queue_system",
            "attention",
            "Steer",
            "Interrupt",
            "record_conflict_session",
        ] {
            assert!(!body.contains(forbidden), "{start} reaches {forbidden}");
        }
    }
}

fn absent(coordinate: &str) -> cairn_vcs::CoordinateResolutionError {
    cairn_vcs::CoordinateResolutionError::Absent {
        coordinate: coordinate.to_string(),
        diagnostic: format!("Revision `{coordinate}` doesn't exist"),
    }
}

#[test]
fn an_absent_own_branch_is_a_lost_branch_not_an_unresolvable_ref() {
    let branch = "agent/cairn-4897-builder-0";
    assert_eq!(
        map_own_coordinate_error(absent(branch), branch, Some(branch)),
        BranchRefResolutionError::OwnBranchLost {
            branch: branch.to_string()
        }
    );
}

#[test]
fn an_absent_base_stays_an_unresolvable_ref() {
    let base = "agent/cairn-1-coordinator-0";
    assert!(matches!(
        map_own_coordinate_error(absent(base), base, None),
        BranchRefResolutionError::Unresolvable { .. }
    ));
    assert!(matches!(
        map_own_coordinate_error(absent(base), base, Some("agent/cairn-1-builder-0")),
        BranchRefResolutionError::Unresolvable { .. }
    ));
}

#[test]
fn an_unsettled_store_names_the_commit_id_workaround() {
    let branch = "agent/cairn-9167-builder-0";
    let split = || cairn_vcs::CoordinateResolutionError::Unsettled {
        heads: vec!["aa11".into(), "bb22".into()],
    };
    let error = map_own_coordinate_error(split(), branch, Some(branch));
    assert!(
        matches!(
            &error,
            BranchRefResolutionError::UnsettledStore { own_head: None, .. }
        ),
        "{error:?}"
    );
    let unknown = error.to_string();
    assert!(
        unknown.contains("2 operation histories (aa11, bb22)"),
        "{unknown}"
    );
    assert!(unknown.contains("retrying will not help"), "{unknown}");
    assert!(unknown.contains("cairn:~/diff"), "{unknown}");
    assert!(unknown.contains("cairn://bug"), "{unknown}");

    let mut error = map_own_coordinate_error(split(), branch, Some(branch));
    if let BranchRefResolutionError::UnsettledStore { own_head, .. } = &mut error {
        *own_head = Some("0123abcd".into());
    }
    let known = error.to_string();
    assert!(known.contains("branch:\"0123abcd\""), "{known}");
    assert!(!known.contains("cairn:~/diff"), "{known}");
}

#[test]
fn job_rev_prefers_its_own_branch() {
    assert_eq!(
        resolve_job_rev(
            Some("agent/cairn-1-builder-1".into()),
            Some("agent/cairn-1-coordinator-0".into()),
            "main"
        ),
        "agent/cairn-1-builder-1"
    );
}

#[test]
fn branchless_job_falls_back_to_its_base_branch() {
    assert_eq!(
        resolve_job_rev(None, Some("agent/cairn-1-coordinator-0".into()), "main"),
        "agent/cairn-1-coordinator-0"
    );
}

#[test]
fn branchless_job_with_no_base_falls_back_to_the_project_default() {
    assert_eq!(resolve_job_rev(None, None, "trunk"), "trunk");
}
