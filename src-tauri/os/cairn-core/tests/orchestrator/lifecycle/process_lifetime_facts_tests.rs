use cairn_core::internal::orchestrator::lifecycle::process_lifetime::{
    lifetime_facts_sql, lifetime_verdict, LifetimeFacts, RetireCause, TASK_RETURN_GRACE_SECS,
};

fn facts(returned_task: bool, work_in_process: bool) -> LifetimeFacts {
    LifetimeFacts {
        session_id: "s".into(),
        session_status: "open".into(),
        backend: "claude".into(),
        job_id: "j".into(),
        job_status: "complete".into(),
        work_in_process,
        returned_task,
        last_provider_request_at: None,
    }
}

#[tokio::test]
async fn lifetime_facts_seek_by_key_and_read_no_events() {
    let db = cairn_core_base::storage::migrated_test_db("lifetime-facts-plan").await;
    let plan = cairn_core_base::storage::query_plan(
        &db,
        &lifetime_facts_sql(),
        vec![r#"["a","b"]"#.to_string().into()],
    )
    .await;
    for key in [
        "SEARCH r USING INDEX sqlite_autoindex_runs_1 (id=?)",
        "SEARCH s USING INDEX sqlite_autoindex_sessions_1 (id=?)",
        "SEARCH j USING INDEX sqlite_autoindex_jobs_1 (id=?)",
    ] {
        assert!(plan.contains(key), "{key} missing from:\n{plan}");
    }
    assert!(!plan.contains("events"), "{plan}");
}

#[test]
fn a_returned_task_retires_after_its_grace_and_not_before() {
    let now = 1_000_000;
    let returned = facts(true, false);
    assert_eq!(
        lifetime_verdict(&returned, TASK_RETURN_GRACE_SECS, now),
        Some(RetireCause::TaskReturned)
    );
    assert_eq!(returned.session_status, "open");
    assert_eq!(RetireCause::TaskReturned.exit_reason(), "task_returned");
    assert_eq!(
        lifetime_verdict(&returned, TASK_RETURN_GRACE_SECS - 1, now),
        None
    );
    assert_eq!(
        lifetime_verdict(&facts(true, true), 3 * TASK_RETURN_GRACE_SECS, now),
        None
    );
    assert_eq!(
        lifetime_verdict(&facts(false, false), TASK_RETURN_GRACE_SECS, now),
        None
    );
}

#[test]
fn an_idle_top_level_job_retires_only_past_its_horizon() {
    let now = 1_000_000;
    let idle = LifetimeFacts {
        job_status: "idle".into(),
        ..facts(false, false)
    };
    assert_eq!(
        lifetime_verdict(&idle, 10 * TASK_RETURN_GRACE_SECS, now),
        None
    );
    assert_eq!(
        lifetime_verdict(&idle, 3600, now),
        Some(RetireCause::IdlePastHorizon)
    );
    let agy = LifetimeFacts {
        backend: "agy".into(),
        last_provider_request_at: Some(now - 7_199),
        ..idle
    };
    assert_eq!(lifetime_verdict(&agy, 7_199, now), None);
    assert_eq!(
        lifetime_verdict(&agy, 7_200, now + 1),
        Some(RetireCause::IdlePastHorizon)
    );
}
