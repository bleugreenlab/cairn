use super::*;

fn row(delta: &str, message: &str) -> HeldRow {
    HeldRow {
        attempt_id: format!("attempt-{delta}"),
        project_id: "project".into(),
        store_path: PathBuf::from("/store"),
        repository_path: PathBuf::from("/repo"),
        branch: "feature".into(),
        job_id: Some("job".into()),
        run_id: None,
        base_commit: "base".into(),
        delta_commit: delta.into(),
        commit_message: message.into(),
        author_name: None,
        author_email: None,
        reference: Some(format!("refs/cairn/stranded/job/attempt-{delta}")),
        last_error: "the lock was held".into(),
        status: "held".into(),
        landed_head: None,
        updated_at: 1_765_000_000,
    }
}

fn unpublished(landed: &str, error: &str) -> HeldRow {
    HeldRow {
        status: "unpublished".into(),
        landed_head: Some(landed.into()),
        last_error: error.into(),
        ..row("delta", "feat: roles")
    }
}

#[test]
fn an_unpublished_row_renders_a_settled_batch_refusal_as_history() {
    let batch = cairn_core::internal::orchestrator::base_advance::InflightRunBatch {
        job_id: "job".into(),
        holder: Some("cairn://p/cairn/8356/1/builder/task/evaluator".into()),
        request_id: "request".into(),
        number: Some(cairn_core::internal::runs::batches::detached::BatchNumber::Call(11)),
        label: Some("typescript".into()),
        parked_at_ms: 1_765_000_000_000,
        detached_because: Some(cairn_core::runs::batches::detached::INLINE_CAPTURE.to_string()),
        progress: None,
    };
    let refusal = cairn_core::internal::orchestrator::BranchAdmissionRefusal::InFlightBatch {
        branch: "feature".into(),
        batch: batch.hold_clause(),
    }
    .to_string();
    assert!(refusal.contains("cancel"), "the live refusal: {refusal}");

    let barrier = PrBarrier {
        notes: Vec::new(),
        still_held: Ok(vec![unpublished("02ef58b7", &refusal)]),
    };
    let text = barrier.refuse_merge().unwrap_err();
    for stale in ["cancel", "waiting", "calls/11", "may commit to this branch"] {
        assert!(!text.contains(stale), "{stale:?} in: {text}");
    }
    assert!(
        text.contains(
            "`feature` was not moved and nothing was published: a run batch \
                           carrying a commit_msg held the branch at the time"
        ),
        "{text}"
    );
    assert!(text.contains("the last attempt, at "), "{text}");
    assert!(text.contains("action:\"publish\""), "{text}");
    let warned = barrier.warn_if_held(String::new());
    assert!(warned.contains(RETIRES_HELD), "{warned}");
}

#[test]
fn an_unpublished_row_rewritten_off_the_branch_is_not_on_the_branch_here() {
    let repo = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args)
            .current_dir(repo.path())
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?}: {output:?}");
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    git(&["init", "-q", "-b", "feature"]);
    git(&["commit", "-q", "--allow-empty", "-m", "base"]);
    git(&["commit", "-q", "--allow-empty", "-m", "landed"]);
    let landed = git(&["rev-parse", "HEAD"]);
    let mut row = unpublished(&landed, "the push was rejected");
    row.repository_path = repo.path().to_path_buf();
    assert_eq!(landed_head_on_branch(&row), Some(true));
    assert!(describe_held(std::slice::from_ref(&row)).contains("is on the branch here"));

    git(&["reset", "-q", "--hard", "HEAD~1"]);
    git(&["commit", "-q", "--allow-empty", "-m", "recomposed"]);
    assert_eq!(landed_head_on_branch(&row), Some(false));
    let text = describe_held(std::slice::from_ref(&row));
    assert!(!text.contains("is on the branch here"), "{text}");
    assert!(text.contains("has since been rewritten"), "{text}");
    assert!(text.contains("the push was rejected"), "{text}");

    let text = describe_row(&row, None);
    assert!(!text.contains("is on the branch here"), "{text}");
}

#[tokio::test]
async fn the_push_settle_is_keyed_by_the_branch_index() {
    let db = cairn_core_base::storage::migrated_test_db("held-settle-plan.db").await;
    let plan = db
        .query_all(
            format!("EXPLAIN QUERY PLAN {SETTLE_UNPUBLISHED_SQL}"),
            ("project", "feature", 1_i64),
            |row| row.text(3),
        )
        .await
        .unwrap()
        .join("\n");
    assert!(
        plan.contains("idx_held_publications_branch") && !plan.contains("SCAN"),
        "{plan}"
    );
}

#[test]
fn a_merge_is_refused_while_the_branch_holds_a_commit() {
    let clear = PrBarrier {
        notes: Vec::new(),
        still_held: Ok(Vec::new()),
    };
    assert!(clear.refuse_merge().is_ok());

    let held = PrBarrier {
        notes: vec!["✓ Published held commit abc (from an earlier batch)".into()],
        still_held: Ok(vec![row("deadbeef", "feat: roles")]),
    };
    held.refuse_merge().unwrap_err();

    let unknown = PrBarrier {
        notes: Vec::new(),
        still_held: Err("db closed".into()),
    };
    assert!(unknown.refuse_merge().unwrap_err().contains("db closed"));
}
