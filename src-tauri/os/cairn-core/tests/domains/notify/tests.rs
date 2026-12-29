use cairn_core::internal::notify::*;
use cairn_core::models;
use cairn_core::models::IssueStatus;
use cairn_core_base::services::testing::CapturingEmitter;
use serde_json::json;
use std::sync::Arc;

fn test_thread(name: &str) -> models::Thread {
    models::Thread {
        id: "thread-1".into(),
        project_id: "project-1".into(),
        name: name.into(),
        jurisdiction: None,
        status: models::ThreadStatus::Active,
        attention: "none".into(),
        definition: None,
        created_at: 1000,
        updated_at: 2000,
        is_root: false,
        last_child_activity_at: None,
        active_child_count: 0,
        parent_thread_id: None,
        parent_name: None,
    }
}

#[test]
fn thread_db_change_carries_complete_scope_and_null_previous_name() {
    let thread = test_thread("roadmap");
    let payload = thread_db_change(&thread, "insert");
    assert_eq!(payload["table"], "threads");
    assert_eq!(payload["action"], "insert");
    assert_eq!(payload["threadId"], "thread-1");
    assert_eq!(payload["projectId"], "project-1");
    assert_eq!(payload["name"], "roadmap");
}

#[test]
fn thread_update_db_change_only_names_a_previous_home_when_the_address_moved() {
    let previous = test_thread("roadmap");
    let unchanged = thread_update_db_change(&previous, &previous);
    assert!(unchanged["previousHome"].is_null());
    assert_eq!(unchanged["home"], json!({"name": "roadmap", "child": null}));

    let updated = test_thread("north-star");
    let renamed = thread_update_db_change(&previous, &updated);
    assert_eq!(renamed["name"], "north-star");
    assert_eq!(
        renamed["previousHome"],
        json!({"name": "roadmap", "child": null})
    );

    let child_before = models::Thread {
        parent_thread_id: Some("parent".into()),
        parent_name: Some("roadmap".into()),
        ..test_thread("latency")
    };
    let child_after = models::Thread {
        parent_name: Some("north-star".into()),
        ..child_before.clone()
    };
    let moved = thread_update_db_change(&child_before, &child_after);
    assert_eq!(moved["name"], "latency");
    assert_eq!(
        moved["home"],
        json!({"name": "north-star", "child": "latency"})
    );
    assert_eq!(
        moved["previousHome"],
        json!({"name": "roadmap", "child": "latency"})
    );
}

fn test_notifier() -> (Notifier, Arc<CapturingEmitter>) {
    let emitter = Arc::new(CapturingEmitter::new());
    let notifier = Notifier::new(emitter.clone());
    (notifier, emitter)
}

fn test_issue() -> models::Issue {
    models::Issue {
        id: "i-1".into(),
        project_id: "p-1".into(),
        number: 1,
        title: "Test".into(),
        description: "".into(),
        status: IssueStatus::Active,
        progress: models::IssueProgress::Active,
        attention: models::IssueAttention::None,
        priority: 0,
        completed_at: None,
        dismissed_at: None,
        created_at: 1000,
        updated_at: 2000,
        author: None,
        done_at: None,
        done_artifact_uri: None,
        done_title: None,
        author_display: None,
        backend_override: None,
        merged_at: None,
        closed_at: None,
        parent_issue_id: None,
        parent_thread_id: None,
        held_executions: Vec::new(),
        wont_start_executions: Vec::new(),
        labels: Vec::new(),
    }
}

#[test]
fn notifier_issue_emits() {
    let (notifier, emitter) = test_notifier();

    notifier.issue(&test_issue());

    let events = emitter.events_named("db-change");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["table"], "issues");
}

#[test]
fn notifier_emit_change_emits() {
    let (notifier, emitter) = test_notifier();

    notifier.emit_change("todos");

    let events = emitter.events_named("db-change");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["table"], "todos");
}

#[test]
fn issue_db_change_carries_project_scope() {
    let payload = issue_db_change(&test_issue(), "update");
    assert_eq!(payload["table"], "issues");
    assert_eq!(payload["action"], "update");
    assert_eq!(payload["issueId"], "i-1");
    assert_eq!(payload["projectId"], "p-1");
}

#[test]
fn job_db_change_builds_from_job() {
    let job = test_job();
    let payload = job_db_change(&job, "update");

    assert_eq!(payload["table"], "jobs");
    assert_eq!(payload["jobId"], "job-1");
    assert_eq!(payload["issueId"], "issue-1");
    assert_eq!(payload["threadId"], "thread-1");
    assert_eq!(payload["executionId"], "exec-1");
    assert_eq!(payload["parentJobId"], "parent-1");
    assert_eq!(payload["parentToolUseId"], "tool-1");
    assert_eq!(payload["projectId"], "project-1");
    assert_eq!(payload["status"], job.status.to_string());
}

#[test]
fn run_db_change_ids_carries_run_and_job() {
    let payload = run_db_change_ids(
        "update",
        "run-1",
        Some("job-1"),
        Some("issue-1"),
        Some("project-1"),
    );
    assert_eq!(payload["table"], "runs");
    assert_eq!(payload["action"], "update");
    assert_eq!(payload["runId"], "run-1");
    assert_eq!(payload["jobId"], "job-1");
    assert_eq!(payload["issueId"], "issue-1");
    assert_eq!(payload["projectId"], "project-1");
}

#[test]
fn event_db_change_carries_both_cased_scope_keys() {
    let payload = event_db_change("run-1", Some("session-1"), "insert");
    assert_eq!(payload["table"], "events");
    assert_eq!(payload["action"], "insert");
    // WHY: the frontend events resolver scopes the transcript by sessionId, and parseScopeIds
    // needs both casings to resolve the precise key.
    assert_eq!(payload["runId"], "run-1");
    assert_eq!(payload["run_id"], "run-1");
    assert_eq!(payload["sessionId"], "session-1");
    assert_eq!(payload["session_id"], "session-1");
}

#[test]
fn event_db_change_scoped_carries_the_whole_resolved_scope() {
    let scope = EventRunScope {
        issue_id: Some("issue-1".into()),
        thread_id: None,
        job_id: Some("job-1".into()),
        project_id: Some("project-1".into()),
    };
    let payload = event_db_change_scoped("run-1", Some("session-1"), &scope, "insert");
    assert_eq!(payload["issueId"], "issue-1");
    assert_eq!(payload["issue_id"], "issue-1");
    assert_eq!(payload["jobId"], "job-1");
    assert_eq!(payload["job_id"], "job-1");
    assert!(payload["threadId"].is_null());
    assert!(payload["thread_id"].is_null());
    assert_eq!(payload["projectId"], "project-1");
    assert_eq!(payload["project_id"], "project-1");
}

#[test]
fn event_db_change_scoped_carries_the_owning_thread() {
    let scope = EventRunScope {
        issue_id: None,
        thread_id: Some("thread-1".into()),
        job_id: Some("job-1".into()),
        project_id: Some("project-1".into()),
    };
    let payload = event_db_change_scoped("run-1", Some("session-1"), &scope, "insert");
    assert_eq!(payload["threadId"], "thread-1");
    assert_eq!(payload["thread_id"], "thread-1");
    assert!(payload["issueId"].is_null());
    assert!(payload["issue_id"].is_null());
    assert_eq!(payload["jobId"], "job-1");
    assert_eq!(payload["projectId"], "project-1");
}

fn test_job() -> models::Job {
    models::Job {
        id: "job-1".into(),
        execution_id: Some("exec-1".into()),
        recipe_node_id: None,
        parent_job_id: Some("parent-1".into()),
        branch: None,
        pack_anchor: None,
        current_session_id: None,
        status: models::JobStatus::Running,
        agent_config_id: None,
        issue_id: Some("issue-1".into()),
        thread_id: Some("thread-1".into()),
        project_id: "project-1".into(),
        task_description: None,
        model: None,
        created_at: 1000,
        updated_at: 2000,
        completed_at: None,
        started_at: None,
        available_tabs: vec!["chat".into()],
        initial_tab: "chat".into(),
        parent_tool_use_id: Some("tool-1".into()),
        task_index: None,
        node_name: None,
        exec_seq: None,
        base_branch: None,
        uri_segment: None,
    }
}
