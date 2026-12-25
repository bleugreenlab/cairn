use cairn_core::internal::backends::codex::*;
use std::sync::{Arc, Mutex};

fn goal(objective: &str, status: &str) -> serde_json::Value {
    serde_json::json!({
        "threadId": "thread-1", "objective": objective, "status": status,
        "tokenBudget": 500, "tokensUsed": 7, "timeUsedSeconds": 8,
        "createdAt": 1, "updatedAt": 2
    })
}

#[test]
fn todo_refresh_preserves_paused_and_blocked_status_and_budget() {
    for status in ["paused", "blocked"] {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = Arc::new(
            cairn_models::codex::app_server::AppServerClient::for_test_scripted(
                vec![
                    Ok(serde_json::json!({"result": {"goal": goal("old", status)}})),
                    Ok(serde_json::json!({"result": {"goal": goal("new", status)}})),
                ],
                Arc::clone(&requests),
            ),
        );
        let mut stdin = cairn_models::session::codex::CodexControl::new(
            client,
            "thread-1".to_string(),
            "/tmp/project".to_string(),
            None,
            None,
            None,
            Arc::new(Mutex::new(None)),
        );

        assert!(set_app_server_goal_objective(&mut stdin, "new").unwrap());

        let requests = requests.lock().unwrap();
        assert_eq!(requests[1]["params"]["objective"], "new");
        assert!(requests[1]["params"].get("status").is_none());
        assert!(requests[1]["params"].get("tokenBudget").is_none());
    }
}
