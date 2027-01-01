use cairn_common::protocol::CallbackRequest;
use cairn_core::execution::gates::cancellation::*;
use cairn_core::execution::gates::cancellation::{
    cancel_for_test as cancel, request_actor_for_test as request_actor,
};
use cairn_core_base::storage::DbError;

mod transition_order_tests;

mod tests {
    use super::*;
    use crate::execution::gates::env;
    use cairn_core::execution::gates::sweep::testing::{count, execution, file};
    use serde_json::json;

    fn actor(kind: &str, id: &str) -> Actor {
        Actor {
            kind: kind.into(),
            id: Some(id.into()),
        }
    }

    #[tokio::test]
    async fn withdrawal_is_atomic_audited_and_cannot_reappear_without_gates() {
        let env = env("cancellation.db").await;
        file(
            &env,
            1,
            json!([{"fact":"clock", "notBefore":"2099-01-01T00:00:00Z"}]),
        )
        .await
        .unwrap();
        let id = execution(&env, 1).await.0;
        env.db.execute(
            "UPDATE executions SET filing_principal_kind = 'node', filing_principal_id = 'coord' WHERE id = ?1",
            (id.clone(),),
        ).await.unwrap();
        let request = CallbackRequest {
            run_id: Some("run-coord".into()),
            ..Default::default()
        };
        let caller = request_actor(&env.orch, &request).await.unwrap();
        assert_eq!(caller, actor("node", "coord"));
        cancel(
            &env.orch,
            &env.db,
            &id,
            caller.clone(),
            "held execution",
            true,
        )
        .await
        .unwrap();
        assert_eq!(execution(&env, 1).await.1, "held");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_supersessions WHERE reason = 'withdrawn'"
            )
            .await,
            0
        );
        cancel(
            &env.orch,
            &env.db,
            &id,
            caller.clone(),
            "held execution",
            false,
        )
        .await
        .unwrap();
        assert!(
            cancel(&env.orch, &env.db, &id, caller, "held execution", false)
                .await
                .unwrap_err()
                .contains("already withdrawn")
        );
        let state = execution(&env, 1).await;
        assert_eq!(state.1, "withdrawn");
        assert!(state.2.is_none());
        assert_eq!(state.3, 0);
        assert_eq!(count(&env, "SELECT COUNT(*) FROM execution_gates").await, 0);
        let read_id = id.clone();
        env.db
            .write(move |conn| {
                let id = read_id.clone();
                Box::pin(async move {
                    cairn_workflow::transitions::outcome::recompute_execution_status_conn(
                        conn, &id,
                    )
                    .await?;
                    let censuses =
                        cairn_core::execution::gates::census::census_for_executions_conn(
                            conn,
                            std::slice::from_ref(&id),
                        )
                        .await?;
                    let census = &censuses[&id];
                    assert!(!census.held);
                    assert!(census.summary.contains("withdrawn by node coord"));
                    assert!(census.summary.contains("never started"));
                    Ok::<_, DbError>(())
                })
            })
            .await
            .unwrap();
        assert_eq!(count(&env, "SELECT COUNT(*) FROM execution_supersessions WHERE reason = 'withdrawn' AND actor_kind = 'node' AND actor_ref = 'coord' AND successor_execution_id IS NULL").await, 1);
        assert_eq!(execution(&env, 1).await.1, "withdrawn");
        let state = cairn_core::execution::gates::authoring::hold_state(&env.db, &id)
            .await
            .unwrap();
        assert!(
            cairn_core::execution::gates::authoring::require_held(&state, "held execution")
                .unwrap_err()
                .contains("withdrawn")
        );
        let released = cairn_core::execution::gates::sweep::evaluate_execution(&env.orch, &id)
            .await
            .unwrap();
        assert!(!released.released);
        assert_eq!(execution(&env, 1).await.3, 0);
    }

    #[tokio::test]
    async fn identity_failures_legacy_and_current_parent_authority() {
        let env = env("cancellation-authority.db").await;
        for request in [
            CallbackRequest::default(),
            CallbackRequest {
                run_id: Some("missing".into()),
                ..Default::default()
            },
        ] {
            assert!(request_actor(&env.orch, &request).await.is_err());
        }
        file(
            &env,
            1,
            json!([{"fact":"clock", "notBefore":"2099-01-01T00:00:00Z"}]),
        )
        .await
        .unwrap();
        let id = execution(&env, 1).await.0;
        cancel(
            &env.orch,
            &env.db,
            &id,
            actor("node", "coord"),
            "held",
            false,
        )
        .await
        .unwrap_err();
        env.db.execute_script(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at) VALUES('owner', 'p', 'owner', 'active', 'none', 1, 1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at) VALUES('old', 'p', 'old', 'active', 'none', 1, 1);
             UPDATE issues SET parent_thread_id = 'owner' WHERE id = 'i1';"
        ).await.unwrap();
        assert!(cancel(
            &env.orch,
            &env.db,
            &id,
            actor("thread", "old"),
            "held",
            false
        )
        .await
        .is_err());
        cancel(
            &env.orch,
            &env.db,
            &id,
            actor("thread", "owner"),
            "held",
            false,
        )
        .await
        .unwrap();
        assert_eq!(execution(&env, 1).await.1, "withdrawn");
    }
}

mod authority_boundary_tests {
    use super::*;
    use crate::execution::gates::env;
    use cairn_core::execution::gates::sweep::testing::{execution, file};
    use serde_json::json;

    #[tokio::test]
    async fn thread_tasks_are_nodes_and_resumed_thread_sessions_keep_thread_authority() {
        let env = env("cancellation-thread-tasks.db").await;
        env.db.execute_script(
            "INSERT INTO threads(id, project_id, name, created_at, updated_at) VALUES('t','p','owner',1,1);
             INSERT INTO jobs(id, thread_id, project_id, node_name, agent_config_id, status, uri_segment, created_at, updated_at)
               VALUES('session','t','p','thread','thread','running','thread',1,1);
             INSERT INTO jobs(id, thread_id, parent_job_id, project_id, node_name, agent_config_id, status, uri_segment, created_at, updated_at)
               VALUES('task','t','session','p','task','builder','running','child',1,1);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) VALUES('r-session','p','session','live',1,1);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) VALUES('r-resumed','p','session','live',2,2);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) VALUES('r-task','p','task','live',1,1);
             UPDATE issues SET parent_thread_id = 't' WHERE id = 'i1';"
        ).await.unwrap();
        let request = |id: &str| CallbackRequest {
            run_id: Some(id.into()),
            ..Default::default()
        };
        let session = request_actor(&env.orch, &request("r-session"))
            .await
            .unwrap();
        assert_eq!(session.kind, "thread");
        assert_eq!(session.id.as_deref(), Some("t"));
        assert_eq!(
            request_actor(&env.orch, &request("r-resumed"))
                .await
                .unwrap(),
            session
        );
        let task = request_actor(&env.orch, &request("r-task")).await.unwrap();
        assert_eq!(task.kind, "node");
        assert_eq!(task.id.as_deref(), Some("task"));
        file(
            &env,
            1,
            json!([{"fact":"clock","notBefore":"2099-01-01T00:00:00Z"}]),
        )
        .await
        .unwrap();
        let id = execution(&env, 1).await.0;
        assert!(cancel(&env.orch, &env.db, &id, task, "held", false)
            .await
            .is_err());
        cancel(&env.orch, &env.db, &id, session, "held", false)
            .await
            .unwrap();
    }
}
