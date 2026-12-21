use crate::orchestrator::Orchestrator;

pub fn placed_process_env(
    run_id: Option<&str>,
    home_uri: Option<&str>,
    branch_target_rev: Option<&str>,
    managed_workspace_branch: Option<&str>,
    batch_executor: Option<&cairn_common::executor_protocol::ExecutorSelector>,
) -> Vec<(String, String)> {
    let mut env = Vec::new();
    if let Some(run_id) = run_id.filter(|run_id| !run_id.is_empty()) {
        env.push(("CAIRN_RUN_ID".to_string(), run_id.to_string()));
        if let Some(home_uri) = home_uri {
            env.push(("CAIRN_HOME_URI".to_string(), home_uri.to_string()));
        }
    }
    if let Some(branch) = branch_target_rev.or(managed_workspace_branch) {
        env.push(("CAIRN_WORKTREE_BRANCH".to_string(), branch.to_string()));
    }
    if let Some(pin) = batch_executor.and_then(|selector| selector.placement_pin()) {
        env.push((
            cairn_common::executor_protocol::BATCH_EXECUTOR_ENV.to_string(),
            serde_json::to_string(&pin).expect("an executor selector serializes"),
        ));
    }
    env
}

pub async fn job_home_uri(orch: &Orchestrator, run_id: &str, job_id: &str) -> Option<String> {
    let resolved = async {
        let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
            .await
            .map_err(|error| error.to_string())?;
        cairn_core_base::jobs::queries::home_uri_for_job(&db, job_id)
            .await
            .map_err(|error| error.to_string())
    }
    .await;
    resolved.unwrap_or_else(|error: String| {
        tracing::warn!(%job_id, %error, "could not resolve a job's home URI");
        None
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_placed_batch_carries_the_run_its_commands_act_with() {
        assert_eq!(
            placed_process_env(
                Some("run-7"),
                Some("cairn://p/cairn/thread"),
                None,
                Some("agent/cairn-3381-builder-0"),
                None
            ),
            [
                ("CAIRN_RUN_ID".into(), "run-7".into()),
                ("CAIRN_HOME_URI".into(), "cairn://p/cairn/thread".into()),
                (
                    "CAIRN_WORKTREE_BRANCH".into(),
                    "agent/cairn-3381-builder-0".into()
                )
            ]
        );
        assert_eq!(
            placed_process_env(
                Some("run-7"),
                Some("cairn://p/cairn/thread"),
                Some("main"),
                None,
                None
            ),
            [
                ("CAIRN_RUN_ID".into(), "run-7".into()),
                ("CAIRN_HOME_URI".into(), "cairn://p/cairn/thread".into()),
                ("CAIRN_WORKTREE_BRANCH".into(), "main".into())
            ]
        );
    }
    #[test]
    fn an_unowned_batch_states_no_run_at_all() {
        assert!(placed_process_env(None, None, None, None, None).is_empty());
        assert!(placed_process_env(Some(""), None, None, None, None).is_empty());
    }
    #[test]
    fn a_pinned_batch_hands_its_shells_its_name_or_platform_only() {
        use cairn_common::executor_protocol::ExecutorSelector;
        let pinned = |selector: ExecutorSelector| {
            placed_process_env(None, None, None, None, Some(&selector))
                .into_iter()
                .find(|(key, _)| key == "CAIRN_BATCH_EXECUTOR")
                .map(|(_, value)| value)
        };
        assert_eq!(
            pinned(ExecutorSelector {
                os: Some("linux".into()),
                required_toolchains: vec!["rust".into()],
                ..ExecutorSelector::default()
            })
            .as_deref(),
            Some(r#"{"os":"linux"}"#)
        );
        assert_eq!(
            pinned(ExecutorSelector {
                name: Some("fedora".into()),
                ..ExecutorSelector::default()
            })
            .as_deref(),
            Some(r#"{"name":"fedora"}"#)
        );
        assert_eq!(
            pinned(ExecutorSelector {
                required_toolchains: vec!["rust".into()],
                ..ExecutorSelector::default()
            }),
            None
        );
    }
}
