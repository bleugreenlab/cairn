//! Run identity and placement carried by resident shells, terminals, and REPLs.

use crate::orchestrator::Orchestrator;

/// The Cairn environment a placed process carries to whatever machine runs it.
///
/// A run batch is dispatched to a build cell, and that cell may be on this
/// machine or on an enrolled remote, so only facts that stay true wherever it
/// lands belong here. A resident terminal is placed the same way and states the
/// same identity through this function (see the terminal handler's
/// `terminal_process_env`); everything about the machine — `HOME`, `USER`,
/// `PATH`, `CAIRN_HOME`, XDG and toolchain variables — is the executor's own
/// environment, which it layers this vector over.
///
/// `CAIRN_RUN_ID` is the run whose authority the batch's commands act with. An
/// agent shell is expected to reach `cairn read|write|check run …` with no
/// setup, and the runner authenticates those calls against this run; without it
/// every in-batch CLI invocation is anonymous and every run-scoped tool refuses
/// it. The host-side spawn configuration states the same fact for a batch
/// the host spawns itself — placement must not be what decides whether an agent
/// shell knows who it is.
///
/// `CAIRN_HOME_URI` is the informational canonical job home, resolved by the
/// server. Clients still forward `cairn:~` unchanged.
///
/// `CAIRN_WORKTREE_BRANCH` is the branch a detached cell checkout cannot name
/// for itself, which branch-keyed tooling (`scripts/resolve-branch.ts`) reads.
///
/// `CAIRN_BATCH_EXECUTOR` is the batch's own placement pin, its machine name or
/// platform as JSON, so that a `cairn check run` (or an SDK `checkRun`) inside a
/// batch pinned `executor:{os:"linux"}` asks for a Linux verdict without being
/// told twice. Only `name` and `os` are inherited: what a check needs from a
/// machine is its configuration's to declare, never the batch's. A batch the
/// host spawns itself never carries a pin (the run tool places every pinned
/// process batch), so the host-side spawn configuration has nothing to
/// state here.
///
/// Transport is deliberately absent. The callback URL and the MCP secret
/// describe the machine the runner runs on, not the batch, and the CLI resolves
/// both from the environment it actually executes in. On a colocated executor
/// that resolves to this runner and the shell authenticates with nothing
/// plumbed through; on a remote executor nothing resolves and the CLI reports an
/// unreachable runner, which is true, rather than a loopback address naming a
/// different machine's runner.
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

/// The canonical home URI of a run's job, resolved through the database that
/// run routes to.
///
/// It is informational wherever it is stated (`CAIRN_HOME_URI` on a batch, a
/// terminal, or a REPL), so a failed lookup is logged and yields `None` rather
/// than refusing the spawn.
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

    /// An authenticated batch states its run wherever it is placed.
    ///
    /// A `cairn` invocation inside a batch shell authenticates against this and
    /// nothing else, so dropping it does not degrade the shell — it anonymizes
    /// it, and every run-scoped tool refuses an anonymous caller. That is how
    /// `cairn check run <suite>` came to answer "authenticated check_run request
    /// is missing its run ID" from a shell whose run was never in doubt
    /// (CAIRN-3381). The branch route travelling while the identity did not is
    /// the exact shape of the regression, so assert both together.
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
        // An attribution run (`cairn check run rust-tests --branch main`) reads another
        // revision but is still the caller's own run acting on it.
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
    /// An unauthenticated batch claims no run rather than an empty one.
    ///
    /// `CAIRN_RUN_ID=""` would authenticate as far as the variable's presence
    /// and then fail deeper, where the diagnosis is worse; the CLI's own
    /// `run_id` is `Option`, so absence is representable and is the honest
    /// answer for a batch nobody owns.
    #[test]
    fn an_unowned_batch_states_no_run_at_all() {
        assert!(placed_process_env(None, None, None, None, None).is_empty());
        assert!(placed_process_env(Some(""), None, None, None, None).is_empty());
    }
    /// A batch pinned to a machine or a platform hands that pin to its shells,
    /// so a check started inside it asks for the same placement. Capability is
    /// never inherited, and a selector naming neither carries nothing.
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
