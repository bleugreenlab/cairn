//! Commit posture checks for authenticated run requests.

use crate::runs::branch;
use cairn_common::protocol::CallbackRequest;
use cairn_core_base::run_context::{lookup_run_routed, required_run_id};

fn unresolvable_identity_refusal(error: &str) -> String {
    format!(
        "Refusing to commit: this batch carries a run identity Cairn cannot resolve, so the \
         posture that decides whether a commit may be taken — whether the job owns a branch of \
         its own or is thread-owned and running directly on the project's base branch — is \
         unknown. A commit is not taken on an unknown posture. Re-send the batch without \
         commit_msg; reading, running commands, and scratch files are unaffected. ({error})"
    )
}

/// The commit-posture gate both commit verbs take before they act on a
/// `commit_msg` (CAIRN-3874).
///
/// One boundary asked by `write` and by `run`, because it protects one thing: a
/// thread owns no branch, so a batch of its that carries a `commit_msg` seals
/// onto the project's DEFAULT branch, with no pull request and no review
/// surface. `jobs.thread_id` is the authoritative owner signal and
/// [`crate::threads::commit_refusal_for_job`] is the one predicate that reads
/// it; nothing here adds a second notion of what a thread is.
///
/// Fail-closed on IDENTITY, fail-open on ownership. A request carrying no run id
/// is a user's own — the desktop app and an operator's `cairn write` carry no
/// `CAIRN_RUN_ID` — so there is no agent posture to enforce and it passes
/// untouched. A request that does claim a run identity has one that must
/// resolve: while an unresolvable run was treated as ordinary, a job whose run
/// row had gone missing was indistinguishable from an issue-owned one, and the
/// refusal simply did not fire. A posture that cannot be established is not an
/// allowance. Ownership itself keeps the safe direction it has always had: a
/// resolvable job that is not thread-owned commits.
pub async fn commit_posture_refusal(
    dbs: &cairn_core_base::db::DbState,
    request: &CallbackRequest,
) -> Option<String> {
    if required_run_id(request).is_err() {
        return None;
    }
    let (context, db) = match lookup_run_routed(dbs, request).await {
        Ok(routed) => routed,
        Err(error) => return Some(unresolvable_identity_refusal(&error)),
    };
    if let Some(refusal) = crate::threads::commit_refusal_for_job(&db, &context.job_id).await {
        return Some(refusal);
    }
    // A job with no branch of its own writes to its base branch, which is the
    // project default for most work. Only an execution filed with `branch:
    // base` declares that target; any other branchless job is refused here,
    // before anything is written (cairn/7323). An unreadable posture refuses.
    match crate::execution::jobs::branch_posture(&db, &context.job_id).await {
        Ok(Some(posture)) => {
            let node = crate::messages::delivery::node_uri_for_job(&db, &context.job_id)
                .await
                .unwrap_or_else(|| format!("job {}", context.job_id));
            if let Some(refusal) = posture.commit_refusal(&node) {
                return Some(refusal);
            }
        }
        Ok(None) => {}
        Err(error) => {
            return Some(format!(
                "Refusing to commit: {error}. Whether this job has a branch of its own decides \
                 whether the commit would land on the project's default branch, and a commit is \
                 not taken on an unknown posture. Re-send the batch without commit_msg; reading, \
                 running commands, and scratch files are unaffected."
            ))
        }
    }
    // Early feedback only: a committing batch whose branch is already retired
    // is told so before it resolves a coordinate that cleanup may have removed
    // (which would otherwise answer as a lost or unresolvable branch). The
    // authoritative check still runs under the store lock before any seal; an
    // unreadable lifecycle is left to it.
    match branch::publication_authority_in(&db, &context.job_id, Some(&context.run_id), None).await
    {
        branch::PublicationAuthority::Retired(retired) => Some(retired.to_string()),
        branch::PublicationAuthority::Frozen(frozen) => Some(frozen.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::db::DbState;
    use cairn_core_base::run_context::*;
    use cairn_core_base::storage::LocalDb;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    async fn local_dbs() -> std::sync::Arc<DbState> {
        let dir = tempfile::tempdir().unwrap().keep();
        let db = LocalDb::open_migrated_for_test(dir.join("p.turso.db"))
            .await
            .unwrap();
        let search = SearchIndex::open_or_create(dir.join("p.search")).unwrap();
        std::sync::Arc::new(DbState::new(
            std::sync::Arc::new(db),
            std::sync::Arc::new(search),
        ))
    }

    #[tokio::test]
    async fn thread_run_gets_the_canonical_thread_home() {
        let dbs = local_dbs().await;
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at) VALUES ('t','p','design','active','none',1,1)",
            "INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment) VALUES ('j','t','p','thread','thread','running',1,1,'thread')",
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at) VALUES ('r-thread','p','j','live',1,1)",
        ] {
            dbs.local.execute(sql, ()).await.unwrap();
        }

        assert_eq!(
            lookup_home_uri_by_run_id(&dbs.local, "r-thread")
                .await
                .unwrap(),
            "cairn://p/prj/design"
        );
        assert_eq!(
            lookup_run_by_id(&dbs.local, "r-thread")
                .await
                .unwrap()
                .thread_id
                .as_deref(),
            Some("t")
        );

        dbs.local
            .execute("UPDATE threads SET name='channels' WHERE id='t'", ())
            .await
            .unwrap();
        let request = CallbackRequest {
            answer_bound_ms: None,
            cwd: String::new(),
            run_id: Some("r-thread".to_string()),
            tool: "write".to_string(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            thread_id: None,
            origin: None,
            callback_id: None,
        };
        let target = crate::resource_support::home::resolve_home_relative_resource_uri(
            &dbs,
            &request,
            "cairn:~/tasks",
        )
        .await
        .unwrap();
        assert_eq!(target, "cairn://p/prj/channels/tasks");
        assert!(
            crate::resource_support::blocking::blocking_append_kind(
                &crate::callback::types::ChangeItem {
                    target,
                    mode: crate::callback::types::ChangeMode::Append,
                    payload: Some(serde_json::json!({})),
                }
            )
            .is_some(),
            "the live-resolved tasks URI must enter blocking task routing"
        );
    }

    async fn seed_run(db: &LocalDb) {
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'T','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch) VALUES ('j','e','i','p','Builder','running',1,1,'builder','agent/test')",
            "INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at) VALUES ('r','i','p','j','live',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
    }

    fn request_for_run(run_id: &str) -> CallbackRequest {
        CallbackRequest {
            thread_id: None,
            run_id: Some(run_id.to_string()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn lookup_run_routed_resolves_a_private_run_to_the_private_db() {
        let dbs = local_dbs().await;
        seed_run(&dbs.local).await;
        let (ctx, db) = lookup_run_routed(&dbs, &request_for_run("r"))
            .await
            .expect("a seeded private run resolves");
        assert_eq!(ctx.project_key, "prj");
        assert_eq!(ctx.run_id, "r");
        assert!(
            Arc::ptr_eq(&db, &dbs.local),
            "a private run resolves to the private database (strict no-op for local installs)"
        );
    }

    #[tokio::test]
    async fn workflow_child_run_gets_a_node_shaped_home() {
        let dbs = local_dbs().await;
        // A caller node `builder` and a workflow that is a CHILD of it but is
        // addressable as a node. Its home must be node-shaped so the harness's
        // `cairn:~/calls` resolves as a NodeCalls collection.
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',9,'T','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment) VALUES ('j-b','e','i','p','Builder','running',1,1,'builder')",
            "INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment) VALUES ('j-wf','e','j-b','i','p','WF','workflow','running',1,1,'wf')",
            "INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at) VALUES ('r-wf','i','p','j-wf','live',1,1)",
        ] {
            dbs.local.execute(sql, ()).await.unwrap();
        }
        let home = lookup_home_uri_by_run_id(&dbs.local, "r-wf").await.unwrap();
        assert!(
            !home.contains("/task/") && home.ends_with("/wf"),
            "workflow home must be node-shaped, got: {home}"
        );
    }

    #[tokio::test]
    async fn lookup_run_refuses_missing_or_empty_run_identity() {
        let dbs = local_dbs().await;
        seed_run(&dbs.local).await;

        for run_id in [None, Some(String::new())] {
            let request = CallbackRequest {
                cwd: "/tmp/wt".to_string(),
                run_id,
                ..Default::default()
            };
            lookup_run_routed(&dbs, &request)
                .await
                .err()
                .expect("missing identity must be refused");
        }
    }

    /// A caller outside any run who writes `cairn:~/` is told where `~`
    /// resolves and what to address instead, not that a run ID is missing.
    #[tokio::test]
    async fn a_deictic_target_outside_a_run_names_the_canonical_form() {
        let dbs = local_dbs().await;
        for run_id in [None, Some(String::new())] {
            let request = CallbackRequest {
                run_id,
                ..Default::default()
            };
            deictic_home_uri(&dbs, &request)
                .await
                .expect_err("no run, no home");
        }

        seed_run(&dbs.local).await;
        let home = deictic_home_uri(&dbs, &request_for_run("r"))
            .await
            .expect("a live run resolves its home");
        assert_eq!(home, "cairn://p/prj/7/1/builder");
    }

    /// The commit fence, at the predicate both verbs share.
    ///
    /// Ownership decides: the thread-owned run is refused with the posture and
    /// with where the work belongs, and the ordinary issue run beside it in the
    /// same database still commits. Asserting both directions is what keeps this
    /// a fence rather than a blanket.
    #[tokio::test]
    async fn a_thread_owned_run_is_refused_a_commit_and_an_issue_run_is_not() {
        let dbs = local_dbs().await;
        seed_run(&dbs.local).await;
        for sql in [
            "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at) VALUES ('t','p','design','active','none',1,1)",
            "INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment) VALUES ('j-t','t','p','thread','thread','running',1,1,'thread')",
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at) VALUES ('r-thread','p','j-t','live',1,1)",
        ] {
            dbs.local.execute(sql, ()).await.unwrap();
        }

        commit_posture_refusal(&dbs, &request_for_run("r-thread"))
            .await
            .expect("a thread-owned job may not commit");

        assert!(
            commit_posture_refusal(&dbs, &request_for_run("r"))
                .await
                .is_none(),
            "an ordinary issue job still commits"
        );
    }

    /// cairn/7323: a node given a turn before its start has no branch, so its
    /// commit would seal onto the base. Both verbs' gate refuses it by name; the
    /// same job under a `branch: base` execution commits, by declaration.
    #[tokio::test]
    async fn a_run_whose_job_has_no_branch_is_refused_unless_its_execution_declared_base() {
        let dbs = local_dbs().await;
        seed_run(&dbs.local).await;
        dbs.local
            .execute(
                "UPDATE jobs SET branch = NULL, base_branch = 'main', recipe_node_id = 'builder' WHERE id = 'j'",
                (),
            )
            .await
            .unwrap();

        commit_posture_refusal(&dbs, &request_for_run("r"))
            .await
            .expect("a job with no branch may not commit");

        dbs.local
            .execute(
                "UPDATE executions SET snapshot = '{\"branchTarget\":\"base\"}' WHERE id = 'e'",
                (),
            )
            .await
            .unwrap();
        assert!(
            commit_posture_refusal(&dbs, &request_for_run("r"))
                .await
                .is_none(),
            "an execution filed with `branch: base` works on its base by declaration"
        );
    }

    /// A committing batch on a retired branch hears so at the gate, before it
    /// resolves a coordinate that cleanup may already have removed.
    #[tokio::test]
    async fn a_run_on_a_resolved_issue_is_told_its_branch_retired_before_resolution() {
        let dbs = local_dbs().await;
        seed_run(&dbs.local).await;
        dbs.local
            .execute("UPDATE issues SET status = 'merged' WHERE id = 'i'", ())
            .await
            .unwrap();
        commit_posture_refusal(&dbs, &request_for_run("r"))
            .await
            .expect("a merged issue's branch takes no commits");
    }

    /// A request with no run identity is a user's own and is not gated: the
    /// desktop app and an operator shell carry no `CAIRN_RUN_ID`, and there is no
    /// agent posture to enforce on them.
    #[tokio::test]
    async fn a_request_with_no_run_identity_is_not_gated() {
        let dbs = local_dbs().await;
        seed_run(&dbs.local).await;

        for run_id in [None, Some(String::new())] {
            let request = CallbackRequest {
                cwd: "/tmp/wt".to_string(),
                run_id,
                ..Default::default()
            };
            assert!(
                commit_posture_refusal(&dbs, &request).await.is_none(),
                "an unauthenticated write is the user's own and commits as it always has"
            );
        }
    }

    /// An identity that does not resolve is an unknown posture, and an unknown
    /// posture may not commit.
    ///
    /// This is the direction that matters: while it returned "allow", a job whose
    /// run row had gone missing was indistinguishable from an issue-owned one, so
    /// the fence simply did not fire (CAIRN-3874).
    #[tokio::test]
    async fn an_authenticated_request_whose_run_cannot_be_resolved_is_refused() {
        let dbs = local_dbs().await;
        seed_run(&dbs.local).await;

        commit_posture_refusal(&dbs, &request_for_run("ghost"))
            .await
            .expect("an unresolvable identity may not commit");
    }

    #[tokio::test]
    async fn simultaneous_runs_with_the_same_residence_do_not_cross_resolve() {
        let dbs = local_dbs().await;
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p1','w','One','ONE','/repos/one',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p2','w','Two','TWO','/repos/two',1,1)",
            "INSERT INTO jobs (id, project_id, node_name, status, created_at, updated_at, uri_segment) VALUES ('j1','p1','Builder','running',1,1,'builder-one')",
            "INSERT INTO jobs (id, project_id, node_name, status, created_at, updated_at, uri_segment) VALUES ('j2','p2','Builder','running',1,1,'builder-two')",
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at) VALUES ('r1','p1','j1','live',1,1)",
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at) VALUES ('r2','p2','j2','live',1,1)",
        ] {
            dbs.local.execute(sql, ()).await.unwrap();
        }

        let shared_residence = "/home/tester/.cairn/scratch/prj.1.1.parent";
        let first = CallbackRequest {
            cwd: shared_residence.to_string(),
            ..request_for_run("r1")
        };
        let second = CallbackRequest {
            cwd: shared_residence.to_string(),
            ..request_for_run("r2")
        };

        let (first, _) = lookup_run_routed(&dbs, &first).await.unwrap();
        let (second, _) = lookup_run_routed(&dbs, &second).await.unwrap();
        assert_eq!(
            (first.run_id.as_str(), first.project_key.as_str()),
            ("r1", "ONE")
        );
        assert_eq!(
            (second.run_id.as_str(), second.project_key.as_str()),
            ("r2", "TWO")
        );
    }
}
