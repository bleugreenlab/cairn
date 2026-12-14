//! Filing an execution on a merged or closed issue files it on a successor
//! issue instead, decided by the same resolved-issue clause the gate sweep's
//! release predicate excludes by (`cairn_db::resolved_issue_sql!`). The
//! original is not reopened, and an execution held BEFORE it resolved is
//! untouched: the census still reads it as `won't start`.
use std::collections::BTreeSet;

use serde_json::json;

use super::thread_adoption_tests::{add_issue, request};
use cairn_core::internal::execution::gates::sweep::testing::{count, env, execution, Env};
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode};

async fn file(env: &Env, number: i32, dry_run: bool) -> Result<String, String> {
    filed(env, number, dry_run)
        .await
        .map(|(summary, _)| summary)
}

async fn filed(
    env: &Env,
    number: i32,
    dry_run: bool,
) -> Result<(String, Option<serde_json::Value>), String> {
    let item = ChangeItem {
        target: format!("cairn://p/prj/{number}/executions"),
        mode: ChangeMode::Append,
        payload: Some(
            json!({"recipe": "chore", "after":[{"fact":"clock","notBefore":"2099-01-01T00:00:00Z"}]}),
        ),
    };
    crate::mutations::dispatch_resource_change(
        &env.orch,
        &request(Some("run-coord")),
        0,
        &item,
        dry_run,
    )
    .await
    .map(|change| (change.summary, change.data))
    .map_err(|failure| failure.error)
}

async fn resolve(env: &Env, number: i32, column: &str, status: &str) {
    env.db
        .execute_script(format!(
            "UPDATE issues SET status = '{status}', {column} = 5 WHERE id = 'si{number}';\
             UPDATE projects SET next_issue_number = 1000 WHERE id = 'p';"
        ))
        .await
        .unwrap();
}

/// `(executions, gate rows)` of issue `number`, and every gate row anywhere.
async fn written(env: &Env, number: i32) -> (i64, i64, i64) {
    (
        count(
            env,
            &format!("SELECT COUNT(*) FROM executions WHERE issue_id = 'si{number}'"),
        )
        .await,
        count(
            env,
            &format!(
                "SELECT COUNT(*) FROM execution_gates g JOIN executions e ON e.id = g.execution_id \
                 WHERE e.issue_id = 'si{number}'"
            ),
        )
        .await,
        count(env, "SELECT COUNT(*) FROM execution_gates").await,
    )
}

/// Each filing on a resolved issue, preview and filing alike, names a successor
/// that starts from the original's newest head (closed) or the base (merged),
/// and writes nothing on the original. An unknown issue is not redirected.
#[tokio::test]
async fn filing_on_a_merged_or_closed_issue_files_a_successor() {
    for (column, resolution) in [("closed_at", "closed"), ("merged_at", "merged")] {
        let env = env(&format!("file-on-{resolution}.db")).await;
        // An issue whose first execution minted a branch.
        add_issue(&env, 310, None).await;
        env.db.execute_script("INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('se310','recipe','si310','p','complete',1,1); INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at) VALUES('sj310','se310','si310','p','builder','complete',1,1);").await.unwrap();
        env.db
            .execute_script(
                "UPDATE jobs SET branch = 'agent/prj-310-builder-0', uri_segment = 'builder'
                  WHERE id = 'sj310';",
            )
            .await
            .unwrap();
        resolve(&env, 310, column, resolution).await;

        let start = match resolution {
            "closed" => "head of `agent/prj-310-builder-0` (cairn://p/prj/310/1/builder)",
            _ => "the base branch",
        };
        for (number, start) in [(310, start), (999, "Issue prj/999 not found")] {
            let (filed, before) = (number == 310, written(&env, number).await);
            for dry_run in [true, false] {
                let reply = self::filed(&env, number, dry_run).await;
                assert_eq!(reply.is_ok(), filed, "{number}: {reply:?}");
                // A filed successor reports itself as an issue filing does,
                // receipt included; a preview files nothing and reports nothing.
                let data = reply.as_ref().ok().and_then(|(_, data)| data.clone());
                if filed && !dry_run {
                    let data = data.expect("a filed successor reports its data");
                    assert_eq!(data["uri"], "cairn://p/prj/1000", "{data}");
                    assert_eq!(data["receipt"]["outcome"], "empty", "{data}");
                    assert_eq!(data["execution"]["state"], "held", "{data}");
                } else {
                    assert_eq!(data, None);
                }
                let reply = reply
                    .map(|(summary, _)| summary)
                    .unwrap_or_else(|error| error);
                let successor = match dry_run {
                    true => "Would file successor issue \"Issue 310 (continues prj/310)\"",
                    false => "Adjusted: `target` cairn://p/prj/310/executions \u{2192} cairn://p/prj/1000;",
                };
                assert!(!filed || reply.starts_with(successor), "{reply}");
                assert!(reply.contains(start), "names where it starts: {reply}");
                assert!(!filed || reply.contains("not reopened"), "{reply}");
                // Nothing lands on the original; the successor's gate only when filed.
                let gate = i64::from(filed && !dry_run);
                let expected = (before.0, before.1, before.2 + gate);
                assert_eq!(written(&env, number).await, expected, "{number} {dry_run}");
            }
        }
    }
}

/// Unchanged: an execution filed while its issue was open and held there
/// reads `won't start` once the issue closes, and the next filing goes to a
/// successor rather than queueing beside it.
#[tokio::test]
async fn an_execution_held_before_its_issue_closed_still_reads_wont_start() {
    let env = env("held-then-closed.db").await;
    add_issue(&env, 320, None).await;

    let filed = file(&env, 320, false).await.unwrap();
    assert!(filed.contains("HELD"), "{filed}");
    let (execution_id, ..) = execution(&env, 320).await;

    resolve(&env, 320, "closed_at", "closed").await;
    assert_eq!(
        env.db
            .read(|conn| {
                let id = execution_id.clone();
                Box::pin(async move {
                    Ok(
                        cairn_core::internal::execution::gates::census::census_for_executions_conn(
                            conn,
                            std::slice::from_ref(&id),
                        )
                        .await?
                        .remove(&id)
                        .unwrap()
                        .summary,
                    )
                })
            })
            .await
            .unwrap(),
        "won't start: prj/320 closed"
    );

    let before = written(&env, 320).await;
    assert!(file(&env, 320, false)
        .await
        .is_ok_and(|r| r.starts_with("Adjusted:")));
    assert_eq!(written(&env, 320).await, (before.0, before.1, before.2 + 1));
}

/// Filing and release read one clause, so they agree row for row: a gated,
/// unreleased execution is held exactly when filing stays on its issue.
/// The status-only row shows both read the resolution timestamps, not
/// `status`.
#[tokio::test]
async fn filing_and_release_agree_on_which_issues_are_resolved() {
    let env = env("filing-release-agree.db").await;
    let states = [
        (330, "status = 'active'"),
        (331, "merged_at = 5"),
        (332, "closed_at = 5"),
        (333, "merged_at = 5, closed_at = 6"),
        (334, "status = 'closed'"),
    ];
    for (number, set) in states {
        add_issue(&env, number, None).await;
        env.db
            .execute_script(format!(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES('ge{number}', 'recipe', 'si{number}', 'p', 'held', 1, 1);
                 INSERT INTO execution_gates(id, execution_id, seq, predicate_json, created_at)
                   VALUES('gg{number}', 'ge{number}', 0, '{{\"fact\":\"clock\"}}', 1);
                 UPDATE issues SET {set} WHERE id = 'si{number}';"
            ))
            .await
            .unwrap();
    }

    let held: BTreeSet<i64> = env
        .db
        .read(|conn| {
            Box::pin(
                async move { cairn_workflow::gates::store::list_held_executions_conn(conn).await },
            )
        })
        .await
        .unwrap()
        .into_iter()
        .filter_map(|held| held.issue_number)
        .collect();
    let mut fileable = BTreeSet::new();
    for (number, _) in states {
        if cairn_core::internal::mcp::handlers::executions::resolved_filing(
            &env.orch, "prj", number,
        )
        .await
        .unwrap()
        .is_none()
        {
            fileable.insert(i64::from(number));
        }
    }
    assert_eq!(held, BTreeSet::from([330, 334]));
    assert_eq!(
        fileable, held,
        "filing stays on exactly the issues release would start"
    );
}

#[tokio::test]
async fn a_resolved_steward_cannot_file_an_ordinary_successor() {
    let env = env("resolved-steward.db").await;
    add_issue(&env, 310, None).await;
    env.db
        .execute_script(
            r#"INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
                 VALUES('steward','build','si310','p','complete',1,1,
                        '{"contribution":{"contributionId":"c","upstreamFullName":"a/b","prNumber":1,"headRepository":"fork/b","headRef":"topic","baseRef":"main"}}');"#,
        )
        .await
        .unwrap();
    resolve(&env, 310, "closed_at", "closed").await;
    let before = written(&env, 310).await;
    for preview in [true, false] {
        let error = file(&env, 310, preview).await.unwrap_err();
        assert!(
            error.contains("File a new issue with `execution.contribution`"),
            "{error}"
        );
        assert_eq!(written(&env, 310).await, before);
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM issues WHERE number = 1000").await,
            0
        );
    }
}
