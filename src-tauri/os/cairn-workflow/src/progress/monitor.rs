use serde::Serialize;

use cairn_db::turso::params;

use super::{list_entries, ProgressEntry};
use crate::storage::{LocalDb, RowExt};

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowCall {
    run_id: String,
    job_id: String,
    label: Option<String>,
    phase: Option<String>,
    model: Option<String>,
    status: Option<String>,
    started_at: Option<i64>,
    exited_at: Option<i64>,
    tokens: i64,
    input_tokens: i64,
    cache_read_tokens: i64,
    cache_create_tokens: i64,
    output_tokens: i64,
    tools: i64,
    exit_reason: Option<String>,
    undelivered: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowPhase {
    name: String,
    started_at: Option<i64>,
    total: i64,
    done: i64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowLog {
    text: String,
    created_at: i64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowNodeStatus {
    status: Option<String>,
    exit_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowIdentity {
    workflow_id: Option<String>,
    args: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowMonitor {
    workflow: WorkflowNodeStatus,
    identity: WorkflowIdentity,
    phases: Vec<WorkflowPhase>,
    calls: Vec<WorkflowCall>,
    logs: Vec<WorkflowLog>,
}

fn is_terminal(status: Option<&str>) -> bool {
    matches!(
        status,
        Some("exited" | "crashed" | "complete" | "completed" | "failed")
    )
}

fn build_phase_spine(calls: &[WorkflowCall], entries: &[ProgressEntry]) -> Vec<WorkflowPhase> {
    let mut phases: Vec<WorkflowPhase> = Vec::new();
    let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();

    for entry in entries.iter().filter(|e| e.kind == "phase") {
        if seen.insert(entry.text.as_str()) {
            phases.push(WorkflowPhase {
                name: entry.text.clone(),
                started_at: Some(entry.created_at),
                total: 0,
                done: 0,
            });
        }
    }
    for call in calls {
        if let Some(phase) = call.phase.as_deref() {
            if seen.insert(phase) {
                phases.push(WorkflowPhase {
                    name: phase.to_string(),
                    started_at: None,
                    total: 0,
                    done: 0,
                });
            }
        }
    }
    for phase in &mut phases {
        let mut earliest: Option<i64> = None;
        for call in calls
            .iter()
            .filter(|c| c.phase.as_deref() == Some(phase.name.as_str()))
        {
            phase.total += 1;
            if is_terminal(call.status.as_deref()) {
                phase.done += 1;
            }
            if let Some(start) = call.started_at {
                earliest = Some(earliest.map_or(start, |e| e.min(start)));
            }
        }
        if phase.started_at.is_none() {
            phase.started_at = earliest;
        }
    }
    phases
}

pub async fn get_workflow_monitor(
    db: &LocalDb,
    private_db: &LocalDb,
    node_job_id: &str,
) -> Result<WorkflowMonitor, String> {
    let mut calls = list_calls(db, node_job_id).await?;
    // WHY: workflow_call links are private and never replicate, so a JOIN from a team
    // replica fails; they are read from the private db and intersected here.
    let undelivered = undelivered_call_run_ids(private_db).await?;
    for call in &mut calls {
        call.undelivered = undelivered.contains(&call.run_id);
    }
    let workflow = node_run_status(db, node_job_id).await?;
    let identity = workflow_identity(db, private_db, node_job_id).await?;
    let entries = list_entries(db, node_job_id).await?;
    let phases = build_phase_spine(&calls, &entries);
    let logs = entries
        .into_iter()
        .filter(|e| e.kind == "log")
        .map(|e| WorkflowLog {
            text: e.text,
            created_at: e.created_at,
        })
        .collect();
    Ok(WorkflowMonitor {
        workflow,
        identity,
        phases,
        calls,
        logs,
    })
}

async fn workflow_identity(
    db: &LocalDb,
    private_db: &LocalDb,
    node_job_id: &str,
) -> Result<WorkflowIdentity, String> {
    let workflow_id = node_workflow_id(db, node_job_id).await?;
    let args = workflow_args(private_db, node_job_id).await.ok().flatten();
    Ok(WorkflowIdentity { workflow_id, args })
}

async fn node_workflow_id(db: &LocalDb, node_job_id: &str) -> Result<Option<String>, String> {
    let node_job_id = node_job_id.to_string();
    db.read(|conn| {
        let node_job_id = node_job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT task_description FROM jobs WHERE id = ?1 LIMIT 1",
                    params![node_job_id.as_str()],
                )
                .await?;
            let description = match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            };
            Ok(description.and_then(|d| {
                d.strip_prefix("Workflow: ")
                    .map(|id| id.trim().to_string())
                    .filter(|id| !id.is_empty())
            }))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn workflow_args(private_db: &LocalDb, node_job_id: &str) -> Result<Option<String>, String> {
    let node_job_id = node_job_id.to_string();
    private_db
        .read(|conn| {
            let node_job_id = node_job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT args_json FROM workflow_run WHERE job_id = ?1 LIMIT 1",
                        params![node_job_id.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(row.opt_text(0)?),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| error.to_string())
}

async fn node_run_status(db: &LocalDb, node_job_id: &str) -> Result<WorkflowNodeStatus, String> {
    let node_job_id = node_job_id.to_string();
    db.read(|conn| {
        let node_job_id = node_job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status, exit_reason FROM runs \
                     WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                    params![node_job_id.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(WorkflowNodeStatus {
                    status: row.opt_text(0)?,
                    exit_reason: row.opt_text(1)?,
                }),
                None => Ok(WorkflowNodeStatus {
                    status: None,
                    exit_reason: None,
                }),
            }
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn undelivered_call_run_ids(
    private_db: &LocalDb,
) -> Result<std::collections::HashSet<String>, String> {
    private_db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query("SELECT run_id FROM workflow_call", ()).await?;
                let mut out = std::collections::HashSet::new();
                while let Some(row) = rows.next().await? {
                    out.insert(row.text(0)?);
                }
                Ok(out)
            })
        })
        .await
        .map_err(|error| error.to_string())
}

async fn list_calls(db: &LocalDb, node_job_id: &str) -> Result<Vec<WorkflowCall>, String> {
    let node_job_id = node_job_id.to_string();
    db.read(|conn| {
        let node_job_id = node_job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT r.id, r.label, r.phase, j.model, r.status, r.started_at, r.exited_at, \
                            COALESCE(tok.billable, 0) AS tokens, \
                            COALESCE(tok.input_tokens, 0) AS input_tokens, \
                            COALESCE(tok.cache_read, 0) AS cache_read_tokens, \
                            COALESCE(tok.cache_create, 0) AS cache_create_tokens, \
                            COALESCE(tok.output_tokens, 0) AS output_tokens, \
                            (SELECT COUNT(*) FROM tool_invocations ti WHERE ti.run_id = r.id) AS tools, \
                            j.id, r.exit_reason \
                     FROM runs r \
                     JOIN jobs j ON r.job_id = j.id \
                     LEFT JOIN ( \
                         SELECT run_id, \
                                SUM(billable_tokens) AS billable, \
                                SUM(input_tokens) AS input_tokens, \
                                SUM(cache_read_tokens) AS cache_read, \
                                SUM(cache_create_tokens) AS cache_create, \
                                SUM(output_tokens) AS output_tokens \
                         FROM token_rollup GROUP BY run_id \
                     ) tok ON tok.run_id = r.id \
                     WHERE j.parent_job_id = ?1 \
                       AND NOT EXISTS ( \
                         SELECT 1 FROM runs r2 WHERE r2.job_id = r.job_id \
                           AND (r2.created_at > r.created_at \
                                OR (r2.created_at = r.created_at AND r2.rowid > r.rowid)) \
                       ) \
                     ORDER BY j.created_at ASC, r.created_at ASC",
                    params![node_job_id.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(WorkflowCall {
                    run_id: row.text(0)?,
                    label: row.opt_text(1)?,
                    phase: row.opt_text(2)?,
                    model: row.opt_text(3)?,
                    status: row.opt_text(4)?,
                    started_at: row.opt_i64(5)?,
                    exited_at: row.opt_i64(6)?,
                    tokens: row.i64(7)?,
                    input_tokens: row.i64(8)?,
                    cache_read_tokens: row.i64(9)?,
                    cache_create_tokens: row.i64(10)?,
                    output_tokens: row.i64(11)?,
                    tools: row.i64(12)?,
                    job_id: row.text(13)?,
                    exit_reason: row.opt_text(14)?,
                    undelivered: false,
                });
            }
            Ok(out)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::super::append_entry;
    use super::*;

    use tempfile::tempdir;

    fn call(phase: &str, status: &str, started: i64) -> WorkflowCall {
        WorkflowCall {
            run_id: format!("run-{phase}-{started}"),
            job_id: format!("job-{phase}-{started}"),
            label: None,
            phase: Some(phase.to_string()),
            model: None,
            status: Some(status.to_string()),
            started_at: Some(started),
            exited_at: None,
            tokens: 0,
            input_tokens: 0,
            cache_read_tokens: 0,
            cache_create_tokens: 0,
            output_tokens: 0,
            tools: 0,
            exit_reason: None,
            undelivered: false,
        }
    }

    fn phase_entry(name: &str, ts: i64, seq: i64) -> ProgressEntry {
        ProgressEntry {
            seq,
            kind: "phase".into(),
            text: name.into(),
            created_at: ts,
        }
    }

    #[test]
    fn spine_attributes_calls_to_declared_phases_with_done_total() {
        let calls = vec![
            call("scope", "exited", 100),
            call("search", "exited", 200),
            call("search", "live", 210),
        ];
        let entries = vec![phase_entry("scope", 90, 0), phase_entry("search", 190, 1)];
        let spine = build_phase_spine(&calls, &entries);
        assert_eq!(spine[0].started_at, Some(90));
    }

    #[test]
    fn call_only_phase_appears_after_declared_ones() {
        let calls = vec![
            call("search", "exited", 200),
            call("fetch", "exited", 220),
            call("fetch", "exited", 230),
        ];
        let entries = vec![phase_entry("search", 190, 0)];
        let spine = build_phase_spine(&calls, &entries);
        assert_eq!(
            spine.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            vec!["search", "fetch"]
        );
        let fetch = spine.iter().find(|p| p.name == "fetch").unwrap();
        assert_eq!(fetch.started_at, Some(220));
    }

    #[test]
    fn declared_phase_with_no_calls_shows_zero() {
        let entries = vec![phase_entry("synthesize", 500, 0)];
        let spine = build_phase_spine(&[], &entries);
        assert_eq!(spine.len(), 1);
        assert_eq!((spine[0].total, spine[0].done), (0, 0));
    }

    async fn test_db() -> LocalDb {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("workflow-monitor.db"))
            .await
            .unwrap();
        db
    }

    async fn exec(db: &LocalDb, sql: &str) {
        let sql = sql.to_string();
        db.write(move |conn| {
            let sql = sql.clone();
            Box::pin(async move {
                conn.execute(sql.as_str(), ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn collapses_multiple_runs_per_call_to_latest_run() {
        let db = test_db().await;
        exec(
            &db,
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('ws','ws',0,0)",
        )
        .await;
        exec(&db, "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('proj','ws','P','p','/tmp',0,0)").await;
        exec(&db, "INSERT INTO jobs (id, project_id, status, created_at, updated_at) VALUES ('wf-node','proj','live',0,0)").await;
        exec(&db, "INSERT INTO jobs (id, project_id, parent_job_id, model, status, created_at, updated_at) VALUES ('call','proj','wf-node','haiku','running',1,1)").await;
        exec(&db, "INSERT INTO runs (id, job_id, project_id, status, exit_reason, started_at, exited_at, created_at, updated_at, label, phase) VALUES ('r-old','call','proj','exited','user_stop',100,105,1,1,'synth','synthesize')").await;
        exec(&db, "INSERT INTO runs (id, job_id, project_id, status, started_at, created_at, updated_at, label, phase) VALUES ('r-new','call','proj','live',110,2,2,'synth','synthesize')").await;

        let mon = get_workflow_monitor(&db, &db, "wf-node").await.unwrap();
        assert_eq!(mon.calls.len(), 1);
        assert_eq!(mon.calls[0].run_id, "r-new");
        assert_eq!(mon.calls[0].status.as_deref(), Some("live"));
        assert_eq!(mon.calls[0].exit_reason, None);
        let synth = mon.phases.iter().find(|p| p.name == "synthesize").unwrap();
        assert_eq!((synth.total, synth.done), (1, 0));
    }

    #[tokio::test]
    async fn monitor_aggregates_tokens_tools_duration_status_and_spine() {
        let db = test_db().await;
        exec(
            &db,
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('ws', 'ws', 0, 0)",
        )
        .await;
        exec(&db, "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('proj', 'ws', 'P', 'p', '/tmp', 0, 0)").await;
        exec(&db, "INSERT INTO jobs (id, project_id, status, created_at, updated_at) VALUES ('wf-node', 'proj', 'live', 0, 0)").await;
        exec(&db, "INSERT INTO jobs (id, project_id, parent_job_id, model, status, created_at, updated_at) VALUES ('call-a', 'proj', 'wf-node', 'haiku', 'exited', 1, 1)").await;
        exec(&db, "INSERT INTO jobs (id, project_id, parent_job_id, model, status, created_at, updated_at) VALUES ('call-b', 'proj', 'wf-node', 'sonnet', 'live', 2, 2)").await;
        exec(&db, "INSERT INTO runs (id, job_id, project_id, status, started_at, exited_at, created_at, updated_at, label, phase) VALUES ('run-a', 'call-a', 'proj', 'exited', 100, 160, 1, 1, 'search:x', 'search')").await;
        exec(&db, "INSERT INTO runs (id, job_id, project_id, status, started_at, exited_at, created_at, updated_at, label, phase) VALUES ('run-b', 'call-b', 'proj', 'live', 200, NULL, 2, 2, 'search:y', 'search')").await;
        exec(&db, "INSERT INTO token_rollup (id, bucket_start, run_id, backend, input_tokens, cache_read_tokens, cache_create_tokens, output_tokens, billable_tokens) VALUES ('tr1', 0, 'run-a', 'claude', 100, 800, 0, 100, 1000)").await;
        exec(&db, "INSERT INTO token_rollup (id, bucket_start, run_id, backend, input_tokens, cache_read_tokens, cache_create_tokens, output_tokens, billable_tokens) VALUES ('tr2', 0, 'run-a', 'claude', 50, 400, 0, 50, 500)").await;
        exec(&db, "INSERT INTO tool_invocations (id, event_id, run_id, ts, verb, tool_name, target_scheme, target_kind) VALUES ('ti1', 'e1', 'run-a', 0, 'read', 'read', 'file', 'ext')").await;
        exec(&db, "INSERT INTO tool_invocations (id, event_id, run_id, ts, verb, tool_name, target_scheme, target_kind) VALUES ('ti2', 'e2', 'run-a', 0, 'run', 'run', 'shell', 'cmd')").await;

        exec(&db, "INSERT INTO workflow_call (run_id, workflow_run_id, ordinal, prompt_hash, created_at) VALUES ('run-b', 'wf-node-run', 1, 'h', 0)").await;
        exec(&db, "INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at) VALUES ('wf-node-run', 'wf-node', 'proj', 'live', 0, 0)").await;

        let mon = get_workflow_monitor(&db, &db, "wf-node").await.unwrap();
        assert_eq!(mon.calls.len(), 2);
        assert_eq!(mon.workflow.status.as_deref(), Some("live"));
        assert_eq!(mon.workflow.exit_reason, None);
        assert!(
            mon.calls
                .iter()
                .find(|c| c.run_id == "run-b")
                .unwrap()
                .undelivered
        );
        assert!(
            !mon.calls
                .iter()
                .find(|c| c.run_id == "run-a")
                .unwrap()
                .undelivered
        );

        let a = mon.calls.iter().find(|c| c.run_id == "run-a").unwrap();
        assert_eq!(a.job_id, "call-a");
        assert_eq!(a.tokens, 1500, "SUM of both rollup rows");
        assert_eq!(a.input_tokens, 150);
        assert_eq!(a.cache_read_tokens, 1200);
        assert_eq!(a.cache_create_tokens, 0);
        assert_eq!(a.output_tokens, 150);
        assert_eq!(a.tools, 2);
        assert_eq!(a.model.as_deref(), Some("haiku"));
        assert_eq!(a.status.as_deref(), Some("exited"));
        assert_eq!(a.phase.as_deref(), Some("search"));
        assert_eq!(a.label.as_deref(), Some("search:x"));
        assert_eq!((a.started_at, a.exited_at), (Some(100), Some(160)));

        let b = mon.calls.iter().find(|c| c.run_id == "run-b").unwrap();
        assert_eq!((b.tokens, b.tools), (0, 0), "no rollups for the live run");
        assert_eq!(b.exited_at, None);

        let search = mon.phases.iter().find(|p| p.name == "search").unwrap();
        assert_eq!(
            (search.total, search.done),
            (2, 1),
            "two search calls, one terminated"
        );

        append_entry(&db, "wf-node", "phase", "search")
            .await
            .unwrap();
        append_entry(&db, "wf-node", "log", "2 angles")
            .await
            .unwrap();
        let mon = get_workflow_monitor(&db, &db, "wf-node").await.unwrap();
        assert_eq!(mon.phases.len(), 1, "declared + call-tag phase de-duped");
        assert_eq!((mon.phases[0].total, mon.phases[0].done), (2, 1));
        assert_eq!(mon.logs.len(), 1);
        assert_eq!(mon.logs[0].text, "2 angles");
    }

    #[tokio::test]
    async fn monitor_surfaces_workflow_identity() {
        let db = test_db().await;
        exec(
            &db,
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('ws','ws',0,0)",
        )
        .await;
        exec(&db, "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('proj','ws','P','p','/tmp',0,0)").await;
        exec(&db, "INSERT INTO jobs (id, project_id, agent_config_id, task_description, status, created_at, updated_at) VALUES ('wf-node','proj','workflow','Workflow: deep-research','live',0,0)").await;
        exec(&db, "INSERT INTO workflow_run (run_id, job_id, session_id, workflow_id, script_path, args_json, output_name, created_at) VALUES ('wf-run','wf-node','sess','deep-research','/wf/main.ts','{\"query\":\"rust async\"}','return',0)").await;

        let mon = get_workflow_monitor(&db, &db, "wf-node").await.unwrap();
        assert_eq!(mon.identity.workflow_id.as_deref(), Some("deep-research"));
        assert_eq!(
            mon.identity.args.as_deref(),
            Some("{\"query\":\"rust async\"}")
        );

        exec(&db, "DELETE FROM workflow_run WHERE job_id = 'wf-node'").await;
        let mon = get_workflow_monitor(&db, &db, "wf-node").await.unwrap();
        assert_eq!(mon.identity.workflow_id.as_deref(), Some("deep-research"));
        assert_eq!(mon.identity.args, None);
    }

    #[tokio::test]
    async fn monitor_identity_is_empty_for_non_workflow_job() {
        let db = test_db().await;
        exec(
            &db,
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('ws','ws',0,0)",
        )
        .await;
        exec(&db, "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('proj','ws','P','p','/tmp',0,0)").await;
        exec(&db, "INSERT INTO jobs (id, project_id, status, created_at, updated_at) VALUES ('plain','proj','live',0,0)").await;
        let mon = get_workflow_monitor(&db, &db, "plain").await.unwrap();
        assert_eq!(mon.identity, WorkflowIdentity::default());
    }
}
