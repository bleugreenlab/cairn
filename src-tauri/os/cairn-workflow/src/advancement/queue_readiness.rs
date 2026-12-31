use super::readiness::{
    edge_views, head_cut_jobs_conn, node_map, node_view, supply_held_jobs_conn, LoadedNodeFacts,
    NodeReadiness,
};
use super::recompute::terminal_issues_conn;
use super::*;
use crate::snapshot_migrate::{load_with_edits, AgentEdit};
use cairn_db::sql::each_listed_row;
use cairn_db::storage::TrackedConnection;
use cairn_workflow_core::readiness::{node_requirements, Readiness, Requirement};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwedWork {
    Job,
    Action,
}

struct Candidate {
    id: String,
    node: Option<String>,
    issue: Option<String>,
}

#[derive(Default)]
struct ActionRuns {
    active: bool,
    dispatched: HashSet<String>,
    complete: HashSet<String>,
}

struct Graph {
    nodes: Vec<DbRecipeNode>,
    edges: Vec<DbRecipeEdge>,
}

impl Graph {
    fn undispatched_actions<'a>(
        &'a self,
        runs: &'a ActionRuns,
    ) -> impl Iterator<Item = &'a str> + 'a {
        self.nodes
            .iter()
            .filter(|node| matches!(node.node_type.as_str(), "action" | "pr"))
            .map(|node| node.id.as_str())
            .filter(|id| !runs.dispatched.contains(*id))
    }
}

#[derive(PartialEq, Eq, Hash)]
struct NeededOutput {
    execution: String,
    node: String,
    name: String,
}

#[derive(Default)]
struct Needs {
    jobs: HashSet<String>,
    submitted: HashSet<NeededOutput>,
    confirmed: HashSet<NeededOutput>,
    conditions: HashSet<String>,
    ports: HashSet<String>,
}

impl Needs {
    fn note(&mut self, execution: &str, graph: &Graph, target: &str) {
        let nodes = node_map(&graph.nodes);
        let edges = edge_views(&graph.edges);
        let Readiness::Requires(requirements) =
            node_requirements(target, &edges, |id| node_view(&nodes, id))
        else {
            return;
        };
        let output = |node: &str, name: String| NeededOutput {
            execution: execution.to_string(),
            node: node.to_string(),
            name,
        };
        for requirement in requirements {
            match requirement {
                Requirement::ActionComplete { .. } => {}
                Requirement::ConditionRouted { .. } => {
                    self.conditions.insert(execution.to_string());
                }
                Requirement::PrPortFired { .. } => {
                    self.ports.insert(execution.to_string());
                }
                Requirement::JobComplete { .. } => {
                    self.jobs.insert(execution.to_string());
                }
                Requirement::PublicationConfirmed { source, input } => {
                    self.jobs.insert(execution.to_string());
                    self.confirmed.insert(output(source, input));
                }
                Requirement::ArtifactSubmitted { producer, name } => {
                    self.jobs.insert(execution.to_string());
                    self.submitted.insert(output(producer, name));
                }
            }
        }
    }
}

pub async fn owed_work_conn(
    conn: &TrackedConnection,
    execution_ids: &[String],
) -> DbResult<HashMap<String, OwedWork>> {
    let candidates = launchable_candidates(conn, execution_ids).await?;
    let mut runs = action_runs(conn, execution_ids).await?;
    let graphed: Vec<String> = execution_ids
        .iter()
        .filter(
            |id| match candidates.get(*id).and_then(|jobs| jobs.first()) {
                Some(first) => first.node.is_some(),
                None => !runs.get(*id).is_some_and(|runs| runs.active),
            },
        )
        .cloned()
        .collect();
    let mut graphs = graphs(conn, &graphed).await?;

    let no_runs = ActionRuns::default();
    let mut needs = Needs::default();
    for (id, graph) in &graphs {
        let Ok(graph) = graph else { continue };
        for node in candidates
            .get(id)
            .into_iter()
            .flatten()
            .filter_map(|job| job.node.as_deref())
        {
            needs.note(id, graph, node);
        }
        for node in graph.undispatched_actions(runs.get(id).unwrap_or(&no_runs)) {
            needs.note(id, graph, node);
        }
    }
    let mut facts = node_facts(conn, needs).await?;

    let mut owed = HashMap::new();
    for id in execution_ids {
        let runs = runs.remove(id).unwrap_or_default();
        let mut facts = facts.remove(id).unwrap_or_default();
        facts.complete_actions.clone_from(&runs.complete);
        let readiness = NodeReadiness::loaded(conn, id, &facts);
        let mut graph = graphs.remove(id);
        let mut job_ready = false;
        for job in candidates.get(id).into_iter().flatten() {
            job_ready = match &job.node {
                None => true,
                Some(node) => {
                    let loaded = graph.take().transpose()?;
                    let ready = match &loaded {
                        Some(graph) => {
                            readiness
                                .is_ready(node, &graph.edges, &node_map(&graph.nodes))
                                .await?
                        }
                        None => false,
                    };
                    graph = loaded.map(Ok);
                    ready
                }
            };
            if job_ready {
                break;
            }
        }
        if job_ready {
            owed.insert(id.clone(), OwedWork::Job);
            continue;
        }
        let mut action_owed = runs.active;
        if !action_owed {
            if let Some(graph) = graph.transpose()? {
                let nodes = node_map(&graph.nodes);
                for node in graph.undispatched_actions(&runs) {
                    if readiness.is_ready(node, &graph.edges, &nodes).await? {
                        action_owed = true;
                        break;
                    }
                }
            }
        }
        if action_owed {
            owed.insert(id.clone(), OwedWork::Action);
        }
    }
    Ok(owed)
}

// WHY: testing `snapshot IS NOT NULL` here would read every candidate's whole snapshot, which
// `graphs` reads anyway; a node with no snapshot is never ready.
fn candidates_sql(list: &str) -> String {
    format!(
        "SELECT j.execution_id, j.id, j.recipe_node_id, j.issue_id FROM jobs j
          WHERE j.execution_id IN ({list}) AND +j.status = 'pending' AND j.hold_standing = 'none'
            AND j.open_questions = 0 AND j.open_permissions = 0"
    )
}

async fn launchable_candidates(
    conn: &TrackedConnection,
    execution_ids: &[String],
) -> DbResult<HashMap<String, Vec<Candidate>>> {
    let mut candidates = Vec::new();
    each_listed_row(conn, execution_ids, candidates_sql, |row| {
        candidates.push((
            row.text(0)?,
            Candidate {
                id: row.text(1)?,
                node: row.opt_text(2)?,
                issue: row.opt_text(3)?,
            },
        ));
        Ok(())
    })
    .await?;
    let ids = |candidates: &[(String, Candidate)]| -> Vec<String> {
        candidates.iter().map(|(_, job)| job.id.clone()).collect()
    };
    let held = supply_held_jobs_conn(conn, &ids(&candidates)).await?;
    candidates.retain(|(_, job)| !held.contains(&job.id));
    let cut = head_cut_jobs_conn(conn, &ids(&candidates)).await?;
    candidates.retain(|(_, job)| !cut.contains(&job.id));
    let issues: HashSet<String> = candidates
        .iter()
        .filter_map(|(_, job)| job.issue.clone())
        .collect();
    let terminal = terminal_issues_conn(conn, &Vec::from_iter(issues)).await?;
    candidates.retain(|(_, job)| {
        !job.issue
            .as_ref()
            .is_some_and(|issue| terminal.contains(issue))
    });
    let mut grouped = HashMap::<String, Vec<Candidate>>::new();
    for (execution, job) in candidates {
        grouped.entry(execution).or_default().push(job);
    }
    Ok(grouped)
}

fn action_runs_sql(list: &str) -> String {
    format!(
        "SELECT execution_id, recipe_node_id, status FROM action_runs WHERE execution_id IN ({list})"
    )
}

async fn action_runs(
    conn: &TrackedConnection,
    execution_ids: &[String],
) -> DbResult<HashMap<String, ActionRuns>> {
    let mut runs = HashMap::<String, ActionRuns>::new();
    each_listed_row(conn, execution_ids, action_runs_sql, |row| {
        let (node, status) = (row.text(1)?, row.text(2)?);
        let runs = runs.entry(row.text(0)?).or_default();
        runs.active |= matches!(status.as_str(), "pending" | "running");
        if status == "complete" {
            runs.complete.insert(node.clone());
        }
        runs.dispatched.insert(node);
        Ok(())
    })
    .await?;
    Ok(runs)
}

fn snapshots_sql(list: &str) -> String {
    format!("SELECT id, snapshot FROM executions WHERE id IN ({list}) AND snapshot IS NOT NULL")
}

fn agent_edits_sql(list: &str) -> String {
    format!(
        "SELECT execution_id, agent_id, changed FROM execution_agent_edits
          WHERE execution_id IN ({list})"
    )
}

async fn graphs(
    conn: &TrackedConnection,
    execution_ids: &[String],
) -> DbResult<HashMap<String, DbResult<Graph>>> {
    let mut edits = HashMap::<String, Vec<AgentEdit>>::new();
    each_listed_row(conn, execution_ids, agent_edits_sql, |row| {
        edits.entry(row.text(0)?).or_default().push(AgentEdit {
            agent_id: row.text(1)?,
            changed: row.text(2)?,
        });
        Ok(())
    })
    .await?;
    let mut graphs = HashMap::new();
    each_listed_row(conn, execution_ids, snapshots_sql, |row| {
        let id = row.text(0)?;
        let edits = edits.remove(&id).unwrap_or_default();
        let graph = load_with_edits(&row.text(1)?, &edits).map(|snapshot| Graph {
            nodes: snapshot_nodes_to_db(&snapshot),
            edges: snapshot_edges_to_db(&snapshot),
        });
        graphs.insert(id, graph);
        Ok(())
    })
    .await?;
    Ok(graphs)
}

fn routed_ports_sql(list: &str) -> String {
    format!(
        "SELECT execution_id, recipe_node_id, result_port FROM condition_evaluations
          WHERE execution_id IN ({list}) AND outcome = 'routed'
          ORDER BY evaluated_at DESC, rowid DESC"
    )
}

fn fired_ports_sql(list: &str) -> String {
    format!(
        "SELECT execution_id, recipe_node_id, port FROM pr_node_port_fires
          WHERE execution_id IN ({list})"
    )
}

const OUTPUTS_CHUNK: usize = cairn_db::sql::IN_LIST_CHUNK / 2;

// WHY: each needed output is probed on its own and stops at the first hit. Whether one exists is a
// seek on its exact key; only a confirmation walks the job's index entries, so the two stay apart.
const SUBMITTED: &str = "SELECT 1 FROM artifacts a INDEXED BY idx_artifacts_output_job_version
    WHERE a.output_name = n.output_name AND a.job_id = n.job_id";
const CONFIRMED: &str = "SELECT 1 FROM artifacts a INDEXED BY idx_artifacts_job_review
    WHERE a.job_id = n.job_id AND a.output_name = n.output_name AND a.confirmed = 1";

fn outputs_sql(probe: &str, needed: usize) -> String {
    format!(
        "WITH needed(job_id, output_name) AS (VALUES {})
         SELECT n.job_id, n.output_name FROM needed n WHERE EXISTS ({probe})",
        vec!["(?, ?)"; needed].join(", ")
    )
}

async fn matching_outputs(
    conn: &TrackedConnection,
    probe: &str,
    needed: &[(String, String)],
) -> DbResult<HashSet<(String, String)>> {
    use cairn_db::turso::Value;
    let mut outputs = HashSet::new();
    for chunk in needed.chunks(OUTPUTS_CHUNK) {
        let filled = cairn_db::sql::filled_list(chunk);
        let params: Vec<Value> = filled
            .iter()
            .flat_map(|(job, name)| [Value::Text(job.clone()), Value::Text(name.clone())])
            .collect();
        let mut rows = conn
            .query(&outputs_sql(probe, filled.len()), params)
            .await?;
        while let Some(row) = rows.next().await? {
            outputs.insert((row.text(0)?, row.text(1)?));
        }
    }
    Ok(outputs)
}

async fn node_facts(
    conn: &TrackedConnection,
    needs: Needs,
) -> DbResult<HashMap<String, LoadedNodeFacts>> {
    let mut facts = HashMap::<String, LoadedNodeFacts>::new();
    for (execution, jobs) in
        crate::db_records::load_live_node_jobs_of(conn, &Vec::from_iter(needs.jobs)).await?
    {
        facts.entry(execution).or_default().jobs = jobs;
    }
    for (probe, needed) in [(SUBMITTED, needs.submitted), (CONFIRMED, needs.confirmed)] {
        let mut producers = HashMap::new();
        let mut pairs = Vec::new();
        for output in needed {
            let job = facts
                .get(&output.execution)
                .and_then(|facts| facts.jobs.get(&output.node));
            if let Some(job) = job {
                pairs.push((job.id.clone(), output.name));
                producers.insert(job.id.clone(), output.execution);
            }
        }
        for output in matching_outputs(conn, probe, &pairs).await? {
            if let Some(facts) = producers.get(&output.0).and_then(|id| facts.get_mut(id)) {
                if probe == SUBMITTED {
                    facts.submitted.insert(output);
                } else {
                    facts.confirmed.insert(output);
                }
            }
        }
    }
    each_listed_row(
        conn,
        &Vec::from_iter(needs.conditions),
        routed_ports_sql,
        |row| {
            let port = row.text(2)?;
            let routed = &mut facts.entry(row.text(0)?).or_default().routed_ports;
            routed.entry(row.text(1)?).or_insert(port);
            Ok(())
        },
    )
    .await?;
    each_listed_row(conn, &Vec::from_iter(needs.ports), fired_ports_sql, |row| {
        let fired = &mut facts.entry(row.text(0)?).or_default().fired_ports;
        fired.insert((row.text(1)?, row.text(2)?));
        Ok(())
    })
    .await?;
    Ok(facts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn every_set_read_seeks_its_ids() {
        let db = cairn_db::storage::migrated_test_db("queue-readiness-plans").await;
        for (alias, sql) in [
            ("j", candidates_sql as fn(&str) -> String),
            ("action_runs", action_runs_sql),
            ("executions", snapshots_sql),
            ("execution_agent_edits", agent_edits_sql),
            ("condition_evaluations", routed_ports_sql),
            ("pr_node_port_fires", fired_ports_sql),
        ] {
            for count in [1, 60, cairn_db::sql::IN_LIST_CHUNK] {
                let ids: Vec<String> = (0..count).map(|n| format!("id-{n}")).collect();
                let (list, params) = cairn_db::sql::text_in_list(&ids);
                let plan = cairn_db::storage::query_plan(&db, &sql(&list), params).await;
                assert!(!plan.contains("SCAN"), "{alias} with {count} ids:\n{plan}");
                assert!(
                    !plan.contains("status=?"),
                    "{alias} with {count} ids seeks by status:\n{plan}"
                );
            }
        }
        for (probe, seek, other) in [
            (
                SUBMITTED,
                "SEARCH a USING COVERING INDEX idx_artifacts_output_job_version (output_name=? AND job_id=?",
                "idx_artifacts_job_review",
            ),
            (
                CONFIRMED,
                "SEARCH a USING COVERING INDEX idx_artifacts_job_review (job_id=?",
                "idx_artifacts_output_job_version",
            ),
        ] {
            let binds = vec![cairn_db::turso::Value::Text("x".into()); 4];
            let plan = cairn_db::storage::query_plan(&db, &outputs_sql(probe, 2), binds).await;
            assert!(plan.contains(seek), "no `{seek}` in:\n{plan}");
            assert!(!plan.contains(other), "{plan}");
        }
    }

    #[tokio::test]
    async fn needed_outputs_match_the_same_however_long_their_history() {
        let db = cairn_db::storage::migrated_test_db("queue-readiness-outputs").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at)
               VALUES('j1','p','idle',1,1), ('j2','p','idle',1,1);",
        )
        .await
        .unwrap();
        let needed: Vec<(String, String)> = [
            ("j1", "plan"),
            ("j1", "draft"),
            ("j2", "plan"),
            ("j2", "other"),
        ]
        .map(|(job, name)| (job.into(), name.into()))
        .to_vec();
        for versions in [1, 40] {
            for version in 1..=versions {
                for (job, name, confirmed) in [
                    ("j1", "plan", i64::from(version == 1)),
                    ("j1", "draft", 0),
                    ("j1", "unrelated", 1),
                    ("j2", "other", 0),
                ] {
                    db.execute(
                        "INSERT OR IGNORE INTO artifacts(id,job_id,artifact_type,data,version,output_name,confirmed,created_at,updated_at)
                           VALUES(?1,?2,'custom','{}',?3,?4,?5,1,1)",
                        params![format!("{job}-{name}-{version}"), job, version, name, confirmed],
                    )
                    .await
                    .unwrap();
                }
            }
            for (probe, expected) in [
                (
                    SUBMITTED,
                    vec![("j1", "plan"), ("j1", "draft"), ("j2", "other")],
                ),
                (CONFIRMED, vec![("j1", "plan")]),
            ] {
                let asked = needed.clone();
                let found = db
                    .read(move |conn| {
                        let asked = asked.clone();
                        Box::pin(async move { matching_outputs(conn, probe, &asked).await })
                    })
                    .await
                    .unwrap();
                let expected: HashSet<(String, String)> = expected
                    .into_iter()
                    .map(|(job, name)| (job.to_string(), name.to_string()))
                    .collect();
                assert_eq!(found, expected, "{versions} versions");
            }
        }
    }

    #[tokio::test]
    async fn a_submission_never_asks_for_confirmation_nor_a_publication_for_submission() {
        let db = cairn_db::storage::migrated_test_db("queue-readiness-needs").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at) VALUES('e','r','p','running',1);
             INSERT INTO jobs(id,project_id,execution_id,recipe_node_id,status,created_at,updated_at)
               VALUES('j','p','e','n','idle',1,1);
             INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,confirmed,created_at,updated_at)
               VALUES('a','j','custom','{}',1,'plan',1,1,1);",
        )
        .await
        .unwrap();
        for publication in [false, true] {
            let before = db.read_statement_count();
            let facts = db
                .read(move |conn| {
                    Box::pin(async move {
                        let output = HashSet::from([NeededOutput {
                            execution: "e".into(),
                            node: "n".into(),
                            name: "plan".into(),
                        }]);
                        let mut needs = Needs {
                            jobs: HashSet::from(["e".to_string()]),
                            ..Needs::default()
                        };
                        if publication {
                            needs.confirmed = output;
                        } else {
                            needs.submitted = output;
                        }
                        let facts = node_facts(conn, needs).await?.remove("e").unwrap();
                        Ok((facts.submitted.len(), facts.confirmed.len()))
                    })
                })
                .await
                .unwrap();
            let expected = if publication { (0, 1) } else { (1, 0) };
            assert_eq!(facts, expected);
            assert_eq!(
                db.read_statement_count() - before,
                2,
                "the job read and the one probe it needs"
            );
        }
    }
}
