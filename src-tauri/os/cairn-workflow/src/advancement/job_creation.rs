use super::*;

/// Stale launch and snapshot-edit callbacks must not mint work after a fence.
async fn execution_is_fenced_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM executions WHERE id = ?1 AND lifecycle IN ('superseded', 'withdrawn')",
            (execution_id,),
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

/// A project's row as job creation reads it, inside the creating transaction.
#[derive(Debug, Clone, Copy)]
pub struct ProjectDefaultBranchRow<'a> {
    pub project_id: &'a str,
    pub project_key: &'a str,
    /// The registered checkout, blank when none is registered on this machine.
    pub checkout: &'a str,
    /// The stored `projects.config_source`, unparsed: the host owns its meaning.
    pub config_source: &'a str,
    pub stored_default_branch: Option<&'a str>,
}

/// The host's resolution of a project's effective default branch through the
/// configuration source its row selects: the checkout's live `.cairn/` for an
/// InTree project, the config store's current HEAD for a Workspace one, either
/// declaration winning over the stored column. The engine cannot select a
/// source itself (the Workspace store lives in the host), so every job-creation
/// entry point is handed this explicitly.
#[async_trait::async_trait]
pub trait ProjectDefaultBranches: Send + Sync {
    async fn effective_default_branch(
        &self,
        project: ProjectDefaultBranchRow<'_>,
    ) -> Result<String, String>;
}

pub fn create_jobs_for_new_nodes(
    db: Arc<LocalDb>,
    defaults: Arc<dyn ProjectDefaultBranches>,
    execution_id: &str,
    new_node_ids: &HashSet<String>,
    snapshot: &ExecutionSnapshot,
) -> Result<Vec<Job>, String> {
    let execution_id = execution_id.to_string();
    let new_node_ids = new_node_ids.clone();
    let snapshot = snapshot.clone();
    run_advancement_db(async move {
        db.write(|conn| {
            let defaults = defaults.clone();
            let execution_id = execution_id.clone();
            let new_node_ids = new_node_ids.clone();
            let snapshot = snapshot.clone();
            Box::pin(async move {
                create_jobs_for_new_nodes_conn(
                    conn,
                    &*defaults,
                    &execution_id,
                    &new_node_ids,
                    &snapshot,
                )
                .await
            })
        })
        .await
        .map_err(|e| format!("Failed to create jobs for new nodes: {e}"))
    })
}

pub fn create_jobs_for_execution(
    db: Arc<LocalDb>,
    defaults: Arc<dyn ProjectDefaultBranches>,
    execution_id: &str,
) -> Result<Vec<Job>, String> {
    let execution_id = execution_id.to_string();
    run_advancement_db(async move {
        db.write(|conn| {
            let defaults = defaults.clone();
            let execution_id = execution_id.clone();
            Box::pin(async move {
                create_jobs_for_execution_conn(conn, &*defaults, &execution_id).await
            })
        })
        .await
        .map_err(|e| format!("Failed to create jobs for execution: {e}"))
    })
}

/// Mint one job per node of the execution's frozen recipe, inside the caller's
/// transaction.
///
/// Releasing a held execution needs this at connection level: the guarded
/// `released_at` update and the jobs it licenses must commit together, because
/// an execution with `released_at` set and no jobs is exactly what the status
/// projection reads as `complete`.
pub async fn create_jobs_for_execution_conn(
    conn: &cairn_db::storage::TrackedConnection,
    defaults: &dyn ProjectDefaultBranches,
    execution_id: &str,
) -> DbResult<Vec<Job>> {
    if execution_is_fenced_conn(conn, execution_id).await? {
        return Ok(Vec::new());
    }
    let snapshot = load_execution_snapshot_conn(conn, execution_id).await?;
    let node_ids: HashSet<String> = snapshot
        .recipe
        .nodes
        .iter()
        .map(|node| node.id.clone())
        .collect();
    create_jobs_for_new_nodes_conn(conn, defaults, execution_id, &node_ids, &snapshot).await
}

pub async fn create_jobs_for_new_nodes_conn(
    conn: &cairn_db::storage::TrackedConnection,
    defaults: &dyn ProjectDefaultBranches,
    execution_id: &str,
    new_node_ids: &HashSet<String>,
    snapshot: &ExecutionSnapshot,
) -> DbResult<Vec<Job>> {
    if execution_is_fenced_conn(conn, execution_id).await? {
        return Ok(Vec::new());
    }
    let issue_id = snapshot.trigger_context.issue_id.as_deref().unwrap_or("");
    let project_id = &snapshot.trigger_context.project_id;
    let db_nodes = snapshot_nodes_to_db(snapshot);
    let db_edges = snapshot_edges_to_db(snapshot);
    let node_map: HashMap<String, &DbRecipeNode> = db_nodes
        .iter()
        .map(|node| (node.id.clone(), node))
        .collect();

    let mut reverse_control_edges: HashMap<String, Vec<String>> = HashMap::new();
    for edge in &db_edges {
        if edge.edge_type == "control" {
            reverse_control_edges
                .entry(edge.target_node_id.clone())
                .or_default()
                .push(edge.source_node_id.clone());
        }
    }

    let mut existing_rows = conn
        .query(
            "SELECT recipe_node_id, id
             FROM jobs
             WHERE execution_id = ?1",
            (execution_id,),
        )
        .await?;
    let mut node_to_job: HashMap<String, String> = HashMap::new();
    while let Some(row) = existing_rows.next().await? {
        if let Some(node_id) = row.opt_text(0)? {
            node_to_job.insert(node_id, row.text(1)?);
        }
    }

    let node_ids: Vec<String> = crate::dag::find_reachable_nodes(&db_nodes, &db_edges)
        .into_iter()
        .filter(|node_id| new_node_ids.contains(node_id))
        .collect();

    let now = chrono::Utc::now().timestamp() as i32;
    let mut created_jobs = Vec::new();
    for node_id in node_ids {
        let Some(node) = node_map.get(&node_id).copied() else {
            continue;
        };
        if node.node_type != "agent" {
            continue;
        }

        let agent_config_id = node
            .config
            .as_ref()
            .and_then(|config| serde_json::from_str::<serde_json::Value>(config).ok())
            .and_then(|value| {
                value
                    .get("agentConfigId")
                    .and_then(|id| id.as_str())
                    .map(ToOwned::to_owned)
            });

        let behavior = crate::step_behavior::resolve_node_behavior(node);
        let parent_job_id = if behavior.inherits_branch {
            find_parent_agent_job_id(&node_id, &reverse_control_edges, &node_map, &node_to_job)
        } else {
            None
        };

        let job = insert_job_for_node_conn(
            conn,
            defaults,
            execution_id,
            issue_id,
            project_id,
            node,
            agent_config_id.as_deref(),
            parent_job_id.as_deref(),
            now,
            snapshot,
        )
        .await?;

        node_to_job.insert(node_id, job.id.clone());
        created_jobs.push(job);
    }

    Ok(created_jobs)
}

fn find_parent_agent_job_id(
    node_id: &str,
    reverse_edges: &HashMap<String, Vec<String>>,
    node_map: &HashMap<String, &DbRecipeNode>,
    node_to_job: &HashMap<String, String>,
) -> Option<String> {
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();

    if let Some(parents) = reverse_edges.get(node_id) {
        queue.extend(parents.iter().cloned());
    }

    while let Some(parent_id) = queue.pop_front() {
        if !visited.insert(parent_id.clone()) {
            continue;
        }

        if let Some(parent_node) = node_map.get(&parent_id) {
            if parent_node.node_type == "agent" {
                return node_to_job.get(&parent_id).cloned();
            }
        }

        if let Some(grandparents) = reverse_edges.get(&parent_id) {
            queue.extend(grandparents.iter().cloned());
        }
    }

    None
}

#[allow(clippy::too_many_arguments)]
async fn insert_job_for_node_conn(
    conn: &cairn_db::storage::TrackedConnection,
    defaults: &dyn ProjectDefaultBranches,
    execution_id: &str,
    issue_id: &str,
    project_id: &str,
    node: &DbRecipeNode,
    agent_config_id: Option<&str>,
    parent_job_id: Option<&str>,
    now: i32,
    snapshot: &ExecutionSnapshot,
) -> DbResult<Job> {
    let job_id = ids::mint_child(execution_id);
    let model_str = agent_config_id
        .and_then(|id| snapshot.agents.get(id))
        .and_then(|agent| agent.selection.as_ref())
        .map(|selection| selection.model.to_string());
    let delegated_packet =
        crate::delegated_packets::find_by_node(conn, execution_id, &node.id).await?;
    let delegated_packet = delegated_packet.as_ref();
    let requested_forked_session = delegated_packet
        .map(|packet| packet.session.mode == DelegatedSessionMode::Fork)
        .unwrap_or(false);
    // The session a fork-mode task forks: its parent's current one.
    let parent_session = match delegated_packet.filter(|_| requested_forked_session) {
        Some(packet) => {
            let mut rows = conn
                .query(
                    "SELECT s.id, s.backend FROM jobs j
                     JOIN sessions s ON s.id = j.current_session_id
                     WHERE j.id = ?1",
                    (packet.parent_job_id.as_str(),),
                )
                .await?;
            rows.next()
                .await?
                .map(|row| Ok::<_, DbError>((row.text(0)?, row.text(1)?)))
                .transpose()?
        }
        None => None,
    };
    let child_backend = backend_for_job_session(snapshot, agent_config_id, model_str.as_deref());
    // An unpinned task has not chosen a model yet. It selects at its own
    // launch, and a forked session keeps that selection to the provider the
    // fork lives on (`select_job_model` in cairn-core), so the fork always
    // holds. Only a pin on another provider cannot continue the session.
    let create_forked_session = match (&parent_session, model_str.is_some()) {
        (Some((_, parent_backend)), true) => *parent_backend == child_backend,
        (Some(_), false) => true,
        (None, _) => false,
    };
    let session_id = (!create_forked_session).then(|| ids::mint_session_id().into_string());

    let uri_segment = if let Some(parent_job_id) = parent_job_id {
        let base = crate::node_segments::task_segment_base(
            Some(node.name.as_str()),
            Some(node.name.as_str()),
            agent_config_id,
        );
        crate::node_segments::allocate_child_task_segment(conn, parent_job_id, &base).await?
    } else if issue_id.is_empty() {
        let base = crate::node_segments::node_segment_base(
            Some(node.name.as_str()),
            None,
            Some(node.id.as_str()),
        );
        crate::node_segments::allocate_project_job_segment(conn, project_id, &base).await?
    } else {
        let base = crate::node_segments::node_segment_base(
            Some(node.name.as_str()),
            None,
            Some(node.id.as_str()),
        );
        crate::node_segments::allocate_top_level_segment(conn, issue_id, execution_id, &base)
            .await?
    };

    // A contribution's branch is measured against, and catches up by merge
    // from, upstream's followed default branch: the fork's own default equals
    // it only while automatic sync is on. A cut's branch starts at that
    // branch's tip and catches up by replay.
    let upstream_branch = match (&snapshot.contribution, &snapshot.cut) {
        (Some(contribution), _) => Some(contribution.base_ref.as_str()),
        (None, Some(cut)) => Some(cut.upstream_branch.as_str()),
        (None, None) => None,
    };
    let base_branch = match upstream_branch {
        Some(branch) => Some(
            cairn_common::upstream_base::UpstreamBase::for_branch(branch)
                .map_err(db_internal)?
                .declared(),
        ),
        None => base_branch_for_issue_job(conn, defaults, project_id, issue_id).await?,
    };

    // Which job this one is spawned beneath. A delegated node names its
    // delegating parent in its packet, and that is the only place it is known
    // here: the control-edge `parent_job_id` above is derived from THIS
    // execution's graph, and a thread session owns no node in it (delegation
    // books its packets in a synthetic execution), so it resolves to None and
    // the lineage is written later by `reparent_delegated_jobs`. Asking the
    // packet means the thread a task belongs to is on the row from birth rather
    // than a moment after it.
    let delegating_parent_job_id = delegated_packet
        .map(|packet| packet.parent_job_id.as_str())
        .or(parent_job_id);
    let thread_id = match delegating_parent_job_id {
        Some(parent) => cairn_db::lineage::inherited_thread_id_conn(conn, parent).await?,
        None => None,
    };

    // A merge-queue repair works on the checked-in branch itself: its
    // top-level agent takes that branch and the base its first job recorded,
    // which preparation reads as a restart, so the branch must still resolve
    // and is never minted again.
    let (adopted_branch, adopted_base) = match snapshot.adopted_branch.as_deref() {
        Some(branch)
            if node.node_type == "agent"
                && parent_job_id.is_none()
                && delegated_packet.is_none() =>
        {
            let mut rows = conn
                .query(
                    "SELECT base_commit FROM jobs
                      WHERE project_id = ?1 AND branch = ?2 AND base_commit IS NOT NULL
                      ORDER BY created_at, rowid LIMIT 1",
                    (project_id, branch),
                )
                .await?;
            let base = match rows.next().await? {
                Some(row) => Some(row.text(0)?),
                None => None,
            };
            (Some(branch.to_string()), base)
        }
        _ => (None, None),
    };
    conn.execute(
        "INSERT INTO jobs(
            id, execution_id, recipe_node_id, parent_job_id,
            branch, base_commit, current_session_id, resume_session_id,
            status, agent_config_id, issue_id, project_id, task_description,
            created_at, updated_at, completed_at, parent_tool_use_id, task_index,
            started_at, model, node_name, base_branch, current_turn_id, uri_segment,
            thread_id, delivery_lifecycle, submission_gate
         )
         VALUES(
            ?1, ?2, ?3, ?4,
            ?17, ?18, ?5, NULL,
            'pending', ?6, ?7, ?8, ?9,
            ?10, ?10, NULL, NULL, NULL,
            NULL, ?11, ?12, ?13, NULL, ?14,
            ?15, ?16, ?16
         )",
        params![
            job_id.as_str(),
            execution_id,
            node.id.as_str(),
            parent_job_id,
            session_id.as_deref(),
            agent_config_id,
            if issue_id.is_empty() {
                None
            } else {
                Some(issue_id)
            },
            project_id,
            Some(node.name.as_str()),
            now,
            model_str.as_deref(),
            Some(node.name.as_str()),
            base_branch.as_deref(),
            uri_segment.as_str(),
            thread_id.as_deref(),
            i64::from(crate::inputs::is_delivery_node(snapshot, &node.id)),
            adopted_branch.as_deref(),
            adopted_base.as_deref(),
        ],
    )
    .await?;

    if let (true, Some((source_session_id, _))) = (create_forked_session, &parent_session) {
        let (source_backend, source_sequence) =
            load_session_backend_sequence_conn(conn, source_session_id).await?;
        let forked_session_id = ids::mint_session_id().into_string();
        insert_session_conn(
            conn,
            &forked_session_id,
            Some(&job_id),
            &source_backend,
            Some(source_session_id),
            source_sequence + 1,
            now,
        )
        .await?;
        conn.execute(
            "UPDATE jobs SET current_session_id = ?1, updated_at = ?2 WHERE id = ?3",
            params![forked_session_id.as_str(), now, job_id.as_str()],
        )
        .await?;
    } else {
        let session_id = session_id.ok_or_else(|| db_internal("Missing generated session id"))?;
        insert_session_conn(
            conn,
            &session_id,
            Some(&job_id),
            &child_backend,
            None,
            1,
            now,
        )
        .await?;
    }

    let db_job = load_job_by_id_conn(conn, &job_id)
        .await?
        .ok_or_else(|| db_internal(format!("Failed to load created job: {job_id}")))?;
    Job::try_from(db_job).map_err(db_internal)
}

async fn base_branch_for_issue_job(
    conn: &cairn_db::storage::TrackedConnection,
    defaults: &dyn ProjectDefaultBranches,
    project_id: &str,
    issue_id: &str,
) -> DbResult<Option<String>> {
    if issue_id.is_empty() {
        return Ok(None);
    }

    match cairn_db::relations::resolve_parent_branch(conn, issue_id).await? {
        Some(branch) => Ok(Some(branch)),
        None => Ok(Some(
            default_branch_for_project(conn, defaults, project_id).await?,
        )),
    }
}

/// The project's effective default, so branch preparation and the UI share one
/// base coordinate. The row is read in this transaction (it may live in a team
/// replica) and the host resolves it through the source the row selects.
async fn default_branch_for_project(
    conn: &cairn_db::storage::TrackedConnection,
    defaults: &dyn ProjectDefaultBranches,
    project_id: &str,
) -> DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT key, repo_path, config_source, default_branch FROM projects WHERE id = ?1",
            (project_id,),
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| db_internal(format!("project {project_id} not found")))?;
    let (project_key, checkout, config_source, stored_default_branch) =
        (row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?);
    drop(rows);

    defaults
        .effective_default_branch(ProjectDefaultBranchRow {
            project_id,
            project_key: &project_key,
            checkout: &checkout,
            config_source: &config_source,
            stored_default_branch: stored_default_branch.as_deref(),
        })
        .await
        .map_err(|error| {
            db_internal(format!(
                "could not resolve the default branch of project {project_id}: {error}"
            ))
        })
}

/// The backend the job's first session is opened on — the provider that serves
/// the model written to `jobs.model` in the same INSERT, asked through the one
/// resolution the spawn uses, so the session row can never claim a provider the
/// process will not start.
fn backend_for_job_session(
    snapshot: &ExecutionSnapshot,
    agent_config_id: Option<&str>,
    model: Option<&str>,
) -> String {
    let agent = agent_config_id.and_then(|id| snapshot.agents.get(id));
    cairn_config::providers::effective_backend_name(
        agent.and_then(|agent| agent.selection.as_ref()),
        model,
    )
    .unwrap_or_else(|| "claude".to_string())
}

async fn load_session_backend_sequence_conn(
    conn: &cairn_db::storage::TrackedConnection,
    session_id: &str,
) -> DbResult<(String, i32)> {
    let mut rows = conn
        .query(
            "SELECT backend, sequence FROM sessions WHERE id = ?1",
            (session_id,),
        )
        .await?;
    rows.next()
        .await?
        .map(|row| Ok::<_, DbError>((row.text(0)?, row.i64(1)? as i32)))
        .transpose()?
        .ok_or_else(|| db_internal(format!("Session not found: {session_id}")))
}

async fn insert_session_conn(
    conn: &cairn_db::storage::TrackedConnection,
    session_id: &str,
    job_id: Option<&str>,
    backend: &str,
    parent_session_id: Option<&str>,
    sequence: i32,
    now: i32,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO sessions(
            id, job_id, chat_id, backend, status, parent_session_id, replaced_by_id,
            terminal_reason, sequence, created_at, closed_at, updated_at, backend_id
        )
        VALUES (?1, ?2, NULL, ?3, 'open', ?4, NULL, NULL, ?5, ?6, NULL, ?6, NULL)",
        params![
            session_id,
            job_id,
            backend,
            parent_session_id,
            sequence,
            now
        ],
    )
    .await?;
    Ok(())
}

/// Engine-test resolution. Every fixture project here selects its checkout, so
/// this reads InTree and refuses any other source rather than guess at it.
#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    struct InTreeDefaults;

    #[async_trait::async_trait]
    impl ProjectDefaultBranches for InTreeDefaults {
        async fn effective_default_branch(
            &self,
            project: ProjectDefaultBranchRow<'_>,
        ) -> Result<String, String> {
            if project.config_source != "in_tree" || project.checkout.trim().is_empty() {
                return Err(format!(
                    "test resolver reads only an in_tree checkout, not {project:?}"
                ));
            }
            let source = cairn_config::project_source::ProjectConfigSource::InTree {
                checkout: std::path::Path::new(project.checkout),
            };
            Ok(cairn_config::project_settings::effective_default_branch(
                Some(&source),
                project.stored_default_branch,
            ))
        }
    }

    pub(crate) fn in_tree_defaults() -> Arc<dyn ProjectDefaultBranches> {
        Arc::new(InTreeDefaults)
    }
}

#[cfg(test)]
mod tests {
    use super::testing::in_tree_defaults;
    use super::*;
    use crate::storage::LocalDb;

    async fn migrated_db() -> LocalDb {
        crate::storage::migrated_test_db("job-creation-test.db").await
    }

    #[tokio::test]
    async fn stale_creation_callbacks_cannot_materialize_fenced_work() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                for lifecycle in ["superseded", "withdrawn"] {
                    conn.execute(
                        "INSERT INTO executions(id, recipe_id, status, started_at, lifecycle)
                         VALUES (?1, 'r', ?1, 1, ?1)",
                        (lifecycle,),
                    )
                    .await?;
                    assert!(
                        create_jobs_for_execution_conn(conn, &*in_tree_defaults(), lifecycle)
                            .await?
                            .is_empty()
                    );
                }
                let mut rows = conn.query("SELECT COUNT(*) FROM jobs", ()).await?;
                assert_eq!(rows.next().await?.unwrap().i64(0)?, 0);
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    /// A `session: fork` task forks its parent's session whatever provider that
    /// session is on. An unpinned task has not chosen a model at creation; it
    /// selects at its own launch within the fork's provider.
    #[tokio::test(flavor = "current_thread")]
    async fn an_unpinned_fork_task_forks_its_parents_session_on_any_provider() {
        use crate::models::{
            DelegatedOutputContract, DelegatedOwnershipScope, DelegatedSessionStrategy,
            DelegatedStatus, DelegatedWorkPacket, DelegationOrigin, OutputSchema,
        };
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                    (),
                )
                .await?;
                let snapshot = serde_json::json!({
                    "recipe": {
                        "id": "r", "name": "R", "description": null, "trigger": "manual",
                        "nodes": [{
                            "id": "task-1", "nodeType": "agent", "name": "map",
                            "position": {"x": 0.0, "y": 0.0},
                            "agentConfig": {"agentConfigId": "Explore"}
                        }],
                        "edges": []
                    },
                    "agents": {}, "skills": {},
                    "triggerContext": {"projectId": "proj-1", "triggerType": "manual"},
                    "createdAt": 1
                });
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot)
                     VALUES ('e', 'r', 'proj-1', 'running', 1, ?1)",
                    (snapshot.to_string(),),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs (id, project_id, status, current_session_id, model, created_at, updated_at)
                     VALUES ('j-parent', 'proj-1', 'running', 'ps', 'gpt-5.6-sol', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at, backend_id)
                     VALUES ('ps', 'j-parent', 'codex', 'open', 3, 1, 1, 'thread-1')",
                    (),
                )
                .await?;
                let packet = DelegatedWorkPacket {
                    id: "pk".to_string(),
                    parent_job_id: "j-parent".to_string(),
                    parent_turn_id: None,
                    parent_tool_use_id: None,
                    origin: DelegationOrigin::TaskTool,
                    title: "map".to_string(),
                    problem_statement: Some("map it".to_string()),
                    prompt_digest: None,
                    agent_config_id: "Explore".to_string(),
                    ownership: DelegatedOwnershipScope {
                        cwd: "/tmp".to_string(),
                        fence: None,
                        sandbox: None,
                        on_escape: None,
                    },
                    session: DelegatedSessionStrategy {
                        mode: DelegatedSessionMode::Fork,
                    },
                    acceptance: Vec::new(),
                    output_contract: DelegatedOutputContract {
                        schema_type: OutputSchema::Preset("return".to_string()),
                        tool_name: None,
                        description: None,
                    },
                    status: DelegatedStatus::Materialized,
                    materialized_node_ids: vec!["task-1".to_string()],
                    result_artifact_job_id: None,
                    task_index: Some(0),
                    models: None,
                    background: false,
                    owed_by_notice: false,
                    created_at: 1,
                };
                crate::delegated_packets::insert(conn, "e", &packet).await?;

                let snapshot = load_execution_snapshot_conn(conn, "e").await?;
                let nodes = snapshot_nodes_to_db(&snapshot);
                let job = insert_job_for_node_conn(
                    conn,
                    &*in_tree_defaults(),
                    "e",
                    "",
                    "proj-1",
                    &nodes[0],
                    Some("Explore"),
                    None,
                    2,
                    &snapshot,
                )
                .await?;
                let mut rows = conn
                    .query(
                        "SELECT s.parent_session_id, s.backend FROM jobs j
                         JOIN sessions s ON s.id = j.current_session_id WHERE j.id = ?1",
                        (job.id.as_str(),),
                    )
                    .await?;
                let row = rows.next().await?.expect("the task has a session");
                assert_eq!(row.opt_text(0)?.as_deref(), Some("ps"));
                assert_eq!(row.text(1)?, "codex");
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn base_branch_falls_back_to_default_for_top_level_issue() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'trunk', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                     VALUES ('issue-1', 'proj-1', 1, 'Issue', 1, 1)",
                    (),
                )
                .await?;
                let branch = base_branch_for_issue_job(conn, &*in_tree_defaults(), "proj-1", "issue-1").await?;
                assert_eq!(branch.as_deref(), Some("trunk"));
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn base_branch_uses_parent_active_branch_for_child_issue() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                     VALUES ('parent', 'proj-1', 1, 'Parent', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, parent_issue_id, created_at, updated_at)
                     VALUES ('child', 'proj-1', 2, 'Child', 'parent', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                     VALUES ('exec-1', 'recipe-default', 'parent', 'proj-1', 'running', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, created_at, updated_at)
                     VALUES ('job-parent', 'exec-1', 'node', 'parent', 'proj-1', 'running', 'integration', 1, 1)",
                    (),
                )
                .await?;
                let branch = base_branch_for_issue_job(conn, &*in_tree_defaults(), "proj-1", "child").await?;
                assert_eq!(branch.as_deref(), Some("integration"));
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn base_branch_inherits_parent_job_branch_via_parent_job_id() {
        // A Feature coordinator child records its exact spawner in
        // `issues.parent_job_id`. The child inherits the coordinator's
        // durable integration branch even when that coordinator job is
        // no longer live — here it is 'complete', which the parent-issue
        // fallback (non-terminal only) would reject.
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                     VALUES ('parent', 'proj-1', 1, 'Parent', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                     VALUES ('exec-1', 'recipe-default', 'parent', 'proj-1', 'running', 1, 1)",
                    (),
                )
                .await?;
                // Terminal ('complete') coordinator job that the parent-issue
                // fallback would skip, but which the exact `parent_job_id`
                // lookup still honors because the branch coordinate is durable. Inserted
                // before the child issue, which references it via a
                // `parent_job_id` foreign key.
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, created_at, updated_at)
                     VALUES ('job-parent', 'exec-1', 'node', 'parent', 'proj-1', 'complete', 'agent/coord-integration', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, parent_issue_id, parent_job_id, created_at, updated_at)
                     VALUES ('child', 'proj-1', 2, 'Child', 'parent', 'job-parent', 1, 1)",
                    (),
                )
                .await?;
                let branch = base_branch_for_issue_job(conn, &*in_tree_defaults(), "proj-1", "child").await?;
                assert_eq!(branch.as_deref(), Some("agent/coord-integration"));
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn base_branch_falls_back_to_default_when_parent_job_is_ambient() {
        // A Manager coordinator is ambient: its recorded spawner job has no
        // branch coordinate. Even though the child records that job in
        // `parent_job_id`, no integration branch is inherited and the child
        // targets `main`.
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                     VALUES ('parent', 'proj-1', 1, 'Parent', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                     VALUES ('exec-1', 'recipe-default', 'parent', 'proj-1', 'running', 1, 1)",
                    (),
                )
                .await?;
                // Ambient (Manager) coordinator job: no repository coordinate.
                // Inserted before the child that references it via a
                // `parent_job_id` foreign key.
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, created_at, updated_at)
                     VALUES ('job-parent', 'exec-1', 'node', 'parent', 'proj-1', 'running', NULL, 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, parent_issue_id, parent_job_id, created_at, updated_at)
                     VALUES ('child', 'proj-1', 2, 'Child', 'parent', 'job-parent', 1, 1)",
                    (),
                )
                .await?;
                let branch = base_branch_for_issue_job(conn, &*in_tree_defaults(), "proj-1", "child").await?;
                assert_eq!(branch.as_deref(), Some("main"));
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn base_branch_honors_project_config_override() {
        // Repo with a `.cairn/config.yaml` that overrides the default branch.
        let repo = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(repo.path().join(".cairn")).unwrap();
        std::fs::write(
            repo.path().join(".cairn/config.yaml"),
            "defaultBranch: staging\n",
        )
        .unwrap();
        let repo_path = repo.path().to_string_lossy().to_string();

        let db = migrated_db().await;
        db.write(|conn| {
            let repo_path = repo_path.clone();
            Box::pin(async move {
                // Stored column is the stale "main"; the config override should win.
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Project', 'proj', ?1, 'main', 1, 1)",
                    (repo_path.as_str(),),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                     VALUES ('issue-1', 'proj-1', 1, 'Issue', 1, 1)",
                    (),
                )
                .await?;
                let branch = base_branch_for_issue_job(conn, &*in_tree_defaults(), "proj-1", "issue-1").await?;
                assert_eq!(branch.as_deref(), Some("staging"));
                Ok(())
            })
        })
        .await
        .unwrap();
    }
}
