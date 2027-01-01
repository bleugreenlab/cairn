use super::*;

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

#[derive(Debug, Clone, Copy)]
pub struct ProjectDefaultBranchRow<'a> {
    pub project_id: &'a str,
    pub project_key: &'a str,
    pub checkout: &'a str,
    pub config_source: &'a str,
    pub stored_default_branch: Option<&'a str>,
}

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
        .map_err(db_internal)?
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
    if let Some(branch) = snapshot.adopted_branch.as_deref() {
        let only_opens_a_pull_request = db_nodes.iter().any(|node| node.node_type == "pr")
            && db_nodes.iter().all(|node| node.node_type != "agent");
        if only_opens_a_pull_request
            && crate::db_records::branch_carrier_of_execution_conn(conn, execution_id)
                .await?
                .is_none()
        {
            created_jobs.push(
                insert_branch_carrier_conn(
                    conn,
                    defaults,
                    execution_id,
                    issue_id,
                    project_id,
                    branch,
                    now,
                )
                .await?,
            );
        }
    }

    Ok(created_jobs)
}

const CARRIER_SEGMENT: &str = "branch";

async fn insert_branch_carrier_conn(
    conn: &cairn_db::storage::TrackedConnection,
    defaults: &dyn ProjectDefaultBranches,
    execution_id: &str,
    issue_id: &str,
    project_id: &str,
    branch: &str,
    now: i32,
) -> DbResult<Job> {
    if issue_id.is_empty() {
        return Err(db_internal(
            "an execution that only opens a pull request needs an issue",
        ));
    }
    let job_id = ids::mint_child(execution_id);
    let segment = crate::node_segments::allocate_top_level_segment(
        conn,
        issue_id,
        execution_id,
        CARRIER_SEGMENT,
    )
    .await?;
    let base_branch = base_branch_for_issue_job(conn, defaults, project_id, issue_id).await?;
    conn.execute(
        "INSERT INTO jobs(
            id, execution_id, branch, base_branch, status, issue_id, project_id,
            task_description, node_name, uri_segment, created_at, updated_at, started_at,
            completed_at
         )
         VALUES(?1, ?2, ?3, ?4, 'complete', ?5, ?6, ?7, ?7, ?8, ?9, ?9, ?9, ?9)",
        params![
            job_id.as_str(),
            execution_id,
            branch,
            base_branch.as_deref(),
            issue_id,
            project_id,
            "Branch",
            segment.as_str(),
            now,
        ],
    )
    .await?;
    let db_job = load_job_by_id_conn(conn, &job_id)
        .await?
        .ok_or_else(|| db_internal(format!("Failed to load created job: {job_id}")))?;
    Job::try_from(db_job).map_err(db_internal)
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
    let delegated_packet =
        crate::delegated_packets::find_by_node(conn, execution_id, &node.id).await?;
    let delegated_packet = delegated_packet.as_ref();
    let pin = agent_config_id
        .and_then(|id| snapshot.agents.get(id))
        .and_then(|agent| agent.selection_for_node(delegated_packet));
    let model_str = pin.map(|selection| selection.model.to_string());
    let requested_forked_session = delegated_packet
        .map(|packet| packet.session.mode == DelegatedSessionMode::Fork)
        .unwrap_or(false);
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
    let child_backend = pin.map_or("claude", |selection| selection.backend.as_str());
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

    // WHY: a fork's own default branch equals upstream's followed default only
    // while automatic sync is on, so a contribution measures against upstream's.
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

    let delegating_parent_job_id = delegated_packet
        .map(|packet| packet.parent_job_id.as_str())
        .or(parent_job_id);
    let thread_id = match delegating_parent_job_id {
        Some(parent) => cairn_db::lineage::inherited_thread_id_conn(conn, parent).await?,
        None => None,
    };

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
            child_backend,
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
mod tests;
