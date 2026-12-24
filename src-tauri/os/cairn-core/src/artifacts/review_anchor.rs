use crate::execution::review_rounds::{verdict_output_conn, VERDICT_TYPE};
use crate::execution::review_verdicts::ArtifactReviewInput;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;

struct Round {
    output: String,
    branch: Option<String>,
    project_id: Option<String>,
    number: i64,
    anchored_round: Option<i64>,
    head: Option<String>,
    artifact_id: Option<String>,
    artifact_input: Option<(String, ArtifactReviewInput)>,
}

async fn load_round(db: &LocalDb, job_id: &str) -> Result<Option<Round>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT j.recipe_node_id, j.execution_id, j.branch, j.project_id,
                        COALESCE(j.rounds_run, 1), j.review_anchor_round, j.review_anchor_head, j.review_anchor_artifact_id
                   FROM jobs j JOIN executions e ON e.id = j.execution_id
                  WHERE j.id = ?1 AND instr(e.snapshot, ?2) > 0",
                    params![job_id.as_str(), VERDICT_TYPE],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            drop(rows);
            let (Some(node), Some(execution)) = (row.opt_text(0)?, row.opt_text(1)?) else {
                return Ok(None);
            };
            let Some(output) = verdict_output_conn(conn, &node, &execution).await? else {
                return Ok(None);
            };
            Ok(Some(Round {
                output,
                branch: row.opt_text(2)?,
                project_id: row.opt_text(3)?,
                number: row.i64(4)?,
                anchored_round: row.opt_i64(5)?,
                head: row.opt_text(6)?,
                artifact_id: row.opt_text(7)?,
                artifact_input: crate::execution::review_verdicts::artifact_review_input_conn(conn, &execution, &node)
                    .await?.map(|input| (execution, input)),
            }))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn at_turn_start(orch: &Orchestrator, db: &LocalDb, turn_id: &str) -> Result<(), String> {
    let Some(job_id) = db
        .query_opt_text(
            "SELECT job_id FROM turns WHERE id = ?1",
            (turn_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    let Some(round) = load_round(db, &job_id).await? else {
        return Ok(());
    };
    if round
        .anchored_round
        .is_some_and(|anchored| anchored >= round.number)
    {
        return Ok(());
    }
    let head = if round
        .artifact_input
        .as_ref()
        .is_some_and(|(_, input)| !input.needs_head)
    {
        None
    } else {
        match super::resolve_written_at_commit(orch, db, &job_id).await {
            Ok(head) => head,
            Err(error) => {
                log::warn!(
                    "Could not anchor review round {} for {job_id}: {error}",
                    round.number
                );
                None
            }
        }
    };
    let artifact_id = if let Some((execution, ArtifactReviewInput { producer, name, .. })) =
        round.artifact_input
    {
        let job_id = job_id.clone();
        db.read(move |conn| {
            let (execution, producer, name, job_id) = (execution.clone(), producer.clone(), name.clone(), job_id.clone());
            Box::pin(async move {
                let mut rows = conn.query(
                    "SELECT a.id
                       FROM job_artifact_inputs i JOIN jobs j ON j.id = i.producer_job_id
                       JOIN artifacts a ON a.job_id = j.id AND a.output_name = i.output_name AND a.version = i.version
                      WHERE i.job_id = ?1 AND j.execution_id = ?2 AND j.recipe_node_id = ?3 AND i.output_name = ?4
                      ORDER BY i.updated_at DESC LIMIT 1",
                    (job_id.as_str(), execution.as_str(), producer.as_str(), name.as_str()),
                ).await?;
                rows.next().await?.map(|row| row.text(0)).transpose()
            })
        }).await.map_err(|error| error.to_string())?
    } else {
        None
    };
    db.execute(
        "UPDATE jobs SET review_anchor_round = ?1, review_anchor_head = ?2, review_anchor_artifact_id = ?4
          WHERE id = ?3 AND COALESCE(rounds_run, 1) = ?1
            AND COALESCE(review_anchor_round, 0) < ?1",
        params![round.number, head, job_id, artifact_id],
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

#[derive(Clone)]
pub(crate) struct VerdictWrite {
    pub(crate) head: Option<String>,
    previous_head: Option<String>,
    pub(crate) artifact_id: Option<String>,
    artifact_input: Option<(String, ArtifactReviewInput)>,
    round: i64,
}

pub(crate) async fn prepare_write(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    output_name: &str,
    writer_job_id: Option<&str>,
) -> Result<VerdictWrite, String> {
    let round = load_round(db, job_id)
        .await?
        .filter(|round| round.output == output_name && writer_job_id == Some(job_id))
        .ok_or_else(|| {
            "Only the reviewer producing the declared verdict can write it.".to_string()
        })?;
    let anchored_round = round.anchored_round.ok_or_else(|| {
        "The review round has not started; the verdict was not recorded.".to_string()
    })?;
    if let Some((execution, input)) = &round.artifact_input {
        let (job_id, execution, input, previous) = (
            job_id.to_owned(),
            execution.clone(),
            input.clone(),
            round.artifact_id.clone(),
        );
        let revision = db
            .write(|conn| {
                let (job_id, execution, input, previous) = (
                    job_id.clone(),
                    execution.clone(),
                    input.clone(),
                    previous.clone(),
                );
                Box::pin(async move {
                    reanchor_artifact_conn(
                        conn,
                        &job_id,
                        &execution,
                        &input,
                        anchored_round,
                        previous.as_deref(),
                    )
                    .await
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        if let Some(version) = revision {
            return Err(format!(
                "The submitted '{}' revision changed to v{version}; no verdict was recorded. Read v{version}, then write the verdict again.",
                input.name,
            ));
        }
    }
    if round
        .artifact_input
        .as_ref()
        .is_some_and(|(_, input)| !input.needs_head)
    {
        return Ok(VerdictWrite {
            head: None,
            previous_head: round.head,
            artifact_id: round.artifact_id,
            artifact_input: round.artifact_input,
            round: anchored_round,
        });
    }
    let branch_label = round.branch.as_deref().unwrap_or("(no branch)");
    let no_head = || {
        format!(
            "Cairn could not resolve the head of `{branch_label}`; the verdict was not recorded."
        )
    };
    let head = super::resolve_written_at_commit(orch, db, job_id)
        .await
        .map_err(|error| format!("{} {error}", no_head()))?
        .ok_or_else(no_head)?;
    let (Some(project_id), Some(branch)) = (round.project_id.as_deref(), round.branch.as_deref())
    else {
        return Err("The verdict has no project branch; it was not recorded.".to_string());
    };
    let write = VerdictWrite {
        head: Some(head.clone()),
        previous_head: round.head,
        artifact_id: round.artifact_id,
        artifact_input: round.artifact_input,
        round: anchored_round,
    };
    let refusal = match write.previous_head.as_deref() {
        None => Some(format!(
            "Cairn could not record the commit this round started at. The branch is now at `{head}`; the verdict was not recorded. Review `{head}`, then write the verdict again. It will be recorded against `{head}`.",
        )),
        Some(before) => {
            let head = &head;
            if before == head
                || crate::execution::review_verdicts::proven_unchanged_replay(
                    db, project_id, branch, before, head,
                )
                .await?
            {
                None
            } else {
                let range = render_range(orch, project_id, before, head).await;
                Some(format!(
                    "Review started at `{before}`, but the branch is now at `{head}`; the verdict was not recorded.\n\n{range}\n\nRead these commits (`git log {before}..{head}` and the diff) before you write a verdict again; the verdict you write next will be recorded against `{head}`.",
                ))
            }
        }
    };
    if let Some(refusal) = refusal {
        let owned_job_id = job_id.to_string();
        db.write(|conn| {
            let write = write.clone();
            let job_id = owned_job_id.clone();
            Box::pin(async move { write.advance_conn(conn, &job_id).await })
        })
        .await
        .map_err(|error| error.to_string())?;
        return Err(refusal);
    }
    Ok(write)
}

async fn reanchor_artifact_conn(
    conn: &TrackedConnection,
    job_id: &str,
    execution: &str,
    input: &ArtifactReviewInput,
    round: i64,
    previous: Option<&str>,
) -> DbResult<Option<i64>> {
    let current = crate::execution::review_verdicts::current_reviewed_artifact_conn(
        conn,
        execution,
        &input.producer,
        &input.name,
    )
    .await?;
    let Some(current) = current.filter(|id| Some(id.as_str()) != previous) else {
        return Ok(None);
    };
    let mut rows = conn
        .query(
            "UPDATE jobs SET review_anchor_artifact_id = ?1
          WHERE id = ?2 AND review_anchor_round = ?3 AND COALESCE(rounds_run, 1) = ?3
            AND review_anchor_artifact_id IS ?4 AND rounds_stopped_at IS NULL
          RETURNING (SELECT version FROM artifacts WHERE id = ?1)",
            params![current, job_id, round, previous],
        )
        .await?;
    rows.next().await?.map(|row| row.i64(0)).transpose()
}

impl VerdictWrite {
    pub(crate) async fn advance_conn(
        &self,
        conn: &TrackedConnection,
        job_id: &str,
    ) -> DbResult<()> {
        if let Some((execution, ArtifactReviewInput { producer, name, .. })) = &self.artifact_input
        {
            let current = crate::execution::review_verdicts::current_reviewed_artifact_conn(
                conn, execution, producer, name,
            )
            .await?;
            if current.is_none() || current != self.artifact_id {
                return Err(DbError::Row(format!(
                    "The submitted '{name}' revision changed or was not loaded at the start of this round; no verdict was recorded. Read the latest revision before writing again."
                )));
            }
        }
        let changed = conn
            .execute(
                "UPDATE jobs SET review_anchor_head = ?1
              WHERE id = ?2 AND review_anchor_head IS ?3
                AND review_anchor_round = ?4 AND review_anchor_artifact_id IS ?5",
                params![
                    self.head.as_deref(),
                    job_id,
                    self.previous_head.as_deref(),
                    self.round,
                    self.artifact_id.as_deref()
                ],
            )
            .await?;
        if changed != 1 {
            return Err(DbError::internal(
                "The review round changed; the verdict was not recorded.",
            ));
        }
        Ok(())
    }
}

async fn render_range(orch: &Orchestrator, project_id: &str, before: &str, head: &str) -> String {
    use cairn_vcs::history::{log, LogQuery};
    let repository =
        cairn_core_base::projects::crud::resolve_local_repo_path_and_key(&orch.db, project_id)
            .await
            .ok()
            .and_then(|(path, _)| path);
    let Some(repository) = repository else {
        return "Cairn could not read the project repository to list those commits.".to_string();
    };
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, std::path::Path::new(&repository));
    let query = LogQuery {
        to: head.to_string(),
        from: Some(before.to_string()),
        path: None,
        limit: 30,
        offset: 0,
    };
    match log(&store, query, std::time::Duration::from_secs(5)).await {
        Ok(page) if page.entries.is_empty() => {
            "No added commits; the branch was rewound.".to_string()
        }
        Ok(page) => {
            let mut lines: Vec<_> = page
                .entries
                .iter()
                .map(|commit| format!("- `{}` {}", commit.commit_id, commit.subject()))
                .collect();
            if page.more {
                lines.push("More commits follow; read the full range.".to_string());
            }
            lines.join("\n")
        }
        Err(error) => format!("Cairn could not list the commits: {error}"),
    }
}
