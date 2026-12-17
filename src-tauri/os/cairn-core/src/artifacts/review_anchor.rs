//! A review round holds its original coordinate across task returns and other
//! continuation turns. Only a round start or a verdict attempt advances it.

use crate::execution::review_rounds::{verdict_output_conn, VERDICT_TYPE};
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
}

async fn load_round(db: &LocalDb, job_id: &str) -> Result<Option<Round>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT j.recipe_node_id, j.execution_id, j.branch, j.project_id,
                        COALESCE(j.rounds_run, 1), j.review_anchor_round, j.review_anchor_head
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
            }))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// Capture the head immediately before the turn is delivered to the agent.
/// A later resume does not fill in a missing head. The first verdict attempt
/// must refuse and name the commit the reviewer needs to read.
pub(crate) async fn at_turn_start(
    orch: &Orchestrator,
    db: &LocalDb,
    turn_id: &str,
) -> Result<(), String> {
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
    let head = match super::resolve_written_at_commit(orch, db, &job_id).await {
        Ok(head) => head,
        Err(error) => {
            log::warn!(
                "Could not anchor review round {} for {job_id}: {error}",
                round.number
            );
            None
        }
    };
    db.execute(
        "UPDATE jobs SET review_anchor_round = ?1, review_anchor_head = ?2
          WHERE id = ?3 AND COALESCE(rounds_run, 1) = ?1
            AND COALESCE(review_anchor_round, 0) < ?1",
        params![round.number, head, job_id],
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

#[derive(Clone)]
pub(crate) struct VerdictWrite {
    pub(crate) head: String,
    previous_head: Option<String>,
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
    // A peer message can queue the next round during this turn. Until a
    // turn actually starts that round, writes still belong to this anchor.
    let anchored_round = round.anchored_round.ok_or_else(|| {
        "The review round has not started; the verdict was not recorded.".to_string()
    })?;
    let (Some(project_id), Some(branch)) = (round.project_id.as_deref(), round.branch.as_deref())
    else {
        return Err("The verdict has no project branch; it was not recorded.".to_string());
    };
    let write = VerdictWrite {
        head,
        previous_head: round.head,
        round: anchored_round,
    };
    let refusal = match write.previous_head.as_deref() {
        None => Some(format!(
            "Cairn could not record the commit this round started at. The branch is now at `{head}`; the verdict was not recorded. Review `{head}`, then write the verdict again. It will be recorded against `{head}`.",
            head = write.head,
        )),
        Some(before) => {
            let head = &write.head;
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

impl VerdictWrite {
    /// Used in the insertion transaction on success, or on its own for a
    /// moved-head refusal. Never overwrite an anchor changed by another turn.
    pub(crate) async fn advance_conn(
        &self,
        conn: &TrackedConnection,
        job_id: &str,
    ) -> DbResult<()> {
        let changed = conn
            .execute(
                "UPDATE jobs SET review_anchor_head = ?1
              WHERE id = ?2 AND review_anchor_head IS ?3
                AND review_anchor_round = ?4",
                params![
                    self.head.as_str(),
                    job_id,
                    self.previous_head.as_deref(),
                    self.round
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
