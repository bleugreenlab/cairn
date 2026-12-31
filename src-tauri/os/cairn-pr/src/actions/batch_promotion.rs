use cairn_core::execution::review_verdicts::proven_unchanged_predecessors;
use cairn_core::internal::orchestrator::landing::checkout::resolve_project_default_branch;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::landing::parse_intent;
use cairn_core_base::project_source_context::ProjectSourceContext;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::storage::check_promotions::{promote_batch_landing, BatchLanding, LandedConfig};
use cairn_db::turso::params;

const RECOVERY_WINDOW_S: i64 = 24 * 60 * 60;

const UNPROMOTED_SQL: &str =
    "SELECT DISTINCT m.id, m.project_id, m.target_branch, m.source_branch, m.head_sha,
                   o.commit_sha, m.merged_commit
   FROM merge_requests m INDEXED BY idx_mr_merged_at
  CROSS JOIN check_result_observations o
             INDEXED BY idx_check_result_observations_job
     ON o.job_id = m.job_id AND o.project_id = m.project_id
  WHERE m.status = 'merged' AND m.merged_at >= ?1
    AND m.merged_commit IS NOT NULL AND m.head_sha IS NOT NULL
    AND (?2 IS NULL OR m.id = ?2)
    AND o.cadence = 'batch' AND o.verdict = 'passed' AND o.selection = 'full'
    AND NOT EXISTS (SELECT 1 FROM check_main_promotions pm
                     WHERE pm.source_observation_id = o.id
                       AND pm.landed_commit_sha = m.merged_commit)";

struct Landed {
    merge_request_id: String,
    project_id: String,
    target_branch: String,
    source_branch: String,
    merged_head: String,
    tested_commit: String,
    landed_commit: String,
}

pub(super) async fn promote_landed_batches(
    orch: &Orchestrator,
    db: &LocalDb,
    merge_request_id: Option<&str>,
) {
    let since = chrono::Utc::now().timestamp() - RECOVERY_WINDOW_S;
    let landings = db
        .query_all(UNPROMOTED_SQL, params![since, merge_request_id], |row| {
            Ok(Landed {
                merge_request_id: row.text(0)?,
                project_id: row.text(1)?,
                target_branch: row.text(2)?,
                source_branch: row.text(3)?,
                merged_head: row.text(4)?,
                tested_commit: row.text(5)?,
                landed_commit: row.text(6)?,
            })
        })
        .await;
    let landings = match landings {
        Ok(landings) => landings,
        Err(error) => {
            log::warn!("batch promotion: landed batches are unreadable: {error}");
            return;
        }
    };
    for landed in landings {
        match promote(orch, db, &landed).await {
            Ok(0) => {}
            Ok(promoted) => log::info!(
                "batch promotion: {promoted} run(s) at {} answer for {}",
                landed.tested_commit,
                landed.landed_commit
            ),
            Err(error) => log::warn!(
                "batch promotion of {} is left for the next pass: {error}",
                landed.merge_request_id
            ),
        }
    }
}

async fn promote(orch: &Orchestrator, db: &LocalDb, landed: &Landed) -> Result<u64, String> {
    let default = resolve_project_default_branch(orch, &landed.project_id, "").await?;
    if landed.target_branch != default || !tested_what_merged(db, landed).await? {
        return Ok(0);
    }
    let Some((publication_id, base_commit)) = publication_of(db, landed).await? else {
        return Ok(0);
    };
    let context = ProjectSourceContext::load_in(db, &orch.config_dir, &landed.project_id).await?;
    let landed_tree = landed_tree(orch, &context, &landed.landed_commit).await?;
    let config = match &context.workspace {
        Some(snapshot) => LandedConfig::Workspace {
            store_sha: snapshot.sha(),
        },
        None => LandedConfig::InTree,
    };
    promote_batch_landing(
        db,
        BatchLanding {
            project_id: &landed.project_id,
            tested_commit: &landed.tested_commit,
            landed_commit: &landed.landed_commit,
            landed_tree: &landed_tree,
            config,
            base_commit: &base_commit,
            publication_id: &publication_id,
        },
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|error| error.to_string())
}

async fn tested_what_merged(db: &LocalDb, landed: &Landed) -> Result<bool, String> {
    if landed.tested_commit == landed.merged_head {
        return Ok(true);
    }
    Ok(proven_unchanged_predecessors(
        db,
        &landed.project_id,
        &landed.source_branch,
        &landed.merged_head,
    )
    .await?
    .iter()
    .any(|step| step.head == landed.tested_commit))
}

async fn publication_of(db: &LocalDb, landed: &Landed) -> Result<Option<(String, String)>, String> {
    let intents = db
        .query_all(
            "SELECT attempt_id, detail FROM merge_attempt_events
              WHERE merge_request_id = ?1 AND state = 'executing'
                AND detail LIKE '{\"publication\":%'
              ORDER BY created_at DESC, rowid DESC",
            params![landed.merge_request_id.as_str()],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("the merge journal is unreadable: {error}"))?;
    Ok(intents.into_iter().find_map(|(attempt, detail)| {
        parse_intent(&detail)
            .filter(|publication| publication.landing_commit == landed.landed_commit)
            .map(|publication| (attempt, publication.expected_old))
    }))
}

async fn landed_tree(
    orch: &Orchestrator,
    context: &ProjectSourceContext,
    commit: &str,
) -> Result<String, String> {
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &context.checkout);
    let repository = if cairn_core_base::jj::is_jj_dir(&store) {
        store
    } else {
        context.checkout.clone()
    };
    let commit = commit.to_string();
    tokio::task::spawn_blocking(move || {
        cairn_core_base::jj::logical_tree_hash(&jj, &repository, &commit)
    })
    .await
    .map_err(|error| format!("reading the landed tree failed: {error}"))?
}
