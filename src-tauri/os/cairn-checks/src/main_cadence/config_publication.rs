use crate::host::Host;
use cairn_core_base::project_config_store::{ProjectConfigStore, WorkspaceSnapshot};
use cairn_core_base::storage::{LocalDb, RowExt};

#[doc(hidden)]
pub fn projection(snapshot: &WorkspaceSnapshot) -> Result<serde_yaml::Value, String> {
    let Some(bytes) = snapshot.file("config.yaml")? else {
        return Ok(serde_yaml::Value::Null);
    };
    let text = std::str::from_utf8(&bytes).map_err(|e| e.to_string())?;
    cairn_config::project_settings::parse_project_settings(text)?;
    let document: serde_yaml::Value = serde_yaml::from_str(text).map_err(|e| e.to_string())?;
    let root = document
        .as_mapping()
        .ok_or("project config must be a mapping")?;
    let mut selected = serde_yaml::Mapping::new();
    for key in [
        "checks",
        "setupCommands",
        "requires",
        "extraInputs",
        "caches",
    ] {
        let key = serde_yaml::Value::String(key.into());
        if let Some(value) = root.get(&key) {
            selected.insert(key, value.clone());
        }
    }
    if let Some(populate) = root
        .get(serde_yaml::Value::String("materialization".into()))
        .and_then(|value| value.get("populate"))
    {
        selected.insert(
            serde_yaml::Value::String("populate".into()),
            populate.clone(),
        );
    }
    Ok(serde_yaml::Value::Mapping(selected))
}

pub fn published(host: &Host, project: &str, before: &str, after: &str) {
    if before == after {
        return;
    }
    host.note_config_commit(project);
    let host = host.clone();
    let project = project.to_string();
    let before = before.to_string();
    cairn_common::task::spawn(async move {
        let result = async {
            let db = cairn_core_base::routing::owning_db_for_project(host.dbs(), &project)
                .await.map_err(|e| e.to_string())?;
            db.execute(
                "INSERT INTO workspace_config_cadence(project_id,reconciled_sha,pending_sha) VALUES(?1,?2,NULL) ON CONFLICT(project_id) DO NOTHING",
                (project.as_str(), before.as_str()),
            ).await.map_err(|e| e.to_string())?;
            let pending = reconcile(&host, &db, &project).await?;
            if pending.is_some() {
                let row = db.query_opt(
                    "SELECT repo_path, default_branch FROM projects WHERE id=?1 AND default_branch IS NOT NULL",
                    (project.clone(),), |row| Ok((row.text(0)?, row.text(1)?)),
                ).await.map_err(|e| e.to_string())?;
                if let Some((repo, branch)) = row {
                    super::spawn(&host, project.clone(), repo, branch, super::Trigger::ConfigChanged);
                }
            }
            Ok::<_, String>(())
        }.await;
        if let Err(error) = result {
            log::error!(
                "Workspace config published for {project}, cadence reconciliation pending: {error}"
            );
        }
    });
}

pub async fn reconcile(host: &Host, db: &LocalDb, project: &str) -> Result<Option<String>, String> {
    for _ in 0..8 {
        let old = db.query_opt(
            "SELECT reconciled_sha, pending_sha FROM workspace_config_cadence WHERE project_id=?1",
            (project.to_string(),), |row| Ok((row.text(0)?, row.opt_text(1)?)),
        ).await.map_err(|e| e.to_string())?;
        let home = host.config_dir().to_path_buf();
        let project_id = project.to_string();
        let prior = old.as_ref().map(|(sha, _)| sha.clone());
        let (current, relevant) = tokio::task::spawn_blocking(move || {
            let store = ProjectConfigStore::open(&home, &project_id)?;
            let current = store.snapshot()?;
            let relevant = if prior.as_deref() == Some(current.sha()) {
                false
            } else {
                let after = projection(&current)?;
                match prior {
                    Some(sha) => projection(&store.snapshot_at(&sha)?)? != after,
                    None => true,
                }
            };
            Ok::<_, String>((current.sha().to_string(), relevant))
        })
        .await
        .map_err(|e| format!("Workspace reconciliation task failed: {e}"))??;
        if let Some((sha, pending)) = &old {
            if sha == &current {
                return Ok(pending.clone());
            }
        }
        let pending = if relevant || old.as_ref().is_some_and(|(_, pending)| pending.is_some()) {
            Some(current.clone())
        } else {
            None
        };
        let changed = match &old {
            Some((sha, _)) => db.execute(
                "UPDATE workspace_config_cadence SET reconciled_sha=?2,pending_sha=?3,
                 pending_code_sha=CASE WHEN pending_sha IS ?3 THEN pending_code_sha ELSE NULL END,
                 pending_lanes_json=CASE WHEN pending_sha IS ?3 THEN pending_lanes_json ELSE NULL END
                 WHERE project_id=?1 AND reconciled_sha=?4",
                (project, current.as_str(), pending.as_deref(), sha.as_str()),
            ).await,
            None => db.execute(
                "INSERT INTO workspace_config_cadence(project_id,reconciled_sha,pending_sha) VALUES(?1,?2,?3) ON CONFLICT(project_id) DO NOTHING",
                (project, current.as_str(), pending.as_deref()),
            ).await,
        }.map_err(|e| e.to_string())?;
        if changed > 0 {
            return Ok(pending);
        }
    }
    Err("Workspace cadence reconciliation raced repeatedly; intent will retry".into())
}

pub async fn prepare_lanes(
    db: &LocalDb,
    project: &str,
    sha: &str,
    code: &str,
    lanes: &[(String, String)],
) -> Result<(), String> {
    let lanes = serde_json::to_string(lanes).map_err(|error| error.to_string())?;
    db.execute(
        "UPDATE workspace_config_cadence SET pending_code_sha=?3,pending_lanes_json=?4 WHERE project_id=?1 AND pending_sha=?2
         AND (pending_code_sha IS NOT ?3 OR pending_lanes_json IS NOT ?4)",
        (project, sha, code, lanes.as_str()),
    ).await.map_err(|error| error.to_string())?;
    Ok(())
}

struct PendingTarget {
    sha: String,
    code: String,
    json: String,
}

async fn pending_target(db: &LocalDb, project: &str) -> Result<Option<PendingTarget>, String> {
    db.query_opt(
        "SELECT pending_sha,pending_code_sha,pending_lanes_json FROM workspace_config_cadence
         WHERE project_id=?1 AND pending_sha IS NOT NULL AND pending_code_sha IS NOT NULL AND pending_lanes_json IS NOT NULL",
        (project.to_string(),),
        |row| Ok(PendingTarget { sha: row.text(0)?, code: row.text(1)?, json: row.text(2)? }),
    ).await.map_err(|error| error.to_string())
}

pub async fn settle(
    host: &Host,
    db: &std::sync::Arc<LocalDb>,
    project: &str,
) -> Result<bool, String> {
    let Some(target) = pending_target(db, project).await? else {
        return Ok(false);
    };
    let project = cairn_core_base::projects::crud::get_db(db, project)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("pending project absent")?;
    let repository = cairn_core_base::jj::project_store_dir(
        host.config_dir(),
        std::path::Path::new(&project.repo_path),
    );
    let revision = cairn_config::project_source::ConfigRevision::WorkspaceCommit {
        project_id: project.id.clone(),
        sha: target.sha.clone(),
    };
    let context = super::PassContext {
        project_id: &project.id,
        project_key: &project.key,
        repo_path: &project.repo_path,
        repository: &repository,
        default_branch: project.default_branch.as_deref().unwrap_or("main"),
        commit: &target.code,
        governing_revision: &revision,
        cache_capture: None,
        trigger: super::Trigger::ConfigChanged,
        independent: false,
    };
    settle_target(host, db, &context, &target).await
}

async fn settle_target(
    host: &Host,
    db: &LocalDb,
    context: &super::PassContext<'_>,
    target: &PendingTarget,
) -> Result<bool, String> {
    let pending: Vec<(String, String)> =
        serde_json::from_str(&target.json).map_err(|error| error.to_string())?;
    let checks = if pending.is_empty() {
        std::collections::HashMap::new()
    } else {
        let snapshot = ProjectConfigStore::open(host.config_dir(), context.project_id)?
            .snapshot_at(&target.sha)?;
        let Some(bytes) = snapshot.file("config.yaml")? else {
            return Ok(false);
        };
        let text = std::str::from_utf8(&bytes).map_err(|error| error.to_string())?;
        let (settings, _) = cairn_config::project_settings::parse_project_settings(text)?;
        let Some(contract) = cairn_config::project_settings::checks_contract_from(settings) else {
            return Ok(false);
        };
        contract.checks
    };
    for (check, platform) in pending {
        let Some(entry) = checks.get(&check) else {
            return Ok(false);
        };
        let lane = super::CadenceLane {
            counts: Vec::new(),
            compile_evidence: entry.compile_evidence_enabled(),
            check,
            platform,
            notify: String::new(),
            verdict: super::LaneVerdict::of(entry),
        };
        if super::workspace_complete_row(
            host,
            db,
            context,
            &lane,
            None,
            Some(&target.sha),
            super::WorkspaceEvidence::Completion,
        )
        .await?
        .is_none()
        {
            return Ok(false);
        }
    }
    let project = context.project_id;
    let PendingTarget { sha, code, json } = target;
    let consumed = db.execute(
        "UPDATE workspace_config_cadence SET pending_sha=NULL,pending_code_sha=NULL,pending_lanes_json=NULL
         WHERE project_id=?1 AND pending_sha=?2 AND pending_code_sha=?3 AND pending_lanes_json=?4",
        (project,sha.as_str(),code.as_str(),json.as_str()),
    ).await.map_err(|e| e.to_string())?;
    Ok(consumed > 0)
}

pub async fn acknowledge(db: &LocalDb, project: &str, sha: &str) -> Result<(), String> {
    db.execute(
        "UPDATE workspace_config_cadence SET pending_sha=NULL,pending_code_sha=NULL,pending_lanes_json=NULL WHERE project_id=?1 AND pending_sha=?2",
        (project, sha),
    ).await.map_err(|e| e.to_string())?;
    Ok(())
}

// WHY: Persist the predecessor before offering lanes, since an immediate red can resolve before
// the offer returns.
pub async fn record_pass(
    db: &LocalDb,
    project: &str,
    code: &str,
    config: &str,
) -> Result<(), String> {
    let (project, code, config) = (project.to_string(), code.to_string(), config.to_string());
    db.write(move |conn| {
        let (project, code, config) = (project.clone(), code.clone(), config.clone());
        Box::pin(async move {
        conn.execute(
            "INSERT INTO workspace_config_cadence(project_id,reconciled_sha,pending_sha) VALUES(?1,?2,?2) ON CONFLICT(project_id) DO NOTHING",
            (project.as_str(), config.as_str()),
        ).await?;
        conn.execute(
            "INSERT INTO workspace_config_cadence_passes(project_id,code_sha,config_sha,previous_code_sha,previous_config_sha)
             SELECT project_id,?2,?3,last_code_sha,last_config_sha FROM workspace_config_cadence WHERE project_id=?1
             ON CONFLICT(project_id,code_sha,config_sha) DO NOTHING",
            (project.as_str(), code.as_str(), config.as_str()),
        ).await?;
        conn.execute(
            "UPDATE workspace_config_cadence SET last_code_sha=?2,last_config_sha=?3 WHERE project_id=?1
             AND (last_code_sha IS NULL OR last_code_sha!=?2 OR last_config_sha!=?3)",
            (project.as_str(), code.as_str(), config.as_str()),
        ).await?;
        Ok(())
        })
    }).await.map_err(|e| e.to_string())
}

pub async fn config_only_reuse(
    host: &Host,
    db: &LocalDb,
    context: &super::PassContext<'_>,
    lane: &super::CadenceLane,
    input_hash: &str,
) -> Result<bool, String> {
    use cairn_config::project_source::ConfigRevision;
    let ConfigRevision::WorkspaceCommit { project_id, sha } = context.governing_revision else {
        return Ok(false);
    };
    let code = context.commit;
    if context.trigger != super::Trigger::ConfigChanged {
        return Ok(false);
    }
    let prior = db
        .query_opt_text(
            "SELECT previous_config_sha FROM workspace_config_cadence_passes
         WHERE project_id=?1 AND code_sha=?2 AND config_sha=?3
           AND previous_code_sha=?2 AND previous_config_sha!=?3",
            (project_id.clone(), code.to_string(), sha.clone()),
        )
        .await
        .map_err(|e| e.to_string())?;
    let Some(prior) = prior else {
        return Ok(false);
    };
    Ok(super::workspace_complete_row(
        host,
        db,
        context,
        lane,
        Some(input_hash),
        Some(&prior),
        super::WorkspaceEvidence::Reuse,
    )
    .await?
    .is_some())
}
