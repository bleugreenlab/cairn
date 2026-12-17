//! Recover the Git-publication / database-intent gap from retained store history.
use crate::orchestrator::Orchestrator;
use cairn_core_base::project_config_store::{ProjectConfigStore, WorkspaceSnapshot};
use cairn_core_base::storage::{LocalDb, RowExt};

fn projection(snapshot: &WorkspaceSnapshot) -> Result<serde_yaml::Value, String> {
    let Some(bytes) = snapshot.file("config.yaml")? else {
        return Ok(serde_yaml::Value::Null);
    };
    let text = std::str::from_utf8(&bytes).map_err(|e| e.to_string())?;
    crate::config::project_settings::parse_project_settings(text)?;
    let document: serde_yaml::Value = serde_yaml::from_str(text).map_err(|e| e.to_string())?;
    let root = document
        .as_mapping()
        .ok_or("project config must be a mapping")?;
    let mut selected = serde_yaml::Mapping::new();
    for key in ["checks", "setupCommands", "requires", "extraInputs"] {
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

/// Call only after a successful, non-no-op publication. Recovery never relies
/// on this notification: startup and heartbeat independently inspect HEAD.
pub fn published(orch: &Orchestrator, project: &str, before: &str, after: &str) {
    if before == after {
        return;
    }
    crate::project_services::supervisor::note_config_commit(orch, project);
    let orch = orch.clone();
    let project = project.to_string();
    let before = before.to_string();
    cairn_common::task::spawn(async move {
        let result = async {
            let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &project)
                .await.map_err(|e| e.to_string())?;
            // The successful publication provides the baseline even when this
            // is the first edit since the scheduling migration.
            db.execute(
                "INSERT INTO workspace_config_cadence(project_id,reconciled_sha,pending_sha) VALUES(?1,?2,NULL) ON CONFLICT(project_id) DO NOTHING",
                (project.as_str(), before.as_str()),
            ).await.map_err(|e| e.to_string())?;
            let pending = reconcile(&orch, &db, &project).await?;
            if pending.is_some() {
                let row = db.query_opt(
                    "SELECT repo_path, default_branch FROM projects WHERE id=?1 AND default_branch IS NOT NULL",
                    (project.clone(),), |row| Ok((row.text(0)?, row.text(1)?)),
                ).await.map_err(|e| e.to_string())?;
                if let Some((repo, branch)) = row {
                    super::spawn(&orch, project.clone(), repo, branch, super::Trigger::ConfigChanged);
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

/// Atomically move the cursor with its durable scheduling intent. A racing
/// reconciler retries from current HEAD rather than regressing the cursor.
pub(super) async fn reconcile(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
) -> Result<Option<String>, String> {
    for _ in 0..8 {
        let old = db.query_opt(
            "SELECT reconciled_sha, pending_sha FROM workspace_config_cadence WHERE project_id=?1",
            (project.to_string(),), |row| Ok((row.text(0)?, row.opt_text(1)?)),
        ).await.map_err(|e| e.to_string())?;
        let home = orch.config_dir.clone();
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

/// Persist the complete expected lane set before offering any ephemeral work.
pub(super) async fn prepare_lanes(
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

/// A result, or recovery after a result committed, consumes only a fully covered
/// durable target. An offer, placement grant or queued successor is not coverage.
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

pub(super) async fn settle(
    orch: &Orchestrator,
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
        &orch.config_dir,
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
        trigger: super::Trigger::ConfigChanged,
        independent: false,
    };
    settle_target(orch, db, &context, &target).await
}

async fn settle_target(
    orch: &Orchestrator,
    db: &LocalDb,
    context: &super::PassContext<'_>,
    target: &PendingTarget,
) -> Result<bool, String> {
    let pending: Vec<(String, String)> =
        serde_json::from_str(&target.json).map_err(|error| error.to_string())?;
    let checks = if pending.is_empty() {
        std::collections::HashMap::new()
    } else {
        let snapshot = ProjectConfigStore::open(&orch.config_dir, context.project_id)?
            .snapshot_at(&target.sha)?;
        let Some(bytes) = snapshot.file("config.yaml")? else {
            return Ok(false);
        };
        let text = std::str::from_utf8(&bytes).map_err(|error| error.to_string())?;
        let (settings, _) = crate::config::project_settings::parse_project_settings(text)?;
        let Some(contract) = crate::config::project_settings::checks_contract_from(settings) else {
            return Ok(false);
        };
        contract.checks
    };
    for (check, platform) in pending {
        let Some(entry) = checks.get(&check) else {
            return Ok(false);
        };
        let lane = super::CadenceLane {
            check,
            platform,
            notify: String::new(),
            verdict: super::LaneVerdict::of(entry),
        };
        if super::workspace_complete_row(
            orch,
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

pub(super) async fn acknowledge(db: &LocalDb, project: &str, sha: &str) -> Result<(), String> {
    db.execute(
        "UPDATE workspace_config_cadence SET pending_sha=NULL,pending_code_sha=NULL,pending_lanes_json=NULL WHERE project_id=?1 AND pending_sha=?2",
        (project, sha),
    ).await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Record before offering lanes so even an immediate red sees its immutable
/// predecessor. Duplicate offers preserve the original transition evidence.
pub(super) async fn record_pass(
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

/// A trigger can coalesce a merge with publication. Only a same-code transition
/// with an already complete main answer may relax the detector's fresh-run rule.
pub(super) async fn config_only_reuse(
    orch: &Orchestrator,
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
        orch,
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::identity::PrincipalRef;
    use cairn_config::project_source::ConfigRevision;
    use cairn_core_base::project_config_store::StoreEffect;

    #[allow(clippy::too_many_arguments)]
    async fn config_only_reuse(
        orch: &Orchestrator,
        repository: &std::path::Path,
        db: &LocalDb,
        trigger: super::super::Trigger,
        revision: &ConfigRevision,
        code: &str,
        check: &str,
        platform: &str,
        input_hash: &str,
    ) -> Result<bool, String> {
        let context = super::super::PassContext {
            project_id: "p",
            project_key: "demo",
            repository,
            repo_path: repository.to_str().unwrap(),
            default_branch: "main",
            commit: code,
            governing_revision: revision,
            trigger,
            independent: false,
        };
        let lane = super::super::CadenceLane {
            check: check.into(),
            platform: platform.into(),
            notify: String::new(),
            verdict: super::super::LaneVerdict::Exit,
        };
        super::config_only_reuse(orch, db, &context, &lane, input_hash).await
    }

    fn cadence_context<'a>(
        repo: &'a std::path::Path,
        repository: &'a std::path::Path,
        code: &'a str,
        revision: &'a ConfigRevision,
    ) -> super::super::PassContext<'a> {
        super::super::PassContext {
            project_id: "p",
            project_key: "demo",
            repo_path: repo.to_str().unwrap(),
            repository,
            default_branch: "main",
            commit: code,
            governing_revision: revision,
            trigger: super::super::Trigger::ConfigChanged,
            independent: false,
        }
    }

    fn workspace_revision(sha: &str) -> ConfigRevision {
        ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: sha.into(),
        }
    }

    /// A `setupCommands` edit published through the settings writer must change
    /// the key the cadence's own contract resolution produces, so the cadence's
    /// own coverage lookup no longer finds the answer recorded before the edit.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn settings_setup_commands_edit_misses_cadence_coverage_through_production_lookup() {
        use super::super::{
            attempt_lane, resolve_lane_contract, workspace_complete_row, CadenceLane, LaneAttempt,
            LaneVerdict, WorkspaceEvidence,
        };
        let mut fixture = crate::projects::default_branch::testing::fixture().await;
        fixture.orch.jj_binary_path =
            cairn_vcs::jj::testing::resolve_jj().expect("real jj is required for cadence ancestry");
        let output = cairn_platform::env::git()
            .args(["commit", "--allow-empty", "-q", "-m", "main"])
            .current_dir(&fixture.repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let output = cairn_platform::env::git()
            .args(["rev-parse", "HEAD"])
            .current_dir(&fixture.repo)
            .output()
            .unwrap();
        let code = String::from_utf8(output.stdout).unwrap().trim().to_string();
        let jj = cairn_core_base::jj::environment(
            &fixture.orch.jj_binary_path,
            &fixture.orch.config_dir,
        );
        let repository = cairn_core_base::jj::coordinate_repository(
            &jj,
            &fixture.orch.config_dir,
            &fixture.repo,
        )
        .unwrap();
        let orch = &fixture.orch;
        let db = &orch.db.local;
        let principal = PrincipalRef::Machine {
            device_id: "settings-cache-test".into(),
        };
        // No machine knows this platform, so a miss ends in a prompt
        // not-placeable outcome rather than waiting for capacity or running.
        let platform = if std::env::consts::OS == "linux" {
            "macos"
        } else {
            "linux"
        };
        let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
        let seeded = store
            .transaction(
                store.snapshot().unwrap().sha(),
                &principal,
                "seed",
                &[StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: format!(
                        "checks:\n  unit:\n    command: 'true'\n    executor: {{requiredToolchains: [bun]}}\n    verdictPlatforms: [{platform}]\n"
                    )
                    .into_bytes(),
                }],
            )
            .unwrap();
        db.execute(
            "UPDATE projects SET config_source='workspace' WHERE id='p'",
            (),
        )
        .await
        .unwrap();
        let lane = CadenceLane {
            check: "unit".into(),
            platform: platform.into(),
            notify: String::new(),
            verdict: LaneVerdict::Exit,
        };
        let resolve = |revision: ConfigRevision| {
            let (lane, repo, repository, code) = (&lane, &fixture.repo, &repository, &code);
            async move {
                let context = cadence_context(repo, repository, code, &revision);
                let contract = resolve_lane_contract(orch, db.clone(), &context, lane)
                    .await
                    .expect("the cadence resolves the published Workspace contract");
                assert!(contract.cadence_inputs_reusable());
                let inputs = contract.context.input_hash.clone();
                let attempt = tokio::time::timeout(
                    std::time::Duration::from_secs(60),
                    attempt_lane(orch, db.clone(), &context, lane, Ok(contract)),
                )
                .await
                .expect("a coverage miss must settle without capacity");
                (inputs, attempt)
            }
        };
        let before_revision = workspace_revision(seeded.sha());
        let before_contract = resolve_lane_contract(
            orch,
            db.clone(),
            &cadence_context(&fixture.repo, &repository, &code, &before_revision),
            &lane,
        )
        .await
        .unwrap();
        let before = before_contract.context.input_hash.clone();
        let schema = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
        db.execute(
            format!("INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
              job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
              config_source,config_project_id,config_store_sha)
             VALUES('prior-answer','p','{code}','tree','unit',?1,'environment',
              0,'passed',1,1,'parser',?2,1,1,'main:p','main','','executor',?3,'full',0,'workspace','p',?4)"),
            (before.clone(), schema, platform, seeded.sha()),
        ).await.unwrap();
        record_pass(db, "p", &code, seeded.sha()).await.unwrap();
        // Positive control: the production key and lookup do find the answer.
        let (inputs, attempt) = resolve(before_revision.clone()).await;
        assert_eq!(inputs, before);
        let LaneAttempt::Covered(row) = attempt else {
            panic!("the recorded answer did not cover its own effective inputs");
        };
        assert_eq!(row.id, "prior-answer");

        crate::projects::default_branch::write_project_settings(
            orch,
            db,
            "p",
            &fixture.repo,
            None,
            None,
            Some(&principal),
            |settings| {
                settings.setup_commands = Some(vec!["prepare".into()]);
                Ok(())
            },
        )
        .await
        .unwrap();
        let edited = store.snapshot().unwrap();
        assert_ne!(edited.sha(), seeded.sha());
        assert_ne!(
            projection(&edited).unwrap(),
            projection(&store.snapshot_at(seeded.sha()).unwrap()).unwrap(),
            "setupCommands must arm ConfigChanged"
        );
        // The publication's own notifier reconciles the cursor to the edit.
        let mut reconciled = None;
        for _ in 0..400 {
            reconciled = db
                .query_opt_text(
                    "SELECT reconciled_sha FROM workspace_config_cadence WHERE project_id='p'",
                    (),
                )
                .await
                .unwrap();
            if reconciled.as_deref() == Some(edited.sha()) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert_eq!(reconciled.as_deref(), Some(edited.sha()));
        record_pass(db, "p", &code, edited.sha()).await.unwrap();
        let edited_revision = workspace_revision(edited.sha());
        // The prior answer stays admissible for its own key under the edited
        // revision: the miss below is the key, not a row the lookup lost.
        assert!(workspace_complete_row(
            orch,
            db,
            &cadence_context(&fixture.repo, &repository, &code, &edited_revision),
            &lane,
            Some(&before),
            None,
            WorkspaceEvidence::Reuse,
        )
        .await
        .unwrap()
        .is_some());
        let (after, attempt) = resolve(edited_revision).await;
        assert_ne!(
            after, before,
            "setupCommands must enter the effective-input key"
        );
        match attempt {
            LaneAttempt::Covered(row) => {
                panic!("a setupCommands edit reused the earlier answer {}", row.id)
            }
            LaneAttempt::Deferred => panic!("no operator drain was configured"),
            LaneAttempt::Verdict(verdict, attempted) => {
                assert_eq!(attempted.inputs.as_deref(), Some(after.as_str()));
                // The miss reached placement and was refused there: neither the
                // earlier answer nor a fabricated fresh row stands for the lane.
                assert!(!verdict.is_complete() && verdict.row().is_none());
            }
        }
        assert_eq!(
            db.query_opt_text(
                "SELECT group_concat(id) FROM check_result_observations WHERE project_id='p'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("prior-answer"),
            "an unplaceable miss recorded an observation"
        );
        assert_eq!(
            db.query_opt_text(
                "SELECT source_observation_id FROM check_result_workspace_aliases
                 WHERE project_id='p' AND config_store_sha=?1 AND check_name='unit'",
                (edited.sha().to_string(),),
            )
            .await
            .unwrap(),
            None,
            "a miss must not alias the earlier answer to the edited configuration"
        );

        // Restoring the setup returns the original key, which hits again: the
        // key follows effective inputs, not which store commit holds them.
        crate::projects::default_branch::write_project_settings(
            orch,
            db,
            "p",
            &fixture.repo,
            None,
            None,
            Some(&principal),
            |settings| {
                settings.setup_commands = None;
                Ok(())
            },
        )
        .await
        .unwrap();
        let restored = store.snapshot().unwrap();
        assert_ne!(restored.sha(), edited.sha());
        let (inputs, attempt) = resolve(workspace_revision(restored.sha())).await;
        assert_eq!(inputs, before);
        let LaneAttempt::Covered(row) = attempt else {
            panic!("restored effective inputs did not reuse the earlier answer");
        };
        assert_eq!(row.id, "prior-answer");
    }

    /// Workspace coverage under an independent pass is the ordinary lookup
    /// narrowed to runs armed on main: a manual answer with the lane's key
    /// covers an ordinary pass but sends an independent one to placement, and
    /// a main run under the same key covers both.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_independent_pass_reads_only_main_armed_workspace_coverage() {
        use super::super::{
            attempt_lane, resolve_lane_contract, CadenceLane, LaneAttempt, LaneVerdict, Trigger,
        };
        let mut fixture = crate::projects::default_branch::testing::fixture().await;
        fixture.orch.jj_binary_path =
            cairn_vcs::jj::testing::resolve_jj().expect("real jj is required for cadence ancestry");
        let git = |args: &[&str]| {
            let output = cairn_platform::env::git()
                .args(args)
                .current_dir(&fixture.repo)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["commit", "--allow-empty", "-q", "-m", "main"]);
        let code = git(&["rev-parse", "HEAD"]);
        let jj = cairn_core_base::jj::environment(
            &fixture.orch.jj_binary_path,
            &fixture.orch.config_dir,
        );
        let repository = cairn_core_base::jj::coordinate_repository(
            &jj,
            &fixture.orch.config_dir,
            &fixture.repo,
        )
        .unwrap();
        let orch = &fixture.orch;
        let db = &orch.db.local;
        let principal = PrincipalRef::Machine {
            device_id: "backstop-test".into(),
        };
        // No machine knows this platform, so a miss ends in a prompt
        // not-placeable outcome rather than waiting for capacity or running.
        let platform = if std::env::consts::OS == "linux" {
            "macos"
        } else {
            "linux"
        };
        let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
        let seeded = store
            .transaction(
                store.snapshot().unwrap().sha(),
                &principal,
                "seed",
                &[StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: format!(
                        "checks:\n  unit:\n    command: 'true'\n    executor: {{requiredToolchains: [bun]}}\n    verdictPlatforms: [{platform}]\n"
                    )
                    .into_bytes(),
                }],
            )
            .unwrap();
        db.execute(
            "UPDATE projects SET config_source='workspace' WHERE id='p'",
            (),
        )
        .await
        .unwrap();
        let lane = CadenceLane {
            check: "unit".into(),
            platform: platform.into(),
            notify: String::new(),
            verdict: LaneVerdict::Exit,
        };
        let revision = workspace_revision(seeded.sha());
        let ordinary = cadence_context(&fixture.repo, &repository, &code, &revision);
        let independent = super::super::PassContext {
            trigger: Trigger::ScheduledBackstop,
            independent: true,
            ..ordinary
        };
        let key = resolve_lane_contract(orch, db.clone(), &ordinary, &lane)
            .await
            .unwrap()
            .context
            .input_hash;
        let schema = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
        let answer = |id: &'static str, cadence: &'static str| {
            let (key, code, sha) = (key.clone(), code.clone(), seeded.sha().to_string());
            async move {
                db.execute(
                    format!("INSERT INTO check_result_observations
                     (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                      exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
                      job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
                      config_source,config_project_id,config_store_sha)
                     VALUES('{id}','p','{code}','tree','unit',?1,'environment',
                      0,'passed',1,1,'parser',?2,1,1,'main:p','{cadence}','','executor',?3,'full',0,'workspace','p',?4)"),
                    (key, schema, platform, sha),
                ).await.unwrap();
            }
        };
        async fn attempt_with(
            orch: &Orchestrator,
            db: &std::sync::Arc<LocalDb>,
            lane: &CadenceLane,
            context: super::super::PassContext<'_>,
        ) -> LaneAttempt {
            let contract = resolve_lane_contract(orch, db.clone(), &context, lane)
                .await
                .unwrap();
            tokio::time::timeout(
                std::time::Duration::from_secs(60),
                attempt_lane(orch, db.clone(), &context, lane, Ok(contract)),
            )
            .await
            .expect("a coverage miss must settle without capacity")
        }
        let attempt = |context| attempt_with(orch, db, &lane, context);
        let covering = |attempt: LaneAttempt| match attempt {
            LaneAttempt::Covered(row) => Some(row.id),
            LaneAttempt::Deferred => panic!("no operator drain was configured"),
            LaneAttempt::Verdict(verdict, attempted) => {
                assert_eq!(attempted.inputs.as_deref(), Some(key.as_str()));
                assert!(!verdict.is_complete() && verdict.row().is_none());
                None
            }
        };

        answer("manual-answer", "manual").await;
        assert_eq!(
            covering(attempt(ordinary).await).as_deref(),
            Some("manual-answer")
        );
        assert_eq!(
            covering(attempt(independent).await),
            None,
            "a manual answer is not a run armed on main"
        );
        answer("main-answer", "main").await;
        assert_eq!(
            covering(attempt(independent).await).as_deref(),
            Some("main-answer"),
            "a quiet tip main already observed is not run again"
        );
    }

    /// A Workspace pass whose pending publication an existing answer settles
    /// returns before offering a lane, unless it owes independent coverage:
    /// then the settlement is still recorded and the lane is still evaluated,
    /// reaching execution as the main cadence's own whole-suite fresh run.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn publication_settlement_never_short_circuits_an_independent_pass() {
        use super::super::{dispatch_tests, run_pass, LaneScope, Reason, Trigger};
        let mut fixture = crate::projects::default_branch::testing::fixture().await;
        fixture.orch.jj_binary_path =
            cairn_vcs::jj::testing::resolve_jj().expect("real jj is required for cadence ancestry");
        let git = |args: &[&str]| {
            let output = cairn_platform::env::git()
                .args(args)
                .current_dir(&fixture.repo)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["commit", "--allow-empty", "-q", "-m", "main"]);
        let code = git(&["rev-parse", "HEAD"]);
        let jj = cairn_core_base::jj::environment(
            &fixture.orch.jj_binary_path,
            &fixture.orch.config_dir,
        );
        cairn_core_base::jj::coordinate_repository(&jj, &fixture.orch.config_dir, &fixture.repo)
            .unwrap();
        let orch = &fixture.orch;
        let db = &orch.db.local;
        let principal = PrincipalRef::Machine {
            device_id: "backstop-settlement-test".into(),
        };
        // No machine knows this platform, so the lane is refused at placement.
        let platform = if std::env::consts::OS == "linux" {
            "macos"
        } else {
            "linux"
        };
        let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
        let seeded = store
            .transaction(
                store.snapshot().unwrap().sha(),
                &principal,
                "seed",
                &[StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: format!(
                        "checks:\n  unit:\n    command: 'true'\n    executor: {{requiredToolchains: [bun]}}\n    verdictPlatforms: [{platform}]\n    mainCadence:\n      platforms: [{platform}]\n      notify: testing\n"
                    )
                    .into_bytes(),
                }],
            )
            .unwrap();
        db.execute(
            "UPDATE projects SET config_source='workspace' WHERE id='p'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            reconcile(orch, db, "p").await.unwrap().as_deref(),
            Some(seeded.sha())
        );
        // A manual answer at this code under this configuration finishes the
        // publication's intent, but is no run armed on main.
        let schema = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
        db.execute(
            format!("INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
              job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
              config_source,config_project_id,config_store_sha)
             VALUES('manual-answer','p','{code}','tree','unit','inputs','environment',
              0,'passed',1,1,'parser',?1,1,1,'main:p','manual','','executor',?2,'full',0,'workspace','p',?3)"),
            (schema, platform, seeded.sha()),
        ).await.unwrap();
        let repo_path = fixture.repo.to_str().unwrap();
        let pending = || async {
            db.query_opt_text(
                "SELECT pending_sha FROM workspace_config_cadence WHERE project_id='p'",
                (),
            )
            .await
            .unwrap()
        };

        run_pass(
            orch,
            "p",
            repo_path,
            "main",
            Trigger::Startup.into(),
            &LaneScope::All,
        )
        .await
        .unwrap();
        assert_eq!(
            pending().await,
            None,
            "the ordinary pass settled the intent"
        );
        assert!(
            orch.main_cadence.lock().unwrap().in_flight("p").is_none(),
            "a settled ordinary pass offers no lane"
        );
        assert_eq!(dispatch_tests::take(orch), Vec::new());

        db.execute(
            "UPDATE workspace_config_cadence SET pending_sha=?1 WHERE project_id='p'",
            (seeded.sha(),),
        )
        .await
        .unwrap();
        let backstop = Reason::from(Trigger::ScheduledBackstop);
        run_pass(orch, "p", repo_path, "main", backstop, &LaneScope::All)
            .await
            .unwrap();
        assert_eq!(
            pending().await,
            None,
            "the publication bookkeeping still ran"
        );
        let mut dispatched = Vec::new();
        for _ in 0..600 {
            dispatched = dispatch_tests::take(orch);
            if !dispatched.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(dispatched.len(), 1, "the independent pass offered the lane");
        let dispatched = &dispatched[0];
        assert_eq!(dispatched.consumer, "main_cadence");
        assert_eq!(
            dispatched.purpose,
            crate::fleet::purpose::PurposeKey::main_cadence("p", "unit", platform).to_string()
        );
        assert!(dispatched.whole_suite && dispatched.retry);
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn published_head_and_pending_intent_survive_lost_notification() {
        let mut fixture = crate::projects::default_branch::testing::fixture().await;
        fixture.orch.jj_binary_path =
            cairn_vcs::jj::testing::resolve_jj().expect("real jj is required for cadence ancestry");
        let git = |args: &[&str]| {
            let output = cairn_platform::env::git()
                .args(args)
                .current_dir(&fixture.repo)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["commit", "--allow-empty", "-q", "-m", "prior main"]);
        let prior_code = git(&["rev-parse", "HEAD"]);
        git(&["commit", "--allow-empty", "-q", "-m", "current main"]);
        let code = git(&["rev-parse", "HEAD"]);
        let jj = cairn_core_base::jj::environment(
            &fixture.orch.jj_binary_path,
            &fixture.orch.config_dir,
        );
        let canonical_repository = cairn_core_base::jj::coordinate_repository(
            &jj,
            &fixture.orch.config_dir,
            &fixture.repo,
        )
        .unwrap();
        assert_ne!(canonical_repository, fixture.repo);
        assert!(super::super::main_chain(&fixture.orch, &fixture.repo, &code).is_err());
        assert!(
            super::super::main_chain(&fixture.orch, &canonical_repository, &code)
                .unwrap()
                .depth(&prior_code)
                .is_some()
        );
        let orch = &fixture.orch;
        let db = &orch.db.local;
        let principal = PrincipalRef::Machine {
            device_id: "cadence-test".into(),
        };
        let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
        db.execute(
            "UPDATE projects SET config_source='workspace' WHERE id='p'",
            (),
        )
        .await
        .unwrap();
        let initial = store.snapshot().unwrap();
        assert_eq!(
            reconcile(orch, db, "p").await.unwrap().as_deref(),
            Some(initial.sha())
        );
        record_pass(db, "p", code.as_str(), initial.sha())
            .await
            .unwrap();
        acknowledge(db, "p", initial.sha()).await.unwrap();
        let write = |path: &str, bytes: &[u8]| StoreEffect::Write {
            path: path.into(),
            bytes: bytes.to_vec(),
        };
        // CAS commits, then the process dies before the notifier runs.
        let changed = store
            .transaction(
                initial.sha(),
                &principal,
                "add check",
                &[write(
                    "config.yaml",
                    b"checks:\n  unit:\n    command: 'true'\n  write-only:\n    command: 'true'\n  review-only:\n    command: 'true'\n",
                )],
            )
            .unwrap();
        record_pass(db, "p", code.as_str(), changed.sha())
            .await
            .unwrap();
        record_pass(db, "p", code.as_str(), changed.sha())
            .await
            .unwrap();
        let prior = db.query_opt(
            format!("SELECT previous_code_sha,previous_config_sha FROM workspace_config_cadence_passes WHERE project_id='p' AND code_sha='{code}' AND config_sha=?1"),
            (changed.sha().to_string(),), |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        ).await.unwrap().unwrap();
        assert_eq!(
            prior,
            (Some(code.as_str().into()), Some(initial.sha().into()))
        );
        let expected = changed.sha().to_string();
        assert_eq!(
            reconcile(orch, db, "p").await.unwrap(),
            Some(expected.clone())
        );
        assert_eq!(reconcile(orch, db, "p").await.unwrap(), Some(expected));
        let lanes = vec![("unit".to_string(), "linux".to_string())];
        prepare_lanes(db, "p", changed.sha(), code.as_str(), &lanes)
            .await
            .unwrap();
        // Simulated crash after slots.offer: no durable result exists, and all
        // memory from the offer is gone. Restart still owes ConfigChanged.
        assert!(!settle(orch, db, "p").await.unwrap());
        assert_eq!(
            reconcile(orch, db, "p").await.unwrap().as_deref(),
            Some(changed.sha())
        );
        prepare_lanes(db, "p", changed.sha(), code.as_str(), &lanes)
            .await
            .unwrap();
        assert!(!settle(orch, db, "p").await.unwrap());
        // An older pass cannot consume a newer intent, even at unchanged code.
        acknowledge(db, "p", initial.sha()).await.unwrap();
        assert_eq!(
            reconcile(orch, db, "p").await.unwrap().as_deref(),
            Some(changed.sha())
        );
        let recipe = store
            .transaction(
                changed.sha(),
                &principal,
                "recipe",
                &[write("recipes/demo.yaml", b"recipe")],
            )
            .unwrap();
        assert_eq!(
            reconcile(orch, db, "p").await.unwrap().as_deref(),
            Some(recipe.sha())
        );
        acknowledge(db, "p", changed.sha()).await.unwrap();
        assert_eq!(
            reconcile(orch, db, "p").await.unwrap().as_deref(),
            Some(recipe.sha())
        );
        prepare_lanes(db, "p", recipe.sha(), code.as_str(), &lanes)
            .await
            .unwrap();
        // A config-change pass must permit reuse so the resulting exact-target
        // alias below can discharge durable intent without re-executing the lane.
        let revision = ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: recipe.sha().into(),
        };
        use super::super::Trigger;
        record_pass(db, "p", code.as_str(), recipe.sha())
            .await
            .unwrap();
        assert!(!config_only_reuse(
            orch,
            &canonical_repository,
            db,
            Trigger::ConfigChanged,
            &revision,
            code.as_str(),
            "unit",
            "linux",
            "inputs"
        )
        .await
        .unwrap());
        for trigger in [
            Trigger::Startup,
            Trigger::Heartbeat,
            Trigger::Merge,
            Trigger::DebtSettled,
        ] {
            assert!(!config_only_reuse(
                orch,
                &canonical_repository,
                db,
                trigger,
                &revision,
                code.as_str(),
                "unit",
                "linux",
                "inputs"
            )
            .await
            .unwrap());
        }
        assert!(!config_only_reuse(
            orch,
            &canonical_repository,
            db,
            Trigger::ConfigChanged,
            &ConfigRevision::InTreeCommit(code.as_str().into()),
            code.as_str(),
            "unit",
            "linux",
            "inputs"
        )
        .await
        .unwrap());
        let schema = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
        db.execute(
            format!("INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
              job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
              config_source,config_project_id,config_store_sha)
             VALUES('source','p','{prior_code}','tree','unit','inputs','environment',
              0,'passed',1,1,'parser',?1,1,1,'main:p','manual','','executor','linux','full',0,'workspace','p',?2)"),
            (schema,changed.sha()),
        ).await.unwrap();
        // Direct main evidence admits a config-only transition at identical code.
        for (id, cadence) in [
            ("direct-main", "main"),
            ("write-only", "write"),
            ("review-only", "review"),
        ] {
            db.execute(
                format!("INSERT INTO check_result_observations
                 (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                  exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
                  job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
                  config_source,config_project_id,config_store_sha)
                 VALUES(?1,'p','{code}','tree',?1,'inputs','environment',
                  0,'passed',1,1,'parser',?2,1,1,'main:p',?3,'','executor','linux','full',0,'workspace','p',?4)"),
                (id, schema, cadence, changed.sha()),
            ).await.unwrap();
        }
        assert!(config_only_reuse(
            orch,
            &canonical_repository,
            db,
            Trigger::ConfigChanged,
            &revision,
            code.as_str(),
            "direct-main",
            "linux",
            "inputs"
        )
        .await
        .unwrap());
        assert!(!config_only_reuse(
            orch,
            &canonical_repository,
            db,
            Trigger::ConfigChanged,
            &revision,
            code.as_str(),
            "direct-main",
            "linux",
            "changed-inputs"
        )
        .await
        .unwrap());
        for check in ["write-only", "review-only"] {
            assert!(!config_only_reuse(
                orch,
                &canonical_repository,
                db,
                Trigger::ConfigChanged,
                &revision,
                code.as_str(),
                check,
                "linux",
                "inputs"
            )
            .await
            .unwrap());
        }
        // A shared waiter preserves main authority even when another cadence
        // produced the physical observation.
        let chain = super::super::MainChain::from_log(code.as_str());
        let names = |executor: &str| executor.to_string();
        for check in ["direct-main", "write-only", "review-only"] {
            let lane = super::super::CadenceLane {
                check: check.into(),
                platform: "linux".into(),
                notify: String::new(),
                verdict: super::super::LaneVerdict::Exit,
            };
            let adopted = vec![check.to_string()];
            let row = super::super::latest_complete_row(
                db,
                "p",
                "demo",
                &lane,
                super::super::RowFilter {
                    input_hash: Some("inputs"),
                    workspace_project: Some("p"),
                    main_chain: Some(&chain),
                    adopted_observations: Some(&adopted),
                    ..Default::default()
                },
                &names,
            )
            .await
            .unwrap();
            assert!(row.is_some(), "accepted cadence waiter lost coverage");
        }
        // Off-chain, non-adopted source rows cannot discharge a main intent,
        // even when an alias exactly names the pending code and configuration.
        for check in ["write-only", "review-only"] {
            prepare_lanes(
                db,
                "p",
                recipe.sha(),
                code.as_str(),
                &[(check.into(), "linux".into())],
            )
            .await
            .unwrap();
            db.execute(
                format!("INSERT INTO check_result_workspace_aliases
                 (project_id,commit_sha,config_store_sha,check_name,environment_fingerprint,result_schema_version,
                  source_observation_id,tree_hash,input_hash,disposition,evaluated_at)
                 VALUES('p','{code}',?1,?2,'environment',?3,?2,'target-tree','inputs','cached',2)"),
                (recipe.sha(), check, schema),
            ).await.unwrap();
            assert!(!settle(orch, db, "p").await.unwrap());
        }
        prepare_lanes(db, "p", recipe.sha(), code.as_str(), &lanes)
            .await
            .unwrap();
        // A source verdict alone has no target provenance.
        assert!(!settle(orch, db, "p").await.unwrap());
        db.execute(
            format!("INSERT INTO check_result_workspace_aliases
             (project_id,commit_sha,config_store_sha,check_name,environment_fingerprint,result_schema_version,
              source_observation_id,tree_hash,input_hash,disposition,evaluated_at)
             VALUES('p','{code}',?1,'unit','environment',?2,'source','target-tree','inputs','cached',2)"),
            (recipe.sha(),schema),
        ).await.unwrap();
        // The alias proves MAIN coverage at this exact code under the prior
        // config, even when the original observation came from another commit.
        let next_revision = ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: "next-config".into(),
        };
        record_pass(db, "p", code.as_str(), "next-config")
            .await
            .unwrap();
        assert!(config_only_reuse(
            orch,
            &canonical_repository,
            db,
            Trigger::ConfigChanged,
            &next_revision,
            code.as_str(),
            "unit",
            "linux",
            "inputs"
        )
        .await
        .unwrap());
        // A coalesced merge has no same-code predecessor, even with cached inputs.
        record_pass(db, "p", "new-code", "merged-config")
            .await
            .unwrap();
        let merged = ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: "merged-config".into(),
        };
        assert!(!config_only_reuse(
            orch,
            &canonical_repository,
            db,
            Trigger::ConfigChanged,
            &merged,
            "new-code",
            "unit",
            "linux",
            "inputs"
        )
        .await
        .unwrap());
        assert!(!config_only_reuse(
            orch,
            &canonical_repository,
            db,
            Trigger::Heartbeat,
            &next_revision,
            code.as_str(),
            "unit",
            "linux",
            "inputs"
        )
        .await
        .unwrap());
        assert!(settle(orch, db, "p").await.unwrap());
        assert_eq!(reconcile(orch, db, "p").await.unwrap(), None);
        let recipe_only = store
            .transaction(
                recipe.sha(),
                &principal,
                "another recipe",
                &[write("recipes/demo.yaml", b"next")],
            )
            .unwrap();
        assert_eq!(reconcile(orch, db, "p").await.unwrap(), None);
        let mut config = recipe_only.file("config.yaml").unwrap().unwrap();
        config.extend_from_slice(
            b"\ncontribution:\n  checks:\n    - name: pre-publish\n      command: 'true'\n",
        );
        let contribution_only = store
            .transaction(
                recipe_only.sha(),
                &principal,
                "contribution policy",
                &[write("config.yaml", &config)],
            )
            .unwrap();
        assert_ne!(contribution_only.sha(), recipe_only.sha());
        assert_eq!(
            projection(&recipe_only).unwrap(),
            projection(&contribution_only).unwrap(),
            "contribution-only publication must not change the checks projection"
        );
        assert_eq!(reconcile(orch, db, "p").await.unwrap(), None);

        // A later ordinary detector must keep the effective-input coverage,
        // rather than undoing the publication pass's reuse at the next startup.
        let unrelated = store
            .transaction(
                contribution_only.sha(),
                &principal,
                "another check",
                &[write(
                    "config.yaml",
                    b"checks:\n  unit:\n    command: 'true'\n  other:\n    command: 'true'\n",
                )],
            )
            .unwrap();
        for (sha, triggers) in [
            (
                recipe_only.sha(),
                vec![Trigger::Startup, Trigger::Heartbeat, Trigger::Merge],
            ),
            (
                unrelated.sha(),
                vec![Trigger::ConfigChanged, Trigger::Startup, Trigger::Heartbeat],
            ),
        ] {
            let revision = ConfigRevision::WorkspaceCommit {
                project_id: "p".into(),
                sha: sha.into(),
            };
            if sha == unrelated.sha() {
                assert_eq!(
                    reconcile(orch, db, "p").await.unwrap().as_deref(),
                    Some(sha)
                );
            }
            prepare_lanes(db, "p", sha, code.as_str(), &lanes)
                .await
                .unwrap();
            for trigger in triggers {
                let context = super::super::PassContext {
                    project_id: "p",
                    project_key: "demo",
                    repo_path: fixture.repo.to_str().unwrap(),
                    default_branch: "main",
                    repository: &canonical_repository,
                    commit: code.as_str(),
                    governing_revision: &revision,
                    trigger,
                    independent: false,
                };
                let lane = super::super::CadenceLane {
                    check: "unit".into(),
                    platform: "linux".into(),
                    notify: String::new(),
                    verdict: super::super::LaneVerdict::Exit,
                };
                let attempt = super::super::attempt_lane(
                    orch,
                    db.clone(),
                    &context,
                    &lane,
                    Ok(super::super::CheckContractSnapshot::for_cadence_test(
                        orch, "linux",
                    )),
                )
                .await;
                let super::super::LaneAttempt::Covered(row) = attempt else {
                    panic!("unchanged effective inputs did not cover {trigger:?}");
                };
                assert_eq!(row.id, "source");
                assert_eq!(row.cadence, "manual");
                assert_eq!(row.commit, prior_code);
                assert_eq!(
                    row.governing_revision,
                    Some(ConfigRevision::WorkspaceCommit {
                        project_id: "p".into(),
                        sha: changed.sha().into(),
                    })
                );
                assert_eq!(db.query_opt_text(
                    format!("SELECT source_observation_id FROM check_result_workspace_aliases
                     WHERE project_id='p' AND commit_sha='{code}' AND config_store_sha=?1 AND check_name='unit'"),
                    (sha.to_string(),),
                ).await.unwrap().as_deref(), Some("source"));
            }
            assert_eq!(settle(orch, db, "p").await.unwrap(), sha == unrelated.sha());
        }
        assert_eq!(
            db.query_opt_text("SELECT id FROM check_requests LIMIT 1", (),)
                .await
                .unwrap(),
            None,
            "covered passes submitted execution"
        );
        let setup = store
            .transaction(
                unrelated.sha(),
                &principal,
                "preparation",
                &[write(
                    "config.yaml",
                    b"checks:\n  unit:\n    command: 'true'\nsetupCommands: [prepare]\n",
                )],
            )
            .unwrap();
        assert_eq!(
            reconcile(orch, db, "p").await.unwrap().as_deref(),
            Some(setup.sha())
        );
        // A populate/noncacheable contract still finishes its intent after a
        // fresh exact-target run, but that result must never become cache evidence.
        prepare_lanes(db, "p", setup.sha(), code.as_str(), &lanes)
            .await
            .unwrap();
        db.execute(
            format!("INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
              job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
              config_source,config_project_id,config_store_sha)
             VALUES('noncacheable','p','{code}','tree','unit','fresh-only','environment',
              0,'passed',1,0,'parser',?1,3,1,'main:p','main','','executor','linux','full',0,'workspace','p',?2)"),
            (schema, setup.sha()),
        ).await.unwrap();
        let revision = ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: setup.sha().into(),
        };
        let context = super::super::PassContext {
            project_id: "p",
            project_key: "demo",
            repository: &canonical_repository,
            repo_path: fixture.repo.to_str().unwrap(),
            default_branch: "main",
            commit: code.as_str(),
            governing_revision: &revision,
            trigger: Trigger::ConfigChanged,
            independent: false,
        };
        let lane = super::super::CadenceLane {
            check: "unit".into(),
            platform: "linux".into(),
            notify: String::new(),
            verdict: super::super::LaneVerdict::Exit,
        };
        let wrong_repository = super::super::PassContext {
            repository: &fixture.repo,
            ..context
        };
        assert!(super::super::workspace_complete_row(
            orch,
            db,
            &wrong_repository,
            &lane,
            None,
            Some(setup.sha()),
            super::super::WorkspaceEvidence::Completion,
        )
        .await
        .is_err());
        assert!(super::super::workspace_complete_row(
            orch,
            db,
            &context,
            &lane,
            Some("fresh-only"),
            Some(setup.sha()),
            super::super::WorkspaceEvidence::Reuse,
        )
        .await
        .unwrap()
        .is_none());
        db.execute(
            format!("INSERT INTO check_result_workspace_aliases
             (project_id,commit_sha,config_store_sha,check_name,environment_fingerprint,result_schema_version,
              source_observation_id,tree_hash,input_hash,disposition,evaluated_at)
             VALUES('p','{code}',?1,'unit','environment',?2,'noncacheable','tree','fresh-only','cached',4)"),
            (initial.sha(), schema),
        ).await.unwrap();
        assert!(
            super::super::workspace_complete_row(
                orch,
                db,
                &context,
                &lane,
                None,
                Some(initial.sha()),
                super::super::WorkspaceEvidence::Completion,
            )
            .await
            .unwrap()
            .is_none(),
            "nonreusable alias or wrong fresh target finished intent"
        );
        // Later baseline findings may change a newly resolved reuse identity,
        // but cannot change whether the exact pending target was evaluated.
        prepare_lanes(db, "p", setup.sha(), code.as_str(), &lanes)
            .await
            .unwrap();
        let mut later_contract =
            super::super::CheckContractSnapshot::for_cadence_test(orch, "linux");
        later_contract.context.input_hash = "later-baseline-findings".into();
        assert!(super::super::workspace_complete_row(
            orch,
            db,
            &context,
            &lane,
            Some(&later_contract.context.input_hash),
            Some(setup.sha()),
            super::super::WorkspaceEvidence::Reuse,
        )
        .await
        .unwrap()
        .is_none());
        assert!(settle(orch, db, "p").await.unwrap());
        acknowledge(db, "p", setup.sha()).await.unwrap();
        let bad = store
            .transaction(
                setup.sha(),
                &principal,
                "invalid config",
                &[write("config.yaml", b"checks: [")],
            )
            .unwrap();
        assert!(reconcile(orch, db, "p").await.is_err());
        // A failed projection still arms the ordinary strict diagnostic pass,
        // rather than silently dropping boot/heartbeat work.
        super::super::spawn_all_current(orch, super::super::Trigger::Heartbeat).await;
        let flight = orch.main_cadence.lock().unwrap().in_flight("p").unwrap();
        assert!(flight.resolving.is_some());
        assert!(flight.lanes.is_empty());
        let failure = super::super::run_pass(
            orch,
            "p",
            fixture.repo.to_str().unwrap(),
            "main",
            super::super::Trigger::ConfigChanged.into(),
            &super::super::LaneScope::All,
        )
        .await
        .unwrap_err();
        assert!(!failure.cause.is_empty());
        let cursor = db
            .query_opt_text(
                "SELECT reconciled_sha FROM workspace_config_cadence WHERE project_id='p'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(cursor.as_deref(), Some(setup.sha()));
        assert_ne!(bad.sha(), setup.sha());
    }
}
