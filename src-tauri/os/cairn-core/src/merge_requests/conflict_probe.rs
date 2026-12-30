use crate::orchestrator::{
    base_advance::{load_project_default_branch, preparation, regenerate},
    conflict_wake, Orchestrator,
};
use cairn_core_base::merge_requests::conflict::StoreView;
use cairn_core_base::merge_requests::conflict_probe::ProbeOutcome;
use cairn_core_base::merge_requests::snapshot::ConflictObservation;
use cairn_core_base::storage::LocalDb;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub async fn settle(orch: &Orchestrator, observed: &ConflictObservation, job_id: &str) {
    if observed.ticket == 0 {
        return;
    }
    let verified = observed
        .verified
        .get_or_init(|| async {
            observed.verification_runs.record();
            let (binary, config, repo, branch, target, source, base) = (
                orch.jj_binary_path.clone(),
                orch.config_dir.clone(),
                observed.repo_path.clone(),
                observed.branch.clone(),
                observed.target.clone(),
                observed.source.clone(),
                observed.base.clone(),
            );
            tokio::task::spawn_blocking(move || {
                let view = StoreView::capture(&binary, &config, &repo);
                view.bookmark_commit(&branch).as_deref() == Some(source.as_str())
                    && view.bookmark_commit(&target).as_deref() == Some(base.as_str())
            })
            .await
            .unwrap_or(false)
        })
        .await;
    if !verified {
        return;
    }
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return;
    };
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&observed.repo_path));
    match crate::orchestrator::base_advance::preparation::held_by_parent_conflict(
        &db,
        &store,
        &observed.branch,
        &observed.target,
    )
    .await
    {
        Ok(None) => {}
        Ok(Some(_)) | Err(_) => return,
    }
    if let Err(error) = observe(orch, &db, observed, &store).await {
        log::warn!("PR conflict observation failed: {error}");
    }
}

async fn regenerable_only(
    orch: &Orchestrator,
    db: &LocalDb,
    store: &Path,
    observation: &ConflictObservation,
) -> bool {
    if !matches!(
        load_project_default_branch(db, &orch.config_dir, &observation.project_id).await,
        Ok(Some(default)) if default == observation.target
    ) {
        return false;
    }
    let Ok(config) = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
        db,
        &orch.config_dir,
        &observation.project_id,
    )
    .await
    else {
        return false;
    };
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir)
        .with_operation_budget(Duration::from_secs(5));
    let (store, base) = (store.to_path_buf(), observation.base.clone());
    let read = tokio::task::spawn_blocking(move || {
        preparation::regenerate_rules_at(&config, &jj, &store, &base)
    });
    matches!(
        tokio::time::timeout(Duration::from_secs(5), read).await,
        Ok(Ok(rules)) if observation.probe.paths.iter().all(|path| rules.covers(path))
    )
}

async fn observe(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    observed: &ConflictObservation,
    store: &Path,
) -> Result<(), String> {
    let probe = &observed.probe;
    if probe.excludes_observation() {
        return Ok(());
    }
    let observation = conflict_wake::Observation {
        project_id: &observed.project_id,
        branch: &observed.branch,
        source_head: &observed.source,
        base_head: &observed.base,
        paths: &probe.paths,
        detail: probe.detail.as_deref(),
    };
    let ticket = observed.ticket;
    if probe.outcome == ProbeOutcome::Conflicting && !probe.paths.is_empty() {
        if regenerable_only(orch, db, store, observed).await {
            regenerate::schedule_recovery(
                orch,
                db.clone(),
                (
                    store.to_path_buf(),
                    observed.project_id.clone(),
                    observed.branch.clone(),
                ),
                regenerate::Recovery {
                    target: observed.target.clone(),
                    source: observed.source.clone(),
                    base: observed.base.clone(),
                    paths: probe.paths.clone(),
                    ticket,
                },
            );
            return Ok(());
        }
        conflict_wake::observe_ordered(orch, db, observation, ticket).await
    } else if observed.provider_conflicting {
        conflict_wake::observe_ordered(
            orch,
            db,
            conflict_wake::Observation {
                paths: &[],
                detail: Some(
                    "The provider reports a conflict; conflict paths could not be computed.",
                ),
                ..observation
            },
            ticket,
        )
        .await
    } else if probe.outcome == ProbeOutcome::Clean {
        conflict_wake::clean_ordered(
            orch,
            db,
            observation.project_id,
            observation.branch,
            observation.source_head,
            observation.base_head,
            ticket,
        )
        .await
    } else {
        Ok(())
    }
}
