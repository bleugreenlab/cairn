use super::*;
use crate::incident_sources::{self as store, IncidentSource, SourceDraft};
use cairn_core_base::storage::DbResult;

pub async fn capture(
    db: &LocalDb,
    project: &str,
    lane: &CadenceLane,
    commit: Option<&str>,
    verdict: &CadenceVerdict,
    attempted: &Attempted,
    at: i64,
) -> DbResult<Option<String>> {
    if matches!(
        verdict,
        CadenceVerdict::Cancelled { .. }
            | CadenceVerdict::Withdrawn { .. }
            | CadenceVerdict::AwaitingAdoption { .. }
            | CadenceVerdict::ConfigurationWarning { .. }
    ) {
        return Ok(None);
    }
    let event = verdict
        .row()
        .map(|r| format!("observation:{}", r.id))
        .unwrap_or_else(|| format!("attempt:{}", attempted.event_id));
    let (class, cause) = match verdict {
        CadenceVerdict::Death { cause, .. } => (Some("death".into()), Some(cause.clone())),
        CadenceVerdict::NoVerdict { cause, .. } => (Some("no-verdict".into()), Some(cause.clone())),
        _ => (None, None),
    };
    store::enqueue_source(
        db,
        project,
        &SourceDraft {
            event_key: event.clone(),
            observation_id: verdict.row().map(|r| r.id.clone()),
            check_name: lane.check.clone(),
            platform: lane.platform.clone(),
            commit_sha: commit.map(str::to_string),
            notify: Some(lane.notify.clone()),
            lane_kind: Some(
                match lane.verdict {
                    LaneVerdict::PerTest => "per-test",
                    LaneVerdict::Exit => "exit",
                }
                .into(),
            ),
            cause_class: class,
            cause,
        },
        at / 1000,
    )
    .await?;
    Ok(Some(event))
}

pub async fn retry(host: &Host, db: &LocalDb) {
    let sources = match store::pending_sources(db, 20, now_ms() / 1000).await {
        Ok(sources) => sources,
        Err(error) => {
            log::error!("main incident source scan failed: {error}");
            return;
        }
    };
    for source in sources {
        match prepare(host, db, &source).await {
            Ok((note, _)) => {
                if filing_notice_due(host, &source.project_id, &note, now_ms()) {
                    let notify = failure_notify(host, db, &source).await;
                    deliver(host, db, &source.project_id, &notify, &note).await;
                }
            }
            Err(error) => {
                let message = preparation_failed(db, &source, &error).await;
                let notify = failure_notify(host, db, &source).await;
                if filing_notice_due(host, &source.project_id, &message, now_ms()) {
                    deliver(host, db, &source.project_id, &notify, &message).await;
                }
            }
        }
    }
}

pub async fn revisit_held(
    host: &Host,
    db: &LocalDb,
    project: &str,
    lane: &CadenceLane,
    current: Option<&str>,
) -> String {
    let sources = match store::held_sources(db, project, &lane.check, &lane.platform).await {
        Ok(sources) => sources,
        Err(error) => {
            log::error!("main incident held-source scan failed: {error}");
            return format!("\nReds held for corroboration on this lane could not be re-read: {error}. They stay held, and the heartbeat decides them when their wait ends.\n");
        }
    };
    let mut out = String::new();
    for source in sources
        .iter()
        .filter(|source| Some(source.draft.event_key.as_str()) != current)
    {
        match prepare(host, db, source).await {
            Ok((note, still_held)) => {
                if !still_held || note.contains("Durable main incidents") {
                    out.push_str(&note);
                }
            }
            Err(error) => {
                out.push('\n');
                out.push_str(&preparation_failed(db, source, &error).await);
                out.push('\n');
            }
        }
    }
    out
}

async fn preparation_failed(db: &LocalDb, source: &IncidentSource, error: &str) -> String {
    let mut message = format!(
        "FAIL-TO-FILE: main incident source {} could not be prepared: {error}; retained for retry. Held observation: {}.",
        source.draft.event_key,
        source.draft.observation_id.as_deref().unwrap_or("none (row-less source)")
    );
    if let Err(error) = store::finish_source(
        db,
        &source.project_id,
        &source.draft.event_key,
        Some(error.to_string()),
        now_ms() / 1000,
    )
    .await
    {
        log::error!("could not record main incident source retry error: {error}");
    }
    match store::source_health(
        db,
        Some(&source.project_id),
        Some(&source.draft.event_key),
        now_ms() / 1000,
    )
    .await
    {
        Ok(health) if health.backlogged() => message.push_str(&format!("\n{health}")),
        _ => {}
    }
    log::error!("{message}");
    message
}

async fn failure_notify(host: &Host, db: &LocalDb, source: &IncidentSource) -> String {
    if let Some(notify) = &source.draft.notify {
        return notify.clone();
    }
    if let Ok(Some(repo_path)) = db
        .query_opt_text(
            "SELECT repo_path FROM projects WHERE id=?1",
            (source.project_id.clone(),),
        )
        .await
    {
        let repo = PathBuf::from(repo_path);
        if let (Some(commit), Some(observation)) =
            (&source.draft.commit_sha, &source.draft.observation_id)
        {
            if let Ok(Some(revision)) = observation_revision(db, observation).await {
                if let Ok(loaded) = host
                    .checks_contract(db, &source.project_id, &repo, commit, &revision)
                    .await
                {
                    if let Some(cadence) = loaded
                        .contract
                        .checks
                        .get(&source.draft.check_name)
                        .and_then(|check| check.main_cadence.as_ref())
                    {
                        return cadence.notify.clone();
                    }
                }
            }
        }
        let Ok(context) = host.project_source(db, &source.project_id).await else {
            return "testing".into();
        };
        if context.is_workspace() {
            return "testing".into();
        }
        let current = tokio::task::spawn_blocking(move || context.settings_in_force()).await;
        match current {
            Ok(Ok(settings)) => {
                if let Some(cadence) = settings
                    .checks
                    .as_ref()
                    .and_then(|checks| checks.get(&source.draft.check_name))
                    .and_then(|check| check.main_cadence.as_ref())
                {
                    return cadence.notify.clone();
                }
            }
            Ok(Err(error)) => log::warn!(
                "main incident for project {}: live configuration unavailable for notification routing: {error}",
                source.project_id
            ),
            Err(error) => log::warn!(
                "main incident for project {}: reading live configuration for notification routing failed: {error}",
                source.project_id
            ),
        }
    }
    "testing".into()
}

async fn recorded_counts(
    host: &Host,
    db: &LocalDb,
    source: &IncidentSource,
    repo: &Path,
    observation: &str,
) -> Result<Vec<String>, String> {
    let draft = &source.draft;
    if let (Some(revision), Some(commit)) = (
        observation_revision(db, observation).await?,
        draft.commit_sha.as_deref(),
    ) {
        let loaded = host
            .checks_contract(db, &source.project_id, repo, commit, &revision)
            .await;
        if let Some(check) = loaded
            .as_ref()
            .ok()
            .and_then(|loaded| loaded.contract.checks.get(&draft.check_name))
        {
            return Ok(lane_counts(check, &draft.platform));
        }
    }
    // WHY: without the contract, only the row's own architecture is known to count. Reading every
    // architecture could release or file a held red on evidence the check does not accept.
    let arch = db
        .query_opt_text(
            "SELECT verdict_arch FROM check_result_observations WHERE id=?1 AND verdict_arch IS NOT NULL",
            (observation.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(arch
        .map(|arch| format!("{}/{arch}", draft.platform))
        .into_iter()
        .collect())
}

#[doc(hidden)]
pub async fn prepare(
    host: &Host,
    db: &LocalDb,
    source: &IncidentSource,
) -> Result<(String, bool), String> {
    let draft = &source.draft;
    let (key, repo_path) = db
        .query_one(
            "SELECT key,repo_path FROM projects WHERE id=?1",
            (source.project_id.clone(),),
            |r| Ok((r.text(0)?, r.text(1)?)),
        )
        .await
        .map_err(|e| e.to_string())?;
    let loaded = if let Some(observation) = draft.observation_id.as_deref() {
        match observation_revision(db, observation).await? {
            Some(revision)
                if matches!(revision, ConfigRevision::WorkspaceCommit { .. })
                    || draft.lane_kind.is_none()
                    || draft.notify.is_none() =>
            {
                Some(
                    host.checks_contract(
                        db,
                        &source.project_id,
                        Path::new(&repo_path),
                        draft
                            .commit_sha
                            .as_deref()
                            .ok_or_else(|| "source commit unavailable".to_string())?,
                        &revision,
                    )
                    .await
                    .map_err(|e| {
                        format!("cannot read source governing revision's check contract: {e:?}")
                    })?,
                )
            }
            _ => None,
        }
    } else {
        None
    };
    let counts = match (&loaded, draft.observation_id.as_deref()) {
        (Some(loaded), _) => loaded
            .contract
            .checks
            .get(&draft.check_name)
            .map(|check| lane_counts(check, &draft.platform))
            .unwrap_or_default(),
        (None, Some(observation)) => {
            recorded_counts(host, db, source, Path::new(&repo_path), observation).await?
        }
        (None, None) => Vec::new(),
    };
    let (kind, notify) = if let Some(loaded) = loaded {
        let check = loaded
            .contract
            .checks
            .get(&draft.check_name)
            .ok_or_else(|| "source check absent from its immutable contract".to_string())?;
        let cadence = check.main_cadence.as_ref().ok_or_else(|| {
            "source check has no main cadence in its immutable contract".to_string()
        })?;
        (LaneVerdict::of(check), cadence.notify.clone())
    } else {
        match (draft.lane_kind.as_deref(), draft.notify.as_deref()) {
            (Some(kind), Some(notify)) => (
                match kind {
                    "per-test" => LaneVerdict::PerTest,
                    "exit" => LaneVerdict::Exit,
                    other => return Err(format!("unknown recorded lane kind {other}")),
                },
                notify.to_string(),
            ),
            _ => return Err("source governing revision unknown (legacy observation)".into()),
        }
    };
    let lane = CadenceLane {
        counts,
        compile_evidence: false,
        check: draft.check_name.clone(),
        platform: draft.platform.clone(),
        notify: notify.clone(),
        verdict: kind,
    };
    let names = |executor: &str| host.fleet().executor_name_for_text(executor);
    let verdict = if let Some(id) = &draft.observation_id {
        kind.classify(load_row(db, &key, id, &names).await?)
    } else {
        match draft.cause_class.as_deref() {
            Some("death") => CadenceVerdict::Death {
                row: None,
                cause: draft
                    .cause
                    .clone()
                    .unwrap_or_else(|| "diagnostic unavailable".into()),
            },
            Some("no-verdict") => CadenceVerdict::NoVerdict {
                row: None,
                cause: draft
                    .cause
                    .clone()
                    .unwrap_or_else(|| "diagnostic unavailable".into()),
            },
            _ => return Err("row-less source has no recorded outcome classification".into()),
        }
    };
    let repo = {
        let jj_bin = host.jj_binary_path().to_string();
        let config = host.config_dir().to_path_buf();
        let root = PathBuf::from(repo_path);
        tokio::task::spawn_blocking(move || {
            let jj = cairn_core_base::jj::environment(&jj_bin, &config);
            cairn_core_base::jj::coordinate_repository(&jj, &config, &root)
        })
        .await
        .map_err(|e| e.to_string())?
    };
    let chain = repo
        .as_ref()
        .ok()
        .zip(draft.commit_sha.as_deref())
        .and_then(|(repo, commit)| main_chain(host, repo, commit).ok());
    let comparison = comparison_for(
        db,
        &source.project_id,
        &key,
        &lane,
        verdict.row(),
        chain.as_ref(),
        &names,
    )
    .await;
    let bracket = match (comparison.previous(), &repo) {
        (Some(previous), Ok(repo)) => {
            merge_bracket(
                host,
                db,
                &source.project_id,
                &key,
                repo,
                &previous.commit,
                draft.commit_sha.as_deref().unwrap_or("unresolved"),
            )
            .await
        }
        (_, Err(error)) => Bracket {
            unavailable: Some(error.clone()),
            ..Default::default()
        },
        _ => Bracket::default(),
    };
    let report = CadenceReport {
        check: &draft.check_name,
        platform: &draft.platform,
        counts: &lane.counts,
        kind,
        commit: draft.commit_sha.as_deref(),
        verdict: &verdict,
        comparison: &comparison,
        bracket: &bracket,
        now_ms: now_ms(),
        rearmed: None,
    };
    Ok(incident_note(
        host,
        db,
        &source.project_id,
        &key,
        &notify,
        &report,
        Some((&draft.event_key, source.created_at * 1000)),
    )
    .await)
}
