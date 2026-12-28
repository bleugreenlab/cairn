use super::*;
use crate::execution::main_incidents_store::{self as store, IncidentSource, SourceDraft};
use cairn_core_base::storage::DbResult;

pub(super) async fn capture(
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

pub(super) async fn retry(orch: &Orchestrator, db: &LocalDb) {
    let sources = match store::pending_sources(db, 20, now_ms() / 1000).await {
        Ok(sources) => sources,
        Err(error) => {
            log::error!("main incident source scan failed: {error}");
            return;
        }
    };
    for source in sources {
        match prepare(orch, db, &source).await {
            Ok((note, _)) => {
                if filing_notice_due(orch, &source.project_id, &note, now_ms()) {
                    let notify = failure_notify(orch, db, &source).await;
                    deliver(orch, db, &source.project_id, &notify, &note).await;
                }
            }
            Err(error) => {
                let message = preparation_failed(db, &source, &error).await;
                let notify = failure_notify(orch, db, &source).await;
                if filing_notice_due(orch, &source.project_id, &message, now_ms()) {
                    deliver(orch, db, &source.project_id, &notify, &message).await;
                }
            }
        }
    }
}

pub(super) async fn revisit_held(
    orch: &Orchestrator,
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
        match prepare(orch, db, source).await {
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

async fn failure_notify(orch: &Orchestrator, db: &LocalDb, source: &IncidentSource) -> String {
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
                if let Ok(loaded) = crate::execution::checks::load_checks_contract_at_revision(
                    db,
                    &orch.config_dir,
                    &source.project_id,
                    &repo,
                    commit,
                    &revision,
                )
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
        let config_dir = orch.config_dir.clone();
        let Ok(context) = crate::config::project_source_context::ProjectSourceContext::load_in(
            db,
            &config_dir,
            &source.project_id,
        )
        .await
        else {
            return "testing".into();
        };
        if context.is_workspace() {
            return "testing".into();
        }
        let current = tokio::task::spawn_blocking(move || {
            context.live_config(&config_dir)?.settings_in_force()
        })
        .await;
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
    orch: &Orchestrator,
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
        let loaded = crate::execution::checks::load_checks_contract_at_revision(
            db,
            &orch.config_dir,
            &source.project_id,
            repo,
            commit,
            &revision,
        )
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

async fn prepare(
    orch: &Orchestrator,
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
                    crate::execution::checks::load_checks_contract_at_revision(
                        db,
                        &orch.config_dir,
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
            recorded_counts(orch, db, source, Path::new(&repo_path), observation).await?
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
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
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
        let jj_bin = orch.jj_binary_path.clone();
        let config = orch.config_dir.clone();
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
        .and_then(|(repo, commit)| main_chain(orch, repo, commit).ok());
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
                orch,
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
        orch,
        db,
        &source.project_id,
        &key,
        &notify,
        &report,
        Some((&draft.event_key, source.created_at * 1000)),
    )
    .await)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use cairn_db::turso::params;

    fn git(repo: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    async fn fixture_with_notices(
        suppress_notices: bool,
    ) -> (tempfile::TempDir, Arc<LocalDb>, Orchestrator, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        std::fs::create_dir_all(repo.join(".cairn")).unwrap();
        git(&repo, &["init", "-b", "main"]);
        std::fs::write(repo.join(".cairn/config.yaml"),
            "checks:\n  rust-tests:\n    command: cargo nextest run\n    fullCommand: cargo nextest run\n    verdictPlatforms: [linux]\n    mainCadence:\n      platforms: [linux]\n      notify: testing\n").unwrap();
        git(&repo, &["add", ".cairn/config.yaml"]);
        git(
            &repo,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-m",
                "initial",
            ],
        );
        let db = Arc::new(
            LocalDb::open_migrated_for_test(temp.path().join("source.db"))
                .await
                .unwrap(),
        );
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','Project','proj','',1,1);
             INSERT INTO threads(id,project_id,name,created_at,updated_at)
               VALUES('testing','p','testing',1,1),('execution','p','execution',1,1);",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE projects SET repo_path=?1 WHERE id='p'",
            params![repo.to_string_lossy().as_ref()],
        )
        .await
        .unwrap();
        crate::projects::library_trust::trust_for_test(&db, "p").await;
        let state = Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(temp.path().join("search.db")).unwrap()),
        ));
        let services = Arc::new(TestServicesBuilder::new().build());
        let orch = Orchestrator::builder(
            state,
            services,
            temp.path().join("config"),
            crate::surface_testing::surface_ports(),
        )
        .build();
        if suppress_notices {
            orch.main_cadence
                .lock()
                .unwrap()
                .filing_notices
                .insert("p".into(), now_ms());
        }
        (temp, db, orch, repo)
    }

    async fn fixture() -> (tempfile::TempDir, Arc<LocalDb>, Orchestrator, PathBuf) {
        fixture_with_notices(true).await
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn main_cadence_cooldown_does_not_dispatch_or_report_at_a_newer_tip() {
        let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
            return;
        };
        let (_temp, db, mut orch, repo) = fixture().await;
        orch.jj_binary_path = bin.clone();
        let previous = git(&repo, &["rev-parse", "HEAD"]);
        db.execute(
            "INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
              cadence,output_tail,executor_id,verdict_platform)
             VALUES('old-pass','p',?1,'tree','rust-tests','old-inputs','env',0,'passed',1,0,1,1,?2,1,
                    'main','','host','linux')",
            params![previous.as_str(), now_ms()],
        ).await.unwrap();
        let path = repo.join(".cairn/config.yaml");
        let yaml = std::fs::read_to_string(&path)
            .unwrap()
            .replace("cargo nextest run", "echo ok");
        std::fs::write(&path, format!("{yaml}      minInterval: 2h\n")).unwrap();
        git(&repo, &["add", ".cairn/config.yaml"]);
        git(
            &repo,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-m",
                "declare cadence interval",
            ],
        );
        let commit = git(&repo, &["rev-parse", "HEAD"]);
        let jj = cairn_core_base::jj::environment(&bin, &orch.config_dir);
        let repository =
            cairn_core_base::jj::coordinate_repository(&jj, &orch.config_dir, &repo).unwrap();
        let tip = Tip {
            project_id: "p".into(),
            project_key: "proj".into(),
            repo_path: repo.to_string_lossy().into_owned(),
            default_branch: "main".into(),
            repository,
            governing_revision: ConfigRevision::InTreeCommit(commit.clone()),
            commit,
            cache_capture: None,
        };
        let lane = CadenceLane {
            counts: Vec::new(),
            compile_evidence: false,
            check: "rust-tests".into(),
            platform: "linux".into(),
            notify: "testing".into(),
            verdict: LaneVerdict::Exit,
        };
        let reason = Trigger::Heartbeat.into();
        let at = now_ms();
        {
            let mut slots = orch.main_cadence.lock().unwrap();
            assert!(slots.offer(&lane, &tip, reason, at));
            slots.bouts.armed("p", "testing", lane.key(), &tip.commit);
        }
        tokio::time::timeout(
            Duration::from_secs(10),
            run_lane(&orch, &tip, &lane, reason),
        )
        .await
        .expect("a cooling lane does not wait for an executor");
        {
            let mut slots = orch.main_cadence.lock().unwrap();
            assert!(slots.lane_finished("p", &lane, now_ms()).is_none());
            assert!(slots.in_flight("p").is_none());
            assert!(slots.outcomes("p").is_empty());
            assert!(slots.due_bouts("p", now_ms()).is_empty());
        }
        assert!(dispatch_tests::take(&orch).is_empty());
        assert_eq!(
            db.query_all(
                "SELECT commit_sha FROM check_result_observations",
                (),
                |r| r.text(0)
            )
            .await
            .unwrap(),
            vec![previous]
        );
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM check_result_cache", (), |r| r.i64(0))
                .await
                .unwrap(),
            0
        );
    }

    async fn observed(db: &LocalDb, id: &str, commit: &str, tree: &str, failed: bool, at: i64) {
        let excerpt = failed.then_some("assertion failed: old red");
        observed_on(db, id, commit, tree, "host", excerpt, at).await;
    }

    async fn observed_on(
        db: &LocalDb,
        id: &str,
        commit: &str,
        tree: &str,
        host: &str,
        excerpt: Option<&str>,
        at: i64,
    ) {
        observed_revision(
            db,
            id,
            (commit, tree),
            host,
            excerpt,
            at,
            Some(&ConfigRevision::InTreeCommit(commit.into())),
        )
        .await;
    }

    async fn observed_revision(
        db: &LocalDb,
        id: &str,
        evaluated: (&str, &str),
        host: &str,
        excerpt: Option<&str>,
        at: i64,
        revision: Option<&ConfigRevision>,
    ) {
        let (commit, tree) = evaluated;
        let (source, defining, owner, store) = match revision {
            Some(ConfigRevision::InTreeCommit(sha)) => {
                (Some("in_tree"), Some(sha.as_str()), None, None)
            }
            Some(ConfigRevision::WorkspaceCommit { project_id, sha }) => (
                Some("workspace"),
                None,
                Some(project_id.as_str()),
                Some(sha.as_str()),
            ),
            _ => (None, None, None, None),
        };
        let failed = excerpt.is_some();
        let arch = host.split_once('@').map(|(_, arch)| arch);
        db.execute(
            "INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
              cadence,output_tail,executor_id,verdict_platform,selection,config_source,defined_by_commit_sha,config_project_id,config_store_sha,verdict_arch)
             VALUES(?1,'p',?2,?3,'rust-tests',?1,'env',?4,?5,1,0,1,1,?6,1,
                    'main','retained log',?7,'linux','full',?8,?9,?10,?11,?12)",
            params![id,commit,tree,if failed {100} else {0},if failed {"failed"} else {"passed"},at,host,source,defining,owner,store,arch],
        ).await.unwrap();
        db.execute(
            "INSERT INTO check_test_results(observation_id,test_id,status,failure_excerpt)
             VALUES(?1,'binary$test',?2,?3)",
            params![
                id,
                if failed { "failed" } else { "passed" },
                excerpt.unwrap_or("")
            ],
        )
        .await
        .unwrap();
    }

    async fn count(db: &LocalDb, table: &str) -> i64 {
        db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |r| r.i64(0))
            .await
            .unwrap()
    }

    const HELD_TIMEOUT: &str = "TIMEOUT: nextest terminated this test at its slow-timeout bound (src-tauri/.config/nextest.toml)\nran 663s before termination";

    async fn held_x86_red(
        policy: &str,
        other_host: &str,
        other_excerpt: Option<&str>,
        recorded_lane: bool,
        readable: bool,
    ) -> (bool, i64) {
        let (_temp, db, orch, repo) = fixture().await;
        let path = repo.join(".cairn/config.yaml");
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(
            &path,
            text.replace(
                "verdictPlatforms: [linux]",
                &format!("verdictPlatforms: [{policy}]"),
            ),
        )
        .unwrap();
        git(&repo, &["add", ".cairn/config.yaml"]);
        git(
            &repo,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "--allow-empty",
                "-m",
                "declare policy",
            ],
        );
        let commit = if readable {
            git(&repo, &["rev-parse", "HEAD"])
        } else {
            "f".repeat(40)
        };
        let at = now_ms();
        observed_on(
            &db,
            "red",
            &commit,
            "tree",
            "fedora@x86_64",
            Some(HELD_TIMEOUT),
            at,
        )
        .await;
        observed_on(
            &db,
            "other",
            &commit,
            "tree",
            other_host,
            other_excerpt,
            at + 1,
        )
        .await;
        let mut source = store::pending_sources(&db, 20, now_ms() / 1000)
            .await
            .unwrap()
            .into_iter()
            .find(|source| source.draft.observation_id.as_deref() == Some("red"))
            .unwrap();
        if recorded_lane {
            source.draft.lane_kind = Some("per-test".into());
            source.draft.notify = Some("testing".into());
        }
        let (_, held) = prepare(&orch, &db, &source).await.unwrap();
        (held, count(&db, "issues").await)
    }

    #[tokio::test]
    async fn a_held_red_is_decided_only_by_an_architecture_its_check_counts() {
        const HELD: (bool, i64) = (true, 0);
        const RELEASED: (bool, i64) = (false, 0);
        const FILED: (bool, i64) = (false, 1);
        let red = Some(HELD_TIMEOUT);
        for recorded_lane in [false, true] {
            for (policy, other, excerpt, decided) in [
                ("linux/x86_64", "sp1@aarch64", None, HELD),
                ("linux/x86_64", "sp1@aarch64", red, HELD),
                ("linux/x86_64", "unrecorded", None, HELD),
                ("linux/x86_64", "unrecorded", red, HELD),
                ("linux/x86_64", "bbs@x86_64", None, RELEASED),
                ("linux/x86_64", "bbs@x86_64", red, FILED),
                ("linux", "sp1@aarch64", None, RELEASED),
            ] {
                assert_eq!(
                    held_x86_red(policy, other, excerpt, recorded_lane, true).await,
                    decided,
                    "{policy} {other} red={} recorded_lane={recorded_lane}",
                    excerpt.is_some()
                );
            }
        }
        for (other, decided) in [("sp1@aarch64", HELD), ("bbs@x86_64", RELEASED)] {
            assert_eq!(
                held_x86_red("linux/x86_64", other, None, true, false).await,
                decided,
                "an unreadable contract leaves only the row's own architecture: {other}"
            );
        }
    }

    async fn unavailable_contract_notice(current_notify: Option<&str>, expected_thread: &str) {
        let (_temp, db, orch, repo) = fixture_with_notices(false).await;
        db.execute("UPDATE projects SET default_branch='main' WHERE id='p'", ())
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at)
             VALUES('custom','p','custom',1,1);",
        )
        .await
        .unwrap();
        if let Some(notify) = current_notify {
            let config = repo.join(".cairn/config.yaml");
            let text = std::fs::read_to_string(&config).unwrap();
            std::fs::write(
                config,
                text.replace("notify: testing", &format!("notify: {notify}")),
            )
            .unwrap();
        } else {
            std::fs::write(repo.join(".cairn/config.yaml"), "checks: {}\n").unwrap();
        }
        git(&repo, &["add", ".cairn/config.yaml"]);
        git(
            &repo,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "--allow-empty",
                "-m",
                "current routing",
            ],
        );
        let tree = git(&repo, &["rev-parse", "HEAD^{tree}"]);
        observed(&db, "unreadable", &"f".repeat(40), &tree, true, now_ms()).await;
        let pending = store::pending_sources(&db, 20, now_ms() / 1000)
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].draft.notify.is_none() && pending[0].draft.lane_kind.is_none());
        retry(&orch, &db).await;
        db.query_opt_text(
            "SELECT content FROM messages WHERE channel_type='thread' AND channel_id=?1",
            (expected_thread.to_string(),),
        )
        .await
        .unwrap()
        .expect("unpreparable source must notify its owner, not only log");
        retry(&orch, &db).await;
        retry(&orch, &db).await;
        let health = store::source_health(&db, Some("p"), None, now_ms() / 1000)
            .await
            .unwrap();
        assert_eq!(
            (health.pending, health.held_observations, health.stuck),
            (1, 1, 1)
        );
        let pending = store::pending_sources(&db, 20, now_ms() / 1000)
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].draft.notify.is_none() && pending[0].draft.lane_kind.is_none());
        assert_eq!(count(&db, "issues").await, 0);
        assert_eq!(count(&db, "main_incident_evidence").await, 0);
        db.execute(
            "DELETE FROM check_result_observations WHERE id='unreadable'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "check_result_observations").await, 1);
        retry(&orch, &db).await;
        assert_eq!(
            count(&db, "messages").await,
            1,
            "notice remains silence-bound"
        );
    }

    #[tokio::test]
    async fn unavailable_source_contract_notifies_current_cadence_without_inventing_verdict() {
        unavailable_contract_notice(Some("custom"), "custom").await;
    }

    #[tokio::test]
    async fn unavailable_source_contract_falls_back_to_testing_without_inventing_verdict() {
        unavailable_contract_notice(None, "testing").await;
    }

    #[tokio::test]
    async fn ambiguous_labelled_source_holds_observation_notifies_and_replays_after_repair() {
        let (_temp, db, orch, repo) = fixture_with_notices(false).await;
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
             VALUES('owner-a','p',1,'Owner A','active',1,1),
                   ('owner-b','p',2,'Owner B','failed',1,1);
             UPDATE projects SET next_issue_number=3 WHERE id='p';
             INSERT INTO labels(id,workspace_id,name,color,created_at,updated_at)
             VALUES('owner-label','w','incident:test-failure:binary$test','#000',1,1);
             INSERT INTO issue_labels(issue_id,label_id,created_at)
             VALUES('owner-a','owner-label',1),('owner-b','owner-label',1);",
        )
        .await
        .unwrap();
        let commit = git(&repo, &["rev-parse", "HEAD"]);
        let tree = git(&repo, &["rev-parse", "HEAD^{tree}"]);
        observed(&db, "ambiguous", &commit, &tree, true, now_ms()).await;
        retry(&orch, &db).await;
        retry(&orch, &db).await;
        let health = store::source_health(&db, Some("p"), None, now_ms() / 1000)
            .await
            .unwrap();
        assert_eq!((health.pending, health.held_observations), (1, 1));
        let pending = store::pending_sources(&db, 20, now_ms() / 1000)
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        db.query_opt_text(
            "SELECT content FROM messages WHERE channel_type='thread' AND channel_id='testing'",
            (),
        )
        .await
        .unwrap()
        .expect("ambiguous source must notify its owners");
        assert_eq!(
            count(&db, "messages").await,
            1,
            "notice remains silence-bound"
        );
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "comments").await, 0);
        assert_eq!(count(&db, "main_incident_evidence").await, 0);
        db.execute(
            "DELETE FROM check_result_observations WHERE id='ambiguous'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "check_result_observations").await, 1);

        db.execute("DELETE FROM issue_labels WHERE issue_id='owner-b'", ())
            .await
            .unwrap();
        retry(&orch, &db).await;
        assert!(store::pending_sources(&db, 20, now_ms() / 1000)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "comments").await, 1);
        assert_eq!(count(&db, "main_incident_evidence").await, 1);
        assert_eq!(
            db.query_one("SELECT issue_uri FROM main_incident_evidence", (), |r| r
                .text(0),)
                .await
                .unwrap(),
            "cairn://p/proj/1"
        );
        retry(&orch, &db).await;
        assert_eq!(count(&db, "comments").await, 1);
        db.execute(
            "DELETE FROM check_result_observations WHERE id='ambiguous'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "check_result_observations").await, 1);
        db.execute_script("UPDATE issues SET status = 'closed'; DELETE FROM check_result_observations WHERE id='ambiguous';")
            .await.unwrap();
        assert_eq!(count(&db, "check_result_observations").await, 0);
    }

    #[tokio::test]
    async fn repeated_filing_failure_is_named_and_pins_raw_observation_until_recovery() {
        let (_temp, db, orch, repo) = fixture().await;
        let commit = git(&repo, &["rev-parse", "HEAD"]);
        let tree = git(&repo, &["rev-parse", "HEAD^{tree}"]);
        observed(&db, "held", &commit, &tree, true, now_ms()).await;
        db.execute_script(
            "CREATE TRIGGER reject_incident_comment BEFORE INSERT ON comments
            BEGIN SELECT RAISE(ABORT,'repeated filing fault'); END;",
        )
        .await
        .unwrap();
        for _ in 0..3 {
            retry(&orch, &db).await;
        }
        assert_eq!(count(&db, "issues").await, 0);
        let health = store::source_health(&db, Some("p"), None, now_ms() / 1000)
            .await
            .unwrap();
        assert_eq!(
            (health.pending, health.held_observations, health.stuck),
            (1, 1, 1)
        );
        db.execute("DELETE FROM check_result_observations WHERE id='held'", ())
            .await
            .unwrap();
        assert_eq!(count(&db, "check_result_observations").await, 1);
        db.execute_script("DROP TRIGGER reject_incident_comment;")
            .await
            .unwrap();
        retry(&orch, &db).await;
        assert!(store::pending_sources(&db, 20, now_ms() / 1000)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(count(&db, "issues").await, 1);
        db.execute("DELETE FROM check_result_observations WHERE id='held'", ())
            .await
            .unwrap();
        assert_eq!(count(&db, "check_result_observations").await, 1);
        db.execute_script("UPDATE issues SET status = 'closed'; DELETE FROM check_result_observations WHERE id='held';")
            .await.unwrap();
        assert_eq!(count(&db, "check_result_observations").await, 0);
        assert_eq!(count(&db, "main_incident_evidence").await, 1);
    }

    #[tokio::test]
    async fn replay_files_committed_red_after_advanced_tip_and_newer_green_before_any_intent() {
        let (_temp, db, orch, repo) = fixture().await;
        let initial = git(&repo, &["rev-parse", "HEAD"]);
        let initial_tree = git(&repo, &["rev-parse", "HEAD^{tree}"]);
        use cairn_common::identity::PrincipalRef;
        use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
        std::fs::create_dir_all(&orch.config_dir).unwrap();
        let principal = PrincipalRef::Machine {
            device_id: "replay-test".into(),
        };
        let config_store =
            ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
        let empty = config_store.snapshot().unwrap();
        let old = config_store
            .transaction(
                empty.sha(),
                &principal,
                "original check",
                &[StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: std::fs::read(repo.join(".cairn/config.yaml")).unwrap(),
                }],
            )
            .unwrap();
        db.execute(
            "UPDATE projects SET config_source='workspace' WHERE id='p'",
            (),
        )
        .await
        .unwrap();
        let governing = ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: old.sha().into(),
        };
        observed_revision(
            &db,
            "red",
            (&initial, &initial_tree),
            "host",
            Some("assertion failed: old red"),
            1000,
            Some(&governing),
        )
        .await;
        config_store
            .transaction(
                old.sha(),
                &principal,
                "remove current checks",
                &[StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: b"checks: {}\n".to_vec(),
                }],
            )
            .unwrap();
        assert_eq!(count(&db, "main_incident_evidence").await, 0);
        assert_eq!(
            store::pending_sources(&db, 20, now_ms() / 1000)
                .await
                .unwrap()
                .len(),
            1
        );
        std::fs::write(repo.join("advance"), "new tip").unwrap();
        git(&repo, &["add", "advance"]);
        git(
            &repo,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-m",
                "advanced",
            ],
        );
        let tip = git(&repo, &["rev-parse", "HEAD"]);
        let tip_tree = git(&repo, &["rev-parse", "HEAD^{tree}"]);
        observed_revision(
            &db,
            "green",
            (&tip, &tip_tree),
            "host",
            None,
            2000,
            Some(&governing),
        )
        .await;
        retry(&orch, &db).await;
        let pending = store::pending_sources(&db, 20, now_ms() / 1000)
            .await
            .unwrap();
        assert!(
            pending.is_empty(),
            "pending source replay failed: {pending:?}"
        );
        assert_eq!(count(&db, "issues").await, 1);
        assert_eq!(count(&db, "main_incident_evidence").await, 1);
        let (body, observation) = db
            .query_one(
                "SELECT body,observation_id FROM main_incident_evidence",
                (),
                |r| Ok((r.text(0)?, r.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(observation, "red");
        assert!(body.contains("assertion failed: old red"));
        assert_eq!(count(&db, "executions").await, 0);
        retry(&orch, &db).await;
        assert_eq!(count(&db, "comments").await, 1);
        for (id, revision) in [
            ("unknown-source", None),
            (
                "missing-source",
                Some(ConfigRevision::WorkspaceCommit {
                    project_id: "p".into(),
                    sha: "f".repeat(40),
                }),
            ),
        ] {
            observed_revision(
                &db,
                id,
                (&tip, &tip_tree),
                "host",
                Some("assertion failed: held"),
                3000,
                revision.as_ref(),
            )
            .await;
            let pending = store::pending_sources(&db, 20, now_ms() / 1000)
                .await
                .unwrap();
            let source = pending
                .iter()
                .find(|source| source.draft.observation_id.as_deref() == Some(id))
                .unwrap();
            let error = prepare(&orch, &db, source).await.unwrap_err();
            assert!(
                error.contains(if revision.is_some() {
                    "cannot read source governing revision"
                } else {
                    "unknown"
                }),
                "{error}"
            );
        }
        assert_eq!(count(&db, "issues").await, 1);
    }

    #[tokio::test]
    async fn a_held_timing_red_keeps_its_observation_until_a_second_host_corroborates_it() {
        const TIMEOUT: &str = "TIMEOUT: nextest terminated this test at its slow-timeout bound (src-tauri/.config/nextest.toml)\nran 663s before termination";
        let (_temp, db, orch, repo) = fixture().await;
        let commit = git(&repo, &["rev-parse", "HEAD"]);
        let tree = git(&repo, &["rev-parse", "HEAD^{tree}"]);
        observed_on(
            &db,
            "fedora-row",
            &commit,
            &tree,
            "fedora",
            Some(TIMEOUT),
            now_ms(),
        )
        .await;
        retry(&orch, &db).await;
        assert_eq!(count(&db, "issues").await, 0);
        assert_eq!(count(&db, "main_incident_evidence").await, 0);
        let now = now_ms() / 1000;
        assert!(store::pending_sources(&db, 20, now)
            .await
            .unwrap()
            .is_empty());
        let health = store::source_health(&db, Some("p"), None, now)
            .await
            .unwrap();
        assert_eq!(
            (
                health.pending,
                health.held_for_corroboration,
                health.held_observations,
                health.stuck
            ),
            (0, 1, 1, 0)
        );
        db.execute(
            "DELETE FROM check_result_observations WHERE id='fedora-row'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            count(&db, "check_result_observations").await,
            1,
            "the held observation is the evidence, so retention keeps it"
        );
        assert_eq!(
            store::pending_sources(&db, 20, now + 7 * 3600)
                .await
                .unwrap()
                .len(),
            1
        );

        observed_on(
            &db,
            "sp2-row",
            &commit,
            &tree,
            "sp2",
            Some(TIMEOUT),
            now_ms(),
        )
        .await;
        let lane = CadenceLane {
            counts: Vec::new(),
            compile_evidence: false,
            check: "rust-tests".into(),
            platform: "linux".into(),
            notify: "testing".into(),
            verdict: LaneVerdict::PerTest,
        };
        revisit_held(&orch, &db, "p", &lane, Some("observation:sp2-row")).await;
        assert_eq!(count(&db, "issues").await, 1);
        assert!(store::held_sources(&db, "p", "rust-tests", "linux")
            .await
            .unwrap()
            .is_empty());
        retry(&orch, &db).await;
        assert!(store::pending_sources(&db, 20, now_ms() / 1000)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(count(&db, "issues").await, 1);
        assert_eq!(count(&db, "main_incident_evidence").await, 2);
        db.execute(
            "DELETE FROM check_result_observations WHERE id='fedora-row'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            count(&db, "check_result_observations").await,
            2,
            "acknowledgement keeps the open incident's evidence"
        );
        db.execute_script("UPDATE issues SET status = 'closed'; DELETE FROM check_result_observations WHERE id='fedora-row';")
            .await.unwrap();
        assert_eq!(count(&db, "check_result_observations").await, 1);
    }

    #[tokio::test]
    async fn rowless_attempt_redelivery_is_idempotent_but_a_new_attempt_can_recur_without_commit_change(
    ) {
        let (_temp, db, orch, _repo) = fixture().await;
        let lane = CadenceLane {
            counts: Vec::new(),
            compile_evidence: false,
            check: "rust-tests".into(),
            platform: "linux".into(),
            notify: "testing".into(),
            verdict: LaneVerdict::PerTest,
        };
        let verdict = CadenceVerdict::Death {
            row: None,
            cause: "executor unavailable".into(),
        };
        let first = Attempted::default();
        capture(&db, "p", &lane, None, &verdict, &first, 1000)
            .await
            .unwrap();
        capture(&db, "p", &lane, None, &verdict, &first, 1000)
            .await
            .unwrap();
        assert_eq!(
            store::pending_sources(&db, 20, now_ms() / 1000)
                .await
                .unwrap()
                .len(),
            1
        );
        retry(&orch, &db).await;
        assert!(store::pending_sources(&db, 20, now_ms() / 1000)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(count(&db, "issues").await, 1);
        db.execute("UPDATE issues SET status='closed',closed_at=2", ())
            .await
            .unwrap();
        capture(&db, "p", &lane, None, &verdict, &first, 1000)
            .await
            .unwrap();
        retry(&orch, &db).await;
        assert_eq!(count(&db, "issues").await, 1);
        let second = Attempted::default();
        assert_ne!(first.event_id, second.event_id);
        capture(&db, "p", &lane, None, &verdict, &second, 3000)
            .await
            .unwrap();
        retry(&orch, &db).await;
        assert_eq!(count(&db, "issues").await, 2);
        assert_eq!(count(&db, "comments").await, 2);
        assert_eq!(count(&db, "main_incidents").await, 2);
    }
}
