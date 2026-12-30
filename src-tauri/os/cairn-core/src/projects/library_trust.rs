use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_common::authorization::AuthorityMutation;
use cairn_common::identity::PrincipalRef;
use serde::Serialize;

use crate::config::library::{self, ProjectTrust};
use crate::config::{project_definitions, ProjectDefinition};
use cairn_config::project_source::ConfigSourceKind;
use cairn_core_base::db::DbState;
use cairn_core_base::project_source_context::ProjectSourceContext;
use cairn_core_base::storage::{LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq)]
pub struct TrustRecord {
    pub project_id: String,
    pub project_key: String,
    pub project_path: String,
    pub trusted_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectLibraryStatus {
    pub project_id: String,
    pub project_key: String,
    pub path: Option<String>,
    pub trusted: bool,
    pub trusted_at_ms: Option<i64>,
    pub library_source: Option<String>,
    pub library_error: Option<String>,
    pub definitions: Vec<ProjectDefinition>,
    pub configuration: Vec<DeclaredCommands>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeclaredCommands {
    pub source: String,
    pub entries: Vec<String>,
}

fn declared_commands(
    config: crate::config::project_settings::ProjectSettingsFile,
    definitions_root: Option<&Path>,
) -> Vec<DeclaredCommands> {
    let named = |entries: Vec<(String, String)>| {
        let mut entries: Vec<String> = entries
            .into_iter()
            .map(|(name, command)| format!("{name}: {command}"))
            .collect();
        entries.sort();
        entries
    };
    let mut declared = vec![
        ("setupCommands", config.setup_commands.unwrap_or_default()),
        (
            "caches",
            named(
                config
                    .caches
                    .into_iter()
                    .filter_map(|(name, cache)| cache.populate.map(|command| (name, command)))
                    .collect(),
            ),
        ),
        (
            "checks",
            named(
                config
                    .checks
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(name, check)| (name, check.command))
                    .collect(),
            ),
        ),
        (
            "terminalCommands",
            config
                .terminal_commands
                .unwrap_or_default()
                .into_iter()
                .map(|terminal| format!("{}: {}", terminal.name, terminal.command))
                .collect(),
        ),
        (
            "approvedCommands",
            named(
                config
                    .approved_commands
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(name, spec)| (name, spec.command))
                    .collect(),
            ),
        ),
        ("mcpServers", {
            let mut names: Vec<String> =
                config.mcp_servers.unwrap_or_default().into_keys().collect();
            names.sort();
            names
        }),
        (
            "landing.regenerate",
            config
                .landing
                .map(|landing| landing.regenerate)
                .unwrap_or_default()
                .into_iter()
                .flat_map(|rule| [rule.regenerate, rule.check])
                .collect(),
        ),
    ]
    .into_iter()
    .map(|(source, entries)| (source.to_string(), entries))
    .collect::<Vec<_>>();
    declared.push((
        crate::config::project_source::tree_rel("services"),
        definitions_root.map(declared_services).unwrap_or_default(),
    ));
    declared
        .into_iter()
        .filter(|(_, entries)| !entries.is_empty())
        .map(|(source, entries)| DeclaredCommands { source, entries })
        .collect()
}

fn declared_services(path: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(path.join("services")) else {
        return Vec::new();
    };
    let mut ids: Vec<String> = entries
        .flatten()
        .filter(|entry| entry.path().join("service.yaml").is_file())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    ids.sort();
    ids
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn principal_json(actor: &PrincipalRef) -> Result<String, String> {
    serde_json::to_string(actor)
        .map_err(|error| format!("the operator cannot be recorded: {error}"))
}

fn same_path(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    match (Path::new(a).canonicalize(), Path::new(b).canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

pub async fn load_all(db: &LocalDb) -> Result<Vec<TrustRecord>, String> {
    db.query_all(
        "SELECT project_id, project_key, project_path, trusted_at_ms
           FROM project_library_trust",
        (),
        |row| {
            Ok(TrustRecord {
                project_id: row.text(0)?,
                project_key: row.text(1)?,
                project_path: row.text(2)?,
                trusted_at_ms: row.i64(3)?,
            })
        },
    )
    .await
    .map_err(|error| format!("load project library trust: {error}"))
}

async fn load(db: &LocalDb, project_id: &str) -> Result<Option<TrustRecord>, String> {
    Ok(load_all(db)
        .await?
        .into_iter()
        .find(|record| record.project_id == project_id))
}

async fn delete_rows(db: &LocalDb, project_id: &str) -> Result<(), String> {
    db.execute(
        "DELETE FROM project_library_trust WHERE project_id = ?1",
        (project_id,),
    )
    .await
    .map_err(|error| format!("clear project library trust: {error}"))?;
    Ok(())
}

// WHY: a later refresh may already have published this row as trusted, so it is deleted only while
// the project is still where this refresh saw it. A project that moves after that is refreshed again.
async fn clear_moved(
    db: &LocalDb,
    record: &TrustRecord,
    seen_at: Option<&str>,
) -> Result<bool, String> {
    let cleared = db
        .execute(
            "DELETE FROM project_library_trust
              WHERE project_id = ?1 AND project_path = ?2
                AND COALESCE((SELECT repo_path FROM projects WHERE id = ?1), '') = ?3",
            (
                record.project_id.as_str(),
                record.project_path.as_str(),
                seen_at.unwrap_or_default(),
            ),
        )
        .await
        .map_err(|error| format!("clear project library trust: {error}"))?;
    Ok(cleared > 0)
}

async fn checkouts(db: &LocalDb) -> Result<BTreeMap<String, (String, String)>, String> {
    let local = db
        .query_all("SELECT id, key, repo_path FROM projects", (), |row| {
            Ok((row.text(0)?, row.text(1)?, row.text(2)?))
        })
        .await
        .map_err(|error| format!("list projects: {error}"))?
        .into_iter()
        .filter(|(_, _, path)| !path.is_empty())
        .map(|(id, key, path)| (id, (key, path)))
        .collect();
    Ok(local)
}

fn current_path(project_id: &str, local: &BTreeMap<String, (String, String)>) -> Option<String> {
    local.get(project_id).map(|(_, path)| path.clone())
}

#[doc(hidden)]
pub fn registry_source(db: &LocalDb) -> String {
    format!("{:p}", db as *const LocalDb)
}

pub async fn refresh(dbs: &DbState, cause: Option<&PrincipalRef>) -> Result<(), String> {
    refresh_local(&dbs.local, cause).await
}

async fn refresh_local(db: &LocalDb, cause: Option<&PrincipalRef>) -> Result<(), String> {
    let source = registry_source(db);
    // WHY: overlapping refreshes are ordered by turn, never by a lock held across these awaits. A
    // caller can block the only thread of the runtime the boot refresh runs on and then refresh
    // through the database bridge, where it would wait on a holder that cannot run.
    let turn = library::trust::RefreshTurn::take();
    // WHY: trust rows are read before checkouts, or trust granted for a new checkout between the
    // two reads would look like the trust of a moved one.
    let records = load_all(db).await?;
    let local = checkouts(db).await?;
    #[cfg(any(test, feature = "test-utils"))]
    refresh_pause::after_reads(&source).await;
    let mut trusted = Vec::new();
    for record in records {
        match current_path(&record.project_id, &local) {
            Some(path) if same_path(&path, &record.project_path) => trusted.push(record),
            moved => {
                if !clear_moved(db, &record, moved.as_deref()).await? {
                    continue;
                }
                let summary = match &moved {
                    Some(path) => format!(
                        "cleared the trust of {}: its checkout moved from {} to {}",
                        record.project_key,
                        record.project_path,
                        path
                    ),
                    None => format!(
                        "cleared the trust of {}: the project no longer has a checkout here (it was at {})",
                        record.project_key,
                        record.project_path
                    ),
                };
                log::info!("{summary}");
                crate::authorization::journal_project_library_act(
                    db,
                    &record.project_id,
                    AuthorityMutation::Delete,
                    summary,
                    cause.cloned(),
                )
                .await;
            }
        }
    }

    let mut entries: BTreeMap<PathBuf, (String, ProjectTrust)> = BTreeMap::new();
    for (key, path) in local.values() {
        entries.insert(PathBuf::from(path), (key.clone(), ProjectTrust::Untrusted));
    }
    for record in trusted {
        entries.insert(
            PathBuf::from(&record.project_path),
            (record.project_key, ProjectTrust::Trusted),
        );
    }
    library::trust::replace_all(
        &source,
        turn,
        entries
            .into_iter()
            .map(|(path, (key, trust))| (path, key, trust)),
    );
    Ok(())
}

async fn project_checkout(
    dbs: &DbState,
    project_id: &str,
) -> Result<(String, Option<String>), String> {
    let (path, key) =
        cairn_core_base::projects::crud::resolve_local_repo_path_and_key(dbs, project_id)
            .await
            .map_err(|error| error.to_string())?;
    Ok((key, path.filter(|path| !path.is_empty())))
}

async fn workspace_context(
    dbs: &DbState,
    config_dir: &Path,
    project_id: &str,
) -> Result<Option<ProjectSourceContext>, String> {
    let db = cairn_core_base::projects::crud::owning_db(dbs, project_id)
        .await
        .map_err(|e| e.to_string())?;
    let value = db
        .query_opt_text(
            "SELECT config_source FROM projects WHERE id = ?1",
            (project_id.to_string(),),
        )
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("project {project_id} not found"))?;
    match ConfigSourceKind::parse(&value)? {
        ConfigSourceKind::InTree => Ok(None),
        ConfigSourceKind::Workspace => ProjectSourceContext::load_in(&db, config_dir, project_id)
            .await
            .map(Some),
    }
}

fn workspace_trust_refusal() -> String {
    "Workspace-held project definitions are trusted by construction. Checkout trust cannot be granted or revoked through this source; no checkout trust record was changed.".into()
}

pub async fn status(
    dbs: &DbState,
    config_dir: &Path,
    project_id: &str,
) -> Result<ProjectLibraryStatus, String> {
    if let Some(context) = workspace_context(dbs, config_dir, project_id).await? {
        let roots = cairn_core_base::library_roots::roots(config_dir, Some(&context));
        return Ok(ProjectLibraryStatus {
            project_id: project_id.to_string(),
            project_key: context.project_key,
            path: Some(context.checkout.to_string_lossy().into_owned()),
            trusted: true,
            trusted_at_ms: None,
            library_source: None,
            library_error: None,
            definitions: project_definitions(&roots),
            configuration: Vec::new(),
        });
    }
    let (key, path) = project_checkout(dbs, project_id).await?;
    let record = load(&dbs.local, project_id).await?;
    let mut library_source = None;
    let mut library_error = None;
    let (definitions, configuration) = if path.is_some() {
        let db = cairn_core_base::projects::crud::owning_db(dbs, project_id)
            .await
            .map_err(|e| e.to_string())?;
        let context = ProjectSourceContext::load_in(&db, config_dir, project_id).await?;
        let roots = cairn_core_base::library_roots::trust_inspection_roots(config_dir, &context);
        library_source = roots
            .recorded_project
            .as_ref()
            .map(|recorded| recorded.source());
        library_error = roots
            .unavailable_project
            .as_ref()
            .map(|(_, error)| error.clone());
        let configuration = match context
            .live_config(config_dir)
            .and_then(|live| live.settings())
        {
            Ok(settings) => declared_commands(
                settings,
                roots
                    .project
                    .as_ref()
                    .map(|project| project.definitions_root.as_path()),
            ),
            Err(error) => {
                library_error = Some(match library_error {
                    Some(previous) => format!("{previous}\n{error}"),
                    None => error,
                });
                declared_commands(
                    Default::default(),
                    roots
                        .project
                        .as_ref()
                        .map(|project| project.definitions_root.as_path()),
                )
            }
        };
        (project_definitions(&roots), configuration)
    } else {
        (Vec::new(), Vec::new())
    };
    let trusted = match (&record, &path) {
        (Some(record), Some(path)) => same_path(&record.project_path, path),
        _ => false,
    };
    Ok(ProjectLibraryStatus {
        project_id: project_id.to_string(),
        project_key: key,
        path,
        trusted,
        trusted_at_ms: record
            .filter(|_| trusted)
            .map(|record| record.trusted_at_ms),
        library_source,
        library_error,
        definitions,
        configuration,
    })
}

pub async fn trust(
    dbs: &DbState,
    config_dir: &Path,
    project_id: &str,
    operator: &PrincipalRef,
) -> Result<ProjectLibraryStatus, String> {
    if workspace_context(dbs, config_dir, project_id)
        .await?
        .is_some()
    {
        return Err(workspace_trust_refusal());
    }
    let (key, path) = project_checkout(dbs, project_id).await?;
    let path = path.ok_or_else(|| {
        format!("{key} has no checkout on this machine, so there is nothing to trust")
    })?;
    let existing = load(&dbs.local, project_id).await?;
    if !existing
        .as_ref()
        .is_some_and(|record| same_path(&record.project_path, &path))
    {
        delete_rows(&dbs.local, project_id).await?;
        dbs.local
            .execute(
                "INSERT INTO project_library_trust
                      (project_id, project_key, project_path, trusted_by_json, trusted_at_ms)
                      VALUES (?1, ?2, ?3, ?4, ?5)",
                (
                    project_id,
                    key.as_str(),
                    path.as_str(),
                    principal_json(operator)?.as_str(),
                    now_ms(),
                ),
            )
            .await
            .map_err(|error| format!("record project library trust: {error}"))?;
        crate::authorization::journal_project_library_act(
            &dbs.local,
            project_id,
            AuthorityMutation::Create,
            format!("trusted the .cairn/ definitions and configuration of {key} at {path}"),
            Some(operator.clone()),
        )
        .await;
    }
    refresh(dbs, Some(operator)).await?;
    status(dbs, config_dir, project_id).await
}

pub async fn revoke(
    dbs: &DbState,
    config_dir: &Path,
    project_id: &str,
    operator: &PrincipalRef,
) -> Result<ProjectLibraryStatus, String> {
    if workspace_context(dbs, config_dir, project_id)
        .await?
        .is_some()
    {
        return Err(workspace_trust_refusal());
    }
    if let Some(record) = load(&dbs.local, project_id).await? {
        delete_rows(&dbs.local, project_id).await?;
        crate::authorization::journal_project_library_act(
            &dbs.local,
            project_id,
            AuthorityMutation::Delete,
            format!(
                "revoked the trust of {} at {}",
                record.project_key, record.project_path
            ),
            Some(operator.clone()),
        )
        .await;
    }
    refresh(dbs, Some(operator)).await?;
    status(dbs, config_dir, project_id).await
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn trust_for_test(db: &LocalDb, project_id: &str) {
    let (key, path) = checkouts(db)
        .await
        .unwrap()
        .remove(project_id)
        .expect("the project has a checkout");
    let operator = PrincipalRef::Machine {
        device_id: "test".to_string(),
    };
    delete_rows(db, project_id).await.unwrap();
    db.execute(
        "INSERT INTO project_library_trust
              (project_id, project_key, project_path, trusted_by_json, trusted_at_ms)
              VALUES (?1, ?2, ?3, ?4, 1)",
        (
            project_id,
            key.as_str(),
            path.as_str(),
            principal_json(&operator).unwrap().as_str(),
        ),
    )
    .await
    .unwrap();
    // WHY: Some fixtures bound their future size; keep the refresh state off their stack.
    Box::pin(refresh_local(db, None)).await.unwrap();
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod refresh_pause {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    use tokio::sync::oneshot;

    struct Pause {
        read: oneshot::Sender<()>,
        go: oneshot::Receiver<()>,
    }

    fn pauses() -> &'static Mutex<HashMap<String, Pause>> {
        static PAUSES: OnceLock<Mutex<HashMap<String, Pause>>> = OnceLock::new();
        PAUSES.get_or_init(Default::default)
    }

    pub fn install(source: &str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (read_tx, read_rx) = oneshot::channel();
        let (go_tx, go_rx) = oneshot::channel();
        pauses().lock().unwrap().insert(
            source.to_string(),
            Pause {
                read: read_tx,
                go: go_rx,
            },
        );
        (read_rx, go_tx)
    }

    pub(super) async fn after_reads(source: &str) {
        let pause = pauses().lock().unwrap().remove(source);
        if let Some(pause) = pause {
            let _ = pause.read.send(());
            let _ = pause.go.await;
        }
    }
}
