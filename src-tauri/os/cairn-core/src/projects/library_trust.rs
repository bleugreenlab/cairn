//! The operator's trust in a project's in-repo `.cairn/`.
//!
//! A project's `.cairn/` can define agents, recipes, skills, responses, routes
//! and workflows that shadow the workspace's and the packs', and its
//! `config.yaml` and `services/` declare commands Cairn runs: setup commands,
//! checks, terminal shortcuts, approved commands, MCP servers, regeneration
//! rules and services. Those files arrive with a clone or a merge, so the
//! resolver skips the definitions and none of the commands run until the
//! operator trusts the project (`cairn_config::library::trust`). Trust is the
//! only gate: once the project is trusted, everything in its `.cairn/` takes
//! effect as it stands, and later changes to it, tool grants, hooks, skill
//! scripts, model selection and commands included, take effect without asking.
//!
//! A project the operator creates from a checkout with no `.cairn/` is trusted
//! as it is created, since everything that will ever be there is Cairn's or the
//! operator's own writing; one that arrives with a `.cairn/` waits for the
//! operator. Every project registered before trust covered configuration was
//! recorded as trusted by migration, because its commands were already running.
//!
//! Trust is recorded here, in the private database, for one checkout: the path
//! the project had when it was trusted. When the project's checkout moves, the
//! trust is cleared and the clear is journaled with both paths. Every act is
//! the operator's (the runner commands check the caller's credentials) and is
//! journaled in `authorization_events`.
//!
//! The resolver reads trust synchronously from the in-memory registry in
//! `cairn_config::library::trust`; [`refresh`] rebuilds that registry from the
//! database and runs after every change here and at startup. Refreshes are
//! serialized from their first read to their registry write, so the registry
//! always reflects the rows the last refresh read: one that read before a
//! trust or revocation cannot land its stale view after the refresh that
//! follows the change.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_common::authorization::AuthorityMutation;
use cairn_common::identity::PrincipalRef;
use serde::Serialize;

use crate::config::library::{self, LibraryRoots, ProjectLayer, ProjectTrust};
use crate::config::project_source_context::ProjectSourceContext;
use crate::config::{project_definitions, ProjectDefinition};
use cairn_config::project_source::ConfigSourceKind;
use cairn_core_base::db::DbState;
use cairn_core_base::storage::{LocalDb, RowExt};

/// One trusted project as stored.
#[derive(Debug, Clone, PartialEq)]
pub struct TrustRecord {
    pub project_id: String,
    pub project_key: String,
    /// The checkout that was trusted.
    pub project_path: String,
    pub trusted_at_ms: i64,
}

/// What the trust panel shows for one project.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectLibraryStatus {
    pub project_id: String,
    pub project_key: String,
    /// The project's checkout on this machine, when it has one.
    pub path: Option<String>,
    pub trusted: bool,
    pub trusted_at_ms: Option<i64>,
    pub definitions: Vec<ProjectDefinition>,
    /// What the checkout's configuration runs once the project is trusted.
    pub configuration: Vec<DeclaredCommands>,
}

/// One kind of command a project's `.cairn/` declares, as the trust panel
/// lists it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeclaredCommands {
    /// Where it is declared: a `config.yaml` key, or `.cairn/services`.
    pub source: String,
    /// Each command, as `name: command` where the entry is named.
    pub entries: Vec<String>,
}

/// Every command the project's selected source declares, read whole whatever
/// its trust: this is what trusting would put in force.
fn declared_commands(context: &ProjectSourceContext) -> Vec<DeclaredCommands> {
    let config =
        crate::config::project_settings::load_project_settings_read_only(&context.source());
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
        declared_services(&context.checkout),
    ));
    declared
        .into_iter()
        .filter(|(_, entries)| !entries.is_empty())
        .map(|(source, entries)| DeclaredCommands { source, entries })
        .collect()
}

/// The service ids the checkout's `.cairn/services` declares (a directory
/// holding a manifest), sorted.
fn declared_services(path: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(crate::config::project_source::library_kind_dir(
        path, "services",
    )) else {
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

/// Every stored trust record.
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

/// Every project this install knows a checkout for, read from `projects.repo_path`.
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

/// The checkout `project_id` has now, from the same reads [`refresh`] uses.
fn current_path(project_id: &str, local: &BTreeMap<String, (String, String)>) -> Option<String> {
    local.get(project_id).map(|(_, path)| path.clone())
}

/// Held across a whole refresh, reads through registry write. The registry is
/// process-global, so the lock is too.
static REFRESH: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The registry source a refresh of `db` records its entries under.
fn registry_source(db: &LocalDb) -> String {
    format!("{:p}", db as *const LocalDb)
}

/// Rebuild the resolver's trust registry from the database, first clearing the
/// trust of every project whose checkout moved or that no longer exists.
pub async fn refresh(dbs: &DbState, cause: Option<&PrincipalRef>) -> Result<(), String> {
    refresh_local(&dbs.local, cause).await
}

async fn refresh_local(db: &LocalDb, cause: Option<&PrincipalRef>) -> Result<(), String> {
    let source = registry_source(db);
    #[cfg(test)]
    refresh_pause::arrive(&source);
    let _serialized = REFRESH.lock().await;
    let local = checkouts(db).await?;
    let mut trusted = Vec::new();
    for record in load_all(db).await? {
        match current_path(&record.project_id, &local) {
            Some(path) if same_path(&path, &record.project_path) => trusted.push(record),
            moved => {
                delete_rows(db, &record.project_id).await?;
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
    #[cfg(test)]
    refresh_pause::after_reads(&source).await;
    library::trust::replace_all(
        &source,
        entries
            .into_iter()
            .map(|(path, (key, trust))| (path, key, trust)),
    );
    Ok(())
}

/// The project's key and its checkout on this machine.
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

fn roots_for(
    config_dir: &Path,
    key: &str,
    path: &str,
    record: Option<&TrustRecord>,
) -> LibraryRoots {
    let trust = match record {
        Some(record) if same_path(&record.project_path, path) => ProjectTrust::Trusted,
        _ => ProjectTrust::Untrusted,
    };
    LibraryRoots::workspace(config_dir).with_project(ProjectLayer {
        key: key.to_string(),
        path: PathBuf::from(path),
        definitions_root: crate::config::project_source::library_dir(Path::new(path)),
        trust,
        pinned: false,
    })
}

/// Workspace trust is inherent to the selected source, not a checkout grant.
/// Check the stored selector separately so an InTree project without a local
/// checkout retains its existing empty status instead of failing context loading.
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

/// The project's trust and every definition it holds, for the operator to
/// review.
pub async fn status(
    dbs: &DbState,
    config_dir: &Path,
    project_id: &str,
) -> Result<ProjectLibraryStatus, String> {
    if let Some(context) = workspace_context(dbs, config_dir, project_id).await? {
        let roots = crate::config::library_roots::roots(config_dir, Some(&context));
        return Ok(ProjectLibraryStatus {
            project_id: project_id.to_string(),
            project_key: context.project_key,
            path: Some(context.checkout.to_string_lossy().into_owned()),
            trusted: true,
            trusted_at_ms: None,
            definitions: project_definitions(&roots),
            // Its commands are in force by construction: trusting adds none.
            configuration: Vec::new(),
        });
    }
    let (key, path) = project_checkout(dbs, project_id).await?;
    let record = load(&dbs.local, project_id).await?;
    let definitions = match &path {
        Some(path) => project_definitions(&roots_for(config_dir, &key, path, record.as_ref())),
        None => Vec::new(),
    };
    let configuration = match &path {
        Some(_) => {
            let db = cairn_core_base::projects::crud::owning_db(dbs, project_id)
                .await
                .map_err(|e| e.to_string())?;
            declared_commands(&ProjectSourceContext::load_in(&db, config_dir, project_id).await?)
        }
        None => Vec::new(),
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
        definitions,
        configuration,
    })
}

/// The operator trusts the project's checkout. Every definition in its
/// `.cairn/` and every command its configuration declares takes effect at
/// once, and so does every later change to them. Trusting an already-trusted
/// project changes nothing.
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

/// The operator withdraws trust from the project. Takes effect at the next
/// resolution.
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

/// Record `project_id` as trusted at the checkout its row names now, for
/// fixtures that exercise what a project's `.cairn/` declares rather than trust
/// itself. Safe beside the orchestrator's startup [`refresh`], which runs on its
/// own task: both go through the serialized refresh, so the last one to run
/// read this row.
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
    // Boxed so the refresh's state stays out of fixtures that bound their own
    // future size.
    Box::pin(refresh_local(db, None)).await.unwrap();
}

/// A pause between a refresh's reads and its registry write, so a test can
/// hold one refresh at the point where its view of the rows may go stale, and
/// a signal when a refresh arrives at the serialization lock.
#[cfg(test)]
mod refresh_pause {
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

    /// Pause the next refresh of `source` after its reads. The first receiver
    /// resolves once it has read; it writes the registry once the sender fires.
    pub(super) fn install(source: &str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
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

    fn arrivals() -> &'static Mutex<HashMap<String, oneshot::Sender<()>>> {
        static ARRIVALS: OnceLock<Mutex<HashMap<String, oneshot::Sender<()>>>> = OnceLock::new();
        ARRIVALS.get_or_init(Default::default)
    }

    /// Resolves when the next refresh of `source` arrives at the lock.
    pub(super) fn arrival(source: &str) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        arrivals().lock().unwrap().insert(source.to_string(), tx);
        rx
    }

    pub(super) fn arrive(source: &str) {
        if let Some(tx) = arrivals().lock().unwrap().remove(source) {
            let _ = tx.send(());
        }
    }

    pub(super) async fn after_reads(source: &str) {
        let pause = pauses().lock().unwrap().remove(source);
        if let Some(pause) = pause {
            let _ = pause.read.send(());
            let _ = pause.go.await;
        }
    }
}

#[cfg(test)]
mod tests;
