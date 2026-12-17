//! Library definitions as search documents.
//!
//! For each scope (every project, and the workspace as the empty scope) the
//! definitions in force there: `LibraryRoots::list` rows whose status is
//! Active, so an untrusted project layer, a shadowed definition and a pack
//! collision never enter, nor does an item a pack offers but nobody
//! installed. One content type per library kind. A document's body is its
//! definition file (`SKILL.md`, the agent, recipe, response or route file, a
//! workflow's `workflow.yaml`) capped like a project file, and its address is
//! the bare `cairn://skills/ID` (and the like), which resolves to the
//! definition in force for the reader's project.
//!
//! Project definitions come from the project's selected source (its
//! checkout's `.cairn/` for an in-tree project), so a project skill can be
//! both a `file` hit (the default branch's text) and a `skill` hit (the text
//! in force). Freshness is [`spawn_sweep`]: about once a minute each scope's
//! roots are stamped from the layers (trust included) and the metadata of
//! every listing input, and a scope whose stamp moved is resynced.

use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};

use cairn_config::library::{LibraryItem, LibraryRoots};
use cairn_config::ConfigResult;
use cairn_db::storage::{
    queue_external_at, ExternalDoc, ExternalEntry, ExternalOp, ExternalSource,
};
use cairn_uri::LibraryKind;

use crate::models::SearchContentType;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

/// The outbox `source_table` and cursor name of library definitions.
pub const SOURCE: &str = "library";

/// How often the sweep stamps every scope.
const SWEEP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// The content type of one library kind.
pub fn content_type(kind: LibraryKind) -> SearchContentType {
    match kind {
        LibraryKind::Skill => SearchContentType::Skill,
        LibraryKind::Agent => SearchContentType::Agent,
        LibraryKind::Recipe => SearchContentType::Recipe,
        LibraryKind::Workflow => SearchContentType::Workflow,
        LibraryKind::Response => SearchContentType::Response,
        LibraryKind::Route => SearchContentType::Route,
    }
}

pub struct LibraryDefinitions {
    config_dir: PathBuf,
}

impl LibraryDefinitions {
    pub fn new(config_dir: PathBuf) -> Self {
        Self { config_dir }
    }
}

/// One definition in force: its id, title and definition file.
struct Definition {
    kind: LibraryKind,
    id: String,
    title: String,
    path: PathBuf,
}

fn in_force<T: LibraryItem>(
    kind: LibraryKind,
    rows: Result<Vec<cairn_config::library::Listed<T>>, String>,
    describe: impl Fn(&T) -> (String, PathBuf),
    out: &mut Vec<Definition>,
) {
    let rows = match rows {
        Ok(rows) => rows,
        Err(error) => {
            log::warn!(
                "search: {} definitions were not listed: {error}",
                kind.as_str()
            );
            return;
        }
    };
    for entry in cairn_config::library::active(rows) {
        if let ConfigResult::Ok(item) = entry {
            let (title, path) = describe(&item);
            out.push(Definition {
                kind,
                id: item.library_id().to_string(),
                title,
                path,
            });
        }
    }
}

/// Every definition in force through `roots`.
fn definitions(roots: &LibraryRoots) -> Vec<Definition> {
    let mut out = Vec::new();
    let titled = |name: &str, description: &str| {
        if description.is_empty() {
            name.to_string()
        } else {
            format!("{name}: {description}")
        }
    };
    in_force(
        LibraryKind::Skill,
        crate::config::skills::list_skill_rows(roots),
        |skill| {
            (
                titled(&skill.name, &skill.description),
                skill.file_path.clone(),
            )
        },
        &mut out,
    );
    in_force(
        LibraryKind::Agent,
        cairn_config::agents::list_agent_rows(roots),
        |agent| {
            (
                titled(&agent.name, &agent.description),
                agent.file_path.clone(),
            )
        },
        &mut out,
    );
    in_force(
        LibraryKind::Recipe,
        crate::config::recipes::list_recipe_rows(roots),
        |recipe| (recipe.library_id().to_string(), recipe.file_path.clone()),
        &mut out,
    );
    in_force(
        LibraryKind::Workflow,
        crate::config::workflows::list_workflow_rows(roots),
        |workflow| {
            (
                titled(&workflow.name, &workflow.description),
                workflow.dir_path.join("workflow.yaml"),
            )
        },
        &mut out,
    );
    in_force(
        LibraryKind::Response,
        crate::config::responses::list_response_rows(roots),
        |response| (response.id.clone(), response.file_path.clone()),
        &mut out,
    );
    in_force(
        LibraryKind::Route,
        crate::config::routes::list_route_rows(roots),
        |route| (route.id.clone(), route.file_path.clone()),
        &mut out,
    );
    out
}

/// The documents of every definition in force through `roots`, or of those
/// whose id is in `keys`.
pub(crate) fn read_documents(roots: &LibraryRoots, keys: Option<&[String]>) -> Vec<ExternalDoc> {
    definitions(roots)
        .into_iter()
        .filter(|definition| keys.is_none_or(|keys| keys.contains(&definition.id)))
        .filter_map(|definition| {
            let bytes = std::fs::read(&definition.path).ok()?;
            let (body, _) = super::files::indexed_text(&bytes)?;
            Some(ExternalDoc {
                content_type: content_type(definition.kind),
                key: definition.id,
                title: definition.title,
                body,
                created_at: 0,
            })
        })
        .collect()
}

/// A marker that moves when anything a listing reads does: the layers
/// (project trust included) and every listing input's size and time.
pub(crate) fn stamp(roots: &LibraryRoots) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    format!("{:?}", roots.project).hash(&mut hasher);
    format!("{:?}", roots.packs).hash(&mut hasher);
    for kind in LibraryKind::ALL {
        for input in cairn_config::library::list_inputs(roots, kind) {
            input.hash(&mut hasher);
            if let Ok(metadata) = std::fs::metadata(&input) {
                metadata.len().hash(&mut hasher);
                metadata.modified().ok().hash(&mut hasher);
            }
        }
    }
    format!("{:016x}", hasher.finish())
}

async fn roots_for(db: &LocalDb, config_dir: &Path, scope: &str) -> Result<LibraryRoots, String> {
    crate::config::library_roots::load(db, config_dir, (!scope.is_empty()).then_some(scope)).await
}

async fn every_scope(db: &LocalDb) -> DbResult<Vec<String>> {
    let mut scopes = vec![String::new()];
    scopes.extend(
        db.query_all("SELECT id FROM projects", (), |row| row.text(0))
            .await?,
    );
    Ok(scopes)
}

#[async_trait::async_trait]
impl ExternalSource for LibraryDefinitions {
    fn source_table(&self) -> &'static str {
        SOURCE
    }

    fn content_types(&self) -> &'static [SearchContentType] {
        &SearchContentType::LIBRARY
    }

    async fn scopes(&self, db: &LocalDb) -> DbResult<Vec<String>> {
        every_scope(db).await
    }

    /// A scope whose roots cannot be resolved (a project that is gone, or
    /// whose source is unreadable) has no documents, so its resync deletes
    /// whatever the index holds for it.
    async fn documents(
        &self,
        db: &LocalDb,
        scope: &str,
        keys: Option<&[String]>,
    ) -> DbResult<Vec<ExternalDoc>> {
        let Ok(roots) = roots_for(db, &self.config_dir, scope).await else {
            return Ok(Vec::new());
        };
        let keys = keys.map(<[String]>::to_vec);
        tokio::task::spawn_blocking(move || read_documents(&roots, keys.as_deref()))
            .await
            .map_err(|error| DbError::Search(format!("library definitions: {error}")))
    }
}

/// Queue a resync of every scope whose stamp moved since it was indexed.
pub(crate) async fn sweep(db: &LocalDb, config_dir: &Path) -> DbResult<()> {
    for scope in every_scope(db).await? {
        let roots = match roots_for(db, config_dir, &scope).await {
            Ok(roots) => roots,
            Err(error) => {
                log::debug!("search: library scope {scope:?} was not stamped: {error}");
                continue;
            }
        };
        let stamp = tokio::task::spawn_blocking(move || stamp(&roots))
            .await
            .map_err(|error| DbError::Search(format!("library stamp: {error}")))?;
        let previous = super::cursor(db, SOURCE, &scope).await?;
        if previous.as_deref() == Some(stamp.as_str()) {
            continue;
        }
        let resync = ExternalEntry {
            source_table: SOURCE,
            content_type: SearchContentType::Skill,
            source_id: scope.clone(),
            op: ExternalOp::Resync,
        };
        // A lost swap means another sweep just stamped the scope; the next
        // sweep compares again.
        queue_external_at(
            db,
            vec![resync],
            SOURCE,
            &scope,
            previous.as_deref(),
            &stamp,
        )
        .await?;
    }
    Ok(())
}

/// Sweep every library scope, and every project's files, about once a minute
/// for as long as the orchestrator runs: a definition written to disk is
/// findable within about a minute, and a default-branch advance whose
/// notification was missed is caught up.
pub(crate) fn spawn_sweep(orch: &Orchestrator) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut tick = tokio::time::interval(SWEEP_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            if let Err(error) = sweep(&orch.db.local, &orch.config_dir).await {
                log::warn!("search: library sweep failed: {error}");
            }
            super::files::refresh_all(&orch).await;
        }
    });
}

#[cfg(test)]
mod tests;
