//! The one constructor for the library roots a project resolves through.
//!
//! A project's definitions come from its selected config source, which only the
//! project's database row names. Callers holding a project ID resolve roots here
//! rather than building them from a checkout path, which can only ever mean the
//! in-tree source.
//!
//! In-tree projects keep `<checkout>/.cairn` and the operator's recorded trust.
//! Workspace projects resolve to the store's committed view for the snapshot the
//! source context pinned: trusted by construction, still listed as the project's
//! own layer under its key, and never entered in the checkout trust registry.
//! A committed view is retained per commit, so the roots stay valid after the
//! context that produced them is dropped.

use std::path::Path;

use cairn_config::library::{LibraryRoots, ProjectLayer};

use super::project_source_context::ProjectSourceContext;
use cairn_core_base::storage::{run_db_blocking, LocalDb};

/// The project layer `ctx` selects.
pub fn project_layer(ctx: &ProjectSourceContext) -> ProjectLayer {
    cairn_config::project_source::library_root(&ctx.source(), &ctx.project_key, &ctx.checkout)
}

/// The workspace at `config_dir`, its packs, and the project `ctx` selects.
pub fn roots(config_dir: &Path, ctx: Option<&ProjectSourceContext>) -> LibraryRoots {
    let roots = LibraryRoots::workspace(config_dir);
    match ctx {
        Some(ctx) => roots.with_project(project_layer(ctx)),
        None => roots,
    }
}

/// The roots for `project_id`'s selected source, or the workspace alone for
/// `None`. `config_dir` is both the workspace layer and the Cairn home the
/// project's config store lives under. A project whose source cannot be
/// resolved is an error, never an implicit in-tree selection.
pub async fn load(
    db: &LocalDb,
    config_dir: &Path,
    project_id: Option<&str>,
) -> Result<LibraryRoots, String> {
    let Some(project_id) = project_id else {
        return Ok(LibraryRoots::workspace(config_dir));
    };
    let ctx = ProjectSourceContext::load_in(db, config_dir, project_id).await?;
    Ok(roots(config_dir, Some(&ctx)))
}

/// [`load`] from synchronous code.
pub fn load_blocking(
    db: &LocalDb,
    config_dir: &Path,
    project_id: Option<&str>,
) -> Result<LibraryRoots, String> {
    if project_id.is_none() {
        return Ok(LibraryRoots::workspace(config_dir));
    }
    run_db_blocking(|| load(db, config_dir, project_id))
}

/// The contextual package policy `ctx`'s project declares (none without a
/// project), read from the same source its definitions come from.
pub fn contextual_packages(
    ctx: Option<&ProjectSourceContext>,
) -> super::contextual_packages::ContextualPackagesConfig {
    let source = ctx.map(ProjectSourceContext::source);
    super::contextual_packages::load_contextual_packages(source.as_ref())
}

/// Refuse a direct file write to `path` when it lies inside a committed store
/// view under the Cairn home `config_dir`, whatever project it belongs to.
pub fn refuse_store_view_path(config_dir: &Path, path: &Path) -> Result<(), String> {
    if path.starts_with(cairn_core_base::project_config_store::views_root(
        config_dir,
    )) {
        return Err(format!(
            "{} is part of a committed project config store view, which this save cannot write directly. Edit the definition through a library write, which records an attributed store commit. Nothing was changed.",
            path.display()
        ));
    }
    Ok(())
}
