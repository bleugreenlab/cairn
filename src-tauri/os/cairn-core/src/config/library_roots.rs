use std::path::Path;

use cairn_config::library::{LibraryRoots, ProjectLayer};

use super::project_source_context::ProjectSourceContext;
use cairn_core_base::storage::{run_db_blocking, LocalDb};

pub fn project_layer(ctx: &ProjectSourceContext) -> ProjectLayer {
    cairn_config::project_source::library_root(&ctx.source(), &ctx.project_key, &ctx.checkout)
}

pub fn roots(config_dir: &Path, ctx: Option<&ProjectSourceContext>) -> LibraryRoots {
    let roots = LibraryRoots::workspace(config_dir);
    match ctx {
        Some(ctx) => roots.with_project(project_layer(ctx)),
        None => roots,
    }
}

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

pub fn contextual_packages(
    ctx: Option<&ProjectSourceContext>,
) -> super::contextual_packages::ContextualPackagesConfig {
    let source = ctx.map(ProjectSourceContext::source);
    super::contextual_packages::load_contextual_packages(source.as_ref())
}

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
