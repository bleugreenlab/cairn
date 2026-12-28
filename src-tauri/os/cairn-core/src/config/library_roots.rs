use std::path::Path;

use cairn_config::library::LibraryRoots;

use super::project_source_context::ProjectSourceContext;
use cairn_core_base::storage::{run_db_blocking, LocalDb};

pub(crate) mod recipe_files;
mod recorded;
#[cfg(any(test, feature = "test-utils"))]
pub use recorded::{take_view_stats, LibraryViewStats};

pub fn roots(config_dir: &Path, ctx: Option<&ProjectSourceContext>) -> LibraryRoots {
    match ctx {
        Some(ctx) => project_roots(config_dir, ctx, false),
        None => LibraryRoots::workspace(config_dir),
    }
}

pub(crate) fn trust_inspection_roots(
    config_dir: &Path,
    ctx: &ProjectSourceContext,
) -> LibraryRoots {
    project_roots(config_dir, ctx, true)
}

fn project_roots(
    config_dir: &Path,
    ctx: &ProjectSourceContext,
    inspect_untrusted: bool,
) -> LibraryRoots {
    let mut roots = LibraryRoots::workspace(config_dir);
    let mut layer =
        cairn_config::project_source::library_root(&ctx.source(), &ctx.project_key, &ctx.checkout);
    if !ctx.is_workspace() && (inspect_untrusted || layer.trust.is_trusted()) {
        match recorded::load(config_dir, ctx) {
            Ok(Some((recorded, definitions_root))) => {
                roots.recorded_project = Some(recorded);
                layer.definitions_root = definitions_root;
                layer.pinned = true;
            }
            Ok(None) => {}
            Err(error) => {
                roots.unavailable_project = Some((
                    ctx.checkout.clone(),
                    format!(
                        "Project {}'s recorded default library could not be read: {error}.",
                        ctx.project_key
                    ),
                ));
                return roots;
            }
        }
    }
    roots.with_project(layer)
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

pub async fn contextual_packages(
    db: &LocalDb,
    config_dir: &Path,
    ctx: Option<&ProjectSourceContext>,
) -> Result<super::contextual_packages::ContextualPackagesConfig, String> {
    let settings = ctx
        .map(|ctx| ctx.live_config(config_dir)?.settings_in_force())
        .transpose()?;
    let mut policy = contextual_policy(settings.as_ref());
    if let Some(ctx) = ctx {
        crate::config_disables::queries::apply_contextual_disables(
            db,
            &ctx.project_id,
            &mut policy,
        )
        .await?;
    }
    Ok(policy)
}

pub fn contextual_policy(
    settings: Option<&cairn_config::project_settings::ProjectSettingsFile>,
) -> super::contextual_packages::ContextualPackagesConfig {
    settings
        .and_then(|settings| settings.contextual_packages.clone())
        .unwrap_or_default()
        .with_pack_ownership()
}

pub(crate) use recorded::retention::{
    acquire as acquire_recorded_view, recorded_package, sweep as sweep_recorded_views,
};

pub fn refuse_store_view_path(config_dir: &Path, path: &Path) -> Result<(), String> {
    if path.starts_with(cairn_core_base::project_config_store::views_root(
        config_dir,
    )) || path.starts_with(recorded::views_root(config_dir))
    {
        return Err(format!(
            "{} is part of a committed project config store view, which this save cannot write directly. Edit the definition through a library write, which records an attributed store commit. Nothing was changed.",
            path.display()
        ));
    }
    Ok(())
}
