use cairn_config::library::{LibraryKind, Resolved};
use cairn_core::config::addons::{self, FileAddon};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::library_listing::{
    links, origin_lines, render_collection,
};

use crate::library_scope::LibraryScope;

pub(crate) async fn collection(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: Option<&str>,
) -> Result<String, String> {
    let scope = LibraryScope::resolve(orch, request, project).await?;
    let rows = addons::list_addon_rows(&scope.roots)?;
    Ok(render_collection(
        "Addons",
        "addon",
        LibraryKind::Addon,
        rows,
        scope.project_key(),
        project.is_some(),
        &links(LibraryKind::Addon),
        |addon| {
            addon
                .frontmatter
                .description
                .clone()
                .or_else(|| addon.frontmatter.name.clone())
                .unwrap_or_else(|| addon.id.clone())
        },
    ))
}

pub(crate) async fn item(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    id: &str,
    project: Option<&str>,
) -> Result<String, String> {
    let scope = LibraryScope::resolve(orch, request, project).await?;
    let reference = match project {
        Some(project) => cairn_uri::build_project_addon_uri(project, id),
        None => id.to_string(),
    };
    let resolved = addons::resolve_addon(&scope.roots, &reference).map_err(|e| e.to_string())?;
    render(&resolved)
}

pub(crate) fn render(resolved: &Resolved<FileAddon>) -> Result<String, String> {
    let addon = &resolved.item;
    let title = match addon.frontmatter.name.as_deref() {
        Some(name) if name != addon.id => format!("# Addon {name} (`{}`)", addon.id),
        _ => format!("# Addon `{}`", addon.id),
    };
    let origin = origin_lines(
        LibraryKind::Addon,
        &addon.id,
        &resolved.origin,
        &resolved.shadows,
    );
    let pins = match (
        addon.pin.models.is_some(),
        addon.pin.delegate_models.is_some(),
    ) {
        (false, false) => "",
        (true, false) => "Model pins: owner\n\n",
        (false, true) => "Model pins: delegate\n\n",
        (true, true) => "Model pins: owner, delegate\n\n",
    };
    let yaml = serde_yaml::to_string(&addon.frontmatter).map_err(|err| err.to_string())?;
    let fence_len = yaml
        .split(|ch| ch != '~')
        .map(str::len)
        .max()
        .unwrap_or(0)
        .max(2)
        + 1;
    let fence = "~".repeat(fence_len);
    Ok(format!(
        "{title}\n\n{origin}\n{pins}{fence}yaml\n{yaml}{fence}\n\n## Prompt\n\n{}",
        addon.body
    ))
}
