use cairn_config::library::{self, LibraryKind, LibraryRoots, Listed, Origin};

use crate::config::ConfigResult;

pub struct Links {
    pub bare: fn(&str) -> String,
    pub project: fn(&str, &str) -> String,
}

pub fn links(kind: LibraryKind) -> Links {
    use cairn_uri::*;
    match kind {
        LibraryKind::Addon => Links {
            bare: build_addon_uri,
            project: build_project_addon_uri,
        },
        LibraryKind::Agent => Links {
            bare: build_agent_uri,
            project: build_project_agent_uri,
        },
        LibraryKind::Recipe => Links {
            bare: build_recipe_uri,
            project: build_project_recipe_uri,
        },
        LibraryKind::Skill => Links {
            bare: |id| build_skill_uri(id, &[]),
            project: |project, id| build_project_skill_uri(project, id, &[]),
        },
        LibraryKind::Response => Links {
            bare: build_response_uri,
            project: build_project_response_uri,
        },
        LibraryKind::Route => Links {
            bare: build_route_uri,
            project: build_project_route_uri,
        },
        LibraryKind::Workflow => Links {
            bare: build_workflow_uri,
            project: build_project_workflow_uri,
        },
    }
}

pub fn item_link(
    kind: LibraryKind,
    id: &str,
    origin: &Origin,
    project_key: Option<&str>,
    links: &Links,
) -> String {
    match origin {
        Origin::Project { .. } => match project_key {
            Some(project) => (links.project)(project, id),
            None => (links.bare)(id),
        },
        Origin::Pack { id: pack } => library::pack_item_uri(pack, kind, id),
        Origin::Workspace => (links.bare)(id),
    }
}

fn row_line<T>(
    kind: LibraryKind,
    row: &Listed<T>,
    project_key: Option<&str>,
    links: &Links,
    describe: &impl Fn(&T) -> String,
) -> String {
    let description = match &row.entry {
        ConfigResult::Ok(item) => describe(item),
        ConfigResult::Err { error, .. } => format!("unreadable: {error}"),
    };
    format!(
        "- [{}]({}) [{}] — {}\n",
        row.name,
        item_link(kind, &row.name, &row.origin, project_key, links),
        row.origin_label(),
        description,
    )
}

pub fn append_project_read_notice(out: &mut String, roots: &LibraryRoots) {
    if let Some(notice) = roots.project_read_notice() {
        out.push_str(&notice);
        out.push_str("\n\n");
    }
}

#[allow(clippy::too_many_arguments)]
pub fn render_collection<T>(
    heading: &str,
    noun: &str,
    kind: LibraryKind,
    rows: Vec<Listed<T>>,
    project_key: Option<&str>,
    project_only: bool,
    roots: &LibraryRoots,
    describe: impl Fn(&T) -> String,
) -> String {
    let links = &links(kind);
    let rows: Vec<Listed<T>> = rows
        .into_iter()
        .filter(|row| !project_only || row.origin.is_project())
        .collect();
    let (in_force, skipped): (Vec<_>, Vec<_>) =
        rows.into_iter().partition(|row| row.status.is_active());

    let mut out = match project_key {
        Some(key) => format!("# {heading} — {key} context\n\n"),
        None => format!("# {heading} — workspace\n\n"),
    };
    append_project_read_notice(&mut out, roots);
    out.push_str(&format!("{} {noun}(s)\n\n", in_force.len()));
    if in_force.is_empty() {
        out.push_str(&format!("No {noun}s found.\n\n"));
    } else {
        for row in &in_force {
            out.push_str(&row_line(kind, row, project_key, links, &describe));
        }
        out.push('\n');
    }
    if !skipped.is_empty() {
        out.push_str("## Not in force\n\n");
        for row in &skipped {
            out.push_str(&row_line(kind, row, project_key, links, &describe));
        }
        out.push_str(&format!(
            "\nA project definition takes effect once the operator trusts the project in {}. A name two packs define is refused until a local definition stands in front or one pack's item is removed.\n\n",
            library::TRUST_SETTINGS_PLACE
        ));
    }
    out
}

pub fn origin_lines(kind: LibraryKind, id: &str, origin: &Origin, shadows: &[Origin]) -> String {
    let mut out = format!("Origin: {}\n", origin.label());
    if !shadows.is_empty() {
        let shadows: Vec<String> = shadows
            .iter()
            .map(|origin| match origin {
                Origin::Pack { id: pack } => format!(
                    "{} ({})",
                    origin.label(),
                    library::pack_item_uri(pack, kind, id)
                ),
                _ => origin.label(),
            })
            .collect();
        out.push_str(&format!("Shadows: {}\n", shadows.join(", ")));
    }
    out
}
