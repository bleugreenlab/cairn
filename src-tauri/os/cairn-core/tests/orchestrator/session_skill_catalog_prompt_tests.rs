use cairn_config::library::{LibraryRoots, PackLayer, ProjectLayer, ProjectTrust};
use cairn_config::skills::{contextual_skill_groups, SkillGroups};
use cairn_core::internal::orchestrator::session::render_skill_catalog;
use std::collections::HashSet;
use std::path::Path;

fn write_skill(layer: &Path, id: &str, parent: Option<&str>) {
    let dir = layer.join("skills").join(id);
    std::fs::create_dir_all(&dir).unwrap();
    let mut name = id.to_string();
    name[..1].make_ascii_uppercase();
    let metadata = parent.map_or(String::new(), |parent| {
        format!("metadata:\n  parent: {parent}\n")
    });
    let layer = layer.file_name().unwrap().to_str().unwrap();
    std::fs::write(
        dir.join("SKILL.md"),
        format!("---\nname: {name}\ndescription: {name} from {layer}\n{metadata}---\n\nBody."),
    )
    .unwrap();
}

fn groups(home: &Path) -> SkillGroups {
    let project = home.join("project");
    let mut roots = LibraryRoots::workspace(home.join("workspace")).with_project(ProjectLayer {
        key: "test".into(),
        path: project.clone(),
        definitions_root: project,
        trust: ProjectTrust::Trusted,
        pinned: false,
    });
    roots.packs = ["core", "optional"]
        .map(|id| PackLayer {
            id: id.into(),
            root: home.join(id),
            removed: Default::default(),
        })
        .into();
    contextual_skill_groups(&roots, &Default::default()).unwrap()
}

#[test]
fn catalog_keeps_only_visible_skill_entries_and_their_group_headings() {
    let temp = tempfile::tempdir().unwrap();
    for (id, parent) in [
        ("guide", None),
        ("alpha", Some("guide")),
        ("beta", Some("guide")),
        ("orphan", Some("absent")),
        ("solo", None),
    ] {
        write_skill(&temp.path().join("core"), id, parent);
    }
    let groups = groups(temp.path());
    let full = render_skill_catalog(&groups, &HashSet::new());
    assert!(full.contains("- **Guide** (`guide`): Guide from core\n  - `alpha`\n  - `beta`\n"));
    assert!(full.contains("- **Orphan** (`orphan`): Orphan from core\n"));
    assert!(!full.contains("not listed here"), "{full}");
    let compact = render_skill_catalog(&groups, &HashSet::from(["guide", "alpha", "solo"]));
    assert!(
        compact.ends_with("- **Guide**\n  - `beta`\n- **Orphan** (`orphan`): Orphan from core\n")
    );
    assert!(!compact.contains("Guide from core"));
    assert!(!compact.contains("`alpha`"));
    assert!(!compact.contains("`solo`"));
    use cairn_common::token_meter::TokenMeter;
    let meter = &cairn_session::token_meters::O200K_TOKEN_METER;
    let (before, after) = (meter.count(&full), meter.count(&compact));
    eprintln!("Grouped catalog fixture (o200k): {before} -> {after} tokens");
    assert!(after < before);

    assert!(render_skill_catalog(
        &groups,
        &HashSet::from(["guide", "alpha", "beta", "orphan", "solo"])
    )
    .is_empty());
}

#[test]
fn workspace_and_optional_pack_skills_are_counted_instead_of_listed() {
    let temp = tempfile::tempdir().unwrap();
    let write = |layer: &str, id, parent| write_skill(&temp.path().join(layer), id, parent);
    write("core", "browser", None);
    write("workspace", "browser", None);
    write("core", "terminal", None);
    write("core", "tabs", Some("motion"));
    write("core", "tricks", Some("terminal"));
    write("workspace", "tips", Some("terminal"));
    write("workspace", "motion", None);
    write("workspace", "writing", None);
    write("project", "writing", None);
    write("optional", "matlab", None);

    let groups = groups(temp.path());
    assert_eq!(
        groups
            .on_demand()
            .map(|skill| skill.id.as_str())
            .collect::<Vec<_>>(),
        ["matlab", "motion", "tips"]
    );
    let listing = |catalog: &str| catalog[catalog.find("\n\n- ").unwrap() + 2..].to_string();
    let catalog = render_skill_catalog(&groups, &HashSet::new());
    assert_eq!(
        listing(&catalog),
        "- **Browser** (`browser`): Browser from workspace\n\
         - **Tabs** (`tabs`): Tabs from core\n\
         - **Terminal** (`terminal`): Terminal from core\n  - `tricks`\n\
         - **Writing** (`writing`): Writing from project\n"
    );
    assert!(
        catalog.contains("3 more specialized skills are available but not listed here."),
        "{catalog}"
    );
    assert!(
        catalog.contains(r#"`search({items:[{query:"...", kind:"skill"}]})`"#),
        "{catalog}"
    );

    let pinned = render_skill_catalog(&groups, &HashSet::from(["motion", "tips"]));
    assert!(
        pinned.contains("1 more specialized skill is available but not listed here."),
        "{pinned}"
    );
    assert!(listing(&pinned).contains("- **Motion**\n  - `tabs`\n"));
}

#[test]
fn a_library_with_nothing_to_list_still_says_how_to_find_skills() {
    let temp = tempfile::tempdir().unwrap();
    write_skill(&temp.path().join("workspace"), "motion", None);
    let catalog = render_skill_catalog(&groups(temp.path()), &HashSet::new());
    assert!(catalog.starts_with("## Skills\n\n1 more specialized skill"));
    assert!(catalog.contains("`cairn://skills`"));
    assert!(!catalog.contains("motion"), "{catalog}");
}
