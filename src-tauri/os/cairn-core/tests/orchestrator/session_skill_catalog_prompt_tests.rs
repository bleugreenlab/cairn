use cairn_config::library::LibraryRoots;
use cairn_core::config::skills::contextual_skill_groups;
use cairn_core::internal::orchestrator::session::render_skill_catalog;
use std::collections::HashSet;

#[test]
fn catalog_keeps_only_visible_skill_entries_and_their_group_headings() {
    let temp = tempfile::tempdir().unwrap();
    for (id, name, parent) in [
        ("guide", "Guide", None),
        ("alpha", "Alpha", Some("guide")),
        ("beta", "Beta", Some("guide")),
        ("orphan", "Orphan", Some("absent")),
        ("solo", "Solo", None),
    ] {
        let dir = temp.path().join("skills").join(id);
        std::fs::create_dir_all(&dir).unwrap();
        let metadata = parent.map_or(String::new(), |parent| {
            format!("metadata:\n  parent: {parent}\n")
        });
        std::fs::write(
            dir.join("SKILL.md"),
            format!("---\nname: {name}\ndescription: {name} instructions\n{metadata}---\n\nBody."),
        )
        .unwrap();
    }
    let groups =
        contextual_skill_groups(&LibraryRoots::workspace(temp.path()), &Default::default())
            .unwrap();
    let full = render_skill_catalog(&groups, &HashSet::new());
    assert!(full.contains("- **Guide** (`guide`): Guide instructions\n  - `alpha`\n  - `beta`\n"));
    assert!(full.contains("- **Orphan** (`orphan`): Orphan instructions\n"));
    let compact = render_skill_catalog(&groups, &HashSet::from(["guide", "alpha", "solo"]));
    assert!(compact
        .ends_with("- **Guide**\n  - `beta`\n- **Orphan** (`orphan`): Orphan instructions\n"));
    assert!(!compact.contains("Guide instructions"));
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
