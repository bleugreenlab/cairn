use super::*;
use crate::allotment::AllotmentEntry;
use crate::library::{test_support::*, ListedStatus, ProjectTrust};

fn fixture(bodies: &str) -> String {
    format!("---\nname: Addon\n---\n{bodies}")
}

fn install(workspace: &Path, pack: &str, id: &str, content: &str) -> PathBuf {
    install_pack_lock(workspace, pack, &[]);
    write_pack_item(workspace, pack, KIND, id, content)
}

#[test]
fn resolves_and_lists_each_layer_with_canonical_id_and_shadowing() {
    let workspace = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let home = workspace.path();
    install(home, "one", "Focus", &fixture("pack"));
    write_item(home, KIND, "focus", &fixture("workspace"));
    write_item(
        &project_root(repo.path()),
        KIND,
        "FOCUS",
        &fixture("project"),
    );
    let project =
        |trust| LibraryRoots::workspace(home).with_project(project(repo.path(), "demo", trust));

    let roots = project(ProjectTrust::Trusted);
    let resolved = resolve_addon(&roots, "focus").unwrap();
    assert_eq!(resolved.item.id, "FOCUS");
    assert_eq!(resolved.item.body, "project");
    assert_eq!(
        resolved.shadows,
        [Origin::Workspace, Origin::Pack { id: "one".into() }]
    );
    let pin = resolve_and_pin_addon(&roots, "cairn://p/demo/addons/focus").unwrap();
    assert_eq!(pin.address, "cairn://p/demo/addons/FOCUS");

    let roots = project(ProjectTrust::Untrusted);
    assert_eq!(
        resolve_addon(&roots, "cairn://addons/focus")
            .unwrap()
            .item
            .body,
        "workspace"
    );
    assert!(matches!(
        resolve_and_pin_addon(&roots, "cairn://p/demo/addons/focus"),
        Err(ResolveError::Untrusted { .. })
    ));
    write_item(
        &project_root(repo.path()),
        KIND,
        "only-here",
        &fixture("private"),
    );
    assert!(matches!(
        resolve_and_pin_addon(&roots, "only-here"),
        Err(ResolveError::Untrusted { .. })
    ));
    assert!(list_addon_rows(&roots)
        .unwrap()
        .iter()
        .any(|row| { row.name == "only-here" && row.status == ListedStatus::Untrusted }));
    let pinned = resolve_and_pin_addon(&roots, "cairn://packs/one/addons/focus").unwrap();
    assert_eq!(pinned.id, "Focus");
    assert_eq!(pinned.address, "cairn://packs/one/addons/Focus");
    assert_eq!(pinned.body, "pack");

    write_item(
        &project_root(repo.path()),
        KIND,
        "FOCUS",
        "---\nhooks: []\n---\n",
    );
    assert!(matches!(
        resolve_and_pin_addon(&project(ProjectTrust::Trusted), "focus"),
        Err(ResolveError::Invalid { .. })
    ));
    assert!(matches!(
        resolve_and_pin_addon(&roots, "nothing-here"),
        Err(ResolveError::NotFound { .. })
    ));
}

#[test]
fn pack_collisions_and_removal_use_the_pack_lock() {
    let workspace = tempfile::tempdir().unwrap();
    let home = workspace.path();
    let path = install(home, "a", "test", &fixture("one"));
    let path_b = install(home, "b", "test", &fixture("two"));
    let roots = || LibraryRoots::workspace(home);
    assert!(matches!(
        resolve_and_pin_addon(&roots(), "test"),
        Err(ResolveError::Collision { packs, .. }) if packs == ["a", "b"]
    ));

    for (id, path) in [("a", &path), ("b", &path_b)] {
        library::remove_definition(
            &roots(),
            KIND,
            "test",
            &Origin::Pack { id: id.into() },
            path,
        )
        .unwrap();
        assert!(matches!(
            resolve_and_pin_addon(&roots(), &format!("cairn://packs/{id}/addons/Test")),
            Err(ResolveError::Removed { .. })
        ));
        if id == "a" {
            assert_eq!(resolve_and_pin_addon(&roots(), "test").unwrap().body, "two");
        }
    }
    assert!(matches!(
        resolve_and_pin_addon(&roots(), "test"),
        Err(ResolveError::Removed { .. })
    ));
    assert!(list_addon_rows(&roots()).unwrap().is_empty());
    crate::pack::lock::restore_removed_items(&cairn_platform::services::RealFileSystem, home, "a")
        .unwrap();
    assert_eq!(resolve_and_pin_addon(&roots(), "test").unwrap().body, "one");
}

#[test]
fn reserved_addons_keep_their_artifact_in_every_layer() {
    let artifact = |name, policy| {
        format!(
        "---\nartifact: {{name: {name}, schema: {{type: object}}, confirmPolicy: {policy}}}\n---\nbody"
    )
    };
    for origin in [
        Origin::Workspace,
        Origin::Project { key: "test".into() },
        Origin::Pack { id: "test".into() },
    ] {
        for (id, wrong_name, wrong_policy, good_name, good_policy) in [
            ("Plan", "board", "auto", "plan", "user"),
            ("coordinate", "plan", "user", "board", "auto"),
        ] {
            for invalid in [
                fixture("missing"),
                artifact(wrong_name, good_policy),
                artifact(good_name, wrong_policy),
            ] {
                let error = parse_addon(id, &invalid, origin.clone()).unwrap_err();
                assert!(
                    error.contains(&format!("artifact.name: {good_name}")),
                    "{error}"
                );
                assert!(
                    error.contains(&format!("artifact.confirmPolicy: {good_policy}")),
                    "{error}"
                );
            }
            assert!(parse_addon(id, &artifact(good_name, good_policy), origin.clone()).is_ok());
        }
    }
}

#[test]
fn frontmatter_is_closed_and_schema_is_validated() {
    for (field, keys) in [
        (
            "hooks: []",
            &[
                "name",
                "description",
                "bundles",
                "models",
                "delegate",
                "artifact",
            ][..],
        ),
        (
            "delegate: {agent: explore, hooks: []}",
            &["agent", "models"][..],
        ),
        (
            "artifact: {name: board, confirmPolicy: auto, schema: {}, hook: nope}",
            &["name", "schema", "confirmPolicy"][..],
        ),
    ] {
        let error =
            parse_addon("x", &format!("---\n{field}\n---\n"), Origin::Workspace).unwrap_err();
        assert!(error.contains("unknown field"), "{error}");
        for key in keys {
            assert!(error.contains(&format!("`{key}`")), "{error}");
        }
    }
    for artifact in [
        "{name: board, schema: true, confirmPolicy: auto}",
        "{name: board, schema: {type: nonsense}, confirmPolicy: auto}",
        "{name: board, schema: {}, confirmPolicy: wrong}",
        "{name: create-pr, schema: {}, confirmPolicy: auto}",
    ] {
        assert!(parse_addon(
            "x",
            &format!("---\nartifact: {artifact}\n---\n"),
            Origin::Workspace
        )
        .is_err());
    }
}

#[test]
fn pins_override_allotments_without_replacing_pack_text_or_agent_pins() {
    let workspace = tempfile::tempdir().unwrap();
    let home = workspace.path();
    let markdown =
        "---\nmodels: [md]\ndelegate: {agent: explore, models: [sm]}\n---\n\nFrom the pack.\n";
    let path = install(home, "core", "test", markdown);
    let roots = LibraryRoots::workspace(home);
    std::fs::write(
        agent_pins::pins_path(home),
        "agents:\n  pr-review: {models: [xl, lg]}\n  inference-profiler: {icon: beaker, models: [md]}\n",
    )
    .unwrap();
    let agents = agent_pins::load_pins(home).agents;
    let base = resolve_and_pin_addon(&roots, "test").unwrap();
    let models = |pool: &str| Some(vec![AllotmentEntry::Pool(pool.into())]);
    set_addon_pin(
        &roots,
        "Test",
        AddonPin {
            models: models("xl"),
            delegate_models: models("lg"),
        },
    )
    .unwrap();
    let file = resolve_addon(&roots, "test").unwrap().item;
    assert_eq!(file.authored_models.models, models("md"));
    assert_eq!(file.authored_models.delegate_models, models("sm"));
    let pin = resolve_and_pin_addon(&roots, "test").unwrap();
    assert_eq!(pin.frontmatter.models, models("xl"));
    assert_eq!(
        pin.frontmatter.delegate.as_ref().unwrap().models,
        models("lg")
    );
    assert_eq!(pin.body, "\nFrom the pack.\n");
    assert_eq!(pin.revision, base.revision);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), markdown);
    assert_eq!(agent_pins::load_pins(home).agents, agents);
    assert_eq!(
        serde_json::from_value::<PinnedAddon>(serde_json::to_value(&pin).unwrap()).unwrap(),
        pin
    );

    update_addon_pin(&roots, "test", |pin| pin.models = None).unwrap();
    let reset = resolve_and_pin_addon(&roots, "test").unwrap();
    assert_eq!(reset.frontmatter.models, models("md"));
    assert_eq!(reset.frontmatter.delegate.unwrap().models, models("lg"));
    std::fs::write(
        &path,
        markdown.replace("From the pack.", "Updated pack prose."),
    )
    .unwrap();
    let changed = resolve_and_pin_addon(&roots, "test").unwrap();
    assert_ne!(changed.revision, pin.revision);
    assert_eq!(changed.body, "\nUpdated pack prose.\n");
    assert_eq!(changed.frontmatter.delegate.unwrap().models, models("lg"));

    std::fs::write(path, fixture("Pack no longer declares a delegate.")).unwrap();
    update_addon_pin(&roots, "test", |pin| pin.models = models("xl")).unwrap();
    let file = resolve_addon(&roots, "test").unwrap().item;
    assert_eq!(file.frontmatter.models, models("xl"));
    assert!(file.pin.delegate_models.is_none());
    assert!(update_addon_pin(&roots, "test", |pin| pin.delegate_models = models("sm")).is_err());
    update_addon_pin(&roots, "test", |pin| pin.delegate_models = None).unwrap();
}

#[test]
fn empty_file_allotments_are_invalid_but_empty_pins_restore_defaults() {
    for key in ["models", "delegate.models"] {
        let yaml = if key == "models" {
            "models: []"
        } else {
            "delegate: {agent: explore, models: []}"
        };
        let error =
            parse_addon("x", &format!("---\n{yaml}\n---\n"), Origin::Workspace).unwrap_err();
        assert!(error.contains(&format!("{key} must contain at least one entry")));
    }

    let workspace = tempfile::tempdir().unwrap();
    let home = workspace.path();
    install(
        home,
        "core",
        "x",
        "---\nmodels: [lg]\ndelegate: {agent: explore, models: [md]}\n---\n",
    );
    let roots = LibraryRoots::workspace(home);
    let original = resolve_and_pin_addon(&roots, "x").unwrap();
    let xl = || Some(vec![AllotmentEntry::Pool("xl".into())]);
    set_addon_pin(
        &roots,
        "x",
        AddonPin {
            models: xl(),
            delegate_models: xl(),
        },
    )
    .unwrap();
    update_addon_pin(&roots, "x", |pin| {
        pin.models = Some(vec![]);
        pin.delegate_models = Some(vec![]);
    })
    .unwrap();
    assert_eq!(resolve_and_pin_addon(&roots, "x").unwrap(), original);
    assert!(agent_pins::load_pins(home).addons.is_empty());
}
