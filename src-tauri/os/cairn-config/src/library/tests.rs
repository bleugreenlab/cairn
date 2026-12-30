use super::test_support::*;
use super::*;
use serde_json::json;
use tempfile::TempDir;

#[derive(Debug, Clone)]
struct Toy {
    id: String,
    prose: String,
    tools: String,
}

impl LibraryItem for Toy {
    fn library_id(&self) -> &str {
        &self.id
    }
    fn authority(&self) -> Map<String, Value> {
        let mut map = Map::new();
        if !self.tools.is_empty() {
            map.insert("tools".into(), json!(self.tools));
        }
        map
    }
}

const KIND: LibraryKind = LibraryKind::Agent;

fn load(dir: &Path, name: &str, _origin: &Origin) -> Option<ConfigResult<Toy>> {
    let path = dir.join(format!("{name}.md"));
    let text = std::fs::read_to_string(&path).ok()?;
    let (prose, tools) = text.split_once('|').unwrap_or((&text, ""));
    Some(ConfigResult::Ok(Toy {
        id: name.to_string(),
        prose: prose.to_string(),
        tools: tools.to_string(),
    }))
}

fn enumerate(dir: &Path, origin: &Origin) -> Result<Vec<(String, ConfigResult<Toy>)>, String> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(|e| e.to_string())? {
        let path = entry.map_err(|e| e.to_string())?.path();
        let name = path.file_stem().unwrap().to_string_lossy().into_owned();
        if let Some(item) = load(dir, &name, origin) {
            out.push((name, item));
        }
    }
    Ok(out)
}

struct Fixture {
    _temp: TempDir,
    workspace: PathBuf,
    project: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = TempDir::new().unwrap();
        let workspace = temp.path().join("home");
        let project = temp.path().join("repo");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&project).unwrap();
        Fixture {
            _temp: temp,
            workspace,
            project,
        }
    }

    fn pack(&self, id: &str, name: &str, body: &str) {
        install_pack_lock(&self.workspace, id, &[]);
        write_item(&pack_root(&self.workspace, id), KIND, name, body);
    }

    fn roots(&self, trust: ProjectTrust) -> LibraryRoots {
        LibraryRoots::workspace(&self.workspace).with_project(project(&self.project, "demo", trust))
    }

    fn resolve(&self, trust: ProjectTrust, reference: &str) -> Result<Resolved<Toy>, ResolveError> {
        self.roots(trust)
            .resolve(KIND, &LibraryRef::parse(KIND, reference).unwrap(), load)
    }
}

#[test]
fn the_nearest_layer_wins_and_names_what_it_shadows() {
    let f = Fixture::new();
    f.pack("core", "build", "pack|Read");
    write_item(&f.workspace, KIND, "build", "mine|Read");
    write_item(&project_root(&f.project), KIND, "build", "repo|Read");
    let trust = ProjectTrust::Trusted;

    let resolved = f.resolve(trust, "build").unwrap();
    assert_eq!(resolved.item.prose, "repo");
    assert_eq!(resolved.origin, Origin::Project { key: "demo".into() });
    assert_eq!(
        resolved.shadows,
        vec![Origin::Workspace, Origin::Pack { id: "core".into() }]
    );

    std::fs::remove_file(project_root(&f.project).join("agents/build.md")).unwrap();
    let resolved = f.resolve(trust, "build").unwrap();
    assert_eq!(resolved.origin, Origin::Workspace);
    assert_eq!(resolved.shadows, vec![Origin::Pack { id: "core".into() }]);

    std::fs::remove_file(f.workspace.join("agents/build.md")).unwrap();
    let resolved = f.resolve(trust, "build").unwrap();
    assert_eq!(resolved.origin, Origin::Pack { id: "core".into() });
    assert!(resolved.shadows.is_empty());
}

#[test]
fn an_untrusted_project_is_skipped_and_a_name_only_it_defines_is_named() {
    let f = Fixture::new();
    write_item(&f.workspace, KIND, "build", "mine|Read");
    write_item(&project_root(&f.project), KIND, "build", "repo|Read");
    write_item(&project_root(&f.project), KIND, "deploy", "repo|Bash");

    let resolved = f.resolve(ProjectTrust::Untrusted, "build").unwrap();
    assert_eq!(resolved.origin, Origin::Workspace);
    assert!(
        resolved.shadows.is_empty(),
        "a skipped definition shadows nothing"
    );

    let error = f.resolve(ProjectTrust::Untrusted, "deploy").unwrap_err();
    assert_eq!(
        error.to_string(),
        "agent `deploy` is defined only in project demo (.cairn/agents/deploy.md), which has not been trusted on this install. The operator trusts it in Settings → Project."
    );

    let listed = f
        .roots(ProjectTrust::Untrusted)
        .list(KIND, enumerate)
        .unwrap();
    assert_eq!(active(listed).len(), 1);
}

#[test]
fn a_trusted_projects_definition_is_in_force_whatever_authority_it_carries() {
    let f = Fixture::new();
    f.pack("core", "review", "pack|Read");
    write_item(&f.workspace, KIND, "review", "mine|Read");
    write_item(&project_root(&f.project), KIND, "review", "repo|Read");

    let resolved = f.resolve(ProjectTrust::Trusted, "review").unwrap();
    assert_eq!(resolved.item.prose, "repo");

    write_item(&project_root(&f.project), KIND, "review", "repo v2|Bash");
    let resolved = f.resolve(ProjectTrust::Trusted, "review").unwrap();
    assert_eq!(resolved.item.tools, "Bash");
    assert_eq!(resolved.origin, Origin::Project { key: "demo".into() });

    write_item(&project_root(&f.project), KIND, "fresh", "p|Bash");
    assert!(f.resolve(ProjectTrust::Trusted, "fresh").is_ok());
    let listed = f
        .roots(ProjectTrust::Trusted)
        .list(KIND, enumerate)
        .unwrap();
    assert!(
        listed.iter().all(|row| row.status.is_active()),
        "{listed:?}"
    );
}

#[test]
fn a_two_pack_collision_is_refused_naming_both_until_something_local_defines_it() {
    let f = Fixture::new();
    f.pack("alpha", "pdf", "a|");
    f.pack("beta", "pdf", "b|");
    f.resolve(ProjectTrust::Untrusted, "pdf").unwrap_err();
    let listed = f
        .roots(ProjectTrust::Untrusted)
        .list(KIND, enumerate)
        .unwrap();
    assert!(active(listed).is_empty());

    let pinned = f
        .resolve(ProjectTrust::Untrusted, "cairn://packs/beta/agents/pdf")
        .unwrap();
    assert_eq!(pinned.item.prose, "b");

    write_item(&f.workspace, KIND, "pdf", "mine|");
    let resolved = f.resolve(ProjectTrust::Untrusted, "pdf").unwrap();
    assert_eq!(resolved.origin, Origin::Workspace);
    assert_eq!(resolved.shadows.len(), 2);
}

#[test]
fn the_pack_address_pins_the_packs_version_and_a_removed_item_is_named() {
    let f = Fixture::new();
    f.pack("core", "build", "pack|Read");
    write_item(&f.workspace, KIND, "build", "mine|Read");
    let pinned = f
        .resolve(ProjectTrust::Untrusted, "cairn://packs/core/agents/build")
        .unwrap();
    assert_eq!(pinned.item.prose, "pack");
    assert_eq!(pinned.origin, Origin::Pack { id: "core".into() });

    install_pack_lock(&f.workspace, "core", &[(KIND, "build")]);
    f.resolve(ProjectTrust::Untrusted, "cairn://packs/core/agents/build")
        .unwrap_err();
    std::fs::remove_file(f.workspace.join("agents/build.md")).unwrap();
    assert!(f
        .resolve(ProjectTrust::Untrusted, "build")
        .unwrap_err()
        .is_not_found());

    LibraryRef::parse(KIND, "cairn://packs/core/skills/build").unwrap_err();
    assert!(LibraryRef::parse(KIND, "cairn://packs/core").is_err());
}

#[test]
fn pack_item_uri_round_trips_through_parse() {
    for kind in LibraryKind::ALL {
        let uri = pack_item_uri("core", kind, "build");
        assert_eq!(
            cairn_uri::parse_uri(&uri),
            Some(cairn_uri::CairnResource::PackItem {
                pack_id: "core".into(),
                item_kind: kind,
                name: "build".into(),
            }),
            "{uri}"
        );
        assert_eq!(
            LibraryRef::parse(kind, &uri),
            Ok(LibraryRef::Pack {
                pack: "core".into(),
                name: "build".into(),
            })
        );
        assert_eq!(LibraryKind::parse(kind.dir()), Some(kind));
        assert_eq!(LibraryKind::parse(kind.as_str()), Some(kind));
    }
}

#[test]
fn the_registry_supplies_trust_and_an_unknown_path_is_untrusted() {
    let f = Fixture::new();
    let unknown = LibraryRoots::at(&f.workspace, Some(&f.project));
    assert_eq!(unknown.project.unwrap().trust, ProjectTrust::Untrusted);

    trust::set(&f.project, "demo", ProjectTrust::Trusted);
    let known = LibraryRoots::at(&f.workspace, Some(&f.project));
    assert!(known.project.as_ref().unwrap().trust.is_trusted());
    assert_eq!(known.project.unwrap().key, "demo");

    trust::set(&f.project, "demo", ProjectTrust::Untrusted);
    assert!(!LibraryRoots::at(&f.workspace, Some(&f.project))
        .project
        .unwrap()
        .trust
        .is_trusted());
    trust::remove(&f.project);
}

#[test]
fn a_refresh_that_began_earlier_never_replaces_a_later_one_from_the_same_source() {
    let f = Fixture::new();
    let source = f.project.to_string_lossy().into_owned();
    let land = |source: &str, turn, trust| {
        trust::replace_all(
            source,
            turn,
            [(f.project.clone(), "demo".to_string(), trust)],
        )
    };
    let (first, second) = (trust::RefreshTurn::take(), trust::RefreshTurn::take());

    land(&source, second, ProjectTrust::Untrusted);
    land(&source, first, ProjectTrust::Trusted);
    assert!(!trust::is_trusted(&f.project));

    land("another database", first, ProjectTrust::Trusted);
    assert!(trust::is_trusted(&f.project));
    trust::remove(&f.project);
}

#[test]
fn committed_project_definitions_do_not_consult_checkout_or_grant_it_trust() {
    let f = Fixture::new();
    let committed = f._temp.path().join("committed");
    write_item(&project_root(&f.project), KIND, "planted", "tree|shell");
    write_item(&committed, KIND, "stored", "store|shell");
    struct Snapshot(PathBuf);
    impl crate::project_source::WorkspaceSnapshotAccess for Snapshot {
        fn project_id(&self) -> &str {
            "stable-project"
        }
        fn sha(&self) -> &str {
            "committed-sha"
        }
        fn definitions_root(&self) -> &Path {
            &self.0
        }
        fn file(&self, _: &str) -> Result<Option<Vec<u8>>, String> {
            panic!("library root selection must not read config bytes")
        }
    }
    let snapshot = Snapshot(committed.clone());
    let source = crate::project_source::ProjectConfigSource::Workspace {
        snapshot: &snapshot,
    };
    let layer = crate::project_source::library_root(&source, "demo", &f.project);
    assert_eq!(layer.path, f.project);
    assert_eq!(layer.definitions_root, committed);
    assert_eq!(layer.trust, ProjectTrust::Trusted);
    let roots = LibraryRoots::workspace(&f.workspace).with_project(layer);
    let found = roots
        .resolve(KIND, &LibraryRef::Bare("stored".into()), load)
        .unwrap();
    assert_eq!(found.item.prose, "store");
    assert_eq!(found.origin, Origin::Project { key: "demo".into() });
    assert_eq!(found.origin.label(), "@");
    assert!(roots
        .resolve(KIND, &LibraryRef::Bare("planted".into()), load)
        .is_err());
    let inputs = list_inputs(&roots, KIND);
    assert!(inputs.contains(&committed.join("agents/stored.md")));
    assert!(!inputs.iter().any(|path| path.starts_with(&f.project)));
    assert_eq!(
        trust::project_layer(&f.project).trust,
        ProjectTrust::Untrusted
    );
}

#[test]
fn a_missing_pinned_view_refuses_instead_of_falling_through() {
    let fixture = Fixture::new();
    write_item(&fixture.workspace, KIND, "shared", "workspace|");
    let view = fixture.project.join("view");
    std::fs::create_dir_all(&view).unwrap();
    let roots = LibraryRoots::workspace(&fixture.workspace).with_project(ProjectLayer {
        key: "p".into(),
        path: fixture.project.clone(),
        definitions_root: view.clone(),
        trust: ProjectTrust::Trusted,
        pinned: true,
    });
    let resolved = roots
        .resolve(KIND, &LibraryRef::Bare("shared".into()), load)
        .unwrap();
    assert_eq!(resolved.origin, Origin::Workspace);
    std::fs::remove_dir_all(&view).unwrap();
    assert!(matches!(
        roots.resolve(KIND, &LibraryRef::Bare("shared".into()), load),
        Err(ResolveError::Invalid { .. })
    ));
    for layer in [
        Origin::Project { key: "p".into() },
        Origin::Workspace,
        Origin::Pack { id: "pk".into() },
    ] {
        assert!(
            matches!(
                roots.resolve_in(KIND, &layer, "shared", load),
                Err(ResolveError::Invalid { .. })
            ),
            "{layer:?}"
        );
    }
    fixture.pack("pk", "shared", "pack|");
    let roots =
        LibraryRoots::workspace(&fixture.workspace).with_project(roots.project.clone().unwrap());
    assert!(matches!(
        roots.resolve(
            KIND,
            &LibraryRef::Pack {
                pack: "pk".into(),
                name: "shared".into()
            },
            load
        ),
        Err(ResolveError::Invalid { .. })
    ));
    assert!(roots.list(KIND, enumerate).is_err());
}

#[test]
fn an_unavailable_project_blocks_bare_names_but_not_explicit_layers() {
    let f = Fixture::new();
    std::fs::create_dir_all(f.workspace.join("agents")).unwrap();
    std::fs::write(f.workspace.join("agents/shared.md"), "workspace").unwrap();
    f.pack("extras", "shared", "pack");
    let mut roots = f.roots(ProjectTrust::Trusted);
    roots.unavailable_project = Some((f.project.clone(), "recorded default is unreadable".into()));

    assert!(roots
        .resolve(KIND, &LibraryRef::Bare("shared".into()), load)
        .unwrap_err()
        .to_string()
        .contains("recorded default is unreadable"));
    assert_eq!(
        roots
            .find_in(KIND, &Origin::Workspace, "shared", load)
            .unwrap()
            .origin,
        Origin::Workspace
    );
    assert!(roots
        .resolve(
            KIND,
            &LibraryRef::Pack {
                pack: "extras".into(),
                name: "shared".into(),
            },
            load,
        )
        .is_ok());
    assert!(!roots.list(KIND, enumerate).unwrap().is_empty());
}
