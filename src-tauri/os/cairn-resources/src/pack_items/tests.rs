use super::*;
use cairn_config::library::test_support::{install_pack_lock, pack_root};
use cairn_config::library::Listed;
use cairn_core::internal::library::LibraryContext;
use cairn_core::internal::resource_support::library_listing::render_collection;
use tempfile::tempdir;

fn write_agent(root: &Path, id: &str, name: &str) {
    let dir = root.join("agents");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join(format!("{id}.md")),
        format!("---\nname: {name}\ndescription: About {id}\ntools:\n  - Read\n---\n\nPrompt of {name}.\n"),
    )
    .unwrap();
}

fn write_recipe(root: &Path, id: &str, name: &str) {
    let dir = root.join("recipes");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join(format!("{id}.yaml")),
        format!(
            "cairnVersion: 1\nname: {name}\ndescription: About {id}\ntrigger: issue\ncontext: issue\n\nnodes:\n  - id: trigger-1\n    type: trigger\n    name: Trigger\n    position: 0@0\n\nedges: []\n"
        ),
    )
    .unwrap();
}

fn write_skill(root: &Path, id: &str, body: &str, references: bool) {
    let dir = root.join("skills").join(id);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("SKILL.md"),
        format!("---\nname: {id}\ndescription: About {id}\n---\n\n{body}\n"),
    )
    .unwrap();
    if references {
        std::fs::create_dir_all(dir.join("references")).unwrap();
        std::fs::write(dir.join("references/notes.md"), "notes\n").unwrap();
    }
}

fn library() -> LibraryContext {
    LibraryContext {
        sources: Vec::new(),
        policy: LibraryContext::configured().policy,
    }
}

fn workspace() -> (tempfile::TempDir, PathBuf) {
    cairn_core::config::secrets::mock_keychain::install();
    let temp = tempdir().unwrap();
    let config_dir = temp.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    install_pack_lock(&config_dir, "core", &[]);
    let pack = pack_root(&config_dir, "core");
    write_agent(&pack, "build", "Pack Build");
    write_recipe(&pack, "build", "Pack Recipe");
    write_skill(&pack, "matlab", "Pack body for matlab.", true);
    (temp, config_dir)
}

fn read(config_dir: &Path, pack_id: &str, kind: LibraryKind, name: &str) -> Result<String, String> {
    let roots = LibraryRoots::workspace(config_dir);
    let catalog = pack_catalog(config_dir, &library(), &MachineServiceSnapshot::empty());
    render_pack_item(
        &PackItemRead {
            roots: &roots,
            catalog: &catalog,
            shipped_root: None,
            project_key: None,
            pack_id,
            kind,
            name,
        },
        &|_| Vec::new(),
    )
}

#[test]
fn an_unshadowed_pack_item_reads_as_its_definition_and_says_it_is_in_force() {
    let (_temp, config_dir) = workspace();

    let agent = read(&config_dir, "core", LibraryKind::Agent, "build").unwrap();
    assert!(agent.starts_with("# Agent `build` — Pack Build"), "{agent}");
    assert!(
        agent.contains("Resolution: in force; cairn://agents/build"),
        "{agent}"
    );
    assert!(agent.contains("Origin: pack:core"), "{agent}");
    assert!(agent.contains("Prompt of Pack Build."), "{agent}");

    let recipe = read(&config_dir, "core", LibraryKind::Recipe, "build").unwrap();
    assert!(recipe.contains("Resolution: in force"), "{recipe}");
    assert!(
        recipe.contains("## source\n\ncairnVersion: 1\nname: Pack Recipe"),
        "{recipe}"
    );

    let skill = read(&config_dir, "core", LibraryKind::Skill, "matlab").unwrap();
    assert!(skill.contains("Pack body for matlab."), "{skill}");
    assert!(skill.contains("[pack core]"), "{skill}");
    assert!(
        skill.contains("[references](cairn://skills/matlab/references)"),
        "{skill}"
    );
}

#[test]
fn a_shadowed_pack_item_still_reads_as_the_packs_and_names_what_wins() {
    let (_temp, config_dir) = workspace();
    write_agent(&config_dir, "build", "My Build");
    write_skill(&config_dir, "matlab", "My body for matlab.", false);

    let agent = read(&config_dir, "core", LibraryKind::Agent, "build").unwrap();
    assert!(agent.contains("Prompt of Pack Build."), "{agent}");
    assert!(!agent.contains("My Build"), "{agent}");
    assert!(
        agent.contains("Resolution: shadowed by ~ (cairn://agents/build)."),
        "{agent}"
    );

    let skill = read(&config_dir, "core", LibraryKind::Skill, "matlab").unwrap();
    assert!(skill.contains("Pack body for matlab."), "{skill}");
    assert!(
        skill.contains("shadowed by ~ (cairn://skills/matlab)"),
        "{skill}"
    );
    assert!(skill.contains("- references/\n"), "{skill}");
    assert!(
        !skill.contains("](cairn://skills/matlab/references)"),
        "{skill}"
    );
    assert!(!skill.contains("## actions"), "{skill}");
}

#[test]
fn a_missing_pack_or_item_is_refused_with_what_there_is() {
    let (_temp, config_dir) = workspace();

    let pack = read(&config_dir, "nosuch", LibraryKind::Agent, "build").unwrap_err();
    assert!(pack.starts_with("Pack not found: `nosuch`"), "{pack}");
    assert!(pack.contains("core (installed)"), "{pack}");

    let item = read(&config_dir, "core", LibraryKind::Agent, "nope").unwrap_err();
    assert!(
        item.starts_with("Agent `nope` is not in pack `core`."),
        "{item}"
    );
    assert!(item.contains("cairn://packs/core"), "{item}");
}

fn cairn_links(text: &str) -> Vec<String> {
    text.match_indices("cairn://")
        .map(|(at, _)| {
            text[at..]
                .chars()
                .take_while(|c| !c.is_whitespace() && !matches!(c, ')' | ']' | '`' | ',' | '"'))
                .collect::<String>()
                .trim_end_matches(['.', ';', ':'])
                .to_string()
        })
        .collect()
}

fn assert_every_link_parses(page: &str) -> usize {
    let links = cairn_links(page);
    for link in &links {
        assert!(
            cairn_uri::parse_uri(link).is_some(),
            "`{link}` renders but does not parse:\n{page}"
        );
    }
    links.len()
}

#[test]
fn every_link_the_library_listings_render_parses() {
    let (_temp, config_dir) = workspace();
    write_agent(&config_dir, "build", "My Build");
    write_agent(&config_dir, "mine", "Mine");
    let roots = LibraryRoots::workspace(&config_dir);

    fn page<T>(roots: &LibraryRoots, kind: LibraryKind, rows: Vec<Listed<T>>) -> String {
        render_collection(
            "Items",
            "item",
            kind,
            rows,
            Some("cairn"),
            false,
            roots,
            |_| String::new(),
        )
    }
    let pages = [
        page(
            &roots,
            LibraryKind::Agent,
            config_agents::list_agent_rows(&roots).unwrap(),
        ),
        page(
            &roots,
            LibraryKind::Recipe,
            config_recipes::list_recipe_rows(&roots).unwrap(),
        ),
        page(
            &roots,
            LibraryKind::Skill,
            config_skills::list_skill_rows(&roots).unwrap(),
        ),
        super::super::agents::render_agent(&config_agents::resolve_agent(&roots, "build").unwrap()),
        super::super::packs::read_packs(
            &config_dir,
            &library(),
            &MachineServiceSnapshot::empty(),
            None,
        ),
        super::super::packs::read_pack(
            &config_dir,
            &library(),
            &MachineServiceSnapshot::empty(),
            "core",
        )
        .unwrap(),
    ];
    let mut pack_items = 0;
    for page in &pages {
        assert_every_link_parses(page);
        pack_items += cairn_links(page)
            .iter()
            .filter(|link| {
                matches!(
                    cairn_uri::parse_uri(link),
                    Some(cairn_uri::CairnResource::PackItem { .. })
                )
            })
            .count();
    }
    assert!(pack_items >= 3, "{pages:#?}");

    for kind in [LibraryKind::Agent, LibraryKind::Recipe, LibraryKind::Skill] {
        let name = if kind == LibraryKind::Skill {
            "matlab"
        } else {
            "build"
        };
        assert_every_link_parses(&read(&config_dir, "core", kind, name).unwrap());
    }
    assert_every_link_parses(&read(&config_dir, "core", LibraryKind::Agent, "nope").unwrap_err());
}

#[test]
fn listings_disclose_project_provenance_without_hiding_farther_layers() {
    let (_temp, config_dir) = workspace();
    let mut roots = LibraryRoots::workspace(&config_dir);
    roots.recorded_project = Some(cairn_config::library::RecordedProjectLibrary {
        lease: None,
        branch: "main".into(),
        commit: "recorded-commit".into(),
        store: config_dir.join("store"),
        origin_authority: true,
        committed_root: config_dir.join("recorded"),
        ignored_files: Default::default(),
        broken: Vec::new(),
    });
    let render = |roots: &LibraryRoots, project_only| {
        render_collection(
            "Agents",
            "agent",
            LibraryKind::Agent,
            config_agents::list_agent_rows(roots).unwrap(),
            Some("cairn"),
            project_only,
            roots,
            |agent| agent.name.clone(),
        )
    };

    let page = render(&roots, false);
    assert!(
        page.contains("`main@origin` at `recorded-commit`"),
        "{page}"
    );
    assert!(
        page.contains("Checkout edits to tracked definitions"),
        "{page}"
    );
    assert!(
        page.contains("ignored files inside committed packages are not used"),
        "{page}"
    );

    let error = "Project cairn's recorded default library could not be read.";
    roots.unavailable_project = Some((config_dir.join("checkout"), error.into()));
    let page = render(&roots, false);
    assert!(page.contains(error), "{page}");
    assert!(page.contains("cairn://packs/core/agents/build"), "{page}");
    let project_page = render(&roots, true);
    assert!(project_page.contains(error), "{project_page}");
    assert!(project_page.contains("No agents found."), "{project_page}");

    let catalog = pack_catalog(&config_dir, &library(), &MachineServiceSnapshot::empty());
    let pack_item = render_pack_item(
        &PackItemRead {
            roots: &roots,
            catalog: &catalog,
            shipped_root: None,
            project_key: Some("cairn"),
            pack_id: "core",
            kind: LibraryKind::Agent,
            name: "build",
        },
        &|_| Vec::new(),
    )
    .unwrap();
    assert!(pack_item.contains("Prompt of Pack Build."), "{pack_item}");
    assert!(pack_item.contains(error), "{pack_item}");
}
