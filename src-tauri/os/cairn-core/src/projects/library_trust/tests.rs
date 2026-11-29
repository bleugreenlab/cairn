use super::*;
use crate::config::agents::resolve_agent;
use crate::config::library::LibraryKind;
use crate::config::library::{test_support, ResolveError};
use crate::config::recipes::resolve_recipe;
use std::sync::Arc;
use tempfile::TempDir;

struct Fixture {
    _temp: TempDir,
    dbs: DbState,
    workspace: PathBuf,
    repo: PathBuf,
}

const PROJECT: &str = "local-trust-project";

fn operator() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "desk-1".to_string(),
    }
}

fn agent(tools: &str, prompt: &str) -> String {
    format!("---\nname: helper\ndescription: d\ntools: {tools}\n---\n\n{prompt}")
}

async fn fixture() -> Fixture {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("home");
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&repo).unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(temp.path().join("cairn.db"))
            .await
            .unwrap(),
    );
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
         VALUES (?1, 'default', 'Trust', 'trust', ?2, 'main', 1, 1)",
        (PROJECT, repo.to_string_lossy().to_string()),
    )
    .await
    .unwrap();
    let index =
        Arc::new(crate::storage::SearchIndex::open_or_create(temp.path().join("index")).unwrap());
    let dbs = DbState::new(db, index);
    Fixture {
        _temp: temp,
        dbs,
        workspace,
        repo,
    }
}

impl Fixture {
    fn write_agent(&self, tools: &str, prompt: &str) {
        test_support::write_item(
            &test_support::project_root(&self.repo),
            LibraryKind::Agent,
            "helper",
            &agent(tools, prompt),
        );
    }

    /// What the runner's resolver sees now, through the registry.
    fn resolve(&self) -> Result<library::Resolved<crate::config::agents::FileAgent>, ResolveError> {
        resolve_agent(
            &LibraryRoots::at(&self.workspace, Some(&self.repo)),
            "helper",
        )
    }

    async fn status(&self) -> ProjectLibraryStatus {
        status(&self.dbs, &self.workspace, PROJECT).await.unwrap()
    }

    async fn journal(&self) -> Vec<(String, String, Option<String>)> {
        self.dbs
            .local
            .query_all(
                "SELECT mutation, summary, principal_json FROM authorization_events
                  WHERE reason = 'project_library_trust' ORDER BY decided_at, rowid",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, Some(row.text(2)?))),
            )
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn trusting_a_project_puts_every_definition_in_force_and_later_changes_too() {
    let fx = fixture().await;
    fx.write_agent("Read", "Help.");
    refresh(&fx.dbs, None).await.unwrap();

    // An agent-created or freshly cloned project is untrusted.
    assert!(matches!(fx.resolve(), Err(ResolveError::Untrusted { .. })));
    let untrusted = fx.status().await;
    assert!(!untrusted.trusted);
    assert_eq!(untrusted.definitions[0].status, "untrusted");

    // One act: the definition, tool grant and all, is in force.
    let trusted = trust(&fx.dbs, &fx.workspace, PROJECT, &operator())
        .await
        .unwrap();
    assert!(trusted.trusted);
    assert_eq!(trusted.definitions[0].status, "active");
    assert!(trusted.definitions[0]
        .authority
        .as_ref()
        .is_some_and(|authority| authority.contains_key("tools")));
    assert!(fx.resolve().unwrap().origin.is_project());

    // A widened tool grant takes effect without asking.
    fx.write_agent("Read, Bash", "Help, more kindly.");
    let resolved = fx.resolve().unwrap();
    assert!(resolved.origin.is_project());
    assert!(resolved.item.prompt.contains("more kindly"));

    // Revocation takes effect at the next resolution.
    revoke(&fx.dbs, &fx.workspace, PROJECT, &operator())
        .await
        .unwrap();
    assert!(matches!(fx.resolve(), Err(ResolveError::Untrusted { .. })));

    let journal = fx.journal().await;
    let mutations: Vec<&str> = journal.iter().map(|(m, _, _)| m.as_str()).collect();
    assert_eq!(mutations, ["create", "delete"]);
    assert!(journal
        .iter()
        .all(|(_, _, actor)| actor.as_deref().is_some_and(|a| a.contains("desk-1"))));
}

/// The shape rs/autoresearch hit: a project recipe that pins `models` on its
/// agent node, written while the project was untrusted.
#[tokio::test]
async fn a_recipe_pinning_models_resolves_once_its_project_is_trusted() {
    let fx = fixture().await;
    test_support::write_item(
        &test_support::project_root(&fx.repo),
        LibraryKind::Recipe,
        "autoresearch",
        "cairnVersion: 1\nname: Autoresearch\ndescription: One experiment.\ntrigger: manual\nnodes:\n- id: trigger-1\n  type: trigger\n  name: Trigger\n  position: 240@90\n  config:\n    triggerType: manual\n    scope: issue\n- id: builder-1\n  type: agent\n  name: Builder\n  position: 240@260\n  config:\n    agent: build\n    models: [claude/sonnet]\nedges:\n- from: trigger-1@control-out\n  to: builder-1@control-in\n  type: control\n",
    );
    refresh(&fx.dbs, None).await.unwrap();
    let roots = || LibraryRoots::at(&fx.workspace, Some(&fx.repo));

    let refusal = resolve_recipe(&roots(), "autoresearch").unwrap_err();
    assert!(
        matches!(refusal, ResolveError::Untrusted { .. }),
        "{refusal:?}"
    );
    assert!(
        refusal.to_string().contains(library::TRUST_SETTINGS_PLACE),
        "{refusal}"
    );

    let trusted = trust(&fx.dbs, &fx.workspace, PROJECT, &operator())
        .await
        .unwrap();
    let listed = trusted
        .definitions
        .iter()
        .find(|definition| definition.name == "autoresearch")
        .unwrap();
    assert_eq!(listed.status, "active");
    assert!(
        serde_json::to_string(&listed.authority)
            .unwrap()
            .contains("claude/sonnet"),
        "the models pin is shown among what the recipe grants: {listed:?}"
    );

    let resolved = resolve_recipe(&roots(), "autoresearch").unwrap();
    assert!(resolved.origin.is_project());
    assert_eq!(resolved.item.recipe.name, "Autoresearch");
}

#[tokio::test]
async fn repointing_a_project_clears_its_trust_and_journals_both_paths() {
    let fx = fixture().await;
    fx.write_agent("Read", "Help.");
    trust(&fx.dbs, &fx.workspace, PROJECT, &operator())
        .await
        .unwrap();
    assert!(fx.resolve().is_ok());

    // The same definitions at a new checkout are not the checkout the
    // operator trusted.
    let moved = fx.repo.with_file_name("moved");
    std::fs::rename(&fx.repo, &moved).unwrap();
    fx.dbs
        .local
        .execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = ?2",
            (moved.to_string_lossy().to_string(), PROJECT),
        )
        .await
        .unwrap();
    let mover = PrincipalRef::Machine {
        device_id: "desk-2".to_string(),
    };
    refresh(&fx.dbs, Some(&mover)).await.unwrap();

    assert!(load_all(&fx.dbs.local).await.unwrap().is_empty());
    let at_new = resolve_agent(&LibraryRoots::at(&fx.workspace, Some(&moved)), "helper");
    assert!(matches!(at_new, Err(ResolveError::Untrusted { .. })));
    let (mutation, summary, actor) = fx.journal().await.pop().unwrap();
    assert_eq!(mutation, "delete");
    assert!(
        summary.contains(&fx.repo.to_string_lossy().to_string()),
        "{summary}"
    );
    assert!(
        summary.contains(&moved.to_string_lossy().to_string()),
        "{summary}"
    );
    assert!(actor.unwrap().contains("desk-2"));
}
