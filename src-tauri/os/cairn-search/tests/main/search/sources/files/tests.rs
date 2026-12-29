use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use cairn_core::models::SearchFilters;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::{RowExt, SearchIndex};
use cairn_db::storage::{queue_external_at, ExternalOp};
use cairn_search::grant::SearchGrant;
use cairn_search::resource::Names;
use cairn_search::sources::files::{
    advance_to, changed_entries, default_exclusion, indexed_text, searchignore, ProjectFiles,
    MAX_INDEXED_BYTES, SOURCE,
};
use std::path::PathBuf;

fn git(repo: &Path, args: &[&str]) {
    let status = Command::new("git")
        .args(args)
        .current_dir(repo)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?}");
}

fn head(repo: &Path) -> String {
    let out = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(repo)
        .output()
        .unwrap();
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn write(repo: &Path, path: &str, bytes: &[u8]) {
    let path = repo.join(path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

fn fixture_repo(repo: &Path) {
    git(repo, &["init", "-q", "-b", "main"]);
    write(repo, "a.txt", b"zebraword visible");
    write(repo, ".gitignore", b"ignored.txt\n");
    write(repo, "ignored.txt", b"zebraword ignored");
    write(repo, "private/a.txt", b"zebraword private");
    write(repo, "bin.dat", b"zebraword\0binary");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("../../outside/secret", repo.join("up-link")).unwrap();
        std::os::unix::fs::symlink("/etc/hosts", repo.join("abs-link")).unwrap();
    }
    git(repo, &["add", "-A"]);
    git(repo, &["add", "-f", "ignored.txt"]);
    git(repo, &["commit", "-q", "-m", "fixture"]);
}

struct Fixture {
    _dirs: Vec<tempfile::TempDir>,
    repo: PathBuf,
    db: LocalDb,
    index: SearchIndex,
}

async fn fixture(name: &str) -> Fixture {
    let repo_dir = tempfile::tempdir().unwrap();
    let repo = repo_dir.path().canonicalize().unwrap();
    fixture_repo(&repo);
    let config = tempfile::tempdir().unwrap();
    std::fs::write(
        config.path().join("settings.yaml"),
        format!("sandboxDenyRead:\n  - {}\n", repo.join("private").display()),
    )
    .unwrap();
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(format!(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'w', 'P', 'p', '{0}', 1, 1), ('q', 'w', 'Q', 'q', '{0}', 1, 1);",
        repo.display()
    ))
    .await
    .unwrap();
    let index_dir = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
    index.add_external_source(Arc::new(ProjectFiles::new(config.path().to_path_buf())));
    let commit = head(&repo);
    for project in ["p", "q"] {
        advance_to(&db, project, &repo, &commit).await.unwrap();
    }
    index.apply_pending(&db).await.unwrap();
    Fixture {
        _dirs: vec![repo_dir, config, index_dir],
        repo,
        db,
        index,
    }
}

async fn found(fixture: &Fixture, query: &str, project: &str) -> Vec<String> {
    let filters = SearchFilters {
        content_types: Some(vec!["file".to_string()]),
        file_project: Some(project.to_string()),
        ..Default::default()
    };
    let hits = fixture.index.search(query, Some(filters)).unwrap();
    let keys: Vec<String> = hits.iter().map(|hit| hit.key.clone()).collect();
    let rows = fixture.index.document_metadata(&keys).await.unwrap();
    let names = Names::load(&fixture.db).await.unwrap();
    let mut uris: Vec<String> = keys
        .iter()
        .filter_map(|key| names.uri(rows.get(key)?, None))
        .collect();
    uris.sort();
    uris
}

async fn indexed_keys(fixture: &Fixture) -> Vec<String> {
    fixture
        .index
        .metadata_db()
        .await
        .unwrap()
        .query_all(
            "SELECT key FROM search_documents WHERE kind = 'file' ORDER BY key",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

#[test]
fn data_and_generated_files_are_left_out_by_default() {
    assert_eq!(default_exclusion("Cargo.lock", 10), Some("lockfile"));
    assert_eq!(default_exclusion("web/bun.lock", 10), Some("lockfile"));
    assert_eq!(
        default_exclusion("dist/app.min.js", 10),
        Some("generated output")
    );
    assert_eq!(
        default_exclusion("src/__snapshots__/a.snap", 10),
        Some("generated output")
    );
    assert_eq!(
        default_exclusion("src/big.rs", 2 * 1024 * 1024),
        Some("larger than 1 MiB")
    );
    assert_eq!(
        default_exclusion("bench/corpus.json", 100 * 1024),
        Some("data file larger than 64 KiB")
    );
    assert_eq!(default_exclusion("package.json", 2 * 1024), None);
    assert_eq!(default_exclusion("docs/search.md", 200 * 1024), None);
    let ignored = searchignore(b"# fixtures\nbench/search-ranking/\n").unwrap();
    assert!(ignored
        .matched_path_or_any_parents("bench/search-ranking/queries.json", false)
        .is_ignore());
    assert!(!ignored
        .matched_path_or_any_parents("bench/other.rs", false)
        .is_ignore());
}

#[test]
fn binaries_are_skipped_and_long_files_keep_their_head() {
    assert_eq!(indexed_text(b"plain"), Some(("plain".to_string(), false)));
    assert_eq!(indexed_text(b"a\0b"), None);
    assert_eq!(indexed_text(&[0xff, 0xfe, 0x41]), None);
    let mut long = "x".repeat(MAX_INDEXED_BYTES - 1).into_bytes();
    long.extend("étail".as_bytes());
    let (text, truncated) = indexed_text(&long).unwrap();
    assert!(truncated);
    assert_eq!(
        text.len(),
        MAX_INDEXED_BYTES - 1,
        "cut before the split character"
    );
}

#[tokio::test]
async fn the_tree_is_indexed_less_everything_read_refuses() {
    let fixture = fixture("search-files-refusals.db").await;
    assert_eq!(
        found(&fixture, "zebraword", "p").await,
        ["file:a.txt?branch=main"]
    );
    assert_eq!(
        indexed_keys(&fixture).await,
        [".gitignore", "a.txt"]
            .iter()
            .flat_map(|path| ["p", "q"].map(|project| format!("file:{project}:{path}")))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>(),
        "no metadata row for an ignored, denied, symlinked or binary path"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_file_indexed_before_it_became_a_credential_link_takes_no_place_or_count() {
    let fixture = fixture("search-files-stale-link.db").await;
    let old = head(&fixture.repo);
    write(&fixture.repo, "b.txt", b"zebraword neighbour");
    git(&fixture.repo, &["add", "-A"]);
    git(&fixture.repo, &["commit", "-q", "-m", "neighbour"]);
    let new = head(&fixture.repo);
    assert_ne!(old, new);
    advance_to(&fixture.db, "p", &fixture.repo, &new)
        .await
        .unwrap();
    fixture.index.apply_pending(&fixture.db).await.unwrap();

    let home = tempfile::tempdir().unwrap();
    let credential = home.path().join("mcp_auth_secret");
    std::fs::write(&credential, "planted").unwrap();
    let names = Names::load(&fixture.db).await.unwrap();
    let grant = SearchGrant {
        files: Some(cairn_search::grant::FileScope {
            project_id: "p".to_string(),
            checkout: fixture.repo.clone(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let (index, names) = (&fixture.index, &names);
    let readable = &cairn_search::resource::Readable {
        grant: &grant,
        config_dir: home.path(),
        deny: &[],
        outbox: &fixture.db,
    };
    let search = |limit: usize| async move {
        let mut filters = SearchFilters {
            content_types: Some(vec!["file".to_string()]),
            file_project: Some("p".to_string()),
            limit: Some(limit),
            ..Default::default()
        };
        let found = readable
            .lexical(index, names, "zebraword", &mut filters, &["p".to_string()])
            .await
            .unwrap();
        found.uris().map(str::to_string).collect::<Vec<_>>()
    };
    let filters = SearchFilters {
        content_types: Some(vec!["file".to_string()]),
        file_project: Some("p".to_string()),
        limit: Some(1),
        ..Default::default()
    };
    let filters = &filters;
    let count = |most: usize| async move {
        readable
            .count(index, "zebraword", filters, &["p".to_string()], most)
            .await
            .unwrap()
    };
    use cairn_search::resource::Counted;
    assert_eq!(count(10).await, Counted::Exactly(2));
    assert_eq!(count(1).await, Counted::AtLeast(1));
    assert_eq!(Counted::AtLeast(1).to_string(), "at least 1");
    for (linked, left) in [("a.txt", "b.txt"), ("b.txt", "a.txt")] {
        let path = fixture.repo.join(linked);
        std::fs::remove_file(&path).unwrap();
        std::fs::hard_link(&credential, &path).unwrap();
        let left = vec![format!("file:{left}?branch=main")];
        assert_eq!(
            count(10).await,
            Counted::Exactly(1),
            "a refused row past a page of one is not counted"
        );
        assert_eq!(search(10).await, left);
        assert_eq!(search(1).await, left, "the readable file takes the place");
        std::fs::remove_file(&path).unwrap();
        std::fs::write(&path, "zebraword restored").unwrap();
    }
}

#[tokio::test]
async fn another_projects_files_are_not_found() {
    let fixture = fixture("search-files-projects.db").await;
    let filters = SearchFilters {
        content_types: Some(vec!["file".to_string()]),
        file_project: Some("p".to_string()),
        ..Default::default()
    };
    let hits = fixture.index.search("zebraword", Some(filters)).unwrap();
    assert!(!hits.is_empty());
    assert!(hits.iter().all(|hit| hit.project_id == "p"), "{hits:?}");
}

#[test]
fn a_run_less_caller_finds_no_files() {
    let grant = SearchGrant::default();
    assert!(grant.excludes("file"));
    assert!(grant.excluded_content_types().contains(&"file".to_string()));
    assert_eq!(grant.file_project(), None);
}

#[tokio::test]
async fn a_stale_refresh_never_moves_the_cursor_back() {
    let fixture = fixture("search-files-race.db").await;
    let old = head(&fixture.repo);
    write(&fixture.repo, "a.txt", b"quokka newer");
    git(&fixture.repo, &["commit", "-qam", "newer"]);
    let new = head(&fixture.repo);
    advance_to(&fixture.db, "p", &fixture.repo, &new)
        .await
        .unwrap();
    let moved = queue_external_at(&fixture.db, vec![], SOURCE, "p", Some(&old), &old)
        .await
        .unwrap();
    assert!(!moved, "a swap from a cursor that moved on is refused");
    assert_eq!(
        cairn_search::sources::cursor(&fixture.db, SOURCE, "p")
            .await
            .unwrap(),
        Some(new)
    );
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    assert_eq!(
        found(&fixture, "quokka", "p").await,
        ["file:a.txt?branch=main"]
    );
}

#[tokio::test]
async fn an_advance_reindexes_exactly_the_changed_paths() {
    let fixture = fixture("search-files-advance.db").await;
    let old = head(&fixture.repo);
    write(&fixture.repo, "a.txt", b"quokka replaced");
    write(&fixture.repo, "b.txt", b"quokka added");
    git(&fixture.repo, &["add", "-A"]);
    git(&fixture.repo, &["commit", "-q", "-m", "advance"]);
    let new = head(&fixture.repo);
    let entries = changed_entries("p", &fixture.repo, &old, &new).unwrap();
    let mut queued: Vec<(String, ExternalOp)> = entries
        .iter()
        .map(|entry| (entry.source_id.clone(), entry.op))
        .collect();
    queued.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        queued,
        [
            ("p:a.txt".to_string(), ExternalOp::Upsert),
            ("p:b.txt".to_string(), ExternalOp::Upsert)
        ]
    );
    advance_to(&fixture.db, "p", &fixture.repo, &new)
        .await
        .unwrap();
    assert_eq!(
        cairn_search::sources::cursor(&fixture.db, SOURCE, "p")
            .await
            .unwrap(),
        Some(new.clone())
    );
    fixture.index.apply_pending(&fixture.db).await.unwrap();
    assert_eq!(
        found(&fixture, "quokka", "p").await,
        ["file:a.txt?branch=main", "file:b.txt?branch=main"]
    );
    assert!(found(&fixture, "zebraword", "p").await.is_empty());

    write(&fixture.repo, ".gitignore", b"ignored.txt\nb.txt\n");
    git(&fixture.repo, &["commit", "-qam", "ignore b"]);
    assert_eq!(
        changed_entries("p", &fixture.repo, &new, &head(&fixture.repo)),
        None,
        "a .gitignore change resyncs"
    );
}
