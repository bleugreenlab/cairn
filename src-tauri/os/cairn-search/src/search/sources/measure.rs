use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};

const INDEXED_TABLES: &[&str] = &[
    "events",
    "turns",
    "issues",
    "issue_labels",
    "comments",
    "artifacts",
    "tenets",
    "projects",
    "threads",
    "messages",
    "message_recipients",
    "posts",
    "post_comments",
    "runs",
    "jobs",
    "history_tier",
];

fn env_path(name: &str) -> PathBuf {
    PathBuf::from(std::env::var(name).unwrap_or_else(|_| panic!("{name} names a copy")))
}

fn dir_bytes(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0);
    };
    entries
        .flatten()
        .map(|entry| {
            let path = entry.path();
            if path.is_dir() {
                dir_bytes(&path)
            } else {
                entry.metadata().map(|meta| meta.len()).unwrap_or(0)
            }
        })
        .sum()
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / 1_048_576.0)
}

fn peak_rss() -> String {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: The measurement assumes getrusage succeeds for RUSAGE_SELF.
    let usage = unsafe {
        libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr());
        usage.assume_init()
    };
    // WHY: ru_maxrss reports bytes on macOS and kilobytes on Linux.
    let bytes = if cfg!(target_os = "macos") {
        usage.ru_maxrss as u64
    } else {
        usage.ru_maxrss as u64 * 1024
    };
    mib(bytes)
}

async fn open_clone() -> LocalDb {
    let db = LocalDb::open_migrated_without_archive_for_test(&env_path("CAIRN_MEASURE_DB"))
        .await
        .expect("the database clone opens");
    let archive = match std::env::var("CAIRN_SEARCH_MEASURE_ARCHIVE") {
        Ok(root) if !root.is_empty() => {
            let store = cairn_core_base::storage::FileContentStore::open_read_only(&root);
            match store.status() {
                Ok(()) => {
                    let store: Arc<dyn cairn_core_base::storage::ContentStore> = Arc::new(store);
                    match db.set_private_content_store(store) {
                        Ok(_) => format!("{root}, read-only"),
                        Err(_) => format!("{root}, not attached: a store was already set"),
                    }
                }
                Err(error) => format!("{root}, unavailable: {error}"),
            }
        }
        _ => "none".to_string(),
    };
    println!("| measure | value |\n|---|---|");
    println!("| archive | {archive} |");
    db
}

async fn rebuild_row(index: &SearchIndex, db: &LocalDb, label: &str) {
    let started = Instant::now();
    match index.rebuild(db).await {
        Ok(documents) => println!(
            "| {label} | {documents} docs, {:.1} s, peak RSS {} |",
            started.elapsed().as_secs_f64(),
            peak_rss()
        ),
        Err(error) => println!("| {label} | not measured: {error} |"),
    }
}

async fn drain(index: &SearchIndex, db: &LocalDb) -> usize {
    let mut applied = 0;
    loop {
        let batch = index.apply_pending(db).await.expect("drain");
        if batch == 0 {
            return applied;
        }
        applied += batch;
    }
}

async fn outside_docs(index: &SearchIndex) -> i64 {
    index
        .metadata_db()
        .await
        .unwrap()
        .query_opt_i64(
            "SELECT count(*) FROM search_documents WHERE kind IN \
             ('file','help','skill','agent','recipe','workflow','response','route')",
            (),
        )
        .await
        .unwrap()
        .unwrap_or(0)
}

async fn table_rows(db: &LocalDb) {
    for table in INDEXED_TABLES {
        let sql = format!("SELECT count(*) FROM {table}");
        let count = db
            .query_opt_i64(sql.as_str(), ())
            .await
            .map(|count| count.unwrap_or(0).to_string())
            .unwrap_or_else(|error| format!("unreadable: {error}"));
        println!("| rows, {table} | {count} |");
    }
}

async fn projects(db: &LocalDb) -> Vec<(String, String, String, String)> {
    db.query_all(
        "SELECT id, key, repo_path, default_branch FROM projects \
         WHERE COALESCE(repo_path, '') <> '' AND COALESCE(default_branch, '') <> ''",
        (),
        |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?)),
    )
    .await
    .unwrap()
}

fn rev_parse(repo: &str, spec: &str) -> Result<String, String> {
    let out = std::process::Command::new("git")
        .args(["rev-parse", spec])
        .current_dir(repo)
        .output()
        .map_err(|error| format!("git did not run: {error}"))?;
    let head = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if out.status.success() && !head.is_empty() {
        Ok(head)
    } else {
        Err(String::from_utf8_lossy(&out.stderr).trim().to_string())
    }
}

fn index_at(db: &Arc<LocalDb>, path: &Path) -> SearchIndex {
    let index = SearchIndex::open_or_create(path).unwrap();
    index.set_thread_row_source(Arc::new(
        cairn_core_base::threads::search_rows::ThreadStoreRows { db: db.clone() },
    ));
    index
}

fn latency_rows(index: &SearchIndex, when: &str) {
    for (label, kinds) in [
        ("records search", None),
        (
            "outside search (the section)",
            Some(vec![
                "file".to_string(),
                "help".to_string(),
                "skill".to_string(),
            ]),
        ),
    ] {
        let filters = || cairn_core::models::SearchFilters {
            content_types: kinds.clone(),
            limit: Some(20),
            ..Default::default()
        };
        index
            .search("retention pass duration", Some(filters()))
            .unwrap();
        let started = Instant::now();
        for query in [
            "retention pass duration",
            "ast-grep pattern",
            "affordance block",
            "search index rebuild",
        ] {
            index.search(query, Some(filters())).unwrap();
        }
        println!(
            "| {label} {when}, mean of 4 | {:.1} ms |",
            started.elapsed().as_secs_f64() * 1000.0 / 4.0
        );
    }
}

async fn incremental(db: &Arc<LocalDb>, index_path: &Path, config_dir: &Path) {
    let metadata_path = PathBuf::from(format!("{}.db", index_path.display()));
    table_rows(db).await;
    println!("| index before | {} |", mib(dir_bytes(index_path)));
    println!("| metadata before | {} |", mib(dir_bytes(&metadata_path)));
    let index = index_at(db, index_path);
    latency_rows(&index, "before");

    super::register(&index);
    let started = Instant::now();
    super::help::sweep(db).await.unwrap();
    drain(&index, db).await;
    println!("| help resync | {:.2} s |", started.elapsed().as_secs_f64());

    index.add_external_source(Arc::new(super::files::ProjectFiles::new(
        config_dir.to_path_buf(),
    )));
    let projects = projects(db).await;
    let all_started = Instant::now();
    for (id, key, repo, branch) in &projects {
        let head = match rev_parse(repo, branch) {
            Ok(head) => head,
            Err(why) => {
                println!("| file backfill, {key} | skipped: {repo} {branch}: {why} |");
                continue;
            }
        };
        let started = Instant::now();
        super::files::advance_to(db, id, Path::new(repo), &head)
            .await
            .unwrap();
        let applied = drain(&index, db).await;
        println!(
            "| file backfill, {key} | {applied} entries at {}, {:.1} s |",
            &head[..12.min(head.len())],
            started.elapsed().as_secs_f64()
        );
    }
    println!(
        "| file backfill, all projects | {:.1} s |",
        all_started.elapsed().as_secs_f64()
    );

    advance_row(db, &index, &projects).await;

    index.add_external_source(Arc::new(super::library::LibraryDefinitions::new(
        config_dir.to_path_buf(),
    )));
    let started = Instant::now();
    super::library::sweep(db, config_dir).await.unwrap();
    drain(&index, db).await;
    println!(
        "| library resync, all scopes | {:.1} s |",
        started.elapsed().as_secs_f64()
    );
    println!(
        "| outside documents indexed | {} |",
        outside_docs(&index).await
    );
    println!("| index after | {} |", mib(dir_bytes(index_path)));
    println!("| metadata after | {} |", mib(dir_bytes(&metadata_path)));
    latency_rows(&index, "after");
}

const ADVANCE_PATHS: usize = 20;

fn changed_paths(repo: &str, old: &str, new: &str) -> Result<usize, String> {
    let out = std::process::Command::new("git")
        .args(["diff", "--name-only", old, new])
        .current_dir(repo)
        .output()
        .map_err(|error| format!("git did not run: {error}"))?;
    if !out.status.success() {
        return Err(String::from_utf8_lossy(&out.stderr).trim().to_string());
    }
    Ok(String::from_utf8_lossy(&out.stdout).lines().count())
}

async fn file_documents(index: &SearchIndex, project_id: &str) -> i64 {
    index
        .metadata_db()
        .await
        .unwrap()
        .query_opt_i64(
            "SELECT count(*) FROM search_documents WHERE kind = 'file' AND project_id = ?1",
            (project_id.to_string(),),
        )
        .await
        .unwrap()
        .unwrap_or(0)
}

async fn advance_row(
    db: &LocalDb,
    index: &SearchIndex,
    projects: &[(String, String, String, String)],
) {
    let key = std::env::var("CAIRN_SEARCH_MEASURE_ADVANCE").unwrap_or_else(|_| "cairn".into());
    let not_measured = |why: String| println!("| one advance, {key} | not measured: {why} |");
    let Some((id, _, repo, branch)) = projects.iter().find(|project| project.1 == key) else {
        return not_measured("no project with that key has a checkout".into());
    };
    let head = match rev_parse(repo, branch) {
        Ok(head) => head,
        Err(why) => return not_measured(why),
    };
    let mut found = None;
    for back in 1..=500 {
        let Ok(old) = rev_parse(repo, &format!("{head}~{back}")) else {
            break;
        };
        match changed_paths(repo, &old, &head) {
            Ok(paths) if paths >= ADVANCE_PATHS => {
                found = Some((old, paths, back));
                break;
            }
            Ok(_) => {}
            Err(why) => return not_measured(why),
        }
    }
    let Some((old, paths, back)) = found else {
        return not_measured(format!(
            "no first-parent ancestor within 500 commits changes {ADVANCE_PATHS} paths"
        ));
    };
    let at = |commit: &str| {
        let commit = commit.to_string();
        async move {
            super::cursor(db, super::files::SOURCE, id)
                .await
                .ok()
                .flatten()
                == Some(commit)
        }
    };
    if !at(&head).await {
        return not_measured("the project's files are not indexed at its head".into());
    }
    let rewind_started = Instant::now();
    super::files::advance_to(db, id, Path::new(repo), &old)
        .await
        .unwrap();
    let rewound = drain(index, db).await;
    if !at(&old).await {
        return not_measured("the index did not settle at the old commit".into());
    }
    println!(
        "| advance setup, {key} back to {} (untimed) | {rewound} entries, {:.2} s |",
        &old[..12],
        rewind_started.elapsed().as_secs_f64()
    );
    let before = file_documents(index, id).await;
    let started = Instant::now();
    super::files::advance_to(db, id, Path::new(repo), &head)
        .await
        .unwrap();
    let applied = drain(index, db).await;
    let elapsed = started.elapsed().as_secs_f64();
    let after = file_documents(index, id).await;
    println!(
        "| one advance, {key} {}..{} ({back} first-parent commits) | {paths} paths in the diff; \
         {applied} index entries applied; file documents {before} -> {after}; {elapsed:.2} s |",
        &old[..12],
        &head[..12],
    );
}

// WHY: A copy may leave out operator requests as credential-bearing, so the script exports the
// text search indexes from the running orchestrator. A copy that kept them keeps its own rows.
async fn supply_requests(db: &LocalDb) -> usize {
    let export = std::fs::read_to_string(env_path("CAIRN_SEARCH_MEASURE_REQUESTS"))
        .expect("the request export reads");
    db.execute(
        "INSERT OR IGNORE INTO request_cohorts(id, workspace_id, kind, state, created_at, updated_at)
         VALUES ('measure', 'default', 'rebuild', 'done', 0, 0)",
        (),
    )
    .await
    .unwrap();
    let mut supplied = 0;
    for line in export.lines().filter(|line| line.starts_with('{')) {
        let line: serde_json::Value = serde_json::from_str(line).expect("the export is JSONL");
        if line["type"] == "columns" {
            assert_eq!(line["hasMore"], false, "the export holds every request");
        }
        if line["type"] != "row" {
            continue;
        }
        let text = |at: usize| line["values"][at].as_str().map(str::to_string);
        let int = |at: usize| line["values"][at].as_i64().expect("an integer column");
        let id = text(0).expect("a request id");
        db.execute(
            "INSERT OR IGNORE INTO requests(id, workspace_id, kind, target, target_identity, cohort_id,
                                  state, created_at, updated_at, number)
             VALUES (?1, 'default', ?2, ?3, ?1, 'measure', 'done', ?4, ?4, ?5)",
            (id.clone(), text(2), text(4), int(3), int(1)),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT OR IGNORE INTO request_requesters(id, request_id, origin_uri, run_id, principal_json,
                                            wake_destination, rationale, requirements_json,
                                            normalized_target_json, filing_key, active, created_at)
             VALUES (?1, ?1, '', '', 'null', '', ?2, '{}', 'null', '', 0, ?3)",
            (id, text(5).unwrap_or_default(), int(3)),
        )
        .await
        .unwrap();
        supplied += 1;
    }
    supplied
}

async fn rebuild_with_every_source(db: &Arc<LocalDb>, index_path: &Path, config_dir: &Path) {
    let index = index_at(db, index_path);
    super::register(&index);
    index.add_external_source(Arc::new(super::files::ProjectFiles::new(
        config_dir.to_path_buf(),
    )));
    index.add_external_source(Arc::new(super::library::LibraryDefinitions::new(
        config_dir.to_path_buf(),
    )));
    super::help::sweep(db).await.unwrap();
    super::library::sweep(db, config_dir).await.unwrap();
    for (id, key, repo, branch) in projects(db).await {
        match rev_parse(&repo, &branch) {
            Ok(head) => super::files::advance_to(db, &id, Path::new(&repo), &head)
                .await
                .unwrap(),
            Err(why) => println!("| files at rebuild, {key} | skipped: {why} |"),
        }
    }
    if std::env::var_os("CAIRN_SEARCH_STORED_TEXT_RANKING").is_some() {
        println!("| requests supplied | {} |", supply_requests(db).await);
        crate::search::eval::stored_text_ranking_report(&index, db).await;
        return;
    }
    rebuild_row(&index, db, "rebuild, every source (this change)").await;
    println!(
        "| outside documents after rebuild | {} |",
        outside_docs(&index).await
    );
    println!("| index after rebuild | {} |", mib(dir_bytes(index_path)));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "measures copies of live data: scripts/search-measure.sh"]
async fn measure_search_sources_on_a_copy() {
    let index_path = env_path("CAIRN_SEARCH_MEASURE_INDEX");
    let config_dir = env_path("CAIRN_SEARCH_MEASURE_CONFIG");
    let phase = std::env::var("CAIRN_SEARCH_MEASURE_PHASE").unwrap_or_default();
    let db = Arc::new(open_clone().await);
    match phase.as_str() {
        "incremental" => incremental(&db, &index_path, &config_dir).await,
        "rebuild-baseline" => {
            let index = index_at(&db, &index_path);
            // WHY: Use the same binary without external sources to isolate the cost of registering them.
            rebuild_row(&index, &db, "rebuild, records only (control)").await;
            println!("| index after rebuild | {} |", mib(dir_bytes(&index_path)));
        }
        "rebuild-pr" => rebuild_with_every_source(&db, &index_path, &config_dir).await,
        other => panic!(
            "CAIRN_SEARCH_MEASURE_PHASE is incremental, rebuild-baseline or rebuild-pr, not {other:?}"
        ),
    }
}
