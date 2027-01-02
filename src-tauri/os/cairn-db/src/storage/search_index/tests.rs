mod archived_history;

use std::path::PathBuf;
use std::sync::Arc;

use tantivy::schema::{Schema, TantivyDocument};
use tantivy::Index;

use super::event_documents::event_search_document;
use super::query::required_matches;
use super::query_text::{commit_id, identifier, underived, unit_forms, Stems};
use super::schema::search_schema;
use super::*;
use crate::models::{SearchFilters, SearchOrder};
use crate::storage::{LocalDb, MigrationRunner, RowExt};

#[test]
fn read_tool_results_are_not_content_indexed() {
    // WHY: searchable read tool_results would make renderer registration order load-bearing.
    let data = r#"{"eventType":"tool_result","toolUseId":"t1","toolName":"read","toolInput":{"paths":["file:a.txt"]},"toolResult":"=== file:a.txt ===\nALPHA\nbeta"}"#;
    let event = crate::storage::events::reconstruct_fixture::make_event(
        "read-ev",
        "tool_result",
        data,
        None,
        None,
        None,
        None,
    );
    assert!(event_search_document(event, Some("proj".to_string()), None, None, &[]).is_none());
}

#[tokio::test]
async fn serving_predecessor_keeps_search_live_and_replays_acknowledged_changes() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(dir.path().join("cairn.db"))
        .await
        .unwrap();
    let old = dir.path().join("cairn.search");
    std::fs::create_dir(&old).unwrap();
    Index::create_in_dir(&old, search_schema(false)).unwrap();
    let metadata = PathBuf::from(format!("{}.db", old.display()));
    std::fs::File::create(metadata).unwrap();
    let serving = SearchIndex::open_for_serving(&old).unwrap();
    assert!(serving.needs_schema_upgrade());
    assert!(!serving.needs_rebuild());
    assert!(serving
        .query_terms_for_filters(
            "probe",
            &SearchFilters {
                authored: Some(cairn_common::contract::AuthoredSearch::Operator),
                ..SearchFilters::default()
            }
        )
        .unwrap_err()
        .to_string()
        .contains("pending search index upgrade"));
    db.execute_script(
        "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at)
               VALUES ('i','p',1,'Predecessor probe','active','none',1,1);",
    )
    .await
    .unwrap();
    serving.rebuild(&db).await.unwrap();
    drop(serving);
    let serving = SearchIndex::open_for_serving(&old).unwrap();
    serving.prepare().await.unwrap();
    assert!(
        !serving.needs_rebuild(),
        "boot must not rebuild a complete predecessor"
    );
    assert!(serving
        .metadata_db()
        .await
        .unwrap()
        .query_opt_i64(
            "SELECT 1 FROM sqlite_schema WHERE name = 'search_documents_authored_uri'",
            (),
        )
        .await
        .unwrap()
        .is_none());
    let shadow = Arc::new(SearchIndex::open_for_serving(dir.path().join("shadow")).unwrap());
    serving.start_upgrade_capture().await;
    shadow.rebuild_shadow(&db).await.unwrap();
    db.execute(
        "UPDATE issues SET title = 'Cutover probe' WHERE id = 'i'",
        (),
    )
    .await
    .unwrap();
    serving.apply_pending(&db).await.unwrap();
    assert_eq!(serving.search("cutover", None).unwrap().len(), 1);
    assert!(shadow.search("cutover", None).unwrap().is_empty());
    let changes = serving.take_upgrade_changes(true).await;
    shadow
        .replay_upgrade_changes(&db, &["p".into()], changes)
        .await
        .unwrap();
    assert_eq!(shadow.search("cutover", None).unwrap().len(), 1);
    assert!(shadow.search("predecessor", None).unwrap().is_empty());
    shadow.validate_upgrade().await.unwrap();
    assert!(SearchIndex::open_for_serving(&old)
        .unwrap()
        .needs_schema_upgrade());
}

#[test]
fn serving_open_marks_unusable_caches_for_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["corrupt", "foreign", "missing-metadata"] {
        let path = dir.path().join(name);
        std::fs::create_dir(&path).unwrap();
        match name {
            "corrupt" => std::fs::write(path.join("meta.json"), b"{").unwrap(),
            "foreign" => {
                Index::create_in_dir(&path, Schema::builder().build()).unwrap();
            }
            _ => {
                Index::create_in_dir(&path, search_schema(false)).unwrap();
            }
        }
        let index = SearchIndex::open_for_serving(path).unwrap();
        assert!(index.needs_rebuild(), "{name}");
        assert!(!index.needs_schema_upgrade(), "{name}");
        assert!(index.search("sentinel", None).unwrap().is_empty(), "{name}");
    }
}

#[tokio::test]
async fn the_writer_opens_on_the_first_write_not_on_open() {
    let db_dir = tempfile::tempdir().unwrap();
    let index_dir = tempfile::tempdir().unwrap();
    let lock = index_dir.path().join(".tantivy-writer.lock");
    let db = LocalDb::open_migrated_for_test(db_dir.path().join("lazy.db"))
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at)
               VALUES ('i','p',1,'Lazy writer probe','active','none',1,1);",
    )
    .await
    .unwrap();

    let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
    index.prepare().await.unwrap();
    assert!(index.needs_rebuild());
    assert!(index.search("probe", None).unwrap().is_empty());
    assert!(index
        .document_metadata(&["issue:i".to_string()])
        .await
        .unwrap()
        .is_empty());
    assert!(!lock.exists(), "reads must not open the writer");

    assert_eq!(index.rebuild(&db).await.unwrap(), 1);
    assert!(lock.exists(), "the first write opens the writer");
    let hits = index.search("probe", None).unwrap();
    assert_eq!(
        hits.iter().map(|hit| hit.id.as_str()).collect::<Vec<_>>(),
        ["i"]
    );
}

#[tokio::test]
async fn a_hit_names_every_query_word_it_holds() {
    let dir = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(dir.path().join("index")).unwrap();
    let meta = SearchDocumentMeta {
        key: "issue:i".to_string(),
        kind: "issue".to_string(),
        project_id: "p".to_string(),
        issue: Some(1),
        thread_id: None,
        job_id: None,
        node: None,
        turn: None,
        role: String::new(),
        title: "kestrel".to_string(),
        uri_base: "project".to_string(),
        uri_tail: "/1".to_string(),
        authored_uri_tail: None,
        created_at: 1,
        parties: Vec::new(),
    };
    index
        .load_fixture(vec![(meta, "common kestrel".to_string())], 40, "common")
        .await
        .unwrap();
    let terms = index.query_terms("kestrel common absent", false).unwrap();
    assert_eq!(terms.counted_mask(), 0b001, "only kestrel is distinctive");
    let hits = index
        .search_in_projects("kestrel common absent", None, &["p".to_string()])
        .unwrap();
    assert_eq!(
        hits.iter()
            .map(|hit| (hit.id.as_str(), hit.matched))
            .collect::<Vec<_>>(),
        [("i", 0b011)]
    );
}

#[tokio::test]
async fn opening_an_index_drops_the_recipes_an_older_build_left_in_it() {
    let (dir, index) = ranking_fixture(&[("kept", "a kestrel issue")]).await;
    index
        .with_writer(|writer| {
            let fields = &index.fields;
            let mut document = TantivyDocument::default();
            for (field, value) in [
                (fields.source_key, "recipe:build"),
                (fields.source_id, "build"),
                (fields.content_type, "recipe"),
                (fields.project_id, "p"),
                (fields.title, "kestrel"),
                (fields.body, "a kestrel recipe"),
            ] {
                document.add_text(field, value);
            }
            document.add_i64(fields.created_at, 1);
            writer.add_document(document)?;
            writer.commit()?;
            Ok(())
        })
        .unwrap();
    drop(index);

    let index = SearchIndex::open_for_serving(dir.path().join("index")).unwrap();
    assert!(!index.needs_rebuild());
    assert_eq!(ranked_ids(&index, "kestrel"), ["kept"]);
    assert_eq!(index.reader.searcher().num_docs(), 2_001);
}

#[tokio::test]
async fn the_metadata_upgrade_drops_recipe_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(dir.path().join("search.db"))
        .await
        .unwrap();
    let (before, upgrade) = SEARCH_MIGRATIONS.split_at(4);
    MigrationRunner::new(before).run(&db).await.unwrap();
    for kind in ["recipe", "agent"] {
        db.execute(
            "INSERT INTO search_documents(key, kind, project_id, role, title, uri_base, uri_tail, created_at)
                 VALUES (?1 || ':build', ?1, 'p', '', 't', 'project', '/x', 1)",
            (kind,),
        )
        .await
        .unwrap();
    }
    MigrationRunner::new(upgrade).run(&db).await.unwrap();
    let left = db
        .query_all("SELECT kind FROM search_documents", (), |row| row.text(0))
        .await
        .unwrap();
    assert_eq!(left, ["agent"]);
}

pub(super) async fn ranking_fixture(docs: &[(&str, &str)]) -> (tempfile::TempDir, SearchIndex) {
    let dated: Vec<(&str, &str, i64)> = docs
        .iter()
        .map(|(key, body)| (*key, *body, 1_790_000_000))
        .collect();
    dated_fixture(&dated).await
}

pub(super) async fn dated_fixture(docs: &[(&str, &str, i64)]) -> (tempfile::TempDir, SearchIndex) {
    let dir = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(dir.path().join("index")).unwrap();
    let fixture = docs
        .iter()
        .enumerate()
        .map(|(number, (key, body, created_at))| {
            (
                SearchDocumentMeta {
                    key: format!("issue:{key}"),
                    kind: "issue".to_string(),
                    project_id: "p".to_string(),
                    issue: Some(number as i64 + 1),
                    thread_id: None,
                    job_id: None,
                    node: None,
                    turn: None,
                    role: String::new(),
                    title: String::new(),
                    uri_base: "project".to_string(),
                    uri_tail: format!("/{}", number + 1),
                    authored_uri_tail: None,
                    created_at: *created_at,
                    parties: Vec::new(),
                },
                body.to_string(),
            )
        })
        .collect();
    index
        .load_fixture(fixture, 2_000, "filler words of no interest to anyone")
        .await
        .unwrap();
    (dir, index)
}

pub(super) fn ranked_ids(index: &SearchIndex, query: &str) -> Vec<String> {
    ordered_ids(index, query, SearchOrder::Relevance, 20)
}

pub(super) fn ordered_ids(
    index: &SearchIndex,
    query: &str,
    order: SearchOrder,
    limit: usize,
) -> Vec<String> {
    index
        .search_in_projects(
            query,
            Some(SearchFilters {
                order,
                limit: Some(limit),
                ..Default::default()
            }),
            &["p".to_string()],
        )
        .unwrap()
        .into_iter()
        .map(|hit| hit.id)
        .collect()
}

#[tokio::test]
async fn an_exact_identifier_outranks_documents_sharing_its_parts() {
    let (_dir, index) = ranking_fixture(&[
        (
            "exact",
            "Main test-failure: durable_suspend::tests::adoption::cancelling_a_parked_batch",
        ),
        (
            "sibling-1",
            "durable_suspend::tests::adoption::resumes_after_restart flaky timeout: \
                 cancelling a batch that was parked",
        ),
        (
            "sibling-2",
            "durable_suspend::tests::adoption::a_loss_is_charged flaky timeout: \
                 cancelling a batch that was parked",
        ),
        (
            "sibling-3",
            "durable_suspend::tests::adoption::held_call flaky timeout: \
                 cancelling a batch that was parked",
        ),
    ])
    .await;
    let identity = "durable_suspend::tests::adoption::cancelling_a_parked_batch";
    assert_eq!(
        ranked_ids(&index, identity).first().map(String::as_str),
        Some("exact")
    );
    let ids = ranked_ids(&index, &format!("{identity} flaky timeout"));
    assert_eq!(ids.first().map(String::as_str), Some("exact"), "{ids:?}");
    assert_eq!(ids.len(), 4, "{ids:?}");
    let terms = index.query_terms(identity, false).unwrap();
    assert_eq!(terms.phrases.len(), 1);
    assert!(terms.phrases[0].counted, "{:?}", terms.phrases);
    assert_eq!(terms.counted_mask() & terms.exact_mask(), 0, "words only");
}

#[tokio::test]
async fn an_issue_reference_and_a_short_sha_match_exactly() {
    let (_dir, index) = ranking_fixture(&[
        ("reference", "regressed after cairn/7486 landed on main"),
        (
            "apart",
            "7486 tests in cairn regressed after a merge landed",
        ),
        ("sha", "landed in d1a11965f0e2c3b4"),
    ])
    .await;
    assert_eq!(
        ranked_ids(&index, "cairn/7486 regressed")
            .first()
            .map(String::as_str),
        Some("reference")
    );
    let terms = index.query_terms("d1a11965f0e2 landed", false).unwrap();
    assert!(
        terms.terms[0].prefix && terms.terms[0].in_corpus,
        "{terms:?}"
    );
    assert_eq!(
        ranked_ids(&index, "d1a11965f0e2 landed")
            .first()
            .map(String::as_str),
        Some("sha")
    );
}

#[tokio::test]
async fn pinnable_finds_pinned_and_pin() {
    let (_dir, index) = ranking_fixture(&[
        ("pinned", "terminals stay pinned beside run"),
        ("pin", "enforced as a pin"),
        ("pine", "a pine tree"),
    ])
    .await;
    let mut ids = ranked_ids(&index, "pinnable");
    ids.sort();
    assert_eq!(ids, ["pin", "pinned"]);
    let terms = index.query_terms("pinnable", false).unwrap();
    assert_eq!(terms.terms[0].forms, ["pin", "pinned"]);
    assert!(terms.terms[0].distinctive);
}

#[tokio::test]
async fn a_word_form_never_outranks_the_typed_spelling_within_a_tier() {
    let (_dir, index) =
        ranking_fixture(&[("form", "pin pin pin pin"), ("typed", "pinned once")]).await;
    assert_eq!(ranked_ids(&index, "pinned"), ["typed", "form"]);
}

#[tokio::test]
async fn a_number_and_its_unit_match_joined_or_apart() {
    let (_dir, index) = ranking_fixture(&[
        ("apart", "M5 Ultra with 256 GB of unified memory"),
        ("ultra-1", "ultra ultra ultra"),
        ("ultra-2", "ultra ultra ultra ultra"),
        ("ultra-3", "ultra wide ultra"),
    ])
    .await;
    let terms = index.query_terms("256gb ultra", false).unwrap();
    assert!(terms.terms[0].distinctive, "{terms:?}");
    assert_eq!(terms.terms[0].doc_freq, 1);
    assert_eq!(ranked_ids(&index, "256gb ultra")[0], "apart");
    let terms = index.query_terms("1.5gb", false).unwrap();
    assert_eq!(terms.terms[1].forms, ["1 5 gb"]);

    let (_dir, index) =
        ranking_fixture(&[("joined", "the 256gb machine"), ("other", "256 reasons")]).await;
    let hits = index
        .search_in_projects("256 GB", None, &["p".to_string()])
        .unwrap();
    let joined = hits.iter().find(|hit| hit.id == "joined").expect("found");
    assert_eq!(joined.matched & 0b11, 0b11);
}

#[test]
fn identifier_rule() {
    for (chunk, expected) in [
        (
            "durable_suspend::tests::x",
            Some("durable_suspend::tests::x"),
        ),
        ("cairn/7486", Some("cairn/7486")),
        (
            "publish-executor-protocol",
            Some("publish-executor-protocol"),
        ),
        ("stage:runtime", Some("stage:runtime")),
        ("`stage:runtime`", Some("stage:runtime")),
        ("(cairn/5399),", Some("cairn/5399")),
        ("cairn-core's", Some("cairn-core")),
        ("config/workflows.rs:556", Some("config/workflows.rs:556")),
        ("I/O", None),
        ("a/b", None),
        ("don't", None),
        ("pinnable", None),
        ("main@41bdf3b4", None),
        ("`!command.contains(\"test\")`", None),
    ] {
        assert_eq!(identifier(chunk), expected, "{chunk}");
    }
    assert!(commit_id("d1a11965"));
    assert!(!commit_id("deadbeef"), "no digit");
    assert!(!commit_id("123456"), "too short");
    let forms = |query: &str| -> Vec<(Vec<String>, String)> { unit_forms(query) };
    let pair = |carriers: &[&str], form: &str| {
        (
            carriers.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
            form.to_string(),
        )
    };
    assert_eq!(forms("256gb ultra"), [pair(&["256gb"], "256 gb")]);
    assert_eq!(forms("256 GB"), [pair(&["256", "gb"], "256gb")]);
    assert_eq!(forms("(1.5gb)"), [pair(&["5gb"], "1 5 gb")]);
    assert_eq!(forms("1.5 GB"), [pair(&["5", "gb"], "1 5gb")]);
    assert!(forms("256zz 1.2.3gb gb").is_empty());
    let mut stems = Stems::new();
    assert_eq!(stems.of("pinnable"), "pin");
    assert_eq!(stems.of("pinned"), "pin");
    assert_eq!(stems.of("searchable"), "search");
    assert_eq!(
        underived("tabl".to_string()),
        "tabl",
        "too short to underive"
    );
}

#[test]
fn required_matches_rises_with_query_length() {
    assert_eq!(required_matches(0), 0);
    assert_eq!(required_matches(1), 1);
    assert_eq!(required_matches(2), 1);
    assert_eq!(required_matches(3), 1);
    assert_eq!(required_matches(4), 2);
    assert_eq!(required_matches(7), 3);
    assert_eq!(required_matches(10), 4);
}
