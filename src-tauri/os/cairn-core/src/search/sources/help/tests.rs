use std::sync::Arc;

use cairn_uri::{parse_uri, CairnResource, ResourceKind};

use super::*;
use crate::models::SearchFilters;
use crate::search::resource::Names;
use cairn_core_base::storage::{RowExt, SearchIndex};

fn help_only() -> Option<SearchFilters> {
    Some(SearchFilters {
        content_types: Some(vec!["help".to_string()]),
        ..Default::default()
    })
}

async fn index_with_help() -> (tempfile::TempDir, SearchIndex) {
    let dir = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(dir.path()).unwrap();
    crate::search::sources::register(&index);
    (dir, index)
}

/// The address a help hit carries, under today's names.
async fn addresses(db: &LocalDb, index: &SearchIndex, query: &str) -> Vec<String> {
    let hits = index.search(query, help_only()).unwrap();
    let keys: Vec<String> = hits.iter().map(|hit| hit.key.clone()).collect();
    let rows = index.document_metadata(&keys).await.unwrap();
    let names = Names::load(db).await.unwrap();
    keys.iter()
        .filter_map(|key| names.uri(rows.get(key)?, None))
        .collect()
}

#[tokio::test]
async fn a_rebuild_indexes_every_help_page_and_a_hit_opens_its_kind() {
    let db = cairn_core_base::storage::migrated_test_db("search-help-rebuild.db").await;
    let (_dir, index) = index_with_help().await;
    index.rebuild(&db).await.unwrap();
    let found = addresses(&db, &index, "Thread database row").await;
    let row = format!("cairn://help?kind={}", ResourceKind::ThreadDbRow.slug());
    assert!(found.contains(&row), "{found:?}");
    // The hit is a help read of that kind.
    let Some(CairnResource::Help) = parse_uri(&row) else {
        panic!("{row} parses as cairn://help");
    };
    let slug = row.split_once("kind=").unwrap().1;
    assert_eq!(
        ResourceKind::from_slug(slug),
        Some(ResourceKind::ThreadDbRow)
    );
    assert_eq!(
        documents().len(),
        1 + ResourceKind::ALL
            .iter()
            .filter(|kind| contract_for(**kind).is_some())
            .count()
    );
}

/// The filter keys every affordance repeats live on the general page only:
/// no kind's page lists them as its own read keys. (Counting search hits
/// would measure the tokenizer instead: `head_limit` splits into `head` and
/// `limit`, words kinds' own descriptions use.)
#[test]
fn shared_filter_keys_are_on_the_general_page_only() {
    let pages = documents();
    let general = pages.iter().find(|page| page.key.is_empty()).unwrap();
    for key in ["head_limit", "output_mode", "only_matching"] {
        assert!(
            general.body.contains(key),
            "the general page explains {key}"
        );
        for page in pages.iter().filter(|page| !page.key.is_empty()) {
            assert!(
                !page
                    .body
                    .lines()
                    .any(|line| line.starts_with(&format!("{key}="))),
                "{} lists the shared key {key} as its own",
                page.key
            );
        }
    }
}

#[tokio::test]
async fn the_sweep_queues_one_resync_until_the_pages_change() {
    let db = cairn_core_base::storage::migrated_test_db("search-help-sweep.db").await;
    let (_dir, index) = index_with_help().await;
    let pending = || async {
        db.query_all(
            "SELECT source_id, op FROM search_outbox WHERE source_table = 'help' AND status = 'pending'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
    };
    sweep(&db).await.unwrap();
    assert_eq!(pending().await, [(String::new(), "resync".to_string())]);
    sweep(&db).await.unwrap();
    assert_eq!(
        pending().await.len(),
        1,
        "an unchanged build queues nothing more"
    );

    // A page indexed by an older build that this build no longer has is
    // deleted by the resync; deleting an absent key again is a no-op.
    queue_external(
        &db,
        vec![ExternalEntry {
            source_table: SOURCE,
            content_type: SearchContentType::Help,
            source_id: ":retired-kind".to_string(),
            op: ExternalOp::Delete,
        }],
    )
    .await
    .unwrap();
    index.apply_pending(&db).await.unwrap();
    assert!(!addresses(&db, &index, "Thread database row")
        .await
        .is_empty());
    assert!(pending().await.is_empty());
}

/// A source that cannot be read once leaves its entry queued; the next drain
/// applies it with no new stamp or edit, and an unrelated entry in the same
/// batch is not held behind it.
#[tokio::test]
async fn a_source_that_fails_once_is_retried_not_lost() {
    struct FailsOnce(std::sync::atomic::AtomicBool);
    #[async_trait::async_trait]
    impl ExternalSource for FailsOnce {
        fn source_table(&self) -> &'static str {
            "flaky"
        }
        fn content_types(&self) -> &'static [SearchContentType] {
            &[SearchContentType::Help]
        }
        async fn scopes(&self, _db: &LocalDb) -> DbResult<Vec<String>> {
            Ok(vec![String::new()])
        }
        async fn documents(
            &self,
            _db: &LocalDb,
            _scope: &str,
            _keys: Option<&[String]>,
        ) -> DbResult<Vec<ExternalDoc>> {
            if !self.0.swap(true, std::sync::atomic::Ordering::SeqCst) {
                return Err(cairn_core_base::storage::DbError::Search(
                    "store busy".to_string(),
                ));
            }
            Ok(vec![ExternalDoc {
                content_type: SearchContentType::Help,
                key: "flaky-page".to_string(),
                title: "Flaky".to_string(),
                body: "marmoset".to_string(),
                created_at: 0,
            }])
        }
    }
    let db = cairn_core_base::storage::migrated_test_db("search-help-flaky.db").await;
    let (_dir, index) = index_with_help().await;
    index.add_external_source(Arc::new(FailsOnce(Default::default())));
    let resync = |source_table: &'static str| ExternalEntry {
        source_table,
        content_type: SearchContentType::Help,
        source_id: String::new(),
        op: ExternalOp::Resync,
    };
    queue_external(&db, vec![resync("flaky"), resync(SOURCE)])
        .await
        .unwrap();
    let pending = || async {
        db.query_all(
            "SELECT source_table FROM search_outbox WHERE status = 'pending' ORDER BY source_table",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    };

    index.apply_pending(&db).await.unwrap();
    assert_eq!(
        pending().await,
        ["flaky"],
        "only the unread entry stays queued"
    );
    assert!(addresses(&db, &index, "marmoset").await.is_empty());
    assert!(
        !addresses(&db, &index, "Thread database row")
            .await
            .is_empty(),
        "the help resync in the same batch applied"
    );

    index.apply_pending(&db).await.unwrap();
    assert!(pending().await.is_empty());
    assert_eq!(
        addresses(&db, &index, "marmoset").await,
        ["cairn://help?kind=flaky-page"]
    );
}

#[tokio::test]
async fn a_resync_drops_pages_the_build_no_longer_has() {
    struct Retired;
    #[async_trait::async_trait]
    impl ExternalSource for Retired {
        fn source_table(&self) -> &'static str {
            SOURCE
        }
        fn content_types(&self) -> &'static [SearchContentType] {
            &[SearchContentType::Help]
        }
        async fn scopes(&self, _db: &LocalDb) -> DbResult<Vec<String>> {
            Ok(vec![String::new()])
        }
        async fn documents(
            &self,
            _db: &LocalDb,
            _scope: &str,
            _keys: Option<&[String]>,
        ) -> DbResult<Vec<ExternalDoc>> {
            Ok(vec![ExternalDoc {
                content_type: SearchContentType::Help,
                key: "retired-kind".to_string(),
                title: "Retired".to_string(),
                body: "quillwort".to_string(),
                created_at: 0,
            }])
        }
    }
    let db = cairn_core_base::storage::migrated_test_db("search-help-resync.db").await;
    let dir = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(dir.path()).unwrap();
    index.add_external_source(Arc::new(Retired));
    index.rebuild(&db).await.unwrap();
    assert_eq!(
        addresses(&db, &index, "quillwort").await,
        ["cairn://help?kind=retired-kind"]
    );
    // The next build registers the real pages and resyncs.
    crate::search::sources::register(&index);
    sweep(&db).await.unwrap();
    index.apply_pending(&db).await.unwrap();
    assert!(addresses(&db, &index, "quillwort").await.is_empty());
    assert!(!addresses(&db, &index, "Thread database row")
        .await
        .is_empty());
}
