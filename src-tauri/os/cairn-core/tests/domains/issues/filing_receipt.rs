use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::search_port::{IssueMatches, SearchPort};
use cairn_core::internal::SurfacePorts;
use cairn_core::issues::filing_receipt::{look_up, Candidate, Receipt, Unavailable, WAIT};
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn a_receipt_renders_titles_inert_and_says_nothing_when_empty() {
    let shown = Receipt::Shown(vec![Candidate {
        issue_id: "i".into(),
        uri: "cairn://p/cairn/12".into(),
        number: 12,
        title: "Fix [the] *thing*\nnow".into(),
        status: "backlog".into(),
    }]);
    let text = shown.fragment().unwrap();
    assert!(text.starts_with("Possible earlier issues"), "{text}");
    assert!(
        text.ends_with(
            "- [cairn://p/cairn/12](cairn://p/cairn/12) Fix \\[the\\] \\*thing\\* now (backlog)"
        ),
        "{text}"
    );
    assert_eq!(shown.data()["candidates"][0]["number"], 12);
    assert!(shown.data()["candidates"][0].get("issueId").is_none());
    assert_eq!(Receipt::Empty.fragment(), None);
    assert_eq!(
        Receipt::Unavailable(Unavailable::Timeout)
            .fragment()
            .as_deref(),
        Some("Possible earlier issues were not looked up.")
    );
}

struct EmptyIssueSearch;

impl SearchPort for EmptyIssueSearch {
    fn reserve_records(&self, _: &Orchestrator) {}

    fn start<'a>(&'a self, _: &'a Orchestrator) -> futures_util::future::BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn note_base_advance(&self, _: &Orchestrator, _: &str, _: &str, _: &str) {}

    fn issue_matches(
        &self,
        _: &cairn_db::storage::SearchIndex,
        _: &str,
        _: &[String],
        _: Option<i64>,
        _: Vec<String>,
        _: usize,
    ) -> Result<IssueMatches, String> {
        Ok(IssueMatches::default())
    }

    fn stored_snapshot<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: i64,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<Option<cairn_core::address_read::SearchSnapshot>, String>,
    > {
        unreachable!("a filing lookup reads no stored snapshot")
    }
}

async fn orch_with_filings() -> Orchestrator {
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    let db = cairn_core_base::storage::migrated_test_db("filing-receipt-live.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
          VALUES('p', 'w', 'P', 'prj', '/tmp/p', 1, 1);
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
          VALUES('a', 'p', 1, 'First filing', 'backlog', 'backlog', 'none', 5, 5),
                ('b', 'p', 2, 'Second filing', 'backlog', 'backlog', 'none', 5, 5),
                ('c', 'p', 3, 'Third filing', 'backlog', 'backlog', 'none', 5, 5);",
    )
    .await
    .unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(db), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        SurfacePorts {
            search: Arc::new(EmptyIssueSearch),
            ..cairn_core::surface_testing::surface_ports()
        },
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    orch
}

async fn recorded(orch: &Orchestrator, issue_id: &str) -> Option<(String, Option<String>)> {
    for _ in 0..100 {
        let row = orch
            .db
            .local
            .query_opt(
                "SELECT outcome, detail FROM issue_filing_lookups WHERE issue_id = ?1",
                params![issue_id],
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        if row.is_some() {
            return row;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    None
}

#[tokio::test]
async fn a_write_batch_waits_once_for_all_its_receipts() {
    let orch = orch_with_filings().await;
    let started = std::time::Instant::now();
    let (first, late) = cairn_core::execution::placement::filing::scope(async {
        let first = look_up(&orch, "prj", "a", &[]).await;
        tokio::time::sleep(WAIT).await;
        let late_started = std::time::Instant::now();
        let late = look_up(&orch, "prj", "b", &[]).await;
        assert!(
            late_started.elapsed() < Duration::from_millis(100),
            "a spent batch wait is not waited again: {:?}",
            late_started.elapsed()
        );
        (first, late)
    })
    .await;
    assert!(started.elapsed() < WAIT + Duration::from_millis(300));
    assert_eq!(first, Receipt::Empty);
    assert!(
        matches!(
            late,
            Receipt::Unavailable(Unavailable::Timeout) | Receipt::Empty
        ),
        "{late:?}"
    );
    assert_eq!(recorded(&orch, "a").await.unwrap().0, "empty");
    assert!(recorded(&orch, "b").await.is_some());
    assert_eq!(look_up(&orch, "prj", "c", &[]).await, Receipt::Empty);
}

#[tokio::test]
async fn a_saturated_lookup_answers_at_once_and_says_why() {
    let orch = orch_with_filings().await;
    let held = Receipt::hold_every_lookup_for_test().await;
    let receipt = look_up(&orch, "prj", "a", &[]).await;
    drop(held);
    assert_eq!(receipt, Receipt::Unavailable(Unavailable::Saturated));
    assert_eq!(
        recorded(&orch, "a").await,
        Some(("unavailable".to_string(), Some("saturated".to_string())))
    );
}
