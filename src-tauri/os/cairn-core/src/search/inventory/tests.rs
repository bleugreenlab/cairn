use std::collections::BTreeSet;
use std::sync::Arc;

use cairn_uri::{parse_uri, CairnResource, ResourceKind};

use super::*;
use crate::search::resource::Names;
use cairn_core_base::storage::{RowExt, SearchIndex};

fn lines() -> Vec<(String, Coverage)> {
    let kinds = ResourceKind::ALL
        .iter()
        .map(|kind| (format!("{kind:?}"), coverage(*kind)));
    let sources = Source::all()
        .into_iter()
        .map(|source| (format!("{source:?}"), source_coverage(source)));
    kinds.chain(sources).collect()
}

#[test]
fn every_reason_is_a_sentence() {
    for (line, coverage) in lines() {
        if let Coverage::NotIndexed(reason) = coverage {
            assert!(
                !reason.trim().is_empty() && reason.ends_with('.'),
                "{line}'s reason is one sentence ending in a full stop: {reason:?}"
            );
        }
    }
}

#[test]
fn inventory_kinds_are_public_kinds() {
    let claimed: BTreeSet<&str> = lines()
        .iter()
        .filter_map(|(_, coverage)| match coverage {
            Coverage::Indexed(content_type) => {
                assert!(
                    SearchContentType::ALL.contains(content_type),
                    "{content_type} is a member of SearchContentType::ALL"
                );
                Some(content_type.public_kind())
            }
            Coverage::NotIndexed(_) => None,
        })
        .collect();
    let public: BTreeSet<&str> = SearchContentType::ALL
        .iter()
        .map(|content_type| content_type.public_kind())
        .collect();
    assert_eq!(
        claimed, public,
        "every public kind is claimed by at least one inventory line"
    );
}

struct OneOfEachLibraryKind;

#[async_trait::async_trait]
impl cairn_db::storage::ExternalSource for OneOfEachLibraryKind {
    fn source_table(&self) -> &'static str {
        crate::search::sources::library::SOURCE
    }
    fn content_types(&self) -> &'static [SearchContentType] {
        &SearchContentType::LIBRARY
    }
    async fn scopes(
        &self,
        _db: &cairn_core_base::storage::LocalDb,
    ) -> cairn_core_base::storage::DbResult<Vec<String>> {
        Ok(vec![String::new(), "p".to_string()])
    }
    async fn documents(
        &self,
        _db: &cairn_core_base::storage::LocalDb,
        _scope: &str,
        _keys: Option<&[String]>,
    ) -> cairn_core_base::storage::DbResult<Vec<cairn_db::storage::ExternalDoc>> {
        Ok(SearchContentType::LIBRARY
            .into_iter()
            .map(|content_type| cairn_db::storage::ExternalDoc {
                key: format!("a-{content_type}"),
                title: content_type.to_string(),
                body: "a definition".to_string(),
                created_at: 0,
                content_type,
            })
            .collect())
    }
}

#[tokio::test]
async fn every_hit_address_parses_to_its_claimed_kind() {
    let db = cairn_core_base::storage::migrated_test_db("search-inventory-addresses.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'w', 'Proj', 'proj', '/tmp/proj', 1, 1);
         INSERT INTO issues(id, project_id, number, title, description, created_at, updated_at)
           VALUES ('issue-1', 'p', 7, 'Inventory issue', 'issue body', 1, 1);
         INSERT INTO comments(id, issue_id, seq, content, source, created_at)
           VALUES ('comment-1', 'issue-1', 1, 'a comment', 'user', 2);
         INSERT INTO posts(id, title, content, author_principal_json, appearance_snapshot_json, created_at)
           VALUES (41, 'A post', 'post text', '{}', '{}', 3);
         INSERT INTO post_comments(id, post_id, content, author_principal_json, appearance_snapshot_json, created_at)
           VALUES (42, 41, 'post comment text', '{}', '{}', 4);
         INSERT INTO threads(id, project_id, name, created_at, updated_at)
           VALUES ('th-a', 'p', 'alpha', 1, 1);
         INSERT INTO tenets(id, project_id, number, proposing_thread_id, statement, rationale,
                            status, origin, proposer_principal_json, created_at, updated_at)
           VALUES ('tenet-1', 'p', 3, 'th-a', 'Keep it small', 'why', 'proposed',
                   'standing', '{}', 5, 5);
         INSERT INTO messages(id, channel_type, channel_id, sender_name, content, created_at)
           VALUES ('m-issue', 'issue', 'proj/7', 'system', 'a message', 6);
         INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('exec-1', 'recipe', 'issue-1', 'p', 'running', 1, 1);
         INSERT INTO jobs(id, execution_id, issue_id, project_id, status, node_name, uri_segment,
                          created_at, updated_at)
           VALUES ('job-1', 'exec-1', 'issue-1', 'p', 'running', 'Builder', 'builder', 1, 1);
         INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
           VALUES ('run-1', 'issue-1', 'p', 'job-1', 'exited', 'session-1', 1, 1);
         INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
           VALUES ('turn-1', 'session-1', 'run-1', 'job-1', 1, 'done', 1, 1);
         INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                            created_at, turn_id)
           VALUES ('ev-1', 'run-1', 'session-1', 1, 1, 'assistant',
                   '{\"content\":\"an answer\"}', 7, 'turn-1');
         INSERT INTO artifacts(id, job_id, artifact_type, data, created_at, updated_at)
           VALUES ('a-1', 'job-1', 'plan', '{\"content\":\"a plan\"}', 8, 8);",
    )
    .await
    .unwrap();
    db.execute_script(
        r#"INSERT INTO prompts(id, run_id, questions, response, uri_segment, created_at, answered_at)
             VALUES ('prompt-1', 'run-1', '[{"question":"Questionword","options":[{"label":"Optionword"}]}]',
                     '[{"index":0,"answer":"Answerword"}]', 'q-1', 10, 11);
           INSERT INTO request_cohorts(id, workspace_id, kind, state, created_at, updated_at)
             VALUES ('cohort-1', 'w', 'fenced_command', 'open', 10, 10);
           INSERT INTO requests(id, workspace_id, kind, target, target_identity, cohort_id, state, created_at, updated_at)
             VALUES ('request-1', 'w', 'fenced_command', '{"project_id":"p","command":"echo Commandword"}',
                     'fixture', 'cohort-1', 'open', 10, 10);
           INSERT INTO resource_notices(id, project_id, resource_uri, author, text, created_at)
             VALUES ('notice-1', 'p', 'cairn://p/proj/*/*/*/rebase', 'operator', 'Noticeword', 10);
           UPDATE tenets SET rationale = 'Erratumword', revision = 2 WHERE id = 'tenet-1';
           UPDATE threads SET jurisdiction = 'Charterword' WHERE id = 'th-a';"#,
    )
    .await
    .unwrap();
    let store_dir = tempfile::tempdir().unwrap();
    let store_path = store_dir.path().join("thread.db");
    cairn_core_base::threads::store::use_test_path("th-a", store_path.clone());
    cairn_core_base::threads::store::open_path(store_path)
        .await
        .unwrap();

    let index_dir = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
    index.set_thread_row_source(Arc::new(crate::threads::search_rows::ThreadStoreRows));
    crate::search::sources::register(&index);
    index.add_external_source(Arc::new(OneOfEachLibraryKind));
    index.rebuild(&db).await.unwrap();

    for (word, expected) in [
        ("Optionword", "cairn://p/proj/7/1/builder/questions/q-1"),
        ("Answerword", "cairn://p/proj/7/1/builder/questions/q-1"),
        ("Charterword", "cairn://p/proj/alpha"),
        ("Commandword", "cairn://requests/1"),
        ("Noticeword", "cairn://p/proj/notices"),
        ("Erratumword", "cairn://p/proj/tenets/3"),
    ] {
        let names = Names::load(&db).await.unwrap();
        let hits = crate::search::resource::lexical(
            &index,
            &names,
            word,
            Default::default(),
            &["p".to_owned()],
        )
        .await
        .unwrap();
        assert!(
            hits.uris().any(|uri| uri == expected),
            "{word} finds {expected}"
        );
    }

    let keys = index
        .metadata_db()
        .await
        .unwrap()
        .query_all("SELECT key FROM search_documents", (), |row| row.text(0))
        .await
        .unwrap();
    let rows = index.document_metadata(&keys).await.unwrap();
    let names = Names::load(&db).await.unwrap();
    let mut seen = BTreeSet::new();
    for (key, row) in rows {
        let (prefix, _) = key.split_once(':').unwrap();
        let content_type: SearchContentType = prefix.parse().unwrap();
        let uri = names
            .uri(&row, None)
            .unwrap_or_else(|| panic!("{key} renders an address"));
        let kind = parse_uri(&uri)
            .map(|resource| match resource {
                thread @ CairnResource::Thread { .. } => {
                    cairn_uri::delegate_thread_descendant(thread).unwrap()
                }
                resource => resource,
            })
            .unwrap_or_else(|| panic!("{key}'s address {uri} parses"))
            .kind();
        assert_eq!(
            coverage(kind),
            Coverage::Indexed(content_type.clone()),
            "{key}'s address {uri} is a {kind:?}, whose inventory line claims {content_type}"
        );
        seen.insert(content_type.to_string());
    }
    let every: BTreeSet<String> = SearchContentType::ALL
        .iter()
        .filter(|content_type| **content_type != SearchContentType::File)
        .map(|content_type| content_type.to_string())
        .collect();
    assert_eq!(seen, every, "the fixture holds a document of every type");
}
