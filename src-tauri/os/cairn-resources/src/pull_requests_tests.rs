use super::*;

fn params(query: &str) -> Vec<QueryParam> {
    query
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (key, value) = part.split_once('=').unwrap_or((part, ""));
            QueryParam {
                key: key.to_string(),
                value: value.to_string(),
            }
        })
        .collect()
}

/// Two projects, an issue, and four pull requests in `proj` opened an hour
/// apart (2026-12-01 10:00Z onward) plus one in `other` that no read of
/// `proj` may show.
async fn fixture() -> LocalDb {
    let db = cairn_core::internal::storage::migrated_test_db("pull-requests.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','proj','/unused',1,1),('q','w','Q','other','/unused',1,1);
         INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
           VALUES('i7','p',7,'Seven','backlog','backlog','none',1,1);
         INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,
             opened_at,merged_at,closed_at,updated_at,github_pr_number,github_pr_url,github_state,
             changed_files,additions,deletions,is_local)
           VALUES
           ('m1','j1','p','i7','First | piped','a','main','merged',1796119200,1796119500,NULL,1,101,'https://github.com/o/r/pull/101','CLOSED',3,10,2,0),
           ('m2','j2','p',NULL,'Second','b','main','closed',1796122800,NULL,1796123000,1,102,'https://github.com/o/r/pull/102','CLOSED',NULL,NULL,NULL,0),
           ('m3','j3','p',NULL,'Local only','c','main','merged',1796126400,1796126500,NULL,1,NULL,NULL,NULL,NULL,4,0,1),
           ('m4','j4','p',NULL,'Newest','d','main','open',1796130000,NULL,NULL,1,104,'https://github.com/o/r/pull/104','OPEN',1,1,1,0),
           ('x1','jx','q',NULL,'Elsewhere','e','main','open',1796130000,NULL,NULL,1,900,'https://github.com/o/x/pull/900','OPEN',1,1,1,0);",
    )
    .await
    .unwrap();
    db
}

async fn page(db: &LocalDb, query: &str) -> RecordPage {
    list_page(db, "proj", &params(query), ReadLimits::Paged)
        .await
        .unwrap()
}

async fn json_rows(db: &LocalDb, query: &str) -> Vec<Value> {
    let page = page(db, &format!("format=json&{query}")).await;
    serde_json::from_str::<Vec<Value>>(&page.body).unwrap()
}

fn numbers(rows: &[Value]) -> Vec<Option<i64>> {
    rows.iter().map(|row| row["number"].as_i64()).collect()
}

#[tokio::test]
async fn lists_the_projects_pull_requests_newest_first_with_cairns_state() {
    let db = fixture().await;
    let rows = json_rows(&db, "").await;
    assert_eq!(numbers(&rows), [Some(104), None, Some(102), Some(101)]);

    let first = &rows[3];
    assert_eq!(first["state"], "merged", "Cairn's record, not GitHub's");
    assert_eq!(first["githubState"], "CLOSED");
    assert_eq!(first["issue"], "cairn://p/proj/7");
    assert_eq!(first["openedAt"], "2026-12-01T10:00:00+00:00");
    assert_eq!(first["mergedAt"], "2026-12-01T10:05:00+00:00");
    assert_eq!(first["changedFiles"], 3);
    let keys: Vec<&str> = first
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    for key in [
        "number",
        "url",
        "state",
        "githubState",
        "openedAt",
        "mergedAt",
        "closedAt",
        "changedFiles",
        "additions",
        "deletions",
        "issue",
        "title",
        "sourceBranch",
        "targetBranch",
    ] {
        assert!(keys.contains(&key), "missing {key} in {keys:?}");
    }

    let local = &rows[1];
    assert_eq!(local["number"], Value::Null);
    assert_eq!(local["issue"], Value::Null);
}

#[tokio::test]
async fn markdown_renders_one_row_per_pull_request_with_dashes_for_the_unknown() {
    let db = fixture().await;
    let page = page(&db, "").await;
    assert_eq!(page.total, Some(4));
    assert_eq!(page.shown, 4);
    let body = &page.body;
    assert!(
        body.contains("4 pull requests, newest opened first"),
        "{body}"
    );
    assert!(
        body.contains("| [#101](https://github.com/o/r/pull/101) | merged | 2026-12-01 10:00 | 2026-12-01 10:05 | 3 | +10/−2 | cairn://p/proj/7 | First \\| piped |"),
        "{body}"
    );
    assert!(
        body.contains(
            "| — | merged | 2026-12-01 12:00 | 2026-12-01 12:01 | — | +4/−0 | — | Local only |"
        ),
        "{body}"
    );
    assert!(
        body.contains("| [#102](https://github.com/o/r/pull/102) | closed | 2026-12-01 11:00 | 2026-12-01 11:03 | — | — | — | Second |"),
        "{body}"
    );
    assert!(!body.contains("Elsewhere"), "another project's row: {body}");
    assert_eq!(page.unit_ends.as_ref().map(Vec::len), Some(4));
}

#[tokio::test]
async fn state_and_opened_window_filter_and_count_together() {
    let db = fixture().await;
    assert_eq!(
        numbers(&json_rows(&db, "state=merged").await),
        [None, Some(101)]
    );
    assert_eq!(numbers(&json_rows(&db, "state=open").await), [Some(104)]);
    // 10:30Z to 12:00Z inclusive: the 11:00 and 12:00 openings.
    let window = "since=2026-12-01T10:30:00Z&until=2026-12-01T12:00:00Z";
    assert_eq!(numbers(&json_rows(&db, window).await), [None, Some(102)]);
    let counted = page(&db, &format!("state=closed&{window}")).await;
    assert_eq!(counted.total, Some(1));
    // Epoch seconds are a bound too.
    assert_eq!(
        numbers(&json_rows(&db, "since=1796126400").await),
        [Some(104), None]
    );
}

#[tokio::test]
async fn pages_by_offset_and_limit_over_the_whole_count() {
    let db = fixture().await;
    let first = page(&db, "limit=2").await;
    assert_eq!(
        (first.offset, first.limit, first.shown, first.total),
        (0, Some(2), 2, Some(4))
    );
    let second = json_rows(&db, "limit=2&offset=2").await;
    assert_eq!(numbers(&second), [Some(102), Some(101)]);
    let past = page(&db, "offset=9").await;
    assert_eq!((past.shown, past.total), (0, Some(4)));
    // A read from code takes every row when it names no limit.
    let whole = list_page(&db, "proj", &[], ReadLimits::Whole)
        .await
        .unwrap();
    assert_eq!((whole.limit, whole.shown), (None, 4));
}

#[tokio::test]
async fn bad_filters_are_refused_naming_what_is_accepted() {
    let db = fixture().await;
    for (query, expected) in [
        ("state=draft", "open, merged, closed or all"),
        ("since=yesterday", "Invalid since"),
        (
            "since=2026-12-02T00:00:00Z&until=2026-12-01T00:00:00Z",
            "since is after until",
        ),
        ("limit=0", "from 1 to 1000"),
        ("format=csv", "format=json"),
        (
            "author=me",
            "accepted: state, since, until, offset, limit, format",
        ),
    ] {
        let error = list_page(&db, "proj", &params(query), ReadLimits::Paged)
            .await
            .err()
            .unwrap_or_else(|| panic!("{query} was accepted"));
        assert!(error.contains(expected), "{query}: {error}");
    }
    let error = list_page(&db, "nope", &[], ReadLimits::Paged)
        .await
        .err()
        .unwrap();
    assert!(error.contains("No project found"), "{error}");
}
