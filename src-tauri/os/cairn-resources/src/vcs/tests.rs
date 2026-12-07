use super::*;
use cairn_common::query::parse_query_params;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

impl StoreAnswer for String {}

/// The cache is keyed by resolved commit ids: a repeat read is served without
/// touching the store, and a ref that moved resolves to a different id, so its
/// key differs and the answer is recomputed.
#[tokio::test]
async fn a_repeat_read_is_served_from_the_cache_and_a_moved_ref_misses() {
    let computed = Arc::new(AtomicUsize::new(0));
    let compute = |value: &'static str| {
        let computed = computed.clone();
        async move {
            computed.fetch_add(1, Ordering::SeqCst);
            Ok::<_, String>(value.to_string())
        }
    };
    let key = format!("test|{}|aaaa|bbbb", uuid::Uuid::new_v4());
    assert_eq!(
        cached("diff", &key, compute("first")).await.unwrap(),
        "first"
    );
    assert_eq!(
        cached("diff", &key, compute("second")).await.unwrap(),
        "first"
    );
    assert_eq!(computed.load(Ordering::SeqCst), 1);

    let moved = key.replace("bbbb", "cccc");
    assert_eq!(
        cached("diff", &moved, compute("moved")).await.unwrap(),
        "moved"
    );
    assert_eq!(computed.load(Ordering::SeqCst), 2);

    let failing = format!("test|{}|fail", uuid::Uuid::new_v4());
    assert!(
        cached::<String, _>("diff", &failing, async { Err("boom".to_string()) })
            .await
            .is_err()
    );
    assert_eq!(
        cached("diff", &failing, compute("retried")).await.unwrap(),
        "retried",
        "a failed answer is not cached"
    );
}

/// A computation that counts its runs and takes `duration` to answer.
fn slow(
    computed: &Arc<AtomicUsize>,
    duration: Duration,
) -> impl Future<Output = Result<String, String>> + Send + 'static {
    let computed = computed.clone();
    async move {
        computed.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(duration).await;
        Ok("answer".to_string())
    }
}

/// Two reads of one key while it computes share the computation: identical
/// expensive work is never stacked.
#[tokio::test]
async fn concurrent_reads_of_one_key_share_one_computation() {
    let computed = Arc::new(AtomicUsize::new(0));
    let key = format!("test|{}|flight", uuid::Uuid::new_v4());
    let (first, second) = tokio::join!(
        cached("diff", &key, slow(&computed, Duration::from_millis(100))),
        cached("diff", &key, slow(&computed, Duration::from_millis(100))),
    );
    assert_eq!(first.unwrap(), "answer");
    assert_eq!(second.unwrap(), "answer");
    assert_eq!(computed.load(Ordering::SeqCst), 1);
}

/// A read that times out is told so, but its computation keeps running and
/// caches its answer; the retry joins the flight while it runs and is served
/// from the cache once it lands, without ever computing again.
#[tokio::test]
async fn a_timed_out_read_leaves_its_computation_to_answer_the_retry() {
    let computed = Arc::new(AtomicUsize::new(0));
    let key = format!("test|{}|orphan", uuid::Uuid::new_v4());
    let limit = Duration::from_millis(20);

    cached_within::<String, _>(
        limit,
        "diff",
        &key,
        slow(&computed, Duration::from_millis(200)),
    )
    .await
    .unwrap_err();

    // The retry arrives mid-flight and joins it rather than starting another.
    let joined = cached_within(
        Duration::from_secs(5),
        "diff",
        &key,
        slow(&computed, Duration::from_millis(200)),
    )
    .await
    .unwrap();
    assert_eq!(joined, "answer");

    // And a later read is a cache hit.
    let again = cached_within(
        limit,
        "diff",
        &key,
        slow(&computed, Duration::from_millis(200)),
    )
    .await
    .unwrap();
    assert_eq!(again, "answer");
    assert_eq!(computed.load(Ordering::SeqCst), 1);
}

/// An abandoned computation still lands: with no reader waiting at all, its
/// answer is cached when it completes.
#[tokio::test]
async fn an_abandoned_computation_caches_its_answer_when_it_lands() {
    let computed = Arc::new(AtomicUsize::new(0));
    let key = format!("test|{}|abandoned", uuid::Uuid::new_v4());
    let limit = Duration::from_millis(10);
    assert!(cached_within::<String, _>(
        limit,
        "diff",
        &key,
        slow(&computed, Duration::from_millis(60))
    )
    .await
    .is_err());

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        lock_flights().get(&key).is_none(),
        "the flight left the table"
    );
    let served = cached_within(limit, "diff", &key, slow(&computed, Duration::from_secs(5)))
        .await
        .unwrap();
    assert_eq!(served, "answer");
    assert_eq!(computed.load(Ordering::SeqCst), 1);
}

fn endpoint(rev: &str, commit: &str) -> Endpoint {
    Endpoint {
        requested: rev.to_string(),
        resolution: BranchResolution {
            project_id: "project".to_string(),
            repository_path: PathBuf::from("/store"),
            object_repository_path: PathBuf::from("/repo"),
            rev: rev.to_string(),
            commit_id: commit.to_string(),
            default_commit_id: commit.to_string(),
            default_branch: "main".to_string(),
        },
        label: format!("{rev}@{}", &commit[..8]),
    }
}

fn answer() -> DiffAnswer {
    DiffAnswer {
        base: "1111111111111111111111111111111111111111".to_string(),
        tip: "2222222222222222222222222222222222222222".to_string(),
        rows: vec![
            (
                "src/lib.rs".to_string(),
                "modified".to_string(),
                Some(2),
                Some(1),
                None,
            ),
            (
                "docs/a.md".to_string(),
                "added".to_string(),
                Some(5),
                Some(0),
                None,
            ),
        ],
        patch: "diff --git a/docs/a.md b/docs/a.md\nnew file mode 100644\n--- /dev/null\n+++ b/docs/a.md\n@@ -0,0 +1 @@\n+hello\ndiff --git a/src/lib.rs b/src/lib.rs\n--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1 @@\n-old\n+new\n".to_string(),
    }
}

#[test]
fn the_diff_summary_names_both_endpoints_and_the_base_it_rendered_against() {
    let from = endpoint("main", "3333333333333333333333333333333333333333");
    let to = endpoint("agent/x", "2222222222222222222222222222222222222222");
    let header = DiffHeader {
        project: "cairn",
        from: Some(&from),
        to: &to,
        base: Some("merge-base"),
        commit_form: false,
    };
    let glob = GlobBuilder::new("src/**")
        .literal_separator(false)
        .build()
        .unwrap()
        .compile_matcher();
    let patch_query = parse_query(
        VcsOp::Diff,
        &parse_query_params("view=patch&glob=src/**").unwrap(),
        ReadLimits::Paged,
    )
    .unwrap();
    let patch = render_diff(&header, Some(answer()), None, &patch_query, Some(&glob));
    assert!(patch.contains("+new"));
    assert!(!patch.contains("+hello"), "{patch}");

    let json_query = query_json();
    let json: serde_json::Value = serde_json::from_str(&render_diff(
        &header,
        Some(answer()),
        None,
        &json_query,
        None,
    ))
    .unwrap();
    assert_eq!(json["base"], "1111111111111111111111111111111111111111");
    assert_eq!(json["to"]["rev"], "agent/x");
    assert_eq!(json["files"].as_array().unwrap().len(), 2);
}

fn query_json() -> VcsQuery {
    parse_query(
        VcsOp::Diff,
        &parse_query_params("format=json").unwrap(),
        ReadLimits::Paged,
    )
    .unwrap()
}

fn parsed(op: VcsOp, query: &str) -> Result<VcsQuery, String> {
    parse_query(op, &parse_query_params(query).unwrap(), ReadLimits::Paged)
}

/// `branch=` and `path=` are the keys file reads take, so callers reach for
/// them here. Each means exactly one key per operation, is read as that key,
/// and the reply says so.
#[test]
fn branch_path_and_file_read_as_the_one_key_each_operation_means() {
    let diff = parsed(VcsOp::Diff, "branch=agent/x&path=src/lib.rs").unwrap();
    assert_eq!(diff.to.as_deref(), Some("agent/x"));
    assert_eq!(diff.from, None, "from keeps its default");
    assert_eq!(diff.file.as_deref(), Some("src/lib.rs"));
    assert_eq!(diff.view, DiffView::Patch, "path= behaves as file=");
    let rendered = with_adjustments("# Store diff".to_string(), &diff);
    assert!(
        rendered.starts_with("Adjusted: `?branch` `branch=agent/x` \u{2192} `to=agent/x`")
            && rendered.contains("Adjusted: `?path` `path=src/lib.rs` \u{2192} `file=src/lib.rs`")
            && rendered.ends_with("\n\n# Store diff"),
        "{rendered}"
    );

    let ancestry = parsed(VcsOp::Ancestry, "branch=agent/x").unwrap();
    assert_eq!(ancestry.to.as_deref(), Some("agent/x"));
    let log = parsed(VcsOp::Log, "branch=agent/x&file=a.rs").unwrap();
    assert_eq!(
        (log.to.as_deref(), log.path.as_deref()),
        (Some("agent/x"), Some("a.rs"))
    );
    let blame = parsed(VcsOp::Blame, "branch=agent/x&file=a.rs").unwrap();
    assert_eq!(
        (blame.rev.as_deref(), blame.path.as_deref()),
        (Some("agent/x"), Some("a.rs"))
    );
    assert_eq!(blame.adjustments.len(), 2);

    // Ancestry compares whole revisions, so `path` means nothing there: it is
    // refused in the form the read layer reports as an ignored key.
    assert!(parsed(VcsOp::Ancestry, "path=a.rs")
        .unwrap_err()
        .starts_with("Unsupported query parameter 'path'"));
    // A query with no alias reports nothing.
    assert!(parsed(VcsOp::Diff, "to=agent/x")
        .unwrap()
        .adjustments
        .is_empty());
}

/// An alias beside the key it means could be either value: refused naming
/// both, never resolved by picking one.
#[test]
fn an_alias_beside_the_key_it_means_is_refused_naming_both() {
    let refused = parsed(VcsOp::Diff, "branch=agent/x&to=agent/y").unwrap_err();
    assert!(
        refused.contains("`branch=agent/x`") && refused.contains("`to=agent/y`"),
        "{refused}"
    );
    assert!(!refused.starts_with("Unsupported query parameter"));
    let refused = parsed(VcsOp::Diff, "path=a.rs&file=b.rs").unwrap_err();
    assert!(refused.contains("`path=a.rs`") && refused.contains("`file=b.rs`"));
    let refused = parsed(VcsOp::Blame, "path=a.rs&branch=x&rev=y").unwrap_err();
    assert!(refused.contains("`branch=x`") && refused.contains("`rev=y`"));
}

fn blame_answer_of(path: &str, lines: usize) -> BlameAnswer {
    let commit = "4444444444444444444444444444444444444444".to_string();
    BlameAnswer {
        path: path.to_string(),
        lines: (1..=lines)
            .map(|n| BlameLine {
                commit: commit.clone(),
                original_line: n,
                text: format!("source {n}"),
            })
            .collect(),
        commits: std::collections::BTreeMap::new(),
    }
}

/// `offset`/`limit` on blame count source lines, one rendered row each, so
/// the view can continue a page in lines; `lines=A-B` bounds the same lines
/// and composes with the offset a continuation adds.
#[test]
fn blame_pages_source_lines_with_offset_and_limit() {
    let rev = endpoint("main", "5384310f5384310f5384310f5384310f5384310f");
    let query = parsed(VcsOp::Blame, "path=a.rs&offset=1470&limit=14").unwrap();
    let page = render_blame("cairn", &query, &rev, blame_answer_of("a.rs", 2000));
    assert_eq!(
        (page.offset, page.shown, page.total),
        (1470, 14, Some(2000))
    );
    let rows: Vec<&str> = page
        .body
        .lines()
        .skip(page.prelude_lines.unwrap())
        .take(page.shown)
        .collect();
    assert!(rows[0].ends_with("1471| source 1471"), "{}", page.body);
    assert!(rows[13].ends_with("1484| source 1484"), "{}", page.body);

    // A continuation's offset beside `lines=` reads the rest of that range.
    let query = parsed(VcsOp::Blame, "path=a.rs&lines=10-20&offset=15").unwrap();
    let page = render_blame("cairn", &query, &rev, blame_answer_of("a.rs", 2000));
    assert_eq!((page.offset, page.shown, page.total), (15, 5, None));

    let query = parsed(VcsOp::Blame, "path=a.rs&offset=50").unwrap();
    let page = render_blame("cairn", &query, &rev, blame_answer_of("a.rs", 3));
    assert_eq!(page.shown, 0);
    assert!(
        page.body
            .contains("`a.rs` has 3 lines, so there are none from line 51 on."),
        "{}",
        page.body
    );
}

/// The path a compiler prints, resolved to the one tracked file ending in it,
/// is blamed under that file's path and named in exactly one `Adjusted:` line.
#[test]
fn a_resolved_blame_path_is_reported_as_one_adjustment() {
    let rev = endpoint("main", "5384310f5384310f5384310f5384310f5384310f");
    let entered = "os/cairn-core/src/execution/checks.rs";
    let tracked = "src-tauri/os/cairn-core/src/execution/checks.rs";
    let mut query = parsed(VcsOp::Blame, &format!("path={entered}")).unwrap();
    query.adjustments.push(Adjustment::new(
        "?path",
        format!("`path={entered}`"),
        format!("`path={tracked}`"),
        PATH_ENDS_ONE_FILE,
    ));
    let page = render_blame("cairn", &query, &rev, blame_answer_of(tracked, 3));
    let body = with_adjustments(page.body, &query);
    assert_eq!(body.matches("Adjusted:").count(), 1, "{body}");
    assert!(
        body.starts_with(&format!(
            "Adjusted: `?path` `path={entered}` \u{2192} `path={tracked}`"
        )),
        "{body}"
    );
    assert!(body.contains(&format!("# Store blame - cairn / {tracked}")));
}

/// A JSON answer carries its adjustments as a field, so it still parses.
#[test]
fn a_json_answer_carries_its_adjustments_as_a_field() {
    let query = parsed(VcsOp::Diff, "branch=agent/x&format=json").unwrap();
    let body = with_adjustments(r#"{"files":[]}"#.to_string(), &query);
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(json["files"], serde_json::json!([]));
    assert!(json["adjusted"][0]
        .as_str()
        .unwrap()
        .contains("`to=agent/x`"));
}

/// A caller with no branch of its own defaults both endpoints to the default
/// branch; that comparison is refused with an example rather than answered
/// as "no changes". Naming either endpoint makes the request complete.
#[test]
fn a_defaulted_range_from_a_branchless_caller_is_refused_with_an_example() {
    let main = endpoint("main", "5384310f5384310f5384310f5384310f5384310f");
    let branch = endpoint("agent/x", "2222222222222222222222222222222222222222");
    let bare = parsed(VcsOp::Diff, "").unwrap();
    let refused = refuse_unnamed_self_range(VcsOp::Diff, "cairn", &bare, &main, &main).unwrap_err();
    assert!(
        refused.contains("`cairn://p/cairn/vcs/diff?to=<branch>`"),
        "{refused}"
    );
    assert!(
        refuse_unnamed_self_range(VcsOp::Ancestry, "cairn", &bare, &main, &main)
            .unwrap_err()
            .contains("vcs/ancestry?to=<branch>")
    );
    // A node with its own branch answers a bare read.
    assert!(refuse_unnamed_self_range(VcsOp::Diff, "cairn", &bare, &main, &branch).is_ok());
    // An explicit endpoint is a complete request, even one naming main.
    for named in ["to=main", "from=main", "branch=main"] {
        let query = parsed(VcsOp::Diff, named).unwrap();
        assert!(
            refuse_unnamed_self_range(VcsOp::Diff, "cairn", &query, &main, &main).is_ok(),
            "{named}"
        );
    }
}

/// The production path of this family may not take the store lock, spawn a
/// subprocess, drive the jj CLI, or prepare a branch. Coordinate reads do not
/// initialize stores or repair conflicted names.
#[test]
fn production_vcs_path_has_no_lock_or_subprocess_edge() {
    let sources = [
        include_str!("../vcs.rs")
            .split("#[cfg(test)]")
            .next()
            .unwrap(),
        include_str!("summaries.rs")
            .split("#[cfg(test)]")
            .next()
            .unwrap(),
        include_str!("../../../cairn-vcs/src/history.rs")
            .split("#[cfg(test)]")
            .next()
            .unwrap(),
    ]
    .join("\n");
    for forbidden in [
        "acquire_store_lock(",
        "acquire_jj_store_lock",
        "Command::new(",
        "std::process::Command",
        "JjEnv",
        "materialize_",
        "coordinate_repository(",
        "ensure_project_store(",
        "resolve_coordinate_repairing_conflicts(",
        "prepare_branch(",
        "reconcile_siblings",
    ] {
        assert!(
            !sources.contains(forbidden),
            "store-served vcs path acquired forbidden edge {forbidden}"
        );
    }
    assert!(sources.contains("resolve_for_project_read"));
    assert!(sources.contains("ObjectStore::new"));
    assert!(sources.contains("load_repo_for_history"));
}
