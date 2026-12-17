//! Moved from cairn-core `mcp/handlers/read/batch.rs` (`tests`).

use cairn_common::read::{NaturalUnit, SegmentKind};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_mcp::handlers::read::batch::testing::*;
use cairn_uri::CairnResource;

/// End-to-end proof of the fix through the real batch dispatch: an image read
/// composes a durable reference into the text the transcript keeps, while
/// still handing the agent its inline block. Before this, an image read's
/// section was empty and the user saw nothing at all.
///
/// A stored-image target is the one image read that needs no repository:
/// `file:` reads under an authenticated run are object-backed from the
/// project's logical head, which a unit test cannot stand up. Everything from
/// the producer's image block onward — promotion, the composer's trailer, the
/// envelope — is one shared path for every image read.
#[tokio::test]
async fn read_batch_references_a_read_image_in_the_text_it_records() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;

    let bytes: &[u8] = b"\x89PNG\r\n\x1a\nfixture-bytes";
    let scope = cairn_core_base::attachments::AttachmentScope::new("proj-rb", "RB");
    let target = cairn_core_base::attachments::store_image_base64(&orch.db.local, &scope, &{
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    })
    .await
    .unwrap();

    let envelope =
        read_batch_envelope_for_run(&orch, serde_json::json!([target]), Some("run-rb")).await;

    // The agent's inline block is untouched, and now names its durable copy.
    let image = envelope
        .images
        .first()
        .unwrap_or_else(|| panic!("no image block; text was:\n{}", envelope.text));
    assert_eq!(image.mime_type, "image/png");
    assert!(!image.data.is_empty());
    // Reading an image by its address cites that address; it does not mint
    // a second reference to the blob it just resolved.
    assert_eq!(image.uri.as_deref(), Some(target.as_str()));

    // The text half — the only half a transcript keeps — now carries it,
    // exactly once: the renderer's labeled reference, and no second one.
    let label = target.rsplit('/').next().unwrap();
    assert!(
        envelope.text.contains(&format!("![{label}]({target})")),
        "{}",
        envelope.text
    );
    assert_eq!(
        envelope.text.matches(&format!("]({target})")).count(),
        1,
        "{}",
        envelope.text
    );

    // The address contains no content hash, and still resolves to the bytes.
    assert!(
        !regex::Regex::new(r"[0-9a-f]{64}")
            .unwrap()
            .is_match(&envelope.text),
        "a rendered image read must carry no content hash: {}",
        envelope.text
    );
    let reference = cairn_uri::parse_uri(&target).unwrap();
    let CairnResource::ProjectImage { reference, .. } = reference else {
        panic!("a minted image URI parses as a stored image: {target}");
    };
    let stored = cairn_core_base::attachments::fetch_image(
        &orch.db.local,
        "proj-rb",
        "READBATCH",
        &reference,
    )
    .await
    .unwrap();
    assert_eq!(stored.bytes, bytes);
}

/// A failed read is its error, whole: `offset`/`limit` page a body, and an
/// error is not one. Before, blame's one-line refusal was windowed past its
/// end and the reply was an empty body under `[lines 2–1 of 1]`.
#[tokio::test]
async fn a_failed_blame_returns_its_error_whole_under_an_offset() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;

    let target = "cairn://p/rb/vcs/blame?path=os/missing.rs&rev=main&offset=1470&limit=14";
    let envelope = read_batch_envelope(&orch, serde_json::json!([target])).await;

    assert_eq!(
        envelope.segments[0].kind,
        SegmentKind::Error,
        "{}",
        envelope.text
    );
    assert!(
        envelope.text.contains("Unable to resolve rev='main'"),
        "{}",
        envelope.text
    );
    // The refusal keeps the resource's filters, after the error itself.
    let error = envelope.text.find("Unable to resolve rev='main'").unwrap();
    let filters = envelope
        .text
        .find("`lines=A-B")
        .unwrap_or_else(|| panic!("no blame affordance block: {}", envelope.text));
    assert!(error < filters, "{}", envelope.text);
}

/// `uri`'s failure and its affordance block's first line, as the producer
/// reports them with nothing projected over the read.
async fn failure_of(orch: &Orchestrator, uri: &str) -> (String, String) {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let rendered = orch.resources().produce_resource(orch, &request, uri).await;
    assert!(rendered.failed, "{uri} did not fail: {}", rendered.content);
    let block = rendered
        .affordance
        .unwrap_or_else(|| panic!("{uri} failed without its affordance block"))
        .block;
    let first = block
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap()
        .to_string();
    (rendered.content.trim().to_string(), first)
}

/// One failing read from each family whose renderers once flattened a
/// failure into body text. Under every projection the failure makes moot
/// (a line window, a grep, a grep count) the read is an error segment
/// carrying the error whole, then the resource's affordance block.
#[tokio::test]
async fn a_failed_read_is_its_error_whole_under_any_projection_with_its_affordances() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;

    let failing = [
        ("vcs", "cairn://p/rb/vcs/diff?commit=nope"),
        ("thread", "cairn://p/rb/nosuch-thread"),
        ("task", "cairn://p/rb/99/1/builder/task/ghost"),
        ("db", "cairn://db?sql=SELEC 1"),
        ("thread db", "cairn://p/rb/nosuch-thread/db"),
        ("message", "cairn://p/rb/messages/999"),
        ("inference", "cairn://inference/profiles/no-such-profile"),
        ("usage", "cairn://models/usage?view=bogus"),
        ("node sub-resource", "cairn://p/rb/99/1/builder/chat"),
        ("routes", "cairn://routes/no-such-route"),
        ("responses", "cairn://responses/no-such-response"),
        ("services", "cairn://p/no-such-project/services"),
        ("symbols", "cairn://p/no-such-project/symbols/NoSuchSymbol"),
        ("events", "cairn://p/rb/events/999"),
        ("eras", "cairn://p/rb/1/1/builder/eras/999"),
        ("check requests", "cairn://p/rb/check-requests/999"),
        ("check results", "cairn://p/rb/check-results/main"),
        (
            "check observations",
            "cairn://p/rb/check-observations/invalid",
        ),
        ("rebase", "cairn://p/rb/99/1/builder/rebase"),
        ("skills", "cairn://skills/no-such-skill"),
        ("pages", "cairn://p/rb/1/1/builder/pages/missing"),
        ("external MCP", "cairn://mcp/no-such-server"),
        ("grants", "cairn://grants/no-such-grant"),
        ("operator requests", "cairn://requests/999"),
        ("rebuilds", "cairn://rebuilds/no-such-rebuild"),
        ("channels", "cairn://channels"),
        ("operator", "cairn://operator"),
        ("camps", "cairn://p/rb/camps/no-such-camp"),
        ("headlines", "cairn://p/no-such-project/headlines"),
        ("packs", "cairn://packs/no-such-pack"),
        (
            "client inbox",
            "cairn://models/clients/no-such-client/messages",
        ),
        ("notices", "cairn://p/no-such-project/notices"),
    ];
    for (family, uri) in failing {
        let (error, affordance) = failure_of(&orch, uri).await;
        let join = if uri.contains('?') { '&' } else { '?' };
        for projection in ["offset=5&limit=3", "grep=zzz", "grep=zzz&output_mode=count"] {
            let target = format!("{uri}{join}{projection}");
            let envelope = read_batch_envelope(&orch, serde_json::json!([target])).await;
            let text = &envelope.text;
            assert_eq!(
                envelope.segments[0].kind,
                SegmentKind::Error,
                "{family}: {target}\n{text}"
            );
            let at = text.find(&error).unwrap_or_else(|| {
                panic!("{family}: error not whole under {projection}:\n{error}\n---\n{text}")
            });
            let block = text[at..].find(&affordance).unwrap_or_else(|| {
                panic!("{family}: no affordance block after the error:\n{text}")
            });
            assert!(block > 0, "{family}: {text}");
            for paged in ["No matches", "past the end", "[lines", "0 matches"] {
                assert!(!text.contains(paged), "{family}: {projection}: {text}");
            }
        }
    }
}

/// A failed target is its own error segment; the targets beside it read as
/// they would alone.
#[tokio::test]
async fn a_failed_target_leaves_the_others_in_its_batch_unaffected() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://models/usage?view=bogus&grep=zzz", "cairn://help"]),
    )
    .await;

    assert_eq!(envelope.segments.len(), 2, "{}", envelope.text);
    assert_eq!(
        envelope.segments[0].kind,
        SegmentKind::Error,
        "{}",
        envelope.text
    );
    assert_ne!(
        envelope.segments[1].kind,
        SegmentKind::Error,
        "{}",
        envelope.text
    );
    assert!(
        envelope.text.contains("Unknown view 'bogus'"),
        "{}",
        envelope.text
    );
}

#[tokio::test]
async fn read_batch_bare_home_resolves_to_node_summary() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;

    let envelope =
        read_batch_envelope_for_run(&orch, serde_json::json!(["cairn:~"]), Some("run-rb")).await;

    assert!(
        envelope.text.contains("cairn://p/rb/1/1/builder/chat"),
        "{}",
        envelope.text
    );
    assert_eq!(envelope.segments[0].kind, SegmentKind::Resource);

    let filtered = read_batch_envelope_for_run(
        &orch,
        serde_json::json!([
            "cairn:~?grep=builder/chat",
            "cairn://p/rb/1/1/builder?grep=builder/chat"
        ]),
        Some("run-rb"),
    )
    .await;
    for segment in &filtered.segments {
        assert_eq!(segment.kind, SegmentKind::Grep, "{}", filtered.text);
        assert!(
            segment.match_count.is_some_and(|count| count > 0),
            "{}",
            filtered.text
        );
        assert!(segment.adjustments.is_empty(), "{}", filtered.text);
    }
    assert_eq!(
        filtered.segments[0].match_count,
        filtered.segments[1].match_count
    );
    assert!(
        filtered.text.contains("cairn://p/rb/1/1/builder/chat"),
        "{}",
        filtered.text
    );
    assert!(!filtered.text.contains("Adjusted:"), "{}", filtered.text);
    assert!(
        !filtered.text.contains("cairn://p/rb/1/1/builder/todos"),
        "{}",
        filtered.text
    );
}

#[tokio::test]
async fn read_batch_project_relative_targets_resolve_against_the_run_project() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;

    let envelope = read_batch_envelope_for_run(
        &orch,
        serde_json::json!(["cairn:@", "cairn:@/issues"]),
        Some("run-rb"),
    )
    .await;

    assert_eq!(envelope.segments.len(), 2, "{}", envelope.text);
    for segment in &envelope.segments {
        assert_eq!(segment.kind, SegmentKind::Resource, "{}", envelope.text);
    }
    // The collection is the run's project's: its seeded issue is listed.
    assert!(envelope.text.contains("First"), "{}", envelope.text);
    let envelope = read_batch_envelope_for_run(
        &orch,
        serde_json::json!([
            "cairn:@/1/changed?grep=change-72 glob=*.txt",
            "cairn:@/1/changed?grep=change-72&glob=*.txt",
            "cairn:@/issues?grep=First&output_mode=files_with_matches head_limit=1"
        ]),
        Some("run-rb"),
    )
    .await;
    assert!(!envelope.text.contains("[error]"), "{}", envelope.text);
    assert_eq!(
        envelope.segments[0].match_count,
        Some(1),
        "{}",
        envelope.text
    );
    assert_eq!(
        envelope.segments[0].match_count,
        envelope.segments[1].match_count
    );
    assert!(!envelope.segments[0].adjustments.is_empty());
    assert_eq!(
        envelope.segments[2].match_count,
        Some(1),
        "{}",
        envelope.text
    );
}

async fn seed_eras(orch: &Orchestrator, count: i64) {
    for seq in 1..=count {
        let sql = format!(
            "INSERT INTO thread_eras (
                 job_id, seq, start_block, end_block, started_at, ended_at, summary,
                 summary_status, summary_model, minted_generation, created_at
             ) VALUES ('job-rb', {seq}, {seq}, {seq}, 10, 20, 'Era summary {seq}.', 'fallback', NULL, 1, 30)"
        );
        orch.db
            .local
            .write(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    conn.execute(&sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }
}

/// A resource that pages its own records receives its `offset`/`limit`
/// rather than having them taken as a line window, and its page continues
/// in its own unit. Eras list newest first, so skipping one leaves 4 and 3.
#[tokio::test]
async fn read_batch_self_paging_resource_pages_and_continues_in_records() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    seed_eras(&orch, 5).await;

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/1/1/builder/eras?limit=2&offset=1"]),
    )
    .await;

    let seg = &envelope.segments[0];
    assert_eq!(seg.natural_unit, NaturalUnit::Record, "{}", envelope.text);
    assert!(
        envelope.text.contains("Era summary 4."),
        "{}",
        envelope.text
    );
    assert!(
        envelope.text.contains("Era summary 3."),
        "{}",
        envelope.text
    );
    assert!(
        !envelope.text.contains("Era summary 5."),
        "{}",
        envelope.text
    );
    assert!(
        envelope
            .text
            .contains("continue: cairn://p/RB/1/1/builder/eras?limit=2&offset=3]"),
        "{}",
        envelope.text
    );
}

#[tokio::test]
async fn grep_composes_with_a_self_paging_resources_offset() {
    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    seed_eras(&orch, 5).await;

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/1/1/builder/eras?offset=3&grep=Era summary"]),
    )
    .await;

    let seg = &envelope.segments[0];
    assert_eq!(seg.kind, SegmentKind::Grep, "{}", envelope.text);
    // Only the eras past the offset are searched.
    // Eras list newest first: past an offset of 3 only eras 2 and 1 remain.
    assert_eq!(seg.match_count, Some(2), "{}", envelope.text);
    assert!(
        envelope.text.contains("Era summary 1."),
        "{}",
        envelope.text
    );
}

#[tokio::test]
async fn grep_over_issues_greps_full_filtered_set() {
    // Under grep, `/issues` must render the entire filtered set rather than
    // the default 20-issue page, so matches in issues that would fall on a
    // later page are still found. The five `RareNeedle` issues are the
    // oldest (page 2+), so a paged render would miss them entirely.
    let orch = seeded_orch().await;
    seed_project(&orch).await;
    for number in 1..=25 {
        let title = if number <= 5 { "RareNeedle" } else { "Common" };
        let sql = format!(
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at) VALUES ('issue-rb-{number}', 'proj-rb', {number}, '{title}', 'active', 1, {number})"
        );
        orch.db
            .local
            .write(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    conn.execute(&sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/issues?status=active&grep=RareNeedle"]),
    )
    .await;

    let seg = &envelope.segments[0];
    assert_eq!(seg.kind, SegmentKind::Grep);
    assert_eq!(seg.match_count, Some(5), "{}", envelope.text);
}

/// A `cairn://` resource grep is where this defect bites hardest: a
/// materialized body cannot be re-queried with `output_mode=count`, so the
/// header count is the only number on offer and there is no second query to
/// check it against. With `-C=1` a match costs three rendered lines, so the
/// old line-counting window kept one match per three of the limit and
/// reported that fragment as the total.
///
/// The assertions are on the composed text, not just the metadata: a
/// truncated read and a complete one must be different documents to the
/// agent reading them.
#[tokio::test]
async fn grep_over_a_resource_body_marks_its_head_limit_window() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;
    exec(
        &orch,
        "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
         VALUES ('issue-rb-1', 'proj-rb', 1, 'First', 'active', 1, 1)",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
         VALUES ('exec-rb', 'recipe', 'issue-rb-1', 'proj-rb', 'running', 1, 1)",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch)
         VALUES ('job-rb', 'exec-rb', 'issue-rb-1', 'proj-rb', 'Planner', 'complete', 1, 1, 'planner', 'agent/planner')",
    )
    .await;
    // Eight matches, each padded so rendered lines and match count diverge:
    // with -C=1 the complete body runs 24 lines for 8 matches.
    exec(
        &orch,
        "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at)
         VALUES ('art-rb', 'job-rb', 'result', 1, '{\"content\":\"pad 1a\\nNEEDLE 1\\npad 1b\\npad 2a\\nNEEDLE 2\\npad 2b\\npad 3a\\nNEEDLE 3\\npad 3b\\npad 4a\\nNEEDLE 4\\npad 4b\\npad 5a\\nNEEDLE 5\\npad 5b\\npad 6a\\nNEEDLE 6\\npad 6b\\npad 7a\\nNEEDLE 7\\npad 7b\\npad 8a\\nNEEDLE 8\\npad 8b\"}', 1, 'result', 1, 1)",
    )
    .await;

    let capped = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/1/1/planner/result?grep=NEEDLE&-C=1&head_limit=3"]),
    )
    .await;
    let seg = &capped.segments[0];
    assert_eq!(seg.kind, SegmentKind::Grep);
    // The count answers "how many are there", not "how many did I print".
    assert_eq!(seg.match_count, Some(8), "{}", capped.text);
    assert_eq!(seg.grep_shown, Some(3), "{}", capped.text);
    assert!(seg.truncated, "{}", capped.text);
    // Three matches with their context, not three rendered lines.
    for index in 1..=3 {
        assert!(
            capped.text.contains(&format!("NEEDLE {index}")),
            "{}",
            capped.text
        );
    }
    assert!(!capped.text.contains("NEEDLE 4"), "{}", capped.text);
    // Visible at the surface it is read from: header and continue footer.
    assert!(
        capped
            .text
            .contains("[matches 1\u{2013}3 of 8 \u{2014} continue:"),
        "{}",
        capped.text
    );

    // The complete read of the same body is a different document.
    let complete = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/1/1/planner/result?grep=NEEDLE&-C=1"]),
    )
    .await;
    assert_eq!(complete.segments[0].match_count, Some(8));
    assert_eq!(complete.segments[0].grep_shown, None);
    assert!(complete.text.contains("NEEDLE 8"), "{}", complete.text);
}

#[tokio::test]
async fn grep_over_changed_composes_with_glob_pushdown() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/RB/1/changed?glob=change-7?.txt&grep=0"]),
    )
    .await;

    let seg = &envelope.segments[0];
    assert_eq!(seg.kind, SegmentKind::Grep);
    // glob pushdown keeps change-70..72 before grep; only change-70 matches `0`.
    assert_eq!(seg.match_count, Some(1), "{}", envelope.text);
    assert!(envelope.text.contains("change-70.txt"), "{}", envelope.text);
    assert!(
        !envelope.text.contains("change-00.txt"),
        "{}",
        envelope.text
    );
}

/// Run `git` in `repo` and return its trimmed stdout.
fn git(repo: &std::path::Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args([
            "-c",
            "user.name=fixture",
            "-c",
            "user.email=fixture@example.com",
        ])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

/// `job-rb`'s run (node `cairn://p/rb/1/1/builder`) over a repository whose
/// `base..tip` is core's wide diff fixture: 73 files, a binary at index 36,
/// and `wide-diff-last-needle` in the last. The range is recorded as execution
/// `exec-rb`'s archived history, so every node-range reader resolves it from
/// the repository's objects with no branch store.
async fn seed_wide_change(orch: &Orchestrator) {
    let repo = tempfile::tempdir().unwrap().keep();
    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("README.md"), "fixture\n").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "base"]);
    let base = git(&repo, &["rev-parse", "HEAD"]);
    cairn_core_base::diff::write_wide_diff_fixture(&repo);
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "tip"]);
    let tip = git(&repo, &["rev-parse", "HEAD"]);

    seed_home_run_at(orch, repo.to_str().unwrap()).await;
    exec(
        orch,
        format!(
            "INSERT INTO execution_history(execution_id, base_sha, tip_sha)
             VALUES ('exec-rb', '{base}', '{tip}')"
        ),
    )
    .await;
}

async fn seed_wide_pr_artifact(orch: &Orchestrator) {
    exec(
        orch,
        "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, is_local, opened_at, updated_at)
         VALUES ('mr-wide', 'job-rb', 'proj-rb', 'issue-rb-1', 'Wide PR', 'agent/builder', 'main', 'open', 1, 2, 2)",
    )
    .await;
    exec(
        orch,
        "INSERT INTO artifacts(id, job_id, artifact_type, data, output_name, created_at, updated_at)
         VALUES ('art-wide', 'job-rb', 'create-pr', '{\"title\":\"Wide PR\",\"body\":\"Description\"}', 'create-pr', 1, 1)",
    )
    .await;
}

fn fixture_paths(text: &str) -> std::collections::BTreeSet<String> {
    regex::Regex::new(r"change-\d\d\.txt")
        .unwrap()
        .find_iter(text)
        .map(|found| found.as_str().to_string())
        .collect()
}

/// The issue's `/changed` (bare and projected) and its change node's `/diff`
/// are one set of rows: every file of a change wider than a GitHub page, and
/// nothing from the per-write log.
#[tokio::test]
async fn changed_and_the_node_diff_list_the_same_files() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;
    seed_wide_pr_artifact(&orch).await;
    exec(
        &orch,
        "INSERT INTO file_changes(id, job_id, file_path, status, additions, deletions, created_at)
         VALUES ('fc-log', 'job-rb', 'only/in-the-write-log.rs', 'modified', 1, 0, 1)",
    )
    .await;

    let changed = read_batch_text(&orch, serde_json::json!(["cairn://p/rb/1/changed"])).await;
    assert!(
        changed.contains("The issue's net change at `cairn://p/rb/1/1/builder`"),
        "{changed}"
    );
    assert!(changed.contains("**73 files, +7101 -0**"), "{changed}");
    assert!(
        changed.contains("| change-36.txt | added | binary, 8 B |"),
        "{changed}"
    );
    assert!(!changed.contains("in-the-write-log"), "{changed}");

    let projected = read_batch_text(
        &orch,
        serde_json::json!(["cairn://p/rb/1/changed?output_mode=files_with_matches"]),
    )
    .await;
    let diff = read_batch_text(&orch, serde_json::json!(["cairn://p/rb/1/1/builder/diff"])).await;

    let expected: std::collections::BTreeSet<String> = (0..73)
        .map(|index| format!("change-{index:02}.txt"))
        .collect();
    assert_eq!(fixture_paths(&changed), expected, "{changed}");
    assert_eq!(fixture_paths(&projected), expected, "{projected}");
    assert_eq!(fixture_paths(&diff), expected, "{diff}");
    assert!(diff.contains("**73 files, +7101 -0**"), "{diff}");
    assert!(
        diff.contains("| change-36.txt | added | binary, 8 B |"),
        "{diff}"
    );
    let artifact = read_batch_text(
        &orch,
        serde_json::json!(["cairn://p/rb/1/1/builder/create-pr"]),
    )
    .await;
    assert!(
        artifact.contains("### Files (73 changed, +7101 -0"),
        "{artifact}"
    );
    assert_eq!(fixture_paths(&artifact), expected, "{artifact}");
}

/// The change node is the job presenting the latest merge request, resolved
/// through a legacy `pr` action run to its parent job, even when that job no
/// longer records a branch and a newer node has one: its archived range
/// resolves through its execution.
#[tokio::test]
async fn changed_follows_the_merge_request_to_its_presenting_job() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;
    exec(&orch, "UPDATE jobs SET branch = NULL WHERE id = 'job-rb'").await;
    exec(
        &orch,
        "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch)
         VALUES ('job-newer', 'exec-rb', 'issue-rb-1', 'proj-rb', 'Other', 'complete', 5, 5, 'other', 'agent/other')",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, parent_job_id, created_at)
         VALUES ('pr-run', 'exec-rb', 'pr', 'builtin:pr', 'issue-rb-1', 'proj-rb', 'complete', 'job-rb', 2)",
    )
    .await;
    exec(
        &orch,
        "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
         VALUES ('mr-rb', 'pr-run', 'proj-rb', 'issue-rb-1', 'PR', 'agent/other', 'main', 'open', 2, 2)",
    )
    .await;

    let changed = read_batch_text(&orch, serde_json::json!(["cairn://p/rb/1/changed"])).await;
    assert!(
        changed.contains("The issue's net change at `cairn://p/rb/1/1/builder`: head"),
        "{changed}"
    );
    assert!(changed.contains("**73 files"), "{changed}");
}

/// A grep over the whole patch searches every file's patch, past the binary
/// in the middle, and finds the line in the last file.
#[tokio::test]
async fn whole_patch_grep_finds_the_last_files_line() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;

    let envelope = read_batch_envelope(
        &orch,
        serde_json::json!(["cairn://p/rb/1/1/builder/diff?view=patch&grep=wide-diff-last-needle"]),
    )
    .await;
    assert_eq!(envelope.segments[0].kind, SegmentKind::Grep);
    assert_eq!(
        envelope.segments[0].match_count,
        Some(1),
        "{}",
        envelope.text
    );
    assert!(
        envelope.text.contains("+wide-diff-last-needle"),
        "{}",
        envelope.text
    );
}

/// A patch longer than one read is paged, and following each `continue:`
/// footer reaches the last file.
#[tokio::test]
async fn following_the_patch_continuation_reaches_the_last_file() {
    let orch = seeded_orch().await;
    seed_wide_change(&orch).await;
    seed_wide_pr_artifact(&orch).await;

    use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
    use cairn_common::read::{ReadBatchEnvelope, SegmentKind};
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_mcp::dispatch::dispatch_tool;

    let mut target = "cairn://p/rb/1/1/builder/create-pr?diff=full".to_string();
    for page in 1..100 {
        let mut payload = serde_json::json!({ "paths": [target], "include_bodies": true });
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        let request = McpCallbackRequest {
            tool: "read_batch".to_string(),
            payload,
            ..Default::default()
        };
        let content = dispatch_tool(&orch, &request).await.into_inner().content;
        let envelope: ReadBatchEnvelope =
            serde_json::from_str(&content).unwrap_or_else(|error| panic!("{error}: {content}"));
        let segment = &envelope.segments[0];
        let body = &envelope.bodies.as_ref().unwrap()[0];
        assert_ne!(segment.kind, SegmentKind::Error, "{target}: {body}");
        if body.contains("+wide-diff-last-needle") {
            assert!(page > 1, "the fixture patch must need more than one page");
            return;
        }
        target = segment
            .continuation
            .clone()
            .unwrap_or_else(|| panic!("page {page} has no continuation: {target}"));
    }
    panic!("the continuation never reached the last file");
}

#[tokio::test]
async fn grep_beside_offset_searches_the_window_and_an_unread_key_is_set_aside() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;
    exec(
        &orch,
        "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
         VALUES ('issue-rb-1', 'proj-rb', 1, 'First', 'active', 1, 1)",
    )
    .await;

    let text = read_batch_text(
        &orch,
        serde_json::json!(["cairn://p/RB/1?grep=First offset=0 limit=5"]),
    )
    .await;
    assert!(
        text.contains("Adjusted: `?offset` beside grep \u{2192} grep searched lines 1\u{2013}5")
            && text.contains("First")
            && !text.contains("does not combine"),
        "{text}"
    );

    // The issues collection does not read `bogus`: it reads the rest and
    // names the key it set aside, with the keys it does read.
    let text = read_batch_text(
        &orch,
        serde_json::json!(["cairn://p/RB/issues?bogus=1&status=active"]),
    )
    .await;
    assert!(
        text.contains("Adjusted: `?bogus` `bogus` \u{2192} ignored (this resource reads status")
            && text.contains("First")
            && !text.contains("[error]"),
        "{text}"
    );
}

/// Tenet 1517: a read at a renamed thread's former address is carried out at
/// the current one, under a header naming the current address, with one
/// Adjusted line naming both.
#[tokio::test]
async fn a_read_at_a_former_thread_address_is_read_at_the_current_one() {
    let orch = seeded_orch().await;
    seed_project(&orch).await;
    let thread = cairn_core::threads::crud::create(
        &orch.db.local,
        cairn_core::models::CreateThread {
            project_id: "proj-rb".into(),
            name: Some("alpha".into()),
            jurisdiction: Some("Alias fixture".into()),
            definition: None,
            model: None,
            parent_thread_id: None,
        },
    )
    .await
    .unwrap();
    cairn_core::threads::crud::update(
        &orch.db.local,
        cairn_core::models::UpdateThread {
            id: thread.id,
            name: Some("beta".into()),
            jurisdiction: None,
            definition: None,
            status: None,
            model: None,
        },
    )
    .await
    .unwrap();

    let text = read_batch_text(&orch, serde_json::json!(["cairn://p/rb/alpha"])).await;
    assert!(text.contains("=== cairn://p/rb/beta"), "{text}");
    assert!(
        text.contains("Adjusted: `target` `cairn://p/rb/alpha` \u{2192} `cairn://p/rb/beta`"),
        "{text}"
    );
    assert!(!text.contains("[error]"), "{text}");
}

#[tokio::test]
async fn a_legacy_web_search_teaches_the_new_address_and_keeps_its_redirect() {
    use cairn_core_base::storage::RowExt;
    use std::time::Duration;

    let orch = seeded_orch().await;
    seed_home_run(&orch).await;
    let db = &orch.db.local;
    let mut ready = false;
    // The first ranked read starts the asynchronous reservation in this fixture.
    for _ in 0..100 {
        read_batch_envelope_for_run(
            &orch,
            serde_json::json!(["cairn://search/web?q=rust"]),
            Some("run-rb"),
        )
        .await;
        ready = !db
            .query_all("SELECT id FROM search_reads LIMIT 1", (), |row| row.i64(0))
            .await
            .unwrap()
            .is_empty();
        if ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(ready, "the fixture did not reserve search IDs");

    let legacy = read_batch_envelope_for_run(
        &orch,
        serde_json::json!(["cairn://websearch?q=rust", "cairn://websearch"]),
        Some("run-rb"),
    )
    .await;
    for segment in &legacy.segments {
        let first = segment.adjustments.first().unwrap();
        assert!(first.starts_with("Adjusted:"));
        assert!(first.contains("cairn://search/web?q="));
    }
    assert_eq!(legacy.segments.len(), 2);
    assert!(legacy.text.contains("No web-search provider is configured"));
    assert!(legacy.text.contains("Web search needs q=QUERY"));

    let mut redirected = Vec::new();
    for _ in 0..100 {
        redirected = db
            .query_all(
                "SELECT web, COALESCE(web_refusal, '') FROM search_reads
                 WHERE run_id = 'run-rb' AND redirected_from = 'websearch' ORDER BY web",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        if redirected.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        redirected,
        [
            ("failed".to_string(), String::new()),
            ("unconfigured".to_string(), String::new())
        ]
    );
}
