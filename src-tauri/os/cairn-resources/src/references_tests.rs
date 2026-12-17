use super::*;

use crate::test_support::test_orchestrator;

const NODE: &str = "cairn://p/proj/2/1/builder";
const TURN: &str = "cairn://p/proj/2/1/builder/chat/turn/1";

fn event_data(event_type: &str, content: &str) -> String {
    serde_json::json!({"eventType": event_type, "isError": false, "content": content}).to_string()
}

/// Issue `proj-2` ("Child"), execution 1 with its `builder` job and one
/// session, a thread `execution`, and one stored turn per `turns` entry, each a
/// list of `(event_type, content)`.
async fn fixture(name: &str, turns: &[&[(&str, &str)]]) -> Orchestrator {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','proj','/tmp',1,1);
         INSERT INTO issues(id,project_id,number,title,status,progress,attention,description,created_at,updated_at)
           VALUES('issue-1','p',2,'Child','active','active','none','## Why

Because the lease drifts. And more.',1,50);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('exec-1','r','issue-1','p','running',1,1);
         INSERT INTO jobs(id,project_id,issue_id,execution_id,uri_segment,status,created_at,updated_at)
           VALUES('child-job','p','issue-1','exec-1','builder','running',1,60);
         INSERT INTO sessions(id,job_id,status,created_at,updated_at) VALUES('sess','child-job','active',1,1);
         INSERT INTO runs(id,project_id,job_id,issue_id,session_id,created_at,updated_at) VALUES('run-1','p','child-job','issue-1','sess',1,1);
         INSERT INTO comments(id,issue_id,content,source,created_at,seq) VALUES('c-1','issue-1','Looks right to me.','agent',70,1);
         INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread-1','p','execution',1,80);
         UPDATE threads SET jurisdiction='Where work physically runs.' WHERE id='thread-1';",
    )
    .await
    .unwrap();
    for (index, events) in turns.iter().enumerate() {
        let sequence = index as i64 + 1;
        let turn_id = format!("turn-{sequence}");
        let at = 100 * sequence;
        db.execute(
            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,created_at,updated_at)
             VALUES(?1,'sess','run-1','child-job',?2,'completed',?3,?3)",
            params![turn_id.as_str(), sequence, at],
        )
        .await
        .unwrap();
        for (offset, (event_type, content)) in events.iter().enumerate() {
            db.execute(
                "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,turn_id,created_at)
                 VALUES(?1,'run-1','sess',?2,?3,?4,?5,?6,?3)",
                params![
                    format!("{turn_id}-{offset}"),
                    sequence * 100 + offset as i64,
                    at + offset as i64,
                    *event_type,
                    event_data(event_type, content),
                    turn_id.as_str()
                ],
            )
            .await
            .unwrap();
        }
    }
    test_orchestrator(db)
}

fn quotation(entry: &ReferenceEntry) -> (&str, &str, Option<i64>, &str, bool) {
    match entry {
        ReferenceEntry::Quotation {
            resource,
            author,
            at,
            text,
            elided,
            ..
        } => (resource, author, *at, text, *elided),
        other => panic!("expected a quotation, got {other:?}"),
    }
}

/// A project-wide notice recorded as a turn's input reads as Cairn's, or its
/// writer's, in a rebuilt transcript, never as the operator's. So does a line
/// a retired camp delivered.
#[test]
fn a_project_notice_in_a_transcript_is_never_the_operator_s() {
    let line = cairn_attention::message_render::render_project_line(
        "cairn",
        "rebuild",
        None,
        "Cairn was rebuilt.",
        "cairn://p/cairn/events/7",
    );
    let body = super::strip_turn_machinery(&format!("[Wed 02:17 PST \u{2014} resumed] {line}"));
    assert_eq!(body, line);
    assert_eq!(
        super::attribute_user_input(&body),
        ("Cairn (a project-wide notice)".to_string(), line)
    );
    let broadcast = cairn_attention::message_render::render_project_line(
        "cairn",
        "broadcast",
        Some("cairn://p/cairn/harness"),
        "Main is red.",
        "cairn://p/cairn/events/8",
    );
    assert_eq!(
        super::attribute_user_input(&broadcast).0,
        "cairn/harness (a project-wide notice)"
    );
    let retired = "From camp base: Cairn was rebuilt. \u{2014} cairn://p/cairn/events/6";
    assert_eq!(
        super::attribute_user_input(retired).0,
        "Cairn (a project-wide notice)"
    );
}

#[tokio::test]
async fn a_chat_turn_quotes_the_operator_without_the_resume_machinery() {
    let orch = fixture(
        "references-turn.db",
        &[&[
            (
                "user",
                "[Fri 09:12 PST — resumed]\n\n<system-reminder>noise</system-reminder>\nShip the lease change.\n\nThen look at the panel.",
            ),
            ("assistant", "On it."),
        ]],
    )
    .await;
    let entry = resolve_reference(&orch, TURN).await.unwrap();
    assert_eq!(
        quotation(&entry),
        (
            "node-chat-turn",
            "the operator",
            Some(100),
            "Ship the lease change.\n\nThen look at the panel.",
            false
        )
    );
}

#[tokio::test]
async fn a_delivered_message_is_attributed_to_its_sender_and_a_launch_to_the_agent() {
    let orch = fixture(
        "references-turn-authors.db",
        &[
            &[(
                "user",
                "[Direct message from cairn://p/proj/execution] Take the lane.\nTo reply, use the message tool with to: \"cairn://p/proj/execution/messages\"",
            )],
            &[
                ("user:launch", "Composed from the issue, typed by nobody."),
                ("assistant", "Reading the issue first."),
            ],
        ],
    )
    .await;
    let first = resolve_reference(&orch, TURN).await.unwrap();
    let (_, author, _, text, _) = quotation(&first);
    assert_eq!(
        (author, text),
        ("cairn://p/proj/execution", "Take the lane.")
    );

    let second = resolve_reference(&orch, &format!("{NODE}/chat/turn/2"))
        .await
        .unwrap();
    let (_, author, _, text, _) = quotation(&second);
    assert_eq!((author, text), (NODE, "Reading the issue first."));
}

#[tokio::test]
async fn a_long_turn_is_elided_and_its_own_references_are_not_expanded() {
    let long = format!(
        "{} see cairn://p/proj/2\n\n## References\n\n- [issue](cairn://p/proj/2): pasted",
        "word ".repeat(200)
    );
    let orch = fixture("references-turn-long.db", &[&[("user", long.as_str())]]).await;
    let text = format!("Quoting {TURN} here.");
    let references = agent_references(&orch, &text).await;
    assert_eq!(references.entries.len(), 1, "{references:?}");
    let (_, _, _, quoted, elided) = quotation(&references.entries[0]);
    assert!(elided);
    assert!(!quoted.contains("## References"), "{quoted}");
    let block = references_block(&orch, &text).await.unwrap();
    assert!(
        block.contains(&format!("(elided; read {TURN} for the rest)")),
        "{block}"
    );
    assert!(
        block.matches("\n- [").count() == 1 && !block.contains("(cairn://p/proj/2)"),
        "a URI inside a quotation is not itself expanded: {block}"
    );
}

#[tokio::test]
async fn previews_name_the_issue_node_thread_and_comment_and_leave_files_out() {
    let orch = fixture("references-previews.db", &[]).await;
    let text = format!(
        "cairn://p/proj/2, {NODE}, file:src/lib.rs:12, cairn://p/proj/execution, \
         cairn://p/proj/2/comments/1 and cairn://p/proj/2 again."
    );
    let references = agent_references(&orch, &text).await;
    assert_eq!(
        references.entries,
        vec![
            ReferenceEntry::Preview {
                uri: "cairn://p/proj/2".into(),
                resource: "issue".into(),
                title: "Child".into(),
                status: Some("active".into()),
                line: Some("Because the lease drifts. And more.".into()),
                at: Some(50),
            },
            ReferenceEntry::Preview {
                uri: NODE.into(),
                resource: "node".into(),
                title: "Child".into(),
                status: Some("running".into()),
                line: None,
                at: Some(60),
            },
            ReferenceEntry::Preview {
                uri: "cairn://p/proj/execution".into(),
                resource: "thread".into(),
                title: "proj/execution".into(),
                status: Some("active".into()),
                line: Some("Where work physically runs.".into()),
                at: Some(80),
            },
            ReferenceEntry::Quotation {
                uri: "cairn://p/proj/2/comments/1".into(),
                resource: "issue-comment".into(),
                author: "an agent".into(),
                at: Some(70),
                text: "Looks right to me.".into(),
                elided: false,
            },
        ]
    );
    assert_eq!(references.more, 0);

    // The agent reads each preview as one line, and the quotation verbatim.
    let block = references_block(&orch, &text).await.unwrap();
    assert_eq!(
        block,
        format!(
            "## References\n\n\
             - [Issue details](cairn://p/proj/2): Child · active\n\
             - [Node summary](cairn://p/proj/2/1/builder): Child · running\n\
             - [Thread](cairn://p/proj/execution): proj/execution · active\n\
             - [Issue comment](cairn://p/proj/2/comments/1): quoted from an agent, {}\n\
             \x20 > Looks right to me.",
            cairn_core::internal::clock::stamp(70).unwrap()
        )
    );

    // A hover card still names a file's path and range.
    assert_eq!(
        resolve_reference(&orch, "file:src/lib.rs:12").await,
        Some(ReferenceEntry::File {
            uri: "file:src/lib.rs:12".into(),
            path: "src/lib.rs".into(),
            lines: Some("line 12".into()),
        })
    );
}

/// A check observation stores `ran_at` in epoch milliseconds, the way the
/// production writer stamps it, while a preview's `at` is epoch seconds. An
/// observation written through the cache's own path must preview at the time it
/// ran, not some fifty-eight thousand years later.
#[tokio::test]
async fn a_check_observation_previews_at_the_second_it_ran() {
    let orch = fixture("references-check.db", &[]).await;
    let mut observation = cairn_core::internal::execution::cache::testing::observation(
        "obs-preview",
        "commit-1",
        "env-a",
    );
    observation.project_id = "p".into();
    observation.ran_at = chrono::Utc::now().timestamp_millis();
    let ran_at_seconds = observation.ran_at / 1_000;
    let uri = format!(
        "cairn://p/proj/check-observations/{}",
        observation.public_handle
    );
    cairn_core::internal::execution::cache::record_fresh_check_observation(
        orch.db.local.clone(),
        observation,
    )
    .unwrap();

    let Some(ReferenceEntry::Preview { title, at, .. }) = resolve_reference(&orch, &uri).await
    else {
        panic!("{uri} resolves to a preview");
    };
    assert_eq!(title, "rust");
    let at = at.expect("a check observation states when it ran");
    assert!(
        (at - ran_at_seconds).abs() <= 2,
        "previewed at {at}, but the observation ran at {ran_at_seconds} (epoch seconds)"
    );
}

#[tokio::test]
async fn an_unresolvable_uri_gets_no_entry_and_the_cap_counts_the_rest() {
    let orch = fixture("references-caps.db", &[]).await;
    assert!(
        resolve_reference(&orch, "cairn://p/proj/99")
            .await
            .is_none(),
        "a missing issue resolves to nothing"
    );
    assert!(resolve_reference(&orch, "cairn://p/proj/2/1/nobody")
        .await
        .is_none());
    assert!(references_block(&orch, "cairn://p/proj/99 only")
        .await
        .is_none());

    for number in 10..21 {
        orch.db
            .local
            .execute(
                "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
                 VALUES(?1,'p',?2,'Sibling','active','active','none',1,1)",
                params![format!("issue-{number}"), number],
            )
            .await
            .unwrap();
    }
    let issues: Vec<String> = (10..21).map(|n| format!("cairn://p/proj/{n}")).collect();
    let text = format!("cairn://p/proj/99 file:src/a.rs {}", issues.join(" "));
    let references = agent_references(&orch, &text).await;
    assert_eq!(references.entries.len(), MAX_REFERENCE_ENTRIES);
    assert_eq!(references.entries[0].uri(), "cairn://p/proj/10");
    assert_eq!(references.more, 11 - MAX_REFERENCE_ENTRIES);
    let block = references_block(&orch, &text).await.unwrap();
    assert!(
        block.ends_with("- and 3 more references not shown"),
        "{block}"
    );
}

fn push(key: &str, content_ref: &str) -> cairn_core::internal::orchestrator::attention_push::Push {
    cairn_core::internal::orchestrator::attention_push::Push {
        id: "push".into(),
        recipient: "watcher".into(),
        content_ref: content_ref.into(),
        wake: cairn_core::internal::orchestrator::attention_push::Wake::Passive,
        boundary: cairn_core::internal::orchestrator::attention_push::Boundary::Event,
        key: key.into(),
        created_at: 1,
        delivered_event_id: None,
        generation: 1,
    }
}

async fn artifact(orch: &Orchestrator, name: &str, version: i64, data: &str, at: i64) {
    orch.db
        .local
        .execute(
            "INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,created_at,updated_at)
             VALUES(?1,'child-job',?2,?3,?4,?2,?5,?5)",
            params![format!("{name}-v{version}"), name, data, version, at],
        )
        .await
        .unwrap();
}

#[test]
fn the_prose_line_passes_over_headings_rules_and_fenced_code() {
    let board = "# Test cull mission\n\n## Mission\n\n---\n```text\nnot prose\n```\n\n- Apply the plan fully.\n- Then report.";
    assert_eq!(
        first_prose_line(board).as_deref(),
        Some("Apply the plan fully.")
    );
    assert_eq!(
        first_prose_line("~~~\n# inside a fence\n~~~\n> 1. [x] Quoted step").as_deref(),
        Some("Quoted step")
    );
    assert_eq!(
        first_prose_line("* * *\n***Bold*** start").as_deref(),
        Some("***Bold*** start")
    );
    assert_eq!(
        first_prose_line("1.5 GB freed").as_deref(),
        Some("1.5 GB freed")
    );
    assert_eq!(first_prose_line(""), None);
    assert_eq!(first_prose_line("## Only\n\n```\ncode\n```\n- \n>"), None);
}

/// A board or plan with no `summary` is described by its body's opening prose
/// and dated by when its newest version was last written, in epoch seconds.
#[tokio::test]
async fn a_body_only_artifact_previews_its_opening_prose_and_last_write() {
    let orch = fixture("references-board.db", &[]).await;
    artifact(
        &orch,
        "board",
        1,
        r###"{"title":"Test cull mission","content":"## Mission\n\n- Apply the plan fully.\n\nMore."}"###,
        40,
    )
    .await;
    orch.db
        .local
        .execute(
            "UPDATE artifacts SET updated_at=45, confirmed=1 WHERE id='board-v1'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        resolve_reference(&orch, &format!("{NODE}/board")).await,
        Some(ReferenceEntry::Preview {
            uri: format!("{NODE}/board"),
            resource: "node-artifact".into(),
            title: "Test cull mission".into(),
            status: None,
            line: Some("Apply the plan fully.".into()),
            at: Some(45),
        })
    );
}

/// An artifact written without a `title` (a task's `return`) still previews,
/// named by its address's label and described by its opening prose.
#[tokio::test]
async fn an_untitled_artifact_previews_under_its_label() {
    let orch = fixture("references-untitled.db", &[]).await;
    artifact(
        &orch,
        "return",
        1,
        r#"{"content":"Found the cause.\n\nDetails."}"#,
        40,
    )
    .await;
    let uri = format!("{NODE}/return");
    let label = parse_uri(&uri).unwrap().label(&LabelContext::default());
    let Some(ReferenceEntry::Preview {
        title, line, at, ..
    }) = resolve_reference(&orch, &uri).await
    else {
        panic!("an untitled artifact previews");
    };
    assert_eq!(
        (title, line.as_deref(), at),
        (label, Some("Found the cause."), Some(40))
    );
}

/// A messages channel previews as whoever owns it, under its own address: a
/// thread's inbox as the thread, an issue's channel as the issue.
#[tokio::test]
async fn a_messages_channel_previews_as_its_owner() {
    let orch = fixture("references-channels.db", &[]).await;
    let thread = "cairn://p/proj/execution/messages";
    let Some(ReferenceEntry::Preview {
        uri,
        title,
        status,
        line,
        at,
        ..
    }) = resolve_reference(&orch, thread).await
    else {
        panic!("a thread's messages channel previews");
    };
    assert_eq!(
        (
            uri.as_str(),
            title.as_str(),
            status.as_deref(),
            line.as_deref(),
            at
        ),
        (
            thread,
            "proj/execution",
            Some("active"),
            Some("Where work physically runs."),
            Some(80)
        )
    );

    let issue = "cairn://p/proj/2/messages";
    let Some(ReferenceEntry::Preview {
        uri, title, status, ..
    }) = resolve_reference(&orch, issue).await
    else {
        panic!("an issue's messages channel previews");
    };
    assert_eq!(
        (uri.as_str(), title.as_str(), status.as_deref()),
        (issue, "Child", Some("active"))
    );

    let Some(ReferenceEntry::Preview { title, .. }) =
        resolve_reference(&orch, &format!("{NODE}/messages")).await
    else {
        panic!("a node's messages channel previews");
    };
    assert_eq!(title, "Child");
}

/// A review push's line is the resolver's artifact preview: the newest version
/// of the named artifact, the `/artifact` alias read as the PR rather than the
/// newest artifact of any name, its summary when it has one, and otherwise the
/// body's opening line and nothing after it. A gated version's review line
/// rides beneath the title, resolved at delivery, so a wake that lands after
/// the version was deferred says it was already handled.
#[tokio::test]
async fn a_review_push_names_the_artifact_title_and_one_line_not_its_body() {
    use cairn_core::internal::orchestrator::attention_delivery::render_push_resolved;
    let orch = fixture("references-review.db", &[]).await;
    artifact(
        &orch,
        "create-pr",
        1,
        r#"{"title":"Rebase onto main (draft)","body":"BODY sentinel"}"#,
        10,
    )
    .await;
    artifact(
        &orch,
        "create-pr",
        2,
        r###"{"title":"Rebase onto main","body":"## Summary\n\nRebases cleanly.\n\nBODY sentinel"}"###,
        20,
    )
    .await;
    artifact(
        &orch,
        "plan",
        1,
        r#"{"title":"Plan the rebase","summary":"Reorders the tests,\nthen rebases.","content":"BODY sentinel"}"#,
        30,
    )
    .await;
    let header = |uri: &str| format!("Attention update (passive): {uri}");

    let plan = format!("{NODE}/plan");
    assert_eq!(
        render_push_resolved(&orch, &push(&format!("review:{plan}"), &plan)).await,
        format!(
            "{}\n\nWork product ready for review: Plan the rebase\n\
             Review: awaiting the operator (v1, published {})\n\
             Reorders the tests, then rebases.\n\
             Read {plan} for the current content.",
            header(&plan),
            cairn_core::internal::clock::stamp(30).unwrap()
        )
    );
    orch.db
        .local
        .execute(
            "INSERT INTO ask_conditions
               (id, ask_kind, ask_id, job_id, issue_id, effect, until_json, created_by, created_at)
             VALUES ('d', 'artifact', 'plan-v1', 'child-job', 'issue-1', 'resurface',
                     '[{\"fact\":\"issue_resolution\",\"issue\":\"cairn://p/proj/9\",\"resolution\":\"merged\"}]',
                     'cairn://p/proj/coordinator', 35)",
            (),
        )
        .await
        .unwrap();
    let late = render_push_resolved(&orch, &push(&format!("review:{plan}"), &plan)).await;
    assert!(
        late.contains("\nReview: deferred by cairn://p/proj/coordinator until ")
            && late.contains("; v1). Already handled: no verdict is owed until then.\n"),
        "{late}"
    );
    for uri in [format!("{NODE}/create-pr"), format!("{NODE}/artifact")] {
        let rendered = render_push_resolved(&orch, &push(&format!("review:{uri}"), &uri)).await;
        assert_eq!(
            rendered,
            format!(
                "{}\n\nWork product ready for review: Rebase onto main\n\
                 Rebases cleanly.\n\
                 Read {uri} for the current content.",
                header(&uri)
            )
        );
    }
}

/// The acceptance shape: a direct message that cites a chat turn, an issue and
/// a file reaches its recipient as the header, the content, and the reply
/// hint, then the block quoting the turn with its author and time and naming
/// the issue in one line, with nothing pasted by the sender and no file entry.
#[tokio::test]
async fn a_direct_message_citing_a_turn_delivers_the_quoted_words_after_the_reply_hint() {
    use cairn_core::internal::orchestrator::attention_delivery::render_push_resolved;
    let orch = fixture(
        "references-direct.db",
        &[&[(
            "user",
            "[Fri 09:12 PST — resumed]\n\nHold the lease change until Monday.",
        )]],
    )
    .await;
    orch.db
        .local
        .execute(
            "INSERT INTO messages(id,channel_type,channel_id,sender_run_id,sender_name,content,created_at)
             VALUES('m-1','direct',NULL,NULL,'cairn://p/proj/execution',?1,5)",
            params![format!(
                "The operator ruled in {TURN} on cairn://p/proj/2; see file:src/lib.rs:12."
            )],
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at)
             VALUES('m-1',0,'watcher','run-1',5)",
            (),
        )
        .await
        .unwrap();

    let rendered = render_push_resolved(&orch, &push("direct:m-1", NODE)).await;

    let reply = "(Reply with write {target:\"cairn://p/proj/execution/messages\", mode:\"append\", payload:{content}}.)";
    let stamp = cairn_core::internal::clock::stamp(100).unwrap();
    let expected_tail = format!(
        "[Direct message from cairn://p/proj/execution] The operator ruled in {TURN} on cairn://p/proj/2; see file:src/lib.rs:12.\n\
         {reply}\n\n\
         ## References\n\n\
         - [Transcript turn]({TURN}): quoted from the operator, {stamp}\n\
         \x20 > Hold the lease change until Monday.\n\
         - [Issue details](cairn://p/proj/2): Child · active"
    );
    assert!(rendered.ends_with(&expected_tail), "{rendered}");
}
