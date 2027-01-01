use serde_json::Value;

use super::*;
use crate::impact::tests::{commit, git, world, write, World};

const NODE: &str = "cairn://p/prj/3/1/builder/relevant";
const TASK: &str = "cairn://p/prj/3/1/builder/task/map/relevant";
const THREAD: &str = "cairn://p/prj/t/math/relevant";
const TENET: &str = "cairn://p/prj/tenets/3";

fn params(query: &str) -> Result<Asked, String> {
    parse(&cairn_common::query::parse_query_params(query).unwrap())
}

#[test]
fn parameters_narrow_or_name_what_is_accepted() {
    let asked = params("focus=slow%20sums&kinds=tenets,docs&files=./a.rs&limit=3").unwrap();
    assert_eq!(asked.focus, "slow sums");
    assert_eq!(asked.kinds, Some([Kind::Tenets, Kind::Docs].into()));
    assert_eq!((asked.files, asked.limit), (vec!["a.rs".into()], Some(3)));
    assert_eq!(params("").unwrap(), Asked::default());
    for (query, named) in [
        ("kinds=posts", "skills"),
        ("limit=0", "100"),
        ("profile=explore", "focus"),
    ] {
        assert!(params(query).unwrap_err().contains(named), "{query}");
    }
}

#[test]
fn unused_places_pass_between_files_and_the_rest() {
    let items = |kind: Kind, count: usize| {
        (0..count)
            .map(|i| super::super::item(kind, format!("{kind:?}{i}"), 1.0, Vec::new()))
            .collect::<Vec<_>>()
    };
    let split = |files, others| {
        let shared = shown(items(Kind::Files, files), items(Kind::Docs, others), 20);
        let files = shared
            .iter()
            .filter(|item| item.kind == Kind::Files)
            .count();
        (files, shared.len() - files)
    };
    assert_eq!(split(50, 50), (12, 8));
    assert_eq!(split(50, 2), (18, 2));
    assert_eq!(split(3, 50), (3, 17));
    assert_eq!(split(1, 1), (1, 1));
}

async fn situated() -> Option<World> {
    let bin = cairn_vcs::jj::testing::jj_bin()?;
    let world = world(&bin).await;
    git(world.repo.path(), &["branch", "agent/idle", "main"]);
    cairn_core_base::jj::import_git(&world.jj, &world.store).unwrap();
    let now = chrono::Utc::now().timestamp();
    world
        .orch
        .db
        .local
        .execute_script(format!(
            r#"INSERT INTO issues (id, project_id, number, title, description, status, created_at, updated_at)
                 VALUES ('i3', 'p', 3, 'Adding is slow', 'Look at `web/math.ts` first.', 'active', 1, 1);
               INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('e3', 'r', 'i3', 'p', 'running', 1, 1);
               INSERT INTO threads (id, project_id, name, created_at, updated_at) VALUES ('t', 'p', 'math', 1, 1);
               INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, branch, base_branch, uri_segment, parent_job_id, agent_config_id, thread_id, created_at, updated_at)
                 VALUES ('j3', 'e3', 'i3', 'p', 'Builder', 'running', 'agent/idle', 'main', 'builder', NULL, 'build', NULL, 1, 1),
                        ('j4', 'e3', 'i3', 'p', NULL, 'running', NULL, NULL, 'map', 'j3', 'explore', NULL, 1, 1),
                        ('jt', NULL, NULL, 'p', NULL, 'running', NULL, NULL, 'thread', NULL, 'thread', 't', 1, 1);
               UPDATE threads SET session_job_id = 'jt' WHERE id = 't';
               INSERT INTO sessions (id, job_id, created_at, updated_at)
                 VALUES ('s3', 'j3', 5, 5), ('s4', 'j4', 5, 5), ('st', 'jt', 5, 5);
               UPDATE jobs SET current_session_id = CASE id WHEN 'j3' THEN 's3' WHEN 'j4' THEN 's4' ELSE 'st' END
                 WHERE id IN ('j3', 'j4', 'jt');
               INSERT INTO runs (id, project_id, job_id, session_id, run_seq, status, created_at, updated_at)
                 VALUES ('r3', 'p', 'j3', 's3', 1, 'running', 5, 5), ('r4', 'p', 'j4', 's4', 1, 'running', 5, 5),
                        ('rt', 'p', 'jt', 'st', 1, 'running', 5, 5);
               INSERT INTO events (id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
                 VALUES ('e4', 'r4', 's4', 1, 6, 'user:launch', '{{"content":"Trace unrelatedGap and its callers."}}', 6),
                        ('et', 'rt', 'st', 1, 6, 'user', '{{"content":"Why is web/math.ts slow?"}}', 6);
               INSERT INTO job_file_activity (id, job_id, file_path, action, created_at)
                 VALUES ('1', 'j4', 'web/app.ts', 'read', {now});
               INSERT INTO tenets (id, project_id, number, proposing_thread_id, statement, rationale, status, verdict, origin, answered_at, proposer_principal_json, created_at, updated_at)
                 VALUES ('t3', 'p', 3, 't', 'Keep web/math.ts simple', 'adding must stay readable', 'approved', 'yes', 'standing', 2, '{{}}', 1, 1),
                        ('t4', 'p', 4, 't', 'Adding web/math.ts again', NULL, 'proposed', NULL, 'standing', NULL, '{{}}', 1, 1);"#
        ))
        .await
        .unwrap();
    Some(world)
}

fn uris(answer: &Value) -> Vec<&str> {
    assert_eq!(answer["state"], "ready", "{answer}");
    answer["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            assert!(!item["reasons"].as_array().unwrap().is_empty(), "{item}");
            item["uri"].as_str().unwrap()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn every_home_is_ranked_from_its_own_situation_without_parameters() {
    let Some(world) = situated().await else {
        return;
    };
    let node = world.json(NODE).await;
    let found = uris(&node);
    for uri in [
        "file:web/math.ts",
        "file:web/app.ts",
        "file:docs/math.md",
        "cairn://skills/math",
        TENET,
    ] {
        assert!(found.contains(&uri), "{uri}: {node}");
    }
    assert!(!found.contains(&"cairn://p/prj/3"), "its own issue: {node}");
    assert!(
        !found.contains(&"cairn://p/prj/tenets/4"),
        "unapproved: {node}"
    );
    let text = world.text(NODE).await;
    assert!(text.contains("Ranked from: the issue"), "{text}");
    assert!(text.contains("named in your current text"), "{text}");
    assert!(
        text.contains("read by `cairn://p/prj/3/1/builder/task/map`"),
        "{text}"
    );

    let task = world.json(TASK).await;
    assert_eq!(uris(&task)[0], "file:web/gap.ts", "{task}");
    assert!(
        !uris(&task).contains(&"file:web/app.ts"),
        "a task has read this itself: {task}"
    );
    assert_eq!(task["rankedFrom"][0], "your task prompt");

    let thread = world.json(THREAD).await;
    assert!(uris(&thread).contains(&"file:web/math.ts"), "{thread}");
    assert_eq!(thread["rankedFrom"][0], "the latest message");
    assert!(thread.get("activeOverlap").is_none());

    let changed = world.json("cairn://p/prj/1/1/builder/relevant").await;
    assert!(uris(&changed).contains(&"file:web/app.ts"), "{changed}");
    assert!(
        !uris(&changed).contains(&"file:web/math.ts"),
        "its own change is not news: {changed}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn what_was_opened_this_session_or_lost_approval_is_left_out() {
    let Some(world) = situated().await else {
        return;
    };
    let db = &world.orch.db.local;
    assert!(uris(&world.json(NODE).await).contains(&TENET));
    db.execute_script(
        r#"INSERT INTO job_file_activity (id, job_id, file_path, action, created_at)
             VALUES ('2', 'j3', 'web/math.ts', 'read', 9);
           INSERT INTO tool_calls (id, job_id, run_id, number, verb, payload_json, payload_bytes, status, items_json, received_ms, expires_ms)
             VALUES ('c1', 'j3', 'r3', 1, 'read', '{"paths":["cairn:@/tenets/3","file:docs/math.md"]}', 9, 'partial', '["succeeded","failed"]', 9000, 99999999999999);"#,
    )
    .await
    .unwrap();
    let after = world.json(NODE).await;
    let found = uris(&after);
    assert!(
        !found.contains(&TENET) && !found.contains(&"file:web/math.ts"),
        "{after}"
    );
    assert!(
        found.contains(&"file:docs/math.md"),
        "that read failed: {after}"
    );
    assert_eq!(after["alreadyOpened"], 2);

    db.execute_script("UPDATE sessions SET created_at = 50 WHERE id = 's3'")
        .await
        .unwrap();
    assert!(
        uris(&world.json(NODE).await).contains(&TENET),
        "a new session"
    );
    db.execute_script("UPDATE tenets SET status = 'superseded' WHERE id = 't3'")
        .await
        .unwrap();
    assert!(!uris(&world.json(NODE).await).contains(&TENET));
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_reader_can_steer_narrow_and_never_sees_denied_paths() {
    let Some(world) = situated().await else {
        return;
    };
    let steered = world.json(&format!("{NODE}?focus=unrelatedGap")).await;
    assert_eq!(uris(&steered)[0], "file:web/gap.ts", "{steered}");
    let tenets = world.json(&format!("{NODE}?kinds=tenets&limit=5")).await;
    assert_eq!(uris(&tenets), [TENET]);
    let symbols = format!("{NODE}?kinds=symbols&symbols=add");
    let named = world.json(&symbols).await;
    assert_eq!(uris(&named), Vec::<&str>::new(), "{named}");
    let listed = named["symbols"].to_string();
    assert!(listed.contains("/symbols/add"), "{named}");
    let text = world.text(&symbols).await;
    assert!(
        text.contains("/symbols/add") && !text.contains("Nothing else matched"),
        "{text}"
    );
    let denied = world.repo.path().join("web/app.ts");
    std::fs::write(
        world.home.path().join("settings.yaml"),
        format!("sandboxDenyRead:\n  - {}\n", denied.display()),
    )
    .unwrap();
    for home in [NODE, THREAD] {
        let text = world.text(home).await;
        assert!(!text.contains("web/app.ts"), "{home}: {text}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn files_opened_after_an_answer_rank_in_later_ones() {
    let Some(world) = situated().await else {
        return;
    };
    let mut request = McpCallbackRequest {
        cwd: world.repo.path().to_string_lossy().into_owned(),
        run_id: Some("r3".into()),
        callback_id: Some("ask".into()),
        tool: "read".into(),
        ..Default::default()
    };
    let uri = "cairn:~/relevant?kinds=files&limit=2";
    let first = crate::read_cairn_resource(&world.orch, &request, uri).await;
    assert!(!first.contains("web/gap.ts"), "{first}");
    request.callback_id = Some("follow-up".into());
    impact::observe_gap_read(&world.orch, &request, "p", "web/gap.ts").await;
    let later = world.text(&format!("{NODE}?kinds=files")).await;
    assert!(later.contains("follow-up read with"), "{later}");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_file_the_answer_left_out_can_still_be_learned() {
    let Some(world) = situated().await else {
        return;
    };
    for name in ["one", "two", "three"] {
        write(
            world.repo.path(),
            &format!("web/{name}.ts"),
            &format!("export const {name} = \"adding is slow\";\n"),
        );
    }
    commit(world.repo.path(), "more files");
    cairn_core_base::jj::import_git(&world.jj, &world.store).unwrap();
    let wide = world.json(&format!("{NODE}?kinds=files")).await;
    let ranked = uris(&wide);
    assert!(ranked.len() > 4, "{wide}");
    let fourth = ranked[3].strip_prefix("file:").unwrap();
    let mut request = McpCallbackRequest {
        cwd: world.repo.path().to_string_lossy().into_owned(),
        run_id: Some("r3".into()),
        callback_id: Some("ask".into()),
        tool: "read".into(),
        ..Default::default()
    };
    let uri = "cairn:~/relevant?limit=5";
    let answer = crate::read_cairn_resource(&world.orch, &request, uri).await;
    assert!(
        answer.contains(ranked[2]) && !answer.contains(ranked[3]),
        "{answer}"
    );
    request.callback_id = Some("follow-up".into());
    impact::observe_gap_read(&world.orch, &request, "p", fourth).await;
    let later = world.text(&format!("{NODE}?kinds=files")).await;
    assert!(later.contains("follow-up read with"), "{later}");
}
