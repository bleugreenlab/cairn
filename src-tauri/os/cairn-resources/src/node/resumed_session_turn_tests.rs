use super::*;
use cairn_common::query::QueryParam;

async fn seed_first_session(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','Project','proj','/nonexistent/repo',1,1);
             INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES('issue-1','p',7,'An issue',1,1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('exec-1','r','issue-1','p','complete',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, uri_segment,
                              status, current_session_id, created_at, updated_at)
               VALUES('job-1','exec-1','issue-1','p','builder','builder','complete','sess-a',1,1);
             INSERT INTO sessions(id, job_id, status, created_at, updated_at)
               VALUES('sess-a','job-1','active',1,1);
             INSERT INTO runs(id, project_id, job_id, session_id, status, run_seq, created_at, updated_at)
               VALUES('run-1','p','job-1','sess-a','exited',1,10,10);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES('a1','sess-a','run-1','job-1',1,'complete',10,10),
                     ('a2','sess-a','run-1','job-1',2,'complete',20,20);
             INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
               VALUES('e1','run-1','sess-a','a1',1,10,'user','{\"content\":\"morning task\"}',10),
                     ('e2','run-1','sess-a','a1',2,11,'assistant','{\"content\":\"morning plan\"}',11),
                     ('e3','run-1','sess-a','a2',3,20,'assistant','{\"content\":\"morning handoff\"}',20);",
    )
    .await
    .unwrap();
}

async fn resume_with_a_message(db: &LocalDb) {
    let call = serde_json::json!({
        "content": "afternoon fix",
        "toolUses": [{"id": "tu-b", "name": "mcp__cairn__run",
                      "input": {"commands": [{"command": "echo afternoon-tool"}]}}],
    });
    let result = serde_json::json!({"toolUseId": "tu-b", "content": "afternoon-output"});
    db.execute_script(
        "INSERT INTO sessions(id, job_id, status, parent_session_id, created_at, updated_at)
               VALUES('sess-b','job-1','active','sess-a',30,30);
             UPDATE sessions SET status='replaced', replaced_by_id='sess-b' WHERE id='sess-a';
             UPDATE jobs SET current_session_id='sess-b' WHERE id='job-1';
             INSERT INTO runs(id, project_id, job_id, session_id, status, run_seq, created_at, updated_at)
               VALUES('run-2','p','job-1','sess-b','exited',2,30,30);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                               started_after_job_complete, created_at, updated_at)
               VALUES('b1','sess-b','run-2','job-1',1,'complete','message',1,30,30),
                     ('b2','sess-b','run-2','job-1',2,'complete','message',1,40,40);",
    )
    .await
    .unwrap();
    for (id, turn, sequence, kind, data) in [
        (
            "e4",
            "b1",
            1,
            "user",
            serde_json::json!({"content": "review finding"}),
        ),
        ("e5", "b1", 2, "assistant", call),
        ("e6", "b1", 3, "tool_result", result),
        (
            "e7",
            "b2",
            4,
            "assistant",
            serde_json::json!({"content": "afternoon reply"}),
        ),
    ] {
        db.execute(
            "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
                 VALUES(?1,'run-2','sess-b',?2,?3,?4,?5,?6,?4)",
            cairn_db::turso::params![id, turn, sequence, 30 + sequence, kind, data.to_string()],
        )
        .await
        .unwrap();
    }
}

async fn turn(db: &LocalDb, number: i32) -> String {
    read_node_chat_turn(db, "proj", 7, 1, "builder", number)
        .await
        .unwrap_or_else(|error| panic!("turn {number}: {error}"))
}

fn printed_turns(text: &str) -> Vec<i32> {
    let marker = "## Turn ";
    let mut numbers: Vec<i32> = text
        .match_indices(marker)
        .filter_map(|(at, _)| {
            let digits: String = text[at + marker.len()..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            digits.parse().ok()
        })
        .collect();
    numbers.sort_unstable();
    numbers.dedup();
    numbers
}

#[tokio::test]
async fn a_resumed_session_continues_the_turn_numbers_and_every_printed_address_reads_back() {
    let db = cairn_core_base::storage::migrated_test_db("resumed-session-turns").await;
    seed_first_session(&db).await;
    let cited = turn(&db, 2).await;
    assert!(cited.contains("morning handoff"), "{cited}");

    resume_with_a_message(&db).await;
    assert_eq!(
        db.query_opt_i64(
            "SELECT MIN(sequence) FROM turns WHERE session_id='sess-b'",
            ()
        )
        .await
        .unwrap(),
        Some(1),
        "the resumed session's own sequence restarts"
    );

    let chat = read_node_chat(&db, "proj", 7, 1, "builder", &[])
        .await
        .unwrap();
    assert!(!chat.contains("Outside a turn"), "{chat}");
    assert_eq!(printed_turns(&chat), [1, 2, 3, 4], "{chat}");
    let expected = [
        (1, "morning plan"),
        (2, "morning handoff"),
        (3, "afternoon-tool"),
        (4, "afternoon reply"),
    ];
    for (number, text) in expected {
        let read = turn(&db, number).await;
        assert!(read.contains(text), "turn {number}: {read}");
    }
    assert_eq!(
        turn(&db, 2).await,
        cited,
        "an earlier citation reads the same turn"
    );
    assert!(read_node_chat_turn(&db, "proj", 7, 1, "builder", 5)
        .await
        .is_err());

    let page = read_node_chat(
        &db,
        "proj",
        7,
        1,
        "builder",
        &[
            QueryParam {
                key: "offset".into(),
                value: "2".into(),
            },
            QueryParam {
                key: "limit".into(),
                value: "2".into(),
            },
        ],
    )
    .await
    .unwrap();
    assert_eq!(printed_turns(&page), [3, 4], "{page}");

    let job = db
        .read(|conn| {
            Box::pin(async move {
                cairn_core::internal::execution::jobs::load_job_conn(conn, "job-1")
                    .await
                    .map(Option::unwrap)
            })
        })
        .await
        .unwrap();
    let seed = crate::compose_node_seed(&db, &job, "no-handoff", 100_000)
        .await
        .unwrap()
        .expect("the node has a transcript")
        .content;
    assert_eq!(printed_turns(&seed), [1, 2, 3, 4], "{seed}");
    assert!(
        seed.contains("Turn 3") && !seed.contains("Outside a turn"),
        "{seed}"
    );
}
