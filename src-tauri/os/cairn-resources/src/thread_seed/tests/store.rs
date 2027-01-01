use super::{thread_fixture, NOW, THREAD_JOB};
use crate::thread_seed::compose::compose_thread_seed;
use crate::thread_seed::store::render_thread_store_census;

#[test]
fn store_census_bounds_and_flattens_hostile_table_names() {
    let mut tables = (0..20)
        .map(|index| (format!("table-{index}-{}", "x".repeat(100)), index))
        .collect::<Vec<_>>();
    tables[0].0 = "hostile\nname\rwith\tcontrols".to_string();
    let rendered = render_thread_store_census(
        &cairn_core_base::threads::db_store::ThreadCensus {
            tables,
            last_write: None,
        },
        NOW,
    );
    assert_eq!(rendered.trim().lines().count(), 1);
    assert!(
        rendered.len() < 700,
        "bounded census was {} bytes",
        rendered.len()
    );
}

#[tokio::test]
async fn the_seed_lists_led_roadmaps_and_own_open_slices_only() {
    let fixture = thread_fixture("seed-roadmaps.db").await;
    let (db, thread) = (&fixture.db, &fixture.thread_id);
    assert_eq!(crate::roadmaps::seed_section(db, thread).await, "");
    db.execute_script(format!(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('other-{thread}','p','other','active','none',1,1);
             INSERT INTO roadmaps(id, project_id, slug, title, goal, lead_thread_id, status, created_at, updated_at)
               VALUES ('r-led','p','led','Led one','g','{thread}','active',1,1),
                      ('r-owned','p','owned','Owned one','g','other-{thread}','active',1,1),
                      ('r-blocked','p','blocked','Blocked one','g','other-{thread}','active',1,1),
                      ('r-paused','p','paused','Paused one','g','{thread}','paused',1,1);
             INSERT INTO roadmap_slices(id, roadmap_id, slug, title, owner_thread_id, seq, ready_since, created_at, updated_at)
               VALUES ('s-ready','r-owned','ready','Ready slice','{thread}',1,1,1,1),
                      ('s-running','r-owned','running','Running slice','{thread}',2,NULL,1,1),
                      ('s-first','r-blocked','first','First','other-{thread}',1,1,1,1),
                      ('s-second','r-blocked','second','Second','{thread}',2,NULL,1,1);
             INSERT INTO roadmap_slice_issues(slice_id, issue_id, attached_at) VALUES ('s-running','i-open',1);
             INSERT INTO roadmap_slice_dependencies(slice_id, depends_on_slice_id) VALUES ('s-second','s-first');"
    ))
    .await
    .unwrap();
    let seed = compose_thread_seed(db, "job-thread", 100).await.unwrap();
    let section = seed
        .content
        .split_once("## Roadmaps\n")
        .unwrap_or_else(|| panic!("{}", seed.content))
        .1
        .split("\n## ")
        .next()
        .unwrap();
    assert!(
        section.contains("[Led one](cairn://p/prj/roadmaps/led), which you lead"),
        "{section}"
    );
    assert!(section.contains("yours, ready since "), "{section}");
    assert!(
        section.contains("yours, in progress: Running slice (`running`)"),
        "{section}"
    );
    for absent in ["Blocked one", "Paused one"] {
        assert!(!section.contains(absent), "{section}");
    }
}

#[tokio::test]
async fn thread_seed_discovers_current_tools_without_bodies_or_parameter_defaults() {
    use cairn_db::scoped_tools::{self, ToolOwner};

    let db = thread_fixture("thread-seed-tools.db").await;
    let owner = ToolOwner::Thread(db.thread_id.clone());
    let empty = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    assert!(!empty.content.contains("## Scoped tools"));

    scoped_tools::create(
        &db,
        &owner,
        "summarize",
        serde_json::json!({
            "description": "Summarize\nthe input",
            "command": "hidden-command-body",
            "params": {"text": {"type": "string", "default": "hidden-param-default"}},
            "defaults": {"executor": {"os": "linux"}}
        }),
    )
    .await
    .unwrap();
    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    assert!(seed.content.contains("## Scoped tools"));
    assert!(seed
        .content
        .contains("- summarize(text): Summarize the input; executor: {\"os\":\"linux\"}"));
    assert!(!seed.content.contains("hidden-command-body"));
    assert!(!seed.content.contains("hidden-param-default"));
}

#[tokio::test]
async fn the_seed_lists_the_threads_open_questions_by_uri_and_age_newest_first() {
    let db = thread_fixture("thread-seed-open-questions.db").await;
    db.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-pr','p',4382,'A PR','active','none',1,1);
             INSERT INTO prompts(id, run_id, job_id, questions, created_at, background, uri_segment)
               VALUES ('pq-1','run-1','job-thread','[{\"question\":\"Merge #4382 now?\\nIt is green.\"}]',100,1,'q-1');
             INSERT INTO prompts(id, run_id, job_id, questions, created_at, background, uri_segment, response, answered_at)
               VALUES ('pq-2','run-1','job-thread','[{\"question\":\"Already answered?\"}]',200,1,'q-2','[]',300);
             INSERT INTO prompts(id, run_id, job_id, questions, created_at, background, uri_segment)
               VALUES ('pq-3','run-1','job-thread','[{\"question\":\"Which curve?\"}]',400,1,'q-3');
             INSERT INTO ask_conditions(id, ask_kind, ask_id, job_id, effect, until_json, created_at)
               VALUES ('c-1','question','pq-1','job-thread','moot','[{\"fact\":\"issue_resolution\",\"issue\":\"cairn://p/prj/4382\",\"resolution\":\"merged\"}]',100);",
    )
    .await
    .unwrap();

    let seed = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    let block = seed
        .content
        .split("## Questions awaiting the operator\n\n")
        .nth(1)
        .and_then(|rest| rest.split("\n\n").next())
        .unwrap_or_else(|| panic!("an open-questions block: {}", seed.content));
    let lines: Vec<&str> = block.lines().collect();
    assert_eq!(lines.len(), 2, "{block}");
    assert!(!block.contains("Already answered"), "{block}");

    db.execute_script(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-2','job-thread','claude','open',2,500,500);
             UPDATE sessions SET status = 'closed' WHERE id = 'sess-1';
             UPDATE jobs SET current_session_id = 'sess-2' WHERE id = 'job-thread';
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
               VALUES ('run-2','job-thread','i-thread','running',500,500);",
    )
    .await
    .unwrap();
    let rebuilt = compose_thread_seed(&db, THREAD_JOB, NOW).await.unwrap();
    assert!(
        rebuilt
            .content
            .contains("- cairn://p/prj/t/platform/questions/q-1 · Merge #4382 now?"),
        "{}",
        rebuilt.content
    );
}
