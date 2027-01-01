use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core_base::resource_support::values::{seed_tokens, SeedPolicy};
use cairn_core_base::storage::{migrated_test_db, LocalDb};
use cairn_core_base::threads::{compaction, compaction::ChildMark};

use super::{
    append_journal, make_open_child_live, mark_done_child, thread_fixture, turn, write_intent, NOW,
    OPEN_CHILD, THREAD_JOB,
};
use crate::thread_seed::compose::{compose_thread_seed, compose_thread_seed_with_policy};

#[tokio::test]
async fn a_composed_seed_uses_eras_and_a_token_budget_without_rendering_chapters() {
    let db = thread_fixture("thread-seed-compose.db").await;
    mark_done_child(&db).await;
    compaction::mark_child_terminal(
        &db,
        THREAD_JOB,
        &ChildMark {
            child_issue_id: "i-open".to_string(),
            child_issue_uri: OPEN_CHILD.to_string(),
            child_title: "Lease renewal backoff".to_string(),
            final_status: "merged".to_string(),
            marked_at: NOW,
        },
    )
    .await
    .unwrap();
    write_intent(&db, "Getting the fleet onto lease-based residency.").await;
    append_journal(&db, "question", "Who owns lease renewal?").await;

    let seed = compose_thread_seed_with_policy(
        None,
        &db,
        THREAD_JOB,
        NOW,
        SeedPolicy {
            budget_tokens: 600,
            inline_eras: 3,
        },
        &WorkObserver::nothing(),
    )
    .await
    .unwrap();

    assert!(seed
        .content
        .contains("Getting the fleet onto lease-based residency."));
    assert!(seed.content.contains("Who owns lease renewal?"));
    assert!(seed.content.contains("OPEN_CHILD_TURN_FOUR"));
    assert_eq!(seed.recency_start_block, 11);
    assert_eq!(seed.minted_eras.len(), 1);
    let era = &seed.minted_eras[0];
    assert!(
        era.ended_at < NOW,
        "the era must end before the late resolution"
    );
    let credited: Vec<&str> = era
        .children
        .iter()
        .map(|child| child.child_issue_id.as_str())
        .collect();
    assert_eq!(credited, vec!["i-done"]);
    assert!(!era.summary.contains(OPEN_CHILD));
    assert_eq!(seed.consumed_child_issue_ids, vec!["i-done".to_string()]);
}

fn body_below_record(content: &str) -> &str {
    ["## Children", "## Eras", "## Recent"]
        .iter()
        .filter_map(|header| content.find(header))
        .min()
        .map_or("", |at| &content[at..])
}

async fn many_live_open_children(db: &LocalDb, count: i64) {
    for n in 0..count {
        let issue = format!("i-many-{n}");
        let number = 100 + n;
        db.execute_script(format!(
            "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
                   VALUES ('{issue}','p',{number},'Lease renewal backoff for executor {number}, with the retry curve still unsettled','active','none',1,1,(SELECT thread_id FROM jobs WHERE id = 'job-thread'));
                 INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES ('e-{issue}','build','{issue}','p','running',1,1);
                 INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, started_at, created_at, updated_at)
                   VALUES ('job-{issue}','e-{issue}','{issue}','p','running','builder','builder',1,1,1);
                 INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at)
                   VALUES ('run-{issue}','job-{issue}','{issue}','starting',1,1);
                 INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at, github_pr_number)
                   VALUES ('mr-{issue}','job-{issue}','p','{issue}','Lease renewal backoff','feat/lease','main','open',10,10,{number});
                 INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                   VALUES ('ev-{issue}','run-{issue}',1,9100,'assistant','{{}}',9100);"
        ))
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn a_census_too_large_for_the_budget_collapses_without_losing_a_child() {
    let db = thread_fixture("thread-seed-oversized-census.db").await;
    many_live_open_children(&db, 20).await;
    write_intent(&db, "Getting the fleet onto lease-based residency.").await;

    let policy = SeedPolicy {
        budget_tokens: 1_500,
        inline_eras: 3,
    };
    let seed = compose_thread_seed_with_policy(
        None,
        &db,
        THREAD_JOB,
        NOW,
        policy,
        &WorkObserver::nothing(),
    )
    .await
    .unwrap();
    let body = body_below_record(&seed.content);

    assert!(
        seed_tokens(body) <= policy.budget_tokens,
        "the composed seed exceeded its own budget at {} tokens:\n{body}",
        seed_tokens(body)
    );
    for number in 100..120 {
        assert!(
            body.contains(&format!("`cairn://p/prj/{number}`")),
            "child {number} lost its address in the collapsed census:\n{body}"
        );
    }

    let generous = compose_thread_seed_with_policy(
        None,
        &db,
        THREAD_JOB,
        NOW,
        SeedPolicy {
            budget_tokens: 100_000,
            inline_eras: 3,
        },
        &WorkObserver::nothing(),
    )
    .await
    .unwrap();
    assert!(
        seed_tokens(body_below_record(&generous.content)) > policy.budget_tokens,
        "the fixture fits the budget on its own, so the boundary went untested"
    );
}

#[tokio::test]
async fn a_newest_turn_larger_than_the_budget_is_cut_rather_than_dropped() {
    let db = thread_fixture("thread-seed-oversized-turn.db").await;
    write_intent(&db, "Getting the fleet onto lease-based residency.").await;
    turn(
        &db,
        15,
        "read the fleet snapshot",
        Some(&format!(
            "SNAPSHOT_HEAD\n{}",
            "lease residency row for one executor. ".repeat(2_000)
        )),
    )
    .await;

    let policy = SeedPolicy {
        budget_tokens: 800,
        inline_eras: 3,
    };
    let seed = compose_thread_seed_with_policy(
        None,
        &db,
        THREAD_JOB,
        NOW,
        policy,
        &WorkObserver::nothing(),
    )
    .await
    .unwrap();
    let body = body_below_record(&seed.content);

    assert!(
        seed_tokens(body) <= policy.budget_tokens,
        "one oversized turn carried the seed past its budget at {} tokens",
        seed_tokens(body)
    );
    assert!(
        body.contains("SNAPSHOT_HEAD"),
        "the turn this seed is centered on is not in it:\n{body}"
    );
    assert_eq!(
        seed.recency_start_block, 14,
        "the recorded window must describe the turns the seed actually kept"
    );
}

#[tokio::test]
async fn a_budget_below_its_own_framing_falls_back_and_still_holds() {
    let db = thread_fixture("thread-seed-budget-below-framing.db").await;
    make_open_child_live(&db).await;
    write_intent(&db, "Getting the fleet onto lease-based residency.").await;

    for budget in [seed_tokens(""), 12, 30, 60, 120, 240] {
        let seed = compose_thread_seed_with_policy(
            None,
            &db,
            THREAD_JOB,
            NOW,
            SeedPolicy {
                budget_tokens: budget,
                inline_eras: 3,
            },
            &WorkObserver::nothing(),
        )
        .await
        .unwrap();
        let body = body_below_record(&seed.content);
        assert!(
            seed_tokens(body) <= budget,
            "a budget of {budget} composed a {}-token body:\n{body}",
            seed_tokens(body)
        );
        assert!(seed
            .content
            .contains("Getting the fleet onto lease-based residency."));
    }
}

#[tokio::test]
async fn a_job_with_no_transcript_cannot_compose() {
    let db = migrated_test_db("thread-seed-empty.db").await;
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-thread','p',1,'Platform thread','active','none',1,1);
             INSERT INTO jobs(id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('job-thread','i-thread','p','running','thread','thread',1,1);",
    )
    .await
    .unwrap();

    assert!(compose_thread_seed(&db, THREAD_JOB, NOW).await.is_err());
}
