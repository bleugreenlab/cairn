use cairn_core::internal::resource_support::values::{seed_tokens, SeedPolicy};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;

use super::{node_fixture, node_job, NODE_JOB};
use crate::thread_seed::node_seed::compose_node_seed;
use crate::thread_seed::recent::render_blocks;
use crate::transcript::{group_turn_blocks, load_job_events_ordered, DigestCoordinate, DigestMeta};

const NODE_HOME: &str = "cairn://p/prj/7/1/coordinator";

async fn node_seed(db: &LocalDb, budget: usize) -> String {
    compose_node_seed(db, &node_job(db).await, "sess-n", budget)
        .await
        .unwrap()
        .expect("the node has a transcript")
        .content
}

async fn whole_history_tokens(db: &LocalDb) -> usize {
    let events = load_job_events_ordered(db, NODE_JOB).await.unwrap();
    let blocks = group_turn_blocks(&events);
    let all: Vec<usize> = (0..blocks.len()).collect();
    let meta = DigestMeta {
        label: "coordinator",
        project: "prj",
        coordinate: DigestCoordinate::Unaddressed,
        status: "running",
    };
    seed_tokens(&render_blocks(&blocks, &all, "chat", &meta))
}

#[tokio::test]
async fn a_node_seed_far_beyond_its_budget_keeps_its_newest_turns_a_toc_and_its_documents() {
    let db = node_fixture(
        "node-seed-bounded.db",
        200,
        &"analysis of the parser module and its callers ".repeat(30),
        true,
    )
    .await;
    let budget = SeedPolicy::default().budget_tokens;
    assert!(
        whole_history_tokens(&db).await > 10 * budget,
        "the fixture must dwarf the budget for the bound to mean anything"
    );

    let seed = node_seed(&db, budget).await;

    assert!(
        seed_tokens(&seed) <= budget,
        "{} tokens against a {budget}-token budget",
        seed_tokens(&seed)
    );
    for pointer in [
        "- Issue: `cairn://p/prj/7`".to_string(),
        format!("- Artifact `plan`: `{NODE_HOME}/plan`"),
    ] {
        assert!(seed.contains(&pointer), "missing {pointer}: {seed}");
    }
    assert!(seed.contains("NEWEST_TURN_MARKER"), "{seed}");
    let toc = &seed[seed.find("## Earlier turns").expect("a table of contents")
        ..seed.find("## Recent").expect("a verbatim window")];
    assert!(
        toc.contains(&format!("`{NODE_HOME}/chat?offset=0&limit=")),
        "{toc}"
    );
}

#[tokio::test]
async fn a_node_seed_holds_a_budget_smaller_than_its_own_framing() {
    let db = node_fixture("node-seed-tiny.db", 40, &"long reply ".repeat(200), true).await;
    for budget in [40, 300, 1_500] {
        let seed = node_seed(&db, budget).await;
        assert!(
            seed_tokens(&seed) <= budget,
            "{} tokens against {budget}: {seed}",
            seed_tokens(&seed)
        );
    }
}

#[tokio::test]
async fn a_node_with_no_transcript_composes_nothing() {
    let db = node_fixture("node-seed-empty.db", 0, "", true).await;
    assert!(
        compose_node_seed(&db, &node_job(&db).await, "sess-n", 12_000)
            .await
            .unwrap()
            .is_none()
    );
}

async fn hand_off(db: &LocalDb, through_turn: i64, status: &str) {
    db.execute(
        "INSERT INTO session_rollovers (id, job_id, source_session_id, status, trigger,
                 from_run_seq, from_sequence, from_event_id, through_run_seq, through_sequence,
                 through_event_id, through_turn_id, history_revision, summary, backend, created_at)
             VALUES ('x', 'job-node', 'sess-n', ?1, 'window', 1, 10, 'ev-1-user', 1, ?2, ?3, ?4, 0,
                     'HANDOFF_MARKER the lexer is the real cause', 'claude', 1)",
        params![
            status,
            through_turn * 10 + 1,
            format!("ev-{through_turn}-assistant"),
            format!("turn-{through_turn}")
        ],
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_handoff_seeds_its_summary_an_index_of_covered_turns_and_every_later_turn() {
    let db = node_fixture("node-seed-handoff.db", 6, "short", true).await;
    db.execute(
        "UPDATE jobs SET branch = 'agent/port' WHERE id = 'job-node'",
        (),
    )
    .await
    .unwrap();
    hand_off(&db, 4, "ready").await;
    let seed = node_seed(&db, 12_000).await;
    let at = |needle: &str| {
        seed.find(needle)
            .unwrap_or_else(|| panic!("missing {needle}: {seed}"))
    };
    assert!(at("HANDOFF_MARKER") < at("## Working documents"));
    assert!(at("## Working documents") < at("## Earlier turns"));
    assert!(at("## Earlier turns") < at("## Recent"));
    assert!(seed.contains("- Branch: `agent/port`"), "{seed}");
    for later in ["Reply 5. short", "NEWEST_TURN_MARKER short"] {
        assert!(at(later) > at("## Recent"), "{later}");
    }
    for covered in 1..=4 {
        assert!(
            !seed.contains(&format!("Reply {covered}. short")),
            "turn {covered} is covered by the handoff: {seed}"
        );
    }
}

#[tokio::test]
async fn a_handoff_that_covers_every_turn_repeats_none_of_them() {
    let db = node_fixture("node-seed-handoff-all.db", 3, "short", true).await;
    hand_off(&db, 3, "ready").await;
    let seed = node_seed(&db, 12_000).await;
    assert!(seed.contains("HANDOFF_MARKER"), "{seed}");
    assert!(seed.contains("## Earlier turns"), "{seed}");
    assert!(!seed.contains("## Recent"), "{seed}");
    assert!(!seed.contains("NEWEST_TURN_MARKER"), "{seed}");
}

#[tokio::test]
async fn a_late_row_of_a_covered_turn_leaves_the_next_turn_in_full() {
    let db = node_fixture("node-seed-handoff-late.db", 6, "short", true).await;
    hand_off(&db, 4, "ready").await;
    db.execute(
        "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id)
             VALUES ('ev-late','run-n',52,52,'assistant','{\"content\":\"LATE_ROW\"}',52,'turn-4')",
        (),
    )
    .await
    .unwrap();
    let seed = node_seed(&db, 12_000).await;
    for later in ["Reply 5. short", "LATE_ROW", "NEWEST_TURN_MARKER short"] {
        assert!(seed.contains(later), "{later}: {seed}");
    }
    assert!(!seed.contains("Reply 4. short"), "{seed}");
}

#[tokio::test]
async fn a_run_the_handoffs_session_never_saw_is_seeded_in_full() {
    let db = node_fixture("node-seed-handoff-unseen.db", 4, "short", true).await;
    db.execute_script(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-x','job-node','claude','closed',2,1,1);
             INSERT INTO runs(id, job_id, session_id, run_seq, status, created_at, updated_at)
               VALUES ('run-x','job-node','sess-x',2,'exited',2,2),
                      ('run-back','job-node','sess-n',3,'exited',3,3);
             UPDATE events SET run_id = 'run-x' WHERE turn_id = 'turn-2';
             UPDATE events SET run_id = 'run-back' WHERE turn_id IN ('turn-3','turn-4');",
    )
    .await
    .unwrap();
    hand_off(&db, 3, "ready").await;
    db.execute(
        "UPDATE session_rollovers SET through_run_seq = 3 WHERE id = 'x'",
        (),
    )
    .await
    .unwrap();
    let seed = node_seed(&db, 12_000).await;
    let (index, recent) = seed.split_once("## Recent").expect("a recent section");
    for in_full in ["Reply 2. short", "NEWEST_TURN_MARKER short"] {
        assert!(recent.contains(in_full), "{in_full}: {seed}");
    }
    for covered in [1, 3] {
        assert!(index.contains(&format!("- Turn {covered}: ")), "{seed}");
        assert!(!seed.contains(&format!("Reply {covered}. short")), "{seed}");
    }
    assert!(!index.contains("- Turn 2: "), "{seed}");
}

#[tokio::test]
async fn a_seed_without_a_ready_handoff_is_the_transcript_digest() {
    let plain = node_fixture("node-seed-plain.db", 6, "short", true).await;
    let expected = node_seed(&plain, 12_000).await;
    for status in ["pending", "retired"] {
        let db = node_fixture(&format!("node-seed-{status}.db"), 6, "short", true).await;
        hand_off(&db, 4, status).await;
        assert_eq!(node_seed(&db, 12_000).await, expected, "{status}");
    }
}
