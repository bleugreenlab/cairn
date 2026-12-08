//! Moved from cairn-core `routes/worker.rs` (`tests`).

use cairn_attention::wakes::DeferUntil;
use cairn_attention::wakes::StableRecipient;
use cairn_core::internal::resource_support::paging::ReadLimits;
use cairn_core::internal::storage::route_state;
use cairn_core::routes::worker::fixture::*;
use cairn_core::routes::worker::testing::*;
use cairn_core::routes::worker::*;
use cairn_core::routes::{Mint, Presence};
use serde_json::Value;

const MESSAGE_ROUTE: &str = "name: Mentions to the issue\ndescription: test\nnodes:\n  - id: in\n    type: trigger\n    when: { fact: github_comment }\n  - id: out\n    type: sink\n    sink: { kind: message, target: 'cairn://p/cairn/42' }\nedges:\n  - { from: in, to: out }\n";

#[tokio::test]
async fn an_unmatched_fact_still_has_a_readable_row_whose_ref_resolves() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    let id = mint_github(&orch, 77).await.unwrap();
    drain_fact_log(&orch).await;

    let stored = row(&db, id).await;
    assert_eq!(stored.route_state, route_state::UNMATCHED);
    assert_eq!(stored.record_id.as_deref(), Some("77"));

    let list = cairn_resources::testing::events::list(&orch, Some("cairn"), &[], ReadLimits::Paged)
        .await
        .unwrap();
    assert!(
        list.contains(&format!("[#{id}](cairn://p/cairn/events/{id})")),
        "{list}"
    );
    assert!(list.contains("routes: unmatched"), "{list}");
    assert!(
        list.contains("record: https://github.com/o/r/issues/1#issuecomment-77"),
        "{list}"
    );
    let member = cairn_resources::testing::events::member(&orch, Some("cairn"), id, &[])
        .await
        .unwrap();
    assert!(member.contains("- GitHub comment id: 77"), "{member}");
    assert!(
        member.contains("- ref: https://github.com/o/r/issues/1#issuecomment-77"),
        "{member}"
    );
}

#[tokio::test]
async fn a_matched_fact_joins_its_firing_to_its_row() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[("to-issue", MESSAGE_ROUTE)]).await;
    let id = mint_github(&orch, 5).await.unwrap();
    drain_fact_log(&orch).await;

    assert_eq!(row(&db, id).await.route_state, route_state::DONE);
    let firings = cairn_core::internal::storage::list_firings_for_fact(&db, id)
        .await
        .unwrap();
    let firing = firings
        .iter()
        .find(|firing| firing.route_id == "to-issue")
        .expect("the route's firing joins the row");
    assert_eq!(firing.status, "fired");
    let list = cairn_resources::testing::events::list(&orch, Some("cairn"), &[], ReadLimits::Paged)
        .await
        .unwrap();
    assert!(
        list.contains(&format!(
            "[to-issue #{}](cairn://routes/to-issue/history/{})",
            firing.seq, firing.seq
        )),
        "{list}"
    );
}

#[tokio::test]
async fn a_file_changed_path_prefix_wakes_the_thread_only_under_its_prefix() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    standing_triggers(
        &db,
        "watcher",
        r#"[{"fact":"file_changed","pathPrefix":"src/a/"}]"#,
    )
    .await;
    assert_eq!(
        db.query_text(
            "SELECT source_kind || ':' || fact_kinds_json FROM wake_subscriptions WHERE job_id = 'watcher' AND id LIKE 'derived:thread:%'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some(r#"fact:["file_changed"]"#),
        "the trigger compiles to an ordinary derived wake subscription"
    );

    let inside = agent_write(&orch, &db, "writer", "src/a/x.rs").await;
    let outside = agent_write(&orch, &db, "writer", "src/b/x.rs").await;
    drain_fact_log(&orch).await;

    let wakes = |file: String| {
        let db = db.clone();
        async move {
            db.query_opt_text(
                "SELECT wakes_json FROM fact_log WHERE identity = ?1",
                (format!("file-change:{file}"),),
            )
            .await
            .unwrap()
        }
    };
    let woke: Vec<Value> = serde_json::from_str(&wakes(inside).await.unwrap()).unwrap();
    assert_eq!(woke.len(), 1);
    assert_eq!(
        (woke[0]["job"].as_str(), woke[0]["action"].as_str()),
        (Some("watcher"), Some("coalesced"))
    );
    assert!(woke[0]["wake"].is_i64(), "{woke:?}");
    assert_eq!(
        wakes(outside).await,
        None,
        "a write outside the prefix wakes nothing"
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'watcher-run') AND content LIKE '[Event] src/a/x.rs modified%'",
            (),
        )
        .await
        .unwrap(),
        Some(1),
        "the wake reached the thread's session"
    );
    let list = cairn_resources::testing::events::list(&orch, Some("cairn"), &[], ReadLimits::Paged)
        .await
        .unwrap();
    assert!(list.contains("woke 1 thread: "), "{list}");
    assert!(list.contains("routes: unmatched"), "{list}");
    assert!(list.contains("by cairn://p/cairn/42/1/builder"), "{list}");
}

#[tokio::test]
async fn a_project_less_fact_is_a_workspace_event_only() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, _db) = orchestrator(temp.path(), &[]).await;
    let id = cairn_core::routes::mint(
        &orch,
        Mint {
            fact: github_fact(9),
            record_ref: "https://github.com/o/r/issues/1#issuecomment-9".into(),
            record_id: Some("9".into()),
            project_id: None,
            presence: Presence::Away,
            actor_job_id: None,
        },
    )
    .await
    .unwrap()
    .unwrap();
    drain_fact_log(&orch).await;
    let workspace = cairn_resources::testing::events::list(&orch, None, &[], ReadLimits::Paged)
        .await
        .unwrap();
    assert!(
        workspace.contains(&format!("[#{id}](cairn://routes/events/{id})")),
        "{workspace}"
    );
    let project =
        cairn_resources::testing::events::list(&orch, Some("cairn"), &[], ReadLimits::Paged)
            .await
            .unwrap();
    assert!(project.contains("No events match."), "{project}");
    assert!(
        cairn_resources::testing::events::member(&orch, Some("cairn"), id, &[])
            .await
            .unwrap_err()
            .starts_with("Event not found"),
        "a project view never shows another scope's row"
    );
}

/// Coalesced thread wakes, driven on synthetic mint times so the settle
/// window and cap are exact.
mod coalescing {
    use super::*;

    /// Mint time of the first row; any value far from 0 works.
    const T0: i64 = 1_000_000_000;
    const SECOND: i64 = 1000;

    /// A second thread, `watcher2`, beside the fixture's `watcher`.
    async fn second_thread(db: &cairn_core::internal::storage::LocalDb) {
        db.execute_batch(
            "INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('t2','p','other','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('watcher2','t2','p','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('watcher2-run','watcher2','running',1,1);",
        )
        .await
        .unwrap();
    }

    /// Insert one `github_comment` row minted at `at`, by `actor`.
    async fn row_at(
        db: &cairn_core::internal::storage::LocalDb,
        n: i64,
        at: i64,
        actor: Option<&str>,
    ) -> i64 {
        cairn_core::internal::storage::insert_fact(
            db,
            cairn_core::internal::storage::NewFact {
                project_id: Some("p".into()),
                source: "github_comment".into(),
                identity: format!("github-comment:{n}"),
                record_ref: format!("https://github.com/o/r/issues/1#issuecomment-{n}"),
                record_id: Some(n.to_string()),
                fields_json: serde_json::json!({"project": "cairn", "title": "GitHub mention"})
                    .to_string(),
                summary: Some(format!("GitHub mention {n}")),
                presence: "away".into(),
                actor_job_id: actor.map(str::to_owned),
                origin_principal_json: None,
                origin_appearance_json: None,
                route_provenance: None,
                minted_at: at,
            },
            cairn_core::internal::storage::LogDedupe::Unique,
        )
        .await
        .unwrap()
        .unwrap()
    }

    /// The `[Event]` messages a thread's session received, oldest first.
    async fn events_received(
        db: &cairn_core::internal::storage::LocalDb,
        run: &str,
    ) -> Vec<String> {
        db.query_all(
            "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1) AND content LIKE '[Event]%' ORDER BY rowid",
            (run.to_string(),),
            |row| cairn_core::internal::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap()
    }

    async fn messages_to(db: &cairn_core::internal::storage::LocalDb, run: &str) -> Vec<String> {
        db.query_all(
            "SELECT id FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1) ORDER BY rowid",
            (run.to_string(),),
            |row| cairn_core::internal::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap()
    }

    /// B2: a crash after a wake's receipts were bound to their message
    /// re-settles exactly that message, and a receipt that arrived before
    /// the retry goes in a later message alone. No receipt is carried twice.
    #[tokio::test]
    async fn a_bound_wake_resettles_its_message_and_a_late_receipt_goes_alone() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        standing_triggers(&db, "watcher", r#"[{"fact":"github_comment"}]"#).await;
        let policy = EventLogPolicy::default();
        row_at(&db, 1, T0, None).await;
        row_at(&db, 2, T0 + SECOND, None).await;
        index_pass(&orch, &policy).await.unwrap();

        let wake =
            cairn_core::internal::storage::claim_due_fact_wake(&db, i64::MAX, T0 + 60 * SECOND)
                .await
                .unwrap()
                .unwrap();
        let bound = cairn_attention::wakes::receipts_for_wake(&db, wake.id)
            .await
            .unwrap();
        assert_eq!(bound.len(), 2);
        let keys: Vec<&str> = bound.iter().map(|r| r.fact_key.as_str()).collect();
        let message_id = cairn_attention::wakes::delivery_message_id(
            &StableRecipient::Thread("t".into()),
            &keys,
        );
        let ids: Vec<String> = bound.iter().map(|r| r.id.clone()).collect();
        cairn_attention::wakes::bind_receipts(&db, &ids, &message_id)
            .await
            .unwrap();
        // The runner stops here, before the settlement transaction.
        cairn_core::internal::storage::recover_fact_log(&db, T0 + 120 * SECOND, 0)
            .await
            .unwrap();
        row_at(&db, 3, T0 + 2 * SECOND, None).await;
        drain_fact_log(&orch).await;

        let messages = messages_to(&db, "watcher-run").await;
        assert_eq!(messages.len(), 2, "{messages:?}");
        assert_eq!(
            messages[0], message_id,
            "the bound set re-settles its own message"
        );
        let carried = db
            .query_all(
                "SELECT message_id FROM delivery_receipts WHERE state = 'delivered' ORDER BY created_at, id",
                (),
                |row| cairn_core::internal::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap();
        assert_eq!(carried.len(), 3, "every receipt is delivered once");
        assert_eq!(
            carried.iter().filter(|id| **id == message_id).count(),
            2,
            "the late receipt went in a message of its own"
        );
    }

    /// A thread that rotates sessions between indexing and delivery is told
    /// on its new session.
    #[tokio::test]
    async fn a_rotated_session_receives_the_wake_owed_to_its_thread() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        standing_triggers(&db, "watcher", r#"[{"fact":"github_comment"}]"#).await;
        row_at(&db, 1, T0, None).await;
        index_pass(&orch, &EventLogPolicy::default()).await.unwrap();
        db.execute_batch(
            "INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('watcher-new','t','p','running','thread',5,5);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('watcher-new-run','watcher-new','running',5,5);",
        )
        .await
        .unwrap();
        drain_fact_log(&orch).await;
        assert_eq!(events_received(&db, "watcher-new-run").await.len(), 1);
        assert!(events_received(&db, "watcher-run").await.is_empty());
    }

    /// A deferral holds a wake at its stored level until its deadline, and
    /// a predicate that never clears still admits once the deadline passes.
    #[tokio::test]
    async fn a_deferred_wake_keeps_its_level_and_admits_at_its_deadline() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        standing_triggers(&db, "watcher", r#"[{"fact":"github_comment"}]"#).await;
        row_at(&db, 1, T0, None).await;
        index_pass(&orch, &EventLogPolicy::default()).await.unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        let later = |_: &StableRecipient, _: Option<&str>| {
            Some(DeferUntil {
                deadline_ms: now + 3_600_000,
                reason: "never clears".into(),
            })
        };
        flush_due_wakes_with(&orch, i64::MAX, &later).await.unwrap();
        assert!(events_received(&db, "watcher-run").await.is_empty());
        let held = db
            .query_one(
                "SELECT state, level, last_refusal FROM delivery_receipts",
                (),
                |row| {
                    Ok((
                        cairn_core::internal::storage::RowExt::text(row, 0)?,
                        cairn_core::internal::storage::RowExt::text(row, 1)?,
                        cairn_core::internal::storage::RowExt::opt_text(row, 2)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(
            held,
            (
                "queued".to_string(),
                "wake".to_string(),
                Some("deferred: never clears".to_string())
            ),
            "a deferral never rewrites the stored level"
        );

        let passed = |_: &StableRecipient, _: Option<&str>| {
            Some(DeferUntil {
                deadline_ms: now - 1,
                reason: "never clears".into(),
            })
        };
        cairn_core::internal::storage::requeue_fact_wake(&db, 1, 0)
            .await
            .unwrap();
        flush_due_wakes_with(&orch, i64::MAX, &passed)
            .await
            .unwrap();
        assert_eq!(events_received(&db, "watcher-run").await.len(), 1);
    }

    async fn wake_rows(
        db: &cairn_core::internal::storage::LocalDb,
    ) -> Vec<(String, i64, i64, i64)> {
        db.query_all(
            "SELECT job_id, count, first_row_id, last_row_id FROM fact_log_wakes ORDER BY id",
            (),
            |row| {
                Ok((
                    cairn_core::internal::storage::RowExt::text(row, 0)?,
                    cairn_core::internal::storage::RowExt::i64(row, 1)?,
                    cairn_core::internal::storage::RowExt::i64(row, 2)?,
                    cairn_core::internal::storage::RowExt::i64(row, 3)?,
                ))
            },
        )
        .await
        .unwrap()
    }

    fn query(pairs: &[(&str, String)]) -> Vec<cairn_common::query::QueryParam> {
        pairs
            .iter()
            .map(|(key, value)| cairn_common::query::QueryParam {
                key: (*key).into(),
                value: value.clone(),
            })
            .collect()
    }

    #[tokio::test]
    async fn a_burst_of_twenty_rows_is_one_wake_carrying_its_count_and_range() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        standing_triggers(&db, "watcher", r#"[{"fact":"github_comment"}]"#).await;
        let policy = EventLogPolicy::default();
        let mut ids = Vec::new();
        for n in 0..20 {
            ids.push(row_at(&db, n, T0 + n * SECOND, None).await);
            index_pass(&orch, &policy).await.unwrap();
            flush_due_wakes(&orch, T0 + n * SECOND).await.unwrap();
        }
        let (first, last) = (ids[0], ids[19]);
        let quiet_from = T0 + 19 * SECOND;

        let list =
            cairn_resources::testing::events::list(&orch, Some("cairn"), &[], ReadLimits::Paged)
                .await
                .unwrap();
        assert!(
            list.contains("woke 0 threads, 1 pending: ")
                && list.contains("(coalesced, pending: 20 rows so far)"),
            "{list}"
        );
        assert_eq!(
            flush_due_wakes(&orch, quiet_from + 30 * SECOND - 1)
                .await
                .unwrap(),
            0,
            "the wake waits out the settle window after the last row"
        );
        assert_eq!(
            flush_due_wakes(&orch, quiet_from + 30 * SECOND)
                .await
                .unwrap(),
            1
        );
        assert_eq!(flush_due_wakes(&orch, i64::MAX).await.unwrap(), 0);

        assert_eq!(
            wake_rows(&db).await,
            vec![("watcher".to_string(), 20, first, last)]
        );
        let received = events_received(&db, "watcher-run").await;
        assert_eq!(
            received.len(),
            1,
            "the thread's session receives the batch once"
        );
        let max = cairn_attention::message_render::MAX_WAKE_LINES;
        let lines: Vec<&str> = received[0].lines().collect();
        assert_eq!(lines.len(), max + 1, "{}", received[0]);
        for (n, line) in lines[..max].iter().enumerate() {
            assert_eq!(
                *line,
                format!(
                    "[Event] GitHub mention {n} (github_comment): cairn://p/cairn/events/{}",
                    ids[n]
                ),
                "one line per fact"
            );
        }
        assert_eq!(
            lines[max],
            format!(
                "+{} more \u{2014} cairn://p/cairn/events?source=github_comment&from={first}&to={last}",
                20 - max
            ),
            "bounded, with the rest counted and pointed at"
        );

        let list =
            cairn_resources::testing::events::list(&orch, Some("cairn"), &[], ReadLimits::Paged)
                .await
                .unwrap();
        assert_eq!(
            list.matches("(coalesced, 20 rows)").count(),
            20,
            "every coalesced row shows the delivered batch: {list}"
        );
        assert!(list.contains("woke 1 thread: "), "{list}");
        let member = cairn_resources::testing::events::member(&orch, Some("cairn"), ids[7], &[])
            .await
            .unwrap();
        assert!(
            member.contains(&format!(
                "coalesced into wake #1 (20 rows, ids {first}\u{2013}{last}): delivered"
            )),
            "{member}"
        );

        let ranged = cairn_resources::testing::events::list(
            &orch,
            Some("cairn"),
            &query(&[
                ("source", "github_comment".into()),
                ("from", (first + 1).to_string()),
                ("to", (last - 1).to_string()),
            ]),
            ReadLimits::Paged,
        )
        .await
        .unwrap();
        let listed: Vec<i64> = ids
            .iter()
            .copied()
            .filter(|id| ranged.contains(&format!("[#{id}](")))
            .collect();
        assert_eq!(listed, ids[1..19].to_vec(), "{ranged}");
    }

    #[tokio::test]
    async fn one_isolated_row_wakes_within_one_settle_window_with_its_own_message() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        standing_triggers(&db, "watcher", r#"[{"fact":"github_comment"}]"#).await;
        let policy = EventLogPolicy::default();
        let id = row_at(&db, 1, T0, None).await;
        index_pass(&orch, &policy).await.unwrap();
        assert_eq!(
            flush_due_wakes(&orch, T0 + 30 * SECOND - 1).await.unwrap(),
            0
        );
        assert_eq!(flush_due_wakes(&orch, T0 + 30 * SECOND).await.unwrap(), 1);
        assert_eq!(
            events_received(&db, "watcher-run").await,
            vec![format!(
                "[Event] GitHub mention 1 (github_comment): cairn://p/cairn/events/{id}"
            )],
            "one event still reads as one event"
        );
        let list =
            cairn_resources::testing::events::list(&orch, Some("cairn"), &[], ReadLimits::Paged)
                .await
                .unwrap();
        assert!(list.contains("woke 1 thread: "), "{list}");
        assert!(!list.contains("coalesced, 1 row"), "{list}");
    }

    #[tokio::test]
    async fn a_wake_caught_by_a_restart_is_delivered_once_with_its_count() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        second_thread(&db).await;
        for job in ["watcher", "watcher2"] {
            standing_triggers(&db, job, r#"[{"fact":"github_comment"}]"#).await;
        }
        let policy = EventLogPolicy::default();
        let mut ids = Vec::new();
        for n in 0..5 {
            ids.push(row_at(&db, n, T0 + n * SECOND, None).await);
        }
        index_pass(&orch, &policy).await.unwrap();
        // The runner stops after claiming watcher's wake for delivery and
        // before recording what became of it; watcher2's is still pending.
        let claimed =
            cairn_core::internal::storage::claim_due_fact_wake(&db, i64::MAX, T0 + 60 * SECOND)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(claimed.recipient_key, "thread:t");

        let recovery = cairn_core::internal::storage::recover_fact_log(&db, T0 + 120 * SECOND, 0)
            .await
            .unwrap();
        assert_eq!(recovery.requeued_wakes, 1);
        assert_eq!(flush_due_wakes(&orch, T0 + 120 * SECOND).await.unwrap(), 2);
        assert_eq!(flush_due_wakes(&orch, i64::MAX).await.unwrap(), 0);

        let expected = vec![ids
            .iter()
            .enumerate()
            .map(|(n, id)| {
                format!("[Event] GitHub mention {n} (github_comment): cairn://p/cairn/events/{id}")
            })
            .collect::<Vec<_>>()
            .join("\n")];
        assert_eq!(
            events_received(&db, "watcher2-run").await,
            expected,
            "the pending wake survives the restart with its count and range"
        );
        assert_eq!(
            events_received(&db, "watcher-run").await,
            expected,
            "a wake caught mid-delivery is delivered again, once: its receipts were still owed"
        );
        assert_eq!(
            flush_due_wakes(&orch, i64::MAX).await.unwrap(),
            0,
            "and nothing is owed after it"
        );
    }

    #[tokio::test]
    async fn the_actors_own_rows_never_wake_it_even_inside_a_batch() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        standing_triggers(&db, "watcher", r#"[{"fact":"github_comment"}]"#).await;
        let policy = EventLogPolicy::default();
        let mut own = Vec::new();
        for n in 0..6 {
            let actor = (n % 2 == 0).then_some("watcher");
            let id = row_at(&db, n, T0 + n * SECOND, actor).await;
            if actor.is_some() {
                own.push(id);
            }
        }
        index_pass(&orch, &policy).await.unwrap();
        flush_due_wakes(&orch, i64::MAX).await.unwrap();
        let wakes = wake_rows(&db).await;
        assert_eq!(
            wakes.iter().map(|w| w.1).collect::<Vec<_>>(),
            vec![3],
            "only the three rows others wrote"
        );
        for id in own {
            assert_eq!(row(&db, id).await.wakes_json, None);
        }
        let received = events_received(&db, "watcher-run").await;
        assert_eq!(received.len(), 1);
        let mentions: Vec<&str> = received[0]
            .lines()
            .map(|line| line.split(" (github_comment)").next().unwrap_or_default())
            .collect();
        assert_eq!(
            mentions,
            [
                "[Event] GitHub mention 1",
                "[Event] GitHub mention 3",
                "[Event] GitHub mention 5"
            ],
            "{received:?}"
        );
    }

    #[tokio::test]
    async fn each_thread_gets_its_own_wake_and_two_matching_clauses_make_one() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = orchestrator(temp.path(), &[]).await;
        second_thread(&db).await;
        standing_triggers(
            &db,
            "watcher",
            r#"[{"fact":"github_comment"},{"fact":"github_comment","project":"cairn"}]"#,
        )
        .await;
        standing_triggers(&db, "watcher2", r#"[{"fact":"github_comment"}]"#).await;
        let policy = EventLogPolicy::default();
        for n in 0..4 {
            row_at(&db, n, T0 + n * SECOND, None).await;
        }
        index_pass(&orch, &policy).await.unwrap();
        flush_due_wakes(&orch, i64::MAX).await.unwrap();
        let wakes = wake_rows(&db).await;
        assert_eq!(
            wakes
                .iter()
                .map(|w| (w.0.as_str(), w.1))
                .collect::<Vec<_>>(),
            vec![("watcher", 4), ("watcher2", 4)]
        );
        for run in ["watcher-run", "watcher2-run"] {
            let received = events_received(&db, run).await;
            assert_eq!(received.len(), 1, "{run}: {received:?}");
            assert_eq!(
                received[0].lines().count(),
                4,
                "one line per row: {received:?}"
            );
        }
    }
}
