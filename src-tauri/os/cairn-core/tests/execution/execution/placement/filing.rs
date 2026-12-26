use cairn_core::deadline::Deadline;
use cairn_core::execution::placement::filing::forecast_for_test as forecast;
use cairn_core::execution::placement::filing::*;
use cairn_core::execution::queue::{QueueItem, QueueState, SlicePositions};
use cairn_core::judgment::token_forecast;
use cairn_core::judgment::token_forecast::contract::{ForecastOutcome, UnavailableReason};
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

mod tests {
    use super::*;
    use cairn_core::execution::queue::{Activity, QueuePlace};
    fn item(id: &str, rank: usize, place: Option<QueuePlace>) -> QueueItem {
        QueueItem {
            execution_id: id.into(),
            issue_id: id.into(),
            thread_id: Some("owner".into()),
            rank: Some(rank),
            runs: matches!(place, Some(QueuePlace::Seat { .. })),
            paced: false,
            parked: false,
            external_wait: None,
            activity: if place.is_some() {
                Activity::Wanting
            } else {
                Activity::Dormant
            },
            place,
        }
    }
    #[test]
    fn filing_counts_only_the_owners_wanting_unseated_entries() {
        let mut parked = item("parked", 7, None);
        parked.parked = true;
        parked.rank = None;
        let state = QueueState {
            global_cap: 1,
            items: vec![
                item("seat", 4, Some(QueuePlace::Seat { place: 1, of: 1 })),
                item("before", 2, Some(QueuePlace::Line { place: 1 })),
                item("other", 1, Some(QueuePlace::Line { place: 2 })),
                item("idle", 3, None),
                item("subject", 5, Some(QueuePlace::Line { place: 3 })),
                item("after", 6, Some(QueuePlace::Line { place: 4 })),
                parked,
            ],
        };
        let peers = ["seat", "before", "idle", "subject", "after", "parked"]
            .into_iter()
            .map(|s| (s.to_string(), format!("p/{s}")))
            .collect();
        let uri = || "cairn://p/p/5/executions/1".to_string();
        let positions = SlicePositions {
            seat_free: vec![2, 4, 5, 6],
            seat_taking: vec![cairn_core::execution::queue::SeatTaking {
                position: 1,
                holders: vec![cairn_core::execution::queue::SeatHolder {
                    execution_id: "seat".into(),
                    issue_id: "seat".into(),
                    activity: Activity::Active,
                    external_wait: None,
                }],
            }],
            front_at: Some(2),
            front_target: Some(2),
        };
        let mut snapshot = from_queue(
            &state,
            Some(&positions),
            "subject",
            &peers,
            "harness".into(),
            "p".into(),
            uri(),
            42,
        );
        snapshot.ranking_pending = true;
        assert_eq!(
            (
                snapshot.raw_index,
                snapshot.queued,
                snapshot.owner_ordinal,
                snapshot.owner_queued
            ),
            (Some(5), Some(3), Some(2), 3)
        );
        assert_eq!(snapshot.front, Some(2));
        assert_eq!(snapshot.seat_taking, [(1, vec!["p/seat".to_string()])]);
        assert_eq!(snapshot.ahead_of.as_deref(), Some("p/after"));
        assert_eq!(snapshot.behind.as_deref(), Some("p/before"));
        let line = snapshot.line();
        assert!(line.starts_with("Queued 3; 2nd of harness's 3 queued"));
        assert!(line.contains("ranking pending"));
        assert!(
            line.contains(
                "Front of your line: position 2 (it takes no seat; or name position:\"front\"). \
                 Position 1 would cost your p/seat its seat; a move takes a seat only with \
                 takeSeat:true, which stops that entry's work at its next safe boundary. \
                 Positions hold only until the queue changes, your own next move included."
            ),
            "{line}"
        );
        assert!(line.contains("each queue read row starts with its position"));
        assert!(line.contains("execution:\"cairn://p/p/5/executions/1\",position:N"));
        assert!(line.contains("as of 42"));
        let seated = from_queue(
            &state,
            None,
            "seat",
            &peers,
            "harness".into(),
            "p".into(),
            uri(),
            42,
        );
        assert!(seated.line().starts_with("It is running 1/1"));
        assert_eq!(seated.owner_ordinal, None);
    }
    #[test]
    fn filing_line_offers_moves_for_queued_work_and_keeps_running_work_terse() {
        use cairn_core::judgment::token_forecast::contract::NotApplicableReason;
        let state = QueueState {
            global_cap: 1,
            items: vec![
                item("seat", 1, Some(QueuePlace::Seat { place: 1, of: 1 })),
                item("line", 2, Some(QueuePlace::Line { place: 3 })),
            ],
        };
        let snapshot = |id: &str| {
            let mut snapshot = from_queue(
                &state,
                None,
                id,
                &HashMap::new(),
                "harness".into(),
                "cairn".into(),
                "cairn://p/cairn/8639/executions/1".into(),
                1_796_756_693,
            );
            snapshot.issue = "cairn/8639".into();
            snapshot.label = "build".into();
            snapshot
        };

        let mut running = snapshot("seat");
        running.forecast = Some(ForecastOutcome::not_applicable(
            NotApplicableReason::MakerNotAnthropic,
            "its first step's model is made by openai",
        ));
        assert_eq!(
            running.filing_line(),
            "cairn/8639 as build; it is running 1/1."
        );
        let queued = snapshot("line");
        assert!(queued
            .filing_line()
            .starts_with("cairn/8639 as build; it is at position 2, 3rd in line for a seat."));
        assert!(queued.filing_line().contains(&queued.move_hint()));

        let mut held = snapshot("absent");
        held.state = "held".into();
        held.held_until = Some("after cairn://p/cairn/8629 resolves (no verdict yet)".into());
        assert_eq!(
            held.filing_line(),
            "cairn/8639 as build; it is held until after cairn://p/cairn/8629 resolves (no verdict yet)."
        );

        let mut unscrubbed = snapshot("seat");
        unscrubbed.forecast = Some(ForecastOutcome::unavailable(
            UnavailableReason::ScrubUnavailable,
            "a token-shaped value",
        ));
        assert!(unscrubbed
            .filing_line()
            .ends_with("would not scrub of secrets (a token-shaped value)."));
        for line in [running.filing_line(), unscrubbed.filing_line()] {
            assert!(!line.contains("1796756693"), "{line}");
        }
    }

    #[test]
    fn filing_line_names_the_execution_by_its_uri_and_never_its_id() {
        let id = "8f753730-5a2b-4c80-9f21-47a5d6b23910";
        let state = QueueState {
            global_cap: 1,
            items: vec![
                item("seat", 1, Some(QueuePlace::Seat { place: 1, of: 1 })),
                item(id, 2, Some(QueuePlace::Line { place: 1 })),
            ],
        };
        let peers = [(id.to_string(), "cairn/8214".to_string())]
            .into_iter()
            .collect();
        let line = from_queue(
            &state,
            None,
            id,
            &peers,
            "harness".into(),
            "cairn".into(),
            "cairn://p/cairn/8214/executions/1".into(),
            42,
        )
        .line();
        assert!(
            line.contains(
                "patch cairn://p/cairn/queue {move:{execution:\"cairn://p/cairn/8214/executions/1\",position:N}}"
            ),
            "{line}"
        );
        assert!(!line.contains(id), "{line}");
    }
    #[tokio::test]
    async fn held_filing_enriches_without_queueing_or_a_filing_overlap_check() {
        let orch = crate::execution::armed(
            cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await,
        );
        orch.db.local.execute_script(
            "INSERT OR IGNORE INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('held-p','w','Held','held','/tmp/held',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('held-i','held-p',1,'Held work','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,status,started_at,seq) VALUES('held-e','missing-recipe','held-i','held',1,1);
             INSERT INTO execution_gates(id,execution_id,seq,predicate_json,created_at) VALUES('held-g','held-e',1,'{}',1);"
        ).await.unwrap();
        let (injected, _trigger) = Deadline::injected(Instant::now() + BUDGET, BUDGET);
        scope(async {
            set_batch_deadline_for_test(injected);
            let provisional = filed(&orch, "held-e", "held-p").await.unwrap();
            assert_eq!(provisional.state, "held");
            finish().await;
            let reply = resolve(&provisional.line());
            assert!(!reply.to_lowercase().contains("overlap"), "{reply}");
        })
        .await;
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM queue_placement_jobs WHERE kind='overlap'",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM run_queue WHERE execution_id='held-e'",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn a_coordinating_execution_is_outside_token_forecast_applicability() {
        use crate::execution::gates::env;
        use cairn_config::library::{test_support, LibraryKind};
        use cairn_core::execution::recipe::prepare_issue_launch;
        use token_forecast::contract::NotApplicableReason;

        let env = env("coordinate-filing-forecast.db").await;
        let orch = &env.orch;
        for (kind, id, body) in [
            (
                LibraryKind::Agent,
                "agent",
                include_str!("../../../../../../packs/core/agents/agent.md"),
            ),
            (
                LibraryKind::Addon,
                "coordinate",
                include_str!("../../../../../../packs/core/addons/coordinate.md"),
            ),
        ] {
            test_support::write_item(&orch.config_dir, kind, id, body);
        }

        let (_, mut snapshot) = prepare_issue_launch(
            orch,
            Some("i2"),
            "p",
            &serde_json::from_value::<cairn_core::models::ExecutionSettings>(
                serde_json::json!({"addons": ["coordinate"], "review": false}),
            )
            .unwrap()
            .into(),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        snapshot.agents.get_mut("agent").unwrap().selection =
            Some(cairn_config::allotment::parse_model_ref("claude/sonnet").unwrap());
        env.db
            .execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                 VALUES('coordinate-e', 'coordinator', 'i2', 'p', 'queued', 1, 1, ?1)",
                params![serde_json::to_string(&snapshot).unwrap()],
            )
            .await
            .unwrap();
        let (deadline, _trigger) = Deadline::injected(Instant::now() + BUDGET, BUDGET);
        let outcome = forecast(orch, "coordinate-e", "p", deadline).await;
        assert_eq!(
            outcome,
            ForecastOutcome::not_applicable(
                NotApplicableReason::CoordinatorRole,
                "a coordinator's own tokens are not predictable from its text"
            )
        );
    }

    #[test]
    fn forecast_contract_roundtrips_without_discarding_soft_basis() {
        let outcomes: Vec<ForecastOutcome> =
            serde_json::from_str(token_forecast::contract::VALID_OUTCOMES_FIXTURE).unwrap();
        let mut snapshot = from_queue(
            &QueueState::default(),
            None,
            "e",
            &HashMap::new(),
            "owner".into(),
            "p".into(),
            "cairn://p/p/1/executions/1".into(),
            42,
        );
        for outcome in outcomes {
            snapshot.forecast = Some(outcome.clone());
            let json = serde_json::to_value(&snapshot).unwrap();
            let decoded: FilingSnapshot = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(decoded.forecast, Some(outcome.clone()));
            if let ForecastOutcome::Available(f) = outcome {
                assert!(json["forecast"]["flags"]["p90_soft_basis"].is_string());
                assert!(snapshot.line().contains("(soft)"));
                assert!(f.flags.p90_soft);
            }
        }
    }
    #[tokio::test]
    async fn batch_deadline_is_shared_and_all_enrichment_starts_before_join() {
        assert_eq!(BUDGET, Duration::from_secs(3));
        let past = Instant::now() - BUDGET;
        let (injected, trigger) = Deadline::injected(past, BUDGET);
        let derived = injected.earlier(past - BUDGET);
        assert_eq!(derived.at, past);
        assert!(!derived.expired());
        assert_eq!(derived.remaining(), Some(BUDGET));
        trigger.fire();
        assert!(derived.expired());
        assert_eq!(derived.remaining(), None);
        assert!(derived.timeout(std::future::pending::<()>()).await.is_err());
        let state = [7_u8; 256 * 1024];
        let large = scope(async move {
            tokio::task::yield_now().await;
            std::hint::black_box(&state);
            state[0]
        });
        assert!(std::mem::size_of_val(&large) < 1024);
        assert_eq!(large.await, 7);
        scope(async {
            let first=deadline();
            assert_eq!(first.at,deadline().at);
            let (tx,mut rx)=tokio::sync::mpsc::unbounded_channel();
            let release=Arc::new(tokio::sync::Notify::new());
            for n in 0..3 {
                let (tx,release)=(tx.clone(),release.clone());
                let task=cairn_common::task::spawn(async move {
                    tx.send(n).unwrap();
                    release.notified().await;
                    vec![(format!("provisional-{n}"),format!("applied-{n}"))]
                });
                push_batch_task_for_test(task);
            }
            for _ in 0..3 { rx.recv().await.unwrap(); }
            release.notify_waiters();
            let report=resolve_report(serde_json::json!({"applied":[{"summary":"provisional-0 and provisional-1 and provisional-2"}]}).to_string()).await;
            let report:serde_json::Value=serde_json::from_str(&report).unwrap();
            assert_eq!(report["applied"][0]["summary"],"applied-0 and applied-1 and applied-2");
            assert_eq!(first.at,deadline().at);
            finish().await;
            assert_eq!(resolve("provisional-0"),"applied-0");
        }).await;
    }
}
