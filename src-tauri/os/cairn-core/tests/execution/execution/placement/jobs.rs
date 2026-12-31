use cairn_core::execution::placement::jobs::*;
use cairn_core::execution::placement::jobs::{
    ranked_or_baseline_context_for_test as ranked_or_baseline_context, work_for_test as work,
};
use cairn_core::execution::placement::projection::Owner;
use cairn_core::execution::placement::scorer::Comparison;
use cairn_core::execution::placement::store;
use cairn_core::execution::queue;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use std::time::Instant;

async fn applied_rescore_context(db: &LocalDb, key: &str) -> Result<Option<String>, String> {
    db.query_opt(
        APPLIED_RESCORE_CONTEXT_SQL,
        params![format!("rescore:{key}")],
        |r| r.text(0),
    )
    .await
    .map_err(|e| e.to_string())
}

mod tests {
    use super::*;
    #[tokio::test]
    async fn rescore_throttle_coalesces_and_expired_holders_cannot_reset_progress() {
        let orch = crate::execution::armed(
            cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await,
        );
        let db = &orch.db.local;
        let owner = Owner {
            project_id: "p".into(),
            thread_id: None,
        };
        let id = format!("rescore:{}", owner.key());
        db.execute("INSERT INTO queue_placement_jobs(id,owner_key,kind,state,context_version) VALUES(?1,?2,'rescore','completed','v1')",
            params![id.as_str(),owner.key()]).await.unwrap();
        db.execute(r#"UPDATE queue_placement_jobs SET summary_generation=4,summary_delivered_generation=3,payload='{"queue_summary":"kept"}' WHERE id=?1"#,
            params![id.as_str()]).await.unwrap();
        assert_eq!(
            ranked_or_baseline_context(db, &owner, "v0", 90)
                .await
                .unwrap(),
            "v0"
        );
        assert_eq!(
            ranked_or_baseline_context(db, &owner, "changed", 91)
                .await
                .unwrap(),
            "v0"
        );
        let other = Owner {
            project_id: "q".into(),
            thread_id: None,
        };
        assert_eq!(
            ranked_or_baseline_context(db, &other, "first", 90)
                .await
                .unwrap(),
            "first"
        );
        assert_eq!(
            ranked_or_baseline_context(db, &other, "later", 91)
                .await
                .unwrap(),
            "first"
        );
        assert!(store::due(db, 99, 8).await.unwrap().is_empty());
        let carrier = db.query_opt(
            "SELECT state,summary_generation,summary_delivered_generation,payload FROM queue_placement_jobs WHERE id=?1",
            params![id.as_str()], |r| Ok((r.text(0)?,r.i64(1)?,r.i64(2)?,r.text(3)?)),
        ).await.unwrap().unwrap();
        assert_eq!(
            carrier,
            (
                "completed".into(),
                4,
                3,
                r#"{"queue_summary":"kept"}"#.into()
            )
        );
        store::request_rescore(db, &owner, "v1", 100).await.unwrap();
        let first = store::claim(db, &id, 100, 10).await.unwrap().unwrap();
        assert!(store::claim(db, &id, 101, 10).await.unwrap().is_none());
        store::request_rescore(db, &owner, "v1", 102).await.unwrap();
        store::release(db, &first, 103, 0, "saved").await.unwrap();
        let second = store::claim(db, &id, 103, 10).await.unwrap().unwrap();
        assert_eq!(second.progress, "saved");
        store::release(db, &first, 104, 0, "stale").await.unwrap();
        store::release(db, &second, 104, 0, "newer").await.unwrap();
        store::request_rescore(db, &owner, "v2", 105).await.unwrap();
        store::request_rescore(db, &owner, "v3", 106).await.unwrap();
        assert!(store::claim(db, &id, 1899, 10).await.unwrap().is_none());
        let newest = store::claim(db, &id, 1900, 10).await.unwrap().unwrap();
        assert_eq!(newest.generation, 3);
        assert_eq!(newest.progress, "{}");
        db.execute("INSERT INTO queue_placements(id,owner_key,job_id,status,context_version,applied_at) VALUES('full',?1,?2,'applied','v1',100)",
            params![owner.key(),id.as_str()]).await.unwrap();
        db.execute_script(
            "INSERT INTO queue_placement_jobs(id,kind) VALUES('insert','insertion');",
        )
        .await
        .unwrap();
        db.execute("INSERT INTO queue_placements(id,owner_key,job_id,status,context_version,applied_at) VALUES('new-filing',?1,'insert','applied','v3',200)",
            params![owner.key()]).await.unwrap();
        assert_eq!(
            applied_rescore_context(db, &owner.key())
                .await
                .unwrap()
                .as_deref(),
            Some("v1")
        );
        db.execute("INSERT INTO queue_placements(id,owner_key,job_id,status,context_version,applied_at) VALUES('full-new',?1,?2,'applied','v2',100)",
            params![owner.key(),id.as_str()]).await.unwrap();
        assert_eq!(
            applied_rescore_context(db, &owner.key())
                .await
                .unwrap()
                .as_deref(),
            Some("v2")
        );
        assert_eq!(
            ranked_or_baseline_context(db, &owner, "ignored", 1901)
                .await
                .unwrap(),
            "v2"
        );
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {APPLIED_RESCORE_CONTEXT_SQL}"),
                params![id],
                |r| r.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        store::cancel_rescore(db, &owner, "v2", 1901).await.unwrap();
        store::release(db, &newest, 1902, 0, "stale").await.unwrap();
        assert!(store::claim(db, &newest.id, 4000, 10)
            .await
            .unwrap()
            .is_none());
        let cancelled = db.query_opt(
            "SELECT state,progress,last_rescore_started_at,generation FROM queue_placement_jobs WHERE id=?1",
            params![newest.id.as_str()],
            |r| Ok((r.text(0)?,r.text(1)?,r.i64(2)?,r.i64(3)?)),
        ).await.unwrap().unwrap();
        assert_eq!(
            cancelled,
            ("cancelled".into(), "{}".into(), 1900, newest.generation + 1)
        );
        store::request_rescore(db, &owner, "v4", 1903)
            .await
            .unwrap();
        assert!(store::claim(db, &newest.id, 3699, 10)
            .await
            .unwrap()
            .is_none());
        assert!(store::claim(db, &newest.id, 3700, 10)
            .await
            .unwrap()
            .is_some());
        let owner_plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {}", queue::PLACEMENT_CONTEXT_OWNERS_SQL),
                (),
                |r| r.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        assert!(
            owner_plan.contains("COVERING INDEX idx_run_queue_owner"),
            "{owner_plan}"
        );
        assert!(
            owner_plan.contains("sqlite_autoindex_queue_position_locks_1"),
            "{owner_plan}"
        );
        assert!(
            !owner_plan.contains("SCAN ") && !cairn_core_base::storage::plan_has_sort(&owner_plan),
            "{owner_plan}"
        );
        db.execute("INSERT INTO run_queue(execution_id,issue_id,rank,added_at,owner_key) VALUES('ghost','ghost',1,1,?1)",
            params![owner.key()]).await.unwrap();
        let active = store::claim(db, &newest.id, 3731, 10)
            .await
            .unwrap()
            .unwrap();
        assert!(
            queue::placement_job_snapshot_for_test(&orch, &owner, &active)
                .await
                .is_err()
        );
        store::release(db, &active, 3732, 60, "{}").await.unwrap();
        assert!(store::claim(db, &newest.id, 3791, 10)
            .await
            .unwrap()
            .is_none());
        db.execute("DELETE FROM run_queue WHERE execution_id='ghost'", ())
            .await
            .unwrap();
        let orphan = store::claim(db, &newest.id, 3792, 10)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            work(&orch, &orphan, (Instant::now() + SLICE).into())
                .await
                .unwrap(),
            Step::Done((true, _, _))
        ));
        store::release(db, &orphan, 3793, 0, "late").await.unwrap();
        let terminal = db.query_opt(
            "SELECT state,generation,last_rescore_started_at,progress FROM queue_placement_jobs WHERE id=?1",
            params![newest.id.as_str()], |r| Ok((r.text(0)?,r.i64(1)?,r.i64(2)?,r.text(3)?)),
        ).await.unwrap().unwrap();
        assert_eq!(
            terminal,
            ("cancelled".into(), orphan.generation + 1, 3700, "{}".into())
        );
        let seek = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {}", queue::PLACEMENT_OWNER_EXISTS_SQL),
                params![owner.key()],
                |r| r.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        eprintln!("owner existence plan: {seek}");
        assert!(
            seek.contains("COVERING INDEX idx_run_queue_owner"),
            "{seek}"
        );
        assert!(
            !seek.contains("SCAN ") && !cairn_core_base::storage::plan_has_sort(&seek),
            "{seek}"
        );
        store::request_rescore(db, &owner, "v4", 3794)
            .await
            .unwrap();
        assert!(store::claim(db, &newest.id, 5499, 10)
            .await
            .unwrap()
            .is_none());
        assert!(store::claim(db, &newest.id, 5500, 10)
            .await
            .unwrap()
            .is_some());
        db.execute_script(
            r#"INSERT INTO queue_comparisons(id,payload) VALUES
            ('000-valid','{"outcome":"before"}'),
            ('zzz-unavailable','{"outcome":"unavailable"}');"#,
        )
        .await
        .unwrap();
        let cached = db
            .query_opt(CACHED_COMPARISON_SQL, params!["", "", "", "", ""], |r| {
                r.text(0)
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cached, r#"{"outcome":"before"}"#);
        let cache_plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {CACHED_COMPARISON_SQL}"),
                params!["", "", "", "", ""],
                |r| r.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        eprintln!("comparison cache plan: {cache_plan}");
        assert!(
            cache_plan.contains("idx_queue_comparisons_context"),
            "{cache_plan}"
        );
        assert!(
            !cache_plan.contains("SCAN ") && !cairn_core_base::storage::plan_has_sort(&cache_plan),
            "{cache_plan}"
        );
        assert!(plan.contains("idx_queue_placements_job"), "{plan}");
        assert!(
            !plan.contains("SCAN ") && !cairn_core_base::storage::plan_has_sort(&plan),
            "{plan}"
        );
    }
    #[test]
    fn reinsertion_is_resumable_and_ties_follow_the_compared_entry() {
        let mut p = Progress::start(
            "key".into(),
            vec!["a".into(), "b".into(), "c".into()],
            None,
            Default::default(),
        );
        assert_eq!(p.next(), Some(("b".into(), "a".into())));
        p.accept(Comparison::Before);
        let json = serde_json::to_string(&p).unwrap();
        let mut p: Progress = serde_json::from_str(&json).unwrap();
        assert_eq!(p.next(), Some(("c".into(), "a".into())));
        p.accept(Comparison::Tie);
        assert_eq!(p.next(), None);
        assert_eq!(p.sorted, ["b", "a", "c"]);
    }
    #[test]
    fn unavailable_does_not_advance_binary_search() {
        let mut p = Progress::start(
            "key".into(),
            vec!["a".into(), "b".into(), "new".into()],
            Some("new"),
            Default::default(),
        );
        let pair = p.next();
        p.accept(Comparison::Unavailable);
        assert_eq!(p.next(), pair);
        p.accept(Comparison::Before);
        p.accept(Comparison::Before);
        assert_eq!(p.next(), None);
        assert_eq!(p.sorted, ["new", "a", "b"]);
    }
    #[test]
    fn a_rescore_compares_only_within_a_band() {
        let tiers = [("lo1", 0), ("hi1", 1), ("lo2", 0), ("hi2", 1)]
            .into_iter()
            .map(|(id, t)| {
                (
                    id.to_string(),
                    cairn_core::execution::placement::projection::FactTier {
                        head: Default::default(),
                        demand: t,
                        support: Default::default(),
                    },
                )
            })
            .collect();
        let mut p = Progress::start(
            "key".into(),
            vec!["lo1".into(), "hi1".into(), "lo2".into(), "hi2".into()],
            None,
            tiers,
        );
        assert_eq!(p.next(), Some(("lo2".into(), "lo1".into())));
        p.accept(Comparison::Before);
        assert_eq!(p.next(), Some(("hi2".into(), "hi1".into())));
        p.accept(Comparison::Before);
        assert_eq!(p.next(), None);
        assert_eq!(p.sorted, ["hi2", "hi1", "lo2", "lo1"]);
    }
    #[test]
    fn integer_tiers_restart_even_when_the_snapshot_key_matches() {
        let legacy = r#"{"key":"same","sorted":["old"],"remaining":[],"subject":null,"lo":0,"hi":0,"tiers":{"old":1}}"#;
        let mut progress = Progress::restore(
            legacy,
            "same".into(),
            vec!["a".into(), "b".into()],
            None,
            Default::default(),
        );
        assert_eq!(progress.next(), Some(("b".into(), "a".into())));
        let tier = cairn_core::execution::placement::projection::FactTier {
            head: Default::default(),
            demand: 1,
            support: "1/3".parse().unwrap(),
        };
        progress.tiers.insert("a".into(), tier);
        let json = serde_json::to_string(&progress).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&json).unwrap()["tiers"]["a"],
            serde_json::json!({"demand":1,"support":"1/3"})
        );
        let restored = Progress::restore(&json, "same".into(), vec![], None, Default::default());
        assert_eq!(restored.sorted, progress.sorted);
        assert_eq!(restored.subject, progress.subject);
    }
}
