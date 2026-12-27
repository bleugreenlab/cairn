use super::message_replacements::JournalPosition;
use super::{DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RolloverTrigger {
    Window,
    Idle,
}

impl RolloverTrigger {
    pub fn as_str(self) -> &'static str {
        match self {
            RolloverTrigger::Window => "window",
            RolloverTrigger::Idle => "idle",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolloverEdge {
    pub position: JournalPosition,
    pub event_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewRollover {
    pub id: String,
    pub job_id: String,
    pub source_session_id: String,
    pub trigger: RolloverTrigger,
    pub from: RolloverEdge,
    pub through: RolloverEdge,
    pub through_turn_id: String,
    pub history_revision: i64,
    pub backend: String,
    pub model: Option<String>,
    pub account_id: Option<String>,
    pub idle_secs: Option<i64>,
    pub measure_only: bool,
    pub created_at: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct RolloverCost {
    pub latency_ms: i64,
    pub input_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub cost_usd: Option<f64>,
    pub refused_calls: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Measured {
    pub attempts: i64,
    pub readings: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rollover {
    pub id: String,
    pub job_id: String,
    pub source_session_id: String,
    pub successor_session_id: Option<String>,
    pub from: RolloverEdge,
    pub through: RolloverEdge,
    pub through_turn_id: String,
    pub summary: String,
}

// WHY: a run on another session before the source session began was carried in by that session's
// seed, so it is covered; filtering the range to the source session would drop it.
pub fn unseen_runs<'a>(
    source_session_id: &str,
    from: JournalPosition,
    through: JournalPosition,
    job_runs: impl IntoIterator<Item = (i64, Option<&'a str>)>,
) -> Vec<i64> {
    let job_runs: Vec<_> = job_runs.into_iter().collect();
    // WHY: the source session's first run may hold no events, which leaves it before the range.
    let began = job_runs
        .iter()
        .filter(|(_, session)| *session == Some(source_session_id))
        .map(|(run_seq, _)| *run_seq)
        .min();
    job_runs
        .into_iter()
        .filter(|(run_seq, _)| (from.run_seq..=through.run_seq).contains(run_seq))
        .filter(|(run_seq, session)| match session {
            Some(session) => {
                *session != source_session_id && began.is_some_and(|began| *run_seq > began)
            }
            None => true,
        })
        .map(|(run_seq, _)| run_seq)
        .collect()
}

const COLUMNS: &str = "id, job_id, source_session_id, successor_session_id,
    from_run_seq, from_sequence, from_event_id,
    through_run_seq, through_sequence, through_event_id, through_turn_id, summary";

fn rollover_from_row(row: &crate::turso::Row) -> DbResult<Rollover> {
    let edge = |at: usize| -> DbResult<RolloverEdge> {
        Ok(RolloverEdge {
            position: JournalPosition {
                run_seq: row.i64(at)?,
                sequence: row.i64(at + 1)?,
            },
            event_id: row.text(at + 2)?,
        })
    };
    Ok(Rollover {
        id: row.text(0)?,
        job_id: row.text(1)?,
        source_session_id: row.text(2)?,
        successor_session_id: row.opt_text(3)?,
        from: edge(4)?,
        through: edge(7)?,
        through_turn_id: row.text(10)?,
        summary: row.text(11)?,
    })
}

pub async fn begin(db: &LocalDb, new: &NewRollover) -> DbResult<bool> {
    let written = db
        .execute(
            "INSERT OR IGNORE INTO session_rollovers (
                 id, job_id, source_session_id, status, trigger,
                 from_run_seq, from_sequence, from_event_id,
                 through_run_seq, through_sequence, through_event_id, through_turn_id,
                 history_revision, backend, model, account_id, created_at, idle_secs, measure_only)
             SELECT ?1, ?2, ?3, 'pending', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16,
                    ?17, ?18
             WHERE NOT EXISTS (
                 SELECT 1 FROM session_rollovers
                 WHERE job_id = ?2 AND source_session_id = ?3
                   AND (through_run_seq > ?8 OR (through_run_seq = ?8 AND through_sequence >= ?9)))",
            params![
                new.id.as_str(),
                new.job_id.as_str(),
                new.source_session_id.as_str(),
                new.trigger.as_str(),
                new.from.position.run_seq,
                new.from.position.sequence,
                new.from.event_id.as_str(),
                new.through.position.run_seq,
                new.through.position.sequence,
                new.through.event_id.as_str(),
                new.through_turn_id.as_str(),
                new.history_revision,
                new.backend.as_str(),
                new.model.as_deref(),
                new.account_id.as_deref(),
                new.created_at,
                new.idle_secs,
                i64::from(new.measure_only),
            ],
        )
        .await?;
    Ok(written == 1)
}

pub async fn settle(
    db: &LocalDb,
    id: &str,
    outcome: Result<&str, &str>,
    cost: RolloverCost,
    now: i64,
) -> DbResult<bool> {
    let (status, summary, failure) = match outcome {
        Ok(summary) => ("ready", Some(summary), None),
        Err(failure) => ("failed", None, Some(failure)),
    };
    let changed = db
        .execute(
            "UPDATE session_rollovers
             SET status = ?2, summary = ?3, failure = ?4, latency_ms = ?5, input_tokens = ?6,
                 cached_tokens = ?7, output_tokens = ?8, cost_usd = ?9, settled_at = ?10,
                 refused_calls = ?11
             WHERE id = ?1 AND status = 'pending'",
            params![
                id,
                status,
                summary,
                failure,
                cost.latency_ms,
                cost.input_tokens,
                cost.cached_tokens,
                cost.output_tokens,
                cost.cost_usd,
                now,
                cost.refused_calls,
            ],
        )
        .await?;
    Ok(changed == 1)
}

pub async fn fail_interrupted(db: &LocalDb, now: i64) -> DbResult<u64> {
    db.execute(
        "UPDATE session_rollovers
         SET status = 'failed', failure = 'Cairn stopped before the snapshot finished', settled_at = ?1
         WHERE status = 'pending'",
        params![now],
    )
    .await
}

// WHY: a launch that failed after its seed was stored composes that seed again, and must find the
// handoff already applied to it.
pub async fn seeding_handoff(
    db: &LocalDb,
    job_id: &str,
    source_session_id: &str,
) -> DbResult<Option<Rollover>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM session_rollovers
             WHERE job_id = ?1 AND source_session_id = ?2 AND status IN ('ready', 'applied')
               AND measure_only = 0
             ORDER BY status = 'applied' DESC, through_run_seq DESC, through_sequence DESC LIMIT 1"
        ),
        (job_id.to_string(), source_session_id.to_string()),
        rollover_from_row,
    )
    .await
}

// WHY: a refused call is followed by a second request that reads the first from cache, so its
// row can show a hit the parent's cache never gave.
pub async fn measured(db: &LocalDb, backend: &str, trigger: RolloverTrigger) -> DbResult<Measured> {
    db.query_one(
        "SELECT COUNT(*),
                COUNT(CASE WHEN status = 'pending'
                             OR (cached_tokens IS NOT NULL AND refused_calls = 0) THEN 1 END)
         FROM session_rollovers
         WHERE backend = ?1 AND trigger = ?2 AND measure_only = 1",
        (backend.to_string(), trigger.as_str().to_string()),
        |row| {
            Ok(Measured {
                attempts: row.i64(0)?,
                readings: row.i64(1)?,
            })
        },
    )
    .await
}

pub async fn attempted_through(
    db: &LocalDb,
    job_id: &str,
    source_session_id: &str,
    through: JournalPosition,
) -> DbResult<bool> {
    Ok(db
        .query_opt_i64(
            "SELECT 1 FROM session_rollovers
             WHERE job_id = ?1 AND source_session_id = ?2
               AND (through_run_seq > ?3 OR (through_run_seq = ?3 AND through_sequence >= ?4))
             LIMIT 1",
            params![job_id, source_session_id, through.run_seq, through.sequence],
        )
        .await?
        .is_some())
}

pub async fn window_handoff_ready(
    db: &LocalDb,
    job_id: &str,
    source_session_id: &str,
) -> DbResult<bool> {
    Ok(db
        .query_opt_i64(
            "SELECT 1 FROM session_rollovers
             WHERE job_id = ?1 AND source_session_id = ?2 AND status = 'ready'
               AND trigger = 'window' AND measure_only = 0
             LIMIT 1",
            (job_id.to_string(), source_session_id.to_string()),
        )
        .await?
        .is_some())
}

pub async fn applied_for_job(db: &LocalDb, job_id: &str) -> DbResult<Vec<Rollover>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM session_rollovers
             WHERE job_id = ?1 AND status = 'applied'
             ORDER BY through_run_seq, through_sequence"
        ),
        (job_id.to_string(),),
        rollover_from_row,
    )
    .await
}

pub async fn apply_conn(
    conn: &TrackedConnection,
    id: &str,
    successor_session_id: &str,
    now: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE session_rollovers
             SET status = 'applied', successor_session_id = ?2, applied_at = ?3
             WHERE id = ?1 AND measure_only = 0
               AND ((status = 'applied' AND successor_session_id = ?2)
                    OR (status = 'ready' AND source_session_id NOT IN (
                        SELECT source_session_id FROM session_rollovers WHERE status = 'applied')))",
            params![id, successor_session_id, now],
        )
        .await?;
    Ok(changed == 1)
}

// WHY: a cut whose event has no stored position cannot be shown to follow any range, so it
// retires them all.
pub async fn retire_rolled_back_conn(
    conn: &TrackedConnection,
    job_id: &str,
    cut_event_id: &str,
) -> DbResult<u64> {
    Ok(conn
        .execute(
            "UPDATE session_rollovers
             SET status = 'retired', retired_at = CAST(strftime('%s', 'now') AS INTEGER)
             WHERE job_id = ?1 AND status IN ('pending', 'ready', 'applied')
               AND NOT EXISTS (
                   SELECT 1 FROM events e JOIN runs r ON r.id = e.run_id
                   WHERE e.id = ?2
                     AND (r.run_seq > through_run_seq
                          OR (r.run_seq = through_run_seq AND e.sequence > through_sequence)))",
            params![job_id, cut_event_id],
        )
        .await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, TEST_PROJECT_SQL};

    async fn fixture(name: &str) -> LocalDb {
        let db = migrated_test_db(name).await;
        db.execute_script(TEST_PROJECT_SQL).await.unwrap();
        db.execute_script(
            "INSERT INTO jobs (id, project_id, status, created_at, updated_at)
             VALUES ('j', 'project', 'running', 1, 1);
             INSERT INTO runs (id, job_id, project_id, status, run_seq, created_at, updated_at)
             VALUES ('r1', 'j', 'project', 'exited', 1, 1, 1),
                    ('r2', 'j', 'project', 'exited', 2, 2, 2);
             INSERT INTO events (id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('e1-5', 'r1', 5, 1, 'assistant', '{}', 1),
                    ('e1-9', 'r1', 9, 1, 'assistant', '{}', 1),
                    ('e1-10', 'r1', 10, 1, 'assistant', '{}', 1),
                    ('e2-0', 'r2', 0, 2, 'assistant', '{}', 2);",
        )
        .await
        .unwrap();
        db
    }

    fn edge(run_seq: i64, sequence: i64) -> RolloverEdge {
        RolloverEdge {
            position: JournalPosition { run_seq, sequence },
            event_id: format!("e{run_seq}-{sequence}"),
        }
    }

    fn snapshot(id: &str, through: RolloverEdge) -> NewRollover {
        NewRollover {
            id: id.into(),
            job_id: "j".into(),
            source_session_id: "s1".into(),
            trigger: RolloverTrigger::Window,
            from: edge(1, 0),
            through,
            through_turn_id: "t1".into(),
            history_revision: 0,
            backend: "claude".into(),
            model: None,
            account_id: None,
            idle_secs: None,
            measure_only: false,
            created_at: 10,
        }
    }

    async fn status(db: &LocalDb, id: &str) -> String {
        db.query_one(
            "SELECT status FROM session_rollovers WHERE id = ?1",
            (id.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    async fn ready(db: &LocalDb, id: &str, through: RolloverEdge) {
        assert!(begin(db, &snapshot(id, through)).await.unwrap());
        assert!(settle(db, id, Ok("handoff"), RolloverCost::default(), 11)
            .await
            .unwrap());
    }

    async fn retire(db: &LocalDb, cut: &str) {
        let cut = cut.to_string();
        db.write(move |conn| {
            let cut = cut.clone();
            Box::pin(async move { retire_rolled_back_conn(conn, "j", &cut).await })
        })
        .await
        .unwrap();
    }

    #[test]
    fn a_range_leaves_out_only_the_runs_its_session_never_saw() {
        let unseen = |from: i64, through: i64, runs: &[(i64, Option<&'static str>)]| {
            unseen_runs(
                "s",
                edge(from, 0).position,
                edge(through, 9).position,
                runs.iter().copied(),
            )
        };
        let returned = [
            (1, Some("s")),
            (2, Some("other")),
            (3, None),
            (4, Some("s")),
            (5, Some("other")),
        ];
        assert_eq!(unseen(1, 4, &returned), vec![2, 3]);
        assert_eq!(
            unseen(2, 4, &returned),
            vec![2, 3],
            "the session began in a run without events, before the range"
        );
        let carried = [
            (1, Some("before")),
            (2, Some("before")),
            (3, None),
            (4, Some("s")),
        ];
        assert_eq!(
            unseen(2, 4, &carried),
            vec![3],
            "the seed carried the earlier session's turns over"
        );
    }

    #[tokio::test]
    async fn a_session_has_one_pending_snapshot_and_none_it_does_not_need() {
        let db = fixture("rollover-begin").await;
        assert!(begin(&db, &snapshot("a", edge(1, 5))).await.unwrap());
        assert!(!begin(&db, &snapshot("b", edge(1, 9))).await.unwrap());
        assert!(settle(&db, "a", Ok("first"), RolloverCost::default(), 11)
            .await
            .unwrap());
        assert!(!begin(&db, &snapshot("c", edge(1, 5))).await.unwrap());
        assert!(begin(&db, &snapshot("failed", edge(1, 6))).await.unwrap());
        assert!(
            settle(&db, "failed", Err("refused"), RolloverCost::default(), 11)
                .await
                .unwrap()
        );
        assert!(!begin(&db, &snapshot("again", edge(1, 6))).await.unwrap());
        for (sequence, attempted) in [(5, true), (6, true), (7, false)] {
            let through = edge(1, sequence).position;
            assert_eq!(
                attempted_through(&db, "j", "s1", through).await.unwrap(),
                attempted,
                "through {sequence}"
            );
        }
        ready(&db, "d", edge(1, 9)).await;
        let found = seeding_handoff(&db, "j", "s1").await.unwrap().unwrap();
        assert_eq!((found.id.as_str(), found.through), ("d", edge(1, 9)));
    }

    #[tokio::test]
    async fn only_a_ready_handoff_is_offered_or_applied() {
        let db = fixture("rollover-apply").await;
        assert!(begin(&db, &snapshot("a", edge(1, 5))).await.unwrap());
        assert_eq!(seeding_handoff(&db, "j", "s1").await.unwrap(), None);
        assert!(
            settle(&db, "a", Err("refused"), RolloverCost::default(), 11)
                .await
                .unwrap()
        );
        assert_eq!(seeding_handoff(&db, "j", "s1").await.unwrap(), None);
        ready(&db, "b", edge(1, 9)).await;
        assert!(applied_for_job(&db, "j").await.unwrap().is_empty());
        let applied = db
            .write(|conn| {
                Box::pin(async move {
                    Ok((
                        apply_conn(conn, "a", "s2", 12).await?,
                        apply_conn(conn, "b", "s2", 12).await?,
                        apply_conn(conn, "b", "s3", 13).await?,
                    ))
                })
            })
            .await
            .unwrap();
        assert_eq!(applied, (false, true, false));
        let retried = db
            .write(|conn| Box::pin(async move { apply_conn(conn, "b", "s2", 14).await }))
            .await
            .unwrap();
        assert!(retried, "the same session may be seeded again");
        let offered = seeding_handoff(&db, "j", "s1").await.unwrap().unwrap();
        assert_eq!(offered.id, "b");
        let live = applied_for_job(&db, "j").await.unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].successor_session_id.as_deref(), Some("s2"));
        assert_eq!(live[0].summary, "handoff");
    }

    #[tokio::test]
    async fn a_measure_only_snapshot_is_counted_but_never_used() {
        let db = fixture("rollover-measure").await;
        let measured_row = |id: &str, sequence: i64| NewRollover {
            backend: "codex".into(),
            measure_only: true,
            ..snapshot(id, edge(1, sequence))
        };
        assert!(begin(&db, &measured_row("a", 5)).await.unwrap());
        let count = || measured(&db, "codex", RolloverTrigger::Window);
        let taken = |attempts, readings| Measured { attempts, readings };
        assert_eq!(
            count().await.unwrap(),
            taken(1, 1),
            "one under way holds its place"
        );
        let cost = RolloverCost {
            input_tokens: Some(100),
            cached_tokens: Some(90),
            ..RolloverCost::default()
        };
        assert!(settle(&db, "a", Ok("handoff"), cost, 11).await.unwrap());
        assert!(begin(&db, &measured_row("b", 9)).await.unwrap());
        assert!(
            settle(&db, "b", Err("refused"), RolloverCost::default(), 12)
                .await
                .unwrap()
        );
        assert_eq!(
            count().await.unwrap(),
            taken(2, 1),
            "a failure is no reading"
        );
        assert!(begin(&db, &measured_row("c", 10)).await.unwrap());
        let refused = RolloverCost {
            refused_calls: 1,
            ..cost
        };
        assert!(settle(&db, "c", Ok("handoff"), refused, 13).await.unwrap());
        assert_eq!(
            count().await.unwrap(),
            taken(3, 1),
            "a refused call hides what the parent's cache gave"
        );
        assert_eq!(
            measured(&db, "codex", RolloverTrigger::Idle).await.unwrap(),
            taken(0, 0)
        );
        assert_eq!(seeding_handoff(&db, "j", "s1").await.unwrap(), None);
        assert!(!window_handoff_ready(&db, "j", "s1").await.unwrap());
        let applied = db
            .write(|conn| Box::pin(async move { apply_conn(conn, "a", "s2", 13).await }))
            .await
            .unwrap();
        assert!(!applied);
    }

    #[tokio::test]
    async fn an_edit_retires_a_handoff_only_at_or_before_its_end() {
        for (cut, expected) in [
            ("e1-5", "retired"),
            ("e1-9", "retired"),
            ("e1-10", "ready"),
            ("e2-0", "ready"),
            ("missing", "retired"),
        ] {
            let db = fixture(&format!("rollover-retire-{cut}")).await;
            ready(&db, "a", edge(1, 9)).await;
            retire(&db, cut).await;
            assert_eq!(status(&db, "a").await, expected, "cut at {cut}");
        }
    }

    #[tokio::test]
    async fn a_snapshot_retired_or_interrupted_while_pending_never_becomes_ready() {
        let db = fixture("rollover-pending").await;
        assert!(begin(&db, &snapshot("a", edge(1, 9))).await.unwrap());
        retire(&db, "e1-5").await;
        assert!(!settle(&db, "a", Ok("late"), RolloverCost::default(), 11)
            .await
            .unwrap());
        assert_eq!(status(&db, "a").await, "retired");
        assert!(begin(&db, &snapshot("b", edge(1, 10))).await.unwrap());
        assert_eq!(fail_interrupted(&db, 12).await.unwrap(), 1);
        assert_eq!(status(&db, "b").await, "failed");
        assert_eq!(status(&db, "a").await, "retired");
    }
}
