use cairn_db::turso::params;

use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionTrigger {
    Expiry,
    Capacity,
    Manual,
    UnconfirmedStart,
}

impl CompactionTrigger {
    pub fn as_db(self) -> &'static str {
        match self {
            CompactionTrigger::Expiry => "expiry",
            CompactionTrigger::Capacity => "capacity",
            CompactionTrigger::Manual => "manual",
            CompactionTrigger::UnconfirmedStart => "unconfirmed_start",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildMark {
    pub child_issue_id: String,
    pub child_issue_uri: String,
    pub child_title: String,
    pub final_status: String,
    pub marked_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntrySource {
    Child,
    Interstitial,
}

impl EntrySource {
    pub fn as_db(self) -> &'static str {
        match self {
            EntrySource::Child => "child",
            EntrySource::Interstitial => "interstitial",
        }
    }

    fn from_db(value: &str) -> Option<Self> {
        match value {
            "child" => Some(EntrySource::Child),
            "interstitial" => Some(EntrySource::Interstitial),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TocEntry {
    pub source: EntrySource,
    pub overview: String,
    pub content_uri: String,
    pub child_issue_id: Option<String>,
    pub start_block: i64,
    pub end_block: i64,
    pub start_turn_id: Option<String>,
    pub end_turn_id: Option<String>,
}

impl TocEntry {
    pub fn dedupe_key(&self) -> (&str, i64, i64) {
        (&self.content_uri, self.start_block, self.end_block)
    }
}

#[derive(Debug, Clone)]
pub struct AppliedCompaction {
    pub trigger: CompactionTrigger,
    pub source_session_id: String,
    pub entries: Vec<TocEntry>,
    pub seed_bytes: i64,
    pub source_bytes: i64,
    pub candidate_bytes: i64,
    pub compacted_through_block: Option<i64>,
    pub recency_start_block: i64,
    pub consumed_child_issue_ids: Vec<String>,
    pub minted_eras: Vec<EraMint>,
    pub record_bytes: i64,
    pub record_sections: RecordSections,
    pub prefix_bytes: Option<i64>,
    pub eras_through_seq: Option<i64>,
    pub history_revision: i64,
}

#[derive(Debug, Clone, Default)]
pub struct AppliedToc {
    pub entries: Vec<TocEntry>,
    pub history_revision: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct RecordSections {
    pub intent: i64,
    pub journal: i64,
    pub headlines: i64,
    pub tenets_awaiting: i64,
    pub tenets_full: i64,
    pub tenets_related: i64,
    pub tenets_index: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EraMint {
    pub start_block: i64,
    pub end_block: i64,
    pub started_at: i64,
    pub ended_at: i64,
    pub summary: String,
    pub children: Vec<ChildMark>,
}

pub async fn mark_child_terminal(db: &LocalDb, job_id: &str, mark: &ChildMark) -> DbResult<()> {
    db.execute(
        "INSERT INTO thread_compaction_marks (
             job_id, child_issue_id, child_issue_uri, child_title, final_status, marked_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT (job_id, child_issue_id) DO NOTHING",
        params![
            job_id,
            mark.child_issue_id.as_str(),
            mark.child_issue_uri.as_str(),
            mark.child_title.as_str(),
            mark.final_status.as_str(),
            mark.marked_at
        ],
    )
    .await
    .map(|_| ())
}

pub async fn unconsumed_marks(
    db: &LocalDb,
    job_id: &str,
    current_session_id: &str,
) -> DbResult<Vec<ChildMark>> {
    db.query_all(
        "SELECT m.child_issue_id, m.child_issue_uri, m.child_title, m.final_status, m.marked_at
         FROM thread_compaction_marks m
         LEFT JOIN thread_compactions c
           ON c.job_id = m.job_id AND c.generation = m.consumed_generation
         WHERE m.job_id = ?1
           AND (m.consumed_generation IS NULL OR c.source_session_id = ?2)
         ORDER BY m.marked_at ASC, m.child_issue_id ASC",
        params![job_id.to_string(), current_session_id.to_string()],
        |row| {
            Ok(ChildMark {
                child_issue_id: row.text(0)?,
                child_issue_uri: row.text(1)?,
                child_title: row.text(2)?,
                final_status: row.text(3)?,
                marked_at: row.i64(4)?,
            })
        },
    )
    .await
}

pub async fn latest_applied_generation(
    db: &LocalDb,
    job_id: &str,
    current_session_id: &str,
) -> DbResult<Option<i64>> {
    db.query_opt_i64(
        "SELECT MAX(generation) FROM thread_compactions
         WHERE job_id = ?1 AND source_session_id <> ?2",
        params![job_id.to_string(), current_session_id.to_string()],
    )
    .await
}

pub async fn applied_entries(
    db: &LocalDb,
    job_id: &str,
    current_session_id: &str,
) -> DbResult<AppliedToc> {
    let history_revision = db
        .query_opt_i64(
            "SELECT history_revision FROM thread_compactions
             WHERE job_id = ?1 AND source_session_id <> ?2
             ORDER BY generation DESC LIMIT 1",
            params![job_id.to_string(), current_session_id.to_string()],
        )
        .await?
        .unwrap_or(0);
    let entries = db
        .query_all(
            "SELECT source_kind, overview, content_uri, child_issue_id,
                start_block, end_block, start_turn_id, end_turn_id
         FROM thread_compaction_entries
         WHERE job_id = ?1
           AND generation = (
               SELECT MAX(generation) FROM thread_compactions
               WHERE job_id = ?1 AND source_session_id <> ?2
           )
         ORDER BY position ASC",
            params![job_id.to_string(), current_session_id.to_string()],
            |row| {
                let kind = row.text(0)?;
                Ok(TocEntry {
                    source: EntrySource::from_db(&kind).unwrap_or(EntrySource::Interstitial),
                    overview: row.text(1)?,
                    content_uri: row.text(2)?,
                    child_issue_id: row.opt_text(3)?,
                    start_block: row.i64(4)?,
                    end_block: row.i64(5)?,
                    start_turn_id: row.opt_text(6)?,
                    end_turn_id: row.opt_text(7)?,
                })
            },
        )
        .await?;
    Ok(AppliedToc {
        entries,
        history_revision,
    })
}

pub async fn persist_generation(
    db: &LocalDb,
    job_id: &str,
    applied: &AppliedCompaction,
    now: i64,
) -> DbResult<i64> {
    let job_id = job_id.to_string();
    let applied = applied.clone();
    db.write(move |conn| {
        let job_id = job_id.clone();
        let applied = applied.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE thread_compaction_marks SET consumed_generation = NULL
                 WHERE job_id = ?1 AND consumed_generation IN (
                     SELECT generation FROM thread_compactions
                     WHERE job_id = ?1 AND source_session_id = ?2
                 )",
                params![job_id.as_str(), applied.source_session_id.as_str()],
            )
            .await?;
            conn.execute(
                "DELETE FROM thread_compaction_entries
                 WHERE job_id = ?1 AND generation IN (
                     SELECT generation FROM thread_compactions
                     WHERE job_id = ?1 AND source_session_id = ?2
                 )",
                params![job_id.as_str(), applied.source_session_id.as_str()],
            )
            .await?;
            conn.execute(
                "DELETE FROM thread_compactions WHERE job_id = ?1 AND source_session_id = ?2",
                params![job_id.as_str(), applied.source_session_id.as_str()],
            )
            .await?;

            let mut rows = conn
                .query(
                    "SELECT COALESCE(MAX(generation), 0) + 1 FROM thread_compactions WHERE job_id = ?1",
                    params![job_id.as_str()],
                )
                .await?;
            let generation = match rows.next().await? {
                Some(row) => row.i64(0)?,
                None => 1,
            };

            let mut era_seq_rows = conn
                .query(
                    "SELECT COALESCE(MAX(seq), 0) FROM thread_eras WHERE job_id = ?1",
                    params![job_id.as_str()],
                )
                .await?;
            let mut eras_through_seq = era_seq_rows.next().await?
                .map(|row| row.i64(0)).transpose()?.unwrap_or(0);
            for mint in &applied.minted_eras {
                eras_through_seq += 1;
                conn.execute(
                    "INSERT INTO thread_eras (
                         job_id, seq, start_block, end_block, started_at, ended_at,
                         summary, summary_status, minted_generation, created_at,
                         history_revision
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'fallback', ?8, ?9, ?10)",
                    params![job_id.as_str(), eras_through_seq, mint.start_block, mint.end_block,
                        mint.started_at, mint.ended_at, mint.summary.as_str(),
                        generation, now, applied.history_revision],
                ).await?;
                for child in &mint.children {
                    conn.execute(
                        "INSERT INTO thread_era_children (
                             job_id, era_seq, child_issue_id, child_issue_uri,
                             child_title, final_status
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                        params![job_id.as_str(), eras_through_seq, child.child_issue_id.as_str(),
                            child.child_issue_uri.as_str(), child.child_title.as_str(),
                            child.final_status.as_str()],
                    ).await?;
                }
            }

            let record_sections_json = serde_json::to_string(&applied.record_sections)
                .expect("record sections serialize");
            conn.execute(
                "INSERT INTO thread_compactions (
                     job_id, generation, source_session_id, compacted_through_block,
                     recency_start_block, seed_bytes, source_bytes, candidate_bytes,
                     trigger, created_at, arc_bytes, eras_through_seq,
                     prefix_bytes, record_sections_json, history_revision
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                params![
                    job_id.as_str(),
                    generation,
                    applied.source_session_id.as_str(),
                    applied.compacted_through_block,
                    applied.recency_start_block,
                    applied.seed_bytes,
                    applied.source_bytes,
                    applied.candidate_bytes,
                    applied.trigger.as_db(),
                    now,
                    applied.record_bytes,
                    applied.eras_through_seq.unwrap_or(eras_through_seq),
                    applied.prefix_bytes,
                    record_sections_json.as_str(),
                    applied.history_revision
                ],
            )
            .await?;

            for (position, entry) in applied.entries.iter().enumerate() {
                conn.execute(
                    "INSERT INTO thread_compaction_entries (
                         job_id, generation, position, source_kind, overview, content_uri,
                         child_issue_id, start_block, end_block, start_turn_id, end_turn_id
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![
                        job_id.as_str(),
                        generation,
                        position as i64,
                        entry.source.as_db(),
                        entry.overview.as_str(),
                        entry.content_uri.as_str(),
                        entry.child_issue_id.as_deref(),
                        entry.start_block,
                        entry.end_block,
                        entry.start_turn_id.as_deref(),
                        entry.end_turn_id.as_deref()
                    ],
                )
                .await?;
            }

            conn.execute(
                "DELETE FROM thread_compaction_entries WHERE job_id = ?1 AND generation <> ?2",
                params![job_id.as_str(), generation],
            )
            .await?;

            for child_issue_id in applied.consumed_child_issue_ids.iter() {
                conn.execute(
                    "UPDATE thread_compaction_marks
                     SET consumed_generation = ?1
                     WHERE job_id = ?2 AND child_issue_id = ?3 AND consumed_generation IS NULL",
                    params![generation, job_id.as_str(), child_issue_id.as_str()],
                )
                .await?;
            }

            Ok(generation)
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn seed_job(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id,project_id,number,title,status,attention,created_at,updated_at) VALUES ('i','p',1,'T','active','none',1,1);
             INSERT INTO jobs (id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at) VALUES ('j','i','p','running','thread','thread',1,1);",
        )
        .await
        .unwrap();
    }

    fn mark(id: &str, at: i64) -> ChildMark {
        ChildMark {
            child_issue_id: id.to_string(),
            child_issue_uri: format!("cairn://p/prj/{id}"),
            child_title: format!("child {id}"),
            final_status: "merged".to_string(),
            marked_at: at,
        }
    }

    fn entry(uri: &str, start: i64, end: i64) -> TocEntry {
        TocEntry {
            source: EntrySource::Child,
            overview: format!("work on {uri}"),
            content_uri: uri.to_string(),
            child_issue_id: Some("c1".to_string()),
            start_block: start,
            end_block: end,
            start_turn_id: None,
            end_turn_id: None,
        }
    }

    const BEFORE: &str = "sess-1";
    const AFTER: &str = "sess-2";

    fn applied(entries: Vec<TocEntry>, consumed: Vec<String>) -> AppliedCompaction {
        AppliedCompaction {
            trigger: CompactionTrigger::Expiry,
            source_session_id: BEFORE.to_string(),
            entries,
            seed_bytes: 60_000,
            source_bytes: 9_000,
            candidate_bytes: 300,
            compacted_through_block: Some(4),
            recency_start_block: 5,
            consumed_child_issue_ids: consumed,
            minted_eras: Vec::new(),
            record_bytes: 1_000,
            record_sections: RecordSections {
                intent: 400,
                journal: 300,
                headlines: 100,
                tenets_index: 200,
                ..RecordSections::default()
            },
            prefix_bytes: Some(240_000),
            eras_through_seq: None,
            history_revision: 0,
        }
    }

    #[tokio::test]
    async fn a_generation_records_its_prefix_and_record_sections() {
        let db = cairn_core_base::storage::migrated_test_db("thread-generation-sections.db").await;
        seed_job(&db).await;
        persist_generation(&db, "j", &applied(Vec::new(), Vec::new()), 1_000)
            .await
            .unwrap();
        let (prefix, sections) = db
            .query_opt(
                "SELECT prefix_bytes, record_sections_json FROM thread_compactions WHERE job_id = 'j'",
                (),
                |row| Ok((row.opt_i64(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prefix, Some(240_000));
        let sections: serde_json::Value = serde_json::from_str(&sections).unwrap();
        assert_eq!(sections["intent"], 400);
        assert_eq!(sections["tenets_index"], 200);
        assert_eq!(sections["tenets_awaiting"], 0);
    }

    #[tokio::test]
    async fn re_marking_a_child_is_a_no_op() {
        let db = cairn_core_base::storage::migrated_test_db("thread-mark-idempotent.db").await;
        seed_job(&db).await;

        mark_child_terminal(&db, "j", &mark("c1", 100))
            .await
            .unwrap();
        let mut later = mark("c1", 200);
        later.final_status = "closed".to_string();
        mark_child_terminal(&db, "j", &later).await.unwrap();

        let marks = unconsumed_marks(&db, "j", BEFORE).await.unwrap();
        assert_eq!(
            marks.len(),
            1,
            "duplicate terminal delivery created a second mark"
        );
        assert_eq!(marks[0].marked_at, 100);
        assert_eq!(marks[0].final_status, "merged");
    }

    #[tokio::test]
    async fn a_rotated_generation_consumes_its_marks_and_leaves_the_rest() {
        let db = cairn_core_base::storage::migrated_test_db("thread-mark-consumption.db").await;
        seed_job(&db).await;
        mark_child_terminal(&db, "j", &mark("c1", 100))
            .await
            .unwrap();
        mark_child_terminal(&db, "j", &mark("c2", 200))
            .await
            .unwrap();

        persist_generation(
            &db,
            "j",
            &applied(
                vec![entry("cairn://p/prj/c1", 0, 3)],
                vec!["c1".to_string()],
            ),
            1_000,
        )
        .await
        .unwrap();

        let remaining = unconsumed_marks(&db, "j", AFTER).await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].child_issue_id, "c2");
    }

    #[tokio::test]
    async fn re_marking_a_consumed_child_does_not_resurrect_it() {
        let db = cairn_core_base::storage::migrated_test_db("thread-mark-no-resurrect.db").await;
        seed_job(&db).await;
        mark_child_terminal(&db, "j", &mark("c1", 100))
            .await
            .unwrap();
        persist_generation(
            &db,
            "j",
            &applied(
                vec![entry("cairn://p/prj/c1", 0, 3)],
                vec!["c1".to_string()],
            ),
            1_000,
        )
        .await
        .unwrap();

        mark_child_terminal(&db, "j", &mark("c1", 300))
            .await
            .unwrap();

        assert!(
            unconsumed_marks(&db, "j", AFTER).await.unwrap().is_empty(),
            "a consumed mark came back"
        );
    }

    #[tokio::test]
    async fn generations_advance_and_the_latest_table_of_contents_wins() {
        let db = cairn_core_base::storage::migrated_test_db("thread-generations.db").await;
        seed_job(&db).await;

        persist_generation(
            &db,
            "j",
            &applied(vec![entry("cairn://p/prj/c1", 0, 3)], vec![]),
            1_000,
        )
        .await
        .unwrap();
        let mut second_compaction = applied(
            vec![
                entry("cairn://p/prj/c1", 0, 3),
                entry("cairn://p/prj/c2", 4, 9),
            ],
            vec![],
        );
        second_compaction.source_session_id = AFTER.to_string();
        let second = persist_generation(&db, "j", &second_compaction, 2_000)
            .await
            .unwrap();

        assert_eq!(second, 2);
        assert_eq!(
            latest_applied_generation(&db, "j", "sess-3").await.unwrap(),
            Some(2)
        );

        let entries = applied_entries(&db, "j", "sess-3").await.unwrap().entries;
        assert_eq!(
            entries.len(),
            2,
            "the newest generation carries the whole table of contents"
        );
        assert_eq!(entries[0].content_uri, "cairn://p/prj/c1");
        assert_eq!(entries[1].content_uri, "cairn://p/prj/c2");
        assert_eq!(entries[1].start_block, 4);
    }

    #[tokio::test]
    async fn a_generation_whose_rotation_never_landed_leaves_the_retry_fully_armed() {
        let db = cairn_core_base::storage::migrated_test_db("thread-pending-generation.db").await;
        seed_job(&db).await;
        mark_child_terminal(&db, "j", &mark("c1", 100))
            .await
            .unwrap();
        persist_generation(
            &db,
            "j",
            &applied(
                vec![entry("cairn://p/prj/c1", 0, 3)],
                vec!["c1".to_string()],
            ),
            1_000,
        )
        .await
        .unwrap();

        assert_eq!(
            unconsumed_marks(&db, "j", BEFORE).await.unwrap().len(),
            1,
            "a failed rotation disarmed the size trigger"
        );
        assert!(
            applied_entries(&db, "j", BEFORE)
                .await
                .unwrap()
                .entries
                .is_empty(),
            "a seed that never reached an agent claimed its turns anyway"
        );
        assert_eq!(
            latest_applied_generation(&db, "j", BEFORE).await.unwrap(),
            None
        );

        persist_generation(
            &db,
            "j",
            &applied(
                vec![entry("cairn://p/prj/c1", 0, 3)],
                vec!["c1".to_string()],
            ),
            2_000,
        )
        .await
        .unwrap();
        let generations: Vec<i64> = db
            .query_all(
                "SELECT generation FROM thread_compactions WHERE job_id = 'j' ORDER BY generation",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(
            generations.len(),
            1,
            "an abandoned generation was left behind"
        );

        assert!(unconsumed_marks(&db, "j", AFTER).await.unwrap().is_empty());
        assert_eq!(
            applied_entries(&db, "j", AFTER)
                .await
                .unwrap()
                .entries
                .len(),
            1
        );
    }
}
