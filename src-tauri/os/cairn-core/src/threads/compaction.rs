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
    pub fn dedupe_key(&self) -> (String, i64, i64) {
        (
            cairn_uri::canonicalize_uri_identity(&self.content_uri),
            self.start_block,
            self.end_block,
        )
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
