use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

#[derive(Debug, Clone)]
pub struct SourceDraft {
    pub event_key: String,
    pub observation_id: Option<String>,
    pub check_name: String,
    pub platform: String,
    pub commit_sha: Option<String>,
    pub notify: Option<String>,
    pub lane_kind: Option<String>,
    pub cause_class: Option<String>,
    pub cause: Option<String>,
}

#[derive(Debug, Clone)]
pub struct IncidentSource {
    pub project_id: String,
    pub draft: SourceDraft,
    pub created_at: i64,
}

pub async fn enqueue_source(
    db: &LocalDb,
    project_id: &str,
    draft: &SourceDraft,
    now: i64,
) -> DbResult<()> {
    db.execute(
        "INSERT INTO main_incident_sources
         (project_id,event_key,observation_id,check_name,platform,commit_sha,
          notify,lane_kind,cause_class,cause,created_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
         ON CONFLICT(project_id,event_key) DO NOTHING",
        params![
            project_id,
            draft.event_key.as_str(),
            draft.observation_id.as_deref(),
            draft.check_name.as_str(),
            draft.platform.as_str(),
            draft.commit_sha.as_deref(),
            draft.notify.as_deref(),
            draft.lane_kind.as_deref(),
            draft.cause_class.as_deref(),
            draft.cause.as_deref(),
            now
        ],
    )
    .await?;
    Ok(())
}

const SOURCE_COLUMNS: &str = "project_id,event_key,observation_id,check_name,platform,commit_sha,
                notify,lane_kind,cause_class,cause,created_at";

fn source_row(row: &cairn_db::turso::Row) -> DbResult<IncidentSource> {
    Ok(IncidentSource {
        project_id: row.text(0)?,
        draft: SourceDraft {
            event_key: row.text(1)?,
            observation_id: row.opt_text(2)?,
            check_name: row.text(3)?,
            platform: row.text(4)?,
            commit_sha: row.opt_text(5)?,
            notify: row.opt_text(6)?,
            lane_kind: row.opt_text(7)?,
            cause_class: row.opt_text(8)?,
            cause: row.opt_text(9)?,
        },
        created_at: row.i64(10)?,
    })
}

pub async fn pending_sources(db: &LocalDb, limit: i64, now: i64) -> DbResult<Vec<IncidentSource>> {
    db.query_all(
        format!(
            "SELECT {SOURCE_COLUMNS} FROM main_incident_sources
             WHERE processed_at IS NULL AND (held_until IS NULL OR held_until<=?2)
             ORDER BY attempts,created_at,project_id,event_key LIMIT ?1"
        ),
        params![limit.clamp(1, 1000), now],
        source_row,
    )
    .await
}

pub async fn held_sources(
    db: &LocalDb,
    project_id: &str,
    check: &str,
    platform: &str,
) -> DbResult<Vec<IncidentSource>> {
    db.query_all(
        format!(
            "SELECT {SOURCE_COLUMNS} FROM main_incident_sources
             WHERE processed_at IS NULL AND held_until IS NOT NULL
               AND project_id=?1 AND check_name=?2 AND platform=?3
             ORDER BY created_at,event_key LIMIT 50"
        ),
        params![project_id, check, platform],
        source_row,
    )
    .await
}

pub async fn hold_source(
    db: &LocalDb,
    project_id: &str,
    event_key: &str,
    until: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE main_incident_sources SET held_until=?3,error=NULL
         WHERE project_id=?1 AND event_key=?2 AND processed_at IS NULL",
        params![project_id, event_key, until],
    )
    .await?;
    Ok(())
}

pub async fn finish_source(
    db: &LocalDb,
    project_id: &str,
    event_key: &str,
    error: Option<String>,
    now: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE main_incident_sources SET processed_at=?3,error=?4,attempts=attempts+1,held_until=NULL
         WHERE project_id=?1 AND event_key=?2 AND processed_at IS NULL",
        params![
            project_id,
            event_key,
            if error.is_none() { Some(now) } else { None },
            error
        ],
    )
    .await?;
    Ok(())
}

#[doc(hidden)]
pub const SOURCE_STUCK_ATTEMPTS: i64 = 3;
const SOURCE_STUCK_AGE_S: i64 = 3600;
#[doc(hidden)]
pub const SOURCE_GRACE_S: i64 = 30;

#[derive(Debug)]
pub struct SourceHealth {
    pub pending: i64,
    pub held_for_corroboration: i64,
    pub held_observations: i64,
    pub stuck: i64,
    examples: Vec<String>,
}

impl SourceHealth {
    #[doc(hidden)]
    pub fn backlogged(&self) -> bool {
        self.pending > 0 || self.stuck > 0
    }

    pub fn holds_anything(&self) -> bool {
        self.backlogged() || self.held_for_corroboration > 0
    }
}

impl std::fmt::Display for SourceHealth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "main incident preparation: {} pending source events overdue (already attempted, or unacknowledged past {}s)",
            self.pending, SOURCE_GRACE_S
        )?;
        if self.held_for_corroboration > 0 {
            write!(
                f,
                "; {} held for corroboration",
                self.held_for_corroboration
            )?;
        }
        write!(
            f,
            "; retention holds {} canonical observations until durable filing acknowledgement",
            self.held_observations
        )?;
        if self.stuck > 0 {
            write!(
                f,
                "; FAIL-TO-FILE: {} sources at {} attempts or {}s age",
                self.stuck, SOURCE_STUCK_ATTEMPTS, SOURCE_STUCK_AGE_S
            )?;
            for example in &self.examples {
                write!(f, "\n- {example}")?;
            }
            if self.stuck > self.examples.len() as i64 {
                write!(
                    f,
                    "\n- {} more stuck sources retained in main_incident_sources",
                    self.stuck - self.examples.len() as i64
                )?;
            }
        }
        Ok(())
    }
}

pub async fn source_health(
    db: &LocalDb,
    project: Option<&str>,
    own: Option<&str>,
    now: i64,
) -> DbResult<SourceHealth> {
    let (pending, held_for_corroboration, held_observations, stuck) = db
        .query_one(
            "SELECT COALESCE(SUM(CASE WHEN (held_until IS NULL OR held_until<=?4)
                    AND (?5 IS NULL OR event_key<>?5)
                    AND (attempts>0 OR COALESCE(held_until,created_at)<=?6) THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN held_until>?4 THEN 1 ELSE 0 END),0),
                COUNT(DISTINCT observation_id),
                COALESCE(SUM(CASE WHEN (held_until IS NULL OR held_until<=?4)
                    AND (attempts>=?3 OR COALESCE(held_until,created_at)<=?2) THEN 1 ELSE 0 END),0)
         FROM main_incident_sources WHERE processed_at IS NULL AND (?1 IS NULL OR project_id=?1)",
            params![
                project,
                now - SOURCE_STUCK_AGE_S,
                SOURCE_STUCK_ATTEMPTS,
                now,
                own,
                now - SOURCE_GRACE_S
            ],
            |r| Ok((r.i64(0)?, r.i64(1)?, r.i64(2)?, r.i64(3)?)),
        )
        .await?;
    let examples = if stuck > 0 {
        db.query_all(
            "SELECT s.event_key,s.observation_id,s.attempts,s.created_at,s.error,
                    o.number,p.key
               FROM main_incident_sources s
               LEFT JOIN check_result_observations o ON o.id=s.observation_id
               LEFT JOIN projects p ON p.id=s.project_id
             WHERE s.processed_at IS NULL AND (?1 IS NULL OR s.project_id=?1)
               AND (s.held_until IS NULL OR s.held_until<=?4)
               AND (s.attempts>=?3 OR COALESCE(s.held_until,s.created_at)<=?2)
             ORDER BY s.created_at,s.project_id,s.event_key LIMIT 10",
            params![
                project,
                now - SOURCE_STUCK_AGE_S,
                SOURCE_STUCK_ATTEMPTS,
                now
            ],
            move |r| {
                let error = r.opt_text(4)?.unwrap_or_else(|| "pending delivery".into());
                let error: String = error.chars().take(200).collect();
                let observation = match (r.opt_text(1)?, r.opt_i64(5)?, r.opt_text(6)?) {
                    (None, ..) => "none (row-less attempt)".to_string(),
                    (Some(_), Some(number), Some(key)) => {
                        cairn_uri::build_project_check_observation_uri(&key, number as u64)
                    }
                    (Some(_), Some(number), None) => format!("number {number}"),
                    (Some(_), None, _) => "none (unnumbered)".to_string(),
                };
                Ok(format!(
                    "source `{}`; held observation {observation}; attempts {}; age {}s; reason: {}",
                    r.text(0)?,
                    r.i64(2)?,
                    now.saturating_sub(r.i64(3)?),
                    error
                ))
            },
        )
        .await?
    } else {
        Vec::new()
    };
    Ok(SourceHealth {
        pending,
        held_for_corroboration,
        held_observations,
        stuck,
        examples,
    })
}
