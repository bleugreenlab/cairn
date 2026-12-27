use crate::issues::crud::IssueCreationContext;
use crate::issues::{crud, relations};
use crate::models::CreateIssue;
pub(super) use cairn_checks::incident_sources::*;
use cairn_common::ids;
use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_core_base::issues::comments;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

const NEW_ISSUES_PER_PASS: usize = 10;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[doc(hidden)]
pub struct IncidentDraft {
    pub fingerprint: String,
    pub identity: String,
    pub signature: String,
    pub class: String,
    pub title: String,
    pub body: String,
    pub owner_uri: Option<String>,
    pub existing_issue_uri: Option<String>,
    pub event_key: String,
    pub observation_id: Option<String>,
    #[serde(default)]
    pub observed_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct IncidentLink {
    pub issue_uri: String,
    pub created: bool,
}

#[derive(Debug, Clone, Default)]
#[doc(hidden)]
pub struct PendingStatus {
    pub count: i64,
    pub last_error: Option<String>,
}

#[doc(hidden)]
pub async fn pending_status(db: &LocalDb, project_id: &str) -> DbResult<PendingStatus> {
    db.query_one(
        "SELECT COUNT(*), MAX(last_error) FROM main_incident_evidence
         WHERE project_id = ?1 AND filed_at IS NULL",
        params![project_id],
        |row| {
            Ok(PendingStatus {
                count: row.i64(0)?,
                last_error: row.opt_text(1)?,
            })
        },
    )
    .await
}

#[doc(hidden)]
pub async fn ingest(
    db: &LocalDb,
    project_id: &str,
    drafts: Vec<IncidentDraft>,
    authorship: IssueAuthorship,
    now: i64,
) -> DbResult<Vec<IncidentLink>> {
    let (author, appearance) =
        cairn_core_base::issues::authorship::encode_issue_authorship(&authorship)?;
    let project_id = project_id.to_string();
    let intents = drafts
        .iter()
        .map(|draft| {
            serde_json::to_string(draft)
                .map(|json| (draft.clone(), json))
                .map_err(|e| DbError::Row(format!("incident draft serialization: {e}")))
        })
        .collect::<DbResult<Vec<_>>>()?;
    db.write(|conn| {
        let intents = intents.clone();
        let project_id = project_id.clone();
        let author = author.clone();
        let appearance = appearance.clone();
        Box::pin(async move {
            for (draft, json) in intents {
                conn.execute(
                    "INSERT INTO main_incident_evidence
                     (project_id, fingerprint, event_key, draft_json, body, observation_id,
                      author_principal_json, appearance_snapshot_json, created_at)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
                     ON CONFLICT(project_id, fingerprint, event_key) DO NOTHING",
                    params![
                        project_id.as_str(),
                        draft.fingerprint,
                        draft.event_key,
                        json,
                        draft.body,
                        draft.observation_id,
                        author.as_str(),
                        appearance.as_str(),
                        now
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await?;
    let mut links = drain_pending_scoped(db, Some(&project_id), now).await?;
    for draft in drafts {
        let uri = db
            .query_opt(
                "SELECT issue_uri FROM main_incident_evidence
             WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NOT NULL",
                params![project_id.as_str(), draft.fingerprint, draft.event_key],
                |row| row.text(0),
            )
            .await?;
        if let Some(issue_uri) = uri {
            merge_link(
                &mut links,
                IncidentLink {
                    issue_uri,
                    created: false,
                },
            );
        }
    }
    Ok(links)
}

fn merge_link(links: &mut Vec<IncidentLink>, link: IncidentLink) {
    if let Some(prior) = links
        .iter_mut()
        .find(|prior| prior.issue_uri == link.issue_uri)
    {
        prior.created |= link.created;
    } else {
        links.push(link);
    }
}

#[doc(hidden)]
pub async fn drain_pending(db: &LocalDb, now: i64) -> DbResult<Vec<IncidentLink>> {
    drain_pending_scoped(db, None, now).await
}

async fn drain_pending_scoped(
    db: &LocalDb,
    project_id: Option<&str>,
    now: i64,
) -> DbResult<Vec<IncidentLink>> {
    let pending = db
        .query_all(
            concat!(
                "SELECT e.project_id, e.fingerprint, e.event_key FROM main_incident_evidence e
             WHERE e.filed_at IS NULL AND (?1 IS NULL OR e.project_id=?1)
             ORDER BY e.attempts, CASE WHEN
                 EXISTS (SELECT 1 FROM main_incidents m JOIN issues i ON i.id=m.issue_id
                     WHERE m.project_id=e.project_id AND m.fingerprint=e.fingerprint
                     AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL
                     AND i.status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                "))
                 OR json_extract(e.draft_json, '$.existing_issue_uri') IS NOT NULL
                 THEN 0 ELSE 1 END,
                 e.created_at, e.project_id, e.fingerprint, e.event_key LIMIT 100"
            ),
            params![project_id],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await?;
    let mut links = Vec::new();
    let mut created = 0;
    let mut first_error = None;
    for (project_id, fingerprint, event_key) in pending {
        let result = db
            .write(|conn| {
                let project_id = project_id.clone();
                let fingerprint = fingerprint.clone();
                let event_key = event_key.clone();
                Box::pin(async move {
                    file_conn(
                        conn,
                        &project_id,
                        &fingerprint,
                        &event_key,
                        created < NEW_ISSUES_PER_PASS,
                        now,
                    )
                    .await
                })
            })
            .await;
        match result {
            Ok(Some(link)) => {
                created += usize::from(link.created);
                merge_link(&mut links, link);
            }
            Ok(None) => {}
            Err(error) => {
                db.execute(
                    "UPDATE main_incident_evidence SET last_error=?4, attempts=attempts+1
                     WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NULL",
                    params![project_id, fingerprint, event_key, error.to_string()],
                )
                .await?;
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(links),
    }
}

async fn linked_target_conn(
    conn: &TrackedConnection,
    project_id: &str,
    fingerprint: &str,
    observed_at: Option<i64>,
) -> DbResult<(Option<(String, i64)>, i64)> {
    let mut rows = conn
        .query(
            "SELECT generation, issue_id FROM main_incidents
         WHERE project_id=?1 AND fingerprint=?2 ORDER BY generation DESC LIMIT 1",
            params![project_id, fingerprint],
        )
        .await?;
    let latest = rows
        .next()
        .await?
        .map(|row| Ok::<_, DbError>((row.i64(0)?, row.text(1)?)))
        .transpose()?;
    drop(rows);
    let generation = latest.as_ref().map_or(1, |(generation, _)| generation + 1);
    if let Some(observed_at) = observed_at {
        let mut rows = conn
            .query(
                COVERING_GENERATION_SQL,
                params![project_id, fingerprint, observed_at],
            )
            .await?;
        if let Some(row) = rows.next().await? {
            return Ok((Some((row.text(0)?, row.i64(1)?)), generation));
        }
    }
    if let Some((linked_generation, issue_id)) = latest {
        if issue_accepts_evidence(conn, project_id, &issue_id, observed_at).await? {
            return Ok((Some((issue_id, linked_generation)), generation));
        }
    }
    Ok((None, generation))
}

#[doc(hidden)]
pub const COVERING_GENERATION_SQL: &str = "SELECT m.issue_id,m.generation FROM main_incidents m
     JOIN issues i ON i.id=m.issue_id AND +i.project_id=m.project_id
     WHERE m.project_id=?1 AND m.fingerprint=?2
     AND ((i.closed_at IS NOT NULL AND ?3<=i.closed_at)
          OR (i.merged_at IS NOT NULL AND ?3<=i.merged_at)
          OR (i.done_at IS NOT NULL AND ?3<=i.done_at))
     ORDER BY m.generation LIMIT 1";

fn identity_owned(class: &str) -> bool {
    matches!(class, "test-failure" | "evidence-gap")
}

struct OpenIdentityIncident {
    issue_id: String,
    fingerprint: String,
    signature: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixLinkRow {
    pub fix_issue_id: String,
    pub label: String,
    pub by: String,
}

#[derive(Clone)]
pub(crate) struct FixStamp {
    pub by: String,
    pub authorship: IssueAuthorship,
}

impl FixStamp {
    fn json(&self) -> DbResult<String> {
        let (author, appearance) =
            cairn_core_base::issues::authorship::encode_issue_authorship(&self.authorship)?;
        let value = |json: &str| {
            serde_json::from_str::<serde_json::Value>(json)
                .map_err(|error| DbError::internal(error.to_string()))
        };
        Ok(serde_json::json!({
            "by": self.by,
            "author": value(&author)?,
            "appearance": value(&appearance)?,
        })
        .to_string())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FixLinkChange {
    pub added: Vec<String>,
    pub kept: Vec<String>,
    pub cleared: Vec<String>,
}

pub(crate) async fn set_fix_links_conn(
    conn: &TrackedConnection,
    incident_issue_id: &str,
    incident_label: &str,
    fixes: &[(String, String)],
    stamp: &FixStamp,
    now: i64,
) -> DbResult<Result<FixLinkChange, String>> {
    use crate::execution::placement::head_of_line::{self, FixLink, HeadOfLine};
    let nothing = "nothing was applied";
    if !fixes.is_empty() {
        let own = head_of_line::main_break_conn(conn, &[incident_issue_id.to_string()])
            .await?
            .remove(incident_issue_id)
            .unwrap_or_default();
        if !own.iter().any(|head| {
            matches!(
                head,
                HeadOfLine::MainBreakFix {
                    link: FixLink::IncidentIssue,
                    ..
                }
            )
        }) {
            return Ok(Err(format!(
                "{incident_label} has no open main incident the run queue leads for (a no-verdict, or a lane failure with compiler diagnostics); {nothing}."
            )));
        }
    }
    let project = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT project_id FROM issues WHERE id = ?1",
        params![incident_issue_id],
    )
    .await?
    .ok_or_else(|| DbError::internal(format!("{incident_label} not found")))?;
    for (fix, label) in fixes {
        if fix == incident_issue_id {
            return Ok(Err(format!(
                "{label} is the incident itself; its own work already leads while the incident is open. {nothing}."
            )));
        }
        let mut rows = conn
            .query(
                "SELECT project_id, status, closed_at IS NOT NULL OR merged_at IS NOT NULL OR done_at IS NOT NULL
                   FROM issues WHERE id = ?1",
                params![fix.as_str()],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(Err(format!(
                "{label} is not an issue of {incident_label}'s project; a fix is linked within one project. {nothing}."
            )));
        };
        let (fix_project, status, ended) = (row.text(0)?, row.text(1)?, row.i64(2)? != 0);
        drop(rows);
        if fix_project != project {
            return Ok(Err(format!(
                "{label} is not an issue of {incident_label}'s project; a fix is linked within one project. {nothing}."
            )));
        }
        if ended || matches!(status.as_str(), "merged" | "closed" | "done") {
            return Ok(Err(format!(
                "{label} is resolved; only open work is linked as a fix. {nothing}."
            )));
        }
    }
    let mut active: Vec<(String, String)> = Vec::new();
    let mut rows = conn
        .query(
            "SELECT f.fix_issue_id, p.key, i.number FROM main_incident_fixes f
               JOIN issues i ON i.id = f.fix_issue_id JOIN projects p ON p.id = i.project_id
              WHERE f.incident_issue_id = ?1 AND f.cleared_at IS NULL",
            params![incident_issue_id],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        let key = cairn_uri::canonical_project(&row.text(1)?);
        active.push((row.text(0)?, format!("{key}/{}", row.i64(2)?)));
    }
    drop(rows);
    let stamp_json = stamp.json()?;
    let mut change = FixLinkChange::default();
    for (fix, label) in &active {
        if fixes.iter().any(|(id, _)| id == fix) {
            change.kept.push(label.clone());
            continue;
        }
        conn.execute(
            "UPDATE main_incident_fixes SET cleared_at = ?1, cleared_by_json = ?2
              WHERE incident_issue_id = ?3 AND fix_issue_id = ?4 AND cleared_at IS NULL",
            params![now, stamp_json.as_str(), incident_issue_id, fix.as_str()],
        )
        .await?;
        change.cleared.push(label.clone());
    }
    for (fix, label) in fixes {
        if active.iter().any(|(id, _)| id == fix) || change.added.contains(label) {
            continue;
        }
        conn.execute(
            "INSERT INTO main_incident_fixes
               (id, project_id, incident_issue_id, fix_issue_id, stamped_by_json, stamped_at)
             VALUES (?6, ?1, ?2, ?3, ?4, ?5)",
            params![
                project.as_str(),
                incident_issue_id,
                fix.as_str(),
                stamp_json.as_str(),
                now,
                uuid::Uuid::new_v4().to_string()
            ],
        )
        .await?;
        change.added.push(label.clone());
    }
    Ok(Ok(change))
}

pub async fn fix_links(db: &LocalDb, incident_issue_id: &str) -> DbResult<Vec<FixLinkRow>> {
    db.query_all(
        "SELECT f.fix_issue_id, p.key, i.number, f.stamped_by_json FROM main_incident_fixes f
           JOIN issues i ON i.id = f.fix_issue_id JOIN projects p ON p.id = i.project_id
          WHERE f.incident_issue_id = ?1 AND f.cleared_at IS NULL
          ORDER BY i.number",
        params![incident_issue_id.to_string()],
        |row| {
            let key = cairn_uri::canonical_project(&row.text(1)?);
            let by = serde_json::from_str::<serde_json::Value>(&row.text(3)?)
                .ok()
                .and_then(|stamp| stamp["by"].as_str().map(str::to_string))
                .unwrap_or_default();
            Ok(FixLinkRow {
                fix_issue_id: row.text(0)?,
                label: format!("{key}/{}", row.i64(2)?),
                by,
            })
        },
    )
    .await
}

// WHY: every read here that finds an issue by id and also states its project
// writes `+i.project_id`. Turso keeps no statistics, so otherwise it seeks
// idx_issues_project_number and walks the project's issues per joined row:
// minutes per read on a project with thousands of issues.
pub(crate) const OPEN_INCIDENT_ISSUE_SQL: &str = concat!(
    "i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ") AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL"
);

async fn open_identity_incident_conn(
    conn: &TrackedConnection,
    project_id: &str,
    class: &str,
    identity: &str,
) -> DbResult<Option<OpenIdentityIncident>> {
    if !identity_owned(class) {
        return Ok(None);
    }
    let mut rows = conn
        .query(
            open_identity_incident_sql(),
            params![project_id, class, identity],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| {
            Ok(OpenIdentityIncident {
                issue_id: row.text(0)?,
                fingerprint: row.text(1)?,
                signature: row.text(2)?,
            })
        })
        .transpose()
}

#[doc(hidden)]
pub fn open_identity_incident_sql() -> String {
    format!(
        "SELECT m.issue_id, m.fingerprint, m.signature FROM main_incidents m
         JOIN issues i ON i.id=m.issue_id AND +i.project_id=m.project_id
         WHERE m.project_id=?1 AND m.class=?2 AND m.identity=?3
           AND {OPEN_INCIDENT_ISSUE_SQL}
         ORDER BY i.number, m.created_at DESC, m.generation DESC LIMIT 1"
    )
}

pub type OpenTestIncidents = std::collections::BTreeMap<String, Vec<String>>;

pub async fn open_test_incidents(db: &LocalDb, project_id: &str) -> DbResult<OpenTestIncidents> {
    let rows = db
        .query_all(
            format!(
                "SELECT DISTINCT m.identity, p.key, i.number FROM main_incidents m
                 JOIN issues i ON i.id=m.issue_id AND +i.project_id=m.project_id
                 JOIN projects p ON p.id=m.project_id
                 WHERE m.project_id=?1 AND m.class='test-failure' AND {OPEN_INCIDENT_ISSUE_SQL}
                 ORDER BY i.number"
            ),
            params![project_id],
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
        )
        .await?;
    let mut incidents = OpenTestIncidents::new();
    for (identity, key, number) in rows {
        incidents
            .entry(identity)
            .or_default()
            .push(cairn_uri::build_issue_uri(&key, number as i32));
    }
    Ok(incidents)
}

pub(super) async fn open_identity_issue_uri(
    db: &LocalDb,
    project_id: &str,
    class: &str,
    identity: &str,
) -> DbResult<Option<String>> {
    if !identity_owned(class) {
        return Ok(None);
    }
    let project_id = project_id.to_string();
    let class = class.to_string();
    let identity = identity.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        let class = class.clone();
        let identity = identity.clone();
        Box::pin(async move {
            match open_identity_incident_conn(conn, &project_id, &class, &identity).await? {
                Some(open) => Ok(Some(
                    relations::issue_uri_for_id(conn, &open.issue_id).await?,
                )),
                None => Ok(None),
            }
        })
    })
    .await
}

pub(super) async fn open_repair_for_observation(
    db: &LocalDb,
    project: &str,
    observation_id: &str,
    observation_uri: &str,
) -> DbResult<Option<String>> {
    db.query_opt_text(
        OPEN_REPAIR_SQL,
        (
            project.to_string(),
            observation_id.to_string(),
            observation_uri.to_string(),
        ),
    )
    .await
}

#[doc(hidden)]
pub const OPEN_REPAIR_SQL: &str = concat!(
    "SELECT e.issue_uri FROM main_incident_evidence e
     JOIN issues i ON i.id=e.issue_id AND +i.project_id=e.project_id
     WHERE e.project_id=?1 AND e.observation_id IN (?2,?3)
       AND e.issue_uri IS NOT NULL
       AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
       AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL
     ORDER BY e.filed_at DESC LIMIT 1"
);

#[doc(hidden)]
pub struct FiledCompileObservation {
    pub issue_id: String,
    pub id: String,
    pub(super) commit: String,
    pub(super) platform: String,
    pub(super) ran_at: i64,
    pub(super) evidence: super::checks::StoredCompileEvidence,
    pub(super) lane: String,
}

#[doc(hidden)]
pub fn open_filed_evidence_sql() -> String {
    format!(
        "SELECT DISTINCT e.issue_id,e.observation_id
         FROM main_incident_evidence e
         JOIN issues i ON i.id=e.issue_id AND +i.project_id=e.project_id
         WHERE e.project_id=?1 AND e.filed_at IS NOT NULL AND e.observation_id IS NOT NULL
           AND {OPEN_INCIDENT_ISSUE_SQL}"
    )
}

macro_rules! failed_compile_observation_sql {
    () => {
        "verdict='failed' AND exit_code!=0 AND failure_kind IS NULL
         AND verdict_platform IS NOT NULL AND compile_diagnostic_json IS NOT NULL"
    };
}

#[doc(hidden)]
pub const FILED_COMPILE_OBSERVATION_SQL: &str = concat!(
    "SELECT id,commit_sha,verdict_platform,ran_at,compile_diagnostic_json,check_name FROM check_result_observations
     WHERE id=?2 AND project_id=?1 AND ",
    failed_compile_observation_sql!(),
    " UNION ALL SELECT id,commit_sha,verdict_platform,ran_at,compile_diagnostic_json,check_name FROM check_result_observations
     WHERE project_id=?1 AND number=?4 AND ",
    failed_compile_observation_sql!(),
    " UNION ALL SELECT id,commit_sha,verdict_platform,ran_at,compile_diagnostic_json,check_name FROM check_result_observations
     WHERE project_id=?1 AND public_handle=?3 AND (number IS NULL OR number<=0) AND ",
    failed_compile_observation_sql!(),
    " UNION ALL SELECT id,commit_sha,verdict_platform,ran_at,compile_diagnostic_json,check_name FROM check_result_observations
     WHERE id=?3 AND project_id=?1 AND (number IS NULL OR number<=0) AND public_handle IS NULL AND ",
    failed_compile_observation_sql!(),
);

#[doc(hidden)]
pub fn filed_observation_binds(
    project: &str,
    project_key: &str,
    observation_id: &str,
) -> Vec<cairn_db::turso::Value> {
    use cairn_db::turso::Value;
    let tail = observation_id
        .strip_prefix(&format!("cairn://p/{project_key}/check-observations/"))
        .filter(|tail| !tail.is_empty());
    let number = tail
        .and_then(|tail| tail.parse::<i64>().ok())
        .filter(|n| *n > 0 && tail == Some(n.to_string().as_str()));
    vec![
        Value::Text(project.into()),
        Value::Text(observation_id.into()),
        tail.map_or(Value::Null, |tail| Value::Text(tail.into())),
        number.map_or(Value::Null, Value::Integer),
    ]
}

#[doc(hidden)]
pub async fn filed_compile_observations(
    db: &LocalDb,
    project: &str,
    ancestry: &[String],
) -> DbResult<Vec<FiledCompileObservation>> {
    if ancestry.is_empty() {
        return Ok(Vec::new());
    }
    let project = project.to_string();
    let ancestry: std::collections::HashSet<String> = ancestry.iter().cloned().collect();
    let rows = db
        .read(move |conn| {
            Box::pin(async move {
                let mut evidence = conn
                    .query(open_filed_evidence_sql(), params![project.as_str()])
                    .await?;
                let mut issues_by_observation =
                    std::collections::BTreeMap::<String, Vec<String>>::new();
                while let Some(row) = evidence.next().await? {
                    issues_by_observation
                        .entry(row.text(1)?)
                        .or_default()
                        .push(row.text(0)?);
                }
                drop(evidence);
                if issues_by_observation.is_empty() {
                    return Ok(Vec::new());
                }
                let Some(project_key) = cairn_core_base::storage::query_opt_text_conn(
                    conn,
                    "SELECT lower(key) FROM projects WHERE id=?1",
                    params![project.as_str()],
                )
                .await?
                else {
                    return Ok(Vec::new());
                };
                let mut found = std::collections::BTreeSet::new();
                for (observation_id, issues) in &issues_by_observation {
                    let mut rows = conn
                        .query(
                            FILED_COMPILE_OBSERVATION_SQL,
                            filed_observation_binds(&project, &project_key, observation_id),
                        )
                        .await?;
                    while let Some(row) = rows.next().await? {
                        let commit = row.text(1)?;
                        if !ancestry.contains(&commit) {
                            continue;
                        }
                        let (id, platform, ran_at, json) =
                            (row.text(0)?, row.text(2)?, row.i64(3)?, row.text(4)?);
                        let lane = row.text(5)?;
                        for issue_id in issues {
                            found.insert((
                                std::cmp::Reverse(ran_at),
                                id.clone(),
                                issue_id.clone(),
                                commit.clone(),
                                platform.clone(),
                                json.clone(),
                                lane.clone(),
                            ));
                        }
                    }
                }
                Ok(found
                    .into_iter()
                    .map(|(ran_at, id, issue_id, commit, platform, json, lane)| {
                        (issue_id, id, commit, platform, ran_at.0, json, lane)
                    })
                    .collect::<Vec<_>>())
            })
        })
        .await?;
    if rows.len() > 256 {
        return Err(DbError::Row(
            "filed compile evidence exceeded the advisory bound".into(),
        ));
    }
    Ok(rows
        .into_iter()
        .filter_map(|(issue_id, id, commit, platform, ran_at, json, lane)| {
            let evidence = serde_json::from_str(&json).ok()?;
            if !matches!(
                evidence,
                super::checks::StoredCompileEvidence::Failed { .. }
            ) {
                return None;
            }
            Some(FiledCompileObservation {
                lane,
                issue_id,
                id,
                commit,
                platform,
                ran_at,
                evidence,
            })
        })
        .collect())
}

#[derive(PartialEq, Eq)]
pub(super) struct CompileIncidentLinks {
    pub(super) uri: String,
    pub(super) fixes: Vec<String>,
    pub(super) landings: Vec<String>,
}

pub(super) async fn compile_incident_links(
    db: &LocalDb,
    project: &str,
    issue: &str,
) -> DbResult<Option<CompileIncidentLinks>> {
    let (project, issue) = (project.to_string(), issue.to_string());
    db.read(|conn| {
        let (project, issue) = (project.clone(), issue.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    compile_incident_owners_sql(),
                    params![project.as_str(), issue.as_str()],
                )
                .await?;
            let Some(incident) = rows.next().await? else {
                return Ok(None);
            };
            if incident.i64(0)? != 0 || incident.i64(2)? == 0 {
                return Ok(None);
            }
            let uri = relations::issue_uri_for_id(conn, &issue).await?;
            let mut fixes = Vec::new();
            let mut owners = vec![issue];
            while let Some(fix) = rows.next().await? {
                let id = fix.text(1)?;
                if fix.i64(2)? != 0 {
                    fixes.push(relations::issue_uri_for_id(conn, &id).await?);
                }
                owners.push(id);
            }
            fixes.sort_unstable();
            let owners = serde_json::to_string(&owners).map_err(|e| DbError::Row(e.to_string()))?;
            let mut rows = conn
                .query(
                    "SELECT DISTINCT m.merged_commit FROM merge_requests m
                 LEFT JOIN jobs j ON j.project_id=m.project_id AND j.id=COALESCE(
                     (SELECT a.parent_job_id FROM action_runs a WHERE a.id=m.job_id),m.job_id)
                 WHERE m.project_id=?1 AND m.status='merged'
                   AND m.merged_commit IS NOT NULL
                   AND COALESCE(m.issue_id,j.issue_id) IN (SELECT value FROM json_each(?2))
                 ORDER BY m.merged_commit LIMIT 129",
                    params![project.as_str(), owners.as_str()],
                )
                .await?;
            let mut landings = Vec::new();
            while let Some(row) = rows.next().await? {
                landings.push(row.text(0)?);
                if landings.len() > 128 {
                    return Err(DbError::Row(
                        "repair landings exceeded the advisory bound".into(),
                    ));
                }
            }
            Ok(Some(CompileIncidentLinks {
                uri,
                fixes,
                landings,
            }))
        })
    })
    .await
}

#[doc(hidden)]
pub fn compile_incident_owners_sql() -> String {
    format!(
        "SELECT 0,i.id,{OPEN_INCIDENT_ISSUE_SQL} FROM issues i WHERE +i.project_id=?1 AND i.id=?2
         UNION ALL
         SELECT 1,i.id,{OPEN_INCIDENT_ISSUE_SQL} FROM main_incident_fixes f
         JOIN issues i ON i.id=f.fix_issue_id
         WHERE f.project_id=?1 AND f.incident_issue_id=?2 AND f.cleared_at IS NULL
         ORDER BY 1,2"
    )
}

fn signature_change_note(prior: &OpenIdentityIncident, draft: &IncidentDraft) -> String {
    fn excerpt(signature: &str) -> String {
        const LIMIT: usize = 2000;
        match signature.char_indices().nth(LIMIT) {
            Some((end, _)) => format!("{}\n[signature truncated]", &signature[..end]),
            None => signature.to_string(),
        }
    }
    let mut note = format!(
        "\n\nThis red is attached to the open incident for `{}` ({}) rather than filed as a new issue: an open incident owns its test identity. Fingerprint changed from `{}` to `{}`.",
        draft.identity, draft.class, prior.fingerprint, draft.fingerprint
    );
    if prior.signature == draft.signature {
        note.push_str(" The assertion signature is unchanged.");
    } else {
        note.push_str(&format!(
            "\n\nSignature changed from:\n~~~text\n{}\n~~~\nto:\n~~~text\n{}\n~~~",
            excerpt(&prior.signature),
            excerpt(&draft.signature)
        ));
    }
    note
}

pub(super) async fn linked_issue_uri(
    db: &LocalDb,
    project_id: &str,
    fingerprint: &str,
    observed_at: Option<i64>,
) -> DbResult<Option<String>> {
    let project_id = project_id.to_string();
    let fingerprint = fingerprint.to_string();
    db.read(|conn| {
        let project_id = project_id.clone();
        let fingerprint = fingerprint.clone();
        Box::pin(async move {
            let (target, _) =
                linked_target_conn(conn, &project_id, &fingerprint, observed_at).await?;
            let Some((issue_id, _)) = target else {
                return Ok(None);
            };
            let mut rows = conn
                .query(LINKED_ISSUE_KEY_SQL, params![issue_id, project_id])
                .await?;
            rows.next()
                .await?
                .map(|row| {
                    Ok(format!(
                        "cairn://p/{}/{}",
                        row.text(0)?.to_ascii_lowercase(),
                        row.i64(1)?
                    ))
                })
                .transpose()
        })
    })
    .await
}

#[doc(hidden)]
pub const LINKED_ISSUE_KEY_SQL: &str = "SELECT p.key,i.number FROM issues i
     JOIN projects p ON p.id=i.project_id WHERE i.id=?1 AND +i.project_id=?2";

#[doc(hidden)]
pub const LEGACY_INFRASTRUCTURE_OWNER_SQL: &str = concat!(
    "SELECT DISTINCT i.id,i.number FROM main_incidents m
     JOIN issues i ON i.id=m.issue_id AND +i.project_id=m.project_id
     WHERE m.project_id=?1 AND m.class='infrastructure' AND m.identity=?2
       AND m.signature NOT LIKE 'infra-shape-v1:%'
       AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
       AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL
       AND NOT EXISTS (
           SELECT 1 FROM main_incidents s
           WHERE s.project_id=m.project_id AND s.issue_id=m.issue_id
             AND s.class=m.class AND s.identity=m.identity
             AND s.signature LIKE 'infra-shape-v1:%'
       )
     ORDER BY i.number,i.id LIMIT 1"
);

async fn legacy_infrastructure_owner_conn(
    conn: &TrackedConnection,
    project_id: &str,
    draft: &IncidentDraft,
) -> DbResult<Option<String>> {
    if draft.class != "infrastructure" || !draft.signature.starts_with("infra-shape-v1:") {
        return Ok(None);
    }
    let mut rows = conn
        .query(
            LEGACY_INFRASTRUCTURE_OWNER_SQL,
            params![project_id, draft.identity.as_str()],
        )
        .await?;
    rows.next().await?.map(|r| r.text(0)).transpose()
}

async fn file_conn(
    conn: &TrackedConnection,
    project_id: &str,
    fingerprint: &str,
    event_key: &str,
    may_create: bool,
    now: i64,
) -> DbResult<Option<IncidentLink>> {
    let mut rows = conn
        .query(
            "SELECT draft_json, author_principal_json, appearance_snapshot_json, issue_uri
         FROM main_incident_evidence WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3",
            params![project_id, fingerprint, event_key],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row("incident intent missing".into()))?;
    if let Some(issue_uri) = row.opt_text(3)? {
        return Ok(Some(IncidentLink {
            issue_uri,
            created: false,
        }));
    }
    let draft: IncidentDraft = serde_json::from_str(&row.text(0)?)
        .map_err(|e| DbError::Row(format!("unreadable incident intent: {e}")))?;
    let authorship = cairn_core_base::issues::authorship::decode_issue_authorship(
        row.opt_text(1)?,
        row.opt_text(2)?,
    )?
    .ok_or_else(|| DbError::Row("incident intent has no authorship".into()))?;
    drop(rows);

    let (mut target, generation) =
        linked_target_conn(conn, project_id, fingerprint, draft.observed_at).await?;
    let mut identity_owner = None;
    if target.is_none() {
        identity_owner =
            open_identity_incident_conn(conn, project_id, &draft.class, &draft.identity).await?;
        if let Some(owner) = &identity_owner {
            target = Some((owner.issue_id.clone(), generation));
        }
    }
    if target.is_none() {
        if let Some(uri) = draft.existing_issue_uri.as_deref() {
            if let Some(issue) = relations::resolve_issue_uri(conn, uri).await? {
                if issue_accepts_evidence(conn, project_id, &issue.issue_id, draft.observed_at)
                    .await?
                {
                    target = Some((issue.issue_id, generation));
                }
            }
        }
    }
    if target.is_none() {
        target = legacy_infrastructure_owner_conn(conn, project_id, &draft)
            .await?
            .map(|issue_id| (issue_id, generation));
    }
    let mut created = false;
    let (issue_id, target_generation) = match target {
        Some(target) => target,
        None if !may_create => {
            conn.execute(
                "UPDATE main_incident_evidence SET attempts=attempts+1,last_error='Issue creation limit reached; queued for retry'
                 WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NULL",
                params![project_id, fingerprint, event_key],
            ).await?;
            return Ok(None);
        }
        None => {
            conn.execute(
                "INSERT INTO main_incident_budget(project_id,window_started,created_count)
                 VALUES (?1,?2,0) ON CONFLICT(project_id) DO NOTHING",
                params![project_id, now],
            )
            .await?;
            let mut rows = conn.query(
                "SELECT window_started,created_count FROM main_incident_budget WHERE project_id=?1",
                params![project_id],
            ).await?;
            let budget = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row("incident budget missing".into()))?;
            let started = budget.i64(0)?;
            let count = if now.saturating_sub(started) >= 3600 {
                0
            } else {
                budget.i64(1)?
            };
            drop(rows);
            if count >= NEW_ISSUES_PER_PASS as i64 {
                conn.execute(
                    "UPDATE main_incident_evidence SET attempts=attempts+1,last_error='Hourly issue creation limit reached; queued for retry'
                     WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NULL",
                    params![project_id, fingerprint, event_key],
                ).await?;
                return Ok(None);
            }
            conn.execute(
                "UPDATE main_incident_budget SET window_started=?2,created_count=?3 WHERE project_id=?1",
                params![project_id, if count == 0 { now } else { started }, count + 1],
            ).await?;
            let id = ids::mint_child(project_id);
            let (issue, _) = crud::create_conn(
                conn,
                &id,
                CreateIssue {
                    project_id: project_id.to_string(),
                    title: draft.title.clone(),
                    description: Some(draft.body.clone()),
                    backend_override: None,
                    label_ids: None,
                },
                authorship,
                IssueCreationContext {
                    parent_uri: draft.owner_uri.clone(),
                    ..Default::default()
                },
                now,
            )
            .await?;
            created = true;
            (issue.id, generation)
        }
    };
    let change = identity_owner
        .as_ref()
        .map(|owner| signature_change_note(owner, &draft))
        .unwrap_or_default();
    if target_generation == generation {
        conn.execute(
            "INSERT INTO main_incidents
             (project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                project_id,
                fingerprint,
                target_generation,
                draft.identity,
                draft.signature,
                draft.class,
                issue_id.as_str(),
                now
            ],
        )
        .await?;
        conn.announce_on_commit(
            cairn_db::storage::main_incidents::CHANGED_PROJECTION,
            project_id,
        );
    }
    let issue_uri = relations::issue_uri_for_id(conn, &issue_id).await?;
    let comment_id = ids::mint_child(&issue_id);
    let content = if created {
        match draft.observation_id.as_deref() {
            Some(observation) => format!("Initial incident evidence is recorded in the issue description.\n\nObservation: `{observation}`"),
            None => "Initial incident evidence is recorded in the issue description.".into(),
        }
    } else {
        match draft.observation_id.as_deref() {
            Some(observation) => {
                format!("{}{change}\n\nObservation: `{}`", draft.body, observation)
            }
            None => format!("{}{change}", draft.body),
        }
    };
    comments::insert_conn(conn, &comment_id, &issue_id, &content, "agent", now).await?;
    conn.execute(
        "UPDATE main_incident_evidence SET issue_id=?4, issue_uri=?5, generation=?6,
         comment_id=?7, filed_at=?8, last_error=NULL, attempts=attempts+1
         WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NULL",
        params![
            project_id,
            fingerprint,
            event_key,
            issue_id,
            issue_uri.as_str(),
            target_generation,
            comment_id,
            now
        ],
    )
    .await?;
    Ok(Some(IncidentLink { issue_uri, created }))
}

#[doc(hidden)]
pub const ISSUE_RESOLUTION_SQL: &str = "SELECT status, COALESCE(closed_at, done_at), merged_at
     FROM issues WHERE id=?1 AND +project_id=?2";

async fn issue_accepts_evidence(
    conn: &TrackedConnection,
    project_id: &str,
    id: &str,
    observed_at: Option<i64>,
) -> DbResult<bool> {
    let mut rows = conn
        .query(ISSUE_RESOLUTION_SQL, params![id, project_id])
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    let closed_at = row.opt_i64(1)?;
    let merged_at = row.opt_i64(2)?;
    let open = closed_at.is_none()
        && merged_at.is_none()
        && !matches!(row.text(0)?.as_str(), "closed" | "merged" | "done");
    let historical = observed_at
        .zip(closed_at.into_iter().chain(merged_at).max())
        .is_some_and(|(observed, resolved)| observed <= resolved);
    Ok(open || historical)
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

    pub(crate) fn holds_anything(&self) -> bool {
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
