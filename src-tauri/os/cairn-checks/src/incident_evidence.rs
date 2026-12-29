use cairn_core_base::issues::authorship::IssueAuthorship;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

// WHY: every read here that finds an issue by id and also states its project
// writes `+i.project_id`. Turso keeps no statistics, so otherwise it seeks
// idx_issues_project_number and walks the project's issues per joined row:
// minutes per read on a project with thousands of issues.
pub const OPEN_INCIDENT_ISSUE_SQL: &str = concat!(
    "i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ") AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL"
);

pub async fn open_repair_for_observation(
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
    pub commit: String,
    pub platform: String,
    pub ran_at: i64,
    pub evidence: crate::failure::StoredCompileEvidence,
    pub lane: String,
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
                crate::failure::StoredCompileEvidence::Failed { .. }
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

pub async fn linked_target_conn(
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

pub fn identity_owned(class: &str) -> bool {
    matches!(class, "test-failure" | "evidence-gap")
}

pub struct OpenIdentityIncident {
    pub issue_id: String,
    pub fingerprint: String,
    pub signature: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixLinkRow {
    pub fix_issue_id: String,
    pub label: String,
    pub by: String,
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

pub async fn open_identity_incident_conn(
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

pub async fn linked_issue_uri(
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
pub const ISSUE_RESOLUTION_SQL: &str = "SELECT status, COALESCE(closed_at, done_at), merged_at
     FROM issues WHERE id=?1 AND +project_id=?2";

pub async fn issue_accepts_evidence(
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

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct IncidentLink {
    pub issue_uri: String,
    pub created: bool,
}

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

pub async fn persist_incident_intents(
    db: &LocalDb,
    project_id: &str,
    drafts: &[IncidentDraft],
    authorship: &IssueAuthorship,
    now: i64,
) -> DbResult<()> {
    let (author, appearance) =
        cairn_core_base::issues::authorship::encode_issue_authorship(authorship)?;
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
    .await
}

pub async fn pending_incident_keys(
    db: &LocalDb,
    project_id: Option<&str>,
) -> DbResult<Vec<(String, String, String)>> {
    db.query_all(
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
    .await
}

pub async fn enqueued_incident_uri(
    db: &LocalDb,
    project_id: &str,
    draft: IncidentDraft,
) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT issue_uri FROM main_incident_evidence
             WHERE project_id=?1 AND fingerprint=?2 AND event_key=?3 AND filed_at IS NOT NULL",
        params![project_id, draft.fingerprint, draft.event_key],
        |row| row.text(0),
    )
    .await
}

pub async fn open_identity_issue_uri(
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
                    cairn_db::relations::issue_uri_for_id(conn, &open.issue_id).await?,
                )),
                None => Ok(None),
            }
        })
    })
    .await
}

#[derive(PartialEq, Eq)]
pub struct CompileIncidentLinks {
    pub uri: String,
    pub fixes: Vec<String>,
    pub landings: Vec<String>,
}

pub async fn compile_incident_links(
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
            let uri = cairn_db::relations::issue_uri_for_id(conn, &issue).await?;
            let mut fixes = Vec::new();
            let mut owners = vec![issue];
            while let Some(fix) = rows.next().await? {
                let id = fix.text(1)?;
                if fix.i64(2)? != 0 {
                    fixes.push(cairn_db::relations::issue_uri_for_id(conn, &id).await?);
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
