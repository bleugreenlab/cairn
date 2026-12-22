use std::path::Path;

use cairn_core::internal::orchestrator::{
    merge_queue::{scope::CandidateScope, seal::SealedCandidate},
    Orchestrator,
};
use cairn_db::storage::{merge_queue as store, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use serde::Serialize;
use store::{
    BatchPurpose, BatchState, BatchWait, EntryState, EntryWait, Pool, QueueBatch, QueueEntry,
};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
    enabled: bool,
    main_tip: Option<String>,
    incidents: Vec<Incident>,
    recovery_incidents: Vec<Incident>,
    breaker: Option<Breaker>,
    escalated_issues: Vec<String>,
    active_batch_count: usize,
    queued_count: usize,
    blocked_count: usize,
    attention_state: Attention,
    active_batches: Vec<Batch>,
    queued_entries: Vec<Queued>,
    recent_outcomes: Vec<Outcome>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Attention {
    Idle,
    Running,
    Warning,
    #[serde(rename = "attention")]
    ActionRequired,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Incident {
    #[serde(rename = "ref")]
    reference: String,
    signature: serde_json::Value,
    reason: String,
    opened_at_ms: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Breaker {
    status: &'static str,
    incident_ref: String,
    escalated_at_ms: Option<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Member {
    entry_id: String,
    issue_uri: Option<String>,
    issue_number: Option<i32>,
    issue_title: Option<String>,
    pr_number: Option<i64>,
    pr_url: Option<String>,
    branch: String,
    head_sha: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Batch {
    id: String,
    pool: &'static str,
    purpose: &'static str,
    state: &'static str,
    base_sha: String,
    candidate_sha: Option<String>,
    started_at_ms: Option<i64>,
    members: Vec<Member>,
    lanes: Vec<Lane>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Lane {
    request_uri: String,
    number: u64,
    suite: String,
    platform: Option<String>,
    state: String,
    executor: Option<String>,
    wait_summary: Option<String>,
    diagnostic: Option<String>,
    observation_uri: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Wait {
    AwaitingPlacement,
    AwaitingPlatform,
    IncidentPaused,
    BehindBatch,
    None,
}

impl Wait {
    fn label(self) -> &'static str {
        match self {
            Self::AwaitingPlacement => "awaiting placement",
            Self::AwaitingPlatform => "awaiting platform",
            Self::IncidentPaused => "incident paused",
            Self::BehindBatch => "behind batch",
            Self::None => "ready",
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Queued {
    #[serde(flatten)]
    member: Member,
    pool: &'static str,
    risk_tier: &'static str,
    required_platforms: Option<Vec<String>>,
    checked_in_at_ms: i64,
    wait_state: Wait,
    wait_reason: Option<&'static str>,
    wait_since_ms: Option<i64>,
    incident_ref: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Outcome {
    timestamp_ms: i64,
    outcome: String,
    reason: Option<String>,
    batch_id: Option<String>,
    members: Vec<Member>,
    repair_node_uri: Option<String>,
    repair_state: Option<String>,
}

pub(super) async fn read(orch: &Orchestrator, project: &str, json: bool) -> Result<String, String> {
    let db = orch.db.for_project(project).await;
    let (project_id, repo, branch) = db
        .query_opt(
            "SELECT id, repo_path, default_branch FROM projects WHERE key = ?1",
            (project.to_owned(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Unknown project {project}"))?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let config_dir = orch.config_dir.clone();
    let (main_tip, enabled) = tokio::task::spawn_blocking(move || {
        let (Some(repo), Some(branch)) = (repo.filter(|path| !path.is_empty()), branch) else {
            return (None, false);
        };
        let repo = Path::new(&repo);
        let store = cairn_core_base::jj::project_store_dir(&config_dir, repo);
        let tip = cairn_core_base::jj::base_commit_checked(&jj, &store, &branch)
            .ok()
            .flatten();
        let enabled = tip.as_deref().is_some_and(|tip| {
            cairn_core::internal::orchestrator::merge_queue::scope::queue_enabled_at(
                &repo.join(".git"),
                tip,
            )
        });
        (tip, enabled)
    })
    .await
    .map_err(|e| e.to_string())?;
    let snapshot = snapshot(&db, project, &project_id, main_tip, enabled)
        .await
        .map_err(|e| format!("Unable to read merge queue: {e}"))?;
    if json {
        serde_json::to_string(&snapshot).map_err(|e| e.to_string())
    } else {
        Ok(render(&snapshot))
    }
}

fn pool_label(pool: Pool) -> &'static str {
    match pool {
        Pool::H => "H",
        Pool::M => "M",
    }
}

async fn member(db: &LocalDb, project: &str, entry: &QueueEntry) -> DbResult<Member> {
    let metadata = db
        .query_opt(
            "SELECT i.number, i.title, mr.github_pr_number, mr.github_pr_url
           FROM merge_queue_entries e
           LEFT JOIN issues i ON i.id = e.issue_id AND +i.project_id = e.project_id
           LEFT JOIN pr_submissions s ON s.id = e.submission_id
           LEFT JOIN merge_requests mr ON mr.id = s.merge_request_id
          WHERE e.id = ?1",
            (entry.id.clone(),),
            |row| {
                Ok((
                    row.opt_i64(0)?,
                    row.opt_text(1)?,
                    row.opt_i64(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await?
        .unwrap_or_default();
    let issue_number = metadata.0.and_then(|n| i32::try_from(n).ok());
    Ok(Member {
        entry_id: entry.id.clone(),
        issue_uri: issue_number.map(|n| cairn_uri::build_issue_uri(project, n)),
        issue_number,
        issue_title: metadata.1,
        pr_number: metadata.2,
        pr_url: metadata.3,
        branch: entry.branch.clone(),
        head_sha: entry.head_sha.clone(),
    })
}

async fn members(db: &LocalDb, project: &str, batch: &str) -> DbResult<Vec<Member>> {
    let mut result = Vec::new();
    for id in store::batch_members(db, batch).await? {
        if let Some(entry) = store::get_entry(db, &id).await? {
            result.push(member(db, project, &entry).await?);
        }
    }
    Ok(result)
}

const BATCH_LANES_SQL: &str = "SELECT r.number, r.suite, r.merge_queue_lane, r.state, r.executor,
                COALESCE(r.held_by, r.waiting_to_learn), r.diagnostic, o.number
           FROM check_requests r INDEXED BY idx_check_requests_merge_queue_batch
           LEFT JOIN check_result_observations o ON o.id = r.observation_id AND +o.project_id = r.project_id
          WHERE +r.project_id = ?1
            AND r.merge_queue_batch_id = ?2
            AND r.merge_queue_batch_id IS NOT NULL
          ORDER BY r.merge_queue_lane, r.number";

async fn lanes(db: &LocalDb, project: &str, batch: &QueueBatch) -> DbResult<Vec<Lane>> {
    let project = project.to_owned();
    db.query_all(
        BATCH_LANES_SQL,
        (batch.project_id.clone(), batch.id.clone()),
        move |row| {
            let number = row.i64(0)? as u64;
            let suite = row.text(1)?;
            let lane = row.text(2)?;
            let platform = lane
                .strip_prefix(suite.as_str())
                .and_then(|s| s.strip_prefix('@'))
                .map(str::to_owned);
            Ok(Lane {
                request_uri: cairn_uri::build_project_check_request_uri(&project, number),
                number,
                suite,
                platform,
                state: row.text(3)?,
                executor: row.opt_text(4)?,
                wait_summary: row.opt_text(5)?,
                diagnostic: row.opt_text(6)?,
                observation_uri: row
                    .opt_i64(7)?
                    .map(|n| cairn_uri::build_project_check_observation_uri(&project, n as u64)),
            })
        },
    )
    .await
}

async fn batch(db: &LocalDb, project: &str, batch: &QueueBatch) -> DbResult<Batch> {
    let state = if batch.wait == Some(BatchWait::Publishing) {
        "publishing"
    } else if batch.state == BatchState::Queued {
        "queued"
    } else {
        "running"
    };
    let started_at_ms = db
        .query_opt(
            "SELECT at_ms FROM merge_queue_events INDEXED BY idx_merge_queue_events_subject
          WHERE +project_id = ?1 AND subject_id = ?2 AND subject_kind = 'batch'
            AND from_state = 'queued' AND to_state = 'running'
          ORDER BY id LIMIT 1",
            (batch.project_id.clone(), batch.id.clone()),
            |row| row.i64(0),
        )
        .await?;
    Ok(Batch {
        id: batch.id.clone(),
        pool: pool_label(batch.pool),
        purpose: match batch.purpose {
            BatchPurpose::Ordinary => "ordinary",
            BatchPurpose::MainRedFix => "main_red_fix",
            BatchPurpose::Survivor => "bisect",
            BatchPurpose::RecoveryProbe => "probe",
        },
        state,
        base_sha: batch.base_sha.clone(),
        candidate_sha: batch.candidate_sha.clone(),
        started_at_ms,
        members: members(db, project, &batch.id).await?,
        lanes: lanes(db, project, batch).await?,
    })
}

async fn repair(
    db: &LocalDb,
    project: &str,
    entry: &QueueEntry,
) -> DbResult<(Option<String>, Option<String>)> {
    let row = db
        .query_opt(
            "SELECT f.state, i.number, x.seq, j.uri_segment
           FROM merge_queue_fixes f
           LEFT JOIN issues i ON i.id = f.issue_id
           LEFT JOIN executions x ON x.id = f.execution_id AND +x.issue_id = f.issue_id
           LEFT JOIN jobs j ON j.execution_id = x.id AND j.parent_job_id IS NULL AND j.branch = ?2
          WHERE f.entry_id = ?1 ORDER BY j.created_at, j.rowid LIMIT 1",
            (entry.id.clone(), entry.branch.clone()),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_i64(1)?,
                    row.opt_i64(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await?;
    Ok(match row {
        Some((state, Some(number), Some(seq), Some(segment))) => (
            Some(cairn_uri::build_node_uri(
                project,
                number as i32,
                seq as i32,
                &segment,
            )),
            Some(state),
        ),
        Some((state, ..)) => (None, Some(state)),
        None => (None, None),
    })
}

async fn outcomes(db: &LocalDb, project: &str, project_id: &str) -> DbResult<Vec<Outcome>> {
    let mut result = Vec::new();
    for event in store::recent_terminal_events(db, project_id).await? {
        let (batch_id, members, (repair_node_uri, repair_state)) = if event.is_batch {
            let members = members(db, project, &event.subject_id).await?;
            (Some(event.subject_id), members, (None, None))
        } else if let Some(entry) = store::get_entry(db, &event.subject_id).await? {
            (
                event.batch_id,
                vec![member(db, project, &entry).await?],
                repair(db, project, &entry).await?,
            )
        } else {
            (event.batch_id, Vec::new(), (None, None))
        };
        result.push(Outcome {
            timestamp_ms: event.at_ms,
            outcome: event.outcome,
            reason: event.reason,
            batch_id,
            members,
            repair_node_uri,
            repair_state,
        });
    }
    Ok(result)
}

const REPAIR_MEMBERS_SQL: &str = "SELECT q.issue_id
   FROM merge_queue_batch_members bm
   JOIN merge_queue_entries q ON q.id = bm.entry_id
  WHERE bm.batch_id = ?1
    AND +q.owner_batch_id = bm.batch_id";

const REPAIR_FIX_LINKS_SQL: &str = "SELECT f.incident_issue_id
   FROM main_incident_fixes f INDEXED BY idx_main_incident_fixes_fix
  WHERE f.fix_issue_id = ?1
    AND f.cleared_at IS NULL
    AND +f.project_id = ?2";

const TIP_OBSERVATIONS_SQL: &str =
    "SELECT o.id, o.check_name, o.verdict_platform, o.ran_at, o.verdict
   FROM check_result_observations o INDEXED BY idx_check_result_observations_project_commit
  WHERE o.project_id = ?1
    AND o.commit_sha = ?2
    AND o.failure_kind IS NULL";

const EVIDENCE_FOR_OBSERVATION_SQL: &str = "SELECT e.fingerprint, e.generation, e.issue_id
   FROM main_incident_evidence e INDEXED BY idx_main_incident_evidence_observation
  WHERE e.observation_id = ?1
    AND e.observation_id IS NOT NULL
    AND +e.project_id = ?2
    AND e.generation IS NOT NULL
    AND e.issue_id IS NOT NULL";

const INCIDENTS_FOR_ISSUE_SQL: &str =
    "SELECT m.created_at, m.fingerprint, m.generation, m.identity, m.class
   FROM main_incidents m INDEXED BY idx_main_incidents_issue
  WHERE m.issue_id = ?1
    AND +m.project_id = ?2";

const INCIDENT_BY_KEY_SQL: &str = "SELECT m.created_at, m.identity, m.class
   FROM main_incidents m INDEXED BY sqlite_autoindex_main_incidents_1
  WHERE m.project_id = ?1
    AND m.fingerprint = ?2
    AND m.generation = ?3
    AND +m.issue_id = ?4";

const OPEN_INCIDENT_ISSUE_SQL: &str = concat!(
    "SELECT i.number, i.title
       FROM issues i
      WHERE i.id = ?1
        AND +i.project_id = ?2
        AND i.closed_at IS NULL
        AND i.merged_at IS NULL
        AND i.done_at IS NULL
        AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")",
);

async fn main_incidents(
    db: &LocalDb,
    project: &str,
    project_id: &str,
    blocked_tip: Option<&str>,
    repair_batches: Vec<&str>,
) -> DbResult<Vec<Incident>> {
    if blocked_tip.is_none() && repair_batches.is_empty() {
        return Ok(Vec::new());
    }
    let project = project.to_owned();
    let project_id = project_id.to_owned();
    let blocked_tip = blocked_tip.map(str::to_owned);
    let repair_batches: Vec<String> = repair_batches.into_iter().map(str::to_owned).collect();
    // WHY: Turso re-evaluates `IN (SELECT ...)` and correlated `OR EXISTS` per outer row;
    // drive from the current commit's observations and active repair batches via indexed point seeks.
    db.read(move |conn| {
        let project = project.clone();
        let project_id = project_id.clone();
        let blocked_tip = blocked_tip.clone();
        let repair_batches = repair_batches.clone();
        Box::pin(async move {
            let mut repair_issue_ids = std::collections::BTreeSet::<String>::new();
            let mut member_issues = std::collections::BTreeSet::<String>::new();
            for batch_id in &repair_batches {
                let mut rows = conn
                    .query(REPAIR_MEMBERS_SQL, params![batch_id.as_str()])
                    .await?;
                while let Some(row) = rows.next().await? {
                    let issue_id = row.text(0)?;
                    member_issues.insert(issue_id.clone());
                    repair_issue_ids.insert(issue_id);
                }
            }
            for fix_issue_id in &member_issues {
                let mut rows = conn
                    .query(
                        REPAIR_FIX_LINKS_SQL,
                        params![fix_issue_id.as_str(), project_id.as_str()],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    repair_issue_ids.insert(row.text(0)?);
                }
            }

            let mut tip_incident_keys = std::collections::BTreeSet::<(String, i64, String)>::new();
            if let Some(tip) = blocked_tip.as_deref() {
                let mut latest_by_lane = std::collections::HashMap::<
                    (String, Option<String>),
                    (i64, String, String),
                >::new();
                let mut rows = conn
                    .query(TIP_OBSERVATIONS_SQL, params![project_id.as_str(), tip])
                    .await?;
                while let Some(row) = rows.next().await? {
                    let id = row.text(0)?;
                    let check_name = row.text(1)?;
                    let platform = row.opt_text(2)?;
                    let ran_at = row.i64(3)?;
                    let verdict = row.text(4)?;
                    let key = (check_name, platform);
                    let replace = match latest_by_lane.get(&key) {
                        None => true,
                        Some((prev_ran_at, prev_id, _)) => {
                            (ran_at, id.as_str()) > (*prev_ran_at, prev_id.as_str())
                        }
                    };
                    if replace {
                        latest_by_lane.insert(key, (ran_at, id, verdict));
                    }
                }
                for (_, obs_id, verdict) in latest_by_lane.into_values() {
                    if verdict == "passed" {
                        continue;
                    }
                    let mut rows = conn
                        .query(
                            EVIDENCE_FOR_OBSERVATION_SQL,
                            params![obs_id.as_str(), project_id.as_str()],
                        )
                        .await?;
                    while let Some(row) = rows.next().await? {
                        tip_incident_keys.insert((row.text(0)?, row.i64(1)?, row.text(2)?));
                    }
                }
            }

            let mut representative =
                std::collections::HashMap::<String, (i64, String, i64, String, String)>::new();
            let mut consider = |issue_id: String,
                                created_at: i64,
                                fingerprint: String,
                                generation: i64,
                                identity: String,
                                class: String| {
                let replace = match representative.get(&issue_id) {
                    None => true,
                    Some((prev_created, prev_fp, prev_gen, _, _)) => {
                        (created_at, fingerprint.as_str(), generation)
                            < (*prev_created, prev_fp.as_str(), *prev_gen)
                    }
                };
                if replace {
                    representative.insert(
                        issue_id,
                        (created_at, fingerprint, generation, identity, class),
                    );
                }
            };

            for issue_id in &repair_issue_ids {
                let mut rows = conn
                    .query(
                        INCIDENTS_FOR_ISSUE_SQL,
                        params![issue_id.as_str(), project_id.as_str()],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    consider(
                        issue_id.clone(),
                        row.i64(0)?,
                        row.text(1)?,
                        row.i64(2)?,
                        row.text(3)?,
                        row.text(4)?,
                    );
                }
            }

            for (fingerprint, generation, issue_id) in tip_incident_keys {
                let mut rows = conn
                    .query(
                        INCIDENT_BY_KEY_SQL,
                        params![
                            project_id.as_str(),
                            fingerprint.as_str(),
                            generation,
                            issue_id.as_str()
                        ],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    consider(
                        issue_id.clone(),
                        row.i64(0)?,
                        fingerprint.clone(),
                        generation,
                        row.text(1)?,
                        row.text(2)?,
                    );
                }
            }

            let mut ranked = Vec::new();
            for (issue_id, (created_at, _, _, identity, class)) in representative {
                let mut rows = conn
                    .query(
                        OPEN_INCIDENT_ISSUE_SQL,
                        params![issue_id.as_str(), project_id.as_str()],
                    )
                    .await?;
                if let Some(row) = rows.next().await? {
                    ranked.push((created_at, row.i64(0)?, class, identity, row.text(1)?));
                }
            }
            ranked.sort_by_key(|entry| (entry.0, entry.1));
            ranked.truncate(8);
            Ok(ranked
                .into_iter()
                .map(|(created_at, number, class, identity, title)| Incident {
                    reference: cairn_uri::build_issue_uri(&project, number as i32),
                    signature: serde_json::Value::String(format!(
                        "{}: {}",
                        compact_line(&class, 24),
                        compact_line(&identity, 72)
                    )),
                    reason: compact_line(&title, 112),
                    opened_at_ms: created_at * 1_000,
                })
                .collect())
        })
    })
    .await
}

fn compact_line(text: &str, limit: usize) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = line.chars();
    let mut summary: String = chars.by_ref().take(limit).collect();
    if chars.next().is_some() {
        summary.pop();
        summary.push('…');
    }
    summary
}

fn classify_wait(
    wait: Option<EntryWait>,
    wait_base: Option<&str>,
    main_tip: Option<&str>,
    behind_batch: bool,
) -> Wait {
    match wait {
        Some(EntryWait::AwaitingPlacement) => Wait::AwaitingPlacement,
        Some(EntryWait::AwaitingPlatform) => Wait::AwaitingPlatform,
        Some(EntryWait::BaseRed) if main_tip.is_some() && wait_base == main_tip => {
            Wait::IncidentPaused
        }
        Some(EntryWait::IdentifierRules) if behind_batch => Wait::BehindBatch,
        _ => Wait::None,
    }
}

fn wait_warns(state: Wait, wait: Option<EntryWait>) -> bool {
    match state {
        Wait::AwaitingPlatform | Wait::IncidentPaused => true,
        Wait::None => matches!(
            wait,
            Some(EntryWait::PolicyBlocked | EntryWait::Infrastructure)
        ),
        Wait::AwaitingPlacement | Wait::BehindBatch => false,
    }
}

fn classify_attention(action_required: bool, warning: bool, work: bool) -> Attention {
    if action_required {
        Attention::ActionRequired
    } else if warning {
        Attention::Warning
    } else if work {
        Attention::Running
    } else {
        Attention::Idle
    }
}

async fn snapshot(
    db: &LocalDb,
    project: &str,
    project_id: &str,
    main_tip: Option<String>,
    enabled: bool,
) -> DbResult<Snapshot> {
    let rows = store::live_batches(db, project_id).await?;
    let mut active_batches = Vec::new();
    for row in &rows {
        active_batches.push(batch(db, project, row).await?);
    }
    let mut recovery_incidents = Vec::new();
    let mut breaker = None;
    for row in store::active_incidents(db, project_id).await? {
        let escalated = row.state == store::IncidentState::Escalated;
        if escalated {
            breaker = Some(Breaker {
                status: "escalated",
                incident_ref: row.id.clone(),
                escalated_at_ms: row.escalated_at_ms,
            });
        }
        recovery_incidents.push(Incident {
            reference: row.id,
            signature: serde_json::from_str(&row.signature_json)
                .unwrap_or(serde_json::Value::String(row.signature_json)),
            reason: if escalated {
                "Recovery requires operator attention"
            } else {
                "Batch recovery is open"
            }
            .into(),
            opened_at_ms: row.opened_at_ms,
        });
    }

    let busy_identifier_rules = rows
        .iter()
        .filter_map(|row| serde_json::from_str::<SealedCandidate>(row.sealed_json.as_deref()?).ok())
        .flat_map(|sealed| sealed.scope.identifier_rules)
        .collect();
    let mut queued_entries = Vec::new();
    let mut blocked_count = 0;
    for entry in store::active_entries(db, project_id).await? {
        if entry.state != EntryState::Queued {
            continue;
        }
        let scope: Option<CandidateScope> = entry
            .scope_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        let pool = scope.as_ref().and_then(|s| s.pool).unwrap_or(Pool::H);
        let behind_batch = scope
            .as_ref()
            .is_some_and(|scope| !scope.identifier_rules.is_disjoint(&busy_identifier_rules));
        let wait_state = classify_wait(
            entry.wait,
            entry.wait_base_sha.as_deref(),
            main_tip.as_deref(),
            behind_batch,
        );
        blocked_count += usize::from(wait_warns(wait_state, entry.wait));
        queued_entries.push(Queued {
            member: member(db, project, &entry).await?,
            pool: pool_label(pool),
            risk_tier: entry.risk_tier.as_str(),
            required_platforms: scope.map(|s| {
                s.lanes
                    .into_iter()
                    .filter_map(|l| l.platform)
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect()
            }),
            checked_in_at_ms: entry.checked_in_at_ms,
            wait_state,
            wait_reason: entry.wait.map(EntryWait::as_str),
            wait_since_ms: entry.wait_since_ms,
            incident_ref: entry.incident_ref,
        });
    }
    let blocked_tip = main_tip.as_deref().filter(|_| {
        queued_entries
            .iter()
            .any(|entry| matches!(entry.wait_state, Wait::IncidentPaused))
    });
    let repair_batches = rows
        .iter()
        .filter(|batch| batch.purpose == BatchPurpose::MainRedFix)
        .map(|batch| batch.id.as_str())
        .collect();
    let incidents = main_incidents(db, project, project_id, blocked_tip, repair_batches).await?;
    let escalated_issues = db
        .query_all(
            "SELECT DISTINCT i.number FROM merge_queue_fixes f
             JOIN issues i ON i.id = f.issue_id AND +i.project_id = f.project_id
             WHERE f.project_id = ?1 AND f.state = 'escalated' AND i.closed_at IS NULL
               AND i.merged_at IS NULL AND i.done_at IS NULL ORDER BY i.number",
            (project_id.to_owned(),),
            |row| row.i64(0),
        )
        .await?
        .into_iter()
        .map(|number| cairn_uri::build_issue_uri(project, number as i32))
        .collect::<Vec<_>>();
    let attention_state = classify_attention(
        breaker.is_some() || !escalated_issues.is_empty(),
        !incidents.is_empty() || !recovery_incidents.is_empty() || blocked_count > 0,
        !active_batches.is_empty() || !queued_entries.is_empty(),
    );
    Ok(Snapshot {
        enabled,
        main_tip,
        incidents,
        recovery_incidents,
        breaker,
        escalated_issues,
        active_batch_count: active_batches.len(),
        queued_count: queued_entries.len(),
        blocked_count,
        attention_state,
        active_batches,
        queued_entries,
        recent_outcomes: outcomes(db, project, project_id).await?,
    })
}

fn member_label(member: &Member) -> String {
    let issue = match (&member.issue_uri, member.issue_number) {
        (Some(uri), Some(n)) => format!("[#{n}]({uri})"),
        _ => member.entry_id.clone(),
    };
    let title = member
        .issue_title
        .as_deref()
        .map(|title| format!(" {}", title.replace('\n', " ")))
        .unwrap_or_default();
    let pr = match (member.pr_number, &member.pr_url) {
        (Some(n), Some(url)) => format!(" ([PR #{n}]({url}))"),
        (Some(n), None) => format!(" (PR #{n})"),
        _ => String::new(),
    };
    format!(
        "{issue}{title}{pr} — {} @ {}",
        member.branch, member.head_sha
    )
}

fn render(snapshot: &Snapshot) -> String {
    use std::fmt::Write as _;
    let mut out = format!("# Merge queue\n\nOpt-in: {}. Main tip: {}.\n\n{} active batches, {} queued entries, {} blocked.\n",
        if snapshot.enabled { "enabled" } else { "disabled" },
        snapshot.main_tip.as_deref().unwrap_or("unavailable"),
        snapshot.active_batch_count, snapshot.queued_count, snapshot.blocked_count);
    if !snapshot.incidents.is_empty() || !snapshot.recovery_incidents.is_empty() {
        out.push_str("\n## Incidents\n\n");
        for incident in snapshot
            .incidents
            .iter()
            .chain(&snapshot.recovery_incidents)
        {
            let link = if incident.reference.starts_with("cairn://") {
                format!("[Incident issue]({})", incident.reference)
            } else {
                incident.reference.clone()
            };
            let _ = writeln!(
                out,
                "- {link}: {} ({}).",
                incident.reason, incident.signature
            );
        }
    }
    if !snapshot.escalated_issues.is_empty() {
        out.push_str("\n## Escalated queue fixes\n\n");
        for issue in &snapshot.escalated_issues {
            let _ = writeln!(out, "- [Issue]({issue})");
        }
    }
    out.push_str("\n## Active batches\n\n");
    if snapshot.active_batches.is_empty() {
        out.push_str("None.\n");
    }
    for batch in &snapshot.active_batches {
        let _ = writeln!(
            out,
            "### Pool {} · {} · {}\n\nBatch {} on {}{}\n",
            batch.pool,
            batch.purpose,
            batch.state,
            batch.id,
            batch.base_sha,
            batch
                .candidate_sha
                .as_deref()
                .map(|sha| format!(", candidate {sha}"))
                .unwrap_or_default()
        );
        for member in &batch.members {
            let _ = writeln!(out, "- {}", member_label(member));
        }
        for lane in &batch.lanes {
            let _ = write!(
                out,
                "- [{}]({}): {}",
                lane.suite, lane.request_uri, lane.state
            );
            if let Some(platform) = &lane.platform {
                let _ = write!(out, " on {platform}");
            }
            if let Some(executor) = &lane.executor {
                let _ = write!(out, " · {executor}");
            }
            if let Some(wait) = lane.wait_summary.as_ref().or(lane.diagnostic.as_ref()) {
                let _ = write!(out, " · {wait}");
            }
            if let Some(uri) = &lane.observation_uri {
                let _ = write!(out, " · [observation]({uri})");
            }
            out.push('\n');
        }
        out.push('\n');
    }
    out.push_str("\n## Queued entries (oldest first)\n\n");
    if snapshot.queued_entries.is_empty() {
        out.push_str("None.\n");
    }
    for entry in &snapshot.queued_entries {
        let wait = if entry.wait_state == Wait::None {
            entry.wait_reason.unwrap_or("no recorded wait")
        } else {
            entry.wait_state.label()
        };
        let _ = writeln!(
            out,
            "- {} · Pool {} · {wait}",
            member_label(&entry.member),
            entry.pool
        );
    }
    out.push_str("\n## Recent outcomes\n\n");
    if snapshot.recent_outcomes.is_empty() {
        out.push_str("None.\n");
    }
    for event in &snapshot.recent_outcomes {
        let at = chrono::DateTime::from_timestamp_millis(event.timestamp_ms)
            .map(|at| at.to_rfc3339())
            .unwrap_or_else(|| event.timestamp_ms.to_string());
        let _ = write!(out, "- {at}: {}", event.outcome);
        if let Some(reason) = &event.reason {
            let _ = write!(out, " · {reason}");
        }
        if let Some(batch_id) = &event.batch_id {
            let _ = write!(out, " · batch {batch_id}");
        }
        if let Some(uri) = &event.repair_node_uri {
            let _ = write!(out, " · [queue fix]({uri})");
        }
        if let Some(state) = &event.repair_state {
            let _ = write!(out, " · repair {state}");
        }
        out.push('\n');
        for member in &event.members {
            let _ = writeln!(out, "  - {}", member_label(member));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn queue_projection_links_use_numbered_addresses() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("queue.db"))
            .await
            .unwrap();
        db.execute_script(r#"
            INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                VALUES('p','w','P','proj','',1,1);
            INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
                VALUES('i','p',7,'Queued change','active','active','none',1,1);
            INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
                VALUES('x','queue-fix','i','p','complete',1,2);
            INSERT INTO jobs(id,execution_id,issue_id,project_id,status,uri_segment,node_name,branch,created_at,updated_at)
                VALUES('j','x','i','p','complete','builder','builder','topic',1,1);
        "#).await.unwrap();
        let new_entry = |issue: &str, at| store::NewEntry {
            project_id: "p".into(),
            issue_id: issue.into(),
            branch: "topic".into(),
            head_sha: format!("head-{at}"),
            authorization_ref: format!("auth-{at}"),
            priority: store::EntryPriority::Ordinary,
            risk_tier: store::RiskTier::Ordinary,
            risk_reason: None,
            scope_json: None,
            reentry_of: None,
            fix_round: 0,
            publication_id: None,
            execution_id: None,
            node_id: None,
            submission_id: None,
            precondition: None,
            now_ms: at,
        };
        let store::CheckIn::Inserted(ejected) =
            store::check_in(&db, &new_entry("i", 1)).await.unwrap()
        else {
            panic!("expected check-in")
        };
        db.execute(
            "INSERT INTO merge_queue_events(project_id,subject_kind,subject_id,from_state,to_state,reason,at_ms)
               VALUES('p','entry',?1,'queued','ejected','merge_conflict',2)",
            (ejected.clone(),),
        ).await.unwrap();
        db.execute(
            "UPDATE merge_queue_entries SET state='ejected' WHERE id=?1",
            (ejected.clone(),),
        )
        .await
        .unwrap();
        db.execute("INSERT INTO merge_queue_fixes(entry_id,project_id,issue_id,ejection,landed_sha,original_head,
                           diagnostics,fix_round,execution_id,opened_at_ms,deadline_ms,state)
                       VALUES(?1,'p','i','merge_conflict','base','head-1','conflict',1,'x',2,100,'open')",
            (ejected.clone(),)).await.unwrap();
        let store::CheckIn::Inserted(active) =
            store::check_in(&db, &new_entry("i", 3)).await.unwrap()
        else {
            panic!("expected check-in")
        };
        let store::BatchAssembly::Created(batch_id) = store::create_batch(
            &db,
            &store::NewBatch {
                project_id: "p".into(),
                pool: Pool::H,
                purpose: BatchPurpose::Ordinary,
                parent_batch_id: None,
                incident_ref: None,
                base_sha: "base".into(),
                entry_ids: vec![active],
                now_ms: 4,
            },
        )
        .await
        .unwrap() else {
            panic!("expected batch")
        };
        db.execute(OBSERVATION, ()).await.unwrap();
        db.execute(
            "INSERT INTO check_requests(id,project_id,suite,consumer,requester_ref,priority,state,accepted_at_ms,
              state_since_ms,updated_ms,number,merge_queue_batch_id,merge_queue_lane,observation_id)
              VALUES('request','p','test','merge_queue','queue','interactive','recorded',4,5,5,23,?1,'test@linux','ledger-id')",
            (batch_id.clone(),),
        ).await.unwrap();
        let mut live = store::get_batch(&db, &batch_id).await.unwrap().unwrap();
        for (purpose, state, wait, purpose_label, state_label) in [
            (
                BatchPurpose::Ordinary,
                BatchState::Queued,
                None,
                "ordinary",
                "queued",
            ),
            (
                BatchPurpose::MainRedFix,
                BatchState::Running,
                Some(BatchWait::Publishing),
                "main_red_fix",
                "publishing",
            ),
            (
                BatchPurpose::Survivor,
                BatchState::Running,
                None,
                "bisect",
                "running",
            ),
            (
                BatchPurpose::RecoveryProbe,
                BatchState::VerifyingSurvivors,
                None,
                "probe",
                "running",
            ),
        ] {
            live.purpose = purpose;
            live.state = state;
            live.wait = wait;
            let projected = batch(&db, "proj", &live).await.unwrap();
            assert_eq!(projected.purpose, purpose_label);
            assert_eq!(projected.state, state_label);
        }
        db.execute(
            "UPDATE merge_queue_entries SET wait='awaiting_platform' WHERE owner_batch_id=?1",
            (batch_id.clone(),),
        )
        .await
        .unwrap();
        let snapshot = snapshot(&db, "proj", "p", Some("base".into()), true)
            .await
            .unwrap();
        let value = serde_json::to_value(&snapshot).unwrap();
        assert_eq!(value["activeBatchCount"], 1);
        assert_eq!(value["queuedCount"], 0);
        assert_eq!(value["blockedCount"], 0);
        assert_eq!(value["attentionState"], "running");
        assert_eq!(value["activeBatches"][0]["lanes"][0]["platform"], "linux");
        assert_eq!(value["recentOutcomes"][0]["reason"], "merge_conflict");
        assert_eq!(value["recentOutcomes"][0]["repairState"], "open");

        fn links(value: &serde_json::Value, found: &mut Vec<String>) {
            match value {
                serde_json::Value::String(s) if s.starts_with("cairn://") => found.push(s.clone()),
                serde_json::Value::Array(rows) => rows.iter().for_each(|row| links(row, found)),
                serde_json::Value::Object(row) => {
                    row.values().for_each(|value| links(value, found))
                }
                _ => {}
            }
        }
        let mut found = Vec::new();
        links(&value, &mut found);
        found.sort_unstable();
        found.dedup();
        assert_eq!(
            found,
            [
                "cairn://p/proj/7",
                "cairn://p/proj/7/2/builder",
                "cairn://p/proj/check-observations/57",
                "cairn://p/proj/check-requests/23",
            ]
        );
        let markdown = render(&snapshot);
        for uri in found {
            assert_eq!(cairn_uri::parse_uri(&uri).unwrap().to_uri(), uri);
            assert!(markdown.contains(&uri), "{uri} missing in Markdown");
        }

        db.execute(
            "UPDATE merge_queue_fixes SET state='escalated' WHERE entry_id=?1",
            (ejected.clone(),),
        )
        .await
        .unwrap();
        for timestamp in 7..=20 {
            db.execute(
                "INSERT INTO merge_queue_events(project_id,subject_kind,subject_id,from_state,to_state,reason,at_ms)
                   VALUES('p','entry',?1,'queued','withdrawn','filer_requested',?2)",
                (ejected.clone(), timestamp),
            ).await.unwrap();
        }
        let escalated = super::snapshot(&db, "proj", "p", Some("base".into()), true)
            .await
            .unwrap();
        assert_eq!(escalated.escalated_issues, ["cairn://p/proj/7"]);
        assert!(matches!(
            escalated.attention_state,
            Attention::ActionRequired
        ));
        db.execute(
            "INSERT INTO merge_queue_events(project_id,subject_kind,subject_id,from_state,to_state,reason,at_ms)
               VALUES('p','batch',?1,'running','aborted','stale',20)",
            (batch_id.clone(),),
        ).await.unwrap();
        let history = outcomes(&db, "proj", "p").await.unwrap();
        assert_eq!(history.len(), 12);
        assert_eq!(history[0].outcome, "aborted");
        assert_eq!(history[0].reason.as_deref(), Some("stale"));
        assert_eq!(history[0].members[0].issue_number, Some(7));
        assert_eq!(history[1].outcome, "withdrawn");
        assert_eq!(history[1].timestamp_ms, 20);
        assert_eq!(history[11].timestamp_ms, 10);
    }

    #[tokio::test]
    async fn projection_shows_only_current_blockers_and_live_repairs() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("queue.db"))
            .await
            .unwrap();
        db.execute_script(
            r"
            INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                VALUES('p','w','P','proj','',1,1);
            INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
                VALUES ('incident','p',7,'Main red' || char(10) || printf('%0400d',0),'active',1,1),
                       ('history','p',8,'Historical incident','active',1,1),
                       ('change','p',9,'Queued change','active',1,1),
                       ('repair','p',10,'Repair','active',1,1);
            INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
                VALUES ('p','fp',1,'test:linux' || char(10) || printf('%04200d',0),printf('%04200d',0),'test-failure','incident',1),
                       ('p','fp',2,'test:linux',printf('%04200d',0),'test-failure','incident',2),
                       ('p','old',1,'other:linux',printf('%04200d',0),'test-failure','history',1);
            INSERT INTO merge_queue_batches(id,project_id,pool,purpose,base_sha,state,created_at_ms,state_since_ms,updated_ms)
                VALUES ('ordinary','p','h','ordinary','tip','running',1,1,1),
                       ('fix','p','m','main_red_fix','tip','aborted',1,1,1);
            INSERT INTO merge_queue_entries(id,project_id,issue_id,branch,head_sha,authorization_ref,priority,risk_tier,
                                            checked_in_at_ms,first_checked_in_at_ms,state,state_since_ms,updated_ms)
                VALUES ('queued','p','change','topic','head','auth','ordinary','ordinary',1,1,'queued',1,1),
                       ('repair-entry','p','repair','repair','fix-head','auth2','p0_unblock','ordinary',1,1,'queued',1,1);
            INSERT INTO merge_queue_batch_members(batch_id,entry_id,project_id,position)
                VALUES ('ordinary','repair-entry','p',0),('fix','repair-entry','p',0);
            UPDATE merge_queue_entries SET state='batched', owner_batch_id='ordinary' WHERE id='repair-entry';
            INSERT INTO main_incident_fixes(id,project_id,incident_issue_id,fix_issue_id,stamped_by_json,stamped_at)
                VALUES ('link','p','incident','repair','{}',1);
            INSERT INTO check_result_observations
                (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                 exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                 duration_ms,cadence,output_tail,number,verdict_platform,failure_kind)
                VALUES ('red','p','tip','tree','test','input','env',1,'failed',1,0,1,1,5,1,'manual','red',1,'linux',NULL),
                       ('infra','p','tip','tree','test','input','env',1,'failed',1,0,1,1,6,1,'manual','infra',2,'linux','infrastructure'),
                       ('old','p','old-tip','tree','test','input','env',1,'failed',1,0,1,1,7,1,'manual','old',3,'linux',NULL);
            INSERT INTO main_incident_evidence
                (project_id,fingerprint,event_key,draft_json,body,observation_id,author_principal_json,
                 appearance_snapshot_json,created_at,issue_id,issue_uri,generation,comment_id,filed_at)
                VALUES ('p','fp','a','{}','','red','{}','{}',1,'incident','cairn://p/proj/7',1,'comment-a',1),
                       ('p','fp','b','{}','','red','{}','{}',1,'incident','cairn://p/proj/7',2,'comment-b',1),
                       ('p','old','a','{}','','old','{}','{}',1,'history','cairn://p/proj/8',1,'comment-old',1);
            ",
        )
        .await
        .unwrap();

        async fn assert_projection(db: &LocalDb, tip: &str, attention: &str, attributed: bool) {
            let projection = snapshot(db, "proj", "p", Some(tip.into()), true)
                .await
                .unwrap();
            let json = serde_json::to_value(&projection).unwrap();
            assert_eq!(json["attentionState"], attention);
            let incidents = json["incidents"].as_array().unwrap();
            assert_eq!(incidents.len(), usize::from(attributed));
            if attributed {
                let incident = &incidents[0];
                assert_eq!(incident["ref"], "cairn://p/proj/7");
                assert_eq!(incident["openedAtMs"], 1000);
                let signature = incident["signature"].as_str().unwrap();
                assert!(signature.starts_with("test-failure: test:linux "));
                assert!(signature.chars().count() <= 98 && !signature.contains('\n'));
                let reason = incident["reason"].as_str().unwrap();
                assert!(reason.starts_with("Main red "));
                assert!(reason.chars().count() <= 112 && !reason.contains('\n'));
            }
            assert!(json.to_string().len() < 4096);
            let markdown = render(&projection);
            let batches = markdown.find("## Active batches").unwrap();
            assert!(batches < 1024);
            assert!(markdown[batches..].contains("## Queued entries"));
            assert_eq!(
                markdown.matches("[Incident issue]").count(),
                usize::from(attributed)
            );
        }

        assert_projection(&db, "tip", "running", false).await;
        db.execute(
            "UPDATE merge_queue_entries SET wait='base_red', wait_base_sha='tip' WHERE id='queued'",
            (),
        )
        .await
        .unwrap();
        assert_projection(&db, "tip", "warning", true).await;
        assert_projection(&db, "next-tip", "running", false).await;

        db.execute(
            "INSERT INTO check_result_observations
                (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                 exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                 duration_ms,cadence,output_tail,number,verdict_platform)
             VALUES ('rerun','p','tip','tree','test','input','env',0,'passed',1,0,1,1,5,1,'requested','ok',4,'linux')",
            (),
        )
        .await
        .unwrap();
        assert_projection(&db, "tip", "warning", false).await;

        db.execute_script(
            "UPDATE merge_queue_batches SET state='running' WHERE id='fix';
             UPDATE merge_queue_entries SET owner_batch_id='fix' WHERE id='repair-entry';",
        )
        .await
        .unwrap();
        assert_projection(&db, "next-tip", "warning", true).await;
        db.execute(
            "UPDATE main_incident_fixes SET cleared_at=2 WHERE id='link'",
            (),
        )
        .await
        .unwrap();
        assert_projection(&db, "next-tip", "running", false).await;

        db.execute_script(
            "UPDATE merge_queue_batches SET state='aborted' WHERE id='fix';
             INSERT INTO merge_queue_batches(id,project_id,pool,purpose,base_sha,state,created_at_ms,state_since_ms,updated_ms)
                VALUES('direct','p','m','main_red_fix','next-tip','running',2,2,2);
             INSERT INTO merge_queue_entries(id,project_id,issue_id,branch,head_sha,authorization_ref,priority,risk_tier,
                                             checked_in_at_ms,first_checked_in_at_ms,state,state_since_ms,updated_ms,owner_batch_id)
                VALUES('direct-entry','p','incident','incident-fix','direct-head','auth3','p0_unblock','ordinary',2,2,'batched',2,2,'direct');
             INSERT INTO merge_queue_batch_members(batch_id,entry_id,project_id,position)
                VALUES('direct','direct-entry','p',0);",
        )
        .await
        .unwrap();
        assert_projection(&db, "next-tip", "warning", true).await;
    }

    #[test]
    fn queue_wait_and_indicator_match_the_display_contract() {
        use EntryWait::*;
        for (wait, wait_base, tip, behind, expected, warns) in [
            (
                AwaitingPlacement,
                Some("main"),
                Some("main"),
                true,
                Wait::AwaitingPlacement,
                false,
            ),
            (
                AwaitingPlatform,
                Some("main"),
                Some("main"),
                true,
                Wait::AwaitingPlatform,
                true,
            ),
            (
                BaseRed,
                Some("main"),
                Some("main"),
                true,
                Wait::IncidentPaused,
                true,
            ),
            (BaseRed, Some("old"), Some("main"), true, Wait::None, false),
            (BaseRed, None, None, false, Wait::None, false),
            (
                IdentifierRules,
                None,
                Some("main"),
                true,
                Wait::BehindBatch,
                false,
            ),
            (
                IdentifierRules,
                None,
                Some("main"),
                false,
                Wait::None,
                false,
            ),
            (Coalescing, None, Some("main"), true, Wait::None, false),
            (PolicyBlocked, None, Some("main"), true, Wait::None, true),
            (Infrastructure, None, Some("main"), true, Wait::None, true),
        ] {
            let actual = classify_wait(Some(wait), wait_base, tip, behind);
            assert_eq!(actual, expected, "{wait:?}");
            assert_eq!(wait_warns(actual, Some(wait)), warns, "{wait:?}");
        }
        for (action, warning, work, expected) in [
            (true, true, true, "attention"),
            (true, false, false, "attention"),
            (false, true, true, "warning"),
            (false, true, false, "warning"),
            (false, false, true, "running"),
            (false, false, false, "idle"),
        ] {
            assert_eq!(
                serde_json::to_value(classify_attention(action, warning, work)).unwrap(),
                expected
            );
        }
    }

    const OBSERVATION: &str = "INSERT INTO check_result_observations
        (id, project_id, commit_sha, tree_hash, check_name, input_hash, environment_fingerprint,
         exit_code, verdict, complete, reusable, parser_version, result_schema_version, ran_at,
         duration_ms, cadence, output_tail, number)
        VALUES ('ledger-id', 'p', 'candidate', 'tree', 'test', 'input', 'env', 0, 'passed',
                1, 1, 1, 1, 5, 1, 'manual', 'ok', 57)";

    #[tokio::test]
    async fn merge_queue_projection_queries_seek_their_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("plan.db"))
            .await
            .unwrap();
        let cases: &[(&str, &str)] = &[
            (BATCH_LANES_SQL, "idx_check_requests_merge_queue_batch"),
            (
                REPAIR_MEMBERS_SQL,
                "sqlite_autoindex_merge_queue_batch_members_1",
            ),
            (REPAIR_FIX_LINKS_SQL, "idx_main_incident_fixes_fix"),
            (
                TIP_OBSERVATIONS_SQL,
                "idx_check_result_observations_project_commit",
            ),
            (
                EVIDENCE_FOR_OBSERVATION_SQL,
                "idx_main_incident_evidence_observation",
            ),
            (INCIDENTS_FOR_ISSUE_SQL, "idx_main_incidents_issue"),
            (INCIDENT_BY_KEY_SQL, "sqlite_autoindex_main_incidents_1"),
            (OPEN_INCIDENT_ISSUE_SQL, "sqlite_autoindex_issues_1"),
        ];
        for (sql, expected_index) in cases {
            let plan = db
                .query_all(format!("EXPLAIN QUERY PLAN {sql}"), (), |row| row.text(3))
                .await
                .unwrap();
            let joined = plan.join("\n");
            assert!(
                joined.contains(expected_index),
                "expected {expected_index} in plan for:\n{sql}\ngot:\n{joined}"
            );
            assert!(
                !joined.contains("SCAN "),
                "unexpected table scan in plan for:\n{sql}\ngot:\n{joined}"
            );
        }
    }
}
