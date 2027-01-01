use crate::landing::{
    merged_through_pull_request, parse_intent, recorded_publication, OperatorRequestSubject,
    Publication, PublicationDetail, PullRequestPublication,
};
use crate::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use uuid::Uuid;

pub const MERGE_QUEUE_ATTEMPT_PREFIX: &str = "mq-";

pub fn is_merge_queue_attempt(attempt_id: &str) -> bool {
    attempt_id.starts_with(MERGE_QUEUE_ATTEMPT_PREFIX)
}

// WHY: cairn-core's landing transaction and cairn-pr's `child_landing` journal each publication as
// `{attempt}-publication-{n}`; an approval ceremony publishes under its own id.
fn base_attempt_id(attempt_id: &str) -> &str {
    attempt_id
        .rsplit_once("-publication-")
        .filter(|(_, n)| n.parse::<u32>().is_ok())
        .map_or(attempt_id, |(base, _)| base)
}

pub async fn attempt_initiator(
    db: &LocalDb,
    attempt_id: &str,
    surface: &'static str,
) -> Result<Option<super::resolution::PrResolutionAttribution>, String> {
    let decision = db
        .query_opt(
            "SELECT authority_decision_json FROM merge_attempt_events
              WHERE attempt_id = ?1 AND sequence = 0",
            params![base_attempt_id(attempt_id).to_string()],
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| format!("who started this merge is unreadable: {error}"))?
        .flatten();
    Ok(decision.as_deref().and_then(|decision| {
        super::resolution::PrResolutionAttribution::from_authority_decision(decision, surface)
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicationOutcome {
    Refused(String),
    TargetMoved { observed: Option<String> },
    Unknown(String),
    Accepted { detail: Option<String> },
}

pub struct PendingPublication {
    pub attempt_id: String,
    pub project_id: String,
    pub merge_request_id: Option<String>,
    pub request: Option<OperatorRequestSubject>,
    pub sync: Option<OperatorRequestSubject>,
    pub batch: Option<OperatorRequestSubject>,
    pub job_id: String,
    pub target_ref: String,
    pub source_ref: String,
    pub policy_json: String,
    pub next_sequence: i64,
    pub journaled_at: i64,
    pub answered: bool,
    pub publication: Publication,
    pub local: bool,
    pub generation: Option<i64>,
    pub pull_request: Option<PullRequestPublication>,
}

pub async fn request_publication_pending(db: &LocalDb, attempt_id: &str) -> Result<bool, String> {
    Ok(pending_publications(db, None).await?.iter().any(|pending| {
        pending.merge_request_id.is_none()
            && pending.sync.is_none()
            && pending.batch.is_none()
            && pending.job_id == attempt_id
    }))
}

pub async fn sync_publication_pending(db: &LocalDb, attempt_id: &str) -> Result<bool, String> {
    Ok(pending_publications(db, None)
        .await?
        .iter()
        .any(|pending| pending.sync.is_some() && pending.job_id == attempt_id))
}

pub async fn pending_publications(
    db: &LocalDb,
    mr_id: Option<&str>,
) -> Result<Vec<PendingPublication>, String> {
    let rows = db
        .query_all(
            "SELECT e.attempt_id, e.project_id, e.merge_request_id, e.job_id, e.target_ref,
                    e.source_ref, e.policy_json, e.sequence, e.created_at,
                    e.state = 'indeterminate',
                    (SELECT i.detail FROM merge_attempt_events i
                      WHERE i.attempt_id = e.attempt_id AND i.state = 'executing'
                        AND i.detail LIKE '{\"publication\":%'
                      ORDER BY i.sequence DESC LIMIT 1)
               FROM merge_attempt_events e
              WHERE e.state IN ('executing', 'indeterminate')
                AND (?1 IS NULL OR e.merge_request_id = ?1)
                AND e.sequence = (SELECT MAX(l.sequence) FROM merge_attempt_events l
                                   WHERE l.attempt_id = e.attempt_id)
                AND EXISTS (SELECT 1 FROM merge_attempt_events i
                             WHERE i.attempt_id = e.attempt_id AND i.state = 'executing'
                               AND i.detail LIKE '{\"publication\":%')",
            params![mr_id.map(str::to_string)],
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.text(5)?,
                    row.text(6)?,
                    row.i64(7)?,
                    (row.i64(8)?, row.i64(9)? != 0),
                    row.opt_text(10)?,
                ))
            },
        )
        .await
        .map_err(|error| format!("unsettled publications are unreadable: {error}"))?;
    Ok(rows
        .into_iter()
        .filter_map(
            |(
                attempt_id,
                project_id,
                mr,
                job_id,
                target_ref,
                source_ref,
                policy,
                sequence,
                (journaled_at, answered),
                detail,
            )| {
                let publication = detail.as_deref().and_then(parse_intent);
                if publication.is_none() {
                    log::warn!(
                        "publication {attempt_id} is unsettled but its intent is unreadable"
                    );
                }
                let metadata = detail
                    .as_deref()
                    .and_then(|detail| serde_json::from_str::<PublicationDetail>(detail).ok());
                let local = metadata
                    .as_ref()
                    .and_then(|value| value.local)
                    .unwrap_or(false);
                let generation = metadata.as_ref().and_then(|value| value.issue_generation);
                let pull_request = metadata
                    .as_ref()
                    .and_then(|value| value.pull_request.clone());
                let subject = metadata.and_then(|value| value.subject);
                let (request, sync, batch) = match subject {
                    Some(subject) => (
                        subject.operator_request,
                        subject.upstream_sync,
                        subject.merge_queue_batch,
                    ),
                    None => (None, None, None),
                };
                Some(PendingPublication {
                    local,
                    generation,
                    pull_request,
                    request,
                    sync,
                    batch,
                    attempt_id,
                    project_id,
                    merge_request_id: mr,
                    job_id,
                    target_ref,
                    source_ref,
                    policy_json: policy,
                    next_sequence: sequence + 1,
                    journaled_at,
                    answered,
                    publication: publication?,
                })
            },
        )
        .collect())
}

pub async fn has_unsettled_landing(db: &LocalDb, mr_id: &str) -> bool {
    match pending_publications(db, Some(mr_id)).await {
        Ok(pending) => !pending.is_empty(),
        Err(error) => {
            // WHY: Treat an unreadable journal as unsettled so an accepted landing cannot be
            // mistaken for a close.
            log::warn!("{error}");
            true
        }
    }
}

pub async fn current_pending_publications(
    db: &LocalDb,
    mr_id: &str,
) -> Result<Vec<PendingPublication>, String> {
    let generation = merge_request_generation(db, mr_id).await?;
    let mut pending = pending_publications(db, Some(mr_id)).await?;
    pending.retain(|publication| {
        generation.is_none_or(|now| now == publication.generation.unwrap_or(0))
    });
    Ok(pending)
}

async fn merge_request_generation(db: &LocalDb, mr_id: &str) -> Result<Option<i64>, String> {
    db.query_opt(
        "SELECT i.resolution_generation FROM merge_requests m
           JOIN issues i ON i.id = m.issue_id WHERE m.id = ?1",
        params![mr_id.to_string()],
        |row| row.i64(0),
    )
    .await
    .map_err(|error| format!("landing generation is unreadable: {error}"))
}

#[derive(Debug, Clone, Copy)]
pub struct MergeAttemptJournal<'a> {
    pub attempt_id: &'a str,
    pub project_id: &'a str,
    pub merge_request_id: Option<&'a str>,
    pub job_id: &'a str,
    pub target_ref: &'a str,
    pub source_ref: &'a str,
    pub policy_json: &'a str,
}

#[derive(Debug, Clone, Default)]
pub struct JournalEntry {
    pub detail: Option<String>,
    pub intent_digest_sha256: Option<String>,
    pub challenge_id: Option<String>,
    pub approval_id: Option<String>,
    pub human_principal_json: Option<String>,
    pub human_appearance_json: Option<String>,
    pub verification_json: Option<String>,
}

fn ownerless_subject(attempt: &MergeAttemptJournal<'_>) -> Option<serde_json::Value> {
    attempt.merge_request_id.is_none().then(|| {
        let kind = if crate::jj::is_upstream_sync_attempt(attempt.job_id) {
            "upstreamSync"
        } else if is_merge_queue_attempt(attempt.job_id) {
            "mergeQueueBatch"
        } else {
            "operatorRequest"
        };
        serde_json::json!({
            kind: {
                "attemptId": attempt.job_id,
                "projectId": attempt.project_id,
                "source": attempt.source_ref,
                "target": attempt.target_ref,
            }
        })
    })
}

fn journal_detail(attempt: &MergeAttemptJournal<'_>, detail: Option<&str>) -> Option<String> {
    let Some(subject) = ownerless_subject(attempt) else {
        return detail.map(str::to_string);
    };
    let subject_json = subject.to_string();
    Some(match detail {
        None => serde_json::json!({ "subject": subject }).to_string(),
        Some(text) => match serde_json::from_str::<serde_json::Value>(text) {
            Ok(serde_json::Value::Object(fields)) if fields.contains_key("subject") => {
                text.to_string()
            }
            Ok(serde_json::Value::Object(fields)) if fields.is_empty() => {
                serde_json::json!({ "subject": subject }).to_string()
            }
            Ok(serde_json::Value::Object(_)) => {
                let open = text.trim_end();
                let open = &open[..open.len() - 1];
                format!("{open},\"subject\":{subject_json}}}")
            }
            _ => serde_json::json!({ "message": text, "subject": subject }).to_string(),
        },
    })
}

pub async fn journal_merge_attempt_event(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    sequence: i64,
    state: &str,
    entry: &JournalEntry,
) -> Result<(), String> {
    insert_attempt_event(db, attempt, sequence, state, entry, false)
        .await
        .map(|_| ())
}

async fn insert_attempt_event(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    sequence: i64,
    state: &str,
    entry: &JournalEntry,
    only_while_agents_merge: bool,
) -> Result<bool, String> {
    db.execute(
        "INSERT INTO merge_attempt_events (
            event_id, attempt_id, sequence, project_id, merge_request_id, job_id,
            state, target_ref, source_ref, intent_digest_sha256, challenge_id, approval_id,
            policy_json, human_principal_json, human_appearance_json, verification_json,
            detail, created_at
         ) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18
            WHERE ?19 = 0 OR EXISTS (
                SELECT 1 FROM projects WHERE id = ?4 AND base_merge_authority = 'agents')",
        params![
            Uuid::new_v4().to_string(),
            attempt.attempt_id,
            sequence,
            attempt.project_id,
            attempt.merge_request_id,
            attempt.job_id,
            state,
            attempt.target_ref,
            attempt.source_ref,
            entry.intent_digest_sha256.as_deref(),
            entry.challenge_id.as_deref(),
            entry.approval_id.as_deref(),
            attempt.policy_json,
            entry.human_principal_json.as_deref(),
            entry.human_appearance_json.as_deref(),
            entry.verification_json.as_deref(),
            journal_detail(attempt, entry.detail.as_deref()).as_deref(),
            chrono::Utc::now().timestamp(),
            i64::from(only_while_agents_merge),
        ],
    )
    .await
    .map(|inserted| inserted == 1)
    .map_err(|error| format!("Failed to journal merge attempt event: {error}"))
}

async fn lands_only_while_agents_merge(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
) -> Result<bool, String> {
    if attempt.merge_request_id.is_none() {
        return Ok(false);
    }
    let (outside_base, _) = super::landing_policy::BaseMergeGate::NotApplicable.journal();
    let crosses_base = db
        .query_opt_text(
            "SELECT state FROM merge_attempt_events WHERE attempt_id = ?1 AND sequence = 0",
            params![base_attempt_id(attempt.attempt_id).to_string()],
        )
        .await
        .map_err(|error| format!("the merge's policy decision is unreadable: {error}"))?
        .is_none_or(|state| state != outside_base);
    Ok(crosses_base
        && !attempt_initiator(db, attempt.attempt_id, "landing-publication")
            .await?
            .is_some_and(|merged_by| merged_by.is_operator()))
}

pub async fn journal_policy_gate_event(
    db: &LocalDb,
    subject: &crate::merge_requests::context::LandingSubject,
    state: &str,
    stored_policy: &str,
    attribution: Option<&super::resolution::PrResolutionAttribution>,
    detail: Option<&str>,
) -> Result<String, String> {
    let authority_decision = attribution.map(|value| {
        serde_json::json!({
            "legacyActorKind": value.actor_kind,
            "legacyActorIdentity": value.actor_identity,
            "surface": value.surface,
        })
        .to_string()
    });
    let owner_id = subject.owner_id();
    let event_id = Uuid::new_v4().to_string();
    let detail = journal_detail(
        &MergeAttemptJournal {
            attempt_id: &event_id,
            project_id: &subject.project_id,
            merge_request_id: subject.merge_request_id(),
            job_id: owner_id,
            target_ref: &subject.target_branch,
            source_ref: &subject.source_branch,
            policy_json: stored_policy,
        },
        detail,
    );
    db.execute(
        "INSERT INTO merge_attempt_events (
            event_id, attempt_id, sequence, project_id, merge_request_id, job_id,
            state, target_ref, source_ref, policy_json, authority_decision_json,
            detail, created_at
         ) VALUES (?1, ?1, 0, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            event_id.as_str(),
            subject.project_id.as_str(),
            subject.merge_request_id(),
            owner_id,
            state,
            subject.target_branch.as_str(),
            subject.source_branch.as_str(),
            stored_policy,
            authority_decision.as_deref(),
            detail.as_deref(),
            chrono::Utc::now().timestamp(),
        ],
    )
    .await
    .map_err(|error| format!("Failed to journal merge policy decision: {error}"))?;
    Ok(event_id)
}

pub async fn journal_merge_attempt_terminal(
    db: &LocalDb,
    attempt: MergeAttemptJournal<'_>,
    state: &str,
    detail: Option<&str>,
) -> Result<(), String> {
    journal_merge_attempt_event(
        db,
        &attempt,
        1,
        state,
        &JournalEntry {
            detail: detail.map(str::to_string),
            ..JournalEntry::default()
        },
    )
    .await
}

pub const INTENT_SEQUENCE: i64 = 1;
const MERGED_SEQUENCE: i64 = 2;

pub fn short(oid: &str) -> &str {
    &oid[..oid.len().min(12)]
}

type InFlightKey = (std::path::PathBuf, String);

fn in_flight() -> &'static Mutex<HashSet<InFlightKey>> {
    static IN_FLIGHT: OnceLock<Mutex<HashSet<InFlightKey>>> = OnceLock::new();
    IN_FLIGHT.get_or_init(|| Mutex::new(HashSet::new()))
}

fn in_flight_key(db: &LocalDb, attempt_id: &str) -> InFlightKey {
    (db.path().to_path_buf(), attempt_id.to_string())
}

pub struct InFlight(InFlightKey);

impl InFlight {
    pub fn enter(db: &LocalDb, attempt_id: &str) -> Self {
        let key = in_flight_key(db, attempt_id);
        if let Ok(mut set) = in_flight().lock() {
            set.insert(key.clone());
        }
        Self(key)
    }

    pub fn try_enter(db: &LocalDb, attempt_id: &str) -> Option<Self> {
        let key = in_flight_key(db, attempt_id);
        let mut set = in_flight().lock().ok()?;
        set.insert(key.clone()).then(|| Self(key))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Ok(mut set) = in_flight().lock() {
            set.remove(&self.0);
        }
    }
}

pub fn is_in_flight(db: &LocalDb, attempt_id: &str) -> bool {
    in_flight()
        .lock()
        .map(|set| set.contains(&in_flight_key(db, attempt_id)))
        .unwrap_or(true)
}

fn landing_jobs() -> std::sync::MutexGuard<'static, HashMap<String, usize>> {
    static LANDING: OnceLock<Mutex<HashMap<String, usize>>> = OnceLock::new();
    LANDING
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

// WHY: An attempt's opening journal row outlives a process that stops mid-landing, so a landing that
// has published nothing is known only to the process driving it. Marks are counted because a second
// merge call on the same pull request can end while the first still lands.
pub struct LandingMark(String);

impl LandingMark {
    pub fn enter(job_id: &str) -> Self {
        *landing_jobs().entry(job_id.to_string()).or_default() += 1;
        Self(job_id.to_string())
    }
}

impl Drop for LandingMark {
    fn drop(&mut self) {
        let mut landing = landing_jobs();
        if let Some(marks) = landing.get_mut(&self.0) {
            *marks -= 1;
            if *marks == 0 {
                landing.remove(&self.0);
            }
        }
    }
}

pub fn job_is_landing(job_id: &str) -> bool {
    landing_jobs().contains_key(job_id)
}

#[derive(Debug, Clone)]
pub struct PublishedLanding {
    pub publication: Publication,
    pub attempt_id: String,
    pub recording_pending: Option<String>,
    pub _driving: PublicationInFlight,
}

// WHY: Hold the in-flight mark through outcome recording or handoff; otherwise recovery can settle
// a publication its owner is still recording.
#[derive(Clone)]
pub struct PublicationInFlight {
    _held: Arc<InFlight>,
}

impl PublicationInFlight {
    pub fn enter(db: &LocalDb, attempt_id: &str) -> Result<Self, String> {
        InFlight::try_enter(db, attempt_id)
            .map(|driving| Self {
                _held: Arc::new(driving),
            })
            .ok_or_else(|| {
                format!("publication attempt {attempt_id} is already being driven in this process")
            })
    }
}

impl std::fmt::Debug for PublicationInFlight {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PublicationInFlight")
    }
}

pub struct RecordedLanding {
    pub commit: String,
    pub target_branch: String,
    pub expected_old: Option<String>,
    pub merged_by_github: bool,
}

pub async fn recorded_landing(
    db: &LocalDb,
    mr_id: &str,
) -> Result<Option<RecordedLanding>, String> {
    let row = db
        .query_opt(
            "SELECT merged_commit, target_branch FROM merge_requests
              WHERE id = ?1 AND status = 'merged' AND merged_commit IS NOT NULL",
            params![mr_id.to_string()],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("the merge request is unreadable: {error}"))?;
    let Some((commit, target_branch)) = row else {
        return Ok(None);
    };
    let expected_old = recorded_publication(db, mr_id, &commit)
        .await?
        .map(|publication| publication.expected_old);
    let merged_by_github = merged_through_pull_request(db, mr_id, &commit).await?;
    Ok(Some(RecordedLanding {
        merged_by_github,
        commit,
        target_branch,
        expected_old,
    }))
}

pub async fn journal_publication_intent(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: &Publication,
    preview_relevant: Option<bool>,
) -> Result<(), String> {
    journal_publication_intent_at(db, attempt, publication, false, preview_relevant, None).await
}

// WHY: GitHub names the landing commit only in its answer, so the intent carries the validated
// local commit and a second event restates the publication with the commit GitHub wrote.
pub async fn journal_pull_request_publication(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: &Publication,
    pull_request: PullRequestPublication,
    preview_relevant: Option<bool>,
) -> Result<(), String> {
    journal_publication_intent_at(
        db,
        attempt,
        publication,
        false,
        preview_relevant,
        Some(pull_request),
    )
    .await
}

async fn journal_publication_intent_at(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: &Publication,
    local: bool,
    preview_relevant: Option<bool>,
    pull_request: Option<PullRequestPublication>,
) -> Result<(), String> {
    let sequence = match &pull_request {
        Some(PullRequestPublication { merged: true, .. }) => MERGED_SEQUENCE,
        Some(_) | None => INTENT_SEQUENCE,
    };
    let generation = match attempt.merge_request_id {
        None => None,
        Some(mr_id) => merge_request_generation(db, mr_id).await?,
    };
    // WHY: Recovery finds intents by their serialized prefix, so publication must be the first key.
    let detail = serde_json::to_string(&PublicationDetail {
        publication: publication.clone(),
        local: Some(local),
        issue_generation: generation,
        preview_relevant,
        subject: None,
        pull_request,
    })
    .map_err(|error| error.to_string())?;
    let only_while_agents_merge =
        sequence == INTENT_SEQUENCE && lands_only_while_agents_merge(db, attempt).await?;
    // WHY: the intent is written only if agents may still merge in that same statement, so a save
    // that reserves the base falls wholly before this landing or wholly after it.
    let recorded = insert_attempt_event(
        db,
        attempt,
        sequence,
        "executing",
        &JournalEntry {
            detail: Some(detail),
            ..JournalEntry::default()
        },
        only_while_agents_merge,
    )
    .await?;
    if recorded {
        Ok(())
    } else {
        Err(super::landing_policy::RESERVED_FOR_OPERATOR.to_string())
    }
}

pub async fn begin_landing_publication(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: Publication,
    local: bool,
    preview_relevant: Option<bool>,
) -> Result<PublishedLanding, String> {
    let driving = PublicationInFlight::enter(db, attempt.attempt_id)?;
    journal_publication_intent_at(db, attempt, &publication, local, preview_relevant, None).await?;
    Ok(PublishedLanding {
        publication,
        attempt_id: attempt.attempt_id.to_string(),
        recording_pending: None,
        _driving: driving,
    })
}

async fn outcome_sequence(db: &LocalDb, attempt_id: &str) -> Result<i64, String> {
    db.query_opt_i64(
        "SELECT MAX(sequence) FROM merge_attempt_events
          WHERE attempt_id = ?1 AND state = 'executing'",
        params![attempt_id.to_string()],
    )
    .await
    .map(|last| last.unwrap_or(INTENT_SEQUENCE) + 1)
    .map_err(|error| format!("the publication's journal is unreadable: {error}"))
}

pub async fn journal_publication_outcome(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: &Publication,
    outcome: &PublicationOutcome,
) -> Result<(), String> {
    let (state, detail) = match outcome {
        PublicationOutcome::Refused(reason) => ("failed", Some(format!("not landed: {reason}"))),
        PublicationOutcome::TargetMoved { observed } => (
            "failed",
            Some(format!(
                "target moved: `{}` no longer held {}{}",
                publication.target_branch,
                short(&publication.expected_old),
                observed
                    .as_deref()
                    .map(|now| format!(" (it holds {})", short(now)))
                    .unwrap_or_default()
            )),
        ),
        PublicationOutcome::Unknown(why) => (
            "indeterminate",
            Some(format!(
                "publishing {} to `{}` has no known outcome: {why}",
                short(&publication.landing_commit),
                publication.target_branch
            )),
        ),
        PublicationOutcome::Accepted { detail } => ("succeeded", detail.clone()),
    };
    journal_merge_attempt_event(
        db,
        attempt,
        outcome_sequence(db, attempt.attempt_id).await?,
        state,
        &JournalEntry {
            detail,
            ..JournalEntry::default()
        },
    )
    .await
}

pub async fn journal_accepted_publication(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: &Publication,
    detail: Option<String>,
) -> Result<(), String> {
    let Some(mr_id) = attempt.merge_request_id else {
        return Err(
            "an operator request's publication has no merge-request record to wait on; \
                    its landing journals the outcome itself"
                .to_string(),
        );
    };
    if recorded_landing(db, mr_id)
        .await?
        .is_none_or(|landing| landing.commit != publication.landing_commit)
    {
        return Err("landing is accepted but its merge-request record is pending".to_string());
    }
    let outcome = PublicationOutcome::Accepted { detail };
    let Err(error) = journal_publication_outcome(db, attempt, publication, &outcome).await else {
        return Ok(());
    };
    let settled = db
        .query_opt(
            "SELECT state, detail FROM merge_attempt_events
              WHERE attempt_id = ?1 AND sequence = ?2",
            params![
                attempt.attempt_id,
                outcome_sequence(db, attempt.attempt_id).await?
            ],
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|read| format!("{error} (and its existing outcome is unreadable: {read})"))?;
    let Some((state, settled_detail)) = settled else {
        return Err(error);
    };
    let landed = settled_detail
        .as_deref()
        .and_then(|detail| serde_json::from_str::<serde_json::Value>(detail).ok())
        .and_then(|detail| detail.get("landedCommit")?.as_str().map(str::to_string));
    let ours = &publication.landing_commit;
    match (state.as_str(), landed.as_deref()) {
        ("succeeded", Some(commit)) if commit == ours => {
            log::info!(
                "landing: publication {} of {ours} was already settled as landed by recovery; \
                 its outcome stands as recorded",
                attempt.attempt_id
            );
            Ok(())
        }
        (state, landed) => Err(format!(
            "The merge landed {ours} on `{}`, but the journal already settles its publication {} \
             as `{state}` with landed commit {}. The two records contradict each other; the \
             landing on origin is what to check.",
            publication.target_branch,
            attempt.attempt_id,
            landed.unwrap_or("(none)"),
        )),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandedShape {
    pub parents: Vec<String>,
    pub tree: String,
}
