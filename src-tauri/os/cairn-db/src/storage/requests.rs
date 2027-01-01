use super::authority;
use super::security_key_ceremonies::KeyProof;
use super::security_keys::SecurityKeyScope;
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::params;
use cairn_common::identity::{
    AppearanceSnapshot, AppearanceTransport, PrincipalRef, ProofAlgorithm, VerificationMethod,
    VerificationStatus,
};
use cairn_common::requests::*;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Clone)]
pub struct NormalizedRequest {
    pub workspace_id: String,
    pub kind: RequestKind,
    pub target: Option<String>,
    pub target_identity: String,
    pub coalescing_key: Option<String>,
    pub contribution: RequestContribution,
}
#[derive(Debug, Clone)]
pub struct RequestGateState {
    pub state: RequestState,
    pub accepted: bool,
}

fn error(message: impl Into<String>) -> DbError {
    DbError::internal(message)
}
fn encode<T: Serialize + ?Sized>(v: &T) -> DbResult<String> {
    serde_json::to_string(v).map_err(|e| error(format!("request encoding: {e}")))
}
fn decode<T: DeserializeOwned>(s: &str) -> DbResult<T> {
    serde_json::from_str(s).map_err(|e| error(format!("unreadable request record: {e}")))
}
fn word<T: DeserializeOwned>(s: &str) -> DbResult<T> {
    decode(&encode(s)?)
}
fn id() -> String {
    uuid::Uuid::new_v4().to_string()
}
fn nonblank(s: &str) -> bool {
    !s.trim().is_empty()
}
fn runless(c: &RequestContribution) -> bool {
    c.run_id.is_empty()
}
async fn text<P: crate::turso::params::IntoParams + Send>(
    conn: &TrackedConnection,
    sql: &str,
    p: P,
) -> DbResult<Option<String>> {
    let mut rows = conn.query(sql, p).await?;
    rows.next().await?.map(|r| r.text(0)).transpose()
}

async fn members(conn: &TrackedConnection, cohort: &str) -> DbResult<Vec<String>> {
    let mut rows=conn.query("SELECT request_id FROM request_cohort_members WHERE cohort_id=?1 AND request_id IN (SELECT id FROM requests WHERE cohort_id=?1) ORDER BY request_id",params![cohort]).await?;
    let mut out = vec![];
    while let Some(r) = rows.next().await? {
        out.push(r.text(0)?);
    }
    Ok(out)
}
async fn contributions(
    conn: &TrackedConnection,
    request: &str,
) -> DbResult<Vec<RequestContribution>> {
    let mut rows=conn.query("SELECT id,request_id,origin_uri,run_id,principal_json,wake_destination,rationale,requirements_json,minimum_target,normalized_target_json,active,satisfied_by_attempt,created_at,owner_uri,answered_by_call,withdrawal_json,filer_appearance_json FROM request_requesters WHERE request_id=?1 ORDER BY created_at,id",params![request]).await?;
    let mut out = vec![];
    while let Some(r) = rows.next().await? {
        out.push(RequestContribution {
            id: r.text(0)?,
            request_id: r.text(1)?,
            // WHY: the row keeps the bytes it was filed with; readers compare one spelling.
            origin_uri: cairn_uri::canonical_home(&r.text(2)?),
            run_id: r.text(3)?,
            principal: decode(&r.text(4)?)?,
            wake_destination: cairn_uri::canonical_home(&r.text(5)?),
            rationale: r.text(6)?,
            requirements: decode(&r.text(7)?)?,
            minimum_target: r.opt_text(8)?,
            normalized_target: decode(&r.text(9)?)?,
            active: r.i64(10)? != 0,
            satisfied_by_attempt: r.opt_text(11)?,
            created_at: r.i64(12)?,
            owner_uri: cairn_uri::canonical_home(&r.text(13)?),
            answered_by_call: r.i64(14)? != 0,
            withdrawal: r.opt_text(15)?.map(|value| decode(&value)).transpose()?,
            filer_appearance: r.opt_text(16)?.map(|value| decode(&value)).transpose()?,
            waiting: vec![],
        });
    }
    drop(rows);
    for c in &mut out {
        let mut rows = conn
            .query(
                "SELECT uri FROM request_waiting WHERE contribution_id=?1 ORDER BY uri",
                params![c.id.clone()],
            )
            .await?;
        while let Some(r) = rows.next().await? {
            c.waiting.push(r.text(0)?);
        }
    }
    Ok(out)
}
fn attempt_row(r: &crate::turso::Row) -> DbResult<RequestAttempt> {
    Ok(RequestAttempt {
        id: r.text(0)?,
        authorization_event_id: r.text(1)?,
        acceptance: decode(&r.text(2)?)?,
        state: word(&r.text(3)?)?,
        claim_id: r.opt_text(4)?,
        outcome: r.opt_text(5)?.map(|s| word(&s)).transpose()?,
        report: r.opt_text(6)?.map(|s| decode(&s)).transpose()?,
        updated_at: r.i64(7)?,
    })
}
const ATTEMPT_COLUMNS: &str="a.id,a.authorization_event_id,a.acceptance_json,a.state,a.claim_id,a.outcome,a.report_json,a.updated_at";
async fn attempt_conn(conn: &TrackedConnection, event: &str) -> DbResult<Option<RequestAttempt>> {
    let mut rows=conn.query(format!("SELECT {ATTEMPT_COLUMNS} FROM request_attempts a WHERE a.authorization_event_id=?1"),params![event]).await?;
    rows.next().await?.as_ref().map(attempt_row).transpose()
}
async fn request_uri_conn(conn: &TrackedConnection, request: &str) -> DbResult<String> {
    let number = text(
        conn,
        "SELECT CAST(number AS TEXT) FROM requests WHERE id=?1",
        params![request],
    )
    .await?
    .and_then(|number| number.parse().ok())
    .ok_or_else(|| error("request has no number"))?;
    Ok(cairn_uri::build_request_uri(number))
}

pub struct RequestStatusFact {
    pub id: String,
    pub kind: RequestKind,
    pub state: RequestState,
    pub at: i64,
    pub exit_code: Option<i64>,
    pub timed_out: bool,
}

pub async fn status_facts(
    conn: &TrackedConnection,
    ids: Vec<String>,
) -> DbResult<Vec<RequestStatusFact>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let binds = vec!["?"; ids.len()].join(", ");
    let sql = format!(
        "SELECT r.id, r.kind, r.state, r.updated_at,
           CASE WHEN r.state IN ('done', 'failed') AND r.kind = 'fenced_command'
                THEN json_extract(r.report_json, '$.evidence.exitCode') END,
           CASE WHEN r.state IN ('done', 'failed') AND r.kind = 'fenced_command'
                THEN json_extract(r.report_json, '$.evidence.timedOut') END
         FROM requests r WHERE r.id IN ({binds})"
    );
    let mut rows = conn.query(&sql, ids).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(RequestStatusFact {
            id: row.text(0)?,
            kind: word(&row.text(1)?)?,
            state: word(&row.text(2)?)?,
            at: row.i64(3)?,
            exit_code: row.opt_i64(4)?,
            timed_out: row.opt_i64(5)?.unwrap_or(0) != 0,
        });
    }
    Ok(out)
}

async fn get_conn(conn: &TrackedConnection, request: &str) -> DbResult<Option<OperatorRequest>> {
    let mut rows=conn.query("SELECT r.id,r.workspace_id,r.cohort_id,r.kind,r.target,r.target_identity,r.coalescing_key,c.revision,r.state,r.created_at,r.updated_at,r.current_attempt,r.fulfilled_by_attempt,r.report_json,r.number FROM requests r JOIN request_cohorts c ON c.id=r.cohort_id WHERE r.id=?1",params![request]).await?;
    let Some(r) = rows.next().await? else {
        return Ok(None);
    };
    let kind: RequestKind = word(&r.text(3)?)?;
    let mut out = OperatorRequest {
        id: r.text(0)?,
        uri: cairn_uri::build_request_uri(
            r.opt_i64(14)?
                .and_then(|number| u64::try_from(number).ok())
                .unwrap_or_default(),
        ),
        workspace_id: r.text(1)?,
        cohort_id: r.text(2)?,
        member_request_ids: vec![],
        kind,
        target: r.opt_text(4)?,
        target_identity: r.text(5)?,
        coalescing_key: r.opt_text(6)?,
        revision: r.i64(7)?,
        state: word(&r.text(8)?)?,
        created_at: r.i64(9)?,
        updated_at: r.i64(10)?,
        current_attempt: r.opt_text(11)?,
        fulfilled_by_attempt: r.opt_text(12)?,
        report: r.opt_text(13)?.map(|s| decode(&s)).transpose()?,
        requesters: vec![],
        facts: None,
        attempts: vec![],
        chains: vec![],
        available: false,
        unavailable_reason: Some(
            "consumer availability is supplied by the registered runner service".into(),
        ),
        verification_floor: kind.verification_floor(),
        headline: None,
        progress: None,
    };
    drop(rows);
    out.member_request_ids = members(conn, &out.cohort_id).await?;
    for m in &out.member_request_ids {
        out.requesters.extend(contributions(conn, m).await?);
    }
    let open = text(
        conn,
        "SELECT id FROM request_cohorts WHERE id=?1 AND state='open'",
        params![out.cohort_id.clone()],
    )
    .await?
    .is_some();
    if open {
        let mut rows = conn
            .query(
                "SELECT id FROM requests WHERE cohort_id=?1 AND state='open' ORDER BY id",
                params![out.cohort_id.clone()],
            )
            .await?;
        out.member_request_ids.clear();
        while let Some(row) = rows.next().await? {
            out.member_request_ids.push(row.text(0)?);
        }
    }
    out.facts = facts_conn(conn, &out.cohort_id, None).await?;
    let mut rows=conn.query(format!("SELECT DISTINCT {ATTEMPT_COLUMNS} FROM request_attempts a JOIN request_attempt_members m ON m.attempt_id=a.id WHERE m.request_id IN (SELECT request_id FROM request_cohort_members WHERE cohort_id=?1) ORDER BY a.updated_at,a.id"),params![out.cohort_id.clone()]).await?;
    while let Some(r) = rows.next().await? {
        out.attempts.push(attempt_row(&r)?);
    }
    drop(rows);
    for attempt in &out.attempts {
        for chain in chains_conn(conn, &attempt.id).await? {
            let child_request_uri = match &chain.child_request_id {
                Some(child) => Some(request_uri_conn(conn, child).await?),
                None => None,
            };
            out.chains.push(RequestChainLink {
                parent_attempt_id: chain.parent_attempt_id,
                ordinal: chain.ordinal,
                kind: chain.kind,
                commit: chain.commit,
                state: chain.state,
                deadline_unix_ms: chain.deadline_unix_ms,
                child_request_uri,
                child_uri: chain.child_uri,
                refusal: chain.refusal,
            });
        }
    }
    Ok(Some(out))
}
async fn facts_conn(
    conn: &TrackedConnection,
    cohort: &str,
    version: Option<i64>,
) -> DbResult<Option<RequestFacts>> {
    const COLUMNS: &str =
        "version,schema_version,revision,observed_at,document_json,unavailable_reason";
    let mut rows = match version {
        None => conn.query(format!("SELECT {COLUMNS} FROM request_facts WHERE cohort_id=?1 ORDER BY version DESC LIMIT 1"), params![cohort.to_string()]).await?,
        Some(version) => conn.query(format!("SELECT {COLUMNS} FROM request_facts WHERE cohort_id=?1 AND version=?2"), params![cohort.to_string(), version]).await?,
    };
    let Some(r) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(RequestFacts {
        version: r.i64(0)?,
        schema_version: r
            .i64(1)?
            .try_into()
            .map_err(|_| error("invalid facts schema"))?,
        revision: r.i64(2)?,
        observed_at: r.i64(3)?,
        document: decode(&r.text(4)?)?,
        unavailable: r.opt_text(5)?,
    }))
}

pub async fn get_facts_version(
    db: &LocalDb,
    request: &str,
    version: i64,
) -> DbResult<Option<RequestFacts>> {
    let request = request.to_string();
    db.read(move |conn| {
        let request = request.clone();
        Box::pin(async move {
            let cohort = text(
                conn,
                "SELECT cohort_id FROM requests WHERE id=?1",
                params![request],
            )
            .await?
            .ok_or_else(|| error("request not found"))?;
            facts_conn(conn, &cohort, Some(version)).await
        })
    })
    .await
}

pub async fn get_request(db: &LocalDb, request: &str) -> DbResult<Option<OperatorRequest>> {
    let request_owned = request.to_string();

    db.read(move |conn| {
        let request = request_owned.clone();
        Box::pin(async move {
            let request = request.as_str();
            get_conn(conn, request).await
        })
    })
    .await
}
pub async fn list_requests(
    db: &LocalDb,
    workspace: &str,
    filter: &RequestFilter,
    limit: Option<usize>,
) -> DbResult<Vec<OperatorRequest>> {
    let limit = super::sql_limit(limit);
    let workspace_owned = workspace.to_string();
    let filter_owned = filter.clone();

    db.read(move |conn| { let workspace=workspace_owned.clone(); let filter=filter_owned.clone(); Box::pin(async move {let workspace=workspace.as_str(); let filter=&filter;
        let [requester,flat_requester]=either_spelling(filter.requester.as_deref(),cairn_uri::home_spellings);
        let [waiting,flat_waiting]=either_spelling(filter.waiting.as_deref(),cairn_uri::address_spellings);
        let mut rows=conn.query("SELECT (SELECT MIN(rep.id) FROM requests rep WHERE rep.cohort_id=c.id AND rep.state=c.state) FROM requests r JOIN request_cohorts c ON c.id=r.cohort_id WHERE r.workspace_id=?1 AND (?2 IS NULL OR c.state=?2) AND (?3 IS NULL OR r.kind=?3) AND (?4 IS NULL OR EXISTS(SELECT 1 FROM request_requesters x WHERE x.request_id=r.id AND x.origin_uri IN (?4,?8))) AND (?5 IS NULL OR EXISTS(SELECT 1 FROM request_requesters x JOIN request_waiting w ON w.contribution_id=x.id WHERE x.request_id=r.id AND w.uri IN (?5,?9))) GROUP BY r.cohort_id ORDER BY MAX(r.updated_at) DESC,r.cohort_id LIMIT ?6 OFFSET ?7",
            params![workspace,filter.status.map(|s|s.as_str().to_string()),filter.kind.map(|k|k.as_str().to_string()),
                requester,waiting,limit,filter.offset.unwrap_or(0).max(0),flat_requester,flat_waiting]).await?;
        let mut ids=vec![]; while let Some(r)=rows.next().await? {ids.push(r.text(0)?);}
        drop(rows);
        let mut out=vec![]; for id in ids {if let Some(r)=get_conn(conn,&id).await? {out.push(r);}}
        Ok(out)
    }) }).await
}
fn either_spelling(value: Option<&str>, spell: fn(&str) -> [String; 2]) -> [Option<String>; 2] {
    value
        .map(spell)
        .map_or([None, None], |spellings| spellings.map(Some))
}
pub async fn list_project_requests(
    db: &LocalDb,
    workspace: &str,
    project_key: &str,
    filter: &RequestFilter,
    limit: usize,
) -> DbResult<Vec<OperatorRequest>> {
    let workspace = workspace.to_owned();
    let prefix = format!("cairn://p/{project_key}/");
    let filter = filter.clone();
    let limit = super::sql_limit(Some(limit));
    db.read(move |conn| {
        let workspace = workspace.clone();
        let prefix = prefix.clone();
        let filter = filter.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT (SELECT MIN(rep.id) FROM requests rep WHERE rep.cohort_id=c.id AND rep.state=c.state)
                   FROM requests r JOIN request_cohorts c ON c.id=r.cohort_id
                  WHERE r.workspace_id=?1 AND (?2 IS NULL OR c.state=?2) AND (?3 IS NULL OR r.kind=?3)
                    AND EXISTS(SELECT 1 FROM request_requesters x WHERE x.request_id=r.id)
                    AND NOT EXISTS(
                        SELECT 1 FROM request_cohort_members cm JOIN request_requesters x ON x.request_id=cm.request_id
                         WHERE cm.cohort_id=c.id
                           AND ((substr(x.origin_uri,1,length(?4))<>?4 COLLATE NOCASE
                                 AND substr(x.origin_uri,1,17)<>'cairn://requests/')
                             OR COALESCE(substr(x.owner_uri,1,length(?4)),'')<>?4 COLLATE NOCASE))
                  GROUP BY r.cohort_id ORDER BY MAX(r.updated_at) DESC,r.cohort_id LIMIT ?5 OFFSET ?6",
                params![workspace, filter.status.map(|s| s.as_str().to_owned()),
                    filter.kind.map(|k| k.as_str().to_owned()), prefix, limit, filter.offset.unwrap_or(0).max(0)],
            ).await?;
            let mut ids = Vec::new();
            while let Some(row) = rows.next().await? {
                ids.push(row.text(0)?);
            }
            drop(rows);
            let mut cards = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(card) = get_conn(conn, &id).await? {
                    cards.push(card);
                }
            }
            Ok(cards)
        })
    }).await
}

async fn enqueue(
    conn: &TrackedConnection,
    request: &str,
    kind: &str,
    destination: Option<&str>,
    payload: Value,
    now: i64,
) -> DbResult<()> {
    conn.execute("INSERT INTO request_outbox(id,request_id,kind,destination,payload_json,created_at) VALUES(?1,?2,?3,?4,?5,?6)",params![id(),request,kind,destination,encode(&payload)?,now]).await?;
    Ok(())
}

const UPSTREAM_REFERENCE_PREFIX: &str = "upstream-reference:";

pub async fn enqueue_upstream_reference(
    db: &LocalDb,
    request: &str,
    issue: &str,
    issue_uri: &str,
    state: &str,
    pr: &str,
    sha: Option<&str>,
) -> DbResult<()> {
    let receipt = format!("{UPSTREAM_REFERENCE_PREFIX}{request}:{issue}:{state}");
    let payload = encode(&json!({"phase":"upstream_outcome","state":state,"pr":pr,"sha":sha}))?;
    db.execute(
        "INSERT INTO request_outbox(id,request_id,kind,destination,payload_json,created_at)
         SELECT ?1,id,'reference',?3,?4,?5 FROM requests WHERE id=?2
         ON CONFLICT(id) DO NOTHING",
        params![
            receipt,
            request,
            issue_uri,
            payload,
            chrono::Utc::now().timestamp()
        ],
    )
    .await?;
    Ok(())
}

pub const FACT_KIND_REQUEST_SETTLED: &str = "request_settled";
pub const SETTLEMENT_FACT_KINDS: &str = r#"["request_settled"]"#;
const WATCH_FILED: &str = "request_subscription_filed";
const WATCH_FIRED: &str = "request_subscription_fired";

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettlementOutcome {
    Done,
    Failed,
    Declined,
    Withdrawn,
    Inconclusive,
}

impl SettlementOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Declined => "declined",
            Self::Withdrawn => "withdrawn",
            Self::Inconclusive => "inconclusive",
        }
    }

    fn reported(outcome: &RequestAttemptOutcome) -> Self {
        match outcome {
            RequestAttemptOutcome::Done => Self::Done,
            RequestAttemptOutcome::Inconclusive => Self::Inconclusive,
            _ => Self::Failed,
        }
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct RequestSettlement {
    pub uri: String,
    pub outcome: SettlementOutcome,
    attempt_id: Option<String>,
}

impl RequestSettlement {
    pub fn fact_key(&self) -> String {
        let uri = &self.uri;
        match self.attempt_id.as_deref() {
            Some(attempt) => format!("{FACT_KIND_REQUEST_SETTLED}:{uri}:attempt:{attempt}"),
            None => format!(
                "{FACT_KIND_REQUEST_SETTLED}:{uri}:request:{}",
                self.outcome.as_str()
            ),
        }
    }
}

async fn current_settlement(
    conn: &TrackedConnection,
    request: &str,
    uri: String,
) -> DbResult<Option<RequestSettlement>> {
    let mut rows = conn
        .query(
            "SELECT r.state, r.fulfilled_by_attempt, a.id,
                COALESCE((SELECT json_extract(receipt.report_json, '$.outcome')
                          FROM request_report_receipts receipt
                          WHERE receipt.attempt_id=a.id AND receipt.claim_id<>''
                          ORDER BY receipt.rowid LIMIT 1), a.outcome),
                json_extract(r.report_json, '$.not_run_reason')
         FROM requests r LEFT JOIN request_attempts a ON a.id=r.current_attempt
         WHERE r.id=?1",
            params![request],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| error("request not found"))?;
    let (outcome, attempt_id) = match row.text(0)?.as_str() {
        "declined" => (SettlementOutcome::Declined, None),
        "withdrawn" => (SettlementOutcome::Withdrawn, None),
        "done" => (
            SettlementOutcome::Done,
            row.opt_text(1)?.or(row.opt_text(2)?),
        ),
        "failed" => match row.opt_text(3)? {
            Some(outcome) => (
                SettlementOutcome::reported(&word(&outcome)?),
                row.opt_text(2)?,
            ),
            None if matches!(
                row.opt_text(4)?.as_deref(),
                Some("filing_issue_resolved_before_acceptance" | "filing_issue_deleted")
            ) =>
            {
                (SettlementOutcome::Failed, None)
            }
            None => return Ok(None),
        },
        _ => return Ok(None),
    };
    Ok(Some(RequestSettlement {
        uri,
        outcome,
        attempt_id,
    }))
}

async fn enqueue_settlement(
    conn: &TrackedConnection,
    request: &str,
    settlement: &RequestSettlement,
    now: i64,
) -> DbResult<()> {
    enqueue(
        conn,
        request,
        FACT_KIND_REQUEST_SETTLED,
        None,
        json!(settlement),
        now,
    )
    .await
}

pub fn settlement_watch_job_scope() -> String {
    format!(
        "(job_id=?1 OR job_id IN (SELECT j.id FROM jobs j WHERE j.thread_id=?2 AND {}))",
        crate::lineage::SESSION_JOB_SHAPE
    )
}

async fn assign_settlement(
    conn: &TrackedConnection,
    request: &str,
    settlement: &RequestSettlement,
    now: i64,
) -> DbResult<()> {
    let assigned = conn
        .execute(
            "UPDATE wake_subscriptions SET request_settlement_key=?1
         WHERE source_kind='condition' AND source_ref=?2 AND fact_kinds_json=?3
           AND state='active' AND one_shot=1 AND request_settlement_key IS NULL",
            params![
                settlement.fact_key(),
                settlement.uri.as_str(),
                SETTLEMENT_FACT_KINDS
            ],
        )
        .await?;
    if assigned > 0 {
        enqueue_settlement(conn, request, settlement, now).await?;
    }
    Ok(())
}

async fn assign_reported_settlement(
    conn: &TrackedConnection,
    acceptance: &RequestAcceptance,
    outcome: SettlementOutcome,
    now: i64,
) -> DbResult<()> {
    for request in &acceptance.request_ids {
        let settlement = RequestSettlement {
            uri: request_uri_conn(conn, request).await?,
            outcome,
            attempt_id: Some(acceptance.attempt_id.clone()),
        };
        assign_settlement(conn, request, &settlement, now).await?;
    }
    Ok(())
}

pub async fn subscribe_settlement(
    db: &LocalDb,
    job: &str,
    request: &str,
    created_by: &str,
    runner_incarnation: &str,
    now_ms: i64,
) -> DbResult<()> {
    let (job, request, created_by, runner_incarnation) = (
        job.to_owned(),
        request.to_owned(),
        created_by.to_owned(),
        runner_incarnation.to_owned(),
    );
    db.exclusive(move |conn| {
        let (job, request, created_by, runner_incarnation) = (
            job.clone(), request.clone(), created_by.clone(), runner_incarnation.clone(),
        );
        Box::pin(async move {
            let uri = request_uri_conn(conn, &request).await?;
            let settlement = current_settlement(conn, &request, uri.clone()).await?;
            let key = settlement.as_ref().map(RequestSettlement::fact_key);
            let thread = crate::lineage::session_thread_id_conn(conn, &job).await?;
            let (recipient_kind, recipient_id) = thread.as_deref()
                .map_or(("job", job.as_str()), |thread| ("thread", thread));
            if let Some(key) = &key {
                let mut receipts = conn.query(
                    "SELECT 1 FROM delivery_receipts WHERE fact_key=?1
                     AND recipient_kind=?2 AND recipient_id=?3
                     AND (wake_id IS NOT NULL OR state IN ('delivered','withdrawn','dropped'))",
                    params![key.as_str(), recipient_kind, recipient_id],
                ).await?;
                if receipts.next().await?.is_some() {
                    return Ok(());
                }
            }
            let scope = settlement_watch_job_scope();
            let mut existing = conn.query(
                format!("SELECT 1 FROM wake_subscriptions WHERE {scope} AND source_kind='condition'
                         AND source_ref=?3 AND fact_kinds_json=?4 LIMIT 1"),
                params![job.as_str(), thread.as_deref(), uri.as_str(), SETTLEMENT_FACT_KINDS],
            ).await?;
            if existing.next().await?.is_some() {
                return Ok(());
            }
            drop(existing);
            let subscription = id();
            let now = now_ms / 1000;
            let inserted = conn.execute(
                "INSERT INTO wake_subscriptions
                 (id,job_id,source_kind,source_ref,fact_kinds_json,state,created_by,
                  created_at,updated_at,one_shot,request_settlement_key)
                 VALUES (?1,?2,'condition',?3,?4,'active',?5,?6,?6,1,?7)
                 ON CONFLICT DO NOTHING",
                params![subscription.as_str(),job.as_str(),uri.as_str(),SETTLEMENT_FACT_KINDS,
                        created_by.as_str(),now,key.as_deref()],
            ).await?;
            if inserted == 0 {
                return Ok(());
            }
            conn.execute(
                "INSERT INTO runner_events(id, runner_incarnation, kind, occurred_at_ms, detail_json)
                 SELECT ?1, ?2, ?3, ?4, json_object('subscription_id', ?5, 'project_id', project_id)
                 FROM jobs WHERE id=?6",
                params![format!("{WATCH_FILED}:{subscription}"), runner_incarnation.as_str(),
                        WATCH_FILED, now_ms, subscription.as_str(), job.as_str()],
            ).await?;
            if let Some(settlement) = settlement {
                enqueue_settlement(conn, &request, &settlement, now).await?;
            }
            Ok(())
        })
    }).await
}

pub async fn unsubscribe_settlement(db: &LocalDb, job: &str, uri: &str) -> DbResult<u64> {
    let (job, uri) = (job.to_owned(), uri.to_owned());
    db.exclusive(move |conn| {
        let (job, uri) = (job.clone(), uri.clone());
        Box::pin(async move {
            let thread = crate::lineage::session_thread_id_conn(conn, &job).await?;
            let scope = settlement_watch_job_scope();
            conn.execute(
                format!(
                    "DELETE FROM wake_subscriptions WHERE {scope} AND source_kind='condition'
                         AND source_ref=?3 AND fact_kinds_json=?4"
                ),
                params![
                    job.as_str(),
                    thread.as_deref(),
                    uri.as_str(),
                    SETTLEMENT_FACT_KINDS
                ],
            )
            .await
            .map_err(Into::into)
        })
    })
    .await
}

pub async fn record_watch_fire_conn(
    conn: &TrackedConnection,
    subscription_id: &str,
    now_ms: i64,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO runner_events(id, runner_incarnation, kind, occurred_at_ms, detail_json)
         SELECT ?1, COALESCE(f.runner_incarnation, 'install-local'), ?2, ?3,
                json_object('subscription_id', s.id, 'project_id', j.project_id)
         FROM wake_subscriptions s JOIN jobs j ON j.id=s.job_id
         LEFT JOIN runner_events f ON f.id=?4
         WHERE s.id=?5 ON CONFLICT DO NOTHING",
        params![
            format!("{WATCH_FIRED}:{subscription_id}"),
            WATCH_FIRED,
            now_ms,
            format!("{WATCH_FILED}:{subscription_id}"),
            subscription_id
        ],
    )
    .await?;
    Ok(())
}

#[derive(Clone, Copy)]
enum Told<'a> {
    Nobody,
    Settled,
    Withdrawn {
        contributions: &'a [String],
        by: &'a str,
    },
    HandedBack {
        contributions: &'a [String],
    },
}

pub fn outcome_reached(r: &OperatorRequest, baseline: &[String]) -> bool {
    matches!(
        r.state,
        RequestState::Done
            | RequestState::Failed
            | RequestState::Declined
            | RequestState::Withdrawn
    ) || r
        .attempts
        .iter()
        .any(|a| a.outcome.is_some() && !baseline.contains(&a.id) && !superseded_by_carry(r, a))
}

pub fn superseded_by_carry(r: &OperatorRequest, a: &RequestAttempt) -> bool {
    r.attempts.iter().any(|other| {
        other
            .acceptance
            .carried_from
            .as_ref()
            .is_some_and(|from| from.parent_attempt_id == a.id)
    })
}

fn latest_outcome(r: &OperatorRequest) -> Option<&RequestAttemptOutcome> {
    r.attempts
        .iter()
        .rev()
        .filter(|a| !superseded_by_carry(r, a))
        .find_map(|a| a.outcome.as_ref())
}

async fn changed(
    conn: &TrackedConnection,
    request: &str,
    told: Told<'_>,
    now: i64,
) -> DbResult<()> {
    changed_many(conn, &[request.to_string()], told, now).await
}
async fn changed_many(
    conn: &TrackedConnection,
    requests: &[String],
    told: Told<'_>,
    now: i64,
) -> DbResult<()> {
    use std::collections::{BTreeMap, BTreeSet};
    let mut pending: BTreeSet<String> = requests.iter().cloned().collect();
    let mut records = BTreeMap::new();
    while let Some(request) = pending.pop_first() {
        if records.contains_key(&request) {
            continue;
        }
        let r = get_conn(conn, &request)
            .await?
            .ok_or_else(|| error("missing changed request"))?;
        for member in r
            .member_request_ids
            .iter()
            .chain(r.requesters.iter().map(|c| &c.request_id))
        {
            if !records.contains_key(member) {
                pending.insert(member.clone());
            }
        }
        records.insert(request, r);
    }
    for r in records.values() {
        enqueue(
            conn,
            &r.id,
            "changed",
            None,
            json!({"request_id":r.id,"state":r.state}),
            now,
        )
        .await?;
    }
    let owners: Vec<String> = records
        .values()
        .flat_map(|r| r.requesters.iter())
        .map(|c| c.owner_uri.clone())
        .collect();
    announce_thread_destinations(conn, &owners).await?;
    let settled: Vec<(&OperatorRequest, &RequestContribution)> = match told {
        Told::Nobody => return Ok(()),
        Told::Settled => requests
            .iter()
            .filter_map(|id| records.get(id))
            .flat_map(|r| {
                r.requesters
                    .iter()
                    .filter(|c| c.active)
                    .map(move |c| (r, c))
            })
            .collect(),
        Told::Withdrawn { contributions, .. } | Told::HandedBack { contributions } => records
            .values()
            .flat_map(|r| {
                r.requesters
                    .iter()
                    .filter(|c| contributions.contains(&c.id))
                    .map(move |c| (r, c))
            })
            .collect(),
    };
    let withdrawer = match told {
        Told::Withdrawn { by, .. } => Some(by),
        _ => None,
    };
    let lines = !matches!(told, Told::HandedBack { .. });
    let mut resolution_settlements = BTreeSet::new();
    if matches!(told, Told::Settled) {
        for request in requests {
            if records[request].kind == RequestKind::FencedCommand
                && text(
                    conn,
                    "SELECT id FROM requests WHERE id=?1 AND run_request_filing_resolved=1",
                    params![request.clone()],
                )
                .await?
                .is_some()
            {
                resolution_settlements.insert(request.as_str());
            }
        }
    }
    let snapshot = |id: &String| {
        let member = &records[id];
        json!({
            "request_id":id,"request_uri":member.uri,"kind":member.kind,
            "state":member.state,"outcome":latest_outcome(member),
        })
    };
    let primary = |members: &BTreeSet<String>| -> DbResult<String> {
        requests
            .iter()
            .find(|id| members.contains(*id))
            .or_else(|| members.first())
            .cloned()
            .ok_or_else(|| error("an outcome delivery has no request identity"))
    };
    #[derive(Default)]
    struct Filer {
        origins: BTreeSet<String>,
        members: BTreeSet<String>,
        run_id: String,
        owner_uri: String,
    }
    let mut filers: BTreeMap<String, Filer> = BTreeMap::new();
    for (r, c) in &settled {
        if withdrawer.is_some()
            || c.answered_by_call
            || runless(c)
            || !nonblank(&c.wake_destination)
        {
            continue;
        }
        let filer = filers.entry(c.wake_destination.clone()).or_default();
        filer.origins.insert(c.origin_uri.clone());
        filer.members.insert(r.id.clone());
        if filer.run_id.is_empty() {
            filer.run_id = c.run_id.clone();
            filer.owner_uri = c.owner_uri.clone();
        }
    }
    #[derive(Default)]
    struct Owner {
        filers: BTreeMap<String, Value>,
        members: BTreeSet<String>,
    }
    let mut owners: BTreeMap<String, Owner> = BTreeMap::new();
    for (r, c) in settled.iter().filter(|_| lines) {
        if runless(c)
            || !nonblank(&c.owner_uri)
            || c.owner_uri == c.wake_destination
            || withdrawer == Some(c.owner_uri.as_str())
            || filers.contains_key(&c.owner_uri)
        {
            continue;
        }
        let owner = owners.entry(c.owner_uri.clone()).or_default();
        owner.members.insert(r.id.clone());
        owner
            .filers
            .entry(c.wake_destination.clone())
            .or_insert_with(|| {
                json!({
                    "home":c.wake_destination,"origin_uri":c.origin_uri,"run_id":c.run_id,
                    "by_call":c.answered_by_call,
                    "withdrew":withdrawer.is_some(),
                })
            });
    }
    for (destination, filer) in &filers {
        let primary = primary(&filer.members)?;
        let r = &records[&primary];
        let uris: Vec<_> = filer
            .members
            .iter()
            .map(|id| records[id].uri.clone())
            .collect();
        enqueue(
            conn,
            &r.id,
            "wake",
            Some(destination),
            json!({
                "request_id":r.id,"state":r.state,"request_uri":r.uri,
                "request_ids":filer.members,"request_uris":uris,"origin_uris":filer.origins,
                "requests":filer.members.iter().map(snapshot).collect::<Vec<_>>(),
                "run_id":filer.run_id,"owner_uri":filer.owner_uri,
                "owner_told":owners.contains_key(&filer.owner_uri),
            }),
            now,
        )
        .await?;
    }
    for (destination, owner) in owners {
        let primary = primary(&owner.members)?;
        let r = &records[&primary];
        enqueue(
            conn,
            &r.id,
            "reference",
            Some(&destination),
            json!({
                "phase":"settled","request_id":r.id,"request_uri":r.uri,
                "force_owner":owner.members.iter().any(|id| resolution_settlements.contains(id.as_str())),
                "requests":owner.members.iter().map(snapshot).collect::<Vec<_>>(),
                "filers":owner.filers.into_values().collect::<Vec<_>>(),
            }),
            now,
        )
        .await?;
    }
    Ok(())
}
async fn announce_thread_destinations(
    conn: &TrackedConnection,
    destinations: &[String],
) -> DbResult<()> {
    let keys: std::collections::BTreeSet<String> = destinations
        .iter()
        .filter_map(|destination| {
            let (key, _) = cairn_uri::thread_root(&cairn_uri::parse_uri(destination)?)?;
            Some(key)
        })
        .collect();
    for key in keys {
        let mut rows = conn
            .query(
                "SELECT id FROM projects WHERE lower(key) = ?1",
                params![key.as_str()],
            )
            .await?;
        let mut projects = Vec::new();
        while let Some(row) = rows.next().await? {
            projects.push(row.text(0)?);
        }
        drop(rows);
        for project_id in projects {
            conn.announce_on_commit(crate::stored_status::projection::THREAD_STATUS, &project_id);
        }
    }
    Ok(())
}

async fn recompute(conn: &TrackedConnection, cohort: &str, now: i64) -> DbResult<()> {
    let ids = members(conn, cohort).await?;
    let mut target = None;
    let mut any = false;
    let mut any_active = false;
    for m in &ids {
        let r = get_conn(conn, m)
            .await?
            .ok_or_else(|| error("missing cohort member"))?;
        let own = contributions(conn, m).await?;
        any_active |= own.iter().any(|c| c.active);
        if own
            .iter()
            .any(|c| c.active && c.satisfied_by_attempt.is_none())
        {
            any = true;
            target = r.target;
        }
        let state = if own.iter().any(|c| c.active) {
            if own
                .iter()
                .any(|c| c.active && c.satisfied_by_attempt.is_none())
            {
                "open"
            } else {
                "done"
            }
        } else {
            "withdrawn"
        };
        conn.execute(
            "UPDATE requests SET state=?2,revision=revision+1,updated_at=?3 WHERE id=?1",
            params![m.as_str(), state, now],
        )
        .await?;
        if !matches!(r.state, RequestState::Done | RequestState::Withdrawn) && state != "open" {
            if let Some(settlement) = current_settlement(conn, m, r.uri).await? {
                assign_settlement(conn, m, &settlement, now).await?;
            }
        }
    }
    conn.execute(
        "UPDATE request_cohorts SET revision=revision+1,state=?2,updated_at=?3 WHERE id=?1",
        params![
            cohort,
            if any {
                "open"
            } else if any_active {
                "done"
            } else {
                "withdrawn"
            },
            now
        ],
    )
    .await?;
    conn.execute(
        "UPDATE requests SET target=?2 WHERE cohort_id=?1 AND state='open'",
        params![cohort, target],
    )
    .await?;
    Ok(())
}
pub async fn file_request(
    db: &LocalDb,
    input: &NormalizedRequest,
    now: i64,
) -> DbResult<FiledOperatorRequest> {
    file_request_from_issue(db, input, None, now).await
}

pub async fn file_request_from_issue(
    db: &LocalDb,
    input: &NormalizedRequest,
    filing_generation: Option<i64>,
    now: i64,
) -> DbResult<FiledOperatorRequest> {
    let input_owned = input.clone();

    validate_run_filing(input)?;
    db.exclusive(move |conn| {
        let input = input_owned.clone();
        Box::pin(async move {
            if input.kind == RequestKind::SecretSlot {
                if let Some(open) =
                    open_for_key(conn, &input.workspace_id, input.coalescing_key.as_deref())
                        .await?
                {
                    if open.requesters.iter().any(is_settings_contribution) {
                        return Err(error(format!(
                            "The operator is setting up slot {} from Settings → Storage; ask again once it is filled",
                            open.target.as_deref().unwrap_or_default()
                        )));
                    }
                }
            }
            match input.kind {
                RequestKind::SettingsChange => replace_settings_drafts(conn, &input, now).await?,
                RequestKind::ProjectPreferences => {
                    replace_own_preferences_proposal(conn, &input, now).await?
                }
                _ => {}
            }
            let filed = file_conn(conn, &input, now).await?;
            if let Some(generation) = filing_generation.filter(|_| filed.created) {
                conn.execute(
                    "UPDATE requests SET filing_issue_generation=?2 WHERE id=?1",
                    params![filed.request.id.clone(), generation],
                )
                .await?;
            }
            Ok(filed)
        })
    })
    .await
}
fn validate_run_filing(input: &NormalizedRequest) -> DbResult<()> {
    let c = &input.contribution;
    let appearance_allowed = c.filer_appearance.as_ref().is_none_or(|appearance| {
        matches!(
            input.kind,
            RequestKind::SettingsChange | RequestKind::ProjectPreferences
        ) && appearance.principal() == &c.principal
            && matches!(&c.principal, PrincipalRef::Agent { run_id: Some(run_id), .. } if run_id == &c.run_id)
            && appearance.validate().is_ok()
    });
    if !nonblank(&input.workspace_id)
        || !nonblank(&input.target_identity)
        || !nonblank(&input.contribution.origin_uri)
        || !nonblank(&input.contribution.run_id)
        || !nonblank(&input.contribution.wake_destination)
        || !nonblank(&input.contribution.owner_uri)
        || !nonblank(&input.contribution.rationale)
        || !appearance_allowed
        || input.contribution.origin_uri == STORAGE_SETTINGS_ORIGIN
    {
        return Err(error(
            "filing requires normalized identity and verified run attribution",
        ));
    }
    Ok(())
}

pub async fn file_settings_drafts(
    db: &LocalDb,
    inputs: Vec<NormalizedRequest>,
    now: i64,
) -> DbResult<Vec<FiledOperatorRequest>> {
    let mut targets = std::collections::BTreeSet::new();
    for input in &inputs {
        validate_run_filing(input)?;
        if input.kind != RequestKind::SettingsChange
            || input.coalescing_key.is_some()
            || input.contribution.answered_by_call
            || !targets.insert((&input.workspace_id, &input.target_identity))
        {
            return Err(error("Expected independent, non-waiting settings drafts"));
        }
    }
    db.exclusive(move |conn| {
        let inputs = inputs.clone();
        Box::pin(async move {
            let mut filed = Vec::with_capacity(inputs.len());
            for input in inputs {
                replace_settings_drafts(conn, &input, now).await?;
                filed.push(file_conn(conn, &input, now).await?);
            }
            Ok(filed)
        })
    })
    .await
}

async fn file_conn(
    conn: &TrackedConnection,
    input: &NormalizedRequest,
    now: i64,
) -> DbResult<FiledOperatorRequest> {
    let existing=text(conn,"SELECT id FROM request_cohorts WHERE workspace_id=?1 AND coalescing_key=?2 AND state='open'",params![input.workspace_id.clone(),input.coalescing_key.clone()]).await?;
    let created = existing.is_none();
    let cohort = existing.unwrap_or_else(id);
    let request = if created {
        let r = id();
        conn.execute("INSERT INTO request_cohorts(id,workspace_id,coalescing_key,kind,state,created_at,updated_at) VALUES(?1,?2,?3,?4,'open',?5,?5)",params![cohort.clone(),input.workspace_id.clone(),input.coalescing_key.clone(),input.kind.as_str(),now]).await?;
        conn.execute("INSERT INTO requests(id,workspace_id,kind,target,target_identity,coalescing_key,cohort_id,state,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,?7,'open',?8,?8)",params![r.clone(),input.workspace_id.clone(),input.kind.as_str(),input.target.clone(),input.target_identity.clone(),input.coalescing_key.clone(),cohort.clone(),now]).await?;
        conn.execute(
            "INSERT INTO request_cohort_members(cohort_id,request_id) VALUES(?1,?2)",
            params![cohort.clone(), r.clone()],
        )
        .await?;
        r
    } else {
        let r = text(
            conn,
            "SELECT id FROM requests WHERE cohort_id=?1 AND state='open' ORDER BY id LIMIT 1",
            params![cohort.clone()],
        )
        .await?
        .ok_or_else(|| error("empty open cohort"))?;
        let card = get_conn(conn, &r)
            .await?
            .ok_or_else(|| error("missing request"))?;
        if card.kind != input.kind || card.target_identity != input.target_identity {
            return Err(error(
                "coalescing key collides with another kind or target identity",
            ));
        }
        r
    };
    let c = &input.contribution;
    let requirements = encode(&c.requirements)?;
    let normalized = encode(&c.normalized_target)?;
    let filing_key_from = |home: &str| {
        encode(&json!({
            "filing": c.normalized_target.get("filing").cloned().unwrap_or_else(
                || json!({"requirements":c.requirements,"normalized_target":c.normalized_target}),
            ),
            "home": home,
        }))
    };
    let filing_key = filing_key_from(&c.wake_destination)?;
    let [_, flat_home] = cairn_uri::home_spellings(&c.wake_destination);
    let [origin, flat_origin] = cairn_uri::home_spellings(&c.origin_uri);
    let duplicate=text(conn,"SELECT id FROM request_requesters WHERE request_id=?1 AND origin_uri IN (?2,?5) AND rationale=?3 AND filing_key IN (?4,?6)",params![request.clone(),origin,c.rationale.clone(),filing_key.clone(),flat_origin,filing_key_from(&flat_home)?]).await?;
    let contribution = duplicate.clone().unwrap_or_else(id);
    let mut modified = duplicate.is_none();
    if duplicate.is_none() {
        let appearance = c.filer_appearance.as_ref().map(encode).transpose()?;
        conn.execute("INSERT INTO request_requesters(id,request_id,origin_uri,run_id,principal_json,wake_destination,rationale,requirements_json,minimum_target,normalized_target_json,filing_key,active,created_at,owner_uri,answered_by_call,filer_appearance_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,1,?12,?13,?14,?15)",
                params![contribution.clone(),request.clone(),c.origin_uri.clone(),c.run_id.clone(),encode(&c.principal)?,c.wake_destination.clone(),c.rationale.clone(),requirements,c.minimum_target.clone(),normalized,filing_key,now,c.owner_uri.clone(),i64::from(c.answered_by_call),appearance]).await?;
        if !runless(c) {
            enqueue(conn,&request,"reference",Some(&c.owner_uri),json!({"request_id":request,"request_uri":request_uri_conn(conn,&request).await?,"run_id":c.run_id,"origin_uri":c.origin_uri}),now).await?;
        }
    } else {
        if c.answered_by_call {
            conn.execute(
                "UPDATE request_requesters SET answered_by_call=1 WHERE id=?1",
                params![contribution.clone()],
            )
            .await?;
        }
        let active = text(
            conn,
            "SELECT CAST(active AS TEXT) FROM request_requesters WHERE id=?1",
            params![contribution.clone()],
        )
        .await?;
        if active.as_deref() == Some("0") {
            conn.execute(
                "UPDATE request_requesters SET active=1 WHERE id=?1",
                params![contribution.clone()],
            )
            .await?;
            modified = true;
        }
    }
    for uri in &c.waiting {
        let n = conn
            .execute(
                "INSERT OR IGNORE INTO request_waiting(contribution_id,uri) VALUES(?1,?2)",
                params![contribution.clone(), uri.clone()],
            )
            .await?;
        modified |= n > 0;
    }
    if modified {
        recompute(conn, &cohort, now).await?;
        changed(conn, &request, Told::Nobody, now).await?;
    }
    Ok(FiledOperatorRequest {
        request: get_conn(conn, &request)
            .await?
            .ok_or_else(|| error("missing filed request"))?,
        created,
        contribution_id: contribution,
        origin_uri: input.contribution.origin_uri.clone(),
        wake_destination: input.contribution.wake_destination.clone(),
        adjustments: Vec::new(),
        scratch_notice: None,
    })
}
pub async fn file_system_request(
    db: &LocalDb,
    input: &NormalizedRequest,
    now: i64,
) -> DbResult<FiledOperatorRequest> {
    let c = &input.contribution;
    if !input.kind.filed_by_cairn()
        || c.origin_uri == STORAGE_SETTINGS_ORIGIN
        || !runless(c)
        || c.filer_appearance.is_some()
        || !nonblank(&input.workspace_id)
        || !nonblank(&input.target_identity)
        || input
            .coalescing_key
            .as_deref()
            .is_none_or(|key| !nonblank(key))
        || !nonblank(&c.origin_uri)
        || c.wake_destination != c.origin_uri
        || c.owner_uri != c.origin_uri
        || c.answered_by_call
        || !c.waiting.is_empty()
        || !nonblank(&c.rationale)
    {
        return Err(error(
            "a Cairn-filed request is of a kind Cairn files, names no run, and is its own origin, destination and owner",
        ));
    }
    let input_owned = input.clone();
    db.exclusive(move |conn| {
        let input = input_owned.clone();
        Box::pin(async move { file_conn(conn, &input, now).await })
    })
    .await
}
pub async fn file_operator_adopt(
    db: &LocalDb,
    input: &NormalizedRequest,
    now: i64,
) -> DbResult<FiledOperatorRequest> {
    let c = &input.contribution;
    use cairn_domain::contribution_filing;
    let round = contribution_filing::decode(input.target.as_deref())
        .ok()
        .filter(|filing| filing.act == ContributionAct::Adopt && nonblank(&filing.execution_id));
    let admitted = input.kind == RequestKind::UpstreamContribution
        && round.as_ref().is_some_and(|filing| {
            input.coalescing_key.as_deref()
                == Some(contribution_filing::coalescing_key(filing).as_str())
                && input.target_identity == contribution_filing::target_identity(filing)
                && c.normalized_target.get("act") == Some(&json!("adopt"))
                && c.normalized_target.get("executionId") == Some(&json!(filing.execution_id))
        })
        && c.run_id.is_empty()
        && c.filer_appearance
            .as_ref()
            .is_some_and(|appearance| operator_filer(&c.principal, appearance).is_ok())
        && nonblank(&input.workspace_id)
        && nonblank(&input.target_identity)
        && c.wake_destination == c.origin_uri
        && c.waiting.is_empty()
        && !c.answered_by_call
        && nonblank(&c.rationale);
    let (true, Some(round)) = (admitted, round) else {
        return Err(error(
            "an operator files only an upstream_contribution adopt for one round, naming no run, under its own verified appearance, with nothing waiting",
        ));
    };
    let input_owned = input.clone();
    db.exclusive(move |conn| {
        let input = input_owned.clone();
        let round = round.clone();
        Box::pin(async move {
            operator_adopt_lineage(conn, &input, &round).await?;
            file_conn(conn, &input, now).await
        })
    })
    .await
}
pub async fn file_operator_slot(
    db: &LocalDb,
    input: &NormalizedRequest,
    now: i64,
) -> DbResult<FiledOperatorRequest> {
    let Some(target) = settings_slot(input) else {
        return Err(error(
            "an operator files from Settings → Storage only a workspace storage_backend secret_slot for one origin, naming no run, under its own verified appearance, with nothing waiting",
        ));
    };
    let name = target.slot.name;
    let audience = target.slot.audience.unwrap_or_default();
    let input_owned = input.clone();
    db.exclusive(move |conn| {
        let input = input_owned.clone();
        let (name, audience) = (name.clone(), audience.clone());
        Box::pin(async move {
            if let Some(open) =
                open_for_key(conn, &input.workspace_id, input.coalescing_key.as_deref()).await?
            {
                if !open.requesters.iter().all(is_settings_contribution) {
                    return Err(error(format!(
                        "An open request already asks for slot {name} ({}); answer it there or choose another name",
                        open.uri
                    )));
                }
                let existing = open.requesters.iter().find_map(frozen_audience);
                if existing.as_deref() != Some(audience.as_str()) {
                    return Err(error(format!(
                        "Slot {name} is already being set up for {}",
                        existing.as_deref().unwrap_or("another origin")
                    )));
                }
            }
            file_conn(conn, &input, now).await
        })
    })
    .await
}
pub async fn open_request_for_key(
    db: &LocalDb,
    workspace_id: &str,
    key: &str,
) -> DbResult<Option<OperatorRequest>> {
    let (workspace_id, key) = (workspace_id.to_string(), key.to_string());
    db.read(move |conn| {
        let (workspace_id, key) = (workspace_id.clone(), key.clone());
        Box::pin(async move { open_for_key(conn, &workspace_id, Some(&key)).await })
    })
    .await
}
fn settings_slot(input: &NormalizedRequest) -> Option<cairn_common::secret_slot::SecretSlotTarget> {
    use cairn_common::secret_slot::{SecretSlotTarget, SlotConsumerSpec, SlotScope, KIND};
    let c = &input.contribution;
    let target: SecretSlotTarget =
        serde_json::from_value(c.normalized_target.get("slot")?.clone()).ok()?;
    let spec = &target.slot;
    let key = format!("{KIND}:{}:{}", spec.scope.key(), spec.name);
    let admitted = input.kind == RequestKind::SecretSlot
        && spec.scope == SlotScope::Workspace
        && spec.consumer == SlotConsumerSpec::StorageBackend
        && spec.audience.as_deref().is_some_and(nonblank)
        && !target.rotate
        && target.suggested_import.is_none()
        && input.target.as_deref() == Some(spec.name.as_str())
        && input.coalescing_key.as_deref() == Some(key.as_str())
        && input.target_identity == format!("{}/{}", spec.scope.key(), spec.name)
        && nonblank(&input.workspace_id)
        && is_settings_contribution(c)
        && c.wake_destination.is_empty()
        && c.owner_uri.is_empty()
        && c.waiting.is_empty()
        && !c.answered_by_call
        && c.rationale == STORAGE_SETTINGS_RATIONALE;
    admitted.then_some(target)
}
fn frozen_audience(c: &RequestContribution) -> Option<String> {
    c.normalized_target
        .get("slot")?
        .get("slot")?
        .get("audience")?
        .as_str()
        .map(str::to_string)
}
async fn open_for_key(
    conn: &TrackedConnection,
    workspace_id: &str,
    key: Option<&str>,
) -> DbResult<Option<OperatorRequest>> {
    let request = text(
        conn,
        "SELECT r.id FROM requests r JOIN request_cohorts c ON c.id=r.cohort_id \
          WHERE c.workspace_id=?1 AND c.coalescing_key=?2 AND c.state='open' AND r.state='open' \
          ORDER BY r.id LIMIT 1",
        params![workspace_id, key],
    )
    .await?;
    match request {
        Some(id) => get_conn(conn, &id).await,
        None => Ok(None),
    }
}
async fn operator_adopt_lineage(
    conn: &TrackedConnection,
    input: &NormalizedRequest,
    round: &cairn_domain::contribution_filing::ContributionFiling,
) -> DbResult<()> {
    let c = &input.contribution;
    let contribution = round
        .contribution
        .as_ref()
        .ok_or_else(|| error("an operator's adopt names the pull request it adopts"))?;
    let issue = text(
        conn,
        "SELECT claim_issue_id FROM upstream_contributions \
          WHERE id=?1 AND project_id=?2 AND claim_execution_id=?3 AND claim_issue_id IS NOT NULL",
        params![
            contribution.contribution_id.clone(),
            round.project_id.clone(),
            round.execution_id.clone()
        ],
    )
    .await?
    .ok_or_else(|| error("an operator's adopt names a round its PR is not reserved for"))?;
    let issue_uri = crate::lineage::issue_uri_conn(conn, &issue).await?;
    let owner = crate::lineage::issue_parent_thread_conn(conn, &issue)
        .await?
        .map_or_else(|| issue_uri.clone(), |(_, thread)| thread);
    if c.origin_uri != issue_uri || c.owner_uri != owner {
        return Err(error(
            "an operator's adopt comes from the issue its round is reserved for, owned by that issue's thread or the issue",
        ));
    }
    let mut rows = conn
        .query(
            "SELECT r.state, rr.origin_uri, rr.rationale FROM request_requesters rr \
               JOIN requests r ON r.id = rr.request_id \
              WHERE r.workspace_id=?1 AND r.coalescing_key=?2 AND rr.run_id=''",
            params![input.workspace_id.clone(), input.coalescing_key.clone()],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        if row.text(0)? != "open"
            || !cairn_uri::same_home(&row.text(1)?, &c.origin_uri)
            || row.text(2)? != c.rationale
        {
            return Err(error("this round already has its operator adopt"));
        }
    }
    Ok(())
}
pub async fn file_address_request(
    db: &LocalDb,
    input: &NormalizedRequest,
    now: i64,
) -> DbResult<FiledOperatorRequest> {
    let what = match input.kind {
        RequestKind::CreateThread => "this thread",
        RequestKind::CreateBucket => "a bucket of this name in this thread",
        _ => {
            return Err(error(
                "only a create_thread or create_bucket request holds an address",
            ))
        }
    };
    if !nonblank(&input.workspace_id)
        || !nonblank(&input.target_identity)
        || !nonblank(&input.contribution.origin_uri)
        || !nonblank(&input.contribution.run_id)
        || !nonblank(&input.contribution.wake_destination)
        || !nonblank(&input.contribution.owner_uri)
        || !nonblank(&input.contribution.rationale)
        || input.contribution.filer_appearance.is_some()
        || input.contribution.origin_uri == STORAGE_SETTINGS_ORIGIN
    {
        return Err(error(
            "filing requires normalized identity and verified run attribution",
        ));
    }
    let input_owned = input.clone();
    db.exclusive(move |conn| {
        let input = input_owned.clone();
        Box::pin(async move {
            if let Some(holder) = address_holder_conn(conn, &input).await? {
                let c = &input.contribution;
                let same_caller = holder.requesters.iter().find(|asker| {
                    holder.target == input.target
                        && asker.active
                        && asker.origin_uri == c.origin_uri
                        && asker.wake_destination == c.wake_destination
                });
                if let Some(asker) = same_caller {
                    return Ok(FiledOperatorRequest {
                        contribution_id: asker.id.clone(),
                        request: holder,
                        created: false,
                        origin_uri: c.origin_uri.clone(),
                        wake_destination: c.wake_destination.clone(),
                        adjustments: Vec::new(),
                        scratch_notice: None,
                    });
                }
                return Err(error(format!(
                    "Request {} already asks the operator for {what} and is {}; a second request for the same address is refused while it stands. Read it, or ask its requester.",
                    holder.uri,
                    holder.state.as_str()
                )));
            }
            file_conn(conn, &input, now).await
        })
    })
    .await
}
async fn address_holder_conn(
    conn: &TrackedConnection,
    input: &NormalizedRequest,
) -> DbResult<Option<OperatorRequest>> {
    let holder = text(
        conn,
        "SELECT id FROM requests WHERE workspace_id=?1 AND target_identity=?2 AND kind=?3 AND state IN ('open','accepted','acting') ORDER BY id LIMIT 1",
        params![
            input.workspace_id.clone(),
            input.target_identity.clone(),
            input.kind.as_str()
        ],
    )
    .await?;
    match holder {
        Some(id) => get_conn(conn, &id).await,
        None => Ok(None),
    }
}
#[derive(Clone)]
pub struct WithdrawalParent {
    pub thread_id: String,
    pub local_issue: Option<(String, i32)>,
}

#[derive(Clone)]
pub struct WithdrawalSelection {
    pub origin: String,
    pub contribution_ids: Vec<String>,
    pub attribution: RequestWithdrawal,
    pub parent: Option<WithdrawalParent>,
    pub interrupted: Option<InterruptedWithdrawal>,
}

#[derive(Clone)]
pub struct InterruptedWithdrawal {
    pub attempt: RequestAttempt,
    pub acknowledged_pre_start: bool,
    pub reason: String,
}

pub async fn revise_settings_draft(
    db: &LocalDb,
    request: &str,
    revision: i64,
    target: String,
    now: i64,
) -> DbResult<()> {
    let request = request.to_owned();
    db.exclusive(move |conn| {
        let request = request.clone();
        let target = target.clone();
        Box::pin(async move {
            let current = get_conn(conn, &request)
                .await?
                .ok_or_else(|| error("request not found"))?;
            if current.kind != RequestKind::SettingsChange
                || current.state != RequestState::Open
                || current.revision != revision
            {
                return Err(error("The open settings draft changed; read it again"));
            }
            conn.execute(
                "UPDATE requests SET target=?2,updated_at=?3 WHERE id=?1",
                params![request.clone(), target, now],
            )
            .await?;
            conn.execute(
                "UPDATE request_cohorts SET revision=revision+1,updated_at=?2 WHERE id=?1",
                params![current.cohort_id, now],
            )
            .await?;
            changed(conn, &request, Told::Nobody, now).await
        })
    })
    .await
}

async fn replace_settings_drafts(
    conn: &TrackedConnection,
    input: &NormalizedRequest,
    now: i64,
) -> DbResult<()> {
    let filer = &input.contribution;
    let [origin, flat_origin] = cairn_uri::home_spellings(&filer.origin_uri);
    let mut rows = conn
        .query(
            "SELECT r.id, r.cohort_id, c.id FROM requests r
             JOIN request_requesters c ON c.request_id=r.id
             WHERE r.workspace_id=?1 AND r.kind='settings_change' AND r.state='open'
               AND r.target_identity=?2 AND c.active=1 AND c.run_id=?3
               AND c.origin_uri IN (?4,?5)",
            params![
                input.workspace_id.clone(),
                input.target_identity.clone(),
                filer.run_id.clone(),
                origin,
                flat_origin
            ],
        )
        .await?;
    let mut replaced = Vec::new();
    while let Some(row) = rows.next().await? {
        replaced.push((
            row.get::<String>(0)?,
            row.get::<String>(1)?,
            row.get::<String>(2)?,
        ));
    }
    drop(rows);
    if replaced.is_empty() {
        return Ok(());
    }
    let attribution = RequestWithdrawal::new(
        filer.origin_uri.clone(),
        Some(filer.wake_destination.clone()),
        Some("Replaced by a newer settings draft".into()),
        now,
        filer.principal.clone(),
        filer
            .filer_appearance
            .clone()
            .ok_or_else(|| error("the replacing settings draft has no authenticated appearance"))?,
    )
    .map_err(error)?;
    close_settings_drafts(conn, replaced, attribution, "replaced", now).await
}

async fn open_preferences_proposals(
    conn: &TrackedConnection,
    target_identity: &str,
) -> DbResult<Vec<(String, String, String, String, i64)>> {
    let mut rows = conn
        .query(
            "SELECT r.id, r.cohort_id, c.id, c.origin_uri, json_extract(r.target,'$.fromRevision')
             FROM requests r JOIN request_requesters c ON c.request_id=r.id
             WHERE r.kind='project_preferences' AND r.state='open'
               AND r.target_identity=?1 AND c.active=1",
            params![target_identity],
        )
        .await?;
    let mut open = Vec::new();
    while let Some(row) = rows.next().await? {
        open.push((
            row.text(0)?,
            row.text(1)?,
            row.text(2)?,
            row.text(3)?,
            row.i64(4)?,
        ));
    }
    Ok(open)
}

async fn replace_own_preferences_proposal(
    conn: &TrackedConnection,
    input: &NormalizedRequest,
    now: i64,
) -> DbResult<()> {
    let act: ProjectPreferencesAct = decode(
        input
            .target
            .as_deref()
            .ok_or_else(|| error("a preferences proposal names its frozen act"))?,
    )?;
    let saved = text(
        conn,
        "SELECT CAST(preferences_revision AS TEXT) FROM projects WHERE id=?1",
        params![act.project_id.clone()],
    )
    .await?
    .ok_or_else(|| error(format!("project {} no longer exists", act.project_key)))?;
    if saved != act.from_revision.to_string() {
        return Err(error(
            "the saved project preferences changed while this proposal was prepared; read the preferences and send it again",
        ));
    }
    let filer = &input.contribution;
    let own: Vec<_> = open_preferences_proposals(conn, &input.target_identity)
        .await?
        .into_iter()
        .filter(|(_, _, _, origin, _)| cairn_uri::same_home(origin, &filer.origin_uri))
        .map(|(request, cohort, contribution, _, _)| (request, cohort, contribution))
        .collect();
    let built_on = filer
        .normalized_target
        .get("replaces")
        .and_then(Value::as_str);
    if own.first().map(|(request, _, _)| request.as_str()) != built_on {
        return Err(error(
            "this thread's open preferences proposal changed while this one was prepared; read the preferences and send it again",
        ));
    }
    if own.is_empty() {
        return Ok(());
    }
    let attribution = RequestWithdrawal::new(
        filer.origin_uri.clone(),
        Some(filer.wake_destination.clone()),
        Some("Replaced by a newer proposal from the same thread".into()),
        now,
        filer.principal.clone(),
        filer
            .filer_appearance
            .clone()
            .ok_or_else(|| error("the replacing proposal has no authenticated appearance"))?,
    )
    .map_err(error)?;
    close_settings_drafts(conn, own, attribution, "replaced", now).await
}

pub async fn stale_preferences_proposals_conn(
    conn: &TrackedConnection,
    project_id: &str,
    preferences_uri: &str,
    revision: i64,
    appearance: AppearanceSnapshot,
    now: i64,
) -> DbResult<()> {
    let stale: Vec<_> = open_preferences_proposals(conn, &project_preferences_key(project_id))
        .await?
        .into_iter()
        .filter(|(_, _, _, _, from)| *from != revision)
        .map(|(request, cohort, contribution, _, _)| (request, cohort, contribution))
        .collect();
    if stale.is_empty() {
        return Ok(());
    }
    let attribution = RequestWithdrawal::new(
        preferences_uri.to_owned(),
        None,
        Some("The saved project preferences changed".into()),
        now,
        appearance.principal().clone(),
        appearance,
    )
    .map_err(error)?;
    close_settings_drafts(conn, stale, attribution, "stale", now).await
}

#[derive(Clone, Copy)]
pub enum DraftBaseline<'a> {
    Section(&'a str),
    Config {
        digest: &'a str,
        close_unrecorded: bool,
    },
}

pub async fn stale_settings_drafts_conn(
    conn: &TrackedConnection,
    workspace: &str,
    target_identity: &str,
    baseline: DraftBaseline<'_>,
    now: i64,
    appearance: AppearanceSnapshot,
) -> DbResult<()> {
    let (path, digest, close_unrecorded) = match baseline {
        DraftBaseline::Section(digest) => ("$.fromDigest", digest, true),
        DraftBaseline::Config {
            digest,
            close_unrecorded,
        } => ("$.configDigest", digest, close_unrecorded),
    };
    let mut rows = conn
        .query(
            "SELECT r.id, r.cohort_id, c.id FROM requests r
             JOIN request_requesters c ON c.request_id=r.id
             WHERE r.workspace_id=?1 AND r.kind='settings_change' AND r.state='open'
               AND r.target_identity=?2 AND c.active=1
               AND json_extract(r.target, ?4) IS NOT ?3
               AND (?5 = 1 OR json_extract(r.target, ?4) IS NOT NULL)",
            params![
                workspace,
                target_identity,
                digest,
                path,
                i64::from(close_unrecorded)
            ],
        )
        .await?;
    let mut stale = Vec::new();
    while let Some(row) = rows.next().await? {
        stale.push((row.get(0)?, row.get(1)?, row.get(2)?));
    }
    drop(rows);
    close_settings_drafts(
        conn,
        stale,
        RequestWithdrawal::new(
            target_identity.to_owned(),
            None,
            Some("Settings changed".into()),
            now,
            appearance.principal().clone(),
            appearance,
        )
        .map_err(error)?,
        "stale",
        now,
    )
    .await
}

pub async fn stale_settings_drafts(
    db: &LocalDb,
    workspace: &str,
    target_identity: &str,
    digest: &str,
    now: i64,
    appearance: AppearanceSnapshot,
) -> DbResult<()> {
    let workspace = workspace.to_owned();
    let target_identity = target_identity.to_owned();
    let digest = digest.to_owned();
    db.exclusive(move |conn| {
        let workspace = workspace.clone();
        let target_identity = target_identity.clone();
        let digest = digest.clone();
        let appearance = appearance.clone();
        Box::pin(async move {
            stale_settings_drafts_conn(
                conn,
                &workspace,
                &target_identity,
                DraftBaseline::Section(&digest),
                now,
                appearance,
            )
            .await
        })
    })
    .await
}

pub async fn stale_account_draft(
    db: &LocalDb,
    request_id: &str,
    revision: i64,
    now: i64,
    appearance: AppearanceSnapshot,
) -> DbResult<()> {
    let request_id = request_id.to_owned();
    db.exclusive(move |conn| {
        let request_id = request_id.clone();
        let appearance = appearance.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT r.id, r.cohort_id, c.id FROM requests r
                 JOIN request_requesters c ON c.request_id=r.id
                 WHERE r.id=?1 AND r.revision=?2 AND r.kind='settings_change' AND r.state='open'
                   AND r.target_identity='cairn://settings/accounts' AND c.active=1",
                    params![request_id, revision],
                )
                .await?;
            let mut stale = Vec::new();
            while let Some(row) = rows.next().await? {
                stale.push((row.get(0)?, row.get(1)?, row.get(2)?));
            }
            drop(rows);
            close_settings_drafts(
                conn,
                stale,
                RequestWithdrawal::new(
                    "cairn://settings/accounts".into(),
                    None,
                    Some("Provider accounts changed".into()),
                    now,
                    appearance.principal().clone(),
                    appearance,
                )
                .map_err(error)?,
                "stale",
                now,
            )
            .await
        })
    })
    .await
}

async fn close_settings_drafts(
    conn: &TrackedConnection,
    drafts: Vec<(String, String, String)>,
    attribution: RequestWithdrawal,
    decision: &str,
    now: i64,
) -> DbResult<()> {
    let encoded = encode(&attribution)?;
    for (request, cohort, contribution) in drafts {
        conn.execute(
            "UPDATE request_requesters SET active=0,withdrawal_json=?2,filing_key=id WHERE id=?1",
            params![contribution.clone(), encoded.clone()],
        )
        .await?;
        let record = get_conn(conn, &request)
            .await?
            .ok_or_else(|| error("draft missing"))?;
        if let Some(filer) = record
            .requesters
            .iter()
            .find(|filer| filer.id == contribution && !filer.answered_by_call)
        {
            enqueue_withdrawal_notice(conn, &record, filer, now).await?;
        }
        recompute(conn, &cohort, now).await?;
        conn.execute(
            "UPDATE requests SET report_json=?2 WHERE id=?1 AND state='withdrawn'",
            params![request.clone(), encode(&json!({"decision": decision}))?],
        )
        .await?;
        changed(
            conn,
            &request,
            Told::Withdrawn {
                contributions: &[contribution],
                by: &attribution.withdrawer_uri,
            },
            now,
        )
        .await?;
    }
    Ok(())
}

async fn enqueue_withdrawal_notice(
    conn: &TrackedConnection,
    request: &OperatorRequest,
    contribution: &RequestContribution,
    now: i64,
) -> DbResult<()> {
    if runless(contribution) {
        return Ok(());
    }
    let withdrawal = contribution
        .withdrawal
        .as_ref()
        .ok_or_else(|| error("missing withdrawal attribution"))?;
    let actor_home = withdrawal
        .withdrawer_home
        .as_deref()
        .unwrap_or(&withdrawal.withdrawer_uri);
    if cairn_uri::same_home(actor_home, &contribution.wake_destination) {
        return Ok(());
    }
    enqueue(
        conn,
        &request.id,
        "reference",
        Some(&contribution.wake_destination),
        json!({
            "phase": "withdrawn",
            "request_uri": request.uri,
            "run_id": contribution.run_id,
            "withdrawal": withdrawal,
        }),
        now,
    )
    .await
}

pub async fn retained_unsent_attempt(db: &LocalDb, request: &str) -> DbResult<Option<String>> {
    let request = request.to_owned();
    db.read(move |conn| {
        let request = request.clone();
        Box::pin(async move { retained_unsent_attempt_conn(conn, &request).await })
    })
    .await
}

async fn retained_unsent_attempt_conn(
    conn: &TrackedConnection,
    request: &str,
) -> DbResult<Option<String>> {
    text(
        conn,
        "SELECT r.current_attempt FROM requests r
         JOIN request_attempts a ON a.id=r.current_attempt
         WHERE r.id=?1 AND r.kind='fenced_command' AND r.state IN ('accepted','acting')
           AND COALESCE(r.run_request_retained_edge,0)>0
           AND json_extract(r.target,'$.declaration') IS NULL
           AND a.cohort_id=r.cohort_id AND a.state=r.state
           AND a.settled=0 AND a.granted_at IS NULL",
        params![request],
    )
    .await
}

pub async fn withdraw_selected_request(
    db: &LocalDb,
    request: &str,
    selection: WithdrawalSelection,
) -> DbResult<OperatorRequest> {
    if !selection.attribution.has_recorded_actor() {
        return Err(error(
            "withdrawal requires a matching principal and appearance",
        ));
    }
    let request = request.to_owned();
    db.exclusive(move |conn| {
        let request = request.clone();
        let selection = selection.clone();
        Box::pin(async move {
            let r = get_conn(conn, &request).await?.ok_or_else(|| error("request not found"))?;
            let interrupted = match (r.state, selection.interrupted.as_ref()) {
                (RequestState::Open, None) => None,
                (RequestState::Accepted | RequestState::Acting, Some(carry))
                    if r.current_attempt.as_deref() == Some(carry.attempt.id.as_str()) =>
                {
                    let by_filer = selection.parent.is_none()
                        && selection.attribution.withdrawer_uri == selection.origin;
                    let by_owner = selection.parent.is_some()
                        && retained_unsent_attempt_conn(conn, &request).await?.as_deref()
                            == Some(carry.attempt.id.as_str());
                    if !by_filer && !by_owner {
                        return Err(error("withdrawal cannot revoke an accepted or terminal act; nothing was withdrawn"));
                    }
                    if by_owner {
                        let issue_prefix = format!("{}/", selection.origin.to_ascii_lowercase());
                        if !carry.attempt.acceptance.fenced_command.as_ref().is_some_and(|accepted| {
                            accepted.act.declaration.is_none()
                                && accepted.act.node.to_ascii_lowercase().starts_with(&issue_prefix)
                        }) {
                            return Err(error("this contribution's issue is not the frozen filer; nothing was withdrawn"));
                        }
                        if r.requesters.iter().any(|c| c.active && c.origin_uri != selection.origin) {
                            return Err(error("another filer's contribution also stands on this request; nothing was withdrawn"));
                        }
                    }
                    let actual = attempt_conn(conn, &carry.attempt.authorization_event_id).await?;
                    let granted = attempt_granted_conn(conn, &carry.attempt.id).await?;
                    if carry.acknowledged_pre_start
                        && (!by_filer || !granted || carry.attempt.claim_id.is_none()
                            || r.kind != RequestKind::FencedCommand
                            || !carry.attempt.acceptance.fenced_command.as_ref()
                                .is_some_and(|accepted| accepted.act.declaration.is_none())
                            || r.requesters.iter().any(|c| c.active && !selection.contribution_ids.contains(&c.id)))
                    {
                        return Err(error("the acknowledged withdrawal no longer matches the accepted attempt or contributors"));
                    }
                    if actual.as_ref() != Some(&carry.attempt) || (granted && !carry.acknowledged_pre_start) {
                        return Err(error(if by_owner {
                            "the command may already have been sent to a machine; nothing was withdrawn"
                        } else {
                            "the interrupted act changed or may have started; nothing was withdrawn"
                        }));
                    }
                    Some((carry, by_owner))
                }
                _ => return Err(error("withdrawal cannot revoke an accepted or terminal act; nothing was withdrawn")),
            };
            let mut withdrawn: Vec<_> = r.requesters.iter().filter(|c| c.active && c.request_id == request && c.origin_uri == selection.origin).cloned().collect();
            let actual: std::collections::BTreeSet<_> = withdrawn.iter().map(|c| &c.id).collect();
            if actual.is_empty() || actual != selection.contribution_ids.iter().collect() {
                return Err(error("active contributions changed; nothing was withdrawn"));
            }
            let mut attribution = selection.attribution;
            if let Some(parent) = selection.parent {
                if let Some((project, number)) = parent.local_issue {
                    let current = crate::lineage::issue_parent_for_address_conn(conn, &project, number).await?;
                    match current {
                        Some((id, uri)) if id == parent.thread_id => attribution.withdrawer_uri = uri,
                        Some((_, uri)) => return Err(error(format!("{} now answers to {uri}; nothing was withdrawn", selection.origin))),
                        None => return Err(error(format!("{} has no parent thread; nothing was withdrawn", selection.origin))),
                    }
                }
            }
            let now = attribution.at;
            let encoded = encode(&attribution)?;
            for c in &mut withdrawn {
                conn.execute("UPDATE request_requesters SET active=0,withdrawal_json=?2,filing_key=id WHERE id=?1",
                    params![c.id.clone(), encoded.clone()]).await?;
                c.withdrawal = Some(attribution.clone());
                if !c.answered_by_call {
                    enqueue_withdrawal_notice(conn, &r, c, now).await?;
                }
            }
            if let Some((carry, by_owner)) = interrupted {
                let attempt = &carry.attempt;
                let (receipt, report) = if carry.acknowledged_pre_start {
                    (
                        cairn_common::requests::fenced_command_cell_request_id(&attempt.id),
                        json!({"phase": "before_start", "error": carry.reason,
                               "not_run_reason": "withdrawn_by_filer"}),
                    )
                } else if by_owner {
                    (
                        format!("owner-withdrawal:{}", attempt.id),
                        json!({"phase": "before_dispatch", "error": carry.reason,
                               "not_run_reason": "withdrawn_by_owner"}),
                    )
                } else {
                    (format!("carry:{}", attempt.id), json!({"phase": "carry", "error": carry.reason}))
                };
                if let Some(claim) = attempt.claim_id.as_deref() {
                    report_request_conn(conn, &attempt.id, claim, &receipt, RequestAttemptOutcome::Failed, report, true, now).await?;
                } else {
                    fail_unclaimed_request_conn(conn, &attempt.authorization_event_id, &attempt.acceptance, &receipt, report, now).await?;
                }
                if by_owner {
                    let mut snapshots = Vec::new();
                    for m in &r.member_request_ids {
                        let member = get_conn(conn, m).await?.ok_or_else(|| error("missing withdrawn member"))?;
                        snapshots.push(json!({
                            "request_id":member.id,"request_uri":member.uri,"kind":member.kind,
                            "state":member.state,"outcome":latest_outcome(&member),
                        }));
                    }
                    let filers: Vec<_> = withdrawn.iter().map(|c| json!({
                        "home":c.wake_destination,"origin_uri":c.origin_uri,"run_id":c.run_id,
                        "by_call":c.answered_by_call,"withdrew":true,
                    })).collect();
                    enqueue(conn, &request, "reference", Some(&attribution.withdrawer_uri), json!({
                        "phase":"settled","request_id":request,"request_uri":r.uri,
                        "withdrawn_by_owner":true,"requests":snapshots,"filers":filers,
                    }), now).await?;
                }
            } else {
                recompute(conn, &r.cohort_id, now).await?;
                changed(conn, &request, Told::Withdrawn {
                    contributions: &selection.contribution_ids,
                    by: &attribution.withdrawer_uri,
                }, now).await?;
            }
            get_conn(conn, &request).await?.ok_or_else(||error("request missing"))
        })
    }).await
}

#[cfg(test)]
async fn withdraw_request(
    db: &LocalDb,
    request: &str,
    origin: &str,
    by: &str,
    now: i64,
) -> DbResult<OperatorRequest> {
    let r = get_request(db, request)
        .await?
        .ok_or_else(|| error("request not found"))?;
    withdraw_selected_request(
        db,
        request,
        WithdrawalSelection {
            origin: origin.into(),
            contribution_ids: r
                .requesters
                .into_iter()
                .filter(|c| c.active && c.request_id == request && c.origin_uri == origin)
                .map(|c| c.id)
                .collect(),
            attribution: tests::withdrawal_fixture(origin, Some(by.into()), None, now),
            parent: None,
            interrupted: None,
        },
    )
    .await
}

pub async fn refresh_facts(
    db: &LocalDb,
    request: &str,
    revision: i64,
    schema_version: u32,
    document: Value,
    unavailable: Option<String>,
    now: i64,
) -> DbResult<RequestFacts> {
    let request_owned = request.to_string();

    db.exclusive(move |conn| {
        let document=document.clone();
        let unavailable=unavailable.clone();
        let request=request_owned.clone(); Box::pin(async move {let request=request.as_str();
            let r=get_conn(conn,request).await?.ok_or_else(||error("request not found"))?;
            if r.state!=RequestState::Open||r.revision!=revision {return Err(error("stale request card revision"));}
            if let Some(latest)=r.facts.as_ref().filter(|f| f.document==document && f.unavailable==unavailable && f.revision==revision && f.schema_version==schema_version) {
                return Ok(latest.clone());
            }
            let version=r.facts.map_or(1,|f|f.version+1);
            let f=RequestFacts {version,schema_version,revision,observed_at:now,document,unavailable};
            conn.execute("INSERT INTO request_facts(cohort_id,version,revision,schema_version,observed_at,document_json,unavailable_reason) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![r.cohort_id,version,revision,i64::from(schema_version),now,encode(&f.document)?,f.unavailable.clone()]).await?;
            changed(conn,request,Told::Nobody,now).await?;
            Ok(f)
        })
    }).await
}
pub fn is_remote_card_operator(actor: &PrincipalRef, appearance: &AppearanceSnapshot) -> bool {
    let evidence = appearance.evidence();
    matches!(actor, PrincipalRef::Machine { .. })
        && appearance.principal() == actor
        && evidence.transport == AppearanceTransport::RemoteClient
        && evidence.verification.method() == VerificationMethod::EnrolledDeviceCredential
        && evidence.verification.status() == VerificationStatus::Verified
        && appearance.delegation().is_empty()
        && appearance.terminal_represented().is_none()
        && appearance.validate().is_ok()
}

fn draft_operator(actor: &PrincipalRef, appearance: &AppearanceSnapshot) -> DbResult<()> {
    if is_remote_card_operator(actor, appearance) {
        return Ok(());
    }
    operator(actor, appearance)?;
    if appearance.evidence().transport != AppearanceTransport::AuthenticatedDesktop {
        return Err(error(
            "A contribution draft requires a desktop or enrolled operator",
        ));
    }
    Ok(())
}

fn operator(actor: &PrincipalRef, appearance: &AppearanceSnapshot) -> DbResult<()> {
    appearance
        .validate()
        .map_err(|e| error(format!("invalid operator evidence: {e}")))?;
    if appearance.principal() != actor
        || !(matches!(actor, PrincipalRef::Human { .. })
            && matches!(
                appearance.evidence().transport,
                AppearanceTransport::AuthenticatedDesktop
                    | AppearanceTransport::AuthenticatedOperator
            )
            || matches!(actor, PrincipalRef::Machine { .. })
                && appearance.carries_operator_verification())
        || appearance.evidence().verification.status() != VerificationStatus::Verified
        || !appearance.delegation().is_empty()
        || appearance.terminal_represented().is_some()
    {
        return Err(error("operator-proven direct human appearance required"));
    }
    Ok(())
}
fn sha256_hex(text: &str) -> String {
    use sha2::Digest;
    super::security_key_ceremonies::lower_hex(&sha2::Sha256::digest(text.as_bytes()))
}

fn hex64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn commit_hex(value: &str) -> bool {
    matches!(value.len(), 40 | 64)
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn validate_open_acceptance(a: &RequestAcceptance) -> DbResult<()> {
    let o = a
        .upstream_contribution_open
        .as_ref()
        .ok_or_else(|| error("missing upstream contribution open act"))?;
    let filing = cairn_domain::contribution_filing::decode(a.target.as_deref())
        .map_err(|why| error(format!("an open acceptance's filing is unreadable: {why}")))?;
    let opens = filing.act == ContributionAct::Open
        && filing.open.as_ref().is_some_and(|target| {
            target.upstream_full_name == o.upstream_full_name
                && target.base_ref == o.base_ref
                && target.origin_repository == o.origin_repository
                && target.head_branch == o.head_branch
        });
    let segments_named = !o.authorship.segments.is_empty()
        && o.authorship
            .segments
            .iter()
            .all(|segment| hex64(&segment.sha256));
    if !opens
        || !nonblank(&a.target_identity)
        || [
            &o.upstream_full_name,
            &o.base_ref,
            &o.origin_repository,
            &o.head_branch,
            &o.title,
            &o.github_login,
            &o.review_verdict_uri,
        ]
        .iter()
        .any(|s| !nonblank(s))
        || o.head_branch.starts_with("refs/")
        || o.origin_repository
            .eq_ignore_ascii_case(&o.upstream_full_name)
        || ![&o.base_sha, &o.head_sha, &o.head_tree]
            .iter()
            .all(|sha| commit_hex(sha))
        || o.fork_ref_before
            .as_deref()
            .is_some_and(|sha| !commit_hex(sha))
        || o.stack
            .as_ref()
            .is_some_and(|stack| !stack.stacks() || !commit_hex(&stack.dependency_head))
        || o.title_sha256 != sha256_hex(&o.title)
        || !hex64(&o.authorship.body_sha256)
        || !segments_named
        || o.github_account_id <= 0
        || a.drain.is_some()
        || a.candidate_commit.is_some()
        || a.fenced_command.is_some()
    {
        return Err(error(
            "an upstream_contribution open acceptance requires its upstream, base, origin branch, head, title, body authorship and GitHub account, and nothing else",
        ));
    }
    Ok(())
}

async fn check_authorship(
    conn: &TrackedConnection,
    request_id: &str,
    authorship: &cairn_common::requests::ContributionAuthorship,
) -> DbResult<()> {
    use super::upstream_contribution_open::{field_supplies_conn, newest_fields};
    let current = newest_fields(&field_supplies_conn(conn, request_id).await?);
    for segment in &authorship.segments {
        let SegmentPart::Field { name, required } = &segment.part else {
            continue;
        };
        let written = current
            .get(name)
            .filter(|field| !field.field.text.is_empty());
        let stands = match (&segment.author, written) {
            (Some(SegmentAuthor::Supply { event_id }), Some(field)) => {
                *event_id == field.event_id
                    && segment.sha256 == field.field.sha256
                    && field.field.sha256 == sha256_hex(&field.field.text)
            }
            (None, None) => !required,
            _ => false,
        };
        if !stands {
            return Err(error(format!(
                "the pull request field `{name}` is not the operator's newest saved text; save the fields and accept the card again"
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct ContributionFieldSupply {
    pub request_id: String,
    pub revision: i64,
    pub facts_version: i64,
    pub operator: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    pub fields: Vec<super::upstream_contribution_open::SuppliedField>,
    pub now: i64,
}

pub async fn supply_contribution_fields(
    db: &LocalDb,
    supply: &ContributionFieldSupply,
) -> DbResult<OperatorRequest> {
    draft_operator(&supply.operator, &supply.appearance)?;
    for field in &supply.fields {
        if !nonblank(&field.name) || field.sha256 != sha256_hex(&field.text) {
            return Err(error("a supplied field names itself and hashes its text"));
        }
    }
    let supply = supply.clone();
    db.exclusive(move |conn| {
        let supply = supply.clone();
        Box::pin(async move {
            let r = get_conn(conn, &supply.request_id)
                .await?
                .ok_or_else(|| error("request not found"))?;
            if r.state != RequestState::Open
                || r.revision != supply.revision
                || r.kind != RequestKind::UpstreamContribution
            {
                return Err(error("stale or non-open request card revision"));
            }
            if r.facts.as_ref().map(|f| f.version) != Some(supply.facts_version) {
                return Err(error("stale displayed facts"));
            }
            let filing =
                cairn_domain::contribution_filing::decode(r.target.as_deref()).map_err(error)?;
            let takes_fields = match filing.act {
                ContributionAct::Open | ContributionAct::Comment => true,
                ContributionAct::Update => r
                    .facts
                    .as_ref()
                    .and_then(|facts| {
                        serde_json::from_value::<ActorFacts>(facts.document.clone()).ok()
                    })
                    .and_then(|facts| facts.upstream_contribution)
                    .is_some_and(|act| act.body.is_some()),
                ContributionAct::Adopt => false,
            };
            if !takes_fields {
                return Err(error(
                    "this contribution act takes no operator-written fields",
                ));
            }
            let canonical = r
                .member_request_ids
                .first()
                .cloned()
                .ok_or_else(|| error("the card has no member request"))?;
            let event = super::upstream_contribution_open::FieldSupply {
                id: id(),
                request_id: canonical,
                produced_revision: supply.revision + 1,
                operator_json: encode(&supply.operator)?,
                appearance_json: encode(&supply.appearance)?,
                verification_json: encode(&supply.appearance.evidence().verification)?,
                fields: supply.fields.clone(),
                created_at: supply.now,
            };
            super::upstream_contribution_open::insert_supply_conn(conn, &event).await?;
            for m in &r.member_request_ids {
                conn.execute(
                    "UPDATE requests SET revision=revision+1,updated_at=?2 WHERE id=?1",
                    params![m.clone(), supply.now],
                )
                .await?;
            }
            conn.execute(
                "UPDATE request_cohorts SET revision=revision+1,updated_at=?2 WHERE id=?1",
                params![r.cohort_id.clone(), supply.now],
            )
            .await?;
            changed_many(conn, &r.member_request_ids, Told::Nobody, supply.now).await?;
            get_conn(conn, &supply.request_id)
                .await?
                .ok_or_else(|| error("request missing"))
        })
    })
    .await
}

#[derive(Debug, Clone)]
pub struct ContributionStackChoice {
    pub request_id: String,
    pub execution_id: String,
    pub revision: i64,
    pub facts_version: i64,
    pub operator: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    pub choice: cairn_common::requests::StackChoice,
    pub now: i64,
}

pub async fn choose_contribution_stacking(
    db: &LocalDb,
    chosen: &ContributionStackChoice,
) -> DbResult<OperatorRequest> {
    draft_operator(&chosen.operator, &chosen.appearance)?;
    let chosen = chosen.clone();
    db.exclusive(move |conn| {
        let chosen = chosen.clone();
        Box::pin(async move {
            let r = get_conn(conn, &chosen.request_id)
                .await?
                .ok_or_else(|| error("request not found"))?;
            if r.state != RequestState::Open
                || r.revision != chosen.revision
                || r.kind != RequestKind::UpstreamContribution
            {
                return Err(error("stale or non-open request card revision"));
            }
            let facts = r
                .facts
                .as_ref()
                .filter(|f| f.version == chosen.facts_version);
            let Some(facts) = facts else {
                return Err(error("stale displayed facts"));
            };
            let offered = serde_json::from_value::<cairn_common::requests::ActorFacts>(
                facts.document.clone(),
            )
            .ok()
            .and_then(|facts| facts.upstream_contribution_open)
            .and_then(|open| open.stack)
            .is_some_and(|stack| stack.offers_choice());
            if !offered {
                return Err(error(
                    "this card offers no choice to stack: its cut depends on no open contribution",
                ));
            }
            let canonical = r
                .member_request_ids
                .first()
                .cloned()
                .ok_or_else(|| error("the card has no member request"))?;
            super::upstream_contribution_open::record_stack_choice_conn(
                conn,
                &super::upstream_contribution_open::StackChoiceRow {
                    request_id: canonical,
                    execution_id: chosen.execution_id.clone(),
                    choice: chosen.choice,
                    chosen_facts_version: chosen.facts_version,
                    chosen_at_ms: chosen.now * 1000,
                    replay_released: false,
                    appearance: Some(chosen.appearance.clone()),
                },
            )
            .await?;
            for m in &r.member_request_ids {
                conn.execute(
                    "UPDATE requests SET revision=revision+1,updated_at=?2 WHERE id=?1",
                    params![m.clone(), chosen.now],
                )
                .await?;
            }
            conn.execute(
                "UPDATE request_cohorts SET revision=revision+1,updated_at=?2 WHERE id=?1",
                params![r.cohort_id.clone(), chosen.now],
            )
            .await?;
            changed_many(conn, &r.member_request_ids, Told::Nobody, chosen.now).await?;
            get_conn(conn, &chosen.request_id)
                .await?
                .ok_or_else(|| error("request missing"))
        })
    })
    .await
}

async fn check_stacking(
    conn: &TrackedConnection,
    request_id: &str,
    stack: Option<&cairn_common::requests::StackBinding>,
) -> DbResult<()> {
    let Some(stack) = stack else {
        return Ok(());
    };
    let chosen = super::upstream_contribution_open::stack_choice_conn(conn, request_id)
        .await?
        .map(|row| row.choice);
    if chosen != Some(cairn_common::requests::StackChoice::Stack) || !stack.stacks() {
        return Err(error(
            "the card stacks on another contribution only once the operator chose to stack it; choose again and accept the card",
        ));
    }
    Ok(())
}

fn contribution_act_shaped(c: &cairn_common::requests::UpstreamContributionAct) -> bool {
    use cairn_common::requests::{ContributionAct, ReplyKind};
    let pushes = [&c.new_head, &c.new_tree, &c.refspec]
        .iter()
        .all(|field| field.as_deref().is_some_and(nonblank));
    let pushes_nothing = c.new_head.is_none() && c.new_tree.is_none() && c.refspec.is_none();
    let edits = c.title.is_some() || c.body.is_some();
    let account = c.github_account_id.is_some_and(|id| id > 0);
    let body_hashed = c.body.as_ref().is_none_or(|body| hex64(&body.body_sha256));
    let unaddressed = c.in_reply_to.is_none() && c.thread_root.is_none();
    body_hashed
        && c.title.as_deref().is_none_or(nonblank)
        && match c.act {
            ContributionAct::Update => {
                (pushes || (pushes_nothing && edits))
                    && c.prior_branch_head.is_none()
                    && unaddressed
                    && edits == account
                    && c.github_account_id.is_none_or(|id| id > 0)
            }
            ContributionAct::Comment => {
                let threaded = match c.in_reply_to.as_ref().map(|reply| reply.kind) {
                    Some(ReplyKind::ReviewComment) => c.thread_root.is_some_and(|id| id > 0),
                    Some(ReplyKind::IssueComment | ReplyKind::Review) => c.thread_root.is_none(),
                    None => false,
                };
                pushes_nothing
                    && c.prior_branch_head.is_none()
                    && c.title.is_none()
                    && c.body.is_some()
                    && c.in_reply_to.as_ref().is_some_and(|reply| reply.id > 0)
                    && threaded
                    && account
            }
            ContributionAct::Adopt | ContributionAct::Open => {
                pushes_nothing && !edits && unaddressed && c.github_account_id.is_none()
            }
        }
}

fn validate_acceptance(a: &RequestAcceptance) -> DbResult<()> {
    operator(&a.operator, &a.appearance)?;
    if a.schema_version != 1
        || !nonblank(&a.install_id)
        || !nonblank(&a.workspace_id)
        || !nonblank(&a.cohort_id)
        || !nonblank(&a.attempt_id)
        || !nonblank(&a.actor_id)
        || !nonblank(&a.target_identity)
        || a.request_ids.is_empty()
        || a.request_ids.iter().any(|s| !nonblank(s))
        || a.facts_version < 1
        || a.revision < 1
        || a.binding.algorithm != cairn_common::authorization::ACT_DIGEST_ALGORITHM
        || a.binding.encoding_version != cairn_common::authorization::ACT_DIGEST_ENCODING_VERSION
        || a.binding
            .salt
            .as_ref()
            .is_none_or(|s| s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()))
        || a.binding.digest.len() != 64
        || !a.binding.digest.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(error("missing or unsupported frozen acceptance fields"));
    }
    if let Some(from) = &a.chained_from {
        if !nonblank(&from.parent_attempt_id)
            || !nonblank(&from.parent_authorization_event_id)
            || from.parent_binding_digest.len() != 64
            || !from
                .parent_binding_digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
        {
            return Err(error(
                "a chained acceptance names its parent attempt, journal event and binding digest",
            ));
        }
    }
    if (a.kind == RequestKind::SecretSlot) != a.secret_slot.is_some() {
        return Err(error(
            "a secret_slot acceptance, and only one, carries its stored slot and binding",
        ));
    }
    if (a.kind == RequestKind::FencedCommand) != a.fenced_command.is_some() {
        return Err(error(
            "a fenced_command acceptance, and only one, carries its frozen act",
        ));
    }
    let contribution_acts = usize::from(a.upstream_contribution.is_some())
        + usize::from(a.upstream_contribution_open.is_some());
    if contribution_acts != usize::from(a.kind == RequestKind::UpstreamContribution) {
        return Err(error(
            "an upstream_contribution acceptance, and only one, carries exactly one act it binds",
        ));
    }
    match a.kind {
        RequestKind::UpstreamContribution if a.upstream_contribution_open.is_some() => {
            validate_open_acceptance(a)?;
        }
        RequestKind::UpstreamContribution => {
            let c = a
                .upstream_contribution
                .as_ref()
                .ok_or_else(|| error("missing upstream contribution act"))?;
            let shaped = contribution_act_shaped(c);
            if a.target.as_ref().is_none_or(|s| !nonblank(s))
                || !nonblank(&a.target_identity)
                || [
                    &c.upstream_full_name,
                    &c.origin_repository,
                    &c.head_ref,
                    &c.expected_old,
                ]
                .iter()
                .any(|s| !nonblank(s))
                || c.pr_number <= 0
                || !c.head_ref.starts_with("refs/heads/")
                || c.origin_repository == c.upstream_full_name
                || !shaped
                || a.drain.is_some()
                || a.candidate_commit.is_some()
                || a.fenced_command.is_some()
            {
                return Err(error(
                    "upstream_contribution acceptance requires its PR, origin ref and observed tip; an update binds the exact head, tree and refspec it pushes, the title and body it edits, or both, and the account for any edit; a comment binds the comment it answers, its body and the account, and pushes nothing",
                ));
            }
        }
        RequestKind::FencedCommand => {
            let f = a
                .fenced_command
                .as_ref()
                .ok_or_else(|| error("missing fenced command act"))?;
            let act = &f.act;
            let encoded = serde_json::to_string(act)
                .map_err(|e| error(format!("unencodable fenced command act: {e}")))?;
            let valid_command = if act.declaration.as_ref().is_some_and(|d| d.action.is_some()) {
                act.command.is_empty()
            } else {
                nonblank(&act.command)
            };
            if a.target.as_deref() != Some(encoded.as_str())
                || a.target_identity != act.executor_id
                || !valid_command
                || [
                    &act.executor_id,
                    &act.device_id,
                    &act.project_id,
                    &act.branch,
                    &act.commit,
                    &act.node,
                    &f.witness.executor_build_id,
                    &f.witness.boot_generation,
                    &f.witness.floor_fingerprint,
                ]
                .iter()
                .any(|s| !nonblank(s))
                || act.timeout_ms == 0
                || f.witness.floor_measured_at_unix_ms == 0
                || a.drain.is_some()
                || a.candidate_commit.is_some()
            {
                return Err(error(
                    "fenced_command acceptance requires its exact frozen act, executor identity and credential-floor witness",
                ));
            }
        }
        RequestKind::Rebuild => {
            if a.candidate_commit.as_ref().is_none_or(|s| !nonblank(s))
                || a.target.is_some()
                || a.drain.is_some()
            {
                return Err(error(
                    "rebuild acceptance requires frozen candidate and no target/drain",
                ));
            }
        }
        RequestKind::SecretSlot => {
            let s = a
                .secret_slot
                .as_ref()
                .ok_or_else(|| error("missing secret slot"))?;
            if a.target.as_deref() != Some(s.name.as_str())
                || !cairn_common::secret_slot::valid_slot_ref(&s.slot_ref)
                || s.fields.is_empty()
                || s.generation == 0
                || !nonblank(&s.grant_id)
                || a.drain.is_some()
                || a.candidate_commit.is_some()
                || a.fenced_command.is_some()
            {
                return Err(error(
                    "secret_slot acceptance requires its slot, scope, fields, generation and grant",
                ));
            }
        }
        RequestKind::SearchUpgrade => {
            if a.target.as_deref().is_none_or(|target| !nonblank(target))
                || a.target.as_deref() != Some(a.target_identity.as_str())
                || a.drain.is_some()
                || a.candidate_commit.is_some()
                || a.fenced_command.is_some()
            {
                return Err(error(
                    "search_upgrade acceptance requires its target generation and nothing else",
                ));
            }
        }
        RequestKind::Grant => {
            let target = a
                .target
                .as_deref()
                .ok_or_else(|| error("a grant acceptance names its frozen act"))?;
            let act: cairn_common::standing_grant::GrantAct = decode(target)?;
            if encode(&act)? != target
                || a.target_identity != act.target_identity()
                || act.reach.is_empty()
                || act.widening().is_none()
                || cairn_common::standing_grant::validate_label(&act.label).is_err()
                || a.drain.is_some()
                || a.candidate_commit.is_some()
                || a.fenced_command.is_some()
            {
                return Err(error(
                    "grant acceptance requires its exact frozen act, label and holder",
                ));
            }
        }
        RequestKind::CreateThread => {
            let target = a
                .target
                .as_deref()
                .ok_or_else(|| error("a create_thread acceptance names its frozen act"))?;
            let act: CreateThreadAct = decode(target)?;
            if encode(&act)? != target
                || a.target_identity != act.address_key()
                || !nonblank(&act.project_id)
                || !nonblank(&act.name)
                || !nonblank(&act.charter)
                || act.parent_thread_id.is_some() != act.parent_home.is_some()
                || a.drain.is_some()
                || a.candidate_commit.is_some()
                || a.fenced_command.is_some()
            {
                return Err(error(
                    "create_thread acceptance requires its exact frozen act and thread address",
                ));
            }
        }
        RequestKind::SettingsChange => {
            let target = a
                .target
                .as_deref()
                .ok_or_else(|| error("settings acceptance has no frozen draft"))?;
            let draft: SettingsChangeFacts = decode(target)?;
            if encode(&draft)? != target
                || a.actor_id != "settings"
                || a.target_identity != draft.address()
                || draft.revision < 1
                || draft.from_digest.len() != 64
                || !draft
                    .from_digest
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
                || !nonblank(&draft.summary)
                || !a.binding.names(&settings_draft_digest(target))
                || !a.appearance.carries_operator_verification()
                || !appearance_meets_request_floor(&a.appearance, draft.floor)
                || a.chained_from.is_some()
                || a.carried_from.is_some()
            {
                return Err(error(
                    "settings acceptance requires the exact verified draft",
                ));
            }
        }
        RequestKind::CreateBucket => {
            let target = a
                .target
                .as_deref()
                .ok_or_else(|| error("a create_bucket acceptance names its frozen act"))?;
            let act: CreateBucketAct = decode(target)?;
            if encode(&act)? != target
                || a.target_identity != act.address_key()
                || act.validate().is_err()
                || a.drain.is_some()
                || a.candidate_commit.is_some()
                || a.fenced_command.is_some()
            {
                return Err(error(
                    "create_bucket acceptance requires its exact frozen act and bucket address",
                ));
            }
        }
        RequestKind::ProjectPreferences => {
            let target = a
                .target
                .as_deref()
                .ok_or_else(|| error("a preferences acceptance names its frozen act"))?;
            let act: ProjectPreferencesAct = decode(target)?;
            if encode(&act)? != target
                || a.target_identity != act.address_key()
                || act.validate().is_err()
                || a.drain.is_some()
                || a.candidate_commit.is_some()
                || a.fenced_command.is_some()
            {
                return Err(error(
                    "preferences acceptance requires its exact frozen act and project",
                ));
            }
        }
        RequestKind::LiftDrain => {
            let d = a
                .drain
                .as_ref()
                .ok_or_else(|| error("missing drain generation"))?;
            if !nonblank(&d.executor_id)
                || !nonblank(&d.drain_key)
                || !nonblank(&d.owner)
                || d.generation == 0
                || d.machine_revision == 0
                || a.target.as_ref().is_none_or(|s| !nonblank(s))
            {
                return Err(error(
                    "missing stable drain identity/owner/generation/machine revision",
                ));
            }
        }
    }
    Ok(())
}
pub async fn accept_request(db: &LocalDb, a: &RequestAcceptance) -> DbResult<RequestAttempt> {
    accept_request_with_inputs(db, a, None).await
}

pub async fn accept_request_with_inputs(
    db: &LocalDb,
    a: &RequestAcceptance,
    inputs: Option<&HeldRunInputs>,
) -> DbResult<RequestAttempt> {
    let a_owned = a.clone();
    let inputs = inputs.cloned();

    validate_acceptance(a)?;
    if a.chained_from.is_some() {
        return Err(error(
            "a chained acceptance is written only from its parent's verified report",
        ));
    }
    if a.kind == RequestKind::SecretSlot {
        return Err(error(
            "a secret_slot request is answered only by its supply, never the generic accept",
        ));
    }
    refuse_unsettled_key_verification(&a.appearance)?;
    db.exclusive(move |conn| {
        let a = a_owned.clone();
        let inputs = inputs.clone();
        Box::pin(async move {
            let attempt = accept_conn(conn, &a).await?;
            record_run_inputs(conn, &a, inputs.as_ref()).await?;
            Ok(attempt)
        })
    })
    .await
}

fn key_verified(appearance: &AppearanceSnapshot) -> bool {
    matches!(
        appearance.evidence().verification.method(),
        VerificationMethod::Fido2SecurityKeyUserPresence
            | VerificationMethod::MacSecureEnclaveUserPresence
    )
}

fn refuse_unsettled_key_verification(appearance: &AppearanceSnapshot) -> DbResult<()> {
    if key_verified(appearance) {
        return Err(error(
            "a security-key acceptance is written only with its verified ceremony's proof",
        ));
    }
    Ok(())
}

fn key_proof_matches(appearance: &AppearanceSnapshot, proof: &KeyProof) -> bool {
    use super::security_key_ceremonies::ProofKeyAlgorithm;
    use cairn_common::security_key::KeyAlgorithm;
    let evidence = appearance.evidence();
    let verification = &evidence.verification;
    let (algorithm, method) = match proof.algorithm {
        ProofKeyAlgorithm::Fido2(KeyAlgorithm::Es256) => (
            ProofAlgorithm::P256EcdsaSha256,
            VerificationMethod::Fido2SecurityKeyUserPresence,
        ),
        ProofKeyAlgorithm::Fido2(KeyAlgorithm::Ed25519) => (
            ProofAlgorithm::Ed25519,
            VerificationMethod::Fido2SecurityKeyUserPresence,
        ),
        ProofKeyAlgorithm::P256MlDsa65 => (
            ProofAlgorithm::MlDsa65P256,
            VerificationMethod::MacSecureEnclaveUserPresence,
        ),
    };
    verification.method() == method
        && verification.status() == VerificationStatus::Verified
        && appearance.carries_operator_verification()
        && appearance.delegation().is_empty()
        && verification.session() == Some(proof.ceremony_id.as_str())
        && verification.credential_ref().map(|r| r.as_str()) == Some(proof.key_id.as_str())
        && verification.algorithms() == [algorithm]
        && verification.signed().is_some_and(|signed| {
            *signed.coverage() == proof.coverage
                && signed.digest_sha256()
                    == super::security_key_ceremonies::lower_hex(&proof.client_data_hash)
        })
}

#[derive(Debug, Clone)]
pub struct KeyProofSettlement {
    pub scope: SecurityKeyScope,
    pub proof: KeyProof,
}

fn settlement_now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub async fn accept_request_with_key_proof(
    db: &LocalDb,
    a: &RequestAcceptance,
    settlement: &KeyProofSettlement,
) -> DbResult<RequestAttempt> {
    accept_request_with_key_proof_and_inputs(db, a, settlement, None).await
}

pub async fn accept_request_with_key_proof_and_inputs(
    db: &LocalDb,
    a: &RequestAcceptance,
    settlement: &KeyProofSettlement,
    inputs: Option<&HeldRunInputs>,
) -> DbResult<RequestAttempt> {
    validate_acceptance(a)?;
    if a.chained_from.is_some() || a.kind == RequestKind::SecretSlot {
        return Err(error(
            "a security-key proof settles only an operator's own acceptance of a card",
        ));
    }
    if !key_proof_matches(&a.appearance, &settlement.proof)
        || a.install_id != settlement.scope.installation_id()
    {
        return Err(error(
            "the acceptance's security-key verification is not the proof it settles",
        ));
    }
    let (a, settlement, inputs) = (a.clone(), settlement.clone(), inputs.cloned());
    db.exclusive(move |conn| {
        let (a, settlement, inputs) = (a.clone(), settlement.clone(), inputs.clone());
        Box::pin(async move {
            let attempt = settle_key_proof_conn(conn, &a, &settlement).await?;
            record_run_inputs(conn, &a, inputs.as_ref()).await?;
            Ok(attempt)
        })
    })
    .await
}

async fn settle_key_proof_conn(
    conn: &TrackedConnection,
    a: &RequestAcceptance,
    settlement: &KeyProofSettlement,
) -> DbResult<RequestAttempt> {
    use super::security_key_ceremonies::{
        consume_for_proof_conn, insert_proof_conn, CeremonyContext, CeremonyPurpose,
    };
    let (scope, proof) = (&settlement.scope, &settlement.proof);
    let now_ms = settlement_now_ms();
    let ceremony =
        consume_for_proof_conn(conn, scope, proof, CeremonyPurpose::OperatorRequest, now_ms)
            .await?;
    let CeremonyContext::OperatorRequest(issued) = &ceremony.context else {
        return Err(error(
            "the security-key ceremony was issued for another purpose",
        ));
    };
    if issued.workspace_id != a.workspace_id
        || issued.cohort_id != a.cohort_id
        || issued.kind != a.kind
        || issued.target_identity != a.target_identity
        || !a.request_ids.contains(&issued.request_id)
        || a.shown_facts_version.unwrap_or(a.facts_version) != issued.facts_version
        || issued.coverage != proof.coverage
    {
        return Err(error(
            "the security-key ceremony was issued for another card or facts version",
        ));
    }
    let attempt = accept_conn(conn, a).await?;
    insert_proof_conn(conn, proof, &a.attempt_id, &attempt.authorization_event_id).await?;
    Ok(attempt)
}

#[derive(Debug, Clone)]
pub struct SecretSlotSupply {
    pub acceptance: RequestAcceptance,
    pub slot: super::secret_slots::SecretSlotRow,
    pub grant: cairn_common::authorization::AuthorityGrant,
    pub evidence: Value,
}

pub async fn supply_secret_slot(
    db: &LocalDb,
    supply: &SecretSlotSupply,
) -> DbResult<OperatorRequest> {
    refuse_unsettled_key_verification(&supply.acceptance.appearance)?;
    check_supply(supply)?;
    let supply = supply.clone();
    db.exclusive(move |conn| {
        let supply = supply.clone();
        Box::pin(async move { supply_conn(conn, &supply).await })
    })
    .await
}

fn check_supply(supply: &SecretSlotSupply) -> DbResult<()> {
    use cairn_common::authorization::{AuthorityConstraint, AuthorityLifetime, AuthorityPlace};
    let a = &supply.acceptance;
    validate_acceptance(a)?;
    let stored = a
        .secret_slot
        .as_ref()
        .ok_or_else(|| error("secret_slot supply without its slot"))?;
    let slot = &supply.slot;
    let grant = &supply.grant;
    let place_matches = matches!(
        &grant.scope.place,
        AuthorityPlace::SecretSlot { workspace_id, slot_ref, scope, name }
            if *workspace_id == slot.workspace_id
                && *slot_ref == slot.slot_ref
                && *scope == slot.scope.key()
                && *name == slot.name
    );
    let bound = grant.constraints.constraints.iter().any(|constraint| {
        matches!(
            constraint,
            AuthorityConstraint::SlotBinding { consumer, audience, generation }
                if *consumer == stored.consumer
                    && *audience == stored.audience
                    && *generation == stored.generation
        )
    });
    if a.kind != RequestKind::SecretSlot
        || a.chained_from.is_some()
        || !place_matches
        || !bound
        || grant.lifetime != AuthorityLifetime::Standing
        || grant.principal.actor.is_some()
        || grant.id != slot.grant_id
        || stored.grant_id != grant.id
        || stored.slot_ref != slot.slot_ref
        || stored.scope != slot.scope
        || stored.name != slot.name
        || a.request_ids.first() != Some(&slot.request_id)
    {
        return Err(error(
            "secret_slot supply must bind one standing grant to exactly the stored slot",
        ));
    }
    Ok(())
}

pub async fn supply_secret_slot_with_key_proof(
    db: &LocalDb,
    supply: &SecretSlotSupply,
    settlement: &KeyProofSettlement,
) -> DbResult<OperatorRequest> {
    let a = &supply.acceptance;
    if !key_proof_matches(&a.appearance, &settlement.proof)
        || a.install_id != settlement.scope.installation_id()
    {
        return Err(error(
            "the supply's security-key verification is not the proof it settles",
        ));
    }
    check_supply(supply)?;
    let (supply, settlement) = (supply.clone(), settlement.clone());
    db.exclusive(move |conn| {
        let (supply, settlement) = (supply.clone(), settlement.clone());
        Box::pin(async move {
            use super::security_key_ceremonies::{
                get_conn as ceremony_conn, insert_proof_conn, CeremonyContext, CeremonyState,
            };
            use super::security_key_effect_claims::{self as claims, ClaimOutcome};
            let (a, proof, scope) = (&supply.acceptance, &settlement.proof, &settlement.scope);
            let unclaimed = || error("the supply has no open security-key claim to settle");
            let ceremony = ceremony_conn(conn, scope, &proof.ceremony_id)
                .await?
                .filter(|c| {
                    c.state == CeremonyState::Consumed
                        && c.client_data_hash == proof.client_data_hash
                })
                .ok_or_else(unclaimed)?;
            claims::get_conn(conn, scope, &proof.ceremony_id)
                .await?
                .filter(|claim| {
                    claim.outcome == ClaimOutcome::Claimed
                        && claim.act == "secret_slot_supply"
                        && claim.key_id == proof.key_id
                        && claim.coverage == proof.coverage
                        && claim.client_data_hash == proof.client_data_hash
                })
                .ok_or_else(unclaimed)?;
            let stored = a
                .secret_slot
                .as_ref()
                .ok_or_else(|| error("secret_slot supply without its slot"))?;
            let CeremonyContext::SecretSlotSupply(issued) = &ceremony.context else {
                return Err(error(
                    "the security-key ceremony was issued for another purpose",
                ));
            };
            let source = serde_json::to_value(stored.source)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string));
            if issued.request.workspace_id != a.workspace_id
                || issued.request.cohort_id != a.cohort_id
                || issued.request.kind != RequestKind::SecretSlot
                || issued.request.target_identity != a.target_identity
                || !a.request_ids.contains(&issued.request.request_id)
                || a.shown_facts_version.unwrap_or(a.facts_version) != issued.request.facts_version
                || issued.request.coverage != proof.coverage
                || issued.scope != stored.scope.key()
                || issued.name != stored.name
                || source.as_deref() != Some(issued.source.as_str())
                || issued.field_names != stored.fields
            {
                return Err(error(
                    "the security-key ceremony was issued for another card, slot or source",
                ));
            }
            let request = supply_conn(conn, &supply).await?;
            let event = text(
                conn,
                "SELECT authorization_event_id FROM request_attempts WHERE id=?1",
                params![a.attempt_id.clone()],
            )
            .await?
            .ok_or_else(|| error("supplied attempt missing"))?;
            insert_proof_conn(conn, proof, &a.attempt_id, &event).await?;
            if !claims::settle_conn(
                conn,
                &proof.ceremony_id,
                ClaimOutcome::Done,
                settlement_now_ms(),
            )
            .await?
            {
                return Err(unclaimed());
            }
            Ok(request)
        })
    })
    .await
}

async fn supply_conn(
    conn: &TrackedConnection,
    supply: &SecretSlotSupply,
) -> DbResult<OperatorRequest> {
    let a = &supply.acceptance;
    let slot = &supply.slot;
    let first = a
        .request_ids
        .first()
        .ok_or_else(|| error("empty acceptance membership"))?;
    let r = get_conn(conn, first)
        .await?
        .ok_or_else(|| error("request not found"))?;
    let mut expected = a.request_ids.clone();
    expected.sort();
    expected.dedup();
    if expected.len() != a.request_ids.len()
        || r.member_request_ids != expected
        || r.state != RequestState::Open
        || r.cohort_id != a.cohort_id
        || r.revision != a.revision
        || r.kind != a.kind
        || r.target != a.target
        || r.target_identity != a.target_identity
        || r.workspace_id != a.workspace_id
    {
        return Err(error(
            "stale or mismatched supply membership, kind, target or revision",
        ));
    }
    let f = r.facts.as_ref().ok_or_else(|| error("facts unavailable"))?;
    if f.version != a.facts_version || f.revision != a.revision {
        return Err(error("stale displayed facts"));
    }
    let previous =
        super::secret_slots::slot_conn(conn, &slot.workspace_id, &slot.scope, &slot.name).await?;
    if let Some(previous) = &previous {
        let bound = super::authority::get_grant_conn(conn, &previous.grant_id)
            .await?
            .and_then(|grant| {
                grant
                    .constraints
                    .constraints
                    .iter()
                    .find_map(|constraint| match constraint {
                        cairn_common::authorization::AuthorityConstraint::SlotBinding {
                            generation,
                            ..
                        } => Some(*generation),
                        _ => None,
                    })
            });
        let stored = a
            .secret_slot
            .as_ref()
            .ok_or_else(|| error("secret_slot supply without its slot"))?;
        if previous.slot_ref != slot.slot_ref
            || previous.created_at != slot.created_at
            || bound.is_some_and(|bound| bound >= stored.generation)
        {
            return Err(error(
                "the secret slot changed since this supply began; supply it again",
            ));
        }
        super::authority::revoke_grant_conn(
            conn,
            &previous.grant_id,
            Some("secret_slot supply"),
            a.accepted_at,
        )
        .await?;
    }
    super::authority::insert_grant_conn(conn, &supply.grant).await?;
    super::secret_slots::upsert_conn(conn, slot).await?;
    let event = authority::append_request_acceptance_conn(conn, a).await?;
    let report = json!({"evidence": supply.evidence});
    conn.execute(
        "INSERT INTO request_attempts(id,cohort_id,authorization_event_id,acceptance_json,state,outcome,report_json,settled,updated_at) VALUES(?1,?2,?3,?4,'done','done',?5,1,?6)",
        params![
            a.attempt_id.clone(),
            a.cohort_id.clone(),
            event.clone(),
            encode(a)?,
            encode(&report)?,
            a.accepted_at
        ],
    )
    .await?;
    for m in &a.request_ids {
        let snapshot = contributions(conn, m).await?;
        let open: Vec<String> = snapshot
            .iter()
            .filter(|c| c.active && c.satisfied_by_attempt.is_none())
            .map(|c| c.id.clone())
            .collect();
        if open.is_empty() {
            return Err(error("supply includes a closed member"));
        }
        conn.execute("INSERT INTO request_attempt_members(attempt_id,request_id,contributions_json) VALUES(?1,?2,?3)",params![a.attempt_id.clone(),m.clone(),encode(&snapshot)?]).await?;
        conn.execute(
            "UPDATE requests SET state='done',current_attempt=?2,report_json=?3,updated_at=?4 WHERE id=?1 AND state='open'",
            params![m.clone(), a.attempt_id.clone(), encode(&report)?, a.accepted_at],
        )
        .await?;
        record_fulfillment(conn, &a.attempt_id, m, &open).await?;
    }
    conn.execute(
        "UPDATE request_cohorts SET state='done',updated_at=?2 WHERE id=?1",
        params![a.cohort_id.clone(), a.accepted_at],
    )
    .await?;
    assign_reported_settlement(conn, a, SettlementOutcome::Done, a.accepted_at).await?;
    changed_many(conn, &a.request_ids, Told::Settled, a.accepted_at).await?;
    get_conn(conn, first)
        .await?
        .ok_or_else(|| error("supplied request missing"))
}
pub async fn accept_inline_settings_request(
    db: &LocalDb,
    acceptance: &RequestAcceptance,
    claim: &str,
) -> DbResult<RequestAttempt> {
    validate_acceptance(acceptance)?;
    refuse_unsettled_key_verification(&acceptance.appearance)?;
    if acceptance.kind != RequestKind::SettingsChange
        || acceptance.chained_from.is_some()
        || !nonblank(claim)
    {
        return Err(error(
            "Only a direct settings acceptance can be claimed inline",
        ));
    }
    let acceptance = acceptance.clone();
    let claim = claim.to_owned();
    db.exclusive(move |conn| {
        let acceptance = acceptance.clone();
        let claim = claim.clone();
        Box::pin(async move { accept_conn_with_claim(conn, &acceptance, Some(&claim)).await })
    })
    .await
}

async fn accept_conn(conn: &TrackedConnection, a: &RequestAcceptance) -> DbResult<RequestAttempt> {
    accept_conn_with_claim(conn, a, None).await
}

async fn accept_conn_with_claim(
    conn: &TrackedConnection,
    a: &RequestAcceptance,
    inline_claim: Option<&str>,
) -> DbResult<RequestAttempt> {
    let first = a
        .request_ids
        .first()
        .ok_or_else(|| error("empty acceptance membership"))?;
    let r = get_conn(conn, first)
        .await?
        .ok_or_else(|| error("request not found"))?;
    let mut expected = a.request_ids.clone();
    expected.sort();
    expected.dedup();
    if expected.len() != a.request_ids.len()
        || r.member_request_ids != expected
        || r.state != RequestState::Open
        || r.cohort_id != a.cohort_id
        || r.revision != a.revision
        || r.kind != a.kind
        || r.target != a.target
        || r.target_identity != a.target_identity
        || r.workspace_id != a.workspace_id
    {
        return Err(error(
            "stale or mismatched acceptance membership, kind, target or revision",
        ));
    }
    let f = r.facts.as_ref().ok_or_else(|| error("facts unavailable"))?;
    if f.version != a.facts_version || f.revision != a.revision {
        return Err(error("stale displayed facts"));
    }
    if let Some(open) = &a.upstream_contribution_open {
        check_authorship(conn, first, &open.authorship).await?;
        check_stacking(conn, first, open.stack.as_ref()).await?;
    }
    if let Some(body) = a
        .upstream_contribution
        .as_ref()
        .and_then(|act| act.body.as_ref())
    {
        check_authorship(conn, first, body).await?;
    }
    let unresolved=text(conn,"SELECT a.id FROM request_attempts a JOIN request_cohorts c ON c.id=a.cohort_id WHERE (a.state IN ('accepted','acting') OR (a.state='failed' AND a.settled=0)) AND c.workspace_id=?1 AND (c.coalescing_key=?2 OR c.id=?3) LIMIT 1",params![a.workspace_id.clone(),r.coalescing_key.clone(),a.cohort_id.clone()]).await?;
    if unresolved.is_some() {
        return Err(error("an earlier accepted consumer is unresolved; reconcile/fence it before another acceptance"));
    }
    let event = authority::append_request_acceptance_conn(conn, a).await?;
    conn.execute("INSERT INTO request_attempts(id,cohort_id,authorization_event_id,acceptance_json,state,updated_at) VALUES(?1,?2,?3,?4,'accepted',?5)",params![a.attempt_id.clone(),a.cohort_id.clone(),event.clone(),encode(a)?,a.accepted_at]).await?;
    for m in &a.request_ids {
        let snapshot = contributions(conn, m).await?;
        if !snapshot
            .iter()
            .any(|c| c.active && c.satisfied_by_attempt.is_none())
        {
            return Err(error("acceptance includes a closed member"));
        }
        conn.execute("INSERT INTO request_attempt_members(attempt_id,request_id,contributions_json) VALUES(?1,?2,?3)",params![a.attempt_id.clone(),m.clone(),encode(&snapshot)?]).await?;
        conn.execute("UPDATE requests SET state='accepted',current_attempt=?2,updated_at=?3 WHERE id=?1 AND state='open'",params![m.clone(),a.attempt_id.clone(),a.accepted_at]).await?;
    }
    conn.execute(
        "UPDATE request_cohorts SET state='accepted',updated_at=?2 WHERE id=?1",
        params![a.cohort_id.clone(), a.accepted_at],
    )
    .await?;
    if let Some(claim) = inline_claim {
        conn.execute(
            "UPDATE request_attempts SET state='acting',claim_id=?2 WHERE id=?1",
            params![a.attempt_id.clone(), claim],
        )
        .await?;
        conn.execute(
            "UPDATE request_cohorts SET state='acting' WHERE id=?1",
            params![a.cohort_id.clone()],
        )
        .await?;
        for member in &a.request_ids {
            conn.execute(
                "UPDATE requests SET state='acting' WHERE id=?1",
                params![member.clone()],
            )
            .await?;
        }
    } else {
        enqueue(
            conn,
            first,
            "dispatch",
            None,
            json!({"attempt_id":a.attempt_id,"authorization_event_id":event}),
            a.accepted_at,
        )
        .await?;
    }
    changed_many(conn, &a.request_ids, Told::Nobody, a.accepted_at).await?;
    attempt_conn(conn, &event)
        .await?
        .ok_or_else(|| error("attempt missing"))
}
#[allow(clippy::too_many_arguments)]
pub async fn decline_request(
    db: &LocalDb,
    request: &str,
    revision: i64,
    expected_facts_version: Option<i64>,
    reason: &str,
    actor: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    now: i64,
) -> DbResult<OperatorRequest> {
    let request_owned = request.to_string();
    let reason_owned = reason.to_string();
    let actor_owned = actor.clone();
    let appearance_owned = appearance.clone();

    if !nonblank(reason) {
        return Err(error("decline requires a nonblank reason"));
    }
    if !is_remote_card_operator(actor, appearance) {
        operator(actor, appearance)?;
    }
    db.exclusive(move |conn| { let request=request_owned.clone(); let reason=reason_owned.clone(); let actor=actor_owned.clone(); let appearance=appearance_owned.clone(); Box::pin(async move {let request=request.as_str(); let reason=reason.as_str(); let actor=&actor; let appearance=&appearance;
        let r=get_conn(conn,request).await?.ok_or_else(||error("request not found"))?;
        if r.state!=RequestState::Open||r.revision!=revision {return Err(error("stale or non-open request"));}
        if expected_facts_version.is_some_and(|v| r.facts.as_ref().map(|f| f.version)!=Some(v)) {return Err(error("request facts changed since they were read"));}
        let report=encode(&json!({"decision":"declined","reason":reason,"operator":actor,"appearance":appearance,"decided_at":now}))?;
        for m in &r.member_request_ids {
            conn.execute("UPDATE requests SET state='declined',report_json=?2,updated_at=?3 WHERE id=?1",params![m.clone(),report.clone(),now]).await?;
        }
        conn.execute("UPDATE request_cohorts SET state='declined',updated_at=?2 WHERE id=?1",params![r.cohort_id,now]).await?;
        for m in &r.member_request_ids {
            let uri = request_uri_conn(conn, m).await?;
            let settlement = RequestSettlement { uri, outcome: SettlementOutcome::Declined, attempt_id: None };
            assign_settlement(conn, m, &settlement, now).await?;
        }
        changed_many(conn,&r.member_request_ids,Told::Settled,now).await?;
        get_conn(conn,request).await?.ok_or_else(||error("request missing"))
    }) }).await
}
pub async fn get_attempt_by_event(db: &LocalDb, event: &str) -> DbResult<Option<RequestAttempt>> {
    let event_owned = event.to_string();

    db.read(move |conn| {
        let event = event_owned.clone();
        Box::pin(async move {
            let event = event.as_str();
            attempt_conn(conn, event).await
        })
    })
    .await
}
async fn checked(
    conn: &TrackedConnection,
    event: &str,
    expected: &RequestAcceptance,
) -> DbResult<RequestAttempt> {
    checked_record(conn, event, expected, true).await
}
async fn checked_record(
    conn: &TrackedConnection,
    event: &str,
    expected: &RequestAcceptance,
    current: bool,
) -> DbResult<RequestAttempt> {
    validate_acceptance(expected)?;
    let a = attempt_conn(conn, event)
        .await?
        .ok_or_else(|| error("no accepted request journal/attempt"))?;
    if a.acceptance != *expected {
        return Err(error("frozen acceptance fields differ from intended act"));
    }
    journal_row_matches(conn, event, expected).await?;
    chained_provenance(conn, expected).await?;
    let root = match &expected.carried_from {
        Some(from) => Some(carried_provenance(conn, expected, from).await?),
        None => None,
    };
    key_proof_provenance(conn, event, expected, root.as_ref()).await?;
    checked_membership(conn, a, expected, current).await
}

async fn key_proof_provenance(
    conn: &TrackedConnection,
    event: &str,
    expected: &RequestAcceptance,
    root: Option<&RequestAcceptance>,
) -> DbResult<()> {
    if !key_verified(&expected.appearance) {
        return Ok(());
    }
    let session = expected
        .appearance
        .evidence()
        .verification
        .session()
        .unwrap_or_default();
    let Some(stored) =
        super::security_key_ceremonies::proof_for_ceremony_conn(conn, session).await?
    else {
        return Err(error(
            "a security-key acceptance has no settled proof for its ceremony",
        ));
    };
    let origin = match (&expected.carried_from, &expected.chained_from, root) {
        (None, None, _) => Some((expected.attempt_id.as_str(), event)),
        (None, Some(parent), _) => Some((
            parent.parent_attempt_id.as_str(),
            parent.parent_authorization_event_id.as_str(),
        )),
        (Some(from), _, Some(root)) => Some(match &root.chained_from {
            Some(parent) => (
                parent.parent_attempt_id.as_str(),
                parent.parent_authorization_event_id.as_str(),
            ),
            None => (
                root.attempt_id.as_str(),
                from.root_authorization_event_id.as_str(),
            ),
        }),
        (Some(_), _, None) => None,
    };
    let attributed = origin.is_some_and(|(attempt, origin_event)| {
        stored.attempt_id == attempt && stored.authorization_event_id == origin_event
    });
    if !key_proof_matches(&expected.appearance, &stored.proof) || !attributed {
        return Err(error(
            "a security-key acceptance has no settled proof for its ceremony",
        ));
    }
    Ok(())
}

async fn journal_row_matches(
    conn: &TrackedConnection,
    event: &str,
    expected: &RequestAcceptance,
) -> DbResult<()> {
    let mut rows=conn.query("SELECT outcome,request_acceptance_json,actor_principal_json,appearance_snapshot_json,workspace_id,grant_id,request_uri,scope_json,reason,principal_json,audience_json,mutation,decided_at FROM authorization_events WHERE id=?1",params![event]).await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| error("acceptance journal missing"))?;
    let envelope: RequestAcceptance = decode(&row.text(1)?)?;
    if row.text(0)? != "request_accepted"
        || envelope != *expected
        || decode::<PrincipalRef>(&row.text(2)?)? != expected.operator
        || decode::<AppearanceSnapshot>(&row.text(3)?)? != expected.appearance
        || row.text(4)? != expected.workspace_id
        || row.opt_text(5)?.is_some()
        || row.text(6)? != format!("cairn://requests/{}", expected.request_ids[0])
        || decode::<cairn_common::authorization::AuthorityScope>(&row.text(7)?)?
            != cairn_common::authorization::AuthorityScope::new(
                cairn_common::authorization::AuthorityPlace::Resource {
                    canonical_uri: format!("cairn://requests/{}", expected.request_ids[0]),
                },
                cairn_common::authorization::AuthorityAction::Run,
            )
        || row.text(8)? != authority::acceptance_reason(expected)
        || decode::<cairn_common::authorization::AuthorityPrincipal>(&row.text(9)?)?
            != authority::acceptance_principal(expected)
        || decode::<cairn_common::authorization::AuthorityAudience>(&row.text(10)?)?
            != cairn_common::authorization::AuthorityAudience::workspace(&expected.workspace_id)
        || row.text(11)? != "update"
        || row.i64(12)? != expected.accepted_at
    {
        return Err(error("acceptance journal provenance mismatch"));
    }
    Ok(())
}

async fn checked_membership(
    conn: &TrackedConnection,
    a: RequestAttempt,
    expected: &RequestAcceptance,
    current: bool,
) -> DbResult<RequestAttempt> {
    let mut ids = vec![];
    let mut rows=conn.query("SELECT m.request_id,r.current_attempt,r.state FROM request_attempt_members m JOIN requests r ON r.id=m.request_id WHERE m.attempt_id=?1 ORDER BY m.request_id",params![a.id.clone()]).await?;
    while let Some(r) = rows.next().await? {
        if current
            && (r.opt_text(1)?.as_deref() != Some(a.id.as_str())
                || !matches!(r.text(2)?.as_str(), "accepted" | "acting" | "failed"))
        {
            return Err(error("attempt no longer owns every member"));
        }
        ids.push(r.text(0)?);
    }
    let mut expected_ids = expected.request_ids.clone();
    expected_ids.sort();
    if ids != expected_ids {
        return Err(error("immutable attempt membership differs"));
    }
    Ok(a)
}
async fn chained_provenance(conn: &TrackedConnection, a: &RequestAcceptance) -> DbResult<()> {
    let Some(from) = &a.chained_from else {
        return Ok(());
    };
    parent_provenance(conn, a, from).await?;
    let chain = request_chain_conn(conn, &from.parent_attempt_id, a.kind).await?;
    if chain.as_ref().is_none_or(|chain| {
        chain.state != ChainState::Accepted
            || chain.child_attempt_id.as_deref() != Some(a.attempt_id.as_str())
            || a.candidate_commit.as_deref() != Some(chain.commit.as_str())
    }) {
        return Err(error(
            "chained acceptance refused: its chain row does not name this child attempt",
        ));
    }
    Ok(())
}

async fn carried_provenance(
    conn: &TrackedConnection,
    a: &RequestAcceptance,
    from: &CarriedFrom,
) -> DbResult<RequestAcceptance> {
    let refuse = |why: &str| error(format!("carried acceptance refused: {why}"));
    let mut rows = conn
        .query(
            "SELECT child_attempt_id,root_event_id FROM request_attempt_carries WHERE parent_attempt_id=?1",
            params![from.parent_attempt_id.clone()],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(refuse("no carry row names its parent"));
    };
    if row.text(0)? != a.attempt_id || row.text(1)? != from.root_authorization_event_id {
        return Err(refuse(
            "its parent's carry row names another attempt or root",
        ));
    }
    drop(rows);
    let parent = attempt_conn(conn, &from.parent_authorization_event_id)
        .await?
        .ok_or_else(|| refuse("the parent attempt is missing"))?;
    let parent_root = parent
        .acceptance
        .carried_from
        .as_ref()
        .map_or(parent.authorization_event_id.as_str(), |carried| {
            carried.root_authorization_event_id.as_str()
        });
    if parent.id != from.parent_attempt_id
        || parent.acceptance.binding.digest != from.parent_binding_digest
        || parent.state != RequestState::Failed
        || parent.outcome != Some(RequestAttemptOutcome::Cancelled)
        || parent_root != from.root_authorization_event_id
    {
        return Err(refuse("its parent is not the superseded attempt it names"));
    }
    let mut rows = conn
        .query(
            "SELECT outcome,reason,request_acceptance_json FROM authorization_events WHERE id=?1",
            params![from.root_authorization_event_id.clone()],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(refuse("the root acceptance's journal event is missing"));
    };
    let reason = row.text(1)?;
    if row.text(0)? != "request_accepted"
        || (reason != authority::REQUEST_ACCEPTANCE_REASON
            && reason != authority::CHAINED_ACCEPTANCE_REASON)
    {
        return Err(refuse(
            "the root journal event is not an operator acceptance",
        ));
    }
    let root: RequestAcceptance = decode(
        &row.opt_text(2)?
            .ok_or_else(|| refuse("the root journal event froze no acceptance"))?,
    )?;
    drop(rows);
    journal_row_matches(conn, &from.root_authorization_event_id, &root)
        .await
        .map_err(|_| {
            refuse("the root acceptance's journal row is not the one its transaction wrote")
        })?;
    if root.carried_from.is_some()
        || root.actor_id != a.actor_id
        || root.kind != a.kind
        || root.target != a.target
        || root.target_identity != a.target_identity
        || root.cohort_id != a.cohort_id
        || root.request_ids != a.request_ids
        || root.operator != a.operator
        || root.appearance != a.appearance
        || root.install_id != a.install_id
        || root.workspace_id != a.workspace_id
        || root.accepted_at != a.accepted_at
    {
        return Err(refuse(
            "it does not continue the root acceptance's act, operator and moment",
        ));
    }
    chained_provenance(conn, &root).await?;
    Ok(root)
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct HeldRunInputs {
    pub request_id: String,
    pub root_attempt_id: String,
    pub project_id: String,
    pub commit: String,
    pub scratch: Option<HeldRunScratch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_issue: Option<(String, i64)>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct HeldRunScratch {
    pub id: String,
    pub head: Option<String>,
    pub sequence: u64,
}

async fn record_run_inputs(
    conn: &TrackedConnection,
    a: &RequestAcceptance,
    inputs: Option<&HeldRunInputs>,
) -> DbResult<()> {
    let Some(inputs) = inputs else { return Ok(()) };
    if let Some((issue, generation)) = &inputs.local_issue {
        if text(
            conn,
            "SELECT id FROM issues WHERE id=?1 AND resolution_generation=?2
               AND status NOT IN ('merged','done','closed')",
            params![issue.clone(), *generation],
        )
        .await?
        .is_none()
        {
            return Err(error(
                "The filing issue resolved before acceptance; nothing ran",
            ));
        }
    }
    let accepted = a
        .fenced_command
        .as_ref()
        .ok_or_else(|| error("held inputs require a fenced command"))?;
    if accepted.act.declaration.is_some()
        || a.request_ids.first() != Some(&inputs.request_id)
        || a.attempt_id != inputs.root_attempt_id
        || accepted.act.project_id != inputs.project_id
        || accepted.act.commit != inputs.commit
        || accepted.scratch_head.as_ref() != inputs.scratch.as_ref().and_then(|s| s.head.as_ref())
    {
        return Err(error("held run inputs do not match the acceptance"));
    }
    let mut rows = conn.query(
        "SELECT id,head_commit,head_seq,manifest_digest FROM node_scratches WHERE owner_uri=?1 AND closed_at IS NULL AND retired_at IS NULL",
        params![cairn_uri::canonical_home(accepted.act.node.split_once("/task/").map_or(accepted.act.node.as_str(), |(node, _)| node))],
    ).await?;
    let matching = match (rows.next().await?, &inputs.scratch) {
        (None, None) => true,
        (Some(row), Some(scratch)) => {
            let git_head = row.opt_text(1)?;
            let sequence = u64::try_from(row.i64(2)?).ok();
            let manifest = row.opt_text(3)?;
            row.text(0)? == scratch.id
                && sequence == Some(scratch.sequence)
                && match scratch.head.as_deref() {
                    None => git_head.is_none() && sequence == Some(0),
                    Some(head) => {
                        git_head.as_deref() == Some(head) || manifest.as_deref() == Some(head)
                    }
                }
        }
        _ => false,
    };
    drop(rows);
    if !matching {
        return Err(error(
            "The filing scratch changed before acceptance; nothing ran",
        ));
    }
    if let Some(scratch) = &inputs.scratch {
        pin_accepted_scratch(conn, &a.attempt_id, &scratch.id).await?;
    }
    conn.execute(
        "UPDATE request_attempts SET held_run_inputs=?2 WHERE id=?1",
        params![a.attempt_id.clone(), encode(inputs)?],
    )
    .await?;
    Ok(())
}

async fn pin_accepted_scratch(
    conn: &TrackedConnection,
    attempt: &str,
    scratch: &str,
) -> DbResult<()> {
    let manifest = conn.execute(
        "INSERT INTO request_scratch_snapshot_blobs(attempt_id,sha256,size_bytes,manifest_digest)
         SELECT ?1,b.sha256,b.size_bytes,s.manifest_digest
         FROM node_scratches s JOIN bucket_blobs b ON b.sha256=s.manifest_blob_sha256
         WHERE s.id=?2 AND s.manifest_digest IS NOT NULL AND b.state='present'",
        params![attempt, scratch],
    ).await?;
    if manifest != 1 {
        return Err(error("the accepted scratch has no verified CAS manifest"));
    }
    conn.execute(
        "INSERT INTO request_scratch_snapshot_blobs(attempt_id,sha256,size_bytes)
         SELECT ?1,r.sha256,b.size_bytes
         FROM node_scratch_blob_refs r
         LEFT JOIN bucket_blobs b ON b.sha256=r.sha256 AND b.state='present'
         WHERE r.scratch_id=?2
           AND NOT EXISTS (SELECT 1 FROM request_scratch_snapshot_blobs p
                           WHERE p.attempt_id=?1 AND p.sha256=r.sha256)",
        params![attempt, scratch],
    )
    .await?;
    Ok(())
}

pub struct AcceptedScratchBlob {
    pub sha256: String,
    pub size: u64,
    pub manifest_digest: Option<String>,
}

pub async fn has_accepted_scratch_snapshot(db: &LocalDb, attempt: &str) -> DbResult<bool> {
    Ok(db
        .query_opt(
            "SELECT 1 FROM request_scratch_snapshot_blobs
             WHERE attempt_id=?1 AND manifest_digest IS NOT NULL",
            params![attempt],
            |_| Ok(()),
        )
        .await?
        .is_some())
}

pub async fn accepted_scratch_blobs(
    db: &LocalDb,
    attempt: &str,
    claim: &str,
) -> DbResult<Option<(HeldRunScratch, Vec<AcceptedScratchBlob>)>> {
    let attempt = attempt.to_owned();
    let claim = claim.to_owned();
    db.exclusive(move |conn| {
        let (attempt, claim) = (attempt.clone(), claim.clone());
        Box::pin(async move {
            let Some(data) = text(
                conn,
                "SELECT COALESCE(a.held_run_inputs,'null') FROM request_attempts a
                 WHERE a.id=?1 AND a.claim_id=?2 AND a.state='acting' AND a.settled=0",
                params![attempt.clone(), claim],
            )
            .await?
            else {
                return Err(error("no live claim holds the accepted scratch"));
            };
            let Some(inputs) = decode::<Option<HeldRunInputs>>(&data)? else {
                return Ok(None);
            };
            if text(
                conn,
                "SELECT r.id FROM requests r JOIN request_attempt_members m ON m.request_id=r.id
                 WHERE r.id=?1 AND r.current_attempt=?2 AND m.attempt_id=?2",
                params![inputs.request_id, attempt.clone()],
            )
            .await?
            .is_none()
            {
                return Err(error(
                    "the accepted scratch is no longer held by this claim",
                ));
            }
            let Some(scratch) = inputs.scratch else {
                return Ok(None);
            };
            let mut rows = conn
                .query(
                    "SELECT p.sha256,p.size_bytes,p.manifest_digest,b.sha256
                 FROM request_scratch_snapshot_blobs p
                 LEFT JOIN bucket_blobs b ON b.sha256=p.sha256
                    AND b.state='present' AND b.size_bytes=p.size_bytes
                 WHERE p.attempt_id=?1",
                    params![attempt],
                )
                .await?;
            let mut blobs = Vec::new();
            while let Some(row) = rows.next().await? {
                if row.opt_text(3)?.is_none() {
                    return Err(error("an accepted scratch blob is no longer available"));
                }
                blobs.push(AcceptedScratchBlob {
                    sha256: row.text(0)?,
                    size: row.i64(1)? as u64,
                    manifest_digest: row.opt_text(2)?,
                });
            }
            Ok((!blobs.is_empty()).then_some((scratch, blobs)))
        })
    })
    .await
}

pub async fn install_legacy_run_inputs(db: &LocalDb, inputs: &HeldRunInputs) -> DbResult<()> {
    let scratch = inputs
        .scratch
        .as_ref()
        .ok_or_else(|| error("legacy scratch identity missing"))?;
    let changed = db
        .execute(
            "UPDATE request_attempts SET held_run_inputs=?2
         WHERE id=?1 AND granted_at IS NULL AND settled=0 AND held_run_inputs IS NULL
           AND state IN ('accepted','acting')
           AND EXISTS (SELECT 1 FROM requests r WHERE r.id=?3 AND r.current_attempt=?1)
           AND EXISTS (SELECT 1 FROM node_scratches s
                       WHERE s.id=?4 AND (s.head_commit=?5 OR s.manifest_digest=?5) AND s.head_seq=?6
                         AND s.closed_at IS NULL)",
            params![
                inputs.root_attempt_id.clone(),
                encode(inputs)?,
                inputs.request_id.clone(),
                scratch.id.clone(),
                scratch.head.clone(),
                scratch.sequence as i64
            ],
        )
        .await?;
    if changed != 1 {
        return Err(error(
            "the legacy approval or its scratch moved before it could be protected",
        ));
    }
    Ok(())
}

pub async fn held_run_inputs(db: &LocalDb, attempt: &str) -> DbResult<Option<HeldRunInputs>> {
    db.query_opt_text(
        "SELECT held_run_inputs FROM request_attempts WHERE id=?1 AND held_run_inputs IS NOT NULL",
        params![attempt.to_owned()],
    )
    .await?
    .map(|data| decode(&data))
    .transpose()
}

pub async fn run_commit_is_held(
    db: &LocalDb,
    request: &str,
    root_attempt: &str,
    commit: &str,
) -> DbResult<bool> {
    Ok(db
        .query_opt_text(
            "SELECT a.id FROM request_attempts a
         WHERE a.settled=0 AND (
           (json_extract(a.held_run_inputs,'$.request_id')=?1
            AND json_extract(a.held_run_inputs,'$.root_attempt_id')=?2
            AND json_extract(a.held_run_inputs,'$.commit')=?3)
           OR (a.held_run_inputs IS NULL AND a.id=?2 AND a.granted_at IS NOT NULL
               AND json_extract(a.acceptance_json,'$.kind')='fenced_command'
               AND json_extract(a.acceptance_json,'$.fenced_command.act.declaration') IS NULL
               AND json_extract(a.acceptance_json,'$.fenced_command.act.commit')=?3
               AND EXISTS (SELECT 1 FROM request_attempt_members m
                           WHERE m.request_id=?1 AND m.attempt_id=a.id))
         ) LIMIT 1",
            params![
                request.to_owned(),
                root_attempt.to_owned(),
                commit.to_owned()
            ],
        )
        .await?
        .is_some())
}

pub async fn close_unheld_node_scratch(db: &LocalDb, scratch_id: &str, at: i64) -> DbResult<bool> {
    let id = scratch_id.to_owned();
    db.exclusive(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE node_scratches SET retired_at=COALESCE(retired_at,?2)
                 WHERE id=?1 AND closed_at IS NULL",
                params![id.clone(), at],
            ).await?;
            let changed = conn.execute(
                "UPDATE node_scratches SET closed_at=?2
                 WHERE id=?1 AND closed_at IS NULL AND NOT EXISTS (
                     SELECT 1 FROM request_attempts a
                     WHERE a.settled=0 AND (
                         json_extract(a.held_run_inputs,'$.scratch.id')=?1 OR (
                             a.held_run_inputs IS NULL AND node_scratches.issue_id IS NOT NULL
                             AND json_extract(a.acceptance_json,'$.kind')='fenced_command'
                             AND json_extract(a.acceptance_json,'$.fenced_command.act.declaration') IS NULL
                             AND (
                                 json_extract(a.acceptance_json,'$.fenced_command.act.node')=node_scratches.owner_uri
                                 OR substr(json_extract(a.acceptance_json,'$.fenced_command.act.node'),
                                           1,length(node_scratches.owner_uri)+6)=node_scratches.owner_uri||'/task/'
                             )
                         )
                     )
                 )",
                params![id, at],
            ).await?;
            Ok(changed == 1)
        })
    }).await
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct RunRequestResolutionEdge {
    pub generation: i64,
    pub resolution: RunRequestResolution,
    pub at: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunRequestResolution {
    Merged,
    Done,
    Closed,
    Deleted,
}

pub async fn active_fenced_command_handles(
    db: &LocalDb,
    issue_uri: &str,
    source_branch: &str,
) -> DbResult<Vec<String>> {
    let prefix = format!("{}/", issue_uri.to_ascii_lowercase());
    db.query_all(
        "SELECT r.id, r.number
         FROM requests r JOIN request_attempts a ON a.id=r.current_attempt
         WHERE r.kind='fenced_command'
           AND r.state IN ('accepted','acting')
           AND a.state IN ('accepted','acting') AND a.settled=0
           AND substr(lower(json_extract(r.target,'$.node')),1,length(?1))=?1
           AND json_extract(r.target,'$.branch')=?2
         ORDER BY r.number, r.id",
        params![prefix, source_branch],
        |row| match row
            .opt_i64(1)?
            .and_then(|number| u64::try_from(number).ok())
            .filter(|number| *number > 0)
        {
            Some(number) => Ok(cairn_uri::build_request_uri(number)),
            None => Ok(format!("cairn://requests/{}", row.text(0)?)),
        },
    )
    .await
}

pub async fn reconcile_run_request_resolution(
    db: &LocalDb,
    issue_uri: &str,
    edges: &[RunRequestResolutionEdge],
    now: i64,
) -> DbResult<Vec<String>> {
    let prefix = format!("{}/", issue_uri.to_ascii_lowercase());
    let edges = edges.to_vec();
    db.exclusive(move |conn| {
        let prefix = prefix.clone();
        let edges = edges.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT r.id, r.filing_issue_generation, r.created_at
                     FROM requests r
                     WHERE r.kind='fenced_command'
                       AND (r.state IN ('open','accepted','acting') OR (
                           r.state='failed' AND EXISTS (
                               SELECT 1 FROM request_attempts a
                               WHERE a.id=r.current_attempt AND a.settled=0
                                 AND a.granted_at IS NOT NULL
                           )
                       ))
                       AND json_extract(r.target,'$.declaration') IS NULL
                       AND substr(lower(json_extract(r.target,'$.node')),1,length(?1))=?1",
                    params![prefix],
                )
                .await?;
            let mut candidates = Vec::new();
            while let Some(row) = rows.next().await? {
                candidates.push((row.text(0)?, row.opt_i64(1)?, row.i64(2)?));
            }
            drop(rows);
            let mut cancelled = Vec::new();
            for (request, generation, filed_at) in candidates {
                let r = get_conn(conn, &request)
                    .await?
                    .ok_or_else(|| error("resolution candidate disappeared"))?;
                if !matches!(
                    r.state,
                    RequestState::Open
                        | RequestState::Accepted
                        | RequestState::Acting
                        | RequestState::Failed
                ) {
                    continue;
                }
                let relevant = |edge: &&RunRequestResolutionEdge| {
                    edge.resolution == RunRequestResolution::Deleted
                        || generation.map_or(edge.at >= filed_at, |g| edge.generation >= g)
                };
                let mut applicable = edges.iter().enumerate().filter(|(_, edge)| relevant(edge));
                let Some((first_index, first)) = applicable.next() else {
                    continue;
                };
                if r.state == RequestState::Open {
                    finish_resolved_run_request(conn, &r, None, first, true, now).await?;
                    continue;
                }
                let a = r
                    .attempts
                    .iter()
                    .find(|a| {
                        r.current_attempt.as_deref() == Some(a.id.as_str()) && a.state == r.state
                    })
                    .ok_or_else(|| error("accepted resolution candidate has no current attempt"))?;
                checked_membership(conn, a.clone(), &a.acceptance, true).await?;
                if a.acceptance.cohort_id != r.cohort_id {
                    return Err(error("resolution candidate changed cohorts"));
                }
                conn.execute(
                    "UPDATE requests SET run_request_filing_resolved=1
                     WHERE cohort_id=?1 AND current_attempt=?2 AND run_request_filing_resolved=0",
                    params![r.cohort_id.clone(), a.id.clone()],
                )
                .await?;
                if attempt_granted_conn(conn, &a.id).await? {
                    continue;
                }
                // WHY: older ledgers could record an approval after resolution, and their
                // timestamps have second precision, so only a strictly earlier edge orders them.
                if generation.is_none() && first.at < a.acceptance.accepted_at {
                    finish_resolved_run_request(conn, &r, Some(a), first, true, now).await?;
                    cancelled.push(a.id.clone());
                    continue;
                }
                if let Some(closed) = std::iter::once(first)
                    .chain(applicable.clone().map(|(_, edge)| edge))
                    .find(|edge| {
                        matches!(
                            edge.resolution,
                            RunRequestResolution::Closed | RunRequestResolution::Deleted
                        )
                    })
                {
                    finish_resolved_run_request(conn, &r, Some(a), closed, false, now).await?;
                    cancelled.push(a.id.clone());
                    continue;
                }
                for (index, edge) in std::iter::once((first_index, first)).chain(applicable) {
                    let index =
                        i64::try_from(index + 1).map_err(|_| error("invalid edge position"))?;
                    let changed = conn
                        .execute(
                            "UPDATE requests SET run_request_retained_edge=?2
                             WHERE id=?1 AND COALESCE(run_request_retained_edge,0)<?2",
                            params![r.id.clone(), index],
                        )
                        .await?;
                    if changed == 0 {
                        continue;
                    }
                    let owners: std::collections::BTreeSet<_> = r
                        .requesters
                        .iter()
                        .filter(|c| c.active && !runless(c))
                        .map(|c| c.owner_uri.as_str())
                        .collect();
                    for owner in owners {
                        enqueue(
                            conn,
                            &r.id,
                            "reference",
                            Some(owner),
                            json!({"phase":"run_retained","request_uri":r.uri,
                                   "attempt_id":a.id,"edge":edge}),
                            now,
                        )
                        .await?;
                    }
                }
            }
            Ok(cancelled)
        })
    })
    .await
}

async fn finish_resolved_run_request(
    conn: &TrackedConnection,
    r: &OperatorRequest,
    attempt: Option<&RequestAttempt>,
    edge: &RunRequestResolutionEdge,
    before_acceptance: bool,
    now: i64,
) -> DbResult<()> {
    let (code, reason) = if edge.resolution == RunRequestResolution::Deleted {
        (
            "filing_issue_deleted",
            "The filing issue was deleted before the command was sent.",
        )
    } else if !before_acceptance {
        (
            "filing_issue_closed",
            "The filing issue closed before the command was sent.",
        )
    } else {
        (
            "filing_issue_resolved_before_acceptance",
            "The filing issue resolved before this request was accepted.",
        )
    };
    let report = encode(&json!({
        "outcome":"failed","error":reason,"phase":"before_dispatch",
        "not_run_reason":code,"resolution_edge":edge,
    }))?;
    if let Some(a) = attempt {
        let n = conn
            .execute(
                "UPDATE request_attempts SET state='failed',settled=1,outcome='failed',
                 report_json=?2,updated_at=?3
             WHERE id=?1 AND state IN ('accepted','acting') AND granted_at IS NULL AND settled=0",
                params![a.id.clone(), report.clone(), now],
            )
            .await?;
        if n != 1 {
            return Err(error("resolution lost the ungranted attempt"));
        }
    }
    for m in &r.member_request_ids {
        let n = conn
            .execute(
                "UPDATE requests SET state='failed',report_json=?2,updated_at=?3,run_request_filing_resolved=1
             WHERE id=?1 AND cohort_id=?4 AND state=?5 AND current_attempt IS ?6",
                params![
                    m.clone(),
                    report.clone(),
                    now,
                    r.cohort_id.clone(),
                    r.state.as_str(),
                    attempt.map(|a| a.id.clone())
                ],
            )
            .await?;
        if n != 1 {
            return Err(error("resolution lost a current request member"));
        }
        let settlement = RequestSettlement {
            uri: request_uri_conn(conn, m).await?,
            outcome: SettlementOutcome::Failed,
            attempt_id: attempt.map(|a| a.id.clone()),
        };
        assign_settlement(conn, m, &settlement, now).await?;
    }
    let n = conn
        .execute(
            "UPDATE request_cohorts SET state='failed',updated_at=?2 WHERE id=?1 AND state=?3",
            params![r.cohort_id.clone(), now, r.state.as_str()],
        )
        .await?;
    if n != 1 {
        return Err(error("resolution lost the request cohort"));
    }
    changed_many(conn, &r.member_request_ids, Told::Settled, now).await
}

pub async fn mark_attempt_granted(
    db: &LocalDb,
    attempt: &str,
    claim: &str,
    now: i64,
) -> DbResult<()> {
    mark_attempt_granted_for_issue(db, attempt, claim, now, None).await
}

pub async fn mark_attempt_granted_for_issue(
    db: &LocalDb,
    attempt: &str,
    claim: &str,
    now: i64,
    local_issue: Option<&str>,
) -> DbResult<()> {
    let (attempt, claim, local_issue) = (
        attempt.to_string(),
        claim.to_string(),
        local_issue.map(str::to_owned),
    );
    db.write(move |conn| {
        let (attempt, claim, local_issue) = (attempt.clone(), claim.clone(), local_issue.clone());
        Box::pin(async move {
            let n = conn
                .execute(
                    "UPDATE request_attempts SET granted_at=?3
                     WHERE id=?1 AND claim_id=?2 AND state='acting' AND settled=0
                       AND granted_at IS NULL
                       AND (?4 IS NULL OR EXISTS (
                           SELECT 1 FROM issues i WHERE i.id=?4 AND i.status <> 'closed'
                       ))
                       AND EXISTS (
                           SELECT 1 FROM request_cohorts c
                           WHERE c.id=request_attempts.cohort_id AND c.state='acting'
                       )
                       AND EXISTS (
                           SELECT 1 FROM request_attempt_members m WHERE m.attempt_id=?1
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM request_attempt_members m
                           JOIN requests r ON r.id=m.request_id
                           WHERE m.attempt_id=?1 AND (
                               r.current_attempt IS NOT ?1 OR r.state<>'acting'
                               OR r.cohort_id<>request_attempts.cohort_id
                           )
                       )",
                    params![attempt, claim, now, local_issue],
                )
                .await?;
            if n != 1 {
                return Err(error(
                    "the filing issue closed, or the attempt no longer owns the acting request under this claim, or was already sent",
                ));
            }
            Ok(())
        })
    })
    .await
}

pub async fn clear_attempt_granted(
    db: &LocalDb,
    attempt: &str,
    claim: &str,
    granted_at: i64,
) -> DbResult<()> {
    let (attempt, claim) = (attempt.to_string(), claim.to_string());
    db.write(move |conn| {
        let (attempt, claim) = (attempt.clone(), claim.clone());
        Box::pin(async move {
            conn.execute(
                "UPDATE request_attempts SET granted_at=NULL WHERE id=?1 AND claim_id=?2 AND granted_at=?3",
                params![attempt, claim, granted_at],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

pub async fn observe_fenced_recovery(
    db: &LocalDb,
    attempt: &str,
    claim: &str,
    deadline: i64,
    live_until_ms: Option<i64>,
) -> DbResult<Option<i64>> {
    let (attempt, claim) = (attempt.to_string(), claim.to_string());
    db.write(move |conn| {
        let (attempt, claim) = (attempt.clone(), claim.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "UPDATE request_attempts
                     SET recovery_deadline=COALESCE(recovery_deadline,CASE WHEN ?4 IS NULL THEN ?3 END),
                         recovery_live_until_ms=?4
                     WHERE id=?1 AND claim_id=?2 AND state IN ('acting','failed')
                       AND settled=0 AND granted_at IS NOT NULL
                       AND json_extract(acceptance_json,'$.kind')='fenced_command'
                       AND (recovery_deadline IS NOT NULL OR ?4 IS NULL)
                     RETURNING recovery_deadline",
                    params![attempt, claim, deadline, live_until_ms],
                )
                .await?;
            let deadline = match rows.next().await? {
                Some(row) => Some(row.get::<i64>(0)?),
                None => None,
            };
            while rows.next().await?.is_some() {}
            Ok(deadline)
        })
    })
    .await
}

pub async fn attempt_granted(db: &LocalDb, attempt: &str) -> DbResult<bool> {
    let attempt = attempt.to_string();
    db.read(move |conn| {
        let attempt = attempt.clone();
        Box::pin(async move { attempt_granted_conn(conn, &attempt).await })
    })
    .await
}

async fn attempt_granted_conn(conn: &TrackedConnection, attempt: &str) -> DbResult<bool> {
    Ok(text(
        conn,
        "SELECT id FROM request_attempts WHERE id=?1 AND granted_at IS NOT NULL",
        params![attempt],
    )
    .await?
    .is_some())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsettledFencedAct {
    pub attempt_id: String,
    pub request_uri: String,
    pub granted_at: Option<i64>,
    pub timeout_ms: i64,
}

pub async fn unsettled_operator_acts_on(
    db: &LocalDb,
    executor_id: &str,
) -> DbResult<Vec<UnsettledFencedAct>> {
    let executor_id = executor_id.to_string();
    db.read(move |conn| {
        let executor_id = executor_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT a.id, r.number, a.granted_at, COALESCE(json_extract(a.acceptance_json,'$.fenced_command.act.timeout_ms'),0) FROM request_attempts a LEFT JOIN requests r ON r.id=json_extract(a.acceptance_json,'$.request_ids[0]') WHERE a.state IN ('accepted','acting') AND a.settled=0 AND json_extract(a.acceptance_json,'$.kind')='fenced_command' AND json_extract(a.acceptance_json,'$.fenced_command.act.executor_id')=?1 ORDER BY a.id",
                    params![executor_id],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(UnsettledFencedAct {
                    attempt_id: row.text(0)?,
                    request_uri: cairn_uri::build_request_uri(
                        row.opt_i64(1)?
                            .and_then(|number| u64::try_from(number).ok())
                            .unwrap_or_default(),
                    ),
                    granted_at: row.opt_i64(2)?,
                    timeout_ms: row.i64(3)?,
                });
            }
            Ok(out)
        })
    })
    .await
}

pub async fn attempt_granted_at(db: &LocalDb, attempt: &str) -> DbResult<Option<i64>> {
    let attempt = attempt.to_string();
    db.read(move |conn| {
        let attempt = attempt.clone();
        Box::pin(async move {
            Ok(text(
                conn,
                "SELECT CAST(granted_at AS TEXT) FROM request_attempts WHERE id=?1 AND granted_at IS NOT NULL",
                params![attempt],
            )
            .await?
            .and_then(|at| at.parse().ok()))
        })
    })
    .await
}

pub async fn carry_candidates(db: &LocalDb, before: i64) -> DbResult<Vec<RequestAttempt>> {
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    format!("SELECT {ATTEMPT_COLUMNS} FROM request_attempts a WHERE a.state IN ('accepted','acting') AND a.settled=0 AND a.granted_at IS NULL AND json_extract(a.acceptance_json,'$.kind')='fenced_command' AND COALESCE(json_extract(a.acceptance_json,'$.carried_from.carried_at'),json_extract(a.acceptance_json,'$.accepted_at'))<?1 ORDER BY a.updated_at,a.id"),
                    params![before],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(attempt_row(&row)?);
            }
            Ok(out)
        })
    })
    .await
}

pub async fn carry_attempt(
    db: &LocalDb,
    claim: Option<&str>,
    child: &RequestAcceptance,
    now: i64,
) -> DbResult<RequestAttempt> {
    validate_acceptance(child)?;
    let from = child
        .carried_from
        .clone()
        .ok_or_else(|| error("a carried acceptance names its parent"))?;
    if child.chained_from.is_some() {
        return Err(error(
            "a carried acceptance's authority is its root, never a chain",
        ));
    }
    let (claim, child) = (claim.map(str::to_string), child.clone());
    db.exclusive(move |conn| {
        let (claim, child, from) = (claim.clone(), child.clone(), from.clone());
        Box::pin(async move {
            let parent = checked(conn, &from.parent_authorization_event_id, &{
                attempt_conn(conn, &from.parent_authorization_event_id)
                    .await?
                    .ok_or_else(|| error("the carried parent is missing"))?
                    .acceptance
            })
            .await?;
            let granted = text(
                conn,
                "SELECT id FROM request_attempts WHERE id=?1 AND granted_at IS NOT NULL",
                params![parent.id.clone()],
            )
            .await?;
            let expected_state = match claim.as_deref() {
                None => RequestState::Accepted,
                Some(_) => RequestState::Acting,
            };
            if parent.id != from.parent_attempt_id
                || parent.state != expected_state
                || parent.claim_id != claim
                || granted.is_some()
            {
                return Err(error(
                    "only an unsettled attempt no machine was sent can be carried",
                ));
            }
            let root = parent
                .acceptance
                .carried_from
                .as_ref()
                .map_or(parent.authorization_event_id.clone(), |carried| {
                    carried.root_authorization_event_id.clone()
                });
            let p = &parent.acceptance;
            if p.binding.digest != from.parent_binding_digest
                || root != from.root_authorization_event_id
                || p.install_id != child.install_id
                || p.workspace_id != child.workspace_id
                || p.cohort_id != child.cohort_id
                || p.request_ids != child.request_ids
                || p.actor_id != child.actor_id
                || p.kind != child.kind
                || p.target != child.target
                || p.target_identity != child.target_identity
                || p.operator != child.operator
                || p.appearance != child.appearance
                || p.accepted_at != child.accepted_at
            {
                return Err(error(
                    "a carry continues its parent's act, members, operator and moment",
                ));
            }
            let report = json!({
                "phase": "carry",
                "reason": "runner_restart",
                "carriedTo": child.attempt_id,
            });
            let n = conn
                .execute(
                    "UPDATE request_attempts SET state='failed',outcome='cancelled',settled=1,report_json=?2,updated_at=?3 WHERE id=?1 AND state IN ('accepted','acting') AND settled=0 AND granted_at IS NULL",
                    params![parent.id.clone(), encode(&report)?, now],
                )
                .await?;
            if n != 1 {
                return Err(error("the carried parent lost its compare-and-swap"));
            }
            let event = authority::append_request_acceptance_conn(conn, &child).await?;
            conn.execute(
                "INSERT INTO request_attempts(id,cohort_id,authorization_event_id,acceptance_json,state,updated_at) VALUES(?1,?2,?3,?4,'accepted',?5)",
                params![child.attempt_id.clone(), child.cohort_id.clone(), event.clone(), encode(&child)?, now],
            )
            .await?;
            conn.execute(
                "UPDATE request_attempts SET held_run_inputs = (
                     SELECT held_run_inputs FROM request_attempts WHERE id=?1
                 ) WHERE id=?2",
                params![parent.id.clone(), child.attempt_id.clone()],
            ).await?;
            conn.execute(
                "UPDATE request_scratch_snapshot_blobs SET attempt_id=?2 WHERE attempt_id=?1",
                params![parent.id.clone(), child.attempt_id.clone()],
            ).await?;
            conn.execute(
                "INSERT INTO request_attempt_carries(parent_attempt_id,child_attempt_id,root_event_id,created_at) VALUES(?1,?2,?3,?4)",
                params![parent.id.clone(), child.attempt_id.clone(), root, now],
            )
            .await?;
            for m in &child.request_ids {
                let snapshot = contributions(conn, m).await?;
                conn.execute("INSERT INTO request_attempt_members(attempt_id,request_id,contributions_json) VALUES(?1,?2,?3)",params![child.attempt_id.clone(),m.clone(),encode(&snapshot)?]).await?;
                conn.execute("UPDATE requests SET state='accepted',current_attempt=?2,updated_at=?3 WHERE id=?1",params![m.clone(),child.attempt_id.clone(),now]).await?;
            }
            conn.execute(
                "UPDATE request_cohorts SET state='accepted',updated_at=?2 WHERE id=?1",
                params![child.cohort_id.clone(), now],
            )
            .await?;
            enqueue(
                conn,
                &child.request_ids[0],
                "dispatch",
                None,
                json!({"attempt_id":child.attempt_id,"authorization_event_id":event}),
                now,
            )
            .await?;
            changed_many(conn, &child.request_ids, Told::Nobody, now).await?;
            attempt_conn(conn, &event)
                .await?
                .ok_or_else(|| error("carried attempt missing"))
        })
    })
    .await
}

pub async fn claim_request(
    db: &LocalDb,
    event: &str,
    expected: &RequestAcceptance,
    claim: &str,
    now: i64,
) -> DbResult<RequestAttempt> {
    let event_owned = event.to_string();
    let expected_owned = expected.clone();
    let claim_owned = claim.to_string();

    if !nonblank(claim) {
        return Err(error("empty claim id"));
    }
    db.exclusive(move |conn| { let event=event_owned.clone(); let expected=expected_owned.clone(); let claim=claim_owned.clone(); Box::pin(async move {let event=event.as_str(); let expected=&expected; let claim=claim.as_str();
        let a=checked(conn,event,expected).await?;
        if a.state!=RequestState::Accepted||a.claim_id.is_some() {return Err(error("acceptance already claimed or spent"));}
        let n=conn.execute("UPDATE request_attempts SET state='acting',claim_id=?2,updated_at=?3 WHERE id=?1 AND state='accepted' AND claim_id IS NULL",params![a.id.clone(),claim,now]).await?;
        if n!=1 {return Err(error("claim lost compare-and-swap"));}
        conn.execute("UPDATE request_cohorts SET state='acting',updated_at=?2 WHERE id=?1",params![a.acceptance.cohort_id.clone(),now]).await?;
        for m in &a.acceptance.request_ids {
            conn.execute("UPDATE requests SET state='acting',updated_at=?2 WHERE id=?1",params![m.clone(),now]).await?;
        }
        changed_many(conn,&a.acceptance.request_ids,Told::Nobody,now).await?;
        attempt_conn(conn,event).await?.ok_or_else(||error("missing attempt"))
    }) }).await
}
pub async fn recheck_request(
    db: &LocalDb,
    event: &str,
    expected: &RequestAcceptance,
    claim: &str,
) -> DbResult<RequestAttempt> {
    let event_owned = event.to_string();
    let expected_owned = expected.clone();
    let claim_owned = claim.to_string();

    db.read(move |conn| {
        let event = event_owned.clone();
        let expected = expected_owned.clone();
        let claim = claim_owned.clone();
        Box::pin(async move {
            let event = event.as_str();
            let expected = &expected;
            let claim = claim.as_str();
            let a = checked(conn, event, expected).await?;
            if a.state != RequestState::Acting || a.claim_id.as_deref() != Some(claim) {
                return Err(error("stale or wrong consumer claim"));
            }
            Ok(a)
        })
    })
    .await
}
async fn reopen(conn: &TrackedConnection, a: &RequestAttempt, now: i64) -> DbResult<()> {
    let first = get_conn(conn, &a.acceptance.request_ids[0])
        .await?
        .ok_or_else(|| error("missing request"))?;
    conn.execute(
        "UPDATE request_cohorts SET state='failed',updated_at=?2 WHERE id=?1",
        params![a.acceptance.cohort_id.clone(), now],
    )
    .await?;
    if text(conn,
        "SELECT id FROM requests WHERE current_attempt=?1 AND run_request_filing_resolved=1 LIMIT 1",
        params![a.id.clone()],
    ).await?.is_some() {
        conn.execute(
            "UPDATE requests SET state='failed',updated_at=?2 WHERE current_attempt=?1",
            params![a.id.clone(), now],
        ).await?;
        return Ok(());
    }
    let successor=text(conn,"SELECT id FROM request_cohorts WHERE workspace_id=?1 AND coalescing_key=?2 AND state='open'",params![first.workspace_id.clone(),first.coalescing_key.clone()]).await?;
    let cohort = if let Some(s) = successor {
        s
    } else {
        let s = id();
        conn.execute("INSERT INTO request_cohorts(id,workspace_id,coalescing_key,kind,state,created_at,updated_at) VALUES(?1,?2,?3,?4,'open',?5,?5)",params![s.clone(),first.workspace_id,first.coalescing_key,first.kind.as_str(),now]).await?;
        s
    };
    for m in &a.acceptance.request_ids {
        conn.execute(
            "INSERT INTO request_cohort_members(cohort_id,request_id) VALUES(?1,?2)",
            params![cohort.clone(), m.clone()],
        )
        .await?;
        conn.execute(
            "UPDATE requests SET cohort_id=?2,state='open',updated_at=?3 WHERE id=?1",
            params![m.clone(), cohort.clone(), now],
        )
        .await?;
    }
    recompute(conn, &cohort, now).await
}
#[allow(clippy::too_many_arguments)]
pub async fn report_request(
    db: &LocalDb,
    attempt: &str,
    claim: &str,
    receipt: &str,
    outcome: RequestAttemptOutcome,
    report: Value,
    settled: bool,
    now: i64,
) -> DbResult<RequestAttempt> {
    let attempt_owned = attempt.to_string();
    let claim_owned = claim.to_string();
    let receipt_owned = receipt.to_string();

    if !nonblank(receipt) {
        return Err(error("consumer report requires stable receipt id"));
    }
    db.exclusive(move |conn| {
        let outcome = outcome.clone();
        let report = report.clone();
        let attempt = attempt_owned.clone();
        let claim = claim_owned.clone();
        let receipt = receipt_owned.clone();
        Box::pin(async move {
            report_request_conn(
                conn, &attempt, &claim, &receipt, outcome, report, settled, now,
            )
            .await
        })
    })
    .await
}
#[allow(clippy::too_many_arguments)]
pub async fn report_request_conn(
    conn: &TrackedConnection,
    attempt: &str,
    claim: &str,
    receipt: &str,
    outcome: RequestAttemptOutcome,
    report: Value,
    settled: bool,
    now: i64,
) -> DbResult<RequestAttempt> {
    if !nonblank(receipt) {
        return Err(error("consumer report requires stable receipt id"));
    }
    let wire = encode(&json!({"outcome":outcome,"report":report,"settled":settled}))?;
    let event = text(
        conn,
        "SELECT authorization_event_id FROM request_attempts WHERE id=?1",
        params![attempt],
    )
    .await?
    .ok_or_else(|| error("unknown attempt"))?;
    let a = attempt_conn(conn, &event)
        .await?
        .ok_or_else(|| error("missing attempt"))?;
    let mut rows = conn
        .query(
            "SELECT attempt_id,claim_id,report_json FROM request_report_receipts WHERE id=?1",
            params![receipt],
        )
        .await?;
    if let Some(r) = rows.next().await? {
        if r.text(0)? != attempt || r.text(1)? != claim {
            return Err(error("conflicting consumer receipt attribution"));
        }
        let prior = r.text(2)?;
        let stored: Value = decode(&prior)?;
        // WHY: Executor startup was durably fenced before withdrawal. The later cell result
        // releases custody but does not replace the already-settled withdrawal.
        if stored
            .pointer("/report/not_run_reason")
            .and_then(Value::as_str)
            != Some("withdrawn_by_filer")
        {
            frozen_receipt_matches(&prior, &outcome, &report, settled)?;
        }
        return Ok(a);
    }
    drop(rows);
    let a = checked(conn, &event, &a.acceptance).await?;
    if !matches!(a.state, RequestState::Acting | RequestState::Failed)
        || a.claim_id.as_deref() != Some(claim)
    {
        return Err(error("report is not from the unresolved consumer claim"));
    }
    if a.state == RequestState::Failed && outcome == RequestAttemptOutcome::Done {
        return Err(error("a failed attempt is terminal and cannot be upgraded to success; settle it and obtain a new acceptance"));
    }
    if outcome == RequestAttemptOutcome::Done && !settled {
        return Err(error("success requires settled decisive consumer evidence"));
    }
    conn.execute("INSERT INTO request_report_receipts(id,attempt_id,claim_id,report_json,created_at) VALUES(?1,?2,?3,?4,?5)",params![receipt,attempt,claim,wire,now]).await?;
    let state = if outcome == RequestAttemptOutcome::Done {
        "done"
    } else {
        "failed"
    };
    conn.execute("UPDATE request_attempts SET state=?2,outcome=?3,report_json=?4,updated_at=?5,settled=?6 WHERE id=?1",params![attempt,state,encode(&outcome)?.trim_matches('"').to_string(),encode(&report)?,now,i64::from(settled)]).await?;
    for m in &a.acceptance.request_ids {
        conn.execute(
            "UPDATE requests SET state=?2,report_json=?3,updated_at=?4 WHERE id=?1",
            params![m.clone(), state, encode(&report)?, now],
        )
        .await?;
        if outcome == RequestAttemptOutcome::Done {
            let mut rows=conn.query("SELECT id FROM request_requesters WHERE request_id=?1 AND active=1 AND satisfied_by_attempt IS NULL ORDER BY id",params![m.clone()]).await?;
            let mut open = vec![];
            while let Some(r) = rows.next().await? {
                open.push(r.text(0)?);
            }
            drop(rows);
            record_fulfillment(conn, attempt, m, &open).await?;
        }
    }
    let waits_on_the_agent = settled
        && outcome == RequestAttemptOutcome::Failed
        && a.acceptance.kind == RequestKind::FencedCommand
        && report
            .get("evidence")
            .and_then(|evidence| {
                serde_json::from_value::<cairn_common::requests::FencedCommandReport>(
                    evidence.clone(),
                )
                .ok()
            })
            .is_some_and(|evidence| {
                !evidence.ran
                    && evidence
                        .not_run_reason
                        .is_some_and(|reason| reason.waits_on_the_agent())
            });
    if settled && outcome != RequestAttemptOutcome::Done && !waits_on_the_agent {
        reopen(conn, &a, now).await?;
    } else {
        conn.execute(
            "UPDATE request_cohorts SET state=?2,updated_at=?3 WHERE id=?1",
            params![a.acceptance.cohort_id.clone(), state, now],
        )
        .await?;
    }
    if outcome == RequestAttemptOutcome::Done {
        record_chain(conn, &a, &report, now).await?;
    }
    if settled {
        wake_pending_chains(conn, a.acceptance.kind, now).await?;
    }
    let told = if a.outcome.is_some() {
        Told::Nobody
    } else {
        assign_reported_settlement(
            conn,
            &a.acceptance,
            SettlementOutcome::reported(&outcome),
            now,
        )
        .await?;
        Told::Settled
    };
    changed_many(conn, &a.acceptance.request_ids, told, now).await?;
    if waits_on_the_agent {
        // WHY: Settlement delivery selects active contributors, so retire them after queuing it.
        for member in &a.acceptance.request_ids {
            conn.execute(
                "UPDATE request_requesters SET active=0,filing_key=id WHERE request_id=?1 AND active=1",
                params![member.clone()],
            ).await?;
        }
    }
    attempt_conn(conn, &event)
        .await?
        .ok_or_else(|| error("missing attempt"))
}
pub async fn enqueue_thread_birth_conn(
    conn: &TrackedConnection,
    request: &str,
    payload: Value,
    now: i64,
) -> DbResult<()> {
    enqueue(conn, request, "thread_birth", None, payload, now).await
}
async fn record_fulfillment(
    conn: &TrackedConnection,
    attempt: &str,
    request: &str,
    contributions: &[String],
) -> DbResult<()> {
    for c in contributions {
        conn.execute(
            "UPDATE request_requesters SET satisfied_by_attempt=?3 WHERE id=?1 AND request_id=?2",
            params![c.clone(), request, attempt],
        )
        .await?;
    }
    conn.execute(
        "UPDATE requests SET fulfilled_by_attempt=?2 WHERE id=?1",
        params![request, attempt],
    )
    .await?;
    Ok(())
}
pub async fn request_gate_state(db: &LocalDb, request: &str) -> DbResult<Option<RequestGateState>> {
    let request_owned = request.to_string();

    db.read(move |conn| { let request=request_owned.clone(); Box::pin(async move {let request=request.as_str();
        let mut rows=conn.query("SELECT state,EXISTS(SELECT 1 FROM request_attempt_members WHERE request_id=requests.id) FROM requests WHERE id=?1",params![request]).await?;
        rows.next().await?.map(|r|Ok(RequestGateState {state:word(&r.text(0)?)?,accepted:r.i64(1)?!=0})).transpose()
    }) }).await
}
pub async fn hand_back_to_wake(
    db: &LocalDb,
    request: &str,
    contribution_id: Option<&str>,
    legacy_home: Option<&str>,
    baseline: &[String],
    now: i64,
) -> DbResult<bool> {
    let contribution_id = contribution_id.map(str::to_owned);
    let (request, legacy_home, baseline) = (
        request.to_string(),
        legacy_home.map(str::to_owned),
        baseline.to_vec(),
    );
    db.exclusive(move |conn| {
        let (request, legacy_home, baseline) =
            (request.clone(), legacy_home.clone(), baseline.clone());
        let contribution_id = contribution_id.clone();
        Box::pin(async move {
            hand_back_to_wake_conn(
                conn,
                &request,
                contribution_id.as_deref(),
                legacy_home.as_deref(),
                &baseline,
                now,
            )
            .await
        })
    })
    .await
}
pub async fn hand_back_to_wake_conn(
    conn: &TrackedConnection,
    request: &str,
    contribution_id: Option<&str>,
    legacy_home: Option<&str>,
    baseline: &[String],
    now: i64,
) -> DbResult<bool> {
    let Some(r) = get_conn(conn, request).await? else {
        return Ok(false);
    };
    let mut handed_back = false;
    let mut settled = Vec::new();
    for contribution in r.requesters.iter().filter(|c| {
        c.request_id == request
            && c.answered_by_call
            && contribution_id.map_or_else(
                || legacy_home == Some(c.wake_destination.as_str()),
                |id| c.id == id,
            )
    }) {
        conn.execute(
            "UPDATE request_requesters SET answered_by_call=0 WHERE id=?1",
            params![contribution.id.clone()],
        )
        .await?;
        handed_back = true;
        // WHY: a withdrawal that committed while the call owned delivery left no passive
        // notice, so handback must write it in the same transaction.
        if contribution.withdrawal.is_some() {
            enqueue_withdrawal_notice(conn, &r, contribution, now).await?;
        } else {
            settled.push(contribution.id.clone());
        }
    }
    if !settled.is_empty() && outcome_reached(&r, baseline) {
        changed(
            conn,
            request,
            Told::HandedBack {
                contributions: &settled,
            },
            now,
        )
        .await?;
    }
    Ok(handed_back)
}
pub async fn pending_outbox(db: &LocalDb, limit: i64) -> DbResult<Vec<RequestOutbox>> {
    db.query_all("SELECT id,request_id,kind,destination,payload_json,created_at FROM request_outbox WHERE delivered_at IS NULL ORDER BY COALESCE(last_attempt_at,0),created_at,id LIMIT ?1".to_string(),(limit.clamp(1,200),),|r|Ok(RequestOutbox {id:r.text(0)?,request_id:r.text(1)?,kind:r.text(2)?,destination:r.opt_text(3)?.map(|home|cairn_uri::canonical_home(&home)),payload:decode(&r.text(4)?)?,created_at:r.i64(5)?})).await
}
pub async fn acknowledge_outbox(db: &LocalDb, item: &str, now: i64) -> DbResult<()> {
    let item_owned = item.to_string();

    db.write(move |conn| { let item=item_owned.clone(); Box::pin(async move {let item=item.as_str();
        conn.execute("UPDATE request_outbox SET delivered_at=?2,last_error=NULL WHERE id=?1 AND delivered_at IS NULL",params![item,now]).await?;Ok(())
    }) }).await
}
pub async fn record_outbox_failure(
    db: &LocalDb,
    item: &str,
    message: &str,
    now: i64,
) -> DbResult<()> {
    let item_owned = item.to_string();
    let message_owned = message.to_string();

    db.write(move |conn| { let item=item_owned.clone(); let message=message_owned.clone(); Box::pin(async move {let item=item.as_str(); let message=message.as_str();
        conn.execute("UPDATE request_outbox SET last_attempt_at=?2,last_error=?3 WHERE id=?1 AND delivered_at IS NULL",params![item,now,message]).await?;Ok(())
    }) }).await
}
pub async fn prune(db: &LocalDb, now: i64) -> DbResult<()> {
    db.write(|conn|Box::pin(async move {
        let mut rows=conn.query("SELECT f.rowid FROM request_facts f WHERE NOT EXISTS(SELECT 1 FROM request_attempts a WHERE a.cohort_id=f.cohort_id AND json_extract(a.acceptance_json,'$.facts_version')=f.version) AND (SELECT COUNT(*) FROM request_facts newer WHERE newer.cohort_id=f.cohort_id AND newer.version>f.version)>=8 LIMIT 200",()).await?;
        let mut ids=vec![];while let Some(r)=rows.next().await? {ids.push(r.i64(0)?);}drop(rows);
        for id in ids {conn.execute("DELETE FROM request_facts WHERE rowid=?1",(id,)).await?;}
        let mut rows=conn.query("SELECT id FROM request_outbox WHERE delivered_at IS NOT NULL AND delivered_at<?1 LIMIT 200",params![now-7*24*60*60]).await?;
        let mut ids=vec![];while let Some(r)=rows.next().await? {ids.push(r.text(0)?);}drop(rows);
        for id in ids {conn.execute("DELETE FROM request_outbox WHERE id=?1",(id,)).await?;}
        Ok(())
    })).await
}

pub async fn fail_unclaimed_request(
    db: &LocalDb,
    event: &str,
    expected: &RequestAcceptance,
    receipt: &str,
    report: Value,
    now: i64,
) -> DbResult<RequestAttempt> {
    let event_owned = event.to_string();
    let expected_owned = expected.clone();
    let receipt_owned = receipt.to_string();

    db.exclusive(move |conn| {
        let report = report.clone();
        let event = event_owned.clone();
        let expected = expected_owned.clone();
        let receipt = receipt_owned.clone();
        Box::pin(async move {
            fail_unclaimed_request_conn(conn, &event, &expected, &receipt, report, now).await
        })
    })
    .await
}

async fn fail_unclaimed_request_conn(
    conn: &TrackedConnection,
    event: &str,
    expected: &RequestAcceptance,
    receipt: &str,
    report: Value,
    now: i64,
) -> DbResult<RequestAttempt> {
    if !nonblank(receipt) {
        return Err(error("pre-dispatch refusal requires stable receipt id"));
    }
    let wire = encode(&report)?;
    let existing = attempt_conn(conn, event)
        .await?
        .ok_or_else(|| error("acceptance missing"))?;
    let mut rows = conn
        .query(
            "SELECT attempt_id,claim_id,report_json FROM request_report_receipts WHERE id=?1",
            params![receipt],
        )
        .await?;
    if let Some(r) = rows.next().await? {
        if r.text(0)? != expected.attempt_id
            || !r.text(1)?.is_empty()
            || r.text(2)? != wire
            || existing.acceptance != *expected
        {
            return Err(error("conflicting pre-dispatch receipt"));
        }
        return Ok(existing);
    }
    drop(rows);
    let a = checked(conn, event, expected).await?;
    if a.state != RequestState::Accepted || a.claim_id.is_some() {
        return Err(error("claimed acceptance cannot use pre-dispatch refusal"));
    }
    conn.execute("INSERT INTO request_report_receipts(id,attempt_id,claim_id,report_json,created_at) VALUES(?1,?2,'',?3,?4)",params![receipt,a.id.clone(),wire,now]).await?;
    conn.execute("UPDATE request_attempts SET state='failed',settled=1,outcome='failed',report_json=?2,updated_at=?3 WHERE id=?1 AND state='accepted' AND claim_id IS NULL",params![a.id.clone(),encode(&report)?,now]).await?;
    for m in &a.acceptance.request_ids {
        conn.execute(
            "UPDATE requests SET report_json=?2,updated_at=?3 WHERE id=?1",
            params![m.clone(), encode(&report)?, now],
        )
        .await?;
    }
    reopen(conn, &a, now).await?;
    wake_pending_chains(conn, a.acceptance.kind, now).await?;
    assign_reported_settlement(conn, &a.acceptance, SettlementOutcome::Failed, now).await?;
    changed_many(conn, &a.acceptance.request_ids, Told::Settled, now).await?;
    attempt_conn(conn, event)
        .await?
        .ok_or_else(|| error("attempt missing"))
}

pub async fn unresolved_claims(db: &LocalDb, kind: RequestKind) -> DbResult<Vec<RequestAttempt>> {
    let kind = kind.as_str().to_string();
    db.read(move |conn| {
        let kind = kind.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    format!("SELECT {ATTEMPT_COLUMNS} FROM request_attempts a WHERE (a.state='acting' OR (a.state='failed' AND a.settled=0)) AND a.claim_id IS NOT NULL AND json_extract(a.acceptance_json,'$.kind')=?1 ORDER BY a.updated_at,a.id"),
                    params![kind.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(attempt_row(&row)?);
            }
            Ok(out)
        })
    })
    .await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchDisposition {
    Dispatch,
    Complete,
    Unresolved,
}
pub async fn dispatch_disposition(db: &LocalDb, event: &str) -> DbResult<DispatchDisposition> {
    let event_owned = event.to_string();

    db.read(move |conn| {
        let event = event_owned.clone();
        Box::pin(async move {
            let event = event.as_str();
            let a = attempt_conn(conn, event)
                .await?
                .ok_or_else(|| error("unknown dispatch acceptance"))?;
            let a = checked_record(conn, event, &a.acceptance, false).await?;
            let settled = text(
                conn,
                "SELECT CAST(settled AS TEXT) FROM request_attempts WHERE id=?1",
                params![a.id.clone()],
            )
            .await?
            .as_deref()
                == Some("1");
            match a.state {
                RequestState::Accepted if a.claim_id.is_none() => Ok(DispatchDisposition::Dispatch),
                RequestState::Done if settled && a.outcome == Some(RequestAttemptOutcome::Done) => {
                    Ok(DispatchDisposition::Complete)
                }
                RequestState::Failed if settled => Ok(DispatchDisposition::Complete),
                RequestState::Acting | RequestState::Failed => Ok(DispatchDisposition::Unresolved),
                _ => Err(error("inconsistent dispatch attempt state")),
            }
        })
    })
    .await
}

pub async fn get_attempt(db: &LocalDb, attempt: &str) -> DbResult<Option<RequestAttempt>> {
    let attempt = attempt.to_string();
    db.read(move |conn| {
        let attempt = attempt.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    format!("SELECT {ATTEMPT_COLUMNS} FROM request_attempts a WHERE a.id=?1"),
                    params![attempt],
                )
                .await?;
            rows.next().await?.as_ref().map(attempt_row).transpose()
        })
    })
    .await
}

pub async fn kind_has_unresolved_attempt(db: &LocalDb, kind: RequestKind) -> DbResult<bool> {
    let kind = kind.as_str().to_string();
    db.read(move |conn| {
        let kind = kind.clone();
        Box::pin(async move {
            Ok(text(
                conn,
                "SELECT id FROM request_attempts WHERE (state IN ('accepted','acting') OR (state='failed' AND settled=0)) AND json_extract(acceptance_json,'$.kind')=?1 LIMIT 1",
                params![kind],
            )
            .await?
            .is_some())
        })
    })
    .await
}

pub async fn done_attempts_since(
    db: &LocalDb,
    kind: RequestKind,
    since: i64,
) -> DbResult<Vec<(String, String)>> {
    let kind = kind.as_str().to_string();
    db.read(move |conn| {
        let kind = kind.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id,report_json FROM request_attempts WHERE json_extract(acceptance_json,'$.kind')=?1 AND state='done' AND outcome='done' AND settled=1 AND updated_at>=?2 ORDER BY updated_at DESC,id LIMIT 8",
                    params![kind, since],
                )
                .await?;
            let mut out = vec![];
            while let Some(r) = rows.next().await? {
                let report: Option<Value> = r.opt_text(1)?.map(|s| decode(&s)).transpose()?;
                if let Some(built) = report
                    .as_ref()
                    .and_then(|report| report.get("builtCommit"))
                    .and_then(Value::as_str)
                {
                    out.push((r.text(0)?, built.to_string()));
                }
            }
            Ok(out)
        })
    })
    .await
}

pub const CHAIN_WINDOW_MS: i64 = 30 * 60 * 1000;

pub use cairn_common::requests::{ChainKind, ChainState};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestChain {
    pub parent_attempt_id: String,
    pub ordinal: u32,
    pub kind: ChainKind,
    pub commit: String,
    pub deadline_unix_ms: i64,
    pub state: ChainState,
    pub child_request_id: Option<String>,
    pub child_attempt_id: Option<String>,
    pub child_uri: Option<String>,
    pub refusal: Option<String>,
    pub wake_destinations: Vec<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChainSettlement {
    Refused(String),
    Satisfied { attempt_id: String },
    Started { child_uri: String },
}

const CHAIN_COLUMNS: &str = "parent_attempt_id,ordinal,kind,commit_id,deadline_unix_ms,state,child_request_id,child_attempt_id,child_uri,refusal,wake_destinations_json,created_at";

fn chain_row(r: &crate::turso::Row) -> DbResult<RequestChain> {
    Ok(RequestChain {
        parent_attempt_id: r.text(0)?,
        ordinal: u32::try_from(r.i64(1)?).map_err(|_| error("a chain ordinal is negative"))?,
        kind: word(&r.text(2)?)?,
        commit: r.text(3)?,
        deadline_unix_ms: r.i64(4)?,
        state: word(&r.text(5)?)?,
        child_request_id: r.opt_text(6)?,
        child_attempt_id: r.opt_text(7)?,
        child_uri: r.opt_text(8)?,
        refusal: r.opt_text(9)?,
        wake_destinations: decode(&r.text(10)?)?,
        created_at: r.i64(11)?,
    })
}

async fn chain_conn(
    conn: &TrackedConnection,
    parent: &str,
    ordinal: u32,
) -> DbResult<Option<RequestChain>> {
    let mut rows = conn
        .query(
            format!("SELECT {CHAIN_COLUMNS} FROM request_chains WHERE parent_attempt_id=?1 AND ordinal=?2"),
            params![parent, i64::from(ordinal)],
        )
        .await?;
    rows.next().await?.as_ref().map(chain_row).transpose()
}

async fn chains_conn(conn: &TrackedConnection, parent: &str) -> DbResult<Vec<RequestChain>> {
    let mut rows = conn
        .query(
            format!("SELECT {CHAIN_COLUMNS} FROM request_chains WHERE parent_attempt_id=?1 ORDER BY ordinal"),
            params![parent],
        )
        .await?;
    let mut out = vec![];
    while let Some(r) = rows.next().await? {
        out.push(chain_row(&r)?);
    }
    Ok(out)
}

async fn request_chain_conn(
    conn: &TrackedConnection,
    parent: &str,
    kind: RequestKind,
) -> DbResult<Option<RequestChain>> {
    Ok(chains_conn(conn, parent)
        .await?
        .into_iter()
        .find(|chain| chain.kind.request_kind() == Some(kind)))
}

pub async fn get_chain(db: &LocalDb, parent: &str, ordinal: u32) -> DbResult<Option<RequestChain>> {
    let parent = parent.to_string();
    db.read(move |conn| {
        let parent = parent.clone();
        Box::pin(async move { chain_conn(conn, &parent, ordinal).await })
    })
    .await
}

pub async fn get_chains(db: &LocalDb, parent: &str) -> DbResult<Vec<RequestChain>> {
    let parent = parent.to_string();
    db.read(move |conn| {
        let parent = parent.clone();
        Box::pin(async move { chains_conn(conn, &parent).await })
    })
    .await
}

fn chained_kinds(a: &RequestAcceptance) -> Vec<ChainKind> {
    if a.kind != RequestKind::FencedCommand {
        return vec![];
    }
    a.fenced_command
        .as_ref()
        .and_then(|fenced| fenced.act.declaration.as_ref())
        .and_then(|declared| declared.then.as_ref())
        .map(|then| then.0.iter().map(DeclaredThen::chain_kind).collect())
        .unwrap_or_default()
}

fn chain_wake(parent: &str, ordinal: u32) -> Value {
    json!({"parent_attempt_id": parent, "ordinal": ordinal})
}

async fn receipt_commit(conn: &TrackedConnection, attempt: &str) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT report_json FROM request_report_receipts WHERE attempt_id=?1 ORDER BY created_at,id",
            params![attempt],
        )
        .await?;
    while let Some(r) = rows.next().await? {
        let Ok(wire) = serde_json::from_str::<ReportReceiptWire>(&r.text(0)?) else {
            continue;
        };
        if wire.outcome == RequestAttemptOutcome::Done && wire.settled {
            return Ok(wire
                .report
                .get("builtCommit")
                .and_then(Value::as_str)
                .map(str::to_owned));
        }
    }
    Ok(None)
}

async fn parent_provenance(
    conn: &TrackedConnection,
    a: &RequestAcceptance,
    from: &ChainedFrom,
) -> DbResult<()> {
    let refuse = |why: &str| error(format!("chained acceptance refused: {why}"));
    let mut rows = conn
        .query(
            "SELECT outcome,reason,request_acceptance_json FROM authorization_events WHERE id=?1",
            params![from.parent_authorization_event_id.clone()],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(refuse("the parent acceptance's journal event is missing"));
    };
    if row.text(0)? != "request_accepted" || row.text(1)? != authority::REQUEST_ACCEPTANCE_REASON {
        return Err(refuse(
            "the parent journal event is not an operator acceptance",
        ));
    }
    let parent: RequestAcceptance = decode(
        &row.opt_text(2)?
            .ok_or_else(|| refuse("the parent journal event froze no acceptance"))?,
    )?;
    drop(rows);
    if parent.attempt_id != from.parent_attempt_id {
        return Err(refuse("the parent journal event accepted another attempt"));
    }
    if parent.binding.digest != from.parent_binding_digest {
        return Err(refuse("the parent's binding digest differs"));
    }
    if !chained_kinds(&parent)
        .iter()
        .any(|kind| kind.request_kind() == Some(a.kind))
    {
        return Err(refuse(&format!(
            "the parent's bound act does not name {} as its then",
            a.kind.as_str()
        )));
    }
    if !parent.meets_chained_floor(a.kind.verification_floor()) {
        return Err(refuse(
            "the parent's recorded verification does not meet this kind's floor",
        ));
    }
    if parent.operator != a.operator
        || parent.appearance != a.appearance
        || parent.install_id != a.install_id
        || parent.workspace_id != a.workspace_id
    {
        return Err(refuse("its operator attribution differs from the parent's"));
    }
    let attempt = attempt_conn(conn, &from.parent_authorization_event_id)
        .await?
        .ok_or_else(|| refuse("the parent attempt is missing"))?;
    if attempt.id != from.parent_attempt_id
        || attempt.state != RequestState::Done
        || attempt.outcome != Some(RequestAttemptOutcome::Done)
    {
        return Err(refuse("the parent attempt is not done"));
    }
    if receipt_commit(conn, &attempt.id).await?.as_deref() != a.candidate_commit.as_deref() {
        return Err(refuse(
            "the parent's receipt does not name the candidate commit",
        ));
    }
    Ok(())
}

async fn record_chain(
    conn: &TrackedConnection,
    a: &RequestAttempt,
    report: &Value,
    now: i64,
) -> DbResult<()> {
    let kinds = chained_kinds(&a.acceptance);
    if kinds.is_empty() {
        return Ok(());
    }
    let Some(commit) = report
        .get("builtCommit")
        .and_then(Value::as_str)
        .filter(|commit| nonblank(commit))
    else {
        return Ok(());
    };
    let mut destinations = std::collections::BTreeSet::new();
    for m in &a.acceptance.request_ids {
        for c in contributions(conn, m).await? {
            destinations.insert(c.wake_destination);
        }
    }
    let destinations = encode(&destinations.into_iter().collect::<Vec<String>>())?;
    for (ordinal, kind) in (0u32..).zip(kinds) {
        let inserted = conn
            .execute(
                "INSERT OR IGNORE INTO request_chains(parent_attempt_id,ordinal,kind,commit_id,deadline_unix_ms,state,wake_destinations_json,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,'pending',?6,?7,?7)",
                params![
                    a.id.clone(),
                    i64::from(ordinal),
                    kind.as_str(),
                    commit,
                    now.saturating_mul(1000).saturating_add(CHAIN_WINDOW_MS),
                    destinations.clone(),
                    now
                ],
            )
            .await?;
        if inserted > 0 {
            enqueue(
                conn,
                &a.acceptance.request_ids[0],
                "chain",
                None,
                chain_wake(&a.id, ordinal),
                now,
            )
            .await?;
        }
    }
    Ok(())
}

async fn wake_pending_chains(
    conn: &TrackedConnection,
    kind: RequestKind,
    now: i64,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT c.parent_attempt_id,(SELECT MIN(m.request_id) FROM request_attempt_members m WHERE m.attempt_id=c.parent_attempt_id),c.ordinal FROM request_chains c WHERE c.state='pending' AND c.kind=?1 ORDER BY c.parent_attempt_id,c.ordinal",
            params![kind.as_str()],
        )
        .await?;
    let mut pending = vec![];
    while let Some(r) = rows.next().await? {
        pending.push((r.text(0)?, r.text(1)?, r.i64(2)?));
    }
    drop(rows);
    for (parent, request, ordinal) in pending {
        let ordinal = u32::try_from(ordinal).map_err(|_| error("a chain ordinal is negative"))?;
        enqueue(
            conn,
            &request,
            "chain",
            None,
            chain_wake(&parent, ordinal),
            now,
        )
        .await?;
    }
    Ok(())
}

pub async fn wake_expired_chains(db: &LocalDb, now_ms: i64, now: i64) -> DbResult<usize> {
    db.write(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT c.parent_attempt_id,(SELECT MIN(m.request_id) FROM request_attempt_members m WHERE m.attempt_id=c.parent_attempt_id),c.ordinal FROM request_chains c WHERE c.state='pending' AND c.deadline_unix_ms<=?1 AND NOT EXISTS(SELECT 1 FROM request_outbox o WHERE o.kind='chain' AND o.delivered_at IS NULL AND json_extract(o.payload_json,'$.parent_attempt_id')=c.parent_attempt_id AND COALESCE(json_extract(o.payload_json,'$.ordinal'),0)=c.ordinal) ORDER BY c.parent_attempt_id,c.ordinal LIMIT 64",
                    params![now_ms],
                )
                .await?;
            let mut due = vec![];
            while let Some(r) = rows.next().await? {
                due.push((r.text(0)?, r.text(1)?, r.i64(2)?));
            }
            drop(rows);
            for (parent, request, ordinal) in &due {
                let ordinal =
                    u32::try_from(*ordinal).map_err(|_| error("a chain ordinal is negative"))?;
                enqueue(conn, request, "chain", None, chain_wake(parent, ordinal), now).await?;
            }
            Ok(due.len())
        })
    })
    .await
}

pub async fn file_chained_request(
    db: &LocalDb,
    parent: &str,
    ordinal: u32,
    input: &NormalizedRequest,
    now: i64,
) -> DbResult<String> {
    let parent = parent.to_string();
    let input = input.clone();
    db.exclusive(move |conn| {
        let (parent, input) = (parent.clone(), input.clone());
        Box::pin(async move {
            let chain = chain_conn(conn, &parent, ordinal)
                .await?
                .ok_or_else(|| error("no chain exists for this attempt"))?;
            if let Some(child) = chain.child_request_id {
                return Ok(child);
            }
            if chain.state != ChainState::Pending {
                return Err(error("a settled chain files nothing"));
            }
            if chain.kind.request_kind() != Some(input.kind) {
                return Err(error("the chained filing names another kind than its chain"));
            }
            let event = text(
                conn,
                "SELECT authorization_event_id FROM request_attempts WHERE id=?1",
                params![parent.clone()],
            )
            .await?
            .ok_or_else(|| error("the chain's parent attempt is missing"))?;
            let attempt = attempt_conn(conn, &event)
                .await?
                .ok_or_else(|| error("the chain's parent attempt is missing"))?;
            let origin = request_uri_conn(conn, &attempt.acceptance.request_ids[0]).await?;
            let mut askers = vec![];
            for m in &attempt.acceptance.request_ids {
                askers.extend(contributions(conn, m).await?);
            }
            let mut child: Option<String> = None;
            for destination in &chain.wake_destinations {
                let asker = askers
                    .iter()
                    .find(|c| &c.wake_destination == destination)
                    .ok_or_else(|| error("a chain destination names no parent requester"))?;
                let mut filing = input.clone();
                let c = &mut filing.contribution;
                c.origin_uri = origin.clone();
                c.wake_destination = destination.clone();
                c.owner_uri = asker.owner_uri.clone();
                c.answered_by_call = false;
                c.run_id = asker.run_id.clone();
                c.principal = asker.principal.clone();
                c.waiting = vec![];
                c.requirements = RequestRequirements {
                    commits: vec![chain.commit.clone()],
                };
                c.minimum_target = None;
                c.normalized_target = json!({
                    "commits":[chain.commit],
                    "filing":{"chainedFrom":parent,"commits":[chain.commit],"wakeDestination":destination},
                });
                c.active = true;
                c.satisfied_by_attempt = None;
                if !nonblank(&filing.workspace_id)
                    || !nonblank(&filing.target_identity)
                    || !nonblank(&c.run_id)
                    || !nonblank(&c.rationale)
                {
                    return Err(error(
                        "a chained filing requires normalized identity and its parent's attribution",
                    ));
                }
                let filed = file_conn(conn, &filing, now).await?;
                if child.as_ref().is_some_and(|id| *id != filed.request.id) {
                    return Err(error("chained contributions split across requests"));
                }
                child = Some(filed.request.id);
            }
            let child = child.ok_or_else(|| error("the parent has no requester to chain for"))?;
            conn.execute(
                "UPDATE request_chains SET child_request_id=?2,updated_at=?3 WHERE parent_attempt_id=?1 AND ordinal=?4 AND child_request_id IS NULL",
                params![parent, child.clone(), now, i64::from(ordinal)],
            )
            .await?;
            Ok(child)
        })
    })
    .await
}

pub async fn settle_chain(
    db: &LocalDb,
    parent: &str,
    ordinal: u32,
    settlement: ChainSettlement,
    now: i64,
) -> DbResult<RequestChain> {
    let parent = parent.to_string();
    db.exclusive(move |conn| {
        let (parent, settlement) = (parent.clone(), settlement.clone());
        Box::pin(async move {
            let ordinal_key = i64::from(ordinal);
            let chain = chain_conn(conn, &parent, ordinal)
                .await?
                .ok_or_else(|| error("no chain exists for this attempt"))?;
            if chain.state != ChainState::Pending {
                return Err(error("the chain is already settled"));
            }
            let parent_request = text(
                conn,
                "SELECT MIN(request_id) FROM request_attempt_members WHERE attempt_id=?1",
                params![parent.clone()],
            )
            .await?
            .ok_or_else(|| error("the chain's parent attempt has no members"))?;
            match settlement {
                ChainSettlement::Refused(reason) => {
                    if !nonblank(&reason) {
                        return Err(error("a refused chain names its reason"));
                    }
                    conn.execute(
                        "UPDATE request_chains SET state='refused',refusal=?2,updated_at=?3 WHERE parent_attempt_id=?1 AND ordinal=?4 AND state='pending'",
                        params![parent.clone(), reason, now, ordinal_key],
                    )
                    .await?;
                }
                ChainSettlement::Started { child_uri } => {
                    if chain.kind != ChainKind::Publication {
                        return Err(error("only a publication chain starts a publication"));
                    }
                    if !nonblank(&child_uri) {
                        return Err(error("a started publication chain names its publication"));
                    }
                    conn.execute(
                        "UPDATE request_chains SET state='satisfied',child_uri=?2,updated_at=?3 WHERE parent_attempt_id=?1 AND ordinal=?4 AND state='pending'",
                        params![parent.clone(), child_uri, now, ordinal_key],
                    )
                    .await?;
                }
                ChainSettlement::Satisfied { attempt_id } => {
                    let by = text(
                        conn,
                        "SELECT authorization_event_id FROM request_attempts WHERE id=?1 AND state='done' AND outcome='done' AND settled=1",
                        params![attempt_id.clone()],
                    )
                    .await?
                    .ok_or_else(|| error("a chain is satisfied only by a settled done attempt"))?;
                    let by = attempt_conn(conn, &by)
                        .await?
                        .ok_or_else(|| error("the satisfying attempt is missing"))?;
                    if chain.kind.request_kind() != Some(by.acceptance.kind) {
                        return Err(error("the satisfying attempt is another kind than the chain's"));
                    }
                    if let Some(child) = &chain.child_request_id {
                        let origin = request_uri_conn(conn, &parent_request).await?;
                        let open: Vec<RequestContribution> = contributions(conn, child)
                            .await?
                            .into_iter()
                            .filter(|c| c.active && c.satisfied_by_attempt.is_none())
                            .collect();
                        let ours: Vec<String> = open
                            .iter()
                            .filter(|c| c.origin_uri == origin)
                            .map(|c| c.id.clone())
                            .collect();
                        if ours.len() == open.len() {
                            record_fulfillment(conn, &attempt_id, child, &ours).await?;
                        } else {
                            for id in &ours {
                                conn.execute(
                                    "UPDATE request_requesters SET satisfied_by_attempt=?2 WHERE id=?1",
                                    params![id.clone(), attempt_id.clone()],
                                )
                                .await?;
                            }
                        }
                        let cohort = text(
                            conn,
                            "SELECT c.id FROM requests r JOIN request_cohorts c ON c.id=r.cohort_id WHERE r.id=?1 AND c.state='open'",
                            params![child.clone()],
                        )
                        .await?;
                        if let Some(cohort) = cohort {
                            recompute(conn, &cohort, now).await?;
                        }
                    }
                    conn.execute(
                        "UPDATE request_chains SET state='satisfied',updated_at=?2 WHERE parent_attempt_id=?1 AND ordinal=?3 AND state='pending'",
                        params![parent.clone(), now, ordinal_key],
                    )
                    .await?;
                }
            }
            let woken = chain.child_request_id.clone().unwrap_or(parent_request);
            changed(conn, &woken, Told::Settled, now).await?;
            chain_conn(conn, &parent, ordinal)
                .await?
                .ok_or_else(|| error("the chain disappeared"))
        })
    })
    .await
}

pub async fn accept_chained_request(
    db: &LocalDb,
    a: &RequestAcceptance,
) -> DbResult<RequestAttempt> {
    validate_acceptance(a)?;
    let from = a
        .chained_from
        .clone()
        .ok_or_else(|| error("a chained acceptance names its parent"))?;
    let a = a.clone();
    db.exclusive(move |conn| {
        let (a, from) = (a.clone(), from.clone());
        Box::pin(async move {
            let chain = request_chain_conn(conn, &from.parent_attempt_id, a.kind)
                .await?
                .ok_or_else(|| error("chained acceptance refused: its parent has no chain of this kind"))?;
            if chain.state != ChainState::Pending {
                return Err(error("chained acceptance refused: the chain is not pending"));
            }
            if a.accepted_at.saturating_mul(1000) >= chain.deadline_unix_ms {
                return Err(error(
                    "chained acceptance refused: the acceptance's chain window closed",
                ));
            }
            if chain.kind.request_kind() != Some(a.kind)
                || a.candidate_commit.as_deref() != Some(chain.commit.as_str())
                || chain
                    .child_request_id
                    .as_ref()
                    .is_none_or(|child| !a.request_ids.contains(child))
            {
                return Err(error(
                    "chained acceptance refused: it names another kind, commit or request than its chain",
                ));
            }
            parent_provenance(conn, &a, &from).await?;
            let attempt = accept_conn(conn, &a).await?;
            let n = conn
                .execute(
                    "UPDATE request_chains SET state='accepted',child_attempt_id=?2,updated_at=?3 WHERE parent_attempt_id=?1 AND ordinal=?4 AND state='pending'",
                    params![from.parent_attempt_id.clone(), a.attempt_id.clone(), a.accepted_at, i64::from(chain.ordinal)],
                )
                .await?;
            if n != 1 {
                return Err(error("chained acceptance lost its chain row"));
            }
            Ok(attempt)
        })
    })
    .await
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportReceiptWire {
    outcome: RequestAttemptOutcome,
    report: Value,
    settled: bool,
}

fn frozen_receipt_matches(
    wire: &str,
    outcome: &RequestAttemptOutcome,
    document: &Value,
    settled: bool,
) -> DbResult<()> {
    let frozen: ReportReceiptWire = decode(wire)?;
    if frozen.outcome != *outcome || frozen.report != *document || frozen.settled != settled {
        return Err(error("conflicting consumer receipt bytes"));
    }
    if frozen.outcome == RequestAttemptOutcome::Done && !frozen.settled {
        return Err(error("consumer receipt evidence is malformed"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::{MigrationRunner, TURSO_MIGRATIONS};
    use super::*;
    use cairn_common::authorization::{
        ActBinding, ActDigest, AuthorityAction, AuthorityAudience, AuthorityPlace,
        AuthorityPrincipal, AuthorityScope,
    };
    use cairn_common::identity::{
        Address, AppearanceEvidence, VerificationMethod, VerificationRecord, VerificationStrength,
    };
    async fn db() -> LocalDb {
        super::super::migrated_test_db("operator-requests.db").await
    }
    fn fixture_appearance(
        principal: PrincipalRef,
        transport: AppearanceTransport,
        method: VerificationMethod,
        status: VerificationStatus,
        at: i64,
    ) -> AppearanceSnapshot {
        let (session, address) = match &principal {
            PrincipalRef::Agent { node, run_id } => {
                (run_id.clone(), Address::Resource { node: node.clone() })
            }
            _ => (None, Address::None),
        };
        let verification = VerificationRecord::new(
            method,
            status,
            None,
            None,
            session,
            None,
            VerificationStrength::new("fixture").unwrap(),
            at,
            vec![],
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(transport, address, verification, at, None).unwrap();
        AppearanceSnapshot::new(principal, evidence, vec![], None).unwrap()
    }

    pub(super) fn withdrawal_fixture(
        address: &str,
        home: Option<String>,
        reason: Option<String>,
        at: i64,
    ) -> RequestWithdrawal {
        let principal = PrincipalRef::Machine {
            device_id: "test-install".into(),
        };
        let appearance = fixture_appearance(
            principal.clone(),
            AppearanceTransport::LocalInvoke,
            VerificationMethod::DesktopCredential,
            VerificationStatus::None,
            at,
        );
        RequestWithdrawal::new(address.into(), home, reason, at, principal, appearance).unwrap()
    }

    #[tokio::test]
    async fn settings_drafts_replace_revise_and_expire_without_mutating_other_runs() {
        let db = db().await;
        let mut draft = input(RequestKind::SettingsChange, "cairn://p/cairn/1", None);
        draft.target_identity = "cairn://settings/storage".into();
        draft.coalescing_key = None;
        draft.target = Some(json!({"fromDigest": "initial", "revision": 1}).to_string());
        let old = file_request(&db, &draft, 1).await.unwrap().request;
        let mut other = draft.clone();
        other.contribution.run_id = "another-run".into();
        let other = file_request(&db, &other, 2).await.unwrap().request;
        let replacement = fixture_appearance(
            draft.contribution.principal.clone(),
            AppearanceTransport::ResourcePatch,
            VerificationMethod::NodeSession,
            VerificationStatus::Verified,
            3,
        );
        draft.contribution.filer_appearance = Some(replacement.clone());
        let new = file_request(&db, &draft, 3).await.unwrap().request;

        let read = |id: &str| {
            let id = id.to_owned();
            let db = &db;
            async move { get_request(db, &id).await.unwrap().unwrap() }
        };
        let old = read(&old.id).await;
        assert_eq!(old.state, RequestState::Withdrawn);
        let withdrawal = old.requesters[0].withdrawal.as_ref().unwrap();
        assert_eq!(withdrawal.principal.as_ref(), Some(replacement.principal()));
        assert_eq!(withdrawal.appearance.as_ref(), Some(&replacement));
        assert_eq!(read(&other.id).await.state, RequestState::Open);
        let revised = json!({"fromDigest": "initial", "revision": 2}).to_string();
        revise_settings_draft(&db, &new.id, new.revision, revised.clone(), 4)
            .await
            .unwrap();
        let current = read(&new.id).await;
        assert_eq!(current.revision, new.revision + 1);
        assert_eq!(current.target.as_deref(), Some(revised.as_str()));
        assert!(
            revise_settings_draft(&db, &new.id, new.revision, revised, 5)
                .await
                .is_err()
        );
        let machine = withdrawal_fixture("cairn://settings/storage", None, None, 6)
            .appearance
            .unwrap();
        stale_settings_drafts(
            &db,
            "default",
            "cairn://settings/storage",
            "changed",
            6,
            machine.clone(),
        )
        .await
        .unwrap();
        for id in [&new.id, &other.id] {
            let stale = read(id).await;
            assert_eq!(stale.state, RequestState::Withdrawn);
            let withdrawal = stale.requesters[0].withdrawal.as_ref().unwrap();
            assert_eq!(withdrawal.principal.as_ref(), Some(machine.principal()));
            assert_eq!(withdrawal.appearance.as_ref(), Some(&machine));
        }

        draft.target_identity = "cairn://settings/accounts".into();
        let account = file_request(&db, &draft, 7).await.unwrap().request;
        stale_account_draft(&db, &account.id, account.revision, 8, machine.clone())
            .await
            .unwrap();
        let account = read(&account.id).await;
        assert_eq!(account.state, RequestState::Withdrawn);
        let withdrawal = account.requesters[0].withdrawal.as_ref().unwrap();
        assert_eq!(withdrawal.principal.as_ref(), Some(machine.principal()));
        assert_eq!(withdrawal.appearance.as_ref(), Some(&machine));
    }

    #[tokio::test]
    async fn request_read_leaves_legacy_and_inconsistent_withdrawal_provenance_unrecorded() {
        let db = db().await;
        let filed = file_request(&db, &input(RequestKind::Rebuild, "legacy", None), 1)
            .await
            .unwrap();
        let recorded = withdrawal_fixture("legacy", None, Some("obsolete".into()), 2);
        let mut invalid = recorded.clone();
        invalid.principal = Some(PrincipalRef::Machine {
            device_id: "another-install".into(),
        });
        let refused = withdraw_selected_request(
            &db,
            &filed.request.id,
            WithdrawalSelection {
                origin: "legacy".into(),
                contribution_ids: vec![filed.contribution_id.clone()],
                attribution: invalid,
                parent: None,
                interrupted: None,
            },
        )
        .await
        .unwrap_err();
        assert!(refused
            .to_string()
            .contains("matching principal and appearance"));
        let encoded = serde_json::to_value(recorded).unwrap();
        let legacy = json!({"withdrawer_uri": "legacy", "reason": "obsolete", "at": 2});
        let mut principal_only = legacy.clone();
        principal_only["principal"] = encoded["principal"].clone();
        let mut appearance_only = legacy.clone();
        appearance_only["appearance"] = encoded["appearance"].clone();
        let mut mismatch = encoded;
        mismatch["principal"] = json!({"kind": "machine", "device_id": "another-install"});
        for wire in [legacy, principal_only, appearance_only, mismatch] {
            let contribution_id = filed.contribution_id.clone();
            let payload = wire.to_string();
            db.exclusive(move |conn| {
                let contribution_id = contribution_id.clone();
                let payload = payload.clone();
                Box::pin(async move {
                    conn.execute(
                        "UPDATE request_requesters SET active=0, withdrawal_json=?1 WHERE id=?2",
                        params![payload, contribution_id],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
            let request = get_request(&db, &filed.request.id).await.unwrap().unwrap();
            let withdrawal = request.requesters[0].withdrawal.as_ref().unwrap();
            assert_eq!(withdrawal.withdrawer_uri, "legacy");
            assert_eq!(withdrawal.reason.as_deref(), Some("obsolete"));
            assert_eq!(
                (
                    withdrawal.principal.as_ref(),
                    withdrawal.appearance.as_ref()
                ),
                (None, None)
            );
        }
    }

    fn input(kind: RequestKind, origin: &str, minimum: Option<&str>) -> NormalizedRequest {
        NormalizedRequest {
            workspace_id: "default".into(),
            kind,
            target: minimum.map(str::to_owned),
            target_identity: format!("test:{}", kind.as_str()),
            coalescing_key: Some(format!("test:{}", kind.as_str())),
            contribution: RequestContribution {
                id: String::new(),
                request_id: String::new(),
                origin_uri: origin.into(),
                run_id: "run".into(),
                principal: PrincipalRef::Agent {
                    node: "cairn://p/cairn/1/1/builder".into(),
                    run_id: Some("run".into()),
                },
                wake_destination: "cairn://p/cairn/t/devops".into(),
                owner_uri: "cairn://p/cairn/t/devops".into(),
                answered_by_call: false,
                rationale: format!("please {origin}"),
                waiting: vec!["cairn://p/cairn/1".into()],
                requirements: RequestRequirements {
                    commits: vec!["a".repeat(40)],
                },
                minimum_target: minimum.map(str::to_owned),
                normalized_target: json!({"minimum":minimum}),
                active: true,
                satisfied_by_attempt: None,
                withdrawal: None,
                filer_appearance: None,
                created_at: 0,
            },
        }
    }
    #[test]
    fn each_contribution_act_binds_only_its_own_shape() {
        use cairn_common::requests::{
            BodySegment, ContributionAct, ContributionAuthorship, ReplyKind, ReplyTarget,
            SegmentPart, UpstreamContributionAct,
        };
        let body = || ContributionAuthorship {
            body_sha256: "1".repeat(64),
            segments: vec![BodySegment {
                part: SegmentPart::AgentPart,
                sha256: "2".repeat(64),
                author: None,
            }],
        };
        let push = UpstreamContributionAct {
            act: ContributionAct::Update,
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            origin_repository: "bleugreen/omlx".into(),
            head_ref: "refs/heads/perf/x".into(),
            expected_old: "a".repeat(40),
            new_head: Some("b".repeat(40)),
            new_tree: Some("c".repeat(40)),
            refspec: Some(format!("{}:refs/heads/perf/x", "b".repeat(40))),
            prior_branch_head: None,
            title: None,
            body: None,
            in_reply_to: None,
            thread_root: None,
            github_account_id: None,
        };
        let push_and_edit = UpstreamContributionAct {
            title: Some("Prefill, split".into()),
            body: Some(body()),
            github_account_id: Some(42),
            ..push.clone()
        };
        let edit_only = UpstreamContributionAct {
            new_head: None,
            new_tree: None,
            refspec: None,
            ..push_and_edit.clone()
        };
        let reply = |kind, thread_root| UpstreamContributionAct {
            act: ContributionAct::Comment,
            title: None,
            in_reply_to: Some(ReplyTarget { kind, id: 12 }),
            thread_root,
            ..edit_only.clone()
        };
        for (case, act) in [
            ("a push", push.clone()),
            ("a push with an edit", push_and_edit.clone()),
            ("an edit alone", edit_only.clone()),
            (
                "a review-thread reply",
                reply(ReplyKind::ReviewComment, Some(11)),
            ),
            ("a conversation reply", reply(ReplyKind::IssueComment, None)),
            ("a reply to a review", reply(ReplyKind::Review, None)),
        ] {
            assert!(contribution_act_shaped(&act), "{case} is refused");
        }
        let mut partial_push = push.clone();
        partial_push.refspec = None;
        let mut nothing = edit_only.clone();
        nothing.title = None;
        nothing.body = None;
        let mut edit_without_account = edit_only.clone();
        edit_without_account.github_account_id = None;
        let mut account_without_edit = push.clone();
        account_without_edit.github_account_id = Some(42);
        let mut update_with_reply = edit_only.clone();
        update_with_reply.in_reply_to = Some(ReplyTarget {
            kind: ReplyKind::IssueComment,
            id: 3,
        });
        let mut unhashed = edit_only.clone();
        unhashed.body.as_mut().unwrap().body_sha256 = "nothex".into();
        let mut titled_reply = reply(ReplyKind::IssueComment, None);
        titled_reply.title = Some("t".into());
        let mut pushing_reply = reply(ReplyKind::IssueComment, None);
        pushing_reply.new_head = push.new_head.clone();
        pushing_reply.new_tree = push.new_tree.clone();
        pushing_reply.refspec = push.refspec.clone();
        let mut bodiless_reply = reply(ReplyKind::IssueComment, None);
        bodiless_reply.body = None;
        let mut adopt_with_edit = push_and_edit.clone();
        adopt_with_edit.act = ContributionAct::Adopt;
        adopt_with_edit.new_head = None;
        adopt_with_edit.new_tree = None;
        adopt_with_edit.refspec = None;
        for (case, act) in [
            ("a partial push", partial_push),
            ("an update that neither pushes nor edits", nothing),
            ("an edit naming no account", edit_without_account),
            (
                "a push naming an account it does not use",
                account_without_edit,
            ),
            ("an update naming a reply", update_with_reply),
            ("a body without a hash", unhashed),
            (
                "a review-thread reply without its root",
                reply(ReplyKind::ReviewComment, None),
            ),
            (
                "a conversation reply with a root",
                reply(ReplyKind::IssueComment, Some(3)),
            ),
            (
                "a reply to a review with a root",
                reply(ReplyKind::Review, Some(3)),
            ),
            ("a titled reply", titled_reply),
            ("a reply that pushes", pushing_reply),
            ("a reply with no body", bodiless_reply),
            ("an adopt that edits", adopt_with_edit),
        ] {
            assert!(!contribution_act_shaped(&act), "{case} is accepted");
        }
    }

    fn proof() -> (PrincipalRef, AppearanceSnapshot) {
        let p = PrincipalRef::Human {
            issuer: "https://example.test".into(),
            subject: "operator".into(),
            organization: None,
        };
        let verification = VerificationRecord::new(
            VerificationMethod::JwtOperator,
            VerificationStatus::Verified,
            Some("https://example.test".into()),
            Some("operator".into()),
            None,
            None,
            VerificationStrength::new("strong").unwrap(),
            1,
            vec![cairn_common::identity::ProofAlgorithm::Ed25519],
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedOperator,
            Address::Invoke { origin: None },
            verification,
            1,
            None,
        )
        .unwrap();
        (
            p.clone(),
            AppearanceSnapshot::new(p, evidence, vec![], None).unwrap(),
        )
    }
    async fn envelope(db: &LocalDb, request: &str) -> RequestAcceptance {
        let r = get_request(db, request).await.unwrap().unwrap();
        let f = refresh_facts(
            db,
            request,
            r.revision,
            1,
            json!({"candidate":"a".repeat(40)}),
            None,
            2,
        )
        .await
        .unwrap();
        let (operator, appearance) = proof();
        RequestAcceptance {
            upstream_contribution: None,
            upstream_contribution_open: None,
            schema_version: 1,
            install_id: "test-install".into(),
            workspace_id: r.workspace_id,
            cohort_id: r.cohort_id,
            request_ids: r.member_request_ids,
            attempt_id: id(),
            actor_id: "test-actor".into(),
            kind: r.kind,
            target: r.target,
            target_identity: r.target_identity,
            binding: ActBinding::fresh(&ActDigest::of("request", |e| e.field("id", request))),
            facts_version: f.version,
            shown_facts_version: None,
            rebound: vec![],
            revision: r.revision,
            candidate_commit: Some("a".repeat(40)),
            base_commit: Some("b".repeat(40)),
            policy_project_id: Some("canonical".into()),
            drain: None,
            fenced_command: None,
            chained_from: None,
            carried_from: None,
            secret_slot: None,
            operator,
            appearance,
            accepted_at: 3,
        }
    }
    async fn count(db: &LocalDb, table: &str) -> i64 {
        db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |r| r.i64(0))
            .await
            .unwrap()
    }
    async fn request_number(db: &LocalDb, id: &str) -> u64 {
        use crate::storage::address_numbers::{number_of, Numbered};
        number_of(db, Numbered::OperatorRequest, None, id)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("request {id} has no number"))
    }
    fn cairn_filed() -> NormalizedRequest {
        let mut filing = input(RequestKind::SearchUpgrade, "cairn://search", Some("v1"));
        filing.target_identity = "v1".into();
        filing.coalescing_key = Some("search_upgrade:v1".into());
        let c = &mut filing.contribution;
        c.run_id = String::new();
        c.principal = PrincipalRef::Machine {
            device_id: "test-install".into(),
        };
        c.wake_destination = c.origin_uri.clone();
        c.owner_uri = c.origin_uri.clone();
        c.waiting = vec![];
        c.requirements = RequestRequirements::default();
        filing
    }
    #[tokio::test]
    async fn a_cairn_filed_request_tells_nobody_and_joins_itself() {
        let db = db().await;
        let first = file_system_request(&db, &cairn_filed(), 1).await.unwrap();
        assert!(first.created);
        let again = file_system_request(&db, &cairn_filed(), 2).await.unwrap();
        assert!(!again.created);
        assert_eq!(again.request.id, first.request.id);
        assert_eq!(again.request.requesters.len(), 1);
        let mut attributed = cairn_filed();
        attributed.contribution.run_id = "run".into();
        assert!(file_system_request(&db, &attributed, 3).await.is_err());
        let mut agent_kind = cairn_filed();
        agent_kind.kind = RequestKind::Rebuild;
        assert!(file_system_request(&db, &agent_kind, 3).await.is_err());

        let mut acceptance = envelope(&db, &first.request.id).await;
        acceptance.candidate_commit = None;
        let attempt = accept_request(&db, &acceptance).await.unwrap();
        claim_request(
            &db,
            &attempt.authorization_event_id,
            &acceptance,
            "claim",
            4,
        )
        .await
        .unwrap();
        report_request(
            &db,
            &acceptance.attempt_id,
            "claim",
            "receipt",
            RequestAttemptOutcome::Failed,
            json!({"evidence":{"error":"interrupted"}}),
            true,
            5,
        )
        .await
        .unwrap();
        let declined = file_system_request(&db, &cairn_filed(), 6).await.unwrap();
        let (p, s) = proof();
        decline_request(
            &db,
            &declined.request.id,
            declined.request.revision,
            None,
            "not now",
            &p,
            &s,
            7,
        )
        .await
        .unwrap();
        let told: Vec<_> = pending_outbox(&db, 200)
            .await
            .unwrap()
            .into_iter()
            .filter(|item| item.kind == "wake" || item.kind == "reference")
            .collect();
        assert!(told.is_empty(), "{told:?}");
    }
    fn desktop(credential: &str) -> (PrincipalRef, AppearanceSnapshot) {
        let principal = PrincipalRef::Machine {
            device_id: "test-install".into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::Verified,
            None,
            None,
            None,
            Some(cairn_common::identity::CredentialRef::new(credential).unwrap()),
            VerificationStrength::new("local_shared_secret").unwrap(),
            1,
            vec![],
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "test-install".into(),
            },
            verification,
            1,
            None,
        )
        .unwrap();
        (
            principal.clone(),
            AppearanceSnapshot::new(principal, evidence, vec![], None).unwrap(),
        )
    }
    fn operator_adopt(execution: &str) -> NormalizedRequest {
        let target = cairn_domain::contribution_filing::encode(
            &cairn_domain::contribution_filing::ContributionFiling {
                act: ContributionAct::Adopt,
                project_id: "p".into(),
                execution_id: execution.into(),
                contribution: Some(cairn_domain::ContributionTarget {
                    contribution_id: "c".into(),
                    upstream_full_name: "jundot/omlx".into(),
                    pr_number: 5780,
                    head_repository: "bleugreen/omlx".into(),
                    head_ref: "perf/x".into(),
                    base_ref: "main".into(),
                }),
                branch: None,
                reply: None,
                open: None,
            },
        )
        .unwrap();
        let (principal, appearance) = desktop(DESKTOP_OPERATOR_CREDENTIAL_REF);
        let origin = cairn_uri::build_issue_uri("omlx", 1);
        let origin = origin.as_str();
        NormalizedRequest {
            workspace_id: "default".into(),
            kind: RequestKind::UpstreamContribution,
            target: Some(target.clone()),
            target_identity: "c".into(),
            coalescing_key: Some(format!("upstream_contribution:adopt:{execution}")),
            contribution: RequestContribution {
                id: String::new(),
                request_id: String::new(),
                origin_uri: origin.into(),
                run_id: String::new(),
                principal,
                wake_destination: origin.into(),
                owner_uri: origin.into(),
                answered_by_call: false,
                rationale: "Adopt the PR for this round".into(),
                waiting: vec![],
                requirements: RequestRequirements::default(),
                minimum_target: None,
                normalized_target: json!({
                    "act": "adopt", "executionId": execution,
                    "filing": {"target": target, "requirements": {"commits": []}},
                }),
                active: true,
                satisfied_by_attempt: None,
                withdrawal: None,
                filer_appearance: Some(appearance),
                created_at: 0,
            },
        }
    }
    async fn reserve(db: &LocalDb, execution: &str) {
        db.execute_script(
            "INSERT OR IGNORE INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT OR IGNORE INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','omlx','omlx','/tmp/omlx',1,1);
             INSERT OR IGNORE INTO issues (id,project_id,number,title,status,attention,created_at,updated_at) VALUES ('i1','p',1,'T','active','none',1,1);
             INSERT OR IGNORE INTO issues (id,project_id,number,title,status,attention,created_at,updated_at) VALUES ('i2','p',2,'U','active','none',1,1);
             UPDATE upstream_contributions SET claim_issue_id=NULL, claim_execution_id=NULL, claimed_at_ms=NULL;",
        )
        .await
        .unwrap();
        let pr = super::super::upstream_contributions::ImportedPr {
            id: "c".into(),
            project_id: "p".into(),
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            head_repository: "bleugreen/omlx".into(),
            head_ref: "perf/x".into(),
            base_ref: "main".into(),
            head_sha: "abc".into(),
            state: super::super::upstream_contributions::ContributionState::Open,
            filing_issue_id: "i1".into(),
            observed_at_ms: 1,
        };
        let claim = super::super::upstream_contributions::claim(db, &pr, execution)
            .await
            .unwrap();
        assert!(
            matches!(
                claim,
                super::super::upstream_contributions::Claim::Reserved { .. }
            ),
            "{claim:?}"
        );
    }
    async fn told(db: &LocalDb) -> Vec<RequestOutbox> {
        pending_outbox(db, 200)
            .await
            .unwrap()
            .into_iter()
            .filter(|item| item.kind == "wake" || item.kind == "reference")
            .collect()
    }
    #[tokio::test]
    async fn an_operator_files_only_a_runless_adopt_under_its_own_appearance() {
        let db = db().await;
        reserve(&db, "e1").await;
        let mut refusals: Vec<(&str, NormalizedRequest)> = Vec::new();
        let mut update = operator_adopt("e1");
        update.target = Some(update.target.unwrap().replace("\"adopt\"", "\"update\""));
        update.coalescing_key = Some("upstream_contribution:update:e1".into());
        update.contribution.normalized_target["act"] = json!("update");
        refusals.push(("an update", update));
        let mut other_kind = operator_adopt("e1");
        other_kind.kind = RequestKind::Rebuild;
        refusals.push(("another kind", other_kind));
        let mut runner = operator_adopt("e1");
        runner.contribution.filer_appearance = Some(desktop(RUNNER_SESSION_CREDENTIAL_REF).1);
        refusals.push(("the runner session", runner));
        let mut missing = operator_adopt("e1");
        missing.contribution.filer_appearance = None;
        refusals.push(("no appearance", missing));
        let mut run = operator_adopt("e1");
        run.contribution.run_id = "run".into();
        refusals.push(("a run", run));
        let mut elsewhere = operator_adopt("e1");
        elsewhere.contribution.wake_destination = "cairn://p/omlx/1/1/builder".into();
        refusals.push(("another destination", elsewhere));
        let mut waiting = operator_adopt("e1");
        waiting.contribution.waiting = vec!["cairn://p/omlx/1".into()];
        refusals.push(("waiting work", waiting));
        let mut rekeyed = operator_adopt("e1");
        rekeyed.coalescing_key = Some("upstream_contribution:adopt:e2".into());
        refusals.push(("another round's key", rekeyed));
        let mut incomplete = operator_adopt("e1");
        incomplete.target = Some(
            json!({"act": "adopt", "projectId": "p", "executionId": "e1",
                   "contribution": {"contributionId": "c"}})
            .to_string(),
        );
        refusals.push(("an incomplete filing", incomplete));
        let mut noncanonical = operator_adopt("e1");
        noncanonical.target = Some(format!(" {}", noncanonical.target.unwrap()));
        refusals.push(("a noncanonical filing", noncanonical));
        refusals.push(("a round its PR is not reserved for", operator_adopt("e9")));
        let mut other_issue = operator_adopt("e1");
        other_issue.contribution.origin_uri = cairn_uri::build_issue_uri("omlx", 2);
        other_issue.contribution.wake_destination = other_issue.contribution.origin_uri.clone();
        refusals.push(("an issue not holding the reservation", other_issue));
        let mut not_a_uri = operator_adopt("e1");
        not_a_uri.contribution.origin_uri = "anywhere".into();
        not_a_uri.contribution.wake_destination = "anywhere".into();
        refusals.push(("an origin that is no issue", not_a_uri));
        let mut owned_elsewhere = operator_adopt("e1");
        owned_elsewhere.contribution.owner_uri = "cairn://p/omlx/t/stewardship".into();
        refusals.push(("an owner other than the issue's", owned_elsewhere));
        for (why, filing) in &refusals {
            assert!(file_operator_adopt(&db, filing, 1).await.is_err(), "{why}");
        }
        assert_eq!(count(&db, "requests").await, 0);

        let filed = file_operator_adopt(&db, &operator_adopt("e1"), 2)
            .await
            .unwrap();
        let stored = get_request(&db, &filed.request.id).await.unwrap().unwrap();
        let [asker] = stored.requesters.as_slice() else {
            panic!("one contribution");
        };
        assert!(asker.run_id.is_empty());
        assert_eq!(
            asker.filer_appearance,
            operator_adopt("e1").contribution.filer_appearance
        );
        let again = file_operator_adopt(&db, &operator_adopt("e1"), 2)
            .await
            .unwrap();
        assert_eq!(again.contribution_id, asker.id);
        let mut reworded = operator_adopt("e1");
        reworded.contribution.rationale = "Adopt it again".into();
        assert!(file_operator_adopt(&db, &reworded, 2).await.is_err());
        let stored = get_request(&db, &filed.request.id).await.unwrap().unwrap();
        assert_eq!(stored.requesters.len(), 1);
        let cairn = file_system_request(&db, &cairn_filed(), 3).await.unwrap();
        let [own] = cairn.request.requesters.as_slice() else {
            panic!("one contribution");
        };
        assert_eq!(own.principal, asker.principal);
        assert_eq!(own.filer_appearance, None);

        let mut appeared = cairn_filed();
        appeared.contribution.filer_appearance = asker.filer_appearance.clone();
        assert!(file_system_request(&db, &appeared, 4).await.is_err());
        let mut run_filing = operator_adopt("e3");
        run_filing.contribution.run_id = "run".into();
        assert!(file_request_from_issue(&db, &run_filing, None, 4)
            .await
            .is_err());
        run_filing.contribution.filer_appearance = None;
        run_filing.contribution.run_id = String::new();
        assert!(file_request_from_issue(&db, &run_filing, None, 4)
            .await
            .is_err());

        withdraw_selected_request(
            &db,
            &filed.request.id,
            WithdrawalSelection {
                origin: asker.origin_uri.clone(),
                contribution_ids: vec![asker.id.clone()],
                attribution: RequestWithdrawal::new(
                    asker.origin_uri.clone(),
                    None,
                    None,
                    5,
                    asker.principal.clone(),
                    asker.filer_appearance.clone().unwrap(),
                )
                .unwrap(),
                parent: None,
                interrupted: None,
            },
        )
        .await
        .unwrap();
        assert!(file_operator_adopt(&db, &operator_adopt("e1"), 6)
            .await
            .is_err());
        reserve(&db, "e2").await;
        let second = file_operator_adopt(&db, &operator_adopt("e2"), 6)
            .await
            .unwrap();
        let (p, s) = proof();
        decline_request(
            &db,
            &second.request.id,
            second.request.revision,
            None,
            "not this round",
            &p,
            &s,
            7,
        )
        .await
        .unwrap();
        let told = told(&db).await;
        assert!(told.is_empty(), "{told:?}");
    }
    const S3_ORIGIN: &str = "https://s3.example.com:443";
    fn storage_slot(name: &str, audience: &str) -> cairn_common::secret_slot::SecretSlotTarget {
        use cairn_common::secret_slot::{
            SecretSlotSpec, SecretSlotTarget, SlotConsumerSpec, SlotField, SlotScope,
        };
        SecretSlotTarget {
            slot: SecretSlotSpec {
                name: name.into(),
                scope: SlotScope::Workspace,
                label: name.into(),
                description: None,
                fields: vec![SlotField {
                    name: "accessKeyId".into(),
                    label: "Access key ID".into(),
                    optional: false,
                }],
                consumer: SlotConsumerSpec::StorageBackend,
                audience: Some(audience.into()),
            },
            suggested_import: None,
            rotate: false,
        }
    }
    fn slot_filing(
        target: &cairn_common::secret_slot::SecretSlotTarget,
        mut contribution: RequestContribution,
    ) -> NormalizedRequest {
        let name = &target.slot.name;
        contribution.normalized_target = json!({
            "slot": target,
            "filing": {"target": target, "requirements": {"commits": []}},
        });
        NormalizedRequest {
            workspace_id: "default".into(),
            kind: RequestKind::SecretSlot,
            target: Some(name.clone()),
            target_identity: format!("ws/{name}"),
            coalescing_key: Some(format!("secret_slot:ws:{name}")),
            contribution,
        }
    }
    fn settings_filing(name: &str, audience: &str) -> NormalizedRequest {
        let (principal, appearance) = desktop(DESKTOP_OPERATOR_CREDENTIAL_REF);
        slot_filing(
            &storage_slot(name, audience),
            RequestContribution {
                id: String::new(),
                request_id: String::new(),
                origin_uri: STORAGE_SETTINGS_ORIGIN.into(),
                run_id: String::new(),
                principal,
                wake_destination: String::new(),
                owner_uri: String::new(),
                answered_by_call: false,
                rationale: STORAGE_SETTINGS_RATIONALE.into(),
                waiting: vec![],
                requirements: RequestRequirements::default(),
                minimum_target: None,
                normalized_target: Value::Null,
                active: true,
                satisfied_by_attempt: None,
                withdrawal: None,
                filer_appearance: Some(appearance),
                created_at: 0,
            },
        )
    }
    fn agent_slot_filing(name: &str, audience: &str) -> NormalizedRequest {
        let contribution = input(RequestKind::SecretSlot, "cairn://p/cairn/1", None).contribution;
        let mut filing = slot_filing(&storage_slot(name, audience), contribution);
        filing.contribution.requirements = RequestRequirements::default();
        filing
    }
    #[tokio::test]
    async fn the_settings_door_files_only_a_storage_backend_slot_naming_no_run() {
        use cairn_common::secret_slot::{SlotConsumerSpec, SlotScope};
        let db = db().await;
        let canonical = || settings_filing("s3.cairn", S3_ORIGIN);
        let reslot = |change: fn(&mut cairn_common::secret_slot::SecretSlotTarget)| {
            let mut target = storage_slot("s3.cairn", S3_ORIGIN);
            change(&mut target);
            slot_filing(&target, canonical().contribution)
        };
        let mut refusals: Vec<(&str, NormalizedRequest)> = Vec::new();
        let mut run = canonical();
        run.contribution.run_id = "run".into();
        refusals.push(("a run", run));
        let mut missing = canonical();
        missing.contribution.filer_appearance = None;
        refusals.push(("no appearance", missing));
        let mut runner = canonical();
        runner.contribution.filer_appearance = Some(desktop(RUNNER_SESSION_CREDENTIAL_REF).1);
        refusals.push(("the runner session", runner));
        let mut elsewhere = canonical();
        elsewhere.contribution.origin_uri = "cairn://p/cairn/1".into();
        refusals.push(("another origin", elsewhere));
        let mut destination = canonical();
        destination.contribution.wake_destination = STORAGE_SETTINGS_ORIGIN.into();
        refusals.push(("a destination", destination));
        let mut owner = canonical();
        owner.contribution.owner_uri = "cairn://p/cairn/t/devops".into();
        refusals.push(("an owner", owner));
        let mut waiting = canonical();
        waiting.contribution.waiting = vec!["cairn://p/cairn/1".into()];
        refusals.push(("waiting work", waiting));
        let mut held = canonical();
        held.contribution.answered_by_call = true;
        refusals.push(("a held call", held));
        let mut reworded = canonical();
        reworded.contribution.rationale = "Please".into();
        refusals.push(("another rationale", reworded));
        let mut other_kind = canonical();
        other_kind.kind = RequestKind::Rebuild;
        refusals.push(("another kind", other_kind));
        let mut rekeyed = canonical();
        rekeyed.coalescing_key = Some("secret_slot:ws:s3.other".into());
        refusals.push(("another key", rekeyed));
        refusals.push((
            "an mcp_server consumer",
            reslot(|t| {
                t.slot.consumer = SlotConsumerSpec::McpServer {
                    server: "linear".into(),
                }
            }),
        ));
        refusals.push(("a rotation", reslot(|t| t.rotate = true)));
        refusals.push(("no audience", reslot(|t| t.slot.audience = None)));
        let mut project = reslot(|t| {
            t.slot.scope = SlotScope::Project {
                project_id: "p".into(),
            }
        });
        project.target_identity = "project:p/s3.cairn".into();
        project.coalescing_key = Some("secret_slot:project:p:s3.cairn".into());
        refusals.push(("a project scope", project));
        for (why, filing) in &refusals {
            assert!(file_operator_slot(&db, filing, 1).await.is_err(), "{why}");
        }
        assert_eq!(count(&db, "requests").await, 0);

        let filed = file_operator_slot(&db, &canonical(), 2).await.unwrap();
        assert!(filed.created);
        let [asker] = filed.request.requesters.as_slice() else {
            panic!("one contribution");
        };
        assert!(asker.run_id.is_empty());
        assert!(is_settings_contribution(asker));
    }
    #[tokio::test]
    async fn a_slot_cohort_never_spans_the_operator_and_an_agent() {
        let db = db().await;
        let agent = file_request(&db, &agent_slot_filing("s3.cairn", S3_ORIGIN), 1)
            .await
            .unwrap();
        let refused = file_operator_slot(&db, &settings_filing("s3.cairn", S3_ORIGIN), 2)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            refused.contains("already asks for slot s3.cairn"),
            "{refused}"
        );
        assert!(refused.contains(&agent.request.uri), "{refused}");
        let unchanged = get_request(&db, &agent.request.id).await.unwrap().unwrap();
        assert_eq!(unchanged.requesters, agent.request.requesters);
        assert_eq!(
            unchanged.member_request_ids,
            agent.request.member_request_ids
        );

        let first = file_operator_slot(&db, &settings_filing("s3.archive", S3_ORIGIN), 3)
            .await
            .unwrap();
        assert!(first.created);
        let refused = file_request(&db, &agent_slot_filing("s3.archive", S3_ORIGIN), 4)
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("setting up slot s3.archive"), "{refused}");
        let again = file_operator_slot(&db, &settings_filing("s3.archive", S3_ORIGIN), 5)
            .await
            .unwrap();
        assert!(!again.created);
        assert_eq!(again.request.id, first.request.id);
        assert_eq!(again.contribution_id, first.contribution_id);
        let refused = file_operator_slot(
            &db,
            &settings_filing("s3.archive", "http://minio.lan:9000"),
            6,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            refused.contains(&format!(
                "Slot s3.archive is already being set up for {S3_ORIGIN}"
            )),
            "{refused}"
        );
        let stored = get_request(&db, &first.request.id).await.unwrap().unwrap();
        assert_eq!(stored.requesters.len(), 1);
        assert_eq!(stored.revision, again.request.revision);
    }
    #[tokio::test]
    async fn only_the_settings_door_takes_the_settings_origin() {
        let db = db().await;
        let mut agent = agent_slot_filing("s3.cairn", S3_ORIGIN);
        agent.contribution.origin_uri = STORAGE_SETTINGS_ORIGIN.into();
        assert!(file_request(&db, &agent, 1).await.is_err());
        let mut system = cairn_filed();
        system.contribution.origin_uri = STORAGE_SETTINGS_ORIGIN.into();
        system.contribution.wake_destination = STORAGE_SETTINGS_ORIGIN.into();
        system.contribution.owner_uri = STORAGE_SETTINGS_ORIGIN.into();
        assert!(file_system_request(&db, &system, 1).await.is_err());
        let mut address = input(RequestKind::CreateThread, STORAGE_SETTINGS_ORIGIN, None);
        address.target = Some("cairn://p/cairn/t/new".into());
        assert!(file_address_request(&db, &address, 1).await.is_err());
        assert_eq!(count(&db, "requests").await, 0);

        let marks = |origin: bool, runless: bool, operator: bool| {
            let mut c = settings_filing("s3.cairn", S3_ORIGIN).contribution;
            if !origin {
                c.origin_uri = "cairn://p/cairn/1".into();
            }
            if !runless {
                c.run_id = "run".into();
            }
            if !operator {
                c.filer_appearance = None;
            }
            c
        };
        for origin in [true, false] {
            for runless in [true, false] {
                for operator in [true, false] {
                    assert_eq!(
                        is_settings_contribution(&marks(origin, runless, operator)),
                        origin && runless && operator,
                        "origin {origin}, runless {runless}, operator {operator}"
                    );
                }
            }
        }
        let mut runner = marks(true, true, true);
        runner.filer_appearance = Some(desktop(RUNNER_SESSION_CREDENTIAL_REF).1);
        assert!(!is_settings_contribution(&runner));
    }
    #[tokio::test]
    async fn a_settings_filing_tells_nobody() {
        let db = db().await;
        let filed = file_operator_slot(&db, &settings_filing("s3.cairn", S3_ORIGIN), 1)
            .await
            .unwrap();
        let (p, s) = proof();
        decline_request(
            &db,
            &filed.request.id,
            filed.request.revision,
            None,
            "not now",
            &p,
            &s,
            2,
        )
        .await
        .unwrap();
        let told = told(&db).await;
        assert!(told.is_empty(), "{told:?}");
        let kinds: Vec<String> = pending_outbox(&db, 200)
            .await
            .unwrap()
            .into_iter()
            .map(|item| item.kind)
            .collect();
        assert!(
            kinds
                .iter()
                .all(|kind| kind == "changed" || kind == "request_settled"),
            "{kinds:?}"
        );
    }
    #[test]
    fn the_filers_appearance_decides_nothing_past_filing() {
        fn word_at(source: &str, needle: &str) -> bool {
            source.match_indices(needle).any(|(at, _)| {
                source[..at]
                    .chars()
                    .next_back()
                    .is_none_or(|c| !(c.is_alphanumeric() || c == '_'))
            })
        }
        let source = include_str!("requests.rs");
        let body = &source[..source.find("#[cfg(test)]\nmod tests").unwrap()];
        let mut items: Vec<(String, String)> = Vec::new();
        for line in body.lines() {
            let opens = ["fn ", "async fn ", "pub fn ", "pub async fn "]
                .iter()
                .find_map(|prefix| line.strip_prefix(prefix));
            if let Some(rest) = opens {
                let name = rest.split(['(', '<']).next().unwrap().to_string();
                items.push((name, String::new()));
            } else if let Some((_, text)) = items.last_mut() {
                text.push_str(line);
                text.push('\n');
            }
        }
        let reading = |needles: &[&str]| -> Vec<&str> {
            items
                .iter()
                .filter(|(_, text)| needles.iter().any(|needle| word_at(text, needle)))
                .map(|(name, _)| name.as_str())
                .collect()
        };
        assert_eq!(
            reading(&["filer_appearance", "is_settings_contribution"]),
            [
                "contributions",
                "file_request_from_issue",
                "validate_run_filing",
                "file_conn",
                "file_system_request",
                "file_operator_adopt",
                "file_operator_slot",
                "settings_slot",
                "file_address_request",
                "replace_settings_drafts",
                "replace_own_preferences_proposal",
            ]
        );
    }
    #[tokio::test]
    async fn filing_is_coalesced_idempotent_and_preserves_distinct_rationales() {
        let db = db().await;
        let a = input(RequestKind::Rebuild, "a", None);
        let first = file_request(&db, &a, 1).await.unwrap();
        let again = file_request(&db, &a, 2).await.unwrap();
        assert!(first.created);
        assert!(!again.created);
        assert_eq!(first.request.id, again.request.id);
        assert_eq!(first.request.revision, again.request.revision);
        assert_eq!(again.request.requesters.len(), 1);
        let mut other = a.clone();
        other.contribution.rationale = "another reason".into();
        let joined = file_request(&db, &other, 3).await.unwrap();
        assert_eq!(joined.request.requesters.len(), 2);
        assert!(joined.request.revision > again.request.revision);
        assert_eq!(count(&db, "request_cohorts").await, 1);
        assert_eq!(count(&db, "request_waiting").await, 2);
        assert_eq!(count(&db, "authorization_events").await, 0);
    }
    #[tokio::test]
    async fn accepted_scratch_snapshot_is_atomic_and_follows_a_carried_attempt() {
        let db = db().await;
        let mut act = chain::declared_then(None);
        act.declaration = None;
        let mut accepted = chain::act_parent(&db, "cairn://p/cairn/1/1/builder", act.clone()).await;
        accepted.fenced_command.as_mut().unwrap().scratch_head = Some("head".into());
        let inputs = HeldRunInputs {
            request_id: accepted.request_ids[0].clone(),
            root_attempt_id: accepted.attempt_id.clone(),
            project_id: act.project_id,
            commit: act.commit,
            scratch: Some(HeldRunScratch {
                id: "scratch".into(),
                head: Some("head".into()),
                sequence: 1,
            }),
            local_issue: None,
        };
        db.execute_script(
            "INSERT INTO node_scratches(id,project_id,owner_uri,created_at,
                                         head_seq,manifest_digest,manifest_blob_sha256)
             VALUES('scratch','project','cairn://p/cairn/1/1/builder',0,1,'head','manifest');
             INSERT INTO bucket_blobs(sha256,size_bytes,verified_at,state)
             VALUES('manifest',10,0,'present');
             INSERT INTO node_scratch_blob_refs(scratch_id,sha256) VALUES('scratch','file');",
        )
        .await
        .unwrap();

        assert!(accept_request_with_inputs(&db, &accepted, Some(&inputs))
            .await
            .is_err());
        assert_eq!(count(&db, "request_attempts").await, 0);
        assert_eq!(count(&db, "request_scratch_snapshot_blobs").await, 0);
        db.execute(
            "INSERT INTO bucket_blobs(sha256,size_bytes,verified_at,state)
             VALUES('file',4,0,'present')",
            (),
        )
        .await
        .unwrap();

        let root = accept_request_with_inputs(&db, &accepted, Some(&inputs))
            .await
            .unwrap();
        assert_eq!(count(&db, "request_scratch_snapshot_blobs").await, 2);
        db.execute_script(
            "UPDATE node_scratches SET manifest_digest='new',manifest_blob_sha256=NULL,head_seq=2
             WHERE id='scratch';
             DELETE FROM node_scratch_blob_refs WHERE scratch_id='scratch';",
        )
        .await
        .unwrap();

        let child = RequestAcceptance {
            attempt_id: id(),
            binding: ActBinding::fresh(&ActDigest::of("request", |e| {
                e.field("id", &accepted.attempt_id)
            })),
            shown_facts_version: Some(accepted.facts_version),
            rebound: vec![],
            carried_from: Some(CarriedFrom {
                parent_attempt_id: accepted.attempt_id.clone(),
                parent_authorization_event_id: root.authorization_event_id.clone(),
                parent_binding_digest: accepted.binding.digest.clone(),
                root_authorization_event_id: root.authorization_event_id,
                reason: CarryReason::RunnerRestart,
                carried_at: 9,
            }),
            ..accepted
        };
        let carried = carry_attempt(&db, None, &child, 9).await.unwrap();
        claim_request(&db, &carried.authorization_event_id, &child, "claim", 10)
            .await
            .unwrap();
        assert!(accepted_scratch_blobs(&db, &child.attempt_id, "wrong")
            .await
            .is_err());
        let (scratch, blobs) = accepted_scratch_blobs(&db, &child.attempt_id, "claim")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(scratch.sequence, 1);
        assert_eq!(scratch.head.as_deref(), Some("head"));
        let inventory: std::collections::BTreeMap<_, _> = blobs
            .into_iter()
            .map(|blob| (blob.sha256, (blob.size, blob.manifest_digest)))
            .collect();
        assert_eq!(
            inventory,
            std::collections::BTreeMap::from([
                ("file".to_owned(), (4, None)),
                ("manifest".to_owned(), (10, Some("head".to_owned()))),
            ])
        );
        assert_eq!(count(&db, "request_scratch_snapshot_blobs").await, 2);
    }

    #[tokio::test]
    async fn acceptance_is_atomic_with_journal_members_and_dispatch() {
        let db = db().await;
        let filed = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &filed.request.id).await;
        db.exclusive(|c|Box::pin(async move{c.execute_batch("CREATE TRIGGER reject_dispatch BEFORE INSERT ON request_outbox WHEN NEW.kind='dispatch' BEGIN SELECT RAISE(ABORT,'injected dispatch failure'); END;").await?;Ok(())})).await.unwrap();
        assert!(accept_request(&db, &a).await.is_err());
        assert_eq!(count(&db, "authorization_events").await, 0);
        assert_eq!(count(&db, "request_attempts").await, 0);
        assert_eq!(
            get_request(&db, &filed.request.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            RequestState::Open
        );
        db.exclusive(|c| {
            Box::pin(async move {
                c.execute_batch("DROP TRIGGER reject_dispatch;").await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let attempt = accept_request(&db, &a).await.unwrap();
        assert_eq!(attempt.acceptance, a);
        assert_eq!(count(&db, "request_attempt_members").await, 1);
        let journal = authority::list_events(&db, "default", 10).await.unwrap();
        assert_eq!(journal[0].outcome, "request_accepted");
        assert_eq!(journal[0].request_acceptance, Some(a));
        assert!(journal[0].grant_id.is_none());
        assert_eq!(count(&db, "authority_grants").await, 0);
        assert!(pending_outbox(&db, 200)
            .await
            .unwrap()
            .iter()
            .any(|o| o.kind == "dispatch"));
    }
    #[tokio::test]
    async fn stale_views_and_changed_facts_are_refused() {
        let db = db().await;
        let filed = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &filed.request.id).await;
        file_request(&db, &input(RequestKind::Rebuild, "b", None), 4)
            .await
            .unwrap();
        assert!(accept_request(&db, &a).await.is_err());
        let mut fresh = envelope(&db, &filed.request.id).await;
        refresh_facts(
            &db,
            &filed.request.id,
            fresh.revision,
            1,
            json!({"new":true}),
            None,
            5,
        )
        .await
        .unwrap();
        assert!(accept_request(&db, &fresh).await.is_err());
        fresh.facts_version += 1;
        assert!(accept_request(&db, &fresh).await.is_ok());
    }
    #[tokio::test]
    async fn an_identical_refresh_writes_no_version_and_no_change_event() {
        let db = db().await;
        let filed = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let id = &filed.request.id;
        let revision = filed.request.revision;
        let publish = |unavailable: Option<&str>, now: i64| {
            refresh_facts(
                &db,
                id,
                revision,
                1,
                json!({"n":1}),
                unavailable.map(str::to_string),
                now,
            )
        };
        let first = publish(None, 2).await.unwrap();
        let outbox = pending_outbox(&db, 1000).await.unwrap().len();
        let again = publish(None, 3).await.unwrap();
        assert_eq!(again, first, "the latest version is returned unwritten");
        assert_eq!(pending_outbox(&db, 1000).await.unwrap().len(), outbox);
        let gone = publish(Some("offline"), 4).await.unwrap();
        assert_eq!(gone.version, first.version + 1);
        assert_eq!(gone.unavailable.as_deref(), Some("offline"));
        assert_eq!(
            get_facts_version(&db, id, first.version).await.unwrap(),
            Some(first)
        );
        assert_eq!(
            get_request(&db, id).await.unwrap().unwrap().facts,
            Some(gone)
        );
    }
    #[tokio::test]
    async fn claim_compares_every_frozen_field_and_rejects_duplicate_and_replay() {
        let db = db().await;
        let filed = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &filed.request.id).await;
        let attempt = accept_request(&db, &a).await.unwrap();
        let original = serde_json::to_value(&a).unwrap();
        let mut wrong_operator = original["operator"].clone();
        wrong_operator["subject"] = json!("other");
        for key in original.as_object().unwrap().keys() {
            let mut missing = original.clone();
            missing.as_object_mut().unwrap().remove(key);
            assert!(
                serde_json::from_value::<RequestAcceptance>(missing).is_err(),
                "missing required envelope field {key}"
            );
        }
        for (field, value) in [
            ("install_id", json!("other")),
            ("workspace_id", json!("other")),
            ("cohort_id", json!("other")),
            ("request_ids", json!(["other"])),
            ("attempt_id", json!("other")),
            ("actor_id", json!("other")),
            ("kind", json!("lift_drain")),
            (
                "binding",
                json!({"algorithm":"sha256","encoding_version":2,"salt":"00","digest":"00"}),
            ),
            (
                "drain",
                json!({"executor_id":"other","drain_key":"other","owner":"operator","generation":1,"machine_revision":1}),
            ),
            ("operator", wrong_operator),
            ("target", json!("other")),
            ("target_identity", json!("other")),
            ("facts_version", json!(999)),
            ("revision", json!(999)),
            ("candidate_commit", json!("other")),
            ("base_commit", json!("other")),
            ("policy_project_id", json!("other")),
            ("accepted_at", json!(999)),
            ("schema_version", json!(999)),
        ] {
            let mut altered = original.clone();
            altered[field] = value;
            let altered: RequestAcceptance = serde_json::from_value(altered).unwrap();
            assert!(
                claim_request(&db, &attempt.authorization_event_id, &altered, "claim", 4)
                    .await
                    .is_err(),
                "{field}"
            );
        }
        assert!(claim_request(&db, "missing", &a, "claim", 4).await.is_err());
        claim_request(&db, &attempt.authorization_event_id, &a, "claim", 4)
            .await
            .unwrap();
        assert!(
            claim_request(&db, &attempt.authorization_event_id, &a, "claim", 4)
                .await
                .is_err()
        );
        assert!(
            recheck_request(&db, &attempt.authorization_event_id, &a, "other")
                .await
                .is_err()
        );
        report_request(
            &db,
            &a.attempt_id,
            "claim",
            "done",
            RequestAttemptOutcome::Done,
            json!({"boot":"verified"}),
            true,
            5,
        )
        .await
        .unwrap();
        assert!(
            recheck_request(&db, &attempt.authorization_event_id, &a, "claim")
                .await
                .is_err()
        );
        assert!(
            request_gate_state(&db, &filed.request.id)
                .await
                .unwrap()
                .unwrap()
                .accepted
        );
    }
    #[tokio::test]
    async fn unsettled_failure_retains_fence_until_settlement_then_merges_successor() {
        let db = db().await;
        let old = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &old.request.id).await;
        let attempt = accept_request(&db, &a).await.unwrap();
        claim_request(&db, &attempt.authorization_event_id, &a, "claim", 4)
            .await
            .unwrap();
        let next = file_request(&db, &input(RequestKind::Rebuild, "b", None), 5)
            .await
            .unwrap();
        assert_ne!(next.request.id, old.request.id);
        let b = envelope(&db, &next.request.id).await;
        assert!(accept_request(&db, &b).await.is_err());
        report_request(
            &db,
            &a.attempt_id,
            "claim",
            "unknown",
            RequestAttemptOutcome::Inconclusive,
            json!({"liveness":"unknown"}),
            false,
            6,
        )
        .await
        .unwrap();
        assert_eq!(
            get_request(&db, &old.request.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            RequestState::Failed
        );
        assert!(
            recheck_request(&db, &attempt.authorization_event_id, &a, "claim")
                .await
                .is_err()
        );
        assert!(accept_request(&db, &b).await.is_err());
        report_request(
            &db,
            &a.attempt_id,
            "claim",
            "settled",
            RequestAttemptOutcome::Failed,
            json!({"fenced":true}),
            true,
            7,
        )
        .await
        .unwrap();
        let reopened = get_request(&db, &old.request.id).await.unwrap().unwrap();
        assert_eq!(reopened.state, RequestState::Open);
        assert_eq!(reopened.cohort_id, next.request.cohort_id);
        assert_eq!(reopened.member_request_ids.len(), 2);
        let stale = envelope(&db, &old.request.id).await;
        let withdrawn = withdraw_request(&db, &old.request.id, "a", "cairn://p/cairn/t/devops", 8)
            .await
            .unwrap();
        assert_eq!(withdrawn.state, RequestState::Withdrawn);
        assert_eq!(withdrawn.attempts, reopened.attempts);
        assert_eq!(
            withdrawn.member_request_ids,
            std::slice::from_ref(&next.request.id)
        );
        assert!(withdrawn
            .requesters
            .iter()
            .any(|c| c.origin_uri == "b" && c.active));
        assert!(accept_request(&db, &stale).await.is_err());
        let fresh = envelope(&db, &next.request.id).await;
        assert_eq!(fresh.request_ids, [next.request.id]);
        accept_request(&db, &fresh).await.unwrap();
        assert_eq!(count(&db, "request_attempts").await, 2);
    }
    #[tokio::test]
    async fn receipts_are_idempotent_but_conflicting_bytes_are_refused() {
        let db = db().await;
        let r = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &r.request.id).await;
        let attempt = accept_request(&db, &a).await.unwrap();
        claim_request(&db, &attempt.authorization_event_id, &a, "claim", 4)
            .await
            .unwrap();
        for _ in 0..2 {
            report_request(
                &db,
                &a.attempt_id,
                "claim",
                "receipt",
                RequestAttemptOutcome::Done,
                json!({"ok":true}),
                true,
                5,
            )
            .await
            .unwrap();
        }
        assert_eq!(count(&db, "request_report_receipts").await, 1);
        let done = get_request(&db, &r.request.id).await.unwrap().unwrap();
        assert_eq!(done.state, RequestState::Done);
        assert_eq!(
            done.fulfilled_by_attempt.as_deref(),
            Some(a.attempt_id.as_str())
        );
        assert!(report_request(
            &db,
            &a.attempt_id,
            "claim",
            "receipt",
            RequestAttemptOutcome::Done,
            json!({"ok":false}),
            true,
            5
        )
        .await
        .is_err());
    }
    #[tokio::test]
    async fn recompute_keeps_a_request_done_by_its_own_attempt_done() {
        let db = db().await;
        let r = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &r.request.id).await;
        let attempt = accept_request(&db, &a).await.unwrap();
        claim_request(&db, &attempt.authorization_event_id, &a, "claim", 4)
            .await
            .unwrap();
        report_request(
            &db,
            &a.attempt_id,
            "claim",
            "done",
            RequestAttemptOutcome::Done,
            json!({"ok":true}),
            true,
            5,
        )
        .await
        .unwrap();
        let cohort = a.cohort_id.clone();
        db.exclusive(move |conn| {
            let cohort = cohort.clone();
            Box::pin(async move { recompute(conn, &cohort, 6).await })
        })
        .await
        .unwrap();
        let done = get_request(&db, &r.request.id).await.unwrap().unwrap();
        assert_eq!(done.state, RequestState::Done);
        assert!(done
            .requesters
            .iter()
            .all(|c| c.satisfied_by_attempt.as_deref() == Some(a.attempt_id.as_str())));
    }
    #[tokio::test]
    async fn generic_journal_append_cannot_write_request_accepted() {
        let db = db().await;
        let event = authority::NewAuthorizationEvent {
            scope: AuthorityScope::new(
                AuthorityPlace::Resource {
                    canonical_uri: "cairn://requests".into(),
                },
                AuthorityAction::Run,
            ),
            mutation: Some("update".into()),
            summary: "forged".into(),
            outcome: "request_accepted".into(),
            reason: "forged".into(),
            principal: AuthorityPrincipal::default(),
            audience: AuthorityAudience::workspace("default"),
            run_id: None,
            request_uri: None,
            grant_id: None,
            decision_actor: None,
            appearance_snapshot: None,
            request_acceptance: None,
            slot_use: None,
            decided_at: 1,
        };
        assert!(authority::append_event(&db, event)
            .await
            .unwrap_err()
            .to_string()
            .contains("transactional"));
        assert_eq!(count(&db, "authorization_events").await, 0);
    }
    #[tokio::test]
    async fn decline_requires_operator_reason_and_wakes_without_dispatch() {
        let db = db().await;
        let r = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let (p, s) = proof();
        assert!(
            decline_request(&db, &r.request.id, r.request.revision, None, " ", &p, &s, 2)
                .await
                .is_err()
        );
        let d = decline_request(
            &db,
            &r.request.id,
            r.request.revision,
            None,
            "not now",
            &p,
            &s,
            2,
        )
        .await
        .unwrap();
        assert_eq!(d.state, RequestState::Declined);
        assert!(db
            .write(|conn| Box::pin(async move {
                conn.execute(
                    "UPDATE requests SET report_json='{}' WHERE state='declined'",
                    (),
                )
                .await?;
                Ok(())
            }))
            .await
            .is_err());
        let items = pending_outbox(&db, 200).await.unwrap();
        assert!(items.iter().any(|i| i.kind == "wake"));
        assert!(!items.iter().any(|i| i.kind == "dispatch"));
    }
    #[tokio::test]
    async fn outbox_retry_rotation_and_retention_preserve_pending_and_accepted_facts() {
        let db = db().await;
        let r = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let before = pending_outbox(&db, 1).await.unwrap().remove(0);
        record_outbox_failure(&db, &before.id, "offline", 100)
            .await
            .unwrap();
        assert_ne!(pending_outbox(&db, 1).await.unwrap()[0].id, before.id);
        let a = envelope(&db, &r.request.id).await;
        accept_request(&db, &a).await.unwrap();
        assert!(db
            .write(|c| {
                let cohort = a.cohort_id.clone();
                Box::pin(async move {
                    c.execute(
                        "DELETE FROM request_facts WHERE cohort_id=?1",
                        params![cohort],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .is_err());
        let unaccepted = file_request(&db, &input(RequestKind::Rebuild, "b", None), 10)
            .await
            .unwrap();
        for n in 0..12 {
            refresh_facts(
                &db,
                &unaccepted.request.id,
                unaccepted.request.revision,
                1,
                json!({"n":n}),
                None,
                n,
            )
            .await
            .unwrap();
        }
        acknowledge_outbox(&db, &before.id, 1).await.unwrap();
        let recent = pending_outbox(&db, 1).await.unwrap().remove(0);
        acknowledge_outbox(&db, &recent.id, 3 * 24 * 60 * 60)
            .await
            .unwrap();
        let before_count = count(&db, "request_outbox").await;
        prune(&db, 9 * 24 * 60 * 60).await.unwrap();
        assert_eq!(
            count(&db, "request_outbox").await,
            before_count - 1,
            "eight-day-old delivered item pruned; six-day-old item and pending intents kept"
        );
        assert_eq!(count(&db, "request_facts").await, 9);
        assert!(!pending_outbox(&db, 200).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn withdrawal_cannot_change_an_accepted_act_or_reuse_a_stale_selection() {
        let db = db().await;
        let filed = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let request = &filed.request.id;
        let selection = WithdrawalSelection {
            origin: "a".into(),
            contribution_ids: vec![filed.contribution_id],
            attribution: withdrawal_fixture("a", None, None, 5),
            parent: None,
            interrupted: None,
        };
        let mut added = input(RequestKind::Rebuild, "a", None);
        added.contribution.rationale = "Another contribution from a".into();
        file_request(&db, &added, 2).await.unwrap();
        let before = count(&db, "request_outbox").await;
        assert!(withdraw_selected_request(&db, request, selection)
            .await
            .is_err());
        assert_eq!(count(&db, "request_outbox").await, before);
        assert_eq!(
            get_request(&db, request)
                .await
                .unwrap()
                .unwrap()
                .requesters
                .iter()
                .filter(|c| c.active)
                .count(),
            2
        );

        let a = envelope(&db, request).await;
        let attempt = accept_request(&db, &a).await.unwrap();
        let before = count(&db, "request_outbox").await;
        assert!(withdraw_request(&db, request, "a", "a", 5).await.is_err());
        assert_eq!(count(&db, "request_outbox").await, before);
        claim_request(&db, &attempt.authorization_event_id, &a, "claim", 6)
            .await
            .unwrap();
        let before = count(&db, "request_outbox").await;
        assert!(withdraw_request(&db, request, "a", "a", 7).await.is_err());
        assert_eq!(count(&db, "request_outbox").await, before);
        let acting = get_request(&db, request).await.unwrap().unwrap();
        assert_eq!(acting.state, RequestState::Acting);
        assert!(acting
            .requesters
            .iter()
            .all(|c| c.active && c.withdrawal.is_none()));
    }

    #[tokio::test]
    async fn owner_withdrawal_of_a_retained_request_races_the_grant() {
        const ISSUE: &str = "cairn://p/cairn/1";
        async fn claimed_retained(db: &LocalDb, retained: bool) -> (String, RequestAttempt) {
            let mut act = chain::declared_then(None);
            act.declaration = None;
            act.command = "bun run eval".into();
            act.node = format!("{ISSUE}/1/builder");
            let a = chain::act_parent(db, ISSUE, act).await;
            let id = a.request_ids[0].clone();
            let attempt = accept_request(db, &a).await.unwrap();
            claim_request(db, &attempt.authorization_event_id, &a, "claim", 3)
                .await
                .unwrap();
            if retained {
                let revoked = reconcile_run_request_resolution(db, ISSUE, &merged(), 5)
                    .await
                    .unwrap();
                assert!(revoked.is_empty());
                assert_eq!(continuations(db).await, 1);
            }
            let attempt = get_attempt(db, &attempt.id).await.unwrap().unwrap();
            (id, attempt)
        }
        fn merged() -> Vec<RunRequestResolutionEdge> {
            vec![RunRequestResolutionEdge {
                generation: 0,
                resolution: RunRequestResolution::Merged,
                at: 5,
            }]
        }
        async fn continuations(db: &LocalDb) -> usize {
            pending_outbox(db, 200)
                .await
                .unwrap()
                .iter()
                .filter(|i| i.payload["phase"] == "run_retained")
                .count()
        }
        const OWNER: &str = "cairn://p/cairn/t/devops";
        fn owner_attribution() -> RequestWithdrawal {
            let principal = PrincipalRef::Agent {
                node: OWNER.into(),
                run_id: Some("owner-run".into()),
            };
            let appearance = fixture_appearance(
                principal.clone(),
                AppearanceTransport::ResourcePatch,
                VerificationMethod::NodeSession,
                VerificationStatus::Verified,
                9,
            );
            RequestWithdrawal::new(
                OWNER.into(),
                None,
                Some("no longer wanted".into()),
                9,
                principal,
                appearance,
            )
            .unwrap()
        }

        fn by_owner(r: &OperatorRequest, attempt: &RequestAttempt) -> WithdrawalSelection {
            WithdrawalSelection {
                origin: ISSUE.into(),
                contribution_ids: r
                    .requesters
                    .iter()
                    .filter(|c| c.active)
                    .map(|c| c.id.clone())
                    .collect(),
                attribution: owner_attribution(),
                parent: Some(WithdrawalParent {
                    thread_id: "devops".into(),
                    local_issue: None,
                }),
                interrupted: Some(InterruptedWithdrawal {
                    attempt: attempt.clone(),
                    acknowledged_pre_start: false,
                    reason: "withdrawn by its owning thread".into(),
                }),
            }
        }

        let db = db().await;
        let (id, attempt) = claimed_retained(&db, false).await;
        let r = get_request(&db, &id).await.unwrap().unwrap();
        let before = count(&db, "request_outbox").await;
        assert!(withdraw_selected_request(&db, &id, by_owner(&r, &attempt))
            .await
            .is_err());
        assert_eq!(count(&db, "request_outbox").await, before);

        let db = super::super::migrated_test_db("granted.db").await;
        let (id, attempt) = claimed_retained(&db, true).await;
        let r = get_request(&db, &id).await.unwrap().unwrap();
        assert_eq!(
            retained_unsent_attempt(&db, &id).await.unwrap(),
            Some(attempt.id.clone())
        );
        mark_attempt_granted(&db, &attempt.id, "claim", 8)
            .await
            .unwrap();
        assert_eq!(retained_unsent_attempt(&db, &id).await.unwrap(), None);
        let before = count(&db, "request_outbox").await;
        let lost = withdraw_selected_request(&db, &id, by_owner(&r, &attempt))
            .await
            .unwrap_err();
        assert!(lost.to_string().contains("nothing was withdrawn"), "{lost}");
        assert_eq!(count(&db, "request_outbox").await, before);
        let r = get_request(&db, &id).await.unwrap().unwrap();
        assert_eq!(r.state, RequestState::Acting);
        assert!(r
            .requesters
            .iter()
            .all(|c| c.active && c.withdrawal.is_none()));

        let db = super::super::migrated_test_db("withdrawn.db").await;
        let (id, attempt) = claimed_retained(&db, true).await;
        let r = get_request(&db, &id).await.unwrap().unwrap();
        let withdrawn = withdraw_selected_request(&db, &id, by_owner(&r, &attempt))
            .await
            .unwrap();
        assert_eq!(withdrawn.state, RequestState::Failed);
        let persisted = get_request(&db, &id).await.unwrap().unwrap();
        let c = &persisted.requesters[0];
        assert!(!c.active);
        assert_eq!(c.withdrawal.as_ref(), Some(&owner_attribution()));
        assert!(mark_attempt_granted(&db, &attempt.id, "claim", 10)
            .await
            .is_err());
        let lines: Vec<_> = pending_outbox(&db, 200)
            .await
            .unwrap()
            .into_iter()
            .filter(|i| i.payload["withdrawn_by_owner"] == json!(true))
            .collect();
        assert_eq!(lines.len(), 1);
        assert_eq!(
            lines[0].destination.as_deref(),
            Some("cairn://p/cairn/t/devops")
        );
        assert_eq!(lines[0].payload["requests"][0]["state"], "failed");
        reconcile_run_request_resolution(&db, ISSUE, &merged(), 11)
            .await
            .unwrap();
        assert_eq!(
            get_request(&db, &id).await.unwrap().unwrap().state,
            RequestState::Failed
        );
        assert_eq!(continuations(&db).await, 1);
    }

    #[tokio::test]
    async fn closed_member_acceptance_rolls_back_without_journal_attempt_or_dispatch() {
        let db = db().await;
        let r = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &r.request.id).await;
        withdraw_request(&db, &r.request.id, "a", "cairn://p/cairn/t/devops", 4)
            .await
            .unwrap();
        let before = count(&db, "request_outbox").await;
        assert!(accept_request(&db, &a).await.is_err());
        assert_eq!(count(&db, "request_outbox").await, before);
        assert_eq!(count(&db, "authorization_events").await, 0);
        assert_eq!(count(&db, "request_attempts").await, 0);
    }
    #[tokio::test]
    async fn accepted_inputs_and_facts_refuse_mutation_and_generic_envelopes_are_refused() {
        let db = db().await;
        let r = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &r.request.id).await;
        let accepted = accept_request(&db, &a).await.unwrap();
        for sql in [
            "UPDATE request_attempts SET acceptance_json='{}'",
            "UPDATE request_facts SET document_json='{}'",
            "DELETE FROM request_attempt_members",
            "UPDATE request_attempt_members SET contributions_json='[]'",
            "DELETE FROM authorization_events",
            "UPDATE authorization_events SET summary='not accepted'",
        ] {
            assert!(
                db.write(|c| Box::pin(async move {
                    c.execute(sql, ()).await?;
                    Ok(())
                }))
                .await
                .is_err(),
                "{sql}"
            );
        }
        let journal = authority::list_events(&db, "default", 1)
            .await
            .unwrap()
            .remove(0);
        let e = authority::NewAuthorizationEvent {
            scope: journal.scope,
            mutation: journal.mutation,
            summary: journal.summary,
            outcome: "direct".into(),
            reason: journal.reason,
            principal: journal.principal,
            audience: journal.audience,
            run_id: None,
            request_uri: journal.request_uri,
            grant_id: None,
            decision_actor: journal.decision_actor,
            appearance_snapshot: journal.appearance_snapshot,
            request_acceptance: Some(a.clone()),
            slot_use: None,
            decided_at: 5,
        };
        assert!(authority::append_event(&db, e).await.is_err());
        assert_eq!(
            get_attempt_by_event(&db, &accepted.authorization_event_id)
                .await
                .unwrap()
                .unwrap()
                .acceptance,
            a
        );
        assert_eq!(count(&db, "authorization_events").await, 1);
    }
    #[tokio::test]
    async fn pre_dispatch_refusal_is_atomic_idempotent_and_never_claims() {
        let db = db().await;
        let r = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &r.request.id).await;
        let accepted = accept_request(&db, &a).await.unwrap();
        for _ in 0..2 {
            let failed = fail_unclaimed_request(
                &db,
                &accepted.authorization_event_id,
                &a,
                "refusal",
                json!({"policy":"enabled"}),
                4,
            )
            .await
            .unwrap();
            assert_eq!(failed.state, RequestState::Failed);
            assert!(failed.claim_id.is_none());
        }
        assert_eq!(count(&db, "request_report_receipts").await, 1);
        assert_eq!(
            get_request(&db, &r.request.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            RequestState::Open
        );
        assert!(
            claim_request(&db, &accepted.authorization_event_id, &a, "replay", 5)
                .await
                .is_err()
        );
    }
    #[test]
    fn concurrent_filing_and_claims_have_one_winner() {
        let runtime = super::super::race_runtime();
        for round in 0..20 {
            let db = runtime.block_on(db());
            let (rt, db) = (&runtime, &db);
            let filed = super::super::race_on_threads(["a", "b"].map(|origin| {
                move || {
                    rt.block_on(file_request(
                        db,
                        &input(RequestKind::Rebuild, origin, None),
                        1,
                    ))
                    .unwrap()
                }
            }));
            assert_eq!(filed[0].request.id, filed[1].request.id, "round {round}");
            assert_eq!(rt.block_on(count(db, "requests")), 1, "round {round}");
            let a = rt.block_on(envelope(db, &filed[0].request.id));
            let accepted = rt.block_on(accept_request(db, &a)).unwrap();
            let (event, a) = (accepted.authorization_event_id.as_str(), &a);
            let claims = super::super::race_on_threads(
                ["x", "y"].map(|claim| move || rt.block_on(claim_request(db, event, a, claim, 4))),
            );
            assert_eq!(
                claims.iter().filter(|claim| claim.is_ok()).count(),
                1,
                "round {round}"
            );
        }
    }

    #[tokio::test]
    async fn dispatch_recovery_validates_history_but_never_retries_unresolved_actor() {
        let db = db().await;
        let r = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &r.request.id).await;
        let accepted = accept_request(&db, &a).await.unwrap();
        let event = &accepted.authorization_event_id;
        assert_eq!(
            dispatch_disposition(&db, event).await.unwrap(),
            DispatchDisposition::Dispatch
        );
        claim_request(&db, event, &a, "claim", 4).await.unwrap();
        assert_eq!(
            dispatch_disposition(&db, event).await.unwrap(),
            DispatchDisposition::Unresolved
        );
        report_request(
            &db,
            &a.attempt_id,
            "claim",
            "unknown",
            RequestAttemptOutcome::Inconclusive,
            json!({}),
            false,
            5,
        )
        .await
        .unwrap();
        assert_eq!(
            dispatch_disposition(&db, event).await.unwrap(),
            DispatchDisposition::Unresolved
        );
        report_request(
            &db,
            &a.attempt_id,
            "claim",
            "settled",
            RequestAttemptOutcome::Failed,
            json!({}),
            true,
            6,
        )
        .await
        .unwrap();
        assert_eq!(
            dispatch_disposition(&db, event).await.unwrap(),
            DispatchDisposition::Complete
        );
        let next = envelope(&db, &r.request.id).await;
        accept_request(&db, &next).await.unwrap();
        assert_eq!(
            dispatch_disposition(&db, event).await.unwrap(),
            DispatchDisposition::Complete
        );
    }

    #[tokio::test]
    async fn claim_and_report_outbox_failures_roll_back_claim_receipt_and_state() {
        let db = db().await;
        let r = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &r.request.id).await;
        let accepted = accept_request(&db, &a).await.unwrap();
        let event = &accepted.authorization_event_id;
        db.exclusive(|conn|Box::pin(async move {
            conn.execute_batch("CREATE TRIGGER fail_changes BEFORE INSERT ON request_outbox WHEN NEW.kind='changed' BEGIN SELECT RAISE(ABORT,'injected changed failure'); END;").await?;Ok(())
        })).await.unwrap();
        assert!(claim_request(&db, event, &a, "claim", 4).await.is_err());
        let unchanged = get_attempt_by_event(&db, event).await.unwrap().unwrap();
        assert_eq!(unchanged.state, RequestState::Accepted);
        assert!(unchanged.claim_id.is_none());
        db.exclusive(|conn| {
            Box::pin(async move {
                conn.execute_batch("DROP TRIGGER fail_changes;").await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        claim_request(&db, event, &a, "claim", 4).await.unwrap();
        db.exclusive(|conn|Box::pin(async move {
            conn.execute_batch("CREATE TRIGGER fail_wakes BEFORE INSERT ON request_outbox WHEN NEW.kind='wake' BEGIN SELECT RAISE(ABORT,'injected wake failure'); END;").await?;Ok(())
        })).await.unwrap();
        assert!(report_request(
            &db,
            &a.attempt_id,
            "claim",
            "failed",
            RequestAttemptOutcome::Failed,
            json!({}),
            true,
            5
        )
        .await
        .is_err());
        assert_eq!(count(&db, "request_report_receipts").await, 0);
        assert_eq!(
            get_attempt_by_event(&db, event)
                .await
                .unwrap()
                .unwrap()
                .state,
            RequestState::Acting
        );
        assert_eq!(
            get_request(&db, &r.request.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            RequestState::Acting
        );
    }
    #[tokio::test]
    async fn drain_claim_requires_exact_executor_owner_key_and_generation_and_all_nested_fields() {
        let db = db().await;
        let r = file_request(
            &db,
            &input(
                RequestKind::LiftDrain,
                "a",
                Some("cairn://executors/machine"),
            ),
            1,
        )
        .await
        .unwrap();
        let mut a = envelope(&db, &r.request.id).await;
        a.drain = Some(DrainAcceptance {
            executor_id: "machine-id".into(),
            drain_key: "stable-key".into(),
            owner: "operator".into(),
            generation: 3,
            machine_revision: 5,
        });
        let accepted = accept_request(&db, &a).await.unwrap();
        let original = serde_json::to_value(&a).unwrap();
        for (field, value) in [
            ("executor_id", json!("other")),
            ("drain_key", json!("other")),
            ("owner", json!("other")),
            ("generation", json!(4)),
            ("machine_revision", json!(6)),
        ] {
            let mut changed = original.clone();
            changed["drain"][field] = value;
            let changed: RequestAcceptance = serde_json::from_value(changed).unwrap();
            assert!(
                claim_request(&db, &accepted.authorization_event_id, &changed, "claim", 4)
                    .await
                    .is_err(),
                "{field}"
            );
            let mut missing = original.clone();
            missing["drain"].as_object_mut().unwrap().remove(field);
            assert!(
                serde_json::from_value::<RequestAcceptance>(missing).is_err(),
                "missing drain {field}"
            );
        }
        claim_request(&db, &accepted.authorization_event_id, &a, "claim", 4)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn requester_filter_through_withdrawn_member_returns_the_active_cohort_card() {
        let db = db().await;
        let old = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &old.request.id).await;
        let accepted = accept_request(&db, &a).await.unwrap();
        claim_request(&db, &accepted.authorization_event_id, &a, "claim", 4)
            .await
            .unwrap();
        let newer = file_request(&db, &input(RequestKind::Rebuild, "b", None), 5)
            .await
            .unwrap();
        report_request(
            &db,
            &a.attempt_id,
            "claim",
            "failed",
            RequestAttemptOutcome::Failed,
            json!({}),
            true,
            6,
        )
        .await
        .unwrap();
        withdraw_request(&db, &old.request.id, "a", "cairn://p/cairn/t/devops", 7)
            .await
            .unwrap();
        let cards = list_requests(
            &db,
            "default",
            &RequestFilter {
                status: Some(RequestState::Open),
                requester: Some("a".into()),
                ..Default::default()
            },
            Some(50),
        )
        .await
        .unwrap();
        assert_eq!(cards.len(), 1);
        assert_eq!(cards[0].id, newer.request.id);
        assert_eq!(cards[0].state, RequestState::Open);
        assert!(cards[0]
            .requesters
            .iter()
            .any(|c| c.origin_uri == "a" && !c.active));
    }

    #[tokio::test]
    async fn a_request_filed_under_the_flat_spelling_is_found_and_never_filed_twice() {
        const FLAT: &str = "cairn://p/cairn/devops";
        const MARKED: &str = "cairn://p/cairn/t/devops";
        let db = db().await;
        let ask = input(RequestKind::Rebuild, MARKED, None);
        let filed = file_request(&db, &ask, 1).await.unwrap();
        db.execute(
            "UPDATE request_requesters SET origin_uri=?1, wake_destination=?1, owner_uri=?1,
                    filing_key=replace(filing_key, ?2, ?1)",
            params![FLAT, MARKED],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE request_waiting SET uri='cairn://p/cairn/general'",
            (),
        )
        .await
        .unwrap();

        for (requester, waiting) in [
            (Some(MARKED), None),
            (Some(FLAT), None),
            (None, Some("cairn://p/cairn/t/general")),
            (None, Some("cairn://p/cairn/general")),
        ] {
            let cards = list_requests(
                &db,
                "default",
                &RequestFilter {
                    requester: requester.map(Into::into),
                    waiting: waiting.map(Into::into),
                    ..Default::default()
                },
                Some(5),
            )
            .await
            .unwrap();
            assert_eq!(cards.len(), 1, "{requester:?} {waiting:?}");
            assert_eq!(cards[0].requesters[0].origin_uri, MARKED);
            assert_eq!(cards[0].requesters[0].wake_destination, MARKED);
        }

        let again = file_request(&db, &ask, 2).await.unwrap();
        assert_eq!(again.contribution_id, filed.contribution_id);
        let stored = db
            .query_opt_text("SELECT origin_uri FROM request_requesters", ())
            .await
            .unwrap();
        assert_eq!(
            stored.as_deref(),
            Some(FLAT),
            "the filed bytes never change"
        );
    }

    async fn wake_ids(db: &LocalDb) -> std::collections::BTreeSet<String> {
        pending_outbox(db, 200)
            .await
            .unwrap()
            .into_iter()
            .filter(|i| i.kind == "wake")
            .map(|i| i.id)
            .collect()
    }
    async fn assert_new_wakes(
        db: &LocalDb,
        before: &std::collections::BTreeSet<String>,
        expected: usize,
        members: &[String],
        origins: &[&str],
    ) {
        use crate::storage::address_numbers::{number_of, Numbered};
        use std::collections::BTreeSet;
        let mut member_uris = BTreeSet::new();
        for id in members {
            let number = number_of(db, Numbered::OperatorRequest, None, id)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("request {id} has no number"));
            member_uris.insert(format!("cairn://requests/{number}"));
        }
        let wakes: Vec<_> = pending_outbox(db, 200)
            .await
            .unwrap()
            .into_iter()
            .filter(|i| i.kind == "wake" && !before.contains(&i.id))
            .collect();
        assert_eq!(
            wakes.len(),
            expected,
            "one durable intent per routed destination"
        );
        for wake in wakes {
            let ids: BTreeSet<_> = wake.payload["request_ids"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(ids, members.iter().map(String::as_str).collect());
            let uris: BTreeSet<_> = wake.payload["request_uris"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_string())
                .collect();
            assert_eq!(uris, member_uris);
            let actual_origins: BTreeSet<_> = wake.payload["origin_uris"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(actual_origins, origins.iter().copied().collect());
            assert_eq!(
                wake.payload["requests"].as_array().unwrap().len(),
                members.len()
            );
        }
    }
    async fn two_member_cohort(db: &LocalDb) -> OperatorRequest {
        let old = file_request(db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(db, &old.request.id).await;
        let accepted = accept_request(db, &a).await.unwrap();
        claim_request(db, &accepted.authorization_event_id, &a, "old-claim", 4)
            .await
            .unwrap();
        file_request(db, &input(RequestKind::Rebuild, "b", None), 5)
            .await
            .unwrap();
        report_request(
            db,
            &a.attempt_id,
            "old-claim",
            "old-failure",
            RequestAttemptOutcome::Failed,
            json!({}),
            true,
            6,
        )
        .await
        .unwrap();
        let card = get_request(db, &old.request.id).await.unwrap().unwrap();
        assert_eq!(card.member_request_ids.len(), 2);
        card
    }
    async fn watch_edges(db: &LocalDb) -> Vec<(String, RequestSettlement)> {
        pending_outbox(db, 200)
            .await
            .unwrap()
            .into_iter()
            .filter(|intent| intent.kind == FACT_KIND_REQUEST_SETTLED)
            .map(|intent| {
                (
                    intent.request_id,
                    serde_json::from_value(intent.payload).unwrap(),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn exact_member_watch_pins_first_report_not_older_cohort_edges() {
        let db = db().await;
        db.execute(super::super::TEST_PROJECT_SQL, ())
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO jobs(id,project_id,node_name,status,created_at,updated_at)
             VALUES ('early','project','early','running',1,1),
                    ('late','project','late','running',1,1);",
        )
        .await
        .unwrap();
        let card = two_member_cohort(&db).await;
        let member = &card.member_request_ids[1];
        subscribe_settlement(&db, "early", member, "agent", "fixture", 7_000)
            .await
            .unwrap();
        let filing = db.query_one(
            "SELECT occurred_at_ms, json_extract(detail_json, '$.project_id') FROM runner_events
             WHERE kind='request_subscription_filed'",
            (),
            |row| Ok((row.i64(0)?, row.text(1)?)),
        ).await.unwrap();
        assert_eq!(filing, (7_000, "project".into()));
        assert!(watch_edges(&db).await.is_empty());
        let mut a = envelope(&db, member).await;
        a.accepted_at = 8;
        let accepted = accept_request(&db, &a).await.unwrap();
        assert!(watch_edges(&db).await.is_empty());
        fail_unclaimed_request(
            &db,
            &accepted.authorization_event_id,
            &a,
            "new-failure",
            json!({"canary":"REPORT_CANARY","stdout":"OUTPUT_CANARY"}),
            9,
        )
        .await
        .unwrap();
        let pinned = watch_edges(&db).await;
        assert_eq!(pinned.len(), 1);
        assert_eq!(&pinned[0].0, member);
        assert_eq!(pinned[0].1.outcome.as_str(), "failed");
        assert_eq!(
            pinned[0].1.attempt_id.as_deref(),
            Some(a.attempt_id.as_str())
        );
        let payload = serde_json::to_string(&pinned[0].1).unwrap();
        assert!(!payload.contains("CANARY"));
        subscribe_settlement(&db, "late", member, "agent", "fixture", 9_000)
            .await
            .unwrap();
        let key = db
            .query_one(
                "SELECT request_settlement_key FROM wake_subscriptions WHERE job_id='late'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            key, None,
            "an older edge cannot satisfy a late watch on a reopened request"
        );

        let mut b = envelope(&db, member).await;
        b.accepted_at = 10;
        let accepted = accept_request(&db, &b).await.unwrap();
        claim_request(&db, &accepted.authorization_event_id, &b, "new-claim", 11)
            .await
            .unwrap();
        assert_eq!(
            watch_edges(&db).await.len(),
            1,
            "acting is not a settlement"
        );
        report_request(
            &db,
            &b.attempt_id,
            "new-claim",
            "uncertain-report",
            RequestAttemptOutcome::Inconclusive,
            json!({"canary":"REPORT_CANARY"}),
            false,
            12,
        )
        .await
        .unwrap();
        let pinned = watch_edges(&db).await;
        assert_eq!(pinned.len(), 2);
        assert_eq!(&pinned[1].0, member);
        assert_eq!(pinned[1].1.outcome.as_str(), "inconclusive");
        assert_eq!(
            pinned[1].1.attempt_id.as_deref(),
            Some(b.attempt_id.as_str())
        );
    }

    #[tokio::test]
    async fn multi_member_outcomes_wake_each_filer_once_and_acceptance_wakes_nobody() {
        for transition in [
            "accepted",
            "declined",
            "failed",
            "done",
            "unclaimed-refusal",
        ] {
            let db = db().await;
            let card = two_member_cohort(&db).await;
            let members = card.member_request_ids.clone();
            db.execute(super::super::TEST_PROJECT_SQL, ())
                .await
                .unwrap();
            db.execute(
                "INSERT INTO jobs(id,project_id,node_name,status,created_at,updated_at)
                 VALUES ('watch','project','watch','running',1,1)",
                (),
            )
            .await
            .unwrap();
            let named = &members[1];
            subscribe_settlement(&db, "watch", named, "agent", "fixture", 9_000)
                .await
                .unwrap();
            assert!(watch_edges(&db).await.is_empty());
            if transition == "declined" {
                let before = wake_ids(&db).await;
                let (operator, appearance) = proof();
                decline_request(
                    &db,
                    &card.id,
                    card.revision,
                    None,
                    "not now",
                    &operator,
                    &appearance,
                    10,
                )
                .await
                .unwrap();
                assert_new_wakes(&db, &before, 1, &members, &["a", "b"]).await;
                let edges = watch_edges(&db).await;
                assert_eq!(edges.len(), 1);
                assert_eq!(&edges[0].0, named);
                assert_eq!(edges[0].1.outcome.as_str(), "declined");
                continue;
            }
            let mut a = envelope(&db, &card.id).await;
            a.accepted_at = 10;
            let before = wake_ids(&db).await;
            let accepted = accept_request(&db, &a).await.unwrap();
            assert_new_wakes(&db, &before, 0, &members, &["a", "b"]).await;
            assert!(
                watch_edges(&db).await.is_empty(),
                "acceptance is not a settlement"
            );
            if transition == "accepted" {
                continue;
            }
            if transition == "unclaimed-refusal" {
                let before = wake_ids(&db).await;
                fail_unclaimed_request(
                    &db,
                    &accepted.authorization_event_id,
                    &a,
                    "refused",
                    json!({"policy":"changed"}),
                    11,
                )
                .await
                .unwrap();
                assert_new_wakes(&db, &before, 1, &members, &["a", "b"]).await;
                continue;
            }
            let before_claim = wake_ids(&db).await;
            let changed_before = db
                .query_one(
                    "SELECT COUNT(*) FROM request_outbox WHERE kind='changed'",
                    (),
                    |r| r.i64(0),
                )
                .await
                .unwrap();
            claim_request(&db, &accepted.authorization_event_id, &a, "claim", 11)
                .await
                .unwrap();
            assert_eq!(
                wake_ids(&db).await,
                before_claim,
                "acting is a changed event, not another lifecycle wake"
            );
            assert_eq!(
                db.query_one(
                    "SELECT COUNT(*) FROM request_outbox WHERE kind='changed'",
                    (),
                    |r| r.i64(0)
                )
                .await
                .unwrap(),
                changed_before + 2
            );
            let outcome = if transition == "done" {
                RequestAttemptOutcome::Done
            } else {
                RequestAttemptOutcome::Failed
            };
            report_request(
                &db,
                &a.attempt_id,
                "claim",
                "terminal",
                outcome.clone(),
                json!({"verified":true}),
                true,
                12,
            )
            .await
            .unwrap();
            assert_new_wakes(&db, &before_claim, 1, &members, &["a", "b"]).await;
            let edges = watch_edges(&db).await;
            assert_eq!(edges.len(), 1);
            assert_eq!(&edges[0].0, named);
            assert_eq!(edges[0].1.outcome.as_str(), transition);
            assert_eq!(
                edges[0].1.attempt_id.as_deref(),
                Some(a.attempt_id.as_str())
            );
            let after = wake_ids(&db).await;
            report_request(
                &db,
                &a.attempt_id,
                "claim",
                "terminal",
                outcome,
                json!({"verified":true}),
                true,
                12,
            )
            .await
            .unwrap();
            assert_eq!(
                wake_ids(&db).await,
                after,
                "receipt replay cannot add another wake"
            );
        }
    }
    #[tokio::test]
    async fn multi_member_wakes_preserve_distinct_routed_destinations() {
        let db = db().await;
        let card = two_member_cohort(&db).await;
        let mut third = input(RequestKind::Rebuild, "c", None);
        third.contribution.wake_destination = "cairn://p/cairn/t/execution".into();
        third.contribution.owner_uri = "cairn://p/cairn/t/execution".into();
        file_request(&db, &third, 7).await.unwrap();
        let card = get_request(&db, &card.id).await.unwrap().unwrap();
        let before = wake_ids(&db).await;
        let (operator, appearance) = proof();
        decline_request(
            &db,
            &card.id,
            card.revision,
            None,
            "not now",
            &operator,
            &appearance,
            10,
        )
        .await
        .unwrap();
        let wakes: Vec<_> = pending_outbox(&db, 200)
            .await
            .unwrap()
            .into_iter()
            .filter(|i| i.kind == "wake" && !before.contains(&i.id))
            .collect();
        assert_eq!(wakes.len(), 2);
        let destinations: std::collections::BTreeSet<_> = wakes
            .iter()
            .map(|w| w.destination.as_deref().unwrap())
            .collect();
        assert_eq!(
            destinations,
            ["cairn://p/cairn/t/devops", "cairn://p/cairn/t/execution"]
                .into_iter()
                .collect()
        );
        for wake in wakes {
            let origins: Vec<_> = wake.payload["origin_uris"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(
                origins,
                if wake.destination.as_deref() == Some("cairn://p/cairn/t/devops") {
                    vec!["a", "b"]
                } else {
                    vec!["c"]
                }
            );
            assert_eq!(wake.payload["request_ids"].as_array().unwrap().len(), 2);
        }
    }
    #[tokio::test]
    async fn terminal_failure_details_cannot_be_upgraded_to_success() {
        for initial in [
            RequestAttemptOutcome::Failed,
            RequestAttemptOutcome::RolledBack,
            RequestAttemptOutcome::Cancelled,
            RequestAttemptOutcome::Inconclusive,
        ] {
            let db = db().await;
            let rebuild = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
                .await
                .unwrap();
            let a = envelope(&db, &rebuild.request.id).await;
            let accepted = accept_request(&db, &a).await.unwrap();
            claim_request(&db, &accepted.authorization_event_id, &a, "claim", 4)
                .await
                .unwrap();
            let failed = report_request(
                &db,
                &a.attempt_id,
                "claim",
                "initial",
                initial.clone(),
                json!({"liveness":"unknown"}),
                false,
                5,
            )
            .await
            .unwrap();
            assert_eq!(failed.state, RequestState::Failed);
            assert_eq!(failed.outcome, Some(initial.clone()));
            let wakes_before = wake_ids(&db).await;
            let receipts_before = count(&db, "request_report_receipts").await;
            let error = report_request(
                &db,
                &a.attempt_id,
                "claim",
                "upgrade",
                RequestAttemptOutcome::Done,
                json!({"boot":"late-success"}),
                true,
                6,
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("terminal"));
            assert_eq!(
                get_attempt_by_event(&db, &accepted.authorization_event_id)
                    .await
                    .unwrap()
                    .unwrap(),
                failed
            );
            assert_eq!(count(&db, "request_report_receipts").await, receipts_before);
            assert_eq!(wake_ids(&db).await, wakes_before);
            let unfulfilled = get_request(&db, &rebuild.request.id)
                .await
                .unwrap()
                .unwrap();
            assert!(unfulfilled.fulfilled_by_attempt.is_none());
            assert!(unfulfilled
                .requesters
                .iter()
                .all(|c| c.satisfied_by_attempt.is_none()));
            assert_eq!(
                request_gate_state(&db, &rebuild.request.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                RequestState::Failed
            );
            let replay = report_request(
                &db,
                &a.attempt_id,
                "claim",
                "initial",
                initial.clone(),
                json!({"liveness":"unknown"}),
                false,
                5,
            )
            .await
            .unwrap();
            assert_eq!(replay, failed);
            assert_eq!(wake_ids(&db).await, wakes_before);
            let settled = report_request(
                &db,
                &a.attempt_id,
                "claim",
                "settled",
                initial.clone(),
                json!({"fenced":true}),
                true,
                7,
            )
            .await
            .unwrap();
            assert_eq!(settled.state, RequestState::Failed);
            assert_eq!(settled.outcome, Some(initial));
            assert_eq!(
                get_request(&db, &rebuild.request.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                RequestState::Open
            );
        }
    }

    #[tokio::test]
    async fn identical_receipt_replay_is_effect_free_and_changed_bytes_refuse() {
        let db = db().await;
        let rebuild = file_request(&db, &input(RequestKind::Rebuild, "original", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &rebuild.request.id).await;
        let accepted = accept_request(&db, &a).await.unwrap();
        claim_request(&db, &accepted.authorization_event_id, &a, "claim", 4)
            .await
            .unwrap();
        let document = json!({"evidence":{"verified_boot":"boot"},"builtCommit":"c".repeat(40)});
        let done = report_request(
            &db,
            &a.attempt_id,
            "claim",
            "stable",
            RequestAttemptOutcome::Done,
            document.clone(),
            true,
            5,
        )
        .await
        .unwrap();
        assert_eq!(
            get_request(&db, &rebuild.request.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            RequestState::Done
        );
        let mut late_input = input(RequestKind::Rebuild, "late", None);
        late_input.contribution.requirements.commits = vec!["d".repeat(40)];
        let late = file_request(&db, &late_input, 6).await.unwrap();
        assert_ne!(late.request.id, rebuild.request.id);
        let other_acceptance = envelope(&db, &late.request.id).await;
        let other = accept_request(&db, &other_acceptance).await.unwrap();
        let other = claim_request(
            &db,
            &other.authorization_event_id,
            &other_acceptance,
            "claim",
            8,
        )
        .await
        .unwrap();

        let wire_before = db
            .query_one(
                "SELECT report_json FROM request_report_receipts WHERE id='stable'",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap();
        let outbox_before = serde_json::to_value(pending_outbox(&db, 200).await.unwrap()).unwrap();
        let original_before = get_request(&db, &rebuild.request.id)
            .await
            .unwrap()
            .unwrap();
        let late_before = get_request(&db, &late.request.id).await.unwrap().unwrap();
        let replay = report_request(
            &db,
            &a.attempt_id,
            "claim",
            "stable",
            RequestAttemptOutcome::Done,
            document.clone(),
            true,
            9,
        )
        .await
        .unwrap();
        assert_eq!(replay, done);
        let mut changed_report = document.clone();
        changed_report["evidence"]["verified_boot"] = json!("other-boot");
        let mut changed_commit = document.clone();
        changed_commit["builtCommit"] = json!("e".repeat(40));
        for changed in [changed_report, changed_commit] {
            assert!(report_request(
                &db,
                &a.attempt_id,
                "claim",
                "stable",
                RequestAttemptOutcome::Done,
                changed,
                true,
                9
            )
            .await
            .is_err());
        }
        assert!(report_request(
            &db,
            &a.attempt_id,
            "claim",
            "stable",
            RequestAttemptOutcome::Failed,
            document.clone(),
            true,
            9
        )
        .await
        .is_err());
        assert!(report_request(
            &db,
            &a.attempt_id,
            "claim",
            "stable",
            RequestAttemptOutcome::Done,
            document.clone(),
            false,
            9
        )
        .await
        .is_err());
        assert!(report_request(
            &db,
            &a.attempt_id,
            "wrong-claim",
            "stable",
            RequestAttemptOutcome::Done,
            document.clone(),
            true,
            9
        )
        .await
        .is_err());
        assert!(report_request(
            &db,
            &other.id,
            "claim",
            "stable",
            RequestAttemptOutcome::Done,
            document,
            true,
            9
        )
        .await
        .is_err());
        assert_eq!(count(&db, "request_report_receipts").await, 1);
        assert_eq!(
            db.query_one(
                "SELECT report_json FROM request_report_receipts WHERE id='stable'",
                (),
                |r| r.text(0)
            )
            .await
            .unwrap(),
            wire_before
        );
        assert_eq!(
            get_attempt_by_event(&db, &accepted.authorization_event_id)
                .await
                .unwrap()
                .unwrap(),
            done
        );
        assert_eq!(
            get_attempt_by_event(&db, &other.authorization_event_id)
                .await
                .unwrap()
                .unwrap(),
            other
        );
        assert_eq!(
            get_request(&db, &rebuild.request.id)
                .await
                .unwrap()
                .unwrap(),
            original_before
        );
        assert_eq!(
            get_request(&db, &late.request.id).await.unwrap().unwrap(),
            late_before
        );
        assert_eq!(
            serde_json::to_value(pending_outbox(&db, 200).await.unwrap()).unwrap(),
            outbox_before
        );
    }

    async fn digest(db: &LocalDb, columns: &[String]) -> (usize, Vec<u8>) {
        let columns = columns.to_vec();
        use sha2::{Digest, Sha256};
        let sql = format!(
            "SELECT {} FROM authorization_events ORDER BY id",
            columns.join(",")
        );
        db.read(move |c| {
            Box::pin(async move {
                let mut rows = c.query(sql, ()).await?;
                let mut h = Sha256::new();
                let mut n = 0;
                while let Some(r) = rows.next().await? {
                    n += 1;
                    for (i, col) in columns.iter().enumerate() {
                        let v = format!("{:?}", r.get_value(i)?);
                        h.update((col.len() as u64).to_be_bytes());
                        h.update(col.as_bytes());
                        h.update((v.len() as u64).to_be_bytes());
                        h.update(v.as_bytes());
                    }
                }
                Ok((n, h.finalize().to_vec()))
            })
        })
        .await
        .unwrap()
    }
    async fn table_digest(db: &LocalDb, table: &str) -> (usize, Vec<u8>) {
        use sha2::{Digest, Sha256};
        let columns = db
            .query_all(format!("PRAGMA table_info({table})"), (), |r| r.text(1))
            .await
            .unwrap();
        let sql = format!("SELECT {} FROM {table} ORDER BY id", columns.join(","));
        db.read(move |c| {
            let (sql, columns) = (sql.clone(), columns.clone());
            Box::pin(async move {
                let mut rows = c.query(sql, ()).await?;
                let mut h = Sha256::new();
                let mut n = 0;
                while let Some(r) = rows.next().await? {
                    n += 1;
                    for (i, col) in columns.iter().enumerate() {
                        h.update(col.as_bytes());
                        h.update(format!("{:?}", r.get_value(i)?).as_bytes());
                    }
                }
                Ok((n, h.finalize().to_vec()))
            })
        })
        .await
        .unwrap()
    }

    // WHY: the migration fixtures seed old request tables with today's writers, which need
    // this wake column; the request outbox schema under test must stay as it was.
    async fn add_settlement_watch_column(db: &LocalDb) {
        db.exclusive(|conn| {
            Box::pin(async move {
                conn.execute(
                    "ALTER TABLE wake_subscriptions ADD COLUMN request_settlement_key TEXT",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn create_thread_migration_keeps_existing_requests_and_attempts() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open(temp.path().join("migration.db"))
            .await
            .unwrap();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|m| m.name() == "create_thread_requests")
            .unwrap();
        // WHY: today's request writers need columns from these later additive migrations, so
        // they are applied before the fixtures are inserted.
        let early = |m: &&crate::storage::Migration| {
            m.name().ends_with("authorization_events_slot_use")
                || m.name().ends_with("request_contribution_withdrawal")
                || m.name().ends_with("request_requester_appearance")
        };
        let prior = TURSO_MIGRATIONS
            .iter()
            .filter(|m| m.version() < migration.version() || early(m))
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(prior).run(&db).await.unwrap();

        add_settlement_watch_column(&db).await;

        let keyed = |key: &str| {
            let mut filing = input(RequestKind::Rebuild, "cairn://p/cairn/1", None);
            filing.target_identity = key.into();
            filing.coalescing_key = Some(key.into());
            filing
        };
        file_request(&db, &keyed("open"), 1).await.unwrap();
        let acting = file_request(&db, &keyed("acting"), 1)
            .await
            .unwrap()
            .request
            .id;
        let acceptance = envelope(&db, &acting).await;
        let attempt = accept_request(&db, &acceptance).await.unwrap();
        claim_request(
            &db,
            &attempt.authorization_event_id,
            &acceptance,
            "claim",
            4,
        )
        .await
        .unwrap();
        let declined = file_request(&db, &keyed("declined"), 1)
            .await
            .unwrap()
            .request;
        let (operator, appearance) = proof();
        decline_request(
            &db,
            &declined.id,
            declined.revision,
            None,
            "not now",
            &operator,
            &appearance,
            5,
        )
        .await
        .unwrap();

        let tables = [
            "requests",
            "request_cohorts",
            "request_attempts",
            "request_outbox",
            "request_requesters",
        ];
        let mut before = Vec::new();
        for table in tables {
            before.push(table_digest(&db, table).await);
        }
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();
        for (table, was) in tables.iter().zip(before) {
            assert_eq!(table_digest(&db, table).await, was, "{table}");
        }
        assert_eq!(
            get_request(&db, &acting).await.unwrap().unwrap().state,
            RequestState::Acting
        );

        for sql in [
            "DELETE FROM requests".to_string(),
            format!(
                "UPDATE requests SET state='open' WHERE id='{}'",
                declined.id
            ),
        ] {
            assert!(db
                .write(move |c| {
                    let sql = sql.clone();
                    Box::pin(async move {
                        c.execute(sql, ()).await?;
                        Ok(())
                    })
                })
                .await
                .is_err());
        }

        let mut thread = input(RequestKind::CreateThread, "cairn://p/cairn/t/devops", None);
        thread.target = Some("{\"act\":1}".into());
        thread.target_identity = "create_thread:p:-:latency".into();
        thread.coalescing_key = Some("create_thread:p:-:latency".into());
        let filed = file_address_request(&db, &thread, 6).await.unwrap();
        db.execute(
            "ALTER TABLE wake_subscriptions DROP COLUMN request_settlement_key",
            (),
        )
        .await
        .unwrap();
        let later = TURSO_MIGRATIONS
            .iter()
            .filter(|m| m.version() > migration.version() && !early(m))
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(later).run(&db).await.unwrap();
        assert_eq!(
            get_request(&db, &filed.request.id)
                .await
                .unwrap()
                .unwrap()
                .kind,
            RequestKind::CreateThread
        );
        let mut other = thread.clone();
        other.contribution.origin_uri = "cairn://p/cairn/t/harness".into();
        let refused = file_address_request(&db, &other, 7)
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains(&filed.request.uri), "{refused}");
        let request = filed.request.id.clone();
        db.exclusive(move |c| {
            let request = request.clone();
            Box::pin(async move { enqueue_thread_birth_conn(c, &request, json!({}), 8).await })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn journal_check_rebuild_preserves_all_evidence_and_immutability() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open(temp.path().join("migration.db"))
            .await
            .unwrap();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|m| m.name() == "operator_requests")
            .unwrap();
        let prior = TURSO_MIGRATIONS
            .iter()
            .filter(|m| m.version() < migration.version())
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(prior).run(&db).await.unwrap();
        let columns = db
            .query_all(
                "PRAGMA table_info(authorization_events)".to_string(),
                (),
                |r| r.text(1),
            )
            .await
            .unwrap();
        db.exclusive(|c|Box::pin(async move {
            for (id,outcome,nulls) in [("one","direct",false),("two","forbidden",true)] {
                c.execute("INSERT INTO authorization_events(id,scope_key,place_kind,action,scope_json,mutation,summary,outcome,reason,principal_json,audience_json,workspace_id,run_id,request_uri,grant_id,decided_at,actor_principal_json,appearance_snapshot_json) VALUES(?1,'unique-scope','resource','run','{scope}','update','quoted rationale',?2,'unique-reason','{principal}','{audience}','workspace',?3,?4,?5,987654,?6,?7)",
                    params![id,outcome,if nulls{None}else{Some("run")},if nulls{None}else{Some("request")},if nulls{None}else{Some("grant")},if nulls{None}else{Some("{actor}")},if nulls{None}else{Some("{appearance}")}]).await?;
            }
            Ok(())
        })).await.unwrap();
        let before = digest(&db, &columns).await;
        let indexes=db.query_all("SELECT name,sql FROM sqlite_master WHERE type='index' AND tbl_name='authorization_events' AND sql IS NOT NULL ORDER BY name".to_string(),(),|r|Ok((r.text(0)?,r.text(1)?))).await.unwrap();
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(before, digest(&db, &columns).await);
        assert_eq!(before.0, 2);
        let after=db.query_all("SELECT name,sql FROM sqlite_master WHERE type='index' AND tbl_name='authorization_events' AND sql IS NOT NULL ORDER BY name".to_string(),(),|r|Ok((r.text(0)?,r.text(1)?))).await.unwrap();
        fn normalized(s: &str) -> String {
            s.chars()
                .filter(|c| !c.is_whitespace() && *c != '"')
                .collect()
        }
        assert_eq!(
            indexes
                .iter()
                .map(|(n, s)| (n, normalized(s)))
                .collect::<Vec<_>>(),
            after
                .iter()
                .map(|(n, s)| (n, normalized(s)))
                .collect::<Vec<_>>()
        );
        for sql in [
            "UPDATE authorization_events SET summary='mutated'",
            "DELETE FROM authorization_events",
        ] {
            assert!(db
                .write(|c| Box::pin(async move {
                    c.execute(sql, ()).await?;
                    Ok(())
                }))
                .await
                .is_err());
        }
        let added=db.query_one("SELECT COUNT(*) FROM authorization_events WHERE request_acceptance_json IS NOT NULL".to_string(),(),|r|r.i64(0)).await.unwrap();
        assert_eq!(added, 0);
    }

    mod chain {
        use super::*;

        pub(super) const DESTINATION: &str = "cairn://p/cairn/t/devops";

        pub(super) fn landed() -> String {
            "c".repeat(40)
        }

        fn declared(then: Option<RequestKind>) -> FencedCommandAct {
            declared_then(then.map(|kind| {
                assert_eq!(
                    kind,
                    RequestKind::Rebuild,
                    "a `then` request kind is a rebuild"
                );
                ThenList(vec![DeclaredThen::Rebuild])
            }))
        }

        pub(super) fn declared_then(then: Option<ThenList<DeclaredThen>>) -> FencedCommandAct {
            FencedCommandAct {
                executor_id: "exec".into(),
                device_id: "device".into(),
                project_id: "project".into(),
                branch: "main".into(),
                commit: "d".repeat(40),
                cwd: String::new(),
                command: "bun run bumpver --files-only 1.2.4".into(),
                timeout_ms: 60_000,
                node: "cairn://p/cairn/1/1/builder".into(),
                sandbox: None,
                declaration: Some(DeclaredAct {
                    name: "bump".into(),
                    label: "Bump the version".into(),
                    consequence: "lands 1.2.4".into(),
                    params: vec![],
                    defined_by_commit: "d".repeat(40),
                    declaration_digest: "e".repeat(64),
                    lands: Some(DeclaredLands {
                        paths: vec!["package.json".into()],
                        message: "bump 1.2.4".into(),
                    }),
                    then,
                    action: None,
                }),
            }
        }

        #[tokio::test]
        async fn fenced_acceptance_requires_either_a_command_or_a_commandless_action() {
            let db = db().await;
            let mut act = declared(None);
            let command = std::mem::take(&mut act.command);
            let declaration = act.declaration.as_mut().unwrap();
            declaration.lands = None;
            declaration.action = Some(DeclaredPublish {
                kind: "desktopRelease".into(),
                version: "main".into(),
                rehearsal: true,
                channel: None,
                release_version: None,
            });
            let mut acceptance = act_parent(&db, "thread-1", act.clone()).await;
            for (command, declaration, valid) in [
                ("", act.declaration.clone(), true),
                (command.as_str(), act.declaration.clone(), false),
                (" ", act.declaration, false),
                ("", None, false),
                (" ", None, false),
            ] {
                let act = &mut acceptance.fenced_command.as_mut().unwrap().act;
                act.command = command.into();
                act.declaration = declaration;
                acceptance.target = Some(serde_json::to_string(act).unwrap());
                assert_eq!(
                    validate_acceptance(&acceptance).is_ok(),
                    valid,
                    "{command:?}"
                );
            }
        }

        pub(super) async fn landed_parent(
            db: &LocalDb,
            origin: &str,
            then: Option<RequestKind>,
            commit: &str,
        ) -> RequestAcceptance {
            landed_act(db, origin, declared(then), commit).await
        }

        pub(super) async fn landed_act(
            db: &LocalDb,
            origin: &str,
            act: FencedCommandAct,
            commit: &str,
        ) -> RequestAcceptance {
            let a = act_parent(db, origin, act).await;
            let attempt = accept_request(db, &a).await.unwrap();
            land(db, &a, &attempt, commit).await;
            a
        }

        pub(super) async fn declared_parent(
            db: &LocalDb,
            origin: &str,
            then: Option<RequestKind>,
        ) -> RequestAcceptance {
            act_parent(db, origin, declared(then)).await
        }

        pub(super) async fn act_parent(
            db: &LocalDb,
            origin: &str,
            act: FencedCommandAct,
        ) -> RequestAcceptance {
            let encoded = serde_json::to_string(&act).unwrap();
            let mut filing = input(RequestKind::FencedCommand, origin, None);
            filing.target = Some(encoded.clone());
            filing.target_identity = act.executor_id.clone();
            filing.coalescing_key = Some(format!("fenced:{origin}"));
            filing.contribution.requirements = RequestRequirements::default();
            let filed = file_request(db, &filing, 1).await.unwrap();
            let mut a = envelope(db, &filed.request.id).await;
            let device_id = "test-install".to_owned();
            a.operator = PrincipalRef::Machine {
                device_id: device_id.clone(),
            };
            let verification = VerificationRecord::new(
                VerificationMethod::DeviceOwnerAuthentication,
                VerificationStatus::Verified,
                Some(cairn_common::identity::DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
                None,
                None,
                Some(
                    cairn_common::identity::CredentialRef::new("desktop_operator_credential")
                        .unwrap(),
                ),
                VerificationStrength::new("device_owner_authentication").unwrap(),
                1,
                vec![],
            )
            .unwrap();
            let evidence = AppearanceEvidence::new(
                AppearanceTransport::AuthenticatedDesktop,
                Address::Desktop { device_id },
                verification,
                1,
                None,
            )
            .unwrap();
            a.appearance =
                AppearanceSnapshot::new(a.operator.clone(), evidence, vec![], None).unwrap();
            a.target = Some(encoded);
            a.target_identity = act.executor_id.clone();
            a.candidate_commit = None;
            a.base_commit = None;
            a.policy_project_id = None;
            a.fenced_command = Some(FencedCommandAcceptance {
                act,
                witness: ExecutorFloorWitness {
                    connection_generation: 1,
                    executor_build_id: "build".into(),
                    boot_generation: "boot".into(),
                    floor_fingerprint: "f".repeat(64),
                    floor_measured_at_unix_ms: 1,
                },
                scratch_head: None,
            });
            a
        }

        pub(super) async fn land(
            db: &LocalDb,
            a: &RequestAcceptance,
            attempt: &RequestAttempt,
            commit: &str,
        ) {
            claim_request(db, &attempt.authorization_event_id, a, "claim", 4)
                .await
                .unwrap();
            report_request(
                db,
                &a.attempt_id,
                "claim",
                &format!("landed:{}", a.attempt_id),
                RequestAttemptOutcome::Done,
                json!({"evidence":{"landedCommit":commit},"builtCommit":commit}),
                true,
                5,
            )
            .await
            .unwrap();
        }

        pub(super) fn rebuild_input() -> NormalizedRequest {
            let mut filing = input(RequestKind::Rebuild, "unused", None);
            filing.contribution.rationale = "bump landed; rebuild it".into();
            filing
        }

        pub(super) async fn event_of(db: &LocalDb, attempt: &str) -> String {
            get_attempt(db, attempt)
                .await
                .unwrap()
                .unwrap()
                .authorization_event_id
        }

        pub(super) async fn chained(
            db: &LocalDb,
            parent: &RequestAcceptance,
            child: &str,
        ) -> RequestAcceptance {
            let mut c = envelope(db, child).await;
            c.candidate_commit = Some(landed());
            c.base_commit = None;
            c.operator = parent.operator.clone();
            c.appearance = parent.appearance.clone();
            c.chained_from = Some(ChainedFrom {
                parent_attempt_id: parent.attempt_id.clone(),
                parent_authorization_event_id: event_of(db, &parent.attempt_id).await,
                parent_binding_digest: parent.binding.digest.clone(),
            });
            c.accepted_at = 7;
            c
        }

        pub(super) async fn origin_count(db: &LocalDb, origin: &str) -> i64 {
            db.query_one(
                "SELECT COUNT(*) FROM request_requesters WHERE origin_uri=?1",
                params![origin],
                |r| r.i64(0),
            )
            .await
            .unwrap()
        }

        #[tokio::test]
        async fn a_then_list_writes_one_independent_chain_per_element() {
            let db = db().await;
            let act = declared_then(Some(ThenList(vec![
                DeclaredThen::Rebuild,
                DeclaredThen::Publish(DeclaredPublish {
                    kind: "desktopRelease".into(),
                    version: "1.2.4".into(),
                    rehearsal: false,
                    channel: None,
                    release_version: None,
                }),
            ])));
            let parent = landed_act(&db, "a", act, &landed()).await;
            let chains = get_chains(&db, &parent.attempt_id).await.unwrap();
            assert_eq!(
                chains
                    .iter()
                    .map(|chain| (chain.ordinal, chain.kind, chain.state))
                    .collect::<Vec<_>>(),
                [
                    (0, ChainKind::Rebuild, ChainState::Pending),
                    (1, ChainKind::Publication, ChainState::Pending)
                ]
            );
            let mut wakes: Vec<Value> = pending_outbox(&db, 200)
                .await
                .unwrap()
                .into_iter()
                .filter(|o| o.kind == "chain")
                .map(|o| o.payload)
                .collect();
            wakes.sort_by_key(|wake| wake["ordinal"].as_u64());
            assert_eq!(
                wakes,
                [
                    chain_wake(&parent.attempt_id, 0),
                    chain_wake(&parent.attempt_id, 1)
                ]
            );

            assert!(
                file_chained_request(&db, &parent.attempt_id, 1, &rebuild_input(), 6)
                    .await
                    .is_err()
            );
            assert!(settle_chain(
                &db,
                &parent.attempt_id,
                0,
                ChainSettlement::Started {
                    child_uri: "cairn://p/cairn/publish/x".into()
                },
                6
            )
            .await
            .is_err());
            let started = settle_chain(
                &db,
                &parent.attempt_id,
                1,
                ChainSettlement::Started {
                    child_uri: "cairn://p/cairn/publish/pub-1".into(),
                },
                6,
            )
            .await
            .unwrap();
            assert_eq!(started.state, ChainState::Satisfied);
            assert_eq!(
                started.child_uri.as_deref(),
                Some("cairn://p/cairn/publish/pub-1")
            );
            let rebuild = get_chain(&db, &parent.attempt_id, 0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(rebuild.state, ChainState::Pending);
            file_chained_request(&db, &parent.attempt_id, 0, &rebuild_input(), 6)
                .await
                .unwrap();
            let card = get_request(&db, &parent.request_ids[0])
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                card.chains
                    .iter()
                    .map(|link| (
                        link.kind,
                        link.child_uri.clone(),
                        link.child_request_uri.is_some()
                    ))
                    .collect::<Vec<_>>(),
                [
                    (ChainKind::Rebuild, None, true),
                    (
                        ChainKind::Publication,
                        Some("cairn://p/cairn/publish/pub-1".into()),
                        false
                    )
                ]
            );
        }

        #[tokio::test]
        async fn a_done_report_writes_one_chain_row_per_parent_and_per_landed_commit() {
            let db = db().await;
            let parent = landed_parent(&db, "a", Some(RequestKind::Rebuild), &landed()).await;
            let chain = get_chain(&db, &parent.attempt_id, 0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(chain.state, ChainState::Pending);
            assert_eq!(chain.kind, ChainKind::Rebuild);
            assert_eq!(chain.commit, landed());
            assert_eq!(chain.deadline_unix_ms, 5_000 + CHAIN_WINDOW_MS);
            assert_eq!(chain.wake_destinations, [DESTINATION]);
            assert_eq!(chain.child_request_id, None);
            let wakes: Vec<_> = pending_outbox(&db, 200)
                .await
                .unwrap()
                .into_iter()
                .filter(|o| o.kind == "chain")
                .collect();
            assert_eq!(wakes.len(), 1);
            assert_eq!(wakes[0].payload, chain_wake(&parent.attempt_id, 0));

            let attempt = parent.attempt_id.clone();
            let duplicate = db
                .write(move |c| {
                    let attempt = attempt.clone();
                    Box::pin(async move {
                        c.execute("INSERT INTO request_chains(parent_attempt_id,kind,commit_id,deadline_unix_ms,state,wake_destinations_json,created_at,updated_at) VALUES(?1,'rebuild',?2,1,'pending','[]',1,1)", params![attempt, "9".repeat(40)]).await?;
                        Ok(())
                    })
                })
                .await;
            assert!(duplicate.is_err(), "a second row for one parent");

            let again = landed_parent(&db, "b", Some(RequestKind::Rebuild), &landed()).await;
            assert!(get_chain(&db, &again.attempt_id, 0)
                .await
                .unwrap()
                .is_none());
            let plain = landed_parent(&db, "c", None, &"9".repeat(40)).await;
            assert!(get_chain(&db, &plain.attempt_id, 0)
                .await
                .unwrap()
                .is_none());
            assert_eq!(count(&db, "request_chains").await, 1);
            let wakes = pending_outbox(&db, 200)
                .await
                .unwrap()
                .into_iter()
                .filter(|o| o.kind == "chain")
                .count();
            assert_eq!(wakes, 1);
        }

        #[tokio::test]
        async fn a_legacy_parent_credential_does_not_meet_the_child_floor() {
            let db = db().await;
            let mut parent = declared_parent(&db, "legacy", Some(RequestKind::Rebuild)).await;
            (parent.operator, parent.appearance) = proof();
            let attempt = accept_request(&db, &parent).await.unwrap();
            land(&db, &parent, &attempt, &landed()).await;
            let child = file_chained_request(&db, &parent.attempt_id, 0, &rebuild_input(), 6)
                .await
                .unwrap();
            let acceptance = chained(&db, &parent, &child).await;
            let error = accept_chained_request(&db, &acceptance)
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains("recorded verification"), "{error}");
            assert_eq!(
                get_request(&db, &child).await.unwrap().unwrap().state,
                RequestState::Open
            );
        }

        #[tokio::test]
        async fn the_chained_acceptance_is_filed_once_and_journals_its_parent() {
            let db = db().await;
            let parent = landed_parent(&db, "a", Some(RequestKind::Rebuild), &landed()).await;
            let parent_uri =
                cairn_uri::build_request_uri(request_number(&db, &parent.request_ids[0]).await);
            let child = file_chained_request(&db, &parent.attempt_id, 0, &rebuild_input(), 6)
                .await
                .unwrap();
            let replay = file_chained_request(&db, &parent.attempt_id, 0, &rebuild_input(), 6)
                .await
                .unwrap();
            assert_eq!(replay, child);
            assert_eq!(origin_count(&db, &parent_uri).await, 1);
            let card = get_request(&db, &child).await.unwrap().unwrap();
            let ask = card
                .requesters
                .iter()
                .find(|c| c.origin_uri == parent_uri)
                .unwrap();
            assert_eq!(ask.requirements.commits, [landed()]);
            assert_eq!(ask.wake_destination, DESTINATION);
            let parent_card = get_request(&db, &parent.request_ids[0])
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                parent_card.chains,
                [RequestChainLink {
                    parent_attempt_id: parent.attempt_id.clone(),
                    ordinal: 0,
                    kind: ChainKind::Rebuild,
                    commit: landed(),
                    state: ChainState::Pending,
                    deadline_unix_ms: 5_000 + CHAIN_WINDOW_MS,
                    child_request_uri: Some(cairn_uri::build_request_uri(
                        request_number(&db, &child).await
                    )),
                    child_uri: None,
                    refusal: None,
                }]
            );
            assert!(card.chains.is_empty(), "the child started no chain");
            assert!(pending_outbox(&db, 200).await.unwrap().iter().any(|o| {
                o.kind == "reference"
                    && o.request_id == child
                    && o.destination.as_deref() == Some(DESTINATION)
            }));

            let good = chained(&db, &parent, &child).await;
            let mut refused = vec![];
            let mut other_commit = good.clone();
            other_commit.candidate_commit = Some("a".repeat(40));
            refused.push(
                accept_chained_request(&db, &other_commit)
                    .await
                    .unwrap_err(),
            );
            let mut late = good.clone();
            late.accepted_at = (5_000 + CHAIN_WINDOW_MS) / 1000;
            refused.push(accept_chained_request(&db, &late).await.unwrap_err());
            let mut other_operator = good.clone();
            other_operator.appearance = {
                let a = &parent.appearance;
                let evidence = AppearanceEvidence::new(
                    a.evidence().transport,
                    Address::Invoke { origin: None },
                    a.evidence().verification.clone(),
                    2,
                    None,
                )
                .unwrap();
                AppearanceSnapshot::new(a.principal().clone(), evidence, vec![], None).unwrap()
            };
            refused.push(
                accept_chained_request(&db, &other_operator)
                    .await
                    .unwrap_err(),
            );
            let mut other_digest = good.clone();
            other_digest
                .chained_from
                .as_mut()
                .unwrap()
                .parent_binding_digest = "0".repeat(64);
            refused.push(
                accept_chained_request(&db, &other_digest)
                    .await
                    .unwrap_err(),
            );
            for error in &refused {
                assert!(
                    error.to_string().contains("chained acceptance refused"),
                    "{error}"
                );
            }
            assert!(
                accept_request(&db, &good).await.is_err(),
                "the operator path"
            );
            assert_eq!(count(&db, "authorization_events").await, 1);

            let attempt = accept_chained_request(&db, &good).await.unwrap();
            assert_eq!(attempt.acceptance, good);
            assert_eq!(attempt.acceptance.candidate_commit, Some(landed()));
            let journal = authority::list_events(&db, "default", 10).await.unwrap();
            assert_eq!(journal.len(), 2);
            assert_eq!(journal[0].reason, authority::CHAINED_ACCEPTANCE_REASON);
            assert_eq!(journal[0].outcome, "request_accepted");
            assert_eq!(journal[0].request_acceptance, Some(good.clone()));
            assert_eq!(
                journal[0].request_uri,
                Some(format!("cairn://requests/{child}"))
            );
            assert!(journal[0].grant_id.is_none());
            let chain = get_chain(&db, &parent.attempt_id, 0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(chain.state, ChainState::Accepted);
            assert_eq!(
                chain.child_attempt_id.as_deref(),
                Some(good.attempt_id.as_str())
            );
            let outbox = pending_outbox(&db, 200).await.unwrap();
            assert!(outbox
                .iter()
                .any(|o| o.kind == "dispatch" && o.request_id == child));
            assert!(!outbox
                .iter()
                .any(|o| o.kind == "wake" && o.request_id == child));
            assert!(accept_chained_request(&db, &good).await.is_err(), "spent");

            let event = attempt.authorization_event_id.clone();
            claim_request(&db, &event, &good, "child-claim", 8)
                .await
                .unwrap();
            recheck_request(&db, &event, &good, "child-claim")
                .await
                .unwrap();
            db.write(|c| {
                Box::pin(async move {
                    c.execute("UPDATE request_chains SET child_attempt_id='other'", ())
                        .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
            let error = recheck_request(&db, &event, &good, "child-claim")
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("chained acceptance refused"),
                "{error}"
            );
        }

        #[tokio::test]
        async fn a_failed_chained_attempt_returns_the_child_request_to_open() {
            let db = db().await;
            let parent = landed_parent(&db, "a", Some(RequestKind::Rebuild), &landed()).await;
            let child = file_chained_request(&db, &parent.attempt_id, 0, &rebuild_input(), 6)
                .await
                .unwrap();
            let good = chained(&db, &parent, &child).await;
            let attempt = accept_chained_request(&db, &good).await.unwrap();
            claim_request(&db, &attempt.authorization_event_id, &good, "claim", 8)
                .await
                .unwrap();
            report_request(
                &db,
                &good.attempt_id,
                "claim",
                "child-failed",
                RequestAttemptOutcome::Failed,
                json!({"detail":"executor-coverage refused"}),
                true,
                9,
            )
            .await
            .unwrap();
            let card = get_request(&db, &child).await.unwrap().unwrap();
            assert_eq!(card.state, RequestState::Open);
            assert_eq!(
                get_chain(&db, &parent.attempt_id, 0)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                ChainState::Accepted
            );
        }

        async fn forged(
            db: &LocalDb,
            forge: impl FnOnce(&mut RequestAcceptance, &str),
        ) -> (String, RequestAcceptance) {
            let parent = landed_parent(db, "a", Some(RequestKind::Rebuild), &landed()).await;
            let other = landed_parent(db, "b", None, &"9".repeat(40)).await;
            let child = file_chained_request(db, &parent.attempt_id, 0, &rebuild_input(), 6)
                .await
                .unwrap();
            let mut a = chained(db, &parent, &child).await;
            forge(&mut a, &event_of(db, &other.attempt_id).await);
            let (a2, parent_attempt) = (a.clone(), parent.attempt_id.clone());
            let event = db
                .exclusive(move |conn| {
                    let (a, parent_attempt) = (a2.clone(), parent_attempt.clone());
                    Box::pin(async move {
                        let attempt = accept_conn(conn, &a).await?;
                        conn.execute("UPDATE request_chains SET state='accepted',child_attempt_id=?2 WHERE parent_attempt_id=?1", params![parent_attempt, a.attempt_id.clone()]).await?;
                        Ok(attempt.authorization_event_id)
                    })
                })
                .await
                .unwrap();
            (event, a)
        }

        #[tokio::test]
        async fn claim_refuses_a_chained_acceptance_whose_parent_provenance_differs() {
            let db = db().await;
            let (event, a) = forged(&db, |_, _| {}).await;
            claim_request(&db, &event, &a, "claim", 8).await.unwrap();

            type Forge = fn(&mut RequestAcceptance, &str);
            let forgeries: [(&str, Forge); 4] = [
                ("missing parent event", |a, _| {
                    a.chained_from
                        .as_mut()
                        .unwrap()
                        .parent_authorization_event_id = "missing".into()
                }),
                ("another acceptance's event", |a, other| {
                    a.chained_from
                        .as_mut()
                        .unwrap()
                        .parent_authorization_event_id = other.into()
                }),
                ("binding digest", |a, _| {
                    a.chained_from.as_mut().unwrap().parent_binding_digest = "0".repeat(64)
                }),
                ("receipt commit", |a, _| {
                    a.candidate_commit = Some("9".repeat(40))
                }),
            ];
            for (name, forge) in forgeries {
                let db = super::db().await;
                let (event, a) = forged(&db, forge).await;
                let error = claim_request(&db, &event, &a, "claim", 8)
                    .await
                    .unwrap_err();
                assert!(
                    error.to_string().contains("chained acceptance refused"),
                    "{name}: {error}"
                );
                assert_eq!(count(&db, "request_report_receipts").await, 2, "{name}");
            }
        }
    }

    #[tokio::test]
    async fn dropping_bump_version_deletes_its_rows_and_the_store_still_reads() {
        const RETIRED_KIND: &str = "bump_version";
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open(temp.path().join("migration.db"))
            .await
            .unwrap();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|m| m.name() == "drop_bump_version_requests")
            .unwrap();
        // WHY: the store reads columns that later migrations added to these tables; this
        // migration only deletes rows, so the columns survive it.
        let prior = TURSO_MIGRATIONS
            .iter()
            .filter(|m| {
                m.version() < migration.version()
                    || m.name() == "request_outcome_reaches_its_filer"
                    || m.name() == "request_facts_unavailable"
                    || m.name().ends_with("request_chains_publication")
                    || m.name().ends_with("authorization_events_slot_use")
                    || m.name().ends_with("request_contribution_withdrawal")
                    || m.name().ends_with("request_requester_appearance")
            })
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(prior).run(&db).await.unwrap();

        add_settlement_watch_column(&db).await;

        let rebuild = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
            .await
            .unwrap();
        let a = envelope(&db, &rebuild.request.id).await;
        let accepted = accept_request(&db, &a).await.unwrap();
        claim_request(&db, &accepted.authorization_event_id, &a, "claim", 4)
            .await
            .unwrap();
        let report = json!({"built":"a"});
        let done = report_request(
            &db,
            &a.attempt_id,
            "claim",
            "stable",
            RequestAttemptOutcome::Done,
            report.clone(),
            true,
            5,
        )
        .await
        .unwrap();
        let legacy_wire = encode(&json!({
            "outcome":RequestAttemptOutcome::Done,"report":report,"settled":true,"covered":[]
        }))
        .unwrap();
        let rebuild_attempt = a.attempt_id.clone();
        db.exclusive(move |c| {
            let (legacy_wire, rebuild_attempt) = (legacy_wire.clone(), rebuild_attempt.clone());
            Box::pin(async move {
                c.execute(
                    "INSERT INTO request_report_receipts(id,attempt_id,claim_id,report_json,created_at) VALUES('legacy',?1,'claim',?2,5)",
                    params![rebuild_attempt, legacy_wire],
                )
                .await?;
                for statement in [
                    "INSERT INTO request_cohorts(id,workspace_id,coalescing_key,kind,state,created_at,updated_at) VALUES('bump-cohort','default','retired:install',?1,'acting',1,1)",
                    "INSERT INTO requests(id,workspace_id,kind,target,target_identity,coalescing_key,cohort_id,state,created_at,updated_at,current_attempt) VALUES('bump','default',?1,'2.0.0','install','retired:install','bump-cohort','acting',1,1,'bump-attempt')",
                ] {
                    c.execute(statement, params![RETIRED_KIND]).await?;
                }
                for statement in [
                    "INSERT INTO request_cohort_members(cohort_id,request_id) VALUES('bump-cohort','bump')",
                    "INSERT INTO request_requesters(id,request_id,origin_uri,run_id,principal_json,wake_destination,rationale,requirements_json,minimum_target,normalized_target_json,filing_key,active,created_at) VALUES('bump-ask','bump','cairn://p/cairn/1','run','{}','cairn://p/cairn/t/devops','bump it','{\"commits\":[]}','2.0.0','{}','key',1,1)",
                    "INSERT INTO request_waiting(contribution_id,uri) VALUES('bump-ask','cairn://p/cairn/1')",
                    "INSERT INTO request_facts(cohort_id,version,revision,schema_version,observed_at,document_json) VALUES('bump-cohort',1,1,1,1,'{}')",
                    "INSERT INTO authorization_events(id,scope_key,place_kind,action,scope_json,mutation,summary,outcome,reason,principal_json,audience_json,workspace_id,decided_at,actor_principal_json,appearance_snapshot_json,request_acceptance_json) VALUES('bump-event','scope','resource','run','{}','update','accept bump','request_accepted','accepted','{}','{}','default',1,'{}','{}','{\"facts_version\":1}')",
                    "INSERT INTO request_attempts(id,cohort_id,authorization_event_id,acceptance_json,state,claim_id,updated_at) VALUES('bump-attempt','bump-cohort','bump-event','{\"facts_version\":1}','acting','claim',1)",
                    "INSERT INTO request_attempt_members(attempt_id,request_id,contributions_json) VALUES('bump-attempt','bump','[\"bump-ask\"]')",
                    "INSERT INTO request_outbox(id,request_id,kind,payload_json,created_at) VALUES('bump-wake','bump','wake','{}',1)",
                    "INSERT INTO request_report_receipts(id,attempt_id,claim_id,report_json,created_at) VALUES('bump-receipt','bump-attempt','claim','{}',1)",
                ] {
                    c.execute(statement, ()).await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();
        let events_before = count(&db, "authorization_events").await;
        let rebuild_number = request_number(&db, &rebuild.request.id).await;
        let bump_number = request_number(&db, "bump").await;

        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();

        for (table, column, value) in [
            ("request_cohorts", "id", "bump-cohort"),
            ("requests", "id", "bump"),
            ("request_cohort_members", "request_id", "bump"),
            ("request_requesters", "id", "bump-ask"),
            ("request_waiting", "contribution_id", "bump-ask"),
            ("request_facts", "cohort_id", "bump-cohort"),
            ("request_attempts", "id", "bump-attempt"),
            ("request_attempt_members", "attempt_id", "bump-attempt"),
            ("request_outbox", "id", "bump-wake"),
            ("request_report_receipts", "id", "bump-receipt"),
        ] {
            let left = db
                .query_one(
                    format!("SELECT COUNT(*) FROM {table} WHERE {column}='{value}'"),
                    (),
                    |r| r.i64(0),
                )
                .await
                .unwrap();
            assert_eq!(left, 0, "{table}");
        }
        assert_eq!(count(&db, "authorization_events").await, events_before);

        assert_eq!(
            request_number(&db, &rebuild.request.id).await,
            rebuild_number
        );
        let next = file_request(&db, &input(RequestKind::LiftDrain, "b", None), 7)
            .await
            .unwrap();
        assert_eq!(
            request_number(&db, &next.request.id).await,
            rebuild_number.max(bump_number) + 1
        );
        for (kind, name) in [
            ("index", "idx_requests_number"),
            ("trigger", "requests_number"),
            ("trigger", "request_decline_immutable"),
        ] {
            let present = db
                .query_one(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type=?1 AND name=?2",
                    params![kind, name],
                    |r| r.i64(0),
                )
                .await
                .unwrap();
            assert_eq!(present, 1, "{name}");
        }

        let read = get_request(&db, &rebuild.request.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.state, RequestState::Done);
        assert_eq!(
            read.fulfilled_by_attempt.as_deref(),
            Some(a.attempt_id.as_str())
        );
        let listed = list_requests(&db, "default", &RequestFilter::default(), Some(50))
            .await
            .unwrap();
        assert_eq!(
            listed.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            [next.request.id.as_str(), rebuild.request.id.as_str()]
        );
        for receipt in ["stable", "legacy"] {
            let replay = report_request(
                &db,
                &a.attempt_id,
                "claim",
                receipt,
                RequestAttemptOutcome::Done,
                report.clone(),
                true,
                6,
            )
            .await
            .unwrap();
            assert_eq!(replay, done, "{receipt}");
        }

        for sql in [
            "UPDATE request_report_receipts SET claim_id='other'",
            "DELETE FROM request_report_receipts",
            "DELETE FROM request_attempts",
            "DELETE FROM request_attempt_members",
            "DELETE FROM requests",
        ] {
            assert!(
                db.write(|c| Box::pin(async move {
                    c.execute(sql, ()).await?;
                    Ok(())
                }))
                .await
                .is_err(),
                "{sql}"
            );
        }
        assert!(db
            .write(|c| Box::pin(async move {
                c.execute(
                    "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at) VALUES('again','default',?1,'open',1,1)",
                    params![RETIRED_KIND],
                )
                .await?;
                Ok(())
            }))
            .await
            .is_err());
    }

    mod key_proof {
        use super::*;
        use crate::storage::security_key_ceremonies::{
            self as ceremonies, CeremonyContext, CeremonyId, CeremonyState, KeyProof, NewCeremony,
            RequestCeremony, CEREMONY_LIFETIME_MS,
        };
        use crate::storage::security_keys::{
            self as keys, CredentialMaterial, NewSecurityKey, PendingInsert, SecurityKeyId,
            SecurityKeyLabel, UnverifiedAttestation,
        };
        use cairn_common::identity::{
            CredentialRef, SignedCoverage, SignedDigest, DEVICE_OWNER_AUTHENTICATION_ISSUER,
        };
        use cairn_common::security_key::{KeyAlgorithm, PublicKey};

        const INSTALL: &str = "test-install";
        const DESKTOP: &str = "desktop_operator_credential";
        const PROJECTION: SignedCoverage = SignedCoverage::MaterialProjection { version: 1 };

        fn scope() -> SecurityKeyScope {
            SecurityKeyScope::new(INSTALL, DESKTOP).unwrap()
        }

        fn now_ms() -> i64 {
            chrono::Utc::now().timestamp_millis()
        }

        fn desktop(verification: VerificationRecord) -> (PrincipalRef, AppearanceSnapshot) {
            let principal = PrincipalRef::Machine {
                device_id: INSTALL.into(),
            };
            let evidence = AppearanceEvidence::new(
                AppearanceTransport::AuthenticatedDesktop,
                Address::Desktop {
                    device_id: INSTALL.into(),
                },
                verification,
                5,
                None,
            )
            .unwrap();
            (
                principal.clone(),
                AppearanceSnapshot::new(principal, evidence, vec![], None).unwrap(),
            )
        }

        fn device_owner() -> (PrincipalRef, AppearanceSnapshot) {
            desktop(
                VerificationRecord::new(
                    VerificationMethod::DeviceOwnerAuthentication,
                    VerificationStatus::Verified,
                    Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
                    None,
                    None,
                    Some(CredentialRef::new(DESKTOP).unwrap()),
                    VerificationStrength::new("device").unwrap(),
                    5,
                    vec![],
                )
                .unwrap(),
            )
        }

        async fn revoke(db: &LocalDb, key: &SecurityKeyId) {
            let id = key.clone();
            let revoked = db
                .write(move |c| {
                    let id = id.clone();
                    let (principal, appearance) = device_owner();
                    Box::pin(async move {
                        keys::revoke_conn(c, &scope(), &id, &principal, &appearance, 3_000).await
                    })
                })
                .await
                .unwrap();
            assert!(matches!(revoked, keys::Revocation::Revoked(_)));
        }

        async fn enrolled(db: &LocalDb, counter: u32) -> SecurityKeyId {
            let key = NewSecurityKey {
                scope: scope(),
                label: SecurityKeyLabel::new("Desk key").unwrap(),
                material: CredentialMaterial::new(
                    vec![0x55; 32],
                    &PublicKey::Ed25519 { x: [7; 32] }.to_cose(),
                    KeyAlgorithm::Ed25519,
                )
                .unwrap(),
                registration_counter: 0,
                attestation: UnverifiedAttestation::new("packed", [0xab; 16], None).unwrap(),
                created_at_ms: 1_000,
            };
            let PendingInsert::Inserted(id) = keys::insert_pending(db, &key).await.unwrap() else {
                panic!("key not inserted");
            };
            let (principal, appearance) = device_owner();
            let activated = id.clone();
            db.write(move |c| {
                let (id, principal, appearance) =
                    (activated.clone(), principal.clone(), appearance.clone());
                Box::pin(async move {
                    keys::activate_conn(c, &scope(), &id, counter, &principal, &appearance, 2_000)
                        .await
                })
            })
            .await
            .unwrap();
            id
        }

        async fn issued(
            db: &LocalDb,
            a: &RequestAcceptance,
            hash: [u8; 32],
            created_at_ms: i64,
        ) -> CeremonyId {
            let id = CeremonyId::mint();
            ceremonies::prepare(
                db,
                &NewCeremony {
                    id: id.clone(),
                    scope: scope(),
                    signer: ceremonies::CeremonySigner::SecurityKey,
                    context: CeremonyContext::OperatorRequest(RequestCeremony {
                        workspace_id: a.workspace_id.clone(),
                        cohort_id: a.cohort_id.clone(),
                        request_id: a.request_ids[0].clone(),
                        kind: a.kind,
                        target_identity: a.target_identity.clone(),
                        revision: a.revision,
                        facts_version: a.facts_version,
                        coverage: PROJECTION,
                    }),
                    client_data_hash: hash,
                    remote: None,
                    created_at_ms,
                    expires_at_ms: created_at_ms + CEREMONY_LIFETIME_MS,
                },
            )
            .await
            .unwrap();
            id
        }

        fn tapped(
            mut a: RequestAcceptance,
            ceremony: &CeremonyId,
            key: &SecurityKeyId,
            hash: [u8; 32],
            counter: u32,
        ) -> (RequestAcceptance, KeyProofSettlement) {
            let (operator, appearance) = desktop(
                VerificationRecord::security_key_user_presence(
                    ceremony.as_str().into(),
                    CredentialRef::new(key.as_str()).unwrap(),
                    ProofAlgorithm::Ed25519,
                    SignedDigest::new(PROJECTION, hash).unwrap(),
                    now_ms(),
                )
                .unwrap(),
            );
            a.install_id = INSTALL.into();
            a.operator = operator;
            a.appearance = appearance;
            a.attempt_id = id();
            let proof = KeyProof {
                ceremony_id: ceremony.clone(),
                key_id: key.clone(),
                algorithm: KeyAlgorithm::Ed25519.into(),
                user_verified: false,
                sign_count: counter,
                coverage: PROJECTION,
                client_data_hash: hash,
                authenticator_data: vec![0; 37],
                signature: vec![1; 64],
                pq_signature: None,
                verified_at_ms: now_ms(),
            };
            (
                a,
                KeyProofSettlement {
                    scope: scope(),
                    proof,
                },
            )
        }

        async fn state(db: &LocalDb, ceremony: &CeremonyId) -> CeremonyState {
            ceremonies::get(db, &scope(), ceremony)
                .await
                .unwrap()
                .unwrap()
                .state
        }

        async fn high_water(db: &LocalDb, key: &SecurityKeyId) -> u32 {
            keys::active_keys(db, &scope())
                .await
                .unwrap()
                .into_iter()
                .find(|k| &k.id == key)
                .unwrap()
                .sign_count
        }

        async fn nothing_accepted(db: &LocalDb, request: &str) {
            assert_eq!(count(db, "request_attempts").await, 0);
            assert_eq!(count(db, "authorization_events").await, 0);
            assert_eq!(count(db, "security_key_proofs").await, 0);
            assert_eq!(
                get_request(db, request).await.unwrap().unwrap().state,
                RequestState::Open
            );
        }

        #[tokio::test]
        async fn a_tap_settles_one_acceptance_and_a_duplicate_settles_nothing() {
            let db = db().await;
            let filed = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
                .await
                .unwrap();
            let key = enrolled(&db, 3).await;
            let shown = envelope(&db, &filed.request.id).await;
            let hash = [0x42; 32];
            let ceremony = issued(&db, &shown, hash, now_ms()).await;
            let (a, settlement) = tapped(shown.clone(), &ceremony, &key, hash, 9);
            let (b, duplicate) = tapped(shown.clone(), &ceremony, &key, hash, 9);

            assert!(accept_request(&db, &a).await.is_err());
            nothing_accepted(&db, &filed.request.id).await;

            let (first, second) = tokio::join!(
                accept_request_with_key_proof(&db, &a, &settlement),
                accept_request_with_key_proof(&db, &b, &duplicate),
            );
            assert!(first.is_ok() != second.is_ok(), "exactly one settles");
            let (winner, attempt) = match (first, second) {
                (Ok(attempt), _) => (&a, attempt),
                (_, Ok(attempt)) => (&b, attempt),
                _ => unreachable!(),
            };
            assert_eq!(state(&db, &ceremony).await, CeremonyState::Consumed);
            assert_eq!(high_water(&db, &key).await, 9);
            assert_eq!(count(&db, "request_attempts").await, 1);
            assert_eq!(count(&db, "security_key_proofs").await, 1);
            let stored = ceremonies::proof_for_attempt(&db, &winner.attempt_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                stored.authorization_event_id,
                attempt.authorization_event_id
            );
            assert_eq!(stored.proof.ceremony_id, ceremony);

            claim_request(&db, &attempt.authorization_event_id, winner, "claim", 4)
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn a_refused_settlement_rolls_back_the_ceremony_and_the_counter() {
            let db = db().await;
            let filed = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
                .await
                .unwrap();
            let key = enrolled(&db, 10).await;
            let shown = envelope(&db, &filed.request.id).await;
            let hash = [0x24; 32];
            let ceremony = issued(&db, &shown, hash, now_ms()).await;

            for rolled_back in [5, 10] {
                let (a, settlement) = tapped(shown.clone(), &ceremony, &key, hash, rolled_back);
                assert!(accept_request_with_key_proof(&db, &a, &settlement)
                    .await
                    .is_err());
            }
            assert_eq!(state(&db, &ceremony).await, CeremonyState::Open);
            assert_eq!(high_water(&db, &key).await, 10);
            nothing_accepted(&db, &filed.request.id).await;

            db.exclusive(|c| Box::pin(async move {
                c.execute_batch("CREATE TRIGGER reject_dispatch BEFORE INSERT ON request_outbox WHEN NEW.kind='dispatch' BEGIN SELECT RAISE(ABORT,'injected dispatch failure'); END;").await?;
                Ok(())
            }))
            .await
            .unwrap();
            let (a, settlement) = tapped(shown.clone(), &ceremony, &key, hash, 11);
            assert!(accept_request_with_key_proof(&db, &a, &settlement)
                .await
                .is_err());
            assert_eq!(state(&db, &ceremony).await, CeremonyState::Open);
            assert_eq!(high_water(&db, &key).await, 10);
            nothing_accepted(&db, &filed.request.id).await;
            db.exclusive(|c| {
                Box::pin(async move {
                    c.execute_batch("DROP TRIGGER reject_dispatch;").await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

            accept_request_with_key_proof(&db, &a, &settlement)
                .await
                .unwrap();
            assert_eq!(high_water(&db, &key).await, 11);

            let other = file_request(
                &db,
                &NormalizedRequest {
                    workspace_id: "other".into(),
                    coalescing_key: Some("other".into()),
                    ..input(RequestKind::Rebuild, "b", None)
                },
                5,
            )
            .await
            .unwrap();
            let shown = envelope(&db, &other.request.id).await;
            let stale = issued(&db, &shown, hash, now_ms() - CEREMONY_LIFETIME_MS - 1).await;
            let (a, settlement) = tapped(shown, &stale, &key, hash, 0);
            assert!(accept_request_with_key_proof(&db, &a, &settlement)
                .await
                .is_err());
            assert_eq!(count(&db, "security_key_proofs").await, 1);
        }

        #[tokio::test]
        async fn a_consumed_tap_never_settles_another_card() {
            let db = db().await;
            let first = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
                .await
                .unwrap();
            let second = file_request(
                &db,
                &NormalizedRequest {
                    workspace_id: "other".into(),
                    coalescing_key: Some("other".into()),
                    ..input(RequestKind::Rebuild, "b", None)
                },
                2,
            )
            .await
            .unwrap();
            let key = enrolled(&db, 0).await;
            let shown = envelope(&db, &first.request.id).await;
            let hash = [0x77; 32];
            let spent = issued(&db, &shown, hash, now_ms()).await;
            let (a, settlement) = tapped(shown, &spent, &key, hash, 0);
            accept_request_with_key_proof(&db, &a, &settlement)
                .await
                .unwrap();
            assert_eq!(high_water(&db, &key).await, 0);

            let target = envelope(&db, &second.request.id).await;
            let (b, replay) = tapped(target.clone(), &spent, &key, hash, 0);
            assert!(accept_request_with_key_proof(&db, &b, &replay)
                .await
                .is_err());

            let fresh = issued(&db, &target, [0x78; 32], now_ms()).await;
            let (c, moved) = tapped(target, &fresh, &key, hash, 0);
            assert!(accept_request_with_key_proof(&db, &c, &moved)
                .await
                .is_err());
            assert_eq!(state(&db, &fresh).await, CeremonyState::Open);
            assert_eq!(count(&db, "security_key_proofs").await, 1);
            assert_eq!(
                get_request(&db, &second.request.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                RequestState::Open
            );
        }

        #[tokio::test]
        async fn a_key_revoked_before_settlement_settles_nothing() {
            let db = db().await;
            let filed = file_request(&db, &input(RequestKind::Rebuild, "a", None), 1)
                .await
                .unwrap();
            let key = enrolled(&db, 0).await;
            let shown = envelope(&db, &filed.request.id).await;
            let hash = [0x31; 32];
            let ceremony = issued(&db, &shown, hash, now_ms()).await;
            let (a, settlement) = tapped(shown, &ceremony, &key, hash, 4);
            revoke(&db, &key).await;
            assert!(accept_request_with_key_proof(&db, &a, &settlement)
                .await
                .is_err());
            assert_eq!(state(&db, &ceremony).await, CeremonyState::Open);
            nothing_accepted(&db, &filed.request.id).await;
        }

        async fn tapped_parent(
            db: &LocalDb,
            key: &SecurityKeyId,
            then: Option<RequestKind>,
            hash: [u8; 32],
        ) -> (RequestAcceptance, RequestAttempt, CeremonyId) {
            let shown = chain::declared_parent(db, "a", then).await;
            let ceremony = issued(db, &shown, hash, now_ms()).await;
            let (parent, settlement) = tapped(shown, &ceremony, key, hash, 0);
            let attempt = accept_request_with_key_proof(db, &parent, &settlement)
                .await
                .unwrap();
            (parent, attempt, ceremony)
        }

        async fn chained_child(
            db: &LocalDb,
            parent: &RequestAcceptance,
        ) -> (RequestAcceptance, RequestAttempt) {
            let child = file_chained_request(db, &parent.attempt_id, 0, &chain::rebuild_input(), 6)
                .await
                .unwrap();
            let mut good = chain::chained(db, parent, &child).await;
            good.install_id = parent.install_id.clone();
            let attempt = accept_chained_request(db, &good).await.unwrap();
            (good, attempt)
        }

        fn carried(parent: &RequestAttempt, root: &str) -> RequestAcceptance {
            let accepted = &parent.acceptance;
            RequestAcceptance {
                attempt_id: id(),
                binding: ActBinding::fresh(&ActDigest::of("request", |e| {
                    e.field("id", &accepted.attempt_id)
                })),
                shown_facts_version: Some(accepted.facts_version),
                rebound: vec![],
                chained_from: None,
                carried_from: Some(CarriedFrom {
                    parent_attempt_id: accepted.attempt_id.clone(),
                    parent_authorization_event_id: parent.authorization_event_id.clone(),
                    parent_binding_digest: accepted.binding.digest.clone(),
                    root_authorization_event_id: root.into(),
                    reason: CarryReason::RunnerRestart,
                    carried_at: 9,
                }),
                ..accepted.clone()
            }
        }

        async fn misattribute(db: &LocalDb, ceremony: &CeremonyId) {
            let sql = format!(
                "DROP TRIGGER security_key_proofs_no_update; UPDATE security_key_proofs SET attempt_id='unrelated-attempt',authorization_event_id='unrelated-event' WHERE ceremony_id='{}';",
                ceremony.as_str()
            );
            db.exclusive(move |c| {
                let sql = sql.clone();
                Box::pin(async move {
                    c.execute_batch(&sql).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        }

        fn unproven(result: DbResult<()>) {
            let error = result.unwrap_err().to_string();
            assert!(error.contains("no settled proof"), "{error}");
        }

        #[tokio::test]
        async fn a_chained_child_is_proven_by_its_ancestors_tap() {
            let db = db().await;
            let key = enrolled(&db, 0).await;
            let (parent, attempt, ceremony) =
                tapped_parent(&db, &key, Some(RequestKind::Rebuild), [0x51; 32]).await;
            chain::land(&db, &parent, &attempt, &chain::landed()).await;
            let child =
                file_chained_request(&db, &parent.attempt_id, 0, &chain::rebuild_input(), 6)
                    .await
                    .unwrap();
            let mut good = chain::chained(&db, &parent, &child).await;
            good.install_id = parent.install_id.clone();
            let (_, settlement) = tapped(good.clone(), &ceremony, &key, [0x51; 32], 0);
            assert!(accept_request_with_key_proof(&db, &good, &settlement)
                .await
                .is_err());

            let child_attempt = accept_chained_request(&db, &good).await.unwrap();
            let event = child_attempt.authorization_event_id.clone();
            claim_request(&db, &event, &good, "child-claim", 8)
                .await
                .unwrap();
            recheck_request(&db, &event, &good, "child-claim")
                .await
                .unwrap();
            assert_eq!(count(&db, "security_key_proofs").await, 1);
            assert!(ceremonies::proof_for_attempt(&db, &good.attempt_id)
                .await
                .unwrap()
                .is_none());
            let stored = ceremonies::proof_for_attempt(&db, &parent.attempt_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(stored.proof.ceremony_id, ceremony);
            assert_eq!(state(&db, &ceremony).await, CeremonyState::Consumed);

            misattribute(&db, &ceremony).await;
            unproven(
                recheck_request(&db, &event, &good, "child-claim")
                    .await
                    .map(|_| ()),
            );
        }

        #[tokio::test]
        async fn a_carried_acceptance_is_proven_by_its_roots_tap() {
            let db = db().await;
            let key = enrolled(&db, 0).await;
            let (_, root, ceremony) = tapped_parent(&db, &key, None, [0x61; 32]).await;
            let child = carried(&root, &root.authorization_event_id);
            let attempt = carry_attempt(&db, None, &child, 9).await.unwrap();
            claim_request(
                &db,
                &attempt.authorization_event_id,
                &child,
                "carry-claim",
                10,
            )
            .await
            .unwrap();
            assert_eq!(count(&db, "security_key_proofs").await, 1);
            assert!(ceremonies::proof_for_attempt(&db, &child.attempt_id)
                .await
                .unwrap()
                .is_none());
            assert_eq!(
                ceremonies::proof_for_attempt(&db, &root.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .proof
                    .ceremony_id,
                ceremony
            );
            misattribute(&db, &ceremony).await;
            unproven(
                recheck_request(&db, &attempt.authorization_event_id, &child, "carry-claim")
                    .await
                    .map(|_| ()),
            );

            let db = super::db().await;
            let key = enrolled(&db, 0).await;
            let (parent, landed, ceremony) =
                tapped_parent(&db, &key, Some(RequestKind::Rebuild), [0x62; 32]).await;
            chain::land(&db, &parent, &landed, &chain::landed()).await;
            let (_, root) = chained_child(&db, &parent).await;
            let child = carried(&root, &root.authorization_event_id);
            let attempt = carry_attempt(&db, None, &child, 9).await.unwrap();
            claim_request(
                &db,
                &attempt.authorization_event_id,
                &child,
                "carry-claim",
                10,
            )
            .await
            .unwrap();
            recheck_request(&db, &attempt.authorization_event_id, &child, "carry-claim")
                .await
                .unwrap();
            assert_eq!(count(&db, "security_key_proofs").await, 1);
            misattribute(&db, &ceremony).await;
            unproven(
                recheck_request(&db, &attempt.authorization_event_id, &child, "carry-claim")
                    .await
                    .map(|_| ()),
            );
        }
    }
}
