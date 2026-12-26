use cairn_db::turso::params;
use serde_json::Value;

use super::authoring::{canonical_predicates, gate_vocabulary, parse_authored_after};
use super::vocabulary::{GateContext, GateOutcome, GateVocabulary};
use crate::execution::approvals::{
    pending_approval_for_job_conn, pending_approvals_conn, render_until, ApprovalScope,
    PendingApproval, ASK_KIND_ARTIFACT,
};
use crate::orchestrator::Orchestrator;
use crate::routes::TriggerClause;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

pub const EFFECT_RESURFACE: &str = "resurface";

pub const ASK_KIND_QUESTION: &str = "question";

pub const EFFECT_MOOT: &str = "moot";

pub(crate) struct AssessedUntil {
    pub(crate) predicates: Vec<String>,
    pub(crate) rendered: String,
    pub(crate) standing: UntilStanding,
    pub(crate) adjustments: Vec<cairn_common::adjustment::Adjustment>,
}

impl AssessedUntil {
    pub(crate) fn until_json(&self) -> String {
        format!("[{}]", self.predicates.join(","))
    }
}

pub(crate) enum UntilStanding {
    Open,
    AlreadyTrue,
    Never { clause: String, reason: String },
}

pub(crate) async fn assess_until(
    orch: &Orchestrator,
    until: Option<&Value>,
    key: &str,
) -> Result<Option<AssessedUntil>, String> {
    let mut adjustments = Vec::new();
    let mut clauses = parse_authored_after(until, key, &mut adjustments)?;
    if clauses.iter().any(super::authoring::is_query_clause) {
        return Err(format!(
            "{key}: the query fact is only available on execution after gates"
        ));
    }
    if clauses.is_empty() {
        return Ok(None);
    }
    adjustments.extend(super::authoring::adjust_report_resolutions(orch, &mut clauses, key).await);
    let predicates = canonical_predicates(&clauses, key)?;
    let clauses: Vec<TriggerClause> = predicates
        .iter()
        .filter_map(|json| serde_json::from_str(json).ok())
        .collect();
    let vocabulary = gate_vocabulary();
    let ctx = GateContext::new(orch, orch.services.clock.now());
    let mut standing = UntilStanding::AlreadyTrue;
    for clause in &clauses {
        match vocabulary
            .resolve(&ctx, clause)
            .await
            .map_err(|error| error.to_string())?
        {
            GateOutcome::Satisfied => {}
            _ => {
                if let Some(reason) = vocabulary
                    .foreclosed(&ctx, clause)
                    .await
                    .map_err(|error| error.to_string())?
                {
                    standing = UntilStanding::Never {
                        clause: vocabulary.render(clause),
                        reason,
                    };
                    break;
                }
                standing = UntilStanding::Open;
            }
        }
    }
    Ok(Some(AssessedUntil {
        rendered: render_until(&vocabulary, &clauses),
        predicates,
        standing,
        adjustments,
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MootWhen {
    pub until_json: String,
    pub rendered: String,
}

pub async fn question_moot_when(
    orch: &Orchestrator,
    value: &Value,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) -> Result<MootWhen, String> {
    let key = "payload.moot_when";
    let Some(assessed) = assess_until(orch, Some(value), key).await? else {
        return Err(format!(
            "{key} is empty: it names what would make the question moot. e.g. \
             moot_when:[{{fact:\"pr_state\",issue:\"cairn://p/PROJECT/N\",state:\"merged\"}}], or omit it"
        ));
    };
    adjustments.extend(assessed.adjustments.iter().cloned());
    match assessed.standing {
        UntilStanding::Open => Ok(MootWhen {
            until_json: assessed.until_json(),
            rendered: assessed.rendered,
        }),
        UntilStanding::AlreadyTrue => Err(format!(
            "`{}` is already true: the question would be moot as soon as it was asked, so don't ask it",
            assessed.rendered
        )),
        UntilStanding::Never { clause, reason } => Err(format!(
            "`{clause}` can never come true: {reason}. Ask without moot_when, or name \
             something that can still happen."
        )),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_question_condition_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    prompt_id: &str,
    job_id: &str,
    issue_id: Option<&str>,
    moot_when: &MootWhen,
    created_by: Option<&str>,
    now: i64,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO ask_conditions
            (id, ask_kind, ask_id, job_id, issue_id, effect, until_json, created_by, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            uuid::Uuid::new_v4().to_string(),
            ASK_KIND_QUESTION,
            prompt_id,
            job_id,
            issue_id,
            EFFECT_MOOT,
            moot_when.until_json.as_str(),
            created_by,
            now
        ],
    )
    .await
    .map(|_| ())
    .map_err(DbError::from)
}

pub fn deferrable_facts() -> Vec<&'static str> {
    gate_vocabulary().fact_names().into_iter().collect()
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct AskSweepReport {
    pub fired: Vec<(String, &'static str)>,
    pub delivered: Vec<String>,
}

pub fn defer_until(payload: &Value) -> Result<Option<&Value>, String> {
    for other in ["confirmed", "action"] {
        if payload.get(other).is_some() {
            return Err(format!(
                "payload.defer and payload.{other} are mutually exclusive"
            ));
        }
    }
    let defer = payload
        .get("defer")
        .and_then(Value::as_object)
        .ok_or_else(|| "payload.defer must be an object: {until:[gate clause, ...]}".to_string())?;
    if let Some(unknown) = defer.keys().find(|key| key.as_str() != "until") {
        return Err(format!(
            "payload.defer.{unknown} is not a deferral field; the only one is until"
        ));
    }
    Ok(defer.get("until"))
}

pub async fn defer(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    artifact_name: Option<&str>,
    until: Option<&Value>,
    created_by: Option<String>,
    dry_run: bool,
) -> Result<String, String> {
    defer_inner(
        orch,
        db,
        job_id,
        artifact_name,
        until,
        created_by,
        dry_run,
        None,
    )
    .await
}

pub async fn defer_for_remote_operator(
    orch: &Orchestrator,
    job_id: &str,
    artifact_name: Option<&str>,
    until: Option<&Value>,
    appearance: &cairn_common::identity::AppearanceSnapshot,
) -> Result<String, String> {
    crate::execution::checkpoints::check_remote_appearance(appearance)?;
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    defer_inner(
        orch,
        &db,
        job_id,
        artifact_name,
        until,
        Some("operator".into()),
        false,
        Some(appearance),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn defer_inner(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    artifact_name: Option<&str>,
    until: Option<&Value>,
    created_by: Option<String>,
    dry_run: bool,
    appearance: Option<&cairn_common::identity::AppearanceSnapshot>,
) -> Result<String, String> {
    let key = "payload.defer.until";
    let Some(assessed) = assess_until(orch, until, key).await? else {
        return Err(format!(
            "{key} is empty: a deferral names what it waits for. e.g. \
             {{defer:{{until:[{{fact:\"issue_resolution\",issue:\"cairn://p/PROJECT/N\",resolution:\"merged\"}}]}}}}"
        ));
    };

    let job = job_id.to_string();
    let approval = db
        .read(move |conn| {
            let job = job.clone();
            Box::pin(async move { pending_approval_for_job_conn(conn, &job).await })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some(approval) = approval else {
        return Err(
            "nothing to defer: this node has no gated artifact waiting on its approver \
             (it is confirmed, the node ended, or its issue resolved)"
                .to_string(),
        );
    };
    if let Some(name) = artifact_name {
        if approval.output_name.as_deref() != Some(name) && name != "artifact" {
            return Err(format!(
                "{name} is not what waits on its approver here; the pending artifact is {}. \
                 Defer that address instead.",
                approval.artifact_uri
            ));
        }
    }

    let rendered = assessed.rendered.clone();
    match assessed.standing {
        UntilStanding::Open => {}
        UntilStanding::Never { clause, reason } => {
            return Err(format!(
                "`{clause}` can never come true: {reason}. Confirm or continue the artifact \
                 now, or defer on something that can still happen."
            ))
        }
        UntilStanding::AlreadyTrue => {
            return Err(format!(
                "`{rendered}` is already true: confirm or continue {} now rather than deferring it",
                approval.artifact_uri
            ))
        }
    }
    let adjustments = assessed.adjustments.clone();
    if dry_run {
        return Ok(cairn_common::adjustment::with_summary(
            format!("Would defer {} until {rendered}", approval.artifact_uri),
            &adjustments,
        ));
    }

    let now = orch.services.clock.now();
    let until_json = assessed.until_json();
    let condition_id = uuid::Uuid::new_v4().to_string();
    let row = (
        condition_id.clone(),
        approval.artifact_id.clone(),
        approval.job_id.clone(),
        approval.issue_id.clone(),
        until_json,
        created_by,
    );
    let project_id = db
        .write(move |conn| {
            let (id, ask_id, job_id, issue_id, until_json, created_by) = row.clone();
            let appearance = appearance.cloned();
            Box::pin(async move {
                if appearance.is_some()
                    && !pending_approval_for_job_conn(conn, &job_id)
                        .await?
                        .is_some_and(|pending| pending.artifact_id == ask_id)
                {
                    return Err(DbError::internal("The artifact no longer awaits deferral"));
                }
                conn.execute(
                    "UPDATE ask_conditions
                        SET fired_at = ?1, fired_kind = 'superseded',
                            fired_reason = 'deferred again', delivered_at = ?1
                      WHERE ask_kind = ?2 AND ask_id = ?3 AND fired_at IS NULL",
                    params![now, ASK_KIND_ARTIFACT, ask_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO ask_conditions
                        (id, ask_kind, ask_id, job_id, issue_id, effect, until_json, created_by, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    params![
                        id.as_str(),
                        ASK_KIND_ARTIFACT,
                        ask_id.as_str(),
                        job_id.as_str(),
                        issue_id.as_str(),
                        EFFECT_RESURFACE,
                        until_json.as_str(),
                        created_by.as_deref(),
                        now
                    ],
                )
                .await?;
                let _ = cairn_db::stored_status::notifications::review_deferred(conn, &ask_id, &id)
                    .await?;
                crate::transitions::outcome::recompute_issue_status_conn(conn, &issue_id).await?;
                if let Some(appearance) = appearance {
                    crate::execution::checkpoints::record_remote_gate_decision(
                        conn,
                        &job_id,
                        &ask_id,
                        "artifact_deferred",
                        "defer",
                        appearance,
                    )
                    .await?;
                }
                cairn_core_base::storage::query_opt_text_conn(
                    conn,
                    "SELECT project_id FROM jobs WHERE id = ?1",
                    params![job_id.as_str()],
                )
                .await
            })
        })
        .await
        .map_err(|error| format!("failed to record the deferral: {error}"))?;
    announce(orch, &approval.job_id, project_id.as_deref(), "insert");
    super::sweep::notify_gate_evidence_changed();
    Ok(cairn_common::adjustment::with_summary(
        format!(
            "Deferred {} until {rendered}; the approver is woken once when that comes true or \
             can no longer come true",
            approval.artifact_uri
        ),
        &adjustments,
    ))
}

fn announce(orch: &Orchestrator, job_id: &str, project_id: Option<&str>, action: &str) {
    let mut change = crate::notify::ask_condition_db_change(action, job_id, project_id);
    change["priority"] = serde_json::Value::from("urgent");
    let _ = orch.services.emitter.emit("db-change", change);
}

#[doc(hidden)]
pub const OWED_SQL: &str = "SELECT c.id, c.ask_kind, c.ask_id, c.job_id, c.issue_id, c.until_json,
        c.fired_at, c.fired_kind, c.fired_reason, j.project_id
   FROM ask_conditions c
   JOIN jobs j ON j.id = c.job_id
  WHERE c.delivered_at IS NULL
  ORDER BY c.created_at ASC, c.id ASC";

#[derive(Debug, Clone)]
struct OwedCondition {
    id: String,
    ask_kind: String,
    ask_id: String,
    job_id: String,
    issue_id: Option<String>,
    until: Vec<TriggerClause>,
    fired_kind: Option<String>,
    fired_reason: Option<String>,
    project_id: Option<String>,
}

async fn list_owed(db: &LocalDb) -> DbResult<Vec<OwedCondition>> {
    db.query_all(OWED_SQL, (), |row| {
        Ok(OwedCondition {
            id: row.text(0)?,
            ask_kind: row.text(1)?,
            ask_id: row.text(2)?,
            job_id: row.text(3)?,
            issue_id: row.opt_text(4)?,
            until: crate::execution::approvals::parse_until(&row.text(5)?),
            fired_kind: row.opt_i64(6)?.and(row.opt_text(7)?),
            fired_reason: row.opt_text(8)?,
            project_id: row.opt_text(9)?,
        })
    })
    .await
}

pub(crate) async fn sweep_ask_conditions(
    orch: &Orchestrator,
    vocabulary: &GateVocabulary,
    now: i64,
) -> AskSweepReport {
    let mut report = AskSweepReport::default();
    for db in orch.db.all_dbs().await {
        if let Err(error) = sweep_db(orch, &db, vocabulary, now, &mut report).await {
            log::error!("ask-condition sweep failed for a database: {error}");
        }
    }
    report
}

async fn sweep_db(
    orch: &Orchestrator,
    db: &LocalDb,
    vocabulary: &GateVocabulary,
    now: i64,
    report: &mut AskSweepReport,
) -> Result<(), String> {
    let owed = list_owed(db).await.map_err(|error| error.to_string())?;
    if owed.is_empty() {
        return Ok(());
    }
    let job_ids: Vec<String> = owed.iter().map(|row| row.job_id.clone()).collect();
    let pending: Vec<PendingApproval> = db
        .read(move |conn| {
            let scope = ApprovalScope::Jobs(job_ids.clone());
            Box::pin(async move { pending_approvals_conn(conn, &scope).await })
        })
        .await
        .map_err(|error| error.to_string())?;
    let pending_for = |row: &OwedCondition| {
        pending
            .iter()
            .find(|approval| approval.job_id == row.job_id && approval.artifact_id == row.ask_id)
    };
    let ctx = GateContext::new(orch, now);

    for mut row in owed {
        if row.ask_kind == ASK_KIND_QUESTION {
            sweep_question_condition(orch, db, vocabulary, &ctx, row, now, report).await?;
            continue;
        }
        if row.ask_kind != ASK_KIND_ARTIFACT {
            continue;
        }
        let approval = pending_for(&row);
        if row.fired_kind.is_none() {
            let fired = match approval {
                None => Some((
                    "cleared",
                    "the deferred artifact is no longer waiting".to_string(),
                )),
                Some(_) => evaluate(vocabulary, &ctx, &row.until).await?,
            };
            let Some((kind, reason)) = fired else {
                continue;
            };
            if !latch(db, &row.id, kind, &reason, now).await? {
                continue;
            }
            report.fired.push((row.id.clone(), kind));
            announce(orch, &row.job_id, row.project_id.as_deref(), "update");
            row.fired_kind = Some(kind.to_string());
            row.fired_reason = Some(reason);
            if kind == "cleared" {
                report.delivered.push(row.id.clone());
                continue;
            }
        }
        match approval {
            Some(approval) => {
                if deliver(orch, db, &row, approval, vocabulary, now).await? {
                    report.delivered.push(row.id.clone());
                }
            }
            None => {
                stamp_delivered(db, &row.id, now).await?;
                report.delivered.push(row.id.clone());
            }
        }
    }
    Ok(())
}

async fn question_pending(db: &LocalDb, prompt_id: &str) -> Result<bool, String> {
    db.query_opt_text(
        concat!(
            "SELECT p.id FROM prompts p
               JOIN runs r ON r.id = p.run_id
               JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
               LEFT JOIN turns pt ON pt.id = p.turn_id
              WHERE p.id = ?1 AND ",
            cairn_db::pending_question_sql!()
        ),
        (prompt_id.to_string(),),
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| format!("failed to read a question's state: {error}"))
}

#[allow(clippy::too_many_arguments)]
async fn sweep_question_condition(
    orch: &Orchestrator,
    db: &LocalDb,
    vocabulary: &GateVocabulary,
    ctx: &GateContext<'_>,
    mut row: OwedCondition,
    now: i64,
    report: &mut AskSweepReport,
) -> Result<(), String> {
    if row.fired_kind.is_none() {
        let fired = if question_pending(db, &row.ask_id).await? {
            evaluate(vocabulary, ctx, &row.until).await?
        } else {
            Some((
                "cleared",
                "the question no longer waits on the operator".to_string(),
            ))
        };
        let Some((kind, reason)) = fired else {
            return Ok(());
        };
        let kind = if kind == "satisfied" {
            let moot = crate::models::question::PromptResolution::Closed(
                crate::models::question::Closure::Moot {
                    note: None,
                    condition: Some(crate::models::question::MootCondition {
                        id: row.id.clone(),
                        reason: reason.clone(),
                    }),
                },
            );
            match crate::authorization::prompts::resolve_prompt(orch, &row.ask_id, moot, None).await
            {
                Ok(outcome) if outcome.withdrawn.is_none() && !outcome.duplicate => "satisfied",
                Ok(_) => "cleared",
                Err(error) => {
                    log::warn!(
                        "question condition {} came true but the moot could not be recorded: {error}",
                        row.id
                    );
                    return Ok(());
                }
            }
        } else {
            kind
        };
        if !latch(db, &row.id, kind, &reason, now).await? {
            return Ok(());
        }
        report.fired.push((row.id.clone(), kind));
        announce(orch, &row.job_id, row.project_id.as_deref(), "update");
        row.fired_kind = Some(kind.to_string());
        row.fired_reason = Some(reason);
        if kind == "cleared" {
            report.delivered.push(row.id.clone());
            return Ok(());
        }
    }
    match row.fired_kind.as_deref() {
        Some("satisfied") => {
            stamp_delivered(db, &row.id, now).await?;
            report.delivered.push(row.id.clone());
        }
        Some("foreclosed") => {
            if deliver_question_foreclosure(orch, db, &row, now).await? {
                report.delivered.push(row.id.clone());
            }
        }
        _ => {
            stamp_delivered(db, &row.id, now).await?;
            report.delivered.push(row.id.clone());
        }
    }
    Ok(())
}

async fn deliver_question_foreclosure(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &OwedCondition,
    now: i64,
) -> Result<bool, String> {
    let condition_id = row.id.clone();
    let prompt_id = row.ask_id.clone();
    let asker = row.job_id.clone();
    let reason = row
        .fired_reason
        .clone()
        .unwrap_or_else(|| "its cause is gone".to_string());
    let outcome = db
        .write(move |conn| {
            let condition_id = condition_id.clone();
            let prompt_id = prompt_id.clone();
            let asker = asker.clone();
            let reason = reason.clone();
            Box::pin(async move {
                let message_id = super::sweep::wake_message_id("question-foreclosed", &condition_id);
                if super::sweep::wake_already_sent_conn(conn, &message_id).await? {
                    stamp_delivered_conn(conn, &condition_id, now).await?;
                    return Ok(Delivery::Done(None));
                }
                let open = cairn_core_base::storage::query_opt_text_conn(
                    conn,
                    "SELECT uri_segment FROM prompts WHERE id = ?1 AND response IS NULL AND withdrawn_at IS NULL",
                    params![prompt_id.as_str()],
                )
                .await?;
                let Some(segment) = open else {
                    stamp_delivered_conn(conn, &condition_id, now).await?;
                    return Ok(Delivery::Done(None));
                };
                let Some(run) = super::sweep::recipient_run_conn(conn, &asker).await? else {
                    return Ok(Delivery::Owed);
                };
                let address = cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, &asker)
                    .await?
                    .and_then(|home| {
                        crate::authorization::prompts::question_uri_under_home(&home, &segment)
                    })
                    .unwrap_or(segment);
                let content = format!(
                    "Your question {address}'s moot_when can no longer come true: {reason}. \
                     It stays open; withdraw it if it no longer applies."
                );
                super::sweep::send_wake_conn(
                    conn,
                    &asker,
                    &run,
                    &content,
                    &format!("ask-condition:{condition_id}"),
                    &message_id,
                )
                .await?;
                stamp_delivered_conn(conn, &condition_id, now).await?;
                Ok(Delivery::Done(Some(asker)))
            })
        })
        .await
        .map_err(|error| format!("failed to deliver a question's foreclosure: {error}"))?;
    match outcome {
        Delivery::Owed => Ok(false),
        Delivery::Done(recipient) => {
            if let Some(recipient) = recipient {
                super::sweep::nudge_woken(orch, &recipient, "question moot_when foreclosed");
            }
            announce(orch, &row.job_id, row.project_id.as_deref(), "update");
            Ok(true)
        }
    }
}

async fn evaluate(
    vocabulary: &GateVocabulary,
    ctx: &GateContext<'_>,
    until: &[TriggerClause],
) -> Result<Option<(&'static str, String)>, String> {
    if until.is_empty() {
        return Ok(Some((
            "cleared",
            "the deferral names no clause".to_string(),
        )));
    }
    let mut all_true = true;
    for clause in until {
        match vocabulary
            .resolve(ctx, clause)
            .await
            .map_err(|error| error.to_string())?
        {
            GateOutcome::Satisfied => {}
            _ => {
                all_true = false;
                if let Some(reason) = vocabulary
                    .foreclosed(ctx, clause)
                    .await
                    .map_err(|error| error.to_string())?
                {
                    return Ok(Some(("foreclosed", reason)));
                }
            }
        }
    }
    Ok(all_true.then(|| ("satisfied", render_until(vocabulary, until))))
}

async fn latch(
    db: &LocalDb,
    id: &str,
    kind: &'static str,
    reason: &str,
    now: i64,
) -> Result<bool, String> {
    let delivered = (kind == "cleared").then_some(now);
    let id = id.to_string();
    let reason = reason.to_string();
    db.write(|conn| {
        let id = id.clone();
        let reason = reason.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "UPDATE ask_conditions
                        SET fired_at = ?1, fired_kind = ?2, fired_reason = ?3, delivered_at = ?4
                      WHERE id = ?5 AND fired_at IS NULL
                     RETURNING ask_kind, ask_id,
                               (SELECT a.created_at FROM artifacts a WHERE a.id = ask_conditions.ask_id),
                               issue_id",
                    params![now, kind, reason.as_str(), delivered, id.as_str()],
                )
                .await?;
            let latched = match rows.next().await? {
                Some(row) => Some((row.text(0)?, row.text(1)?, row.opt_i64(2)?, row.opt_text(3)?)),
                None => None,
            };
            drop(rows);
            let Some((ask_kind, ask_id, written_at, issue_id)) = latched else {
                return Ok(false);
            };
            if let (ASK_KIND_ARTIFACT, Some(issue_id)) = (ask_kind.as_str(), issue_id.as_deref()) {
                crate::transitions::outcome::recompute_issue_status_conn(conn, issue_id).await?;
            }
            if let (ASK_KIND_ARTIFACT, Some(written_at)) = (ask_kind.as_str(), written_at) {
                use cairn_db::stored_status::notifications as stored;
                let _ = stored::review_deferral_fired(
                    conn,
                    &ask_id,
                    &id,
                    matches!(kind, "satisfied" | "foreclosed"),
                    stored::review_stale_at(written_at),
                )
                .await?;
            }
            Ok(true)
        })
    })
    .await
    .map_err(|error| format!("failed to latch ask condition: {error}"))
}

async fn stamp_delivered(db: &LocalDb, id: &str, now: i64) -> Result<(), String> {
    db.execute(
        "UPDATE ask_conditions SET delivered_at = ?1 WHERE id = ?2 AND delivered_at IS NULL",
        params![now, id],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("failed to stamp ask condition delivered: {error}"))
}

async fn deliver(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &OwedCondition,
    approval: &PendingApproval,
    vocabulary: &GateVocabulary,
    now: i64,
) -> Result<bool, String> {
    let Some(issue_id) = row.issue_id.clone() else {
        stamp_delivered(db, &row.id, now).await?;
        return Ok(true);
    };
    let content = resurface_message(row, approval, vocabulary);
    let condition_id = row.id.clone();
    let outcome = db
        .write(move |conn| {
            let condition_id = condition_id.clone();
            let issue_id = issue_id.clone();
            let content = content.clone();
            Box::pin(async move {
                let message_id = super::sweep::wake_message_id("ask-resurface", &condition_id);
                if super::sweep::wake_already_sent_conn(conn, &message_id).await? {
                    stamp_delivered_conn(conn, &condition_id, now).await?;
                    return Ok(Delivery::Done(None));
                }
                let Some(recipient) =
                    crate::orchestrator::wakes::coordinating_job_for_child(conn, &issue_id).await?
                else {
                    stamp_delivered_conn(conn, &condition_id, now).await?;
                    return Ok(Delivery::Done(None));
                };
                let Some(run) = super::sweep::recipient_run_conn(conn, &recipient).await? else {
                    return Ok(Delivery::Owed);
                };
                super::sweep::send_wake_conn(
                    conn,
                    &recipient,
                    &run,
                    &content,
                    &format!("ask-condition:{condition_id}"),
                    &message_id,
                )
                .await?;
                stamp_delivered_conn(conn, &condition_id, now).await?;
                Ok(Delivery::Done(Some(recipient)))
            })
        })
        .await
        .map_err(|error| format!("failed to deliver an ask re-wake: {error}"))?;
    match outcome {
        Delivery::Owed => {
            log::warn!(
                "deferral {} fired, but its approver has no run to address yet; the wake stays owed",
                row.id
            );
            Ok(false)
        }
        Delivery::Done(recipient) => {
            if let Some(recipient) = recipient {
                super::sweep::nudge_woken(orch, &recipient, "deferred approval");
            }
            announce(orch, &row.job_id, row.project_id.as_deref(), "update");
            Ok(true)
        }
    }
}

enum Delivery {
    Owed,
    Done(Option<String>),
}

async fn stamp_delivered_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
    now: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE ask_conditions SET delivered_at = ?1 WHERE id = ?2 AND delivered_at IS NULL",
        params![now, id],
    )
    .await
    .map(|_| ())
    .map_err(DbError::from)
}

fn resurface_message(
    row: &OwedCondition,
    approval: &PendingApproval,
    vocabulary: &GateVocabulary,
) -> String {
    let uri = &approval.artifact_uri;
    let until = render_until(vocabulary, &row.until);
    let fact = match row.fired_kind.as_deref() {
        Some("foreclosed") => format!(
            "that can never come true: {}",
            row.fired_reason.as_deref().unwrap_or("its cause is gone")
        ),
        _ => "that is now true".to_string(),
    };
    let messages = format!("{}/messages", approval.node_uri);
    format!(
        "The {what} you deferred at {uri} is waiting on you again. It was deferred until \
         {until}, and {fact}.\n\n\
         Decide it now. Either:\n\
         - confirm it: write({{changes:[{{target:\"{uri}\",mode:\"patch\",payload:{{confirmed:true}}}}]}})\n\
         - defer it again on a new cause: write({{changes:[{{target:\"{uri}\",mode:\"patch\",payload:{{defer:{{until:[{{fact:\"issue_resolution\",issue:\"cairn://p/PROJECT/N\",resolution:\"merged\"}}]}}}}}}]}})\n\
         - or continue it with feedback: write({{changes:[{{target:\"{messages}\",mode:\"append\",payload:{{content:\"...\"}}}}]}})",
        what = approval.what(),
    )
}

pub(crate) async fn next_condition_due_after(orch: &Orchestrator, now: i64) -> Option<i64> {
    let vocabulary = gate_vocabulary();
    let mut soonest: Option<i64> = None;
    for db in orch.db.all_dbs().await {
        let rows = db
            .query_all(
                "SELECT until_json FROM ask_conditions WHERE delivered_at IS NULL AND fired_at IS NULL",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap_or_else(|error| {
                log::error!("failed to read open ask conditions for the sweep loop's bound: {error}");
                Vec::new()
            });
        for until in rows {
            for clause in crate::execution::approvals::parse_until(&until) {
                if let Some(due) = vocabulary.next_due_at(&clause).filter(|due| *due > now) {
                    soonest = Some(soonest.map_or(due, |current| current.min(due)));
                }
            }
        }
    }
    soonest
}
