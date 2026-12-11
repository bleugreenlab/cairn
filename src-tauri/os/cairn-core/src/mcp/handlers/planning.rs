//! Communication-related MCP handlers.
//!
//! Handles: ask_user

use crate::agent_process::process::GoalPauseOwner;
use crate::mcp::types::{AskUserPayload, McpCallbackRequest, Question};
use crate::models::question::{Closure, PromptAnswers, PromptResolution, QuestionAnswer};

use crate::models::TurnYieldReason;
use crate::orchestrator::Orchestrator;
use crate::storage::{DbError, DbResult, RowExt};
use cairn_common::ids;
use cairn_db::turso::params;
use serde::Deserialize;
use serde_json::Value;

use super::host_wait_successor::{
    continue_into_host_wait_successor, ensure_host_wait_successor_conn, record_resume_error,
    start_inline_host_wait_successor, HostWaitAnswer, HostWaitContinuation, HostWaitKind,
    HostWaitSuccessor,
};
use super::permission::{
    issue_id_for_run, recompute_issue_status_for_issue, yield_turn_for_host, WithdrawalCause,
};

/// What the agent reads for a question that outlived the inline budget.
///
/// This is the whole agent-visible surface of a durably-suspended question, so
/// it says what actually happened -- the call is continuing -- and never implies
/// anyone declined it. `super::suspension_markers` pins that property.
pub(crate) const PROMPT_SUSPENDED_MARKER: &str =
    "Prompt suspended; resume will continue from the real response.";

/// What an owned-loop backend reads for the same suspension.
pub(crate) const PROMPT_SUSPENDED_OWNED_LOOP_MARKER: &str =
    "Prompt suspended; the run will resume when the user answers.";

// ============================================================================
// Handlers
// ============================================================================

/// Ask the user one or more questions.
///
/// Stores a prompt addressable at `.../questions/{segment}`. A blocking ask
/// (`background` false, the default) yields the current turn and blocks until
/// the user responds, resuming on the prompt_responses broadcast. A
/// non-blocking ask (`background` true, the append's `blocking: false`)
/// inserts the prompt and returns its URI immediately without yielding; the
/// answer becomes observable later through the question's read, and its
/// `?wait` long-poll.
pub async fn ask_questions(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: AskUserPayload,
    background: bool,
    tool_use_id: Option<&str>,
) -> QuestionsOutcome {
    ask_questions_with(
        orch,
        request,
        payload,
        background,
        tool_use_id,
        AskExtras::default(),
    )
    .await
}

/// What an ask carries beside its questions: the asker's `context`, the
/// validated `moot_when` that closes it by itself, and `source`, the URI of a
/// child thread's question this parent's question forwards upward.
#[derive(Debug, Clone, Default)]
pub struct AskExtras {
    pub context: Option<String>,
    pub moot_when: Option<crate::execution::gates::ask_conditions::MootWhen>,
    pub source: Option<String>,
}

/// The prompt a forward's `source` names. Only a canonical question address
/// is read: the value is the asker's, and a home-relative one would resolve
/// against nothing the payload says.
async fn forward_source_prompt(orch: &Orchestrator, uri: &str) -> Result<String, String> {
    let not_a_question = || {
        format!(
            "source takes the canonical URI of a question a child thread of yours asked (cairn://p/PROJECT/YOU/CHILD/questions/q-N, as your Child threads section lists it); {uri} is not one"
        )
    };
    let resource = cairn_uri::parse_uri(uri)
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
        .ok_or_else(not_a_question)?;
    let question = resource.as_question().ok_or_else(not_a_question)?;
    let (prompt_id, _, _) = lookup_prompt_for_node_question(
        orch,
        question.project,
        question.number,
        question.exec_seq,
        &question.node_id,
        question.task_name,
        question.segment,
    )
    .await
    .map_err(|error| format!("source {uri}: {error}"))?;
    Ok(prompt_id)
}

/// Check, inside the asking transaction, that `asker_job` may forward the
/// question `source` (canonical `source_uri`) upward: it is still open, it was
/// asked of the asker's own thread by one of its child threads, and no other
/// forward of it is open. The first step writes the source row, so a
/// concurrent answer or forward of it conflicts with this transaction instead
/// of both committing on a stale read. `Ok(Err(refusal))` refuses the ask.
async fn check_forward_conn(
    conn: &cairn_db::storage::TrackedConnection,
    asker_job: Option<&str>,
    source: &str,
    source_uri: &str,
) -> DbResult<Result<(), String>> {
    let open = conn
        .execute(
            "UPDATE prompts SET source_prompt_id = source_prompt_id
              WHERE id = ?1 AND response IS NULL AND withdrawn_at IS NULL",
            params![source],
        )
        .await?;
    if open == 0 {
        return Ok(Err(format!(
            "source {source_uri} is no longer open: it has been answered or withdrawn, so there is nothing to forward"
        )));
    }
    let mut rows = conn
        .query(
            "SELECT COALESCE(p.job_id, r.job_id) FROM prompts p JOIN runs r ON r.id = p.run_id
              WHERE p.id = ?1",
            params![source],
        )
        .await?;
    let source_job = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    drop(rows);
    let line = match source_job.as_deref() {
        Some(job) => Some(cairn_db::lineage::reporting_line_conn(conn, job).await?),
        None => None,
    };
    let asker = match asker_job {
        Some(job) => cairn_db::lineage::owning_thread_conn(conn, job).await?,
        None => None,
    };
    let asked_of_asker = matches!(
        (&line, &asker),
        (
            Some(cairn_db::lineage::ReportingLine::Parent { parent_thread_id, .. }),
            Some(cairn_db::lineage::OwningThread { thread_id, .. }),
        ) if parent_thread_id == thread_id
    );
    if !asked_of_asker {
        return Ok(Err(format!(
            "source {source_uri} was not asked of you: a thread forwards only a question one of its own child threads asked it (the child's session or a task beneath it)"
        )));
    }
    let mut rows = conn
        .query(
            "SELECT COALESCE(p.job_id, r.job_id), p.uri_segment FROM prompts p
               JOIN runs r ON r.id = p.run_id
              WHERE p.source_prompt_id = ?1 AND p.source_prompt_id IS NOT NULL
                AND p.response IS NULL AND p.withdrawn_at IS NULL
              LIMIT 1",
            params![source],
        )
        .await?;
    let open_forward = match rows.next().await? {
        Some(row) => Some((row.opt_text(0)?, row.opt_text(1)?)),
        None => None,
    };
    drop(rows);
    if let Some((job, segment)) = open_forward {
        let existing = match (job.as_deref(), segment.as_deref()) {
            (Some(job), Some(segment)) => crate::jobs::queries::home_uri_for_job_conn(conn, job)
                .await?
                .and_then(|home| question_uri_under_home(&home, segment)),
            _ => None,
        }
        .unwrap_or_else(|| "another question".to_string());
        return Ok(Err(format!(
            "source {source_uri} is already forwarded by {existing}, which is still open: its answer will reach you; withdraw it first to ask again"
        )));
    }
    Ok(Ok(()))
}

/// `asked_recipient_kind` for a question `job_id` asks now: `thread` when its
/// reporting line is a parent thread, `operator` otherwise. Stamped once, for
/// measurement; routing reads the reporting line itself.
async fn asked_recipient_kind_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: Option<&str>,
) -> DbResult<&'static str> {
    Ok(match job_id {
        Some(job_id) => match cairn_db::lineage::reporting_line_conn(conn, job_id).await? {
            cairn_db::lineage::ReportingLine::Parent { .. } => "thread",
            cairn_db::lineage::ReportingLine::Operator => "operator",
        },
        None => "operator",
    })
}

/// [`ask_questions`] with the ask's context and `moot_when`.
pub async fn ask_questions_with(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: AskUserPayload,
    background: bool,
    tool_use_id: Option<&str>,
    extras: AskExtras,
) -> QuestionsOutcome {
    ask_questions_owned(
        orch,
        request,
        payload,
        background,
        tool_use_id,
        None,
        extras,
    )
    .await
}

/// The question's canonical URI beneath its asker's home: a node's or thread's
/// `.../questions/{segment}`, and a sub-agent task's nested under its parent
/// (`.../{node}/task/{task}/questions/{segment}`), because the task's home
/// already is. The creator's push key, the channel router's ask key and every
/// reader's address are all built here, so they agree by construction rather
/// than by each restating which job shapes nest. `None` when the home has no
/// questions resource the parser resolves: a URI nothing resolves is worse
/// than none.
pub fn question_uri_under_home(home_uri: &str, segment: &str) -> Option<String> {
    let uri = format!("{home_uri}/questions/{segment}");
    let resource = cairn_uri::parse_uri(&uri)?;
    let resolves = cairn_uri::delegate_thread_descendant(resource)
        .ok()?
        .as_question()
        .is_some();
    resolves.then_some(uri)
}

/// What asking returns to the asking call: the text the agent reads and, when
/// the answer arrived inline, the answers keyed by question index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuestionsOutcome {
    pub text: String,
    pub answers: Option<Vec<QuestionAnswer>>,
    /// The question's own URI, for a non-blocking ask.
    pub uri: Option<String>,
    /// The stored prompt's id, for a non-blocking ask: its exact identity,
    /// for a caller that binds the question it raised.
    pub prompt_id: Option<String>,
}

impl From<String> for QuestionsOutcome {
    fn from(text: String) -> Self {
        Self {
            text,
            answers: None,
            uri: None,
            prompt_id: None,
        }
    }
}

/// A recorded resolution as broadcast to an inline waiter: how the question
/// was resolved, its plain rendering, and the framed text the asker reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnsweredPrompt {
    pub resolution: PromptResolution,
    pub rendered: String,
    /// The resolution as the asker reads it, naming the question's URI and
    /// text so it still says which question after compaction.
    pub framed: String,
    pub uri: Option<String>,
}

impl From<AnsweredPrompt> for QuestionsOutcome {
    fn from(answered: AnsweredPrompt) -> Self {
        Self {
            text: answered.framed,
            answers: answered
                .resolution
                .answers()
                .map(|answers| answers.clone().into_answers()),
            uri: answered.uri,
            prompt_id: None,
        }
    }
}

/// The first question's text on one line, cut short, for a framing that has
/// to say which question without restating it.
fn question_line(questions: &[Question]) -> Option<String> {
    const LIMIT: usize = 100;
    let line = questions.first()?.question.lines().next()?.trim();
    if line.is_empty() {
        return None;
    }
    Some(match line.char_indices().nth(LIMIT) {
        Some((cut, _)) => format!("{}…", &line[..cut]),
        None => line.to_string(),
    })
}

/// A resolution as the asker reads it when it reaches them as a message or a
/// tool result: which question (its URI and first line), and how it closed.
pub(crate) fn framed_resolution(
    address: Option<&str>,
    questions: &[Question],
    resolution: &PromptResolution,
    rendered: &str,
    closer: &str,
) -> String {
    let mut subject = match address {
        Some(address) => format!("Your question {address}"),
        None => "Your question".to_string(),
    };
    if let Some(line) = question_line(questions) {
        subject.push_str(&format!(" (\"{line}\")"));
    }
    let with_note = |note: Option<&str>| match note {
        Some(note) => format!(": {note}"),
        None => ".".to_string(),
    };
    match resolution {
        PromptResolution::Answered(_) => {
            let closer = if closer == "the operator" {
                "The operator"
            } else {
                closer
            };
            let subject = subject.replacen("Your question", "your question", 1);
            format!("{closer} answered {subject}:\n\n{rendered}")
        }
        PromptResolution::Closed(Closure::Handled { note }) => format!(
            "{subject} was marked handled by {closer}{}",
            with_note(note.as_deref())
        ),
        PromptResolution::Closed(Closure::Moot {
            condition: Some(condition),
            ..
        }) => format!("{subject} closed itself as moot: {}", condition.reason),
        PromptResolution::Closed(Closure::Moot { note, .. }) => format!(
            "{subject} was closed as moot by {closer}{}",
            with_note(note.as_deref())
        ),
    }
}

/// Who closed a question, as its asker is told: the agent whose home patched
/// the question's resource, or the operator for every operator surface.
fn closer_label(provenance: Option<&crate::turns::queries::ResolutionProvenance>) -> String {
    provenance
        .map(|p| {
            super::permission::answerer_label(p.surface, p.actor.as_deref(), p.provider.as_deref())
        })
        .unwrap_or_else(|| "the question's condition".to_string())
}

/// Create the ordinary Cairn question surface for input requested by an
/// external MCP call. The durable MCP wait owns the answer, so this path never
/// binds a provider tool use and never yields or resumes the asking agent turn.
pub(crate) async fn ask_mcp_questions(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: AskUserPayload,
    mcp_wait_id: &str,
) -> QuestionsOutcome {
    ask_questions_owned(
        orch,
        request,
        payload,
        true,
        None,
        Some(mcp_wait_id),
        AskExtras::default(),
    )
    .await
}

async fn ask_questions_owned(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: AskUserPayload,
    background: bool,
    tool_use_id: Option<&str>,
    mcp_wait_id: Option<&str>,
    extras: AskExtras,
) -> QuestionsOutcome {
    log::info!(
        "Prompting user for cwd={} with {} questions (background={})",
        request.cwd,
        payload.questions.len(),
        background
    );
    // Every answer is keyed by its question's index, so a prompt with no
    // questions could never be answered.
    if payload.questions.is_empty() {
        return "A questions append needs at least one question in payload.questions"
            .to_string()
            .into();
    }
    if let Err(refusal) = crate::models::question::validate_questions(&payload.questions) {
        return refusal.into();
    }

    let services = &orch.services;

    let source = match extras.source.as_deref() {
        Some(uri) => match forward_source_prompt(orch, uri).await {
            Ok(prompt_id) => Some((prompt_id, uri.to_string())),
            Err(refusal) => return refusal.into(),
        },
        None => None,
    };

    // Resolve the run AND its owning database ONCE (CAIRN-2229, mirroring
    // CAIRN-2227's prompt/permission response routing): a team run's rows — the
    // prompt we insert, its yielded turn, the issue we recompute — live WHOLLY in
    // the synced replica. Hardcoding `orch.db.local` here was the live
    // `No run found with id '…~…'` bug: a team run is absent from the private DB,
    // so this first lookup failed before a prompt could ever be stored. Routing
    // is fail-closed (a closed replica errors, never a silent private read); a
    // bare (local) run resolves to the private DB byte-for-byte unchanged.
    let (ctx, owning_db) = match super::run_context::lookup_run_routed(&orch.db, request).await {
        Ok(pair) => pair,
        Err(e) => return e.into(),
    };

    // Look up the run and store prompt in DB
    let (run_id, prompt_id, uri_segment, question_uri, current_turn_id, owns_turn_loop) = {
        // Owned-loop backends (OpenRouter) suspend the turn on a foreground
        // question instead of inline-waiting and entering AwaitingHost.
        let owns_turn_loop = !background && orch.process_state.run_owns_turn_loop(&ctx.run_id);

        let now = chrono::Utc::now().timestamp() as i32;
        let prompt_id = ids::mint_child(&ctx.run_id);
        let questions_json = serde_json::to_string(&payload.questions).unwrap_or_default();
        // Originating `write` tool_use id. Persisted so the slow-path (>45s)
        // resume can attach a synthetic tool_result to the same Question call
        // the fast path resolves inline. A non-blocking ask has already
        // returned its own result, so its answer answers no open call: a stored
        // `tool_use_id` is exactly the fact that one does.
        let request_tool_use_id = if mcp_wait_id.is_some() || background {
            None
        } else {
            tool_use_id
                .map(str::to_string)
                .or_else(|| request.tool_use_id.clone())
        };
        let mcp_wait_id = mcp_wait_id.map(str::to_string);

        // An MCP-owned question belongs to its durable wait, not to the agent's
        // current turn. Leaving turn_id null is what prevents an independent
        // prompt successor even if answer handling regresses.
        let current_turn_id = if mcp_wait_id.is_some() {
            None
        } else {
            orch.process_state.get_current_turn_id(&ctx.run_id)
        };

        let insert_result = owning_db
            .write(|conn| {
                let prompt_id = prompt_id.clone();
                let run_id = ctx.run_id.clone();
                let questions_json = questions_json.clone();
                let current_turn_id = current_turn_id.clone();
                let issue_id = ctx.issue_id.clone();
                let request_tool_use_id = request_tool_use_id.clone();
                let mcp_wait_id = mcp_wait_id.clone();
                let extras = extras.clone();
                let source = source.clone();
                Box::pin(async move {
                    // Stable per-node ordinal: count this node's existing prompts.
                    let mut count_rows = conn
                        .query(
                            "SELECT COUNT(*) FROM prompts p JOIN runs r ON p.run_id = r.id \
                             WHERE r.job_id = (SELECT job_id FROM runs WHERE id = ?1)",
                            (run_id.as_str(),),
                        )
                        .await?;
                    let ordinal = count_rows
                        .next()
                        .await?
                        .and_then(|row| row.i64(0).ok())
                        .unwrap_or(0)
                        + 1;
                    let uri_segment = format!("q-{}", ordinal);

                    // The asking job scopes the prompt for the unique
                    // (job_id, uri_segment) index; its home builds the URI.
                    let mut job_rows = conn
                        .query(
                            "SELECT r.job_id FROM runs r WHERE r.id = ?1",
                            (run_id.as_str(),),
                        )
                        .await?;
                    let job_id = match job_rows.next().await? {
                        Some(row) => row.opt_text(0)?,
                        None => None,
                    };
                    drop(job_rows);

                    if let Some((source, source_uri)) = source.as_ref() {
                        if let Err(refusal) =
                            check_forward_conn(conn, job_id.as_deref(), source, source_uri).await?
                        {
                            return Ok(Err(refusal));
                        }
                    }
                    let asked_recipient_kind =
                        asked_recipient_kind_conn(conn, job_id.as_deref()).await?;

                    let inserted = conn
                        .execute(
                            "
                        INSERT INTO prompts (
                            id, run_id, job_id, questions, response,
                            created_at, answered_at, turn_id, uri_segment, tool_use_id,
                            mcp_wait_id, background, context, asked_recipient_kind,
                            source_prompt_id
                        )
                        SELECT ?1, ?2, ?3, ?4, NULL, ?5, NULL, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13
                        WHERE ?9 IS NULL OR EXISTS (
                            SELECT 1 FROM agent_waits
                            WHERE id = ?9 AND state IN ('pending', 'resolving')
                        )
                        ",
                            params![
                                prompt_id.as_str(),
                                run_id.as_str(),
                                job_id.as_deref(),
                                questions_json.as_str(),
                                now,
                                current_turn_id.as_deref(),
                                uri_segment.as_str(),
                                request_tool_use_id.as_deref(),
                                mcp_wait_id.as_deref(),
                                i64::from(background),
                                extras.context.as_deref(),
                                asked_recipient_kind,
                                source.as_ref().map(|(source, _)| source.as_str())
                            ],
                        )
                        .await?;
                    if mcp_wait_id.is_some() && inserted == 0 {
                        return Err(DbError::internal("MCP continuation wait is not active"));
                    }
                    if inserted > 0 {
                        if let Some(job_id) = job_id.as_deref() {
                            record_question_asked_conn(
                                conn,
                                &prompt_id,
                                job_id,
                                current_turn_id.as_deref(),
                                background && mcp_wait_id.is_none(),
                                i64::from(now),
                            )
                            .await?;
                        }
                    }

                    // Every asker with a home has the question's address: a
                    // thread's beneath its name, a node's beneath its coordinate.
                    let home_uri = match job_id.as_deref() {
                        Some(job_id) => {
                            crate::jobs::queries::home_uri_for_job_conn(conn, job_id).await?
                        }
                        None => None,
                    };
                    let question_uri = home_uri
                        .as_deref()
                        .and_then(|home| question_uri_under_home(home, &uri_segment));
                    // The condition commits with its question, so no sweep ever
                    // sees a question whose moot_when is still to be written.
                    if let Some(moot_when) = extras.moot_when.as_ref() {
                        let Some(job_id) = job_id.as_deref() else {
                            return Err(DbError::internal(
                                "a question with moot_when needs an asking job",
                            ));
                        };
                        crate::execution::gates::ask_conditions::insert_question_condition_conn(
                            conn,
                            &prompt_id,
                            job_id,
                            issue_id.as_deref(),
                            moot_when,
                            home_uri.as_deref(),
                            i64::from(now),
                        )
                        .await?;
                    }

                    // Background prompts never yield the parent turn.
                    let yielded_turn = if !background {
                        if let Some(ref turn_id) = current_turn_id {
                            match yield_turn_for_host(conn, turn_id, TurnYieldReason::UserInput)
                                .await
                            {
                                Ok(yielded) => yielded,
                                Err(e) => {
                                    log::warn!(
                                        "Failed to yield turn {} for prompt: {}",
                                        turn_id,
                                        e
                                    );
                                    false
                                }
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    };

                    if let Some(ref job_id) = job_id {
                        if let Err(e) =
                            crate::transitions::outcome::recompute_job_owner_attention_conn(
                                conn,
                                job_id,
                                issue_id.as_deref(),
                            )
                            .await
                        {
                            log::warn!("Failed to recompute owner attention for {job_id}: {e}");
                        }
                    }

                    Ok(Ok((yielded_turn, uri_segment, question_uri)))
                })
            })
            .await;

        let (yielded_turn, uri_segment, question_uri) = match insert_result {
            Ok(Ok(tuple)) => tuple,
            Ok(Err(refusal)) => return refusal.into(),
            Err(e) => {
                log::error!("Failed to insert prompt: {}", e);
                return format!("Failed to store prompt: {}", e).into();
            }
        };
        // The question exists now; waiting for its answer is not its effect.
        crate::dispatch::note_effect_landed(None, None);
        // A child thread's question was owed to its parent with the prompt
        // (tenet 1510); tell the parent now rather than at the next sweep.
        crate::notifications::parent_wakes::deliver_due_in(
            orch,
            &owning_db,
            chrono::Utc::now().timestamp(),
        )
        .await;
        if extras.moot_when.is_some() {
            // A clock clause moves the sweep's next due instant.
            crate::execution::gates::sweep::notify_gate_evidence_changed();
            let _ = services.emitter.emit(
                "db-change",
                crate::notify::ask_condition_db_change(
                    "insert",
                    &ctx.job_id,
                    Some(&ctx.project_id),
                ),
            );
        }

        // Typed emit: the question is the actionable fact. Build the event
        // with the full question payload inline so the watch long-poll returns
        // it without a follow-up read. The detail URI is the question's own,
        // so a sub-agent task's points at its nested, resolvable address.
        if let (Some(issue_id), Some(detail_uri)) = (ctx.issue_id.as_deref(), question_uri.clone())
        {
            if let Ok(issue_ctx) =
                crate::orchestrator::attention::read_issue_for_attention(&owning_db, issue_id).await
            {
                // Push the question to the issue's watchers (CAIRN-1887): a
                // `wake` + `event` push keyed `question:{issue}`, ref'd to the
                // prompt, excluding the asking node (it is self-suspended on its
                // own question). The legacy emit below still drives `cairn watch`
                // and the desktop toast.
                let issue_uri = issue_ctx.issue_uri();
                match crate::orchestrator::attention_delivery::push_to_issue_watchers(
                    &owning_db,
                    &issue_uri,
                    Some(ctx.job_id.as_str()),
                    &detail_uri,
                    crate::orchestrator::attention_push::Wake::Wake,
                    crate::orchestrator::attention_push::Boundary::Event,
                    &format!("question:{detail_uri}"),
                )
                .await
                {
                    // CAIRN-1889: actively resume each idle watcher so it wakes
                    // now instead of only noticing the question when something
                    // else happens to resume it. `nudge_job_for_urgency` is the
                    // shared resume-ladder primitive (idle -> resume; busy or
                    // self-suspended -> no-op).
                    Ok(recipients) => {
                        orch.notifier.emit_change("attention_pushes");
                        for recipient in &recipients {
                            if let Err(e) = crate::messages::delivery::nudge_job_for_urgency(
                                orch,
                                recipient,
                                crate::messages::queued::DeliveryUrgency::Steer,
                            ) {
                                log::warn!("question push wake failed: {}", e);
                            }
                        }
                    }
                    Err(e) => log::warn!("question push creation failed: {}", e),
                }
                orch.emit_attention_event(crate::orchestrator::AttentionEvent {
                    issue_id: issue_id.to_string(),
                    issue_uri: issue_ctx.issue_uri(),
                    fact: crate::orchestrator::AttentionFact::Question {
                        detail_uri,
                        content: crate::orchestrator::attention::QuestionContent {
                            questions: payload.questions.clone(),
                        },
                    },
                    attention: issue_ctx.attention,
                    status: issue_ctx.status,
                    updated_at: issue_ctx.updated_at,
                    route_provenance: None,
                });
            }
        } else if let Some(issue_id) = ctx.issue_id.as_deref() {
            // Fallback for the rare path where URI components are missing.
            orch.wake_for_issue(issue_id).await;
        }

        // Yield the process for host interaction (foreground only). Owned-loop
        // backends skip AwaitingHost so `should_resume` stays true at answer
        // time; they suspend the turn from the owned loop instead.
        if !background && !owns_turn_loop {
            if let Some(ref turn_id) = current_turn_id {
                orch.process_state.yield_for_host(&ctx.run_id, turn_id);
            }
        }

        if yielded_turn {
            if let Some(turn_id) = current_turn_id.as_deref() {
                let change =
                    crate::notify::turn_db_change_for_id(&owning_db, turn_id, "update").await;
                let _ = services.emitter.emit("db-change", change);
            }
        }

        (
            ctx.run_id,
            prompt_id,
            uri_segment,
            question_uri,
            current_turn_id,
            owns_turn_loop,
        )
    };

    // Emit events for frontend
    let prompt_change =
        crate::notify::prompt_db_change_for_id(&owning_db, &prompt_id, "insert").await;
    let _ = services.emitter.emit("db-change", prompt_change);
    let run_change = crate::notify::run_db_change_for_id(&owning_db, &run_id, "update").await;
    let _ = services.emitter.emit("db-change", run_change);

    if background {
        return QuestionsOutcome {
            text: match &question_uri {
                Some(uri) => format!(
                    "Question '{}' is open at {}; keep working. Its answer reaches you when it is \
                     given, at your next tool call or by resuming you if your turn has ended. \
                     That URI is the question's one home, with its context: point at it \
                     whenever you mention the question.",
                    uri_segment, uri
                ),
                None => format!(
                    "Question '{}' recorded; keep working. Its answer reaches you when it is \
                     given, at your next tool call or by resuming you if your turn has ended.",
                    uri_segment
                ),
            },
            answers: None,
            uri: question_uri,
            prompt_id: Some(prompt_id),
        };
    }

    // Emit run-paused event for frontend to show prompt UI
    let _ = services
        .emitter
        .emit("run-paused", serde_json::json!(&run_id));

    // Owned-loop backends (OpenRouter) never inline-wait: there is no warm
    // process, so a resume cold-restarts the turn regardless. Suspend now and let
    // the answer drive a fresh resumed turn. The DB turn was already yielded above
    // so a successor can form; we deliberately did not enter AwaitingHost, keeping
    // `should_resume` true at answer time.
    if owns_turn_loop {
        orch.process_state
            .request_suspend(&run_id, cairn_models::turn::SuspendKind::Prompt);
        return PROMPT_SUSPENDED_OWNED_LOOP_MARKER.to_string().into();
    }

    // The suspension below parks only the exact turn yielded above, never
    // whatever the process serves when the budget expires.
    let turn_owner = current_turn_id
        .as_deref()
        .and_then(|turn_id| orch.process_state.capture_turn_owner(&run_id, turn_id));

    // Block waiting for user response (like the permission wait does)
    let mut rx = orch.prompt_responses.subscribe();
    let prompt_id_clone = prompt_id.clone();

    // Keep a short inline fast-path, then durably suspend the run before the
    // surrounding callback/session budget expires.
    let result = tokio::time::timeout(
        cairn_common::callback_contract::INLINE_DURABLE_WAIT_BUDGET,
        async {
            loop {
                match rx.recv().await {
                    Ok((resp_prompt_id, answered)) => {
                        if resp_prompt_id == prompt_id_clone {
                            return Ok(answered);
                        }
                        // Not our prompt, keep waiting
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err("Channel closed");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        // Missed some messages, keep going
                        continue;
                    }
                }
            }
        },
    )
    .await;

    match result {
        Ok(Ok(answered)) => {
            // The answer minted its `prompt_response` successor (pending) before
            // it broadcast; the inline waiter is the one owner that starts it,
            // because this process continues the provider turn.
            if let Some(ref pred_turn_id) = current_turn_id {
                if let Err(error) = start_inline_host_wait_successor(
                    orch,
                    &owning_db,
                    &run_id,
                    pred_turn_id,
                    turn_owner.as_ref(),
                    HostWaitKind::Question,
                )
                .await
                {
                    record_resume_error(
                        orch,
                        &owning_db,
                        HostWaitKind::Question,
                        &prompt_id,
                        &error,
                    )
                    .await;
                    let delivered =
                        queue_lost_answer(orch, &owning_db, &run_id, &prompt_id, &answered.framed)
                            .await;
                    return format!(
                        "The answer was recorded, but this inline call no longer owns its continuation: {error}. {delivered}"
                    ).into();
                }
            }
            let _ = &question_uri;

            // Run stays Live — no status change needed on prompt response.
            // The successor turn handles the semantic state change.

            let changed_issue = match issue_id_for_run(&owning_db, &run_id).await {
                Ok(Some(issue_id)) => {
                    if let Err(e) = recompute_issue_status_for_issue(&owning_db, &issue_id).await {
                        log::warn!("Failed to recompute issue status {}: {}", issue_id, e);
                    }
                    // Answer recorded — attention likely cleared; wake `watch`.
                    orch.wake_for_issue(&issue_id).await;
                    crate::issues::crud::get(&owning_db, &issue_id)
                        .await
                        .ok()
                        .flatten()
                }
                Ok(None) => None,
                Err(e) => {
                    log::warn!("Failed to look up issue for run {}: {}", run_id, e);
                    None
                }
            };
            let run_change =
                crate::notify::run_db_change_for_id(&owning_db, &run_id, "update").await;
            let _ = services.emitter.emit("db-change", run_change);
            if let Some(issue) = changed_issue.as_ref() {
                let _ = services
                    .emitter
                    .emit("db-change", crate::notify::issue_db_change(issue, "update"));
            }

            QuestionsOutcome {
                prompt_id: Some(prompt_id.clone()),
                ..answered.into()
            }
        }
        Ok(Err(msg)) => {
            log::warn!("Prompt wait channel ended for run {}: {}", run_id, msg);
            crate::orchestrator::lifecycle::suspend_run_for_durable_wait_after_handoff(
                orch,
                &run_id,
                "prompt_wait_suspended",
                turn_owner,
                GoalPauseOwner::UserInput {
                    request_id: prompt_id.clone(),
                },
            );
            PROMPT_SUSPENDED_MARKER.to_string().into()
        }
        Err(_) => {
            crate::orchestrator::lifecycle::suspend_run_for_durable_wait_after_handoff(
                orch,
                &run_id,
                "prompt_wait_suspended",
                turn_owner,
                GoalPauseOwner::UserInput {
                    request_id: prompt_id.clone(),
                },
            );
            PROMPT_SUSPENDED_MARKER.to_string().into()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptAnswerOutcome {
    pub duplicate: bool,
    pub response: String,
    /// `answered`, `handled` or `moot`: the resolution this call recorded, or
    /// for a duplicate the one already recorded.
    pub form: &'static str,
    /// The question had been withdrawn when this answer reached it: what the
    /// answer surface shows instead of an acknowledgement. Nothing was
    /// recorded, replayed, or resumed.
    pub withdrawn: Option<String>,
    /// How the answer reached the asking job, reported apart from the answer
    /// itself: the answer is recorded whatever this says. `None` when no
    /// delivery was needed -- an inline waiter took it, a durable MCP wait owns
    /// it, or it was a duplicate.
    pub continuation: Option<HostWaitContinuation>,
}

impl PromptAnswerOutcome {
    fn withdrawn(cause: Option<WithdrawalCause>) -> Self {
        Self {
            duplicate: false,
            response: String::new(),
            form: "withdrawn",
            withdrawn: Some(withdrawn_question_notice(cause)),
            continuation: None,
        }
    }

    /// What an answer surface says about a recorded, non-duplicate answer to
    /// question `segment`. The answer is always reported as applied; how it
    /// reached the job is said beside it, never in place of it.
    pub fn answered_summary(&self, segment: &str) -> String {
        let done = match self.form {
            "handled" => format!("Marked question {segment} handled"),
            "moot" => format!("Closed question {segment} as moot"),
            _ => format!("Answered question {segment}"),
        };
        match &self.continuation {
            None | Some(HostWaitContinuation::Driven) => done,
            Some(HostWaitContinuation::Queued) => {
                format!("{done}; the job was busy, so the answer was queued for its next turn")
            }
            Some(HostWaitContinuation::AtNextToolBoundary) => format!(
                "{done}; the agent is mid-turn and receives the answer at its next tool call"
            ),
            Some(HostWaitContinuation::AfterCurrentWait) => format!(
                "{done}; the agent is waiting on something else and receives the answer when \
                 it continues"
            ),
            Some(HostWaitContinuation::Refused { reason }) => {
                format!("{done} (recorded), but the job could not continue: {reason}")
            }
        }
    }

    /// What an answer surface says about a duplicate: which resolution won.
    pub fn duplicate_summary(&self, segment: &str) -> String {
        match self.form {
            "handled" => format!("Question {segment} was already marked handled"),
            "moot" => format!("Question {segment} was already closed as moot"),
            _ => format!("Question {segment} was already answered"),
        }
    }
}

/// What every answer surface says to an answer that arrived after its question
/// was withdrawn. Mirrors the permission wording.
pub fn withdrawn_question_notice(cause: Option<WithdrawalCause>) -> String {
    let cause = cause
        .map(WithdrawalCause::sentence)
        .unwrap_or("its recorded cause could not be read");
    format!(
        "This question was withdrawn before it was answered: {cause}. Your answer was not \
         recorded, nothing was replayed, and no turn was started."
    )
}

/// The notification-center entry for a prompt just inserted for `job_id` on
/// `turn_id`: waiting on the operator while that turn is the job's current one
/// and not cancelled and the job is live, or, `background`, while the job is.
async fn record_question_asked_conn(
    conn: &cairn_db::storage::TrackedConnection,
    prompt_id: &str,
    job_id: &str,
    turn_id: Option<&str>,
    background: bool,
    at: i64,
) -> DbResult<()> {
    use cairn_db::stored_status::notifications as stored;
    let Some(job) = stored::job_facts(conn, job_id).await? else {
        return Ok(());
    };
    let on_current_turn = turn_id.is_some() && turn_id == job.current_turn_id.as_deref();
    let _ = stored::question_asked(
        conn,
        &stored::Cause {
            source_id: prompt_id,
            project_id: &job.project_id,
            job_id: Some(job_id),
            turn_id,
            issue_id: job.issue_id.as_deref(),
            at,
        },
        on_current_turn,
        background,
    )
    .await?;
    if let Some(turn_id) = turn_id {
        let mut rows = conn
            .query(
                "SELECT 1 FROM turns WHERE id = ?1 AND state = 'cancelled'",
                params![turn_id],
            )
            .await?;
        let cancelled = rows.next().await?.is_some();
        drop(rows);
        if cancelled {
            let _ = stored::turn_cancelled(conn, turn_id, true).await?;
        }
    }
    if job.ended() {
        let _ = stored::job_liveness(conn, job_id, false).await?;
    }
    Ok(())
}

/// Withdraw a pending question: it stops being pending everywhere, a later
/// answer is refused with `cause` rather than recorded, and every open forward
/// of it closes as moot ([`moot_open_forwards_conn`]). Reports whether this
/// call withdrew it (an answered or already-withdrawn row is left alone) and
/// the forwards it mooted, for the caller to deliver once this commits.
pub(crate) async fn withdraw_prompt_conn(
    conn: &cairn_db::storage::TrackedConnection,
    prompt_id: &str,
    cause: WithdrawalCause,
    now: i64,
    process_state: &crate::agent_process::process::AgentProcessState,
) -> DbResult<(bool, MootedForwards)> {
    let stored_cause = withdrawal_cause_text(cause)?;
    let changed = conn
        .execute(
            "UPDATE prompts SET withdrawn_at = ?2, withdrawn_cause = ?3
              WHERE id = ?1 AND response IS NULL AND withdrawn_at IS NULL",
            params![prompt_id, now, stored_cause],
        )
        .await?;
    if changed == 0 {
        return Ok((false, MootedForwards::default()));
    }
    let _ = cairn_db::stored_status::notifications::question_closed(conn, prompt_id, now).await?;
    let mut rows = conn
        .query(
            "SELECT r.job_id FROM prompts p JOIN runs r ON p.run_id = r.id WHERE p.id = ?1",
            params![prompt_id],
        )
        .await?;
    let job_id = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    drop(rows);
    if let Some(job_id) = job_id {
        crate::transitions::outcome::recompute_job_thread_attention_conn(conn, &job_id).await?;
    }
    let forwards = moot_open_forwards_conn(
        conn,
        prompt_id,
        SourceEnding::Withdrawn(cause),
        ENDED_BY_CAIRN,
        now,
        process_state,
    )
    .await?;
    Ok((true, forwards))
}

/// Withdraw every pending blocking question raised on one of `job_id`'s
/// turns, mooting each one's open forwards as [`withdraw_prompt_conn`] does. A
/// question owned by an MCP wait has no turn and is left to that wait; a
/// non-blocking question belongs to the job rather than the turn, so stopping
/// the work leaves it (and any forward of it) open for whoever continues the
/// job. Reports how many it withdrew and the forwards to deliver.
pub async fn withdraw_job_prompts_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    cause: WithdrawalCause,
    now: i64,
    process_state: &crate::agent_process::process::AgentProcessState,
) -> DbResult<(u64, MootedForwards)> {
    let stored_cause = withdrawal_cause_text(cause)?;
    let mut rows = conn
        .query(
            "UPDATE prompts SET withdrawn_at = ?2, withdrawn_cause = ?3
              WHERE response IS NULL AND withdrawn_at IS NULL AND background = 0
                AND turn_id IN (SELECT id FROM turns WHERE job_id = ?1)
             RETURNING id",
            params![job_id, now, stored_cause],
        )
        .await?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await? {
        ids.push(row.text(0)?);
    }
    drop(rows);
    let mut forwards = MootedForwards::default();
    for id in &ids {
        let _ = cairn_db::stored_status::notifications::question_closed(conn, id, now).await?;
        forwards.extend(
            moot_open_forwards_conn(
                conn,
                id,
                SourceEnding::Withdrawn(cause),
                ENDED_BY_CAIRN,
                now,
                process_state,
            )
            .await?,
        );
    }
    let withdrawn = ids.len() as u64;
    if withdrawn > 0 {
        crate::transitions::outcome::recompute_job_thread_attention_conn(conn, job_id).await?;
    }
    Ok((withdrawn, forwards))
}

fn withdrawal_cause_text(cause: WithdrawalCause) -> DbResult<String> {
    serde_json::to_value(cause)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .ok_or_else(|| DbError::internal("withdrawal cause did not serialize to a string"))
}

/// The withdrawal recorded on a question: `None` when it is not withdrawn,
/// `Some(None)` when it is but the cause cannot be read.
async fn prompt_withdrawal_conn(
    conn: &cairn_db::storage::TrackedConnection,
    prompt_id: &str,
) -> DbResult<Option<Option<WithdrawalCause>>> {
    let mut rows = conn
        .query(
            "SELECT withdrawn_cause FROM prompts WHERE id = ?1 AND withdrawn_at IS NOT NULL",
            params![prompt_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let cause = row
        .opt_text(0)?
        .and_then(|cause| serde_json::from_value(serde_json::Value::String(cause)).ok());
    Ok(Some(cause))
}

/// What recording an answer did.
enum PromptRecord {
    Recorded(Box<PromptResume>),
    /// The question was withdrawn first; nothing was written.
    Withdrawn(Option<WithdrawalCause>),
}

#[derive(Debug, Clone)]
struct PromptResume {
    run_id: String,
    mcp_wait_id: Option<String>,
    session_id: Option<String>,
    predecessor_turn_id: Option<String>,
    /// What the answer did to the asking turn's lineage, decided in the
    /// transaction that recorded it. `None` for a duplicate, an MCP-owned
    /// question, a question with no asking turn, or a non-blocking question whose
    /// turn another wait holds.
    successor: Option<HostWaitSuccessor>,
    job_id: Option<String>,
    issue_id: Option<String>,
    /// Set only for a blocking ask: the call the answer is the result of.
    tool_use_id: Option<String>,
    duplicate: bool,
    /// The ask did not suspend its turn, so no inline waiter is ever this answer's.
    background: bool,
    /// The answer committed with a queued row for the asker, delivered this way.
    boundary_delivery: Option<crate::messages::queued::Delivery>,
    /// For a duplicate, the resolution already recorded.
    recorded: Option<String>,
    question_uri: Option<String>,
    /// What the asker reads: [`framed_resolution`].
    framed: String,
}

#[derive(Debug, Deserialize)]
struct PromptAnswerPayload {
    answer: Option<String>,
    answers: Option<Vec<PromptAnswerEntry>>,
}

/// An `answers[]` element. A bare string is accepted as shorthand for a
/// free-form answer at its array position, matching the leniency of the
/// single-question `answer` shorthand.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum PromptAnswerEntry {
    Text(String),
    Item(PromptAnswerItem),
}

impl PromptAnswerEntry {
    /// Resolve into a concrete item, using the array `position` as the index
    /// for the bare-string shorthand.
    fn into_item(self, position: usize) -> PromptAnswerItem {
        match self {
            PromptAnswerEntry::Text(text) => PromptAnswerItem {
                index: position,
                header: None,
                selection: None,
                selections: None,
                text: Some(text),
            },
            PromptAnswerEntry::Item(item) => item,
        }
    }
}

#[derive(Debug, Deserialize)]
struct PromptAnswerItem {
    index: usize,
    header: Option<String>,
    selection: Option<String>,
    selections: Option<Vec<String>>,
    text: Option<String>,
}

/// `payload.<key>` as a resolution flag: `true` asks for it; absent, null or
/// `false` does not.
fn resolution_flag(payload: &Value, key: &str) -> Result<bool, String> {
    match payload.get(key) {
        None | Some(Value::Null) | Some(Value::Bool(false)) => Ok(false),
        Some(Value::Bool(true)) => Ok(true),
        Some(_) => Err(format!("payload.{key} is true or omitted")),
    }
}

/// Normalize a resolution payload: an answer (`answer` or `answers[]`),
/// `{handled:true, note?}`, or `{moot:true, note?}`. Exactly one form.
pub(crate) fn normalize_prompt_resolution_payload(
    questions: &[Question],
    payload: &Value,
) -> Result<PromptResolution, String> {
    let answering = payload.get("answer").is_some() || payload.get("answers").is_some();
    let handled = resolution_flag(payload, "handled")?;
    let moot = resolution_flag(payload, "moot")?;
    let forms: Vec<&str> = [
        (answering, "answer/answers"),
        (handled, "handled:true"),
        (moot, "moot:true"),
    ]
    .into_iter()
    .filter_map(|(given, name)| given.then_some(name))
    .collect();
    if forms.len() > 1 {
        return Err(format!(
            "a question resolves one way: answer or answers, handled:true, or moot:true; this \
             payload gives {}",
            forms.join(" and ")
        ));
    }
    let note = match payload.get("note") {
        None | Some(Value::Null) => None,
        Some(Value::String(note)) => Some(note.trim()).filter(|note| !note.is_empty()),
        Some(_) => return Err("payload.note is a string".to_string()),
    }
    .map(str::to_string);
    if handled {
        return Ok(PromptResolution::Closed(Closure::Handled { note }));
    }
    if moot {
        return Ok(PromptResolution::Closed(Closure::Moot {
            note,
            condition: None,
        }));
    }
    if !answering {
        return Err(
            "payload.answer or payload.answers is required (or handled:true or moot:true)"
                .to_string(),
        );
    }
    let (payload, _) = canonical_prompt_answer_payload(payload)?;
    normalize_prompt_answer_payload(questions, &payload).map(PromptResolution::Answered)
}

/// Resolve alternate answer spellings before validation, retaining every byte
/// of rationale text. A prompt-level note is unambiguous only for one answer.
pub fn canonical_prompt_answer_payload(
    payload: &Value,
) -> Result<(Value, Vec<cairn_common::adjustment::Adjustment>), String> {
    use cairn_common::adjustment::Adjustment;
    let mut payload = payload.clone();
    let mut adjustments = Vec::new();
    if payload.get("handled").and_then(Value::as_bool) == Some(true)
        || payload.get("moot").and_then(Value::as_bool) == Some(true)
    {
        return Ok((payload, adjustments));
    }
    if payload.get("answer").is_some_and(|value| !value.is_null())
        && payload.get("answers").is_some_and(|value| !value.is_null())
    {
        return Err("give answer or answers, not both".to_string());
    }
    if payload.get("answer").is_some_and(Value::is_object) {
        let mut answer = payload["answer"].clone();
        if let Some(object) = answer.as_object_mut() {
            object.entry("index").or_insert(Value::from(0));
        }
        payload.as_object_mut().unwrap().remove("answer");
        payload["answers"] = serde_json::json!([answer]);
        adjustments.push(Adjustment::new(
            "payload.answer",
            "an answer object",
            "payload.answers[0]",
            "an object shorthand answers question index 0",
        ));
    }
    let note = match payload.get("note") {
        None | Some(Value::Null) => return Ok((payload, adjustments)),
        Some(Value::String(note)) if note.trim().is_empty() => return Ok((payload, adjustments)),
        Some(Value::String(note)) => note.clone(),
        Some(_) => return Err("payload.note is a string".to_string()),
    };
    let answers = payload.get_mut("answers").and_then(Value::as_array_mut)
        .filter(|answers| answers.len() == 1)
        .ok_or("payload.note with an answer needs exactly one answers[] item; put text beside each selection for multiple answers")?;
    let answer = answers[0]
        .as_object_mut()
        .ok_or("payload.note needs an answer object; use {index, selection, text}")?;
    let text = match answer.get("text") {
        None | Some(Value::Null) => note,
        Some(Value::String(text)) if text.trim().is_empty() => note,
        Some(Value::String(text)) => format!("{text}\n\n{note}"),
        Some(_) => return Err("answer text is a string".to_string()),
    };
    answer.insert("text".to_string(), Value::String(text));
    payload.as_object_mut().unwrap().remove("note");
    adjustments.push(Adjustment::new(
        "payload.note",
        "a prompt-level answer note",
        "payload.answers[0].text",
        "text beside a selection is its rationale",
    ));
    Ok((payload, adjustments))
}

fn parse_prompt_questions(questions_json: &str) -> Result<Vec<Question>, String> {
    serde_json::from_str(questions_json)
        .map_err(|e| format!("stored prompt questions are invalid: {e}"))
}

/// Normalize an answer payload into one answer per question. `answers[]` items
/// are validated against their question's options; the `answer` shorthand is
/// typed text, parsed against the prompt's question count. Answer text is kept
/// byte for byte.
fn normalize_prompt_answer_payload(
    questions: &[Question],
    payload: &Value,
) -> Result<PromptAnswers, String> {
    if questions.is_empty() {
        return Err("stored prompt has no questions".to_string());
    }

    let payload: PromptAnswerPayload = serde_json::from_value(payload.clone())
        .map_err(|e| format!("invalid answer payload: {e}"))?;

    if let Some(answer) = payload.answer.as_deref().filter(|s| !s.trim().is_empty()) {
        return PromptAnswers::parse_typed(questions.len(), answer);
    }

    let answers = payload
        .answers
        .ok_or_else(|| "payload.answer or payload.answers is required".to_string())?;
    if answers.is_empty() {
        return Err("payload.answers must contain at least one answer".to_string());
    }

    let mut collected = Vec::with_capacity(answers.len());
    for (position, entry) in answers.into_iter().enumerate() {
        let item = entry.into_item(position);
        // An index with no question has nothing to validate against; it is
        // carried through so `PromptAnswers::new` refuses it by name.
        let answer = match questions.get(item.index) {
            Some(question) => {
                if let Some(header) = item.header.as_deref() {
                    if question.header.as_deref() != Some(header) {
                        return Err(format!(
                            "answer index {} header mismatch: expected {:?}, got {:?}",
                            item.index, question.header, header
                        ));
                    }
                }
                render_answer_item(question, &item)?
            }
            None => String::new(),
        };
        let selections = item
            .selection
            .as_deref()
            .map(str::trim)
            .filter(|label| !label.is_empty())
            .map(|label| vec![label.to_string()])
            .or_else(|| {
                item.selections.as_ref().map(|labels| {
                    labels
                        .iter()
                        .map(|label| label.trim().to_string())
                        .collect()
                })
            })
            .unwrap_or_default();
        collected.push(QuestionAnswer {
            index: item.index,
            answer,
            selections,
        });
    }

    PromptAnswers::new(questions.len(), collected)
}

fn render_answer_item(question: &Question, answer: &PromptAnswerItem) -> Result<String, String> {
    if answer.selection.is_some() && answer.selections.is_some() {
        return Err(format!(
            "answer index {} takes selection or selections, not both",
            answer.index
        ));
    }
    let mut parts = Vec::new();
    if let Some(selection) = answer
        .selection
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        validate_selection(question, selection)?;
        parts.push(selection.to_string());
    }
    if let Some(selections) = &answer.selections {
        if selections.is_empty() {
            return Err(format!(
                "answer index {} selections must not be empty",
                answer.index
            ));
        }
        if !question.multi_select && selections.len() > 1 {
            return Err(format!(
                "answer index {} does not allow multiple selections",
                answer.index
            ));
        }
        for selection in selections {
            let selection = selection.trim();
            if selection.is_empty() {
                return Err(format!(
                    "answer index {} contains an empty selection",
                    answer.index
                ));
            }
            validate_selection(question, selection)?;
            parts.push(selection.to_string());
        }
    }
    let choice = parts.join(", ");
    if let Some(text) = answer.text.as_deref().filter(|s| !s.trim().is_empty()) {
        return Ok(if choice.is_empty() {
            text.to_string()
        } else {
            format!("{choice}\n\n{text}")
        });
    }
    if parts.is_empty() {
        return Err(format!(
            "answer index {} requires selection, selections, or text",
            answer.index
        ));
    }
    Ok(parts.join(", "))
}

fn validate_selection(question: &Question, selection: &str) -> Result<(), String> {
    if question.options.is_empty()
        || question
            .options
            .iter()
            .any(|option| option.label == selection)
    {
        Ok(())
    } else {
        Err(format!(
            "invalid selection {:?}; expected one of: {}",
            selection,
            question
                .options
                .iter()
                .map(|option| option.label.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ))
    }
}

/// Test-local answer without a model callback identity. Resource patches use
/// the authenticated caller and explicit provenance instead.
#[cfg(any(test, feature = "test-utils"))]
pub async fn answer_node_question(
    orch: &Orchestrator,
    project_key: &str,
    issue_number: i32,
    exec_seq: i32,
    node_segment: &str,
    prompt_segment: &str,
    payload: &Value,
) -> Result<PromptAnswerOutcome, String> {
    answer_node_question_with_provenance(
        orch,
        project_key,
        issue_number,
        exec_seq,
        node_segment,
        None,
        prompt_segment,
        payload,
        crate::turns::queries::ResolutionProvenance::new(
            cairn_common::identity::AppearanceTransport::LocalInvoke,
            None,
        ),
    )
    .await
}

/// Resolve a question addressed by its node coordinate (and, for a sub-agent
/// task's, the task beneath that node) to its prompt, its normalized
/// resolution, and the asking job's canonical home URI.
#[allow(clippy::too_many_arguments)]
async fn resolve_node_question(
    orch: &Orchestrator,
    project_key: &str,
    issue_number: i32,
    exec_seq: i32,
    node_segment: &str,
    task_segment: Option<&str>,
    prompt_segment: &str,
    payload: &Value,
) -> Result<(String, PromptResolution, Option<String>), String> {
    let (prompt_id, questions_json, home_uri) = lookup_prompt_for_node_question(
        orch,
        project_key,
        issue_number,
        exec_seq,
        node_segment,
        task_segment,
        prompt_segment,
    )
    .await?;
    let questions = parse_prompt_questions(&questions_json)?;
    let resolution = normalize_prompt_resolution_payload(&questions, payload)?;
    Ok((prompt_id, resolution, home_uri))
}

#[allow(clippy::too_many_arguments)]
pub async fn answer_node_question_with_provenance(
    orch: &Orchestrator,
    project_key: &str,
    issue_number: i32,
    exec_seq: i32,
    node_segment: &str,
    task_segment: Option<&str>,
    prompt_segment: &str,
    payload: &Value,
    provenance: crate::turns::queries::ResolutionProvenance,
) -> Result<PromptAnswerOutcome, String> {
    let (prompt_id, resolution, _home_uri) = resolve_node_question(
        orch,
        project_key,
        issue_number,
        exec_seq,
        node_segment,
        task_segment,
        prompt_segment,
        payload,
    )
    .await?;
    resolve_prompt(orch, &prompt_id, resolution, Some(provenance)).await
}

/// Resolve a prompt by id from a resolution payload (`answer`, `answers[]`,
/// `handled:true` or `moot:true`), the shape every answer surface sends.
/// Normalized against the prompt's own questions, read from the database that
/// owns it.
pub async fn answer_prompt_payload(
    orch: &Orchestrator,
    prompt_id: &str,
    payload: &Value,
    provenance: crate::turns::queries::ResolutionProvenance,
) -> Result<PromptAnswerOutcome, String> {
    let db = crate::execution::routing::owning_db_for_prompt(&orch.db, prompt_id)
        .await
        .map_err(|error| error.to_string())?;
    let questions = load_prompt_questions(&db, prompt_id).await?;
    let resolution = normalize_prompt_resolution_payload(&questions, payload)?;
    resolve_prompt(orch, prompt_id, resolution, Some(provenance)).await
}

pub async fn answer_prompt_id(
    orch: &Orchestrator,
    prompt_id: &str,
    answers: PromptAnswers,
    provenance: crate::turns::queries::ResolutionProvenance,
) -> Result<PromptAnswerOutcome, String> {
    resolve_prompt(
        orch,
        prompt_id,
        PromptResolution::Answered(answers),
        Some(provenance),
    )
    .await
}

/// The one record-and-deliver path for every way a question closes: an
/// answer, the operator's handled or moot, and a `moot_when` coming true.
///
/// A resolution with provenance came from a surface, and goes through the
/// ask-resolution ledger that arbitrates between surfaces. One without (a
/// condition's moot) has no surface to arbitrate: the prompt's own
/// compare-and-set (`response IS NULL AND withdrawn_at IS NULL`) is its
/// exactly-once guarantee, and losing it reports a duplicate.
pub async fn resolve_prompt(
    orch: &Orchestrator,
    prompt_id: &str,
    resolution: PromptResolution,
    provenance: Option<crate::turns::queries::ResolutionProvenance>,
) -> Result<PromptAnswerOutcome, String> {
    let use_gate = provenance.is_some();
    resolve_prompt_impl(orch, prompt_id, resolution, provenance, use_gate).await
}

/// A ledger winner's domain action, run by the surface that leased it.
pub(crate) async fn resolve_prompt_domain(
    orch: &Orchestrator,
    prompt_id: &str,
    resolution: PromptResolution,
    provenance: crate::turns::queries::ResolutionProvenance,
) -> Result<PromptAnswerOutcome, String> {
    resolve_prompt_impl(orch, prompt_id, resolution, Some(provenance), false).await
}

/// A prompt's questions, as stored when it was asked.
pub(crate) async fn load_prompt_questions_conn(
    conn: &cairn_db::storage::TrackedConnection,
    prompt_id: &str,
) -> DbResult<Vec<Question>> {
    let mut rows = conn
        .query(
            "SELECT questions FROM prompts WHERE id = ?1",
            params![prompt_id],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::internal(format!("prompt not found: {prompt_id}")))?;
    parse_prompt_questions(&row.text(0)?).map_err(DbError::internal)
}

async fn load_prompt_questions(
    db: &crate::storage::LocalDb,
    prompt_id: &str,
) -> Result<Vec<Question>, String> {
    db.read(|conn| {
        let prompt_id = prompt_id.to_string();
        Box::pin(async move { load_prompt_questions_conn(conn, &prompt_id).await })
    })
    .await
    .map_err(|error| error.to_string())
}

fn check_answers_fit(answers: &PromptAnswers, questions: &[Question]) -> Result<(), String> {
    if answers.question_count() == questions.len() {
        Ok(())
    } else {
        Err(format!(
            "these answers cover {} question(s), but this prompt has {}",
            answers.question_count(),
            questions.len()
        ))
    }
}

/// The prompt facts a resolution is checked against before anything records.
struct PromptGate {
    questions: Vec<Question>,
    /// Already resolved, by any path: its stored response.
    resolved: Option<String>,
    mcp_owned: bool,
}

async fn prompt_gate_conn(
    conn: &cairn_db::storage::TrackedConnection,
    prompt_id: &str,
) -> DbResult<Result<PromptGate, Option<WithdrawalCause>>> {
    if let Some(cause) = prompt_withdrawal_conn(conn, prompt_id).await? {
        return Ok(Err(cause));
    }
    let questions = load_prompt_questions_conn(conn, prompt_id).await?;
    let mut rows = conn
        .query(
            "SELECT response, mcp_wait_id IS NOT NULL FROM prompts WHERE id = ?1",
            params![prompt_id],
        )
        .await?;
    let (resolved, mcp_owned) = match rows.next().await? {
        Some(row) => (row.opt_text(0)?, row.i64(1)? != 0),
        None => (None, false),
    };
    Ok(Ok(PromptGate {
        questions,
        resolved,
        mcp_owned,
    }))
}

/// Refuse a resolution that cannot apply to these questions: answers that do
/// not cover them, or a closure on an MCP tool's input request, which only a
/// value answers.
fn check_resolution_fits(
    resolution: &PromptResolution,
    questions: &[Question],
    mcp_owned: bool,
) -> Result<(), String> {
    match resolution {
        PromptResolution::Answered(answers) => check_answers_fit(answers, questions),
        PromptResolution::Closed(closure) if mcp_owned => Err(format!(
            "this question is an MCP tool's input request: it takes an answer, not {}",
            closure.form()
        )),
        PromptResolution::Closed(_) => Ok(()),
    }
}

/// What a duplicate resolution reports: the one already recorded.
fn already_resolved(stored: &str, questions: &[Question]) -> PromptAnswerOutcome {
    let recorded = PromptAnswers::decode_stored(stored);
    PromptAnswerOutcome {
        duplicate: true,
        response: recorded.render(questions),
        form: recorded.form(),
        withdrawn: None,
        continuation: None,
    }
}

async fn resolve_prompt_impl(
    orch: &Orchestrator,
    prompt_id: &str,
    resolution: PromptResolution,
    provenance: Option<crate::turns::queries::ResolutionProvenance>,
    use_gate: bool,
) -> Result<PromptAnswerOutcome, String> {
    if let (true, Some(provenance)) = (use_gate, provenance.as_ref()) {
        let gate_db = crate::execution::routing::owning_db_for_prompt(&orch.db, prompt_id)
            .await
            .map_err(|error| error.to_string())?;
        // Ahead of the claim: a withdrawn question has no winner to record, and
        // claiming one would leave the ledger naming an answer nothing took. A
        // question already resolved (by a condition, which claims no ledger
        // row) reports what resolved it rather than a winner nothing ran.
        let gate = gate_db
            .read(|conn| {
                let prompt_id = prompt_id.to_string();
                Box::pin(async move { prompt_gate_conn(conn, &prompt_id).await })
            })
            .await
            .map_err(|error| error.to_string())?;
        let gate = match gate {
            Ok(gate) => gate,
            Err(cause) => return Ok(PromptAnswerOutcome::withdrawn(cause)),
        };
        if let Some(stored) = gate.resolved.as_deref() {
            return Ok(already_resolved(stored, &gate.questions));
        }
        let questions = gate.questions;
        check_resolution_fits(&resolution, &questions, gate.mcp_owned)?;
        let claim = crate::channels::ledger::claim_ask_resolution(
            &gate_db,
            prompt_id,
            &resolution.to_stored(),
            provenance.surface,
            provenance.provider.as_deref(),
            provenance.conversation.as_deref(),
            provenance.actor.as_deref(),
            "question",
            prompt_id,
            chrono::Utc::now().timestamp_millis(),
        )
        .await?;
        let (winner, duplicate) = match claim {
            crate::channels::ledger::AskClaim::Won(winner) => (winner, false),
            crate::channels::ledger::AskClaim::Existing(winner) => (winner, true),
        };
        // The ledger holds the stored form. A winner claimed before answers
        // were stored by index reads back as legacy text.
        let winning = PromptAnswers::decode_stored(&winner.answer);
        let winning_response = winning.render(&questions);
        let winning_form = winning.form();
        // The claim winner and the domain-action lease winner are independent.
        // Always execute with the persisted claim winner's identity, even when
        // this caller acquired the lease after losing the claim.
        let winning_provenance = winner.resolution_provenance()?;
        let now = chrono::Utc::now().timestamp_millis();
        let Some(lease) =
            crate::channels::ledger::try_lease_ask_action(&gate_db, prompt_id, now, 60_000).await?
        else {
            return Ok(PromptAnswerOutcome {
                duplicate: true,
                response: winning_response,
                form: winning_form,
                withdrawn: None,
                continuation: None,
            });
        };
        // A legacy winner still to run was typed text, so the typed-input
        // parser recovers it; one it cannot read is an ordinary action failure.
        let result = match winning.into_resolution(questions.len()) {
            Ok(winning) => {
                Box::pin(resolve_prompt_impl(
                    orch,
                    prompt_id,
                    winning,
                    Some(winning_provenance),
                    false,
                ))
                .await
            }
            Err(error) => Err(format!(
                "the recorded answer to this question cannot be read: {error}"
            )),
        };
        return match result {
            Ok(outcome) if outcome.withdrawn.is_some() => Ok(outcome),
            // The winner lost the prompt's own compare-and-set to a resolution
            // that needs no ledger (a condition's moot): the receipt names
            // what is recorded, not what the winner asked for.
            Ok(mut outcome) if outcome.duplicate => {
                crate::channels::ledger::finalize_ask_resolution(
                    &gate_db,
                    prompt_id,
                    &format!("✓ {}: {}", outcome.form, outcome.response),
                    chrono::Utc::now().timestamp_millis(),
                )
                .await?;
                outcome.duplicate = true;
                Ok(outcome)
            }
            Ok(mut outcome) => {
                crate::channels::ledger::finalize_ask_resolution(
                    &gate_db,
                    prompt_id,
                    &format!("✓ {winning_form}: {winning_response}"),
                    chrono::Utc::now().timestamp_millis(),
                )
                .await?;
                outcome.duplicate |= duplicate;
                outcome.response = winning_response;
                Ok(outcome)
            }
            Err(error) => {
                crate::channels::ledger::record_ask_action_failure(
                    &gate_db,
                    &lease,
                    &error,
                    chrono::Utc::now().timestamp_millis(),
                )
                .await?;
                Err(error)
            }
        };
    }
    // Resolve the owning database ONCE (fail-closed, CAIRN-2227): a team
    // execution's `prompts` row — with the successor turn and issue-status
    // recompute `record_prompt_response_conn` performs in the same write — lives
    // wholly in the synced replica. Writing the private DB instead would no-op
    // against an absent row and the run would never resume. The resume mechanics
    // (store_tool_result_event_with_turn / continue_job_impl) self-route by
    // run/job; wake/emit side effects stay host-local.
    let owning_db = crate::execution::routing::owning_db_for_prompt(&orch.db, prompt_id)
        .await
        .map_err(|e| e.to_string())?;
    let gate = owning_db
        .read(|conn| {
            let prompt_id = prompt_id.to_string();
            Box::pin(async move { prompt_gate_conn(conn, &prompt_id).await })
        })
        .await
        .map_err(|e| e.to_string())?;
    let gate = match gate {
        Ok(gate) => gate,
        Err(cause) => return Ok(PromptAnswerOutcome::withdrawn(cause)),
    };
    let questions = gate.questions;
    check_resolution_fits(&resolution, &questions, gate.mcp_owned)?;
    let rendered = resolution.render(&questions);
    let closer = closer_label(provenance.as_ref());
    let now = chrono::Utc::now().timestamp();
    let prompt_id_owned = prompt_id.to_string();
    let (record, forwards) = owning_db
        .write(|conn| {
            let prompt_id = prompt_id_owned.clone();
            let resolution = resolution.clone();
            let rendered = rendered.clone();
            let questions = questions.clone();
            let provenance = provenance.clone();
            let closer = closer.clone();
            let process_state = orch.process_state.clone();
            Box::pin(
                async move {
                    let result = match record_prompt_response_conn(
                        conn,
                        &prompt_id,
                        &resolution,
                        &rendered,
                        &questions,
                        &closer,
                        now,
                        &process_state,
                        &provenance,
                        ForwardReminder::IfSourceOpen,
                    )
                    .await?
                    {
                        PromptRecord::Recorded(result) => result,
                        withdrawn @ PromptRecord::Withdrawn(_) => {
                            return Ok((withdrawn, MootedForwards::default()))
                        }
                    };
                    // A condition's moot has no surface: its provenance is the
                    // condition named in the resolution itself.
                    if let (false, Some(provenance)) = (result.duplicate, provenance.as_ref()) {
                        let surface = provenance.surface_name();
                        conn.execute(
                            "UPDATE prompts SET resolution_id = ?2, resolution_surface = ?3, resolution_provider = ?4, resolution_conversation = ?5, resolution_actor = ?6 WHERE id = ?1",
                            params![prompt_id.as_str(), provenance.id.as_str(), surface, provenance.provider.as_deref(), provenance.conversation.as_deref(), provenance.actor.as_deref()],
                        ).await?;
                    }
                    // A parent's forward of this question has nothing left to
                    // ask once it is resolved, so it closes with it, in this
                    // transaction (tenet 1510).
                    let forwards = if result.duplicate {
                        MootedForwards::default()
                    } else {
                        moot_open_forwards_conn(
                            conn,
                            &prompt_id,
                            SourceEnding::Resolved {
                                resolution: &resolution,
                                rendered: &rendered,
                            },
                            &closer,
                            now,
                            &process_state,
                        )
                        .await?
                    };
                    Ok((PromptRecord::Recorded(result), forwards))
                },
            )
        })
        .await
        .map_err(|e| e.to_string())?;
    let resume = match record {
        PromptRecord::Recorded(resume) => resume,
        PromptRecord::Withdrawn(cause) => return Ok(PromptAnswerOutcome::withdrawn(cause)),
    };
    let outcome = deliver_resolution(
        orch,
        &owning_db,
        prompt_id,
        resolution,
        rendered,
        &questions,
        &resume,
        provenance.as_ref(),
    )
    .await;
    forwards.deliver(orch, &owning_db).await;
    Ok(outcome)
}

/// Who a forward's parent is told closed it when the question it forwards
/// ended without anyone resolving it.
const ENDED_BY_CAIRN: &str = "Cairn";

/// How a question a parent forwarded upward stopped needing the operator.
#[derive(Clone, Copy)]
pub(crate) enum SourceEnding<'a> {
    /// Answered or closed directly; `rendered` is what its asker got.
    Resolved {
        resolution: &'a PromptResolution,
        rendered: &'a str,
    },
    /// Withdrawn before anyone answered it.
    Withdrawn(WithdrawalCause),
    /// The child thread that asked it was closed. The question itself stays
    /// open with the parent, which may answer it once the child reopens.
    ThreadClosed,
    /// The child thread that asked it was deleted, and the question with it.
    ThreadDeleted,
    /// A move of the child thread that asked it handed it to the reader `to`,
    /// so raising it is no longer the old parent's to do.
    HandedOver { to: &'a str },
}

/// A parent's forward closed as moot, committed and still to be delivered to
/// the parent.
struct MootedForward {
    prompt_id: String,
    resolution: PromptResolution,
    rendered: String,
    questions: Vec<Question>,
    resume: Box<PromptResume>,
}

/// Forwards [`moot_open_forwards_conn`] closed in a transaction. Their parents
/// are told only by [`MootedForwards::deliver`] after that transaction commits.
#[must_use = "a mooted forward's parent is told only when it is delivered after the commit"]
#[derive(Default)]
pub struct MootedForwards(Vec<MootedForward>);

impl std::fmt::Debug for MootedForwards {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|forward| &forward.prompt_id))
            .finish()
    }
}

impl MootedForwards {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn extend(&mut self, more: MootedForwards) {
        self.0.extend(more.0);
    }

    /// Each mooted forward's own address, where its job has one.
    pub(crate) fn uris(&self) -> impl Iterator<Item = &str> {
        self.0
            .iter()
            .filter_map(|forward| forward.resume.question_uri.as_deref())
    }

    /// Tell each forward's parent, through the path any closure of its own
    /// question takes. The closures are committed, so nothing here fails them.
    pub async fn deliver(self, orch: &Orchestrator, owning_db: &crate::storage::LocalDb) {
        for forward in self.0 {
            deliver_resolution(
                orch,
                owning_db,
                &forward.prompt_id,
                forward.resolution,
                forward.rendered,
                &forward.questions,
                &forward.resume,
                None,
            )
            .await;
        }
    }
}

/// The one place a question's ending reaches the forwards of it: close as
/// moot, in the transaction that ends `source`, every open question that
/// forwards it upward, with a note naming `source` and how it ended. Each is
/// recorded through [`record_prompt_response_conn`] like any closure, so the
/// parent is told of it as of any resolution of its own question, once; a
/// forward already answered or withdrawn is left as it is.
async fn moot_open_forwards_conn(
    conn: &cairn_db::storage::TrackedConnection,
    source: &str,
    ending: SourceEnding<'_>,
    closer: &str,
    now: i64,
    process_state: &crate::agent_process::process::AgentProcessState,
) -> DbResult<MootedForwards> {
    let mut rows = conn
        .query(
            "SELECT id FROM prompts
              WHERE source_prompt_id = ?1 AND source_prompt_id IS NOT NULL
                AND response IS NULL AND withdrawn_at IS NULL",
            params![source],
        )
        .await?;
    let mut open = Vec::new();
    while let Some(row) = rows.next().await? {
        open.push(row.text(0)?);
    }
    drop(rows);
    if open.is_empty() {
        return Ok(MootedForwards::default());
    }
    let source_uri = prompt_uri_conn(conn, source).await?;
    let named = source_uri.as_deref().unwrap_or(source);
    let note = match ending {
        SourceEnding::Resolved {
            resolution: PromptResolution::Answered(_),
            rendered,
        } => format!(
            "it forwards {named}, which they answered directly, so nothing is left to ask. The child has the answer: {rendered}"
        ),
        SourceEnding::Resolved {
            resolution: PromptResolution::Closed(closure),
            ..
        } => format!(
            "it forwards {named}, which they closed as {} directly, so nothing is left to ask.",
            closure.form()
        ),
        SourceEnding::Withdrawn(cause) => format!(
            "it forwards {named}, which was withdrawn before anyone answered it ({}), so nothing is left to ask.",
            cause.sentence()
        ),
        SourceEnding::ThreadClosed => format!(
            "it forwards {named}, and the child thread that asked it was closed, so nothing is left to ask the operator. The child's question is still open with you: answer it there if the child is reopened, or forward it again."
        ),
        SourceEnding::ThreadDeleted => format!(
            "it forwards {named}, and the child thread that asked it was deleted with its questions, so nothing is left to ask."
        ),
        SourceEnding::HandedOver { to } => format!(
            "it forwards {named}, which was handed to {to} by a move, so raising it is no longer yours to do."
        ),
    };
    let mut mooted = Vec::new();
    for prompt_id in open {
        let questions = load_prompt_questions_conn(conn, &prompt_id).await?;
        let resolution = PromptResolution::Closed(Closure::Moot {
            note: Some(note.clone()),
            condition: None,
        });
        let rendered = resolution.render(&questions);
        let record = record_prompt_response_conn(
            conn,
            &prompt_id,
            &resolution,
            &rendered,
            &questions,
            closer,
            now,
            process_state,
            &None,
            // The note says what became of the source, including a closed
            // child's question still waiting on the parent.
            ForwardReminder::Never,
        )
        .await?;
        if let PromptRecord::Recorded(resume) = record {
            if !resume.duplicate {
                mooted.push(MootedForward {
                    prompt_id,
                    resolution,
                    rendered,
                    questions,
                    resume,
                });
            }
        }
    }
    Ok(MootedForwards(mooted))
}

/// Close as moot every open forward of a question `thread_id`'s session asked,
/// because the thread was closed: the operator need not answer for a dormant
/// child. The child's questions themselves stay open with its parent, as a
/// closed thread keeps everything else, so reopening it restores them and the
/// parent may forward one again. Tasks beneath a closed thread keep running,
/// so their questions keep their forwards.
pub(crate) async fn moot_forwards_of_closed_thread(
    orch: &Orchestrator,
    db: &crate::storage::LocalDb,
    thread_id: &str,
) {
    let process_state = orch.process_state.clone();
    let thread_id = thread_id.to_string();
    let now = chrono::Utc::now().timestamp();
    let result = db
        .write(|conn| {
            let process_state = process_state.clone();
            let thread_id = thread_id.clone();
            Box::pin(async move {
                let session = format!(
                    "{} AND EXISTS (SELECT 1 FROM threads t WHERE t.id = j.thread_id AND t.status = 'closed')",
                    cairn_db::lineage::SESSION_JOB_SHAPE
                );
                moot_forwards_of_thread_jobs_conn(
                    conn,
                    &thread_id,
                    &session,
                    SourceEnding::ThreadClosed,
                    now,
                    &process_state,
                )
                .await
            })
        })
        .await;
    match result {
        Ok(forwards) => forwards.deliver(orch, db).await,
        Err(error) => log::warn!(
            "closing thread {thread_id}: its questions' forwards were not closed: {error}"
        ),
    }
}

/// Close as moot, in the transaction that deletes child thread `thread_id`,
/// every open forward of a question any of its jobs asked: the deletion takes
/// the questions with it. The caller delivers what this returns once that
/// transaction commits. A top-level thread's deletion takes its children and
/// its own forwards of their questions with it, so there is nothing to moot.
pub(crate) async fn moot_forwards_of_deleted_thread_conn(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
    now: i64,
    process_state: &crate::agent_process::process::AgentProcessState,
) -> DbResult<MootedForwards> {
    moot_forwards_of_thread_jobs_conn(
        conn,
        thread_id,
        "1 = 1",
        SourceEnding::ThreadDeleted,
        now,
        process_state,
    )
    .await
}

/// Close as moot, in the transaction of a thread move that handed the open
/// question `source` to the reader `new_reader`, every forward of it the old
/// parent opened.
pub(crate) async fn moot_forwards_of_handed_question_conn(
    conn: &cairn_db::storage::TrackedConnection,
    source: &str,
    new_reader: &str,
    now: i64,
    process_state: &crate::agent_process::process::AgentProcessState,
) -> DbResult<MootedForwards> {
    moot_open_forwards_conn(
        conn,
        source,
        SourceEnding::HandedOver { to: new_reader },
        "a thread move",
        now,
        process_state,
    )
    .await
}

/// Moot the open forwards of every open question asked by a job of
/// `thread_id` that `job_predicate` (over `jobs j`) admits.
async fn moot_forwards_of_thread_jobs_conn(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
    job_predicate: &str,
    ending: SourceEnding<'_>,
    now: i64,
    process_state: &crate::agent_process::process::AgentProcessState,
) -> DbResult<MootedForwards> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT p.id FROM prompts p
                   JOIN runs r ON r.id = p.run_id
                   JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
                  WHERE j.thread_id = ?1 AND ({job_predicate})
                    AND p.response IS NULL AND p.withdrawn_at IS NULL
                    AND EXISTS (SELECT 1 FROM prompts f
                                 WHERE f.source_prompt_id = p.id
                                   AND f.response IS NULL
                                   AND f.withdrawn_at IS NULL)"
            ),
            params![thread_id],
        )
        .await?;
    let mut sources = Vec::new();
    while let Some(row) = rows.next().await? {
        sources.push(row.text(0)?);
    }
    drop(rows);
    let mut forwards = MootedForwards::default();
    for source in sources {
        forwards.extend(
            moot_open_forwards_conn(conn, &source, ending, ENDED_BY_CAIRN, now, process_state)
                .await?,
        );
    }
    Ok(forwards)
}

/// Deliver a resolution [`record_prompt_response_conn`] committed: hand it to
/// an inline waiter, announce what changed, and continue or queue it for the
/// asker whose turn has ended. The resolution is committed either way, so
/// nothing here fails it.
#[allow(clippy::too_many_arguments)]
async fn deliver_resolution(
    orch: &Orchestrator,
    owning_db: &crate::storage::LocalDb,
    prompt_id: &str,
    resolution: PromptResolution,
    rendered: String,
    questions: &[Question],
    resume: &PromptResume,
    provenance: Option<&crate::turns::queries::ResolutionProvenance>,
) -> PromptAnswerOutcome {
    if resume.duplicate {
        if let Some(stored) = resume.recorded.as_deref() {
            return already_resolved(stored, questions);
        }
    }
    let form = resolution.form();
    let answered = AnsweredPrompt {
        resolution,
        rendered: rendered.clone(),
        framed: resume.framed.clone(),
        uri: resume.question_uri.clone(),
    };
    let response = rendered;
    // Read after the commit and immediately before the broadcast, so an inline
    // budget expiring during the commit cannot leave an answer that believes a
    // waiter took it. Read after the send instead, the waiter's own wakeup would
    // look like a durable suspend and the answer would be resumed a second time.
    let inline_waiter_was_present = question_has_inline_waiter(
        &orch.process_state,
        resume.background,
        &resume.run_id,
        resume.predecessor_turn_id.as_deref(),
    );

    if !resume.duplicate {
        let _ = orch
            .prompt_responses
            .send((prompt_id.to_string(), answered.clone()));
    }

    if let Some(ref issue_id) = resume.issue_id {
        // Answer recorded — attention likely cleared. Re-read and wake watch.
        orch.wake_for_issue(issue_id).await;
    }

    let changed_issue = match resume.issue_id.as_deref() {
        Some(issue_id) => crate::issues::crud::get(owning_db, issue_id)
            .await
            .ok()
            .flatten(),
        None => None,
    };
    // Scoped from the prompt's own job rather than the issue, so a thread's
    // question (no issue) still names its project and job.
    let prompt_change =
        crate::notify::prompt_db_change_for_id(owning_db, prompt_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", prompt_change);
    if let Some(HostWaitSuccessor::Successor {
        turn_id, inserted, ..
    }) = resume.successor.as_ref()
    {
        let action = if *inserted { "insert" } else { "update" };
        let change = crate::notify::turn_db_change_for_id(owning_db, turn_id, action).await;
        let _ = orch.services.emitter.emit("db-change", change);
    }
    if let Some(issue) = changed_issue.as_ref() {
        let _ = orch
            .services
            .emitter
            .emit("db-change", crate::notify::issue_db_change(issue, "update"));
    }
    let run_change = crate::notify::run_db_change_for_id(owning_db, &resume.run_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", run_change);

    // The committed answer is level-triggered persisted state. The singleton
    // scheduler observes it through the prompt-owner query; answer handling must
    // not create a second, per-wait drive mechanism.
    if resume.mcp_wait_id.is_some() {
        return PromptAnswerOutcome {
            duplicate: resume.duplicate,
            response,
            form,
            withdrawn: None,
            continuation: None,
        };
    }

    // A row committed with the answer only needs announcing.
    //
    // Slow path otherwise: no inline waiter was present before the answer was
    // broadcast, so the asking turn has ended and the job is continued from the
    // stored answer. The answer is committed either way, so nothing below fails it.
    if let Some(delivery) = resume.boundary_delivery {
        announce_queued_answer(orch, owning_db, resume.job_id.as_deref(), delivery).await;
    }
    let continuation = match (resume.boundary_delivery, resume.successor.as_ref()) {
        (Some(crate::messages::queued::Delivery::Passive), _) => {
            Some(HostWaitContinuation::AfterCurrentWait)
        }
        (Some(_), _) => Some(HostWaitContinuation::AtNextToolBoundary),
        (None, Some(successor))
            if !resume.duplicate && !inline_waiter_was_present && successor.resumes_job() =>
        {
            Some(
                resume_answered_question(
                    orch, owning_db, prompt_id, resume, successor, &answered, provenance,
                )
                .await,
            )
        }
        _ => None,
    };
    if !resume.duplicate {
        // An open moot_when on this question latches cleared on the next pass.
        crate::execution::gates::sweep::notify_gate_evidence_changed();
    }

    PromptAnswerOutcome {
        duplicate: resume.duplicate,
        response,
        form,
        withdrawn: None,
        continuation,
    }
}

/// Whether an inline waiter is this question's own. `is_awaiting_host` says only
/// that some wait on the turn has one, and a non-blocking ask never does: a
/// process it finds in `AwaitingHost` is waiting on a permission or a sibling
/// question, and nothing there will take this answer.
fn question_has_inline_waiter(
    process_state: &crate::agent_process::process::AgentProcessState,
    background: bool,
    run_id: &str,
    turn_id: Option<&str>,
) -> bool {
    !background && process_state.is_awaiting_host(run_id, turn_id)
}

/// Whether another wait holds this turn and has not answered yet. A non-blocking
/// ask never yields its turn, so a yielded one was yielded by something else; a
/// successor means that something has already moved on.
async fn turn_held_by_another_wait_conn(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM turns t WHERE t.id = ?1 AND t.state = 'yielded'
             AND NOT EXISTS (SELECT 1 FROM turns s WHERE s.predecessor_id = t.id)",
            params![turn_id],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

/// Tell the surfaces watching a job that its answer row committed. A waking row's
/// nudge is for a turn that ended since the answer classified it as open: a live
/// turn ignores it and takes the row at its next boundary, while an idle job is
/// resumed and claims the row. It runs off this task because a resume may launch.
async fn announce_queued_answer(
    orch: &Orchestrator,
    owning_db: &crate::storage::LocalDb,
    job_id: Option<&str>,
    delivery: crate::messages::queued::Delivery,
) {
    let Some(job_id) = job_id else {
        return;
    };
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "queued_messages", "action": "update"}),
    );
    // Each answer is its own catch-up occurrence; nothing re-announces one.
    let occurrence = uuid::Uuid::new_v4().to_string();
    if let Err(error) = crate::orchestrator::attention_delivery::create_catchup_pushes_for_job(
        owning_db,
        job_id,
        &occurrence,
    )
    .await
    {
        log::warn!("catch-up push creation for a question's answer failed: {error}");
    }
    if !delivery.wakes_idle() {
        return;
    }
    let orch = orch.clone();
    let job_id = job_id.to_string();
    std::thread::spawn(move || {
        if let Err(error) =
            crate::messages::delivery::nudge_job_for_urgency(&orch, &job_id, delivery)
        {
            log::warn!("answer delivery nudge for job {job_id} failed: {error}");
        }
    });
}

/// Queue an answer whose inline call lost its continuation for the asking
/// job's next boundary, once, under the prompt's id: nothing else carries it,
/// because the pending successor it minted was unwound. Answers the sentence
/// that ends the lost call's reply, which carries the answer itself when the
/// job could not be told.
pub(crate) async fn queue_lost_answer(
    orch: &Orchestrator,
    db: &crate::storage::LocalDb,
    run_id: &str,
    prompt_id: &str,
    framed: &str,
) -> String {
    let queued = async {
        let job_id = db
            .query_opt(
                "SELECT job_id FROM runs WHERE id = ?1",
                params![run_id],
                |row| row.opt_text(0),
            )
            .await
            .map_err(|error| format!("its job could not be read: {error}"))?
            .flatten()
            .ok_or_else(|| format!("run {run_id} has no owning job"))?;
        queue_question_resolution(orch, db, &job_id, prompt_id, framed, None)
            .await
            .map_err(|error| format!("queueing the answer failed: {error}"))
    }
    .await;
    match queued {
        Ok(()) => "The answer is queued for the job's next turn.".to_string(),
        Err(why) => {
            log::warn!("question {prompt_id}: the answer was not queued: {why}");
            format!("The job could not be told: {why}. The answer was: {framed}")
        }
    }
}

pub(crate) async fn queue_question_resolution(
    orch: &Orchestrator,
    db: &crate::storage::LocalDb,
    job_id: &str,
    prompt_id: &str,
    content: &str,
    provenance: Option<&crate::turns::queries::ResolutionProvenance>,
) -> Result<(), String> {
    let job_id = job_id.to_string();
    let prompt_id = prompt_id.to_string();
    let content = content.to_string();
    let provenance = provenance.cloned();
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let job_id = job_id.clone();
        let prompt_id = prompt_id.clone();
        let content = content.clone();
        let provenance = provenance.clone();
        Box::pin(async move {
            crate::messages::queued::insert_question_answer_conn(
                conn,
                &prompt_id,
                &job_id,
                &content,
                crate::messages::queued::Delivery::Queue,
                now,
                provenance.as_ref(),
            )
            .await
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    announce_queued_answer(
        orch,
        db,
        Some(&job_id),
        crate::messages::queued::Delivery::Queue,
    )
    .await;
    Ok(())
}

/// Deliver an answer to a job whose asking turn has ended: into the answer's
/// own `prompt_response` successor when it has one, or through the job's queue
/// when the job is busy or something else (a steer, a follow-up) already
/// continued the asking turn.
///
/// A blocking ask's answer is the result of the call still waiting on it, so it
/// is stored in place as that call's synthetic `tool_result` and drives the
/// successor as the rendered answer alone. Anything else reaches the agent as a
/// message, framed so it does not read as a stray user turn.
async fn resume_answered_question(
    orch: &Orchestrator,
    owning_db: &crate::storage::LocalDb,
    prompt_id: &str,
    resume: &PromptResume,
    successor: &HostWaitSuccessor,
    answered: &AnsweredPrompt,
    provenance: Option<&crate::turns::queries::ResolutionProvenance>,
) -> HostWaitContinuation {
    let Some(job_id) = resume.job_id.as_deref() else {
        return HostWaitContinuation::Refused {
            reason: "the question's run has no owning job".to_string(),
        };
    };
    let framed = answered.framed.clone();
    let answers_open_tool_call = resume.tool_use_id.is_some();
    let suppress_user_event = match (resume.tool_use_id.as_deref(), resume.session_id.as_deref()) {
        (Some(tool_use_id), Some(session_id)) => {
            let now = chrono::Utc::now().timestamp() as i32;
            let receipt = provenance.map(|provenance| cairn_db::models::ResolutionReceipt {
                id: Some(provenance.id.clone()),
                surface: provenance.surface_name(),
                provider: provenance.provider.clone(),
                conversation: provenance.conversation.clone(),
                actor: provenance.actor.clone(),
                resolved_at: now as i64 * 1000,
            });
            match crate::execution::jobs::store_blocking_write_result_with_resolution(
                orch,
                &resume.run_id,
                session_id,
                tool_use_id,
                crate::resource_support::blocking::BlockingResult::from(QuestionsOutcome::from(
                    answered.clone(),
                )),
                false,
                now,
                resume.predecessor_turn_id.as_deref(),
                receipt.as_ref(),
            ) {
                Ok(()) => true,
                Err(error) => {
                    // The answer and successor are already durable. Continuing
                    // with a visible user event keeps the answer in front of
                    // the agent, and OpenRouter history normalization supplies
                    // the missing result.
                    log::warn!(
                        "Failed to persist synthetic prompt tool_result for run {} and call {}: \
                         {}. Resuming with a user event",
                        resume.run_id,
                        tool_use_id,
                        error
                    );
                    false
                }
            }
        }
        _ => false,
    };

    match successor {
        HostWaitSuccessor::Successor { turn_id, .. } => {
            let driven = if answers_open_tool_call {
                answered.rendered.clone()
            } else {
                framed.clone()
            };
            let wait = HostWaitAnswer {
                kind: HostWaitKind::Question,
                id: prompt_id.to_string(),
                suppress_user_event,
                answers_open_tool_call,
                queued_content: Some(framed),
                resolution: provenance.cloned(),
            };
            continue_into_host_wait_successor(orch, owning_db, &wait, job_id, turn_id, &driven)
                .await
        }
        _ => {
            match queue_question_resolution(orch, owning_db, job_id, prompt_id, &framed, provenance)
                .await
            {
                Ok(_) => HostWaitContinuation::Queued,
                Err(error) => {
                    let reason =
                        format!("the job was busy and queueing the answer failed: {error}");
                    record_resume_error(
                        orch,
                        owning_db,
                        HostWaitKind::Question,
                        prompt_id,
                        &reason,
                    )
                    .await;
                    HostWaitContinuation::Refused { reason }
                }
            }
        }
    }
}

/// One question as the operator's surfaces render it, by its canonical URI
/// or its prompt id: state, questions, context, `moot_when` and resolution.
pub async fn get_question(
    orch: &Orchestrator,
    uri: Option<&str>,
    prompt_id: Option<&str>,
) -> Result<Value, String> {
    use crate::resource_support::values::QuestionRef;
    let reference = match (uri, prompt_id) {
        (Some(uri), None) => QuestionRef::Uri(uri),
        (None, Some(prompt_id)) => QuestionRef::Prompt(prompt_id),
        _ => return Err("get_question takes exactly one of uri or promptId".to_string()),
    };
    orch.resources().question_view(orch, reference).await
}

/// The asker takes its own question back (`{withdraw:true}`). Only a run of
/// the asking job may; anyone else closes it with `moot:true`. Nobody is
/// woken, the operator's entry resolves, and an open `moot_when` latches
/// cleared on the next sweep. Returns the reply line.
#[allow(clippy::too_many_arguments)]
pub async fn withdraw_node_question(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    issue_number: i32,
    exec_seq: i32,
    node_segment: &str,
    task_segment: Option<&str>,
    prompt_segment: &str,
) -> Result<String, String> {
    let (prompt_id, _questions, _home) = lookup_prompt_for_node_question(
        orch,
        project_key,
        issue_number,
        exec_seq,
        node_segment,
        task_segment,
        prompt_segment,
    )
    .await?;
    let caller_run = request.run_id.clone().ok_or_else(|| {
        "only its asker can withdraw a question; answer {moot:true} to close it".to_string()
    })?;
    let db = crate::execution::routing::owning_db_for_prompt(&orch.db, &prompt_id)
        .await
        .map_err(|error| error.to_string())?;
    let now = chrono::Utc::now().timestamp();
    let process_state = orch.process_state.clone();
    let (withdrew, forwards) = db
        .write(|conn| {
            let prompt_id = prompt_id.clone();
            let caller_run = caller_run.clone();
            let process_state = process_state.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COALESCE(p.job_id, r.job_id), p.response IS NOT NULL,
                                p.withdrawn_at IS NOT NULL,
                                (SELECT job_id FROM runs WHERE id = ?2)
                           FROM prompts p JOIN runs r ON r.id = p.run_id
                          WHERE p.id = ?1",
                        params![prompt_id.as_str(), caller_run.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(Err("question not found".to_string()));
                };
                let asker = row.opt_text(0)?;
                let resolved = row.i64(1)? != 0;
                let withdrawn = row.i64(2)? != 0;
                let caller = row.opt_text(3)?;
                drop(rows);
                if asker.is_none() || asker != caller {
                    return Ok(Err(
                        "only its asker can withdraw it; answer {moot:true} to close it"
                            .to_string(),
                    ));
                }
                if resolved {
                    return Ok(Err(
                        "it is already resolved; nothing to withdraw".to_string()
                    ));
                }
                if withdrawn {
                    return Ok(Ok((false, MootedForwards::default())));
                }
                Ok(Ok(withdraw_prompt_conn(
                    conn,
                    &prompt_id,
                    WithdrawalCause::Retracted,
                    now,
                    &process_state,
                )
                .await?))
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|refusal| format!("Question {prompt_segment}: {refusal}"))?;
    if !withdrew {
        return Ok(format!("Question {prompt_segment} was already withdrawn"));
    }
    let change = crate::notify::prompt_db_change_for_id(&db, &prompt_id, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
    crate::execution::gates::sweep::notify_gate_evidence_changed();
    let forwarded = !forwards.is_empty();
    forwards.deliver(orch, &db).await;
    Ok(if forwarded {
        format!(
            "Withdrew question {prompt_segment}; its entry resolves, and your parent's forward of it to the operator closed as moot and your parent was told"
        )
    } else {
        format!(
            "Withdrew question {prompt_segment}; its entry resolves for the operator and nobody is woken"
        )
    })
}

async fn lookup_prompt_for_node_question(
    orch: &Orchestrator,
    project_key: &str,
    issue_number: i32,
    exec_seq: i32,
    node_segment: &str,
    task_segment: Option<&str>,
    prompt_segment: &str,
) -> Result<(String, String, Option<String>), String> {
    let project_key = project_key.to_string();
    let node_segment = node_segment.to_string();
    let task_segment = task_segment.map(str::to_string);
    // How a refusal names the asker: `node` or `node/task/task`.
    let asker = match task_segment.as_deref() {
        Some(task) => format!("{node_segment}/task/{task}"),
        None => node_segment.clone(),
    };
    let prompt_segment = prompt_segment.to_string();
    // Route the node-URI answer path by project (CAIRN-2229): a team issue's
    // prompt row lives in the synced replica, so resolving the prompt id from its
    // node coordinates must read the replica, not the private DB — a private read
    // raises `question not found` and the answer never reaches the routed,
    // fail-closed `answer_prompt_id`. A local project resolves to the private DB.
    let db = orch.db.for_project(&project_key).await;
    db.read(|conn| {
            let project_key = project_key.clone();
            let node_segment = node_segment.clone();
            let task_segment = task_segment.clone();
            let asker = asker.clone();
            let prompt_segment = prompt_segment.clone();
            Box::pin(async move {
                let job_id = crate::jobs::queries::job_id_for_node_coordinate_conn(
                    conn,
                    &project_key,
                    issue_number,
                    exec_seq,
                    &node_segment,
                    task_segment.as_deref(),
                )
                .await?
                .ok_or_else(|| DbError::internal(format!(
                    "{project_key}-{issue_number}/{exec_seq}/{asker} not found"
                )))?;
                let mut rows = conn
                    .query(
                        "
                        SELECT pr.id, pr.questions
                        FROM prompts pr
                        JOIN runs r ON pr.run_id = r.id
                        JOIN jobs j ON COALESCE(pr.job_id, r.job_id) = j.id
                        WHERE j.id = ?1
                          AND pr.uri_segment = ?2
                        LIMIT 1
                        ",
                        params![
                            job_id.as_str(),
                            prompt_segment.as_str()
                        ],
                    )
                    .await?;
                let (prompt_id, questions) = rows
                    .next()
                    .await?
                    .map(|row| Ok::<_, DbError>((row.text(0)?, row.text(1)?)))
                    .transpose()?
                    .ok_or_else(|| {
                        DbError::internal(format!(
                            "question {prompt_segment} not found for {project_key}-{issue_number}/{exec_seq}/{asker}"
                        ))
                    })?;
                // The job's canonical home, resolved through the same
                // owner-aware walk that just found it, so provenance can name
                // the node rather than the coordinate it was addressed by.
                let home_uri =
                    crate::jobs::queries::home_uri_for_job_conn(conn, &job_id).await?;
                Ok((prompt_id, questions, home_uri))
            })
        })
        .await
        .map_err(|e| e.to_string())
}

/// What a parent reads beside the resolution of its forward while the child's
/// question it forwards is still open: the answer reached the parent, not the
/// child, and the child waits on the parent's own words. `None` once the
/// child's question is resolved or withdrawn.
async fn forward_reminder_conn(
    conn: &cairn_db::storage::TrackedConnection,
    source: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM prompts WHERE id = ?1 AND response IS NULL AND withdrawn_at IS NULL",
            params![source],
        )
        .await?;
    let open = rows.next().await?.is_some();
    drop(rows);
    if !open {
        return Ok(None);
    }
    Ok(Some(match prompt_uri_conn(conn, source).await? {
        Some(uri) => format!(
            "\n\nThis question forwards {uri}, which is still open: the child has not been told. Answer it there in your own words."
        ),
        None => "\n\nThis question forwards a child thread's question that is still open: the child has not been told. Answer it in your own words.".to_string(),
    }))
}

/// A question's canonical URI under its asker's home, when it has one.
async fn prompt_uri_conn(
    conn: &cairn_db::storage::TrackedConnection,
    prompt_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT COALESCE(p.job_id, r.job_id), p.uri_segment
               FROM prompts p JOIN runs r ON r.id = p.run_id
              WHERE p.id = ?1",
            params![prompt_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (job, segment) = (row.opt_text(0)?, row.opt_text(1)?);
    drop(rows);
    Ok(match (job.as_deref(), segment.as_deref()) {
        (Some(job), Some(segment)) => crate::jobs::queries::home_uri_for_job_conn(conn, job)
            .await?
            .and_then(|home| question_uri_under_home(&home, segment)),
        _ => None,
    })
}

/// Whether a forward's resolution reminds its parent that the child's question
/// it forwards still waits on the parent's own answer.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ForwardReminder {
    IfSourceOpen,
    Never,
}

#[allow(clippy::too_many_arguments)]
async fn record_prompt_response_conn(
    conn: &cairn_db::storage::TrackedConnection,
    prompt_id: &str,
    resolution: &PromptResolution,
    rendered: &str,
    questions: &[Question],
    closer: &str,
    answered_at: i64,
    process_state: &crate::agent_process::process::AgentProcessState,
    provenance: &Option<crate::turns::queries::ResolutionProvenance>,
    reminder: ForwardReminder,
) -> DbResult<PromptRecord> {
    // First, before an MCP continuation can claim the answer: a withdrawn
    // question takes no answer from any path.
    if let Some(cause) = prompt_withdrawal_conn(conn, prompt_id).await? {
        return Ok(PromptRecord::Withdrawn(cause));
    }
    // Only an answer feeds an MCP tool's input; a closure was refused before
    // this transaction for an MCP-owned question.
    let mcp_claim = match resolution {
        PromptResolution::Answered(answers) => {
            super::mcp_continuation::record_and_claim_answer_conn(
                conn,
                prompt_id,
                answers,
                answered_at.saturating_mul(1000),
            )
            .await?
        }
        PromptResolution::Closed(_) => None,
    };
    let mut rows = conn
        .query(
            "
            SELECT p.run_id, r.issue_id, p.turn_id, r.job_id, r.session_id,
                   p.tool_use_id,
                   p.response,
                   p.uri_segment,
                   p.background,
                   COALESCE(p.job_id, r.job_id),
                   p.source_prompt_id
            FROM prompts p
            JOIN runs r ON p.run_id = r.id
            WHERE p.id = ?1
            ",
            params![prompt_id],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::internal(format!("prompt not found: {prompt_id}")))?;

    let run_id = row.text(0)?;
    let issue_id = row.opt_text(1)?;
    let predecessor_turn_id = row.opt_text(2)?;
    let job_id = row.opt_text(3)?;
    let session_id = row.opt_text(4)?;
    let tool_use_id = row.opt_text(5)?;
    let recorded = row.opt_text(6)?;
    let already_answered = recorded.is_some();
    let uri_segment = row.opt_text(7)?;
    let background = row.i64(8)? != 0;
    let prompt_job_id = row.opt_text(9)?;
    let source_prompt_id = row.opt_text(10)?;
    drop(rows);
    let question_uri = match (prompt_job_id.as_deref(), uri_segment.as_deref()) {
        (Some(job), Some(segment)) => crate::jobs::queries::home_uri_for_job_conn(conn, job)
            .await?
            .and_then(|home| question_uri_under_home(&home, segment)),
        _ => None,
    };
    let mut framed = framed_resolution(
        question_uri.as_deref().or(uri_segment.as_deref()),
        questions,
        resolution,
        rendered,
        closer,
    );
    if let (Some(source), ForwardReminder::IfSourceOpen) = (source_prompt_id.as_deref(), reminder) {
        if let Some(reminder) = forward_reminder_conn(conn, source).await? {
            framed.push_str(&reminder);
        }
    }
    let (mcp_wait_id, mcp_duplicate) = match mcp_claim {
        Some(super::mcp_continuation::AnswerClaim::Claimed { wait_id, .. }) => {
            (Some(wait_id), false)
        }
        Some(super::mcp_continuation::AnswerClaim::AlreadyConsumed { wait_id }) => {
            (Some(wait_id), true)
        }
        None => (None, false),
    };

    let duplicate = if mcp_wait_id.is_some() {
        mcp_duplicate
    } else if already_answered {
        true
    } else {
        conn.execute(
            "
            UPDATE prompts
            SET response = ?1, answered_at = ?2
            WHERE id = ?3 AND response IS NULL AND withdrawn_at IS NULL
            ",
            params![resolution.to_stored(), answered_at, prompt_id],
        )
        .await?
            == 0
    };
    if !duplicate {
        let _ =
            cairn_db::stored_status::notifications::question_closed(conn, prompt_id, answered_at)
                .await?;
    }

    // The answer and its successor commit together: a reader never sees an
    // answered question whose continuation is undecided. The minter classifies
    // rather than fails, so an open asking turn, a busy job, or a steer that
    // already continued the turn can never roll the answer back.
    let answer_owns_delivery = mcp_wait_id.is_none() && !duplicate;
    // A non-blocking question is no part of what holds its turn, so it never
    // mints on a turn another wait is holding: that wait's answer would then find
    // a stranger's successor and lose its own continuation.
    let held_by_another_wait = match predecessor_turn_id.as_deref() {
        Some(predecessor) if answer_owns_delivery && background => {
            turn_held_by_another_wait_conn(conn, predecessor).await?
        }
        _ => false,
    };
    let successor = match predecessor_turn_id.as_deref() {
        Some(predecessor) if answer_owns_delivery && !held_by_another_wait => {
            match ensure_host_wait_successor_conn(
                conn,
                &run_id,
                predecessor,
                HostWaitKind::Question,
            )
            .await?
            {
                // A sibling blocking question's successor is that answer's to
                // start, and its inline waiter may be about to.
                HostWaitSuccessor::Successor {
                    turn_id,
                    inserted: false,
                    ..
                } if background => Some(HostWaitSuccessor::ForeignSuccessor { turn_id }),
                successor => Some(successor),
            }
        }
        _ => None,
    };

    // When nothing resumes and no waiter takes the answer, the asker hears it from
    // a queued row, committed here beside the answer so that anyone reading the
    // answer can also see the delivery.
    use crate::messages::queued::Delivery;
    let boundary_delivery = match (&successor, job_id.as_deref()) {
        (None, Some(_)) if held_by_another_wait => Some(Delivery::Passive),
        (Some(HostWaitSuccessor::ProviderTurnOpen), Some(_))
            if !question_has_inline_waiter(
                process_state,
                background,
                &run_id,
                predecessor_turn_id.as_deref(),
            ) =>
        {
            Some(Delivery::Steer)
        }
        _ => None,
    };
    if let (Some(delivery), Some(job_id)) = (boundary_delivery, job_id.as_deref()) {
        crate::messages::queued::insert_question_answer_conn(
            conn,
            prompt_id,
            job_id,
            &framed,
            delivery,
            answered_at,
            provenance.as_ref(),
        )
        .await?;
    }

    crate::transitions::outcome::recompute_run_attention_conn(
        conn,
        job_id.as_deref(),
        issue_id.as_deref(),
    )
    .await?;

    Ok(PromptRecord::Recorded(Box::new(PromptResume {
        run_id,
        mcp_wait_id,
        session_id,
        predecessor_turn_id,
        successor,
        job_id,
        issue_id,
        tool_use_id,
        duplicate,
        background,
        boundary_delivery,
        recorded,
        question_uri,
        framed,
    })))
}

#[cfg(test)]
mod prompt_answer_tests {
    use super::*;
    use crate::mcp::types::QuestionOption;
    use serde_json::json;

    fn option(label: &str) -> QuestionOption {
        QuestionOption {
            label: label.to_string(),
            description: String::new(),
            recommended: false,
        }
    }

    fn questions() -> Vec<Question> {
        vec![
            Question {
                question: "Continue?".to_string(),
                header: Some("Confirm".to_string()),
                options: vec![option("Yes"), option("No")],
                multi_select: false,
            },
            Question {
                question: "Pick flags".to_string(),
                header: None,
                options: vec![option("A"), option("B")],
                multi_select: true,
            },
        ]
    }

    fn normalized(payload: Value) -> Result<Vec<(usize, String)>, String> {
        normalize_prompt_answer_payload(&questions(), &payload).map(|answers| {
            answers
                .into_answers()
                .into_iter()
                .map(|answer| (answer.index, answer.answer))
                .collect()
        })
    }

    fn pair(index: usize, answer: &str) -> (usize, String) {
        (index, answer.to_string())
    }

    #[test]
    fn choice_rationale_spellings_retain_selections_and_closure_notes() {
        let single = &questions()[..1];
        for answer in [json!("Yes"), json!({"selection": "Yes"})] {
            let payload = json!({"answer": answer, "answers": [{"index": 0, "selection": "No"}], "note": "Do not proceed until capacity exists"});
            assert!(
                normalize_prompt_resolution_payload(single, &payload).is_err(),
                "an ambiguous answer must not discard the selection or rationale"
            );
        }
        for payload in [
            json!({"answers": [{"index": 0, "selection": "Yes", "text": "  Because.\n\nKeep limits.\n"}]}),
            json!({"answers": [{"index": 0, "selection": "Yes"}], "note": "  Because.\n\nKeep limits.\n"}),
            json!({"answer": {"selection": "Yes", "text": "  Because.\n\nKeep limits.\n"}}),
            json!({"answer": {"selections": ["Yes"]}, "note": "  Because.\n\nKeep limits.\n"}),
        ] {
            let resolved = normalize_prompt_resolution_payload(single, &payload).unwrap();
            let answer = &resolved.answers().unwrap().answers()[0];
            assert_eq!(answer.selections, ["Yes"]);
            assert_eq!(answer.answer, "Yes\n\n  Because.\n\nKeep limits.\n");
        }
        let resolved = normalize_prompt_resolution_payload(
            &questions(),
            &json!({"answers": [
                {"index": 0, "selection": "No", "text": "Not yet"},
                {"index": 1, "selections": ["A", "B"], "text": "Both are required"}
            ]}),
        )
        .unwrap();
        assert_eq!(
            resolved.answers().unwrap().answers()[1].selections,
            ["A", "B"]
        );
        assert!(resolved
            .render(&questions())
            .contains("A, B\n\nBoth are required"));
        for form in ["handled", "moot"] {
            let payload = json!({form: true, "note": "  Already resolved  "});
            let (canonical, adjustments) = canonical_prompt_answer_payload(&payload).unwrap();
            assert_eq!(canonical, payload);
            assert!(adjustments.is_empty());
            let resolved = normalize_prompt_resolution_payload(single, &payload).unwrap();
            assert_eq!(resolved.form(), form);
            match resolved {
                PromptResolution::Closed(closure) => {
                    assert_eq!(closure.note(), Some("Already resolved"))
                }
                _ => panic!("a closure note must not become an answer"),
            }
        }
    }

    #[test]
    fn normalizes_single_question_shorthand_verbatim() {
        let questions = vec![Question {
            question: "Continue?".to_string(),
            header: None,
            options: vec![],
            multi_select: false,
        }];
        let text = "  Yes.\n\n1. a\n2. b\n";
        let answers =
            normalize_prompt_answer_payload(&questions, &json!({ "answer": text })).unwrap();
        assert_eq!(answers.answers()[0].answer, text);
    }

    #[test]
    fn normalizes_multi_select_answers() {
        assert_eq!(
            normalized(
                json!({"answers":[{"index":1,"selections":["A","B"]},{"index":0,"selection":"No"}]})
            )
            .unwrap(),
            vec![pair(0, "No"), pair(1, "A, B")]
        );
    }

    #[test]
    fn refuses_answers_that_leave_a_question_unanswered() {
        normalized(json!({"answers":[{"index":1,"selections":["A","B"]}]})).unwrap_err();
    }

    #[test]
    fn keeps_free_text_byte_for_byte() {
        let text = "\nSomething else\n\n- with a list\n";
        assert_eq!(
            normalized(json!({"answers":[{"index":0,"text":text},{"index":1,"selection":"A"}]}))
                .unwrap(),
            vec![pair(0, text), pair(1, "A")]
        );
    }

    #[test]
    fn normalizes_bare_string_shorthand_items() {
        assert_eq!(
            normalized(json!({"answers":[{"index":0,"selection":"Yes"},"free text for q2"]}))
                .unwrap(),
            vec![pair(0, "Yes"), pair(1, "free text for q2")]
        );
    }

    #[test]
    fn answer_shorthand_on_several_questions_takes_canonical_lines() {
        assert_eq!(
            normalized(json!({"answer":"Question 1: Yes\nand why\nQuestion 2: A"})).unwrap(),
            vec![pair(0, "Yes\nand why"), pair(1, "A")]
        );
        normalized(json!({"answer":"Yes\nA"})).unwrap_err();
    }
}
