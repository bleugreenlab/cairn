use super::waits::CALL_WAIT_BUDGET;
use super::{format_resolution_receipt, read_node_rows, read_task_rows, resume_refusal_line};

use cairn_common::query::QueryParam;
use cairn_core::internal::resource_support::values::QuestionRef;
use cairn_core_base::storage::{LocalDb, RowExt};

fn summarize_questions_json(questions_json: &str) -> String {
    serde_json::from_str::<serde_json::Value>(questions_json)
        .ok()
        .and_then(|value| {
            value.as_array().map(|items| {
                items
                    .iter()
                    .filter_map(|q| q.get("question").and_then(|text| text.as_str()))
                    .collect::<Vec<_>>()
                    .join("; ")
            })
        })
        .filter(|summary| !summary.is_empty())
        .unwrap_or_else(|| "(question)".to_string())
}

struct NodeQuestionRow {
    prompt_id: String,
    run_id: String,
    segment: String,
    uri: Option<String>,
    questions_json: String,
    response: Option<String>,
    answered: bool,
    answered_at: Option<i64>,
    created_at: i64,
    background: bool,
    context: Option<String>,
    pending: bool,
    resolution: Option<cairn_db::models::ResolutionReceipt>,
    withdrawn: Option<Option<String>>,
    resume_error: Option<String>,
    condition: Option<QuestionCondition>,
}

struct QuestionCondition {
    until_json: String,
    fired_kind: Option<String>,
    fired_reason: Option<String>,
}

impl QuestionCondition {
    fn rendered(&self) -> String {
        let clauses = cairn_core::internal::execution::approvals::parse_until(&self.until_json);
        cairn_core::internal::execution::approvals::render_until(
            &cairn_core::internal::execution::gates::authoring::gate_vocabulary(),
            &clauses,
        )
    }

    fn state(&self) -> &str {
        self.fired_kind.as_deref().unwrap_or("open")
    }
}

const QUESTION_STATES: [&str; 6] = ["open", "lapsed", "answered", "handled", "moot", "withdrawn"];

// WHY: an MCP input request's answer stamps `answered_at` in milliseconds, every other
// path in seconds.
fn epoch_seconds(at: i64) -> i64 {
    if at > 100_000_000_000 {
        at / 1000
    } else {
        at
    }
}

impl NodeQuestionRow {
    fn stored(&self) -> Option<cairn_core::models::question::StoredAnswer> {
        self.response
            .as_deref()
            .filter(|response| !response.is_empty())
            .map(cairn_core::models::question::PromptAnswers::decode_stored)
    }

    fn questions(&self) -> Vec<cairn_core::models::question::Question> {
        cairn_core::models::question::decode_stored_questions(&self.questions_json)
            .unwrap_or_default()
    }

    fn state(&self) -> &'static str {
        if self.answered {
            self.stored().map_or("answered", |stored| stored.form())
        } else if self.withdrawn.is_some() {
            "withdrawn"
        } else if self.pending {
            "open"
        } else {
            "lapsed"
        }
    }

    fn unresolved(&self) -> bool {
        matches!(self.state(), "open" | "lapsed")
    }

    fn mode(&self) -> &'static str {
        if self.background {
            "non-blocking"
        } else {
            "blocking"
        }
    }

    fn closes_when(&self) -> Option<String> {
        self.condition
            .as_ref()
            .filter(|condition| condition.fired_kind.is_none() && self.unresolved())
            .map(QuestionCondition::rendered)
    }

    fn address(&self) -> String {
        self.uri
            .clone()
            .unwrap_or_else(|| format!("cairn:~/questions/{}", self.segment))
    }
}

async fn load_node_questions(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Vec<NodeQuestionRow> {
    load_question_rows(conn, job_id, "r.job_id = ?1", job_id).await
}

async fn load_node_question(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    segment: &str,
) -> Option<NodeQuestionRow> {
    let id = cairn_db::storage::address_lookup::QUESTION_BY_SEGMENT
        .fetch_one(conn, (job_id, segment))
        .await
        .ok()
        .flatten()?
        .text(0)
        .ok()?;
    load_question_rows(conn, job_id, "p.id = ?1", &id)
        .await
        .into_iter()
        .next()
}

async fn load_question_rows(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    filter: &str,
    value: &str,
) -> Vec<NodeQuestionRow> {
    let home = cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, job_id)
        .await
        .ok()
        .flatten();
    let mut questions = Vec::new();
    let sql = format!(
        "
            SELECT p.uri_segment, p.questions, p.response, p.answered_at,
                   p.resolution_id, p.resolution_surface, p.resolution_provider,
                   p.resolution_conversation, p.resolution_actor, p.created_at,
                   p.withdrawn_at, p.withdrawn_cause, p.resume_error, p.id,
                   p.background, p.context, {pending},
                   (SELECT c.until_json FROM ask_conditions c
                     WHERE c.ask_kind = 'question' AND c.ask_id = p.id
                     ORDER BY c.created_at DESC LIMIT 1),
                   (SELECT c.fired_kind FROM ask_conditions c
                     WHERE c.ask_kind = 'question' AND c.ask_id = p.id
                     ORDER BY c.created_at DESC LIMIT 1),
                   (SELECT c.fired_reason FROM ask_conditions c
                     WHERE c.ask_kind = 'question' AND c.ask_id = p.id
                     ORDER BY c.created_at DESC LIMIT 1),
                   p.run_id
            FROM prompts p
            JOIN runs r ON p.run_id = r.id
            JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
            LEFT JOIN turns pt ON pt.id = p.turn_id
            WHERE {filter}
            ORDER BY p.created_at ASC, p.id ASC
            ",
        pending = cairn_db::pending_question_sql!()
    );
    if let Ok(mut rows) = conn.query(&sql, (value,)).await {
        let mut fallback_ordinal = 0;
        while let Ok(Some(row)) = rows.next().await {
            let (Ok(segment), Ok(questions_json), Ok(response), Ok(answered_at)) = (
                row.opt_text(0),
                row.text(1),
                row.opt_text(2),
                row.opt_i64(3),
            ) else {
                continue;
            };
            fallback_ordinal += 1;
            let segment = segment.unwrap_or_else(|| format!("q-{}", fallback_ordinal));
            let uri = home.as_deref().and_then(|home| {
                cairn_core::internal::authorization::prompts::question_uri_under_home(
                    home, &segment,
                )
            });
            questions.push(NodeQuestionRow {
                prompt_id: row.text(13).unwrap_or_default(),
                run_id: row.text(20).unwrap_or_default(),
                segment,
                uri,
                questions_json,
                response,
                answered: answered_at.is_some(),
                answered_at: answered_at.map(epoch_seconds),
                created_at: row.i64(9).unwrap_or_default(),
                background: row.opt_i64(14).ok().flatten().unwrap_or(0) != 0,
                context: row.opt_text(15).ok().flatten(),
                pending: row.opt_i64(16).ok().flatten().unwrap_or(0) != 0,
                resolution: row.opt_text(5).ok().flatten().map(|surface| {
                    cairn_db::models::ResolutionReceipt {
                        id: row.opt_text(4).ok().flatten(),
                        surface,
                        provider: row.opt_text(6).ok().flatten(),
                        conversation: row.opt_text(7).ok().flatten(),
                        actor: row.opt_text(8).ok().flatten(),
                        resolved_at: answered_at.unwrap_or_else(|| row.i64(9).unwrap_or_default()),
                    }
                }),
                withdrawn: row
                    .opt_i64(10)
                    .ok()
                    .flatten()
                    .map(|_| row.opt_text(11).ok().flatten()),
                resume_error: row.opt_text(12).ok().flatten(),
                condition: row
                    .opt_text(17)
                    .ok()
                    .flatten()
                    .map(|until_json| QuestionCondition {
                        until_json,
                        fired_kind: row.opt_text(18).ok().flatten(),
                        fired_reason: row.opt_text(19).ok().flatten(),
                    }),
            });
        }
    }
    questions
}

async fn load_addressed_questions(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
) -> Result<Vec<NodeQuestionRow>, String> {
    match task_name {
        None => read_node_rows(db, project_key, number, exec_seq, node_name, |conn, job| {
            Box::pin(async move { load_node_questions(conn, &job.id).await })
        })
        .await
        .map(|(_, questions)| questions),
        Some(task_name) => read_task_rows(
            db,
            project_key,
            number,
            exec_seq,
            node_name,
            task_name,
            |conn, _parent_job, task_job| {
                Box::pin(async move { load_node_questions(conn, &task_job.id).await })
            },
        )
        .await
        .map(|(_, _, questions)| questions),
    }
}

async fn load_addressed_question(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    segment: &str,
) -> Result<Option<NodeQuestionRow>, String> {
    let wanted = segment.to_string();
    match task_name {
        None => read_node_rows(
            db,
            project_key,
            number,
            exec_seq,
            node_name,
            move |conn, job| {
                let wanted = wanted.clone();
                Box::pin(async move { load_node_question(conn, &job.id, &wanted).await })
            },
        )
        .await
        .map(|(_, question)| question),
        Some(task_name) => read_task_rows(
            db,
            project_key,
            number,
            exec_seq,
            node_name,
            task_name,
            move |conn, _parent_job, task_job| {
                let wanted = wanted.clone();
                Box::pin(async move { load_node_question(conn, &task_job.id, &wanted).await })
            },
        )
        .await
        .map(|(_, _, question)| question),
    }
}

fn asker_label(node_name: &str, task_name: Option<&str>) -> String {
    match task_name {
        Some(task_name) => format!("{node_name}/task/{task_name}"),
        None => node_name.to_string(),
    }
}

pub(crate) async fn question_view(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    reference: QuestionRef<'_>,
) -> Result<serde_json::Value, String> {
    let question = match reference {
        QuestionRef::Uri(uri) => {
            let resource = cairn_uri::parse_uri(uri)
                .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok());
            let Some(question) = resource.as_ref().and_then(|r| r.as_question()) else {
                return Err(format!("{uri} is not a question's URI"));
            };
            let db = orch.db.for_project(question.project).await;
            load_addressed_questions(
                &db,
                question.project,
                question.number,
                question.exec_seq,
                &question.node_id,
                question.task_name,
            )
            .await?
            .into_iter()
            .find(|q| q.segment == question.segment)
        }
        QuestionRef::Prompt(prompt_id) => {
            let db = cairn_core_base::routing::owning_db_for_prompt(&orch.db, prompt_id)
                .await
                .map_err(|error| error.to_string())?;
            let prompt = prompt_id.to_string();
            db.read(move |conn| {
                let prompt = prompt.clone();
                Box::pin(async move {
                    let job = cairn_core_base::storage::query_opt_text_conn(
                        conn,
                        "SELECT r.job_id FROM prompts p JOIN runs r ON r.id = p.run_id WHERE p.id = ?1",
                        cairn_db::turso::params![prompt.as_str()],
                    )
                    .await?;
                    Ok(match job {
                        Some(job) => load_node_questions(conn, &job)
                            .await
                            .into_iter()
                            .find(|q| q.prompt_id == prompt),
                        None => None,
                    })
                })
            })
            .await
            .map_err(|error| error.to_string())?
        }
    };
    let question = question.ok_or_else(|| "question not found".to_string())?;
    let aliases = cairn_core_base::identity::display::principal_aliases(&orch.db.local).await;
    Ok(question.view(&aliases))
}

fn resolution_actor_label(
    aliases: &cairn_common::identity::display::PrincipalAliases,
    actor: &str,
) -> String {
    if let Ok(appearance) =
        serde_json::from_str::<cairn_common::identity::AppearanceSnapshot>(actor)
    {
        return aliases.appearance_label(&appearance);
    }
    match serde_json::from_str::<cairn_common::identity::PrincipalRef>(actor) {
        Ok(principal) => aliases.display(Some(&principal), None).label,
        Err(_) => actor.to_string(),
    }
}

impl NodeQuestionRow {
    fn view(
        &self,
        aliases: &cairn_common::identity::display::PrincipalAliases,
    ) -> serde_json::Value {
        let questions = self.questions();
        let resolution = self.stored().map(|stored| {
            let mut resolution = serde_json::json!({
                "form": stored.form(),
                "rendered": stored.render(&questions),
                "at": self.answered_at,
            });
            match &stored {
                cairn_core::models::question::StoredAnswer::Closed(closure) => {
                    resolution["note"] = serde_json::json!(closure.note());
                    resolution["by"] = match closure.condition() {
                        Some(condition) => serde_json::json!({ "condition": condition }),
                        None => self.receipt_view(aliases),
                    };
                }
                cairn_core::models::question::StoredAnswer::Answers(answers) => {
                    resolution["answers"] = serde_json::json!(answers.answers());
                    resolution["by"] = self.receipt_view(aliases);
                }
                cairn_core::models::question::StoredAnswer::Legacy(_) => {
                    resolution["by"] = self.receipt_view(aliases);
                }
            }
            resolution
        });
        serde_json::json!({
            "promptId": self.prompt_id,
            "runId": self.run_id,
            "uri": self.uri,
            "segment": self.segment,
            "blocking": !self.background,
            "questions": questions,
            "context": self.context,
            "createdAt": self.created_at,
            "state": self.state(),
            "resolution": resolution,
            "withdrawnCause": self.withdrawn.clone().flatten(),
            "withdrawnReason": self.withdrawn.as_ref().map(|cause| {
                cause
                    .as_deref()
                    .and_then(|cause| {
                        serde_json::from_value::<cairn_core_base::handoff::WithdrawalCause>(
                            serde_json::Value::String(cause.to_string()),
                        )
                        .ok()
                    })
                    .map(|cause| cause.sentence())
                    .unwrap_or("its recorded cause could not be read")
            }),
            "mootWhen": self.condition.as_ref().map(|condition| serde_json::json!({
                "clauses": condition.rendered(),
                "state": condition.state(),
                "reason": condition.fired_reason,
            })),
        })
    }

    fn receipt_view(
        &self,
        aliases: &cairn_common::identity::display::PrincipalAliases,
    ) -> serde_json::Value {
        match &self.resolution {
            Some(receipt) => serde_json::json!({
                "surface": receipt.surface,
                "actor": receipt.actor.as_deref().map(|actor| resolution_actor_label(aliases, actor)),
            }),
            None => serde_json::Value::Null,
        }
    }
}

fn question_state_filter(params: &[QueryParam]) -> Result<Option<String>, String> {
    if let Some(other) = params.iter().find(|param| param.key != "state") {
        return Err(format!(
            "Query parameter {} is not supported on node questions resources; the one filter is state",
            other.key
        ));
    }
    match params.iter().rev().find(|param| param.key == "state") {
        None => Ok(None),
        Some(param) if QUESTION_STATES.contains(&param.value.as_str()) => {
            Ok(Some(param.value.clone()))
        }
        Some(param) => Err(format!(
            "state={} is not a question state; one of {}",
            param.value,
            QUESTION_STATES.join(", ")
        )),
    }
}

pub(crate) async fn read_questions(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    params: &[QueryParam],
) -> Result<String, String> {
    let state = match question_state_filter(params) {
        Ok(state) => state,
        Err(error) => return Err(error),
    };
    let mut questions =
        match load_addressed_questions(db, project_key, number, exec_seq, node_name, task_name)
            .await
        {
            Ok(questions) => questions,
            Err(error) => return Err(error),
        };
    let total = questions.len();
    questions.retain(|question| {
        state
            .as_deref()
            .is_none_or(|state| question.state() == state)
    });
    questions.reverse();
    let now = chrono::Utc::now().timestamp();

    let mut output = format!("# Questions — {}\n\n", asker_label(node_name, task_name));
    if total == 0 {
        output.push_str("No questions asked yet.\n\n");
    } else if questions.is_empty() {
        output.push_str(&format!(
            "No {} questions ({total} in all).\n\n",
            state.as_deref().unwrap_or_default()
        ));
    } else {
        match state.as_deref() {
            Some(state) => output.push_str(&format!(
                "{} {state} question(s) of {total}, newest first\n\n",
                questions.len()
            )),
            None => output.push_str(&format!("{total} question(s), newest first\n\n")),
        }
        for question in &questions {
            let mut line = format!(
                "- [{}]({}) · {} · {} · {} · asked {} ago",
                question.segment,
                question.address(),
                question.state(),
                question.mode(),
                summarize_questions_json(&question.questions_json),
                cairn_core::internal::clock::format_elapsed(
                    now.saturating_sub(question.created_at).max(0)
                ),
            );
            if let Some(at) = question.answered_at {
                line.push_str(&format!(
                    " · {} {} ago",
                    question.state(),
                    cairn_core::internal::clock::format_elapsed(now.saturating_sub(at).max(0))
                ));
            }
            if let Some(closes) = question.closes_when() {
                line.push_str(&format!(" · closes when {closes}"));
            }
            output.push_str(&line);
            output.push('\n');
            if let Some(stored) = question.stored() {
                let answer = stored.render(&question.questions());
                output.push_str(&format!("  → {}\n", answer.replace('\n', "\n    ")));
            }
            if let Some(receipt) = &question.resolution {
                output.push_str(&format!("  {}\n", format_resolution_receipt(receipt)));
            }
            if let Some(line) = resume_refusal_line(question.resume_error.as_deref()) {
                output.push_str(&format!("  \u{26a0} {line}\n"));
            }
        }
        output.push('\n');
    }
    Ok(output)
}

pub(crate) async fn read_question(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    segment: &str,
) -> Result<String, String> {
    let question = match load_addressed_question(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        segment,
    )
    .await
    {
        Ok(question) => question,
        Err(error) => return Err(error),
    };
    let asker = asker_label(node_name, task_name);
    let Some(question) = question else {
        return Err(format!(
            "Question '{}' not found for '{}' in issue {}/{}",
            segment, asker, project_key, number
        ));
    };
    let now = chrono::Utc::now().timestamp();

    let mut output = format!("# Question {} — {}\n\n", segment, asker);
    output.push_str(&format!(
        "Status: {} · {}\n",
        question.state(),
        question.mode()
    ));
    output.push_str(&format!(
        "Asked: {} ago\n",
        cairn_core::internal::clock::format_elapsed(now.saturating_sub(question.created_at).max(0))
    ));
    if let Some(uri) = question.uri.as_deref() {
        output.push_str(&format!("URI: {uri}\n"));
    }
    output.push('\n');

    for item in question.questions() {
        output.push_str(&format!("## {}\n\n", item.question));
        if !item.options.is_empty() {
            for option in &item.options {
                let recommended = if option.recommended {
                    " (recommended)"
                } else {
                    ""
                };
                output.push_str(&format!(
                    "- **{}**{recommended}: {}\n",
                    option.label, option.description
                ));
            }
            output.push('\n');
        }
    }

    if let Some(context) = question.context.as_deref() {
        output.push_str(&format!("## Context\n\n{context}\n\n"));
    }
    if let Some(condition) = question.condition.as_ref() {
        let standing = match (condition.state(), condition.fired_reason.as_deref()) {
            ("open", _) => {
                "open: the question closes itself as moot when this comes true".to_string()
            }
            (state, Some(reason)) => format!("{state}: {reason}"),
            (state, None) => state.to_string(),
        };
        output.push_str(&format!(
            "## Closes when\n\n{} ({standing})\n\n",
            condition.rendered()
        ));
    }

    match question.stored() {
        Some(stored) => {
            output.push_str(&format!(
                "## Response\n\n{}\n\n",
                stored.render(&question.questions())
            ));
            let by = match (&stored, &question.resolution) {
                (cairn_core::models::question::StoredAnswer::Closed(closure), _)
                    if closure.condition().is_some() =>
                {
                    Some("Resolved by its moot_when condition".to_string())
                }
                (_, Some(receipt)) => Some(format_resolution_receipt(receipt)),
                _ => None,
            };
            if let Some(by) = by {
                let when = question
                    .answered_at
                    .map(|at| {
                        format!(
                            ", {} ago",
                            cairn_core::internal::clock::format_elapsed(
                                now.saturating_sub(at).max(0)
                            )
                        )
                    })
                    .unwrap_or_default();
                output.push_str(&format!("{by}{when}\n\n"));
            }
        }
        None => match &question.withdrawn {
            Some(cause) => {
                let sentence = cause
                    .as_deref()
                    .and_then(|cause| {
                        serde_json::from_value::<cairn_core_base::handoff::WithdrawalCause>(
                            serde_json::Value::String(cause.to_string()),
                        )
                        .ok()
                    })
                    .map(|cause| cause.sentence())
                    .unwrap_or("its recorded cause could not be read");
                output.push_str(&format!("## Response\n\n(withdrawn: {sentence})\n\n"));
            }
            None => output.push_str("## Response\n\n(awaiting answer)\n\n"),
        },
    }
    if let Some(line) = resume_refusal_line(question.resume_error.as_deref()) {
        output.push_str(&format!("## Resume\n\n{line}\n\n"));
    }

    Ok(output)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn wait_for_question(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    segment: &str,
    reader_run_id: Option<&str>,
) -> Result<String, String> {
    const TICK: std::time::Duration = std::time::Duration::from_secs(5);
    let mut rx = orch.prompt_responses.subscribe();
    let deadline = tokio::time::Instant::now() + CALL_WAIT_BUDGET;
    loop {
        let read =
            load_addressed_questions(db, project_key, number, exec_seq, node_name, task_name);
        let question = match read.await {
            Ok(questions) => questions.into_iter().find(|q| q.segment == segment),
            Err(error) => return Err(error),
        };
        let Some(question) = question else {
            return Err(format!(
                "question {segment} not found for {}",
                asker_label(node_name, task_name)
            ));
        };
        match question.state() {
            "open" | "lapsed" => {}
            "withdrawn" => {
                return Ok(serde_json::json!({
                    "state": "withdrawn",
                    "cause": question.withdrawn.flatten(),
                })
                .to_string())
            }
            state => {
                if let Some(run_id) = reader_run_id {
                    if let Err(error) =
                        cairn_core::messages::queued::take_question_answer_for_reader(
                            db,
                            run_id,
                            &question.prompt_id,
                        )
                        .await
                    {
                        log::warn!("{error}; the answer may also arrive at a tool boundary");
                    }
                }
                let questions = question.questions();
                let Some(stored) = question.stored() else {
                    return Ok(serde_json::json!({ "state": state, "text": "" }).to_string());
                };
                let text = stored.render(&questions);
                return Ok(match stored {
                    cairn_core::models::question::StoredAnswer::Closed(closure) => {
                        let mut body = serde_json::json!({ "state": state, "text": text });
                        if let Some(note) = closure.note() {
                            body["note"] = serde_json::json!(note);
                        }
                        if let Some(condition) = closure.condition() {
                            body["condition"] = serde_json::json!(condition);
                        }
                        body.to_string()
                    }
                    stored => {
                        let answers = stored
                            .into_answers(questions.len())
                            .map(|answers| answers.into_answers())
                            .unwrap_or_default();
                        serde_json::json!({ "state": state, "answers": answers, "text": text })
                            .to_string()
                    }
                });
            }
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(serde_json::json!({ "state": "pending" }).to_string());
        }
        if let Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) =
            tokio::time::timeout(remaining.min(TICK), rx.recv()).await
        {
            tokio::time::sleep(remaining.min(TICK)).await
        }
    }
}
