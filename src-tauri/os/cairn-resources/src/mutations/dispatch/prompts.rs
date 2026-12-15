//! Question / permission / task-append prompt dispatch, relocated from dispatch.rs.

use super::super::{build_failure, payload_non_empty_str, payload_str};
use cairn_common::authorization::AuthorityLifetimeKind;
use cairn_core::internal::authorization::permission::{
    AnswerSurface, PermissionAnswer, PermissionDecision, PermissionScope, ResolveOutcome,
};
use cairn_core::internal::authorization::prompts as planning;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

/// Parse a permission answer payload into the decision plus both lifetime
/// concepts.
///
/// One resource addresses three kinds of pending request — a fence crossing, a
/// legacy tool prompt, and an authority request — so the payload carries both
/// lifetime keys and the resolver applies whichever the stored request actually
/// is. They are separate keys, not one merged field, because they mean
/// genuinely different things: `scope` reuses a concrete containment exception
/// for this process, `lifetime` mints a journaled, revocable authority grant.
///
/// This resource is agent-reachable, so the answer it builds carries no
/// operator capability. `lifetime` is still parsed and still validated here — a
/// nonsense value is a payload error whoever sent it — but on an authority
/// prompt the resolver refuses the allow outright, whichever lifetime was
/// asked for. An agent approving its own escalation is the thing this whole
/// path exists to prevent. The resolver separately checks authenticated
/// ancestor lineage before accepting any non-operator answer.
///
/// `message` is a deny's reason or workaround, delivered to the requesting
/// agent with its refusal. An allow has nothing to explain to the agent the
/// way a refusal does, so a message on one is refused rather than dropped.
///
/// Returns the parsed answer alongside the raw decision word for the summary.
/// An `answers[]` that answers one question more than once keeps the last
/// answer given for it, and names each one it replaced. A question takes one
/// answer; the later one is the asker's correction of the earlier.
fn keep_last_answer_per_question(
    payload: &serde_json::Value,
) -> (serde_json::Value, Vec<cairn_common::adjustment::Adjustment>) {
    let Some(answers) = payload.get("answers").and_then(serde_json::Value::as_array) else {
        return (payload.clone(), Vec::new());
    };
    let index_of =
        |entry: &serde_json::Value| entry.get("index").and_then(serde_json::Value::as_u64);
    let mut kept: Vec<serde_json::Value> = Vec::with_capacity(answers.len());
    let mut adjustments = Vec::new();
    for entry in answers {
        if let Some(index) = index_of(entry) {
            if let Some(earlier) = kept.iter().position(|seen| index_of(seen) == Some(index)) {
                let replaced = kept.remove(earlier);
                adjustments.push(cairn_common::adjustment::Adjustment::new(
                    format!("payload.answers (index {index})"),
                    format!("`{replaced}` then `{entry}`"),
                    "the last answer",
                    "a question takes one answer, so a later one replaces an earlier",
                ));
            }
        }
        kept.push(entry.clone());
    }
    if adjustments.is_empty() {
        return (payload.clone(), adjustments);
    }
    let mut payload = payload.clone();
    payload["answers"] = serde_json::Value::Array(kept);
    (payload, adjustments)
}

#[cfg(test)]
mod answer_tests {
    use super::keep_last_answer_per_question;

    #[test]
    fn a_question_answered_twice_keeps_the_last_answer_and_says_so() {
        let payload = serde_json::json!({"answers": [
            {"index": 0, "selection": "Yes"},
            {"index": 1, "text": "why"},
            {"index": 0, "selection": "No"}
        ]});
        let (kept, adjusted) = keep_last_answer_per_question(&payload);
        assert_eq!(
            kept["answers"],
            serde_json::json!([{"index": 1, "text": "why"}, {"index": 0, "selection": "No"}])
        );
        assert_eq!(adjusted.len(), 1);
        let once = serde_json::json!({"answers": [{"index": 0, "selection": "Yes"}]});
        assert_eq!(
            keep_last_answer_per_question(&once),
            (once.clone(), Vec::new())
        );
    }
}

fn parse_permission_answer(
    payload: &serde_json::Value,
) -> Result<(PermissionAnswer, &'static str), String> {
    let (decision, decision_word) = match payload_str(payload, "decision", &[])
        .ok_or_else(|| "payload.decision is required (allow|deny)".to_string())?
    {
        "allow" => (PermissionDecision::Allow, "allow"),
        "deny" => (PermissionDecision::Deny, "deny"),
        other => {
            return Err(format!(
                "invalid decision '{other}'; expected allow or deny"
            ))
        }
    };
    let scope = match payload_str(payload, "scope", &[]).unwrap_or("once") {
        "once" => PermissionScope::Once,
        "session" => PermissionScope::Session,
        other => return Err(format!("invalid scope '{other}'; expected once or session")),
    };
    let lifetime = match payload_str(payload, "lifetime", &[]) {
        Some(raw) => Some(AuthorityLifetimeKind::parse(raw)?),
        None => None,
    };
    let expires_at = match payload.get("expiresInSeconds") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => {
            let seconds = value
                .as_i64()
                .filter(|seconds| *seconds > 0)
                .ok_or_else(|| "payload.expiresInSeconds must be a positive integer".to_string())?;
            Some(chrono::Utc::now().timestamp() + seconds)
        }
    };
    let note = match payload.get("message") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(message)) => {
            Some(message.trim()).filter(|message| !message.is_empty())
        }
        Some(_) => return Err("payload.message must be a string".to_string()),
    };
    if note.is_some() && matches!(decision, PermissionDecision::Allow) {
        return Err(
            "payload.message rides only on a deny; append to the node's messages to say \
                    something with an allow"
                .to_string(),
        );
    }
    let answer = PermissionAnswer::from_surface(decision, AnswerSurface::ResourcePatch)
        .with_containment_scope(scope)
        .with_lifetime(lifetime)
        .with_expiry(expires_at);
    Ok((
        match note {
            Some(note) => answer.with_note(note),
            None => answer,
        },
        decision_word,
    ))
}

/// What a `permissions` patch reports. An answer that arrived after another
/// had won is told what won, not that it was refused.
fn permission_receipt(segment: &str, outcome: ResolveOutcome, decision: &str) -> String {
    if let Some(notice) = outcome.withdrawn {
        notice
    } else if let Some(prior) = outcome.prior {
        prior.receipt(segment)
    } else if outcome.duplicate {
        format!("Permission {segment} was already answered")
    } else {
        format!("Answered permission {segment}: {decision}")
    }
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let summary = match (resource, item.mode) {
        (CairnResource::NodeTasks { .. }, ChangeMode::Append) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "task append requires payload"))?;
            let subagent = payload_non_empty_str(payload, "subagentType", &["subagent_type"])
                .ok_or_else(|| build_failure(index, item, "payload.subagentType is required"))?;
            if dry_run {
                format!("Would spawn task: {subagent}")
            } else {
                // Apply routes task appends through the blocking group before reaching
                // dispatch; arriving here means the caller bypassed that path.
                return Err(build_failure(
                    index,
                    item,
                    "internal: task append must run through the blocking group, not dispatch",
                ));
            }
        }
        (CairnResource::NodeCalls { .. }, ChangeMode::Append) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "call append requires payload"))?;
            let prompt = payload_non_empty_str(payload, "prompt", &[])
                .ok_or_else(|| build_failure(index, item, "payload.prompt is required"))?;
            if dry_run {
                let head: String = prompt.chars().take(48).collect();
                format!("Would spawn call: {head}")
            } else {
                // Apply routes call appends through the blocking group before reaching
                // dispatch; arriving here means the caller bypassed that path.
                return Err(build_failure(
                    index,
                    item,
                    "internal: call append must run through the blocking group, not dispatch",
                ));
            }
        }
        (
            CairnResource::NodeQuestion { .. }
            | CairnResource::ThreadQuestion { .. }
            | CairnResource::TaskQuestion { .. },
            ChangeMode::Patch | ChangeMode::Append,
        ) => {
            let Some(cairn_uri::QuestionAddress {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                segment,
            }) = resource.as_question()
            else {
                return Ok(None);
            };
            let node_id = node_id.as_ref();
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "question answer requires payload"))?;
            let withdraw = match payload.get("withdraw") {
                None | Some(serde_json::Value::Null) | Some(serde_json::Value::Bool(false)) => {
                    false
                }
                Some(serde_json::Value::Bool(true)) => true,
                Some(_) => {
                    return Err(build_failure(
                        index,
                        item,
                        "payload.withdraw is true or omitted",
                    ))
                }
            };
            let answering = ["answer", "answers", "handled", "moot"]
                .into_iter()
                .any(|key| payload.get(key).is_some());
            if withdraw && answering {
                return Err(build_failure(
                    index,
                    item,
                    "payload.withdraw takes the question back; it does not ride with an answer, handled or moot",
                ));
            }
            if !withdraw && !answering {
                return Err(build_failure(
                    index,
                    item,
                    "payload.answer or payload.answers is required (or handled:true or moot:true; the asker may withdraw:true)",
                ));
            }
            if dry_run {
                let verb = if withdraw { "withdraw" } else { "answer" };
                let asker = match task_name {
                    Some(task) => format!("{node_id}/task/{task}"),
                    None => node_id.to_string(),
                };
                format!(
                    "Would {verb} question {} for {}-{}/{}/{}",
                    segment, project, number, exec_seq, asker
                )
            } else if withdraw {
                planning::withdraw_node_question(
                    orch, request, project, number, exec_seq, node_id, task_name, segment,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?
            } else {
                // A child thread's question is asked of its parent (tenet
                // 1510): from this agent-facing path only the parent thread
                // (its session or a task it spawned) answers it. The operator
                // answers in the app as for any question. The parent is the
                // asking thread's live one, never the one its address named:
                // a move hands the question to the new parent at once.
                if let cairn_uri::NodeAddress::Thread { home } =
                    cairn_uri::NodeAddress::new(number, exec_seq, node_id)
                {
                    let db = orch.db.for_project(project).await;
                    let live_parent = db
                        .read(|conn| {
                            let (project, home) = (project.to_string(), home.clone());
                            Box::pin(async move {
                                let Some(child) = cairn_db::lineage::thread_id_for_home_conn(
                                    conn, &project, &home,
                                )
                                .await?
                                else {
                                    return Ok(None);
                                };
                                let Some((key, child_home)) =
                                    cairn_db::lineage::home_for_thread_conn(conn, &child).await?
                                else {
                                    return Ok(None);
                                };
                                let Some(parent_home) = child_home.parent_home() else {
                                    return Ok(None);
                                };
                                let parent = cairn_db::lineage::thread_id_for_home_conn(
                                    conn,
                                    &key,
                                    &parent_home,
                                )
                                .await?;
                                Ok(Some((child_home, parent_home, parent)))
                            })
                        })
                        .await
                        .map_err(|error| build_failure(index, item, error.to_string()))?;
                    if let Some((child_home, parent_home, parent_id)) = live_parent {
                        let acting = super::threads::acting_thread(orch, request, project)
                            .await
                            .map(|(id, _)| id);
                        if parent_id.is_none() || acting != parent_id {
                            return Err(build_failure(
                                index,
                                item,
                                format!(
                                    "{} is a child thread, and its questions are asked of its parent: only {} answers them (the operator answers in the app)",
                                    cairn_uri::build_thread_uri(project, &child_home),
                                    cairn_uri::build_thread_uri(project, &parent_home)
                                ),
                            ));
                        }
                    }
                }
                let actor = cairn_core::internal::callback::run_context::authenticated_agent(
                    &orch.db, request,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?
                .home;
                let (payload, mut replaced) = keep_last_answer_per_question(payload);
                let (payload, adjusted) = planning::canonical_prompt_answer_payload(&payload)
                    .map_err(|error| build_failure(index, item, error))?;
                replaced.extend(adjusted);
                let outcome = planning::answer_node_question_with_provenance(
                    orch,
                    project,
                    number,
                    exec_seq,
                    node_id,
                    task_name,
                    segment,
                    &payload,
                    cairn_core::turns::queries::ResolutionProvenance::new(
                        cairn_common::identity::AppearanceTransport::ResourcePatch,
                        Some(actor),
                    ),
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let summary = if let Some(notice) = outcome.withdrawn {
                    notice
                } else if outcome.duplicate {
                    outcome.duplicate_summary(segment)
                } else {
                    outcome.answered_summary(segment)
                };
                cairn_common::adjustment::with_summary(summary, &replaced)
            }
        }
        (
            CairnResource::NodePermission {
                project,
                number,
                exec_seq,
                node_id,
                segment,
            },
            ChangeMode::Patch,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "permission answer requires payload"))?;
            let (answer, decision_str) = parse_permission_answer(payload)
                .map_err(|error| build_failure(index, item, error))?;
            if dry_run {
                format!(
                    "Would answer permission {} for {}-{}/{}/{}",
                    segment, project, number, exec_seq, node_id
                )
            } else {
                let agent = cairn_core::internal::callback::run_context::authenticated_agent(
                    &orch.db, request,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let (actor, appearance) = agent
                    .appearance(chrono::Utc::now().timestamp())
                    .map_err(|error| build_failure(index, item, error))?;
                let answer = answer
                    .with_authenticated_appearance(actor, appearance)
                    .map_err(|error| build_failure(index, item, error))?;
                let outcome =
                    cairn_core::internal::authorization::permission::answer_node_permission(
                        orch, project, *number, *exec_seq, node_id, None, segment, answer,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                permission_receipt(segment, outcome, decision_str)
            }
        }
        (
            CairnResource::TaskPermission {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                segment,
            },
            ChangeMode::Patch,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "permission answer requires payload"))?;
            let (answer, decision_str) = parse_permission_answer(payload)
                .map_err(|error| build_failure(index, item, error))?;
            if dry_run {
                format!(
                    "Would answer permission {} for {}-{}/{}/{}/task/{}",
                    segment, project, number, exec_seq, node_id, task_name
                )
            } else {
                let agent = cairn_core::internal::callback::run_context::authenticated_agent(
                    &orch.db, request,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let (actor, appearance) = agent
                    .appearance(chrono::Utc::now().timestamp())
                    .map_err(|error| build_failure(index, item, error))?;
                let answer = answer
                    .with_authenticated_appearance(actor, appearance)
                    .map_err(|error| build_failure(index, item, error))?;
                let outcome =
                    cairn_core::internal::authorization::permission::answer_node_permission(
                        orch,
                        project,
                        *number,
                        *exec_seq,
                        node_id,
                        Some(task_name),
                        segment,
                        answer,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                permission_receipt(segment, outcome, decision_str)
            }
        }
        (
            CairnResource::NodeQuestions { .. }
            | CairnResource::ThreadQuestions { .. }
            | CairnResource::TaskQuestions { .. },
            ChangeMode::Append,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "question append requires payload"))?;
            let questions = payload
                .get("questions")
                .and_then(|value| value.as_array())
                .ok_or_else(|| build_failure(index, item, "payload.questions must be an array"))?;
            if dry_run {
                format!("Would ask {} question(s)", questions.len())
            } else {
                return Err(build_failure(
                    index,
                    item,
                    "internal: question append must run through the blocking group, not dispatch",
                ));
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn deny() -> PermissionAnswer {
        PermissionAnswer::from_surface(PermissionDecision::Deny, AnswerSurface::ResourcePatch)
    }

    #[test]
    fn a_message_rides_on_a_deny_and_is_refused_on_an_allow() {
        let (answer, _) = parse_permission_answer(
            &json!({"decision": "deny", "message": "  write it under $TMPDIR instead "}),
        )
        .unwrap();
        assert_eq!(answer, deny().with_note("write it under $TMPDIR instead"));

        let (blank, _) =
            parse_permission_answer(&json!({"decision": "deny", "message": "  "})).unwrap();
        assert_eq!(blank, deny(), "a blank message is no message");

        parse_permission_answer(&json!({"decision": "allow", "message": "go ahead"})).unwrap_err();
        assert!(parse_permission_answer(&json!({"decision": "deny", "message": 7})).is_err());
    }
}
