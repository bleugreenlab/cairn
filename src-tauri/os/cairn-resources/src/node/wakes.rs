use super::dormant_thread_collection;

use cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read;
use cairn_core_base::storage::LocalDb;
use cairn_uri::build_node_wakes_uri;

pub(crate) async fn read_node_wakes(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
) -> Result<String, String> {
    if let Some(body) =
        dormant_thread_collection(db, project_key, number, exec_seq, node_name, None).await?
    {
        return Ok(body);
    }

    let job_id = match resolve_node_or_task_job_id_for_read(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        None,
    )
    .await
    {
        Ok(job_id) => job_id,
        Err(error) => return Err(error),
    };
    render_job_wakes(
        db,
        node_name,
        &build_node_wakes_uri(project_key, number, exec_seq, node_name),
        &job_id,
    )
    .await
}

async fn render_held_receipts(db: &LocalDb, job_id: &str) -> String {
    let Ok(recipient) = cairn_attention::wakes::stable_recipient_for_job(db, job_id).await else {
        return String::new();
    };
    let now = chrono::Utc::now().timestamp_millis();
    let held = cairn_attention::wakes::overdue_receipts(
        db,
        &recipient,
        now - cairn_attention::wakes::RECEIPT_OVERDUE_MS,
    )
    .await
    .unwrap_or_default();
    let dropped = cairn_attention::wakes::dropped_receipts(
        db,
        &recipient,
        cairn_attention::wakes::rebuild::REBUILD_WAKE_KEY_PREFIX,
        now - cairn_core::routes::HELD_HORIZON_MS,
    )
    .await
    .unwrap_or_default();
    let mut out = String::new();
    if !dropped.is_empty() {
        out.push_str("## Dropped deliveries\n\nOwed to you and given up on:\n\n");
        for receipt in &dropped {
            out.push_str(&format!(
                "- `{}`: {}\n",
                receipt.fact_key,
                receipt.last_refusal.as_deref().unwrap_or("dropped")
            ));
        }
        out.push('\n');
    }
    if held.is_empty() {
        return out;
    }
    out.push_str("## Held deliveries\n\nOwed to you and not yet delivered:\n\n");
    for receipt in held {
        let reasons = receipt
            .reasons
            .iter()
            .map(|reached| {
                serde_json::to_value(&reached.reason)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("kind")
                            .and_then(|kind| kind.as_str())
                            .map(str::to_owned)
                    })
                    .unwrap_or_default()
            })
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(&format!(
            "- `{}` at {}, waiting {} min (owed for: {reasons}; last attempt: {})\n",
            receipt.fact_key,
            receipt.level.as_str(),
            (now - receipt.created_at) / 60_000,
            receipt
                .last_refusal
                .as_deref()
                .unwrap_or("not attempted yet"),
        ));
    }
    out.push('\n');
    out
}

pub(crate) async fn render_job_wakes(
    db: &LocalDb,
    label: &str,
    uri: &str,
    job_id: &str,
) -> Result<String, String> {
    let subscriptions =
        match cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(db, job_id)
            .await
        {
            Ok(subscriptions) => subscriptions,
            Err(error) => return Err(error),
        };
    let pending = match cairn_core::internal::orchestrator::wakes::peek_pending_suppressed_for_job(
        db, job_id,
    )
    .await
    {
        Ok(pending) => pending,
        Err(error) => return Err(error),
    };
    let coordinated =
        match cairn_core::internal::orchestrator::wakes::coordinated_children_for_job(db, job_id)
            .await
        {
            Ok(coordinated) => coordinated,
            Err(error) => return Err(error),
        };
    let mut out = format!("# Wakes — {label}\n\n`{uri}`\n\n");
    out.push_str(&render_held_receipts(db, job_id).await);
    if let Ok(thread_id) =
        cairn_core::internal::orchestrator::wakes::thread_home_for_job(db, job_id).await
    {
        match cairn_core::internal::orchestrator::wakes::list_wake_schedules(db, &thread_id).await {
            Ok(schedules) if !schedules.is_empty() => {
                out.push_str("## Schedules\n\n");
                let now = chrono::Utc::now().timestamp();
                for schedule in schedules {
                    if let Some(target) = &schedule.live_target {
                        let timing = describe_live_wake_timing(
                            target,
                            schedule.live_delay_secs.unwrap_or_default(),
                            schedule.live_at,
                            schedule.live_cancel_reason.as_deref(),
                        );
                        out.push_str(&format!(
                            "- `{}` {} {timing} reason={}\n",
                            schedule.id, schedule.state, schedule.reason
                        ));
                        continue;
                    }
                    let next = schedule
                        .next_due_at(now)
                        .map(|at| {
                            cairn_core::internal::clock::stamp(at).unwrap_or_else(|| at.to_string())
                        })
                        .unwrap_or_else(|| "unavailable".into());
                    let evaluated = schedule
                        .last_evaluated_at
                        .map(|at| {
                            cairn_core::internal::clock::stamp(at).unwrap_or_else(|| at.to_string())
                        })
                        .unwrap_or_else(|| "never".into());
                    let fired = schedule
                        .last_fired_occurrence_at
                        .map(|at| {
                            cairn_core::internal::clock::stamp(at).unwrap_or_else(|| at.to_string())
                        })
                        .unwrap_or_else(|| "never".into());
                    out.push_str(&format!(
                        "- `{}` {} every={}ms next={} last_evaluated={} last_fired={} reason={}\n",
                        schedule.id,
                        schedule.state,
                        schedule.every_ms,
                        next,
                        evaluated,
                        fired,
                        schedule.reason
                    ));
                }
                out.push('\n');
            }
            Ok(_) => {}
            Err(error) => return Err(error),
        }
        match cairn_attention::wakes::measures::list_wake_measures(db, &thread_id).await {
            Ok(measures) if !measures.is_empty() => {
                out.push_str("## Measurements\n\n");
                let stamp = |at: i64| {
                    cairn_core::internal::clock::stamp(at).unwrap_or_else(|| at.to_string())
                };
                for measure in measures {
                    let mut sql = measure.sql.replace('\n', " ");
                    if sql.chars().count() > 120 {
                        sql = format!("{}…", sql.chars().take(119).collect::<String>());
                    }
                    let live = measure.live_target.as_ref().map(|target| {
                        describe_live_wake_timing(
                            target,
                            measure.live_delay_secs.unwrap_or_default(),
                            measure.live_at,
                            measure.live_cancel_reason.as_deref(),
                        )
                    });
                    let when = match measure.fired_at {
                        Some(fired) => format!(
                            "fired={} outcome={}",
                            stamp(fired),
                            measure.outcome.as_deref().unwrap_or("unknown")
                        ),
                        None if live.is_some() => String::new(),
                        None => format!("due={}", stamp(measure.due_at)),
                    };
                    let live = live.map(|timing| format!(" {timing}")).unwrap_or_default();
                    let issue = measure
                        .issue_uri
                        .as_deref()
                        .map(|issue| format!(" issue={issue}"))
                        .unwrap_or_default();
                    out.push_str(&format!(
                        "- `{}` {} {when}{live} source={}{issue} reason={} sql=`{}`\n",
                        measure.id,
                        cairn_attention::wakes::measures::describe_measure_state(&measure),
                        measure.source,
                        measure.reason,
                        sql
                    ));
                }
                out.push('\n');
            }
            Ok(_) => {}
            Err(error) => return Err(error),
        }
        match cairn_core::internal::orchestrator::wakes::conditions::list_wake_conditions(
            db, &thread_id,
        )
        .await
        {
            Ok(conditions) if !conditions.is_empty() => {
                out.push_str("## Conditions\n\n");
                for condition in conditions {
                    let evaluated = condition
                        .last_evaluated_at
                        .map(|at| {
                            cairn_core::internal::clock::stamp(at).unwrap_or_else(|| at.to_string())
                        })
                        .unwrap_or_else(|| "never".into());
                    let fired = condition
                        .last_fired_at
                        .map(|at| {
                            cairn_core::internal::clock::stamp(at).unwrap_or_else(|| at.to_string())
                        })
                        .unwrap_or_else(|| "never".into());
                    let mut sql = condition.sql.replace('\n', " ");
                    if sql.chars().count() > 120 {
                        sql = format!("{}…", sql.chars().take(119).collect::<String>());
                    }
                    out.push_str(&format!("- `{}` {} once={} last_outcome={} last_evaluated={} last_fired={} reason={} sql=`{}`\n", condition.id, condition.state, condition.once, condition.last_outcome.as_deref().unwrap_or("never"), evaluated, fired, condition.reason, sql));
                }
                out.push('\n');
            }
            Ok(_) => {}
            Err(error) => return Err(error),
        }
    }
    if subscriptions.is_empty() {
        out.push_str("No wake subscriptions.\n");
    } else {
        out.push_str("## Subscriptions\n\n");
        for sub in &subscriptions {
            if let Some(line) = cairn_attention::wakes::rebuild::describe_rebuild_subscription(sub)
            {
                out.push_str(&line);
                out.push('\n');
                continue;
            }
            if let (Some([fact]), Some(reference)) =
                (sub.fact_kinds.as_deref(), sub.source_ref.as_deref())
            {
                if sub.source_kind == "condition"
                    && fact == cairn_core::operator_requests::FACT_KIND_REQUEST_SETTLED
                {
                    out.push_str(&format!(
                        "- `{}` requests `{reference}` (one-shot) created_by={}\n",
                        sub.state.as_str(),
                        sub.created_by
                    ));
                    continue;
                }
            }
            let facts = sub
                .fact_kinds
                .as_ref()
                .map(|k| k.join(", "))
                .unwrap_or_else(|| "all".to_string());
            let source = sub.source_ref.as_deref().unwrap_or("*");
            let phrase = sub
                .match_phrase
                .as_ref()
                .map(|phrase| format!(" phrase={phrase:?}"))
                .unwrap_or_default();
            out.push_str(&format!(
                "- `{}` {} `{}` facts=[{}]{phrase} created_by={}\n",
                sub.state.as_str(),
                sub.source_kind,
                source,
                facts,
                sub.created_by
            ));
        }
    }
    out.push_str("\n## Pending digest\n\n");
    if pending.is_empty() {
        out.push_str("No suppressed wakes pending delivery.\n");
    } else {
        out.push_str(
            &cairn_core::internal::orchestrator::wakes::SuppressedWake::render_digest(&pending),
        );
        out.push('\n');
    }
    out.push_str("\n## Mutations\n\n- append `{subscribe:{kind,ref?,factKinds?}}`\n- append `{schedule:{every:\"6h\",reason:\"…\"}}` (thread homes only)\n- append `{schedule:{starts:\"live\",contains:\"cairn://p/<project>/<n>\",in:\"15m\",reason:\"…\"}}` (thread homes only) — one reminder after a qualifying live boot; use `in:\"0s\"` for no soak\n- append `{condition:{sql:\"SELECT …\",reason:\"…\",once?:true}}` (thread homes only; evaluated after committed `cairn:~/db` writes)\n- append `{measure:{in:\"14d\" | at:\"2026-12-18T17:00:00-08:00\", sql:\"SELECT …\", source:\"cairn://db\" | \"cairn:@/search\", reason:\"…\", issue?:\"cairn://p/<project>/<n>\"}}` (thread homes only) — one-shot, for a question that is not a single number (when a capability's effect is one number, file a success criterion on its issue instead: `success:[{metric, comparison, threshold, within}]`): the SQL is validated now (a query naming a table or column that the merged `issue` adds, before the running build contains it, is accepted pending and validated at the first boot that does, waking you once if it still fails), run at the due time as your own read, and delivered to you with its rows or error (and as a comment on `issue`); add `starts:\"live\"` with `in` to count from the qualifying boot, naming an issue or commit in `contains` (defaults to `issue`); cancel with delete `{unsubscribe:{kind:\"measure\",ref:ID}}`\n- append `{subscribe:{kind:\"terminal\", ref:\"cairn:~/terminal/<slug>\", on:\"exit\"}}` — end your turn and resume when the terminal exits (fires immediately if it already exited)\n- append `{subscribe:{kind:\"terminal\", ref:\"cairn:~/terminal/<slug>\", on:\"output\", phrase:\"ready\"}}` — resume when a literal phrase appears in the running terminal's output (case-sensitive, one-shot; also wakes if the terminal exits first; survives terminal restarts)\n- append `{subscribe:{kind:\"rebuild\", contains:\"93c7ec699fc2\"}}` — one-shot: resume when the runner boots with a build whose source commit contains the target by store ancestry; fires at once if the current boot already contains it; a build with no recorded source commit never satisfies it. `contains` is a commit on main by its full id, a prefix of it (the 12-character id Cairn prints, or longer), or a branch or node URI naming it, resolved once and stored as the full id (the reply's `Adjusted:` line names it); or an issue URI `cairn://p/<project>/<issue>`, which resolves to its merge commit and waits for it to merge. Mute, unmute and unsubscribe name the wake by the stored full id or the short form you subscribed with\n- append `{mute:{kind,ref?,factKinds?}, until?:{kind,ref?}}`\n- append `{mute:{kind:\"checks\",ref?}}` — mute this node's checks by default, or the referenced node's checks; verdicts become passive ride-alongs rather than being discarded\n- patch `{unmute:{kind,ref?}}` (including `kind:\"checks\"`)\n- delete `{unsubscribe:{kind,ref?}}` (including `kind:\"checks\"` — cancel a pending checks wake or remove a checks mute; this node's checks by default)\n");
    out.push_str(&render_coordinated_children(&coordinated));
    Ok(out)
}

fn render_coordinated_children(
    coordinated: &cairn_attention::wakes::CoordinatedChildren,
) -> String {
    use cairn_attention::wakes::ChildParent;
    let Some(parent) = coordinated.parent.as_ref() else {
        return String::new();
    };
    if coordinated.open.is_empty() && coordinated.resolved == 0 {
        return String::new();
    }
    let lead = match parent {
        ChildParent::Thread(_) => "This thread parents these children, so their question, permission, review, resolved, and message facts wake it. Derived from the parent edge — no subscription needed.",
        ChildParent::Issue(_) => "You drive these children's parent issue, so their question, permission, review, resolved, and message facts wake you. Derived from the parent edge — no subscription needed, and it moves to the next coordinator execution on its own.",
    };
    let mut out = format!("\n## Coordinated child issues\n\n{lead}\n\n");
    if coordinated.open.is_empty() {
        out.push_str("No unresolved children.\n");
    }
    for child in &coordinated.open {
        out.push_str(&format!("- `{}` {}\n", child.uri, child.status));
    }
    if coordinated.resolved > 0 {
        let count = coordinated.resolved;
        let noun = if count == 1 {
            "child is"
        } else {
            "children are"
        };
        let all_of_them = match parent {
            ChildParent::Thread(uri) => format!("`{uri}?children=resolved`"),
            ChildParent::Issue(uri) => format!("`{uri}` (its children list)"),
        };
        out.push_str(&format!(
            "\n{count} resolved {noun} not listed; they no longer wake you. All of them: {all_of_them}\n"
        ));
    }
    out
}

fn describe_live_wake_timing(
    target: &str,
    delay_secs: i64,
    live_at: Option<i64>,
    cancel_reason: Option<&str>,
) -> String {
    let stamp = |at: i64| cairn_core::internal::clock::stamp(at).unwrap_or_else(|| at.to_string());
    match (cancel_reason, live_at) {
        (Some(reason), _) => format!("live target={target} cancelled: {reason}"),
        (None, None) => format!("waiting for a live build containing {target}; soak={delay_secs}s"),
        (None, Some(at)) => format!(
            "live target={target} since={} soak={delay_secs}s due={}",
            stamp(at),
            stamp(at.saturating_add(delay_secs)),
        ),
    }
}
