use cairn_common::adjustment::Adjustment;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::ledger::{self, StoredPayload};
use cairn_core::internal::runs::batches::types::{RunItem, RunPatch, RunPayload};
use cairn_core::internal::runs::owned_wait::{resolve_batch_handle, BatchHandleUse};
use cairn_core_base::text_edits::text_replacement::TextReplacement;

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Rerun {
    pub source_request_id: String,
    pub source_handle: String,
    pub patches: Vec<RunPatch>,
}

pub(super) struct Expanded {
    pub payload: RunPayload,
    pub rerun: Option<Rerun>,
    pub adjustments: Vec<Adjustment>,
}

pub(super) async fn expand(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: RunPayload,
) -> Result<Expanded, String> {
    let Some(from) = payload.from.clone() else {
        if !payload.patch.is_empty() || payload.timeout.is_some() {
            return Err("`patch` and a call-level `timeout` go only beside `from`, which names the recorded batch they edit. Nothing ran.".into());
        }
        return Ok(Expanded {
            payload,
            rerun: None,
            adjustments: Vec::new(),
        });
    };
    if !payload.commands.is_empty() {
        return Err("A run call takes `commands` or `from`, never both: `from` re-runs a recorded batch's own items (edit them with `patch`), and `commands` names new ones. Nothing ran.".into());
    }
    let (context, _) = cairn_core_base::run_context::lookup_run_routed(
        &orch.db, request,
    )
    .await
    .map_err(|_| {
        format!("`from` names a batch relative to the agent run that recorded it, and this call belongs to none, so `{from}` cannot be found. Nothing ran.")
    })?;
    let home = cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request)
        .await
        .ok();
    let source = resolve_batch_handle(
        orch,
        &from,
        home.as_deref(),
        &context.project_key,
        BatchHandleUse::Rerun,
    )
    .await?;
    let db = orch.db.for_project(&source.project).await;
    let stored = match ledger::load_payload(&db, &source.request_id).await? {
        StoredPayload::Stored { payload, .. } => *payload,
        StoredPayload::OverCap { bytes } => {
            return Err(format!(
                "`{from}` cannot be re-run: its batch was {} KiB, over the {} KiB Cairn keeps for re-running, so only its size was stored. Send its commands again with `commands`. Nothing ran.",
                bytes / 1024,
                ledger::PAYLOAD_CAP_BYTES / 1024
            ));
        }
        StoredPayload::Withheld { incident } => {
            return Err(format!(
                "`{from}` cannot be re-run: {} Send its commands again with `commands`. Nothing ran.",
                cairn_db::storage::quarantine::withheld_notice(&incident)
            ));
        }
        StoredPayload::Absent => return Err(absent_payload(&db, &source.request_id, &from).await),
    };
    super::tools::authorize_replay(orch, request, &stored).await?;
    let grants_given = request.payload.get("grants").is_some();
    let (expanded, adjustments) = rebuild(stored, &payload, grants_given, &from)?;
    let mut probe = request.clone();
    probe.payload = serde_json::to_value(&expanded).map_err(|error| error.to_string())?;
    if let Err(rejected) = cairn_core::internal::security::CheckedInvocation::from_model(&probe) {
        return Err(rejected.refusal());
    }
    Ok(Expanded {
        payload: expanded,
        rerun: Some(Rerun {
            source_request_id: source.request_id,
            source_handle: from,
            patches: payload.patch,
        }),
        adjustments,
    })
}

async fn absent_payload(
    db: &cairn_core_base::storage::LocalDb,
    request_id: &str,
    from: &str,
) -> String {
    let received_ms = db
        .query_opt_i64(
            "SELECT received_ms FROM run_batch_requests WHERE request_id=?1",
            (request_id.to_owned(),),
        )
        .await
        .ok()
        .flatten();
    let window_ms = cairn_db::storage::retention::BATCH_PAYLOAD_AGE_S * 1000;
    let evicted =
        received_ms.is_some_and(|at| chrono::Utc::now().timestamp_millis() - at >= window_ms);
    let why = if evicted {
        "what it ran is kept for 14 days after it was received, and that has passed"
    } else {
        "Cairn holds no record of what it ran: it was received before batches were kept for re-running"
    };
    format!(
        "`{from}` cannot be re-run: {why}. Send its commands again with `commands`. Nothing ran."
    )
}

pub(super) fn rebuild(
    stored: RunPayload,
    call: &RunPayload,
    grants_given: bool,
    from: &str,
) -> Result<(RunPayload, Vec<Adjustment>), String> {
    let mut items = stored.commands;
    for (index, edit) in call.patch.iter().enumerate() {
        apply_patch(&mut items, index, edit, from)?;
    }
    if let Some(timeout) = call.timeout {
        for item in &mut items {
            item.timeout = Some(timeout);
        }
    }
    let mut adjustments = Vec::new();
    let mut branch = call.branch.clone().or(stored.branch);
    if call.commit_msg.is_some() && call.branch.is_none() {
        if let Some(inherited) = branch.take() {
            adjustments.push(Adjustment::new(
                "branch",
                format!("`{inherited}` (inherited from {from})"),
                "none",
                "this call commits, and a branch run is verdict-only",
            ));
        }
    }
    let executor = match (call.executor.clone(), stored.executor) {
        (Some(named), _) => Some(named),
        (None, Some(inherited)) if inherited.name.is_some() && !reaches_machine_service(&items) => {
            let mut placed = inherited.clone();
            placed.name = None;
            let placed = (!placed.is_empty()).then_some(placed);
            adjustments.push(Adjustment::new(
                "executor",
                format!(
                    "{} (inherited from {from})",
                    serde_json::to_string(&inherited).unwrap_or_default()
                ),
                placed.as_ref().map_or_else(
                    || "none".to_string(),
                    |selector| serde_json::to_string(selector).unwrap_or_default(),
                ),
                "a re-run is placed across the fleet rather than pinned to the source batch's machine; pass executor:{name:\"...\"} on this call to reproduce on that host",
            ));
            placed
        }
        (None, inherited) => inherited,
    };
    let payload = RunPayload {
        commands: items,
        from: None,
        patch: Vec::new(),
        timeout: None,
        sequential: call.sequential.or(stored.sequential),
        stop_on_error: call.stop_on_error.or(stored.stop_on_error),
        commit_msg: call.commit_msg.clone(),
        branch,
        executor,
        grants: if grants_given {
            call.grants.clone()
        } else {
            stored.grants
        },
        conflict_markers_reason: call.conflict_markers_reason.clone(),
        admission: call.admission.or(stored.admission),
    };
    let payload = judge_admission_over_items(payload, &mut adjustments)?;
    Ok((payload, adjustments))
}

fn reaches_machine_service(items: &[RunItem]) -> bool {
    items.iter().any(|item| {
        item.target
            .as_deref()
            .is_some_and(|target| target.starts_with("cairn://mcp/"))
    })
}

fn judge_admission_over_items(
    payload: RunPayload,
    adjustments: &mut Vec<Adjustment>,
) -> Result<RunPayload, String> {
    let mut value = serde_json::to_value(&payload).map_err(|error| error.to_string())?;
    if let Some(call) = value.as_object_mut() {
        let items: Vec<serde_json::Value> = call
            .get("commands")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .map(|item| match item {
                serde_json::Value::Object(item) => serde_json::Value::Object(
                    item.iter()
                        .filter(|(_, value)| !value.is_null())
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect(),
                ),
                other => other.clone(),
            })
            .collect();
        let mut findings = Vec::new();
        cairn_common::run_admission::normalize_call_admission(
            call,
            &items,
            false,
            adjustments,
            &mut findings,
        );
        if !findings.is_empty() {
            return Err(findings.join("\n"));
        }
    }
    super::drop_call_class_that_does_not_raise(&mut value, adjustments);
    serde_json::from_value(value).map_err(|error| error.to_string())
}

fn item_text(item: &cairn_core::internal::runs::batches::types::RunItem) -> Option<&str> {
    item.code.as_deref().or(item.command.as_deref())
}

fn set_item_text(item: &mut cairn_core::internal::runs::batches::types::RunItem, text: String) {
    if item.code.is_some() {
        item.code = Some(text);
    } else {
        item.command = Some(text);
    }
}

fn apply_patch(
    items: &mut [cairn_core::internal::runs::batches::types::RunItem],
    index: usize,
    edit: &RunPatch,
    from: &str,
) -> Result<(), String> {
    let refuse = |why: String| {
        format!("patch[{index}] did not apply: {why} Nothing ran. Read `{from}` to see the commands it ran.")
    };
    let replacement = TextReplacement {
        old: &edit.old_string,
        new: &edit.new_string,
        replace_all: edit.replace_all.unwrap_or(false),
    };
    let target = match edit.item {
        Some(item) => {
            let Some(found) = items.get(item) else {
                return Err(refuse(format!(
                    "`item` {item} names no item; the batch has {} (numbered from 0).",
                    items.len()
                )));
            };
            if item_text(found).is_none() {
                return Err(refuse(format!(
                    "item {item} has no `command` or `code` text to edit; a re-run runs its other items (an MCP tool's or skill script's arguments) as recorded."
                )));
            }
            item
        }
        None => {
            let texts: Vec<(usize, &str)> = items
                .iter()
                .enumerate()
                .filter_map(|(i, item)| Some((i, item_text(item)?)))
                .collect();
            let found: Vec<usize> = texts
                .iter()
                .filter(|(_, text)| replacement.occurs_in(text))
                .map(|(i, _)| *i)
                .collect();
            match (found.as_slice(), texts.as_slice()) {
                ([one], _) => *one,
                ([], [(only, _)]) => *only,
                ([], []) => {
                    return Err(refuse(
                        "the batch has no item with `command` or `code` text to edit.".into(),
                    ))
                }
                ([], _) => {
                    let searched: Vec<String> = texts.iter().map(|(i, _)| i.to_string()).collect();
                    return Err(refuse(format!(
                        "old_string occurs in none of items {}.",
                        searched.join(", ")
                    )));
                }
                (several, _) => {
                    let named: Vec<String> = several.iter().map(usize::to_string).collect();
                    return Err(refuse(format!(
                        "old_string occurs in items {}; name the one to edit with `item` (numbered from 0).",
                        named.join(", ")
                    )));
                }
            }
        }
    };
    let current = item_text(&items[target]).unwrap_or_default();
    let replaced = replacement
        .apply(current)
        .map_err(|why| refuse(format!("in item {target}: {why}")))?;
    set_item_text(&mut items[target], replaced);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn payload(value: serde_json::Value) -> RunPayload {
        serde_json::from_value(value).unwrap()
    }

    fn stored() -> RunPayload {
        payload(json!({
            "commands": [
                {"code": "rows = load()\nprint(rows[0])", "interpreter": "python", "timeout": 1000},
                {"command": "echo rows[0] done"},
                {"target": "cairn://mcp/axon/look", "payload": {"args_json": {"app": "Finder"}}}
            ],
            "sequential": true,
            "executor": {"name": "bbs"},
            "branch": "main",
            "grants": ["rig"]
        }))
    }

    fn rerun(call: serde_json::Value) -> Result<(RunPayload, Vec<Adjustment>), String> {
        let mut call = call;
        call["from"] = json!("cairn:~/batches/5");
        let grants_given = call.get("grants").is_some();
        rebuild(stored(), &payload(call), grants_given, "cairn:~/batches/5")
    }

    #[test]
    fn a_rerun_inherits_the_call_admission_unless_it_states_one() {
        let mut recorded = stored();
        recorded.admission = Some(serde_json::from_value(json!({"memory": 8_u64 << 30})).unwrap());
        let admission = |call: serde_json::Value| {
            let mut call = call;
            call["from"] = json!("cairn:~/batches/5");
            let (run, _) =
                rebuild(recorded.clone(), &payload(call), false, "cairn:~/batches/5").unwrap();
            serde_json::to_value(run.admission).unwrap()
        };
        assert_eq!(admission(json!({})), json!({"memory": 8_u64 << 30}));
        assert_eq!(
            admission(json!({"admission": {"exclusive": true}})),
            json!({"exclusive": true})
        );
    }

    #[test]
    fn a_rerun_judges_its_admission_against_the_items_it_runs() {
        let rebuilt = |stored: serde_json::Value, admission: serde_json::Value| {
            let call = payload(json!({"from": "cairn:~/batches/5", "admission": admission}));
            let (run, adjustments) =
                rebuild(payload(stored), &call, false, "cairn:~/batches/5").unwrap();
            let lines: Vec<String> = adjustments.iter().map(ToString::to_string).collect();
            (serde_json::to_value(run.admission).unwrap(), lines)
        };

        let (admission, lines) = rebuilt(
            json!({"commands": [{"waitFor": {"duration": "3m"}}]}),
            json!({"memory": 8_u64 << 30}),
        );
        assert_eq!(admission, serde_json::Value::Null);
        assert!(
            lines.len() == 1 && lines[0].contains("this batch has none"),
            "{lines:?}"
        );

        let (admission, lines) = rebuilt(
            json!({"commands": [{"command": "cargo test -p x"}]}),
            json!({"class": "cargoCheck", "memory": 8_u64 << 30}),
        );
        assert_eq!(admission, json!({"memory": 8_u64 << 30}));
        assert!(
            lines.len() == 1 && lines[0].contains("`admission.class`"),
            "{lines:?}"
        );

        let stored = json!({"commands": [
            {"command": "./build.sh", "admission": {"class": "cargoTest"}}
        ]});
        let call = payload(json!({
            "from": "cairn:~/batches/5",
            "patch": [{"old_string": "./build.sh", "new_string": "cargo test -p x"}]
        }));
        let (run, adjustments) =
            rebuild(payload(stored), &call, false, "cairn:~/batches/5").unwrap();
        assert_eq!(run.commands[0].command.as_deref(), Some("cargo test -p x"));
        assert_eq!(
            serde_json::to_value(run.commands[0].admission).unwrap(),
            json!({"class": "cargoTest"})
        );
        assert!(adjustments.is_empty(), "{adjustments:?}");

        let (admission, lines) = rebuilt(
            json!({"commands": [{"code": "x", "interpreter": "python"}]}),
            json!({"class": "releaseBuild"}),
        );
        assert_eq!(admission, json!({"class": "releaseBuild"}));
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn an_edit_matching_one_item_edits_that_item() {
        let (run, _) =
            rerun(json!({"patch": [{"old_string": "load()", "new_string": "load(1)"}]})).unwrap();
        assert_eq!(
            run.commands[0].code.as_deref(),
            Some("rows = load(1)\nprint(rows[0])")
        );
        assert_eq!(
            run.commands[1].command.as_deref(),
            Some("echo rows[0] done")
        );
    }

    #[test]
    fn an_edit_matching_several_items_is_refused_naming_them_until_item_says_which() {
        let refused = rerun(json!({"patch": [{"old_string": "rows[0]", "new_string": "rows[1]"}]}))
            .unwrap_err();
        assert!(refused.starts_with("patch[0] did not apply"), "{refused}");
        assert!(refused.contains("items 0, 1"), "{refused}");
        assert!(refused.contains("Read `cairn:~/batches/5`"), "{refused}");

        let (run, _) = rerun(json!({"patch": [
            {"old_string": "rows[0]", "new_string": "rows[1]", "item": 1}
        ]}))
        .unwrap();
        assert_eq!(
            run.commands[1].command.as_deref(),
            Some("echo rows[1] done")
        );
        assert!(run.commands[0].code.as_deref().unwrap().contains("rows[0]"));
    }

    #[test]
    fn an_item_with_no_text_or_no_index_is_refused_by_name() {
        let refused = rerun(json!({"patch": [
            {"old_string": "Finder", "new_string": "Mail", "item": 2}
        ]}))
        .unwrap_err();
        assert!(
            refused.contains("item 2 has no `command` or `code`"),
            "{refused}"
        );
        let refused = rerun(json!({"patch": [
            {"old_string": "a", "new_string": "b", "item": 9}
        ]}))
        .unwrap_err();
        assert!(refused.contains("names no item"), "{refused}");
    }

    #[test]
    fn a_miss_is_refused_with_its_index_and_nothing_is_partly_applied() {
        let refused = rerun(json!({"patch": [
            {"old_string": "load()", "new_string": "load(1)"},
            {"old_string": "absent text", "new_string": "x"}
        ]}))
        .unwrap_err();
        assert!(refused.starts_with("patch[1] did not apply"), "{refused}");
        assert!(refused.contains("none of items 0, 1"), "{refused}");
    }

    #[test]
    fn a_span_edit_and_chained_edits_apply_in_order() {
        let (run, _) = rerun(json!({"patch": [
            {"old_string": "rows = ~~*~~)\n", "new_string": "rows = fetch()\n"},
            {"old_string": "fetch()", "new_string": "fetch(2)", "item": 0}
        ]}))
        .unwrap();
        assert_eq!(
            run.commands[0].code.as_deref(),
            Some("rows = fetch(2)\nprint(rows[0])")
        );
    }

    #[test]
    fn options_are_inherited_unless_the_call_names_them() {
        let (inherited, adjustments) = rerun(json!({})).unwrap();
        assert_eq!(inherited.sequential, Some(true));
        assert_eq!(inherited.branch.as_deref(), Some("main"));
        assert_eq!(inherited.grants, ["rig"]);
        assert_eq!(
            serde_json::to_value(&inherited.executor).unwrap(),
            json!({"name": "bbs"})
        );
        assert!(adjustments.is_empty());
        assert!(
            inherited.from.is_none() && inherited.patch.is_empty() && inherited.timeout.is_none()
        );

        let (overridden, _) = rerun(json!({
            "executor": {"os": "linux"},
            "branch": "feature",
            "sequential": false,
            "grants": ["other"],
            "timeout": 9000
        }))
        .unwrap();
        assert_eq!(
            serde_json::to_value(&overridden.executor).unwrap(),
            json!({"os": "linux"})
        );
        assert_eq!(overridden.branch.as_deref(), Some("feature"));
        assert_eq!(overridden.sequential, Some(false));
        assert_eq!(overridden.grants, ["other"]);
        assert!(overridden
            .commands
            .iter()
            .all(|item| item.timeout == Some(9000)));

        let (cleared, _) = rerun(json!({"grants": []})).unwrap();
        assert!(cleared.grants.is_empty(), "{:?}", cleared.grants);
    }

    #[test]
    fn a_shell_rerun_drops_an_inherited_machine_name_and_keeps_the_rest() {
        let rebuilt = |stored: serde_json::Value, call: serde_json::Value| {
            let mut call = call;
            call["from"] = json!("cairn:~/batches/5");
            let grants_given = call.get("grants").is_some();
            let (run, adjustments) = rebuild(
                payload(stored),
                &payload(call),
                grants_given,
                "cairn:~/batches/5",
            )
            .unwrap();
            let lines: Vec<String> = adjustments.iter().map(ToString::to_string).collect();
            (
                serde_json::to_value(&run.executor).unwrap(),
                run.grants,
                lines,
            )
        };
        let shell = |executor: serde_json::Value| {
            json!({
                "commands": [{"command": "cargo test"}, {"code": "1", "interpreter": "python"}],
                "executor": executor,
                "grants": ["rig"]
            })
        };

        let (executor, grants, lines) = rebuilt(shell(json!({"name": "bbs"})), json!({}));
        assert_eq!(executor, serde_json::Value::Null);
        assert_eq!(grants, ["rig"]);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with("Adjusted: `executor` {\"name\":\"bbs\"} (inherited from cairn:~/batches/5) \u{2192} none (")
                && lines[0].contains("placed across the fleet")
                && lines[0].contains("executor:{name:\"...\"}"),
            "{lines:?}"
        );

        let (executor, _, lines) = rebuilt(
            shell(json!({"name": "bbs", "requiredToolchains": ["rust"]})),
            json!({}),
        );
        assert_eq!(executor, json!({"requiredToolchains": ["rust"]}));
        assert_eq!(lines.len(), 1, "{lines:?}");

        let (executor, _, lines) = rebuilt(shell(json!({"os": "linux"})), json!({}));
        assert_eq!(executor, json!({"os": "linux"}));
        assert!(lines.is_empty(), "{lines:?}");

        let (executor, _, lines) = rebuilt(
            shell(json!({"name": "bbs"})),
            json!({"executor": {"name": "bbs"}}),
        );
        assert_eq!(executor, json!({"name": "bbs"}));
        assert!(lines.is_empty(), "{lines:?}");

        let (executor, _, lines) = rebuilt(
            json!({
                "commands": [{"target": "cairn://mcp/axon/look", "payload": {"args_json": {}}}],
                "executor": {"name": "bbs"}
            }),
            json!({}),
        );
        assert_eq!(executor, json!({"name": "bbs"}));
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn a_commit_comes_only_from_the_call_and_drops_an_inherited_branch() {
        let mut source = stored();
        source.commit_msg = Some("recorded".into());
        source.conflict_markers_reason = Some("recorded".into());
        let call = payload(json!({"from": "cairn:~/batches/5"}));
        let (run, _) = rebuild(source, &call, false, "cairn:~/batches/5").unwrap();
        assert_eq!(run.commit_msg, None);
        assert_eq!(run.conflict_markers_reason, None);

        let (committing, adjustments) =
            rerun(json!({"commit_msg": "fix", "conflict_markers_reason": "fixture"})).unwrap();
        assert_eq!(committing.commit_msg.as_deref(), Some("fix"));
        assert_eq!(
            committing.conflict_markers_reason.as_deref(),
            Some("fixture")
        );
        assert_eq!(committing.branch, None);
        assert_eq!(adjustments.len(), 1);
        assert_eq!(adjustments[0].location, "branch");

        let (explicit, adjustments) =
            rerun(json!({"commit_msg": "fix", "branch": "main"})).unwrap();
        assert_eq!(explicit.branch.as_deref(), Some("main"));
        assert!(adjustments.is_empty());
    }
}
