//! The `write` an enrolled outside agent makes.
//!
//! A client may append `{content}` to an issue's, node's, task's or thread's
//! `/messages` and nothing else. Each item is judged on its own
//! ([`item_refusal`]); a refused item becomes that item's failure and the
//! others still apply, so one stray item never costs a client its messages.
//! Each admitted item is then served alone by the ordinary write, so its
//! delivery, its wake and the report it gets are exactly an agent's.

use cairn_common::protocol::ApiClientOrigin;
use cairn_uri::parse_uri;

use cairn_core::internal::callback::api_client;
use cairn_core::internal::callback::types::{
    ChangeItem, ChangeMode, ChangePayload, McpCallbackRequest,
};
use cairn_core::internal::callback::write_report::{
    build_failure, empty_change_report, ChangeReport,
};
use cairn_core::internal::orchestrator::served_api::clients;
use cairn_core::internal::orchestrator::Orchestrator;

/// What the batch as a whole is told it cannot carry: a client batch never
/// commits and never names a branch, so every item fails with the reason.
fn batch_refusal(request: &McpCallbackRequest) -> Option<&'static str> {
    ["commit_msg", "branch"].into_iter().find(|key| {
        request
            .payload
            .get(*key)
            .is_some_and(|value| !value.is_null())
    })
}

/// Why item `index` may not apply, or `None` when it is a message append the
/// client may make. Keys outside the grant are refused first, by name, before
/// a collection's contract (which may not know `cc` at all) can call them
/// merely unknown; the remaining keys are then read the way an agent's are, so
/// a misspelt `content` is corrected or explained exactly as it is for an agent.
fn item_refusal(
    origin: &ApiClientOrigin,
    index: usize,
    item: &ChangeItem,
    may_post: bool,
    held: &str,
) -> Option<String> {
    if api_client::is_deictic(&item.target) {
        return Some(api_client::deictic(origin, &item.target, true));
    }
    let outside = || {
        api_client::outside_profile(
            origin,
            held,
            api_client::WRITE_ITEM_ACT,
            api_client::ITEM_NOT_APPLIED,
        )
    };
    let Some(resource) = parse_uri(&item.target) else {
        return Some(outside());
    };
    if item.mode != ChangeMode::Append
        || !cairn_core::internal::callback::run_bearer::is_message_collection(&resource)
    {
        return Some(outside());
    }
    let null = serde_json::Value::Null;
    if let Some(refusal) =
        api_client::message_key_refusal(origin, item.payload.as_ref().unwrap_or(&null))
    {
        return Some(refusal);
    }
    let mut probe = item.clone();
    if let Err(error) = cairn_core::internal::resource_support::payload_keys::normalize_payload_keys(
        index,
        &mut probe,
        resource.kind(),
    ) {
        return Some(error);
    }
    // A key the correction folds into one of them (`URGENCY`, `Cc`) is the
    // same key; delivery refuses it again, whatever path the write takes.
    if let Some(refusal) =
        api_client::message_key_refusal(origin, probe.payload.as_ref().unwrap_or(&null))
    {
        return Some(refusal);
    }
    if !may_post {
        return Some(api_client::grant_missing(
            origin,
            &clients::messages_scope(),
            api_client::ITEM_NOT_APPLIED,
        ));
    }
    None
}

/// Serve a client's `write`: judge each item, serve each admitted one alone,
/// and report every item in one change report.
pub(crate) async fn serve_client_write(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> String {
    let Some(origin) = request.api_client() else {
        return "Refused: this write was routed as an outside agent's and carries none.".into();
    };
    let validation_errors =
        cairn_common::change_validation::validate_change_value(&request.payload);
    if !validation_errors.is_empty() {
        return super::validation_failure_report(request, &validation_errors);
    }
    let payload: ChangePayload = match crate::handlers::parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return error,
    };
    let messages = clients::messages_scope();
    let may_post = api_client::holds(orch, origin, &messages).await;
    let held = api_client::held_text(orch, origin).await;
    let whole_batch = batch_refusal(request);

    let mut applied = Vec::new();
    let mut failures = Vec::new();
    let mut unsettled = Vec::new();
    let mut adjustments = Vec::new();
    for (index, item) in payload.changes.iter().enumerate() {
        let refusal = match whole_batch {
            Some(key) => Some(api_client::outside_profile(
                origin,
                &held,
                &format!("`{key}` on a write (a client's write never commits)"),
                api_client::ITEM_NOT_APPLIED,
            )),
            None => item_refusal(origin, index, item, may_post, &held),
        };
        if let Some(message) = refusal {
            api_client::journal_refusal(
                orch,
                origin,
                &messages,
                &format!(
                    "client {} ({}): write item {index} ({} {})",
                    origin.label,
                    api_client::uri(origin),
                    cairn_core::internal::callback::write_report::mode_name(item.mode),
                    item.target
                ),
                false,
            )
            .await;
            failures.push(build_failure(index, item, message).failure);
            continue;
        }
        let mut alone = request.clone();
        let mut changes = serde_json::Map::new();
        changes.insert(
            "changes".into(),
            serde_json::json!([serde_json::to_value(item).unwrap_or_default()]),
        );
        if let Some(stamp) = request
            .payload
            .get(cairn_common::protocol::CALLBACK_ORIGIN_KEY)
        {
            changes.insert(
                cairn_common::protocol::CALLBACK_ORIGIN_KEY.into(),
                stamp.clone(),
            );
        }
        alone.payload = serde_json::Value::Object(changes);
        let served = super::handle_write(orch, &alone).await;
        match serde_json::from_str::<ChangeReport>(&served) {
            Ok(report) => {
                applied.extend(report.applied.into_iter().map(|mut change| {
                    change.index = index;
                    change
                }));
                failures.extend(report.failures.into_iter().map(|mut failure| {
                    failure.index = index;
                    failure
                }));
                unsettled.extend(report.unsettled.into_iter().map(|mut item| {
                    item.index = index;
                    item
                }));
                adjustments.extend(report.adjustments);
            }
            Err(_) => failures.push(build_failure(index, item, served).failure),
        }
    }
    failures.sort_by_key(|failure| failure.index);
    let partial = !applied.is_empty() && !(failures.is_empty() && unsettled.is_empty());
    let mut report = empty_change_report(applied, failures, None, partial, false);
    report.unsettled = unsettled;
    report.adjustments = adjustments;
    serde_json::to_string(&report)
        .unwrap_or_else(|error| format!("Failed to serialize change report: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origin() -> ApiClientOrigin {
        let client = cairn_db::storage::served_api::ServedApiClient {
            id: "cli_00aa".into(),
            workspace_id: "default".into(),
            name: "dig".into(),
            key_hash: clients::key_hash("k"),
            key_hint: None,
            source: "minted".into(),
            created_at: 1,
            revoked_at: None,
            revoked_by: None,
        };
        api_client::origin(&client).unwrap()
    }

    fn item(target: &str, mode: ChangeMode, payload: serde_json::Value) -> ChangeItem {
        ChangeItem {
            target: target.into(),
            mode,
            payload: Some(payload),
        }
    }

    /// Only an append of `{content}` to a message collection is a client's
    /// to make; each other item says why, in the words its case calls for.
    #[test]
    fn each_item_is_judged_on_its_own() {
        let origin = origin();
        let judge =
            |item: &ChangeItem, may_post: bool| item_refusal(&origin, 0, item, may_post, "none");
        let content = serde_json::json!({"content": "hello"});
        for target in [
            "cairn://p/cairn/general/messages",
            "cairn://p/cairn/8011/messages",
            "cairn://p/cairn/8011/1/builder/messages",
            "cairn://p/cairn/8011/1/builder/task/explore/messages",
        ] {
            assert_eq!(
                judge(&item(target, ChangeMode::Append, content.clone()), true),
                None,
                "{target}"
            );
        }
        let outside = |target: &str, mode: ChangeMode, payload: serde_json::Value| {
            let refusal = judge(&item(target, mode, payload), true).unwrap();
            assert!(
                refusal.starts_with("Refused: client dig (cairn://models/clients/cli_00aa) is an enrolled outside agent.")
                    && refusal.contains("This item did not apply."),
                "{target}: {refusal}"
            );
        };
        outside(
            "cairn://p/cairn/issues",
            ChangeMode::Append,
            serde_json::json!({"title": "x"}),
        );
        outside("cairn://p/cairn/8011", ChangeMode::Append, content.clone());
        outside(
            "cairn://p/cairn/general",
            ChangeMode::Append,
            content.clone(),
        );
        outside("file:README.md", ChangeMode::Create, content.clone());
        outside(
            "cairn://models/clients/cli_00aa/messages",
            ChangeMode::Append,
            content.clone(),
        );
        outside(
            "cairn://settings",
            ChangeMode::Patch,
            serde_json::json!({"x": 1}),
        );

        for (target, form) in [
            ("cairn:~/tasks", "cairn:~/…"),
            ("cairn:@/issues", "cairn:@/…"),
        ] {
            let refusal = judge(&item(target, ChangeMode::Append, content.clone()), true).unwrap();
            assert!(refusal.contains(&format!("instead of {form}. This item did not apply.")));
        }

        let thread = "cairn://p/cairn/general/messages";
        for key in ["cc", "escalate", "urgency"] {
            let value = match key {
                "cc" => serde_json::json!(["cairn://p/cairn/8011/1/builder"]),
                "escalate" => serde_json::json!(true),
                _ => serde_json::json!("interrupt"),
            };
            let payload = serde_json::json!({"content": "hi", key: value});
            assert_eq!(
                judge(&item(thread, ChangeMode::Append, payload), true),
                Some(api_client::forbidden_key(key))
            );
        }
        let node = "cairn://p/cairn/8011/1/builder/messages";
        for (written, key, value) in [
            ("URGENCY", "urgency", serde_json::json!("interrupt")),
            ("Cc", "cc", serde_json::json!(["cairn://p/cairn/general"])),
            ("ESCALATE", "escalate", serde_json::json!(true)),
        ] {
            let payload = serde_json::json!({"content": "hi", written: value});
            assert_eq!(
                judge(&item(node, ChangeMode::Append, payload), true),
                Some(api_client::forbidden_key(key)),
                "{written}"
            );
        }
        let deictic_cc = serde_json::json!({"content": "hi", "cc": ["cairn:~/"]});
        assert!(judge(&item(thread, ChangeMode::Append, deictic_cc), true)
            .unwrap()
            .contains("has no home node"));

        assert!(
            judge(&item(thread, ChangeMode::Append, content.clone()), false)
                .unwrap()
                .contains("holds no grant for workspace/default/messages:write")
        );
    }

    /// A misspelt `content` meets the mapping every agent's write meets, not
    /// a client refusal.
    #[test]
    fn a_misspelt_key_is_read_the_way_an_agents_is() {
        let origin = origin();
        let misspelt = item(
            "cairn://p/cairn/general/messages",
            ChangeMode::Append,
            serde_json::json!({"contnet": "hello"}),
        );
        let verdict = item_refusal(&origin, 0, &misspelt, true, "none");
        if let Some(refusal) = verdict {
            assert!(
                !refusal.contains("client's message grant")
                    && !refusal.contains("enrolled outside agent"),
                "{refusal}"
            );
        }
    }
}
