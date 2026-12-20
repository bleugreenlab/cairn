//! Filing and withdrawal carry the live authenticated callback into the service.
use super::super::build_failure;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

/// The filing of an append that does not wait. A waiting one is a blocking
/// append and never reaches this dispatcher, so a `wait` that resolves true
/// here means the call was routed around its wait.
fn file_input(
    payload: &serde_json::Value,
) -> Result<cairn_core::operator_requests::wait::ParsedFiling, String> {
    let parsed = cairn_core::operator_requests::wait::split_filing(payload)?;
    if parsed.wait {
        return Err(
            "A waiting request filing runs as its write call's blocking append; nothing was filed"
                .into(),
        );
    }
    Ok(parsed)
}

use cairn_core::operator_requests::WithdrawalInput;

fn refuse_field_supply(payload: &serde_json::Value) -> Result<(), String> {
    if payload.get("fields").is_some() || payload.get("supply").is_some() {
        return Err(format!(
            "{}; nothing was saved",
            cairn_core::operator_requests::upstream_contribution::supply::CARD_ONLY
        ));
    }
    Ok(())
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<Option<String>> {
    if !matches!(
        (resource, item.mode),
        (CairnResource::Requests, ChangeMode::Append)
            | (CairnResource::Request { .. }, ChangeMode::Patch)
    ) {
        return Ok(None);
    }
    let payload = item
        .payload
        .as_ref()
        .ok_or_else(|| build_failure(index, item, "Request mutation requires payload"))?;
    // Filing derives live target requirements and origin inside one service.
    // A preview must never create a contribution to obtain that validation.
    if dry_run {
        return Err(build_failure(
            index,
            item,
            "Operator request mutations do not support previews; nothing was filed or withdrawn",
        ));
    }
    let summary = match resource {
        CairnResource::Requests => {
            use super::super::not_filed::{serve_without_filing, NotFiled};
            use cairn_core::operator_requests::fenced_command::read_alternative;
            let parsed = file_input(payload).map_err(|error| build_failure(index, item, error))?;
            match serve_without_filing(orch, request, payload).await {
                Some(NotFiled::Read(served)) => {
                    *applied_data = Some(serde_json::json!({ "servedBy": served.uri }));
                    return Ok(Some(read_alternative::served_reply(
                        &served.uri,
                        &served.content,
                    )));
                }
                Some(NotFiled::Ran(Ok(ran))) => {
                    let reply = ran.reply();
                    *applied_data = Some(ran.data);
                    return Ok(Some(reply));
                }
                Some(NotFiled::Ran(Err(error))) => return Err(build_failure(index, item, error)),
                None => {}
            }
            let filed = cairn_core::operator_requests::file(orch, request, parsed.input)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let (summary, data) =
                cairn_core::operator_requests::wait::filed_reply(&filed, &parsed.adjustments);
            *applied_data = Some(data);
            summary
        }
        CairnResource::Request { id } => {
            use cairn_db::storage::address_numbers::legacy_adjustment;
            refuse_field_supply(payload).map_err(|error| build_failure(index, item, error))?;
            let input = WithdrawalInput::parse(payload)
                .map_err(|error| build_failure(index, item, error))?;
            let resolved = cairn_core::operator_requests::resolve_address(orch, id)
                .await
                .map_err(|error| build_failure(index, item, error))?
                .ok_or_else(|| {
                    build_failure(
                        index,
                        item,
                        format!("Operator request '{id}' does not exist"),
                    )
                })?;
            let updated =
                cairn_core::operator_requests::withdraw_with(orch, request, &resolved.id, input)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
            let adjusted: Vec<_> = resolved
                .legacy
                .then(|| legacy_adjustment(&resource.to_uri(), &updated.request.uri))
                .into_iter()
                .collect();
            let (summary, data) =
                cairn_core::operator_requests::wait::withdrawal_reply(&updated, &adjusted);
            *applied_data = Some(data);
            summary
        }
        _ => unreachable!(),
    };
    Ok(Some(summary))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_request_write_carrying_fields_is_refused() {
        for payload in [
            json!({"fields": [{"name": "tldr", "text": "agent text"}]}),
            json!({"supply": {"tldr": "agent text"}}),
        ] {
            let refused = refuse_field_supply(&payload).unwrap_err();
            assert!(
                refused.contains(
                    "operator-written fields are set only on the card in the desktop app"
                ),
                "{refused}"
            );
        }
        assert!(refuse_field_supply(&json!({"withdraw": true})).is_ok());
    }
    /// An `update` is filed by naming the act alone: no ref, head or PR key
    /// exists to name them, so the record refuses each.
    #[test]
    fn a_contribution_update_names_only_its_act() {
        let filed = file_input(
            &json!({"kind":"upstream_contribution","act":"update","rationale":"round 2"}),
        )
        .unwrap();
        assert_eq!(
            filed.input.act,
            Some(cairn_common::requests::ContributionAct::Update)
        );
        for key in ["ref", "head", "newHead", "pr", "headRef", "sha"] {
            let mut input = json!({"kind":"upstream_contribution","act":"update","rationale":"r"});
            input[key] = json!("x");
            assert!(file_input(&input).is_err(), "{key} must be refused");
        }
        assert!(
            file_input(&json!({"kind":"upstream_contribution","act":"push","rationale":"r"}))
                .is_err()
        );
    }

    #[test]
    fn filing_cannot_supply_requester_or_operator_identity() {
        for key in [
            "requested_by",
            "requester",
            "principal",
            "actor",
            "approver",
            "wake_destination",
            "status",
            "facts",
        ] {
            let mut input = json!({"kind":"rebuild","rationale":"test","waiting":[]});
            input[key] = json!("forged");
            assert!(file_input(&input).is_err(), "{key}");
        }
        let error = file_input(&json!({"kind":"unknown","rationale":"test"})).unwrap_err();
        for kind in ["rebuild", "lift_drain", "fenced_command"] {
            assert!(error.contains(kind), "{error}");
        }
    }
    #[test]
    fn a_non_waiting_filing_strips_its_flag_and_a_bad_flag_is_refused_by_name() {
        let filed =
            file_input(&json!({"kind":"fenced_command","rationale":"r","wait":false})).unwrap();
        assert_eq!(
            filed.input.kind,
            cairn_common::requests::RequestKind::FencedCommand
        );
        assert!(file_input(&json!({"kind":"rebuild","rationale":"r"})).is_ok());
        file_input(&json!({"kind":"rebuild","rationale":"r","wait":"yes"})).unwrap_err();
        // A waiting filing reaching this dispatcher files nothing.
        assert!(file_input(&json!({"kind":"fenced_command","rationale":"r"})).is_err());
    }
    /// The ready-to-file payload a denial offers passes the append's payload
    /// key guard untouched and parses as a filing, with `wait` absent, true or
    /// false. A contract that did not declare `wait` refused it at the guard,
    /// before the filing parser that accepts it was reached.
    ///
    /// The same holds for the offer with no sandbox, whose `sandbox:"none"`
    /// the contract declares and the filing parses into the target.
    #[test]
    fn the_offered_payload_is_accepted_by_the_append_path_with_or_without_wait() {
        for unsandboxed in [false, true] {
            let offer = cairn_core::operator_requests::fenced_command::offer::offer_for(
                "gh auth status",
                Some("studio"),
                false,
                Ok(()),
                false,
                unsandboxed,
            );
            offered_payload_is_accepted(&offer, unsandboxed);
        }
    }

    fn offered_payload_is_accepted(offer: &str, unsandboxed: bool) {
        let line = offer.lines().find(|line| line.starts_with('{')).unwrap();
        let offered: serde_json::Value = serde_json::from_str(line).unwrap();
        let change = &offered["changes"][0];
        assert_eq!(change["target"], "cairn://requests");
        let sandbox = parsed_sandbox(&change["payload"]);
        assert_eq!(sandbox.is_some(), unsandboxed, "{sandbox:?}");
        for wait in [None, Some(true), Some(false)] {
            let mut payload = change["payload"].clone();
            if let Some(wait) = wait {
                payload["wait"] = json!(wait);
            }
            let mut item = ChangeItem {
                target: "cairn://requests".into(),
                mode: ChangeMode::Append,
                payload: Some(payload.clone()),
            };
            let adjustments = super::super::normalize_payload_keys(
                0,
                &mut item,
                cairn_uri::ResourceKind::Requests,
            )
            .unwrap_or_else(|error| panic!("wait {wait:?}: {error}"));
            assert!(adjustments.is_empty(), "wait {wait:?}: {adjustments:?}");
            assert_eq!(item.payload.as_ref(), Some(&payload));
            let parsed = cairn_core::operator_requests::wait::split_filing(&payload).unwrap();
            assert_eq!(parsed.wait, wait.unwrap_or(true));
            assert!(parsed.adjustments.is_empty());
        }
    }

    /// The `sandbox` the filing path lifts into a payload's target.
    fn parsed_sandbox(payload: &serde_json::Value) -> Option<serde_json::Value> {
        let parsed = cairn_core::operator_requests::wait::split_filing(payload).unwrap();
        parsed
            .input
            .target
            .as_ref()
            .and_then(|target| target.get("sandbox"))
            .cloned()
    }

    #[test]
    fn withdrawal_cannot_accept_or_change_actor_state() {
        assert!(WithdrawalInput::parse(&json!({"withdraw":true})).is_ok());
        assert!(WithdrawalInput::parse(
            &json!({"withdraw":true,"origin":"cairn://p/cairn/12","reason":"obsolete"})
        )
        .is_ok());
        for payload in [
            json!({"withdraw":true,"origin":""}),
            json!({"withdraw":true,"origin":null}),
            json!({"withdraw":true,"reason":" "}),
            json!({"withdraw":false}),
            json!({"accept":true}),
            json!({"withdraw":true,"status":"done"}),
            json!({"withdraw":true,"facts":{}}),
            json!({"withdraw":true,"requested_by":"another"}),
        ] {
            assert!(WithdrawalInput::parse(&payload).is_err());
        }
    }
}
