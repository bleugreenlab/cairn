use super::super::build_failure;
use super::{writer, Writer};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_pr::actions::{withdraw_queue_issue, WithdrawalActor};
use cairn_uri::{parse_uri, CairnResource};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Patch {
    withdraw: Withdraw,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Withdraw {
    issue: String,
}

fn issue_number(project: &str, issue: &str) -> Option<i32> {
    let resource = parse_uri(issue)?;
    if resource.to_uri() != issue {
        return None;
    }
    match resource {
        CairnResource::Issue {
            project: issue_project,
            number,
        } if issue_project == project => Some(number),
        _ => None,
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
    let (CairnResource::MergeQueue { project }, ChangeMode::Patch) = (resource, &item.mode) else {
        return Ok(None);
    };
    let fail = |error: String| build_failure(index, item, error);
    let patch: Patch =
        serde_json::from_value(item.payload.clone().unwrap_or_default()).map_err(|error| {
            fail(format!(
                "Expected {{withdraw: {{issue: \"cairn://p/{project}/<n>\"}}}}: {error}"
            ))
        })?;
    let number = issue_number(project, &patch.withdraw.issue).ok_or_else(|| {
        fail(format!(
            "Expected a canonical issue URI of the form cairn://p/{project}/<n>"
        ))
    })?;
    let writer = writer(orch, request).await.map_err(fail)?;
    let actor = match &writer {
        Writer::Operator => WithdrawalActor::Operator,
        Writer::Run { job_id, .. } => WithdrawalActor::Job(job_id),
    };
    withdraw_queue_issue(orch, project, number, actor, dry_run)
        .await
        .map(Some)
        .map_err(fail)
}

#[cfg(test)]
mod tests {
    use super::issue_number;

    #[test]
    fn withdrawal_accepts_only_a_canonical_same_project_issue() {
        assert_eq!(issue_number("cairn", "cairn://p/cairn/42"), Some(42));
        for uri in [
            "cairn://p/other/42",
            "cairn://p/cairn/42/1/builder",
            "cairn://p/cairn/42?format=json",
            "https://github.com/example/example/pull/42",
        ] {
            assert_eq!(issue_number("cairn", uri), None, "{uri}");
        }
    }
}
