//! Mutation dispatch for the publish action (`cairn://p/<project>/publish`).
//!
//! `append {action:"start", kind?, commit?, force?, tool?}` asks for a
//! publication. The verified desktop operator or an agent run in the
//! same project may start one; a page or a service may not, because a
//! publication places release builds on the fleet. A desktop release is never
//! started here: it publishes to every installed copy, so it starts only from
//! the operator's accepted `bump` (its `then`) or declared `release` act.

use super::super::{build_failure, payload_str};
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::publications::{self, StartRequest, DESKTOP_RELEASE};
use cairn_uri::{build_project_publication_uri, CairnResource};

const KEYS: &[&str] = &["action", "kind", "commit", "force", "tool"];

const DESKTOP_RELEASE_REFUSAL: &str =
    "a desktop release starts only from the operator's accepted bump or release";

fn start_request(payload: &serde_json::Value) -> Result<StartRequest, String> {
    let object = payload.as_object().ok_or(
        "the payload must be an object: {action:\"start\", kind?, commit?, force?, tool?}",
    )?;
    if let Some(unknown) = object.keys().find(|key| !KEYS.contains(&key.as_str())) {
        return Err(format!(
            "payload.{unknown} is not a publish key; expected {}",
            KEYS.join(", ")
        ));
    }
    match payload_str(payload, "action", &[]) {
        Some("start") => {}
        Some(other) => return Err(format!("payload.action `{other}` must be start")),
        None => return Err("payload.action must be start".into()),
    }
    let text = |key: &str| -> Result<Option<String>, String> {
        match object.get(key) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::String(value)) => Ok(Some(value.clone())),
            Some(_) => Err(format!("payload.{key} must be a string")),
        }
    };
    let force = match object.get("force") {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(values)) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_string)
                    .ok_or_else(|| "payload.force must be an array of target triples".to_string())
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err("payload.force must be an array of target triples".into()),
    };
    let kind = text("kind")?;
    if kind.as_deref() == Some(DESKTOP_RELEASE) {
        return Err(DESKTOP_RELEASE_REFUSAL.into());
    }
    let request = StartRequest {
        kind,
        commit: text("commit")?,
        force,
        tool: text("tool")?,
        requested_by: None,
        trigger: "manual".into(),
        ..Default::default()
    };
    publications::validate(&request)?;
    Ok(request)
}

/// Who is starting it: the operator, or the agent run's home.
async fn requester(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
) -> Result<String, String> {
    if request.row_write_origin().is_some() {
        return Err("a page or a service cannot start a publication".into());
    }
    if request.is_desktop_operator() {
        return Ok("operator".into());
    }
    if request.run_id.as_deref().is_none_or(str::is_empty) || request.speaks_for_no_run() {
        return Err(
            "Starting a publication requires the desktop operator or an authenticated run".into(),
        );
    }
    let agent =
        cairn_core::internal::mcp::handlers::run_context::authenticated_agent(&orch.db, request)
            .await?;
    let (run, _) =
        cairn_core::internal::mcp::handlers::run_context::lookup_run_routed(&orch.db, request)
            .await?;
    if run.project_key != project_key {
        return Err(format!(
            "a publication is started from its own project; this run belongs to {}",
            run.project_key
        ));
    }
    Ok(agent.home)
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let CairnResource::ProjectPublish { project } = resource else {
        return Ok(None);
    };
    if item.mode != ChangeMode::Append {
        return Err(build_failure(
            index,
            item,
            "the publish action takes mode=append with {action:\"start\"}",
        ));
    }
    let payload = item
        .payload
        .as_ref()
        .ok_or_else(|| build_failure(index, item, "mode=append requires {action:\"start\"}"))?;
    let mut start = start_request(payload).map_err(|error| build_failure(index, item, error))?;
    let project_key = cairn_uri::canonical_project(project);
    let project_id = cairn_core::internal::project_services::project_id_for_key(orch, &project_key)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    start.requested_by = Some(
        requester(orch, request, &project_key)
            .await
            .map_err(|error| build_failure(index, item, error))?,
    );
    if dry_run {
        return Ok(Some(format!(
            "Would start a publication in {project_key} (live for the targets its commit lists in publish.liveTargets, shadow for the rest)"
        )));
    }
    let started = publications::start(orch, &project_id, start)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    let uri = build_project_publication_uri(&project_key, &started.publication.id);
    let replaced = started.replaced.map_or_else(String::new, |old| {
        format!(
            " It replaced {}, which had not begun, carrying its forced targets.",
            build_project_publication_uri(&project_key, &old)
        )
    });
    let forced = &started.publication.force_targets;
    let replaced = if forced.is_empty() {
        replaced
    } else {
        format!("{replaced} It forces {}.", forced.join(", "))
    };
    Ok(Some(format!(
        "Publication {uri} queued ({} {}, shadow): it runs once no other publication of {project_key} is running, and its legs appear on that resource as they settle.{replaced}",
        started.publication.kind,
        started
            .publication
            .commit
            .as_deref()
            .map_or_else(|| "at the base tip".to_string(), |c| format!("at {c}")),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn requester_requires_verified_operator_or_same_project_agent() {
        use super::super::thread_adoption_tests::{add_thread, request, thread_run};
        use cairn_common::protocol::DispatchOrigin;
        let env =
            cairn_core::internal::execution::gates::sweep::testing::env("publish-origin.db").await;
        add_thread(&env, "actor-thread", "actor").await;
        thread_run(&env, "actor-run", Some("actor-thread"), None).await;
        for run in [None, Some(""), Some("missing-run")] {
            assert!(requester(&env.orch, &request(run), "prj").await.is_err());
        }
        let mut call = request(Some("actor-run"));
        assert_eq!(
            requester(&env.orch, &call, "prj").await.unwrap(),
            "cairn://p/prj/actor"
        );
        assert!(requester(&env.orch, &call, "other").await.is_err());
        call.origin = Some(DispatchOrigin::UnverifiedLocal);
        assert!(requester(&env.orch, &call, "prj").await.is_err());
        call = request(None);
        call.origin = Some(DispatchOrigin::DesktopOperator);
        assert_eq!(
            requester(&env.orch, &call, "prj").await.unwrap(),
            "operator"
        );
    }

    #[test]
    fn a_start_payload_is_checked_key_by_key() {
        let ok = start_request(&json!({"action": "start", "force": ["x86_64-unknown-linux-gnu"]}))
            .unwrap();
        assert_eq!(ok.force, ["x86_64-unknown-linux-gnu"]);
        for (payload, _) in [
            (json!({"action": "stop"}), "must be start"),
            (json!({}), "must be start"),
            (
                json!({"action": "start", "mode": "live"}),
                "not a publish key",
            ),
            (json!({"action": "start", "force": "all"}), "array"),
            (json!({"action": "start", "commit": 7}), "string"),
            (json!({"action": "start", "kind": "toolPin"}), "tool"),
        ] {
            start_request(&payload).unwrap_err();
        }
    }

    #[test]
    fn a_desktop_release_is_never_started_from_the_publish_action() {
        for payload in [
            json!({"action": "start", "kind": "desktopRelease"}),
            json!({"action": "start", "kind": "desktopRelease", "commit": "a".repeat(40)}),
        ] {
            assert_eq!(
                start_request(&payload).unwrap_err(),
                "a desktop release starts only from the operator's accepted bump or release"
            );
        }
    }
}
