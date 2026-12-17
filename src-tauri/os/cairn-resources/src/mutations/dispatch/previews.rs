//! Branch preview mutation dispatch: ensure (create, replace, a patch of
//! routes), restart, and stop, for a node's `cairn:~/preview` and an issue's
//! `/preview`. The service is cairn-core `previews::lifecycle`.

use super::super::build_failure;
use crate::previews::{preview_error_text, render_preview, resolve_target};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::previews::lifecycle::{self, EnsureRequest, PreviewSource, Route};
use cairn_uri::CairnResource;
use std::time::Duration;

/// How long an ensure waits for ready or failed when the payload names no
/// `wait`: a UI-only preview is ready well inside it, and a branch that must
/// build its own runner reports building and is joined by the next ensure.
const DEFAULT_WAIT: Duration = Duration::from_secs(300);
const MAX_WAIT: Duration = Duration::from_secs(900);

#[derive(Debug, PartialEq, Eq)]
enum PreviewWrite {
    /// Start the preview or join the running one; empty routes keep its own.
    Ensure {
        routes: Vec<Route>,
        wait: Duration,
    },
    /// Start again from the branch head. Routes or a wait given beside it are
    /// applied by an ensure that joins the new start.
    Restart {
        routes: Vec<Route>,
        wait: Option<Duration>,
    },
    Stop,
}

fn parse_routes(payload: Option<&serde_json::Value>) -> Result<Vec<Route>, String> {
    let Some(value) = payload.and_then(|payload| payload.get("routes")) else {
        return Ok(Vec::new());
    };
    if value.is_null() {
        return Ok(Vec::new());
    }
    let entries = value
        .as_array()
        .ok_or("routes is a list of {path, label}, e.g. routes:[{path:\"/\",label:\"home\"}]")?;
    entries
        .iter()
        .map(|entry| {
            let path = entry
                .get("path")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|path| path.starts_with('/'))
                .ok_or_else(|| {
                    format!("each route needs a path starting with `/`, e.g. {{path:\"/settings\",label:\"settings\"}}; got {entry}")
                })?;
            let label = entry
                .get("label")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|label| !label.is_empty())
                .unwrap_or(path);
            Ok(Route {
                path: path.to_string(),
                label: label.to_string(),
            })
        })
        .collect()
}

fn parse_wait(payload: Option<&serde_json::Value>) -> Result<Option<Duration>, String> {
    let Some(value) = payload.and_then(|payload| payload.get("wait")) else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    let seconds = value
        .as_u64()
        .ok_or("wait is a whole number of seconds, 0 or more")?;
    Ok(Some(Duration::from_secs(seconds).min(MAX_WAIT)))
}

fn parse_write(
    mode: ChangeMode,
    payload: Option<&serde_json::Value>,
) -> Result<PreviewWrite, String> {
    match mode {
        ChangeMode::Create | ChangeMode::Replace => Ok(PreviewWrite::Ensure {
            routes: parse_routes(payload)?,
            wait: parse_wait(payload)?.unwrap_or(DEFAULT_WAIT),
        }),
        ChangeMode::Patch => {
            let routes = parse_routes(payload)?;
            let wait = parse_wait(payload)?;
            let action = payload
                .and_then(|payload| payload.get("action"))
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|action| !action.is_empty());
            match action {
                Some("restart") => Ok(PreviewWrite::Restart { routes, wait }),
                Some(other) => Err(format!(
                    "unknown preview action `{other}`: the one action is restart"
                )),
                None if !routes.is_empty() => Ok(PreviewWrite::Ensure {
                    routes,
                    wait: wait.unwrap_or(DEFAULT_WAIT),
                }),
                None => Err(
                    "a preview patch takes action:\"restart\" or new routes:[{path,label}]"
                        .to_string(),
                ),
            }
        }
        ChangeMode::Delete => Ok(PreviewWrite::Stop),
        other => Err(format!("a preview has no {other:?} mutation")),
    }
}

impl PreviewWrite {
    fn dry_run_summary(&self, uri: &str) -> String {
        match self {
            Self::Ensure { wait, .. } => format!(
                "Would ensure the preview at {uri}, waiting up to {}s",
                wait.as_secs()
            ),
            Self::Restart { .. } => format!("Would restart the preview at {uri}"),
            Self::Stop => format!("Would stop the preview at {uri}"),
        }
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
    if !matches!(
        resource,
        CairnResource::NodePreview { .. } | CairnResource::IssuePreview { .. }
    ) {
        return Ok(None);
    }
    let fail = |error: String| build_failure(index, item, error);
    let write = parse_write(item.mode, item.payload.as_ref()).map_err(fail)?;
    if dry_run {
        return Ok(Some(write.dry_run_summary(&resource.to_uri())));
    }
    let target = resolve_target(orch, resource).await.map_err(fail)?;
    let service = |error| fail(preview_error_text(error, &target.uri));
    // The caller's own home: who asked, as the preview's events record it.
    let actor = resolve_home_relative_resource_uri(&orch.db, request, "cairn:~")
        .await
        .ok();
    let ensure = |routes: Vec<Route>| EnsureRequest {
        project_id: target.project_id.clone(),
        branch: target.branch.clone(),
        issue_id: target.issue_id.clone(),
        job_id: target.job_id.clone(),
        routes,
        source: PreviewSource::Resource,
        actor: actor.clone(),
    };
    let summary = match write {
        PreviewWrite::Ensure { routes, wait } => {
            let view = lifecycle::ensure(orch, ensure(routes), wait)
                .await
                .map_err(service)?;
            render_preview(&view)
        }
        PreviewWrite::Restart { routes, wait } => {
            let mut view = lifecycle::restart(orch, &target.project_id, &target.branch)
                .await
                .map_err(service)?;
            if !routes.is_empty() || wait.is_some() {
                view = lifecycle::ensure(orch, ensure(routes), wait.unwrap_or(Duration::ZERO))
                    .await
                    .map_err(service)?;
            }
            format!(
                "Restarted from the branch head.\n\n{}",
                render_preview(&view)
            )
        }
        PreviewWrite::Stop => {
            match lifecycle::stop(
                orch,
                &target.project_id,
                &target.branch,
                "stopped by request",
            )
            .await
            .map_err(service)?
            {
                Some(view) => format!("Stopped.\n\n{}", render_preview(&view)),
                None => format!("`{}` has no preview; nothing to stop.", target.branch),
            }
        }
    };
    Ok(Some(summary))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ensure_defaults_to_the_previews_own_routes_and_a_capped_wait() {
        assert_eq!(
            parse_write(ChangeMode::Create, None),
            Ok(PreviewWrite::Ensure {
                routes: Vec::new(),
                wait: DEFAULT_WAIT
            })
        );
        assert_eq!(
            parse_write(
                ChangeMode::Replace,
                Some(&json!({"wait": 100_000, "routes": [{"path": "/p/cairn/i/1"}]}))
            ),
            Ok(PreviewWrite::Ensure {
                routes: vec![Route {
                    path: "/p/cairn/i/1".into(),
                    label: "/p/cairn/i/1".into()
                }],
                wait: MAX_WAIT
            })
        );
    }

    #[test]
    fn malformed_routes_and_waits_are_refused_with_the_shape_expected() {
        for payload in [
            json!({"routes": "/settings"}),
            json!({"routes": [{"path": "settings"}]}),
            json!({"routes": [{"label": "home"}]}),
            json!({"wait": -1}),
            json!({"wait": "10"}),
        ] {
            assert!(
                parse_write(ChangeMode::Create, Some(&payload)).is_err(),
                "{payload}"
            );
        }
    }

    #[test]
    fn a_patch_restarts_or_reroutes_and_nothing_else() {
        assert_eq!(
            parse_write(ChangeMode::Patch, Some(&json!({"action": "restart"}))),
            Ok(PreviewWrite::Restart {
                routes: Vec::new(),
                wait: None
            })
        );
        assert!(matches!(
            parse_write(
                ChangeMode::Patch,
                Some(&json!({"routes": [{"path": "/", "label": "home"}]}))
            ),
            Ok(PreviewWrite::Ensure { .. })
        ));
        assert!(parse_write(ChangeMode::Patch, Some(&json!({}))).is_err());
        assert!(parse_write(ChangeMode::Patch, Some(&json!({"action": "reload"}))).is_err());
    }
}
