use super::super::build_failure;
use super::Writer;
use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::messages::send::{append_project_or_issue_message, MessageAuthor};
use cairn_core_base::resource_support::home::resolve_home_relative_resource_uri;
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_ingress::linear::sessions::{self, Activity, Caller, Queued, Target};
use cairn_ingress::linear::{routing, setup, store};
use cairn_uri::{canonical_project, CairnResource, ResourceKind, ThreadHome};
use serde_json::{json, Value};

const MAX_CONTENT_CHARS: usize = 250_000;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let project = match resource {
        CairnResource::ProjectLinearChannel { project }
        | CairnResource::ProjectLinearSession { project, .. } => project,
        _ => return Ok(None),
    };
    let write = Write {
        orch,
        request,
        project,
        payload: item.payload.as_ref().unwrap_or(&Value::Null),
        dry_run,
    };
    let summary = match (resource, item.mode) {
        (CairnResource::ProjectLinearChannel { .. }, ChangeMode::Patch) => {
            write.handler_thread().await
        }
        (CairnResource::ProjectLinearSession { number, .. }, ChangeMode::Append) => {
            write.say(*number).await
        }
        (CairnResource::ProjectLinearSession { number, .. }, ChangeMode::Patch) => {
            write.issue(*number).await
        }
        _ => return Ok(None),
    };
    summary
        .map(Some)
        .map_err(|error| build_failure(index, item, error))
}

struct Write<'a> {
    orch: &'a Orchestrator,
    request: &'a McpCallbackRequest,
    project: &'a str,
    payload: &'a Value,
    dry_run: bool,
}

impl Write<'_> {
    async fn admit(&self) -> Result<(Caller, String), String> {
        let caller = match super::writer(self.orch, self.request).await? {
            Writer::Operator => Caller::Operator,
            Writer::Run { job_id, .. } => Caller::Job(job_id),
        };
        let db = &self.orch.db.local;
        let project_id = cairn_core_base::run_context::project_id_by_key(db, self.project).await?;
        sessions::admit_caller(db, &caller, &project_id).await?;
        Ok((caller, project_id))
    }

    async fn target(&self, number: i64) -> Result<Target, String> {
        let (caller, project_id) = self.admit().await?;
        let session = store::session_numbered(&self.orch.db.local, &project_id, number)
            .await?
            .ok_or_else(|| format!("this project has no Linear session {number}"))?;
        Ok(Target {
            caller,
            project_id,
            session_id: session.id,
        })
    }

    async fn address(&self, key: &str) -> Result<Option<String>, String> {
        match self.payload.get(key) {
            Some(Value::Null) => Ok(None),
            Some(Value::String(raw)) => {
                resolve_home_relative_resource_uri(&self.orch.db, self.request, raw.trim())
                    .await
                    .map(Some)
            }
            _ => Err(format!("`{key}` takes an address, or null")),
        }
    }

    async fn handler_thread(&self) -> Result<String, String> {
        let (_, project_id) = self.admit().await?;
        let db = &self.orch.db.local;
        let channel = cairn_uri::build_project_linear_channel_uri(self.project);
        let Some(raw) = self.address("handlerThread").await? else {
            if !self.dry_run {
                setup::set_handler_thread(db, &project_id, None).await?;
            }
            return Ok(format!(
                "New Linear sessions go to the project's root thread. {channel} shows it"
            ));
        };
        let home = thread_home(self.project, &raw)?;
        let handler = {
            let project_id = project_id.clone();
            db.read(move |conn| {
                Box::pin(async move {
                    let thread = cairn_db::lineage::thread_id_for_home_in_project_conn(
                        conn,
                        &project_id,
                        &home,
                    )
                    .await?;
                    match thread {
                        Some(id) => routing::open_thread_conn(conn, &project_id, &id).await,
                        None => Ok(None),
                    }
                })
            })
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("{raw} is not an open thread of {}", self.project))?
        };
        if !self.dry_run {
            setup::set_handler_thread(db, &project_id, Some(&handler.thread_id)).await?;
        }
        Ok(format!(
            "New Linear sessions go to {}. Sessions already bound to a thread stay with it",
            handler.uri(self.project)
        ))
    }

    async fn say(&self, number: i64) -> Result<String, String> {
        let target = self.target(number).await?;
        let (kind, activity) = activity(self.payload)?;
        let queued = sessions::say(&self.orch.db.local, &target, &activity, self.dry_run).await?;
        if !self.dry_run {
            self.orch.linear.notify_outbound();
        }
        let session = cairn_uri::build_project_linear_session_uri(self.project, number);
        let next = match queued {
            Queued::Sending => "",
            Queued::AwaitingSignIn => {
                " It waits until the operator signs in to Linear again in the project's Settings."
            }
        };
        Ok(format!(
            "Queued the {kind} for Linear, not delivered yet.{next} {session} shows its delivery"
        ))
    }

    async fn issue(&self, session: i64) -> Result<String, String> {
        let target = self.target(session).await?;
        let number = match self.address("issue").await? {
            Some(raw) => Some(issue_number(self.project, &raw)?),
            None => None,
        };
        sessions::set_issue(
            &self.orch.db.local,
            &target,
            number.map(i64::from),
            self.dry_run,
        )
        .await?;
        if !self.dry_run {
            self.orch.linear.notify_inbound();
            if let Some(number) = number {
                if let Err(error) = self.tell_running_agents(&target.project_id, number).await {
                    log::warn!("issue {number} was not told of its Linear session: {error}");
                }
            }
        }
        Ok(match number {
            Some(number) => format!(
                "Attached {}. Its progress is posted to this Linear session",
                cairn_uri::build_issue_uri(self.project, number)
            ),
            None => "No Cairn issue is attached to this Linear session now".into(),
        })
    }

    async fn tell_running_agents(&self, project_id: &str, number: i32) -> Result<(), String> {
        let db = &self.orch.db.local;
        let notice = sessions::attachment_notice(db, project_id, i64::from(number)).await?;
        if let Some(notice) = notice {
            append_project_or_issue_message(
                self.orch,
                MessageAuthor::Mcp(self.request),
                self.project,
                Some(number),
                &notice,
            )
            .await?;
        }
        Ok(())
    }
}

fn activity(payload: &Value) -> Result<(&'static str, Activity), String> {
    let kind = match payload["kind"].as_str() {
        Some("response") => "response",
        Some("elicitation") => "elicitation",
        Some("thought") => "thought",
        Some("action") => "action",
        _ => {
            return Err(format!(
                "kind {} is not one of response, elicitation, thought or action",
                payload["kind"]
            ))
        }
    };
    let ephemeral = match &payload["ephemeral"] {
        Value::Null => false,
        Value::Bool(ephemeral) => *ephemeral,
        other => return Err(format!("ephemeral is true or false, not {other}")),
    };
    if ephemeral && !matches!(kind, "thought" | "action") {
        return Err(format!(
            "Linear keeps every {kind}, so it cannot be ephemeral. Leave ephemeral out, or send a passing note as kind thought or action"
        ));
    }
    let (own, foreign, form): (&[&str], &[&str], _) = if kind == "action" {
        (
            &["action", "parameter", "result"],
            &["content"],
            "{kind:\"action\", action, parameter, result?}",
        )
    } else {
        (
            &["content"],
            &["action", "parameter", "result"],
            "{kind, content}",
        )
    };
    if let Some(key) = foreign.iter().find(|key| !payload[**key].is_null()) {
        return Err(format!("{key} does not go with kind {kind}; write {form}"));
    }
    let mut content = json!({ "type": kind });
    let mut length = 0;
    for key in own {
        if *key == "result" && payload[*key].is_null() {
            continue;
        }
        let text = payload[*key]
            .as_str()
            .filter(|text| !text.trim().is_empty())
            .ok_or_else(|| {
                format!("{key} is text to show in Linear and cannot be empty; write {form}")
            })?;
        length += text.chars().count();
        content[if *key == "content" { "body" } else { *key }] = json!(text);
    }
    if length > MAX_CONTENT_CHARS {
        return Err(format!(
            "the text is {length} characters; at most {MAX_CONTENT_CHARS} can be sent"
        ));
    }
    Ok((kind, Activity { content, ephemeral }))
}

fn thread_home(project: &str, raw: &str) -> Result<ThreadHome, String> {
    let parsed = cairn_uri::parse_uri(raw);
    if let Some((named, home)) = parsed.as_ref().and_then(cairn_uri::thread_root) {
        if canonical_project(&named) != canonical_project(project) {
            return Err(format!("{raw} is not an open thread of {project}"));
        }
        return Ok(home);
    }
    let flat = raw
        .strip_prefix("cairn://p/")
        .and_then(|rest| rest.split_once('/'))
        .and_then(|(named, name)| {
            let home = ThreadHome::parse_path(name).ok()?;
            home.top_level()?;
            Some(cairn_uri::build_thread_uri(named, &home))
        });
    match (parsed.map(|resource| resource.kind()), flat) {
        (Some(kind), Some(canonical)) if kind != ResourceKind::Issue => Err(format!(
            "{raw} opens a project resource, not a thread. For the thread of that name write {canonical}"
        )),
        _ => Err(format!(
            "{raw} is not a thread address; write cairn://p/{project}/t/<thread>"
        )),
    }
}

fn issue_number(project: &str, raw: &str) -> Result<i32, String> {
    match cairn_uri::parse_uri(raw) {
        Some(CairnResource::Issue {
            project: named,
            number,
        }) if canonical_project(&named) == canonical_project(project) => Ok(number),
        _ => Err(format!(
            "{raw} is not an issue of {project}; write cairn://p/{project}/<number>"
        )),
    }
}
