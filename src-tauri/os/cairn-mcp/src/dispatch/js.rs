use super::{admit_resolved_invocation, CheckedInvocation, Crossing, ObservedSafe};
use cairn_core::internal::callback::calls;
use cairn_db::storage::tool_calls::{ItemOutcome, Verb};

async fn note_cell_change() {
    if let Some(call) = calls::current() {
        call.note_change().await;
    }
}

pub(super) async fn execute_js_cell(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    checked: &CheckedInvocation<'_, cairn_core::internal::callback::types::McpCallbackRequest>,
    profile: crate::js_cell::Profile,
    source: &str,
) -> String {
    let parent = checked.request();
    let ask = super::js_ask::AskCell::new();
    let output = crate::js_cell::execute(
        source,
        profile,
        |binding, args, deadline| {
            cairn_platform::stack::off_frame(|| {
                execute_js_binding(orch, parent, &ask, binding, args, deadline)
            })
        },
        || ask.end(),
    )
    .await;
    serde_json::to_string(&output).unwrap_or(output.text)
}

pub(super) fn js_child_request(
    parent: &cairn_core::internal::callback::types::McpCallbackRequest,
    tool: &'static str,
    payload: serde_json::Value,
) -> Result<cairn_core::internal::callback::types::McpCallbackRequest, String> {
    let Some(object) = payload.as_object() else {
        return Err("A JavaScript child call takes an object payload.".into());
    };
    if object.contains_key("js")
        || object.contains_key(cairn_common::protocol::CALLBACK_ORIGIN_KEY)
        || object.contains_key("toolSummary")
    {
        return Err(
            "A JavaScript child call cannot set callback metadata or start another cell.".into(),
        );
    }
    let mut child = parent.clone();
    child.tool = tool.into();
    child.payload = payload;
    child.tool_use_id = None;
    child.callback_id = Some(cairn_common::protocol::mint_callback_id());
    child.answer_bound_ms = None;
    Ok(child)
}

pub(super) async fn admit_js_child<'a>(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    child: &'a cairn_core::internal::callback::types::McpCallbackRequest,
) -> Result<CheckedInvocation<'a, cairn_core::internal::callback::types::McpCallbackRequest>, String>
{
    if let Some(refusal) =
        cairn_core::internal::callback::api_client::refuse_call(orch, child).await
    {
        return Err(js_safe_text(refusal));
    }
    admit_resolved_invocation(orch, child)
        .await
        .map_err(|refusal| js_safe_text(refusal.content))
}

fn check_state_input(
    parent: &cairn_core::internal::callback::types::McpCallbackRequest,
    payload: serde_json::Value,
) -> Result<(), String> {
    // WHY: state stores pure JSON, never VM-synthesized credentials, and its
    // owner comes from the admitted parent, never from the key.
    let child = js_child_request(parent, "js_state", payload)?;
    CheckedInvocation::from_model(&child).map_err(|refusal| refusal.refusal())?;
    Ok(())
}

pub(super) fn js_safe_text(text: String) -> String {
    ObservedSafe::observe(text, Crossing::FinalResponse).into_inner()
}

pub(super) fn js_data(value: serde_json::Value) -> Result<djs_embed::Data, String> {
    use djs_embed::Data;
    use serde_json::Value;
    fn convert(value: Value) -> Result<Data, String> {
        match value {
            Value::Null => Ok(Data::Null),
            Value::Bool(value) => Ok(Data::Bool(value)),
            Value::Number(value) => value
                .as_f64()
                .map(Data::Number)
                .ok_or_else(|| "JSON number is outside the JavaScript number range.".into()),
            Value::String(value) => Ok(Data::String(value)),
            Value::Array(values) => values
                .into_iter()
                .map(convert)
                .collect::<Result<_, _>>()
                .map(Data::Array),
            Value::Object(entries) => entries
                .into_iter()
                .map(|(key, value)| Ok((key, convert(value)?)))
                .collect::<Result<_, _>>()
                .map(Data::Object),
        }
    }
    convert(ObservedSafe::observe(value, Crossing::FinalResponse).into_inner())
}

fn js_search_target(query: &str, options: Option<&djs_embed::Data>) -> Result<String, String> {
    use cairn_common::query::{encode_query_params, QueryParam};
    if query.trim().is_empty() {
        return Err("cairn.search requires a non-empty query.".into());
    }
    let mut target = "cairn:@/search";
    let mut params = vec![QueryParam {
        key: "q".into(),
        value: query.into(),
    }];
    if let Some(options) = options.filter(|options| !options.is_undefined()) {
        let Some(entries) = options.as_object() else {
            return Err("cairn.search options must be an object.".into());
        };
        for (key, value) in entries {
            if key == "scope" {
                target = match value.as_str() {
                    Some("here") => "cairn:~/search",
                    Some("project") => "cairn:@/search",
                    Some("workspace") => "cairn://search",
                    _ => {
                        return Err("cairn.search scope must be here, project, or workspace.".into())
                    }
                };
                continue;
            }
            let value = match (key.as_str(), value) {
                (
                    "kind" | "since" | "until" | "issue" | "thread" | "role" | "in" | "authored",
                    djs_embed::Data::String(s),
                ) => s.clone(),
                ("offset" | "limit", djs_embed::Data::Number(n))
                    if n.fract() == 0.0 && *n >= 0.0 && *n <= f64::from(u32::MAX) =>
                {
                    (*n as u32).to_string()
                }
                ("semantic" | "local", djs_embed::Data::Bool(b)) => b.to_string(),
                _ => return Err(format!("Invalid cairn.search option: {key}.")),
            };
            params.push(QueryParam {
                key: key.clone(),
                value,
            });
        }
    }
    Ok(format!("{target}?{}", encode_query_params(&params)))
}

fn js_run_result(
    envelope: cairn_common::read::RunBatchEnvelope,
    detached: Option<String>,
) -> Result<djs_embed::Data, String> {
    if envelope.invalid_input && detached.is_none() {
        return Err(js_safe_text(envelope.text));
    }
    let settled = detached.is_none();
    let succeeded = settled.then(|| !envelope.is_error() && envelope.over_ceiling.is_none());
    let handle = detached.or_else(|| envelope.handle.map(|handle| handle.uri));
    let images: Vec<_> = envelope
        .images
        .into_iter()
        .filter_map(|image| image.uri)
        .collect();
    js_data(serde_json::json!({
        "settled": settled,
        "succeeded": succeeded,
        "handle": handle,
        "text": envelope.text,
        "timeoutSummary": envelope.timeout_summary,
        "items": envelope.items,
        "batch": envelope.batch,
        "data": envelope.data,
        "overCeiling": envelope.over_ceiling,
        "images": images,
    }))
}

fn mutation_payload(
    binding: crate::js_cell::Binding,
    args: Vec<djs_embed::Data>,
) -> Result<(&'static str, serde_json::Value), String> {
    use crate::js_cell::{to_json, Binding};
    use djs_embed::Data;
    use serde_json::{json, Value};

    let (tool, items_key) = match binding {
        Binding::Write => ("write", "changes"),
        Binding::Run => ("run", "commands"),
        Binding::WaitFor => {
            let [Data::Object(_)] = args.as_slice() else {
                return Err("cairn.waitFor requires exactly one condition object.".into());
            };
            let condition = to_json(args.into_iter().next().unwrap_or_default())
                .map_err(|error| error.to_string())?;
            return Ok(("run", json!({"commands": [{"waitFor": condition}]})));
        }
        _ => return Err("Not a JavaScript mutation binding.".into()),
    };

    let mut args = args.into_iter();
    let Some(Data::Array(items)) = args.next() else {
        return Err(format!(
            "cairn.{tool} requires a non-empty {items_key} array."
        ));
    };
    if items.is_empty() {
        return Err(format!(
            "cairn.{tool} requires a non-empty {items_key} array."
        ));
    }
    let options = args.next();
    if args.next().is_some() {
        return Err(format!(
            "cairn.{tool} accepts only {items_key} and options."
        ));
    }
    let mut payload = serde_json::Map::new();
    if let Some(options) = options.filter(|options| !options.is_undefined()) {
        let Value::Object(options) = to_json(options).map_err(|error| error.to_string())? else {
            return Err(format!("cairn.{tool} options must be an object."));
        };
        for (key, value) in options {
            let allowed = match binding {
                Binding::Write => matches!(
                    key.as_str(),
                    "commit_msg" | "atomic" | "preview" | "conflict_markers_reason"
                ),
                Binding::Run => {
                    !matches!(
                        key.as_str(),
                        "commands" | "from" | "patch" | "drop" | "only"
                    ) && cairn_common::run_grammar::RUN_CALL_KEYS.contains(&key.as_str())
                }
                _ => false,
            };
            if !allowed {
                return Err(format!("Invalid cairn.{tool} option: {key}."));
            }
            payload.insert(key, value);
        }
    }
    payload.insert(
        items_key.into(),
        to_json(Data::Array(items)).map_err(|error| error.to_string())?,
    );
    Ok((tool, Value::Object(payload)))
}

async fn execute_js_binding(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    parent: &cairn_core::internal::callback::types::McpCallbackRequest,
    ask: &super::js_ask::AskCell,
    binding: crate::js_cell::Binding,
    args: Vec<djs_embed::Data>,
    deadline: tokio::time::Instant,
) -> Result<crate::js_cell::BindingResult, String> {
    use crate::js_cell::{Binding, BindingResult};
    match binding {
        Binding::Ask => super::js_ask::ask(orch, parent, ask, args, deadline).await,
        Binding::Read | Binding::ReadMany | Binding::Search => {
            use crate::handlers::read::{compose_program_read, ProgramReadLimits};
            let paths = match (binding, args.as_slice()) {
                (Binding::Read, [djs_embed::Data::String(uri)]) => vec![uri.clone()],
                (Binding::ReadMany, [djs_embed::Data::Array(items)]) => items
                    .iter()
                    .map(|item| {
                        item.as_str().map(str::to_owned).ok_or_else(|| {
                            "cairn.readMany requires an array of URI strings.".to_string()
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                (Binding::Search, [djs_embed::Data::String(query)]) => {
                    vec![js_search_target(query, None)?]
                }
                (Binding::Search, [djs_embed::Data::String(query), options]) => {
                    vec![js_search_target(query, Some(options))?]
                }
                (Binding::Read, _) => return Err("cairn.read(uri) requires one URI string.".into()),
                (Binding::ReadMany, _) => {
                    return Err("cairn.readMany(uris) requires an array of URI strings.".into())
                }
                _ => return Err("cairn.search(query, options?) requires a query string.".into()),
            };
            if paths
                .iter()
                .any(|path| path.is_empty() || path.len() > 8192)
            {
                return Err("Each JavaScript read target must be between 1 and 8192 bytes.".into());
            }
            let child =
                js_child_request(parent, "read_batch", serde_json::json!({"paths": paths}))?;
            let checked = admit_js_child(orch, &child).await?;
            let mut records = compose_program_read(
                orch,
                checked.request(),
                &paths,
                if binding == Binding::ReadMany {
                    ProgramReadLimits {
                        total_bytes: 10 << 20,
                        ..ProgramReadLimits::DEFAULT
                    }
                } else {
                    ProgramReadLimits {
                        total_bytes: ProgramReadLimits::DEFAULT.target_bytes,
                        ..ProgramReadLimits::DEFAULT
                    }
                },
            )
            .await
            .map_err(|error| js_safe_text(error.to_string()))?;
            let value = if binding == Binding::ReadMany {
                serde_json::to_value(records)
            } else {
                serde_json::to_value(records.pop())
            }
            .map_err(|error| error.to_string())?;
            Ok(BindingResult::Data(js_data(value)?))
        }
        Binding::Store | Binding::Load => {
            use cairn_db::storage::js_cell_state::{self, JsCellStateOwner};
            let checked = admit_js_child(orch, parent).await?;
            let (run, db) =
                cairn_core_base::run_context::lookup_run_routed(&orch.db, checked.request())
                    .await
                    .map_err(js_safe_text)?;
            let owner = match run.thread_id {
                Some(thread) => JsCellStateOwner::Thread(thread),
                None if !run.job_id.is_empty() => JsCellStateOwner::Job(run.job_id),
                None => return Err("JavaScript state requires an owning job or thread.".into()),
            };
            let value = match (binding, args.as_slice()) {
                (Binding::Store, [djs_embed::Data::String(key), value])
                    if !value.is_undefined() =>
                {
                    let value = crate::js_cell::to_json(value.clone())
                        .map_err(|error| error.to_string())?;
                    check_state_input(parent, serde_json::json!({ "key": key, "value": value }))?;
                    js_cell_state::store(
                        &db,
                        &owner,
                        key,
                        &value,
                        chrono::Utc::now().timestamp_millis(),
                    )
                    .await
                    .map_err(|error| js_safe_text(error.to_string()))?;
                    djs_embed::Data::Undefined
                }
                (Binding::Load, [djs_embed::Data::String(key)]) => {
                    check_state_input(parent, serde_json::json!({ "key": key }))?;
                    match js_cell_state::load(&db, &owner, key)
                        .await
                        .map_err(|error| js_safe_text(error.to_string()))?
                    {
                        Some(value) => js_data(value)?,
                        None => djs_embed::Data::Undefined,
                    }
                }
                (Binding::Store, _) => {
                    return Err("store(key, value) requires a string key and a JSON value.".into())
                }
                _ => return Err("load(key) requires one string key.".into()),
            };
            Ok(BindingResult::Data(value))
        }
        Binding::Db => {
            use cairn_core::internal::resource_support::sql_values::{
                sql_value_to_js_json, SqlRowsCut, TypedSqlRead, JS_SQL_ROW_OBJECT_BYTES,
            };
            let [djs_embed::Data::String(sql)] = args.as_slice() else {
                return Err("cairn.db(sql) requires one SQL string.".into());
            };
            let child = js_child_request(
                parent,
                "read_resource",
                serde_json::json!({ "uri": "cairn://db", "sql": sql }),
            )?;
            let checked = admit_js_child(orch, &child).await?;
            let query = TypedSqlRead {
                target: "cairn://db".into(),
                sql: sql.clone(),
                offset: 0,
                limit: None,
                max_bytes: None,
            };
            let rows = orch
                .resources()
                .read_typed_sql(orch, checked.request(), &query)
                .await
                .map_err(|error| js_safe_text(error.to_string()))?;
            if let Some(cut) = rows.cut {
                let ceiling = match cut {
                    SqlRowsCut::RowLimit => format!("{} rows", rows.window.limit),
                    SqlRowsCut::ByteBudget => format!("{} value bytes", rows.window.max_bytes),
                };
                return Err(format!("cairn.db exceeded its {ceiling} ceiling ({}); use SQL LIMIT and OFFSET to read a smaller page.", cut.as_str()));
            }
            let columns = rows.columns;
            let key_bytes = columns.iter().fold(0usize, |total, key| {
                total.saturating_add(key.len()).saturating_add(8)
            });
            if key_bytes.saturating_mul(rows.rows.len()) > JS_SQL_ROW_OBJECT_BYTES {
                return Err(format!("cairn.db exceeded its {JS_SQL_ROW_OBJECT_BYTES}-byte row-object key and field ceiling; use shorter aliases or fewer rows."));
            }
            let distinct = columns.iter().collect::<std::collections::HashSet<_>>();
            if distinct.len() != columns.len() {
                return Err(
                    "cairn.db needs distinct column names; alias duplicate columns with AS.".into(),
                );
            }
            let objects = rows
                .rows
                .into_iter()
                .map(|row| {
                    serde_json::Value::Object(
                        columns
                            .iter()
                            .cloned()
                            .zip(row.into_iter().map(sql_value_to_js_json))
                            .collect(),
                    )
                })
                .collect();
            Ok(BindingResult::Data(js_data(serde_json::Value::Array(
                objects,
            ))?))
        }
        Binding::Image => {
            let [djs_embed::Data::String(uri)] = args.as_slice() else {
                return Err("image(ref) requires one stored image URI.".into());
            };
            if !matches!(
                cairn_uri::parse_uri(uri),
                Some(cairn_uri::CairnResource::ProjectImage { .. })
            ) || uri.contains(['?', '#'])
            {
                return Err("image(ref) accepts only a stored Cairn image URI.".into());
            }
            let child =
                js_child_request(parent, "read_resource", serde_json::json!({ "uri": uri }))?;
            let checked = admit_js_child(orch, &child).await?;
            let request = checked.request();
            let mut resource = orch.resources().produce_resource(orch, request, uri).await;
            if resource.failed {
                return Err(js_safe_text(resource.content));
            }
            if resource.images.len() != 1 {
                return Err("The stored image did not resolve to a single image block.".into());
            }
            resource
                .images
                .pop()
                .map(BindingResult::Image)
                .ok_or_else(|| "The stored image did not resolve to an image block.".into())
        }
        Binding::Run | Binding::Write | Binding::WaitFor => {
            let (tool, payload) = mutation_payload(binding, args)?;
            let child = js_child_request(parent, tool, payload)?;
            let (in_shape, notes) = super::in_call_shape(&child);
            let child = in_shape.unwrap_or(child);
            let checked = admit_js_child(orch, &child).await?;
            if binding == Binding::Write {
                let report = crate::handlers::write::handle_inline_child_write(
                    orch,
                    checked.request(),
                    deadline.into_std(),
                )
                .await;
                let report = crate::handlers::write::attach_adjustments(report, &notes);
                let outcome = calls::outcome_of(Verb::Write, &report);
                if outcome.is_some_and(|(_, items)| {
                    items
                        .iter()
                        .any(|item| matches!(item, ItemOutcome::Applied | ItemOutcome::Unconfirmed))
                }) {
                    note_cell_change().await;
                }
                let status = cairn_common::delivery::change_result_text(&report);
                if status.is_error {
                    return Err(js_safe_text(status.text));
                }
                let report =
                    serde_json::from_str(&report).map_err(|_| js_safe_text(status.text))?;
                Ok(BindingResult::Data(js_data(report)?))
            } else {
                use crate::handlers::run::{handle_inline_child_run, InlineChildRun};
                use cairn_core::internal::runs::inline_child::InlineChild;
                if child.payload.get("commit_msg").is_some() {
                    note_cell_change().await;
                }
                let (envelope, detached) = match handle_inline_child_run(
                    orch,
                    checked.request(),
                    InlineChild::new(deadline),
                    notes,
                )
                .await
                {
                    InlineChildRun::Settled(envelope) if binding == Binding::WaitFor => {
                        return Ok(BindingResult::Data(djs_embed::Data::String(js_safe_text(
                            envelope.text,
                        ))));
                    }
                    InlineChildRun::Settled(envelope) => (envelope, None),
                    InlineChildRun::Detached { handle, envelope } => (envelope, Some(handle)),
                    InlineChildRun::Expired(error) | InlineChildRun::Refused(error) => {
                        return Err(js_safe_text(error));
                    }
                };
                Ok(BindingResult::Data(js_run_result(envelope, detached)?))
            }
        }
        Binding::Text | Binding::Exit => Err("Unexpected local JavaScript binding.".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::protocol::{CallbackRequest, DispatchOrigin};
    use serde_json::json;

    #[test]
    fn a_cell_receives_the_timeout_separately_from_run_output() {
        for detached in [None, Some("cairn:~/batches/5".to_owned())] {
            let mut envelope = cairn_common::read::RunBatchEnvelope::text("output".into());
            envelope.timeout_summary = Some("Timeout: 0.9 s.".into());
            let result = js_run_result(envelope, detached).unwrap();
            let json = crate::js_cell::to_json(result).unwrap();
            assert_eq!(json["text"], "output");
            assert_eq!(json["timeoutSummary"], "Timeout: 0.9 s.");
        }
    }

    #[test]
    fn child_uses_parent_authority_not_provider_correlation_or_payload_metadata() {
        let parent = CallbackRequest {
            run_id: Some("verified-run".into()),
            tool_use_id: Some("provider-use".into()),
            callback_id: Some("outer-callback".into()),
            origin: Some(DispatchOrigin::UnverifiedLocal),
            payload: json!({"js":"return 1;", "_cairn_origin":"model"}),
            ..CallbackRequest::default()
        };
        let make =
            || js_child_request(&parent, "read_batch", json!({"paths":["file:test"]})).unwrap();
        let first = make();
        let second = make();
        assert_eq!(first.run_id, parent.run_id);
        assert_eq!(first.origin, parent.origin);
        assert!(first.tool_use_id.is_none());
        assert!(!first.is_model_facing());
        assert_ne!(first.callback_id, parent.callback_id);
        assert_ne!(first.callback_id, second.callback_id);
        for forbidden in [
            json!({"js": "return 1;"}),
            json!({"_cairn_origin": "model"}),
            json!({"toolSummary": "child"}),
        ] {
            assert!(js_child_request(&parent, "read_batch", forbidden).is_err());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cells_ask_through_the_door_within_the_callers_band_and_journal_each_call() {
        use cairn_config::allotment::{parse_model_ref, ModelsConfig, Pool, PoolKind, Rung};
        use cairn_core::internal::orchestrator::complete::testing::{
            usage, workspace_with_replies,
        };
        use cairn_core::responses::test_completion;

        let (orch, sent, key) = workspace_with_replies(vec![
            ("not json", usage(Some(5)), None),
            (r#"{"fns": ["a"]}"#, usage(Some(7)), None),
            ("fast", usage(None), None),
            ("slow", usage(None), None),
            ("inline", usage(None), None),
            ("mounted", usage(Some(40_000)), None),
            ("branch", usage(None), None),
        ])
        .await;
        let scripted = test_completion::executor_for(&orch.config_dir).unwrap();
        test_completion::install(
            &orch.config_dir,
            std::sync::Arc::new(
                move |backend: String,
                      request: cairn_session::config::CompletionRequest,
                      orch: &cairn_core::internal::orchestrator::Orchestrator| {
                    if request.messages.last().is_some_and(|m| m.content == "slow") {
                        std::thread::sleep(std::time::Duration::from_secs(3));
                    }
                    scripted(backend, request, orch)
                },
            ),
        );
        let project = format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','{}',1,1)",
            tempfile::tempdir().unwrap().keep().join("repo").display()
        );
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            project.as_str(),
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'T','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment, branch) VALUES ('j','e','i','p','Builder','running',1,1,'builder','agent/test')",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
        orch.db
            .local
            .execute(
                "INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at) VALUES ('r','i','p','j','live',?1,?1)",
                (orch.boot_at + 1,),
            )
            .await
            .unwrap();
        let band = |id: &str| Pool {
            id: id.into(),
            name: None,
            description: format!("{id} work"),
            kind: PoolKind::Band,
        };
        orch.update_settings(cairn_core::models::UpdateSettings {
            models: Some(ModelsConfig {
                pools: vec![band("lg"), band("sm")],
                ladder: vec![Rung {
                    model: parse_model_ref(&format!("{key}/qwen3")).unwrap(),
                    band: Some("sm".into()),
                    options: Default::default(),
                }],
                default_models: vec![cairn_config::allotment::AllotmentEntry::Pool("sm".into())],
                ..ModelsConfig::default()
            }),
            ..Default::default()
        })
        .unwrap();

        async fn cell(
            orch: &cairn_core::internal::orchestrator::Orchestrator,
            tool: &str,
            profile: crate::js_cell::Profile,
            source: &str,
        ) -> cairn_common::js_call::CellEnvelope {
            let request = cairn_core::internal::callback::types::McpCallbackRequest {
                tool: tool.into(),
                run_id: Some("r".into()),
                cwd: orch.config_dir.display().to_string(),
                payload: json!({ "js": source }),
                ..Default::default()
            };
            let checked = match admit_resolved_invocation(orch, &request).await {
                Ok(checked) => checked,
                Err(refusal) => panic!("the seeded run was refused: {}", refusal.content),
            };
            serde_json::from_str(&execute_js_cell(orch, &checked, profile, source).await).unwrap()
        }

        let read = cell(
            &orch,
            "read_batch",
            crate::js_cell::Profile::ReadOnly,
            r#"
            const r = await cairn.ask("which?", {
                views: [{label: "diff", content: "+ fn a()"}],
                schema: {type: "object", properties: {fns: {type: "array"}}, required: ["fns"]},
            });
            const caught = async (options) => {
                try { await cairn.ask("q", options); return ""; } catch (e) { return String(e); }
            };
            return {
                ok: r.ok, fns: r.ok ? r.data.fns : r.error, charged: r.usage?.charged,
                trace: r.trace, above: await caught({model: "lg"}),
                unreadable: await caught({views: [{uri: "file:no/such/view.txt"}]}),
            };
            "#,
        )
        .await;
        assert!(!read.js_failed, "{}", read.text);
        let reply: serde_json::Value = serde_json::from_str(&read.text).unwrap();
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["fns"], json!(["a"]));
        assert_eq!(reply["charged"], 30);
        assert!(reply["trace"]
            .as_str()
            .unwrap()
            .starts_with("cairn://p/prj/responses/builtin:models-complete/history/"));
        assert!(
            reply["above"]
                .as_str()
                .unwrap()
                .contains("band lg is above sm"),
            "{reply}"
        );
        assert!(!reply["unreadable"].as_str().unwrap().is_empty(), "{reply}");
        {
            let sent = sent.lock().unwrap();
            assert_eq!(sent.len(), 2, "only the first ask and its retry were sent");
            let system = sent[0].system.as_deref().unwrap();
            assert!(system.contains("<view label=\"diff\">\n+ fn a()\n</view>"));
            assert_eq!(sent[0].messages.len(), 1);
            assert_eq!(sent[0].messages[0].content, "which?");
            assert!(sent[0].output_schema.is_some());
        }

        let run = cell(
            &orch,
            "run",
            crate::js_cell::Profile::Full,
            r#"const slow = cairn.ask("slow"); await cairn.ask("fast"); exit();"#,
        )
        .await;
        assert!(!run.js_failed, "{}", run.text);
        let journal = orch
            .db
            .local
            .query_text(
                "SELECT group_concat(status || ' ' || caller_label || ' ' || COALESCE(error, ''), ' | ')
                   FROM (SELECT * FROM response_invocations WHERE caller_run_id = 'r' ORDER BY created_at)",
                (),
            )
            .await
            .unwrap()
            .unwrap_or_default();
        assert_eq!(journal.matches("ok cairn.ask · ").count(), 2, "{journal}");
        assert!(
            journal.contains("failed cairn.ask · ")
                && journal.contains("the JavaScript cell ended"),
            "{journal}"
        );
        let source = "mountable first line\r\nsecond line\r\n";
        let path = orch.config_dir.join("source.txt");
        std::fs::write(&path, source).unwrap();
        let uri = json!(format!("file:{}", path.display()));
        let inline = cell(
            &orch,
            "read_batch",
            crate::js_cell::Profile::ReadOnly,
            &format!(r#"return (await cairn.ask("inline", {{views: [{{uri: {uri}}}]}})).ok;"#),
        )
        .await;
        assert!(!inline.js_failed, "{}", inline.text);
        assert_eq!(inline.text, "true");
        {
            let sent = sent.lock().unwrap();
            let last = sent.last().unwrap();
            assert!(last.segments.is_empty());
            assert!(last
                .system
                .as_ref()
                .unwrap()
                .contains("mountable first line"));
        }

        use cairn_models::types::catalog::{SegmentCapabilities, ServedVerb, Verb, Wire};
        let mut catalog = orch.cached_model_catalog_for_test(&key);
        catalog.models[0].serves = Some(vec![ServedVerb {
            verb: Verb::Complete(SegmentCapabilities {
                supports_segments: true,
                segment_codecs: vec!["rht_lm_k3v2".into()],
                segment_frames: vec!["inkling-file-v1".into()],
            }),
            wire: Wire::OpenAiChatCompletions,
        }]);
        orch.seed_model_catalog_for_test(catalog);

        let denied_dir = tempfile::tempdir().unwrap();
        let denied_path = denied_dir.path().join("denied.txt");
        std::fs::write(&denied_path, "never send me").unwrap();
        let settings_path = orch.config_dir.join("settings.yaml");
        let settings = std::fs::read_to_string(&settings_path).unwrap_or_default();
        std::fs::write(
            &settings_path,
            format!(
                "{settings}\nsandboxDenyRead:\n  - {}\n",
                denied_dir.path().display()
            ),
        )
        .unwrap();
        let denied = json!(format!("file:{}", denied_path.display()));
        orch.db.local.execute(
            "INSERT INTO job_terminals
                 (id, job_id, project_id, run_id, session_id, command, status, created_at, slug, output_tail)
             VALUES ('term', NULL, 'p', NULL, 'session', 'echo', 'exited', 1, 'fixture', 'terminal view')",
            (),
        ).await.unwrap();
        let before = sent.lock().unwrap().len();
        let mounted = cell(
            &orch,
            "read_batch",
            crate::js_cell::Profile::ReadOnly,
            &format!(
                r#"
                const ref = {uri};
                const catchRead = async bad => {{
                    try {{
                        await cairn.ask("not sent", {{views: [{{uri: ref}}, {{uri: bad}}]}});
                        return "";
                    }} catch (e) {{ return String(e); }}
                }};
                const unreadable = await catchRead(ref + ".missing");
                const fence = await catchRead({denied});
                const result = await cairn.ask("mounted", {{
                    views: [{{uri: ref}}, {{uri: ref + "?limit=1"}}, {{label: "note", content: "compare"}}, {{uri: "cairn://p/prj/terminal/fixture"}}],
                }});
                return {{unreadable, fence, ok: result.ok, charged: result.usage?.charged, error: result.error}};
                "#,
            ),
        )
        .await;
        assert!(!mounted.js_failed, "{}", mounted.text);
        let result: serde_json::Value = serde_json::from_str(&mounted.text).unwrap();
        assert_eq!(result["ok"], true, "{result}");
        assert_eq!(result["charged"], 15, "{result}");
        assert!(
            result["unreadable"]
                .as_str()
                .unwrap()
                .contains("could not read view"),
            "{result}"
        );
        assert!(
            result["fence"].as_str().unwrap().contains("fence"),
            "{result}"
        );
        {
            let sent = sent.lock().unwrap();
            assert_eq!(sent.len(), before + 1, "no completion for refused reads");
            let request = sent.last().unwrap();
            assert_eq!(request.segment_codec.as_deref(), Some("rht_lm_k3v2"));
            assert_eq!(request.segment_frame.as_deref(), Some("inkling-file-v1"));
            assert_eq!(request.segments.len(), 1);
            assert_eq!(request.segments[0].path, "source.txt");
            assert_eq!(request.segments[0].content, source);
            let system = request.system.as_deref().unwrap();
            assert!(system.contains("?limit=1"));
            assert!(system.contains("<view label=\"note\">\ncompare\n</view>"));
            assert!(!system.contains("second line"));
            assert!(system.contains("<view label=\"cairn://p/prj/terminal/fixture\">"));
            assert!(system.contains("terminal view"));
        }

        use cairn_core_base::jj;
        if let Some(bin) = jj::tests::jj_bin() {
            let repo = tempfile::tempdir().unwrap();
            jj::tests::init_project(repo.path());
            let jj = jj::environment(&bin, &orch.config_dir);
            let store = jj::project_store_dir(&orch.config_dir, repo.path());
            jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
            let workspace = orch.config_dir.join("branch-fixture");
            jj::add_workspace(&jj, &store, &workspace, "agent/mount", "main", None).unwrap();
            let branch_source = "branch version\r\nsecond line\r\n";
            std::fs::write(workspace.join("source.txt"), branch_source).unwrap();
            jj::seal(&jj, &workspace, "source view", None).unwrap();
            let commit = jj::head_commit(&jj, &workspace).unwrap();
            orch.db
                .local
                .execute(
                    "UPDATE projects SET repo_path = ?1, default_branch = 'main' WHERE id = 'p'",
                    (repo.path().to_str().unwrap(),),
                )
                .await
                .unwrap();

            let target = json!(format!("file:source.txt?branch={commit}"));
            let branch = cell(
                &orch,
                "read_batch",
                crate::js_cell::Profile::ReadOnly,
                &format!(
                    r#"
                    const result = await cairn.ask("branch", {{views: [{{uri: {target}}}, {{uri: {uri}}}]}});
                    return result.ok ? "mounted" : result.error;
                "#
                ),
            )
            .await;
            assert!(!branch.js_failed, "{}", branch.text);
            assert_eq!(branch.text, "mounted");
            let sent = sent.lock().unwrap();
            let request = sent.last().unwrap();
            assert_eq!(request.segments.len(), 2);
            assert_eq!(request.segments[0].path, "source.txt");
            assert_eq!(request.segments[0].content, branch_source);
            assert_eq!(request.segments[1].path, "source.txt");
            assert_eq!(request.segments[1].content, source);
            let system = request.system.as_deref().unwrap();
            let branch_label =
                format!("<mounted-view label=\"file:source.txt?branch={commit}\" />");
            let worktree_label = format!("<mounted-view label=\"file:{}\" />", path.display());
            assert!(system.find(&branch_label).unwrap() < system.find(&worktree_label).unwrap());
        }
    }

    #[test]
    fn search_values_cannot_add_query_keys() {
        let target = js_search_target("r&limit=0 + x", None).unwrap();
        let parsed = cairn_common::query::split_target_query(&target).unwrap();
        assert_eq!(parsed.params.len(), 1);
        assert_eq!(parsed.params[0].key, "q");
        assert_eq!(parsed.params[0].value, "r&limit=0 + x");
    }
}
