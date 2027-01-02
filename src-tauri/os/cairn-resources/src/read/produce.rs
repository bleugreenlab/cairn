use cairn_common::query::{split_target_query, QueryParam};
use cairn_common::read::{BodyFormat, NaturalUnit};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::affordance::{
    affordance_from_spec, affordance_spec_for_kind,
};
use cairn_core_base::resource_support::paging;
use cairn_core_base::resource_support::paging::{grep_offset_is_line_window, ReadLimits};
use cairn_core_base::resource_support::query::find_query_value;
use cairn_core_base::resource_support::values::RenderedResource;
use cairn_platform::stack::off_frame;
use cairn_uri::{parse_uri, CairnResource};

use super::attachments::{
    authorized_attachment_db, inline_image, render_attachment_body, rendered_image,
    stored_image_resource,
};
use super::body::render_resource_body;
use super::databases::{
    produce_db_rows_resource, produce_db_sql_resource, produce_dev_collection_resource,
    produce_dev_db_sql_resource, produce_dev_pid_resource, produce_thread_db_resource,
    produce_thread_db_schema_resource,
};
use super::records::{produce_record_page, resolve_record_tail};
use super::sql_read::wants_json;
use super::target::{produce_mcp_resource, resolve_read_target, ReadTarget};
use super::transcript::{
    grep_chat_transcript, read_permission_card, rendered_chat_total_turns, rendered_chat_turn_count,
};
use super::window::{
    apply_line_char_offset, grep_family_keys, is_symbol_resource, materialized_grep_params,
    strip_params, window_captured_text, with_migrated_annotation, GREP_RECORD_RENDER_LIMIT,
    MIGRATED_ANNOTATION_LINES,
};
use crate::common::reject_query_params;
use crate::project::produce_project_issues;

pub async fn produce_cairn_resource(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    uri: &str,
) -> RenderedResource {
    if matches!(parse_uri(uri), Some(CairnResource::Mcp { .. })) {
        return produce_mcp_resource(orch, request, uri).await;
    }

    let mut split = match split_target_query(uri) {
        Ok(split) => split,
        Err(error) => {
            return RenderedResource::failed(
                format!("Invalid resource URI: {} ({})", uri, error),
                None,
            )
        }
    };

    let ReadTarget {
        identity,
        migrated_annotation,
        resource,
    } = match resolve_read_target(orch, request, &split.identity).await {
        Ok(target) => target,
        Err(error) => return RenderedResource::failed(error, None),
    };

    if let Err(error) = crate::browsers::refuse_relay_only(orch, request, &resource).await {
        return RenderedResource::failed(error, None);
    }

    if matches!(
        resource,
        CairnResource::NodeChatEvent { .. } | CairnResource::TaskChatEvent { .. }
    ) && find_query_value(&split.params, "call").is_some()
    {
        return RenderedResource::failed(
            format!("The `call` selector is for write with mode=apply. To read the transcript event, use {identity}."),
            None,
        );
    }

    if let CairnResource::TaskArtifact {
        project,
        number,
        exec_seq,
        node_id,
        task_name,
        ..
    } = &resource
    {
        if find_query_value(&split.params, "wait").is_some() {
            let routed = match resource.project_key() {
                Some(key) => orch.db.for_project(key).await,
                None => orch.db.local.clone(),
            };
            let body = crate::node::wait_for_task_artifact(
                orch, &routed, project, *number, *exec_seq, node_id, task_name,
            )
            .await;
            return match body {
                Ok(body) => RenderedResource::line(BodyFormat::Markdown, body, None, None, None),
                Err(error) => RenderedResource::failed(error, None),
            };
        }
    }
    if let Some(question) = resource.as_question() {
        if find_query_value(&split.params, "wait").is_some() {
            let routed = orch.db.for_project(question.project).await;
            let body = crate::node::wait_for_question(
                orch,
                &routed,
                question.project,
                question.number,
                question.exec_seq,
                &question.node_id,
                question.task_name,
                question.segment,
                request.run_id.as_deref(),
            )
            .await;
            return match body {
                Ok(body) => RenderedResource::line(BodyFormat::Markdown, body, None, None, None),
                Err(error) => RenderedResource::failed(error, None),
            };
        }
    }

    let raw_artifact = matches!(
        resource,
        CairnResource::NodeArtifact { .. }
            | CairnResource::TaskArtifact { .. }
            | CairnResource::NodePage { .. }
            | CairnResource::ThreadService { .. }
            | CairnResource::ProjectCheckRequest { .. }
            | CairnResource::ProjectRequest { .. }
            | CairnResource::Request { .. }
    ) && find_query_value(&split.params, "format") == Some("json");
    let mut affordance = if raw_artifact {
        None
    } else {
        let thread_session_artifact = matches!(
            &resource,
            CairnResource::NodeArtifact { number, exec_seq, node_id, .. }
                if matches!(
                    cairn_uri::NodeAddress::new(*number, *exec_seq, node_id),
                    cairn_uri::NodeAddress::Thread { .. }
                )
        );
        let schema_spec = match &resource {
            _ if thread_session_artifact => None,
            CairnResource::NodeArtifact {
                project,
                number,
                exec_seq,
                node_id,
                name,
            } => {
                crate::node::artifact_affordance_spec(
                    orch,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    None,
                    name.as_deref(),
                    &resource,
                )
                .await
            }
            CairnResource::TaskArtifact {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                name,
            } => {
                crate::node::artifact_affordance_spec(
                    orch,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    Some(task_name),
                    name.as_deref(),
                    &resource,
                )
                .await
            }
            _ => None,
        };
        let mut spec =
            schema_spec.or_else(|| affordance_spec_for_kind(resource.kind(), Some(&resource)));
        if thread_session_artifact {
            if let Some(spec) = spec.as_mut() {
                spec.actions.clear();
            }
        }
        if matches!(
            &resource,
            CairnResource::NodeChecks { number, exec_seq, node_id, .. }
                if matches!(
                    cairn_uri::NodeAddress::new(*number, *exec_seq, node_id),
                    cairn_uri::NodeAddress::Thread { .. }
                )
        ) {
            if let Some(spec) = spec.as_mut() {
                for action in &mut spec.actions {
                    require_thread_check_revision(action);
                }
            }
        }
        if let (Some(spec), CairnResource::ProjectTenet { project, key }) =
            (spec.as_mut(), &resource)
        {
            spec.facts.proposing_thread = tenet_proposing_thread(orch, project, key).await;
        }
        spec.map(|spec| affordance_from_spec(spec, &identity))
    };

    match resolve_record_tail(orch, request, &resource, &split.params).await {
        Ok(Some(params)) => split.params = params,
        Ok(None) => {}
        Err(refusal) => return RenderedResource::failed(refusal, affordance),
    }

    let mut search_page = None;
    let materialized_body = match &resource {
        CairnResource::SearchWeb
        | CairnResource::ProjectSearch { .. }
        | CairnResource::WorkspaceSearch
        | CairnResource::JobSearch { .. } => {
            let mut view_keys: Vec<&str> = grep_family_keys()
                .into_iter()
                .filter(|key| !matches!(*key, "offset" | "limit"))
                .collect();
            view_keys.push("char_offset");
            let params = strip_params(&split.params, &view_keys);
            match off_frame(|| cairn_search::resource::page(orch, request, &resource, &params))
                .await
            {
                Ok(page) => {
                    let body = page.body.clone();
                    search_page = Some(page);
                    Some(Ok(body))
                }
                Err(error) => Some(Err(error)),
            }
        }
        CairnResource::StoredSearch { .. }
        | CairnResource::Searches
        | CairnResource::NodeSearches { .. } => {
            let mut view_keys: Vec<&str> = grep_family_keys()
                .into_iter()
                .filter(|key| !matches!(*key, "offset" | "limit"))
                .collect();
            view_keys.push("char_offset");
            let params = strip_params(&split.params, &view_keys);
            match cairn_search::stored::page(orch, request, &resource, &params).await {
                Ok(page) => {
                    let body = page.body.clone();
                    search_page = Some(page);
                    Some(Ok(body))
                }
                Err(error) => Some(Err(error)),
            }
        }
        CairnResource::NodePermission { .. } | CairnResource::TaskPermission { .. } => {
            let mut params = strip_params(&split.params, &grep_family_keys());
            params.retain(|param| param.key != "char_offset");
            let card = off_frame(|| read_permission_card(orch, &resource, &params)).await;
            Some(card.map(|card| {
                if card.operator_only && request.run_id.is_some() {
                    if let Some(mut spec) = affordance.as_mut().and_then(|a| a.spec.take()) {
                        for action in &mut spec.actions {
                            action.label = "deny permission".into();
                            for mut key in std::mem::take(&mut action.optional) {
                                match key.key.as_str() {
                                    "decision" => {
                                        key.note = "deny".into();
                                        action.required.push(key);
                                    }
                                    "message" => action.optional.push(key),
                                    _ => {}
                                }
                            }
                        }
                        affordance = Some(affordance_from_spec(spec, &identity));
                    }
                }
                card.body
            }))
        }
        CairnResource::Reporters => Some(Ok(crate::reporters::collection())),
        CairnResource::Reporter { name } => Some(crate::reporters::member(name)),
        _ => None,
    };
    let materialized_body = match materialized_body {
        Some(Ok(body)) => Some(body),
        Some(Err(error)) => return RenderedResource::failed(error, affordance),
        None => None,
    };

    let mut view_note = None;
    let materialized_body = match &resource {
        CairnResource::NodeScratch { .. } | CairnResource::ThreadScratch { .. } => {
            match off_frame(|| crate::scratch::read(orch, request, &resource)).await {
                Ok(crate::scratch::Body::Text(text)) => Some(text),
                Ok(crate::scratch::Body::File(file)) => {
                    view_note = file.note;
                    Some(file.text)
                }
                Ok(crate::scratch::Body::Image { bytes, media_type }) => {
                    if let Some(error) = reject_query_params("scratch image", &split.params) {
                        return RenderedResource::failed(error, affordance);
                    }
                    return rendered_image(inline_image(bytes, media_type), affordance);
                }
                Err(error) => return RenderedResource::failed(error, affordance),
            }
        }
        CairnResource::ThreadBucket {
            project,
            home,
            bucket,
            path,
        } => {
            let mut view_keys = grep_family_keys();
            view_keys.push("char_offset");
            let (view_params, params): (Vec<_>, Vec<_>) = split
                .params
                .iter()
                .cloned()
                .partition(|param| view_keys.contains(&param.key.as_str()));
            match off_frame(|| {
                crate::buckets::read_thread_bucket(
                    orch, request, project, home, bucket, path, &params,
                )
            })
            .await
            {
                Ok(crate::scratch::Body::Text(text)) => Some(text),
                Ok(crate::scratch::Body::File(file)) => {
                    view_note = file.note;
                    Some(file.text)
                }
                Ok(crate::scratch::Body::Image { bytes, media_type }) => {
                    if let Some(error) = reject_query_params("bucket image", &view_params) {
                        return RenderedResource::failed(error, affordance);
                    }
                    return rendered_image(inline_image(bytes, media_type), affordance);
                }
                Err(error) => return RenderedResource::failed(error, affordance),
            }
        }
        _ => materialized_body,
    };

    if let CairnResource::ProjectImage { project, reference } = &resource {
        let (regions, others): (Vec<_>, Vec<_>) = split
            .params
            .iter()
            .cloned()
            .partition(|param| param.key == "region");
        if let Some(error) = reject_query_params("project image", &others) {
            return RenderedResource::failed(error, affordance);
        }
        let region = match regions
            .last()
            .map(|param| param.value.parse::<cairn_image_shape::Region>())
            .transpose()
        {
            Ok(region) => region,
            Err(error) => return RenderedResource::failed(error, affordance),
        };
        let (db, project_id) = match authorized_attachment_db(orch, request, project).await {
            Ok(resolved) => resolved,
            Err(error) => return RenderedResource::failed(error, affordance),
        };
        return match cairn_core_base::attachments::fetch_image(&db, &project_id, project, reference)
            .await
        {
            Ok(mut fetched) => {
                if let Some(region) = region {
                    let whole = std::mem::take(&mut fetched.bytes);
                    let cut = cairn_mcp::image_delivery::off_thread(move || {
                        cairn_image_shape::crop(&whole, region).map_err(|error| error.to_string())
                    })
                    .await
                    .and_then(|cut| cut);
                    match cut {
                        Ok(cut) => {
                            fetched.bytes = cut;
                            fetched.media_type = "image/png".to_string();
                        }
                        Err(error) => {
                            return RenderedResource::failed(
                                format!("No part of this image could be read: {error}"),
                                affordance,
                            )
                        }
                    }
                }
                stored_image_resource(fetched, project, reference, affordance)
            }
            Err(error) => RenderedResource::failed(error.to_string(), affordance),
        };
    }

    let materialized_body = if let CairnResource::ProjectAttachment { project, reference } =
        &resource
    {
        let (db, project_id) = match authorized_attachment_db(orch, request, project).await {
            Ok(resolved) => resolved,
            Err(error) => return RenderedResource::failed(error, affordance),
        };
        match cairn_core_base::attachments::peek_media_type(&db, &project_id, project, reference)
            .await
        {
            Err(error) => return RenderedResource::failed(error.to_string(), affordance),
            Ok(Some(media_type)) if media_type.starts_with("image/") => {
                return match cairn_core_base::attachments::fetch_attachment(
                    &db,
                    &project_id,
                    project,
                    reference,
                )
                .await
                {
                    Ok(fetched) => stored_image_resource(fetched, project, reference, affordance),
                    Err(error) => RenderedResource::failed(error.to_string(), affordance),
                };
            }
            Ok(None) => {
                match cairn_core_base::attachments::fetch_attachment(
                    &db,
                    &project_id,
                    project,
                    reference,
                )
                .await
                {
                    Ok(fetched) if fetched.media_type.starts_with("image/") => {
                        return stored_image_resource(fetched, project, reference, affordance);
                    }
                    Ok(_) => {}
                    Err(error) => return RenderedResource::failed(error.to_string(), affordance),
                }
            }
            Ok(Some(_)) => {}
        }
        let entry = find_query_value(&split.params, "entry");
        match off_frame(|| render_attachment_body(&db, project, reference, entry)).await {
            Ok(body) => {
                view_note = body.note;
                Some(body.text)
            }
            Err(error) => return RenderedResource::failed(error, affordance),
        }
    } else {
        materialized_body
    };

    if let CairnResource::ExecutionOutput { owner } = &resource {
        let mut view_keys = grep_family_keys();
        view_keys.push("char_offset");
        let params = &split.params;
        return off_frame(|| {
            crate::execution_output::produce(
                orch,
                request,
                owner,
                params,
                &view_keys,
                affordance,
                |body| window_captured_text(request, params, body),
            )
        })
        .await;
    }

    let view_offset = find_query_value(&split.params, "offset").and_then(|v| v.parse::<i64>().ok());
    let view_limit = find_query_value(&split.params, "limit").and_then(|v| v.parse::<usize>().ok());
    let view_char_offset =
        find_query_value(&split.params, "char_offset").and_then(|v| v.parse::<usize>().ok());

    let allow_glob = matches!(
        resource,
        CairnResource::Changed { .. }
            | CairnResource::NodeDiff { .. }
            | CairnResource::ProjectVcsDiff { .. }
    );
    let renderer_pages = !grep_offset_is_line_window(resource.kind());
    match cairn_mcp::handlers::search::body_grep_payload_with(
        &split.params,
        allow_glob,
        renderer_pages,
    ) {
        Err(error) => return RenderedResource::failed(error, affordance),
        Ok(Some(payload)) => {
            let payload = payload.for_reader(request);
            let record_collection = matches!(
                resource,
                CairnResource::ProjectIssues { .. }
                    | CairnResource::ProjectMessages { .. }
                    | CairnResource::IssueMessages { .. }
                    | CairnResource::NodeMessages { .. }
                    | CairnResource::TaskMessages { .. }
            );
            let caller_pages = renderer_pages
                && (find_query_value(&split.params, "offset").is_some()
                    || find_query_value(&split.params, "limit").is_some());
            let mut body_params =
                materialized_grep_params(&resource, &split.params, renderer_pages);
            if record_collection
                && !caller_pages
                && ReadLimits::for_request(request) == ReadLimits::Paged
            {
                body_params.push(QueryParam {
                    key: "limit".to_string(),
                    value: GREP_RECORD_RENDER_LIMIT.to_string(),
                });
            }
            if let Some(found) = off_frame(|| {
                crate::logs::grep_logs(orch, request, &resource, &split.params, &payload)
            })
            .await
            {
                return match found {
                    Ok(window) => RenderedResource::grep(window, affordance),
                    Err(error) => RenderedResource::failed(error, affordance),
                };
            }
            if let Some(found) =
                off_frame(|| grep_chat_transcript(orch, &resource, &body_params, &payload)).await
            {
                return match found {
                    Ok(window) => RenderedResource::grep(window, affordance),
                    Err(error) => RenderedResource::failed(error, affordance),
                };
            }
            let rendered_body = if let CairnResource::ProjectIssues { project } = &resource {
                let issues_db = orch.db.for_project(project).await;
                let issues_db = &*issues_db;
                let limits = if caller_pages {
                    ReadLimits::for_request(request)
                } else {
                    ReadLimits::Whole
                };
                match produce_project_issues(issues_db, project, &body_params, limits).await {
                    Ok(page) => page.body,
                    Err(error) => return RenderedResource::failed(error, affordance),
                }
            } else if let Some(results) = &materialized_body {
                results.clone()
            } else {
                match off_frame(|| render_resource_body(orch, request, &resource, body_params))
                    .await
                {
                    Ok(body) => body,
                    Err(error) => return RenderedResource::failed(error, affordance),
                }
            };
            let mut window =
                match cairn_mcp::handlers::search::grep_materialized_body(&rendered_body, &payload)
                {
                    Ok(result) => result,
                    Err(error) => return RenderedResource::failed(error, affordance),
                };
            if window.total_units == 0 && matches!(resource, CairnResource::Models) {
                window.body.push('\n');
                window
                    .body
                    .push_str(&crate::models::index_grep_miss(&payload.pattern));
            }
            let mut rendered = RenderedResource::grep(window, affordance);
            rendered.notes.extend(view_note);
            return rendered;
        }
        Ok(None) => {}
    }

    if matches!(resource, CairnResource::Db) {
        return produce_db_sql_resource(orch, request, &split.params, affordance).await;
    }

    if let CairnResource::ThreadDb { project, home } = &resource {
        return produce_thread_db_resource(orch, request, project, home, &split.params, affordance)
            .await;
    }

    if let CairnResource::ThreadDbSchema { project, home } = &resource {
        return produce_thread_db_schema_resource(orch, project, home, affordance).await;
    }

    match &resource {
        CairnResource::ThreadDbTable { table, .. } | CairnResource::DbTable { table } => {
            return produce_db_rows_resource(
                orch,
                request,
                &resource,
                (table, None),
                &split.params,
                affordance,
                ReadLimits::for_request(request),
            )
            .await;
        }
        CairnResource::ThreadDbRow { table, pk, .. } | CairnResource::DbRow { table, pk } => {
            return produce_db_rows_resource(
                orch,
                request,
                &resource,
                (table, Some(pk)),
                &split.params,
                affordance,
                ReadLimits::for_request(request),
            )
            .await;
        }
        _ => {}
    }

    if matches!(resource, CairnResource::DevDb) {
        return produce_dev_db_sql_resource(
            &split.params,
            affordance,
            ReadLimits::for_request(request),
        )
        .await;
    }

    if matches!(resource, CairnResource::Dev) {
        return produce_dev_collection_resource(affordance).await;
    }

    if matches!(resource, CairnResource::DevPid) {
        return produce_dev_pid_resource(&split.params, affordance).await;
    }

    if matches!(
        resource,
        CairnResource::NodeBrowser { .. }
            | CairnResource::TaskBrowser { .. }
            | CairnResource::ProjectBrowser { .. }
    ) {
        match crate::browsers::parse_browser_read_mode(&split.params) {
            Ok(crate::browsers::BrowserReadMode::Screenshot) => {
                let (header, image) =
                    match crate::browsers::render_browser_screenshot(orch, &resource).await {
                        Ok(screenshot) => screenshot,
                        Err(error) => return RenderedResource::failed(error, affordance),
                    };
                let mut rendered =
                    RenderedResource::line(BodyFormat::Image, header, affordance, None, None);
                if let Some(image) = image {
                    rendered.images.push(image);
                }
                return rendered;
            }
            Ok(_) => {}
            Err(error) => return RenderedResource::failed(error, affordance),
        }
    }

    if let CairnResource::ProjectIssues { project } = &resource {
        let issues_db = orch.db.for_project(project).await;
        let issues_db = &*issues_db;
        return match produce_project_issues(
            issues_db,
            project,
            &split.params,
            ReadLimits::for_request(request),
        )
        .await
        {
            Ok(page) => RenderedResource {
                body_format: BodyFormat::Markdown,
                content: page.body,
                natural_unit: NaturalUnit::Record,
                unit_noun: Some("issues"),
                total_units: Some(page.total),
                shown_units: Some(page.shown),
                offset: Some(page.offset as i64),
                limit: view_limit,
                match_count: None,
                grep_shown: None,
                record_prelude_lines: None,
                more_records: false,
                unit_ends: None,
                affordance,
                images: Vec::new(),
                failed: false,
                adjustments: Vec::new(),
                continue_at: None,
                elapsed: None,
                notes: Vec::new(),
            },
            Err(error) => RenderedResource::failed(error, affordance),
        };
    }

    let is_chat_digest = matches!(
        resource,
        CairnResource::NodeChat { .. } | CairnResource::TaskChat { .. }
    );
    if is_chat_digest {
        let content = match off_frame(|| {
            render_resource_body(orch, request, &resource, split.params.clone())
        })
        .await
        {
            Ok(content) => content,
            Err(error) => return RenderedResource::failed(error, affordance),
        };
        let shown_turns = rendered_chat_turn_count(&content);
        let total_turns = rendered_chat_total_turns(&content).unwrap_or(shown_turns);
        let resolved_offset = match view_offset.unwrap_or(0) {
            raw if raw < 0 => paging::tail_start(raw.unsigned_abs(), total_turns),
            raw => (raw as usize).min(total_turns),
        };
        return RenderedResource::turns(
            BodyFormat::Markdown,
            content,
            shown_turns,
            resolved_offset,
            view_limit,
            total_turns,
            affordance,
        );
    }

    let renderer_owns_params = is_symbol_resource(&resource)
        || matches!(
            resource,
            CairnResource::Changed { .. }
                | CairnResource::NodeProgress { .. }
                | CairnResource::ProjectMetrics { .. }
                | CairnResource::ThreadMetrics { .. }
                | CairnResource::ProjectMetric { .. }
                | CairnResource::ProjectRoadmaps { .. }
                | CairnResource::ProjectImpact { .. }
                | CairnResource::NodeImpact { .. }
                | CairnResource::NodeRelevant { .. }
        );

    let is_browser_resource = matches!(
        resource,
        CairnResource::NodeBrowser { .. }
            | CairnResource::TaskBrowser { .. }
            | CairnResource::ProjectBrowser { .. }
    );

    if let Some(page) = search_page {
        return RenderedResource::record(BodyFormat::Markdown, page, affordance);
    }
    if renderer_pages {
        let body_params = strip_params(&split.params, &["char_offset"]);
        if let Some(page) =
            off_frame(|| produce_record_page(orch, request, &resource, &body_params)).await
        {
            return match page {
                Ok(mut page) => {
                    if let Some(canonical) = migrated_annotation {
                        page.body = with_migrated_annotation(&canonical, &page.body);
                        page.prelude_lines = page
                            .prelude_lines
                            .map(|lines| lines + MIGRATED_ANNOTATION_LINES);
                    }
                    RenderedResource::record(
                        if wants_json(&body_params) {
                            BodyFormat::Text
                        } else if matches!(resource, CairnResource::ProjectVcsLog { .. }) {
                            BodyFormat::Log
                        } else {
                            BodyFormat::Markdown
                        },
                        page,
                        affordance,
                    )
                }
                Err(error) => RenderedResource::failed(error, affordance),
            };
        }
    }

    let body_params = if renderer_owns_params || is_browser_resource {
        strip_params(&split.params, &["offset", "char_offset"])
    } else {
        strip_params(&split.params, &["offset", "limit", "char_offset"])
    };
    let body_format = if wants_json(&body_params) {
        BodyFormat::Text
    } else if matches!(resource, CairnResource::ProjectVcsDiff { .. }) {
        BodyFormat::Diff
    } else {
        BodyFormat::Markdown
    };
    let mut content = match materialized_body {
        Some(results) => results,
        None => {
            match off_frame(|| render_resource_body(orch, request, &resource, body_params)).await {
                Ok(body) => body,
                Err(error) => return RenderedResource::failed(error, affordance),
            }
        }
    };
    if let Some(canonical) = migrated_annotation {
        content = with_migrated_annotation(&canonical, &content);
    }
    if let Some(char_offset) = view_char_offset {
        let line_offset = match view_offset.unwrap_or(0) {
            raw if raw < 0 => paging::tail_start(raw.unsigned_abs(), content.lines().count()),
            raw => raw as usize,
        };
        content = apply_line_char_offset(&content, line_offset, char_offset);
    }
    let mut rendered = RenderedResource::line(
        body_format,
        content,
        affordance,
        view_offset,
        if renderer_owns_params {
            None
        } else {
            view_limit
        },
    );
    rendered.notes.extend(view_note);
    rendered
}

async fn tenet_proposing_thread(orch: &Orchestrator, project: &str, key: &str) -> Option<String> {
    let db = orch.db.for_project(project).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&db, project)
        .await
        .ok()?;
    cairn_tenets::proposing_thread_id(&db, &project_id, key)
        .await
        .ok()
        .flatten()
}

fn require_thread_check_revision(action: &mut cairn_common::read::ActionSpec) {
    let Some(index) = action.optional.iter().position(|key| key.key == "revision") else {
        return;
    };
    let mut revision = action.optional.remove(index);
    revision.note =
        "a branch name (`main`), commit id or node URI; a thread has no branch of its own".into();
    action.required.push(revision);
}
