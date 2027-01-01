use super::super::build_failure;
use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::operator_requests;
use cairn_core_base::resource_support::home::{
    is_home_relative_target, resolve_home_relative_against,
};
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let with_contract =
        |mut failure: cairn_core_base::resource_support::values::ResourceMutationFailure| {
            if let Some(reference) = super::thread_full_contract_ref(resource) {
                if let Some(spec) =
                    cairn_common::contract::mutation_spec(resource.kind(), item.mode)
                {
                    let example = super::mutation_example(resource, spec);
                    failure
                        .error
                        .push_str(&format!(" Example: {example} Full contract: {reference}."));
                }
            }
            failure
        };
    let summary = match (resource, item.mode) {
        (
            CairnResource::NodeWakes {
                project,
                number,
                exec_seq,
                node_id,
            },
            ChangeMode::Append,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "wakes append requires payload"))?;
            let job_id =
                cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
                    orch.db.for_project(project).await.as_ref(),
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    None,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let created_by = if request.run_id.is_some() {
                "agent"
            } else {
                "user"
            };
            if let Some(value) = payload.get("condition") {
                let condition = parse_condition_create(index, item, value)?;
                let db = orch.db.for_project(project).await;
                let thread_id = cairn_core::internal::orchestrator::wakes::thread_home_for_job(
                    db.as_ref(),
                    &job_id,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                if dry_run {
                    format!("Would arm SQL condition: {}", condition.reason)
                } else {
                    let created = cairn_core::internal::orchestrator::wakes::conditions::create_wake_condition(
                        db.as_ref(),
                        &thread_id,
                        &condition.sql,
                        &condition.reason,
                        condition.once,
                        created_by,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    let results =
                        cairn_core::internal::orchestrator::wakes::conditions::evaluate_thread_conditions(
                            orch, &thread_id,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    let (_, outcome, fired) = results
                        .into_iter()
                        .find(|(id, _, _)| id == &created.id)
                        .ok_or_else(|| {
                            build_failure(
                                index,
                                item,
                                "condition disappeared before its initial evaluation",
                            )
                        })?;
                    match outcome {
                        cairn_core::internal::orchestrator::wakes::conditions::ConditionOutcome::Matched {
                            ..
                        } => format!(
                            "Armed condition {} — currently matched, {}",
                            created.id,
                            if fired {
                                "fired now"
                            } else {
                                "delivery pending"
                            }
                        ),
                        cairn_core::internal::orchestrator::wakes::conditions::ConditionOutcome::Empty => {
                            format!("Armed condition {} — currently empty, waiting", created.id)
                        }
                        cairn_core::internal::orchestrator::wakes::conditions::ConditionOutcome::Error(error) => {
                            format!(
                                "Armed condition {} — evaluation failed and {}: {}",
                                created.id,
                                if fired {
                                    "reported now"
                                } else {
                                    "delivery pending"
                                },
                                error
                            )
                        }
                    }
                }
            } else if let Some(value) = payload.get("schedule") {
                let obj = value.as_object().ok_or_else(|| {
                    build_failure(index, item, "payload.schedule must be an object")
                })?;
                let live = parse_live_timing(index, item, obj, None)?;
                let thread_id = cairn_core::internal::orchestrator::wakes::thread_home_for_job(
                    orch.db.for_project(project).await.as_ref(),
                    &job_id,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                if let Some(live) = live {
                    use cairn_core::internal::orchestrator::wakes;
                    if let Some(key) = obj
                        .keys()
                        .find(|key| !["starts", "contains", "in", "reason"].contains(&key.as_str()))
                    {
                        return Err(build_failure(
                            index,
                            item,
                            format!("unknown live schedule key: {key}"),
                        ));
                    }
                    let reason = schedule_reason(index, item, obj)?;
                    let clause = wakes::live::resolve_target(orch, &live.contains, project)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    let target = clause.target.canonical();
                    let timing = live.describe(&target);
                    if dry_run {
                        format!("Would schedule one reminder {timing}: {reason}")
                    } else {
                        let created = wakes::create_live_wake_schedule(
                            orch.db.for_project(project).await.as_ref(),
                            &thread_id,
                            &reason,
                            created_by,
                            &target,
                            &clause.project,
                            live.soak_secs,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                        cairn_attention::wakes::metrics::scheduler_wake().notify_one();
                        format!(
                            "Scheduled one reminder {timing}: {reason} (id {})",
                            created.id
                        )
                    }
                } else if dry_run {
                    let schedule = parse_schedule_create(index, item, value)?;
                    let first_wake =
                        chrono::Utc::now().timestamp() + (schedule.every_ms + 999) / 1_000;
                    let first_wake = cairn_core::internal::clock::stamp(first_wake)
                        .unwrap_or_else(|| first_wake.to_string());
                    format!(
                        "Would schedule wake every {}: {} — first wake {}",
                        schedule.every, schedule.reason, first_wake
                    )
                } else {
                    let schedule = parse_schedule_create(index, item, value)?;
                    let created = cairn_core::internal::orchestrator::wakes::create_wake_schedule(
                        orch.db.for_project(project).await.as_ref(),
                        &thread_id,
                        schedule.every_ms,
                        &schedule.reason,
                        created_by,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    let first_wake = cairn_core::internal::clock::stamp(created.anchor_at)
                        .unwrap_or_else(|| created.anchor_at.to_string());
                    format!(
                        "Scheduled wake every {}: {} — first wake {} (id {})",
                        schedule.every, schedule.reason, first_wake, created.id
                    )
                }
            } else if let Some(value) = payload.get("measure") {
                let parsed = parse_measure_create(index, item, value).map_err(with_contract)?;
                let db = orch.db.for_project(project).await;
                let thread_id = cairn_core::internal::orchestrator::wakes::thread_home_for_job(
                    db.as_ref(),
                    &job_id,
                )
                .await
                .map_err(|error| {
                    build_failure(
                        index,
                        item,
                        format!("A measurement belongs to a durable thread home: {error}"),
                    )
                })?;
                use cairn_attention::wakes::measures;
                use cairn_core::internal::orchestrator::wakes::{self};
                let live = match &parsed.live {
                    Some(live) => {
                        let clause = wakes::live::resolve_target(orch, &live.contains, project)
                            .await
                            .map_err(|error| build_failure(index, item, error))?;
                        Some((clause, live.soak_secs))
                    }
                    None => None,
                };
                let due = match (&parsed.live, &live) {
                    (Some(timing), Some((clause, _))) => {
                        timing.describe(&clause.target.canonical())
                    }
                    _ => String::new(),
                };
                let (spec, deferred) = resolve_measure(orch, index, item, parsed, project).await?;
                let due = if live.is_some() {
                    due
                } else {
                    format!(
                        "for {}",
                        cairn_core::internal::clock::stamp(spec.due_at)
                            .unwrap_or_else(|| spec.due_at.to_string())
                    )
                };
                let pending = deferred
                    .map(|deferred| format!(" {}", deferred.describe()))
                    .unwrap_or_default();
                if dry_run {
                    format!(
                        "Would schedule measurement {due}: {}.{pending}",
                        spec.reason
                    )
                } else {
                    let source = spec.source.clone();
                    let created = match live {
                        Some((clause, delay)) => {
                            measures::create_live_wake_measure(
                                db.as_ref(),
                                &thread_id,
                                spec,
                                created_by,
                                &clause.target.canonical(),
                                &clause.project,
                                delay,
                            )
                            .await
                        }
                        None => {
                            measures::create_wake_measure(db.as_ref(), &thread_id, spec, created_by)
                                .await
                        }
                    }
                    .map_err(|error| build_failure(index, item, error))?;
                    cairn_attention::wakes::metrics::scheduler_wake().notify_one();
                    format!(
                        "Scheduled measurement {id} {due}: {reason} — runs on {source} and wakes this thread with the result{issue}; cancel with delete {{unsubscribe:{{kind:\"measure\",ref:\"{id}\"}}}}.{pending}",
                        id = created.id,
                        reason = created.reason,
                        issue = created
                            .issue_uri
                            .as_deref()
                            .map(|issue| format!(", recording it on {issue}"))
                            .unwrap_or_default(),
                    )
                }
            } else if let Some(value) = payload.get("subscribe") {
                let input =
                    parse_wake_filter(index, item, value, "subscribe").map_err(with_contract)?;
                let filter = normalize_posts_filter(index, item, input.clone())?;
                if input.kind == "post" {
                    if let Some(CairnResource::Post { id }) =
                        input.reference.as_deref().and_then(cairn_uri::parse_uri)
                    {
                        validate_post_watch(orch, index, item, project, id).await?;
                    }
                }
                if filter.kind == "terminal" {
                    let summary = subscribe_terminal_wake(
                        orch, index, item, &job_id, &filter, created_by, dry_run, project, *number,
                        *exec_seq, node_id,
                    )
                    .await?;
                    cairn_common::adjustment::with_summary(summary, &filter.adjustments)
                } else if filter.kind == "checks" {
                    subscribe_checks_wake(
                        orch, index, item, &job_id, &filter, created_by, dry_run, project, *number,
                        *exec_seq, node_id,
                    )
                    .await?
                } else if filter.kind == "requests" {
                    let address = resolve_request_watch(orch, index, item, &filter).await?;
                    if dry_run {
                        format!("Would subscribe to request settlement: {}", address.uri)
                    } else {
                        operator_requests::subscribe_settlement(
                            orch,
                            &job_id,
                            &address.id,
                            created_by,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                        announce_subscription_change(orch);
                        format!("Subscribed to request settlement: {}", address.uri)
                    }
                } else if filter.kind == "rebuild" {
                    subscribe_rebuild_wake(
                        orch, index, item, &job_id, &filter, created_by, dry_run, project,
                    )
                    .await?
                } else if dry_run {
                    validate_wake_source(index, item, &filter)?;
                    format!(
                        "Would subscribe wake: {} {:?}",
                        filter.kind, filter.reference
                    )
                } else {
                    let sub = cairn_core::internal::orchestrator::wakes::subscribe(
                        orch.db.for_project(project).await.as_ref(),
                        &job_id,
                        &filter.kind,
                        filter.reference.as_deref(),
                        filter.fact_kinds.as_deref(),
                        created_by,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    announce_subscription_change(orch);
                    let reference = sub.source_ref.as_deref().unwrap_or("*");
                    let mut summary = format!("Subscribed wake {} {reference}", sub.source_kind);
                    // WHY: Read after registration so a concurrent resolution is
                    // visible here if it was dispatched before the subscription existed.
                    if sub.source_kind == "issue"
                        && cairn_core::internal::orchestrator::wakes::subscription_accepts_fact(
                            &sub, "resolved",
                        )
                    {
                        let status = observed_issue_status(orch, reference)
                            .await
                            .map_err(|error| build_failure(index, item, error))?;
                        if let Some(status) =
                            status.filter(cairn_core::models::IssueStatus::is_terminal)
                        {
                            summary.push_str(&format!(
                                ". The issue is already {status}; no need to wait for this resolution."
                            ));
                        }
                    }
                    summary
                }
            } else if let Some(value) = payload.get("mute") {
                if let Some((kind, wake_id)) =
                    parse_home_wake_reference(index, item, value, "mute")?
                {
                    refuse_measure_toggle(index, item, kind)?;
                    if payload.get("until").is_some() {
                        return Err(build_failure(
                            index,
                            item,
                            format!(
                                "payload.until does not apply to a {label} mute: it stays muted until patch {{unmute:{{kind:\"{label}\",ref:ID}}}}",
                                label = kind.label()
                            ),
                        ));
                    }
                    let thread_id = cairn_core::internal::orchestrator::wakes::thread_home_for_job(
                        orch.db.for_project(project).await.as_ref(),
                        &job_id,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    if dry_run {
                        format!("Would mute {} {wake_id}", kind.label())
                    } else {
                        let db = orch.db.for_project(project).await;
                        let changed = match kind {
                            HomeWakeKind::Schedule => {
                                cairn_core::internal::orchestrator::wakes::mute_wake_schedule(
                                    db.as_ref(),
                                    &thread_id,
                                    &wake_id,
                                )
                                .await
                            }
                            HomeWakeKind::Condition => {
                                cairn_core::internal::orchestrator::wakes::conditions::mute_wake_condition(
                                    db.as_ref(),
                                    &thread_id,
                                    &wake_id,
                                )
                                .await
                            }
                            HomeWakeKind::Measure => Err(MEASURE_FIRES_ONCE.to_string()),
                        }
                        .map_err(|error| build_failure(index, item, error))?;
                        format!("Muted {} wake {}(s)", usize::from(changed), kind.label())
                    }
                } else {
                    let filter = normalize_checks_filter(
                        orch,
                        index,
                        item,
                        normalize_posts_filter(
                            index,
                            item,
                            normalize_rebuild_filter(
                                orch,
                                index,
                                item,
                                &job_id,
                                parse_wake_filter(index, item, value, "mute")
                                    .map_err(with_contract)?,
                                project,
                            )
                            .await?,
                        )?,
                        project,
                        *number,
                        *exec_seq,
                        node_id,
                    )
                    .await?;
                    let until = payload
                        .get("until")
                        .map(|value| {
                            normalize_posts_filter(
                                index,
                                item,
                                parse_wake_filter(index, item, value, "until")
                                    .map_err(with_contract)?,
                            )
                        })
                        .transpose()?;
                    let until = match until {
                        Some(filter) => Some(
                            normalize_checks_filter(
                                orch, index, item, filter, project, *number, *exec_seq, node_id,
                            )
                            .await?,
                        ),
                        None => None,
                    };
                    if dry_run {
                        validate_wake_source(index, item, &filter)?;
                        if let Some(until) = &until {
                            validate_wake_source(index, item, until)?;
                        }
                        format!("Would mute wake: {} {:?}", filter.kind, filter.reference)
                    } else {
                        let sub = cairn_core::internal::orchestrator::wakes::mute(
                            orch.db.for_project(project).await.as_ref(),
                            &job_id,
                            &filter.kind,
                            filter.reference.as_deref(),
                            filter.fact_kinds.as_deref(),
                            until.as_ref().map(|until| until.kind.as_str()),
                            until.as_ref().and_then(|until| until.reference.as_deref()),
                            created_by,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                        announce_subscription_change(orch);
                        format!(
                            "Muted wake {} {}",
                            sub.source_kind,
                            sub.source_ref.unwrap_or_else(|| "*".to_string())
                        )
                    }
                }
            } else {
                return Err(build_failure(
                    index,
                    item,
                    "payload.condition, payload.schedule, payload.measure, payload.subscribe, or payload.mute is required",
                ));
            }
        }
        (
            CairnResource::NodeWakes {
                project,
                number,
                exec_seq,
                node_id,
            },
            ChangeMode::Patch,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "wakes patch requires payload"))?;
            let value = payload
                .get("unmute")
                .ok_or_else(|| build_failure(index, item, "payload.unmute is required"))?;
            let job_id =
                cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
                    orch.db.for_project(project).await.as_ref(),
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    None,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
            if let Some((kind, wake_id)) = parse_home_wake_reference(index, item, value, "unmute")?
            {
                refuse_measure_toggle(index, item, kind)?;
                let thread_id = cairn_core::internal::orchestrator::wakes::thread_home_for_job(
                    orch.db.for_project(project).await.as_ref(),
                    &job_id,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                if dry_run {
                    format!("Would unmute {} {wake_id}", kind.label())
                } else {
                    let db = orch.db.for_project(project).await;
                    let changed = match kind {
                        HomeWakeKind::Schedule => {
                            cairn_core::internal::orchestrator::wakes::unmute_wake_schedule(
                                db.as_ref(),
                                &thread_id,
                                &wake_id,
                            )
                            .await
                        }
                        HomeWakeKind::Condition => {
                            cairn_core::internal::orchestrator::wakes::conditions::unmute_wake_condition(
                                db.as_ref(),
                                &thread_id,
                                &wake_id,
                            )
                            .await
                        }
                        HomeWakeKind::Measure => Err(MEASURE_FIRES_ONCE.to_string()),
                    }
                    .map_err(|error| build_failure(index, item, error))?;
                    if matches!(kind, HomeWakeKind::Condition) && changed {
                        cairn_core::internal::orchestrator::wakes::conditions::evaluate_thread_conditions(
                            orch, &thread_id,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    }
                    format!("Unmuted {} wake {}(s)", usize::from(changed), kind.label())
                }
            } else {
                let filter = normalize_checks_filter(
                    orch,
                    index,
                    item,
                    normalize_posts_filter(
                        index,
                        item,
                        normalize_rebuild_filter(
                            orch,
                            index,
                            item,
                            &job_id,
                            parse_wake_filter(index, item, value, "unmute")
                                .map_err(with_contract)?,
                            project,
                        )
                        .await?,
                    )?,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                )
                .await?;
                if dry_run {
                    validate_wake_source(index, item, &filter)?;
                    format!("Would unmute wake: {} {:?}", filter.kind, filter.reference)
                } else {
                    let count = cairn_core::internal::orchestrator::wakes::unmute_matching(
                        orch.db.for_project(project).await.as_ref(),
                        &job_id,
                        &filter.kind,
                        filter.reference.as_deref(),
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    announce_subscription_change(orch);
                    format!("Unmuted {count} wake subscription(s)")
                }
            }
        }
        (
            CairnResource::NodeWakes {
                project,
                number,
                exec_seq,
                node_id,
            },
            ChangeMode::Delete,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "wakes delete requires payload"))?;
            let value = payload
                .get("unsubscribe")
                .ok_or_else(|| build_failure(index, item, "payload.unsubscribe is required"))?;
            let created_by = if request.run_id.is_some() {
                "agent"
            } else {
                "user"
            };
            let job_id =
                cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
                    orch.db.for_project(project).await.as_ref(),
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                    None,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
            if let Some((kind, wake_id)) =
                parse_home_wake_reference(index, item, value, "unsubscribe")?
            {
                let thread_id = cairn_core::internal::orchestrator::wakes::thread_home_for_job(
                    orch.db.for_project(project).await.as_ref(),
                    &job_id,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                if dry_run {
                    format!("Would remove {} {wake_id}", kind.label())
                } else {
                    let db = orch.db.for_project(project).await;
                    let changed = match kind {
                        HomeWakeKind::Schedule => {
                            cairn_core::internal::orchestrator::wakes::delete_wake_schedule(
                                db.as_ref(),
                                &thread_id,
                                &wake_id,
                            )
                            .await
                        }
                        HomeWakeKind::Condition => {
                            cairn_core::internal::orchestrator::wakes::conditions::delete_wake_condition(
                                db.as_ref(),
                                &thread_id,
                                &wake_id,
                            )
                            .await
                        }
                        HomeWakeKind::Measure => {
                            cairn_attention::wakes::measures::delete_wake_measure(
                                db.as_ref(),
                                &thread_id,
                                &wake_id,
                            )
                            .await
                        }
                    }
                    .map_err(|error| build_failure(index, item, error))?;
                    format!("Removed {} wake {}(s)", usize::from(changed), kind.label())
                }
            } else {
                let mut filter = normalize_checks_filter(
                    orch,
                    index,
                    item,
                    normalize_posts_filter(
                        index,
                        item,
                        normalize_rebuild_filter(
                            orch,
                            index,
                            item,
                            &job_id,
                            parse_wake_filter(index, item, value, "unsubscribe")
                                .map_err(with_contract)?,
                            project,
                        )
                        .await?,
                    )?,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                )
                .await?;
                if filter.kind == "requests" {
                    let address = resolve_request_watch(orch, index, item, &filter).await?;
                    if dry_run {
                        return Ok(Some(format!(
                            "Would unsubscribe from request settlement: {}",
                            address.uri
                        )));
                    }
                    let count =
                        operator_requests::unsubscribe_settlement(orch, &job_id, &address.uri)
                            .await
                            .map_err(|error| build_failure(index, item, error))?;
                    announce_subscription_change(orch);
                    return Ok(Some(format!("Unsubscribed {count} wake subscription(s)")));
                }
                let db = orch.db.for_project(project).await;
                if filter.kind == "terminal" {
                    use cairn_core::internal::execution::terminal_refs::{
                        resolve_terminal_ref, TerminalCaller, TERMINAL_REF_FORMS,
                    };
                    let reference = filter.reference.as_deref().ok_or_else(|| {
                        build_failure(
                            index,
                            item,
                            format!("terminal unsubscribe requires ref: {TERMINAL_REF_FORMS}"),
                        )
                    })?;
                    let home = cairn_uri::build_node_uri(project, *number, *exec_seq, node_id);
                    let caller = TerminalCaller {
                        job_id: &job_id,
                        home: &home,
                        project_key: project,
                    };
                    let target = resolve_terminal_ref(db.as_ref(), &caller, reference)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    filter.reference = Some(target.uri);
                    filter.kind = "process".to_string();
                } else if filter.kind == "process" {
                    if let Some(reference) = filter
                        .reference
                        .as_mut()
                        .filter(|r| is_home_relative_target(r))
                    {
                        let home = cairn_uri::build_node_uri(project, *number, *exec_seq, node_id);
                        *reference =
                            resolve_home_relative_against(&home, reference).ok_or_else(|| {
                                build_failure(index, item, "invalid home-relative process ref")
                            })?;
                    }
                }
                if let Some(phrase) = filter.phrase.as_deref() {
                    let phrase = phrase.trim();
                    let reference = filter.reference.as_deref()
                        .filter(|_| filter.kind == "process" && !phrase.is_empty())
                        .ok_or_else(|| build_failure(index, item, "unsubscribe phrase requires a terminal or process ref and a non-empty phrase"))?;
                    if dry_run {
                        return Ok(Some(format!(
                            "Would unsubscribe output phrase {phrase:?} on {reference}"
                        )));
                    }
                    let count =
                        cairn_core::internal::orchestrator::wakes::delete_terminal_output_watchers(
                            db.as_ref(),
                            &job_id,
                            reference,
                            Some(phrase),
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    announce_subscription_change(orch);
                    return Ok(Some(format!("Unsubscribed {count} wake subscription(s)")));
                }
                if dry_run {
                    validate_wake_source(index, item, &filter)?;
                    format!(
                        "Would unsubscribe wake: {} {:?}",
                        filter.kind, filter.reference
                    )
                } else {
                    let count = cairn_core::internal::orchestrator::wakes::unsubscribe_matching(
                        orch.db.for_project(project).await.as_ref(),
                        &job_id,
                        &filter.kind,
                        filter.reference.as_deref(),
                        created_by,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    announce_subscription_change(orch);
                    format!("Unsubscribed {count} wake subscription(s)")
                }
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}

#[cfg(test)]
pub(super) fn parse_schedule_reference(
    index: usize,
    item: &ChangeItem,
    value: &serde_json::Value,
    field: &str,
) -> ResourceMutationResult<Option<String>> {
    Ok(parse_home_wake_reference(index, item, value, field)?
        .and_then(|(kind, id)| matches!(kind, HomeWakeKind::Schedule).then_some(id)))
}

struct RequestWatchAddress {
    id: String,
    uri: String,
}

async fn resolve_request_watch(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    filter: &WakeFilterPayload,
) -> ResourceMutationResult<RequestWatchAddress> {
    let Some(CairnResource::Request { id }) = filter
        .reference
        .as_deref()
        .filter(|reference| !reference.contains(['?', '#']))
        .and_then(cairn_uri::parse_uri)
    else {
        return Err(build_failure(
            index,
            item,
            "a request watch requires ref: cairn://requests/N without filters",
        ));
    };
    let resolved = operator_requests::resolve_address(orch, &id)
        .await
        .map_err(|error| build_failure(index, item, error))?
        .ok_or_else(|| {
            build_failure(
                index,
                item,
                format!("Operator request '{id}' does not exist"),
            )
        })?;
    let uri = CairnResource::Request {
        id: resolved.number.to_string(),
    }
    .to_uri();
    Ok(RequestWatchAddress {
        id: resolved.id,
        uri,
    })
}

async fn observed_issue_status(
    orch: &Orchestrator,
    reference: &str,
) -> Result<Option<cairn_core::models::IssueStatus>, String> {
    let Some(CairnResource::Issue { project, number }) = cairn_uri::parse_uri(reference) else {
        return Ok(None);
    };
    let uri = cairn_uri::build_issue_uri(&project, number);
    orch.db
        .for_project(&project)
        .await
        .read(move |conn| {
            let uri = uri.clone();
            Box::pin(async move {
                Ok(cairn_db::relations::resolve_issue_uri(conn, &uri)
                    .await?
                    .map(|issue| issue.status))
            })
        })
        .await
        .map_err(|error| error.to_string())
}

fn validate_wake_source(
    index: usize,
    item: &ChangeItem,
    filter: &WakeFilterPayload,
) -> ResourceMutationResult<()> {
    cairn_core::internal::orchestrator::wakes::WakeSource::from_parts(
        &filter.kind,
        filter.reference.as_deref(),
    )
    .map(drop)
    .map_err(|error| build_failure(index, item, error))
}

#[allow(clippy::too_many_arguments)]
async fn normalize_checks_filter(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    mut filter: WakeFilterPayload,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
) -> ResourceMutationResult<WakeFilterPayload> {
    if filter.kind != "checks" {
        return Ok(filter);
    }
    if let Some(suite) = filter.suite.as_deref() {
        return Err(build_failure(
            index,
            item,
            format!(
                "a checks wake watches a whole node or one check request and has no per-suite form, so it does not accept suite. \
                 For one suite of another node, wait inline: run({{commands:[{{waitFor:{{kind:\"checks\",ref:\"<node>/checks\",on:\"verdict\",suite:\"{suite}\"}}}}]}}). \
                 For one suite of your own head, file a check request, whose outcome wakes you: \
                 write({{changes:[{{target:\"cairn:~/checks\",mode:\"append\",payload:{{suite:\"{suite}\"}}}}]}})"
            ),
        ));
    }
    let home = cairn_uri::build_node_uri(project, number, exec_seq, node_id);
    if let Some(request) =
        addressed_check_request(orch, index, item, filter.reference.as_deref(), &home).await?
    {
        filter.kind = "condition".to_string();
        filter.reference = Some(request.uri);
        return Ok(filter);
    }
    let reference = filter.reference.as_deref().unwrap_or("cairn:~/checks");
    let target = cairn_core::internal::execution::checks_settlement::resolve_checks_target(
        orch,
        reference,
        Some(&home),
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;
    filter.kind = "condition".to_string();
    filter.reference = Some(target.uri);
    Ok(filter)
}

async fn addressed_check_request(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    reference: Option<&str>,
    home: &str,
) -> ResourceMutationResult<
    Option<cairn_core::internal::execution::checks::requests::AddressedRequest>,
> {
    let Some(reference) = reference else {
        return Ok(None);
    };
    let expanded = if is_home_relative_target(reference) {
        resolve_home_relative_against(home, reference).unwrap_or_else(|| reference.to_string())
    } else {
        reference.to_string()
    };
    cairn_core::internal::execution::checks::requests::request_at(orch, &expanded)
        .await
        .map_err(|error| {
            build_failure(
                index,
                item,
                format!("Nothing was subscribed: {expanded} names {error}."),
            )
        })
}

async fn validate_post_watch(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    project: &str,
    id: i64,
) -> ResourceMutationResult<()> {
    let db = &orch.db.local;
    let owner_project = cairn_core_base::run_context::project_id_by_key(db, project)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    let visible = db
        .post_is_visible_to(id, &owner_project)
        .await
        .map_err(|error| build_failure(index, item, format!("Failed to read post: {error}")))?;
    if !visible {
        return Err(build_failure(index, item, format!("Post {id} not found.")));
    }
    Ok(())
}

const POSTS_WATCH_EXAMPLE: &str = r#"{subscribe:{kind:"posts"}}"#;
const POST_COMMENT_WATCH_EXAMPLE: &str = r#"{subscribe:{kind:"post",ref:"cairn://posts/1"}}"#;

pub(super) fn normalize_posts_filter(
    index: usize,
    item: &ChangeItem,
    mut filter: WakeFilterPayload,
) -> ResourceMutationResult<WakeFilterPayload> {
    use cairn_core::internal::orchestrator::wakes::{
        fact_clause_ref, POST_COMMENTED, POST_CREATED, SOURCE_KIND_FACT,
    };
    if !matches!(filter.kind.as_str(), "posts" | "post") {
        return Ok(filter);
    }
    let feed_example = POSTS_WATCH_EXAMPLE;
    let comment_example = POST_COMMENT_WATCH_EXAMPLE;
    let mut clause = std::collections::BTreeMap::new();
    let (fact, example) = match (filter.kind.as_str(), filter.reference.as_deref()) {
        ("post", Some(reference)) => {
            let Some(post @ CairnResource::Post { .. }) = cairn_uri::parse_uri(reference) else {
                return Err(build_failure(
                    index,
                    item,
                    format!("a comment watch requires an individual post URI: {comment_example}"),
                ));
            };
            clause.insert(
                "postUri".to_string(),
                serde_json::Value::String(post.to_uri()),
            );
            (POST_COMMENTED, comment_example)
        }
        (_, Some(_)) => {
            return Err(build_failure(
                index,
                item,
                format!("a posts wake watches new posts and does not accept ref: {feed_example}; for comments use {comment_example}"),
            ));
        }
        (_, None) => (POST_CREATED, feed_example),
    };
    if filter
        .fact_kinds
        .as_deref()
        .is_some_and(|kinds| kinds.iter().any(|kind| kind != fact))
    {
        return Err(build_failure(
            index,
            item,
            format!("this watch accepts only {fact}: {example}"),
        ));
    }
    clause.insert(
        "fact".to_string(),
        serde_json::Value::String(fact.to_string()),
    );
    filter.kind = SOURCE_KIND_FACT.to_string();
    filter.reference =
        Some(fact_clause_ref(&clause).map_err(|error| build_failure(index, item, error))?);
    filter.fact_kinds = Some(vec![fact.to_string()]);
    Ok(filter)
}

async fn normalize_rebuild_filter(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    job_id: &str,
    mut filter: WakeFilterPayload,
    project: &str,
) -> ResourceMutationResult<WakeFilterPayload> {
    if filter.kind != "rebuild" {
        return Ok(filter);
    }
    let raw = rebuild_contains(index, item, &filter)?;
    let clause = cairn_attention::wakes::rebuild::address_rebuild_clause(
        &cairn_core::attention_host::measurements(orch),
        &cairn_core::attention_host::StoreContainment::new(orch),
        job_id,
        raw,
        project,
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;
    filter.kind = cairn_core::internal::orchestrator::wakes::SOURCE_KIND_FACT.to_string();
    filter.reference = Some(
        clause
            .clause_ref()
            .map_err(|error| build_failure(index, item, error))?,
    );
    filter.fact_kinds = Some(vec![
        cairn_attention::wakes::rebuild::RUNNER_BOOTED.to_string()
    ]);
    Ok(filter)
}

fn rebuild_contains<'a>(
    index: usize,
    item: &ChangeItem,
    filter: &'a WakeFilterPayload,
) -> ResourceMutationResult<&'a str> {
    use cairn_attention::wakes::rebuild::REBUILD_CONTAINS_FORMS;
    if filter.reference.is_some() {
        return Err(build_failure(
            index,
            item,
            format!("a rebuild wake names its target with contains, not ref: {{subscribe:{{kind:\"rebuild\",contains:\"93c7ec699fc2\"}}}}; contains is {REBUILD_CONTAINS_FORMS}"),
        ));
    }
    filter.contains.as_deref().ok_or_else(|| {
        build_failure(
            index,
            item,
            format!("a rebuild wake requires contains: {REBUILD_CONTAINS_FORMS}"),
        )
    })
}

#[allow(clippy::too_many_arguments)]
async fn subscribe_rebuild_wake(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    job_id: &str,
    filter: &WakeFilterPayload,
    created_by: &str,
    dry_run: bool,
    project: &str,
) -> ResourceMutationResult<String> {
    use cairn_core::attention_host::StoreContainment;
    let raw = rebuild_contains(index, item, filter)?;
    let containment = StoreContainment::new(orch);
    let (clause, adjustment) =
        cairn_attention::wakes::rebuild::resolve_rebuild_clause(&containment, raw, project)
            .await
            .map_err(|error| build_failure(index, item, error))?;
    let adjustments: Vec<_> = adjustment.into_iter().collect();
    if dry_run {
        return Ok(cairn_common::adjustment::with_summary(
            format!(
                "Would subscribe rebuild wake: fires once when the runner boots with a build containing {}",
                clause.target
            ),
            &adjustments,
        ));
    }
    let outcome = cairn_attention::wakes::rebuild::subscribe_rebuild_once(
        &cairn_core::attention_host::measurements(orch),
        job_id,
        &clause,
        created_by,
        cairn_attention::wakes::rebuild::current_boot(),
        &containment,
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;
    Ok(cairn_common::adjustment::with_summary(
        outcome.describe(&clause),
        &adjustments,
    ))
}

#[derive(Clone, Debug)]
pub(super) struct WakeFilterPayload {
    pub(super) kind: String,
    pub(super) reference: Option<String>,
    pub(super) fact_kinds: Option<Vec<String>>,
    pub(super) on: Option<String>,
    pub(super) phrase: Option<String>,
    // WHY: parsed only to be refused; a checks wake watches a whole node.
    pub(super) suite: Option<String>,
    pub(super) contains: Option<String>,
    pub(super) adjustments: Vec<cairn_common::adjustment::Adjustment>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ScheduleCreatePayload {
    pub(super) every: String,
    pub(super) every_ms: i64,
    pub(super) reason: String,
}

pub(super) fn parse_schedule_create(
    index: usize,
    item: &ChangeItem,
    value: &serde_json::Value,
) -> ResourceMutationResult<ScheduleCreatePayload> {
    let obj = value
        .as_object()
        .ok_or_else(|| build_failure(index, item, "payload.schedule must be an object"))?;
    let every = obj
        .get("every")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| build_failure(index, item, "payload.schedule.every is required"))?;
    let every_ms = cairn_core_base::duration::parse_duration_ms(every)
        .and_then(|value| i64::try_from(value).map_err(|_| "duration too large".to_string()))
        .map_err(|error| build_failure(index, item, format!("invalid schedule every: {error}")))?;
    Ok(ScheduleCreatePayload {
        every: every.to_string(),
        every_ms,
        reason: schedule_reason(index, item, obj)?,
    })
}

fn schedule_reason(
    index: usize,
    item: &ChangeItem,
    obj: &serde_json::Map<String, serde_json::Value>,
) -> ResourceMutationResult<String> {
    obj.get("reason")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| build_failure(index, item, "payload.schedule.reason is required"))
}

#[derive(Clone, Copy)]
enum HomeWakeKind {
    Schedule,
    Condition,
    Measure,
}

impl HomeWakeKind {
    fn label(self) -> &'static str {
        match self {
            Self::Schedule => "schedule",
            Self::Condition => "condition",
            Self::Measure => "measure",
        }
    }
}

const MEASURE_FIRES_ONCE: &str = "a measurement fires once and has nothing to mute; cancel it with delete {unsubscribe:{kind:\"measure\",ref:ID}}";

fn refuse_measure_toggle(
    index: usize,
    item: &ChangeItem,
    kind: HomeWakeKind,
) -> ResourceMutationResult<()> {
    match kind {
        HomeWakeKind::Measure => Err(build_failure(index, item, MEASURE_FIRES_ONCE)),
        _ => Ok(()),
    }
}

struct MeasureCreate {
    at: Option<String>,
    after: Option<String>,
    sql: String,
    source: String,
    reason: String,
    issue: Option<String>,
    live: Option<LiveTiming>,
}

const MEASURE_KEYS: &[&str] = &[
    "at", "in", "sql", "source", "reason", "issue", "starts", "contains",
];

fn parse_measure_create(
    index: usize,
    item: &ChangeItem,
    value: &serde_json::Value,
) -> ResourceMutationResult<MeasureCreate> {
    let obj = value
        .as_object()
        .ok_or_else(|| build_failure(index, item, "payload.measure must be an object"))?;
    if let Some(unknown) = obj.keys().find(|key| !MEASURE_KEYS.contains(&key.as_str())) {
        return Err(build_failure(
            index,
            item,
            format!(
                "payload.measure.{unknown} is not a measure key; it takes {}",
                MEASURE_KEYS.join(", ")
            ),
        ));
    }
    let text = |key: &str| -> ResourceMutationResult<Option<String>> {
        match obj.get(key) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::String(value)) if !value.trim().is_empty() => {
                Ok(Some(value.trim().to_string()))
            }
            Some(_) => Err(build_failure(
                index,
                item,
                format!("payload.measure.{key} must be a non-empty string"),
            )),
        }
    };
    let required = |key: &str| -> ResourceMutationResult<String> {
        text(key)?
            .ok_or_else(|| build_failure(index, item, format!("payload.measure.{key} is required")))
    };
    let issue = text("issue")?;
    let live = parse_live_timing(index, item, obj, issue.as_deref())?;
    Ok(MeasureCreate {
        at: text("at")?,
        after: text("in")?,
        sql: required("sql")?,
        source: text("source")?
            .unwrap_or_else(|| cairn_attention::wakes::measures::APP_DB_SOURCE.to_string()),
        reason: required("reason")?,
        issue,
        live,
    })
}

async fn resolve_measure(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    parsed: MeasureCreate,
    project: &str,
) -> ResourceMutationResult<(
    cairn_attention::wakes::measures::MeasureSpec,
    Option<cairn_attention::wakes::measures::DeferredValidation>,
)> {
    use cairn_attention::wakes::measures;
    let fail = |error: String| build_failure(index, item, error);
    let due_at = if parsed.live.is_some() {
        0
    } else {
        measures::parse_due(
            parsed.at.as_deref(),
            parsed.after.as_deref(),
            chrono::Utc::now().timestamp(),
        )
        .map_err(fail)?
    };
    let source = measures::canonical_source(&parsed.source, project).map_err(fail)?;
    let issue_uri = match parsed.issue.as_deref() {
        Some(issue) => Some(
            measures::validate_measure_issue(
                &cairn_core::attention_host::measurements(orch),
                issue,
            )
            .await
            .map_err(fail)?,
        ),
        None => None,
    };
    let deferred = measures::validate_measure_filing(
        &cairn_core::attention_host::measurements(orch),
        &source,
        &parsed.sql,
        issue_uri.as_deref(),
        cairn_attention::wakes::rebuild::current_boot(),
        &cairn_core::attention_host::StoreContainment::new(orch),
        &cairn_core::attention_host::StoreMergePatch::new(orch),
    )
    .await
    .map_err(fail)?;
    let validation = if deferred.is_some() {
        measures::MeasureValidation::Pending
    } else {
        measures::MeasureValidation::Validated
    };
    Ok((
        measures::MeasureSpec {
            due_at,
            source,
            sql: parsed.sql,
            reason: parsed.reason,
            issue_uri,
            validation,
        },
        deferred,
    ))
}

struct LiveTiming {
    contains: String,
    soak_secs: i64,
}

impl LiveTiming {
    fn describe(&self, target: &str) -> String {
        format!(
            "{}s after a build containing {target} goes live",
            self.soak_secs
        )
    }
}

fn parse_live_timing(
    index: usize,
    item: &ChangeItem,
    obj: &serde_json::Map<String, serde_json::Value>,
    fallback_issue: Option<&str>,
) -> ResourceMutationResult<Option<LiveTiming>> {
    let fail = |message: &str| build_failure(index, item, message);
    match obj.get("starts").and_then(serde_json::Value::as_str) {
        Some("live") => {}
        _ if obj.contains_key("starts") || obj.contains_key("contains") => {
            return Err(fail("live wake timing requires starts: \"live\""));
        }
        _ => return Ok(None),
    }
    if obj.contains_key("at") || obj.contains_key("every") {
        return Err(fail("starts: \"live\" takes in, not at or every"));
    }
    let contains = match obj.get("contains") {
        Some(value) => value.as_str(),
        None => fallback_issue,
    }
    .map(str::trim)
    .filter(|target| !target.is_empty())
    .ok_or_else(|| fail("starts: \"live\" requires contains (or the measure's issue)"))?;
    let after = obj
        .get("in")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| fail("starts: \"live\" requires an in duration (use \"0s\" for no soak)"))?;
    let millis = cairn_core_base::duration::parse_duration_ms(after).map_err(|error| {
        build_failure(index, item, format!("invalid live wake duration: {error}"))
    })?;
    let seconds = millis.div_ceil(1_000);
    if seconds > cairn_attention::wakes::measures::MAX_MEASURE_DELAY_SECS as u64 {
        return Err(fail("live wake soak must be at most 180d"));
    }
    Ok(Some(LiveTiming {
        contains: contains.to_string(),
        soak_secs: seconds as i64,
    }))
}

struct ConditionCreate {
    sql: String,
    reason: String,
    once: bool,
}

fn parse_condition_create(
    index: usize,
    item: &ChangeItem,
    value: &serde_json::Value,
) -> ResourceMutationResult<ConditionCreate> {
    let obj = value
        .as_object()
        .ok_or_else(|| build_failure(index, item, "payload.condition must be an object"))?;
    let sql = obj
        .get("sql")
        .and_then(serde_json::Value::as_str)
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| build_failure(index, item, "payload.condition.sql is required"))?;
    cairn_core_base::resource_support::sql_policy::refuse_retired_rulings(sql)
        .map_err(|refusal| build_failure(index, item, refusal))?;
    cairn_core_base::resource_support::sql_policy::validate_read_only_sql(sql).map_err(
        |error| {
            build_failure(
                index,
                item,
                format!("{error}; write data through cairn:~/db, then query it from the condition"),
            )
        },
    )?;
    let reason = obj
        .get("reason")
        .and_then(serde_json::Value::as_str)
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| build_failure(index, item, "payload.condition.reason is required"))?;
    let once = match obj.get("once") {
        Some(value) => value.as_bool().ok_or_else(|| {
            build_failure(index, item, "payload.condition.once must be a boolean")
        })?,
        None => false,
    };
    Ok(ConditionCreate {
        sql: sql.trim().into(),
        reason: reason.trim().into(),
        once,
    })
}

fn parse_home_wake_reference(
    index: usize,
    item: &ChangeItem,
    value: &serde_json::Value,
    field: &str,
) -> ResourceMutationResult<Option<(HomeWakeKind, String)>> {
    let Some(obj) = value.as_object() else {
        return Ok(None);
    };
    let kind = match obj.get("kind").and_then(serde_json::Value::as_str) {
        Some("schedule") => HomeWakeKind::Schedule,
        Some("measure") => HomeWakeKind::Measure,
        Some("condition")
            if !obj
                .get("ref")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|reference| reference.trim().starts_with("cairn:")) =>
        {
            HomeWakeKind::Condition
        }
        _ => return Ok(None),
    };
    if let Some(key) = obj
        .keys()
        .find(|key| !matches!(key.as_str(), "kind" | "ref"))
    {
        return Err(build_failure(
            index,
            item,
            format!(
                "payload.{field}.{key} does not apply to kind:\"{label}\"; a {label} is named by kind and ref only: {{{field}:{{kind:\"{label}\",ref:ID}}}}",
                label = kind.label()
            ),
        ));
    }
    let id = obj
        .get("ref")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            build_failure(
                index,
                item,
                format!("payload.{field}.ref is required for kind {}", kind.label()),
            )
        })?;
    Ok(Some((kind, id.trim().to_string())))
}

pub(super) fn parse_wake_filter(
    index: usize,
    item: &ChangeItem,
    value: &serde_json::Value,
    field: &str,
) -> ResourceMutationResult<WakeFilterPayload> {
    let obj = value
        .as_object()
        .ok_or_else(|| build_failure(index, item, format!("payload.{field} must be an object")))?;
    if let Some(unknown) = obj
        .keys()
        .find(|key| !WAKE_FILTER_KEYS.contains(&key.as_str()))
    {
        let suggestion = cairn_common::adjustment::nearest(unknown, WAKE_FILTER_KEYS)
            .map(|meant| format!(" (did you mean {meant}?)"))
            .unwrap_or_default();
        return Err(build_failure(
            index,
            item,
            format!(
                "payload.{field}.{unknown} is not a wake filter key{suggestion}; a filter takes kind, ref, factKinds, on, phrase, suite, and contains"
            ),
        ));
    }
    for spellings in WAKE_FILTER_ALIASES {
        let written: Vec<&str> = spellings
            .iter()
            .copied()
            .filter(|key| obj.contains_key(*key))
            .collect();
        if written.len() > 1 {
            return Err(build_failure(
                index,
                item,
                format!(
                    "payload.{field} names {} {} ways ({}); keep one spelling",
                    spellings[0],
                    written.len(),
                    written.join(", ")
                ),
            ));
        }
    }
    let kind = obj
        .get("kind")
        .or_else(|| obj.get("sourceKind"))
        .or_else(|| obj.get("source_kind"))
        .and_then(|value| value.as_str())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| build_failure(index, item, format!("payload.{field}.kind is required")))?
        .to_string();
    if kind == "requests" {
        if !matches!(field, "subscribe" | "unsubscribe") {
            return Err(build_failure(
                index,
                item,
                "request watches support subscribe or unsubscribe only",
            ));
        }
        if let Some(key) = obj
            .keys()
            .find(|key| !matches!(key.as_str(), "kind" | "ref"))
        {
            return Err(build_failure(
                index,
                item,
                format!("request watches do not accept '{key}'; use only kind and ref"),
            ));
        }
    }
    let reference = match obj
        .get("ref")
        .or_else(|| obj.get("sourceRef"))
        .or_else(|| obj.get("source_ref"))
    {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(value)) if !value.trim().is_empty() => Some(value.clone()),
        Some(_) => {
            let message = match kind.as_str() {
                "post" => {
                    format!("payload.{field}.ref must name a post: {POST_COMMENT_WATCH_EXAMPLE}")
                }
                "posts" => format!("payload.{field}.ref does not apply: {POSTS_WATCH_EXAMPLE}"),
                _ => format!("payload.{field}.ref {MALFORMED_REF}"),
            };
            return Err(build_failure(index, item, message));
        }
    };
    let fact_kinds = obj
        .get("factKinds")
        .or_else(|| obj.get("fact_kinds"))
        .or_else(|| obj.get("kinds"))
        .map(|value| {
            let values = value.as_array().ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    format!("payload.{field}.factKinds must be an array"),
                )
            })?;
            values
                .iter()
                .map(|value| {
                    value
                        .as_str()
                        .filter(|value| !value.is_empty())
                        .map(ToString::to_string)
                        .ok_or_else(|| {
                            build_failure(
                                index,
                                item,
                                format!("payload.{field}.factKinds entries must be strings"),
                            )
                        })
                })
                .collect::<ResourceMutationResult<Vec<_>>>()
        })
        .transpose()?;
    if fact_kinds.as_ref().is_some_and(|kinds| {
        kinds
            .iter()
            .any(|kind| kind == operator_requests::FACT_KIND_REQUEST_SETTLED)
    }) {
        return Err(build_failure(
            index,
            item,
            "request settlement uses kind:\"requests\" with ref: cairn://requests/N",
        ));
    }
    let text = |key: &str| -> ResourceMutationResult<Option<&str>> {
        obj.get(key)
            .map(|value| {
                value.as_str().ok_or_else(|| {
                    build_failure(
                        index,
                        item,
                        format!("payload.{field}.{key} must be a string"),
                    )
                })
            })
            .transpose()
    };
    let on = match text("on")? {
        Some("") => {
            return Err(build_failure(
                index,
                item,
                format!("payload.{field}.on must be \"exit\" or \"output\""),
            ))
        }
        on => on.map(ToString::to_string),
    };
    let phrase = obj
        .get("phrase")
        .map(|value| {
            value.as_str().map(str::to_owned).ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    format!("payload.{field}.phrase must be a string"),
                )
            })
        })
        .transpose()?;
    let suite = text("suite")?.map(ToString::to_string);
    let contains = text("contains")?
        .filter(|value| !value.trim().is_empty())
        .map(ToString::to_string);
    let present = PresentFilterKeys {
        fact_kinds: ["factKinds", "fact_kinds", "kinds"]
            .iter()
            .any(|key| obj.contains_key(*key)),
        on: obj.contains_key("on"),
        phrase: obj.contains_key("phrase"),
        suite: obj.contains_key("suite"),
        contains: obj.contains_key("contains"),
    };
    apply_filter_key_rules(
        index,
        item,
        WakeFilterPayload {
            kind,
            reference,
            fact_kinds,
            on,
            phrase,
            suite,
            contains,
            adjustments: Vec::new(),
        },
        field,
        present,
    )
}

const WAKE_FILTER_ALIASES: &[&[&str]] = &[
    &["kind", "sourceKind", "source_kind"],
    &["ref", "sourceRef", "source_ref"],
    &["factKinds", "fact_kinds", "kinds"],
];

const MALFORMED_REF: &str = "must be a non-empty string; omit ref to name no single source";

const WAKE_FILTER_KEYS: &[&str] = &[
    "kind",
    "sourceKind",
    "source_kind",
    "ref",
    "sourceRef",
    "source_ref",
    "factKinds",
    "fact_kinds",
    "kinds",
    "on",
    "phrase",
    "suite",
    "contains",
];

#[derive(Clone, Copy)]
struct PresentFilterKeys {
    fact_kinds: bool,
    on: bool,
    phrase: bool,
    suite: bool,
    contains: bool,
}

const PROCESS_PHRASE_IS_TERMINAL_OUTPUT: &str =
    "a phrase watches a terminal's output, so a process watch with one is that terminal watch";

fn apply_filter_key_rules(
    index: usize,
    item: &ChangeItem,
    mut filter: WakeFilterPayload,
    field: &str,
    present: PresentFilterKeys,
) -> ResourceMutationResult<WakeFilterPayload> {
    let refuse = |message: String| Err(build_failure(index, item, message));
    let filters_one_watch = matches!(field, "subscribe" | "unsubscribe");

    if filters_one_watch && filter.kind == "process" && (present.phrase || present.on) {
        filter.kind = "terminal".to_string();
        let mut applied = "`kind:\"terminal\"`".to_string();
        if present.phrase && !present.on {
            applied.push_str(", `on:\"output\"`");
        }
        let received = if present.phrase {
            "`kind:\"process\"` with `phrase`"
        } else {
            "`kind:\"process\"` with `on`"
        };
        filter
            .adjustments
            .push(cairn_common::adjustment::Adjustment::new(
                format!("payload.{field}"),
                received,
                applied,
                PROCESS_PHRASE_IS_TERMINAL_OUTPUT,
            ));
    }

    if filter.kind == "terminal" && present.phrase && !present.on {
        filter.on = Some("output".to_string());
    }

    let kind = filter.kind.as_str();
    let terminal = kind == "terminal";

    if field == "until" && matches!(kind, "rebuild" | "terminal") {
        return refuse(format!(
            "payload.until does not take kind:\"{kind}\": a mute lifts on a stored source named by kind and ref (an issue, peer, process, resource, condition, checks, or posts), and a {kind} wake is not one"
        ));
    }
    let output_example = format!(
        "{{{field}:{{kind:\"terminal\",ref:\"cairn:~/terminal/<slug>\",on:\"output\",phrase:\"...\"}}}}"
    );

    if present.phrase {
        if !filters_one_watch {
            return refuse(format!(
                "payload.{field}.phrase does not apply to {field}: a {field} covers a whole source, not one phrase; remove one output watch with delete {{unsubscribe:{{kind:\"terminal\",ref:\"cairn:~/terminal/<slug>\",phrase:\"...\"}}}}"
            ));
        }
        if !terminal {
            return refuse(format!(
                "payload.{field}.phrase does not apply to kind:\"{kind}\"; a phrase watches a terminal's output: {output_example}"
            ));
        }
        if let Some(on) = filter.on.as_deref().filter(|on| *on != "output") {
            return refuse(format!(
                "payload.{field}.phrase applies only with on:\"output\", not on:\"{on}\": {output_example}"
            ));
        }
    }

    if present.on {
        if !filters_one_watch {
            return refuse(format!(
                "payload.{field}.on does not apply to {field}: a {field} covers a whole source, whatever it fires on"
            ));
        }
        if !terminal {
            return refuse(format!(
                "payload.{field}.on does not apply to kind:\"{kind}\"; on chooses between a terminal's exit and its output: {{{field}:{{kind:\"terminal\",ref:\"cairn:~/terminal/<slug>\",on:\"exit\"}}}}"
            ));
        }
        if field == "unsubscribe" && (filter.on.as_deref() != Some("output") || !present.phrase) {
            return refuse(
                "payload.unsubscribe.on applies only as on:\"output\" with a phrase: an unsubscribe without a phrase removes every watch on the terminal, and a phrase removes its one output watch: {unsubscribe:{kind:\"terminal\",ref:\"cairn:~/terminal/<slug>\",phrase:\"...\"}}"
                    .to_string(),
            );
        }
    }

    if present.suite && kind != "checks" {
        return refuse(format!(
            "payload.{field}.suite does not apply to kind:\"{kind}\"; only a checks watch is addressed by suite, and it refuses one with guidance"
        ));
    }

    if present.contains && kind != "rebuild" {
        return refuse(format!(
            "payload.{field}.contains does not apply to kind:\"{kind}\"; contains names a rebuild wake's target: {{{field}:{{kind:\"rebuild\",contains:\"93c7ec699fc2\"}}}}"
        ));
    }

    if present.fact_kinds {
        let posts = matches!(kind, "posts" | "post");
        if matches!(kind, "terminal" | "checks" | "rebuild") {
            return refuse(format!(
                "payload.{field}.factKinds does not apply to kind:\"{kind}\"; that watch fixes its own fact kinds"
            ));
        }
        if field == "until" {
            return refuse(
                "payload.until.factKinds does not apply: until names the source that lifts the mute by kind and ref only"
                    .to_string(),
            );
        }
        if matches!(field, "unmute" | "unsubscribe") && !posts {
            return refuse(format!(
                "payload.{field}.factKinds does not apply to {field}: it addresses every watch on kind:\"{kind}\" and its ref, whatever fact kinds they scope"
            ));
        }
    }

    Ok(filter)
}

#[allow(clippy::too_many_arguments)]
async fn subscribe_checks_wake(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    job_id: &str,
    filter: &WakeFilterPayload,
    created_by: &str,
    dry_run: bool,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
) -> ResourceMutationResult<String> {
    let filter = normalize_checks_filter(
        orch,
        index,
        item,
        filter.clone(),
        project,
        number,
        exec_seq,
        node_id,
    )
    .await?;
    let reference = filter.reference.as_deref().expect("checks alias has a URI");
    if let Some(request) =
        addressed_check_request(orch, index, item, Some(reference), reference).await?
    {
        use cairn_core::internal::execution::checks::requests::{watch_request, RequestWatch};
        let (uri, suite) = (&request.uri, &request.row.suite);
        if dry_run {
            return Ok(format!(
                "Would subscribe to check request {uri} ({suite}) settling"
            ));
        }
        return match watch_request(orch, job_id, created_by, &request)
            .await
            .map_err(|error| build_failure(index, item, error))?
        {
            RequestWatch::Armed => Ok(format!(
                "Subscribed to check request {uri} ({suite}); end your turn and its outcome wakes you once it settles"
            )),
            RequestWatch::AlreadySettled => Ok(format!(
                "Check request {uri} ({suite}) has already settled; its outcome is queued for you now"
            )),
        };
    }
    let target = cairn_core::internal::execution::checks_settlement::resolve_checks_target(
        orch, reference, None,
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;

    if dry_run {
        return Ok(format!("Would subscribe checks wake: {}", target.uri));
    }
    use cairn_core::internal::orchestrator::wakes::ChecksSubscribeOutcome;
    match cairn_core::internal::orchestrator::wakes::subscribe_checks_settled_once(
        orch,
        job_id,
        &target.job_id,
        &target.label,
        &target.uri,
        created_by,
    )
    .await
    .map_err(|error| build_failure(index, item, error))?
    {
        ChecksSubscribeOutcome::AlreadySettled => Ok(format!(
            "Checks on '{}' have already settled; resume queued for turn end ({})",
            target.label, target.uri
        )),
        ChecksSubscribeOutcome::ConfirmingVerdictless => Ok(format!(
            "Subscribed to '{}' checks settling. Its lanes currently hold no verdicts, which also describes the moment before a wave starts, so that is being confirmed before you are woken — end your turn either way ({})",
            target.label, target.uri
        )),
        ChecksSubscribeOutcome::Subscribed => Ok(format!(
            "Subscribed to '{}' checks settling; end your turn to resume when its lanes stop moving ({})",
            target.label, target.uri
        )),
    }
}

#[allow(clippy::too_many_arguments)]
async fn subscribe_terminal_wake(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    job_id: &str,
    filter: &WakeFilterPayload,
    created_by: &str,
    dry_run: bool,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
) -> ResourceMutationResult<String> {
    use cairn_core::internal::execution::terminal_refs::{
        resolve_terminal_ref, terminal_not_found, TerminalCaller, TERMINAL_REF_FORMS,
    };

    let reference = filter.reference.as_deref().ok_or_else(|| {
        build_failure(
            index,
            item,
            format!("terminal subscribe requires ref: {TERMINAL_REF_FORMS}"),
        )
    })?;
    let db = orch.db.for_project(project).await;
    let home = cairn_uri::build_node_uri(project, number, exec_seq, node_id);
    let caller = TerminalCaller {
        job_id,
        home: &home,
        project_key: project,
    };
    let target = resolve_terminal_ref(db.as_ref(), &caller, reference)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    let row = cairn_core::execution::terminal_refs::lookup_terminal_for_wake(
        db.as_ref(),
        &target.owner,
        &target.slug,
    )
    .await
    .map_err(|error| build_failure(index, item, error.to_string()))?;
    let Some(row) = row else {
        return Err(build_failure(
            index,
            item,
            terminal_not_found(db.as_ref(), &caller, &target).await,
        ));
    };
    let (slug, uri) = (target.slug, target.uri);

    match filter.on.as_deref().unwrap_or("exit") {
        "exit" => {
            subscribe_terminal_exit_wake(
                orch, index, item, job_id, created_by, dry_run, &slug, &uri, &row,
            )
            .await
        }
        "output" => {
            subscribe_terminal_output_wake(
                orch, index, item, job_id, filter, created_by, dry_run, &slug, &uri, &row,
            )
            .await
        }
        other => Err(build_failure(
            index,
            item,
            format!("terminal subscribe `on` must be \"exit\" or \"output\" (got \"{other}\")"),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
async fn subscribe_terminal_exit_wake(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    job_id: &str,
    created_by: &str,
    dry_run: bool,
    slug: &str,
    uri: &str,
    row: &cairn_core::execution::terminal_refs::TerminalWakeRow,
) -> ResourceMutationResult<String> {
    if dry_run {
        return Ok(format!("Would subscribe terminal-exit wake: {slug}"));
    }

    match cairn_mcp::terminal::subscribe_terminal_exit_wake_once(
        orch,
        job_id,
        slug,
        uri,
        Some(row),
        row.session_id.as_deref(),
        created_by,
    )
    .await
    .map_err(|error| build_failure(index, item, error))?
    {
        cairn_mcp::terminal::TerminalWakeSubscriptionOutcome::ExitAlreadyQueued => Ok(format!(
            "Terminal '{slug}' already exited; resume queued for turn end ({uri})"
        )),
        _ => Ok(format!(
            "Subscribed to terminal '{slug}' exit; end your turn to resume when it finishes ({uri})"
        )),
    }
}

#[allow(clippy::too_many_arguments)]
async fn subscribe_terminal_output_wake(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    job_id: &str,
    filter: &WakeFilterPayload,
    created_by: &str,
    dry_run: bool,
    slug: &str,
    uri: &str,
    row: &cairn_core::execution::terminal_refs::TerminalWakeRow,
) -> ResourceMutationResult<String> {
    let phrase = filter
        .phrase
        .as_deref()
        .map(str::trim)
        .filter(|phrase| !phrase.is_empty())
        .ok_or_else(|| {
            build_failure(
                index,
                item,
                "terminal output subscribe requires a non-empty phrase, e.g. {subscribe:{kind:\"terminal\",ref:\"cairn:~/terminal/dev\",on:\"output\",phrase:\"ready\"}}",
            )
        })?;

    if dry_run {
        return Ok(format!(
            "Would subscribe terminal-output wake on '{slug}' for phrase \"{phrase}\""
        ));
    }

    match cairn_mcp::terminal::subscribe_terminal_output_wake_once(
        orch,
        job_id,
        slug,
        uri,
        phrase,
        Some(row),
        row.session_id.as_deref(),
        created_by,
    )
    .await
    .map_err(|error| build_failure(index, item, error))?
    {
        cairn_mcp::terminal::TerminalWakeSubscriptionOutcome::OutputAlreadyQueued => {
            Ok(format!(
                "Terminal '{slug}' already printed \"{phrase}\"; resume queued for turn end ({uri})"
            ))
        }
        cairn_mcp::terminal::TerminalWakeSubscriptionOutcome::OutputRegistered => {
            Ok(format!(
                "Subscribed to terminal '{slug}' output for phrase \"{phrase}\"; end your turn to resume when it appears ({uri})"
            ))
        }
        cairn_mcp::terminal::TerminalWakeSubscriptionOutcome::ExitAlreadyQueued => Ok(
            format!(
                "Terminal '{slug}' already exited before \"{phrase}\" appeared; resume queued for turn end ({uri})"
            ),
        ),
        _ => Ok(format!(
            "Subscribed to terminal '{slug}' output for phrase \"{phrase}\"; end your turn to resume when it next prints, across restarts ({uri})"
        )),
    }
}

// WHY: channel gate sources learn that a mute or unsubscribe handed asks back to
// the operator only through this frame.
fn announce_subscription_change(orch: &Orchestrator) {
    orch.notifier.emit_change("wake_subscriptions");
}
