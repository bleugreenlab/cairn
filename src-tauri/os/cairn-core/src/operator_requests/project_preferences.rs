use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::*;
use cairn_core_base::projects::preferences::{self, ProjectPreferences};
use cairn_core_base::storage::DbError;
use cairn_core_base::text_edits::syntax::Syntax;
use cairn_core_base::text_edits::text_replacement::TextReplacement;
use cairn_db::storage::requests as store;
use serde_json::json;

use super::registry::{ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer};
use super::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;

pub(crate) const ACTOR: &str = "projects.preferences";
const KIND: &str = "project_preferences";
const RECOVERY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

pub fn filed_reply(filed: &FiledOperatorRequest, replaced: Option<&str>) -> String {
    let replaced = replaced
        .map(|uri| format!(" It includes and replaces your earlier proposal {uri}."))
        .unwrap_or_default();
    format!(
        "The project preferences have not changed yet; request {} is with the operator, and the verdict will wake you.{replaced}",
        filed.request.uri
    )
}

#[derive(Debug, Clone, Copy)]
pub enum Edit<'a> {
    Append(&'a str),
    Patch(TextReplacement<'a>),
    Replace(&'a str),
}

impl Edit<'_> {
    fn apply(self, base: &str) -> Result<String, String> {
        let body = match self {
            Edit::Append(text) if base.is_empty() => text.to_string(),
            Edit::Append(text) => format!("{base}\n{}", text.trim_start_matches('\n')),
            Edit::Patch(edit) => {
                edit.apply_checked(base, Syntax::Neutral, check_project_preferences_size)?
            }
            Edit::Replace(text) => text.to_string(),
        };
        let body = normalize(&body).to_string();
        check_project_preferences_size(body.len())?;
        Ok(body)
    }
}

pub fn normalize(body: &str) -> &str {
    body.trim()
}

pub(crate) fn encode_act(act: &ProjectPreferencesAct) -> Result<String, String> {
    serde_json::to_string(act)
        .map_err(|error| format!("the preferences act is unencodable: {error}"))
}

pub fn decode_act(target: Option<&str>) -> Result<ProjectPreferencesAct, String> {
    let target = target.ok_or("a project_preferences request names its frozen act")?;
    serde_json::from_str(target)
        .map_err(|error| format!("the preferences act is unreadable: {error}"))
}

pub async fn read(orch: &Orchestrator, project: &str) -> Result<ProjectPreferences, String> {
    let db = orch.db.for_project(project).await;
    preferences::by_key(&db, project)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("project {project} does not exist"))
}

pub async fn open_proposals(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<Vec<(OperatorRequest, ProjectPreferencesAct)>, String> {
    let key = project_preferences_key(project_id);
    let open = store::list_requests(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        &RequestFilter {
            status: Some(RequestState::Open),
            kind: Some(RequestKind::ProjectPreferences),
            ..Default::default()
        },
        None,
    )
    .await
    .map_err(|error| error.to_string())?;
    open.into_iter()
        .filter(|request| request.target_identity == key)
        .map(|request| {
            let act = decode_act(request.target.as_deref())?;
            Ok((request, act))
        })
        .collect()
}

pub struct Prepared {
    origin: super::Origin,
    pub act: ProjectPreferencesAct,
    pub replaces: Option<OperatorRequest>,
}

pub async fn prepare(
    orch: &Orchestrator,
    request: &CallbackRequest,
    project: &str,
    edit: Edit<'_>,
) -> Result<Prepared, String> {
    let origin = super::origin(orch, request).await?;
    if origin.acting_thread_id.is_none() || !cairn_uri::same_home(&origin.home, &origin.uri) {
        return Err(format!(
            "Only a thread proposes a change to project preferences, from its own session; {} is not a thread. Message {} with the change you suggest and why.",
            origin.home, origin.owner
        ));
    }
    let saved = read(orch, project).await?;
    let replaces = open_proposals(orch, &saved.project_id)
        .await?
        .into_iter()
        .find(|(open, _)| {
            open.requesters
                .iter()
                .any(|asker| asker.active && cairn_uri::same_home(&asker.origin_uri, &origin.uri))
        });
    let base = replaces
        .as_ref()
        .map_or(saved.body.as_str(), |(_, act)| act.body.as_str());
    let body = edit.apply(base)?;
    if let Some((open, act)) = &replaces {
        if act.body == body {
            return Err(format!(
                "your open proposal {} already says exactly that",
                open.uri
            ));
        }
        if saved.body == body {
            return Err(format!(
                "that is the text already saved; withdraw your open proposal {} instead",
                open.uri
            ));
        }
    }
    let act = ProjectPreferencesAct {
        project_id: saved.project_id,
        project_key: saved.project_key,
        thread_uri: origin.uri.clone(),
        from_revision: saved.revision,
        from_body: saved.body,
        body,
    };
    act.validate()?;
    Ok(Prepared {
        origin,
        act,
        replaces: replaces.map(|(open, _)| open),
    })
}

pub async fn file(orch: &Orchestrator, prepared: Prepared) -> Result<FiledOperatorRequest, String> {
    let Prepared {
        origin,
        act,
        replaces,
    } = prepared;
    super::consumer(orch, RequestKind::ProjectPreferences).await?;
    let target = encode_act(&act)?;
    let contribution = RequestContribution {
        id: String::new(),
        request_id: String::new(),
        origin_uri: origin.uri,
        run_id: origin.run_id,
        principal: origin.principal,
        wake_destination: origin.home,
        owner_uri: origin.owner,
        answered_by_call: false,
        rationale: format!("Proposes new preferences for {}", act.project_key),
        waiting: vec![],
        requirements: RequestRequirements::default(),
        minimum_target: None,
        normalized_target: json!({
            "act": act,
            "filing": {"target": target},
            "replaces": replaces.map(|open| open.id),
        }),
        active: true,
        satisfied_by_attempt: None,
        withdrawal: None,
        created_at: 0,
        filer_appearance: Some(origin.appearance),
    };
    let mut filed = store::file_request(
        &orch.db.local,
        &store::NormalizedRequest {
            workspace_id: crate::authorization::WORKSPACE_ID.into(),
            kind: RequestKind::ProjectPreferences,
            target: Some(target),
            target_identity: act.address_key(),
            coalescing_key: None,
            contribution,
        },
        super::now(),
    )
    .await
    .map_err(|error| error.to_string())?;
    super::delivery::kick();
    filed.request = super::require_request(orch, &filed.request.id).await?;
    Ok(filed)
}

pub async fn save_as_operator(
    orch: &Orchestrator,
    operator: &super::OperatorOrigin,
    project_id: &str,
    expected_revision: i64,
    body: &str,
) -> Result<ProjectPreferences, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let saved = preferences::save(
        &db,
        project_id,
        expected_revision,
        normalize(body),
        operator.appearance().clone(),
        super::now(),
    )
    .await
    .map_err(|error| match error {
        DbError::Row(why) => why,
        other => other.to_string(),
    })?;
    announce(orch);
    Ok(saved)
}

fn announce(orch: &Orchestrator) {
    super::delivery::kick();
    let _ = orch.services.emitter.emit(
        "db-change",
        json!({"table": "projects", "action": "update"}),
    );
}

fn receipt_id(attempt_id: &str) -> String {
    format!("{KIND}:{attempt_id}")
}

fn accepted_act(acceptance: &RequestAcceptance) -> Result<ProjectPreferencesAct, String> {
    if acceptance.kind != RequestKind::ProjectPreferences || acceptance.actor_id != ACTOR {
        return Err("wrong physical actor or kind for project_preferences".into());
    }
    let act = decode_act(acceptance.target.as_deref())?;
    if acceptance.target_identity != act.address_key() {
        return Err("the acceptance names another project than its act".into());
    }
    Ok(act)
}

async fn unchanged(orch: &Orchestrator, act: &ProjectPreferencesAct) -> Result<(), String> {
    let db = orch.db.for_project(&act.project_key).await;
    let saved = preferences::by_id(&db, &act.project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("project {} no longer exists", act.project_key))?;
    if saved.revision != act.from_revision {
        return Err("the saved project preferences changed after this was proposed".into());
    }
    Ok(())
}

enum NotSaved {
    Unavailable(String),
    Retry(String),
}

pub(crate) struct ProjectPreferencesConsumer {
    gate: Arc<tokio::sync::Mutex<()>>,
}

pub(crate) fn register(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(ProjectPreferencesConsumer {
            gate: Arc::new(tokio::sync::Mutex::new(())),
        }))
}

pub(crate) fn spawn_recovery(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        let mut interval = tokio::time::interval(RECOVERY_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if let Err(error) = recover(&orch).await {
                tracing::warn!(%error, "project_preferences recovery retained unresolved claims");
            }
        }
    });
}

#[doc(hidden)]
pub async fn recover(orch: &Orchestrator) -> Result<(), String> {
    let adapter = orch.operator_requests.consumer(KIND)?;
    let _gate = adapter.exclusion().await;
    let attempts = store::unresolved_claims(&orch.db.local, RequestKind::ProjectPreferences)
        .await
        .map_err(|error| error.to_string())?;
    let mut first_error = None;
    for attempt in attempts
        .into_iter()
        .filter(|attempt| attempt.state == RequestState::Acting)
    {
        let result = async {
            let adapter = orch.operator_requests.consumer(KIND)?;
            let context = super::recover_claimed_request(
                orch,
                &attempt.authorization_event_id,
                &attempt.acceptance,
                adapter,
            )
            .await?;
            let act = accepted_act(context.acceptance())?;
            let recheck = context.recheck(orch).await;
            settle(orch, &context, &act, recheck).await
        }
        .await;
        if let Err(error) = result {
            first_error.get_or_insert(format!("attempt {}: {error}", attempt.id));
        }
    }
    first_error.map_or(Ok(()), Err)
}

async fn settle(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    act: &ProjectPreferencesAct,
    recheck: Result<(), String>,
) -> Result<(), String> {
    let outcome = match recheck {
        Err(why) => Err(NotSaved::Unavailable(why)),
        Ok(()) => apply(orch, context, act).await,
    };
    match outcome {
        Ok(()) => {
            announce(orch);
            Ok(())
        }
        Err(NotSaved::Unavailable(why)) => settle_unsaved(orch, context, act, why).await,
        Err(NotSaved::Retry(why)) => Err(why),
    }
}

async fn apply(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    act: &ProjectPreferencesAct,
) -> Result<(), NotSaved> {
    let acceptance = context.acceptance().clone();
    let claim = context.claim_id().to_string();
    let now = super::now();
    let db = orch.db.for_project(&act.project_key).await;
    let saved = db
        .exclusive(|conn| {
            let (act, acceptance, claim) = (act.clone(), acceptance.clone(), claim.clone());
            Box::pin(async move {
                let saved = preferences::save_conn(
                    conn,
                    &act.project_id,
                    act.from_revision,
                    &act.body,
                    acceptance.appearance.clone(),
                    now,
                )
                .await?;
                store::report_request_conn(
                    conn,
                    &acceptance.attempt_id,
                    &claim,
                    &receipt_id(&acceptance.attempt_id),
                    RequestAttemptOutcome::Done,
                    super::scrub_document(json!({
                        "evidence": {"preferences": {"revision": saved.revision}},
                        "builtCommit": null,
                    })),
                    true,
                    now,
                )
                .await?;
                Ok(())
            })
        })
        .await;
    match saved {
        Ok(()) => Ok(()),
        Err(DbError::Row(why)) => Err(NotSaved::Unavailable(why)),
        Err(other) => Err(NotSaved::Retry(other.to_string())),
    }
}

// WHY: A failed attempt reopens its request. When a direct save landed between acceptance and
// dispatch that card's base is gone, and recovery never revisits a settled attempt, so the
// failure and the closing commit together.
async fn settle_unsaved(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    act: &ProjectPreferencesAct,
    why: String,
) -> Result<(), String> {
    let now = super::now();
    let appearance = super::installation_appearance(orch, now)?;
    let attempt = context.acceptance().attempt_id.clone();
    let claim = context.claim_id().to_string();
    let project_id = act.project_id.clone();
    let report = super::scrub_document(json!({
        "evidence": {"phase": "before_save", "error": why},
        "builtCommit": null,
    }));
    let db = orch.db.for_project(&act.project_key).await;
    db.exclusive(move |conn| {
        let (attempt, claim, project_id) = (attempt.clone(), claim.clone(), project_id.clone());
        let (report, appearance) = (report.clone(), appearance.clone());
        Box::pin(async move {
            store::report_request_conn(
                conn,
                &attempt,
                &claim,
                &receipt_id(&attempt),
                RequestAttemptOutcome::Failed,
                report,
                true,
                now,
            )
            .await?;
            preferences::close_overtaken_conn(conn, &project_id, appearance, now).await
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    super::delivery::kick();
    Ok(())
}

#[async_trait]
impl RequestConsumer for ProjectPreferencesConsumer {
    fn kind(&self) -> &'static str {
        KIND
    }

    fn actor(&self) -> &'static str {
        ACTOR
    }

    async fn exclusion(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        Some(self.gate.clone().lock_owned().await)
    }

    async fn availability(&self, _: &Orchestrator) -> Result<(), String> {
        Ok(())
    }

    async fn facts(
        &self,
        orch: &Orchestrator,
        _request_id: Option<&str>,
        target: Option<&str>,
    ) -> Result<ActorFacts, String> {
        let act = decode_act(target)?;
        act.validate()?;
        unchanged(orch, &act).await?;
        Ok(ActorFacts {
            document: serde_json::to_value(ProjectPreferencesFacts { act })
                .map_err(|error| error.to_string())?,
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: None,
            upstream_contribution: None,
            upstream_contribution_open: None,
        })
    }

    // WHY: A changed revision is left to the save's own fence: a refusal here reopens the card
    // without reaching `settle`, which is what closes a card whose base is gone.
    async fn validate_snapshot(
        &self,
        _: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String> {
        accepted_act(acceptance)?.validate()
    }

    async fn contains_commits(
        &self,
        _: &Orchestrator,
        _: &str,
        _: &[String],
    ) -> Result<(), String> {
        Err("project_preferences has no commit requirements".into())
    }

    async fn executor_target(&self, _: &Orchestrator, _: &str) -> Result<ExecutorTarget, String> {
        Err("project_preferences names no executor".into())
    }

    async fn verify_report(
        &self,
        _: &Orchestrator,
        _: &AcceptedRequestContext,
        _: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        Err("a project_preferences outcome is recorded only in the transaction that saves the text or closes the card".into())
    }

    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        let act = accepted_act(context.acceptance())?;
        if let Err(error) = settle(orch, context, &act, Ok(())).await {
            tracing::warn!(attempt = %context.acceptance().attempt_id, %error, "project_preferences left for recovery");
        }
        Ok(())
    }
}
