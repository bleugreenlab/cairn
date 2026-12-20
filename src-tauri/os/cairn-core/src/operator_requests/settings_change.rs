use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::requests::{RequestAcceptance, RequestAttemptOutcome, SettingsChangeFacts};
use cairn_uri::SettingsSection;
use serde_json::{json, Value};

use super::registry::{ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer};
use super::AcceptedRequestContext;
use crate::internal::orchestrator::Orchestrator;
use crate::storage_settings::{self, BackupProposal};

pub(crate) async fn close_stale_document_drafts(orch: &Orchestrator) -> Result<(), String> {
    use cairn_common::requests::{RequestFilter, RequestKind, RequestState};
    use cairn_db::storage::requests as store;
    let workspace = crate::authorization::WORKSPACE_ID;
    let open = store::list_requests(
        &orch.db.local,
        workspace,
        &RequestFilter {
            kind: Some(RequestKind::SettingsChange),
            status: Some(RequestState::Open),
            ..RequestFilter::default()
        },
        None,
    )
    .await
    .map_err(|error| error.to_string())?;
    let sections: std::collections::BTreeSet<_> = open
        .iter()
        .filter_map(|request| {
            draft(request.target.as_deref())
                .ok()
                .map(|facts| facts.section)
        })
        .filter(|section| cairn_common::requests::document_settings_draft(*section))
        .collect();
    for section in sections {
        let (_, digest) = document_snapshot(orch, section)?;
        let address = format!("cairn://settings/{}", section.as_str());
        store::stale_settings_drafts(&orch.db.local, workspace, &address, &digest, super::now())
            .await
            .map_err(|error| error.to_string())?;
    }
    super::delivery::kick();
    Ok(())
}

pub fn approval_host() -> Option<String> {
    hostname::get()
        .ok()?
        .into_string()
        .ok()
        .filter(|name| !name.is_empty())
}

pub fn document_snapshot(
    orch: &Orchestrator,
    section: SettingsSection,
) -> Result<(Value, String), String> {
    use sha2::{Digest, Sha256};

    let settings = cairn_config::settings::load_settings_snapshot(&orch.config_dir)?;
    let value = document_value(settings, section)?;
    let bytes = serde_json::to_vec(&value).map_err(|error| error.to_string())?;
    Ok((value, format!("{:x}", Sha256::digest(bytes))))
}

fn document_value(
    settings: crate::models::Settings,
    section: SettingsSection,
) -> Result<Value, String> {
    serde_json::to_value(settings)
        .map_err(|error| error.to_string())?
        .get(section.as_str())
        .cloned()
        .ok_or_else(|| format!("Settings value missing: {}", section.as_str()))
}

fn document_diff(
    path: Vec<String>,
    from: Option<&Value>,
    to: Option<&Value>,
    changes: &mut Vec<cairn_common::requests::SettingsValueChange>,
) {
    use cairn_common::requests::{SettingsValueChange, SettingsValueChangeKind};
    if from == to {
        return;
    }
    if let (Some(Value::Object(from)), Some(Value::Object(to))) = (from, to) {
        for key in from
            .keys()
            .chain(to.keys())
            .collect::<std::collections::BTreeSet<_>>()
        {
            let mut child = path.clone();
            child.push(key.clone());
            document_diff(child, from.get(key), to.get(key), changes);
        }
        return;
    }
    if let (Some(Value::Array(from)), Some(Value::Array(to))) = (from, to) {
        for index in 0..from.len().max(to.len()) {
            let mut child = path.clone();
            child.push((index + 1).to_string());
            document_diff(child, from.get(index), to.get(index), changes);
        }
        return;
    }
    changes.push(SettingsValueChange {
        path,
        from: from.cloned().unwrap_or(Value::Null),
        to: to.cloned().unwrap_or(Value::Null),
        kind: match (from, to) {
            (None, _) => SettingsValueChangeKind::Added,
            (_, None) => SettingsValueChangeKind::Removed,
            _ => SettingsValueChangeKind::Changed,
        },
    });
}

struct DocumentProposal {
    diff: Vec<cairn_common::requests::SettingsValueChange>,
    section: SettingsSection,
    value: Value,
    from_digest: String,
    input: crate::models::UpdateSettings,
}

impl DocumentProposal {
    fn load(
        orch: &Orchestrator,
        section: SettingsSection,
        value: Value,
        from_digest: Option<&str>,
    ) -> Result<Self, String> {
        if !cairn_common::requests::document_settings_draft(section) {
            return Err("This workspace preference does not accept drafts".into());
        }
        if section == SettingsSection::Models
            && cairn_config::allotment::holds_retired_levels(&value)
        {
            return Err("`models` no longer takes numeric levels. Read cairn://models/ladder for the current schema.".into());
        }
        if super::scrub_document(value.clone()) != value {
            return Err("Remove credentials before proposing a settings change".into());
        }
        cairn_config::settings::with_settings_revision(&orch.config_dir, None, || {
            let (current, digest) = document_snapshot(orch, section)?;
            if from_digest.is_some_and(|expected| expected != digest) {
                return Err("Settings changed; read this section and propose again".into());
            }
            let patch = |value: Value| {
                serde_json::from_value::<crate::models::UpdateSettings>(
                    json!({ (section.as_str()): value }),
                )
                .map_err(|error| error.to_string())
            };
            let input = patch(value)?;
            orch.refuse_unserved_model_settings(&input, &orch.get_settings())?;
            let next = cairn_config::settings::preview_settings_update(
                &orch.config_dir,
                input,
                &orch.provider_names(),
            )?;
            let value = document_value(next, section)?;
            let input = patch(value.clone())?;
            let mut diff = Vec::new();
            document_diff(
                vec![section.as_str().into()],
                Some(&current),
                Some(&value),
                &mut diff,
            );
            Ok(Self {
                diff,
                section,
                value,
                from_digest: digest,
                input,
            })
        })
    }

    fn facts(
        self,
        proposer: cairn_common::identity::PrincipalRef,
        rationale: Option<String>,
        edited_by_operator: bool,
        revision: i64,
    ) -> SettingsChangeFacts {
        let summary = match self.diff.as_slice() {
            [] => format!("No changes to {}", self.section.as_str()),
            [change] => format!(
                "{} {}",
                match change.kind {
                    cairn_common::requests::SettingsValueChangeKind::Added => "Add",
                    cairn_common::requests::SettingsValueChangeKind::Changed => "Change",
                    cairn_common::requests::SettingsValueChangeKind::Removed => "Remove",
                },
                change.path.join(" › ")
            ),
            changes => format!("{} changes to {}", changes.len(), self.section.as_str()),
        };
        SettingsChangeFacts {
            section: self.section,
            value: self.value,
            diff: self.diff,
            from_digest: self.from_digest,
            summary,
            rationale,
            proposer,
            edited_by_operator,
            floor: cairn_common::identity::VerificationLevel::OperatorCredential,
            revision,
        }
    }

    async fn apply(self, orch: &Orchestrator) -> Result<(), String> {
        orch.with_embedding_settings_fence(self.input.embedding_model.is_some(), || {
            cairn_config::settings::with_settings_revision(&orch.config_dir, None, || {
                let (_, digest) = document_snapshot(orch, self.section)?;
                if digest != self.from_digest {
                    return Err("Settings changed; read this section and propose again".into());
                }
                orch.update_settings_under_fence(self.input).map(drop)
            })
        })
        .await
    }
}

struct DraftRevision {
    proposer: cairn_common::identity::PrincipalRef,
    rationale: Option<String>,
    edited_by_operator: bool,
    number: i64,
}

async fn proposed_facts(
    orch: &Orchestrator,
    section: SettingsSection,
    value: Value,
    from_digest: Option<&str>,
    revision: DraftRevision,
) -> Result<SettingsChangeFacts, String> {
    let DraftRevision {
        proposer,
        rationale,
        edited_by_operator,
        number: revision,
    } = revision;
    if section == SettingsSection::Storage {
        let storage = cairn_config::storage::load_saved_storage(&orch.config_dir);
        let proposal =
            BackupProposal::load(orch, value, from_digest.unwrap_or(storage.digest())).await?;
        return proposal.facts(proposer, rationale, edited_by_operator, revision);
    }
    Ok(
        DocumentProposal::load(orch, section, value, from_digest)?.facts(
            proposer,
            rationale,
            edited_by_operator,
            revision,
        ),
    )
}

pub fn validate_document_patch(
    orch: &Orchestrator,
    section: SettingsSection,
    value: Value,
) -> Result<Vec<cairn_common::requests::SettingsValueChange>, String> {
    DocumentProposal::load(orch, section, value, None).map(|proposal| proposal.diff)
}

pub async fn apply_with_grant(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
    section: SettingsSection,
    draft: &Value,
    from_digest: Option<&str>,
) -> Result<bool, String> {
    use crate::authorization::{authorize, normalize, resolve_actor, WORKSPACE_ID};

    if !cairn_common::requests::document_settings_draft(section) {
        return Ok(false);
    }
    let (value, _, _) = filing_payload(draft)?;
    let proposal = DocumentProposal::load(orch, section, value.clone(), from_digest)?;
    let Some(actor) = resolve_actor(orch, request).await else {
        return Ok(false);
    };
    let authority =
        normalize::workspace_settings_section_write(WORKSPACE_ID, section.as_str(), &value)
            .map_err(|error| error.0)?;
    if !authorize(&actor, &authority).await?.is_allowed() {
        return Ok(false);
    }
    proposal.apply(orch).await?;
    Ok(true)
}

fn filing_payload(payload: &Value) -> Result<(Value, Option<String>, bool), String> {
    let object = payload
        .as_object()
        .ok_or("Expected a settings draft object")?;
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "value" | "rationale" | "wait"))
    {
        return Err("A settings draft accepts only value, rationale, and wait".into());
    }
    let rationale = object
        .get("rationale")
        .map(|rationale| {
            rationale
                .as_str()
                .map(|rationale| super::scrub_text(rationale.to_owned()))
                .ok_or("Settings draft rationale must be text")
        })
        .transpose()?;
    let value = object
        .get("value")
        .cloned()
        .ok_or("mode=patch requires value")?;
    let wait = cairn_common::blocking_append::settings_filing_waits(payload)?;
    Ok((value, rationale, wait))
}

pub async fn propose(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
    section: SettingsSection,
    payload: &serde_json::Value,
    dry_run: bool,
) -> Result<Option<cairn_common::requests::FiledOperatorRequest>, String> {
    propose_against(orch, request, section, payload, dry_run, None).await
}

pub async fn propose_against(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
    section: SettingsSection,
    payload: &Value,
    dry_run: bool,
    from_digest: Option<&str>,
) -> Result<Option<cairn_common::requests::FiledOperatorRequest>, String> {
    use cairn_common::requests::{RequestContribution, RequestKind, RequestRequirements};
    use cairn_db::storage::requests as store;

    let (value, rationale, wait) = filing_payload(payload)?;
    let origin = super::origin(orch, request).await?;
    let facts = proposed_facts(
        orch,
        section,
        value,
        from_digest,
        DraftRevision {
            proposer: origin.principal.clone(),
            rationale: rationale.clone(),
            edited_by_operator: false,
            number: 1,
        },
    )
    .await?;
    if dry_run {
        return Ok(None);
    }
    let target = serde_json::to_string(&facts).map_err(|error| error.to_string())?;
    let contribution = RequestContribution {
        id: String::new(),
        request_id: String::new(),
        origin_uri: origin.uri,
        run_id: origin.run_id,
        principal: origin.principal,
        wake_destination: origin.home,
        owner_uri: origin.owner,
        answered_by_call: wait,
        rationale: rationale.unwrap_or_else(|| facts.summary.clone()),
        waiting: vec![],
        requirements: RequestRequirements::default(),
        minimum_target: None,
        normalized_target: json!({"filing": {"target": target}}),
        active: true,
        satisfied_by_attempt: None,
        withdrawal: None,
        created_at: 0,
        filer_appearance: None,
    };
    let mut filed = store::file_request(
        &orch.db.local,
        &store::NormalizedRequest {
            workspace_id: crate::authorization::WORKSPACE_ID.into(),
            kind: RequestKind::SettingsChange,
            target: Some(target),
            target_identity: format!("cairn://settings/{}", section.as_str()),
            coalescing_key: None,
            contribution,
        },
        super::now(),
    )
    .await
    .map_err(|error| error.to_string())?;
    crate::callback::delivery::note_effect_landed(None, None);
    super::delivery::kick();
    filed.request = super::require_request(orch, &filed.request.id).await?;
    Ok(Some(filed))
}

pub async fn revise(
    orch: &Orchestrator,
    id: &str,
    revision: i64,
    value: serde_json::Value,
) -> Result<cairn_common::requests::OperatorRequest, String> {
    use cairn_common::requests::{RequestKind, RequestState};
    use cairn_db::storage::requests as store;

    let current = super::require_request(orch, id).await?;
    if current.kind != RequestKind::SettingsChange
        || current.state != RequestState::Open
        || current.revision != revision
    {
        return Err("The open settings draft changed; read it again".into());
    }
    let prior = draft(current.target.as_deref())?;
    let destination_id = |draft: &serde_json::Value| {
        draft
            .pointer("/destination/id")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
    };
    if prior.section == SettingsSection::Storage
        && destination_id(&prior.value) != destination_id(&value)
    {
        return Err("A revised Backups draft must keep the same destination".into());
    }
    let facts = proposed_facts(
        orch,
        prior.section,
        value,
        Some(&prior.from_digest),
        DraftRevision {
            proposer: prior.proposer,
            rationale: prior.rationale,
            edited_by_operator: true,
            number: prior.revision + 1,
        },
    )
    .await?;
    let target = serde_json::to_string(&facts).map_err(|error| error.to_string())?;
    store::revise_settings_draft(&orch.db.local, &current.id, revision, target, super::now())
        .await
        .map_err(|error| error.to_string())?;
    super::delivery::kick();
    super::require_request(orch, &current.id).await
}

async fn validate_facts(orch: &Orchestrator, facts: &SettingsChangeFacts) -> Result<(), String> {
    if facts.section == SettingsSection::Storage {
        return BackupProposal::from_facts(orch, facts).await.map(drop);
    }
    let current = proposed_facts(
        orch,
        facts.section,
        facts.value.clone(),
        Some(&facts.from_digest),
        DraftRevision {
            proposer: facts.proposer.clone(),
            rationale: facts.rationale.clone(),
            edited_by_operator: facts.edited_by_operator,
            number: facts.revision,
        },
    )
    .await?;
    if current != *facts {
        return Err("The reviewed draft differs from the validated workspace preference".into());
    }
    Ok(())
}

struct SettingsChangeConsumer;

pub(crate) fn register(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(SettingsChangeConsumer))
}

pub(super) fn require_desktop(
    appearance: &cairn_common::identity::AppearanceSnapshot,
) -> Result<(), String> {
    if appearance.evidence().transport
        != cairn_common::identity::AppearanceTransport::AuthenticatedDesktop
    {
        return Err("Settings drafts can only be confirmed on the Cairn desktop".into());
    }
    Ok(())
}

pub(super) fn target_floor(
    target: Option<&str>,
) -> Result<cairn_common::identity::VerificationLevel, String> {
    Ok(draft(target)?.floor)
}

fn draft(target: Option<&str>) -> Result<SettingsChangeFacts, String> {
    serde_json::from_str(target.ok_or("The request has no settings draft")?)
        .map_err(|error| format!("Invalid settings draft: {error}"))
}

#[async_trait]
impl RequestConsumer for SettingsChangeConsumer {
    fn kind(&self) -> &'static str {
        "settings_change"
    }

    fn actor(&self) -> &'static str {
        "settings"
    }

    async fn availability(&self, _: &Orchestrator) -> Result<(), String> {
        Ok(())
    }

    async fn facts(
        &self,
        orch: &Orchestrator,
        _: Option<&str>,
        target: Option<&str>,
    ) -> Result<ActorFacts, String> {
        let draft = draft(target)?;
        validate_facts(orch, &draft).await?;
        Ok(ActorFacts {
            document: serde_json::to_value(draft).map_err(|error| error.to_string())?,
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

    async fn validate_snapshot(
        &self,
        orch: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String> {
        require_desktop(&acceptance.appearance)?;
        let draft = draft(acceptance.target.as_deref())?;
        validate_facts(orch, &draft).await?;
        super::meets_verification_floor(acceptance.kind, draft.floor, &acceptance.appearance, None)
    }

    async fn contains_commits(
        &self,
        _: &Orchestrator,
        _: &str,
        _: &[String],
    ) -> Result<(), String> {
        Err("A settings change has no commit requirements".into())
    }

    async fn executor_target(&self, _: &Orchestrator, _: &str) -> Result<ExecutorTarget, String> {
        Err("A settings change names no executor".into())
    }

    async fn verify_report(
        &self,
        _: &Orchestrator,
        _: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        Ok(report)
    }

    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        let acceptance = context.acceptance();
        let result = async {
            context.recheck(orch).await?;
            let frozen = draft(acceptance.target.as_deref())?;
            if frozen.section != SettingsSection::Storage {
                validate_facts(orch, &frozen).await?;
                return DocumentProposal::load(
                    orch,
                    frozen.section,
                    frozen.value,
                    Some(&frozen.from_digest),
                )?
                .apply(orch)
                .await;
            }
            let proposal =
                BackupProposal::from_facts(orch, &draft(acceptance.target.as_deref())?).await?;
            let act_type = proposal.act_type();
            storage_settings::apply(
                orch,
                &proposal.current,
                proposal.next,
                proposal.destination.as_ref(),
                acceptance.appearance.clone(),
                act_type,
            )
            .await
        }
        .await;
        let (outcome, document) = match result {
            Ok(()) => (
                RequestAttemptOutcome::Done,
                json!({
                    "applied": true,
                    "verificationMethod": acceptance.appearance.evidence().verification.method(),
                }),
            ),
            Err(error) => (RequestAttemptOutcome::Failed, json!({"error": error})),
        };
        context
            .report(
                orch,
                &format!("settings_change:{}", acceptance.attempt_id),
                ConsumerReport {
                    outcome,
                    document,
                    settled: true,
                    built_commit: None,
                },
            )
            .await
    }
}
