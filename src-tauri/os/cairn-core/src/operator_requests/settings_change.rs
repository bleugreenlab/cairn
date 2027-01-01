use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::requests::{
    RequestAcceptance, RequestAttemptOutcome, SectionAdapter, SettingsChangeFacts, SettingsProject,
};
use cairn_uri::SettingsSection;
use serde_json::{json, Value};

use crate::orchestrator::served_api::listener;

use super::registry::{ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer};
use super::AcceptedRequestContext;
use crate::channels::preferred_transport;
use crate::internal::orchestrator::Orchestrator;
use crate::orchestrator::identity::PublishFailure;
use crate::storage_settings::{self, BackupProposal};

mod project;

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
        let address = cairn_common::requests::settings_address(None, section);
        close_stale_settings_drafts(orch, workspace, &address, &digest).await?;
    }
    super::delivery::kick();
    Ok(())
}

pub async fn close_stale_github_drafts(orch: &Orchestrator) -> Result<(), String> {
    let (_, digest) = github_snapshot(orch).await?;
    close_stale_settings_drafts(
        orch,
        crate::authorization::WORKSPACE_ID,
        "cairn://settings/github",
        &digest,
    )
    .await?;
    super::delivery::kick();
    Ok(())
}

pub(crate) async fn close_stale_settings_drafts(
    orch: &Orchestrator,
    workspace: &str,
    address: &str,
    digest: &str,
) -> Result<(), String> {
    let at = super::now();
    let appearance = super::installation_appearance(orch, at)?;
    cairn_db::storage::requests::stale_settings_drafts(
        &orch.db.local,
        workspace,
        address,
        digest,
        at,
        appearance,
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn close_stale_account_drafts(orch: &Orchestrator) -> Result<(), String> {
    use cairn_common::requests::{RequestFilter, RequestKind, RequestState};
    use cairn_db::storage::requests as store;

    let open = store::list_requests(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        &RequestFilter {
            kind: Some(RequestKind::SettingsChange),
            status: Some(RequestState::Open),
            ..RequestFilter::default()
        },
        None,
    )
    .await
    .map_err(|error| error.to_string())?;
    let rows = account_draft_rows(orch)?;
    for request in open {
        if request.target_identity != "cairn://settings/accounts" {
            continue;
        }
        let frozen = draft(request.target.as_deref())?;
        let proposal = AccountsDraft::parse(frozen.value)?;
        if !matches!(proposal.changes(&rows), Ok((digest, _)) if digest == frozen.from_digest) {
            let at = super::now();
            let appearance = super::installation_appearance(orch, at)?;
            store::stale_account_draft(
                &orch.db.local,
                &request.id,
                request.revision,
                at,
                appearance,
            )
            .await
            .map_err(|error| error.to_string())?;
        }
    }
    super::delivery::kick();
    Ok(())
}

#[derive(Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountDraftRow {
    pub id: String,
    pub label: String,
    pub api_provider: crate::credentials::ApiProvider,
    pub auth_type: String,
}

pub fn account_draft_rows(orch: &Orchestrator) -> Result<Vec<AccountDraftRow>, String> {
    Ok(orch
        .provider_metadata()?
        .as_ref()
        .map(account_rows_in)
        .unwrap_or_default())
}

fn account_rows_in(metadata: &crate::credentials::ProviderMetadata) -> Vec<AccountDraftRow> {
    let mut accounts: Vec<_> = metadata
        .accounts
        .iter()
        .filter(|account| account.project_id.is_none())
        .collect();
    accounts.sort_by_key(|account| account.sort_order);
    accounts
        .into_iter()
        .map(|account| AccountDraftRow {
            id: account.id.clone(),
            label: account.label.clone(),
            api_provider: account.api_provider,
            auth_type: metadata.account_info(account).auth_type,
        })
        .collect()
}

pub fn accounts_from_digest<'a>(
    rows: &[AccountDraftRow],
    providers: impl IntoIterator<Item = &'a crate::credentials::ApiProvider>,
) -> Result<String, String> {
    use sha2::{Digest, Sha256};

    let projection = providers
        .into_iter()
        .map(|provider| {
            let ordered_rows = rows
                .iter()
                .filter(|row| row.api_provider == *provider)
                .map(|row| (&row.id, &row.label))
                .collect::<Vec<_>>();
            serde_json::to_string(provider).map(|key| (key, ordered_rows))
        })
        .collect::<Result<std::collections::BTreeMap<_, _>, _>>()
        .map_err(|error| error.to_string())?;
    let bytes = serde_json::to_vec(&projection).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub fn approval_host() -> Option<String> {
    hostname::get()
        .ok()?
        .into_string()
        .ok()
        .filter(|name| !name.is_empty())
}

pub async fn github_snapshot(orch: &Orchestrator) -> Result<(Value, String), String> {
    use sha2::{Digest, Sha256};

    let credentials = crate::github::credentials::get_github_credentials(&orch.db.local).await?;
    let value = serde_json::json!({
        "configured": credentials.app_id.is_some(),
        "authorized": credentials.app_authorized(),
        "app": credentials.app_slug,
        "installation": credentials.installation_id,
    });
    let serialized = serde_json::to_string_pretty(&value).map_err(|error| error.to_string())?;
    Ok((
        value,
        format!("{:x}", Sha256::digest(serialized.as_bytes())),
    ))
}

pub fn document_snapshot(
    orch: &Orchestrator,
    section: SettingsSection,
) -> Result<(Value, String), String> {
    use sha2::{Digest, Sha256};

    match SectionAdapter::from(section) {
        SectionAdapter::GitIdentities => {
            return crate::orchestrator::owned_workspace_settings::git_snapshot(orch);
        }
        SectionAdapter::EnabledProviders => return orch.provider_enablement_snapshot(),
        SectionAdapter::ServedApi => return listener::settings_snapshot(orch),
        SectionAdapter::Channels => return crate::channels::settings::settings_snapshot(orch),
        SectionAdapter::BuildServices => {
            return crate::orchestrator::owned_workspace_settings::build_snapshot(orch);
        }
        SectionAdapter::UnfencedExecutors => return crate::fleet::unfenced::snapshot(orch),
        SectionAdapter::Storage
        | SectionAdapter::Document
        | SectionAdapter::DirectOrReadOnly
        | SectionAdapter::Github
        | SectionAdapter::Accounts
        | SectionAdapter::Inference => {}
    }
    let value = if SectionAdapter::from(section) == SectionAdapter::Inference {
        let inference = cairn_config::settings::load_inference(&orch.config_dir);
        json!({
            "profiles": inference.profiles,
            "retiredLinkPresent": inference.retired_bginf_link,
        })
    } else {
        let settings = cairn_config::settings::load_settings_snapshot(&orch.config_dir)?;
        document_value(settings, section)?
    };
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

#[doc(hidden)]
pub fn document_diff(
    path: Vec<String>,
    from: Option<&Value>,
    to: Option<&Value>,
    changes: &mut Vec<cairn_common::requests::SettingsValueChange>,
) {
    use cairn_common::requests::{SettingsValueChange, SettingsValueChangeKind};
    if from == to {
        return;
    }
    let empty = serde_json::Map::new();
    let objects = match (from, to) {
        (Some(Value::Object(from)), Some(Value::Object(to))) => Some((from, to)),
        (None | Some(Value::Null), Some(Value::Object(to))) if !to.is_empty() => Some((&empty, to)),
        (Some(Value::Object(from)), None | Some(Value::Null)) if !from.is_empty() => {
            Some((from, &empty))
        }
        _ => None,
    };
    if let Some((from, to)) = objects {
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
    let argv = path.first().is_some_and(|key| key == "buildServices")
        && path
            .last()
            .is_some_and(|key| matches!(key.as_str(), "start" | "command" | "roundTrip"));
    if let (false, Some(Value::Array(from)), Some(Value::Array(to))) = (argv, from, to) {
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
        if SectionAdapter::from(section) != SectionAdapter::Document {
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
            project: None,
            config_digest: None,
            value: self.value,
            diff: self.diff,
            consequences: vec![],
            secret_slots: vec![],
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

fn provider_intent(
    value: &Value,
) -> Result<crate::orchestrator::settings::provider_enablement::ProviderEnablementIntent, String> {
    serde_json::from_value(value.clone()).map_err(|_| "Invalid provider enablement intent".into())
}

fn safe_display_text(text: &str) -> bool {
    !text.chars().any(|ch| {
        ch.is_control()
            || matches!(ch, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    })
}

fn safe_intent_text(value: &Value) -> bool {
    match value {
        Value::String(text) => safe_display_text(text),
        Value::Array(items) => items.iter().all(safe_intent_text),
        Value::Object(fields) => fields
            .iter()
            .all(|(key, value)| safe_display_text(key) && safe_intent_text(value)),
        _ => true,
    }
}

#[derive(Default, serde::Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
struct AccountsDraft {
    add: Vec<AccountAdd>,
    update: Vec<AccountUpdate>,
    remove: Vec<String>,
    order: Option<AccountOrder>,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AccountAdd {
    api_provider: crate::credentials::ApiProvider,
    label: String,
    auth: AccountAddAuth,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum AccountAddAuth {
    ApiKey,
    SignIn,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct AccountUpdate {
    id: String,
    label: String,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct AccountOrder {
    provider: crate::credentials::ApiProvider,
    ids: Vec<String>,
}

pub(super) fn bind_account_slots(
    facts: &SettingsChangeFacts,
    mut secrets: cairn_common::secret_slot::ConfirmationSecrets,
) -> Result<std::collections::BTreeMap<usize, zeroize::Zeroizing<String>>, String> {
    let draft = AccountsDraft::parse(facts.value.clone())?;
    let required: Vec<_> = draft
        .add
        .iter()
        .enumerate()
        .filter(|(_, add)| matches!(add.auth, AccountAddAuth::ApiKey))
        .map(|(index, _)| (index, format!("accountKey:{index}")))
        .collect();
    secrets.bind(
        &required
            .iter()
            .map(|(_, slot)| slot.clone())
            .collect::<Vec<_>>(),
    )?;
    required
        .into_iter()
        .map(|(index, slot)| {
            secrets
                .take(&slot)
                .map(|value| (index, value))
                .ok_or_else(|| "Required account key was not supplied".into())
        })
        .collect()
}

pub(super) fn accounts_sign_in_requested(facts: &SettingsChangeFacts) -> Result<bool, String> {
    Ok(AccountsDraft::parse(facts.value.clone())?
        .add
        .iter()
        .any(|add| matches!(add.auth, AccountAddAuth::SignIn)))
}

impl AccountsDraft {
    fn parse(value: Value) -> Result<Self, String> {
        refuse_accounts_auth_value(&value)?;
        let draft: Self = serde_json::from_value(value).map_err(|_| "Invalid Accounts draft")?;
        if draft
            .add
            .iter()
            .map(|add| &add.label)
            .chain(draft.update.iter().map(|update| &update.label))
            .any(|label| label.trim().is_empty() || label.chars().any(char::is_control))
        {
            return Err("Account labels must be nonempty and contain no control characters".into());
        }
        Ok(draft)
    }

    fn floor(&self) -> cairn_common::identity::VerificationLevel {
        use cairn_common::identity::VerificationLevel::OperatorCredential;
        use cairn_common::operator_floor::floor_for;

        let mut floor = OperatorCredential;
        let mut include = |command, args: Value| {
            floor = floor.max(floor_for(command, &args).unwrap_or(OperatorCredential));
        };
        for add in &self.add {
            match add.auth {
                AccountAddAuth::ApiKey => include(
                    "add_account",
                    json!({"apiProvider": add.api_provider, "label": add.label, "authType": "api_key"}),
                ),
                AccountAddAuth::SignIn => include(
                    "connect_provider_oauth",
                    json!({"apiProvider": add.api_provider}),
                ),
            }
        }
        for update in &self.update {
            include(
                "update_account",
                json!({"id": update.id, "label": update.label}),
            );
        }
        for id in &self.remove {
            include("remove_account", json!({"id": id}));
        }
        if let Some(order) = &self.order {
            include(
                "reorder_accounts",
                json!({"apiProvider": order.provider, "orderedIds": order.ids}),
            );
        }
        floor
    }

    fn changes(
        &self,
        rows: &[AccountDraftRow],
    ) -> Result<(String, Vec<cairn_common::requests::SettingsValueChange>), String> {
        use cairn_common::requests::{SettingsValueChange, SettingsValueChangeKind};
        use std::collections::{HashMap, HashSet};

        let by_id: HashMap<_, _> = rows.iter().map(|row| (row.id.as_str(), row)).collect();
        let mut touched = HashSet::new();
        let mut edited = HashSet::new();
        let mut diff = Vec::new();
        for add in &self.add {
            use crate::credentials::ApiProvider;
            let supported = match add.auth {
                AccountAddAuth::ApiKey => matches!(
                    add.api_provider,
                    ApiProvider::Anthropic
                        | ApiProvider::OpenAI
                        | ApiProvider::Google
                        | ApiProvider::OpenRouter
                        | ApiProvider::OpenCode
                        | ApiProvider::TypeSafe
                ),
                AccountAddAuth::SignIn => {
                    matches!(
                        add.api_provider,
                        ApiProvider::Anthropic | ApiProvider::OpenAI
                    )
                }
            };
            if !supported {
                return Err(
                    "This provider does not support the requested account authentication".into(),
                );
            }
            touched.insert(add.api_provider);
            diff.push(SettingsValueChange {
                path: vec!["add".into(), (diff.len() + 1).to_string()],
                kind: SettingsValueChangeKind::Added,
                from: Value::Null,
                to: json!(add),
            });
        }
        for update in &self.update {
            let row = by_id.get(update.id.as_str()).ok_or("Unknown account ID")?;
            if !edited.insert(update.id.as_str()) {
                return Err("An account cannot be updated or removed more than once".into());
            }
            touched.insert(row.api_provider);
            document_diff(
                vec!["label".into(), row.id.clone()],
                Some(&json!(row.label)),
                Some(&json!(update.label)),
                &mut diff,
            );
        }
        for id in &self.remove {
            let row = by_id.get(id.as_str()).ok_or("Unknown account ID")?;
            if !edited.insert(id.as_str()) {
                return Err("An account cannot be updated or removed more than once".into());
            }
            touched.insert(row.api_provider);
            diff.push(SettingsValueChange {
                path: vec!["remove".into(), row.id.clone()],
                kind: SettingsValueChangeKind::Removed,
                from: json!(row),
                to: Value::Null,
            });
        }
        if let Some(order) = &self.order {
            let before: Vec<_> = rows
                .iter()
                .filter(|row| row.api_provider == order.provider && !self.remove.contains(&row.id))
                .map(|row| row.id.as_str())
                .collect();
            let after: HashSet<_> = order.ids.iter().map(String::as_str).collect();
            if after.len() != order.ids.len()
                || after != before.iter().copied().collect()
                || self
                    .add
                    .iter()
                    .any(|add| add.api_provider == order.provider)
            {
                return Err("Order must contain each remaining account for its provider once, with no new accounts for that provider".into());
            }
            touched.insert(order.provider);
            document_diff(
                vec!["order".into()],
                Some(&json!(before)),
                Some(&json!(order.ids)),
                &mut diff,
            );
        }
        if diff.is_empty() {
            return Err("Accounts draft has no changes".into());
        }
        Ok((accounts_from_digest(rows, &touched)?, diff))
    }
}

#[doc(hidden)]
pub async fn recover_inline_settings_attempts(orch: &Orchestrator) -> Result<(), String> {
    use cairn_common::requests::{RequestKind, RequestState};
    use cairn_db::storage::requests as store;

    let attempts = store::unresolved_claims(&orch.db.local, RequestKind::SettingsChange)
        .await
        .map_err(|error| error.to_string())?;
    for attempt in attempts {
        if attempt.state != RequestState::Acting {
            continue;
        }
        let Ok(facts) = draft(attempt.acceptance.target.as_deref()) else {
            continue;
        };
        let message = match SectionAdapter::from(facts.section) {
            SectionAdapter::Accounts => "Account confirmation was interrupted. Check Accounts before trying again.",
            SectionAdapter::Github => "GitHub connection was interrupted. Check GitHub settings before trying again.",
            SectionAdapter::Channels if !facts.secret_slots.is_empty() => {
                "Settings confirmation was interrupted. Check saved settings and supply fresh input before trying again."
            }
            _ => continue,
        };
        let adapter = orch.operator_requests.consumer("settings_change")?;
        let context = super::recover_claimed_request(
            orch,
            &attempt.authorization_event_id,
            &attempt.acceptance,
            adapter,
        )
        .await?;
        context
            .report(
                orch,
                &format!("settings_change:{}", attempt.id),
                ConsumerReport {
                    outcome: RequestAttemptOutcome::Inconclusive,
                    document: json!({
                        "error": message,
                    }),
                    settled: true,
                    built_commit: None,
                },
            )
            .await?;
    }
    super::delivery::kick();
    Ok(())
}

pub(super) async fn dispatch_channel_secrets(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    facts: &SettingsChangeFacts,
    secrets: cairn_common::secret_slot::ConfirmationSecrets,
) -> Result<(), String> {
    let acceptance = context.acceptance();
    let result = async {
        context.recheck_claim(orch).await?;
        validate_facts(orch, facts).await?;
        crate::channels::settings::SettingsCandidate::load(
            orch,
            facts.value.clone(),
            Some(&facts.from_digest),
        )?
        .apply(orch, |slot| secrets.get(slot))
        .await
    }
    .await;
    drop(secrets);
    let verification = acceptance.appearance.evidence().verification.method();
    let (outcome, document) = match result {
        Ok(detail) => (
            RequestAttemptOutcome::Done,
            json!({"applied": true, "channelOutcome": detail, "verificationMethod": verification}),
        ),
        Err(error) => (
            RequestAttemptOutcome::Failed,
            json!({"error": error, "verificationMethod": verification}),
        ),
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
        .await?;
    super::delivery::kick();
    Ok(())
}

pub(super) async fn dispatch_account_edits(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    facts: &SettingsChangeFacts,
    keys: std::collections::BTreeMap<usize, zeroize::Zeroizing<String>>,
) -> Result<(), String> {
    let mut signed_in = std::collections::BTreeMap::new();
    let result: Result<(), AccountEditFailure> = async {
        context.recheck_claim(orch).await?;
        validate_facts(orch, facts).await?;
        let draft = AccountsDraft::parse(facts.value.clone())?;
        for (index, add) in draft.add.iter().enumerate() {
            if matches!(add.auth, AccountAddAuth::SignIn) {
                let id = sign_in_account(orch, context, add).await?;
                signed_in.insert(index, id);
            }
        }
        context.recheck_claim(orch).await?;
        apply_account_edits(orch, facts, keys, &signed_in)
    }
    .await;
    let result = result.map_err(|failure| {
        if failure.unconfirmed {
            return failure;
        }
        discard_sign_ins(orch, &signed_in, failure)
    });
    let (outcome, document) = match &result {
        Ok(()) => (RequestAttemptOutcome::Done, json!({"applied": true})),
        Err(failure) => (failure.outcome(), json!({"error": failure.message})),
    };
    context
        .report(
            orch,
            &format!("settings_change:{}", context.acceptance().attempt_id),
            ConsumerReport {
                outcome,
                document,
                settled: true,
                built_commit: None,
            },
        )
        .await?;
    super::delivery::kick();
    result.map_err(|failure| failure.message)
}

struct AccountEditFailure {
    message: String,
    unconfirmed: bool,
    partial: bool,
}

impl AccountEditFailure {
    fn outcome(&self) -> RequestAttemptOutcome {
        if self.unconfirmed || self.partial {
            RequestAttemptOutcome::Inconclusive
        } else {
            RequestAttemptOutcome::Failed
        }
    }

    fn left_behind(mut self, what: &str, labels: &[String]) -> Self {
        if !labels.is_empty() {
            self.partial = true;
            self.message = format!(
                "{what}: {}. Check Accounts before trying again. {}",
                labels.join(", "),
                self.message
            );
        }
        self
    }
}

impl From<String> for AccountEditFailure {
    fn from(message: String) -> Self {
        Self {
            message,
            unconfirmed: false,
            partial: false,
        }
    }
}

impl From<&str> for AccountEditFailure {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}

impl From<PublishFailure> for AccountEditFailure {
    fn from(failure: PublishFailure) -> Self {
        let unconfirmed = matches!(failure, PublishFailure::Unconfirmed(_));
        Self {
            message: failure.into(),
            unconfirmed,
            partial: false,
        }
    }
}

fn discard_sign_ins(
    orch: &Orchestrator,
    signed_in: &std::collections::BTreeMap<usize, String>,
    failure: AccountEditFailure,
) -> AccountEditFailure {
    let mut kept = Vec::new();
    for id in signed_in.values() {
        if let Err(error) = orch.remove_account(id) {
            tracing::warn!(%error, "Could not discard account from unsettled settings sign-in");
            kept.push(id.clone());
        }
    }
    failure.left_behind("These new sign-ins could not be removed", &kept)
}

#[derive(Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingAccountsSignIn {
    api_provider: crate::credentials::ApiProvider,
    login_id: String,
    manual_url: Option<String>,
}

pub(crate) type PendingAccountsSignIns =
    Arc<std::sync::Mutex<std::collections::HashMap<String, PendingAccountsSignIn>>>;

struct PublishedAccountSignIn {
    pending: PendingAccountsSignIns,
    request_ids: Vec<String>,
}

impl Drop for PublishedAccountSignIn {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.pending.lock() {
            for id in &self.request_ids {
                pending.remove(id);
            }
        }
    }
}

pub fn pending_accounts_sign_in(
    orch: &Orchestrator,
    request_id: &str,
) -> Result<Option<PendingAccountsSignIn>, String> {
    Ok(orch
        .pending_account_sign_ins
        .lock()
        .map_err(|_| "Could not read the active Accounts sign-in")?
        .get(request_id)
        .cloned())
}

async fn sign_in_account(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    add: &AccountAdd,
) -> Result<String, String> {
    use crate::credentials::{ApiProvider, RoutedProvider};
    use crate::orchestrator::account_events::{request_sign_in_settlement, SignInInitiator};
    use cairn_models::subscription::{SignInStart, SignInTarget};

    let (provider, backend) = match add.api_provider {
        ApiProvider::Anthropic => (RoutedProvider::Claude, "claude"),
        ApiProvider::OpenAI => (RoutedProvider::Codex, "codex"),
        _ => return Err("This provider does not support account sign-in".into()),
    };
    let settings = orch.get_settings();
    let mut enabled = settings.enabled_providers;
    if !enabled.iter().any(|key| key == backend) {
        enabled.push(backend.into());
        orch.update_settings(crate::models::UpdateSettings {
            expected_revision: Some(settings.revision),
            enabled_providers: Some(enabled),
            ..Default::default()
        })?;
    }
    orch.ensure_managed_cli_installed(backend).await?;
    context.recheck_claim(orch).await?;
    if !orch.provider_enabled(backend) {
        return Err("The provider was disabled during Accounts confirmation".into());
    }
    let acceptance = context.acceptance();
    let initiator = SignInInitiator::attributed(
        acceptance.operator.clone(),
        acceptance.appearance.clone(),
        Some(context.event_id().into()),
    )?;
    let reference = uuid::Uuid::new_v4().to_string();
    let started = orch
        .start_provider_sign_in_with_ref(
            reference.clone(),
            provider,
            SignInTarget::New,
            None,
            initiator,
        )
        .await
        .map_err(|error| {
            cairn_common::security::sanitize::clean_failure_text(error.recordable())
        })?;
    let pending = match started {
        SignInStart::Connected { account } if account.api_provider == add.api_provider => {
            return Ok(account.id);
        }
        SignInStart::Pending {
            sign_in_ref,
            open_url,
            ..
        } if sign_in_ref == reference => PendingAccountsSignIn {
            api_provider: add.api_provider,
            login_id: sign_in_ref,
            manual_url: open_url,
        },
        _ => return Err("Provider sign-in did not match the reviewed addition".into()),
    };
    let _publication = PublishedAccountSignIn {
        pending: orch.pending_account_sign_ins.clone(),
        request_ids: acceptance.request_ids.clone(),
    };
    {
        let mut current = orch
            .pending_account_sign_ins
            .lock()
            .map_err(|_| "Could not expose the active Accounts sign-in")?;
        for id in &acceptance.request_ids {
            current.insert(id.clone(), pending.clone());
        }
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(240);
    loop {
        if let Some(result) =
            request_sign_in_settlement(&orch.db.local, &reference, context.event_id(), provider)
                .await?
        {
            return result;
        }
        if tokio::time::Instant::now() >= deadline {
            orch.subscriptions().cancel_sign_in(orch, &reference);
            return Err("Provider sign-in timed out".into());
        }
        if let Err(error) = context.recheck_claim(orch).await {
            orch.subscriptions().cancel_sign_in(orch, &reference);
            return Err(error);
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

fn apply_account_edits(
    orch: &Orchestrator,
    facts: &SettingsChangeFacts,
    mut keys: std::collections::BTreeMap<usize, zeroize::Zeroizing<String>>,
    signed_in: &std::collections::BTreeMap<usize, String>,
) -> Result<(), AccountEditFailure> {
    use crate::credentials::ProviderAuth;

    let draft = AccountsDraft::parse(facts.value.clone())?;
    let edit = orch.account_edit_guard()?;
    let current = orch.provider_metadata()?;
    reviewed_account_edits(&draft, facts, signed_in, current.as_ref())?;
    let removed: Vec<_> = current
        .iter()
        .flat_map(|metadata| &metadata.accounts)
        .filter(|account| draft.remove.contains(&account.id))
        .cloned()
        .collect();
    if removed
        .iter()
        .any(|account| matches!(account.auth, ProviderAuth::AgyProfile { .. }))
    {
        return Err("Use isolated home cleanup to remove an Antigravity profile".into());
    }

    let mut added = Vec::new();
    for (index, add) in draft.add.iter().enumerate() {
        if matches!(add.auth, AccountAddAuth::ApiKey) {
            let mut key = keys.remove(&index).ok_or("Missing account key")?;
            added.push(Orchestrator::new_account(
                add.api_provider,
                add.label.clone(),
                ProviderAuth::ApiKey {
                    value: std::mem::take(&mut *key),
                },
                None,
            ));
        }
    }
    let added_ids: Vec<_> = added.iter().map(|account| account.id.clone()).collect();
    let mut sealed = Vec::new();
    let mut signed_out = Vec::new();
    let mut unsealed = Vec::new();
    let result = (|| -> Result<(), AccountEditFailure> {
        for account in added {
            sealed.push(orch.seal_provider_account(account, None)?);
        }
        for account in &removed {
            if matches!(account.auth, ProviderAuth::ClaudeProfile { .. }) {
                // WHY: releasing a home revokes its login before it can report a failure.
                signed_out.push(account.label.clone());
                orch.release_account_profile(&account.id)?;
            }
        }
        let leases: Vec<_> = removed
            .iter()
            .map(|account| (account.api_provider, account.id.clone()))
            .collect();
        orch.with_account_leases(&leases, || {
            orch.publish_account_rows(
                |metadata| {
                    reviewed_account_edits(&draft, facts, signed_in, Some(metadata))?;
                    let mut slots = Vec::new();
                    for account in &metadata.accounts {
                        if draft.remove.contains(&account.id) {
                            if let Some(slot) = orch.account_slot(account)? {
                                slots.push((account.label.clone(), slot));
                            }
                        }
                    }
                    let mut sealed = sealed.iter();
                    for (index, add) in draft.add.iter().enumerate() {
                        match add.auth {
                            AccountAddAuth::SignIn => {
                                let id = signed_in
                                    .get(&index)
                                    .ok_or("Missing provider sign-in result")?;
                                if !metadata.accounts.iter().any(|account| {
                                    account.id == *id
                                        && account.api_provider == add.api_provider
                                        && account.project_id.is_none()
                                }) {
                                    return Err("The signed-in account no longer matches the reviewed addition".into());
                                }
                                Orchestrator::set_account_label(metadata, id, add.label.clone())?;
                            }
                            AccountAddAuth::ApiKey => {
                                let sealed = sealed.next().ok_or("Missing account key")?;
                                Orchestrator::append_account(metadata, sealed.account.clone());
                            }
                        }
                    }
                    for update in &draft.update {
                        Orchestrator::set_account_label(
                            metadata,
                            &update.id,
                            update.label.clone(),
                        )?;
                    }
                    for id in &draft.remove {
                        Orchestrator::unlink_account(metadata, id)?;
                    }
                    if let Some(order) = &draft.order {
                        Orchestrator::set_account_order(metadata, order.provider, &order.ids);
                    }
                    for (label, slot) in &slots {
                        orch.remove_account_slot(slot)?;
                        unsealed.push(label.clone());
                    }
                    Ok(())
                },
                |metadata| account_edits_landed(&draft, &added_ids, signed_in, metadata),
            )
            .map_err(AccountEditFailure::from)
        })
    })();
    drop(edit);
    if let Err(mut failure) = result {
        if !failure.unconfirmed {
            for (account, id) in sealed.iter().zip(&added_ids) {
                if let Err(error) = orch.discard_sealed_account(account) {
                    tracing::warn!(account = %id, %error, "Could not discard an unused provider key");
                }
            }
        }
        if !signed_out.is_empty() || !unsealed.is_empty() {
            orch.account_changes_committed(&[]);
        }
        signed_out.append(&mut unsealed);
        failure = failure.left_behind("These accounts may already be signed out", &signed_out);
        return Err(failure);
    }
    orch.account_changes_committed(&draft.remove);
    Ok(())
}

fn reviewed_account_edits(
    draft: &AccountsDraft,
    facts: &SettingsChangeFacts,
    signed_in: &std::collections::BTreeMap<usize, String>,
    metadata: Option<&crate::credentials::ProviderMetadata>,
) -> Result<(), String> {
    let mut baseline = metadata.map(account_rows_in).unwrap_or_default();
    baseline.retain(|row| !signed_in.values().any(|id| *id == row.id));
    let (digest, diff) = draft.changes(&baseline)?;
    if digest != facts.from_digest || diff != facts.diff {
        return Err("Provider accounts changed; review a fresh draft".into());
    }
    Ok(())
}

// WHY: the metadata file is replaced whole, so one reviewed row shows whether all of them
// landed. An added ID is unique to this act; labels can also change through another edit.
fn account_edits_landed(
    draft: &AccountsDraft,
    added: &[String],
    signed_in: &std::collections::BTreeMap<usize, String>,
    metadata: &crate::credentials::ProviderMetadata,
) -> bool {
    let find = |id: &str| metadata.accounts.iter().find(|account| account.id == id);
    if !added.is_empty() {
        return added.iter().any(|id| find(id).is_some());
    }
    if !draft.remove.is_empty() {
        return draft.remove.iter().all(|id| find(id).is_none());
    }
    let labelled = |id: &str, label: &str| find(id).is_some_and(|account| account.label == label);
    let ordered = draft.order.as_ref().is_none_or(|order| {
        order.ids.iter().enumerate().all(|(index, id)| {
            find(id).is_some_and(|account| usize::try_from(account.sort_order) == Ok(index))
        })
    });
    ordered
        && draft
            .update
            .iter()
            .all(|update| labelled(&update.id, &update.label))
        && signed_in
            .iter()
            .all(|(index, id)| labelled(id, &draft.add[*index].label))
}

#[derive(Clone)]
struct DraftRevision {
    proposer: cairn_common::identity::PrincipalRef,
    rationale: Option<String>,
    edited_by_operator: bool,
    number: i64,
}

fn account_proposed_facts(
    rows: &[AccountDraftRow],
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
    let proposal = AccountsDraft::parse(value)?;
    let (digest, diff) = proposal.changes(rows)?;
    if from_digest.is_some_and(|expected| expected != digest) {
        return Err("Provider accounts changed; read Accounts and propose again".into());
    }
    Ok(SettingsChangeFacts {
        section: SettingsSection::Accounts,
        project: None,
        config_digest: None,
        value: serde_json::to_value(&proposal).map_err(|error| error.to_string())?,
        summary: format!("{} changes to provider accounts", diff.len()),
        diff,
        consequences: vec![],
        secret_slots: vec![],
        from_digest: digest,
        rationale,
        proposer,
        edited_by_operator,
        floor: proposal.floor(),
        revision,
    })
}

async fn proposed_facts(
    orch: &Orchestrator,
    project: Option<&SettingsProject>,
    section: SettingsSection,
    value: Value,
    from_digest: Option<&str>,
    revision: DraftRevision,
) -> Result<SettingsChangeFacts, String> {
    use crate::orchestrator::owned_workspace_settings::{self, WorkspacePreview};
    use cairn_common::requests::{SettingsValueChange, SettingsValueChangeKind};

    if let Some(project) = project {
        return project::facts(orch, project, section, value, from_digest, revision).await;
    }

    let adapter = SectionAdapter::from(section);
    if adapter.is_owned()
        && (!safe_intent_text(&value)
            || revision
                .rationale
                .as_deref()
                .is_some_and(|text| !safe_display_text(text)))
    {
        return Err("Settings drafts must not contain control characters".into());
    }
    let facts = |value,
                 from_digest,
                 diff: Vec<SettingsValueChange>,
                 consequences,
                 secret_slots,
                 requires_luv,
                 summary: &str| SettingsChangeFacts {
        section,
        project: None,
        config_digest: None,
        value,
        from_digest,
        summary: summary.into(),
        diff,
        consequences,
        secret_slots,
        rationale: revision.rationale.clone(),
        proposer: revision.proposer.clone(),
        edited_by_operator: revision.edited_by_operator,
        floor: if requires_luv {
            cairn_common::identity::VerificationLevel::LocalUserVerification
        } else {
            cairn_common::identity::VerificationLevel::OperatorCredential
        },
        revision: revision.number,
    };
    let snapshot_diff = |before: &Value, after: &Value| {
        let mut diff = Vec::new();
        document_diff(
            vec![section.as_str().into()],
            Some(before),
            Some(after),
            &mut diff,
        );
        diff
    };
    let workspace = |value, preview: WorkspacePreview, summary: &str| {
        facts(
            value,
            preview.from_digest,
            snapshot_diff(&preview.before, &preview.after),
            preview.consequences,
            vec![],
            preview.requires_luv,
            summary,
        )
    };
    let rows = |rows: Vec<(Vec<String>, Option<Value>, Option<Value>)>| {
        rows.into_iter()
            .map(|(path, from, to)| SettingsValueChange {
                path,
                kind: match (&from, &to) {
                    (None, _) => SettingsValueChangeKind::Added,
                    (_, None) => SettingsValueChangeKind::Removed,
                    _ => SettingsValueChangeKind::Changed,
                },
                from: from.unwrap_or(Value::Null),
                to: to.unwrap_or(Value::Null),
            })
            .collect()
    };

    match adapter {
        SectionAdapter::Accounts => {
            account_proposed_facts(&account_draft_rows(orch)?, value, from_digest, revision)
        }
        SectionAdapter::Storage => {
            let storage = cairn_config::storage::load_saved_storage(&orch.config_dir);
            BackupProposal::load(orch, value, from_digest.unwrap_or(storage.digest()))
                .await?
                .facts(
                    revision.proposer,
                    revision.rationale,
                    revision.edited_by_operator,
                    revision.number,
                )
        }
        SectionAdapter::Document => Ok(DocumentProposal::load(orch, section, value, from_digest)?
            .facts(
                revision.proposer,
                revision.rationale,
                revision.edited_by_operator,
                revision.number,
            )),
        SectionAdapter::Inference => {
            let (current, digest) = document_snapshot(orch, section)?;
            if from_digest.is_some_and(|expected| expected != digest) {
                return Err("Settings changed; read this section and propose again".into());
            }
            let next = cairn_config::inference::parse_settings_update(&value)?;
            let diff = snapshot_diff(
                &current,
                &json!({"profiles": next.profiles, "retiredLinkPresent": false}),
            );
            let summary = if diff.is_empty() {
                "No changes to inference declarations"
            } else if current["retiredLinkPresent"].as_bool() == Some(true) {
                "Save inference declarations and remove the retired inference link"
            } else {
                "Update inference profile declarations"
            };
            Ok(facts(
                json!({"profiles": next.profiles}),
                digest,
                diff,
                vec![],
                vec![],
                false,
                summary,
            ))
        }
        SectionAdapter::ServedApi => {
            let candidate = listener::SettingsCandidate::load(orch, value, from_digest).await?;
            Ok(facts(
                candidate.value,
                candidate.from_digest,
                rows(candidate.diff),
                candidate.consequences,
                vec![],
                candidate.requires_luv,
                "Change the Served API listener",
            ))
        }
        SectionAdapter::Channels => {
            let candidate =
                crate::channels::settings::SettingsCandidate::load(orch, value, from_digest)?;
            Ok(SettingsChangeFacts {
                config_digest: Some(candidate.config_digest),
                ..facts(
                    candidate.value,
                    candidate.from_digest,
                    rows(candidate.diff),
                    candidate.consequences,
                    candidate.secret_slots,
                    candidate.requires_luv,
                    "Update channel settings",
                )
            })
        }
        SectionAdapter::BuildServices => {
            let preview = owned_workspace_settings::preview_build(orch, &value, from_digest)?;
            Ok(workspace(value, preview, "Update build services"))
        }
        SectionAdapter::UnfencedExecutors => {
            let candidate = crate::fleet::unfenced::candidate(orch, &value, from_digest).await?;
            Ok(workspace(
                candidate.value,
                candidate.preview,
                &candidate.summary,
            ))
        }
        SectionAdapter::GitIdentities => {
            let preview = owned_workspace_settings::preview_git(orch, &value, from_digest)?;
            Ok(workspace(value, preview, "Update Git identities"))
        }
        SectionAdapter::EnabledProviders => {
            let candidate = orch.preview_provider_enablement(&provider_intent(&value)?)?;
            if from_digest.is_some_and(|expected| expected != candidate.digest) {
                return Err("Settings changed; read this section and propose again".into());
            }
            Ok(workspace(
                value,
                WorkspacePreview {
                    from_digest: candidate.digest,
                    before: candidate.before,
                    after: candidate.after,
                    consequences: candidate.consequences,
                    requires_luv: false,
                },
                "Change enabled providers",
            ))
        }
        SectionAdapter::Github => {
            if value != json!({"connect": true}) {
                return Err("A GitHub connection draft requires exactly {connect: true}".into());
            }
            let (current, digest) = github_snapshot(orch).await?;
            if from_digest.is_some_and(|expected| expected != digest) {
                return Err("GitHub settings changed since this draft was proposed".into());
            }
            if current["authorized"] == json!(true) {
                return Err("The GitHub App is already authorized".into());
            }
            let mut diff = Vec::new();
            document_diff(
                vec!["authorized".into()],
                current.get("authorized"),
                Some(&json!(true)),
                &mut diff,
            );
            Ok(facts(
                value,
                digest,
                diff,
                vec![],
                vec![],
                false,
                "Connect GitHub",
            ))
        }
        SectionAdapter::DirectOrReadOnly => {
            Err("This settings section does not accept drafts".into())
        }
    }
}

pub async fn preview_owned_patch(
    orch: &Orchestrator,
    section: SettingsSection,
    value: Value,
    digest: &str,
    proposer: cairn_common::identity::PrincipalRef,
) -> Result<SettingsChangeFacts, String> {
    if !cairn_common::requests::owned_settings_draft(section) {
        return Err("This section does not have an owned draft adapter".into());
    }
    proposed_facts(
        orch,
        None,
        section,
        value,
        Some(digest),
        DraftRevision {
            proposer,
            rationale: None,
            edited_by_operator: false,
            number: 1,
        },
    )
    .await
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

    if SectionAdapter::from(section) != SectionAdapter::Document {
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

pub fn accounts_patch_baseline(orch: &Orchestrator, value: Value) -> Result<String, String> {
    AccountsDraft::parse(value)?
        .changes(&account_draft_rows(orch)?)
        .map(|(digest, _)| digest)
}

pub fn refuse_accounts_auth_value(payload: &Value) -> Result<(), String> {
    fn contains_auth_value(value: &Value) -> bool {
        match value {
            Value::Object(fields) => {
                fields.contains_key("authValue") || fields.values().any(contains_auth_value)
            }
            Value::Array(values) => values.iter().any(contains_auth_value),
            _ => false,
        }
    }

    if contains_auth_value(payload) {
        return Err("The operator enters the key on the card; omit authValue.".into());
    }
    Ok(())
}

fn filing_payload(payload: &Value) -> Result<(Value, Option<String>, bool), String> {
    let object = payload
        .as_object()
        .ok_or("Expected a settings draft object")?;
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "value" | "rationale" | "wait" | "fromDigest"))
    {
        return Err("A settings draft accepts only value, rationale, wait, and fromDigest".into());
    }
    let rationale = object
        .get("rationale")
        .map(|rationale| {
            rationale
                .as_str()
                .ok_or("Settings draft rationale must be text")
                .and_then(|text| {
                    if !safe_display_text(text) {
                        return Err("Settings draft rationale must not contain control characters");
                    }
                    Ok(super::scrub_text(text.to_owned()))
                })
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
    let input = prepare_draft(orch, request, None, section, payload, from_digest).await?;
    file_draft(orch, input, dry_run).await
}

pub async fn propose_for_project(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
    project: &str,
    section: SettingsSection,
    payload: &Value,
    dry_run: bool,
) -> Result<Option<cairn_common::requests::FiledOperatorRequest>, String> {
    let project = preferred_transport::by_key(orch, project).await?.project;
    let input = prepare_draft(orch, request, Some(&project), section, payload, None).await?;
    file_draft(orch, input, dry_run).await
}

async fn file_draft(
    orch: &Orchestrator,
    input: cairn_db::storage::requests::NormalizedRequest,
    dry_run: bool,
) -> Result<Option<cairn_common::requests::FiledOperatorRequest>, String> {
    if dry_run {
        return Ok(None);
    }
    let mut filed = cairn_db::storage::requests::file_request(&orch.db.local, &input, super::now())
        .await
        .map_err(|error| error.to_string())?;
    crate::callback::delivery::note_effect_landed(None, None);
    super::delivery::kick();
    filed.request = super::require_request(orch, &filed.request.id).await?;
    Ok(Some(filed))
}

async fn prepare_draft(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
    project: Option<&SettingsProject>,
    section: SettingsSection,
    payload: &Value,
    from_digest: Option<&str>,
) -> Result<cairn_db::storage::requests::NormalizedRequest, String> {
    use cairn_common::requests::{RequestContribution, RequestKind, RequestRequirements};
    use cairn_db::storage::requests as store;

    if section == SettingsSection::Accounts {
        refuse_accounts_auth_value(payload)?;
    }
    let (value, rationale, wait) = filing_payload(payload)?;
    let supplied_digest = payload
        .get("fromDigest")
        .map(|digest| {
            digest
                .as_str()
                .filter(|digest| !digest.is_empty())
                .ok_or("fromDigest must be the digest from the settings read")
        })
        .transpose()?;
    if from_digest
        .zip(supplied_digest)
        .is_some_and(|(expected, supplied)| expected != supplied)
    {
        return Err("The supplied settings digest differs from the workspace revision".into());
    }
    let destination_edit = section == SettingsSection::Storage
        && (value.get("destination").is_some() || value.get("destinationRemove").is_some());
    if destination_edit && supplied_digest.is_none() {
        return Err("Read cairn://settings/storage and supply its digest as fromDigest".into());
    }
    let from_digest = supplied_digest.or(from_digest);

    let origin = super::origin(orch, request).await?;
    let facts = proposed_facts(
        orch,
        project,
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
        filer_appearance: Some(origin.appearance),
    };
    Ok(store::NormalizedRequest {
        workspace_id: crate::authorization::WORKSPACE_ID.into(),
        kind: RequestKind::SettingsChange,
        target: Some(target),
        target_identity: facts.address(),
        coalescing_key: None,
        contribution,
    })
}

pub async fn propose_batch(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
    drafts: &[(SettingsSection, Value, &String)],
    dry_run: bool,
) -> Result<Vec<cairn_common::requests::FiledOperatorRequest>, String> {
    let mut inputs = Vec::with_capacity(drafts.len());
    for (section, payload, digest) in drafts {
        let input = prepare_draft(orch, request, None, *section, payload, Some(digest)).await?;
        if input.contribution.answered_by_call {
            return Err("To wait for confirmation, write to the section address".into());
        }
        inputs.push(input);
    }
    if dry_run || inputs.is_empty() {
        return Ok(Vec::new());
    }
    let mut filed =
        cairn_db::storage::requests::file_settings_drafts(&orch.db.local, inputs, super::now())
            .await
            .map_err(|error| error.to_string())?;
    crate::callback::delivery::note_effect_landed(None, None);
    super::delivery::kick();
    for draft in &mut filed {
        draft.request = super::require_request(orch, &draft.request.id).await?;
    }
    Ok(filed)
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
    if prior.section == SettingsSection::Accounts {
        refuse_accounts_auth_value(&value)?;
    }
    let destination_identity = |draft: &serde_json::Value| {
        (
            draft.pointer("/destination/id").cloned(),
            draft.get("destinationRemove").cloned(),
        )
    };
    if prior.section == SettingsSection::Storage
        && destination_identity(&prior.value) != destination_identity(&value)
    {
        return Err("A revised Backups draft must keep the same destination".into());
    }
    let revision_info = DraftRevision {
        proposer: prior.proposer.clone(),
        rationale: prior.rationale.clone(),
        edited_by_operator: true,
        number: prior.revision + 1,
    };
    let facts = if prior.section == SettingsSection::Accounts {
        let rows = account_draft_rows(orch)?;
        account_proposed_facts(
            &rows,
            prior.value,
            Some(&prior.from_digest),
            revision_info.clone(),
        )?;
        account_proposed_facts(&rows, value, None, revision_info)?
    } else {
        proposed_facts(
            orch,
            prior.project.as_ref(),
            prior.section,
            value,
            Some(&prior.from_digest),
            revision_info,
        )
        .await?
    };
    let target = serde_json::to_string(&facts).map_err(|error| error.to_string())?;
    store::revise_settings_draft(&orch.db.local, &current.id, revision, target, super::now())
        .await
        .map_err(|error| error.to_string())?;
    super::delivery::kick();
    super::require_request(orch, &current.id).await
}

async fn validate_facts(orch: &Orchestrator, facts: &SettingsChangeFacts) -> Result<(), String> {
    if SectionAdapter::from(facts.section) == SectionAdapter::Storage {
        return BackupProposal::from_facts(orch, facts).await.map(drop);
    }
    let mut current = proposed_facts(
        orch,
        facts.project.as_ref(),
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
    // WHY: a draft filed by an earlier version has no `config_digest`; `from_digest` already
    // proved its baseline, so the missing cleanup field must not refuse the operator.
    if facts.config_digest.is_none() {
        current.config_digest = None;
    }
    if current != *facts {
        return Err("The reviewed draft differs from the validated workspace preference".into());
    }
    Ok(())
}

pub(crate) type PendingGitHubConnections =
    Arc<std::sync::Mutex<std::collections::HashMap<String, PendingGitHubConnect>>>;

pub(crate) struct PendingGitHubConnect {
    request_ids: Vec<String>,
    url: String,
    callback: Option<tokio::sync::oneshot::Sender<GitHubBrowserReturn>>,
}

struct GitHubBrowserReturn {
    code: Option<String>,
    result: tokio::sync::oneshot::Sender<Result<(), String>>,
}

struct PublishedGitHubConnect {
    pending: PendingGitHubConnections,
    state: String,
}

impl Drop for PublishedGitHubConnect {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.pending.lock() {
            pending.remove(&self.state);
        }
    }
}

pub fn pending_github_connect(orch: &Orchestrator, request_id: &str) -> Option<String> {
    orch.pending_github_connect
        .lock()
        .ok()?
        .values()
        .find(|pending| {
            pending.callback.is_some() && pending.request_ids.iter().any(|id| id == request_id)
        })
        .map(|pending| pending.url.clone())
}

pub async fn return_github_connect(
    orch: &Orchestrator,
    state: &str,
    code: String,
) -> Result<(), String> {
    let callback = orch
        .pending_github_connect
        .lock()
        .map_err(|_| "Could not read the active GitHub connection")?
        .get_mut(state)
        .and_then(|pending| pending.callback.take())
        .ok_or("This GitHub connection is no longer active")?;
    let (result, returned) = tokio::sync::oneshot::channel();
    callback
        .send(GitHubBrowserReturn {
            code: Some(code),
            result,
        })
        .map_err(|_| "This GitHub connection is no longer active")?;
    returned
        .await
        .map_err(|_| "GitHub connection was interrupted")?
}

pub async fn cancel_github_connect(orch: &Orchestrator, request_id: &str) -> Result<(), String> {
    let callback = orch
        .pending_github_connect
        .lock()
        .map_err(|_| "Could not read the active GitHub connection")?
        .values_mut()
        .find(|pending| pending.request_ids.iter().any(|id| id == request_id))
        .and_then(|pending| pending.callback.take())
        .ok_or("This GitHub connection is no longer waiting for authorization")?;
    let (result, returned) = tokio::sync::oneshot::channel();
    callback
        .send(GitHubBrowserReturn { code: None, result })
        .map_err(|_| "This GitHub connection is no longer active".to_string())?;
    returned
        .await
        .map_err(|_| "GitHub connection was interrupted")?
}

async fn connect_github(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    facts: &SettingsChangeFacts,
) -> Result<(), String> {
    connect_github_with(
        orch,
        context,
        facts,
        crate::github::manifest::start_github_connect(orch),
        |code| async move { crate::github::manifest::complete_manifest_flow(&code).await },
        std::time::Duration::from_secs(240),
    )
    .await
}

#[doc(hidden)]
pub async fn connect_github_with<S, E, F>(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    facts: &SettingsChangeFacts,
    setup: S,
    exchange: E,
    timeout: std::time::Duration,
) -> Result<(), String>
where
    S: std::future::Future<Output = Result<String, String>>,
    E: FnOnce(String) -> F,
    F: std::future::Future<Output = Result<crate::github::manifest::ManifestResponse, String>>,
{
    let mut response = None;
    let result = async {
        use crate::github::manifest;

        context.recheck_claim(orch).await?;
        validate_facts(orch, facts).await?;
        let state = uuid::Uuid::new_v4().to_string();
        let mut url = url::Url::parse(&setup.await?).map_err(|error| error.to_string())?;
        url.query_pairs_mut().append_pair("state", &state);
        let (callback, mut browser_return) = tokio::sync::oneshot::channel();
        let publication = PublishedGitHubConnect {
            pending: orch.pending_github_connect.clone(),
            state: state.clone(),
        };
        {
            let mut pending = publication
                .pending
                .lock()
                .map_err(|_| "Could not publish the active GitHub connection")?;
            if !pending.is_empty() {
                return Err("A GitHub connection is already in progress".into());
            }
            pending.insert(
                state,
                PendingGitHubConnect {
                    request_ids: context.acceptance().request_ids.clone(),
                    url: url.into(),
                    callback: Some(callback),
                },
            );
        }

        let deadline = tokio::time::Instant::now() + timeout;
        let returned = loop {
            context.recheck_claim(orch).await?;
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => return Err("GitHub connection timed out".into()),
                returned = &mut browser_return => break returned.map_err(|_| "GitHub connection was interrupted")?,
                _ = tokio::time::sleep(std::time::Duration::from_millis(250)) => {}
            }
        };
        response = Some((returned.result, returned.code.is_none()));
        let Some(code) = returned.code else {
            return Err("GitHub connection was cancelled".into());
        };
        let credentials = tokio::time::timeout_at(deadline, exchange(code))
            .await
            .map_err(|_| "GitHub connection timed out")??;
        context.recheck_claim(orch).await?;
        validate_facts(orch, facts).await?;
        manifest::store_manifest_credentials(orch, credentials).await?;
        if github_snapshot(orch).await?.0["authorized"] != json!(true) {
            return Err("The GitHub App is not authorized".into());
        }
        Ok(())
    }
    .await;
    let settlement = report_settings_result(orch, context, result.clone(), None).await;
    if let Some((response, cancelled)) = response {
        let acknowledged = settlement.as_ref().map(|_| ()).map_err(|_| {
            "GitHub result could not be recorded. Check GitHub settings before trying again."
                .to_string()
        });
        let _ = response.send(acknowledged.and(if cancelled { Ok(()) } else { result }));
    }
    settlement
}

struct SettingsChangeConsumer;

pub(crate) fn register(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(SettingsChangeConsumer))
}

pub(super) fn require_desktop(
    appearance: &cairn_common::identity::AppearanceSnapshot,
) -> Result<(), String> {
    if !appearance.carries_operator_verification() {
        return Err("Settings drafts can only be confirmed on the Cairn desktop, or signed from an enrolled device".into());
    }
    Ok(())
}

pub(super) fn target_floor(
    target: Option<&str>,
) -> Result<cairn_common::identity::VerificationLevel, String> {
    let facts = draft(target)?;
    if facts.section == SettingsSection::Accounts {
        let current = AccountsDraft::parse(facts.value)?.floor();
        return Ok(facts.floor.max(current));
    }
    Ok(facts.floor)
}

#[doc(hidden)]
pub fn draft(target: Option<&str>) -> Result<SettingsChangeFacts, String> {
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
        if draft.section == SettingsSection::Accounts {
            return Err("Accounts drafts require dedicated desktop confirmation".into());
        }
        if !draft.secret_slots.is_empty() {
            return Err("Enter the required credentials when confirming this draft".into());
        }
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
        let frozen = draft(acceptance.target.as_deref())?;
        let adapter = SectionAdapter::from(frozen.section);
        if adapter == SectionAdapter::Github {
            let orch = orch.clone();
            let context = context.clone();
            // WHY: Request delivery is serial; a browser wait must not hold the outbox.
            cairn_common::task::spawn(async move {
                if let Err(error) = connect_github(&orch, &context, &frozen).await {
                    tracing::warn!(attempt = %context.acceptance().attempt_id, %error, "GitHub request report failed");
                }
                super::delivery::kick();
            });
            return Ok(());
        }
        let mut channel_outcome = None;
        let result = async {
            context.recheck(orch).await?;
            if let Some(project) = &frozen.project {
                return preferred_transport::apply_draft(
                    orch,
                    project,
                    &frozen.value,
                    &frozen.from_digest,
                )
                .await;
            }
            let attribution = json!({
                "requestId": acceptance.request_ids.first(),
                "attemptId": acceptance.attempt_id,
                "proposer": frozen.proposer,
                "editedByOperator": frozen.edited_by_operator,
            });
            match adapter {
                SectionAdapter::BuildServices => {
                    crate::orchestrator::owned_workspace_settings::apply_build(
                        orch,
                        &frozen.value,
                        &frozen.from_digest,
                    )
                    .await
                }
                SectionAdapter::Channels => {
                    if !frozen.secret_slots.is_empty() {
                        return Err(
                            "Enter channel credentials through a fresh desktop confirmation".into(),
                        );
                    }
                    channel_outcome = Some(
                        crate::channels::settings::SettingsCandidate::load(
                            orch,
                            frozen.value,
                            Some(&frozen.from_digest),
                        )?
                        .apply(orch, |_| None)
                        .await?,
                    );
                    Ok(())
                }
                SectionAdapter::ServedApi => {
                    listener::SettingsCandidate::load(orch, frozen.value, Some(&frozen.from_digest))
                        .await?
                        .apply(orch)
                        .await
                }
                SectionAdapter::GitIdentities => {
                    crate::orchestrator::owned_workspace_settings::apply_git(
                        orch,
                        &frozen.value,
                        &frozen.from_digest,
                        attribution,
                    )
                }
                SectionAdapter::UnfencedExecutors => {
                    crate::fleet::unfenced::apply(orch, &frozen.value, &frozen.from_digest).await
                }
                SectionAdapter::EnabledProviders => orch.apply_provider_enablement(
                    &provider_intent(&frozen.value)?,
                    &frozen.from_digest,
                    attribution,
                ),
                SectionAdapter::Inference => {
                    cairn_config::settings::with_settings_revision(&orch.config_dir, None, || {
                        if document_snapshot(orch, frozen.section)?.1 != frozen.from_digest {
                            return Err(
                                "Settings changed; read this section and propose again".into()
                            );
                        }
                        if frozen.diff.is_empty() {
                            return Ok(());
                        }
                        let candidate =
                            cairn_config::inference::parse_settings_update(&frozen.value)?;
                        cairn_config::settings::set_inference(&orch.config_dir, &candidate)
                    })
                }
                SectionAdapter::Document => {
                    DocumentProposal::load(
                        orch,
                        frozen.section,
                        frozen.value,
                        Some(&frozen.from_digest),
                    )?
                    .apply(orch)
                    .await
                }
                SectionAdapter::Storage => {
                    let proposal = BackupProposal::from_facts(orch, &frozen).await?;
                    let act_type = proposal.act_type();
                    storage_settings::apply(
                        orch,
                        &proposal.current,
                        proposal.next,
                        proposal.destination.as_ref(),
                        acceptance.appearance.clone(),
                        act_type,
                        Some(&frozen),
                    )
                    .await
                }
                SectionAdapter::Accounts => {
                    Err("Accounts changes need fresh desktop confirmation".into())
                }
                SectionAdapter::Github | SectionAdapter::DirectOrReadOnly => {
                    Err("This settings section does not accept this dispatch".into())
                }
            }
        }
        .await;
        report_settings_result(orch, context, result, channel_outcome).await
    }
}

async fn report_settings_result(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    result: Result<(), String>,
    channel_outcome: Option<String>,
) -> Result<(), String> {
    let acceptance = context.acceptance();
    let (outcome, document) = match result {
        Ok(()) => (
            RequestAttemptOutcome::Done,
            json!({
                "applied": true,
                "channelOutcome": channel_outcome.filter(|outcome| !outcome.is_empty()),
                "verificationMethod": acceptance.appearance.evidence().verification.method(),
            }),
        ),
        Err(error) => (
            RequestAttemptOutcome::Failed,
            json!({
                "error": error,
                "verificationMethod": acceptance.appearance.evidence().verification.method(),
            }),
        ),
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

#[cfg(test)]
mod accounts_tests {
    use super::*;

    #[test]
    fn account_drafts_inherit_each_settings_act_floor() {
        use cairn_common::identity::VerificationLevel::OperatorCredential;
        use cairn_common::operator_floor::floor_for;

        for (command, draft, settings_args) in [
            (
                "add_account",
                json!({"add":[{"apiProvider":"openrouter","label":"Work","auth":"api_key"}]}),
                json!({"apiProvider":"openrouter","label":"Work","authType":"api_key"}),
            ),
            (
                "connect_provider_oauth",
                json!({"add":[{"apiProvider":"openai","label":"Work","auth":"sign_in"}]}),
                json!({"apiProvider":"openai"}),
            ),
            (
                "update_account",
                json!({"update":[{"id":"account","label":"New"}]}),
                json!({"id":"account","label":"New"}),
            ),
            (
                "remove_account",
                json!({"remove":["account"]}),
                json!({"id":"account"}),
            ),
            (
                "reorder_accounts",
                json!({"order":{"provider":"openrouter","ids":["account"]}}),
                json!({"apiProvider":"openrouter","orderedIds":["account"]}),
            ),
        ] {
            let settings_floor = floor_for(command, &settings_args).unwrap_or(OperatorCredential);
            assert_eq!(AccountsDraft::parse(draft).unwrap().floor(), settings_floor);
            assert_eq!(
                settings_floor, OperatorCredential,
                "{command} needs a metadata-only Accounts proof ceremony at its new floor",
            );
        }
    }

    #[test]
    fn account_draft_baseline_includes_only_touched_providers() {
        use crate::credentials::ApiProvider;

        let proposal = AccountsDraft::parse(json!({
            "add": [{"apiProvider": "openrouter", "label": "Routing", "auth": "api_key"}],
        }))
        .unwrap();
        let empty = proposal.changes(&[]).unwrap().0;
        let mut row = AccountDraftRow {
            id: "existing".into(),
            label: "Personal".into(),
            api_provider: ApiProvider::Anthropic,
            auth_type: "api_key".into(),
        };
        assert_eq!(proposal.changes(&[row.clone()]).unwrap().0, empty);
        row.api_provider = ApiProvider::OpenRouter;
        let occupied = proposal.changes(&[row.clone()]).unwrap().0;
        assert_ne!(occupied, empty);
        row.label = "Work".into();
        assert_ne!(proposal.changes(&[row]).unwrap().0, occupied);

        let error = AccountsDraft::parse(json!({
            "add": [{
                "apiProvider": "openrouter",
                "label": "Routing",
                "auth": "api_key",
                "authValue": "synthetic-sentinel",
            }]
        }))
        .err()
        .expect("agent-supplied credentials must be refused");
        assert!(error.contains("omit authValue"));
        assert!(!error.contains("synthetic-sentinel"));
    }

    #[test]
    fn confirmation_keys_match_only_api_key_additions() {
        let value = json!({
            "add": [
                {"apiProvider": "anthropic", "label": "Work", "auth": "sign_in"},
                {"apiProvider": "openrouter", "label": "Routing", "auth": "api_key"}
            ]
        });
        let facts = SettingsChangeFacts {
            section: SettingsSection::Accounts,
            project: None,
            config_digest: None,
            value,
            summary: "Add accounts".into(),
            diff: vec![],
            consequences: vec![],
            secret_slots: vec![],
            from_digest: "baseline".into(),
            rationale: None,
            proposer: cairn_common::identity::PrincipalRef::Human {
                issuer: "test".into(),
                subject: "operator".into(),
                organization: None,
            },
            floor: cairn_common::identity::VerificationLevel::OperatorCredential,
            revision: 1,
            edited_by_operator: false,
        };
        let input = |body: &str| serde_json::from_str(body).unwrap();
        let valid = bind_account_slots(&facts, input(r#"{"accountKey:1":"synthetic"}"#)).unwrap();
        assert_eq!(valid.get(&1).map(|key| key.as_str()), Some("synthetic"));
        for invalid in [
            r#"{}"#,
            r#"{"accountKey:0":"synthetic"}"#,
            r#"{"accountKey:1":" "}"#,
            r#"{"accountKey:1":"synthetic","accountKey:2":"synthetic"}"#,
        ] {
            let error = bind_account_slots(&facts, input(invalid)).unwrap_err();
            assert!(!error.contains("synthetic"));
        }
        let duplicate = serde_json::from_str::<cairn_common::secret_slot::ConfirmationSecrets>(
            r#"{"accountKey:1":"synthetic","accountKey:1":"synthetic"}"#,
        )
        .unwrap_err();
        assert!(!duplicate.to_string().contains("synthetic"));
    }
}
