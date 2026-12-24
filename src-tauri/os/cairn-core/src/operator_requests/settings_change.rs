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

pub async fn close_stale_github_drafts(orch: &Orchestrator) -> Result<(), String> {
    let (_, digest) = github_snapshot(orch).await?;
    cairn_db::storage::requests::stale_settings_drafts(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        "cairn://settings/github",
        &digest,
        super::now(),
    )
    .await
    .map_err(|error| error.to_string())?;
    super::delivery::kick();
    Ok(())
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
    let rows = account_draft_rows(orch);
    for request in open {
        if request.target_identity != "cairn://settings/accounts" {
            continue;
        }
        let frozen = draft(request.target.as_deref())?;
        let proposal = AccountsDraft::parse(frozen.value)?;
        if !matches!(proposal.changes(&rows), Ok((digest, _)) if digest == frozen.from_digest) {
            store::stale_account_draft(&orch.db.local, &request.id, request.revision, super::now())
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

pub fn account_draft_rows(orch: &Orchestrator) -> Vec<AccountDraftRow> {
    orch.get_credential_store()
        .as_ref()
        .map(account_draft_rows_from_store)
        .unwrap_or_default()
}

fn account_draft_rows_from_store(
    store: &crate::credentials::CredentialStore,
) -> Vec<AccountDraftRow> {
    let mut accounts: Vec<_> = store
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
            auth_type: crate::credentials::AccountInfo::from(account).auth_type,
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

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountKeyInput {
    pub add_index: usize,
    #[serde(deserialize_with = "deserialize_account_key")]
    pub key: zeroize::Zeroizing<String>,
}

fn deserialize_account_key<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<zeroize::Zeroizing<String>, D::Error> {
    <String as serde::Deserialize>::deserialize(deserializer).map(zeroize::Zeroizing::new)
}

pub fn bind_account_keys(
    facts: &SettingsChangeFacts,
    keys: Vec<AccountKeyInput>,
) -> Result<std::collections::BTreeMap<usize, zeroize::Zeroizing<String>>, String> {
    if facts.section != SettingsSection::Accounts {
        return Err("Account keys can only be supplied for an Accounts draft".into());
    }
    let draft = AccountsDraft::parse(facts.value.clone())?;
    let invalid = || "Supply exactly one nonempty key for each API-key addition".to_string();
    let mut bound = std::collections::BTreeMap::new();
    for input in keys {
        if input.key.trim().is_empty()
            || !draft
                .add
                .get(input.add_index)
                .is_some_and(|add| matches!(add.auth, AccountAddAuth::ApiKey))
            || bound.insert(input.add_index, input.key).is_some()
        {
            return Err(invalid());
        }
    }
    if bound.len()
        != draft
            .add
            .iter()
            .filter(|add| matches!(add.auth, AccountAddAuth::ApiKey))
            .count()
    {
        return Err(invalid());
    }
    Ok(bound)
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
            document_diff(
                vec!["add".into(), (diff.len() + 1).to_string()],
                None,
                Some(&json!(add)),
                &mut diff,
            );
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
            document_diff(
                vec!["remove".into(), row.id.clone()],
                Some(&json!(row)),
                None,
                &mut diff,
            );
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

pub(crate) async fn recover_inline_settings_attempts(orch: &Orchestrator) -> Result<(), String> {
    use cairn_common::requests::{RequestKind, RequestState};
    use cairn_db::storage::requests as store;

    let attempts = store::unresolved_claims(&orch.db.local, RequestKind::SettingsChange)
        .await
        .map_err(|error| error.to_string())?;
    for attempt in attempts {
        if attempt.state != RequestState::Acting {
            continue;
        }
        let message = match draft(attempt.acceptance.target.as_deref()).map(|facts| facts.section) {
            Ok(SettingsSection::Accounts) => {
                "Account confirmation was interrupted. Check Accounts before trying again."
            }
            Ok(SettingsSection::Github) => {
                "GitHub connection was interrupted. Check GitHub settings before trying again."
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

pub(super) async fn dispatch_account_edits(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    facts: &SettingsChangeFacts,
    keys: std::collections::BTreeMap<usize, zeroize::Zeroizing<String>>,
) -> Result<(), String> {
    let mut signed_in = std::collections::BTreeMap::new();
    let result = async {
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
    if result.is_err() {
        for id in signed_in.values() {
            if let Err(error) = orch.remove_account(id) {
                tracing::warn!(%error, "Could not discard account from unsettled settings sign-in");
            }
        }
    }
    let (outcome, document) = match &result {
        Ok(()) => (RequestAttemptOutcome::Done, json!({"applied": true})),
        Err(error) => (RequestAttemptOutcome::Failed, json!({"error": error})),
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
    result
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

    let provider = match add.api_provider {
        ApiProvider::Anthropic => RoutedProvider::Claude,
        ApiProvider::OpenAI => RoutedProvider::Codex,
        _ => return Err("This provider does not support account sign-in".into()),
    };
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
        .map_err(|error| error.to_string())?;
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
) -> Result<(), String> {
    use crate::credentials::ProviderAuth;

    let draft = AccountsDraft::parse(facts.value.clone())?;
    let validate = |store: &crate::credentials::CredentialStore| -> Result<(), String> {
        let mut baseline = account_draft_rows_from_store(store);
        baseline.retain(|row| !signed_in.values().any(|id| *id == row.id));
        let (digest, diff) = draft.changes(&baseline)?;
        if digest != facts.from_digest || diff != facts.diff {
            return Err("Provider accounts changed; review a fresh draft".into());
        }
        Ok(())
    };
    orch.edit_accounts_after(
        || {
            if !draft.remove.is_empty() {
                let store = orch.get_credential_store().ok_or("No identity store")?;
                validate(&store)?;
                for id in &draft.remove {
                    orch.release_account_profile(id)?;
                }
            }
            Ok(())
        },
        |store| {
            validate(store)?;
            for (index, add) in draft.add.iter().enumerate() {
                if matches!(add.auth, AccountAddAuth::SignIn) {
                    let id = signed_in
                        .get(&index)
                        .ok_or("Missing provider sign-in result")?;
                    if !store.accounts.iter().any(|account| {
                        account.id == *id
                            && account.api_provider == add.api_provider
                            && account.project_id.is_none()
                    }) {
                        return Err(
                            "The signed-in account no longer matches the reviewed addition".into(),
                        );
                    }
                    Orchestrator::set_account_label(store, id, Some(add.label.clone()))?;
                    continue;
                }
                let mut key = keys.remove(&index).ok_or("Missing account key")?;
                store.add_account(
                    add.api_provider,
                    add.label.clone(),
                    ProviderAuth::ApiKey {
                        value: std::mem::take(&mut *key),
                    },
                    None,
                    chrono::Utc::now().timestamp(),
                );
            }
            for update in &draft.update {
                Orchestrator::set_account_label(store, &update.id, Some(update.label.clone()))?;
            }
            for id in &draft.remove {
                store.remove_account(id)?;
            }
            if let Some(order) = &draft.order {
                Orchestrator::set_account_order(store, order.provider, &order.ids);
            }
            Ok(())
        },
    )?;
    orch.account_changes_committed(&draft.remove);
    Ok(())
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
        value: serde_json::to_value(&proposal).map_err(|error| error.to_string())?,
        summary: format!("{} changes to provider accounts", diff.len()),
        diff,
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
    section: SettingsSection,
    value: Value,
    from_digest: Option<&str>,
    revision: DraftRevision,
) -> Result<SettingsChangeFacts, String> {
    if section == SettingsSection::Accounts {
        return account_proposed_facts(&account_draft_rows(orch), value, from_digest, revision);
    }
    let DraftRevision {
        proposer,
        rationale,
        edited_by_operator,
        number: revision,
    } = revision;
    if section == SettingsSection::Github {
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
        return Ok(SettingsChangeFacts {
            section,
            value,
            diff,
            from_digest: digest,
            summary: "Connect GitHub".into(),
            rationale,
            proposer,
            edited_by_operator,
            floor: cairn_common::identity::VerificationLevel::OperatorCredential,
            revision,
        });
    }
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

pub fn accounts_patch_baseline(orch: &Orchestrator, value: Value) -> Result<String, String> {
    AccountsDraft::parse(value)?
        .changes(&account_draft_rows(orch))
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
        let rows = account_draft_rows(orch);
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

pub(crate) type PendingGitHubConnections =
    Arc<std::sync::Mutex<std::collections::HashMap<String, PendingGitHubConnect>>>;

pub(crate) struct PendingGitHubConnect {
    request_ids: Vec<String>,
    url: String,
    callback: Option<tokio::sync::oneshot::Sender<GitHubBrowserReturn>>,
}

enum GitHubBrowserReturn {
    Code {
        code: String,
        result: tokio::sync::oneshot::Sender<Result<(), String>>,
    },
    Cancel,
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
        .send(GitHubBrowserReturn::Code { code, result })
        .map_err(|_| "This GitHub connection is no longer active")?;
    returned
        .await
        .map_err(|_| "GitHub connection was interrupted")?
}

pub fn cancel_github_connect(orch: &Orchestrator, request_id: &str) -> Result<(), String> {
    let callback = orch
        .pending_github_connect
        .lock()
        .map_err(|_| "Could not read the active GitHub connection")?
        .values_mut()
        .find(|pending| pending.request_ids.iter().any(|id| id == request_id))
        .and_then(|pending| pending.callback.take())
        .ok_or("This GitHub connection is no longer waiting for authorization")?;
    callback
        .send(GitHubBrowserReturn::Cancel)
        .map_err(|_| "This GitHub connection is no longer active".to_string())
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

pub(super) async fn connect_github_with<S, E, F>(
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
    let GitHubBrowserReturn::Code {
        code,
        result: response,
    } = returned
    else {
        return Err("GitHub connection was cancelled".into());
    };
    let result = async {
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
    let _ = response.send(result.clone());
    result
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
    let facts = draft(target)?;
    if facts.section == SettingsSection::Accounts {
        let current = AccountsDraft::parse(facts.value)?.floor();
        return Ok(facts.floor.max(current));
    }
    Ok(facts.floor)
}

pub(super) fn draft(target: Option<&str>) -> Result<SettingsChangeFacts, String> {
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
        if frozen.section == SettingsSection::Github {
            let orch = orch.clone();
            let context = context.clone();
            // WHY: Request delivery is serial; a browser wait must not hold the outbox.
            cairn_common::task::spawn(async move {
                let result = connect_github(&orch, &context, &frozen).await;
                if let Err(error) = report_settings_result(&orch, &context, result).await {
                    tracing::warn!(attempt = %context.acceptance().attempt_id, %error, "GitHub request report failed");
                }
                super::delivery::kick();
            });
            return Ok(());
        }
        let result = async {
            context.recheck(orch).await?;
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
            let facts = draft(acceptance.target.as_deref())?;
            let proposal = BackupProposal::from_facts(orch, &facts).await?;
            let act_type = proposal.act_type();
            storage_settings::apply(
                orch,
                &proposal.current,
                proposal.next,
                proposal.destination.as_ref(),
                acceptance.appearance.clone(),
                act_type,
                Some(&facts),
            )
            .await
        }
        .await;
        report_settings_result(orch, context, result).await
    }
}

pub(super) async fn report_settings_result(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    result: Result<(), String>,
) -> Result<(), String> {
    let acceptance = context.acceptance();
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
            value,
            summary: "Add accounts".into(),
            diff: vec![],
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
        let input = |add_index, key: &str| AccountKeyInput {
            add_index,
            key: zeroize::Zeroizing::new(key.into()),
        };
        let valid = bind_account_keys(&facts, vec![input(1, "synthetic")]).unwrap();
        assert_eq!(valid.get(&1).map(|key| key.as_str()), Some("synthetic"));
        for invalid in [
            vec![],
            vec![input(0, "synthetic")],
            vec![input(1, " ")],
            vec![input(1, "synthetic"), input(1, "synthetic")],
            vec![input(1, "synthetic"), input(2, "synthetic")],
        ] {
            let error = bind_account_keys(&facts, invalid).unwrap_err();
            assert!(!error.contains("synthetic"));
        }
    }
}
