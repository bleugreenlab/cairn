use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::authorization::{
    ActBinding, ActDigest, AuthorityAction, AuthorityAudience, AuthorityConstraint,
    AuthorityConstraintSet, AuthorityGrant, AuthorityLifetime, AuthorityPlace, AuthorityPrincipal,
    AuthorityProvenance, AuthorityScope, SlotConsumer,
};
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef, VerificationMethod};
use cairn_common::requests::materiality;
use cairn_common::requests::materiality::{compare, needs_reask, summary, Current, Shown};
use cairn_common::requests::{
    AcceptOutcome, ActorFacts, OperatorRequest, RequestAcceptance, RequestKind, RequestState,
    SecretSlotAcceptance,
};
use cairn_common::secret_slot::{
    HttpOrigin, SecretSlotBinding, SecretSlotFacts, SecretSlotPresence, SecretSlotSpec,
    SecretSlotTarget, SlotConsumerSpec, SlotMcpFacts, SlotScope, SlotSource,
};
use cairn_db::storage::secret_slots::{self, SecretSlotRow};
use cairn_db::storage::security_key_ceremonies::{
    CeremonyContext, CeremonyId, RequestCeremony, SlotSupplyCeremony,
};
use cairn_db::storage::security_key_effect_claims::{self as effect_claims, ClaimOutcome};
use cairn_db::storage::security_keys::SecurityKeyScope;
use serde_json::Value;
use zeroize::Zeroizing;

use crate::security::security_key_acts::{
    self as key_acts, IssuedChallenge, PresentedProof, SecretAct, Signer,
    SECRET_ACT_ENCODING_VERSION,
};

use super::registry::{ConsumerReport, ExecutorTarget};
use super::AcceptedRequestContext;
use crate::authorization::WORKSPACE_ID;
use crate::config::mcp_servers::McpServerConfig;
use crate::orchestrator::Orchestrator;

pub(crate) const KIND: &str = cairn_common::secret_slot::KIND;
pub(crate) const ACTOR: &str = "security.secret_slot";

const STARTUP_REGISTRATION_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

#[doc(hidden)]
pub struct SecretSlotConsumer;

pub(crate) fn install(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(SecretSlotConsumer))?;
    crate::security::broker::slot::install(orch.db.local.clone());
    let db = orch.db.local.clone();
    cairn_common::task::spawn(async move {
        match tokio::time::timeout(
            STARTUP_REGISTRATION_DEADLINE,
            crate::security::broker::slot::register_stored(&db),
        )
        .await
        {
            Ok(count) => log::debug!("registered {count} stored secret slot fields"),
            Err(_) => log::warn!("stored secret slot registration passed its deadline"),
        }
    });
    Ok(())
}

pub(crate) async fn freeze(
    orch: &Orchestrator,
    target: Option<&Value>,
) -> Result<SecretSlotTarget, String> {
    let target = target.ok_or("secret_slot requires `slot`")?;
    let mut target: SecretSlotTarget = serde_json::from_value(target.clone())
        .map_err(|error| format!("Invalid secret_slot filing: {error}"))?;
    target.slot.validate()?;
    let binding = SecretSlotBinding {
        scope: target.slot.scope.clone(),
        consumer: target.slot.consumer.clone(),
        audience: target.slot.audience.clone(),
    };
    let (_, audience, _) = bind(orch, &binding, &target.slot.name).await?;
    target.slot.audience = audience.map(|origin| origin.to_string());
    if let Some(import) = &target.suggested_import {
        if import.path.trim().is_empty() || import.path.len() > 4096 {
            return Err("suggestedImport.path is a host path of at most 4096 bytes".into());
        }
        for (field, key) in &import.map {
            if !target.slot.fields.iter().any(|known| known.name == *field) {
                return Err(format!("suggestedImport.map names no field `{field}`"));
            }
            if key.trim().is_empty() || key.len() > 256 {
                return Err(format!("suggestedImport.map gives `{field}` no env key"));
            }
        }
    }
    Ok(target)
}

async fn mcp_server(
    orch: &Orchestrator,
    scope: &SlotScope,
    server: &str,
) -> Result<(String, McpServerConfig), String> {
    use crate::config::mcp_servers;
    use cairn_config::mcp_servers::credential_key;
    match scope {
        SlotScope::Workspace => mcp_servers::load_workspace_mcp_servers(&orch.config_dir)
            .remove(server)
            .map(|config| (credential_key(server, None), config))
            .ok_or_else(|| format!("No workspace MCP server is named `{server}`")),
        SlotScope::Project { project_id } => {
            let project = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
                &orch.db.local,
                &orch.config_dir,
                project_id,
            )
            .await?;
            mcp_servers::load_project_mcp_servers(&orch.config_dir, &project)?
                .remove(server)
                .map(|config| (credential_key(server, Some(&project.checkout)), config))
                .ok_or_else(|| {
                    format!("Project {project_id} configures no MCP server named `{server}`")
                })
        }
    }
}

async fn bind(
    orch: &Orchestrator,
    binding: &SecretSlotBinding,
    slot_name: &str,
) -> Result<(SlotConsumer, Option<HttpOrigin>, Option<SlotMcpFacts>), String> {
    let given = binding
        .audience
        .as_deref()
        .filter(|audience| !audience.trim().is_empty())
        .map(HttpOrigin::parse)
        .transpose()?;
    match &binding.consumer {
        SlotConsumerSpec::StorageBackend => {
            let audience = given.ok_or(
                "A storage_backend consumer names its audience, the origin it signs for (http://host:port)",
            )?;
            Ok((SlotConsumer::StorageBackend, Some(audience), None))
        }
        SlotConsumerSpec::McpServer { server } => {
            let (credential_key, authored) = mcp_server(orch, &binding.scope, server).await?;
            let derived = crate::security::broker::slot::mcp_audience(&authored)?;
            match (&derived, &given) {
                (None, Some(_)) => {
                    return Err(format!(
                        "MCP server `{server}` runs locally, so a slot bound to it has no audience"
                    ))
                }
                (Some(derived), Some(given)) if derived != given => {
                    return Err(format!(
                        "MCP server `{server}` reaches {derived}, not {given}"
                    ))
                }
                _ => {}
            }
            let consumer = crate::security::broker::slot::mcp_consumer(&credential_key, &authored);
            let (fingerprint, digest) = match &consumer {
                SlotConsumer::McpServer { fingerprint, .. } => {
                    (fingerprint.short(), fingerprint.digest.clone())
                }
                SlotConsumer::StorageBackend => (String::new(), String::new()),
            };
            let facts = SlotMcpFacts {
                server: server.clone(),
                transport: authored.transport.clone(),
                fingerprint,
                origin: derived.as_ref().map(ToString::to_string),
                digest,
                runs: derived.is_none().then(|| runs(&authored, slot_name)),
            };
            Ok((consumer, derived, Some(facts)))
        }
    }
}

fn runs(authored: &McpServerConfig, slot_name: &str) -> cairn_common::secret_slot::SlotMcpRuns {
    let references = |value: &str| {
        value.contains(&format!("${{slot:{slot_name}/"))
            || value.contains(&format!("${{slot:project/{slot_name}/"))
    };
    let mut slot_env = Vec::new();
    let mut other_env = Vec::new();
    for (name, value) in &authored.env {
        if references(value) {
            slot_env.push(name.clone());
        } else {
            other_env.push(name.clone());
        }
    }
    slot_env.sort();
    other_env.sort();
    cairn_common::secret_slot::SlotMcpRuns {
        program: authored.command.clone().unwrap_or_default(),
        args: authored.args.clone(),
        cwd: authored.cwd.clone(),
        slot_env,
        other_env,
    }
}

pub(crate) fn coalescing_key(spec: &SecretSlotSpec) -> String {
    format!("{KIND}:{}:{}", spec.scope.key(), spec.name)
}

pub(crate) fn target_identity(spec: &SecretSlotSpec) -> String {
    format!("{}/{}", spec.scope.key(), spec.name)
}

pub(crate) type Filled = crate::security::broker::slot::Admitted;

#[doc(hidden)]
pub async fn filled(
    orch: &Orchestrator,
    scope: &SlotScope,
    name: &str,
) -> Result<Option<Filled>, String> {
    if secret_slots::get_slot(&orch.db.local, WORKSPACE_ID, scope, name)
        .await
        .map_err(|error| error.to_string())?
        .is_none()
    {
        return Ok(None);
    }
    crate::security::broker::slot::filled(&orch.db.local, scope, name).await
}

fn presence_of(
    row: &SecretSlotRow,
    meta: &cairn_secret_store::SlotMeta,
    consumer: &SlotConsumer,
    audience: Option<&HttpOrigin>,
) -> SecretSlotPresence {
    SecretSlotPresence {
        slot_ref: row.slot_ref.clone(),
        name: row.name.clone(),
        scope: row.scope.clone(),
        label: meta.label.clone(),
        fields: row.fields.iter().map(|field| field.name.clone()).collect(),
        generation: meta.generation,
        set_at: meta.provenance.supplied_at,
        consumer: match consumer {
            SlotConsumer::StorageBackend => SlotConsumerSpec::StorageBackend,
            SlotConsumer::McpServer { canonical_name, .. } => SlotConsumerSpec::McpServer {
                server: canonical_name
                    .rsplit('/')
                    .next()
                    .unwrap_or(canonical_name)
                    .to_string(),
            },
        },
        audience: audience.map(ToString::to_string),
        verified_by: meta
            .provenance
            .supplier_appearance
            .clone()
            .and_then(|value| serde_json::from_value::<AppearanceSnapshot>(value).ok())
            .map(|appearance| appearance.evidence().verification.method()),
    }
}

fn presence(filled: &Filled) -> SecretSlotPresence {
    presence_of(
        &filled.row,
        &filled.meta,
        &filled.consumer,
        filled.audience.as_ref(),
    )
}

pub(crate) async fn already_filled(
    orch: &Orchestrator,
    target: &SecretSlotTarget,
) -> Result<Option<String>, String> {
    if target.rotate {
        return Ok(None);
    }
    let spec = &target.slot;
    let Some(filled) = filled(orch, &spec.scope, &spec.name).await? else {
        return Ok(None);
    };
    let binding = SecretSlotBinding {
        scope: spec.scope.clone(),
        consumer: spec.consumer.clone(),
        audience: spec.audience.clone(),
    };
    let (consumer, audience, _) = bind(orch, &binding, &spec.name).await?;
    let same = filled.row.fields == spec.fields
        && filled.meta.label == spec.label
        && filled.consumer == consumer
        && filled.audience == audience;
    Ok(same.then_some(filled.row.request_id))
}

// WHY: A slot bound elsewhere is refused, never rebound: a live backend may
// be signing with it.
pub(crate) async fn filled_for_settings(
    orch: &Orchestrator,
    target: &SecretSlotTarget,
) -> Result<Option<String>, String> {
    let spec = &target.slot;
    let Some(filled) = filled(orch, &spec.scope, &spec.name).await? else {
        return Ok(None);
    };
    let audience = spec
        .audience
        .as_deref()
        .map(HttpOrigin::parse)
        .transpose()?;
    if filled.consumer == SlotConsumer::StorageBackend && filled.audience == audience {
        return Ok(Some(filled.row.request_id));
    }
    Err(format!(
        "A slot named {} already exists for another origin",
        spec.name
    ))
}

pub(crate) fn settings_request(request: &OperatorRequest) -> bool {
    !request.requesters.is_empty()
        && request
            .requesters
            .iter()
            .all(cairn_common::requests::is_settings_contribution)
}

fn pinned_binding(
    request: &OperatorRequest,
    spec: &SecretSlotSpec,
    binding: &SecretSlotBinding,
) -> Result<(), String> {
    if !settings_request(request) {
        return Ok(());
    }
    let frozen = spec.audience.as_deref().unwrap_or_default();
    let same_origin = match (
        binding.audience.as_deref().map(HttpOrigin::parse),
        HttpOrigin::parse(frozen),
    ) {
        (Some(Ok(given)), Ok(frozen)) => given == frozen,
        _ => false,
    };
    if binding.scope == SlotScope::Workspace
        && binding.consumer == SlotConsumerSpec::StorageBackend
        && same_origin
    {
        return Ok(());
    }
    Err(format!(
        "This credential is bound to {frozen} by Settings → Storage; nothing was stored"
    ))
}

fn spec_of(request: &OperatorRequest) -> Result<SecretSlotTarget, String> {
    let contribution = request
        .requesters
        .iter()
        .find(|asker| asker.active)
        .or(request.requesters.first())
        .ok_or("The request has no requester")?;
    serde_json::from_value(contribution.normalized_target["slot"].clone())
        .map_err(|error| format!("The request's slot is unreadable: {error}"))
}

fn act_digest(acceptance: &SecretSlotAcceptance) -> ActDigest {
    ActDigest::of(KIND, |encoder| {
        encoder.field("name", &acceptance.name);
        encoder.field("scope", &acceptance.scope.key());
        encoder.field("slot_ref", &acceptance.slot_ref);
        encoder.field("generation", &acceptance.generation.to_string());
        encoder.field(
            "consumer",
            &serde_json::to_string(&acceptance.consumer).unwrap_or_default(),
        );
        encoder.field(
            "audience",
            &acceptance
                .audience
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
        );
        encoder.sequence("fields", &acceptance.fields);
    })
}

pub struct Supply {
    pub id: String,
    pub revision: i64,
    pub facts_version: i64,
    pub binding: SecretSlotBinding,
    pub source: SlotSource,
    pub source_path: Option<String>,
    pub values: BTreeMap<String, Zeroizing<String>>,
    pub security_key: Option<SupplyKey>,
}

pub struct SupplyKey {
    pub scope: SecurityKeyScope,
    pub presented: PresentedProof,
}

struct SupplyTerms {
    scope: String,
    consumer: String,
    audience: Option<String>,
    source: String,
}

impl SupplyTerms {
    fn new(
        scope: &SlotScope,
        consumer: &SlotConsumer,
        audience: Option<&HttpOrigin>,
        source: SlotSource,
    ) -> Self {
        Self {
            scope: scope.key(),
            consumer: serde_json::to_string(consumer).unwrap_or_default(),
            audience: audience.map(ToString::to_string),
            source: serde_json::to_value(source)
                .ok()
                .and_then(|value| value.as_str().map(str::to_string))
                .unwrap_or_default(),
        }
    }

    fn act<'a>(&'a self, projection: [u8; 32], name: &'a str, input: &'a Supply) -> SecretAct<'a> {
        SecretAct::SlotSupply {
            request_projection: projection,
            scope: &self.scope,
            name,
            consumer: &self.consumer,
            audience: self.audience.as_deref(),
            source: &self.source,
            source_path: input.source_path.as_deref(),
            values: &input.values,
        }
    }

    fn ceremony(
        &self,
        request: &OperatorRequest,
        facts_version: i64,
        spec: &SecretSlotSpec,
    ) -> CeremonyContext {
        CeremonyContext::SecretSlotSupply(SlotSupplyCeremony {
            request: RequestCeremony {
                workspace_id: request.workspace_id.clone(),
                cohort_id: request.cohort_id.clone(),
                request_id: request.id.clone(),
                kind: RequestKind::SecretSlot,
                target_identity: request.target_identity.clone(),
                revision: request.revision,
                facts_version,
                coverage: cairn_common::identity::SignedCoverage::SecretAct {
                    purpose: cairn_common::identity::SecretActPurpose::Slot,
                    version: SECRET_ACT_ENCODING_VERSION,
                },
            },
            scope: self.scope.clone(),
            name: spec.name.clone(),
            source: self.source.clone(),
            field_names: spec.field_names(),
        })
    }
}

fn supplied_fields(
    spec: &SecretSlotSpec,
    input: &Supply,
) -> Result<Vec<(String, Zeroizing<String>)>, String> {
    let mut fields = Vec::with_capacity(spec.fields.len());
    for field in &spec.fields {
        match input
            .values
            .get(&field.name)
            .filter(|value| !value.trim().is_empty())
        {
            Some(value) => fields.push((field.name.clone(), value.clone())),
            None if field.optional => {}
            None => return Err(format!("{} has no value", field.label)),
        }
    }
    if input
        .values
        .keys()
        .any(|name| !spec.fields.iter().any(|field| field.name == *name))
    {
        return Err("The supply names a field the card does not".into());
    }
    if input.source == SlotSource::File && input.source_path.is_none() {
        return Err("A file supply names its file".into());
    }
    Ok(fields)
}

pub async fn prepare_supply_with_key(
    orch: &Orchestrator,
    input: &Supply,
    scope: &SecurityKeyScope,
    template: &AppearanceSnapshot,
    signer: Signer,
) -> Result<IssuedChallenge, String> {
    let presenter = remote_source(key_acts::presenter(template)?, input)?;
    let request = super::require_request(orch, &input.id).await?;
    if request.kind != RequestKind::SecretSlot || request.state != RequestState::Open {
        return Err("Only an open secret_slot request can be supplied".into());
    }
    if request.revision != input.revision {
        return Err(super::FACTS_REPLACED.into());
    }
    let (row, shown) = cairn_db::storage::requests::get_facts_version(
        &orch.db.local,
        &request.id,
        input.facts_version,
    )
    .await
    .map_err(|error| error.to_string())?
    .filter(|row| row.schema_version == 1)
    .and_then(|row| {
        serde_json::from_value::<ActorFacts>(row.document.clone())
            .ok()
            .map(|facts| (row, facts))
    })
    .ok_or(super::FACTS_REPLACED)?;
    let target = spec_of(&request)?;
    let spec = &target.slot;
    pinned_binding(&request, spec, &input.binding)?;
    supplied_fields(spec, input)?;
    let (consumer, audience, _) = bind(orch, &input.binding, &spec.name).await?;
    let terms = SupplyTerms::new(
        &input.binding.scope,
        &consumer,
        audience.as_ref(),
        input.source,
    );
    let id = CeremonyId::mint();
    let projection = materiality::project(
        RequestKind::SecretSlot,
        &Current {
            facts: &shown,
            unavailable: row.unavailable.as_deref(),
            revision: input.revision,
            uncovered_commits: &[],
        },
        id.as_str(),
    )
    .map_err(|error| error.to_string())?;
    key_acts::prepare(
        &orch.db.local,
        scope,
        signer,
        id,
        terms.ceremony(&request, input.facts_version, spec),
        &terms.act(projection.digest(), &spec.name, input),
        match presenter {
            key_acts::Presenter::Desktop => None,
            remote => remote.bind(&super::approval_text::secret_slot(
                spec,
                &input.binding,
                input.source_path.as_deref(),
            )?)?,
        },
    )
    .await
}

fn remote_source(
    presenter: key_acts::Presenter,
    input: &Supply,
) -> Result<key_acts::Presenter, String> {
    if presenter != key_acts::Presenter::Desktop
        && (input.source == SlotSource::File || input.source_path.is_some())
    {
        return Err(
            "An enrolled device supplies typed values only; import a file on the desktop".into(),
        );
    }
    Ok(presenter)
}

// WHY: Serialize the read, secret-store write and database commit by destination slot. Otherwise two supplies can write the same generation under the winner's grant.
fn supply_lock(scope: &SlotScope, name: &str) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    > = std::sync::OnceLock::new();
    LOCKS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(format!("{}/{name}", scope.key()))
        .or_default()
        .clone()
}

pub async fn supply(
    orch: &Orchestrator,
    input: Supply,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<AcceptOutcome, String> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    if input.security_key.is_some() {
        remote_source(
            super::security_key::presenting_operator(principal, appearance)?,
            &input,
        )?;
    } else {
        super::validate_operator(principal, appearance)?;
        super::meets_policy(RequestKind::SecretSlot, appearance, Some(now_ms))?;
        crate::security::local_verification::admit_appearance(orch, appearance, None).await?;
    }
    let name = spec_of(&super::require_request(orch, &input.id).await?)?
        .slot
        .name;
    let lock = supply_lock(&input.binding.scope, &name);
    let _held = lock.lock().await;
    let request = super::require_request(orch, &input.id).await?;
    if request.kind != RequestKind::SecretSlot {
        return Err("Only a secret_slot request is answered by a supply".into());
    }
    if request.state != RequestState::Open {
        return Err("Only an open secret_slot request can be supplied".into());
    }
    pinned_binding(&request, &spec_of(&request)?.slot, &input.binding)?;
    let adapter = super::consumer(orch, RequestKind::SecretSlot).await?;
    let shown_row = cairn_db::storage::requests::get_facts_version(
        &orch.db.local,
        &request.id,
        input.facts_version,
    )
    .await
    .map_err(|error| error.to_string())?
    .filter(|row| row.schema_version == 1);
    let Some((shown_row, shown)) = shown_row.and_then(|row| {
        serde_json::from_value::<ActorFacts>(row.document.clone())
            .ok()
            .map(|facts| (row, facts))
    }) else {
        return super::changed(orch, &request, vec![], super::FACTS_REPLACED.into()).await;
    };
    let now_facts = super::publish(orch, &request, adapter.as_ref())
        .await
        .map_err(|error| {
            super::refused(
                orch,
                &request,
                format!("The card's facts are unavailable: {error}"),
            )
        })?;
    let mut changes = compare(
        RequestKind::SecretSlot,
        &Shown {
            facts: &shown,
            unavailable: shown_row.unavailable.as_deref(),
            revision: input.revision,
        },
        &Current {
            facts: &now_facts.facts,
            unavailable: now_facts.unavailable.as_deref(),
            revision: request.revision,
            uncovered_commits: &[],
        },
    );
    super::name_requesters(&mut changes, &request);
    if let Some(why) = &now_facts.unavailable {
        if shown_row.unavailable.is_some() {
            return Err(super::refused(orch, &request, why.clone()));
        }
        let line = summary(&changes);
        return super::changed(orch, &request, changes, line).await;
    }
    let resign = super::signature_reasks(
        RequestKind::SecretSlot,
        appearance,
        &changes,
        &Current {
            facts: &now_facts.facts,
            unavailable: now_facts.unavailable.as_deref(),
            revision: request.revision,
            uncovered_commits: &[],
        },
    )
    .map_err(|error| super::refused(orch, &request, error))?;
    if needs_reask(&changes) || resign {
        let line = summary(&changes);
        return super::changed(orch, &request, changes, line).await;
    }
    let target = spec_of(&request)?;
    let spec = &target.slot;
    let (consumer, audience, _) = bind(orch, &input.binding, &spec.name).await?;
    if let SlotConsumer::McpServer {
        canonical_name: _,
        fingerprint,
    } = &consumer
    {
        let card: SecretSlotFacts = serde_json::from_value(now_facts.facts.document.clone())
            .map_err(|error| format!("The card's facts are unreadable: {error}"))?;
        let SlotConsumerSpec::McpServer { server } = &input.binding.consumer else {
            return Err("The binding names no MCP server".into());
        };
        match card.mcp.as_ref() {
            Some(mcp) if mcp.server == *server && mcp.digest == fingerprint.digest => {}
            Some(mcp) if mcp.server == *server => {
                return super::changed(
                    orch,
                    &request,
                    vec![],
                    format!("MCP server `{server}`'s configuration changed while the card was open; review the configuration it shows now"),
                )
                .await;
            }
            _ => {
                return Err(super::refused(
                    orch,
                    &request,
                    format!(
                    "MCP server `{server}` is not the server this card shows; nothing was stored"
                ),
                ))
            }
        }
    }
    let scope = input.binding.scope.clone();
    let fields = supplied_fields(spec, &input)?;
    let requester = request
        .requesters
        .iter()
        .filter(|asker| request.member_request_ids.contains(&asker.request_id))
        .min_by_key(|asker| asker.created_at)
        .ok_or("The request has no requester")?;
    let previous = secret_slots::get_slot(&orch.db.local, WORKSPACE_ID, &scope, &spec.name)
        .await
        .map_err(|error| error.to_string())?;
    let keyed = match &input.security_key {
        None => None,
        Some(key) => {
            let terms = SupplyTerms::new(&scope, &consumer, audience.as_ref(), input.source);
            let projection = materiality::project(
                RequestKind::SecretSlot,
                &Current {
                    facts: &now_facts.facts,
                    unavailable: now_facts.unavailable.as_deref(),
                    revision: request.revision,
                    uncovered_commits: &[],
                },
                key.presented.ceremony_id(),
            )
            .map_err(|error| super::refused(orch, &request, error.to_string()))?;
            match key_acts::verify(
                &orch.db.local,
                &key.scope,
                &key.presented,
                &terms.ceremony(&request, input.facts_version, spec),
                &terms.act(projection.digest(), &spec.name, &input),
                appearance,
            )
            .await
            {
                Ok(verified) => {
                    let expected = terms.ceremony(&request, input.facts_version, spec);
                    if let Err(error) =
                        effect_claims::claim(&orch.db.local, &key.scope, &verified.proof, &expected)
                            .await
                    {
                        key_acts::abandon(&orch.db.local, &key.scope, &verified.proof.ceremony_id)
                            .await;
                        return Err(format!(
                            "The security-key approval could not be recorded, so nothing was stored: {error}"
                        ));
                    }
                    Some(verified)
                }
                Err(key_acts::Refusal::Changed) => {
                    let line = summary(&changes);
                    return super::changed(orch, &request, changes, line).await;
                }
                Err(key_acts::Refusal::Refused(why)) => return Err(why),
            }
        }
    };
    let (principal, appearance) = match &keyed {
        Some(verified) => (&verified.principal, &verified.appearance),
        None => (principal, appearance),
    };
    let at = chrono::Utc::now().timestamp();
    let stored_meta = (|| {
        for (name, value) in &fields {
            let label = spec
                .fields
                .iter()
                .find(|field| field.name == *name)
                .map_or(name.as_str(), |field| field.label.as_str());
            crate::security::broker::slot::register_supplied(&scope, &spec.name, name, value)
                .map_err(|reason| format!("{label} was not stored: {reason}."))?;
        }
        let provenance = cairn_secret_store::Provenance {
            requester: Some(requester.principal.clone()),
            supplier: Some(principal.clone()),
            supplier_appearance: Some(
                serde_json::to_value(appearance).map_err(|error| error.to_string())?,
            ),
            writer: PrincipalRef::Machine {
                device_id: orch.anon_device_manager.device_id(),
            },
            supplied_at: at,
            via: cairn_secret_store::Via::Request,
        };
        crate::security::broker::slot::store_fields(
            &scope,
            &spec.name,
            &spec.label,
            audience.as_ref(),
            provenance,
            &fields,
        )
    })();
    let meta = match stored_meta {
        Ok(meta) => meta,
        Err(error) => {
            if let Some(verified) = &keyed {
                let now = chrono::Utc::now().timestamp_millis();
                if let Err(settle) = effect_claims::settle(
                    &orch.db.local,
                    &verified.proof.ceremony_id,
                    ClaimOutcome::Refused,
                    now,
                )
                .await
                {
                    log::warn!(
                        "a refused key-authorized slot supply's claim was not settled: {settle}"
                    );
                }
            }
            return Err(error);
        }
    };
    drop(fields);
    let slot_ref = meta.slot_ref.to_string();
    let generation = meta.generation;

    let grant = AuthorityGrant {
        id: uuid::Uuid::new_v4().to_string(),
        scope: AuthorityScope::new(
            AuthorityPlace::SecretSlot {
                workspace_id: WORKSPACE_ID.to_string(),
                slot_ref: slot_ref.clone(),
                scope: scope.key(),
                name: spec.name.clone(),
            },
            AuthorityAction::Run,
        ),
        principal: AuthorityPrincipal::default(),
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        lifetime: AuthorityLifetime::Standing,
        constraints: AuthorityConstraintSet::new(vec![AuthorityConstraint::SlotBinding {
            consumer: consumer.clone(),
            audience: audience.clone(),
            generation,
        }]),
        provenance: AuthorityProvenance {
            issuer: "secret_slot_supply".into(),
            decision_actor: Some(principal.clone()),
            appearance_snapshot: Some(appearance.clone()),
            approver: None,
            request_uri: Some(request.uri.clone()),
            node_uri: None,
            rationale: None,
            delegated_from: Vec::new(),
        },
        created_at: at,
        expires_at: None,
        consumed_at: None,
        revoked_at: None,
        lapsed_at: None,
    };
    let mut ids = request.member_request_ids.clone();
    ids.sort();
    ids.dedup();
    let slot = SecretSlotRow {
        slot_ref: slot_ref.clone(),
        workspace_id: WORKSPACE_ID.to_string(),
        scope: scope.clone(),
        name: spec.name.clone(),
        description: spec.description.clone(),
        fields: spec.fields.clone(),
        grant_id: grant.id.clone(),
        requester_run_id: requester.run_id.clone(),
        source: input.source,
        source_path: input.source_path.clone(),
        request_id: ids[0].clone(),
        created_at: previous.as_ref().map_or(at, |row| row.created_at),
    };
    let evidence = serde_json::to_value(presence_of(&slot, &meta, &consumer, audience.as_ref()))
        .map_err(|error| error.to_string())?;
    let stored = SecretSlotAcceptance {
        slot_ref,
        scope,
        name: spec.name.clone(),
        fields: spec.field_names(),
        consumer,
        audience,
        generation,
        source: input.source,
        grant_id: grant.id.clone(),
    };
    let acceptance = RequestAcceptance {
        upstream_contribution: None,
        upstream_contribution_open: None,
        schema_version: 1,
        install_id: orch.anon_device_manager.device_id(),
        workspace_id: request.workspace_id.clone(),
        cohort_id: request.cohort_id.clone(),
        request_ids: ids,
        attempt_id: uuid::Uuid::new_v4().to_string(),
        actor_id: ACTOR.into(),
        kind: RequestKind::SecretSlot,
        target: request.target.clone(),
        target_identity: request.target_identity.clone(),
        binding: ActBinding::fresh(&act_digest(&stored)),
        facts_version: now_facts.latest.version,
        shown_facts_version: (now_facts.latest.version != input.facts_version
            || !changes.is_empty())
        .then_some(input.facts_version),
        rebound: changes.clone(),
        revision: request.revision,
        candidate_commit: None,
        base_commit: None,
        policy_project_id: None,
        drain: None,
        fenced_command: None,
        chained_from: None,
        carried_from: None,
        secret_slot: Some(stored),
        operator: principal.clone(),
        appearance: appearance.clone(),
        accepted_at: at,
    };
    let supply = cairn_db::storage::requests::SecretSlotSupply {
        acceptance,
        slot,
        grant,
        evidence,
    };
    let supplied = match (&keyed, &input.security_key) {
        (Some(verified), Some(key)) => {
            cairn_db::storage::requests::supply_secret_slot_with_key_proof(
                &orch.db.local,
                &supply,
                &cairn_db::storage::requests::KeyProofSettlement {
                    scope: key.scope.clone(),
                    proof: verified.proof.clone(),
                },
            )
            .await
        }
        _ => cairn_db::storage::requests::supply_secret_slot(&orch.db.local, &supply).await,
    };
    match supplied {
        Ok(_) => {
            super::delivery::kick();
            Ok(AcceptOutcome::Accepted {
                request: super::require_request(orch, &input.id).await?,
            })
        }
        Err(error) if error.to_string().contains("stale") => {
            let summary = if keyed.is_some() {
                format!(
                    "{} The values reached the sealed store, but this generation was not bound to the slot and no grant was issued. The approval was spent; review the current card before trying again.",
                    super::FACTS_REPLACED
                )
            } else {
                super::FACTS_REPLACED.into()
            };
            super::changed(orch, &request, vec![], summary).await
        }
        Err(error) => Err(super::refused(orch, &request, error.to_string())),
    }
}

// WHY: Do not include a value fingerprint: a hash of a low-entropy secret permits offline guessing.
#[doc(hidden)]
pub fn render_presence(presence: &SecretSlotPresence) -> String {
    let set_at = chrono::DateTime::from_timestamp(presence.set_at, 0)
        .map(|at| {
            at.with_timezone(&chrono::Local)
                .format("%Y-%m-%d %H:%M %Z")
                .to_string()
        })
        .unwrap_or_else(|| presence.set_at.to_string());
    let reference = match &presence.scope {
        SlotScope::Workspace => format!("credentials: {{ slot: \"{}\" }}", presence.name),
        SlotScope::Project { project_id } => format!(
            "credentials: {{ slot: \"{}\", project: \"{project_id}\" }}",
            presence.name
        ),
    };
    let audience = match &presence.audience {
        Some(audience) => format!("audience {audience}"),
        None => "no audience".to_string(),
    };
    let verified = match presence.verified_by {
        Some(VerificationMethod::DeviceOwnerAuthentication) => {
            "desktop, Touch ID or the Mac password"
        }
        Some(VerificationMethod::Fido2SecurityKeyUserPresence) => "desktop, security key",
        _ => "desktop",
    };
    format!(
        "Secret slot {} ({}) is configured: fields {}; generation {}; set {set_at} by the operator ({verified}); consumer {}; {audience}. Reference it as {reference}.",
        presence.name,
        presence.scope.label(),
        presence.fields.join(", "),
        presence.generation,
        presence.consumer.tag(),
    )
}

#[async_trait]
impl super::registry::RequestConsumer for SecretSlotConsumer {
    fn kind(&self) -> &'static str {
        KIND
    }

    fn actor(&self) -> &'static str {
        ACTOR
    }

    async fn availability(&self, _orch: &Orchestrator) -> Result<(), String> {
        Ok(())
    }

    async fn facts(
        &self,
        orch: &Orchestrator,
        request_id: Option<&str>,
        _target: Option<&str>,
    ) -> Result<ActorFacts, String> {
        let document = match request_id {
            None => Value::Null,
            Some(id) => {
                let request = cairn_db::storage::requests::get_request(&orch.db.local, id)
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or("The request does not exist")?;
                let target = spec_of(&request)?;
                let spec = target.slot.clone();
                let current = filled(orch, &spec.scope, &spec.name)
                    .await
                    .unwrap_or_else(|error| {
                        log::warn!("secret slot {} presence unavailable: {error}", spec.name);
                        None
                    });
                let binding = SecretSlotBinding {
                    scope: spec.scope.clone(),
                    consumer: spec.consumer.clone(),
                    audience: spec.audience.clone(),
                };
                let mcp = bind(orch, &binding, &spec.name)
                    .await
                    .ok()
                    .and_then(|(_, _, mcp)| mcp);
                let next_generation =
                    crate::security::broker::slot::stored(&spec.scope, &spec.name)
                        .ok()
                        .flatten()
                        .map_or(1, |meta| meta.generation + 1);
                serde_json::to_value(SecretSlotFacts {
                    next_generation,
                    replace: current.is_some(),
                    current: current.as_ref().map(presence),
                    suggested_import: target.suggested_import,
                    spec,
                    mcp,
                    binding_fixed: settings_request(&request),
                })
                .map_err(|error| error.to_string())?
            }
        };
        Ok(ActorFacts {
            upstream_contribution: None,
            upstream_contribution_open: None,
            document,
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: None,
        })
    }

    async fn validate_snapshot(
        &self,
        _orch: &Orchestrator,
        _acceptance: &RequestAcceptance,
    ) -> Result<(), String> {
        Err(
            "A secret_slot card is answered on the card, by storing it; it is never accepted"
                .into(),
        )
    }

    async fn contains_commits(
        &self,
        _orch: &Orchestrator,
        _candidate: &str,
        _required: &[String],
    ) -> Result<(), String> {
        Err("secret_slot has no commit requirements".into())
    }

    async fn executor_target(
        &self,
        _orch: &Orchestrator,
        _uri: &str,
    ) -> Result<ExecutorTarget, String> {
        Err("secret_slot has no executor target".into())
    }

    async fn verify_report(
        &self,
        _orch: &Orchestrator,
        _context: &AcceptedRequestContext,
        _report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        Err("secret_slot settles in its supply, never by a consumer report".into())
    }

    async fn dispatch(
        &self,
        _orch: &Orchestrator,
        _context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        Err("secret_slot has nothing to dispatch".into())
    }
}

pub mod storage_settings;
