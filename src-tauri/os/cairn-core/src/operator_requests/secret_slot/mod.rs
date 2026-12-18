//! `secret_slot`: an agent asks for a named secret; the operator supplies it on
//! the card, typed or read from a host file by the desktop, and binds it to one
//! consumer and audience.
//!
//! # Why this kind has its own answer path
//!
//! The generic accept persists what it accepts immutably, in the attempt's
//! acceptance and the authorization journal. A value must reach neither, so a
//! `secret_slot` card is never accepted through it (storage refuses the kind
//! there). It is answered by [`supply`], which the desktop reaches through its
//! own operator invoke after a device-owner check: the values go to the
//! sealed secret store, and one transaction then records the slot, rotates its
//! grant and settles the request with a presence report.
//!
//! # What binds
//!
//! The binding is whatever the card showed when the operator pressed Store:
//! the scope, consumer and audience, which the agent may pre-fill and the
//! operator may edit. The agent's filing is kept only as the requester's
//! assertion. The grant minted from the binding is the only thing that lets a
//! consumer use the value ([`crate::security::broker::slot`]).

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

/// How long startup registration of stored slots may take before it is
/// abandoned (cairn/6176): it runs beside startup, never on its path.
const STARTUP_REGISTRATION_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

/// The runner component for `secret_slot`. It publishes card facts; it never
/// accepts or dispatches, because the kind is answered only by [`supply`].
pub(crate) struct SecretSlotConsumer;

/// Register the consumer, give the broker its grant store, and register every
/// stored slot's values for scrubbing in the background.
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

/// Parse and check a filing's structured target: its spec's shape, and the
/// consumer and audience against live configuration. The audience is stored
/// in its canonical form.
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

/// The MCP server a consumer names, with the credential key it resolves under:
/// a workspace server for a workspace slot, the project's own for a project
/// slot.
async fn mcp_server(
    orch: &Orchestrator,
    scope: &SlotScope,
    server: &str,
) -> Result<(String, McpServerConfig), String> {
    use crate::config::mcp_servers;
    use crate::config::secrets::credential_key;
    match scope {
        SlotScope::Workspace => mcp_servers::load_workspace_mcp_servers(&orch.config_dir)
            .remove(server)
            .map(|config| (credential_key(server, None), config))
            .ok_or_else(|| format!("No workspace MCP server is named `{server}`")),
        SlotScope::Project { project_id } => {
            let project = crate::config::project_source_context::ProjectSourceContext::load_in(
                &orch.db.local,
                &orch.config_dir,
                project_id,
            )
            .await?;
            // Credentials stay keyed by checkout, whichever source declares the server.
            mcp_servers::load_project_mcp_servers(&project.source())
                .remove(server)
                .map(|config| (credential_key(server, Some(&project.checkout)), config))
                .ok_or_else(|| {
                    format!("Project {project_id} configures no MCP server named `{server}`")
                })
        }
    }
}

/// Resolve a binding to the consumer and canonical audience a grant binds,
/// checking the audience against what the consumer actually reaches: required
/// for the storage backend, the remote origin for an MCP server, none for a
/// local one.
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

/// What a local MCP server runs, read from its authored configuration: the
/// bytes its configuration digest covers, never a resolved value.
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

/// The coalescing key: one open card per slot.
pub(crate) fn coalescing_key(spec: &SecretSlotSpec) -> String {
    format!("{KIND}:{}:{}", spec.scope.key(), spec.name)
}

/// The request's target identity: the slot's scope and name.
pub(crate) fn target_identity(spec: &SecretSlotSpec) -> String {
    format!("{}/{}", spec.scope.key(), spec.name)
}

/// A filled slot: the binding its last supply recorded is one the broker's
/// admission rule admits now ([`crate::security::broker::slot::admit`]). A
/// store write that outran its transaction, or a revoked or expired grant, is
/// not filled, so the next filing offers the card again.
pub(crate) type Filled = crate::security::broker::slot::Admitted;

/// Whether the slot `name` in `scope` is filled. A store that cannot answer is
/// an error, never "not filled"; a slot never supplied is not filled whatever
/// the store's state.
pub(crate) async fn filled(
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

/// What the card and the resume text show of a slot: its row's spec, the
/// store's generation, label and supply time, and the grant's binding.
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

/// The filled slot a filing is already answered by: same spec, same binding,
/// no rotation asked. Its last supply's request carries the presence report.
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

/// The digest an acceptance's binding names: the slot, its reference and
/// generation, and the consumer and audience bound.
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

/// The operator's answer to a `secret_slot` card.
pub struct Supply {
    pub id: String,
    pub revision: i64,
    pub facts_version: i64,
    pub binding: SecretSlotBinding,
    pub source: SlotSource,
    /// The file the desktop read at the press, in file mode.
    pub source_path: Option<String>,
    /// Field name to value. Never logged, serialized or stored outside the
    /// credential store.
    pub values: BTreeMap<String, Zeroizing<String>>,
    /// The security-key tap that authorizes this supply, when the operator
    /// chose the key; `None` for the device-owner check.
    pub security_key: Option<SupplyKey>,
}

/// A key's signature over a supply's issued challenge, and the operator
/// credential's key scope it was issued in.
pub struct SupplyKey {
    pub scope: SecurityKeyScope,
    pub presented: PresentedProof,
}

/// The non-secret terms a key signs for a supply, in the text the encoding
/// takes. The consumer is encoded as [`act_digest`] encodes it.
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

/// The supplied values in the card's field order: every field the card names
/// has a nonblank value and no other is named.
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

/// Issue the security-key challenge for a supply of exactly these values,
/// binding and source to the card as the operator saw it (`facts_version`).
/// Nothing is stored; [`supply`] with the same input and the key's assertion
/// does that, and refuses any input that differs.
pub async fn prepare_supply_with_key(
    orch: &Orchestrator,
    input: &Supply,
    scope: &SecurityKeyScope,
    signer: Signer,
) -> Result<IssuedChallenge, String> {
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
    )
    .await
}

/// One lock per destination slot (scope and name), held by a supply from its
/// fresh read of the card and the slot through the store write and the
/// database commit. Without it two supplies that both read generation N would
/// both write N+1, and the loser's values could overwrite the winner's under
/// the winner's grant. Every supply runs in this runner process, so an
/// in-process lock covers them all, whichever card they came from.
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

/// Store the values the operator supplied, bind the slot to what the card
/// showed, and settle the request with a presence report.
pub async fn supply(
    orch: &Orchestrator,
    input: Supply,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<AcceptOutcome, String> {
    super::validate_operator(principal, appearance)?;
    let now_ms = chrono::Utc::now().timestamp_millis();
    // A key tap is checked below against the challenge it answers, once the
    // card and the slot are read under the slot's lock; `appearance` is then
    // the desktop credential's, which the key raises.
    if input.security_key.is_none() {
        super::meets_policy(RequestKind::SecretSlot, appearance, Some(now_ms))?;
        crate::security::local_verification::admit_appearance(orch, appearance, None).await?;
    }
    // The destination is the slot's name on the card and the scope the card
    // shows now; everything below is read fresh under that slot's lock.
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
    // The card's version against the facts standing at the press, under the
    // same rule as an acceptance (`super::accept`).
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
    // An MCP binding binds the server configuration the card shows now, and
    // no other: the card's facts carry its digest.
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
    // The key signed these exact values, binding, source and material facts
    // under its ceremony; any difference ends the ceremony before anything is
    // stored. A verified tap is then claimed (ceremony consumed, key checked
    // active, counter applied) before the sealed store is written, so a
    // revoked key, an expired ceremony or a replay stops here with nothing
    // written. A duplicate completion waits on this slot's lock and then finds
    // its ceremony spent.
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
        // Registered before it is stored: a value the registry cannot protect
        // is refused, never stored unprotected.
        for (name, value) in &fields {
            let label = spec
                .fields
                .iter()
                .find(|field| field.name == *name)
                .map_or(name.as_str(), |field| field.label.as_str());
            crate::security::broker::slot::register_supplied(&scope, &spec.name, name, value)
                .map_err(|reason| format!("{label} was not stored: {reason}."))?;
        }
        // The supplier is whoever the invoke carrying the press was
        // attributed to, with the press as its evidence; the asking agent is
        // the requester, and this runner wrote the bytes.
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
        // The store assigns the reference and the generation. A write that
        // lands here but not in the transaction below leaves the slot
        // refused, and not filled, until it is supplied again. A returned
        // error comes before the store publishes anything.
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
        // A failure here leaves the claim open: the store was written but the
        // slot is not bound, so it stays refused until supplied again, and
        // the claim reads as outcome unknown. The spent ceremony cannot retry.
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
        // A republish or a join landed after the comparison.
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

/// The resume text of a supplied slot: presence only. No value, and no
/// fingerprint of one: a short hash of a low-entropy secret is an offline
/// guessing oracle.
pub(crate) fn render_presence(presence: &SecretSlotPresence) -> String {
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
        // A filing's facts are published after it is stored, from its own
        // normalized slot; nothing is known before there is a request.
        let document = match request_id {
            None => Value::Null,
            Some(id) => {
                let request = cairn_db::storage::requests::get_request(&orch.db.local, id)
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or("The request does not exist")?;
                let target = spec_of(&request)?;
                let spec = target.slot.clone();
                // A store that cannot answer shows no current value; the
                // supply then refuses with the store's own reason.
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

#[cfg(test)]
mod tests;
