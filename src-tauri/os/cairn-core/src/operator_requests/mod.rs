mod approval_text;
#[doc(hidden)]
pub mod carry;
#[doc(hidden)]
pub mod chain;
pub mod create_bucket;
pub mod create_thread;
#[doc(hidden)]
pub mod delivery;
pub mod fenced_command;
pub mod grant;
pub mod not_started;
pub mod operator_origin;
pub mod project_preferences;
pub mod registry;
pub mod remote;
pub use remote::remote_project_for_request;
#[doc(hidden)]
pub mod republish;
pub mod resolution;
pub mod search_upgrade;
pub mod secret_slot;
pub mod security_key;
pub mod settings_change;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing;
pub mod upstream_contribution;
pub mod wait;

use std::sync::Arc;

use cairn_common::authorization::ActBinding;
use cairn_common::identity::{
    AppearanceSnapshot, AppearanceTransport, PrincipalRef, SignedAct, VerificationMethod,
};
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::*;
use cairn_db::storage::requests as store;
use cairn_uri::{parse_uri, CairnResource};
use serde_json::{json, Value};

use crate::orchestrator::Orchestrator;
use crate::security::Sanitizer;
use cairn_common::adjustment::Adjustment;
use cairn_core_base::storage::RowExt;
use cairn_core_base::threads::headlines;
use cairn_domain::commit_refusal::{commit_revision, not_reachable_on_main};
pub use operator_origin::{InvokeAuthority, OperatorOrigin};
use registry::{ActorFacts, ConsumerReport, RequestConsumer};

#[doc(hidden)]
pub fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn scrub_text(mut value: String) -> String {
    Sanitizer::exact().text_in_place(&mut value);
    value
}

fn scrub_document(mut value: Value) -> Value {
    Sanitizer::exact().json(&mut value);
    value
}

async fn decorate(orch: &Orchestrator, mut request: OperatorRequest) -> OperatorRequest {
    let available = consumer(orch, request.kind).await;
    request.unavailable_reason = match available {
        Err(error) => Some(error),
        Ok(adapter) if matches!(request.state, RequestState::Accepted | RequestState::Acting) => {
            request.progress = adapter.progress(orch).map(scrub_text);
            carry::waiting(orch, &request).await
        }
        Ok(_) if request.state != RequestState::Open => None,
        Ok(adapter) => {
            let stale = request.facts.as_ref().is_none_or(|facts| {
                facts.revision != request.revision || facts.schema_version != 1
            });
            let refresh_error = if stale {
                match publish(orch, &request, adapter.as_ref()).await {
                    Ok(_) => match store::get_request(&orch.db.local, &request.id).await {
                        Ok(Some(refreshed)) => {
                            request = refreshed;
                            None
                        }
                        Ok(None) => Some("Request disappeared while refreshing actor facts".into()),
                        Err(error) => Some(format!("Request facts could not be read: {error}")),
                    },
                    Err(error) => Some(format!("Actor facts are unavailable: {error}")),
                }
            } else {
                None
            };
            refresh_error.or_else(|| {
                request
                    .facts
                    .as_ref()
                    .and_then(|facts| facts.unavailable.clone())
            })
        }
    };
    request.unavailable_reason = request.unavailable_reason.map(scrub_text);
    request.available = request.unavailable_reason.is_none();
    if let Ok(definition) = registry::definition(request.kind.as_str()) {
        request.verification_floor = definition.verification_floor;
    }
    if request.kind == RequestKind::SettingsChange {
        request.verification_floor = settings_change::target_floor(request.target.as_deref())
            .unwrap_or(cairn_common::identity::VerificationLevel::LocalUserVerification);
    }
    request
}

pub async fn list(
    orch: &Orchestrator,
    filter: RequestFilter,
    limit: Option<usize>,
) -> Result<Vec<OperatorRequest>, String> {
    let requests = store::list_requests(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        &filter,
        limit,
    )
    .await
    .map_err(|error| error.to_string())?;
    let mut out = Vec::with_capacity(requests.len());
    for request in requests {
        out.push(decorate(orch, request).await);
    }
    attach_headlines(orch, &mut out).await;
    Ok(out)
}

fn asking_origin(request: &OperatorRequest) -> Option<&str> {
    request
        .requesters
        .iter()
        .find(|asker| asker.active)
        .or(request.requesters.first())
        .map(|asker| asker.origin_uri.as_str())
}

async fn attach_headlines(orch: &Orchestrator, requests: &mut [OperatorRequest]) {
    use std::collections::HashMap;
    let mut indexes: HashMap<String, Option<HeadlineIndex>> = HashMap::new();
    for request in requests.iter_mut() {
        let Some(origin) = asking_origin(request).map(str::to_string) else {
            continue;
        };
        let Some(key) = parse_uri(&origin).and_then(|r| r.project().map(str::to_ascii_lowercase))
        else {
            continue;
        };
        if !indexes.contains_key(&key) {
            let index = headline_index(orch, &key).await;
            indexes.insert(key.clone(), index);
        }
        if let Some(Some((project_key, index))) = indexes.get(&key) {
            request.headline = headlines::about(index, project_key, &[&request.uri, &origin]);
        }
    }
}

type HeadlineIndex = (
    String,
    std::collections::HashMap<String, cairn_common::headlines::HeadlineAbout>,
);

async fn headline_index(orch: &Orchestrator, key: &str) -> Option<HeadlineIndex> {
    for db in orch.db.all_dbs().await {
        let found = db
            .query_all(
                "SELECT id, key FROM projects WHERE key = ?1 COLLATE NOCASE",
                cairn_db::turso::params![key.to_string()],
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await;
        let Ok(Some((id, project_key))) = found.map(|rows| rows.into_iter().next()) else {
            continue;
        };
        return match headlines::by_ref(&db, &id, &project_key).await {
            Ok(index) => Some((project_key, index)),
            Err(error) => {
                log::warn!("request headlines for {project_key} unavailable: {error}");
                None
            }
        };
    }
    None
}

pub use store::FACT_KIND_REQUEST_SETTLED;

pub async fn resolve_address(
    orch: &Orchestrator,
    segment: &str,
) -> Result<Option<cairn_db::storage::address_numbers::Resolved>, String> {
    use cairn_db::storage::address_numbers::{resolve, Numbered};
    resolve(&orch.db.local, Numbered::OperatorRequest, None, segment).await
}

pub async fn subscribe_settlement(
    orch: &Orchestrator,
    job_id: &str,
    request_id: &str,
    created_by: &str,
) -> Result<(), String> {
    store::subscribe_settlement(
        &orch.db.local,
        job_id,
        request_id,
        created_by,
        orch.fleet.runner_incarnation().unwrap_or("install-local"),
        chrono::Utc::now().timestamp_millis(),
    )
    .await
    .map_err(|error| error.to_string())?;
    delivery::kick();
    Ok(())
}

pub async fn unsubscribe_settlement(
    orch: &Orchestrator,
    job_id: &str,
    request_uri: &str,
) -> Result<usize, String> {
    store::unsubscribe_settlement(&orch.db.local, job_id, request_uri)
        .await
        .map(|count| count as usize)
        .map_err(|error| error.to_string())
}

#[cfg(feature = "test-utils")]
pub async fn drain_request_outbox(orch: &Orchestrator) -> Result<usize, String> {
    delivery::drain_once(orch).await
}

async fn lookup(orch: &Orchestrator, segment: &str) -> Result<Option<OperatorRequest>, String> {
    let Some(resolved) = resolve_address(orch, segment).await? else {
        return Ok(None);
    };
    store::get_request(&orch.db.local, &resolved.id)
        .await
        .map_err(|error| error.to_string())
}

pub async fn get(orch: &Orchestrator, id: &str) -> Result<Option<OperatorRequest>, String> {
    match lookup(orch, id).await? {
        Some(request) => {
            let mut one = [decorate(orch, request).await];
            attach_headlines(orch, &mut one).await;
            let [request] = one;
            Ok(Some(request))
        }
        None => Ok(None),
    }
}

pub async fn refresh(orch: &Orchestrator, id: &str) -> Result<Option<OperatorRequest>, String> {
    if let Some(request) = lookup(orch, id).await? {
        if request.state == RequestState::Open {
            let adapter = consumer(orch, request.kind).await?;
            publish(orch, &request, adapter.as_ref()).await?;
        }
    }
    get(orch, id).await
}

#[doc(hidden)]
pub async fn require_request(orch: &Orchestrator, id: &str) -> Result<OperatorRequest, String> {
    get(orch, id)
        .await?
        .ok_or_else(|| format!("Operator request {id} does not exist on this install"))
}

async fn consumer(
    orch: &Orchestrator,
    kind: RequestKind,
) -> Result<Arc<dyn RequestConsumer>, String> {
    let adapter = orch.operator_requests.consumer(kind.as_str())?;
    adapter.availability(orch).await.map_err(scrub_text)?;
    Ok(adapter)
}

#[doc(hidden)]
pub struct Origin {
    pub uri: String,
    pub home: String,
    pub owner: String,
    acting_thread_id: Option<String>,
    pub run_id: String,
    pub principal: PrincipalRef,
    appearance: AppearanceSnapshot,
}

#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum Filer<'a> {
    Run(&'a CallbackRequest),
    Operator {
        origin: &'a OperatorOrigin,
        from: OperatorSource<'a>,
    },
}

#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum OperatorSource<'a> {
    Issue(&'a str),
    StorageSettings,
}

impl Filer<'_> {
    async fn origin(self, orch: &Orchestrator) -> Result<Origin, String> {
        match self {
            Filer::Run(request) => origin(orch, request).await,
            Filer::Operator {
                origin,
                from: OperatorSource::Issue(issue_id),
            } => operator_filing_origin(orch, origin, issue_id).await,
            Filer::Operator {
                origin,
                from: OperatorSource::StorageSettings,
            } => Ok(settings_filing_origin(origin)),
        }
    }
}

// WHY: No destination or owner: delivery would retry forever on a
// settings address, so the dialog reads the outcome from the live card.
fn settings_filing_origin(operator: &OperatorOrigin) -> Origin {
    Origin {
        uri: STORAGE_SETTINGS_ORIGIN.into(),
        home: String::new(),
        owner: String::new(),
        acting_thread_id: None,
        run_id: String::new(),
        principal: operator.principal().clone(),
        appearance: operator.appearance().clone(),
    }
}

async fn operator_filing_origin(
    orch: &Orchestrator,
    operator: &OperatorOrigin,
    issue_id: &str,
) -> Result<Origin, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, issue_id)
        .await
        .map_err(|error| error.to_string())?;
    let issue_id = issue_id.to_string();
    let (uri, owner) = db
        .read(move |conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                use cairn_db::lineage;
                let uri = lineage::issue_uri_conn(conn, &issue_id).await?;
                let owner = lineage::issue_parent_thread_conn(conn, &issue_id)
                    .await?
                    .map_or_else(|| uri.clone(), |(_, uri)| uri);
                Ok((uri, owner))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    Ok(Origin {
        home: uri.clone(),
        uri,
        owner,
        acting_thread_id: None,
        run_id: String::new(),
        principal: operator.principal().clone(),
        appearance: operator.appearance().clone(),
    })
}

#[doc(hidden)]
pub async fn origin(orch: &Orchestrator, request: &CallbackRequest) -> Result<Origin, String> {
    if request.row_write_origin().is_some() {
        return Err("Operator requests must be filed by an authenticated issue or thread run, not a page or service".into());
    }
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    let parsed = parse_uri(&agent.home);
    let service_home = match parsed.as_ref().and_then(cairn_uri::thread_home_path) {
        Some((_, _, path)) => path.first().is_some_and(|part| part == "services"),
        None => matches!(parsed, Some(CairnResource::ProjectService { .. })),
    };
    if service_home {
        return Err("Services cannot file operator requests as a thread".into());
    }
    let (ctx, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await?;
    if matches!(ctx.agent_config_id.as_deref(), Some("service" | "action")) {
        return Err("Services cannot file operator requests as a thread".into());
    }
    let job_id = agent.job_id.clone();
    let (uri, owner, acting_thread_id) = db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            use cairn_db::lineage;
            if let Some(issue_id) = lineage::issue_for_job_conn(conn, &job_id).await? {
                let uri = lineage::issue_uri_conn(conn, &issue_id).await?;
                let owner = lineage::issue_parent_thread_conn(conn, &issue_id).await?
                    .map_or_else(|| uri.clone(), |(_, uri)| uri);
                return Ok((uri, owner, None));
            }
            let thread = lineage::owning_thread_conn(conn, &job_id).await?
                .ok_or_else(|| cairn_core_base::storage::DbError::Row("Only an authenticated issue or thread run can file an operator request".into()))?;
            let (project, home) = lineage::home_for_thread_conn(conn, &thread.thread_id).await?
                .ok_or_else(|| cairn_core_base::storage::DbError::Row("Request thread is unavailable".into()))?;
            let uri = cairn_uri::build_thread_uri(&project, &home);
            Ok((uri.clone(), uri, Some(thread.thread_id)))
        })
    }).await.map_err(|error| error.to_string())?;
    let (principal, appearance) = agent.appearance(now().saturating_mul(1000))?;
    Ok(Origin {
        uri,
        home: agent.home,
        owner,
        acting_thread_id,
        run_id: agent.run_id,
        principal,
        appearance,
    })
}

#[doc(hidden)]
pub fn waiting_uris(waiting: Vec<String>) -> Result<Vec<String>, String> {
    if waiting.len() > 100 {
        return Err("At most 100 waiting issue/thread URIs may be filed at once".into());
    }
    let mut canonical = Vec::new();
    for uri in waiting {
        let resource = parse_uri(&uri).ok_or_else(|| {
            format!("Invalid waiting URI {uri}; use a canonical issue or thread URI")
        })?;
        let allowed = matches!(resource, CairnResource::Issue { .. })
            || cairn_uri::thread_root(&resource).is_some();
        if !allowed {
            return Err(format!(
                "Waiting URI {uri} must name a canonical issue or thread"
            ));
        }
        canonical.push(resource.to_uri());
    }
    canonical.sort();
    canonical.dedup();
    Ok(canonical)
}

fn commit_id(commit: &str) -> bool {
    matches!(commit.len(), 40 | 64)
        && commit
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

const MAX_REQUIRED_COMMITS: usize = 100;

const RESOLVED_COMMIT: &str =
    "a rebuild stores each required commit as the full id its revision named on main when filed";

async fn resolve_required_commits(
    orch: &Orchestrator,
    adapter: &dyn RequestConsumer,
    main: &str,
    entries: &[String],
) -> Result<(Vec<String>, Vec<Adjustment>), String> {
    if entries.len() > MAX_REQUIRED_COMMITS {
        return Err(format!(
            "rebuild requirements.commits names {} commits; at most {MAX_REQUIRED_COMMITS} may be required",
            entries.len()
        ));
    }
    let mut resolved = Vec::with_capacity(entries.len());
    let mut adjustments = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        let location = format!("requirements.commits[{index}]");
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            return Err(format!(
                "rebuild `{location}` is empty; name a commit on main by its id, a prefix of it, or a branch"
            ));
        }
        let commit = adapter
            .resolve_commit(orch, &commit_revision(trimmed))
            .await
            .map_err(|refusal| refusal.describe("rebuild", &location, entry))?;
        adapter
            .contains_commits(orch, main, std::slice::from_ref(&commit))
            .await
            .map_err(|why| {
                format!(
                    "rebuild refuses unlanded requirement `{location}` `{entry}`: {}; a rebuild builds main, so it can require only a landed commit ({why})",
                    not_reachable_on_main(&commit, main)
                )
            })?;
        if commit != *entry {
            adjustments.push(Adjustment::new(
                location,
                format!("`{entry}`"),
                format!("`{commit}`"),
                RESOLVED_COMMIT,
            ));
        }
        resolved.push(commit);
    }
    resolved.sort();
    resolved.dedup();
    Ok((resolved, adjustments))
}

fn required_text<'a>(value: &'a Option<String>, name: &str) -> Result<&'a str, String> {
    value
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("Actor facts are unavailable: missing {name}"))
}

#[allow(clippy::too_many_arguments)]
async fn identical_open_filing(
    orch: &Orchestrator,
    kind: RequestKind,
    origin: &str,
    home: &str,
    install: &str,
    rationale: &str,
    filing: &Value,
    waiting: &[String],
) -> Result<Option<(String, String)>, String> {
    let mut offset = 0;
    loop {
        let cards = store::list_requests(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &RequestFilter {
                status: Some(RequestState::Open),
                kind: Some(kind),
                requester: Some(origin.into()),
                offset: Some(offset),
                ..Default::default()
            },
            Some(200),
        )
        .await
        .map_err(|error| error.to_string())?;
        let count = cards.len();
        for card in cards {
            if card.target_identity != install {
                continue;
            }
            for contribution in card.requesters {
                if contribution.active
                    && contribution.origin_uri == origin
                    && contribution.wake_destination == home
                    && card.member_request_ids.contains(&contribution.request_id)
                    && contribution.rationale == rationale
                    && same_addresses(&contribution.waiting, waiting)
                    && contribution.normalized_target.get("filing") == Some(filing)
                {
                    return Ok(Some((contribution.request_id, contribution.id)));
                }
            }
        }
        if count < 200 {
            return Ok(None);
        }
        offset += 200;
    }
}

fn same_addresses(stored: &[String], asked: &[String]) -> bool {
    let canonical = |uris: &[String]| {
        uris.iter()
            .map(|uri| cairn_uri::canonicalize_uri_identity(uri))
            .collect::<std::collections::BTreeSet<_>>()
    };
    canonical(stored) == canonical(asked)
}

fn text_target(kind: RequestKind, target: Option<Value>) -> Result<Option<String>, String> {
    match target {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text)),
        Some(_) => Err(format!(
            "{} takes a string target; only fenced_command declares a structured one",
            kind.as_str()
        )),
    }
}

pub async fn file(
    orch: &Orchestrator,
    request: &CallbackRequest,
    input: FileOperatorRequest,
) -> Result<FiledOperatorRequest, String> {
    file_for(orch, request, input, false).await
}

#[doc(hidden)]
pub async fn file_for(
    orch: &Orchestrator,
    request: &CallbackRequest,
    input: FileOperatorRequest,
    answered_by_call: bool,
) -> Result<FiledOperatorRequest, String> {
    file_inner(orch, Filer::Run(request), input, None, answered_by_call).await
}

pub async fn file_from_storage_settings(
    orch: &Orchestrator,
    operator: &OperatorOrigin,
    input: FileOperatorRequest,
) -> Result<FiledOperatorRequest, String> {
    file_inner(
        orch,
        Filer::Operator {
            origin: operator,
            from: OperatorSource::StorageSettings,
        },
        input,
        None,
        false,
    )
    .await
}

#[doc(hidden)]
pub async fn file_frozen(
    orch: &Orchestrator,
    filer: Filer<'_>,
    input: FileOperatorRequest,
    frozen: String,
) -> Result<FiledOperatorRequest, String> {
    file_inner(orch, filer, input, Some(frozen), false).await
}

async fn file_inner(
    orch: &Orchestrator,
    filer: Filer<'_>,
    input: FileOperatorRequest,
    frozen: Option<String>,
    answered_by_call: bool,
) -> Result<FiledOperatorRequest, String> {
    let request = match filer {
        Filer::Run(request) => Some(request),
        Filer::Operator {
            from: OperatorSource::Issue(_),
            ..
        } => {
            let adopt = input.kind == RequestKind::UpstreamContribution
                && !answered_by_call
                && frozen.as_deref().is_some_and(|frozen| {
                    upstream_contribution::decode(Some(frozen))
                        .is_ok_and(|filing| filing.act == ContributionAct::Adopt)
                });
            if !adopt {
                return Err("The operator files only the adopt act of a stewardship round it starts; nothing was filed".into());
            }
            None
        }
        Filer::Operator {
            from: OperatorSource::StorageSettings,
            ..
        } => {
            let slot = input.kind == RequestKind::SecretSlot
                && frozen.is_none()
                && !answered_by_call
                && input.target.as_ref().is_some_and(|target| {
                    serde_json::from_value::<cairn_common::secret_slot::SecretSlotTarget>(
                        target.clone(),
                    )
                    .is_ok_and(|target| {
                        target.slot.consumer
                            == cairn_common::secret_slot::SlotConsumerSpec::StorageBackend
                            && !target.rotate
                            && target.suggested_import.is_none()
                    })
                });
            if !slot {
                return Err("From Settings → Storage the operator files only a storage_backend secret_slot; nothing was filed".into());
            }
            None
        }
    };
    let settings = matches!(
        filer,
        Filer::Operator {
            from: OperatorSource::StorageSettings,
            ..
        }
    );
    let kind = input.kind;
    let run_request = move || {
        request.ok_or_else(|| format!("{} is filed by a run, not by the operator", kind.as_str()))
    };
    if input.kind == RequestKind::CreateThread {
        return Err("A thread is requested by appending {name, jurisdiction} to the threads collection it would live in (cairn://p/PROJECT/threads, or a parent thread's cairn:~/threads), which checks who may ask and files the request; it is not filed here.".into());
    }
    if input.kind == RequestKind::SettingsChange {
        return Err("Propose a settings change by patching its settings section".into());
    }
    if input.kind == RequestKind::CreateBucket {
        return Err("A bucket is requested by the thread that will own it, through the bucket service (operator_requests::create_bucket::request_create today; the agent-facing buckets collection arrives with Slice 3 of tenet 1551), which checks that the caller acts for that thread and files the request; it is not filed here.".into());
    }
    if input.kind == RequestKind::ProjectPreferences {
        return Err("A change to project preferences is proposed by a thread writing cairn:@/preferences (append, patch or replace); it is not filed here.".into());
    }
    if input.kind.filed_by_cairn() {
        return Err(format!(
            "{} is filed by Cairn itself when a build needs it; it is not filed here.",
            input.kind.as_str()
        ));
    }
    if input.act.is_some() && input.kind != RequestKind::UpstreamContribution {
        return Err(format!(
            "`act` belongs to upstream_contribution; {} takes none",
            input.kind.as_str()
        ));
    }
    if input.draft.is_some() && input.kind != RequestKind::UpstreamContribution {
        return Err(format!(
            "`title`, `body` and `inReplyTo` belong to upstream_contribution; {} takes none",
            input.kind.as_str()
        ));
    }
    let draft = input.draft.clone();
    let filed_target = input.target.is_some();
    let adapter = consumer(orch, input.kind).await?;
    let Origin {
        uri: origin_uri,
        home: wake_destination,
        owner: owner_uri,
        run_id,
        principal,
        appearance,
        ..
    } = filer.origin(orch).await?;
    if input.rationale.trim().is_empty() || input.rationale.len() > 65_536 {
        return Err(
            "An operator request requires a nonblank rationale of at most 65536 bytes".into(),
        );
    }
    let mut waiting = waiting_uris(input.waiting)?;
    if waiting.is_empty()
        && request.is_some()
        && matches!(
            input.kind,
            RequestKind::FencedCommand
                | RequestKind::SecretSlot
                | RequestKind::UpstreamContribution
        )
    {
        waiting.push(origin_uri.clone());
    }
    let slot = match input.kind {
        RequestKind::SecretSlot => {
            let slot = secret_slot::freeze(orch, input.target.as_ref()).await?;
            let answered = if settings {
                secret_slot::filled_for_settings(orch, &slot).await?
            } else {
                secret_slot::already_filled(orch, &slot).await?
            };
            if let Some(id) = answered {
                return Ok(FiledOperatorRequest {
                    request: require_request(orch, &id).await?,
                    contribution_id: String::new(),
                    created: false,
                    origin_uri,
                    wake_destination,
                    adjustments: Vec::new(),
                    scratch_notice: None,
                });
            }
            Some(slot)
        }
        _ => None,
    };
    let target_text = match input.kind {
        RequestKind::FencedCommand => Some(fenced_command::encode_act(
            &fenced_command::freeze(orch, run_request()?, input.target.as_ref()).await?,
        )?),
        RequestKind::SecretSlot => slot.as_ref().map(|slot| slot.slot.name.clone()),
        RequestKind::Grant => Some(grant::encode_act(
            &grant::freeze(orch, run_request()?, input.target.as_ref()).await?,
        )?),
        RequestKind::UpstreamContribution => Some(match &frozen {
            Some(frozen) => frozen.clone(),
            None => {
                orch.upstream()
                    .freeze(
                        orch,
                        run_request()?,
                        filed_target,
                        input.act,
                        draft.as_ref(),
                    )
                    .await?
            }
        }),
        kind => text_target(kind, input.target)?,
    };
    let facts = match (input.kind, &frozen, target_text.as_deref()) {
        (RequestKind::UpstreamContribution, None, Some(target)) => {
            orch.upstream()
                .filing_facts(orch, target, draft.as_ref())
                .await?
        }
        _ => adapter.facts(orch, None, target_text.as_deref()).await?,
    };
    let install = orch.anon_device_manager.device_id();
    let mut requirements = input.requirements;
    let mut adjustments = Vec::new();
    if input.kind == RequestKind::Rebuild && !requirements.commits.is_empty() {
        let main = required_text(&facts.main_commit, "main commit")?;
        let (commits, adjusted) =
            resolve_required_commits(orch, adapter.as_ref(), main, &requirements.commits).await?;
        requirements.commits = commits;
        adjustments = adjusted;
    }
    let mut explicit_requirements = requirements.clone();
    explicit_requirements.commits.sort();
    explicit_requirements.commits.dedup();
    let filing = match &slot {
        Some(slot) => json!({"target":slot,"requirements":explicit_requirements}),
        None => json!({"target":target_text,"requirements":explicit_requirements}),
    };
    let rationale = scrub_text(input.rationale);
    if input.kind == RequestKind::Rebuild && !answered_by_call {
        if let Some((id, contribution_id)) = identical_open_filing(
            orch,
            input.kind,
            &origin_uri,
            &wake_destination,
            &install,
            &rationale,
            &filing,
            &waiting,
        )
        .await?
        {
            return Ok(FiledOperatorRequest {
                request: require_request(orch, &id).await?,
                contribution_id,
                created: false,
                origin_uri,
                wake_destination,
                adjustments,
                scratch_notice: None,
            });
        }
    }
    let (target, identity, key, minimum, mut normalized) = match input.kind {
        RequestKind::Rebuild => {
            if target_text.is_some() {
                return Err(
                    "rebuild has no target; use requirements.commits for verification".into(),
                );
            }
            if requirements.commits.is_empty() {
                requirements
                    .commits
                    .push(required_text(&facts.main_commit, "main commit")?.to_string());
            }
            (
                None,
                install.clone(),
                format!("rebuild:{install}"),
                None,
                json!({"commits":requirements.commits}),
            )
        }
        RequestKind::LiftDrain => {
            if !requirements.commits.is_empty() {
                return Err("requirements.commits is supported only for rebuild".into());
            }
            let uri = target_text
                .as_deref()
                .ok_or("lift_drain requires a canonical public executor URI")?;
            let parsed =
                parse_uri(uri).ok_or("lift_drain requires a canonical public executor URI")?;
            if !matches!(&parsed, CairnResource::Executor { .. }) || parsed.to_uri() != uri {
                return Err("lift_drain requires a canonical public executor URI".into());
            }
            let resolved = adapter.executor_target(orch, uri).await?;
            if resolved.uri != uri
                || resolved.executor_id.is_empty()
                || cairn_config::fleet::FleetConfig::drain_key(&resolved.executor_id)
                    != resolved.drain_key
            {
                return Err("lift_drain target must resolve to the canonical stable executor identity and FleetConfig drain key".into());
            }
            (
                Some(resolved.uri.clone()),
                resolved.executor_id.clone(),
                format!("lift_drain:{}", resolved.executor_id),
                None,
                json!({"executorUri":resolved.uri,"executorId":resolved.executor_id,"drainKey":resolved.drain_key}),
            )
        }
        RequestKind::FencedCommand => {
            if !requirements.commits.is_empty() {
                return Err("requirements.commits is supported only for rebuild".into());
            }
            let encoded = target_text
                .clone()
                .ok_or("fenced_command requires a target")?;
            let act = fenced_command::decode_act(Some(&encoded))?;
            (
                Some(encoded.clone()),
                act.executor_id.clone(),
                fenced_command::coalescing_key(&encoded),
                None,
                json!({"act":act}),
            )
        }
        RequestKind::SecretSlot => {
            if !requirements.commits.is_empty() {
                return Err("requirements.commits is supported only for rebuild".into());
            }
            let slot = slot.ok_or("secret_slot requires `slot`")?;
            (
                Some(slot.slot.name.clone()),
                secret_slot::target_identity(&slot.slot),
                secret_slot::coalescing_key(&slot.slot),
                None,
                json!({"slot":slot}),
            )
        }
        RequestKind::UpstreamContribution => {
            if !requirements.commits.is_empty() {
                return Err("requirements.commits is supported only for rebuild".into());
            }
            let encoded = target_text
                .clone()
                .ok_or("upstream_contribution requires its frozen filing")?;
            let filing = upstream_contribution::decode_any(Some(&encoded))?;
            (
                Some(encoded),
                crate::models::contribution_filing::target_identity(&filing),
                crate::models::contribution_filing::coalescing_key(&filing),
                None,
                json!({"act": filing.act.as_str(), "executionId": filing.execution_id}),
            )
        }
        RequestKind::Grant => {
            if !requirements.commits.is_empty() {
                return Err("requirements.commits is supported only for rebuild".into());
            }
            let encoded = target_text.clone().ok_or("grant requires its frozen act")?;
            let act = grant::decode_act(Some(&encoded))?;
            (
                Some(encoded.clone()),
                act.target_identity(),
                grant::coalescing_key(&encoded),
                None,
                json!({"act": act}),
            )
        }
        RequestKind::CreateThread
        | RequestKind::CreateBucket
        | RequestKind::SearchUpgrade
        | RequestKind::SettingsChange
        | RequestKind::ProjectPreferences => {
            unreachable!("refused at the top of file_inner")
        }
    };
    normalized["filing"] = filing;
    let contribution = RequestContribution {
        id: String::new(),
        request_id: String::new(),
        origin_uri,
        run_id,
        principal,
        wake_destination,
        owner_uri,
        answered_by_call,
        rationale,
        waiting,
        requirements,
        minimum_target: minimum,
        normalized_target: normalized,
        active: true,
        satisfied_by_attempt: None,
        withdrawal: None,
        created_at: 0,
        filer_appearance: matches!(filer, Filer::Operator { .. }).then_some(appearance),
    };
    let normalized = store::NormalizedRequest {
        workspace_id: crate::authorization::WORKSPACE_ID.into(),
        kind: input.kind,
        target,
        target_identity: identity,
        coalescing_key: Some(key),
        contribution,
    };
    if request.is_none() {
        let filed = if settings {
            store::file_operator_slot(&orch.db.local, &normalized, now()).await
        } else {
            store::file_operator_adopt(&orch.db.local, &normalized, now()).await
        };
        let mut filed = filed.map_err(|error| error.to_string())?;
        filed.request = require_request(orch, &filed.request.id).await?;
        return Ok(filed);
    }
    let filing_issue =
        resolution::filing_issue(orch, input.kind, normalized.target.as_deref()).await?;
    let scratch_notice = if filing_issue.is_some() {
        let act = fenced_command::decode_act(normalized.target.as_deref())?;
        fenced_command::check_filing_scratch(orch, &act).await?
    } else {
        None
    };
    let filing_guard = if let Some(issue) = &filing_issue {
        Some(issue.lock().await)
    } else {
        None
    };
    let filing_generation = if let Some(issue) = &filing_issue {
        let (generation, terminal) = issue.reconcile_locked(orch).await?;
        if terminal {
            return Err("The filing issue is resolved; no run request was filed".into());
        }
        Some(generation)
    } else {
        None
    };
    let mut filed =
        store::file_request_from_issue(&orch.db.local, &normalized, filing_generation, now())
            .await
            .map_err(|error| error.to_string())?;
    drop(filing_guard);
    if let Some(draft) = draft.as_ref().filter(|_| frozen.is_none()) {
        orch.upstream()
            .record_draft(orch, &filed, draft)
            .await
            .map_err(|error| {
                format!(
                    "{} was filed, but its drafted text could not be stored ({error}); withdraw \
                     it and file again",
                    filed.request.uri
                )
            })?;
    }
    filed.request = require_request(orch, &filed.request.id).await?;
    filed.adjustments = adjustments;
    filed.scratch_notice = scratch_notice;
    Ok(filed)
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WithdrawalInput {
    withdraw: bool,
    origin: Option<String>,
    reason: Option<String>,
}

impl WithdrawalInput {
    pub fn parse(payload: &Value) -> Result<Self, String> {
        let input: Self = serde_json::from_value(payload.clone()).map_err(|e| {
            format!("Withdrawal accepts only withdraw:true and optional origin and reason: {e}")
        })?;
        if !input.withdraw {
            return Err("Withdrawal requires withdraw:true".into());
        }
        for (key, value) in [("origin", &input.origin), ("reason", &input.reason)] {
            if payload.get(key).is_some()
                && value.as_ref().is_none_or(|value| value.trim().is_empty())
            {
                return Err(format!("Withdrawal {key} must be a nonblank string"));
            }
        }
        Ok(input)
    }
}

pub struct WithdrawalResult {
    pub request: OperatorRequest,
    pub contribution_ids: Vec<String>,
}

async fn issue_parent(
    db: &cairn_core_base::storage::LocalDb,
    project: &str,
    number: i32,
) -> Result<Option<(String, String)>, String> {
    let project = project.to_owned();
    db.read(move |conn| {
        let project = project.clone();
        Box::pin(async move {
            cairn_db::lineage::issue_parent_for_address_conn(conn, &project, number).await
        })
    })
    .await
    .map_err(|error| {
        format!("Could not read current issue lineage: {error}; nothing was withdrawn")
    })
}

pub async fn withdraw_with(
    orch: &Orchestrator,
    request: &CallbackRequest,
    id: &str,
    input: WithdrawalInput,
) -> Result<WithdrawalResult, String> {
    let actor = withdrawal_actor(orch, request).await?;
    withdraw_as(orch, actor, id, input).await
}

async fn withdrawal_actor(
    orch: &Orchestrator,
    request: &CallbackRequest,
) -> Result<Origin, String> {
    origin(orch, request)
        .await
        .map_err(|error| format!("{error}; nothing was withdrawn"))
}

async fn withdraw_granted_before_start(
    orch: &Orchestrator,
    request: &OperatorRequest,
    contribution_ids: &[String],
) -> Result<Option<store::InterruptedWithdrawal>, String> {
    let Some(attempt) = request.attempts.iter().find(|attempt| {
        request.current_attempt.as_deref() == Some(attempt.id.as_str())
            && attempt.state == RequestState::Acting
    }) else {
        return Ok(None);
    };
    let Some(accepted) = attempt
        .acceptance
        .fenced_command
        .as_ref()
        .filter(|accepted| accepted.act.declaration.is_none())
    else {
        return Ok(None);
    };
    if !store::attempt_granted(&orch.db.local, &attempt.id)
        .await
        .map_err(|error| error.to_string())?
    {
        return Ok(None);
    }
    let active: std::collections::BTreeSet<_> = request
        .requesters
        .iter()
        .filter(|contribution| contribution.active)
        .map(|contribution| &contribution.id)
        .collect();
    if active != contribution_ids.iter().collect() {
        return Err("The active contributions changed or another contribution stands on this request; nothing was withdrawn".into());
    }
    let executor = &accepted.act.executor_id;
    let generation = orch.fleet.live_generation(executor).ok_or(
        "The executor is not connected to confirm pre-start withdrawal; the attempt remains under its existing outcome tracking",
    )?;
    let identity = (
        fenced_command_cell_request_id(&attempt.id),
        attempt.id.clone(),
    );
    let confirmed = orch
        .fleet
        .cancel_before_start(executor, generation, &identity)
        .await
        .map_err(|error| format!("{error}; pre-start withdrawal could not be confirmed"))?;
    if !confirmed {
        return Err("The executor could not fence the command before startup; the attempt remains under its existing outcome tracking".into());
    }
    Ok(Some(store::InterruptedWithdrawal {
        attempt: attempt.clone(),
        acknowledged_pre_start: true,
        reason: "Withdrawn by its filer before startup; nothing ran".into(),
    }))
}

async fn withdraw_as(
    orch: &Orchestrator,
    actor: Origin,
    id: &str,
    input: WithdrawalInput,
) -> Result<WithdrawalResult, String> {
    use std::collections::BTreeMap;

    let current = require_request(orch, id).await?;
    let mut active = BTreeMap::<String, Vec<String>>::new();
    for c in current
        .requesters
        .iter()
        .filter(|c| c.active && c.request_id == id)
    {
        active
            .entry(c.origin_uri.clone())
            .or_default()
            .push(c.id.clone());
    }
    let direct = active.contains_key(&actor.uri)
        && input
            .origin
            .as_ref()
            .is_none_or(|selected| selected == &actor.uri);
    let mut parent = None;
    let mut withdrawer_uri = actor.uri.clone();
    let mut retained = None;
    let mut routed_parent = None;
    let selected = if direct {
        actor.uri.clone()
    } else {
        if current.state != RequestState::Open {
            retained = store::retained_unsent_attempt(&orch.db.local, id)
                .await
                .map_err(|error| format!("{error}; nothing was withdrawn"))?;
            if retained.is_none() {
                return Err("A parent thread can withdraw contributions only while the request is open, or an accepted run request that outlived its filing issue's merge or done before it was sent; nothing was withdrawn".into());
            }
        }
        let mut eligible = BTreeMap::new();
        let mut standing = Vec::new();
        for candidate in active.keys() {
            let mut who = candidate.clone();
            if let Some(CairnResource::Issue { project, number }) =
                parse_uri(candidate).filter(|resource| resource.to_uri() == *candidate)
            {
                let db = orch.db.for_project(&project).await;
                if let Some((thread_id, thread_uri)) = issue_parent(&db, &project, number).await? {
                    who = format!("{candidate} or its current parent {thread_uri}");
                    if actor.acting_thread_id.as_ref() == Some(&thread_id)
                        && input
                            .origin
                            .as_ref()
                            .is_none_or(|selected| selected == candidate)
                    {
                        eligible.insert(candidate.clone(), (db, project, number, thread_id));
                    }
                }
            }
            standing.push(who);
        }
        if eligible.len() > 1 {
            return Err(format!(
                "More than one child origin can be withdrawn: {}. Name one with origin; nothing was withdrawn",
                eligible.keys().cloned().collect::<Vec<_>>().join(", ")
            ));
        }
        let Some((selected, (db, project, number, thread_id))) = eligible.pop_first() else {
            if standing.is_empty() {
                standing.extend(active.keys().cloned());
            }
            return Err(format!(
                "No eligible open contribution for this caller. Filing origins and their eligible parents when known: {}; nothing was withdrawn",
                if standing.is_empty() { "none active on this card".into() } else { standing.join(", ") }
            ));
        };
        let local_issue = if Arc::ptr_eq(&db, &orch.db.local) {
            Some((project, number))
        } else {
            routed_parent = Some((db.clone(), project.clone(), number, thread_id.clone()));
            match issue_parent(&db, &project, number).await? {
                Some((current, uri)) if thread_id == current => withdrawer_uri = uri,
                Some((_, uri)) => {
                    return Err(format!(
                        "{selected} now answers to {uri}; nothing was withdrawn"
                    ))
                }
                None => {
                    return Err(format!(
                        "{selected} has no current parent thread; nothing was withdrawn"
                    ))
                }
            }
            None
        };
        parent = Some(store::WithdrawalParent {
            thread_id,
            local_issue,
        });
        selected
    };
    let contribution_ids = active
        .remove(&selected)
        .expect("selection came from active contributions");
    let gate = orch.operator_requests.carry_gate();
    let mut interrupted = None;
    let mut retained_withdrawn = None;
    let mut acknowledged_pre_start = false;
    let mut _issue_guard = None;
    let _gate = if let Some(attempt_id) = retained {
        // WHY: Take the carry gate before the issue resolution guard, matching carry's lock order.
        let guard = gate.lock().await;
        let issue = resolution::filing_issue(orch, current.kind, current.target.as_deref())
            .await
            .map_err(|error| format!("{error}; nothing was withdrawn"))?
            .ok_or("the request has no filing issue; nothing was withdrawn")?;
        _issue_guard = Some(issue.lock().await);
        issue
            .reconcile_locked(orch)
            .await
            .map_err(|error| format!("{error}; nothing was withdrawn"))?;
        if let Some((db, project, number, thread_id)) = &routed_parent {
            match issue_parent(db, project, *number).await? {
                Some((current, uri)) if *thread_id == current => withdrawer_uri = uri,
                Some((_, uri)) => {
                    return Err(format!(
                        "{selected} now answers to {uri}; nothing was withdrawn"
                    ))
                }
                None => {
                    return Err(format!(
                        "{selected} has no current parent thread; nothing was withdrawn"
                    ))
                }
            }
        }
        let current = require_request(orch, id).await?;
        let attempt = current
            .attempts
            .into_iter()
            .find(|attempt| attempt.id == attempt_id)
            .ok_or("the request no longer holds that attempt; nothing was withdrawn")?;
        interrupted = Some(store::InterruptedWithdrawal {
            attempt,
            acknowledged_pre_start: false,
            reason: scrub_text(format!(
                "withdrawn by its owning thread {withdrawer_uri} after its filing issue resolved, before it was sent; nothing ran"
            )),
        });
        retained_withdrawn = Some(attempt_id);
        Some(guard)
    } else if direct && current.state != RequestState::Open {
        let guard = gate.lock().await;
        let current = require_request(orch, id).await?;
        if let Some(waiting) = carry::waiting(orch, &current).await {
            let attempt = current
                .attempts
                .into_iter()
                .find(|attempt| current.current_attempt.as_deref() == Some(attempt.id.as_str()))
                .ok_or("the request has no current attempt")?;
            interrupted = Some(store::InterruptedWithdrawal {
                attempt,
                acknowledged_pre_start: false,
                reason: scrub_text(format!(
                    "withdrawn by its filer while it was {waiting}; nothing ran"
                )),
            });
        } else if current.kind == RequestKind::FencedCommand
            && matches!(current.state, RequestState::Accepted | RequestState::Acting)
        {
            _issue_guard =
                resolution::reconcile_target(orch, current.kind, current.target.as_deref()).await?;
            let current = require_request(orch, id).await?;
            interrupted = withdraw_granted_before_start(orch, &current, &contribution_ids).await?;
            acknowledged_pre_start = interrupted.is_some();
        }
        Some(guard)
    } else {
        None
    };
    let interrupted_id = interrupted.as_ref().map(|carry| carry.attempt.id.clone());
    let withdrawn = store::withdraw_selected_request(
        &orch.db.local,
        id,
        store::WithdrawalSelection {
            origin: selected,
            contribution_ids: contribution_ids.clone(),
            attribution: RequestWithdrawal::new(
                withdrawer_uri,
                (actor.home != actor.uri).then_some(actor.home),
                input.reason.map(scrub_text),
                now(),
                actor.principal,
                actor.appearance,
            )
            .map_err(|error| format!("{error}; nothing was withdrawn"))?,
            parent,
            interrupted,
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    if let Some(attempt_id) = retained_withdrawn {
        orch.fleet
            .cancel_request(&cairn_common::requests::fenced_command_cell_request_id(
                &attempt_id,
            ));
    } else if let Some(attempt_id) = interrupted_id.filter(|_| !acknowledged_pre_start) {
        orch.fleet.finish_operator_act(&attempt_id);
    }
    delivery::kick();
    Ok(WithdrawalResult {
        request: withdrawn,
        contribution_ids,
    })
}

#[doc(hidden)]
pub async fn withdraw(
    orch: &Orchestrator,
    request: &CallbackRequest,
    id: &str,
) -> Result<OperatorRequest, String> {
    let actor = withdrawal_actor(orch, request).await?;
    let input = WithdrawalInput {
        withdraw: true,
        origin: Some(actor.uri.clone()),
        reason: None,
    };
    Ok(withdraw_as(orch, actor, id, input).await?.request)
}

pub(crate) fn installation_appearance(
    orch: &Orchestrator,
    at: i64,
) -> Result<AppearanceSnapshot, String> {
    cairn_core_base::issues::authorship::installation_machine_appearance(
        orch.anon_device_manager.device_id(),
        at.saturating_mul(1000),
    )
    .map_err(|error| error.to_string())
}

pub async fn withdraw_operator_filing(
    orch: &Orchestrator,
    operator: &OperatorOrigin,
    filed: &FiledOperatorRequest,
) -> Result<OperatorRequest, String> {
    let withdrawn = store::withdraw_selected_request(
        &orch.db.local,
        &filed.request.id,
        store::WithdrawalSelection {
            origin: filed.origin_uri.clone(),
            contribution_ids: vec![filed.contribution_id.clone()],
            attribution: RequestWithdrawal::new(
                filed.origin_uri.clone(),
                None,
                None,
                now(),
                operator.principal().clone(),
                operator.appearance().clone(),
            )?,
            parent: None,
            interrupted: None,
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    delivery::kick();
    Ok(withdrawn)
}

pub(crate) struct Recomputed {
    pub(crate) facts: ActorFacts,
    pub(crate) unavailable: Option<String>,
    pub(crate) latest: RequestFacts,
}

pub(crate) async fn publish(
    orch: &Orchestrator,
    request: &OperatorRequest,
    adapter: &dyn RequestConsumer,
) -> Result<Recomputed, String> {
    use cairn_common::requests::materiality::{compare, needs_republish, Current, Shown};
    let computed = adapter
        .facts(orch, Some(&request.id), request.target.as_deref())
        .await
        .map_err(scrub_text);
    let latest = request.facts.as_ref();
    let (document, unavailable) = match computed {
        Ok(facts) => (
            scrub_document(serde_json::to_value(facts).map_err(|error| error.to_string())?),
            None,
        ),
        Err(why) => match latest {
            Some(latest) => (latest.document.clone(), Some(why)),
            None => return Err(why),
        },
    };
    let facts: ActorFacts = serde_json::from_value(document.clone())
        .map_err(|error| format!("Actor facts are unreadable: {error}"))?;
    let unchanged = latest
        .filter(|latest| latest.revision == request.revision && latest.schema_version == 1)
        .filter(|latest| {
            serde_json::from_value::<ActorFacts>(latest.document.clone()).is_ok_and(|shown| {
                !needs_republish(&compare(
                    request.kind,
                    &Shown {
                        facts: &shown,
                        unavailable: latest.unavailable.as_deref(),
                        revision: latest.revision,
                    },
                    &Current {
                        facts: &facts,
                        unavailable: unavailable.as_deref(),
                        revision: request.revision,
                        uncovered_commits: &[],
                    },
                ))
            })
        });
    let latest = match unchanged {
        Some(latest) => latest.clone(),
        None => {
            let published = store::refresh_facts(
                &orch.db.local,
                &request.id,
                request.revision,
                1,
                document,
                unavailable.clone(),
                now(),
            )
            .await
            .map_err(|error| error.to_string())?;
            delivery::kick();
            published
        }
    };
    Ok(Recomputed {
        facts,
        unavailable,
        latest,
    })
}

#[doc(hidden)]
pub async fn refresh_facts(orch: &Orchestrator, id: &str) -> Result<(), String> {
    let request = store::get_request(&orch.db.local, id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("Operator request does not exist")?;
    let adapter = consumer(orch, request.kind).await?;
    publish(orch, &request, adapter.as_ref()).await.map(|_| ())
}

#[doc(hidden)]
pub fn meets_policy(
    kind: RequestKind,
    appearance: &AppearanceSnapshot,
    now_ms: Option<i64>,
) -> Result<(), String> {
    meets_verification_floor(kind, kind.verification_floor(), appearance, now_ms)
}

fn meets_verification_floor(
    kind: RequestKind,
    floor: cairn_common::identity::VerificationLevel,
    appearance: &AppearanceSnapshot,
    now_ms: Option<i64>,
) -> Result<(), String> {
    if !cairn_common::requests::appearance_meets_request_floor(appearance, floor) {
        return Err(format!(
            "{} requires local user verification: accept it in the Cairn desktop app on macOS with Touch ID, the Mac password, or an enrolled security key",
            kind.as_str()
        ));
    }
    if floor != cairn_common::identity::VerificationLevel::OperatorCredential
        && now_ms.is_some_and(|now| {
            !cairn_common::identity::local_verification_is_fresh(
                appearance.evidence().verification.verified_at(),
                now,
            )
        })
    {
        return Err(
            "The local user verification is not fresh; accept again to verify again".into(),
        );
    }
    Ok(())
}

pub fn validate_operator(
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<(), String> {
    appearance.validate().map_err(|error| error.to_string())?;
    if appearance.principal() != principal
        || !(appearance.evidence().transport == AppearanceTransport::AuthenticatedOperator
            || appearance.carries_operator_verification())
    {
        return Err("Operator request decisions require proven operator attribution".into());
    }
    Ok(())
}

const ACCEPT_RETRIES: usize = 2;

pub(crate) const FACTS_REPLACED: &str =
    "This card's facts were replaced while it was open; review what it shows now";

pub(crate) fn record_accept_answer(
    orch: &Orchestrator,
    kind: cairn_fleet::runner_events::RunnerEventKind,
    request: &OperatorRequest,
    changes: &[cairn_common::requests::materiality::FactChange],
    cause: &str,
) {
    let fields: Vec<_> = changes.iter().map(|change| change.field).collect();
    orch.fleet.runner_events().record(
        cairn_fleet::runner_events::RunnerEvent::new(kind)
            .cause(scrub_text(cause.to_string()))
            .detail(
                json!({"request_id": request.id, "kind": request.kind.as_str(), "fields": fields}),
            ),
    );
}

pub(crate) fn refused(orch: &Orchestrator, request: &OperatorRequest, why: String) -> String {
    let why = scrub_text(why);
    record_accept_answer(
        orch,
        cairn_fleet::runner_events::RunnerEventKind::OperatorRequestAcceptRefused,
        request,
        &[],
        &why,
    );
    why
}

pub(crate) async fn changed(
    orch: &Orchestrator,
    request: &OperatorRequest,
    changes: Vec<cairn_common::requests::materiality::FactChange>,
    summary: String,
) -> Result<AcceptOutcome, String> {
    record_accept_answer(
        orch,
        cairn_fleet::runner_events::RunnerEventKind::OperatorRequestAcceptChanged,
        request,
        &changes,
        &summary,
    );
    Ok(AcceptOutcome::Changed {
        request: require_request(orch, &request.id).await?,
        changes,
        summary,
    })
}

pub(crate) fn name_requesters(
    changes: &mut [cairn_common::requests::materiality::FactChange],
    request: &OperatorRequest,
) {
    use cairn_common::requests::materiality::FactField;
    let asking: Vec<String> = request
        .requesters
        .iter()
        .filter(|entry| entry.active && request.member_request_ids.contains(&entry.request_id))
        .map(|entry| format!("{} ({})", entry.origin_uri, entry.id))
        .collect();
    for change in changes
        .iter_mut()
        .filter(|change| change.field == FactField::Requesters)
    {
        change.from = format!("revision {}", change.from);
        change.to = format!("revision {}: asked by {}", change.to, asking.join(", "));
    }
}

async fn uncovered_commits(
    orch: &Orchestrator,
    request: &OperatorRequest,
    facts: &ActorFacts,
    adapter: &dyn RequestConsumer,
) -> Vec<String> {
    let Some(candidate) = facts
        .candidate_commit
        .as_deref()
        .filter(|_| request.kind == RequestKind::Rebuild)
    else {
        return vec![];
    };
    let mut required: Vec<String> = request
        .requesters
        .iter()
        .filter(|entry| {
            entry.active
                && entry.satisfied_by_attempt.is_none()
                && request.member_request_ids.contains(&entry.request_id)
        })
        .flat_map(|entry| entry.requirements.commits.iter().cloned())
        .collect();
    required.sort();
    required.dedup();
    let mut lacking = Vec::new();
    for commit in required {
        if adapter
            .contains_commits(orch, candidate, std::slice::from_ref(&commit))
            .await
            .is_err()
        {
            lacking.push(commit);
        }
    }
    lacking
}

pub async fn accept(
    orch: &Orchestrator,
    id: &str,
    revision: i64,
    facts_version: i64,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<AcceptOutcome, String> {
    if matches!(
        appearance.evidence().verification.method(),
        VerificationMethod::Fido2SecurityKeyUserPresence
            | VerificationMethod::MacSecureEnclaveUserPresence
    ) {
        return Err("A key-signed acceptance is settled only through its verified ceremony".into());
    }
    accept_with(
        orch,
        id,
        revision,
        facts_version,
        principal,
        appearance,
        None,
    )
    .await
}

pub(crate) async fn accept_with(
    orch: &Orchestrator,
    id: &str,
    revision: i64,
    facts_version: i64,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    key: Option<&store::KeyProofSettlement>,
) -> Result<AcceptOutcome, String> {
    accept_inner(
        orch,
        id,
        revision,
        facts_version,
        principal,
        appearance,
        key,
        None,
    )
    .await
}

pub async fn confirm_settings_secrets(
    orch: &Orchestrator,
    id: &str,
    revision: i64,
    facts_version: i64,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    secrets: cairn_common::secret_slot::ConfirmationSecrets,
) -> Result<AcceptOutcome, String> {
    settings_change::require_desktop(appearance)?;
    accept_inner(
        orch,
        id,
        revision,
        facts_version,
        principal,
        appearance,
        None,
        Some(secrets),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn accept_inner(
    orch: &Orchestrator,
    id: &str,
    revision: i64,
    facts_version: i64,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    key: Option<&store::KeyProofSettlement>,
    mut settings_input: Option<cairn_common::secret_slot::ConfirmationSecrets>,
) -> Result<AcceptOutcome, String> {
    use cairn_common::requests::materiality::{
        compare, needs_reask, summary, Class, Current, Shown,
    };
    let request = require_request(orch, id).await?;
    validate_operator(principal, appearance)?;
    if settings_input.is_some() && request.kind != RequestKind::SettingsChange {
        return Err("Settings confirmation requires a settings draft".into());
    }
    if request.kind == RequestKind::SettingsChange {
        settings_change::require_desktop(appearance)?;
        if request.state == RequestState::Withdrawn
            && request
                .report
                .as_ref()
                .and_then(|report| report.get("decision"))
                .and_then(Value::as_str)
                == Some("stale")
        {
            return changed(orch, &request, vec![], "The saved settings changed".into()).await;
        }
    }
    if request.kind == RequestKind::SecretSlot {
        return Err(
            "A secret_slot card is answered by storing the secret on the card, not by accepting it"
                .into(),
        );
    }
    meets_policy(
        request.kind,
        appearance,
        Some(chrono::Utc::now().timestamp_millis()),
    )?;
    if request.kind.verification_floor()
        != cairn_common::identity::VerificationLevel::OperatorCredential
    {
        crate::security::local_verification::admit_appearance(orch, appearance, None).await?;
    }
    let adapter = consumer(orch, request.kind).await?;
    if request.state != RequestState::Open {
        return Err("Only an open operator request can be accepted".into());
    }
    let shown_row = store::get_facts_version(&orch.db.local, &request.id, facts_version)
        .await
        .map_err(|error| error.to_string())?
        .filter(|row| row.schema_version == 1);
    let Some((shown_row, shown)) = shown_row.and_then(|row| {
        serde_json::from_value::<ActorFacts>(row.document.clone())
            .ok()
            .map(|facts| (row, facts))
    }) else {
        return changed(orch, &request, vec![], FACTS_REPLACED.into()).await;
    };
    for attempt in 0..=ACCEPT_RETRIES {
        let request = store::get_request(&orch.db.local, id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("Operator request {id} does not exist on this install"))?;
        if request.state != RequestState::Open {
            return Err(refused(
                orch,
                &request,
                "Only an open operator request can be accepted".into(),
            ));
        }
        let now_facts = publish(orch, &request, adapter.as_ref())
            .await
            .map_err(|error| {
                refused(
                    orch,
                    &request,
                    format!("Actor facts are unavailable: {error}"),
                )
            })?;
        let uncovered = uncovered_commits(orch, &request, &now_facts.facts, adapter.as_ref()).await;
        let current = Current {
            facts: &now_facts.facts,
            unavailable: now_facts.unavailable.as_deref(),
            revision: request.revision,
            uncovered_commits: &uncovered,
        };
        let mut changes = compare(
            request.kind,
            &Shown {
                facts: &shown,
                unavailable: shown_row.unavailable.as_deref(),
                revision,
            },
            &current,
        );
        name_requesters(&mut changes, &request);
        if changes.iter().any(|change| change.class == Class::Frozen) {
            return Err(refused(
                orch,
                &request,
                "The displayed act differs from the request's frozen act".into(),
            ));
        }
        if let Some(why) = &now_facts.unavailable {
            if shown_row.unavailable.is_some() {
                return Err(refused(orch, &request, why.clone()));
            }
            let line = summary(&changes);
            return changed(orch, &request, changes, line).await;
        }
        let resign = signature_reasks(request.kind, appearance, &changes, &current)
            .map_err(|error| refused(orch, &request, error))?;
        if needs_reask(&changes) || resign {
            return reask(orch, &request, &now_facts, changes).await;
        }
        let facts = &now_facts.facts;
        if request.kind == RequestKind::SettingsChange {
            let shown: SettingsChangeFacts = serde_json::from_value(shown.document.clone())
                .map_err(|_| "The displayed settings draft is invalid")?;
            let current = settings_change::target_floor(request.target.as_deref())?;
            let floor = if shown.floor.satisfies(current) {
                shown.floor
            } else {
                current
            };
            meets_verification_floor(
                request.kind,
                floor,
                appearance,
                Some(chrono::Utc::now().timestamp_millis()),
            )?;
            if floor != cairn_common::identity::VerificationLevel::OperatorCredential {
                crate::security::local_verification::admit_appearance(orch, appearance, None)
                    .await?;
            }
        }
        let mut ids = request.member_request_ids.clone();
        ids.sort();
        ids.dedup();
        let current_version = now_facts.latest.version;
        let envelope = RequestAcceptance {
            upstream_contribution: facts.upstream_contribution.clone(),
            upstream_contribution_open: facts.upstream_contribution_open.clone(),
            schema_version: 1,
            install_id: orch.anon_device_manager.device_id(),
            workspace_id: request.workspace_id.clone(),
            cohort_id: request.cohort_id.clone(),
            request_ids: ids,
            attempt_id: uuid::Uuid::new_v4().to_string(),
            actor_id: registry::definition(request.kind.as_str())?.actor.into(),
            kind: request.kind,
            target: request.target.clone(),
            target_identity: request.target_identity.clone(),
            binding: ActBinding::fresh(&registry::act_digest(
                request.kind,
                request.target.as_deref(),
                facts.fenced_command.as_ref(),
                facts.upstream_contribution.as_ref(),
                facts.upstream_contribution_open.as_ref(),
            )),
            facts_version: current_version,
            shown_facts_version: (current_version != facts_version || !changes.is_empty())
                .then_some(facts_version),
            rebound: changes.clone(),
            revision: request.revision,
            candidate_commit: facts.candidate_commit.clone(),
            base_commit: facts.base_commit.clone(),
            policy_project_id: facts.policy_project_id.clone(),
            drain: facts.drain.clone(),
            fenced_command: facts.fenced_command.clone(),
            chained_from: None,
            carried_from: None,
            secret_slot: None,
            operator: principal.clone(),
            appearance: appearance.clone(),
            accepted_at: now(),
        };
        if envelope.upstream_contribution_open.is_some()
            && !appearance
                .evidence()
                .verification
                .method()
                .properties()
                .is_some_and(|properties| properties.per_act)
        {
            return Err(refused(
                orch,
                &request,
                "Opening a pull request needs Touch ID, the Mac password or a security key on \
                 this acceptance"
                    .into(),
            ));
        }
        if let Some(secrets) = settings_input.take() {
            let reviewed: SettingsChangeFacts = serde_json::from_value(shown.document.clone())
                .map_err(|_| "The displayed settings draft is invalid")?;
            let frozen = settings_change::draft(envelope.target.as_deref())?;
            if reviewed != frozen
                || shown.document != facts.document
                || facts_version != current_version
                || revision != envelope.revision
            {
                return changed(orch, &request, vec![], FACTS_REPLACED.into()).await;
            }
            enum Bound {
                Accounts(std::collections::BTreeMap<usize, zeroize::Zeroizing<String>>),
                Channels(cairn_common::secret_slot::ConfirmationSecrets),
            }

            let bound = match cairn_common::requests::SectionAdapter::from(frozen.section) {
                cairn_common::requests::SectionAdapter::Accounts => {
                    Bound::Accounts(settings_change::bind_account_slots(&frozen, secrets)?)
                }
                cairn_common::requests::SectionAdapter::Channels
                    if !frozen.secret_slots.is_empty() =>
                {
                    secrets.bind(&frozen.secret_slots)?;
                    Bound::Channels(secrets)
                }
                _ => return Err("This settings draft does not take confirmation secrets".into()),
            };
            let background = matches!(&bound, Bound::Accounts(_))
                && settings_change::accounts_sign_in_requested(&frozen)?;
            let (claimed, claim_recorded) = tokio::sync::oneshot::channel();
            let runner = orch.clone();
            // WHY: The database may commit the claim after the desktop disconnects.
            // The one-shot effect and its report must share that claim's lifetime.
            let work = cairn_common::task::spawn(async move {
                let claim_id = uuid::Uuid::new_v4().to_string();
                let attempt =
                    store::accept_inline_settings_request(&runner.db.local, &envelope, &claim_id)
                        .await
                        .map_err(|error| refused(&runner, &request, error.to_string()))?;
                let context = AcceptedRequestContext {
                    event_id: attempt.authorization_event_id,
                    claim_id,
                    acceptance: envelope,
                    adapter,
                };
                if background {
                    delivery::kick();
                    let _ = claimed.send(());
                }
                match bound {
                    Bound::Accounts(keys) => {
                        settings_change::dispatch_account_edits(&runner, &context, &frozen, keys)
                            .await
                    }
                    Bound::Channels(secrets) => {
                        settings_change::dispatch_channel_secrets(
                            &runner, &context, &frozen, secrets,
                        )
                        .await
                    }
                }
            });
            if !background || claim_recorded.await.is_err() {
                work.await.map_err(|_| {
                    "Settings confirmation was interrupted. Check the saved settings before retrying."
                })??;
            }
            return Ok(AcceptOutcome::Accepted {
                request: require_request(orch, id).await?,
            });
        }
        check_snapshot(orch, &request, facts, &envelope, adapter.as_ref())
            .await
            .map_err(|error| refused(orch, &request, error))?;
        let filing_issue =
            resolution::filing_issue(orch, request.kind, request.target.as_deref()).await?;
        let filing_guard = if let Some(issue) = &filing_issue {
            let guard = issue.lock().await;
            let (generation, terminal) = issue.reconcile_locked(orch).await?;
            let current = store::get_request(&orch.db.local, &request.id)
                .await
                .map_err(|error| error.to_string())?
                .ok_or("The request disappeared before acceptance")?;
            if terminal {
                return Err(refused(
                    orch,
                    &request,
                    "The filing issue resolved before acceptance; nothing ran".into(),
                ));
            }
            if current.state != RequestState::Open {
                return Err(refused(
                    orch,
                    &request,
                    "The request was no longer open at acceptance; nothing ran".into(),
                ));
            }
            Some((issue, guard, generation))
        } else {
            None
        };
        let staged = if let Some((issue, _, generation)) = &filing_guard {
            let accepted = envelope
                .fenced_command
                .as_ref()
                .ok_or("Missing fenced command facts")?;
            let scratch = fenced_command::node_scratch_now(orch, &accepted.act).await?;
            if let Some(scratch) = &scratch {
                crate::node_scratch::cas::prepare_accepted_snapshot(
                    orch,
                    scratch,
                    accepted.scratch_head.as_deref(),
                )
                .await
                .map_err(|error| refused(orch, &request, error))?;
            }
            let inputs = store::HeldRunInputs {
                request_id: envelope.request_ids[0].clone(),
                root_attempt_id: envelope.attempt_id.clone(),
                project_id: accepted.act.project_id.clone(),
                commit: accepted.act.commit.clone(),
                local_issue: Arc::ptr_eq(&issue.db, &orch.db.local)
                    .then(|| (issue.id.clone(), *generation)),
                scratch: scratch.map(|scratch| store::HeldRunScratch {
                    id: scratch.id,
                    head: accepted.scratch_head.clone(),
                    sequence: scratch.head_seq,
                }),
            };
            let repo = crate::runs::branch::project_repository_path(orch, &inputs.project_id)
                .await
                .map_err(|error| error.to_string())?;
            let pin = fenced_command::commit_pin::stage(
                &repo,
                &inputs.request_id,
                &inputs.root_attempt_id,
                &inputs.commit,
            )
            .await
            .map_err(|error| refused(orch, &request, error))?;
            Some((inputs, pin))
        } else {
            None
        };
        let stored = if let Some((inputs, pin)) = staged {
            let db = orch.db.local.clone();
            let key = key.cloned();
            let guard = filing_guard.map(|(_, guard, _)| guard);
            // WHY: The database can commit after caller cancellation; the detached task must keep the staged pin guarded through publication.
            cairn_common::task::spawn(async move {
                let (_pin, _guard) = (pin, guard);
                let result = match key {
                    None => store::accept_request_with_inputs(&db, &envelope, Some(&inputs)).await,
                    Some(settlement) => {
                        store::accept_request_with_key_proof_and_inputs(
                            &db,
                            &envelope,
                            &settlement,
                            Some(&inputs),
                        )
                        .await
                    }
                };
                if result.is_ok() {
                    delivery::kick();
                }
                result
            })
            .await
            .map_err(|error| {
                format!("The acceptance publication task ended unexpectedly: {error}")
            })?
        } else {
            match key {
                None => store::accept_request(&orch.db.local, &envelope).await,
                Some(settlement) => {
                    store::accept_request_with_key_proof(&orch.db.local, &envelope, settlement)
                        .await
                }
            }
        };
        match stored {
            Ok(_) => {
                delivery::kick();
                return Ok(AcceptOutcome::Accepted {
                    request: require_request(orch, id).await?,
                });
            }
            Err(error) if error.to_string().contains("stale") => {
                if attempt == ACCEPT_RETRIES {
                    return changed(orch, &request, vec![], FACTS_REPLACED.into()).await;
                }
            }
            Err(error) => return Err(refused(orch, &request, error.to_string())),
        }
    }
    unreachable!("the last attempt answers")
}

pub(crate) async fn reask(
    orch: &Orchestrator,
    request: &OperatorRequest,
    now_facts: &Recomputed,
    changes: Vec<materiality::FactChange>,
) -> Result<AcceptOutcome, String> {
    if !materiality::needs_republish(&changes) {
        let document = serde_json::to_value(&now_facts.facts)
            .map_err(|error| refused(orch, request, error.to_string()))?;
        store::refresh_facts(
            &orch.db.local,
            &request.id,
            request.revision,
            1,
            scrub_document(document),
            now_facts.unavailable.clone(),
            now(),
        )
        .await
        .map_err(|error| refused(orch, request, error.to_string()))?;
        delivery::kick();
    }
    let line = materiality::summary(&changes);
    changed(orch, request, changes, line).await
}

pub(crate) fn signature_reasks(
    kind: RequestKind,
    appearance: &AppearanceSnapshot,
    changes: &[materiality::FactChange],
    current: &materiality::Current<'_>,
) -> Result<bool, String> {
    let verification = &appearance.evidence().verification;
    match verification.signed_act() {
        SignedAct::Unsigned => Ok(false),
        SignedAct::Unrecorded => Ok(!changes.is_empty()),
        SignedAct::Covers(signed) => {
            let challenge = verification
                .session()
                .ok_or("The signed acceptance names no ceremony")?;
            materiality::projection_carries(signed, kind, current, challenge)
                .map(|carries| !carries)
                .map_err(|error| error.to_string())
        }
    }
}

async fn check_snapshot(
    orch: &Orchestrator,
    request: &OperatorRequest,
    facts: &ActorFacts,
    acceptance: &RequestAcceptance,
    adapter: &dyn RequestConsumer,
) -> Result<(), String> {
    match request.kind {
        RequestKind::Rebuild => {
            let commit = required_text(&facts.candidate_commit, "candidate commit")?;
            if !commit_id(commit) {
                return Err("The rebuild candidate is not a full commit id".into());
            }
        }
        RequestKind::LiftDrain => {
            if acceptance.drain.is_none() {
                return Err("lift_drain requires the operator drain's owner and generation".into());
            }
        }
        RequestKind::FencedCommand => {
            let accepted = acceptance
                .fenced_command
                .as_ref()
                .ok_or("fenced_command requires the act and executor witness")?;
            if accepted.act != fenced_command::decode_act(request.target.as_deref())? {
                return Err("The displayed act differs from the request's frozen act".into());
            }
        }
        RequestKind::SecretSlot => {
            return Err("A secret_slot card is answered only by its supply".into());
        }
        RequestKind::UpstreamContribution => {
            if acceptance.upstream_contribution.is_none()
                && acceptance.upstream_contribution_open.is_none()
            {
                return Err("upstream_contribution requires the act it binds".into());
            }
            if facts.upstream_contribution != acceptance.upstream_contribution
                || facts.upstream_contribution_open != acceptance.upstream_contribution_open
            {
                return Err("The displayed act differs from the act the facts describe".into());
            }
            orch.upstream().refuse_unready(acceptance)?;
        }
        RequestKind::CreateThread => {
            if acceptance.target != request.target
                || create_thread::decode_act(acceptance.target.as_deref())?.address_key()
                    != request.target_identity
            {
                return Err("The displayed act differs from the request's frozen act".into());
            }
        }
        RequestKind::SettingsChange => {
            let reviewed: SettingsChangeFacts = serde_json::from_value(facts.document.clone())
                .map_err(|_| "The displayed settings draft is invalid")?;
            let frozen: SettingsChangeFacts = serde_json::from_str(
                acceptance
                    .target
                    .as_deref()
                    .ok_or("The acceptance has no settings draft")?,
            )
            .map_err(|_| "The acceptance has an invalid settings draft")?;
            if acceptance.target != request.target || reviewed != frozen {
                return Err("The displayed settings draft differs from the frozen draft".into());
            }
        }
        RequestKind::CreateBucket => {
            if acceptance.target != request.target
                || create_bucket::decode_act(acceptance.target.as_deref())?.address_key()
                    != request.target_identity
            {
                return Err("The displayed bucket differs from the request's frozen act".into());
            }
        }
        RequestKind::ProjectPreferences => {
            if acceptance.target != request.target
                || project_preferences::decode_act(acceptance.target.as_deref())?.address_key()
                    != request.target_identity
            {
                return Err(
                    "The displayed preferences differ from the request's frozen act".into(),
                );
            }
        }
        RequestKind::SearchUpgrade => {
            if acceptance.target != request.target
                || acceptance.target.as_deref() != Some(request.target_identity.as_str())
            {
                return Err("The displayed upgrade differs from the request's target".into());
            }
        }
        RequestKind::Grant => {
            if acceptance.target != request.target
                || grant::decode_act(acceptance.target.as_deref())?.target_identity()
                    != request.target_identity
            {
                return Err("The displayed grant differs from the request's frozen act".into());
            }
        }
    }
    adapter.validate_snapshot(orch, acceptance).await
}

async fn validate_card_decision(
    orch: &Orchestrator,
    id: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<(), String> {
    if appearance.acts_as_desktop() || !store::is_remote_card_operator(principal, appearance) {
        return validate_operator(principal, appearance);
    }
    let request = lookup(orch, id)
        .await?
        .ok_or("Operator request not found")?;
    remote::require_owned(orch, &request).await
}

pub async fn decline(
    orch: &Orchestrator,
    id: &str,
    revision: i64,
    reason: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<OperatorRequest, String> {
    decline_at(orch, id, revision, None, reason, principal, appearance).await
}

pub async fn decline_at_facts(
    orch: &Orchestrator,
    id: &str,
    revision: i64,
    facts_version: i64,
    reason: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<OperatorRequest, String> {
    decline_at(
        orch,
        id,
        revision,
        Some(facts_version),
        reason,
        principal,
        appearance,
    )
    .await
}

async fn decline_at(
    orch: &Orchestrator,
    id: &str,
    revision: i64,
    facts_version: Option<i64>,
    reason: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<OperatorRequest, String> {
    validate_card_decision(orch, id, principal, appearance).await?;
    let canonical_id = if appearance.evidence().transport == AppearanceTransport::RemoteClient {
        resolve_address(orch, id)
            .await?
            .ok_or("Operator request not found")?
            .id
    } else {
        id.to_owned()
    };
    let id = canonical_id.as_str();
    if reason.trim().is_empty() {
        return Err("Declining an operator request requires a nonblank reason".into());
    }
    store::decline_request(
        &orch.db.local,
        id,
        revision,
        facts_version,
        &scrub_text(reason.into()),
        principal,
        appearance,
        now(),
    )
    .await
    .map_err(|error| error.to_string())?;
    require_request(orch, id).await
}

pub async fn cancel(
    orch: &Orchestrator,
    id: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<OperatorRequest, String> {
    validate_card_decision(orch, id, principal, appearance).await?;
    let (adapter, context) = acting_attempt(orch, id, "cancelled").await?;
    adapter
        .cancel(orch, &context, appearance)
        .await
        .map_err(scrub_text)?;
    require_request(orch, id).await
}

pub async fn proceed(
    orch: &Orchestrator,
    id: &str,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<OperatorRequest, String> {
    validate_operator(principal, appearance)?;
    let (adapter, context) = acting_attempt(orch, id, "told to go ahead").await?;
    adapter
        .proceed(orch, &context, principal)
        .await
        .map_err(scrub_text)?;
    require_request(orch, id).await
}

async fn acting_attempt(
    orch: &Orchestrator,
    id: &str,
    verb: &str,
) -> Result<
    (
        std::sync::Arc<dyn registry::RequestConsumer>,
        AcceptedRequestContext,
    ),
    String,
> {
    let request = require_request(orch, id).await?;
    if request.state != RequestState::Acting {
        return Err(format!("Only an acting operator request can be {verb}"));
    }
    let attempt = request
        .attempts
        .iter()
        .find(|attempt| {
            attempt.state == RequestState::Acting
                && request.current_attempt.as_deref() == Some(attempt.id.as_str())
        })
        .or_else(|| {
            request
                .attempts
                .iter()
                .find(|attempt| attempt.state == RequestState::Acting)
        })
        .ok_or("The request has no acting attempt")?;
    let adapter = orch.operator_requests.consumer(request.kind.as_str())?;
    let context = recover_claimed_request(
        orch,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        adapter.clone(),
    )
    .await?;
    Ok((adapter, context))
}

#[derive(Clone)]
#[doc(hidden)]
pub struct AcceptedRequestContext {
    event_id: String,
    claim_id: String,
    acceptance: RequestAcceptance,
    adapter: Arc<dyn RequestConsumer>,
}

impl AcceptedRequestContext {
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn unchecked_for_test(
        event_id: String,
        claim_id: String,
        acceptance: RequestAcceptance,
        adapter: Arc<dyn RequestConsumer>,
    ) -> Self {
        Self {
            event_id,
            claim_id,
            acceptance,
            adapter,
        }
    }

    pub(crate) fn event_id(&self) -> &str {
        &self.event_id
    }

    #[doc(hidden)]
    pub fn claim_id(&self) -> &str {
        &self.claim_id
    }

    #[allow(dead_code)]
    #[doc(hidden)]
    pub fn acceptance(&self) -> &RequestAcceptance {
        &self.acceptance
    }

    #[allow(dead_code)]
    #[doc(hidden)]
    pub fn authorization_event_id(&self) -> &str {
        &self.event_id
    }

    #[doc(hidden)]
    pub async fn recheck(&self, orch: &Orchestrator) -> Result<(), String> {
        self.recheck_for(orch, &self.acceptance).await
    }

    #[doc(hidden)]
    pub async fn recheck_for(
        &self,
        orch: &Orchestrator,
        intended: &RequestAcceptance,
    ) -> Result<(), String> {
        self.recheck_claim_for(orch, intended).await?;
        self.adapter.validate_snapshot(orch, &self.acceptance).await
    }

    pub(crate) async fn recheck_claim(&self, orch: &Orchestrator) -> Result<(), String> {
        self.recheck_claim_for(orch, &self.acceptance).await
    }

    async fn recheck_claim_for(
        &self,
        orch: &Orchestrator,
        intended: &RequestAcceptance,
    ) -> Result<(), String> {
        if intended != &self.acceptance {
            return Err(
                "Intended privileged act differs from the frozen request acceptance".into(),
            );
        }
        if self.acceptance.install_id != orch.anon_device_manager.device_id() {
            return Err("Request acceptance belongs to another install".into());
        }
        if !self.acceptance.binding.names(&registry::act_digest(
            self.acceptance.kind,
            self.acceptance.target.as_deref(),
            self.acceptance.fenced_command.as_ref(),
            self.acceptance.upstream_contribution.as_ref(),
            self.acceptance.upstream_contribution_open.as_ref(),
        )) {
            return Err("Request acceptance act binding does not match".into());
        }
        meets_policy(self.acceptance.kind, &self.acceptance.appearance, None)?;
        store::recheck_request(
            &orch.db.local,
            &self.event_id,
            &self.acceptance,
            &self.claim_id,
        )
        .await
        .map_err(|error| error.to_string())?;
        self.adapter.availability(orch).await
    }

    #[allow(dead_code)]
    #[doc(hidden)]
    pub async fn report(
        &self,
        orch: &Orchestrator,
        receipt_id: &str,
        report: ConsumerReport,
    ) -> Result<(), String> {
        let verified = self.prepare_report(orch, report).await?;
        self.persist_report(orch, receipt_id, verified).await
    }

    async fn prepare_report(
        &self,
        orch: &Orchestrator,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        let mut verified = self.adapter.verify_report(orch, self, report).await?;
        verified.document = scrub_document(
            json!({"evidence":verified.document,"builtCommit":verified.built_commit}),
        );
        if verified.outcome == RequestAttemptOutcome::Done {
            if !verified.settled {
                return Err("Success requires positive actor settlement".into());
            }
            if self.acceptance.kind == RequestKind::Rebuild
                && verified.built_commit.as_ref() != self.acceptance.candidate_commit.as_ref()
            {
                return Err(
                    "Successful rebuild evidence does not match the accepted candidate commit"
                        .into(),
                );
            }
        }
        Ok(verified)
    }

    async fn persist_report(
        &self,
        orch: &Orchestrator,
        receipt_id: &str,
        verified: ConsumerReport,
    ) -> Result<(), String> {
        let _resolution = resolution::reconcile_target(
            orch,
            self.acceptance.kind,
            self.acceptance.target.as_deref(),
        )
        .await?;
        store::report_request(
            &orch.db.local,
            &self.acceptance.attempt_id,
            &self.claim_id,
            receipt_id,
            verified.outcome,
            verified.document,
            verified.settled,
            now(),
        )
        .await
        .map_err(|error| error.to_string())?;
        Ok(())
    }
}

#[doc(hidden)]
pub async fn dispatch_accepted(orch: &Orchestrator, event_id: &str) -> Result<(), String> {
    let attempt = store::get_attempt_by_event(&orch.db.local, event_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("No request acceptance journal record exists for dispatch")?;
    let expected = attempt.acceptance;
    if let Some(issue) =
        resolution::filing_issue(orch, expected.kind, expected.target.as_deref()).await?
    {
        let _guard = issue.lock().await;
        issue.reconcile_locked(orch).await?;
        if store::dispatch_disposition(&orch.db.local, event_id)
            .await
            .map_err(|error| error.to_string())?
            == store::DispatchDisposition::Complete
        {
            return Ok(());
        }
    }
    if expected.install_id != orch.anon_device_manager.device_id()
        || registry::definition(expected.kind.as_str())?.actor != expected.actor_id
        || !expected.binding.names(&registry::act_digest(
            expected.kind,
            expected.target.as_deref(),
            expected.fenced_command.as_ref(),
            expected.upstream_contribution.as_ref(),
            expected.upstream_contribution_open.as_ref(),
        ))
        || meets_policy(expected.kind, &expected.appearance, None).is_err()
    {
        return Err(
            "Request acceptance does not name this install, registered actor and exact act".into(),
        );
    }
    if attempt.state != RequestState::Accepted {
        return Err(
            "Request acceptance has already been claimed or spent; no dispatch is repeated".into(),
        );
    }
    if orch.fleet.runner_stopping_since().is_some() {
        return Err("the runner is stopping; the acceptance stands for the next runner".into());
    }
    let validation = async {
        let adapter = consumer(orch, expected.kind).await?;
        adapter.validate_snapshot(orch, &expected).await?;
        Ok::<_, String>(adapter)
    }
    .await;
    let adapter = match validation {
        Ok(adapter) => adapter,
        Err(error) => {
            let interrupted = store::get_attempt_by_event(&orch.db.local, event_id)
                .await
                .ok()
                .flatten();
            if let Some(interrupted) = interrupted {
                match carry::evaluate_gated(orch, &interrupted).await {
                    Ok(carry::Carry::Waiting(waiting)) => return Err(waiting),
                    Ok(_) => return Ok(()),
                    Err(_) => {}
                }
            }
            if orch.fleet.runner_stopping_since().is_some() {
                return Err(error);
            }
            let _resolution =
                resolution::reconcile_target(orch, expected.kind, expected.target.as_deref())
                    .await?;
            if store::dispatch_disposition(&orch.db.local, event_id)
                .await
                .map_err(|failure| failure.to_string())?
                == store::DispatchDisposition::Complete
            {
                return Ok(());
            }
            store::fail_unclaimed_request(
                &orch.db.local,
                event_id,
                &expected,
                &format!("pre-dispatch:{}", expected.attempt_id),
                scrub_document(json!({"phase":"before_claim","error":error})),
                now(),
            )
            .await
            .map_err(|failure| format!("{error}; refusal could not be persisted: {failure}"))?;
            return Err(error);
        }
    };
    let _exclusion = adapter.exclusion().await;
    let claim_id = uuid::Uuid::new_v4().to_string();
    store::claim_request(&orch.db.local, event_id, &expected, &claim_id, now())
        .await
        .map_err(|error| error.to_string())?;
    let context = AcceptedRequestContext {
        event_id: event_id.into(),
        claim_id,
        acceptance: expected,
        adapter: adapter.clone(),
    };
    if let Err(error) = context.recheck(orch).await {
        if orch.fleet.runner_stopping_since().is_some() {
            return Err(error);
        }
        let _resolution = resolution::reconcile_target(
            orch,
            context.acceptance.kind,
            context.acceptance.target.as_deref(),
        )
        .await?;
        if store::dispatch_disposition(&orch.db.local, event_id)
            .await
            .map_err(|failure| failure.to_string())?
            == store::DispatchDisposition::Complete
        {
            return Ok(());
        }
        store::report_request(
            &orch.db.local,
            &context.acceptance.attempt_id,
            &context.claim_id,
            &format!("before-dispatch:{}", context.acceptance.attempt_id),
            RequestAttemptOutcome::Failed,
            scrub_document(json!({"phase":"before_dispatch","error":error})),
            true,
            now(),
        )
        .await
        .map_err(|failure| format!("{error}; refusal could not be persisted: {failure}"))?;
        return Err(error);
    }
    if let Err(error) = adapter.dispatch(orch, &context).await {
        let recording = store::report_request(
            &orch.db.local,
            &context.acceptance.attempt_id,
            &context.claim_id,
            &format!("dispatch-error:{}", context.acceptance.attempt_id),
            RequestAttemptOutcome::Inconclusive,
            scrub_document(json!({"phase":"dispatch","error":error})),
            false,
            now(),
        )
        .await;
        return Err(match recording {
            Ok(_) => error,
            Err(failure) => format!("{error}; dispatch evidence could not be recorded: {failure}"),
        });
    }
    Ok(())
}

#[allow(dead_code)]
#[doc(hidden)]
pub async fn recover_claimed_request(
    orch: &Orchestrator,
    event_id: &str,
    intended: &RequestAcceptance,
    adapter: Arc<dyn RequestConsumer>,
) -> Result<AcceptedRequestContext, String> {
    let registered = orch.operator_requests.consumer(intended.kind.as_str())?;
    if !Arc::ptr_eq(&registered, &adapter)
        || adapter.kind() != intended.kind.as_str()
        || adapter.actor() != intended.actor_id
        || registry::definition(intended.kind.as_str())?.actor != intended.actor_id
        || intended.install_id != orch.anon_device_manager.device_id()
        || !intended.binding.names(&registry::act_digest(
            intended.kind,
            intended.target.as_deref(),
            intended.fenced_command.as_ref(),
            intended.upstream_contribution.as_ref(),
            intended.upstream_contribution_open.as_ref(),
        ))
    {
        return Err(
            "Recovery requires this install's registered consumer and exact accepted act".into(),
        );
    }
    let attempt = store::get_attempt_by_event(&orch.db.local, event_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("No durable accepted attempt exists for recovery")?;
    if attempt.acceptance != *intended {
        return Err("Recovery intended act differs from the immutable acceptance".into());
    }
    let claim_id = attempt
        .claim_id
        .filter(|claim| !claim.trim().is_empty())
        .ok_or("An unclaimed acceptance cannot be recovered as an acting context")?;
    match store::dispatch_disposition(&orch.db.local, event_id)
        .await
        .map_err(|error| error.to_string())?
    {
        store::DispatchDisposition::Unresolved | store::DispatchDisposition::Complete => {}
        store::DispatchDisposition::Dispatch => {
            return Err("An unclaimed acceptance cannot be recovered as a consumer context".into());
        }
    }
    Ok(AcceptedRequestContext {
        event_id: event_id.into(),
        claim_id,
        acceptance: intended.clone(),
        adapter,
    })
}
