//! Enrolled outside agents at Cairn's MCP surface.
//!
//! An outside agent (Claude Code or Codex on a laptop, a script with the SDK)
//! is enrolled as a served-API client: a `served_api_clients` row whose
//! `cak-` key it presents at `/mcp` or `/api/mcp`. The endpoint authenticates
//! the key on every call and attaches the client as the request's
//! [`DispatchOrigin::ApiClient`]; nothing in a request body can set it.
//!
//! What a client may do is the correspondent profile, and nothing widens it:
//! read rendered `cairn://` resources, `watch`, and append `{content}` to an
//! issue's, node's, task's or thread's `/messages`. Its standing grants
//! (`workspace/default:read`, `workspace/default/messages:write`) decide which
//! of those it holds. It never runs anything, never commits, never reads
//! storage (`cairn://db`, a thread's database) or the host, and never speaks
//! for a run. To get work done it messages the thread that owns it, and that
//! thread decides.
//!
//! The whole call is judged in [`refuse_call`], at the top of dispatch, so
//! both endpoints share it. A `write` is judged item by item
//! (`handlers::write::serve_client_write`), and a read target by target
//! ([`read_target_refusal`]), so one refused item or target leaves the rest of
//! the batch standing. Every refusal is a tool result, never an HTTP 401: only
//! a key that is not live is ([`KEY_NOT_LIVE`]).

use cairn_common::authorization::{
    AuthorityDecision, AuthorityGrant, AuthorityReason, AuthorityScope,
};
use cairn_common::protocol::{ApiClientOrigin, DispatchOrigin};
use cairn_db::storage::served_api::ServedApiClient;

use crate::mcp::types::McpCallbackRequest;
use crate::orchestrator::served_api::clients;
use crate::orchestrator::Orchestrator;

/// The tools a client may call. `run` is not one, `waitFor` included: an
/// outside agent waits with `read …?since=` or `watch`. Adding a tool widens
/// every enrolled client at once, which `the_client_profile_is_pinned` makes
/// a reviewed change.
pub const CLIENT_TOOLS: &[&str] = &[
    "read_batch",
    "read_resource",
    "read_issue_resource",
    "watch",
    "write",
];

/// Why a presented client key is refused (HTTP 401).
pub const KEY_NOT_LIVE: &str = "this client key is not live: it was revoked, or this Cairn never issued it. The operator mints and revokes client keys at Settings → Grants → API clients.";

/// Why a read of a database projection is refused.
pub const DB_READ_REFUSAL: &str = "Refused: cairn://db is outside a client's read grant; read the resource that renders what you need.";

/// Why the machine credential is refused at `/mcp`.
pub const MACHINE_SECRET_AT_MCP: &str =
    "the machine credential is not accepted at /mcp; outside agents use a client key";

/// How a whole-call refusal ends.
pub const NOTHING_RAN: &str = "Nothing ran.";
/// How a per-item refusal ends.
pub const ITEM_NOT_APPLIED: &str = "This item did not apply.";

/// What a refused write item is called in [`outside_profile`].
pub const WRITE_ITEM_ACT: &str = "write item (only an append of {content} to an issue, node, task or thread /messages collection is)";

/// The keys of a message append that a client's grant does not include.
pub const FORBIDDEN_MESSAGE_KEYS: &[&str] = &["cc", "escalate", "urgency"];

/// Whether `token` is a served-API client key rather than the machine
/// credential or a run bearer.
pub fn is_client_key(token: &str) -> bool {
    token.trim().starts_with(clients::KEY_PREFIX)
}

/// `client` as the origin of one request arriving now.
pub fn origin(client: &ServedApiClient) -> Result<ApiClientOrigin, String> {
    Ok(ApiClientOrigin {
        client_id: client.id.clone(),
        label: client.name.clone(),
        appearance: clients::appearance(
            client,
            clients::MCP_SERVICE,
            chrono::Utc::now().timestamp(),
        )?,
    })
}

/// The live client `token` authenticates, as the origin of a request.
/// `Err` carries [`KEY_NOT_LIVE`] for a key that is revoked or unknown.
pub async fn authenticate(orch: &Orchestrator, token: &str) -> Result<ApiClientOrigin, String> {
    match clients::authenticate(&orch.db.local, token).await {
        Ok(Some(client)) => origin(&client),
        Ok(None) => Err(KEY_NOT_LIVE.to_string()),
        Err(error) => {
            log::warn!("could not authenticate a client key: {error}");
            Err(KEY_NOT_LIVE.to_string())
        }
    }
}

/// Attach `origin` to `request`. A thread a client names is dropped, as it is
/// for every credential but a pool's. A run it claims is left for
/// [`refuse_call`] to refuse in words.
pub fn bind(request: &mut McpCallbackRequest, origin: ApiClientOrigin) {
    request.thread_id = None;
    request.origin = Some(DispatchOrigin::ApiClient(Box::new(origin)));
}

/// The client's address, `cairn://models/clients/<id>`.
pub fn uri(origin: &ApiClientOrigin) -> String {
    cairn_attention::message_render::client_uri(&origin.client_id)
}

/// Text 1: an act outside the profile.
pub fn outside_profile(origin: &ApiClientOrigin, held: &str, act: &str, tail: &str) -> String {
    format!(
        "Refused: client {label} ({uri}) is an enrolled outside agent. Its grants ({held}) let \
         it read rendered cairn:// resources, watch, and append {{content}} to a /messages \
         collection; this {act} is none of those, and no grant can widen a client past them. \
         {tail} To get work done, message the thread that owns it; that thread decides what \
         becomes work.",
        label = origin.label,
        uri = uri(origin),
    )
}

/// Text 2: a message key outside a client's grant.
pub fn forbidden_key(key: &str) -> String {
    let remedy = if key == "cc" {
        "send one message per recipient"
    } else {
        "messages from a client arrive at the default urgency"
    };
    format!(
        "Refused: `{key}` is not part of a client's message grant; {remedy}. {ITEM_NOT_APPLIED}"
    )
}

/// Text 3: a request that claims a run.
pub fn run_claim(origin: &ApiClientOrigin, claimed: &str) -> String {
    format!(
        "Refused: client {} speaks for no run, and the request claims run {claimed}. \
         {NOTHING_RAN} Send without the run id; a client key speaks only for the client.",
        origin.label
    )
}

/// Whether `address` is deictic: relative to a home node or project a client
/// does not have.
pub fn is_deictic(address: &str) -> bool {
    let address = address.trim();
    address.starts_with("cairn:~") || address.starts_with("cairn:@")
}

/// Text 4: a deictic address. `item` ends it for a write item.
pub fn deictic(origin: &ApiClientOrigin, written: &str, item: bool) -> String {
    let form = if written.trim().starts_with("cairn:@") {
        "cairn:@/…"
    } else {
        "cairn:~/…"
    };
    let tail = if item {
        format!(" {ITEM_NOT_APPLIED}")
    } else {
        String::new()
    };
    format!(
        "Refused: client {} has no home node; use the canonical cairn://p/... address instead \
         of {form}.{tail}",
        origin.label
    )
}

/// Text 5: a grant the client does not hold. `scope` is
/// [`clients::read_scope`] or [`clients::messages_scope`].
pub fn grant_missing(origin: &ApiClientOrigin, scope: &AuthorityScope, tail: &str) -> String {
    let cannot = if *scope == clients::read_scope() {
        "cannot read or watch"
    } else {
        "cannot post messages"
    };
    let uri = uri(origin);
    format!(
        "Refused: client {label} ({uri}) holds no grant for {shorthand}, so it {cannot}. \
         {tail} The operator grants it at {surface} ({uri}).",
        label = origin.label,
        shorthand = scope.shorthand(),
        surface = clients::OPERATOR_CLIENT_SURFACE,
    )
}

/// Whether `target` reads a database projection: the application's
/// (`cairn://db`), a dev instance's, or a thread's. A client's read grant
/// covers rendered resources, not storage.
pub fn is_database_read(target: &str) -> bool {
    use cairn_uri::CairnResource as R;
    let base = target.trim().split('?').next().unwrap_or_default();
    if base == "cairn://db" || base.starts_with("cairn://db/") {
        return true;
    }
    match cairn_uri::parse_uri(base) {
        Some(
            R::Db
            | R::DbTable { .. }
            | R::DbRow { .. }
            | R::DevDb
            | R::ThreadDb { .. }
            | R::ThreadDbSchema { .. }
            | R::ThreadDbTable { .. }
            | R::ThreadDbRow { .. },
        ) => true,
        // The parser hands everything beneath a thread to the thread
        // resolver, so a thread's database arrives here as its `db` path.
        Some(R::Thread { path, .. }) => path.first().is_some_and(|segment| segment == "db"),
        _ => false,
    }
}

/// The client profile's storage restriction, shared by direct reads and derived
/// views such as search. It does not apply to installation credentials.
pub(crate) fn database_read_refusal(request: &McpCallbackRequest) -> Option<&'static str> {
    request.api_client().map(|_| DB_READ_REFUSAL)
}

/// Apply the client's read rule to a callback request, if it has a client origin.
pub fn read_target_refusal(request: &McpCallbackRequest, target: &str) -> Option<String> {
    request
        .api_client()
        .and_then(|origin| origin_read_target_refusal(origin, target))
}

/// Why a client may not read `target`, judged before it is resolved, at every
/// read entry point a client reaches: a deictic address, a database
/// projection, or anything a run-less request may not read (a host file, the
/// web, a web search, an MCP server).
pub(crate) fn origin_read_target_refusal(origin: &ApiClientOrigin, target: &str) -> Option<String> {
    use crate::mcp::handlers::read::batch::{is_run_less_readable, RUN_LESS_HOST_READ_REFUSAL};
    if is_deictic(target) {
        return Some(deictic(origin, target, false));
    }
    if is_database_read(target) {
        return Some(DB_READ_REFUSAL.to_owned());
    }
    (!is_run_less_readable(target)).then(|| RUN_LESS_HOST_READ_REFUSAL.to_string())
}

/// Why a client's message payload is refused: a `cc` naming a deictic
/// address, or any of `cc`, `escalate` and `urgency`, which its grant does not
/// include. Judged on the keys as written and again on the keys delivery
/// reads, after every correction, so no spelling of one reaches delivery.
pub fn message_key_refusal(
    origin: &ApiClientOrigin,
    payload: &serde_json::Value,
) -> Option<String> {
    let deictic_cc = payload
        .get("cc")
        .and_then(serde_json::Value::as_array)
        .and_then(|entries| {
            entries
                .iter()
                .filter_map(serde_json::Value::as_str)
                .find(|entry| is_deictic(entry))
        });
    if let Some(entry) = deictic_cc {
        return Some(deictic(origin, entry, true));
    }
    FORBIDDEN_MESSAGE_KEYS
        .iter()
        .find(|key| payload.get(**key).is_some_and(|value| !value.is_null()))
        .map(|key| forbidden_key(key))
}

fn actor(orch: &Orchestrator, origin: &ApiClientOrigin) -> crate::authorization::AuthorityActor {
    crate::authorization::served_api_actor(
        orch.db.local.clone(),
        origin.appearance.principal().clone(),
    )
}

/// Whether the client holds a live standing grant for `scope`.
pub async fn holds(orch: &Orchestrator, origin: &ApiClientOrigin, scope: &AuthorityScope) -> bool {
    crate::authorization::client_grant(
        &actor(orch, origin),
        scope,
        AuthorityReason::ApiClientCorrespondence,
    )
    .await
    .is_ok_and(|decision| decision.is_allowed())
}

/// The correspondent grants the client holds, as a refusal lists them.
pub async fn held_text(orch: &Orchestrator, origin: &ApiClientOrigin) -> String {
    let grants: Vec<AuthorityGrant> = match clients::find(&orch.db.local, &origin.client_id).await {
        Ok(Some(client)) => clients::correspondence_grants(&orch.db.local, &client)
            .await
            .unwrap_or_default(),
        _ => Vec::new(),
    };
    if grants.is_empty() {
        "none".to_string()
    } else {
        // Grants issued in the same second tie on the store's created_at
        // ordering and come back in arbitrary order; sort so an agent reading
        // the same refusal twice reads the same text.
        let mut held: Vec<String> = grants.iter().map(|grant| grant.scope.shorthand()).collect();
        held.sort();
        held.join(", ")
    }
}

/// Journal one refusal with the client's appearance: an authenticated
/// principal is not erased because what it asked for was refused.
/// `missing_grant` says the operator could grant it; otherwise no grant can.
pub async fn journal_refusal(
    orch: &Orchestrator,
    origin: &ApiClientOrigin,
    scope: &AuthorityScope,
    summary: &str,
    missing_grant: bool,
) {
    let reason = AuthorityReason::ApiClientCorrespondence;
    let decision = if missing_grant {
        AuthorityDecision::ApprovalRequired(reason)
    } else {
        AuthorityDecision::Forbidden(reason)
    };
    crate::authorization::journal_served_api_decision(
        &actor(orch, origin),
        scope,
        summary,
        &decision,
        &origin.appearance,
    )
    .await;
}

/// The single address a single-target client tool names.
fn single_target(request: &McpCallbackRequest) -> Option<&str> {
    ["uri", "issue_uri", "path"]
        .into_iter()
        .find_map(|key| request.payload.get(key).and_then(serde_json::Value::as_str))
}

/// Why a client's call is refused whole, or `None` when it may go on to be
/// judged item by item. `None` for every request that is not a client's.
pub async fn refuse_call(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<String> {
    let origin = request.api_client()?;
    let summary = |what: &str| format!("client {} ({}): {what}", origin.label, uri(origin));
    if let Some(claimed) = request
        .run_id
        .as_deref()
        .filter(|claimed| !claimed.is_empty())
    {
        journal_refusal(
            orch,
            origin,
            &clients::read_scope(),
            &summary(&format!("claimed run {claimed}")),
            false,
        )
        .await;
        return Some(run_claim(origin, claimed));
    }
    if !CLIENT_TOOLS.contains(&request.tool.as_str()) {
        let act = format!("`{}` call", request.tool);
        journal_refusal(
            orch,
            origin,
            &clients::messages_scope(),
            &summary(&act),
            false,
        )
        .await;
        let held = held_text(orch, origin).await;
        return Some(outside_profile(origin, &held, &act, NOTHING_RAN));
    }
    if request.tool == "write" {
        return None;
    }
    let read = clients::read_scope();
    if !holds(orch, origin, &read).await {
        journal_refusal(orch, origin, &read, &summary(&request.tool), true).await;
        return Some(grant_missing(origin, &read, NOTHING_RAN));
    }
    if request.tool != "read_batch" {
        if let Some(refusal) =
            single_target(request).and_then(|target| read_target_refusal(request, target))
        {
            journal_refusal(orch, origin, &read, &summary(&request.tool), false).await;
            return Some(refusal);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origin_named(label: &str) -> ApiClientOrigin {
        let client = ServedApiClient {
            id: "cli_00aa".into(),
            workspace_id: "default".into(),
            name: label.into(),
            key_hash: clients::key_hash("k"),
            key_hint: None,
            source: "minted".into(),
            created_at: 1,
            revoked_at: None,
            revoked_by: None,
        };
        origin(&client).unwrap()
    }

    /// The client profile is a reviewed surface: adding a tool or letting a
    /// storage read through widens every enrolled client at once.
    #[test]
    fn the_client_profile_is_pinned() {
        assert_eq!(
            CLIENT_TOOLS,
            [
                "read_batch",
                "read_resource",
                "read_issue_resource",
                "watch",
                "write"
            ]
        );
        assert_eq!(FORBIDDEN_MESSAGE_KEYS, ["cc", "escalate", "urgency"]);
        for storage in [
            "cairn://db",
            "cairn://db?sql=SELECT 1",
            "cairn://db/messages",
            "cairn://dev/db",
            "cairn://p/cairn/general/db",
            "cairn://p/cairn/general/db/journal?sql=SELECT 1",
        ] {
            assert!(is_database_read(storage), "{storage}");
        }
        for rendered in ["cairn://p/cairn/8011", "cairn://p/cairn/general/messages"] {
            assert!(!is_database_read(rendered), "{rendered}");
        }
    }

    /// The tools a request that speaks for no run may call. Pinned beside the
    /// client profile, which differs from it by `write` (judged item by item)
    /// and by leaving out `process_info`.
    #[test]
    fn the_run_less_allowlist_is_pinned() {
        assert_eq!(
            crate::mcp::run_bearer::RUN_LESS_TOOLS,
            [
                "read_batch",
                "read_resource",
                "read_issue_resource",
                "watch",
                "process_info"
            ]
        );
    }

    #[test]
    fn a_clients_refusals_say_what_it_is_and_what_to_do() {
        let origin = origin_named("dig");
        assert_eq!(
            outside_profile(&origin, "none", "`run` call", NOTHING_RAN),
            "Refused: client dig (cairn://models/clients/cli_00aa) is an enrolled outside agent. \
             Its grants (none) let it read rendered cairn:// resources, watch, and append \
             {content} to a /messages collection; this `run` call is none of those, and no grant \
             can widen a client past them. Nothing ran. To get work done, message the thread \
             that owns it; that thread decides what becomes work."
        );
        assert_eq!(
            forbidden_key("cc"),
            "Refused: `cc` is not part of a client's message grant; send one message per \
             recipient. This item did not apply."
        );
        assert!(forbidden_key("urgency").contains("arrive at the default urgency"));
        assert_eq!(
            deictic(&origin, "cairn:@/issues", true),
            "Refused: client dig has no home node; use the canonical cairn://p/... address \
             instead of cairn:@/…. This item did not apply."
        );
        assert!(
            grant_missing(&origin, &clients::messages_scope(), ITEM_NOT_APPLIED)
                .contains("holds no grant for workspace/default/messages:write, so it cannot post")
        );
        assert!(grant_missing(&origin, &clients::read_scope(), NOTHING_RAN)
            .contains("workspace/default:read, so it cannot read or watch"));
        let page = crate::pages::PageAddress::parse("cairn://p/prj/roadmap/pages/board").unwrap();
        let targets =
            crate::pages::read::gate_targets(&page, &["cairn:~/db/attempts".into()]).unwrap();
        assert_eq!(
            crate::pages::read::PageReader::Client(Box::new(origin.clone())).narrow(&targets),
            Err(vec![format!("{}: {DB_READ_REFUSAL}", targets[0].uri)])
        );

        let mut request = McpCallbackRequest::default();
        bind(&mut request, origin);
        assert_eq!(
            read_target_refusal(&request, "cairn://db?sql=SELECT 1").as_deref(),
            Some(DB_READ_REFUSAL)
        );
        assert!(read_target_refusal(&request, "cairn:~/todos")
            .unwrap()
            .ends_with("instead of cairn:~/…."));
        assert!(read_target_refusal(&request, "cairn://p/cairn/8011").is_none());
    }
}
