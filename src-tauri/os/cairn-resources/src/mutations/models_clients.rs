use cairn_common::authorization::{
    ActDigest, AuthorityDecision, AuthorityGrant, AuthorityProvenance, AuthorityRequest,
    ClientRevokePreview,
};
use cairn_common::identity::PrincipalRef;
use cairn_uri::{parse_uri, CairnResource};
use serde_json::Value;

use super::build_failure;
use cairn_common::contract::ChangeItem;
use cairn_core::authorization::revoke::{check_holder, describe_principal, Revoker};
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::served_api::clients::{
    self, remote_account, ClientSummary, ImportedKey,
};
use cairn_core::internal::orchestrator::served_api::ownership;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationResult;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ClientChange {
    Mint {
        name: String,
        remote: bool,
        correspond: bool,
    },
    Import {
        origin: String,
        keys: Vec<(ImportedKey, bool)>,
    },
    SetRemote {
        id: String,
        remote: bool,
    },
    SetCorrespond {
        id: String,
        correspond: bool,
    },
    Revoke {
        ids: Vec<String>,
    },
}

impl ClientChange {
    pub(crate) fn authority(&self) -> Option<AuthorityRequest> {
        let summary = match self {
            Self::Mint {
                name,
                remote,
                correspond,
            } => format!(
                "mint a served-API key for client {name}{}{}",
                if *remote { " with remote use" } else { "" },
                if *correspond {
                    " that reads Cairn and posts messages"
                } else {
                    ""
                }
            ),
            Self::Import { keys, origin } => format!(
                "import {} served-API client key(s) from {origin}",
                keys.len()
            ),
            Self::SetRemote { id, remote: true } => {
                format!("grant served-API client {id} use of remote providers")
            }
            Self::SetCorrespond {
                id,
                correspond: true,
            } => format!(
                "let served-API client {id} read Cairn and post messages as an enrolled outside agent"
            ),
            Self::SetRemote { remote: false, .. }
            | Self::SetCorrespond {
                correspond: false, ..
            }
            | Self::Revoke { .. } => return None,
        };
        self.request(summary)
    }

    fn request(&self, summary: String) -> Option<AuthorityRequest> {
        let mut request = cairn_core::authorization::normalize::workspace_settings_write(
            cairn_core::authorization::WORKSPACE_ID,
            "servedApi",
        )
        .ok()?;
        request.summary = summary;
        Some(request.with_act(self.act()))
    }

    fn act(&self) -> ActDigest {
        ActDigest::of("served_api.client", |encoder| match self {
            Self::Mint {
                name,
                remote,
                correspond,
            } => {
                encoder.field("change", "mint");
                encoder.field("name", name);
                encoder.field("remote", &remote.to_string());
                encoder.field("correspond", &correspond.to_string());
            }
            Self::Import { origin, keys } => {
                encoder.field("change", "import");
                encoder.field("origin", origin);
                encoder.field("keys", &keys.len().to_string());
                for (index, (key, remote)) in keys.iter().enumerate() {
                    encoder.field(&format!("keys[{index}].name"), &key.name);
                    encoder.field(&format!("keys[{index}].keyHash"), &key.key_hash);
                    encoder.field(&format!("keys[{index}].remote"), &remote.to_string());
                }
            }
            Self::SetRemote { id, remote } => {
                encoder.field("change", "set_remote");
                encoder.field("id", id);
                encoder.field("remote", &remote.to_string());
            }
            Self::SetCorrespond { id, correspond } => {
                encoder.field("change", "set_correspond");
                encoder.field("id", id);
                encoder.field("correspond", &correspond.to_string());
            }
            Self::Revoke { ids } => {
                encoder.field("change", "revoke");
                encoder.sequence("ids", ids);
            }
        })
    }
}

fn flag(payload: &Value, key: &str) -> Result<Option<bool>, String> {
    match payload.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(format!("payload.{key} must be true or false")),
    }
}

fn text<'a>(payload: &'a Value, key: &str) -> Option<&'a str> {
    payload
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

pub(crate) fn parse_client_change(item: &ChangeItem) -> Option<Result<ClientChange, String>> {
    let resource = parse_uri(&item.target)?;
    let empty = Value::Null;
    let payload = item.payload.as_ref().unwrap_or(&empty);
    Some(match (resource, item.mode) {
        (CairnResource::ModelsClients, ChangeMode::Append) => parse_append(payload),
        (CairnResource::ModelsClients, ChangeMode::Patch) => parse_revoke_list(payload),
        (CairnResource::ModelsClient { id }, ChangeMode::Patch) => parse_patch(id, payload),
        (CairnResource::ModelsClients | CairnResource::ModelsClient { .. }, _) => Err(
            "cairn://models/clients takes append {name} or {import}, or patch {revoke:[ids]}; a client takes patch {remote}, {correspond} or {revoke:true}"
                .to_string(),
        ),
        _ => return None,
    })
}

fn parse_revoke_list(payload: &Value) -> Result<ClientChange, String> {
    const SHAPE: &str = "payload.revoke must list client ids, as in {revoke:[\"cli_a\",\"cli_b\"]}; ids are at cairn://models/clients";
    let entries = payload
        .get("revoke")
        .and_then(Value::as_array)
        .filter(|entries| !entries.is_empty())
        .ok_or(SHAPE)?;
    let mut ids = entries
        .iter()
        .map(|entry| {
            entry
                .as_str()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_string)
                .ok_or(SHAPE)
        })
        .collect::<Result<Vec<_>, _>>()?;
    ids.sort();
    ids.dedup();
    Ok(ClientChange::Revoke { ids })
}

fn parse_patch(id: String, payload: &Value) -> Result<ClientChange, String> {
    let revoke = flag(payload, "revoke")? == Some(true);
    match (
        revoke,
        flag(payload, "remote")?,
        flag(payload, "correspond")?,
    ) {
        (true, None, None) => Ok(ClientChange::Revoke { ids: vec![id] }),
        (false, Some(remote), None) => Ok(ClientChange::SetRemote { id, remote }),
        (false, None, Some(correspond)) => Ok(ClientChange::SetCorrespond { id, correspond }),
        (false, None, None) => {
            Err("payload needs remote:true|false, correspond:true|false or revoke:true".to_string())
        }
        _ => Err("patch one of revoke, remote or correspond at a time".to_string()),
    }
}

fn parse_append(payload: &Value) -> Result<ClientChange, String> {
    let remote = flag(payload, "remote")?.unwrap_or(false);
    let correspond = flag(payload, "correspond")?.unwrap_or(false);
    match (text(payload, "name"), payload.get("import")) {
        (Some(name), None) => Ok(ClientChange::Mint {
            name: name.to_string(),
            remote,
            correspond,
        }),
        (_, Some(_)) if correspond => Err(
            "correspond applies to a minted key; grant an imported client with patch {correspond:true}"
                .into(),
        ),
        (None, Some(Value::Array(entries))) => {
            let mut keys = Vec::new();
            for entry in entries {
                let name = text(entry, "name")
                    .ok_or("each import entry needs a name")?
                    .to_string();
                let key_hash = text(entry, "keyHash")
                    .ok_or_else(|| format!("import entry {name} needs a keyHash"))?
                    .to_string();
                let remote = flag(entry, "remote")?.unwrap_or(false);
                keys.push((ImportedKey { name, key_hash }, remote));
            }
            Ok(ClientChange::Import {
                origin: text(payload, "origin").unwrap_or("bgllm").to_string(),
                keys,
            })
        }
        (Some(_), Some(_)) => Err("append either name (mint) or import, not both".into()),
        (None, Some(_)) => {
            Err("payload.import must be an array of {name, keyHash, remote?}".into())
        }
        (None, None) => Err("payload needs name (mint a key) or import (keep keys by hash)".into()),
    }
}

pub(crate) async fn models_client_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<Result<AuthorityRequest, String>> {
    let change = match parse_client_change(item)? {
        Ok(change) => change,
        Err(error) => return Some(Err(error)),
    };
    if let ClientChange::Revoke { ids } = &change {
        return revoke_authority(orch, request, &change, ids)
            .await
            .transpose();
    }
    let authority = change.authority()?;
    Some(widening_refusal(orch, &change).await.map(|()| authority))
}

async fn revoke_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    change: &ClientChange,
    ids: &[String],
) -> Result<Option<AuthorityRequest>, String> {
    let live = live_named_clients(orch, ids).await?;
    if !needs_approval(orch, request, &live).await? {
        return Ok(None);
    }
    revoke_request(change, live).map(Some)
}

async fn live_named_clients(
    orch: &Orchestrator,
    ids: &[String],
) -> Result<Vec<ClientSummary>, String> {
    let mut clients = named_clients(orch, ids).await?;
    clients.retain(|client| client.revoked_at.is_none());
    Ok(clients)
}

async fn needs_approval(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    live: &[ClientSummary],
) -> Result<bool, String> {
    let ids: Vec<&str> = live.iter().map(|client| client.id.as_str()).collect();
    Ok(!ids.is_empty() && !ownership::caller_owns_all(orch, request, &ids).await?)
}

fn revoke_request(
    change: &ClientChange,
    live: Vec<ClientSummary>,
) -> Result<AuthorityRequest, String> {
    let named = live
        .iter()
        .map(|client| match &client.key_hint {
            Some(ending) => format!("{} (key ending {ending})", client.name),
            None => format!("{} (imported key)", client.name),
        })
        .collect::<Vec<_>>()
        .join(", ");
    let mut authority = change
        .request(format!("revoke the API key of {named}"))
        .ok_or("the served-API settings boundary could not be named")?;
    authority.facts.client_revoke = Some(
        live.into_iter()
            .map(|client| ClientRevokePreview {
                id: client.id,
                name: client.name,
                key_ending: client.key_hint,
                remote: !client.remote.is_empty(),
                correspond: client.correspond,
                last_request_at: client.last_request_at,
            })
            .collect(),
    );
    Ok(authority)
}

async fn named_clients(orch: &Orchestrator, ids: &[String]) -> Result<Vec<ClientSummary>, String> {
    let clients: Vec<_> = clients::summaries(&orch.db.local)
        .await?
        .into_iter()
        .filter(|client| ids.contains(&client.id))
        .collect();
    let unknown: Vec<&str> = ids
        .iter()
        .filter(|id| !clients.iter().any(|client| client.id == **id))
        .map(String::as_str)
        .collect();
    if !unknown.is_empty() {
        return Err(format!(
            "no served-API client {}; clients are listed at cairn://models/clients. Nothing was revoked.",
            unknown.join(", ")
        ));
    }
    Ok(clients)
}

async fn authorized_grant(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    authority: &AuthorityRequest,
) -> Result<Option<AuthorityGrant>, String> {
    let Some(actor) = cairn_core::authorization::resolve_actor(orch, request).await else {
        return Err(format!(
            "Denied: only an authenticated run can be authorized to {}.",
            authority.summary
        ));
    };
    match cairn_core::authorization::authorize(&actor, authority).await? {
        AuthorityDecision::ApprovalRequired(reason) | AuthorityDecision::Forbidden(reason) => Err(
            cairn_core::authorization::refusal_message(authority, reason),
        ),
        AuthorityDecision::AllowedByGrant { grant_id, .. } => {
            cairn_core::authorization::get_grant(&orch.db.local, &grant_id).await
        }
        AuthorityDecision::Direct => Ok(None),
    }
}

fn approver_label(approver: &PrincipalRef) -> String {
    match approver {
        PrincipalRef::Machine { .. } => {
            format!("the operator at {}", describe_principal(approver))
        }
        _ => describe_principal(approver),
    }
}

async fn revoke_clients(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    change: &ClientChange,
    ids: &[String],
) -> Result<String, String> {
    let live = live_named_clients(orch, ids).await?;
    let needs_approval = needs_approval(orch, request, &live).await?;
    let authority = revoke_request(change, live)?;
    // WHY: an accepted card is spent even if the clients that needed it were revoked meanwhile,
    // or the operator's decision would be recorded as the agent's own.
    let held = match cairn_core::authorization::resolve_actor(orch, request).await {
        Some(actor) => cairn_core::authorization::spend_held_approval(&actor, &authority).await?,
        None => None,
    };
    let approval = match held {
        None if needs_approval => authorized_grant(orch, request, &authority).await?,
        held => held,
    };
    let (by, requested_by): (String, Option<PrincipalRef>) = match approval {
        None if needs_approval => {
            return Err("no approval covers this revoke, so nothing was revoked".into())
        }
        None => (Revoker::resolve(orch, request).await.label(), None),
        Some(grant) => {
            let approver = grant
                .provenance
                .decision_actor
                .ok_or("the approval does not name who gave it, so nothing was revoked")?;
            let requester = cairn_core::authorization::mutation_principal(orch, request).await?;
            (approver_label(&approver), Some(requester))
        }
    };
    let db = &orch.db.local;
    let mut lines = Vec::new();
    let mut settled = 0;
    for id in ids {
        let outcome = match clients::find(db, id).await {
            Ok(Some(client)) => clients::revoke_requested(db, &client, &by, requested_by.clone())
                .await
                .map(|revoked| (client.name, revoked)),
            Ok(None) => Err("no such client".to_string()),
            Err(error) => Err(error),
        };
        lines.push(match outcome {
            Ok((name, revoked)) => {
                settled += 1;
                let state = if revoked {
                    "revoked; its key and grants no longer work"
                } else {
                    "was already revoked"
                };
                format!("- {name} ({id}): {state}")
            }
            Err(error) => format!("- {id}: not revoked: {error}"),
        });
    }
    let report = lines.join("\n");
    if settled == 0 {
        return Err(report);
    }
    Ok(report)
}

async fn widening_refusal(orch: &Orchestrator, change: &ClientChange) -> Result<(), String> {
    let wants_remote = match change {
        ClientChange::Mint { name, remote, .. } => {
            clients::validate_name(name)?;
            *remote
        }
        ClientChange::Import { keys, .. } => {
            clients::validate_import(keys.iter().map(|(key, _)| key))?;
            keys.iter().any(|(_, remote)| *remote)
        }
        ClientChange::SetRemote { id, remote: true } => {
            live_client(orch, id).await?;
            true
        }
        ClientChange::SetCorrespond {
            id,
            correspond: true,
        } => {
            live_client(orch, id).await?;
            false
        }
        ClientChange::SetRemote { remote: false, .. }
        | ClientChange::SetCorrespond {
            correspond: false, ..
        }
        | ClientChange::Revoke { .. } => false,
    };
    if wants_remote {
        remote_account(orch)?;
    }
    Ok(())
}

fn provenance(_request: &McpCallbackRequest) -> AuthorityProvenance {
    AuthorityProvenance {
        issuer: "served_api_client".to_string(),
        decision_actor: None,
        appearance_snapshot: None,
        approver: None,
        request_uri: None,
        node_uri: None,
        rationale: None,
        delegated_from: Vec::new(),
    }
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    _resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let Some(change) = parse_client_change(item) else {
        return Ok(None);
    };
    let fail = |error: String| build_failure(index, item, error);
    let change = change.map_err(fail)?;
    if let ClientChange::Revoke { ids } = &change {
        if dry_run {
            return match revoke_authority(orch, request, &change, ids)
                .await
                .map_err(fail)?
            {
                Some(authority) => Ok(Some(format!(
                    "Would {} once the operator approves",
                    authority.summary
                ))),
                None => Ok(Some(format!(
                    "Would revoke {} without a card",
                    ids.join(", ")
                ))),
            };
        }
        return revoke_clients(orch, request, &change, ids)
            .await
            .map(Some)
            .map_err(fail);
    }
    if dry_run {
        match &change {
            ClientChange::SetRemote { id, remote: false } => {
                withdrawal(orch, request, id, Profile::Remote)
                    .await
                    .map_err(fail)?;
            }
            ClientChange::SetCorrespond {
                id,
                correspond: false,
            } => {
                withdrawal(orch, request, id, Profile::Correspond)
                    .await
                    .map_err(fail)?;
            }
            _ => {}
        }
        return Ok(Some(match change.authority() {
            Some(authority) => format!(
                "Would {} (scope {})",
                authority.summary,
                authority.scope.shorthand()
            ),
            None => format!("Would apply {change:?}"),
        }));
    }
    if let Some(authority) = change.authority() {
        authorized_grant(orch, request, &authority)
            .await
            .map_err(fail)?;
    }
    let db = &orch.db.local;
    let summary = match change {
        ClientChange::Mint {
            name,
            remote,
            correspond,
        } => {
            let account = if remote {
                Some(remote_account(orch).map_err(fail)?)
            } else {
                None
            };
            let minter = ownership::minter(orch, request).await.map_err(fail)?;
            let (client, key) = clients::mint_client(
                db,
                &name,
                account.as_deref(),
                correspond,
                provenance(request),
                minter.as_ref(),
            )
            .await
            .map_err(fail)?;
            // WHY: the key is scrubbed from every transcript and reply, so only this file delivers it.
            let path = clients::write_key_file(&orch.config_dir, &client, &key).map_err(fail)?;
            format!(
                "Minted client {} ({}){}{}. Cairn keeps only its hash; the key itself is in {} (readable only by this account), to hand to the client and then delete. Clients send it as `Authorization: Bearer <key>`{}. Manage it at cairn://models/clients/{}.",
                client.name,
                client.id,
                if remote { ", with remote use" } else { ", local-only" },
                if correspond {
                    ", reading Cairn and posting messages"
                } else {
                    ""
                },
                path.display(),
                if correspond { CONNECT_HINT } else { "" },
                client.id
            )
        }
        ClientChange::Import { origin, keys } => {
            let wants_remote = keys.iter().any(|(_, remote)| *remote);
            let account = if wants_remote {
                Some(remote_account(orch).map_err(fail)?)
            } else {
                None
            };
            let remote: Vec<String> = keys
                .iter()
                .filter(|(_, remote)| *remote)
                .map(|(key, _)| key.name.trim().to_string())
                .collect();
            let imported =
                clients::import(db, &origin, keys.into_iter().map(|(key, _)| key).collect())
                    .await
                    .map_err(fail)?;
            if let Some(account) = account {
                for client in imported
                    .iter()
                    .filter(|client| remote.contains(&client.name))
                {
                    clients::grant_remote(db, client, "openrouter", &account, provenance(request))
                        .await
                        .map_err(fail)?;
                }
            }
            format!(
                "Imported {} client(s) from {origin}: {}",
                imported.len(),
                imported
                    .iter()
                    .map(|client| format!(
                        "{} ({}{})",
                        client.name,
                        client.id,
                        if remote.contains(&client.name) {
                            ", remote"
                        } else {
                            ""
                        }
                    ))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
        ClientChange::SetRemote { id, remote: true } => {
            let client = live_client(orch, &id).await.map_err(fail)?;
            let account = remote_account(orch).map_err(fail)?;
            let grant =
                clients::grant_remote(db, &client, "openrouter", &account, provenance(request))
                    .await
                    .map_err(fail)?;
            format!(
                "Client {} may use OpenRouter account {account} (grant {}).",
                client.name, grant.id
            )
        }
        ClientChange::SetCorrespond {
            id,
            correspond: true,
        } => {
            let client = live_client(orch, &id).await.map_err(fail)?;
            let grants = clients::grant_correspondence(db, &client, provenance(request))
                .await
                .map_err(fail)?;
            format!(
                "Client {} may read rendered cairn:// resources and post messages (grants {}){CONNECT_HINT}.",
                client.name,
                grants
                    .iter()
                    .map(|grant| grant.id.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
        ClientChange::SetCorrespond {
            id,
            correspond: false,
        } => {
            let (client, grants, revoker) = withdrawal(orch, request, &id, Profile::Correspond)
                .await
                .map_err(fail)?;
            for grant in &grants {
                cairn_core::authorization::revoke_grant(db, &grant.id, Some(&revoker.label()))
                    .await
                    .map_err(fail)?;
            }
            format!(
                "Client {} no longer reads Cairn or posts messages ({} grant(s) revoked).",
                client.name,
                grants.len()
            )
        }
        ClientChange::SetRemote { id, remote: false } => {
            let (client, grants, revoker) = withdrawal(orch, request, &id, Profile::Remote)
                .await
                .map_err(fail)?;
            for grant in &grants {
                cairn_core::authorization::revoke_grant(db, &grant.id, Some(&revoker.label()))
                    .await
                    .map_err(fail)?;
            }
            format!(
                "Client {} is local-only ({} grant(s) revoked).",
                client.name,
                grants.len()
            )
        }
        revoke @ ClientChange::Revoke { .. } => {
            return Err(fail(format!("{revoke:?} is settled before this point")))
        }
    };
    Ok(Some(summary))
}

const CONNECT_HINT: &str =
    "; it connects to Cairn's MCP surface (`/api/mcp` or `/mcp`) with its key";

#[derive(Debug, Clone, Copy)]
enum Profile {
    Remote,
    Correspond,
}

async fn withdrawal(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    id: &str,
    profile: Profile,
) -> Result<
    (
        cairn_db::storage::served_api::ServedApiClient,
        Vec<AuthorityGrant>,
        Revoker,
    ),
    String,
> {
    let client = live_client(orch, id).await?;
    let (grants, what) = match profile {
        Profile::Remote => (
            clients::remote_grants(&orch.db.local, &client).await?,
            "remote use",
        ),
        Profile::Correspond => (
            clients::correspondence_grants(&orch.db.local, &client).await?,
            "correspondence",
        ),
    };
    let revoker = Revoker::resolve(orch, request).await;
    for grant in &grants {
        check_holder(&grant.id, grant, &revoker).map_err(|refusal| {
            format!(
                "Withdrawing client {}'s {what} revokes the grants it holds. {refusal}",
                client.name
            )
        })?;
    }
    Ok((client, grants, revoker))
}

async fn live_client(
    orch: &Orchestrator,
    id: &str,
) -> Result<cairn_db::storage::served_api::ServedApiClient, String> {
    match clients::find(&orch.db.local, id).await? {
        Some(client) if client.revoked_at.is_none() => Ok(client),
        Some(_) => Err(format!("client {id} is revoked")),
        None => Err(format!(
            "no served-API client {id}; clients are listed at cairn://models/clients"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(target: &str, mode: ChangeMode, payload: Value) -> ChangeItem {
        ChangeItem {
            target: target.to_string(),
            mode,
            payload: Some(payload),
        }
    }

    async fn authority_of(
        orch: &Orchestrator,
        item: &ChangeItem,
    ) -> Option<Result<AuthorityRequest, String>> {
        let request = serde_json::from_value(serde_json::json!({
            "cwd": "/tmp", "tool": "write", "payload": {}
        }))
        .unwrap();
        models_client_authority(orch, &request, item).await
    }

    const HASH: &str = "ab";

    fn key_hash() -> String {
        HASH.repeat(32)
    }

    #[tokio::test]
    async fn widening_changes_cross_the_served_api_boundary_and_narrowing_ones_do_not() {
        let orch = crate::test_support::bare_orchestrator().await;
        let mint = item(
            "cairn://models/clients",
            ChangeMode::Append,
            serde_json::json!({"name": "dig"}),
        );
        let authority = authority_of(&orch, &mint).await.unwrap().unwrap();
        assert_eq!(
            authority.scope.shorthand(),
            "workspace/default/settings/servedApi:write"
        );
        let import = item(
            "cairn://models/clients",
            ChangeMode::Append,
            serde_json::json!({"import": [{"name": "sitrep", "keyHash": key_hash()}]}),
        );
        assert!(authority_of(&orch, &import).await.unwrap().is_ok());
        let correspond = item(
            "cairn://models/clients",
            ChangeMode::Append,
            serde_json::json!({"name": "dig", "correspond": true}),
        );
        let authority = authority_of(&orch, &correspond).await.unwrap().unwrap();
        assert_eq!(
            authority.scope.shorthand(),
            "workspace/default/settings/servedApi:write"
        );
        assert!(authority.summary.contains("reads Cairn and posts messages"));
        for narrowing in [
            serde_json::json!({"remote": false}),
            serde_json::json!({"correspond": false}),
        ] {
            let change = item("cairn://models/clients/cli_1", ChangeMode::Patch, narrowing);
            assert!(authority_of(&orch, &change).await.is_none());
        }
        let bad = item(
            "cairn://models/clients",
            ChangeMode::Append,
            serde_json::json!({}),
        );
        assert!(authority_of(&orch, &bad).await.unwrap().is_err());
        let unrelated = item(
            "cairn://models/sessions/s1",
            ChangeMode::Patch,
            serde_json::json!({"action": "stop"}),
        );
        assert!(authority_of(&orch, &unrelated).await.is_none());
    }

    #[tokio::test]
    async fn a_widening_change_that_cannot_land_is_refused_before_any_card() {
        let orch = crate::test_support::bare_orchestrator().await;
        let cases = [
            (
                "cairn://models/clients",
                ChangeMode::Append,
                serde_json::json!({"name": "bad name!"}),
                "may use only letters",
            ),
            (
                "cairn://models/clients",
                ChangeMode::Append,
                serde_json::json!({"import": [{"name": "sitrep", "keyHash": HASH}]}),
                "keyHash must be a hex SHA-256 digest",
            ),
            (
                "cairn://models/clients",
                ChangeMode::Append,
                serde_json::json!({"import": [
                    {"name": "sitrep", "keyHash": key_hash()},
                    {"name": "sitrep", "keyHash": "cd".repeat(32)}
                ]}),
                "appears twice in the import",
            ),
            (
                "cairn://models/clients",
                ChangeMode::Append,
                serde_json::json!({"name": "dig", "remote": true}),
                "none is configured",
            ),
            (
                "cairn://models/clients/cli_1",
                ChangeMode::Patch,
                serde_json::json!({"remote": true}),
                "no served-API client cli_1",
            ),
            (
                "cairn://models/clients/cli_1",
                ChangeMode::Patch,
                serde_json::json!({"correspond": true}),
                "no served-API client cli_1",
            ),
            (
                "cairn://models/clients/cli_1",
                ChangeMode::Patch,
                serde_json::json!({"correspond": true, "remote": true}),
                "one of revoke, remote or correspond",
            ),
            (
                "cairn://models/clients/cli_1",
                ChangeMode::Patch,
                serde_json::json!({"revoke": true}),
                "no served-API client cli_1",
            ),
            (
                "cairn://models/clients",
                ChangeMode::Patch,
                serde_json::json!({"revoke": true}),
                "must list client ids",
            ),
        ];
        for (target, mode, payload, says) in cases {
            let error = authority_of(&orch, &item(target, mode, payload.clone()))
                .await
                .expect("a widening change")
                .expect_err("refused before any card");
            assert!(error.contains(says), "{payload}: {error}");
        }
    }
}
