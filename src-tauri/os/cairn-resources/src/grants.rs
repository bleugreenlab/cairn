//! Rendering journaled authority grants and the authorization journal.
//!
//! A grant list has to answer two questions at a glance: what authority is
//! currently live in this workspace, and what did that authority actually
//! authorize. So a grant renders its normalized scope (never a paraphrase) and
//! its status, and drilling into one shows the decisions that cited it.

use cairn_core::internal::resource_support::grants::stored_grant_id;
use std::collections::HashMap;

use cairn_common::authorization::{
    AuthorityAction, AuthorityGrant, AuthorityLifetime, AuthorityPlace, AuthorityScope, ToolKind,
};
use cairn_common::identity::PrincipalRef;
use cairn_db::storage::authority::AuthorizationEventRecord;
use cairn_uri::{parse_uri, LabelContext};

use cairn_core::authorization;
use cairn_core::authorization::revoke::{describe_principal, GrantHolder, OPERATOR_REVOKE_SURFACE};
use cairn_core::internal::storage::LocalDb;

fn render_uuid_id(id: &str) -> String {
    uuid::Uuid::parse_str(id)
        .map(|uuid| unigram::UnigramId::from_bytes(*uuid.as_bytes()).to_string())
        .unwrap_or_else(|_| id.to_string())
}

fn grant_uri_id(id: &str) -> String {
    render_uuid_id(id).replace(' ', "-")
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn lifetime_label(lifetime: &AuthorityLifetime) -> String {
    match lifetime {
        AuthorityLifetime::Once { .. } => "once".to_string(),
        AuthorityLifetime::Turn { turn_id } => format!("turn {turn_id}"),
        AuthorityLifetime::Session { session_id } => format!("session {session_id}"),
        AuthorityLifetime::Standing => "standing".to_string(),
    }
}

/// The names of the threads the grants' `ActingThread` constraints bind, by
/// id, for display only: matching compares ids. A thread this database does
/// not hold (a team replica's) is shown by its id.
async fn thread_names(db: &LocalDb, grants: &[&AuthorityGrant]) -> HashMap<String, String> {
    let mut names = HashMap::new();
    for grant in grants {
        for constraint in &grant.constraints.constraints {
            let cairn_common::authorization::AuthorityConstraint::ActingThread { thread_id } =
                constraint
            else {
                continue;
            };
            if names.contains_key(thread_id) {
                continue;
            }
            if let Ok(Some(name)) = db
                .query_opt_text(
                    "SELECT name FROM threads WHERE id = ?1",
                    (thread_id.clone(),),
                )
                .await
            {
                names.insert(thread_id.clone(), name);
            }
        }
    }
    names
}

/// `for thread judgment`, when the grant is bound to a thread.
fn bound_thread(grant: &AuthorityGrant, names: &HashMap<String, String>) -> Option<String> {
    grant
        .constraints
        .constraints
        .iter()
        .find_map(|constraint| match constraint {
            cairn_common::authorization::AuthorityConstraint::ActingThread { thread_id } => Some(
                format!("for thread {}", names.get(thread_id).unwrap_or(thread_id)),
            ),
            _ => None,
        })
}

fn constraint_labels(grant: &AuthorityGrant, names: &HashMap<String, String>) -> String {
    let lines = constraint_lines(grant, names);
    if lines.is_empty() {
        return "none (covers the whole scope)".to_string();
    }
    lines.join("; ")
}

/// Each constraint narrowing `grant`, as one human line.
fn constraint_lines(grant: &AuthorityGrant, names: &HashMap<String, String>) -> Vec<String> {
    grant
        .constraints
        .constraints
        .iter()
        .map(|constraint| match constraint {
            cairn_common::authorization::AuthorityConstraint::SettingsSections { sections } => {
                format!("sections: {}", sections.join(", "))
            }
            cairn_common::authorization::AuthorityConstraint::MutationModes { modes } => format!(
                "modes: {}",
                modes
                    .iter()
                    .map(|mode| mode.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            // The digest, never the configuration. Rendering the command or the
            // env wiring here would put a server's credential references in a
            // listing anyone can read, and the digest is what matching uses
            // anyway.
            cairn_common::authorization::AuthorityConstraint::McpConfig { fingerprint } => {
                format!("exact MCP configuration {}", fingerprint.short())
            }
            cairn_common::authorization::AuthorityConstraint::ActingThread { thread_id } => {
                format!("for thread {}", names.get(thread_id).unwrap_or(thread_id))
            }
            // The digest, never the act's content: a settings value can carry
            // a credential.
            cairn_common::authorization::AuthorityConstraint::ExactAct { digest } => {
                format!("exactly the approved act {}", digest.short())
            }
            cairn_common::authorization::AuthorityConstraint::SlotBinding {
                consumer,
                audience,
                generation,
            } => {
                let consumer = match consumer {
                    cairn_common::authorization::SlotConsumer::StorageBackend => {
                        "the storage backend".to_string()
                    }
                    cairn_common::authorization::SlotConsumer::McpServer {
                        canonical_name,
                        fingerprint,
                    } => format!(
                        "MCP server {canonical_name} as configured ({})",
                        fingerprint.short()
                    ),
                };
                match audience {
                    Some(audience) => {
                        format!("for {consumer} at {audience}, generation {generation}")
                    }
                    None => format!("for {consumer}, generation {generation}"),
                }
            }
            cairn_common::authorization::AuthorityConstraint::Holder { holder } => match holder {
                cairn_common::standing_grant::GrantHolder::Project { project_id } => {
                    format!(
                        "held by project {}",
                        names.get(project_id).unwrap_or(project_id)
                    )
                }
                cairn_common::standing_grant::GrantHolder::Run { run_id, .. } => {
                    format!("held by run {run_id} only")
                }
                cairn_common::standing_grant::GrantHolder::Thread { thread_id, .. } => {
                    format!("held by thread {thread_id} and its tasks")
                }
                cairn_common::standing_grant::GrantHolder::Issue {
                    issue_id,
                    under_thread,
                    ..
                } => match under_thread {
                    Some(thread_id) => format!(
                        "held by the runs of issue {issue_id} until it resolves, while thread {} parents it",
                        names.get(thread_id).unwrap_or(thread_id)
                    ),
                    None => format!("held by the runs of issue {issue_id} until it resolves"),
                },
            },
            // The digest, never the widening: it names accounts and hosts.
            cairn_common::authorization::AuthorityConstraint::Widening { fingerprint } => {
                format!(
                    "exactly the signed widening {}",
                    fingerprint.get(..12).unwrap_or(fingerprint)
                )
            }
        })
        .collect()
}

/// What a scope allows, in words, for display only: decisions compare the
/// structured scope, and the shorthand stays the exact name beside this.
/// The workspace id is left out because a grant can only be read inside the
/// workspace it names.
fn scope_label(scope: &AuthorityScope) -> String {
    let verb = match scope.action {
        AuthorityAction::Read => "Read",
        AuthorityAction::Write => "Change",
        AuthorityAction::Run => "Run",
        AuthorityAction::Enroll => "Enroll",
        AuthorityAction::Revoke => "Revoke",
        AuthorityAction::Lease => "Lease",
    };
    match (&scope.place, scope.action) {
        (AuthorityPlace::Workspace { .. }, _) => format!("{verb} the workspace"),
        (AuthorityPlace::WorkspaceSettings { section, .. }, _) => {
            format!("{verb} the {section} settings")
        }
        (AuthorityPlace::Project { project_id }, _) => format!("{verb} project {project_id}"),
        (AuthorityPlace::Executor { executor_id, .. }, _) => {
            format!("{verb} machine {executor_id}")
        }
        (
            AuthorityPlace::Tool {
                kind: ToolKind::McpServer,
                canonical_name,
                ..
            },
            AuthorityAction::Write,
        ) => format!("Install or change the {canonical_name} MCP server"),
        (
            AuthorityPlace::Tool {
                kind: ToolKind::McpServer,
                canonical_name,
                ..
            },
            AuthorityAction::Run,
        ) => format!("Use the {canonical_name} MCP server"),
        (
            AuthorityPlace::Tool {
                kind: ToolKind::McpServer,
                canonical_name,
                ..
            },
            _,
        ) => format!("{verb} the {canonical_name} MCP server"),
        (
            AuthorityPlace::ExternalAccount {
                provider,
                account_id,
            },
            AuthorityAction::Run,
        ) => format!("Act as {provider} account {account_id}"),
        (
            AuthorityPlace::ExternalAccount {
                provider,
                account_id,
            },
            _,
        ) => format!("{verb} {provider} account {account_id}"),
        (AuthorityPlace::HostPath { canonical_path }, _) => format!("{verb} {canonical_path}"),
        (AuthorityPlace::Resource { canonical_uri }, _) => format!("{verb} {canonical_uri}"),
        (AuthorityPlace::ExecutionQueue { .. }, AuthorityAction::Write) => {
            "Reorder the execution queue".to_string()
        }
        (AuthorityPlace::ExecutionQueue { .. }, AuthorityAction::Run) => {
            "Start held work past the queue's caps".to_string()
        }
        (AuthorityPlace::ExecutionQueue { .. }, _) => format!("{verb} the execution queue"),
        (AuthorityPlace::Messages { .. }, AuthorityAction::Write) => {
            "Post messages to /messages collections".to_string()
        }
        (AuthorityPlace::Messages { .. }, _) => format!("{verb} messages"),
        (AuthorityPlace::SecretSlot { name, .. }, AuthorityAction::Run) => {
            format!("Use secret slot {name}")
        }
        (AuthorityPlace::SecretSlot { name, .. }, _) => format!("{verb} secret slot {name}"),
        (
            AuthorityPlace::BranchCatchUp {
                project_id,
                bookmark,
            },
            AuthorityAction::Write,
        ) => format!("Set how {bookmark} catches up in project {project_id}"),
        (
            AuthorityPlace::BranchCatchUp {
                project_id,
                bookmark,
            },
            _,
        ) => format!("{verb} how {bookmark} catches up in project {project_id}"),
    }
}

/// A job's address as a reader recognizes it (`cairn/42 / builder`), or the
/// address itself when it does not parse as one.
fn node_label(uri: &str) -> String {
    parse_uri(uri)
        .map(|resource| resource.label(&LabelContext::default()))
        .unwrap_or_else(|| uri.to_string())
}

/// Who holds a grant, in words: the thread by its name, a run by the job it
/// belongs to, an agent principal by its job. `GrantHolder::describe` stays
/// the exact form a refusal names.
fn holder_label(holder: &GrantHolder, names: &HashMap<String, String>) -> String {
    match holder {
        GrantHolder::Thread { thread_id, .. } => {
            format!("thread {}", names.get(thread_id).unwrap_or(thread_id))
        }
        GrantHolder::Run {
            node_uri: Some(node),
            ..
        } => node_label(node),
        GrantHolder::Run {
            run_id,
            node_uri: None,
        } => format!("run {run_id}"),
        GrantHolder::Actor(PrincipalRef::Agent { node, .. }) => node_label(node),
        GrantHolder::Actor(actor) => describe_principal(actor),
        GrantHolder::Operator => "the operator".to_string(),
    }
}

fn render_grant_row(grant: &AuthorityGrant, at: i64, names: &HashMap<String, String>) -> String {
    let id = render_uuid_id(&grant.id);
    let uri_id = grant_uri_id(&grant.id);
    let bound = bound_thread(grant, names)
        .map(|bound| format!(" {bound}"))
        .unwrap_or_default();
    format!(
        "- `{}`{bound} — {} ({}) · [{}](cairn://grants/{})",
        grant.scope.shorthand(),
        grant.status(at),
        lifetime_label(&grant.lifetime),
        id,
        uri_id
    )
}

fn render_decision(event: &AuthorizationEventRecord) -> String {
    let cited = match event.grant_id.as_deref() {
        Some(id) => format!(" · grant `{}`", render_uuid_id(id)),
        None => String::new(),
    };
    let slot_use = event
        .slot_use
        .as_ref()
        .map(|record| format!(" · {}", render_slot_use(record)))
        .unwrap_or_default();
    format!(
        "- `{}` — **{}** ({}) · {}{}{}",
        event.scope.shorthand(),
        event.outcome,
        event.reason,
        event.summary,
        slot_use,
        cited
    )
}

/// What a storage backend's slot use recorded beside its decision: an
/// operation opening, one window of its uses, or a single act.
fn render_slot_use(record: &cairn_common::authorization::SlotUseRecord) -> String {
    use cairn_common::authorization::{PresignRecipient, SlotUsePhase};
    let purpose = record.purpose.as_str();
    let operation = record
        .operation
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| record.operation_id.clone());
    let at = |ms: i64| {
        chrono::DateTime::from_timestamp_millis(ms)
            .map(|time| time.format("%Y-%m-%d %H:%M:%SZ").to_string())
            .unwrap_or_else(|| ms.to_string())
    };
    match (record.phase, &record.window) {
        (SlotUsePhase::Window, Some(window)) => {
            let ended = window
                .ended
                .map(|ended| format!(", ended: {}", ended.as_str()))
                .unwrap_or_default();
            format!(
                "{purpose} window #{}: {} uses, {} objects, {} bytes, {}–{}{ended}",
                window.seq,
                window.use_count,
                window.object_count,
                window.bytes,
                at(window.window_start_ms),
                at(window.window_end_ms),
            )
        }
        (SlotUsePhase::Open, _) => format!("{purpose} opened ({operation})"),
        _ => match &record.recipient {
            Some(PresignRecipient::Principal(principal)) => format!(
                "{purpose} to {}",
                serde_json::to_string(principal).unwrap_or_default()
            ),
            Some(PresignRecipient::Address(address)) => format!(
                "{purpose} to {}",
                serde_json::to_string(address).unwrap_or_default()
            ),
            None => format!("{purpose} ({operation})"),
        },
    }
}

/// One grant as the operator's Settings → Grants page lists it. Every field
/// is derived from the stored grant; the page decides nothing from it except
/// whether to offer Revoke, and the runner re-reads the grant before acting.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantSummary {
    /// The stored id, which `revoke_authority_grant` takes.
    pub id: String,
    /// The id as `cairn://grants` renders it.
    pub display_id: String,
    pub uri: String,
    /// The exact scope shorthand.
    pub scope: String,
    /// What the scope allows, in words.
    pub scope_label: String,
    pub status: &'static str,
    pub lifetime: String,
    /// The holder as a refusal names it, exactly.
    pub holder: String,
    /// The holder as a reader recognizes it: a thread by name, a run by job.
    pub holder_label: String,
    /// Each constraint narrowing the scope, as one line; empty when the grant
    /// covers the whole scope.
    pub constraints: Vec<String>,
    pub issued_by: String,
    pub approved_by: Option<String>,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    pub revoked_at: Option<i64>,
}

fn grant_summary(grant: &AuthorityGrant, at: i64, names: &HashMap<String, String>) -> GrantSummary {
    let holder = GrantHolder::of(grant);
    GrantSummary {
        id: grant.id.clone(),
        display_id: render_uuid_id(&grant.id),
        uri: format!("cairn://grants/{}", grant_uri_id(&grant.id)),
        scope: grant.scope.shorthand(),
        scope_label: scope_label(&grant.scope),
        status: grant.status(at),
        lifetime: lifetime_label(&grant.lifetime),
        holder: holder.describe(),
        holder_label: holder_label(&holder, names),
        constraints: constraint_lines(grant, names),
        issued_by: grant.provenance.issuer.clone(),
        approved_by: grant.provenance.approver.clone(),
        created_at: grant.created_at,
        expires_at: grant.expires_at,
        revoked_at: grant.revoked_at,
    }
}

/// One grant as the Settings page lists it, with its thread named.
pub async fn summarize_grant(db: &LocalDb, grant: &AuthorityGrant) -> GrantSummary {
    let names = thread_names(db, &[grant]).await;
    grant_summary(grant, now(), &names)
}

/// Every grant in the workspace, newest first, as the Settings page lists it.
pub async fn list_grant_summaries(db: &LocalDb) -> Result<Vec<GrantSummary>, String> {
    let at = now();
    let grants = authorization::list_grants(db, 200).await?;
    let names = thread_names(db, &grants.iter().collect::<Vec<_>>()).await;
    Ok(grants
        .iter()
        .map(|grant| grant_summary(grant, at, &names))
        .collect())
}

/// `cairn://grants` — every grant in the workspace.
pub async fn read_grants(db: &LocalDb) -> Result<String, String> {
    let at = now();
    let grants = authorization::list_grants(db, 200)
        .await
        .map_err(|error| format!("Could not read grants: {error}"))?;

    let mut out = String::from("# Authority grants\n\n");
    if grants.is_empty() {
        out.push_str(
            "No authority grants. Ordinary project work needs none — a grant appears here only \
             when an operator approves a named authority boundary, such as installing a \
             workspace MCP server or writing a capability-bearing workspace setting.\n",
        );
        return Ok(out);
    }

    let (active, spent): (Vec<_>, Vec<_>) = grants.iter().partition(|grant| !grant.is_spent(at));
    let names = thread_names(db, &grants.iter().collect::<Vec<_>>()).await;

    out.push_str(&format!("## Active ({})\n\n", active.len()));
    if active.is_empty() {
        out.push_str("None.\n");
    } else {
        for grant in &active {
            out.push_str(&render_grant_row(grant, at, &names));
            out.push('\n');
        }
    }

    if !spent.is_empty() {
        out.push_str(&format!("\n## Spent ({})\n\n", spent.len()));
        for grant in &spent {
            out.push_str(&render_grant_row(grant, at, &names));
            out.push('\n');
        }
    }
    Ok(out)
}

/// `cairn://grants?view=reach` — the standing grants of reach (tenet 1531)
/// the calling run's project holds, each with the label to cite.
pub async fn read_reach(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    run_id: Option<&str>,
) -> Result<String, String> {
    let run_id = run_id.ok_or(
        "view=reach lists what the calling run's project holds, so it is read from an agent's run",
    )?;
    let held = cairn_core::standing_grants::held_by_run(orch, run_id).await?;
    let mut out = String::from("# Standing grants your project holds\n\n");
    if held.is_empty() {
        out.push_str(
            "None. Ask for one with a `grant` request on cairn://requests when a reach will be needed again (a host login, or a signed-in tool such as `gh`).\n",
        );
        return Ok(out);
    }
    out.push_str("Cite one with `run({grants:[\"<label>\"], commands:[...]})`.\n\n");
    out.push_str("| Label | Machine | Holder | Opens |\n|---|---|---|---|\n");
    for label in held {
        out.push_str(&format!(
            "| `{}` | {} | {} | {} |\n",
            label.label,
            label.machine,
            label.holder,
            label.opens.join("; ")
        ));
    }
    out.push_str("\nEach cited run is logged: cairn://grants?view=uses&label=<label>.\n");
    Ok(out)
}

/// `cairn://grants?view=uses` — the runs made under the calling run's
/// project's grants, newest first: evidence of use, never approvals.
pub async fn read_uses(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    run_id: Option<&str>,
    label: Option<&str>,
) -> Result<String, String> {
    let run_id = run_id.ok_or("view=uses is read from an agent's run")?;
    let held = cairn_core::standing_grants::held_by_run(orch, run_id).await?;
    let Some(project_id) = held.first().map(|held| held.project_id.clone()) else {
        return Ok("# Grant uses\n\nYour project holds no standing grant.\n".into());
    };
    let uses =
        cairn_db::storage::authority::list_grant_uses(&orch.db.local, &project_id, label, 100, 0)
            .await
            .map_err(|error| error.to_string())?;
    let mut out = String::from("# Grant uses\n\nEvidence of use, never approvals. An empty account means Cairn did not observe the far side (an ssh host).\n\n| Started | Label | Surface | Node | Account | Command |\n|---|---|---|---|---|---|\n");
    for row in uses {
        let started = chrono::DateTime::from_timestamp(row.started_at, 0)
            .map(|at| at.to_rfc3339())
            .unwrap_or_default();
        let command = row.command.replace('|', "\\|").replace('\n', " ");
        out.push_str(&format!(
            "| {started} | `{}` | {} | {} | {} | `{}` |\n",
            row.label,
            row.surface,
            row.node_uri.as_deref().unwrap_or(""),
            row.observed_account.as_deref().unwrap_or(""),
            command.chars().take(160).collect::<String>()
        ));
    }
    Ok(out)
}

/// `cairn://grants?view=decisions` — the authorization journal.
pub async fn read_decisions(db: &LocalDb) -> Result<String, String> {
    let decisions = authorization::recent_decisions(db, 100)
        .await
        .map_err(|error| format!("Could not read decisions: {error}"))?;
    let mut out = String::from("# Authorization decisions\n\n");
    if decisions.is_empty() {
        out.push_str(
            "No decisions recorded. Only approval-required outcomes are journaled; ordinary \
             direct work is deliberately absent so the boundary crossings stay visible.\n",
        );
        return Ok(out);
    }
    for decision in &decisions {
        out.push_str(&render_decision(decision));
        out.push('\n');
    }
    Ok(out)
}

/// How long a lease has left, which is what an operator wants from an expiry
/// here: an absolute timestamp answers "when" but not "is this about to stop
/// working".
fn time_remaining(expires_at: i64, at: i64) -> String {
    let remaining = expires_at - at;
    if remaining <= 0 {
        return "elapsed".to_string();
    }
    if remaining < 60 {
        return format!("in {remaining}s");
    }
    if remaining < 3600 {
        return format!("in {}m", remaining / 60);
    }
    format!("in {}h{}m", remaining / 3600, (remaining % 3600) / 60)
}

/// `cairn://grants?view=leases` — the live credential leases.
///
/// Deliberately alongside the grants rather than on a URI of its own: a grant
/// says an authority was approved, and a lease says a credential exercising one
/// is currently out. Reading them in one place is how an operator answers "what
/// can act right now, and with what".
///
/// Process-local by construction, so this reports what *this* runner holds. It
/// is not persisted and a restart correctly shows an empty book.
pub fn read_leases() -> String {
    let at = now();
    let leases = cairn_core::security::leases().inventory();
    let mut out = String::from("# Credential leases\n\n");
    if leases.is_empty() {
        out.push_str(
            "No live credential leases. A lease appears here when the broker hands a credential \
             to something that has to present it onward — a provider token bound to one host, a \
             backend key bound to an agent process. Credentials the broker uses without handing \
             out, like the GitHub App signing key, never appear.\n",
        );
        return out;
    }
    out.push_str(
        "Each lease names the authority it exercises, the one destination it may be presented \
         to, and when it stops working. Material is never carried here.\n\n",
    );
    out.push_str("| Lease | Authority | Audience | Expiry | Status |\n");
    out.push_str("| --- | --- | --- | --- | --- |\n");
    for lease in &leases {
        out.push_str(&format!(
            "| `{}` | `{}` | `{}` | {} | {} |\n",
            lease.id,
            lease.scope,
            lease.audience.label(),
            time_remaining(lease.expires_at, at),
            lease.status,
        ));
    }
    out
}

/// `cairn://grants?view=incidents` — disclosures and what was done about them.
///
/// Beside the grants and the leases because the three answer one question in
/// sequence: what authority was approved, what is currently out exercising it,
/// and what of that has leaked. An operator reading this is usually asking
/// "what do I still have to do myself", so the rotation column is the point of
/// the table and an unrotated incident stays visible however much was contained.
pub async fn read_incidents(db: &LocalDb) -> Result<String, String> {
    use cairn_core::security::remediation::store;

    let incidents = store::list_incidents(db, 100)
        .await
        .map_err(|error| format!("Could not read incidents: {error}"))?;

    let mut out = String::from("# Disclosure incidents\n\n");
    if incidents.is_empty() {
        out.push_str(
            "No recorded disclosures. An incident appears here when a credential is known to \
             have reached a durable record \u{2014} caught by a crossing, or declared by an \
             operator. Recording one revokes the authority it carries, inventories every store \
             that holds it, and withholds those records the read path can gate.\n",
        );
        return Ok(out);
    }

    out.push_str(
        "Each incident names the credential by its registry id, never its value. Containment \
         is local: revoking stops this runner handing the credential out again, and rotation \
         at the provider is what actually ends the disclosure.\n\n\
         Read the disposition column closely. `quarantined` means a read gate now withholds \
         the record; `reported` means it was found in a store with no read gate and is \
         **still being served** until you deal with it by hand. An incident holding any \
         reported record stays at `action required` rather than `contained`.\n\n",
    );
    out.push_str("| Incident | Credential | Found | Status | Revoked | Rotation |\n");
    out.push_str("| --- | --- | --- | --- | --- | --- |\n");
    for incident in &incidents {
        out.push_str(&format!(
            "| `{}` | `{}` | {} | {} | {} lease(s), {} grant(s) | {} |\n",
            render_uuid_id(&incident.id),
            incident.secret_id,
            incident.discovered_via.as_str(),
            if incident.status == cairn_core::security::remediation::IncidentStatus::ActionRequired
            {
                "**action required**".to_string()
            } else {
                incident.status.as_str().to_string()
            },
            incident.leases_revoked,
            incident.grants_revoked,
            if incident.rotation_required {
                "**required**"
            } else {
                "confirmed"
            },
        ));
    }

    for incident in &incidents {
        out.push_str(&format!(
            "\n## Incident `{}`\n\n",
            render_uuid_id(&incident.id)
        ));
        if let Some(crossing) = &incident.crossing {
            out.push_str(&format!("- Caught at the {crossing} crossing\n"));
        }
        if let Some(note) = &incident.note {
            out.push_str(&format!("- Operator note: {note}\n"));
        }

        match store::affected_for(db, &incident.id).await {
            Ok(records) if !records.is_empty() => {
                out.push_str("\n### Affected records\n\n");
                out.push_str("| Store | Record | Occurrences | Disposition |\n");
                out.push_str("| --- | --- | --- | --- |\n");
                let mut still_served: Vec<String> = Vec::new();
                for (sink, locator, occurrences, disposition) in records {
                    let flag = if disposition == "reported" {
                        still_served.push(format!("`{sink}` `{locator}`"));
                        " — **still served**"
                    } else {
                        ""
                    };
                    out.push_str(&format!(
                        "| `{sink}` | `{locator}` | {occurrences} | {disposition}{flag} |\n"
                    ));
                }
                out.push_str(
                    "\nOccurrence counts say how much, never what: an incident report that \
                     quoted the credential would be one more record carrying it.\n",
                );
                if !still_served.is_empty() {
                    out.push_str(&format!(
                        "\n**{} record(s) are still being served.** Cairn found them but has no \
                         read gate on their store, so nothing is withholding them. Edit or \
                         delete each one, and rotate the credential — rotation is what makes \
                         the residue harmless: {}\n",
                        still_served.len(),
                        still_served.join(", ")
                    ));
                }
            }
            Ok(_) => out.push_str("\nNo durable record on this host carried the credential.\n"),
            Err(error) => out.push_str(&format!("\nCould not read affected records: {error}\n")),
        }

        match store::actions_for(db, &incident.id).await {
            Ok(actions) if !actions.is_empty() => {
                out.push_str("\n### Response\n\n");
                for action in actions {
                    out.push_str(&format!(
                        "{}. **{}** ({}) \u{2014} {}\n",
                        action.seq,
                        action.action,
                        action.actor,
                        action.detail.as_deref().unwrap_or(""),
                    ));
                }
            }
            Ok(_) => {}
            Err(error) => {
                out.push_str(&format!("\nCould not read the response journal: {error}\n"))
            }
        }
    }

    Ok(out)
}

/// `cairn://grants/{id}` — one grant and everything it authorized.
pub async fn read_grant(db: &LocalDb, id: &str) -> Result<String, String> {
    let at = now();
    let stored_id = stored_grant_id(id);
    let grant = authorization::get_grant(db, &stored_id)
        .await
        .map_err(|error| format!("Could not read grant `{id}`: {error}"))?
        .ok_or_else(|| format!("No grant with id `{id}`."))?;

    let display_id = render_uuid_id(&grant.id);
    let mut out = format!("# Authority grant `{display_id}`\n\n");
    out.push_str(&format!("- Scope: `{}`\n", grant.scope.shorthand()));
    out.push_str(&format!("- Status: {}\n", grant.status(at)));
    out.push_str(&format!(
        "- Lifetime: {}\n",
        lifetime_label(&grant.lifetime)
    ));
    let names = thread_names(db, &[&grant]).await;
    out.push_str(&format!(
        "- Constraints: {}\n",
        constraint_labels(&grant, &names)
    ));
    out.push_str(&format!(
        "- Audience: workspace {}\n",
        grant.audience.workspace_id
    ));
    if let Some(node) = grant.principal.node_uri.as_deref() {
        out.push_str(&format!("- Principal: {node}\n"));
    }
    if let Some(agent) = grant.principal.agent_id.as_deref() {
        out.push_str(&format!("- Agent: {agent}\n"));
    }
    let holder = GrantHolder::of(&grant);
    out.push_str(&format!("- Held by: {}\n", holder.describe()));
    out.push_str(&match holder {
        GrantHolder::Operator => {
            format!("- Revocable by: the operator only, at {OPERATOR_REVOKE_SURFACE}\n")
        }
        _ => format!(
            "- Revocable by: its holder here (`revoke:true`), or the operator at \
             {OPERATOR_REVOKE_SURFACE}\n"
        ),
    });
    out.push_str(&format!("- Issued by: {}\n", grant.provenance.issuer));
    // The approver is the authenticated operator the mint recorded, and it is
    // rendered only when there is one. A grant with an issuer but no approver is
    // shown as exactly that rather than being attributed to whoever seems
    // likely: an audit trail that guesses is worse than one that admits a gap.
    match grant.provenance.approver.as_deref() {
        Some(approver) => out.push_str(&format!("- Approved by: {approver}\n")),
        None => out.push_str("- Approved by: not recorded\n"),
    }
    // An expiry is the case that makes a bare epoch worst: it is the one
    // timestamp a reader is deciding something against, and it reads forward.
    if let Some(expiry) = grant.expires_at {
        out.push_str(&format!(
            "- Expires: {}\n",
            cairn_core::internal::clock::age(expiry)
        ));
    }
    if let Some(revoked) = grant.revoked_at {
        out.push_str(&format!(
            "- Revoked: {}\n",
            cairn_core::internal::clock::age(revoked)
        ));
    }

    match authorization::events_citing(db, &stored_id).await {
        Ok(events) if !events.is_empty() => {
            out.push_str(&format!(
                "\n## Decisions citing this grant ({})\n\n",
                events.len()
            ));
            for event in &events {
                out.push_str(&render_decision(event));
                out.push('\n');
            }
        }
        Ok(_) => out.push_str("\nNo decision has cited this grant yet.\n"),
        Err(error) => out.push_str(&format!("\nCould not read decisions: {error}\n")),
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use cairn_common::authorization::{
        AuthorityAction, AuthorityAudience, AuthorityConstraint, AuthorityConstraintSet,
        AuthorityGrant, AuthorityLifetime, AuthorityPlace, AuthorityPrincipal, AuthorityProvenance,
        AuthorityScope, ToolKind,
    };
    use cairn_common::identity::PrincipalRef;

    use super::{grant_summary, grant_uri_id, render_uuid_id, stored_grant_id};

    const UUID: &str = "123e4567-e89b-12d3-a456-426614174000";

    fn grant(
        place: AuthorityPlace,
        action: AuthorityAction,
        lifetime: AuthorityLifetime,
        principal: AuthorityPrincipal,
    ) -> AuthorityGrant {
        AuthorityGrant {
            id: UUID.into(),
            scope: AuthorityScope::new(place, action),
            principal,
            audience: AuthorityAudience::workspace("default"),
            lifetime,
            constraints: AuthorityConstraintSet::default(),
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".into(),
                ..Default::default()
            },
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        }
    }

    fn mcp(name: &str) -> AuthorityPlace {
        AuthorityPlace::Tool {
            workspace_id: "default".into(),
            kind: ToolKind::McpServer,
            canonical_name: name.into(),
        }
    }

    fn run_principal() -> AuthorityPrincipal {
        AuthorityPrincipal {
            node_uri: Some("cairn://p/demo/42/1/builder".into()),
            run_id: Some("run-a".into()),
            ..Default::default()
        }
    }

    #[test]
    fn a_thread_bound_grant_is_held_by_the_thread_it_names() {
        let mut queue = grant(
            AuthorityPlace::ExecutionQueue {
                workspace_id: "default".into(),
            },
            AuthorityAction::Run,
            AuthorityLifetime::Standing,
            run_principal(),
        );
        queue.constraints = AuthorityConstraintSet::new(vec![AuthorityConstraint::ActingThread {
            thread_id: "thr-1".into(),
        }]);
        let names = HashMap::from([("thr-1".to_string(), "judgment".to_string())]);

        let summary = grant_summary(&queue, 2, &names);
        assert_eq!(summary.holder, "thread thr-1");
        assert_eq!(summary.holder_label, "thread judgment");
        assert_eq!(summary.constraints, vec!["for thread judgment".to_string()]);
        assert_eq!(summary.scope_label, "Start held work past the queue's caps");

        // A thread this database does not hold is named by its id.
        let unnamed = grant_summary(&queue, 2, &HashMap::new());
        assert_eq!(unnamed.holder_label, "thread thr-1");
        assert_eq!(unnamed.constraints, vec!["for thread thr-1".to_string()]);
    }

    #[test]
    fn a_run_grant_is_held_by_its_job_and_a_standing_one_by_the_operator() {
        let once = grant(
            mcp("linear"),
            AuthorityAction::Write,
            AuthorityLifetime::Once {
                request_id: "req-1".into(),
            },
            run_principal(),
        );
        let summary = grant_summary(&once, 2, &HashMap::new());
        assert_eq!(summary.holder, "cairn://p/demo/42/1/builder (run run-a)");
        assert_eq!(summary.holder_label, "demo/42 / builder");
        assert_eq!(summary.scope, "workspace/default/tool/mcp/linear:write");
        assert_eq!(
            summary.scope_label,
            "Install or change the linear MCP server"
        );
        assert!(summary.constraints.is_empty());

        let standing = grant(
            AuthorityPlace::WorkspaceSettings {
                workspace_id: "default".into(),
                section: "backends".into(),
            },
            AuthorityAction::Write,
            AuthorityLifetime::Standing,
            AuthorityPrincipal::default(),
        );
        let summary = grant_summary(&standing, 2, &HashMap::new());
        assert_eq!(summary.holder_label, "the operator");
        assert_eq!(summary.scope_label, "Change the backends settings");
    }

    #[test]
    fn an_actor_grant_names_its_principal() {
        let agent = grant(
            mcp("linear"),
            AuthorityAction::Run,
            AuthorityLifetime::Standing,
            AuthorityPrincipal {
                actor: Some(PrincipalRef::Agent {
                    node: "cairn://p/demo/7/1/planner".into(),
                    run_id: None,
                }),
                ..Default::default()
            },
        );
        let summary = grant_summary(&agent, 2, &HashMap::new());
        assert_eq!(summary.holder_label, "demo/7 / planner");
        assert_eq!(summary.scope_label, "Use the linear MCP server");

        let machine = grant(
            AuthorityPlace::ExternalAccount {
                provider: "openrouter".into(),
                account_id: "acc_or".into(),
            },
            AuthorityAction::Run,
            AuthorityLifetime::Standing,
            AuthorityPrincipal {
                actor: Some(PrincipalRef::Machine {
                    device_id: "dev-1".into(),
                }),
                ..Default::default()
            },
        );
        let summary = grant_summary(&machine, 2, &HashMap::new());
        assert_eq!(summary.holder_label, "machine dev-1");
        assert_eq!(summary.scope_label, "Act as openrouter account acc_or");
    }

    #[test]
    fn grant_member_segment_is_uri_safe_and_resolves_to_storage_id() {
        let segment = grant_uri_id(UUID);
        assert!(!segment.contains(char::is_whitespace));
        assert_eq!(stored_grant_id(&segment), UUID);
    }

    #[test]
    fn grant_lookup_accepts_recovered_words_and_legacy_uuid() {
        let rendered = render_uuid_id(UUID);
        assert_eq!(
            stored_grant_id(&rendered.to_uppercase().replace(' ', "-")),
            UUID
        );
        assert_eq!(stored_grant_id(UUID), UUID);
    }

    #[test]
    fn historical_non_uuid_ids_remain_addressable() {
        assert_eq!(render_uuid_id("legacy-grant"), "legacy-grant");
        assert_eq!(stored_grant_id("legacy-grant"), "legacy-grant");
    }
}
