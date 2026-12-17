//! Authority over thread-owned buckets: what a thread holds at a bucket
//! place, and how it hands some of that to its own child issues.
//!
//! The owning thread holds read and write on its buckets with no grant
//! (`policy::classify`). Any other run holds what a live grant gives it. A
//! thread may delegate to an issue whose nearest thread ancestor is itself, up
//! to its own access at the place and never more, with no operator card: the
//! parent edge, the granting thread and the cap are all read here from
//! storage, and what the caller asks for is only checked against them. Wider
//! access is the recipient's to ask the operator for.
//!
//! A delegated grant holds `GrantHolder::Issue { under_thread }`, so it stops
//! covering at match time when the issue resolves, moves away from the
//! thread, or the thread closes. The hooks here and in the issue and thread
//! transactions make that ending visible: lapsed, with a reason, and
//! journaled.

use cairn_common::authorization::{
    AuthorityAudience, AuthorityConstraint, AuthorityConstraintSet, AuthorityContext,
    AuthorityGrant, AuthorityLifetime, AuthorityPrincipal, AuthorityProvenance, AuthorityRequest,
};
use cairn_common::bucket_place::{BucketAccessSet, BucketAct, BucketMode, BucketPlace};
use cairn_common::standing_grant::{issue_holder_key, GrantHolder, HolderFacts};
use cairn_db::storage::authority::{
    self as store, GrantEndReason, GrantEnding, GrantSelector, NewAuthorizationEvent,
};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

use super::holder::{holder_facts_conn, issue_facts_conn, thread_is_active_conn};
use super::WORKSPACE_ID;
use cairn_core_base::run_context::AuthenticatedAgent;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

/// What minted a delegated grant.
pub const DELEGATION_ISSUER: &str = "thread_delegation";

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub async fn honored(
    grants_db: &LocalDb,
    grant: &AuthorityGrant,
    request: &AuthorityRequest,
    context: &AuthorityContext,
    at: i64,
) -> Result<bool, String> {
    if !(matches!(grant.lifetime, AuthorityLifetime::Standing)
        && grant.principal.actor.is_none()
        && grant.matches(request, context, at))
    {
        return Ok(false);
    }
    store::sources_live(grants_db, grant, at)
        .await
        .map_err(|error| format!("could not read authority grants: {error}"))
}

fn holder_context(facts: &HolderFacts) -> AuthorityContext {
    AuthorityContext {
        audience: Some(AuthorityAudience::workspace(WORKSPACE_ID)),
        run_id: Some(facts.run_id.clone()),
        ..Default::default()
    }
}

pub async fn reads_inside(
    grants_db: &LocalDb,
    facts: &HolderFacts,
    root: &BucketPlace,
) -> Result<bool, String> {
    let mut keys = vec![
        GrantHolder::Project {
            project_id: facts.project_id.clone(),
        }
        .key(),
        GrantHolder::Run {
            project_id: facts.project_id.clone(),
            run_id: facts.run_id.clone(),
        }
        .key(),
    ];
    if let Some(thread_id) = &facts.thread_id {
        keys.push(
            GrantHolder::Thread {
                project_id: facts.project_id.clone(),
                thread_id: thread_id.clone(),
            }
            .key(),
        );
    }
    if let Some(issue) = &facts.issue {
        keys.push(issue_holder_key(&facts.project_id, &issue.issue_id));
    }
    let context = holder_context(facts);
    let at = now();
    for key in keys {
        let rows = store::live_grants(grants_db, GrantSelector::HolderKey(key))
            .await
            .map_err(|error| format!("could not read authority grants: {error}"))?;
        for row in rows {
            let Some(place) = row.grant.scope.bucket_place() else {
                continue;
            };
            if !root.contains(&place) {
                continue;
            }
            let request =
                AuthorityRequest::bucket(&place, BucketAct::Read, facts.clone(), String::new())?;
            if honored(grants_db, &row.grant, &request, &context, at).await? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attachment {
    pub address: String,
    pub mode: String,
    pub meaning: String,
    pub granted_by: String,
}

pub async fn attached_buckets(
    run_db: &LocalDb,
    grants_db: &LocalDb,
    project_id: &str,
    issue_id: &str,
) -> Result<Vec<Attachment>, String> {
    let rows = store::live_grants(
        grants_db,
        GrantSelector::HolderKey(issue_holder_key(project_id, issue_id)),
    )
    .await
    .map_err(|error| error.to_string())?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let issue = {
        let issue_id = issue_id.to_string();
        run_db
            .read(move |conn| {
                let issue_id = issue_id.clone();
                Box::pin(async move { issue_facts_conn(conn, &issue_id).await })
            })
            .await
            .map_err(|error| error.to_string())?
    };
    let facts = HolderFacts {
        project_id: project_id.to_string(),
        run_id: String::new(),
        thread_id: None,
        issue: Some(issue),
    };
    let context = holder_context(&facts);
    let at = now();
    let mut places: Vec<(BucketPlace, BucketAccessSet, String)> = Vec::new();
    for row in rows {
        let Some(place) = row.grant.scope.bucket_place() else {
            continue;
        };
        let narrowed_to_create = row.grant.constraints.constraints.iter().any(|constraint| {
            matches!(
                constraint,
                AuthorityConstraint::MutationModes { modes }
                    if modes == &[cairn_common::authorization::AuthorityMutation::Create]
            )
        });
        let acts: &[BucketAct] = match row.grant.scope.action {
            cairn_common::authorization::AuthorityAction::Read => &[BucketAct::Read],
            _ if narrowed_to_create => &[BucketAct::Create],
            _ => &[BucketAct::Create, BucketAct::Update, BucketAct::Delete],
        };
        let probe = AuthorityRequest::bucket(&place, acts[0], facts.clone(), String::new())?;
        if !honored(grants_db, &row.grant, &probe, &context, at).await? {
            continue;
        }
        let granted_by = match &row.issuer_thread_id {
            Some(thread_id) => thread_address(run_db, thread_id).await,
            None => "operator".to_string(),
        };
        let key = place.to_canonical_uri();
        let entry = match places
            .iter_mut()
            .position(|(held, _, _)| held.to_canonical_uri() == key)
        {
            Some(index) => &mut places[index],
            None => {
                places.push((place, BucketAccessSet::default(), granted_by));
                places.last_mut().expect("just pushed")
            }
        };
        for act in acts {
            entry.1.allow(*act);
        }
    }
    let mut attachments = Vec::new();
    for (place, acts, granted_by) in places {
        let (mode, meaning) = if acts.covers(BucketMode::ReadWrite) {
            ("rw".to_string(), "read and write".to_string())
        } else if acts == BucketAccessSet::from_acts(&[BucketAct::Read]) {
            ("ro".to_string(), "read only".to_string())
        } else if acts == BucketAccessSet::from_acts(&[BucketAct::Create]) {
            (
                "append".to_string(),
                "new paths only; overwriting a path is refused".to_string(),
            )
        } else {
            (acts.describe(), acts.describe())
        };
        attachments.push(Attachment {
            address: place_address(run_db, grants_db, &place).await,
            mode,
            meaning,
            granted_by,
        });
    }
    Ok(attachments)
}

pub fn render_attached_buckets(attachments: &[Attachment]) -> Option<String> {
    if attachments.is_empty() {
        return None;
    }
    let mut out = String::from("## Attached buckets\n");
    for attachment in attachments {
        out.push_str(&format!(
            "- `{}`: {} ({}), from {}\n",
            attachment.address, attachment.mode, attachment.meaning, attachment.granted_by
        ));
    }
    out.push_str(
        "Read and write them with `read`/`write` on these URIs, or `cairn bucket ls|get|put` in a shell; bytes are fetched on demand, never copied into $TMPDIR.",
    );
    Some(out)
}

async fn thread_address(db: &LocalDb, thread_id: &str) -> String {
    let id = thread_id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move { cairn_db::lineage::home_for_thread_conn(conn, &id).await })
    })
    .await
    .ok()
    .flatten()
    .map(|(project, home)| cairn_uri::build_thread_uri(&project, &home))
    .unwrap_or_else(|| format!("thread {thread_id}"))
}

async fn place_address(run_db: &LocalDb, grants_db: &LocalDb, place: &BucketPlace) -> String {
    let bucket_id = place.bucket_id.clone();
    let name = grants_db
        .read(move |conn| {
            let bucket_id = bucket_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT name FROM buckets WHERE id = ?1",
                        params![bucket_id.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => row.opt_text(0),
                    None => Ok(None),
                }
            })
        })
        .await
        .ok()
        .flatten();
    let thread_id = place.thread_id.clone();
    let home = run_db
        .read(move |conn| {
            let thread_id = thread_id.clone();
            Box::pin(async move { cairn_db::lineage::home_for_thread_conn(conn, &thread_id).await })
        })
        .await
        .ok()
        .flatten();
    match (name, home) {
        (Some(name), Some((project, home))) => {
            cairn_uri::build_thread_bucket_uri(&project, &home, &name, &place.path)
        }
        _ => format!(
            "a bucket that no longer has an address (bucket {})",
            place.bucket_id
        ),
    }
}

/// What `facts` may do at `place`: everything for the owning thread, and
/// otherwise each act a live standing grant covers. Also the ids of the
/// grants that formed it, so a delegation from it ends when they do.
pub async fn effective_access(
    grants_db: &LocalDb,
    facts: &HolderFacts,
    place: &BucketPlace,
) -> Result<(BucketAccessSet, Vec<String>), String> {
    let context = holder_context(facts);
    let at = now();
    let mut access = BucketAccessSet::default();
    let mut sources = Vec::new();
    for act in BucketAct::ALL {
        let request = AuthorityRequest::bucket(place, act, facts.clone(), String::new())?;
        if request.owned_by_holder() {
            access.allow(act);
            continue;
        }
        let candidates = store::candidate_grants_for_keys(
            grants_db,
            WORKSPACE_ID,
            &request.scope.candidate_keys(),
        )
        .await
        .map_err(|error| format!("could not read authority grants: {error}"))?;
        for grant in candidates {
            if !honored(grants_db, &grant, &request, &context, at).await? {
                continue;
            }
            access.allow(act);
            if !sources.contains(&grant.id) {
                sources.push(grant.id);
            }
            break;
        }
    }
    Ok((access, sources))
}

async fn facts_for(run_db: &LocalDb, run_id: &str) -> Result<HolderFacts, String> {
    let run_id = run_id.to_string();
    run_db
        .read(move |conn| {
            let run_id = run_id.clone();
            Box::pin(async move { holder_facts_conn(conn, &run_id).await })
        })
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "Refused: the calling run belongs to no project.".to_string())
}

const NO_THREAD: &str =
    "Refused: delegating a bucket is a thread's act, and this run acts for no thread. \
     An issue's runs use a grant they hold but cannot hand it on.";
const OTHER_PROJECT: &str = "Refused: a bucket is delegated only within its own project; cross-project access waits on cairn/9186.";
const CLOSED_THREAD: &str = "Refused: a closed thread delegates nothing; reopen it first.";
const NOT_A_CHILD: &str = "Refused: a thread delegates only to its own child issues (an issue whose nearest thread ancestor is this thread). \
     Access for any other holder is the operator's to grant.";

async fn granting_thread(
    run_db: &LocalDb,
    granter: &AuthenticatedAgent,
) -> Result<(HolderFacts, String), String> {
    let facts = facts_for(run_db, &granter.run_id).await?;
    let thread_id = facts.thread_id.clone().ok_or(NO_THREAD)?;
    let active = {
        let thread_id = thread_id.clone();
        run_db
            .read(move |conn| {
                let thread_id = thread_id.clone();
                Box::pin(async move { thread_is_active_conn(conn, &thread_id).await })
            })
            .await
            .map_err(|error| error.to_string())?
    };
    if !active {
        return Err(CLOSED_THREAD.into());
    }
    Ok((facts, thread_id))
}

async fn within_cap(
    grants_db: &LocalDb,
    facts: &HolderFacts,
    place: &BucketPlace,
    mode: BucketMode,
) -> Result<Vec<String>, String> {
    if facts.project_id != place.project_id {
        return Err(OTHER_PROJECT.into());
    }
    let (held, sources) = effective_access(grants_db, facts, place).await?;
    if !held.covers(mode) {
        return Err(format!(
            "Refused: this thread holds {} at this place, so it can hand on no more than that, and {} is wider. \
             Wider access is the issue's to request from the operator.",
            held.describe(),
            mode.as_str()
        ));
    }
    Ok(sources)
}

pub struct PreparedDelegation {
    pub delegation: store::Delegation,
    pub grants: Vec<AuthorityGrant>,
}

pub async fn prepare_attachment(
    run_db: &LocalDb,
    grants_db: &LocalDb,
    granter: &AuthenticatedAgent,
    recipient_thread: Option<&str>,
    place: &BucketPlace,
    issue_id: &str,
    mode: BucketMode,
) -> Result<PreparedDelegation, String> {
    let (facts, thread_id) = granting_thread(run_db, granter).await?;
    if recipient_thread != Some(thread_id.as_str()) {
        return Err(NOT_A_CHILD.into());
    }
    let sources = within_cap(grants_db, &facts, place, mode).await?;
    build_delegation(granter, &thread_id, place, issue_id, mode, sources)
}

fn build_delegation(
    granter: &AuthenticatedAgent,
    thread_id: &str,
    place: &BucketPlace,
    issue_id: &str,
    mode: BucketMode,
    sources: Vec<String>,
) -> Result<PreparedDelegation, String> {
    let at = now();
    let (principal, appearance) = granter.appearance(at)?;
    let holder = GrantHolder::Issue {
        project_id: place.project_id.clone(),
        issue_id: issue_id.to_string(),
        under_thread: Some(thread_id.to_string()),
    };
    let audience = AuthorityAudience::workspace(WORKSPACE_ID);
    let grants: Vec<AuthorityGrant> = mode
        .grants()
        .into_iter()
        .map(|(action, modes)| {
            let mut constraints = vec![AuthorityConstraint::Holder {
                holder: holder.clone(),
            }];
            if let Some(modes) = modes {
                constraints.push(AuthorityConstraint::MutationModes { modes });
            }
            AuthorityGrant {
                id: uuid::Uuid::new_v4().to_string(),
                scope: place.scope(action),
                principal: AuthorityPrincipal::default(),
                audience: audience.clone(),
                lifetime: AuthorityLifetime::Standing,
                constraints: AuthorityConstraintSet::new(constraints),
                provenance: AuthorityProvenance {
                    issuer: DELEGATION_ISSUER.to_string(),
                    decision_actor: Some(principal.clone()),
                    appearance_snapshot: Some(appearance.clone()),
                    node_uri: Some(granter.home.clone()),
                    delegated_from: sources.clone(),
                    ..Default::default()
                },
                created_at: at,
                expires_at: None,
                consumed_at: None,
                revoked_at: None,
                lapsed_at: None,
            }
        })
        .collect();
    let events = grants
        .iter()
        .map(|grant| NewAuthorizationEvent {
            scope: grant.scope.clone(),
            mutation: None,
            summary: format!("delegate {} to issue {issue_id}", mode.as_str()),
            outcome: "grant_delegated".to_string(),
            reason: DELEGATION_ISSUER.to_string(),
            principal: AuthorityPrincipal {
                node_uri: Some(granter.home.clone()),
                run_id: Some(granter.run_id.clone()),
                actor: Some(principal.clone()),
                ..Default::default()
            },
            audience: audience.clone(),
            run_id: Some(granter.run_id.clone()),
            request_uri: None,
            grant_id: Some(grant.id.clone()),
            decision_actor: Some(principal.clone()),
            appearance_snapshot: Some(appearance.clone()),
            request_acceptance: None,
            slot_use: None,
            decided_at: at,
        })
        .collect();
    Ok(PreparedDelegation {
        delegation: store::Delegation {
            holder_key: issue_holder_key(&place.project_id, issue_id),
            issuer_thread_id: thread_id.to_string(),
            place: place.place(),
            sources,
            grants: grants.clone(),
            events,
            replaced_by: GrantEnding {
                reason: GrantEndReason::Revoked,
                by: Some((principal, appearance)),
            },
        },
        grants,
    })
}

pub async fn delegate(
    run_db: &LocalDb,
    grants_db: &LocalDb,
    granter: &AuthenticatedAgent,
    place: &BucketPlace,
    issue_id: &str,
    mode: BucketMode,
) -> Result<Vec<AuthorityGrant>, String> {
    let (facts, thread_id) = granting_thread(run_db, granter).await?;
    if facts.project_id != place.project_id {
        return Err(OTHER_PROJECT.into());
    }
    let (issue_project, issue) = {
        let issue_id = issue_id.to_string();
        run_db
            .read(move |conn| {
                let issue_id = issue_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT project_id FROM issues WHERE id = ?1",
                            params![issue_id.as_str()],
                        )
                        .await?;
                    let project = match rows.next().await? {
                        Some(row) => row.opt_text(0)?,
                        None => None,
                    };
                    drop(rows);
                    let issue = match project {
                        Some(_) => Some(issue_facts_conn(conn, &issue_id).await?),
                        None => None,
                    };
                    Ok((project, issue))
                })
            })
            .await
            .map_err(|error| error.to_string())?
    };
    let issue = issue.ok_or("Refused: no such issue.")?;
    if issue_project.as_deref() != Some(place.project_id.as_str()) {
        return Err(
            "Refused: the issue is in another project; cross-project access waits on cairn/9186."
                .into(),
        );
    }
    if issue.resolved {
        return Err("Refused: the issue is resolved, so nothing can be granted to it.".into());
    }
    if issue.parent_thread.as_ref().map(|parent| &parent.thread_id) != Some(&thread_id) {
        return Err(NOT_A_CHILD.into());
    }
    let sources = within_cap(grants_db, &facts, place, mode).await?;
    let prepared = build_delegation(granter, &thread_id, place, issue_id, mode, sources)?;
    store::delegate_grants(grants_db, prepared.delegation, now())
        .await
        .map_err(|error| {
            format!(
                "Refused: the delegation could not be recorded, so nothing was granted: {error}"
            )
        })?;
    Ok(prepared.grants)
}

pub async fn detach(
    run_db: &LocalDb,
    grants_db: &LocalDb,
    granter: &AuthenticatedAgent,
    place: &BucketPlace,
    issue_id: &str,
) -> Result<Vec<String>, String> {
    let (_, thread_id) = granting_thread(run_db, granter).await?;
    let key = place.to_canonical_uri();
    let ids: Vec<String> = store::live_grants(
        grants_db,
        GrantSelector::HolderKey(issue_holder_key(&place.project_id, issue_id)),
    )
    .await
    .map_err(|error| error.to_string())?
    .into_iter()
    .filter(|row| {
        row.issuer_thread_id.as_deref() == Some(thread_id.as_str())
            && row
                .grant
                .scope
                .bucket_place()
                .is_some_and(|held| held.to_canonical_uri() == key)
    })
    .map(|row| row.grant.id)
    .collect();
    if ids.is_empty() {
        return Ok(ids);
    }
    let at = now();
    let by = granter.appearance(at)?;
    store::end_grants(
        grants_db,
        GrantSelector::Ids(ids),
        GrantEnding {
            reason: GrantEndReason::Revoked,
            by: Some(by),
        },
        at,
    )
    .await
    .map_err(|error| error.to_string())
}

/// Revoke a grant this thread delegated, attributed to `revoker`. Only a run
/// of the delegating thread may; the grant's own holder cannot.
pub async fn revoke_delegated(
    run_db: &LocalDb,
    grants_db: &LocalDb,
    revoker: &AuthenticatedAgent,
    grant_id: &str,
) -> Result<Vec<String>, String> {
    let facts = facts_for(run_db, &revoker.run_id).await?;
    let record = store::grant_end_record(grants_db, grant_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("Refused: no such grant.")?;
    match (&record.issuer_thread_id, &facts.thread_id) {
        (Some(issuer), Some(thread)) if issuer == thread => {}
        _ => {
            return Err(
                "Refused: only the thread that delegated a grant may revoke it this way.".into(),
            )
        }
    }
    let at = now();
    let by = revoker.appearance(at)?;
    store::end_grants(
        grants_db,
        GrantSelector::Ids(vec![grant_id.to_string()]),
        GrantEnding {
            reason: GrantEndReason::Revoked,
            by: Some(by),
        },
        at,
    )
    .await
    .map_err(|error| error.to_string())
}

/// After `issue_id`'s parent edge changed, in the same transaction: lapse
/// every grant a thread delegated to it or to an issue beneath it that the
/// thread no longer parents (`reparented`).
pub async fn lapse_reparented_conn(
    conn: &TrackedConnection,
    project_id: &str,
    issue_id: &str,
    now: i64,
) -> DbResult<()> {
    let mut subtree = vec![issue_id.to_string()];
    let mut index = 0;
    while index < subtree.len() {
        let mut rows = conn
            .query(
                "SELECT id FROM issues WHERE parent_issue_id = ?1",
                params![subtree[index].as_str()],
            )
            .await?;
        let mut children = Vec::new();
        while let Some(row) = rows.next().await? {
            children.push(row.text(0)?);
        }
        drop(rows);
        for child in children {
            if !subtree.contains(&child) {
                subtree.push(child);
            }
        }
        index += 1;
    }
    for issue in subtree {
        let live = store::live_grants_conn(
            conn,
            &GrantSelector::HolderKey(issue_holder_key(project_id, &issue)),
        )
        .await?;
        if live.iter().all(|row| row.issuer_thread_id.is_none()) {
            continue;
        }
        let parent = cairn_db::lineage::issue_parent_thread_conn(conn, &issue)
            .await?
            .map(|(thread_id, _)| thread_id);
        let moved: Vec<String> = live
            .into_iter()
            .filter(|row| {
                row.issuer_thread_id
                    .as_ref()
                    .is_some_and(|issuer| Some(issuer) != parent.as_ref())
            })
            .map(|row| row.grant.id)
            .collect();
        if !moved.is_empty() {
            store::end_grants_conn(
                conn,
                &GrantSelector::Ids(moved),
                &GrantEnding::system(GrantEndReason::Reparented),
                now,
            )
            .await?;
        }
    }
    Ok(())
}

/// In an issue's resolving transaction: lapse every grant its runs hold.
pub async fn lapse_for_resolved_issue_conn(
    conn: &TrackedConnection,
    project_id: &str,
    issue_id: &str,
    now: i64,
) -> DbResult<()> {
    store::end_grants_conn(
        conn,
        &GrantSelector::HolderKey(issue_holder_key(project_id, issue_id)),
        &GrantEnding::system(GrantEndReason::IssueResolved),
        now,
    )
    .await?;
    Ok(())
}

/// In a thread's closing transaction: lapse every grant it delegated.
/// Reopening the thread revives none of them.
pub async fn lapse_for_closed_thread_conn(
    conn: &TrackedConnection,
    thread_id: &str,
    now: i64,
) -> DbResult<()> {
    store::end_grants_conn(
        conn,
        &GrantSelector::IssuerThread(thread_id.to_string()),
        &GrantEnding::system(GrantEndReason::ThreadClosed),
        now,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authorization::{authorize, AuthorityActor};
    use cairn_common::authorization::{AuthorityDecision, AuthorityReason};
    use std::sync::Arc;

    const OWNER_HOME: &str = "cairn://p/pk/owner";
    const OTHER_HOME: &str = "cairn://p/pk/other";

    async fn fixture(name: &str) -> Arc<LocalDb> {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'pk', '/tmp/pk', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
             VALUES ('t-owner', 'p', 'owner', 1, 1), ('t-other', 'p', 'other', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_thread_id, created_at, updated_at)
             VALUES ('i-child', 'p', 1, 'child', 'backlog', 'backlog', 'none', 't-owner', 1, 1),
                    ('i-stranger', 'p', 2, 'stranger', 'backlog', 'backlog', 'none', 't-other', 1, 1),
                    ('i-sub', 'p', 3, 'sub', 'backlog', 'backlog', 'none', NULL, 1, 1);
             UPDATE issues SET parent_issue_id = 'i-child' WHERE id = 'i-sub';
             INSERT INTO jobs(id, project_id, thread_id, status, created_at, updated_at)
             VALUES ('j-owner', 'p', 't-owner', 'running', 1, 1), ('j-other', 'p', 't-other', 'running', 1, 1);
             INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
             VALUES ('j-child', 'p', 'i-child', 'running', 1, 1), ('j-child2', 'p', 'i-child', 'running', 1, 1),
                    ('j-stranger', 'p', 'i-stranger', 'running', 1, 1), ('j-sub', 'p', 'i-sub', 'running', 1, 1);
             INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
             VALUES ('r-owner', 'j-owner', 'p', 'exited', 1, 1), ('r-other', 'j-other', 'p', 'exited', 1, 1),
                    ('r-child', 'j-child', 'p', 'exited', 1, 1), ('r-child2', 'j-child2', 'p', 'exited', 1, 1),
                    ('r-stranger', 'j-stranger', 'p', 'exited', 1, 1), ('r-sub', 'j-sub', 'p', 'exited', 1, 1);",
        )
        .await
        .unwrap();
        Arc::new(db)
    }

    fn place(path: &[&str]) -> BucketPlace {
        BucketPlace::new(
            "p",
            "t-owner",
            "bkt",
            path.iter().map(|s| s.to_string()).collect(),
        )
        .unwrap()
    }

    fn agent(run: &str) -> AuthenticatedAgent {
        let (home, job) = match run {
            "r-owner" => (OWNER_HOME, "j-owner"),
            "r-other" => (OTHER_HOME, "j-other"),
            _ => ("cairn://p/pk/1/1/builder", "j-child"),
        };
        AuthenticatedAgent {
            home: home.to_string(),
            run_id: run.to_string(),
            job_id: job.to_string(),
        }
    }

    async fn ask(
        db: &Arc<LocalDb>,
        run: &str,
        at: &BucketPlace,
        act: BucketAct,
    ) -> AuthorityDecision {
        let facts = facts_for(db, run).await.unwrap();
        let request =
            AuthorityRequest::bucket(at, act, facts, format!("{} bucket", act.as_str())).unwrap();
        let actor = AuthorityActor {
            principal: AuthorityPrincipal {
                node_uri: Some(format!("cairn://node/{run}")),
                run_id: Some(run.to_string()),
                ..Default::default()
            },
            audience: AuthorityAudience::workspace(WORKSPACE_ID),
            context: AuthorityContext {
                audience: Some(AuthorityAudience::workspace(WORKSPACE_ID)),
                run_id: Some(run.to_string()),
                ..Default::default()
            },
            db: db.clone(),
        };
        authorize(&actor, &request).await.unwrap()
    }

    fn needs_grant() -> AuthorityDecision {
        AuthorityDecision::ApprovalRequired(AuthorityReason::BucketAccess)
    }

    async fn ended_reason(db: &LocalDb, id: &str) -> Option<String> {
        store::grant_end_record(db, id)
            .await
            .unwrap()
            .unwrap()
            .reason
    }

    async fn outcomes(db: &LocalDb, id: &str) -> Vec<String> {
        store::events_citing_grant(db, id)
            .await
            .unwrap()
            .into_iter()
            .map(|event| event.outcome)
            .collect()
    }

    #[tokio::test]
    async fn the_owner_works_directly_and_everyone_else_needs_a_grant() {
        let db = fixture("bucket-owner").await;
        for act in BucketAct::ALL {
            assert_eq!(
                ask(&db, "r-owner", &place(&["x"]), act).await,
                AuthorityDecision::Direct
            );
            for run in ["r-other", "r-child"] {
                assert_eq!(
                    ask(&db, run, &place(&["x"]), act).await,
                    needs_grant(),
                    "{run}"
                );
            }
        }
        // A run of another project is refused before any request exists.
        let mut foreign = facts_for(&db, "r-other").await.unwrap();
        foreign.project_id = "elsewhere".into();
        assert!(
            AuthorityRequest::bucket(&place(&[]), BucketAct::Read, foreign, String::new())
                .unwrap_err()
                .contains("cairn/9186")
        );
    }

    #[tokio::test]
    async fn a_thread_delegates_to_its_child_issue_and_every_run_of_it_acts_as_itself() {
        let db = fixture("bucket-delegate").await;
        let data = place(&["data"]);
        let grants = delegate(
            &db,
            &db,
            &agent("r-owner"),
            &data,
            "i-child",
            BucketMode::ReadWrite,
        )
        .await
        .unwrap();
        assert_eq!(grants.len(), 2);
        for grant in &grants {
            assert_eq!(outcomes(&db, &grant.id).await, vec!["grant_delegated"]);
            assert!(
                grant.provenance.delegated_from.is_empty(),
                "owner delegations have no source"
            );
        }
        for run in ["r-child", "r-child2"] {
            for act in BucketAct::ALL {
                assert!(
                    matches!(
                        ask(&db, run, &place(&["data", "x"]), act).await,
                        AuthorityDecision::AllowedByGrant { .. }
                    ),
                    "{run} {act:?}"
                );
            }
        }
        // Segment containment: a sibling that shares a prefix is not covered.
        assert_eq!(
            ask(&db, "r-child", &place(&["database"]), BucketAct::Read).await,
            needs_grant()
        );
        assert_eq!(
            ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
            needs_grant()
        );
        // The issue that is not this thread's child holds nothing.
        assert_eq!(
            ask(&db, "r-stranger", &place(&["data"]), BucketAct::Read).await,
            needs_grant()
        );
        // The act is the node's own; the thread is the decision actor.
        let write = grants
            .iter()
            .find(|grant| grant.scope.action == cairn_common::authorization::AuthorityAction::Write)
            .unwrap();
        let allowed: Vec<_> = store::events_citing_grant(&db, &write.id)
            .await
            .unwrap()
            .into_iter()
            .filter(|event| event.outcome == "allowed_by_grant")
            .collect();
        assert!(!allowed.is_empty());
        for event in allowed {
            assert!(matches!(
                event.principal.run_id.as_deref(),
                Some("r-child" | "r-child2")
            ));
            assert!(matches!(
                event.decision_actor,
                Some(cairn_common::identity::PrincipalRef::Agent { ref node, .. }) if node == OWNER_HOME
            ));
        }
    }

    #[tokio::test]
    async fn append_creates_and_never_overwrites_deletes_or_reads() {
        let db = fixture("bucket-append").await;
        delegate(
            &db,
            &db,
            &agent("r-owner"),
            &place(&[]),
            "i-child",
            BucketMode::Append,
        )
        .await
        .unwrap();
        assert!(matches!(
            ask(&db, "r-child", &place(&["new"]), BucketAct::Create).await,
            AuthorityDecision::AllowedByGrant { .. }
        ));
        for act in [BucketAct::Update, BucketAct::Delete, BucketAct::Read] {
            assert_eq!(
                ask(&db, "r-child", &place(&["new"]), act).await,
                needs_grant(),
                "{act:?}"
            );
        }
    }

    #[tokio::test]
    async fn delegation_is_capped_and_only_to_a_child_from_an_open_thread() {
        let db = fixture("bucket-delegate-refusals").await;
        let at = place(&["data"]);
        // Not to an issue another thread parents.
        let error = delegate(
            &db,
            &db,
            &agent("r-owner"),
            &at,
            "i-stranger",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap_err();
        assert!(error.contains("own child issues"), "{error}");
        // Not from an issue's node.
        let error = delegate(
            &db,
            &db,
            &agent("r-child"),
            &at,
            "i-sub",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap_err();
        assert!(error.contains("acts for no thread"), "{error}");

        // A thread holding only a standing read on the owner's bucket hands
        // on a read, never a write.
        let source = AuthorityGrant {
            id: "g-ro".into(),
            scope: at.scope(cairn_common::authorization::AuthorityAction::Read),
            principal: AuthorityPrincipal::default(),
            audience: AuthorityAudience::workspace(WORKSPACE_ID),
            lifetime: AuthorityLifetime::Standing,
            constraints: AuthorityConstraintSet::new(vec![AuthorityConstraint::Holder {
                holder: GrantHolder::Thread {
                    project_id: "p".into(),
                    thread_id: "t-other".into(),
                },
            }]),
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".into(),
                ..Default::default()
            },
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        };
        store::insert_grant(&db, &source).await.unwrap();
        let error = delegate(
            &db,
            &db,
            &agent("r-other"),
            &at,
            "i-stranger",
            BucketMode::ReadWrite,
        )
        .await
        .unwrap_err();
        assert!(error.contains("holds read"), "{error}");
        let handed = delegate(
            &db,
            &db,
            &agent("r-other"),
            &at,
            "i-stranger",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap();
        assert_eq!(
            handed[0].provenance.delegated_from,
            vec!["g-ro".to_string()]
        );
        assert!(matches!(
            ask(&db, "r-stranger", &place(&["data", "f"]), BucketAct::Read).await,
            AuthorityDecision::AllowedByGrant { .. }
        ));
        // Revoking the source ends what was delegated from it.
        store::revoke_grant(&db, "g-ro", Some("operator"), 2)
            .await
            .unwrap();
        assert_eq!(
            ended_reason(&db, &handed[0].id).await.as_deref(),
            Some("source_revoked")
        );
        assert!(outcomes(&db, &handed[0].id)
            .await
            .contains(&"grant_lapsed".to_string()));
        assert_eq!(
            ask(&db, "r-stranger", &place(&["data"]), BucketAct::Read).await,
            needs_grant()
        );

        // A closed thread delegates nothing.
        db.execute(
            "UPDATE threads SET status = 'closed' WHERE id = 't-owner'",
            (),
        )
        .await
        .unwrap();
        let error = delegate(
            &db,
            &db,
            &agent("r-owner"),
            &at,
            "i-child",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap_err();
        assert!(error.contains("closed thread"), "{error}");
    }

    fn thread_read(id: &str, at: &BucketPlace) -> AuthorityGrant {
        AuthorityGrant {
            id: id.into(),
            scope: at.scope(cairn_common::authorization::AuthorityAction::Read),
            principal: AuthorityPrincipal::default(),
            audience: AuthorityAudience::workspace(WORKSPACE_ID),
            lifetime: AuthorityLifetime::Standing,
            constraints: AuthorityConstraintSet::new(vec![AuthorityConstraint::Holder {
                holder: GrantHolder::Thread {
                    project_id: "p".into(),
                    thread_id: "t-other".into(),
                },
            }]),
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

    /// A revocation that commits while a delegation is being recorded cannot
    /// leave the delegated grant usable: the delegation claims its sources in
    /// its own transaction, and a delegated grant answers only while every
    /// source is live.
    #[tokio::test]
    async fn a_delegation_never_outlives_its_source_whichever_commits_first() {
        let db = fixture("bucket-source-race").await;
        let at = place(&["data"]);
        store::insert_grant(&db, &thread_read("g-ro", &at))
            .await
            .unwrap();
        let handed = delegate(
            &db,
            &db,
            &agent("r-other"),
            &at,
            "i-stranger",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap();
        // The revocation committed after the delegation read its cap, so its
        // cascade found nothing to end; the matcher still refuses.
        db.execute(
            "UPDATE authority_grants SET revoked_at = 2 WHERE id = 'g-ro'",
            (),
        )
        .await
        .unwrap();
        assert!(store::get_grant(&db, &handed[0].id)
            .await
            .unwrap()
            .unwrap()
            .lapsed_at
            .is_none());
        assert_eq!(
            ask(&db, "r-stranger", &place(&["data"]), BucketAct::Read).await,
            needs_grant()
        );

        // Recording a delegation from a source that is no longer live writes
        // nothing.
        let mut child = thread_read("g-child", &at);
        child.constraints = AuthorityConstraintSet::new(vec![AuthorityConstraint::Holder {
            holder: GrantHolder::Issue {
                project_id: "p".into(),
                issue_id: "i-stranger".into(),
                under_thread: Some("t-other".into()),
            },
        }]);
        child.provenance.delegated_from = vec!["g-ro".into()];
        let delegation = store::Delegation {
            holder_key: issue_holder_key("p", "i-stranger"),
            issuer_thread_id: "t-other".into(),
            place: at.place(),
            sources: vec!["g-ro".into()],
            grants: vec![child.clone()],
            events: Vec::new(),
            replaced_by: GrantEnding::system(GrantEndReason::Revoked),
        };
        assert!(store::delegate_grants(&db, delegation, 3).await.is_err());
        assert!(store::get_grant(&db, "g-child").await.unwrap().is_none());

        // Two live delegations at one key cannot both stand.
        store::insert_grant(&db, &thread_read("g-ro2", &at))
            .await
            .unwrap();
        let first = delegate(
            &db,
            &db,
            &agent("r-other"),
            &at,
            "i-stranger",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap();
        let mut twin = first[0].clone();
        twin.id = "g-twin".into();
        assert!(store::insert_grant(&db, &twin).await.is_err());
    }

    #[tokio::test]
    async fn resolution_ends_a_delegation_and_reopening_revives_nothing() {
        let db = fixture("bucket-resolution").await;
        let grants = delegate(
            &db,
            &db,
            &agent("r-owner"),
            &place(&[]),
            "i-child",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap();
        // At match time, before any hook: the issue's own status decides.
        db.execute(
            "UPDATE issues SET status = 'closed' WHERE id = 'i-child'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
            needs_grant()
        );
        db.execute(
            "UPDATE issues SET status = 'backlog' WHERE id = 'i-child'",
            (),
        )
        .await
        .unwrap();
        crate::issues::crud::resolve(
            &db,
            &cairn_core_base::services::RealClock,
            "i-child",
            crate::transitions::Resolution::Closed,
            "test-device",
        )
        .await
        .unwrap();
        assert_eq!(
            ended_reason(&db, &grants[0].id).await.as_deref(),
            Some("issue_resolved")
        );
        assert!(outcomes(&db, &grants[0].id)
            .await
            .contains(&"grant_lapsed".to_string()));
        crate::issues::crud::unresolve(&db, &cairn_core_base::services::RealClock, "i-child")
            .await
            .unwrap();
        assert_eq!(
            ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
            needs_grant()
        );
    }

    #[tokio::test]
    async fn closing_the_thread_ends_its_delegations_for_good() {
        let db = fixture("bucket-closure").await;
        let grants = delegate(
            &db,
            &db,
            &agent("r-owner"),
            &place(&[]),
            "i-child",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap();
        let close = |status| crate::models::UpdateThread {
            id: "t-owner".into(),
            name: None,
            jurisdiction: None,
            definition: None,
            status: Some(status),
            model: None,
        };
        crate::threads::crud::update(&db, close(crate::models::ThreadStatus::Closed))
            .await
            .unwrap();
        assert_eq!(
            ended_reason(&db, &grants[0].id).await.as_deref(),
            Some("thread_closed")
        );
        assert_eq!(
            ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
            needs_grant()
        );
        crate::threads::crud::update(&db, close(crate::models::ThreadStatus::Active))
            .await
            .unwrap();
        assert_eq!(
            ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
            needs_grant()
        );
    }

    #[tokio::test]
    async fn moving_an_issue_away_ends_its_and_its_subtrees_delegations() {
        let db = fixture("bucket-reparent").await;
        let child = delegate(
            &db,
            &db,
            &agent("r-owner"),
            &place(&[]),
            "i-child",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap();
        // The grandchild's nearest thread is the owner too, through its parent.
        let sub = delegate(
            &db,
            &db,
            &agent("r-owner"),
            &place(&[]),
            "i-sub",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap();
        assert!(matches!(
            ask(&db, "r-sub", &place(&[]), BucketAct::Read).await,
            AuthorityDecision::AllowedByGrant { .. }
        ));
        db.execute(
            "UPDATE issues SET parent_thread_id = 't-other' WHERE id = 'i-child'",
            (),
        )
        .await
        .unwrap();
        // Refused at match time before the hook runs.
        assert_eq!(
            ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
            needs_grant()
        );
        assert_eq!(
            ask(&db, "r-sub", &place(&[]), BucketAct::Read).await,
            needs_grant()
        );
        db.write(|conn| {
            Box::pin(async move { lapse_reparented_conn(conn, "p", "i-child", 5).await })
        })
        .await
        .unwrap();
        for grant in [&child[0], &sub[0]] {
            assert_eq!(
                ended_reason(&db, &grant.id).await.as_deref(),
                Some("reparented")
            );
        }
    }

    #[tokio::test]
    async fn only_the_delegating_thread_revokes_and_the_revocation_names_it() {
        let db = fixture("bucket-revoke").await;
        let grants = delegate(
            &db,
            &db,
            &agent("r-owner"),
            &place(&[]),
            "i-child",
            BucketMode::ReadOnly,
        )
        .await
        .unwrap();
        let error = revoke_delegated(&db, &db, &agent("r-other"), &grants[0].id)
            .await
            .unwrap_err();
        assert!(error.contains("only the thread"), "{error}");
        revoke_delegated(&db, &db, &agent("r-owner"), &grants[0].id)
            .await
            .unwrap();
        let record = store::grant_end_record(&db, &grants[0].id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(record.reason.as_deref(), Some("revoked"));
        assert!(matches!(
            record.by,
            Some(cairn_common::identity::PrincipalRef::Agent { ref node, .. }) if node == OWNER_HOME
        ));
        let revoked = store::events_citing_grant(&db, &grants[0].id)
            .await
            .unwrap()
            .into_iter()
            .find(|event| event.outcome == "grant_revoked")
            .unwrap();
        assert!(revoked.appearance_snapshot.is_some());
        assert_eq!(
            ask(&db, "r-child", &place(&[]), BucketAct::Read).await,
            needs_grant()
        );
    }
}
