use cairn_common::authorization::{AuthorityConstraint, AuthorityGrant, AuthorityRequest};
use cairn_common::bucket_place::{BucketAccessSet, BucketAct, BucketMode, BucketPlace};
use cairn_common::standing_grant::{issue_holder_key, GrantHolder, HolderFacts};
use cairn_db::storage::authority::{self as store, GrantEndReason, GrantEnding, GrantSelector};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

use super::holder::{holder_facts_conn, issue_facts_conn, thread_is_active_conn};
use super::thread_delegation::{
    holder_context, honored, validate_child_conn, DelegationIssuer, NOT_A_CHILD,
};
use super::WORKSPACE_ID;
use cairn_core_base::run_context::AuthenticatedAgent;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

fn now() -> i64 {
    chrono::Utc::now().timestamp()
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
        "Read and write them with `read`/`write` on these URIs, or `cairn bucket ls|get|put` in a shell; bytes are fetched on demand, never copied into $TMPDIR. To opt a tree-bound batch into read-only inputs, pass a readable directory URI in `run({buckets: [{uri}]})`; the batch reads it under `$CAIRN_BUCKETS_DIR`.",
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

#[doc(hidden)]
pub async fn facts_for(run_db: &LocalDb, run_id: &str) -> Result<HolderFacts, String> {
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
    let issuer = DelegationIssuer {
        holder: GrantHolder::Issue {
            project_id: place.project_id.clone(),
            issue_id: issue_id.to_string(),
            under_thread: Some(thread_id.to_string()),
        },
        by: granter.appearance(at)?,
        at,
    };
    let (grants, events): (Vec<_>, Vec<_>) = mode
        .grants()
        .into_iter()
        .map(|(action, modes)| {
            issuer.prepare(
                place.scope(action),
                modes,
                &sources,
                format!("delegate {} to issue {issue_id}", mode.as_str()),
            )
        })
        .unzip();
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
                by: Some(issuer.by),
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
    let project_id = place.project_id.clone();
    let child_thread_id = thread_id.clone();
    let child_issue_id = issue_id.to_string();
    run_db
        .read(move |conn| {
            let (project_id, thread_id, issue_id) = (
                project_id.clone(),
                child_thread_id.clone(),
                child_issue_id.clone(),
            );
            Box::pin(
                async move { validate_child_conn(conn, &project_id, &thread_id, &issue_id).await },
            )
        })
        .await
        .map_err(|error| error.to_string())?;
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
