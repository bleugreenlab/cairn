use std::collections::{BTreeMap, BTreeSet};

use cairn_common::authorization::{
    AuthorityGrant, AuthorityMutation, AuthorityPlace, AuthorityRequest, AuthorityScope,
};
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::standing_grant::{issue_holder_key, GrantHolder, HolderFacts};
use cairn_db::storage::authority::{self as store, GrantEndReason, GrantEnding, GrantSelector};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use serde::Serialize;

use cairn_core::internal::authorization::holder::{holder_facts_conn, issue_facts_conn};
use cairn_core::internal::authorization::revoke::describe_principal;
use cairn_core::internal::authorization::thread_delegation::{
    holder_context, matches_standing, prepare_thread_db_grant, validate_child_conn,
};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DbGrant {
    pub id: String,
    pub thread_id: String,
    pub issue_id: String,
    pub issue_uri: String,
    pub tables: Vec<String>,
    pub table_grant_ids: BTreeMap<String, String>,
    pub granted_by: String,
    pub granted_at: i64,
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn granted_by(grant: &AuthorityGrant) -> String {
    grant
        .provenance
        .decision_actor
        .as_ref()
        .map(describe_principal)
        .unwrap_or_else(|| grant.provenance.issuer.clone())
}

fn matches_table(
    grant: &AuthorityGrant,
    scope: AuthorityScope,
    facts: &HolderFacts,
    mutation: AuthorityMutation,
    at: i64,
) -> bool {
    let request = AuthorityRequest::new(scope, mutation, "write thread DB rows".into())
        .with_holder(facts.clone());
    grant.provenance.delegated_from.is_empty()
        && matches_standing(grant, &request, &holder_context(facts), at)
}

async fn issue_uri(
    conn: &TrackedConnection,
    project_id: &str,
    issue_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id
             WHERE i.project_id = ?1 AND i.id = ?2",
            params![project_id, issue_id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| {
            Ok(cairn_uri::build_issue_uri(
                &row.text(0)?,
                row.get::<i32>(1)?,
            ))
        })
        .transpose()
}

fn issue_selector(project_id: &str, issue_id: &str) -> GrantSelector {
    GrantSelector::HolderKey(issue_holder_key(project_id, issue_id))
}

async fn table_grants(
    conn: &TrackedConnection,
    project_id: &str,
    thread_id: &str,
    selector: &GrantSelector,
) -> DbResult<BTreeMap<String, Vec<(String, AuthorityGrant)>>> {
    let mut grouped: BTreeMap<String, Vec<(String, AuthorityGrant)>> = BTreeMap::new();
    for row in store::live_grants_conn(conn, selector).await? {
        let AuthorityPlace::ThreadDbRows {
            project_id: project,
            thread_id: owner,
            table,
        } = &row.grant.scope.place
        else {
            continue;
        };
        let Some(GrantHolder::Issue {
            project_id: holder_project,
            issue_id,
            under_thread: Some(holder_owner),
        }) = row.grant.constraints.holder()
        else {
            continue;
        };
        if project == project_id
            && holder_project == project_id
            && owner == thread_id
            && holder_owner == thread_id
            && row.issuer_thread_id.as_deref() == Some(thread_id)
        {
            grouped
                .entry(issue_id.clone())
                .or_default()
                .push((table.clone(), row.grant));
        }
    }
    Ok(grouped)
}

async fn project_group(
    conn: &TrackedConnection,
    thread_id: &str,
    facts: &HolderFacts,
    grants: Vec<(String, AuthorityGrant)>,
    at: i64,
) -> DbResult<Option<DbGrant>> {
    let Some(issue) = &facts.issue else {
        return Ok(None);
    };
    let mut grants: Vec<_> = grants
        .into_iter()
        .filter(|(table, grant)| {
            [
                AuthorityMutation::Create,
                AuthorityMutation::Update,
                AuthorityMutation::Delete,
            ]
            .into_iter()
            .all(|mutation| {
                matches_table(
                    grant,
                    AuthorityScope::thread_db_rows(&facts.project_id, thread_id, table),
                    facts,
                    mutation,
                    at,
                )
            })
        })
        .collect();
    grants.sort_by(|(_, a), (_, b)| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
    let Some((_, oldest)) = grants.first() else {
        return Ok(None);
    };
    let Some(uri) = issue_uri(conn, &facts.project_id, &issue.issue_id).await? else {
        return Ok(None);
    };
    let mut table_grant_ids = BTreeMap::new();
    for (table, grant) in &grants {
        table_grant_ids
            .entry(table.clone())
            .or_insert_with(|| grant.id.clone());
    }
    Ok(Some(DbGrant {
        id: oldest.id.clone(),
        thread_id: thread_id.to_string(),
        issue_id: issue.issue_id.clone(),
        issue_uri: uri,
        tables: table_grant_ids.keys().cloned().collect(),
        table_grant_ids,
        granted_by: granted_by(oldest),
        granted_at: oldest.created_at,
    }))
}

async fn issue_facts(
    conn: &TrackedConnection,
    project_id: &str,
    issue_id: &str,
) -> DbResult<HolderFacts> {
    Ok(HolderFacts {
        project_id: project_id.to_string(),
        run_id: String::new(),
        thread_id: None,
        issue: Some(issue_facts_conn(conn, issue_id).await?),
    })
}

async fn grants_for_facts(
    conn: &TrackedConnection,
    thread_id: &str,
    facts: &HolderFacts,
    at: i64,
) -> DbResult<Option<DbGrant>> {
    let Some(issue) = &facts.issue else {
        return Ok(None);
    };
    let grants = table_grants(
        conn,
        &facts.project_id,
        thread_id,
        &issue_selector(&facts.project_id, &issue.issue_id),
    )
    .await?
    .remove(&issue.issue_id)
    .unwrap_or_default();
    project_group(conn, thread_id, facts, grants, at).await
}

#[cfg(test)]
pub async fn live_for(
    db: &LocalDb,
    project_id: &str,
    thread_id: &str,
    issue_id: &str,
) -> DbResult<Option<DbGrant>> {
    let (project_id, thread_id, issue_id) = (
        project_id.to_string(),
        thread_id.to_string(),
        issue_id.to_string(),
    );
    db.read(move |conn| {
        let (project_id, thread_id, issue_id) =
            (project_id.clone(), thread_id.clone(), issue_id.clone());
        Box::pin(async move {
            let facts = issue_facts(conn, &project_id, &issue_id).await?;
            grants_for_facts(conn, &thread_id, &facts, now()).await
        })
    })
    .await
}

pub async fn live_for_run(
    db: &LocalDb,
    project_id: &str,
    thread_id: &str,
    run_id: &str,
) -> DbResult<Option<DbGrant>> {
    let (project_id, thread_id, run_id) = (
        project_id.to_string(),
        thread_id.to_string(),
        run_id.to_string(),
    );
    db.read(move |conn| {
        let (project_id, thread_id, run_id) =
            (project_id.clone(), thread_id.clone(), run_id.clone());
        Box::pin(async move {
            match holder_facts_conn(conn, &run_id).await? {
                Some(facts) if facts.project_id == project_id => {
                    grants_for_facts(conn, &thread_id, &facts, now()).await
                }
                _ => Ok(None),
            }
        })
    })
    .await
}

pub async fn live_on_thread(
    db: &LocalDb,
    project_id: &str,
    thread_id: &str,
) -> DbResult<Vec<DbGrant>> {
    let (project_id, thread_id) = (project_id.to_string(), thread_id.to_string());
    db.read(move |conn| {
        let (project_id, thread_id) = (project_id.clone(), thread_id.clone());
        Box::pin(async move {
            let at = now();
            let mut live = Vec::new();
            for (issue_id, grants) in table_grants(
                conn,
                &project_id,
                &thread_id,
                &GrantSelector::IssuerThread(thread_id.clone()),
            )
            .await?
            {
                let facts = issue_facts(conn, &project_id, &issue_id).await?;
                if let Some(group) = project_group(conn, &thread_id, &facts, grants, at).await? {
                    live.push(group);
                }
            }
            live.sort_by(|a, b| (a.granted_at, &a.id).cmp(&(b.granted_at, &b.id)));
            Ok(live)
        })
    })
    .await
}

fn normalize_tables(tables: &[String]) -> DbResult<BTreeSet<String>> {
    if tables.is_empty() {
        return Err(DbError::Internal(
            "a grant requires at least one table".into(),
        ));
    }
    if tables.iter().any(|table| table.trim().is_empty()) {
        return Err(DbError::Internal("grant tables must not be empty".into()));
    }
    Ok(tables
        .iter()
        .map(|table| table.to_ascii_lowercase())
        .collect())
}

pub async fn grant(
    db: &LocalDb,
    project_id: &str,
    thread_id: &str,
    issue_id: &str,
    tables: &[String],
    by: (PrincipalRef, AppearanceSnapshot),
) -> DbResult<DbGrant> {
    let tables = normalize_tables(tables)?;
    let (project_id, thread_id, issue_id) = (
        project_id.to_string(),
        thread_id.to_string(),
        issue_id.to_string(),
    );
    db.write(move |conn| {
        let (project_id, thread_id, issue_id) =
            (project_id.clone(), thread_id.clone(), issue_id.clone());
        let (tables, by) = (tables.clone(), by.clone());
        Box::pin(async move {
            validate_child_conn(conn, &project_id, &thread_id, &issue_id).await?;
            let at = now();
            let facts = issue_facts(conn, &project_id, &issue_id).await?;
            let existing = grants_for_facts(conn, &thread_id, &facts, at).await?;
            for table in tables.iter().filter(|table| {
                existing
                    .as_ref()
                    .is_none_or(|grant| !grant.table_grant_ids.contains_key(*table))
            }) {
                let scope = AuthorityScope::thread_db_rows(&project_id, &thread_id, table);
                let place = scope.place.clone();
                let (grant, event) = prepare_thread_db_grant(scope, &issue_id, by.clone(), at)
                    .map_err(DbError::Internal)?;
                store::delegate_grants_conn(
                    conn,
                    &store::Delegation {
                        holder_key: issue_holder_key(&project_id, &issue_id),
                        issuer_thread_id: thread_id.clone(),
                        place,
                        sources: Vec::new(),
                        grants: vec![grant],
                        events: vec![event],
                        replaced_by: GrantEnding {
                            reason: GrantEndReason::Revoked,
                            by: Some(by.clone()),
                        },
                    },
                    at,
                )
                .await?;
            }
            grants_for_facts(conn, &thread_id, &facts, at)
                .await?
                .ok_or_else(|| DbError::Internal("grant disappeared in its transaction".into()))
        })
    })
    .await
}

pub async fn revoke(
    db: &LocalDb,
    project_id: &str,
    thread_id: &str,
    issue_id: &str,
    tables: Option<&[String]>,
    by: (PrincipalRef, AppearanceSnapshot),
) -> DbResult<()> {
    let tables = tables.map(normalize_tables).transpose()?;
    let (project_id, thread_id, issue_id) = (
        project_id.to_string(),
        thread_id.to_string(),
        issue_id.to_string(),
    );
    db.write(move |conn| {
        let (project_id, thread_id, issue_id) =
            (project_id.clone(), thread_id.clone(), issue_id.clone());
        let (tables, by) = (tables.clone(), by.clone());
        Box::pin(async move {
            let at = now();
            let facts = issue_facts(conn, &project_id, &issue_id).await?;
            let existing = grants_for_facts(conn, &thread_id, &facts, at)
                .await?
                .ok_or_else(|| {
                    DbError::Internal("there is no live grant to revoke for this issue".into())
                })?;
            let ids = match tables {
                None => existing.table_grant_ids.into_values().collect(),
                Some(tables) => tables
                    .into_iter()
                    .map(|table| {
                        existing
                            .table_grant_ids
                            .get(&table)
                            .cloned()
                            .ok_or_else(|| {
                                DbError::Internal(format!(
                                    "`{table}` is not on {}'s grant; nothing revoked",
                                    existing.issue_uri
                                ))
                            })
                    })
                    .collect::<DbResult<Vec<_>>>()?,
            };
            store::end_grants_conn(
                conn,
                &GrantSelector::Ids(ids),
                &GrantEnding {
                    reason: GrantEndReason::Revoked,
                    by: Some(by),
                },
                at,
            )
            .await?;
            Ok(())
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::run_context::AuthenticatedAgent;
    use cairn_core_base::services::RealClock;

    const PROJECT: &str = "p-grant";
    const THREAD: &str = "t-grant";
    const ISSUE: &str = "i-grant";

    fn owner() -> (PrincipalRef, AppearanceSnapshot) {
        AuthenticatedAgent {
            home: "cairn://p/grant/t/owner".into(),
            run_id: "r-owner".into(),
            job_id: "j-owner".into(),
        }
        .appearance(chrono::Utc::now().timestamp_millis())
        .unwrap()
    }

    async fn delegate(db: &LocalDb, tables: &[&str]) -> DbGrant {
        let tables: Vec<_> = tables.iter().map(|table| table.to_string()).collect();
        grant(db, PROJECT, THREAD, ISSUE, &tables, owner())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn persisted_grants_union_revoke_and_never_revive_on_reopen() {
        let db = cairn_core_base::storage::migrated_test_db("db-grant-lifecycle").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-grant', 'default', 'Grant', 'grant', '/tmp/grant', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
             VALUES ('t-grant', 'p-grant', 'owner', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_thread_id, created_at, updated_at)
             VALUES ('i-grant', 'p-grant', 1, 'Grantee', 'backlog', 'backlog', 'none', 't-grant', 1, 1);
             INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
             VALUES ('j-grantee', 'p-grant', 'i-grant', 'running', 1, 1);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
             VALUES ('r-grantee', 'p-grant', 'j-grantee', 'exited', 1, 1);",
        )
        .await
        .unwrap();

        let first = delegate(&db, &["board"]).await;
        let extended = delegate(&db, &["BOARD", "notes"]).await;
        assert_eq!(extended.tables, ["board", "notes"]);
        assert_eq!(
            first.table_grant_ids["board"],
            extended.table_grant_ids["board"]
        );
        assert_ne!(
            extended.table_grant_ids["board"],
            extended.table_grant_ids["notes"]
        );
        let run_grant = live_for_run(&db, PROJECT, THREAD, "r-grantee")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            run_grant.table_grant_ids["board"],
            first.table_grant_ids["board"]
        );
        assert_eq!(run_grant, extended);
        let error = revoke(
            &db,
            PROJECT,
            THREAD,
            ISSUE,
            Some(&["board".into(), "absent".into()]),
            owner(),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("not on"));
        assert_eq!(
            live_for(&db, PROJECT, THREAD, ISSUE).await.unwrap(),
            Some(extended.clone())
        );

        revoke(
            &db,
            PROJECT,
            THREAD,
            ISSUE,
            Some(&["BOARD".into()]),
            owner(),
        )
        .await
        .unwrap();
        let remaining = live_for(&db, PROJECT, THREAD, ISSUE)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(remaining.tables, ["notes"]);
        assert_eq!(remaining.issue_uri, "cairn://p/grant/1");
        assert_eq!(
            remaining.table_grant_ids["notes"],
            extended.table_grant_ids["notes"]
        );
        assert_eq!(
            live_on_thread(&db, PROJECT, THREAD).await.unwrap(),
            std::slice::from_ref(&remaining)
        );

        cairn_core::issues::crud::resolve(
            &db,
            &RealClock,
            ISSUE,
            cairn_core::transitions::Resolution::Closed,
            "test-device",
        )
        .await
        .unwrap();
        assert!(live_for(&db, PROJECT, THREAD, ISSUE)
            .await
            .unwrap()
            .is_none());
        let events = store::events_citing_grant(&db, &remaining.table_grant_ids["notes"])
            .await
            .unwrap();
        assert!(events.iter().any(|event| {
            event.outcome == "grant_lapsed"
                && event.reason == "issue_resolved"
                && event.scope == AuthorityScope::thread_db_rows(PROJECT, THREAD, "notes")
        }));

        cairn_core::issues::crud::unresolve(&db, &RealClock, ISSUE)
            .await
            .unwrap();
        assert!(live_on_thread(&db, PROJECT, THREAD)
            .await
            .unwrap()
            .is_empty());
        let fresh = delegate(&db, &["board", "notes"]).await;
        for table in &fresh.tables {
            assert_ne!(
                fresh.table_grant_ids[table],
                extended.table_grant_ids[table]
            );
        }
        revoke(&db, PROJECT, THREAD, ISSUE, None, owner())
            .await
            .unwrap();
        assert!(live_for(&db, PROJECT, THREAD, ISSUE)
            .await
            .unwrap()
            .is_none());
        assert!(revoke(&db, PROJECT, THREAD, ISSUE, None, owner())
            .await
            .unwrap_err()
            .to_string()
            .contains("no live grant"));
    }
}
