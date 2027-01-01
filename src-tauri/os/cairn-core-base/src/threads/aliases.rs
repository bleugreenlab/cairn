use crate::storage::{DbError, DbResult, RowExt};
use cairn_db::lineage::AliasKind;
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use cairn_uri::ThreadHome;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TakenAddress {
    pub address: String,
    pub former_of: String,
}

impl TakenAddress {
    pub fn notice(&self) -> String {
        format!(
            "{} was the former address of {}; links written to it before now reach this thread instead",
            self.address, self.former_of
        )
    }
}

async fn scope_uri_conn(
    conn: &TrackedConnection,
    project_id: &str,
    parent_thread_id: Option<&str>,
    name: &str,
) -> DbResult<String> {
    match parent_thread_id {
        Some(parent) => {
            let (key, parent_home) = cairn_db::lineage::home_for_thread_conn(conn, parent)
                .await?
                .ok_or_else(|| DbError::Row("the parent thread does not exist".into()))?;
            let parent = parent_home.path();
            Ok(cairn_uri::build_thread_uri(
                &key,
                &ThreadHome::nested(parent, name.to_string()),
            ))
        }
        None => {
            let mut rows = conn
                .query(
                    "SELECT key FROM projects WHERE id = ?1",
                    params![project_id],
                )
                .await?;
            let key = rows
                .next()
                .await?
                .map(|row| row.text(0))
                .transpose()?
                .ok_or_else(|| DbError::Row("the project does not exist".into()))?;
            Ok(cairn_uri::build_thread_uri(&key, &ThreadHome::top(name)))
        }
    }
}

pub async fn alias_in_scope_conn(
    conn: &TrackedConnection,
    project_id: &str,
    parent_thread_id: Option<&str>,
    name: &str,
) -> DbResult<Option<(i64, String)>> {
    let mut rows = match parent_thread_id {
        Some(parent) => {
            conn.query(
                "SELECT id, thread_id FROM thread_address_aliases
                  WHERE parent_thread_id = ?1 AND name = ?2 AND parent_thread_id IS NOT NULL",
                params![parent, name],
            )
            .await?
        }
        None => {
            conn.query(
                "SELECT id, thread_id FROM thread_address_aliases
                  WHERE project_id = ?1 AND name = ?2 AND parent_thread_id IS NULL",
                params![project_id, name],
            )
            .await?
        }
    };
    match rows.next().await? {
        Some(row) => Ok(Some((row.i64(0)?, row.text(1)?))),
        None => Ok(None),
    }
}

async fn deliveries_to_conn(conn: &TrackedConnection, address: &str) -> DbResult<Vec<String>> {
    const NAMES: &str = "(lower(target_uri) = lower(?1)
        OR lower(substr(target_uri, 1, length(?1) + 1)) = lower(?1) || '/')";
    let mut found = Vec::new();
    let mut rows = conn
        .query(
            &format!(
                "SELECT provider, conversation, target_uri FROM channel_conversation_binding
                  WHERE provider IN ('imessage', 'telegram') AND {NAMES}
                  ORDER BY provider, conversation"
            ),
            params![address],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        found.push(format!(
            "the {} conversation {} (bound to {})",
            row.text(0)?,
            row.text(1)?,
            row.text(2)?
        ));
    }
    Ok(found)
}

pub async fn claim_name_conn(
    conn: &TrackedConnection,
    project_id: &str,
    parent_thread_id: Option<&str>,
    name: &str,
    taker_id: &str,
) -> DbResult<Option<TakenAddress>> {
    let Some((alias_id, holder)) =
        alias_in_scope_conn(conn, project_id, parent_thread_id, name).await?
    else {
        return Ok(None);
    };
    let taken = if holder == taker_id {
        None
    } else {
        let address = scope_uri_conn(conn, project_id, parent_thread_id, name).await?;
        let former_of = match cairn_db::lineage::home_for_thread_conn(conn, &holder).await? {
            Some((key, home)) => cairn_uri::build_thread_uri(&key, &home),
            None => format!("thread {holder}"),
        };
        let deliveries = deliveries_to_conn(conn, &address).await?;
        if !deliveries.is_empty() {
            return Err(DbError::Row(format!(
                "{address} is the former address of {former_of}, and these still deliver to it: {}. \
                 Taking the name now would send their messages to this thread instead. Re-point \
                 each at {former_of} first, then take the name. Nothing changed.",
                deliveries.join("; ")
            )));
        }
        Some(TakenAddress { address, former_of })
    };
    conn.execute(
        "DELETE FROM thread_address_aliases WHERE id = ?1",
        params![alias_id],
    )
    .await?;
    Ok(taken)
}

pub async fn record_conn(
    conn: &TrackedConnection,
    project_id: &str,
    parent_thread_id: Option<&str>,
    name: &str,
    thread_id: &str,
    kind: AliasKind,
    at: i64,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO thread_address_aliases
           (project_id, parent_thread_id, name, thread_id, kind, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            project_id,
            parent_thread_id,
            name,
            thread_id,
            kind.as_str(),
            at
        ],
    )
    .await?;
    Ok(())
}

pub async fn former_holder(
    db: &crate::storage::LocalDb,
    project_id: &str,
    parent_thread_id: Option<&str>,
    name: &str,
) -> Option<TakenAddress> {
    let project_id = project_id.to_string();
    let parent = parent_thread_id.map(str::to_string);
    let name = name.to_string();
    db.read(move |conn| {
        let project_id = project_id.clone();
        let parent = parent.clone();
        let name = name.clone();
        Box::pin(async move {
            let Some((_, holder)) =
                alias_in_scope_conn(conn, &project_id, parent.as_deref(), &name).await?
            else {
                return Ok(None);
            };
            let address = scope_uri_conn(conn, &project_id, parent.as_deref(), &name).await?;
            let former_of = match cairn_db::lineage::home_for_thread_conn(conn, &holder).await? {
                Some((key, home)) => cairn_uri::build_thread_uri(&key, &home),
                None => return Ok(None),
            };
            Ok(Some(TakenAddress { address, former_of }))
        })
    })
    .await
    .ok()
    .flatten()
}

pub fn alias_adjustment(
    old: &str,
    new: &str,
    note: &cairn_db::lineage::AliasNote,
) -> cairn_common::adjustment::Adjustment {
    let since = chrono::DateTime::from_timestamp(note.at, 0)
        .map(|at| at.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| "an earlier date".to_string());
    cairn_common::adjustment::Adjustment::new(
        "target",
        format!("`{old}`"),
        format!("`{new}`, its address since {since}"),
        match note.kind {
            AliasKind::Moved => {
                "the thread moved; its former address resolves to it until another thread takes the name"
            }
            AliasKind::Renamed => {
                "the thread was renamed; its former address resolves to it until another thread takes the name"
            }
            AliasKind::MigratedNumber => {
                "the thread migrated from this issue number at the thread cutover; the number resolves to it while no issue holds it"
            }
        },
    )
}

pub async fn canonical_target(
    db: &crate::db::DbState,
    target: &str,
) -> Option<(String, cairn_common::adjustment::Adjustment)> {
    let target = cairn_uri::canonicalize_uri_identity(target);
    let target = target.as_str();
    let identity = target
        .split_once(['?', '#'])
        .map_or(target, |(identity, _)| identity);
    let (project, home, _) = cairn_uri::thread_home_path(&cairn_uri::parse_uri(identity)?)?;
    let local = db.for_project(&project).await;
    let resolved = {
        let project = project.clone();
        let home = home.clone();
        local
            .read(move |conn| {
                let project = project.clone();
                let home = home.clone();
                Box::pin(async move {
                    cairn_db::lineage::resolve_thread_home_conn(conn, &project, &home).await
                })
            })
            .await
            .ok()??
    };
    let note = resolved.via_alias?;
    let old_root = cairn_uri::build_thread_uri(&project, &home);
    let new_root = cairn_uri::build_thread_uri(&project, &resolved.canonical_home);
    let head = target.get(..old_root.len())?;
    let rest = &target[old_root.len()..];
    if !head.eq_ignore_ascii_case(&old_root)
        || !(rest.is_empty() || rest.starts_with(['/', '?', '#']))
    {
        return None;
    }
    let canonical = format!("{new_root}{rest}");
    let reread = canonical
        .split_once(['?', '#'])
        .map_or(canonical.as_str(), |(identity, _)| identity);
    let (_, reread_home, _) = cairn_uri::thread_home_path(&cairn_uri::parse_uri(reread)?)?;
    if reread_home != resolved.canonical_home {
        return None;
    }
    let adjustment = alias_adjustment(&old_root, &new_root, &note);
    Some((canonical, adjustment))
}
