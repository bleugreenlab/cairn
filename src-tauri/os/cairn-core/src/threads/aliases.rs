//! A thread's former addresses (tenet 1517).
//!
//! A rename (and, later, a move) leaves the thread's old home in
//! `thread_address_aliases`, written in the same transaction as the rename, so
//! every stored copy of the old address keeps reaching the thread. The one
//! resolver, `cairn_db::lineage::resolve_thread_home_conn`, reads it; nothing
//! else does, and authority never consults it. An alias lasts until another
//! thread takes the name: taking it deletes the alias in that transaction,
//! refused while a channel binding or Discord surface still delivers to the
//! address, and the reply says whose former address it was.
//!
//! [`canonical_target`] is the batch layer's half: a read or write item aimed
//! at a former address is carried out at the current one, and the reply
//! carries one `Adjusted:` line naming both.

use cairn_core_base::storage::{DbError, DbResult, RowExt};
use cairn_db::lineage::AliasKind;
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use cairn_uri::ThreadHome;

/// A former address a thread took over from the thread it used to name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TakenAddress {
    /// The address taken, as a URI.
    pub address: String,
    /// The current address of the thread it was the former address of.
    pub former_of: String,
}

impl TakenAddress {
    /// What the reply that took the name says about it.
    pub fn notice(&self) -> String {
        format!(
            "{} was the former address of {}; links written to it before now reach this thread instead",
            self.address, self.former_of
        )
    }
}

/// The URI of `name` in a scope: top-level in the project, or a child of
/// `parent_thread_id`.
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

/// The alias row `name` holds in a scope: its id and the thread it names.
pub(crate) async fn alias_in_scope_conn(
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

/// Everything that still delivers to `address` or beneath it: channel
/// bindings and Discord surfaces, each described for the refusal.
async fn deliveries_to_conn(conn: &TrackedConnection, address: &str) -> DbResult<Vec<String>> {
    const NAMES: &str = "(lower(target_uri) = lower(?1)
        OR lower(substr(target_uri, 1, length(?1) + 1)) = lower(?1) || '/')";
    let mut found = Vec::new();
    let mut rows = conn
        .query(
            &format!(
                "SELECT provider, conversation, target_uri FROM channel_conversation_binding
                  WHERE {NAMES} ORDER BY provider, conversation"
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
    drop(rows);
    let mut rows = conn
        .query(
            &format!(
                "SELECT id, surface_kind, target_uri FROM discord_surface
                  WHERE target_uri IS NOT NULL AND {NAMES} ORDER BY id"
            ),
            params![address],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        found.push(format!(
            "Discord surface {} ({}, bound to {})",
            row.i64(0)?,
            row.text(1)?,
            row.text(2)?
        ));
    }
    Ok(found)
}

/// Clear `name` in a scope for `taker_id`, inside the caller's transaction,
/// before the taker's row takes it.
///
/// The taker's own former address is simply deleted: renaming back is not a
/// takeover. Another thread's is deleted too, and returned so the reply can
/// say whose it was, unless a channel binding or Discord surface still
/// delivers to it: taking it then would silently send that channel's messages
/// to the taker, so the write is refused, naming each and the remedy.
pub(crate) async fn claim_name_conn(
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

/// Record `name` in a scope as a former address of `thread_id`, inside the
/// transaction that moved the thread off it.
pub(crate) async fn record_conn(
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

/// Every address that names the thread `target` names, `target` itself first:
/// its current address and each former one, its own and its parent's former
/// addresses with its leaf beneath them. Anything that is not a thread root,
/// or names no thread, is only itself.
///
/// A channel binding or Discord surface keeps the address it was made at, so
/// matching one against this set matches by thread identity while the stored
/// string stays as written, which is what a takeover check reads.
pub async fn thread_addresses(db: &cairn_core_base::storage::LocalDb, target: &str) -> Vec<String> {
    let mut addresses = vec![target.to_string()];
    let Some((project, home)) = cairn_uri::parse_uri(target)
        .as_ref()
        .and_then(cairn_uri::thread_root)
    else {
        return addresses;
    };
    let found = db
        .read(move |conn| {
            let project = project.clone();
            let home = home.clone();
            Box::pin(async move { addresses_conn(conn, &project, &home).await })
        })
        .await
        .unwrap_or_default();
    for address in found {
        if !addresses
            .iter()
            .any(|known| known.eq_ignore_ascii_case(&address))
        {
            addresses.push(address);
        }
    }
    addresses
}

async fn addresses_conn(
    conn: &TrackedConnection,
    project: &str,
    home: &ThreadHome,
) -> DbResult<Vec<String>> {
    let Some(resolved) = cairn_db::lineage::resolve_thread_home_conn(conn, project, home).await?
    else {
        return Ok(Vec::new());
    };
    let Some((key, current)) =
        cairn_db::lineage::home_for_thread_conn(conn, &resolved.thread_id).await?
    else {
        return Ok(Vec::new());
    };
    let mut homes = vec![current.clone()];
    let mut rows = conn
        .query(
            "SELECT a.name, par.name FROM thread_address_aliases a
               LEFT JOIN threads par ON par.id = a.parent_thread_id
              WHERE a.thread_id = ?1 AND a.kind != 'migrated_number'",
            params![resolved.thread_id.as_str()],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        homes.push(cairn_db::lineage::thread_home(
            row.text(0)?,
            row.opt_text(1)?,
        ));
    }
    drop(rows);
    if let (_, Some(leaf)) = current.parts() {
        let mut rows = conn
            .query(
                "SELECT a.name FROM thread_address_aliases a
                   JOIN threads c ON c.parent_thread_id = a.thread_id
                  WHERE c.id = ?1 AND a.parent_thread_id IS NULL
                    AND a.kind != 'migrated_number'",
                params![resolved.thread_id.as_str()],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            homes.push(ThreadHome::nested(row.text(0)?, leaf.to_string()));
        }
    }
    Ok(homes
        .iter()
        .map(|home| cairn_uri::build_thread_uri(&key, home))
        .collect())
}

/// Whose former address `name` would be taken from if a new thread took it in
/// a scope, for the reply of a create. The create's own transaction is what
/// refuses or deletes it; this only words the notice.
pub async fn former_holder(
    db: &cairn_core_base::storage::LocalDb,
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

/// The `Adjusted:` line for an item carried out at a thread's current address
/// instead of the former one it named.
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

/// `target` carried to its thread's current address when it names a thread,
/// or anything beneath one, by a former address; `None` otherwise.
///
/// The address is read by the grammar (`cairn_uri::thread_home_path`) and
/// resolved by the one resolver; only the home prefix the grammar read is
/// swapped, and the result is re-read to prove it now names the current home.
pub async fn canonical_target(
    db: &cairn_core_base::db::DbState,
    target: &str,
) -> Option<(String, cairn_common::adjustment::Adjustment)> {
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

#[cfg(test)]
mod tests {
    use crate::models::{CreateThread, UpdateThread};

    /// The tenet 1484 readings for cairn/8654, exactly as `docs/uri-scheme.md`
    /// gives them with `:T`, `:start` and `:end` bound: requests carried out
    /// through a former address, and agent-facing thread-not-found failures.
    const ALIAS_HITS: &str = "SELECT date(ti.ts,'unixepoch') day, a.kind, count(*) hits
        FROM thread_address_aliases a
        JOIN projects p ON p.id = a.project_id
        LEFT JOIN threads par ON par.id = a.parent_thread_id
        JOIN tool_invocations ti
          ON ti.target_scheme = 'cairn' AND ti.ts >= a.created_at AND ti.is_error = 0
         AND (ti.target_path = 'cairn://p/' || p.key || '/' || coalesce(par.name || '/', '') || a.name
           OR ti.target_path LIKE 'cairn://p/' || p.key || '/' || coalesce(par.name || '/', '') || a.name || '/%')
        WHERE ti.ts >= ?1 AND ti.ts < ?1 + 14*86400
        GROUP BY 1,2 ORDER BY 1";
    const NOT_FOUND: &str = "SELECT date(ts,'unixepoch') day, count(*) n FROM tool_invocations
        WHERE is_error = 1 AND error_excerpt LIKE '%Thread ''%'' not found in %'
          AND ts >= ?1 AND ts < ?2 GROUP BY 1 ORDER BY 1";

    #[tokio::test]
    async fn the_alias_measure_queries_count_former_address_hits_and_not_found_failures() {
        let db = cairn_core_base::storage::migrated_test_db("thread-alias-measure.db").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'proj', '/tmp/p', 1, 1);",
        )
        .await
        .unwrap();
        let thread = crate::threads::crud::create(
            &db,
            CreateThread {
                project_id: "p".into(),
                name: Some("alpha".into()),
                jurisdiction: None,
                definition: None,
                model: None,
                parent_thread_id: None,
            },
        )
        .await
        .unwrap();
        crate::threads::crud::update(
            &db,
            UpdateThread {
                id: thread.id,
                name: Some("beta".into()),
                jurisdiction: None,
                definition: None,
                status: None,
                model: None,
            },
        )
        .await
        .unwrap();
        let at = chrono::Utc::now().timestamp() + 60;
        db.execute_script(format!(
            "INSERT INTO tool_invocations
               (id, event_id, run_id, ts, verb, tool_name, target_scheme, target_kind, target_path, is_error, error_excerpt)
             VALUES ('hit', 'e1', 'r', {at}, 'read', 'read', 'cairn', 'thread', 'cairn://p/proj/alpha', 0, NULL),
                    ('beneath', 'e2', 'r', {at}, 'write', 'write', 'cairn', 'thread', 'cairn://p/proj/alpha/messages', 0, NULL),
                    ('lookalike', 'e3', 'r', {at}, 'read', 'read', 'cairn', 'thread', 'cairn://p/proj/alphabet', 0, NULL),
                    ('current', 'e4', 'r', {at}, 'read', 'read', 'cairn', 'thread', 'cairn://p/proj/beta', 0, NULL),
                    ('failed', 'e5', 'r', {at}, 'read', 'read', 'cairn', 'thread', 'cairn://p/proj/security', 1,
                     'Thread ''security'' not found in proj');"
        ))
        .await
        .unwrap();

        let hits = db
            .query_all(ALIAS_HITS, (at - 600,), |row| {
                Ok((row.get::<String>(1)?, row.get::<i64>(2)?))
            })
            .await
            .unwrap();
        assert_eq!(hits, [("renamed".to_string(), 2)]);
        let failures = db
            .query_all(
                NOT_FOUND,
                (at - 600, at + 600),
                |row| Ok(row.get::<i64>(1)?),
            )
            .await
            .unwrap();
        assert_eq!(failures, [1]);
    }
}
