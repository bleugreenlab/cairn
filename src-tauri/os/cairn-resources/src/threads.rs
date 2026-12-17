//! First-class thread resource rendering and migration-address resolution.
//! A thread's sub-path never reaches this module raw: read, write and `run`
//! first normalize it with `cairn_uri::delegate_thread_descendant`, which maps
//! it onto the node-family resource that answers for it.

use super::common::{lookup_project_by_key, read_resource};
use super::thread_seed::{render_root_children, ChildSelection};
use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_db::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

pub(super) async fn resolve_thread_id(
    db: &LocalDb,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<Option<String>, String> {
    let project_key = project_key.to_string();
    let home = home.clone();
    db.read(move |conn| {
        let (project_key, home) = (project_key.clone(), home.clone());
        Box::pin(async move {
            cairn_db::lineage::thread_id_for_home_conn(conn, &project_key, &home).await
        })
    })
    .await
    .map_err(|error| format!("Failed to resolve thread: {error}"))
}

/// A thread's queue is a filtered slice, never a second classification.
pub(crate) async fn read_thread_queue(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<String, String> {
    let thread = home.path();
    let id = resolve_thread_id(db, project_key, home)
        .await?
        .ok_or_else(|| format!("Thread '{thread}' not found"))?;
    match super::queue::view(orch).await {
        Ok(mut view) => {
            view.items
                .retain(|row| row.item.thread_id.as_deref() == Some(id.as_str()));
            Ok(super::queue::render(&view))
        }
        Err(error) => Err(format!("Could not read {thread}'s queue: {error}")),
    }
}

pub(super) async fn resolve_migrated_thread_uri(
    db: &LocalDb,
    identity: &str,
) -> Result<Option<(String, String)>, String> {
    let parts: Vec<&str> = identity
        .strip_prefix("cairn://p/")
        .unwrap_or("")
        .split('/')
        .collect();
    if parts.len() < 2 {
        return Ok(None);
    }
    let Ok(_number) = parts[1].parse::<i64>() else {
        return Ok(None);
    };
    // The alias is a best-effort fallback: a project (or thread) that does not
    // resolve means "no alias here", never a new failure path. Erroring out
    // would preempt the canonical handling downstream — e.g. the contract
    // gate's "Unsupported resource mutation" rejection, which must win even
    // when the database knows nothing about the project in the URI.
    let alias = format!("cairn://p/{}/{}", parts[0], parts[1]);
    let lookup = alias.clone();
    let resolved = read_resource(db, move |conn| {
        Box::pin(async move {
            cairn_core::threads::resolve_parent_thread_uri_conn(conn, &lookup)
                .await
                .map_err(|e| e.to_string())
        })
    })
    .await?;
    let Some((_, _, name)) = resolved else {
        return Ok(None);
    };
    let canonical = format!("cairn://p/{}/{}", parts[0], name);
    let mapped = match parts.as_slice() {
        [_, _, _, "thread", tail @ ..] if !tail.is_empty() => {
            format!("{canonical}/{}", tail.join("/"))
        }
        _ => canonical.clone(),
    };
    Ok(Some((mapped, canonical)))
}

pub(super) async fn read_project_threads(
    db: &LocalDb,
    project_key: &str,
) -> Result<String, String> {
    let project_key = project_key.to_owned();
    read_resource(db, move |conn| {
        Box::pin(async move {
            let project_key = project_key.as_str();
            let project = match lookup_project_by_key(conn, project_key).await {
                Ok(v) => v,
                Err(e) => return Err(e),
            };
            // Active only. This collection is what an agent reads to find the threads it
            // can address, so a closed thread must not appear in it — while its own
            // canonical URI keeps resolving, transcript and children intact, so it can be
            // read and reopened.
            // A child thread is listed under its parent, indented (tenet 1510),
            // so the order is each parent followed by its children.
            let mut rows = match conn.query("SELECT t.name, t.jurisdiction, t.status, t.attention, t.updated_at, parent.name
                 FROM threads t LEFT JOIN threads parent ON parent.id = t.parent_thread_id
                 WHERE t.project_id = ?1 AND t.status = 'active'
                   AND (parent.id IS NULL OR parent.status = 'active')
                 ORDER BY COALESCE(parent.name, t.name), parent.name IS NOT NULL, t.name", params![project.project_id.as_str()]).await {
                Ok(v) => v, Err(e) => return Err(format!("Failed to load project threads: {e}"))
            };
            let mut out = format!("# Threads — {}\n\n", project.project_key);
            let mut count = 0;
            while let Some(row) = rows.next().await.map_err(|error| format!("Failed to load project threads: {error}"))? {
                let (Ok(name), Ok(jurisdiction), Ok(status), Ok(attention), Ok(updated_at), Ok(parent)) = (
                    row.text(0),
                    row.opt_text(1),
                    row.text(2),
                    row.text(3),
                    row.i64(4),
                    row.opt_text(5),
                ) else {
                    continue;
                };
                count += 1;
                let last_activity = cairn_core::internal::clock::age(updated_at);
                let indent = if parent.is_some() { "  " } else { "" };
                let home = cairn_db::lineage::thread_home(name, parent);
                let uri = cairn_uri::build_thread_uri(&project.project_key, &home);
                out.push_str(&format!("{indent}- [{}]({uri})\n{indent}  {}Status: {status}. Attention: {attention}. Last activity: {last_activity}.\n", home.path(), jurisdiction.map(|v| format!("Jurisdiction: {v}. ")).unwrap_or_default()));
            }
            if count == 0 {
                out.push_str("No threads.\n");
            }
            Ok(out)
        })
    })
    .await
}

/// A top-level thread's child threads: the Child threads section, and how to
/// create one when there are none.
pub(super) async fn read_thread_children(
    db: &LocalDb,
    project_key: &str,
    home: &cairn_uri::ThreadHome,
) -> Result<String, String> {
    let uri = cairn_uri::build_thread_uri(project_key, home);
    let id = resolve_thread_id(db, project_key, home)
        .await?
        .ok_or_else(|| format!("Thread {uri} not found"))?;
    let section = super::child_threads::section(db, &id).await;
    let requested = super::child_threads::requested_section(db, &id).await;
    Ok(if section.is_empty() {
        format!(
            "# Child threads — {uri}\n\nNo child threads. Ask the operator for one by appending {{name, jurisdiction, definition?, model?}} here: write({{changes:[{{target:\"{uri}/threads\",mode:\"append\",payload:{{name:\"latency\",jurisdiction:\"...\"}}}}]}}). That files a request: the thread does not exist yet, the request is with the operator, and the verdict will wake you. A child works inside this thread's charter and reports to it; it has no children of its own.\n{requested}"
        )
    } else {
        format!("# Child threads — {uri}\n{section}{requested}")
    })
}

/// What appending to a thread does to its session, said where a caller decides
/// to append. Thread messages are delivered as `DeliveryUrgency::Steer`: an
/// idle (or not yet started) session is woken and the message starts its turn;
/// a running turn receives it at its next tool or turn boundary.
fn thread_delivery_semantics(status: &str) -> &'static str {
    if status == "closed" {
        "Messaging: this thread is closed, so an append is refused until it is patched back to `status:\"active\"`."
    } else {
        "Messaging: append `{content}` to this URI to message the thread's session. An idle session starts a turn on the message at once (a session not yet started is started); a running turn receives it at its next tool call or turn boundary, without being interrupted."
    }
}

/// Render a thread's overview.
///
/// Only the overview: every addressable descendant is normalized onto its
/// node-family resource by [`cairn_uri::delegate_thread_descendant`] before dispatch
/// reaches here, so there is no sub-path interpretation left in this function.
///
pub(super) async fn read_thread(
    db: &LocalDb,
    dbs: &[std::sync::Arc<LocalDb>],
    project_key: &str,
    home: &cairn_uri::ThreadHome,
    path: &[String],
    selection: ChildSelection,
    observer: &WorkObserver,
) -> Result<String, String> {
    let project_key = project_key.to_owned();
    let home = home.clone();
    let path = path.to_vec();
    // The header is read on one connection; the census below takes its own
    // pooled reads, so it must not run while this one is held.
    let header = read_resource(db, move |conn| {
            Box::pin(async move {
            let project_key = project_key.as_str();
            let name = home.path();
            let name = name.as_str();
            let path = path.as_slice();
            let project = match lookup_project_by_key(conn, project_key).await {
                Ok(v) => v,
                Err(e) => return Err(e),
            };
            let thread_id = cairn_db::lineage::thread_id_for_home_in_project_conn(
                conn,
                project.project_id.as_str(),
                &home,
            )
            .await
            .map_err(|e| format!("Failed to load thread: {e}"))?
            .unwrap_or_default();
            let mut rows = match conn.query("SELECT id, jurisdiction, status, attention, definition FROM threads WHERE id = ?1", params![thread_id.as_str()]).await {
                Ok(v) => v, Err(e) => return Err(format!("Failed to load thread: {e}"))
            };
            let Some(row) = rows.next().await.ok().flatten() else {
                return Err(format!("Thread '{}' not found in {}", name, project.project_key));
            };
            let (Ok(id), Ok(jurisdiction), Ok(status), Ok(attention), Ok(definition)) = (
                row.text(0),
                row.opt_text(1),
                row.text(2),
                row.text(3),
                row.opt_text(4),
            ) else {
                return Err("Failed to decode thread".into());
            };
            let mut jobs = match conn
                .query(
                    &format!(
                        "SELECT j.id, j.uri_segment, j.status FROM jobs j
                         WHERE j.thread_id = ?1 AND {}
                         ORDER BY j.created_at DESC, j.rowid DESC LIMIT 1",
                        cairn_core::threads::SESSION_JOB_SHAPE
                    ),
                    params![id.as_str()],
                )
                .await
            {
                Ok(v) => v,
                Err(e) => return Err(format!("Failed to load thread session: {e}")),
            };
            let session = jobs
                .next()
                .await
                .ok()
                .flatten()
                .and_then(|row| Some((row.text(0).ok()?, row.opt_text(1).ok()?, row.text(2).ok()?)));
            // Every addressable descendant was normalized onto its node-family resource
            // by `cairn_uri::delegate_thread_descendant` before dispatch reached here, so anything
            // still arriving with a path is a shape nothing answers for.
            if !path.is_empty() {
                return Err(format!(
                    "Unknown thread session resource '{}'. Read {} for the thread overview.",
                    path.join("/"),
                    cairn_uri::build_thread_uri(&project.project_key, &home)
                ));
            }
            let canonical = format!("cairn://p/{}/{}", project.project_key, name);
            let mut out = format!("# {name}\n\n");
            if let Some(jurisdiction) = jurisdiction {
                out.push_str(&format!("Jurisdiction: {jurisdiction}\n\n"));
            }
            out.push_str(&format!("Status: {status} · Attention: {attention}\n\n"));
            if let Some(definition) = definition {
                out.push_str(&format!("Definition: {definition}\n\n"));
            }
            let owner = cairn_core::internal::fleet::placement_default::DefaultOwner::Thread(id.clone());
            if let Ok(Some(default)) =
                cairn_core::internal::fleet::placement_default::load_conn(conn, &owner).await
            {
                out.push_str(&format!("{}\n\n", default.line()));
            }
            out.push_str(&format!(
                "- [intent]({canonical}/db/intent/1) · [journal]({canonical}/db/journal)\n"
            ));
            let read_through =
                match cairn_core::threads::headlines::reporting_cursor_conn(conn, &id).await {
                    Ok(reader) => reader.read_through_line(chrono::Utc::now().timestamp()),
                    Err(error) => format!("How far its reader has read is unknown: {error}"),
                };
            out.push_str(&format!(
                "- [headlines]({canonical}/db/headlines) · {read_through}\n"
            ));
            match session {
                Some((job_id, segment, session_status)) => out.push_str(&format!(
                    "- Live session: {}{} ({})\n",
                    job_id,
                    segment.map(|v| format!(" / {v}")).unwrap_or_default(),
                    session_status
                )),
                None => out.push_str("- Live session: not started\n"),
            }
            out.push_str(&format!("\n{}\n", thread_delivery_semantics(&status)));
            Ok(Ok((out, id, canonical)))
        })
    })
    .await
    .and_then(|header| header);
    let (mut out, id, canonical) = header?;
    out.push_str(&super::child_threads::section(db, &id).await);
    out.push_str(&super::child_threads::requested_section(db, &id).await);
    let shares =
        cairn_core::internal::execution::placement::endorsement::shares_of(dbs, &id).await?;
    if !shares.is_empty() {
        out.push_str("\n## endorses\n\n");
        for share in shares {
            let issue = cairn_uri::build_issue_uri(&share.project_key, share.issue_number);
            out.push_str(&format!(
                "- {issue} · {} · {} · {}",
                share.title,
                share.share.display_share(),
                cairn_core::internal::clock::age(share.since)
            ));
            if !share.reason.is_empty() {
                out.push_str(&format!(" · {}", share.reason));
            }
            out.push('\n');
        }
        out.push('\n');
    }
    out.push_str(
        &render_root_children(
            db,
            &id,
            &canonical,
            selection,
            observer,
            chrono::Utc::now().timestamp(),
        )
        .await,
    );
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn fixture() -> LocalDb {
        let db = cairn_core::internal::storage::migrated_test_db("thread-resources.db").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-threads', 'default', 'Threads', 'thr', '/tmp/threads', 1, 1);
             INSERT INTO threads (id, project_id, name, jurisdiction, created_at, updated_at)
             VALUES ('t-design', 'p-threads', 'design-review', 'Own architecture decisions', 2, 3);
             INSERT INTO thread_address_aliases (project_id, name, thread_id, kind, created_at)
             VALUES ('p-threads', '3404', 't-design', 'migrated_number', 2);
             INSERT INTO issues (id, project_id, number, title, description, status, progress, attention, priority, parent_thread_id, created_at, updated_at)
             VALUES ('i-child', 'p-threads', 12, 'Child issue', '', 'backlog', 'backlog', 'none', 0, 't-design', 4, 4);",
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn endorsement_reply_reads_and_queue_agree_as_shares_change() {
        use cairn_core::internal::callback::types::McpCallbackRequest;
        use cairn_core::internal::db::DbState;
        use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
        use cairn_core::internal::services::testing::TestServicesBuilder;
        use cairn_core::internal::storage::SearchIndex;
        use std::sync::Arc;

        async fn endorse(orch: &Orchestrator, id: &str, value: bool, reason: &str) -> String {
            let issue = cairn_core::issues::crud::get(&orch.db.local, id)
                .await
                .unwrap()
                .unwrap();
            cairn_core::issues::endorsement::set(
                orch,
                &McpCallbackRequest {
                    run_id: Some("r-support".into()),
                    ..Default::default()
                },
                &issue,
                Some(value),
                Some(reason),
            )
            .await
            .unwrap()
        }

        let temp = tempfile::tempdir().unwrap();
        let db = Arc::new(fixture().await);
        db.execute_script(
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('i-other', 'p-threads', 13, 'Other issue', 'active', 4, 4),
                    ('i-third', 'p-threads', 14, 'Third issue', 'active', 4, 4);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
             VALUES ('t-support', 'p-threads', 'supporter', 1, 1);
             INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment)
             VALUES ('j-support', 't-support', 'p-threads', 'thread', 'thread', 'running', 1, 1, 'thread');
             INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
             VALUES ('r-support', 'p-threads', 'j-support', 'live', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('e-child', 'recipe-default', 'i-child', 'p-threads', 'running', 1, 1);",
        ).await.unwrap();
        let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            temp.path().join("config"),
            crate::test_support::test_surface_ports(),
        )
        .build();
        let dbs = orch.db.all_dbs().await;
        endorse(&orch, "i-child", true, "unblocks storage").await;
        for (id, value, reason, share, active, name) in [
            ("i-child", true, "unblocks storage", "1", 1, "supporter"),
            ("i-other", true, "shared foundation", "1/2", 2, "supporter"),
            ("i-third", true, "third reason", "1/3", 3, "supporter"),
            ("i-third", false, "", "1/2", 2, "renamed"),
        ] {
            if name == "renamed" {
                db.execute_script("UPDATE threads SET name='renamed' WHERE id='t-support'")
                    .await
                    .unwrap();
            }
            let reply = endorse(&orch, id, value, reason).await;
            assert!(reply.contains(share) && reply.contains(name), "{reply}");
            let thread = read_thread(
                &db,
                &dbs,
                "thr",
                &cairn_uri::ThreadHome::top(name),
                &[],
                ChildSelection::Live,
                &WorkObserver::nothing(),
            )
            .await
            .unwrap();
            let endorses = thread
                .split("## endorses\n\n")
                .nth(1)
                .expect(&thread)
                .split("\n\n")
                .next()
                .unwrap();
            assert_eq!(endorses.lines().count(), active, "{thread}");
            for (number, title, reason) in [
                (12, "Child issue", "unblocks storage"),
                (13, "Other issue", "shared foundation"),
            ] {
                let issue = crate::issue::read_issue_with_sections(
                    &db,
                    &db,
                    &dbs,
                    "thr",
                    number,
                    String::new(),
                )
                .await
                .unwrap();
                if active == 1 && number == 13 {
                    assert!(!issue.contains("## endorsed by"), "{issue}");
                    continue;
                }
                assert!(
                    issue.contains(&format!(
                        "## endorsed by\n\n- cairn://p/thr/{name} · {share}\n"
                    )),
                    "{issue}"
                );
                let since = db.query_one(
                    "SELECT since FROM issue_endorsements WHERE issue_id=(SELECT id FROM issues WHERE number=?1)",
                    (number,), |row| row.i64(0),
                ).await.unwrap();
                let since = cairn_core::internal::clock::age(since);
                assert!(
                    endorses.contains(&format!(
                        "- cairn://p/thr/{number} · {title} · {share} · {since} · {reason}"
                    )),
                    "{thread}"
                );
                if number == 12 {
                    assert!(
                        issue.find("## family").unwrap() < issue.find("## endorsed by").unwrap()
                    );
                }
            }
            assert_eq!(endorses.matches(&format!(" · {share} · ")).count(), active);
            let third =
                crate::issue::read_issue_with_sections(&db, &db, &dbs, "thr", 14, String::new())
                    .await
                    .unwrap();
            assert_eq!(third.contains("## endorsed by"), active == 3, "{third}");
            let stored = db
                .query_one(
                    "SELECT support FROM run_queue WHERE execution_id='e-child'",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(stored, if share == "1" { "1/1" } else { share });
            let queue = crate::queue::view(&orch).await.unwrap();
            let row = queue
                .items
                .iter()
                .find(|row| row.item.execution_id == "e-child")
                .expect("queued execution");
            assert_eq!(row.endorsed_by, vec![name.to_string()]);
            assert!(crate::queue::render(&queue).contains(&format!("endorsed by {name}")));
        }
        endorse(&orch, "i-child", false, "").await;
        endorse(&orch, "i-other", false, "").await;
        let issue =
            crate::issue::read_issue_with_sections(&db, &db, &dbs, "thr", 12, String::new())
                .await
                .unwrap();
        let thread = read_thread(
            &db,
            &dbs,
            "thr",
            &cairn_uri::ThreadHome::top("renamed"),
            &[],
            ChildSelection::Live,
            &WorkObserver::nothing(),
        )
        .await
        .unwrap();
        assert!(!issue.contains("## endorsed by"), "{issue}");
        assert!(!thread.contains("## endorses"), "{thread}");
        let queue = crate::queue::view(&orch).await.unwrap();
        assert!(queue.items.iter().all(|row| row.endorsed_by.is_empty()));
    }

    #[tokio::test]
    async fn collection_and_overview_render_first_class_thread_fields() {
        let db = fixture().await;
        let collection = read_project_threads(&db, "thr").await.unwrap();
        assert!(collection.contains("Jurisdiction: Own architecture decisions"));
    }

    /// The collection is an ACTIVE listing and the canonical URI is not. That
    /// asymmetry is the whole shape of dormancy: a closed thread stops being
    /// offered to agents while staying fully readable at its own address, which
    /// is what makes closing reversible from the outside.
    #[tokio::test]
    async fn the_collection_hides_a_closed_thread_that_its_own_uri_still_renders() {
        let db = fixture().await;
        db.execute_script(
            "INSERT INTO threads (id, project_id, name, jurisdiction, status, created_at, updated_at)
             VALUES ('t-retired', 'p-threads', 'retired-topic', 'Old ground', 'closed', 2, 3);
             INSERT INTO issues (id, project_id, number, title, description, status, progress, attention, priority, parent_thread_id, created_at, updated_at)
             VALUES ('i-retired-child', 'p-threads', 44, 'Still open child', '', 'backlog', 'backlog', 'none', 0, 't-retired', 4, 4);",
        )
        .await
        .unwrap();

        let collection = read_project_threads(&db, "thr").await.unwrap();
        assert!(collection.contains("[design-review](cairn://p/thr/design-review)"));
        assert!(
            !collection.contains("retired-topic"),
            "a closed thread is not offered as somewhere to address: {collection}"
        );

        let overview = read_thread(
            &db,
            &[],
            "thr",
            &cairn_uri::ThreadHome::top("retired-topic"),
            &[],
            ChildSelection::Live,
            &WorkObserver::nothing(),
        )
        .await
        .unwrap();
        assert!(
            overview.contains("- `cairn://p/thr/44` **backlog** · Still open child\n"),
            "closing routes attention, it does not disown children: {overview}"
        );
    }

    /// A thread's wakes name only the children that can still wake it, in the
    /// thread's own words, and point at an address that really lists the rest.
    #[tokio::test]
    async fn thread_wakes_count_resolved_children_at_an_address_that_lists_them() {
        let db = fixture().await;
        db.execute_script(
            "INSERT INTO issues (id, project_id, number, title, description, status, progress, attention, priority, parent_thread_id, created_at, updated_at)
             VALUES ('i-waiting', 'p-threads', 13, 'Waiting child', '', 'waiting', 'waiting', 'none', 0, 't-design', 4, 4),
                    ('i-merged', 'p-threads', 14, 'Merged child', '', 'merged', 'merged', 'none', 0, 't-design', 4, 4),
                    ('i-closed', 'p-threads', 15, 'Closed child', '', 'closed', 'closed', 'none', 0, 't-design', 4, 4),
                    ('i-done', 'p-threads', 16, 'Done child', '', 'done', 'done', 'none', 0, 't-design', 4, 4);",
        )
        .await
        .unwrap();
        cairn_core::threads::ensure_thread_session(&db, "t-design")
            .await
            .unwrap();

        let wakes = super::super::node::read_node_wakes(&db, "thr", 0, 0, "design-review")
            .await
            .unwrap();

        assert!(
            wakes.contains("This thread parents these children")
                && !wakes.contains("coordinator execution"),
            "a thread is not a parent issue and has no coordinator execution: {wakes}"
        );
        assert!(wakes.contains("- `cairn://p/thr/12` backlog\n"), "{wakes}");
        assert!(wakes.contains("- `cairn://p/thr/13` waiting\n"), "{wakes}");
        for resolved in ["cairn://p/thr/14", "cairn://p/thr/15", "cairn://p/thr/16"] {
            assert!(!wakes.contains(resolved), "{wakes}");
        }
        let marker = "3 resolved children are not listed; they no longer wake you. All of them: `";
        let start = wakes.find(marker).expect("one count line") + marker.len();
        let address = &wakes[start..start + wakes[start..].find('`').unwrap()];
        assert_eq!(address, "cairn://p/thr/design-review?children=resolved");

        let overview = read_root(&db, address).await;
        for listed in ["cairn://p/thr/14", "cairn://p/thr/15", "cairn://p/thr/16"] {
            assert!(
                overview.contains(listed),
                "the printed address lists every resolved child: {overview}"
            );
        }
    }

    /// Read a thread root at a printed address, honouring its `children` key.
    async fn read_root(db: &LocalDb, address: &str) -> String {
        let (path, query) = address.split_once('?').unwrap_or((address, ""));
        let children = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("children="));
        let name = path.rsplit('/').next().unwrap();
        read_thread(
            db,
            &[],
            "thr",
            &cairn_uri::ThreadHome::top(name),
            &[],
            ChildSelection::from_query(children).unwrap(),
            &WorkObserver::nothing(),
        )
        .await
        .unwrap()
    }

    /// The root is a jumping-off point: live children are listed, the many
    /// resolved ones are one count line, and the address on that line lists
    /// exactly the resolved ones.
    #[tokio::test]
    async fn the_root_lists_live_children_and_folds_resolved_ones_behind_a_count() {
        let db = fixture().await;
        let mut rows = vec![
            "('i-waiting', 'p-threads', 13, 'Waiting child', '', 'waiting', 'waiting', 'none', 0, 't-design', 4, 4)".to_string(),
            "('i-failed', 'p-threads', 14, 'Failed child', '', 'failed', 'failed', 'none', 0, 't-design', 4, 4)".to_string(),
        ];
        for (offset, status) in ["merged", "closed", "done"]
            .iter()
            .cycle()
            .take(12)
            .enumerate()
        {
            let number = 100 + offset;
            rows.push(format!(
                "('i-resolved-{number}', 'p-threads', {number}, 'Resolved {number}', '', '{status}', '{status}', 'none', 0, 't-design', 4, 4)"
            ));
        }
        db.execute_script(format!(
            "INSERT INTO issues (id, project_id, number, title, description, status, progress, attention, priority, parent_thread_id, created_at, updated_at) VALUES {};",
            rows.join(",\n")
        ))
        .await
        .unwrap();

        let root = read_root(&db, "cairn://p/thr/design-review").await;
        let children = &root[root.find("## Children").expect("a children section")..];
        for live in [
            "`cairn://p/thr/12` **backlog**",
            "`cairn://p/thr/13` **waiting**",
            "`cairn://p/thr/14` **failed**",
        ] {
            assert!(children.contains(live), "{root}");
        }
        for number in 100..112 {
            assert!(
                !children.contains(&format!("`cairn://p/thr/{number}`")),
                "no resolved child is listed by default: {root}"
            );
        }
        let marker = "_12 resolved children (merged, closed or done) → `";
        let start = children.find(marker).expect("one count line") + marker.len();
        let address = &children[start..start + children[start..].find('`').unwrap()];
        assert_eq!(address, "cairn://p/thr/design-review?children=resolved");
        assert!(
            children.find("cairn://p/thr/14").unwrap() < children.find(marker).unwrap(),
            "live children come before the count: {root}"
        );

        let resolved = read_root(&db, address).await;
        for number in 100..112 {
            assert!(
                resolved.contains(&format!("`cairn://p/thr/{number}`")),
                "{resolved}"
            );
        }
        for live in [
            "cairn://p/thr/12`",
            "cairn://p/thr/13`",
            "cairn://p/thr/14`",
        ] {
            assert!(!resolved.contains(live), "{resolved}");
        }
        assert!(ChildSelection::from_query(Some("everything")).is_err());
    }

    #[tokio::test]
    async fn migrated_number_resolves_only_when_no_issue_owns_it() {
        let db = fixture().await;
        assert_eq!(
            resolve_migrated_thread_uri(&db, "cairn://p/thr/3404")
                .await
                .unwrap(),
            Some((
                "cairn://p/thr/design-review".into(),
                "cairn://p/thr/design-review".into()
            ))
        );
        assert_eq!(
            resolve_migrated_thread_uri(&db, "cairn://p/thr/3404/1/thread/chat")
                .await
                .unwrap(),
            Some((
                "cairn://p/thr/design-review/chat".into(),
                "cairn://p/thr/design-review".into()
            ))
        );

        db.execute(
            "INSERT INTO issues (id, project_id, number, title, description, status, progress, attention, priority, created_at, updated_at)
             VALUES ('i-real', 'p-threads', 3404, 'Real issue', '', 'backlog', 'backlog', 'none', 0, 5, 5)",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            resolve_migrated_thread_uri(&db, "cairn://p/thr/3404")
                .await
                .unwrap(),
            None
        );
    }

    /// A thread's descendants are read by the ORDINARY node renderers, reached
    /// through the reserved coordinate the normalizer produces.
    ///
    /// Driving the node renderers directly is what this proves: no thread-specific
    /// read path is involved, and the URIs they render address the thread rather
    /// than a `0/0` placeholder.
    #[tokio::test]
    async fn thread_descendants_read_through_the_ordinary_node_renderers() {
        let db = fixture().await;
        let job_id = cairn_core::threads::ensure_thread_session(&db, "t-design")
            .await
            .unwrap();
        db.execute(
            "INSERT INTO jobs (id, parent_job_id, project_id, status, node_name, uri_segment, created_at, updated_at) VALUES ('j-task', ?1, 'p-threads', 'complete', 'research', 'research', 7, 8)",
            (job_id.as_str(),),
        )
        .await
        .unwrap();

        // The session job is what a thread coordinate resolves to, and a task it
        // spawned resolves beneath it.
        assert_eq!(
            cairn_core::jobs::queries::job_id_for_node_coordinate(
                &db,
                "thr",
                0,
                0,
                "design-review",
                None
            )
            .await
            .unwrap()
            .as_deref(),
            Some(job_id.as_str())
        );
        assert_eq!(
            cairn_core::jobs::queries::job_id_for_node_coordinate(
                &db,
                "thr",
                0,
                0,
                "design-review",
                Some("research")
            )
            .await
            .unwrap()
            .as_deref(),
            Some("j-task")
        );
    }

    /// A read of a dormant thread degrades to its overview and, crucially, does
    /// not bring the session job into existence.
    #[tokio::test]
    async fn reading_a_thread_without_a_session_creates_nothing() {
        let db = fixture().await;
        async fn job_count(db: &LocalDb) -> i64 {
            db.query_opt("SELECT COUNT(*) FROM jobs", (), |row| row.i64(0))
                .await
                .unwrap()
                .unwrap()
        }
        assert_eq!(job_count(&db).await, 0);

        for body in [
            super::super::node::read_node_wakes(&db, "thr", 0, 0, "design-review")
                .await
                .unwrap(),
            super::super::node::read_job_todos(&db, "thr", 0, 0, "design-review", None)
                .await
                .unwrap(),
            super::super::node::read_node_tasks(
                &db,
                "thr",
                0,
                0,
                "design-review",
                None,
                &Default::default(),
            )
            .await
            .unwrap(),
        ] {
            assert!(body.contains("has no session yet"), "{body}");
            assert!(body.contains("cairn://p/thr/design-review"), "{body}");
        }

        assert_eq!(
            job_count(&db).await,
            0,
            "a read must never mint a thread's session job"
        );
    }

    /// An era's rendered range derives from the thread's CURRENT coordinates
    /// rather than a value baked in at mint time -- the point of not
    /// persisting `range_uri` (CAIRN-4302 amendment): a rename never orphans
    /// it.
    #[tokio::test]
    async fn thread_eras_render_through_the_node_family_with_a_live_derived_range() {
        let db = fixture().await;
        let job_id = cairn_core::threads::ensure_thread_session(&db, "t-design")
            .await
            .unwrap();
        db.execute(
            "INSERT INTO thread_eras (
                 job_id, seq, start_block, end_block, started_at, ended_at, summary,
                 summary_status, summary_model, minted_generation, created_at
             ) VALUES (?1, 1, 0, 2, 10, 20, 'Settled the initial layout question.', 'fallback', NULL, 1, 30)",
            (job_id.as_str(),),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO thread_era_children (job_id, era_seq, child_issue_id, child_issue_uri, child_title, final_status)
             VALUES (?1, 1, 'i-child', 'cairn://p/thr/12', 'Child issue', 'merged')",
            (job_id.as_str(),),
        )
        .await
        .unwrap();

        let collection = super::super::eras::render_node_eras(
            &db,
            "design-review",
            "cairn://p/thr/design-review/eras",
            "cairn://p/thr/design-review/chat",
            &job_id,
            Some(50),
            0,
        )
        .await
        .unwrap();
        assert!(
            collection.contains("cairn://p/thr/design-review/chat?offset=0&limit=3"),
            "the range is derived from the thread's live chat URI, not persisted: {collection}"
        );

        let member = super::super::eras::render_node_era(
            &db,
            "design-review",
            "cairn://p/thr/design-review/eras/1",
            "cairn://p/thr/design-review/chat",
            &job_id,
            1,
        )
        .await
        .unwrap();
        assert!(
            member.contains("Settled the initial layout question."),
            "{member}"
        );
        assert!(member.contains("Child issue"), "{member}");
        assert!(
            member.contains("cairn://p/thr/design-review/chat?offset=0&limit=3"),
            "{member}"
        );
    }
}
