//! What a fact row's addressee URIs reach, for the recipient resolver.
//!
//! A row stores the URIs it names, never job ids. The index lane asks here
//! what each one is now: an issue (whose audience the resolver derives in the
//! issue's own database), a camp (whose census it reads in the camp's own
//! database), or a home (a node, a task, a thread) as its stable recipient.
//! The session that receives a delivery is resolved only at delivery, so a
//! thread that rotates sessions receives on the new one and a retired home
//! receives nothing.

use std::sync::Arc;

use cairn_attention::wakes::StableRecipient;
use cairn_uri::CairnResource;

use cairn_core_base::storage::LocalDb;

/// What one addressed URI reaches.
pub(crate) enum Addressed {
    /// An issue: its parent edge, subscriptions and camp, in its owning
    /// database.
    Issue { db: Arc<LocalDb>, uri: String },
    /// A camp: its members, in the camp's own project database, so a
    /// team camp is judged against its team project.
    Camp { db: Arc<LocalDb>, camp_id: String },
    /// A node, a sub-agent task or a thread: the recipient that home is.
    Home(StableRecipient),
    /// A citation, not a destination: a link says where to look, not who to
    /// tell, and routing it would wake a node for being mentioned in passing.
    Nothing,
}

/// What `uri` reaches now.
pub(crate) async fn addressed(
    dbs: &cairn_core_base::db::DbState,
    uri: &str,
) -> Result<Addressed, String> {
    let Some(resource) = cairn_uri::parse_uri(uri) else {
        return Ok(Addressed::Nothing);
    };
    match &resource {
        CairnResource::Issue { project, number } => Ok(Addressed::Issue {
            db: dbs.for_project(project).await,
            uri: cairn_uri::build_issue_uri(project, *number),
        }),
        CairnResource::ProjectCamp { project, slug } => {
            let db = dbs.for_project(project).await;
            let project_id = cairn_core_base::run_context::project_id_by_key(&db, project).await?;
            let slug = slug.clone();
            let camp = db
                .read(move |conn| {
                    let (project_id, slug) = (project_id.clone(), slug.clone());
                    Box::pin(async move {
                        cairn_db::storage::camps::camp_by_slug_conn(conn, &project_id, &slug).await
                    })
                })
                .await
                .map_err(|error| format!("Failed to resolve camp {uri}: {error}"))?;
            Ok(match camp {
                Some(camp) => Addressed::Camp {
                    db,
                    camp_id: camp.id,
                },
                None => Addressed::Nothing,
            })
        }
        // A node, a task or a thread's home; anything else resolves to no
        // home job, so it reaches nothing.
        _ => Ok(match home_recipient(&dbs.local, &resource).await? {
            Some(recipient) => Addressed::Home(recipient),
            None => Addressed::Nothing,
        }),
    }
}

/// The stable recipient a home URI names, if it names a home.
pub(crate) async fn home_recipient_for_uri(
    db: &LocalDb,
    uri: &str,
) -> Result<Option<StableRecipient>, String> {
    match cairn_uri::parse_uri(uri) {
        Some(resource) => home_recipient(db, &resource).await,
        None => Ok(None),
    }
}

async fn home_recipient(
    db: &LocalDb,
    resource: &CairnResource,
) -> Result<Option<StableRecipient>, String> {
    let Some(job_id) = home_job_for_resource(db, resource).await? else {
        return Ok(None);
    };
    cairn_attention::wakes::stable_recipient_for_job(db, &job_id)
        .await
        .map(Some)
}

/// Whether `resource` has the shape of a home: a node, a sub-agent task, a
/// thread, or one of a thread's tasks. Shape only, resolving no job, so a post
/// that names a home is addressed whether or not that home has a session yet,
/// and which session receives is still decided at delivery.
pub(crate) fn names_home(resource: &CairnResource) -> bool {
    match resource {
        CairnResource::Node { .. } | CairnResource::Task { .. } => true,
        resource => cairn_uri::thread_home_path(resource)
            .is_some_and(|(_, _, path)| thread_home_task(&path).is_some()),
    }
}

/// Which home a thread URI's sub-path names: `Some(None)` for the thread
/// itself, `Some(Some(task))` for one of its tasks, `None` for a deeper path,
/// which cites one of the thread's surfaces rather than a home.
fn thread_home_task(path: &[String]) -> Option<Option<&String>> {
    match path {
        [] => Some(None),
        [task, segment] if task == "task" => Some(Some(segment)),
        _ => None,
    }
}

/// A home URI's current job, through the canonical coordinate resolvers.
///
/// Threads resolve through their own helpers rather than the node coordinate so
/// the *newest* session wins after a rotation, which is the whole point of
/// resolving late.
async fn home_job_for_resource(
    db: &LocalDb,
    resource: &CairnResource,
) -> Result<Option<String>, String> {
    let resolved = match resource {
        CairnResource::Node {
            project,
            number,
            exec_seq,
            node_id,
        } => {
            cairn_core_base::jobs::queries::job_id_for_node_coordinate(
                db, project, *number, *exec_seq, node_id, None,
            )
            .await
        }
        CairnResource::Task {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => {
            cairn_core_base::jobs::queries::job_id_for_node_coordinate(
                db,
                project,
                *number,
                *exec_seq,
                node_id,
                Some(task_name),
            )
            .await
        }
        resource => {
            let Some((project, home, path)) = cairn_uri::thread_home_path(resource) else {
                return Ok(None);
            };
            let Some(task) = thread_home_task(&path) else {
                return Ok(None);
            };
            let task = task.cloned();
            db.read(move |conn| {
                let (project, home, task) = (project.clone(), home.clone(), task.clone());
                Box::pin(async move {
                    match task {
                        None => {
                            cairn_core_base::threads::address::session_job_id_by_home_conn(
                                conn, &project, &home,
                            )
                            .await
                        }
                        Some(task) => {
                            cairn_core_base::threads::address::task_job_id_by_home_conn(
                                conn, &project, &home, &task,
                            )
                            .await
                        }
                    }
                })
            })
            .await
        }
    };
    resolved.map_err(|error| format!("Failed to resolve an addressed home: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A child thread's address, and its task's, is a home that resolves to
    /// the child's own session; its parent's resolves to the parent's.
    #[tokio::test]
    async fn a_child_threads_address_is_its_own_home() {
        let db = cairn_core_base::storage::migrated_test_db("addressed-child.db").await;
        db.execute_batch(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','Cairn','cairn','/tmp/cairn',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('t','p','execution','active',1,1);",
        )
        .await
        .unwrap();
        let child = crate::threads::crud::create(
            &db,
            cairn_db::models::CreateThread {
                project_id: "p".into(),
                name: Some("latency".into()),
                jurisdiction: Some("Latency metrics".into()),
                definition: None,
                model: None,
                parent_thread_id: Some("t".into()),
            },
        )
        .await
        .unwrap();
        let parent_session = crate::threads::ensure_thread_session(&db, "t")
            .await
            .unwrap();
        let child_session = crate::threads::ensure_thread_session(&db, &child.id)
            .await
            .unwrap();
        let parse = |uri: &str| cairn_uri::parse_uri(uri).unwrap();
        for (uri, session) in [
            ("cairn://p/cairn/execution/latency", &child_session),
            ("cairn://p/cairn/execution", &parent_session),
        ] {
            assert!(names_home(&parse(uri)), "{uri}");
            assert_eq!(
                home_job_for_resource(&db, &parse(uri))
                    .await
                    .unwrap()
                    .as_ref(),
                Some(session),
                "{uri}"
            );
        }
        assert!(names_home(&parse(
            "cairn://p/cairn/execution/latency/task/explore"
        )));
        assert!(!names_home(&parse("cairn://p/cairn/execution/latency/db")));
    }
}
