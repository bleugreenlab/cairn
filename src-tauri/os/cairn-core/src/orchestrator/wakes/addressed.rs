use std::sync::Arc;

use cairn_attention::wakes::StableRecipient;
use cairn_uri::CairnResource;

use cairn_core_base::storage::LocalDb;

pub(crate) enum Addressed {
    Issue {
        db: Arc<LocalDb>,
        uri: String,
    },
    Project {
        db: Arc<LocalDb>,
        project_id: String,
    },
    Home(StableRecipient),
    Nothing,
}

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
        CairnResource::ProjectAll { project } => {
            let db = dbs.for_project(project).await;
            let project_id = cairn_core_base::run_context::project_id_by_key(&db, project).await?;
            Ok(Addressed::Project { db, project_id })
        }
        _ => Ok(match home_recipient(&dbs.local, &resource).await? {
            Some(recipient) => Addressed::Home(recipient),
            None => Addressed::Nothing,
        }),
    }
}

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

pub(crate) fn names_home(resource: &CairnResource) -> bool {
    match resource {
        CairnResource::Node { .. } | CairnResource::Task { .. } => true,
        resource => cairn_uri::thread_home_path(resource)
            .is_some_and(|(_, _, path)| thread_home_task(&path).is_some()),
    }
}

fn thread_home_task(path: &[String]) -> Option<Option<&String>> {
    match path {
        [] => Some(None),
        [task, segment] if task == "task" => Some(Some(segment)),
        _ => None,
    }
}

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
            ("cairn://p/cairn/t/execution/latency", &child_session),
            ("cairn://p/cairn/t/execution", &parent_session),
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
            "cairn://p/cairn/t/execution/latency/task/explore"
        )));
        assert!(!names_home(&parse(
            "cairn://p/cairn/t/execution/latency/db"
        )));
    }
}
