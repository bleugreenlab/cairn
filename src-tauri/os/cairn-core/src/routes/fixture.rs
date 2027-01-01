use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, LocalDb, SearchIndex};

pub const SQL: &str = "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','Cairn','cairn','/tmp/cairn',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',42,'Target','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('e','build','i','p','running',1,1);
         INSERT INTO jobs(id,execution_id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at) VALUES('writer','e','i','p','running','builder','builder',1,1);
         INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('t','p','ui','active',1,1);
         INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('watcher','t','p','running','thread',1,1);
         INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('watcher-run','watcher','running',1,1);";

pub async fn orchestrator(temp: &Path, routes: &[(&str, &str)]) -> (Orchestrator, Arc<LocalDb>) {
    orchestrator_with(temp, routes, TestServicesBuilder::new()).await
}

pub async fn orchestrator_with(
    temp: &Path,
    routes: &[(&str, &str)],
    services: TestServicesBuilder,
) -> (Orchestrator, Arc<LocalDb>) {
    orchestrator_with_ports(
        temp,
        routes,
        services,
        crate::surface_testing::surface_ports(),
    )
    .await
}

pub async fn orchestrator_with_ports(
    temp: &Path,
    routes: &[(&str, &str)],
    services: TestServicesBuilder,
    ports: crate::surface_ports::SurfacePorts,
) -> (Orchestrator, Arc<LocalDb>) {
    let config = temp.join("config");
    std::fs::create_dir_all(config.join("routes")).unwrap();
    for (name, body) in routes {
        std::fs::write(config.join(format!("routes/{name}.yaml")), body).unwrap();
    }
    let db = Arc::new(
        migrated_test_db(&format!(
            "fact-log-{}.db",
            temp.file_name().unwrap().to_string_lossy()
        ))
        .await,
    );
    db.execute_batch(SQL).await.unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(services.build()),
        config,
        ports,
    )
    .boot_at(0)
    .build();
    (orch, db)
}

pub async fn standing_triggers(db: &LocalDb, job: &str, triggers: &str) {
    let triggers: Vec<crate::routes::TriggerClause> = serde_json::from_str(triggers).unwrap();
    let job = job.to_string();
    db.write(move |conn| {
        let triggers = triggers.clone();
        let job = job.clone();
        Box::pin(async move {
            crate::orchestrator::wakes::rebuild_derived_thread_subscriptions_conn(
                conn, &job, &triggers,
            )
            .await
        })
    })
    .await
    .unwrap();
}

pub async fn agent_write(orch: &Orchestrator, db: &Arc<LocalDb>, job: &str, path: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    db.execute(
            "INSERT INTO file_changes(id,job_id,file_path,status,additions,deletions,previous_path,created_at) VALUES(?1,?2,?3,'modified',12,3,NULL,1)",
            (id.clone(), job.to_string(), path.to_string()),
        )
        .await
        .unwrap();
    crate::routes::file_changes::spawn_file_changed_mint(
        orch,
        db.clone(),
        crate::routes::file_changes::RecordedFileChange {
            id: id.clone(),
            job_id: job.to_string(),
            path: path.to_string(),
            previous_path: None,
            status: "modified".into(),
            additions: 12,
            deletions: 3,
        },
    );
    let identity = format!("file-change:{id}");
    for _ in 0..500 {
        if db
            .query_opt_i64(
                "SELECT 1 FROM fact_log WHERE identity = ?1",
                (identity.clone(),),
            )
            .await
            .unwrap()
            .is_some()
        {
            return id;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the file_changed fact for {path} was never minted");
}
