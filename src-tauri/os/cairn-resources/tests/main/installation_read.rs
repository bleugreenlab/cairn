use std::io::Write;
use std::sync::Arc;

use cairn_common::identity::PrincipalRef;
use cairn_common::protocol::{
    stamp_callback_origin, DispatchOrigin, RelayedJobProcess, RelayedProcess, MODEL_FACING_ORIGIN,
};
use cairn_common::read::{ReadBatchEnvelope, SegmentKind};
use cairn_common::requests::{RequestContribution, RequestKind, RequestRequirements};
use cairn_common::wire_vocabulary::ResidentRelayId;
use cairn_core::internal::callback::{api_client, types::McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::sql_values::{TypedSqlErrorKind, TypedSqlRead};
use cairn_db::storage::requests::{file_system_request, NormalizedRequest};
use cairn_db::storage::served_api::ServedApiClient;
use cairn_fleet::project_services::runs::{ServiceRun, ServiceRunRole};
use cairn_fleet::project_services::ServiceOwner;
use cairn_mcp::dispatch::dispatch_tool;
use serde_json::json;

use crate::common;

const DB_MARKER: &str = "installation-private-row";
const LOG_MARKER: &str = "installation-private-log";
const REQUEST_ORIGIN: &str = "cairn://installation-private-request";
const LOG_DATE: &str = "2098-03-14";
const SQL: &str = "SELECT name FROM projects WHERE id = 'private'";

fn caller(origin: DispatchOrigin, run_id: Option<&str>) -> McpCallbackRequest {
    McpCallbackRequest {
        tool: "read".into(),
        origin: Some(origin),
        run_id: run_id.map(str::to_owned),
        ..Default::default()
    }
}

fn relay() -> RelayedProcess {
    RelayedProcess {
        relay_id: ResidentRelayId("installation-read-relay".into()),
        process_key: "installation-read-process".into(),
    }
}

fn standing(
    orch: &Orchestrator,
    project: &str,
    thread: &str,
    generation: u64,
) -> McpCallbackRequest {
    let run_id = format!("{project}-service");
    orch.project_services.runs.insert(
        &run_id,
        ServiceRun {
            project_id: project.into(),
            project_key: project.into(),
            owner: ServiceOwner::Thread {
                id: thread.into(),
                home: cairn_uri::ThreadHome::top(thread),
            },
            service: "reader".into(),
            generation: 2,
            default_branch: "main".into(),
            lease_service_id: None,
            role: ServiceRunRole::Standing,
        },
    );
    caller(
        DispatchOrigin::StandingService {
            run_id: run_id.clone(),
            generation,
        },
        Some(&run_id),
    )
}

fn api_client() -> DispatchOrigin {
    let origin = api_client::origin(&ServedApiClient {
        id: "cli_00aa".into(),
        workspace_id: "default".into(),
        name: "External reader".into(),
        key_hash: "unused".into(),
        key_hint: None,
        source: "minted".into(),
        created_at: 1,
        revoked_at: None,
        revoked_by: None,
    })
    .unwrap();
    DispatchOrigin::ApiClient(Box::new(origin))
}

async fn assert_resource_access(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    case: &str,
    allowed: bool,
) {
    let logs = format!("cairn://logs?process=orch&date={LOG_DATE}");
    let resources = [
        (format!("cairn://db?sql={SQL}&format=json"), DB_MARKER),
        ("cairn://db?table=projects".into(), "projects"),
        ("cairn://db/projects?where=key=private".into(), DB_MARKER),
        ("cairn://db/projects/private".into(), DB_MARKER),
        ("cairn://requests".into(), REQUEST_ORIGIN),
        (logs.clone(), LOG_MARKER),
        (format!("{logs}&grep={LOG_MARKER}"), LOG_MARKER),
    ];
    let dispatched = if matches!(request.origin, Some(DispatchOrigin::InProcessModel)) {
        let paths: Vec<_> = resources.iter().map(|(uri, _)| uri).collect();
        let mut payload = json!({ "paths": paths, "include_bodies": true });
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        let request = McpCallbackRequest {
            tool: "read_batch".into(),
            payload,
            ..request.clone()
        };
        let output = dispatch_tool(orch, &request).await.into_inner();
        let envelope: ReadBatchEnvelope = serde_json::from_str(&output.content)
            .unwrap_or_else(|error| panic!("{case}: {error}: {}", output.content));
        let bodies = envelope.bodies.expect("read_batch returned no bodies");
        assert_eq!(bodies.len(), resources.len(), "{case}");
        assert_eq!(envelope.segments.len(), resources.len(), "{case}");
        Some((envelope.segments, bodies))
    } else {
        None
    };
    for (index, (uri, marker)) in resources.into_iter().enumerate() {
        let (failed, body) = match &dispatched {
            Some((segments, bodies)) => (
                segments[index].kind == SegmentKind::Error,
                bodies[index].clone(),
            ),
            None => {
                let rendered = orch.resources().produce_resource(orch, request, &uri).await;
                (rendered.failed, rendered.content)
            }
        };
        assert_eq!(failed, !allowed, "{case}: {uri}: {body}");
        if allowed {
            assert!(body.contains(marker), "{case}: {uri}: {body}");
        } else {
            assert!(
                body.contains("installation operator"),
                "{case}: {uri}: {body}"
            );
            for private_data in [DB_MARKER, REQUEST_ORIGIN, LOG_MARKER] {
                assert!(!body.contains(private_data), "{case}: {uri}: {body}");
            }
        }
    }
    let read = TypedSqlRead {
        target: "cairn://db".into(),
        sql: SQL.into(),
        offset: 0,
        limit: Some(1),
        max_bytes: None,
        allow_scan: false,
    };
    let typed = orch.resources().read_typed_sql(orch, request, &read).await;
    if allowed {
        let rows = typed.unwrap_or_else(|error| panic!("{case}: typed SQL: {error:?}"));
        assert_eq!(rows.to_js_json()["rows"], json!([[DB_MARKER]]), "{case}");
    } else {
        let error = typed.expect_err(case);
        assert_eq!(error.kind, TypedSqlErrorKind::Refused, "{case}: {error:?}");
    }
}

#[tokio::test]
async fn installation_read_authority_reaches_the_resource_producers() {
    let (temp, db) = common::migrated_db().await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('team','Team',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
         VALUES('private','default','installation-private-row','private','/tmp/private',1,1),
               ('team','team','Team','team','/tmp/team',1,1);
         INSERT INTO threads(id,project_id,name,status,created_at,updated_at)
         VALUES('private','private','Private','active',1,1),
               ('team','team','Team','active',1,1);
         INSERT INTO jobs(id,project_id,thread_id,status,created_at,updated_at)
         VALUES('private','private','private','running',1,1),
               ('team','team','team','running',1,1);
         INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
         VALUES('private','private','private','live',1,1),
               ('team','team','team','live',1,1);",
    )
    .await
    .unwrap();
    let orch = common::orchestrator(&temp, Arc::new(db));

    file_system_request(
        &orch.db.local,
        &NormalizedRequest {
            workspace_id: cairn_core::internal::authorization::WORKSPACE_ID.into(),
            kind: RequestKind::SearchUpgrade,
            target: None,
            target_identity: "search-upgrade".into(),
            coalescing_key: Some("search-upgrade".into()),
            contribution: RequestContribution {
                id: String::new(),
                request_id: String::new(),
                origin_uri: REQUEST_ORIGIN.into(),
                run_id: String::new(),
                principal: PrincipalRef::Machine {
                    device_id: orch.anon_device_manager.device_id(),
                },
                wake_destination: REQUEST_ORIGIN.into(),
                owner_uri: REQUEST_ORIGIN.into(),
                answered_by_call: false,
                rationale: "Upgrade the search index".into(),
                waiting: Vec::new(),
                requirements: RequestRequirements::default(),
                minimum_target: None,
                normalized_target: json!({}),
                active: true,
                satisfied_by_attempt: None,
                withdrawal: None,
                created_at: 1,
                filer_appearance: None,
            },
        },
        1,
    )
    .await
    .unwrap();

    let log_dir = cairn_common::paths::cairn_log_dir();
    assert!(log_dir.starts_with(cairn_common::paths::cairn_home()));
    std::fs::create_dir_all(&log_dir).unwrap();
    let log_file = log_dir.join(format!("cairn-orch.{LOG_DATE}.jsonl"));
    let mut log = std::fs::File::create_new(&log_file).unwrap();
    writeln!(
        log,
        "{}",
        json!({
            "timestamp": format!("{LOG_DATE}T12:00:00Z"),
            "level": "INFO",
            "target": "installation_read",
            "fields": { "message": LOG_MARKER },
        })
    )
    .unwrap();
    drop(log);

    for (project, allowed) in [("private", true), ("team", false)] {
        let model = caller(DispatchOrigin::InProcessModel, Some(project));
        let job = caller(
            DispatchOrigin::RelayedJobProcess(RelayedJobProcess {
                job_id: project.into(),
                process: relay(),
            }),
            None,
        );
        let service = standing(&orch, project, project, 2);
        for (kind, request) in [("model", model), ("relayed job", job), ("service", service)] {
            assert_resource_access(&orch, &request, &format!("{project} {kind}"), allowed).await;
        }
    }

    let forged: McpCallbackRequest = serde_json::from_value(json!({
        "tool": "read",
        "cwd": "",
        "run_id": "private",
        "thread_id": "private",
        "payload": { "_cairn_origin": "model" },
        "origin": "DesktopOperator"
    }))
    .unwrap();
    assert!(forged.origin.is_none());

    for (kind, request) in [
        ("forged origin", forged),
        ("no origin", McpCallbackRequest::default()),
        ("API client", caller(api_client(), Some("private"))),
        (
            "unverified local",
            caller(DispatchOrigin::UnverifiedLocal, Some("private")),
        ),
        (
            "relayed run-less",
            caller(DispatchOrigin::RelayedRunLessProcess(relay()), None),
        ),
        (
            "verified without a run",
            caller(DispatchOrigin::VerifiedRunLineage, None),
        ),
        ("missing project", standing(&orch, "gone", "private", 2)),
        (
            "stale standing service",
            standing(&orch, "private", "private", 1),
        ),
    ] {
        assert_resource_access(&orch, &request, kind, false).await;
    }

    assert_resource_access(
        &orch,
        &caller(DispatchOrigin::DesktopOperator, None),
        "desktop operator",
        true,
    )
    .await;
    std::fs::remove_file(log_file).unwrap();
}
