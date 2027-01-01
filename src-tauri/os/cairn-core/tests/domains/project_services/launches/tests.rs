use cairn_core::config::mcp_servers::FleetLaunchMark;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::project_services::launches::testing::record;
use cairn_core::internal::project_services::launches::{
    record_gateway_spawn, MachineServiceLaunch,
};
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use cairn_fleet::project_services::declaration::NativeLaunch;

async fn recorded(
    orch: &Orchestrator,
    service_key: &str,
) -> Vec<(String, String, String, Option<String>)> {
    orch.db
        .local
        .query_all(
            "SELECT path, source, confinement, session_id FROM machine_service_launches
              WHERE service_key = ?1 ORDER BY id DESC",
            params![service_key],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?)),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn each_launch_is_recorded_on_its_path() {
    let orch = cairn_core::internal::orchestrator::models::testing::seeded_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    let set_by = cairn_config::fleet::SetBy {
        kind: cairn_config::fleet::SetByKind::Agent,
        principal: "cairn://p/cairn/1/1/builder".to_string(),
        node_uri: Some("cairn://p/cairn/1/1/builder".to_string()),
        approval: Some("grant-1".to_string()),
        at_unix_ms: 0,
    };
    record(
        &orch,
        MachineServiceLaunch::resident(
            "kit/launched",
            "lab",
            &NativeLaunch::overriding("/opt/probe".to_string(), vec![], Some(set_by.clone())),
        ),
    )
    .await;
    let mark = FleetLaunchMark {
        service_key: "kit/launched".to_string(),
        machine: "local".to_string(),
        overridden: false,
        credential_floor: false,
        set_by_json: None,
    };
    record_gateway_spawn(
        &orch,
        &mark,
        "/home/u/.cairn/tools/probe",
        Some("session-1"),
    )
    .await;
    assert_eq!(
        recorded(&orch, "kit/launched").await,
        [
            (
                "fleet_gateway".to_string(),
                "artifact".to_string(),
                "unconfined".to_string(),
                Some("session-1".to_string())
            ),
            (
                "resident".to_string(),
                "override".to_string(),
                "credential_floor".to_string(),
                None
            ),
        ]
    );
}
