use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use serde_json::Value;

pub async fn client_request(
    orch: &Orchestrator,
    name: &str,
    correspond: bool,
    tool: &str,
    payload: Value,
) -> (McpCallbackRequest, String) {
    use cairn_core::internal::orchestrator::served_api::clients;
    let (client, _key) = clients::mint(&orch.db.local, name).await.unwrap();
    if correspond {
        clients::grant_correspondence(
            &orch.db.local,
            &client,
            cairn_common::authorization::AuthorityProvenance {
                issuer: "served_api_client".into(),
                decision_actor: None,
                appearance_snapshot: None,
                approver: None,
                request_uri: None,
                node_uri: None,
                rationale: None,
                delegated_from: Vec::new(),
            },
        )
        .await
        .unwrap();
    }
    let mut request = McpCallbackRequest {
        tool: tool.into(),
        payload,
        ..Default::default()
    };
    cairn_core::internal::callback::api_client::bind(
        &mut request,
        cairn_core::internal::callback::api_client::origin(&client).unwrap(),
    );
    (
        request,
        cairn_attention::message_render::client_uri(&client.id),
    )
}
