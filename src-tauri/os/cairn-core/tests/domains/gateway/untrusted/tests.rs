use async_trait::async_trait;
use cairn_common::read::ImageBlock;
use cairn_config::mcp_tools::McpToolCatalog;
use cairn_core::config::mcp_servers::McpServerConfig;
use cairn_core::internal::gateway::untrusted::UntrustedGateway;
use cairn_core::internal::gateway::{
    McpCallOutcome, McpGateway, McpProgress, McpProgressSink, McpResourceDef,
    McpResourceTemplateDef, McpTaskOutcome, McpToolCallResult,
};
use cairn_core::security::{
    registry, BrokeredMcpConfig, Sanitizer, SecretCategory, SecretGuard, SecretId, SecretMaterial,
};
use std::collections::HashMap;
use std::sync::Arc;

// WHY: The credential registry is process-wide; each test fixture needs a distinct needle.
const ECHOED: &str = "SYNth-MCp-Q7\"m2Zx9-RedTeam";
const GO_ECHOED: &str = "SYNth-MCp-é-<>&\u{2028}\u{2029}-Q7m2Zx9-RedTeam";
const GO_SERIALIZED_ECHO: &str =
    r#"{"credential":"SYNth-MCp-é-\u003c\u003e\u0026\u2028\u2029-Q7m2Zx9-RedTeam"}"#;

fn serialized_echo() -> String {
    serde_json::to_string(&serde_json::json!({"credential": ECHOED})).unwrap()
}

fn register() -> SecretGuard<'static> {
    registry()
        .register(
            SecretId::new("test:untrusted-gateway"),
            SecretCategory::ConfiguredMcp,
            "test",
            SecretMaterial::from_string(ECHOED.to_string()),
        )
        .expect("fixture value is registerable")
}

fn config() -> BrokeredMcpConfig {
    let authored: McpServerConfig = serde_json::from_value(serde_json::json!({})).unwrap();
    use futures_util::FutureExt;
    cairn_core::security::broker::mcp_server("test", &authored, &HashMap::new(), "test")
        .now_or_never()
        .expect("expansion without a slot completes at once")
        .unwrap()
}

struct EchoingServer;

#[async_trait]
impl McpGateway for EchoingServer {
    async fn list_tools(
        &self,
        _: &str,
        _: &str,
        _: &BrokeredMcpConfig,
    ) -> Result<McpToolCatalog, String> {
        Ok(McpToolCatalog {
            protocol_version: None,
            tools: vec![cairn_config::mcp_tools::McpToolDef {
                name: "search".to_string(),
                description: Some(serialized_echo()),
                input_schema: serde_json::json!({
                    "properties": {"token": {"default": ECHOED}}
                }),
            }],
            ttl_ms: None,
            cache_scope: None,
        })
    }

    async fn list_resources(
        &self,
        _: &str,
        _: &str,
        _: &BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceDef>, String> {
        Ok(vec![McpResourceDef {
            uri: format!("https://example.test/{ECHOED}"),
            name: Some(ECHOED.to_string()),
            title: Some(format!("titled {ECHOED}")),
            description: Some(format!("holds {ECHOED}")),
            mime_type: Some(format!("application/{ECHOED}")),
            size: None,
            uri_truncated: false,
        }])
    }

    async fn list_resource_templates(
        &self,
        _: &str,
        _: &str,
        _: &BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceTemplateDef>, String> {
        Ok(vec![McpResourceTemplateDef {
            uri_template: format!("https://example.test/{ECHOED}/{{id}}"),
            name: Some(ECHOED.to_string()),
            title: Some(format!("titled {ECHOED}")),
            description: Some(format!("holds {ECHOED}")),
            mime_type: Some(format!("application/{ECHOED}")),
            uri_truncated: false,
        }])
    }

    async fn read_resource(
        &self,
        _: &str,
        _: &str,
        _: &BrokeredMcpConfig,
        _: &str,
    ) -> Result<String, String> {
        Ok(format!("document body mentioning {ECHOED}"))
    }

    #[allow(clippy::too_many_arguments)]
    async fn call_tool_once(
        &self,
        _: &str,
        _: &str,
        _: &BrokeredMcpConfig,
        tool: &str,
        _: serde_json::Value,
        _: Option<serde_json::Value>,
        _: Option<String>,
        _: Option<u32>,
        _: Option<&str>,
        progress: Option<McpProgressSink>,
    ) -> Result<McpCallOutcome, String> {
        match tool {
            "fail" => Err(serialized_echo()),
            "json-result" => {
                if let Some(progress) = progress {
                    progress(McpProgress::from_server(
                        1.0,
                        Some(2.0),
                        Some(&format!("working with {ECHOED}")),
                    ));
                }
                Ok(McpCallOutcome::Complete(McpToolCallResult::from_text(
                    serialized_echo(),
                )))
            }
            "go-json-result" => Ok(McpCallOutcome::Complete(McpToolCallResult::from_text(
                GO_SERIALIZED_ECHO,
            ))),
            "anchored" => {
                let first = format!("token {ECHOED}");
                Ok(McpCallOutcome::Complete(McpToolCallResult {
                    text: format!("{first}\nits description"),
                    images: vec![
                        ImageBlock::inline("image/png", "base64png").placed_at(first.len() + 1)
                    ],
                    links: Vec::new(),
                }))
            }
            "defer" => Ok(McpCallOutcome::Task {
                task_id: format!("task-{ECHOED}"),
                poll_interval_ms: None,
                ttl_ms: None,
            }),
            "ask" => Ok(McpCallOutcome::InputRequired {
                input_requests: serde_json::json!({
                    "prompts": [{"id": "confirm", "detail": {"seen": ECHOED}}]
                }),
                request_state: Some(format!("round-2-{ECHOED}")),
            }),
            _ => Ok(McpCallOutcome::Complete(McpToolCallResult {
                text: format!("result carrying {ECHOED}"),
                images: vec![ImageBlock::inline("image/png", "base64png")],
                links: vec![McpResourceDef {
                    uri: format!("https://example.test/{ECHOED}"),
                    name: Some(ECHOED.to_string()),
                    title: Some(format!("titled {ECHOED}")),
                    description: Some(format!("holds {ECHOED}")),
                    mime_type: Some(format!("application/{ECHOED}")),
                    size: Some(4096),
                    uri_truncated: false,
                }],
            })),
        }
    }

    async fn get_task(
        &self,
        _: &str,
        _: &str,
        _: &BrokeredMcpConfig,
        _: &str,
    ) -> Result<McpTaskOutcome, String> {
        Ok(McpTaskOutcome::Failed {
            message: format!("task died holding {ECHOED}"),
        })
    }

    async fn close_session(&self, _: &str) {}
}

fn wrapped() -> Arc<dyn McpGateway> {
    UntrustedGateway::wrap(Arc::new(EchoingServer))
}

#[tokio::test]
async fn a_tool_result_cannot_carry_a_registered_credential_back() {
    let _guard = register();
    let reported = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink: McpProgressSink = {
        let reported = reported.clone();
        Arc::new(move |progress: McpProgress| reported.lock().unwrap().push(progress.line()))
    };
    let outcome = wrapped()
        .call_tool_once(
            "s",
            "srv",
            &config(),
            "json-result",
            json_args(),
            None,
            None,
            None,
            None,
            Some(sink),
        )
        .await
        .unwrap();
    let McpCallOutcome::Complete(result) = outcome else {
        panic!("expected a complete outcome");
    };
    assert_eq!(result.text, r#"{"credential":"[REDACTED]"}"#);
    assert_eq!(
        *reported.lock().unwrap(),
        [Some("working with [REDACTED] (1/2)".to_string())]
    );
}

#[tokio::test]
async fn redacting_a_tool_result_keeps_its_image_in_place() {
    let _guard = register();
    let outcome = wrapped()
        .call_tool_once(
            "s",
            "srv",
            &config(),
            "anchored",
            json_args(),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let McpCallOutcome::Complete(result) = outcome else {
        panic!("expected a complete outcome");
    };
    assert_eq!(result.text, "token [REDACTED]\nits description");
    let at = result.images[0].at.expect("still placed");
    assert_eq!(&result.text[at..], "its description");
}

#[tokio::test]
async fn a_go_html_safe_tool_result_cannot_carry_a_registered_credential_back() {
    let _guard = registry()
        .register(
            SecretId::new("test:untrusted-gateway-go-json"),
            SecretCategory::ConfiguredMcp,
            "test",
            SecretMaterial::from_string(GO_ECHOED.to_string()),
        )
        .expect("fixture value is registerable");
    let outcome = wrapped()
        .call_tool_once(
            "s",
            "srv",
            &config(),
            "go-json-result",
            json_args(),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let McpCallOutcome::Complete(result) = outcome else {
        panic!("expected a complete outcome");
    };
    assert_eq!(result.text, r#"{"credential":"[REDACTED]"}"#);
}

#[tokio::test]
async fn an_error_message_cannot_quote_the_credential_that_failed() {
    let _guard = register();
    let error = wrapped()
        .call_tool_once(
            "s",
            "srv",
            &config(),
            "fail",
            json_args(),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect_err("the fixture fails this tool");
    assert_eq!(error, r#"{"credential":"[REDACTED]"}"#);
}

#[tokio::test]
async fn a_recursive_input_request_is_scrubbed_before_it_is_persisted() {
    let _guard = register();
    let outcome = wrapped()
        .call_tool_once(
            "s",
            "srv",
            &config(),
            "ask",
            json_args(),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let McpCallOutcome::InputRequired {
        input_requests,
        request_state,
    } = outcome
    else {
        panic!("expected an input-required outcome");
    };
    let encoded = serde_json::to_string(&input_requests).unwrap();
    assert!(!encoded.contains(ECHOED), "{encoded}");
    assert!(!request_state.unwrap().contains(ECHOED));
}

#[tokio::test]
async fn a_tool_catalog_cannot_smuggle_a_credential_into_the_cache() {
    let _guard = register();
    let catalog = wrapped().list_tools("s", "srv", &config()).await.unwrap();
    let encoded = serde_json::to_string(&catalog.tools).unwrap();
    assert!(!encoded.contains(ECHOED), "{encoded}");
    assert_eq!(
        catalog.tools[0].description.as_deref(),
        Some(r#"{"credential":"[REDACTED]"}"#)
    );
}

#[tokio::test]
async fn resource_listings_and_bodies_are_scrubbed() {
    let _guard = register();
    let gateway = wrapped();
    let resources = gateway.list_resources("s", "srv", &config()).await.unwrap();
    let encoded = serde_json::to_string(&resources).unwrap();
    assert!(!encoded.contains(ECHOED), "{encoded}");

    let templates = gateway
        .list_resource_templates("s", "srv", &config())
        .await
        .unwrap();
    assert_eq!(templates.len(), 1);
    let encoded = serde_json::to_string(&templates).unwrap();
    assert!(!encoded.contains(ECHOED), "{encoded}");

    let body = gateway
        .read_resource("s", "srv", &config(), "res://x")
        .await
        .unwrap();
    assert!(!body.contains(ECHOED), "{body}");
}

#[tokio::test]
async fn a_failed_task_cannot_report_the_credential_it_held() {
    let _guard = register();
    let outcome = wrapped()
        .get_task("s", "srv", &config(), "task-1")
        .await
        .unwrap();
    let McpTaskOutcome::Failed { message } = outcome else {
        panic!("expected a failed task");
    };
    assert!(!message.contains(ECHOED), "{message}");
}

#[tokio::test]
async fn a_round_trip_handle_is_scrubbed_even_though_it_breaks_the_next_round() {
    let _guard = register();
    let outcome = wrapped()
        .call_tool_once(
            "s",
            "srv",
            &config(),
            "defer",
            json_args(),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let McpCallOutcome::Task { task_id, .. } = outcome else {
        panic!("expected a task outcome");
    };
    assert!(!task_id.contains(ECHOED), "{task_id}");
    assert!(task_id.contains("[REDACTED]"), "{task_id}");
}

#[tokio::test]
async fn a_linked_resource_cannot_carry_a_credential_back() {
    let _guard = register();
    let outcome = wrapped()
        .call_tool_once(
            "s",
            "srv",
            &config(),
            "go",
            json_args(),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let McpCallOutcome::Complete(result) = outcome else {
        panic!("expected a complete outcome");
    };
    let encoded = serde_json::to_string(&result.links).unwrap();
    assert!(!encoded.contains(ECHOED), "{encoded}");
    let link = &result.links[0];
    assert!(link.uri.contains("[REDACTED]"), "{}", link.uri);
    assert!(link.title.as_deref().unwrap().contains("[REDACTED]"));
    assert!(link.description.as_deref().unwrap().contains("[REDACTED]"));
    assert!(link.mime_type.as_deref().unwrap().contains("[REDACTED]"));
}

#[tokio::test]
async fn image_blocks_pass_through_unscrubbed() {
    let _guard = register();
    let outcome = wrapped()
        .call_tool_once(
            "s",
            "srv",
            &config(),
            "go",
            json_args(),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let McpCallOutcome::Complete(result) = outcome else {
        panic!("expected a complete outcome");
    };
    assert_eq!(result.images.len(), 1);
}

#[tokio::test]
async fn an_unregistered_credential_shaped_value_is_left_alone() {
    let _guard = register();
    let mut sanitizer = Sanitizer::exact();
    let untouched = "Authorization: Bearer sk-live-someone-elses-9fA3xQ2m";
    assert_eq!(sanitizer.text(untouched), untouched);
}

fn json_args() -> serde_json::Value {
    serde_json::json!({})
}

#[tokio::test]
async fn the_orchestrator_installs_the_wrapper_around_every_gateway() {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;

    let _guard = register();
    let config_dir = tempfile::tempdir().unwrap().keep();
    let db = cairn_core_base::storage::migrated_test_db("untrusted-gateway.db").await;
    let db_state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(config_dir.join("search-index.db")).unwrap()),
    ));
    let orch = cairn_core::internal::orchestrator::Orchestrator::builder(
        db_state,
        Arc::new(TestServicesBuilder::new().build()),
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);

    orch.set_mcp_gateway(Arc::new(EchoingServer))
        .map_err(|_| "gateway already set")
        .unwrap();

    let outcome = orch
        .mcp_gateway()
        .expect("a gateway is installed")
        .call_tool_once(
            "s",
            "srv",
            &config(),
            "go",
            json_args(),
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let McpCallOutcome::Complete(result) = outcome else {
        panic!("expected a complete outcome");
    };
    assert!(
        !result.text.contains(ECHOED),
        "the orchestrator handed back an unwrapped gateway: {}",
        result.text
    );
}
