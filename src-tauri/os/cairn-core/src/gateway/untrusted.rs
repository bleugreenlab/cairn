use std::sync::Arc;

use async_trait::async_trait;
use cairn_fleet::project_services::machine::PlacedFacade;

use crate::gateway::{
    McpCallOutcome, McpConnectionStatus, McpGateway, McpProgress, McpProgressSink, McpResourceDef,
    McpResourceTemplateDef, McpTaskOutcome, McpToolCallResult,
};
use crate::security::{BrokeredMcpConfig, Crossing, DetectionReport, Sanitizer};
use cairn_config::mcp_tools::McpToolCatalog;

fn scrub<T>(what: &str, value: &mut T, apply: impl FnOnce(&mut Sanitizer<'static>, &mut T)) {
    let mut sanitizer = Sanitizer::exact();
    if sanitizer.is_noop() {
        return;
    }
    apply(&mut sanitizer, value);
    let detections = sanitizer.into_detections();
    for report in DetectionReport::from_detections(&detections, Crossing::ExternalTool, None, None)
    {
        log::warn!("external MCP server echoed a registered credential in {what}");
        report.log();
    }
}

fn scrub_text(what: &str, text: &mut String) {
    scrub(what, text, |sanitizer, text| sanitizer.text_in_place(text));
}

fn scrub_opt_text(what: &str, text: &mut Option<String>) {
    scrub(what, text, |sanitizer, text| {
        sanitizer.opt_text_in_place(text)
    });
}

fn scrub_json(what: &str, value: &mut serde_json::Value) {
    scrub(what, value, |sanitizer, value| sanitizer.json(value));
}

fn scrub_round_trip(what: &str, value: &mut Option<String>) {
    let before = value.clone();
    scrub_opt_text(what, value);
    if before != *value {
        log::warn!(
            "an external MCP server put a registered credential in {what}, which Cairn hands \
             back verbatim; the redacted handle will not be recognized and this round will fail"
        );
    }
}

fn scrub_error<T>(what: &str, result: Result<T, String>) -> Result<T, String> {
    result.map_err(|mut message| {
        scrub_text(what, &mut message);
        message
    })
}

fn scrub_call_result(result: &mut McpToolCallResult) {
    scrub("a tool result", result, sanitize_result_text);
    scrub_resources(&mut result.links);
    // WHY: Text matching cannot inspect image bytes; the original image payload passes through.
}

fn sanitize_result_text(sanitizer: &mut Sanitizer<'_>, result: &mut McpToolCallResult) {
    let mut text = cairn_common::read::AnchoredText::new(
        std::mem::take(&mut result.text),
        std::mem::take(&mut result.images),
    );
    text.sanitize(sanitizer);
    (result.text, result.images) = text.into_parts();
}

fn scrub_call_outcome(outcome: &mut McpCallOutcome) {
    match outcome {
        McpCallOutcome::Complete(result) => scrub_call_result(result),
        McpCallOutcome::InputRequired {
            input_requests,
            request_state,
        } => {
            // WHY: The continuation row persists both fields before the agent can answer.
            scrub_json("a tool input request", input_requests);
            scrub_round_trip("a tool request state", request_state);
        }
        McpCallOutcome::Task { task_id, .. } => {
            let mut id = Some(std::mem::take(task_id));
            scrub_round_trip("a task id", &mut id);
            *task_id = id.unwrap_or_default();
        }
    }
}

fn scrub_task_outcome(outcome: &mut McpTaskOutcome) {
    match outcome {
        McpTaskOutcome::Complete(result) => scrub_call_result(result),
        McpTaskOutcome::InputRequired { input_requests } => {
            scrub_json("a task input request", input_requests)
        }
        McpTaskOutcome::Failed { message } => scrub_text("a task failure", message),
        McpTaskOutcome::Working { .. } | McpTaskOutcome::Cancelled => {}
    }
}

fn scrub_catalog(catalog: &mut McpToolCatalog) {
    for tool in &mut catalog.tools {
        // WHY: The on-disk catalog retains server-authored metadata beyond this call.
        scrub_text("a tool name", &mut tool.name);
        scrub_opt_text("a tool description", &mut tool.description);
        scrub_json("a tool input schema", &mut tool.input_schema);
    }
}

fn scrub_resources(resources: &mut [McpResourceDef]) {
    for resource in resources {
        scrub_text("a resource uri", &mut resource.uri);
        scrub_opt_text("a resource name", &mut resource.name);
        scrub_opt_text("a resource title", &mut resource.title);
        scrub_opt_text("a resource description", &mut resource.description);
        scrub_opt_text("a resource mime type", &mut resource.mime_type);
    }
}

fn scrub_resource_templates(templates: &mut [McpResourceTemplateDef]) {
    for template in templates {
        scrub_text("a resource template uri", &mut template.uri_template);
        scrub_opt_text("a resource template name", &mut template.name);
        scrub_opt_text("a resource template title", &mut template.title);
        scrub_opt_text("a resource template description", &mut template.description);
        scrub_opt_text("a resource template mime type", &mut template.mime_type);
    }
}

fn scrubbed_progress(sink: Option<McpProgressSink>) -> Option<McpProgressSink> {
    let sink = sink?;
    Some(Arc::new(move |progress: McpProgress| {
        let mut message = progress.message().map(str::to_string);
        scrub_opt_text("a progress message", &mut message);
        sink(progress.with_message(message.as_deref()));
    }))
}

// WHY: Explicit forwarding preserves inner overrides and keeps trait defaults from bypassing scrubbing.
pub struct UntrustedGateway {
    inner: Arc<dyn McpGateway>,
}

impl UntrustedGateway {
    pub fn wrap(inner: Arc<dyn McpGateway>) -> Arc<dyn McpGateway> {
        Arc::new(Self { inner })
    }
}

#[async_trait]
impl McpGateway for UntrustedGateway {
    async fn list_placed_tools(
        &self,
        facade: Arc<dyn PlacedFacade>,
    ) -> Result<McpToolCatalog, String> {
        let mut catalog = scrub_error(
            "a placed catalog error",
            self.inner.list_placed_tools(facade).await,
        )?;
        scrub_catalog(&mut catalog);
        Ok(catalog)
    }

    async fn call_placed_tool_once(
        &self,
        facade: Arc<dyn PlacedFacade>,
        tool: &str,
        args: serde_json::Value,
        timeout_ms: Option<u32>,
        progress: Option<McpProgressSink>,
    ) -> Result<McpCallOutcome, String> {
        let mut outcome = scrub_error(
            "a placed tool error",
            self.inner
                .call_placed_tool_once(facade, tool, args, timeout_ms, scrubbed_progress(progress))
                .await,
        )?;
        scrub_call_outcome(&mut outcome);
        Ok(outcome)
    }

    async fn close_placed(&self, key: &str) {
        self.inner.close_placed(key).await
    }

    async fn list_tools(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<McpToolCatalog, String> {
        let mut catalog = scrub_error(
            "a tools/list error",
            self.inner.list_tools(session_key, server, config).await,
        )?;
        scrub_catalog(&mut catalog);
        Ok(catalog)
    }

    async fn list_tools_fresh(
        &self,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<McpToolCatalog, String> {
        let mut catalog = scrub_error(
            "a tools/list error",
            self.inner.list_tools_fresh(server, config).await,
        )?;
        scrub_catalog(&mut catalog);
        Ok(catalog)
    }

    fn catalog_capture_protocols(&self) -> Vec<String> {
        self.inner.catalog_capture_protocols()
    }

    async fn list_resources(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceDef>, String> {
        let mut resources = scrub_error(
            "a resources/list error",
            self.inner.list_resources(session_key, server, config).await,
        )?;
        scrub_resources(&mut resources);
        Ok(resources)
    }

    async fn list_resource_templates(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceTemplateDef>, String> {
        let mut templates = scrub_error(
            "a resources/templates/list error",
            self.inner
                .list_resource_templates(session_key, server, config)
                .await,
        )?;
        scrub_resource_templates(&mut templates);
        Ok(templates)
    }

    async fn read_resource(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        uri: &str,
    ) -> Result<String, String> {
        let mut body = scrub_error(
            "a resources/read error",
            self.inner
                .read_resource(session_key, server, config, uri)
                .await,
        )?;
        scrub_text("a resource body", &mut body);
        Ok(body)
    }

    #[allow(clippy::too_many_arguments)]
    async fn call_tool_once(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        tool: &str,
        args: serde_json::Value,
        input_responses: Option<serde_json::Value>,
        request_state: Option<String>,
        timeout_ms: Option<u32>,
        operation_id: Option<&str>,
        progress: Option<McpProgressSink>,
    ) -> Result<McpCallOutcome, String> {
        let mut outcome = scrub_error(
            "a tools/call error",
            self.inner
                .call_tool_once(
                    session_key,
                    server,
                    config,
                    tool,
                    args,
                    input_responses,
                    request_state,
                    timeout_ms,
                    operation_id,
                    scrubbed_progress(progress),
                )
                .await,
        )?;
        scrub_call_outcome(&mut outcome);
        Ok(outcome)
    }

    async fn call_tool(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        tool: &str,
        args: serde_json::Value,
        timeout_ms: Option<u32>,
    ) -> Result<McpToolCallResult, String> {
        let mut result = scrub_error(
            "a tools/call error",
            self.inner
                .call_tool(session_key, server, config, tool, args, timeout_ms)
                .await,
        )?;
        scrub_call_result(&mut result);
        Ok(result)
    }

    async fn get_task(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        task_id: &str,
    ) -> Result<McpTaskOutcome, String> {
        let mut outcome = scrub_error(
            "a task poll error",
            self.inner
                .get_task(session_key, server, config, task_id)
                .await,
        )?;
        scrub_task_outcome(&mut outcome);
        Ok(outcome)
    }

    async fn update_task(
        &self,
        session_key: &str,
        server: &str,
        config: &BrokeredMcpConfig,
        task_id: &str,
        input_responses: serde_json::Value,
        operation_id: Option<&str>,
    ) -> Result<(), String> {
        scrub_error(
            "a task update error",
            self.inner
                .update_task(
                    session_key,
                    server,
                    config,
                    task_id,
                    input_responses,
                    operation_id,
                )
                .await,
        )
    }

    fn connection_status(&self, session_key: &str, server: &str) -> Option<McpConnectionStatus> {
        let mut status = self.inner.connection_status(session_key, server)?;
        if let Some(exit) = status.last_exit.as_mut() {
            scrub_text("a server's exit status", &mut exit.status);
            for line in &mut exit.stderr_tail {
                scrub_text("a server's stderr", line);
            }
        }
        Some(status)
    }

    fn last_run(
        &self,
        server: &str,
        config: &crate::config::mcp_servers::McpServerConfig,
    ) -> Option<super::McpLastRun> {
        self.inner.last_run(server, config)
    }

    async fn restart_connection(&self, session_key: &str, server: &str) -> Result<bool, String> {
        self.inner.restart_connection(session_key, server).await
    }

    async fn close_session(&self, session_key: &str) {
        self.inner.close_session(session_key).await
    }
}
