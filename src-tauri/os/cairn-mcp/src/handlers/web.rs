use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct ReadWebPayload {
    target: String,
    #[serde(default)]
    full: bool,
}

pub(crate) async fn handle_read_web(orch: &Orchestrator, request: &McpCallbackRequest) -> String {
    match read_web_markdown(orch, request).await {
        Ok(markdown) => markdown,
        Err(message) => message,
    }
}

pub(crate) async fn read_web_markdown(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<String, String> {
    cairn_core::internal::authorization::fence::refuse_relay_only_web(
        orch,
        request.run_id.as_deref(),
        "A web read",
    )
    .await?;
    let payload: ReadWebPayload = super::parse_payload(request)?;
    let target = payload.target.as_str();

    if !(target.starts_with("http://") || target.starts_with("https://")) {
        return Err(format!(
            "`{target}` is not an http(s) URL. Read local files, PDFs included, as a `file:` target through `read`."
        ));
    }

    if super::pdf::is_pdf_url(target) {
        super::pdf::read_pdf_url_markdown(orch, target).await
    } else {
        let mode = if payload.full {
            cairn_web::Mode::Full
        } else {
            cairn_web::Mode::Main
        };
        super::fetch_web::read_fetch_markdown(orch, target, mode).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn test_orch() -> Orchestrator {
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
        use std::sync::Arc;

        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build()
    }

    #[tokio::test]
    async fn remote_pdf_url_still_extracts_through_the_pdf_service() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let pdf = super::super::pdf::text_pdf("remote-pdf-text");
        let server = cairn_common::task::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 4096];
            let _ = socket.read(&mut request).await.unwrap();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/pdf\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                pdf.len()
            );
            socket.write_all(head.as_bytes()).await.unwrap();
            socket.write_all(&pdf).await.unwrap();
        });

        let orch = test_orch().await;
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: tempfile::tempdir().unwrap().keep().display().to_string(),
            run_id: None,
            tool: "read_web".to_string(),
            payload: serde_json::json!({ "target": format!("http://{address}/paper.pdf") }),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let markdown = read_web_markdown(&orch, &request).await.unwrap();
        assert!(markdown.contains("remote-pdf-text"), "{markdown}");
        server.await.unwrap();
    }

    #[tokio::test]
    #[allow(clippy::single_element_loop)]
    async fn local_targets_are_refused_before_anything_is_read() {
        let orch = test_orch().await;
        let worktree = tempfile::tempdir().unwrap();
        std::fs::write(
            worktree.path().join("doc.pdf"),
            super::super::pdf::text_pdf("local-pdf-secret"),
        )
        .unwrap();

        for target in ["file:doc.pdf".to_string()] {
            let request = McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: worktree.path().display().to_string(),
                run_id: None,
                tool: "read_web".to_string(),
                payload: serde_json::json!({ "target": target }),
                tool_use_id: None,
                origin: None,
                callback_id: None,
            };
            read_web_markdown(&orch, &request).await.unwrap_err();
        }
    }
}

#[cfg(test)]
mod provider_tests;
