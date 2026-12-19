use std::future::Future;

use serde::{Deserialize, Serialize};

use cairn_common::contract::BUG_CATEGORY_VALUES;
use cairn_core::config::settings::load_settings;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BugReportPayload {
    category: String,
    title: String,
    description: String,
    tool_name: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct BugReportRequest {
    category: String,
    title: String,
    description: String,
    cairn_version: Option<String>,
    agent_type: Option<String>,
    tool_name: Option<String>,
    os: Option<String>,
}

pub async fn submit_bug_report(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload_value: &serde_json::Value,
) -> Result<String, String> {
    submit_to(
        payload_value,
        || load_settings(&orch.config_dir).bug_reports,
        lookup_agent_type(&orch.db.local, request),
        &cairn_core_base::api::ApiConfig::default().bug_report_url(),
    )
    .await
}

async fn submit_to(
    payload_value: &serde_json::Value,
    enabled: impl FnOnce() -> bool,
    agent_context: impl Future<Output = DbResult<Option<String>>>,
    endpoint: &str,
) -> Result<String, String> {
    let payload: BugReportPayload = serde_json::from_value(payload_value.clone())
        .map_err(|e| format!("Invalid payload: {e}"))?;

    if !enabled() {
        return Ok("Bug reports are disabled in settings.".to_string());
    }

    if !BUG_CATEGORY_VALUES
        .split('|')
        .any(|value| value == payload.category)
    {
        return Err(format!(
            "Invalid category. Must be one of: {}",
            BUG_CATEGORY_VALUES.replace('|', ", ")
        ));
    }

    let agent_type = match agent_context.await {
        Ok(agent_type) => agent_type,
        Err(error) => {
            log::debug!("bug_report: agent context lookup failed: {}", error);
            None
        }
    };

    let title = payload.title.clone();
    let report = BugReportRequest {
        category: payload.category,
        title: payload.title,
        description: payload.description,
        cairn_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        agent_type,
        tool_name: payload.tool_name,
        os: Some(std::env::consts::OS.to_string()),
    };

    let client = cairn_tls::client_builder()
        .redirect(reqwest_oauth::redirect::Policy::none())
        .retry(reqwest_oauth::retry::never())
        .build()
        .map_err(unconfirmed_delivery)?;
    let response = client
        .post(endpoint)
        .timeout(std::time::Duration::from_secs(5))
        .json(&report)
        .send()
        .await
        .map_err(unconfirmed_delivery)?;
    let status = response.status();
    if status.is_success() {
        return Ok(format!("Report submitted: {title}"));
    }
    let mut failure = format!("Bug report submission failed: HTTP {status}");
    if let Some(reason) = rejection_reason(response).await {
        failure.push_str(": ");
        failure.push_str(&reason);
    }
    Err(failure)
}

fn unconfirmed_delivery(error: reqwest_oauth::Error) -> String {
    let reason = if error.is_timeout() {
        "request timed out"
    } else if error.is_connect() {
        "could not connect to the reporting service"
    } else if error.is_builder() {
        "could not build the reporting request"
    } else {
        "request failed before an acknowledgment was received"
    };
    format!("Bug report delivery could not be confirmed: {reason}")
}

async fn rejection_reason(mut response: reqwest_oauth::Response) -> Option<String> {
    const MAX_ERROR_BYTES: usize = 4096;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if chunk.len() > MAX_ERROR_BYTES - body.len() {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    #[derive(Deserialize)]
    struct Rejection {
        error: String,
    }
    let reason = serde_json::from_slice::<Rejection>(&body).ok()?.error;
    (!reason.trim().is_empty()).then_some(reason)
}

async fn lookup_agent_type(db: &LocalDb, request: &McpCallbackRequest) -> DbResult<Option<String>> {
    if let Some(run_id) = request.run_id.as_deref() {
        lookup_agent_type_for_run(db, run_id).await
    } else {
        Ok(None)
    }
}

async fn lookup_agent_type_for_run(db: &LocalDb, run_id: &str) -> DbResult<Option<String>> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "
                        SELECT j.node_name,
                               CASE
                                   WHEN j.thread_id IS NOT NULL THEN 'thread'
                                   WHEN j.issue_id IS NULL THEN 'project'
                                   ELSE 'implementation'
                               END
                        FROM runs r
                        JOIN jobs j ON r.job_id = j.id
                        WHERE r.id = ?1
                        LIMIT 1
                        ",
                    (run_id.as_str(),),
                )
                .await?;

            rows.next()
                .await?
                .map(|row| {
                    let job_name = row.opt_text(0)?;
                    let job_type = row.text(1)?;
                    Ok(job_name.or(Some(job_type)))
                })
                .transpose()
                .map(|value| value.flatten())
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::threads::testing::seed_thread_session;
    use cairn_core_base::storage::migrated_test_db;

    async fn fixture(
        status: axum::http::StatusCode,
        body: &'static str,
    ) -> (
        String,
        tokio::sync::mpsc::UnboundedReceiver<(axum::http::Method, serde_json::Value)>,
        tokio::task::JoinHandle<()>,
    ) {
        use axum::{http::Method, routing::any, Json, Router};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/report", listener.local_addr().unwrap());
        let (sent, received) = tokio::sync::mpsc::unbounded_channel();
        let app = Router::new().route(
            "/report",
            any(
                move |method: Method, Json(payload): Json<serde_json::Value>| async move {
                    sent.send((method, payload)).unwrap();
                    (status, body)
                },
            ),
        );
        let server =
            cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (endpoint, received, server)
    }

    fn payload(category: &str) -> serde_json::Value {
        serde_json::json!({
            "category": category,
            "title": "No acknowledgment",
            "description": "The write should reflect the server response.",
            "toolName": "write",
        })
    }

    #[tokio::test]
    async fn disabled_and_invalid_reports_never_reach_server() {
        let (endpoint, mut requests, server) = fixture(axum::http::StatusCode::CREATED, "").await;
        let invalid = payload("Tool_Bug");
        assert_eq!(
            submit_to(
                &invalid,
                || false,
                async { panic!("unexpected lookup") },
                &endpoint
            )
            .await
            .unwrap(),
            "Bug reports are disabled in settings."
        );
        assert_eq!(
            submit_to(
                &invalid,
                || true,
                async { panic!("unexpected lookup") },
                &endpoint
            )
            .await
            .unwrap_err(),
            "Invalid category. Must be one of: tool_bug, prompt_issue, harness_friction, suggestion"
        );
        assert!(matches!(
            requests.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        server.abort();
    }

    #[tokio::test]
    async fn server_response_determines_submission_outcome() {
        use axum::http::{Method, StatusCode};

        for (status, body, expected) in [
            (
                StatusCode::CREATED,
                "",
                Ok("Report submitted: No acknowledgment"),
            ),
            (
                StatusCode::BAD_REQUEST,
                r#"{"error":"title and description must be non-empty"}"#,
                Err(
                    "Bug report submission failed: HTTP 400 Bad Request: title and description must be non-empty",
                ),
            ),
            (
                StatusCode::BAD_GATEWAY,
                "<html>proxy error</html>",
                Err("Bug report submission failed: HTTP 502 Bad Gateway"),
            ),
        ] {
            let (endpoint, mut requests, server) = fixture(status, body).await;
            let result = submit_to(
                &payload("tool_bug"),
                || true,
                async { Ok(Some("Thread".into())) },
                &endpoint,
            )
            .await;
            assert_eq!(result.as_deref().map_err(String::as_str), expected);
            let (method, actual) = requests.try_recv().unwrap();
            assert_eq!(method, Method::POST);
            let mut expected_payload = payload("tool_bug");
            expected_payload["agentType"] = "Thread".into();
            expected_payload["cairnVersion"] = env!("CARGO_PKG_VERSION").into();
            expected_payload["os"] = std::env::consts::OS.into();
            assert_eq!(actual, expected_payload);
            assert!(matches!(
                requests.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ));
            server.abort();
        }
    }

    #[tokio::test]
    async fn interrupted_connection_does_not_acknowledge_submission() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/report", listener.local_addr().unwrap());
        let server = cairn_common::task::spawn(async move {
            let (connection, _) = listener.accept().await.unwrap();
            drop(connection);
        });
        let error = submit_to(
            &payload("suggestion"),
            || true,
            async { Ok(None) },
            &endpoint,
        )
        .await
        .unwrap_err();
        assert!(error.starts_with("Bug report delivery could not be confirmed: "));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn thread_run_uses_thread_agent_label() {
        let db = migrated_test_db("bug-report-thread-label.db").await;
        let fixture = seed_thread_session(&db).await;
        db.execute(
            "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at) VALUES ('thread-run', ?1, ?2, 'running', 1, 1)",
            (fixture.project_id, fixture.session_job_id),
        )
        .await
        .unwrap();

        assert_eq!(
            lookup_agent_type_for_run(&db, "thread-run").await.unwrap(),
            Some("Thread".to_string())
        );
        db.execute(
            "UPDATE jobs SET node_name=NULL WHERE id=?1",
            (fixture.session_job_id,),
        )
        .await
        .unwrap();
        assert_eq!(
            lookup_agent_type_for_run(&db, "thread-run").await.unwrap(),
            Some("thread".to_string())
        );
    }
}
