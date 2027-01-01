use std::future::Future;

use serde::{Deserialize, Serialize};

use cairn_common::contract::BUG_CATEGORY_VALUES;
use cairn_core::config::settings::load_settings;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::notifications::bug_fixes::remember_receipt;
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
    let (message, filed) = send_report(
        payload_value,
        || load_settings(&orch.config_dir).bug_reports,
        lookup_agent_type(&orch.db.local, request),
        &orch.anon_device_manager.bug_report_url(),
        orch.anon_device_manager.reporting_installation_jwt(),
    )
    .await?;
    if let Some(filed) = filed {
        keep_receipt(&orch.db.local, &filed, orch.services.clock.now()).await;
    }
    Ok(message)
}

struct FiledReport {
    receipt: String,
    title: String,
}

// WHY: the report is already accepted here, so an error would make the agent file it twice.
async fn keep_receipt(db: &LocalDb, filed: &FiledReport, now: i64) {
    let saving = remember_receipt(db, &filed.receipt, &filed.title, now);
    match tokio::time::timeout(std::time::Duration::from_secs(2), saving).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => log::warn!("a filed bug report's receipt was not saved: {error}"),
        Err(_) => log::warn!("a filed bug report's receipt was not saved: the database was busy"),
    }
}

async fn send_report(
    payload_value: &serde_json::Value,
    enabled: impl FnOnce() -> bool,
    agent_context: impl Future<Output = DbResult<Option<String>>>,
    endpoint: &str,
    credential: impl Future<Output = Result<Option<String>, String>>,
) -> Result<(String, Option<FiledReport>), String> {
    let payload: BugReportPayload = serde_json::from_value(payload_value.clone())
        .map_err(|e| format!("Invalid payload: {e}"))?;

    if !enabled() {
        return Ok(("Bug reports are disabled in settings.".to_string(), None));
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

    if payload.title.trim().is_empty() || payload.description.trim().is_empty() {
        return Err("Bug report title and description must be non-empty".into());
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

    let body = serde_json::to_vec(&report).map_err(|_| "Could not encode the bug report")?;
    if body.len() > 5 * 1024 {
        return Err("Bug report exceeds 5 KiB; shorten the description".into());
    }
    let token = credential
        .await
        .map_err(|error| format!("Bug report was not sent: {error}"))?;
    let client = cairn_tls::client_builder()
        .redirect(reqwest_oauth::redirect::Policy::none())
        .retry(reqwest_oauth::retry::never())
        .build()
        .map_err(unconfirmed_delivery)?;
    let request = client
        .post(endpoint)
        .timeout(std::time::Duration::from_secs(5));
    let request = match &token {
        Some(token) => request.bearer_auth(token),
        None => request,
    };
    let response = request
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .map_err(unconfirmed_delivery)?;
    let status = response.status();
    if status.is_success() {
        let message = format!("Report submitted: {title}");
        let filed = issued_receipt(response)
            .await
            .map(|receipt| FiledReport { receipt, title });
        return Ok((message, filed));
    }
    let mut failure = format!("Bug report submission failed: HTTP {status}");
    if let Some(reason) = rejection_reason(response)
        .await
        .filter(|reason| token.as_ref().is_none_or(|token| !reason.contains(token)))
    {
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

async fn small_body(mut response: reqwest_oauth::Response) -> Option<Vec<u8>> {
    const MAX_BYTES: usize = 4096;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if chunk.len() > MAX_BYTES - body.len() {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    Some(body)
}

async fn issued_receipt(response: reqwest_oauth::Response) -> Option<String> {
    #[derive(Deserialize)]
    struct Acceptance {
        receipt: String,
    }
    let body = small_body(response).await?;
    Some(serde_json::from_slice::<Acceptance>(&body).ok()?.receipt)
}

async fn rejection_reason(response: reqwest_oauth::Response) -> Option<String> {
    let body = small_body(response).await?;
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
    use cairn_core_base::storage::migrated_test_db;
    use cairn_core_base::threads::testing::seed_thread_session;

    async fn fixture(
        status: axum::http::StatusCode,
        body: &'static str,
    ) -> (
        String,
        tokio::sync::mpsc::UnboundedReceiver<(axum::http::Method, String, serde_json::Value)>,
        tokio::task::JoinHandle<()>,
    ) {
        use axum::{http::Method, routing::any, Json, Router};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/report", listener.local_addr().unwrap());
        let (sent, received) = tokio::sync::mpsc::unbounded_channel();
        let app = Router::new().route(
            "/report",
            any(
                move |method: Method,
                      headers: axum::http::HeaderMap,
                      Json(payload): Json<serde_json::Value>| async move {
                    let authorization = headers
                        .get("authorization")
                        .and_then(|header| header.to_str().ok())
                        .unwrap_or_default()
                        .to_owned();
                    sent.send((method, authorization, payload)).unwrap();
                    (status, body)
                },
            ),
        );
        let server =
            cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (endpoint, received, server)
    }

    async fn submit_to(
        payload: &serde_json::Value,
        enabled: impl FnOnce() -> bool,
        agent_context: impl Future<Output = DbResult<Option<String>>>,
        endpoint: &str,
        credential: impl Future<Output = Result<Option<String>, String>>,
    ) -> Result<String, String> {
        send_report(payload, enabled, agent_context, endpoint, credential)
            .await
            .map(|(message, _)| message)
    }

    #[tokio::test]
    async fn an_accepted_report_succeeds_whatever_becomes_of_its_receipt() {
        const RECEIPT: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let db = migrated_test_db("bug-report-receipt.db").await;
        for (body, saved) in [
            ("", 0),
            (r#"{"ok":true}"#, 0),
            ("<html>", 0),
            (r#"{"ok":true,"receipt":"short"}"#, 0),
            (
                r#"{"ok":true,"receipt":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}"#,
                1,
            ),
        ] {
            let (endpoint, _requests, server) =
                fixture(axum::http::StatusCode::CREATED, body).await;
            let (message, filed) = send_report(
                &payload("tool_bug"),
                || true,
                async { Ok(None) },
                &endpoint,
                async { Ok(None) },
            )
            .await
            .unwrap();
            assert_eq!(message, "Report submitted: No acknowledgment");
            if let Some(filed) = filed {
                keep_receipt(&db, &filed, 7).await;
            }
            let rows = db
                .query_all(
                    "SELECT receipt, title FROM bug_report_receipts",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?)),
                )
                .await
                .unwrap();
            assert_eq!(rows.len(), saved, "{body}");
            if saved == 1 {
                assert_eq!(rows[0], (RECEIPT.into(), "No acknowledgment".into()));
            }
            server.abort();
        }
        db.execute_batch("DROP TABLE bug_report_receipts")
            .await
            .unwrap();
        let filed = FiledReport {
            receipt: RECEIPT.into(),
            title: "No acknowledgment".into(),
        };
        keep_receipt(&db, &filed, 8).await;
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
                &endpoint,
                async { panic!("unexpected enrollment") },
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
                &endpoint,
                async { panic!("unexpected enrollment") },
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
                StatusCode::UNAUTHORIZED,
                r#"{"error":"Upgrade Cairn to file"}"#,
                Err("Bug report submission failed: HTTP 401 Unauthorized: Upgrade Cairn to file"),
            ),
            (
                StatusCode::FORBIDDEN,
                r#"{"error":"Bug filing is blocked for this installation"}"#,
                Err("Bug report submission failed: HTTP 403 Forbidden: Bug filing is blocked for this installation"),
            ),
            (
                StatusCode::TOO_MANY_REQUESTS,
                r#"{"error":"Try again in 30 seconds"}"#,
                Err("Bug report submission failed: HTTP 429 Too Many Requests: Try again in 30 seconds"),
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
                async { Ok(Some("installation-test-token".into())) },
            )
            .await;
            assert_eq!(result.as_deref().map_err(String::as_str), expected);
            let (method, authorization, actual) = requests.try_recv().unwrap();
            assert_eq!(authorization, "Bearer installation-test-token");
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
    async fn legacy_server_receives_a_report_without_credentials() {
        let (endpoint, mut requests, server) = fixture(axum::http::StatusCode::CREATED, "").await;
        let result = submit_to(
            &payload("tool_bug"),
            || true,
            async { Ok(None) },
            &endpoint,
            async { Ok(None) },
        )
        .await
        .unwrap();
        assert!(result.starts_with("Report submitted: "));
        let (method, authorization, body) = requests.try_recv().unwrap();
        assert_eq!(method, axum::http::Method::POST);
        assert!(authorization.is_empty());
        assert_eq!(body["category"], "tool_bug");
        assert!(requests.try_recv().is_err());
        server.abort();
    }

    #[tokio::test]
    async fn enrollment_failure_stops_before_sending() {
        let (endpoint, mut requests, server) = fixture(axum::http::StatusCode::CREATED, "").await;
        let error = submit_to(
            &payload("tool_bug"),
            || true,
            async { Ok(None) },
            &endpoint,
            async { Err("Installation challenge refused by API (429)".into()) },
        )
        .await
        .unwrap_err();
        assert!(error.contains("Bug report was not sent"));
        assert!(error.contains("429"));
        assert!(matches!(
            requests.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        server.abort();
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
            async { Ok(Some("installation-test-token".into())) },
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
