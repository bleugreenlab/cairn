use std::sync::OnceLock;
use std::time::Duration;

use serde_json::{json, Value};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_ERROR_CHARS: usize = 400;

#[derive(Debug, Clone)]
pub struct LinearUrls {
    pub graphql: String,
    pub authorize: String,
    pub token: String,
    pub revoke: String,
}

impl Default for LinearUrls {
    fn default() -> Self {
        Self {
            graphql: "https://api.linear.app/graphql".into(),
            authorize: "https://linear.app/oauth/authorize".into(),
            token: "https://api.linear.app/oauth/token".into(),
            revoke: "https://api.linear.app/oauth/revoke".into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiError {
    Unauthorized(String),
    InsufficientScope(String),
    Rejected(String),
    Retryable(String),
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unauthorized(detail)
            | Self::InsufficientScope(detail)
            | Self::Rejected(detail)
            | Self::Retryable(detail) => f.write_str(detail),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Installation {
    pub app_user_id: String,
    pub organization_id: String,
    pub organization_name: String,
    pub organization_url_key: Option<String>,
}

async fn client() -> Result<&'static reqwest::Client, ApiError> {
    static CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    if CLIENT.get().is_none() {
        cairn_tls::ready().await;
    }
    CLIENT
        .get_or_init(|| {
            cairn_tls::client_builder()
                .timeout(REQUEST_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|error| format!("could not build the Linear client: {error}"))
        })
        .as_ref()
        .map_err(|error| ApiError::Retryable(error.clone()))
}

fn error_text(errors: &Value) -> String {
    errors[0]["extensions"]["userPresentableMessage"]
        .as_str()
        .or_else(|| errors[0]["message"].as_str())
        .unwrap_or("no detail")
        .chars()
        .take(MAX_ERROR_CHARS)
        .collect()
}

fn names_a_missing_scope(errors: &Value) -> bool {
    let error = &errors[0];
    [
        &error["message"],
        &error["extensions"]["userPresentableMessage"],
    ]
    .into_iter()
    .filter_map(Value::as_str)
    .any(|text| text.to_ascii_lowercase().contains("invalid scope"))
}

// WHY: Linear reports rate limits and bad tokens as GraphQL errors under HTTP 400 or 200, so the
// status alone cannot tell a permanent rejection from one worth retrying.
fn classify(status: u16, body: &Value) -> ApiError {
    let errors = &body["errors"];
    let code = errors[0]["extensions"]["code"].as_str().unwrap_or_default();
    let detail = format!(
        "Linear refused the request ({status}): {}",
        error_text(errors)
    );
    if names_a_missing_scope(errors) {
        return ApiError::InsufficientScope(detail);
    }
    match (status, code) {
        (401, _) | (_, "AUTHENTICATION_ERROR") => ApiError::Unauthorized(detail),
        (429, _) | (500..=599, _) | (_, "RATELIMITED" | "INTERNAL_SERVER_ERROR") => {
            ApiError::Retryable(detail)
        }
        _ => ApiError::Rejected(detail),
    }
}

async fn graphql(
    urls: &LinearUrls,
    token: &str,
    query: &str,
    variables: Value,
) -> Result<Value, ApiError> {
    let response = client()
        .await?
        .post(&urls.graphql)
        .bearer_auth(token)
        .json(&json!({ "query": query, "variables": variables }))
        .send()
        .await
        .map_err(|error| {
            ApiError::Retryable(format!("could not reach Linear: {}", error.without_url()))
        })?;
    let status = response.status().as_u16();
    let body: Value = match response.bytes().await {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        Err(error) => {
            return Err(ApiError::Retryable(format!(
                "Linear's reply was cut off: {}",
                error.without_url()
            )))
        }
    };
    let failed = body["errors"]
        .as_array()
        .is_some_and(|errors| !errors.is_empty());
    if failed || !(200..300).contains(&status) {
        return Err(classify(status, &body));
    }
    if !body["data"].is_object() {
        return Err(ApiError::Retryable(
            "Linear's reply was not a GraphQL response".into(),
        ));
    }
    Ok(body["data"].clone())
}

fn succeeded(data: &Value, mutation: &str) -> Result<(), ApiError> {
    if data[mutation]["success"].as_bool() == Some(true) {
        return Ok(());
    }
    Err(ApiError::Rejected(format!(
        "Linear did not accept {mutation}"
    )))
}

pub async fn installation(urls: &LinearUrls, token: &str) -> Result<Installation, ApiError> {
    let data = graphql(
        urls,
        token,
        "query CairnInstallation { viewer { id } organization { id name urlKey } }",
        json!({}),
    )
    .await?;
    let text = |pointer: &str| {
        data.pointer(pointer)
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    match (
        text("/viewer/id"),
        text("/organization/id"),
        text("/organization/name"),
    ) {
        (Some(app_user_id), Some(organization_id), Some(organization_name)) => Ok(Installation {
            app_user_id,
            organization_id,
            organization_name,
            organization_url_key: text("/organization/urlKey"),
        }),
        _ => Err(ApiError::Rejected(
            "Linear did not say which workspace this app is installed in".into(),
        )),
    }
}

pub async fn create_activity(
    urls: &LinearUrls,
    token: &str,
    session_id: &str,
    id: &str,
    content: &Value,
    ephemeral: bool,
) -> Result<(), ApiError> {
    let mut input = json!({ "id": id, "agentSessionId": session_id, "content": content });
    if ephemeral {
        input["ephemeral"] = json!(true);
    }
    let data = graphql(
        urls,
        token,
        "mutation CairnActivity($input: AgentActivityCreateInput!) { agentActivityCreate(input: $input) { success } }",
        json!({ "input": input }),
    )
    .await?;
    succeeded(&data, "agentActivityCreate")
}

pub async fn create_comment(
    urls: &LinearUrls,
    token: &str,
    linear_issue_id: &str,
    id: &str,
    body: &str,
) -> Result<(), ApiError> {
    let data = graphql(
        urls,
        token,
        "mutation CairnComment($input: CommentCreateInput!) { commentCreate(input: $input) { success } }",
        json!({ "input": { "id": id, "issueId": linear_issue_id, "body": body } }),
    )
    .await?;
    succeeded(&data, "commentCreate")
}

fn found(looked_up: Result<Value, ApiError>, field: &str, id: &str) -> Result<bool, ApiError> {
    match looked_up {
        Ok(data) => Ok(data[field]["id"].as_str() == Some(id)),
        Err(ApiError::Rejected(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

pub async fn activity_exists(urls: &LinearUrls, token: &str, id: &str) -> Result<bool, ApiError> {
    let looked_up = graphql(
        urls,
        token,
        "query CairnActivityExists($id: String!) { agentActivity(id: $id) { id } }",
        json!({ "id": id }),
    )
    .await;
    found(looked_up, "agentActivity", id)
}

pub async fn comment_exists(urls: &LinearUrls, token: &str, id: &str) -> Result<bool, ApiError> {
    let looked_up = graphql(
        urls,
        token,
        "query CairnCommentExists($id: String) { comment(id: $id) { id } }",
        json!({ "id": id }),
    )
    .await;
    found(looked_up, "comment", id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limits_and_bad_tokens_are_told_apart_from_rejections() {
        let coded =
            |code: &str| json!({ "errors": [{ "message": "m", "extensions": { "code": code } }] });
        assert!(matches!(
            classify(400, &coded("RATELIMITED")),
            ApiError::Retryable(_)
        ));
        assert!(matches!(
            classify(200, &coded("AUTHENTICATION_ERROR")),
            ApiError::Unauthorized(_)
        ));
        assert!(matches!(
            classify(400, &coded("INVALID_INPUT")),
            ApiError::Rejected(_)
        ));
        assert!(matches!(
            classify(502, &Value::Null),
            ApiError::Retryable(_)
        ));
    }

    #[test]
    fn a_missing_scope_is_known_by_its_message_whatever_the_code() {
        let text = "Invalid scope: `write` required";
        for error in [
            json!({ "message": text }),
            json!({ "message": text, "extensions": { "code": "AUTHENTICATION_ERROR" } }),
            json!({ "message": "m", "extensions": { "userPresentableMessage": text } }),
        ] {
            assert_eq!(
                classify(400, &json!({ "errors": [error] })),
                ApiError::InsufficientScope(format!("Linear refused the request (400): {text}"))
            );
        }
    }
}
