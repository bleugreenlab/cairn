use serde::de::DeserializeOwned;
use serde_json::{json, Value};

pub(crate) struct InvokeClient {
    base_url: String,
    addressed_by_environment: bool,
    token: Option<String>,
    operator_token: Option<String>,
    http: reqwest::Client,
}

impl InvokeClient {
    pub(crate) fn from_environment() -> Self {
        let from_environment = std::env::var("CAIRN_CALLBACK_URL").ok();
        let addressed_by_environment = from_environment.is_some();
        let callback = from_environment.unwrap_or_else(crate::cli::default_callback_url);
        let mut parsed = url::Url::parse(&callback).expect("callback URL is valid");
        parsed.set_path("");
        parsed.set_query(None);
        parsed.set_fragment(None);
        Self {
            base_url: parsed.as_str().trim_end_matches('/').to_string(),
            addressed_by_environment,
            token: cairn_common::auth::callback_token(
                std::env::var("CAIRN_MCP_SECRET").ok(),
                std::env::var("CAIRN_RUN_ID").ok().as_deref(),
                cairn_common::auth::load_local_mcp_token,
            ),
            operator_token: None,
            // WHY: no client timeout; a sign-in code exchange or enrollment start holds the request for
            // minutes and the runner owns each deadline.
            http: reqwest::Client::new(),
        }
    }

    pub(crate) fn local_operator() -> Result<Self, String> {
        let home = cairn_common::paths::cairn_home();
        let operator_token = cairn_common::auth::load_operator_token_from(&home)
            .ok_or_else(|| "The local runner's operator credential is unavailable. Start Cairn and run this command from your own terminal.".to_string())?;
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|error| error.to_string())?;
        Ok(Self {
            base_url: format!("http://127.0.0.1:{}", cairn_common::paths::runner_port()),
            addressed_by_environment: false,
            token: cairn_common::auth::load_local_mcp_token(),
            operator_token: Some(operator_token),
            http,
        })
    }

    pub(crate) fn with_operator_credential(mut self) -> Self {
        self.operator_token =
            cairn_common::auth::load_operator_token_from(&cairn_common::paths::cairn_home());
        self
    }

    pub(crate) async fn invoke<T: DeserializeOwned>(
        &self,
        command: &str,
        args: Value,
    ) -> Result<T, String> {
        let mut request = self
            .http
            .post(format!("{}/api/invoke", self.base_url))
            .json(&json!({ "command": command, "args": args }));
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        if let Some(token) = &self.operator_token {
            request = request.header(cairn_common::auth::OPERATOR_TOKEN_HEADER, token);
        }
        let response = request.send().await.map_err(|error| error.to_string())?;
        let status = response.status();
        let body = response.text().await.map_err(|error| error.to_string())?;
        if !status.is_success() {
            if self.addressed_by_environment && is_relay_answer(status.as_u16(), &body) {
                return Err(relay_refusal_text(command));
            }
            return Err(invoke_error_text(command, status.as_u16(), &body));
        }
        serde_json::from_str(&body).map_err(|error| format!("invalid runner response: {error}"))
    }
}

// WHY: a relay serves only /api/mcp and answers /api/invoke with a bare 404; the runner always says
// something when it refuses.
fn is_relay_answer(status: u16, body: &str) -> bool {
    status == 404 && body.trim().is_empty()
}

fn relay_refusal_text(command: &str) -> String {
    format!(
        "{command} talks to the runner directly, and this process reaches the runner only through its executor's relay, which carries MCP calls and nothing else. Run this from your own shell, outside a Cairn terminal."
    )
}

pub(crate) fn invoke_error_text(command: &str, status: u16, body: &str) -> String {
    let message = match serde_json::from_str::<Value>(body) {
        Ok(value) => value
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        Err(_) => body.trim().to_owned(),
    };
    if message.is_empty() {
        format!(
            "the runner refused {command} with HTTP {status} and said nothing about why. Its log is the only account of this step; check it before retrying."
        )
    } else {
        message
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_stage_specific_invoke_error_verbatim() {
        assert_eq!(
            invoke_error_text(
                "add_remote_executor",
                400,
                r#"{"error":"remote prerequisite preflight failed: binary missing"}"#
            ),
            "remote prerequisite preflight failed: binary missing"
        );
    }

    #[test]
    fn a_relay_s_bare_404_is_told_apart_from_the_runner_s_refusal() {
        assert!(is_relay_answer(404, ""));
        assert!(!is_relay_answer(404, r#"{"error":"no such command"}"#));
        assert!(!is_relay_answer(500, ""));
        let text = relay_refusal_text("add_remote_executor");
        assert!(
            text.contains("add_remote_executor") && text.contains("relay"),
            "{text}"
        );
    }

    #[test]
    fn a_failure_with_no_message_still_names_the_command_and_the_status() {
        for body in ["", "   ", "{}", r#"{"error":""}"#] {
            let text = invoke_error_text("remove_remote_executor", 500, body);
            assert!(text.contains("remove_remote_executor"), "{text}");
            assert!(text.contains("500"), "{text}");
        }
    }
}
