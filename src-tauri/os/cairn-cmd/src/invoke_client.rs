use serde::de::DeserializeOwned;
use serde_json::{json, Value};

#[derive(Clone, PartialEq)]
struct Credentials {
    token: Option<String>,
    operator_token: Option<String>,
}

pub(crate) struct InvokeClient {
    base_url: String,
    addressed_by_environment: bool,
    credentials: std::sync::Mutex<Credentials>,
    token_from_disk: bool,
    presents_operator: bool,
    operator_withheld: bool,
    http: reqwest::Client,
}

fn own_operator_token() -> Option<String> {
    cairn_common::auth::load_operator_token_from(&cairn_common::paths::cairn_home())
}

fn is_own_runner(url: &url::Url) -> bool {
    let loopback = match url.host() {
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        Some(url::Host::Domain(name)) => name.eq_ignore_ascii_case("localhost"),
        None => false,
    };
    loopback && url.port_or_known_default() == Some(cairn_common::paths::runner_port())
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
        let explicit = std::env::var("CAIRN_MCP_SECRET").ok();
        let run_id = std::env::var("CAIRN_RUN_ID").ok();
        let token_from_disk =
            explicit.is_none() && run_id.as_deref().unwrap_or_default().is_empty();
        Self {
            base_url: parsed.as_str().trim_end_matches('/').to_string(),
            addressed_by_environment,
            credentials: std::sync::Mutex::new(Credentials {
                token: cairn_common::auth::callback_token(
                    explicit,
                    run_id.as_deref(),
                    cairn_common::auth::load_local_mcp_token,
                ),
                operator_token: None,
            }),
            token_from_disk,
            presents_operator: false,
            operator_withheld: false,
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
            credentials: std::sync::Mutex::new(Credentials {
                token: cairn_common::auth::load_local_mcp_token(),
                operator_token: Some(operator_token),
            }),
            token_from_disk: true,
            presents_operator: true,
            operator_withheld: false,
            http,
        })
    }

    // WHY: this machine's operator credential is worth nothing to another runner and
    // everything to whoever receives it, so it goes only to this machine's own.
    pub(crate) fn with_operator_credential(mut self) -> Self {
        let own = url::Url::parse(&self.base_url).is_ok_and(|url| is_own_runner(&url));
        self.presents_operator = own;
        self.operator_withheld = !own;
        if own {
            self.held().operator_token = own_operator_token();
        }
        self
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Credentials> {
        self.credentials
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    // WHY: the runner may have replaced a secret since this process read it. Only a value
    // that changed on disk is worth a second request.
    fn reread(&self, refused: &Credentials) -> Option<Credentials> {
        let mut now = refused.clone();
        if self.token_from_disk {
            now.token = cairn_common::auth::load_local_mcp_token().or(now.token);
        }
        if self.presents_operator {
            now.operator_token = own_operator_token().or(now.operator_token);
        }
        if now == *refused {
            return None;
        }
        *self.held() = now.clone();
        Some(now)
    }

    async fn send(
        &self,
        command: &str,
        args: &Value,
        credentials: &Credentials,
    ) -> Result<(reqwest::StatusCode, String), String> {
        let mut request = self
            .http
            .post(format!("{}/api/invoke", self.base_url))
            .json(&json!({ "command": command, "args": args }));
        if let Some(token) = &credentials.token {
            request = request.bearer_auth(token);
        }
        if let Some(token) = &credentials.operator_token {
            request = request.header(cairn_common::auth::OPERATOR_TOKEN_HEADER, token);
        }
        let response = request.send().await.map_err(|error| {
            if error.is_connect() {
                if self.addressed_by_environment {
                    "Could not connect to the Cairn runner. Check that the runner named by CAIRN_CALLBACK_URL is running and reachable.".to_string()
                } else {
                    "Could not connect to the local Cairn runner. Start Cairn or cairn-orch for this home, then retry.".to_string()
                }
            } else {
                error.to_string()
            }
        })?;
        let status = response.status();
        let body = response.text().await.map_err(|error| error.to_string())?;
        Ok((status, body))
    }

    pub(crate) async fn invoke<T: DeserializeOwned>(
        &self,
        command: &str,
        args: Value,
    ) -> Result<T, String> {
        let presented = self.held().clone();
        let (mut status, mut body) = self.send(command, &args, &presented).await?;
        if matches!(status.as_u16(), 401 | 403) {
            if let Some(current) = self.reread(&presented) {
                (status, body) = self.send(command, &args, &current).await?;
            }
        }
        if !status.is_success() {
            if self.addressed_by_environment && is_relay_answer(status.as_u16(), &body) {
                return Err(relay_refusal_text(command));
            }
            let mut text = invoke_error_text(command, status.as_u16(), &body);
            if self.operator_withheld && matches!(status.as_u16(), 401 | 403) {
                text.push_str(&withheld_text(&self.base_url));
            }
            return Err(text);
        }
        serde_json::from_str(&body).map_err(|error| format!("invalid runner response: {error}"))
    }
}

// WHY: a relay serves only /api/mcp and answers /api/invoke with a bare 404; the runner always says
// something when it refuses.
fn is_relay_answer(status: u16, body: &str) -> bool {
    status == 404 && body.trim().is_empty()
}

fn withheld_text(base_url: &str) -> String {
    format!(
        " CAIRN_CALLBACK_URL points at {base_url}, which is not this machine's own runner, so this machine's operator credential was not sent. Run the command on the machine that runner is on."
    )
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

    #[tokio::test]
    async fn a_missing_runner_tells_sign_in_how_to_connect() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let mut client = InvokeClient {
            base_url: format!("http://{addr}"),
            addressed_by_environment: false,
            credentials: std::sync::Mutex::new(Credentials {
                token: None,
                operator_token: None,
            }),
            token_from_disk: false,
            presents_operator: false,
            operator_withheld: false,
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
        };
        let error = client
            .invoke::<Value>("connect_provider_oauth", json!({}))
            .await
            .unwrap_err();
        assert!(error.contains("Start Cairn or cairn-orch"));

        client.addressed_by_environment = true;
        let error = client
            .invoke::<Value>("connect_provider_oauth", json!({}))
            .await
            .unwrap_err();
        assert!(error.contains("CAIRN_CALLBACK_URL"));
    }

    #[test]
    fn only_this_machine_s_own_runner_is_sent_its_operator_credential() {
        let port = cairn_common::paths::runner_port();
        for (url, own) in [
            (format!("http://127.0.0.1:{port}"), true),
            (format!("http://localhost:{port}"), true),
            (format!("http://[::1]:{port}"), true),
            (format!("http://127.0.0.1:{}", port + 10_000), false),
            (format!("http://runner.example:{port}"), false),
            (format!("http://127.0.0.1.nip.io:{port}"), false),
        ] {
            assert_eq!(is_own_runner(&url::Url::parse(&url).unwrap()), own, "{url}");
        }
    }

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
