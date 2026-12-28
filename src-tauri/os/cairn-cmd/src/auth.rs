use crate::invoke_client::InvokeClient;
use serde::Deserialize;
use serde_json::json;
use std::future::Future;
use std::io::Write;
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(clap::Subcommand, Clone, Debug)]
pub(crate) enum AuthCommand {
    /// Sign a subscription into a runner-managed provider profile.
    ///
    /// Prints a URL to open on any device; sign in there and paste the code it
    /// shows. Works over SSH and on hosts with no browser. Provider account ids
    /// for `--account` are listed by `cairn read cairn://settings`.
    Login {
        /// Provider to sign in to.
        provider: AuthProvider,
        /// Re-authenticate this existing managed account in place instead of
        /// adding a new one. Its id, profile, and routing position are kept.
        #[arg(long)]
        account: Option<String>,
        /// Make a new account private to this project id instead of shared.
        #[arg(long)]
        project: Option<String>,
    },
}

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AuthProvider {
    /// A Claude subscription (Pro/Max/Team), through the Claude CLI.
    Claude,
    /// A Google AI subscription, through the Antigravity CLI. A macOS runner
    /// prints no URL: finish in the browser that opens there.
    Agy,
}

impl AuthProvider {
    fn api_provider(self) -> &'static str {
        match self {
            Self::Claude => "anthropic",
            Self::Agy => "agy",
        }
    }

    fn argument(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Agy => "agy",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Claude => "Claude",
            Self::Agy => "Antigravity",
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Account {
    id: String,
    label: String,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    plan: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
enum ConnectResponse {
    Connected {
        account: Account,
    },
    #[serde(rename_all = "camelCase")]
    Pending {
        login_id: String,
        #[serde(default)]
        manual_url: Option<String>,
        #[serde(default)]
        warning: Option<String>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
enum PollResponse {
    #[serde(rename_all = "camelCase")]
    Pending {
        #[serde(default)]
        manual_url: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Reconnecting {
        #[serde(default)]
        manual_url: Option<String>,
    },
    Connected {
        account: Account,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
enum SubmitResponse {
    Connected { account: Account },
    InvalidCode { message: String },
}

trait SignInApi {
    async fn connect(
        &self,
        provider: AuthProvider,
        project: Option<&str>,
        account: Option<&str>,
    ) -> Result<ConnectResponse, String>;
    async fn poll(&self, login_id: &str) -> Result<PollResponse, String>;
    async fn submit(&self, login_id: &str, code: &str) -> Result<SubmitResponse, String>;
    async fn cancel(&self, login_id: &str) -> Result<(), String>;
}

impl SignInApi for InvokeClient {
    async fn connect(
        &self,
        provider: AuthProvider,
        project: Option<&str>,
        account: Option<&str>,
    ) -> Result<ConnectResponse, String> {
        self.invoke(
            "connect_provider_oauth",
            json!({ "apiProvider": provider.api_provider(), "projectId": project, "accountId": account }),
        )
        .await
    }

    async fn poll(&self, login_id: &str) -> Result<PollResponse, String> {
        self.invoke("poll_provider_oauth", json!({ "loginId": login_id }))
            .await
    }

    async fn submit(&self, login_id: &str, code: &str) -> Result<SubmitResponse, String> {
        self.invoke(
            "submit_provider_oauth_code",
            json!({ "loginId": login_id, "code": code }),
        )
        .await
    }

    async fn cancel(&self, login_id: &str) -> Result<(), String> {
        self.invoke("cancel_provider_oauth", json!({ "loginId": login_id }))
            .await
    }
}

#[derive(Debug, PartialEq)]
enum SignInOutcome {
    Connected(Account),
    Failed(String),
    Cancelled { interrupted: bool },
}

impl SignInOutcome {
    fn exit_code(&self) -> i32 {
        match self {
            Self::Connected(_) => 0,
            Self::Cancelled { interrupted: true } => 130,
            Self::Failed(_) | Self::Cancelled { interrupted: false } => 1,
        }
    }
}

const PROMPT: &str = "Code: ";

fn show_link(url: &str, out: &mut impl Write, err: &mut impl Write) {
    let _ = writeln!(
        err,
        "Open this URL on any device, sign in, then paste the code it shows:"
    );
    let _ = writeln!(out, "{url}");
    let _ = out.flush();
    let _ = write!(err, "{PROMPT}");
    let _ = err.flush();
}

async fn sign_in(
    api: &impl SignInApi,
    request: &LoginRequest,
    mut lines: mpsc::Receiver<String>,
    interrupt: impl Future<Output = ()>,
    poll_interval: Duration,
    out: &mut impl Write,
    err: &mut impl Write,
) -> SignInOutcome {
    tokio::pin!(interrupt);

    let started = tokio::select! {
        started = api.connect(request.provider, request.project.as_deref(), request.account.as_deref()) => started,
        () = &mut interrupt => return SignInOutcome::Cancelled { interrupted: true },
    };
    let (login_id, manual_url, warning) = match started {
        Err(error) => return SignInOutcome::Failed(error),
        Ok(ConnectResponse::Connected { account }) => return SignInOutcome::Connected(account),
        Ok(ConnectResponse::Pending {
            login_id,
            manual_url,
            warning,
        }) => (login_id, manual_url, warning),
    };
    if manual_url.is_none() && request.provider == AuthProvider::Claude {
        let _ = api.cancel(&login_id).await;
        return SignInOutcome::Failed(format!(
            "the {} CLI started signing in but printed no paste-code URL, so there is no way to finish from here. Check the runner log for its output.",
            request.provider.name()
        ));
    }

    if let Some(warning) = warning {
        let _ = writeln!(err, "{warning}");
    }
    let mut link_shown = manual_url.is_some();
    match &manual_url {
        Some(url) => show_link(url, out, err),
        None => {
            let _ = writeln!(
                err,
                "Waiting for the sign-in URL. If a browser opens on the runner's machine, finish there instead."
            );
        }
    }

    let mut ticker = tokio::time::interval(poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // WHY: tokio's first interval tick fires immediately.
    ticker.tick().await;

    loop {
        let line = tokio::select! {
            line = lines.recv() => line,
            _ = ticker.tick() => {
                match api.poll(&login_id).await {
                    Ok(
                        PollResponse::Pending { manual_url }
                        | PollResponse::Reconnecting { manual_url },
                    ) => {
                        if let (false, Some(url)) = (link_shown, manual_url) {
                            show_link(&url, out, err);
                            link_shown = true;
                        }
                        continue;
                    }
                    Ok(PollResponse::Connected { account }) => {
                        let _ = writeln!(err);
                        return SignInOutcome::Connected(account);
                    }
                    Err(error) => {
                        let _ = writeln!(err);
                        return SignInOutcome::Failed(error);
                    }
                }
            }
            () = &mut interrupt => {
                let _ = writeln!(err);
                let _ = api.cancel(&login_id).await;
                return SignInOutcome::Cancelled { interrupted: true };
            }
        };
        let Some(line) = line else {
            let _ = writeln!(err);
            let _ = api.cancel(&login_id).await;
            return SignInOutcome::Cancelled { interrupted: false };
        };
        if !link_shown {
            let _ = writeln!(err, "The sign-in URL is not ready yet.");
            continue;
        }
        let code = line.trim();
        if code.is_empty() {
            let _ = write!(err, "{PROMPT}");
            let _ = err.flush();
            continue;
        }

        let submitted = tokio::select! {
            submitted = api.submit(&login_id, code) => submitted,
            () = &mut interrupt => {
                let _ = writeln!(err);
                let _ = api.cancel(&login_id).await;
                return SignInOutcome::Cancelled { interrupted: true };
            }
        };
        match submitted {
            Ok(SubmitResponse::Connected { account }) => return SignInOutcome::Connected(account),
            Ok(SubmitResponse::InvalidCode { message }) => {
                let _ = writeln!(err, "{message}");
                let _ = writeln!(err, "That wasn't a complete code; paste it again.");
                let _ = write!(err, "{PROMPT}");
                let _ = err.flush();
                ticker.reset();
            }
            // WHY: the runner already retired the session on a failed exchange, so it is not cancelled.
            Err(error) => {
                return SignInOutcome::Failed(format!(
                    "{error}\nSign-in codes are single-use; run `{}` again.",
                    request.command_line()
                ));
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct LoginRequest {
    provider: AuthProvider,
    account: Option<String>,
    project: Option<String>,
}

impl LoginRequest {
    fn command_line(&self) -> String {
        let mut command = format!("cairn auth login {}", self.provider.argument());
        if let Some(account) = &self.account {
            command.push_str(&format!(" --account {account}"));
        }
        if let Some(project) = &self.project {
            command.push_str(&format!(" --project {project}"));
        }
        command
    }
}

fn format_connected(account: &Account, request: &LoginRequest) -> String {
    let kind = if request.account.is_some() {
        "re-authenticated"
    } else {
        "new account"
    };
    format!(
        "Signed in to {name}: {}\n  email:   {}\n  plan:    {}\n  account: {} ({kind})\nNew {name} sessions on this runner can now route to this profile.",
        account.label,
        account.email.as_deref().unwrap_or("-"),
        account.plan.as_deref().unwrap_or("-"),
        account.id,
        name = request.provider.name(),
    )
}

fn stdin_lines() -> mpsc::Receiver<String> {
    let (tx, rx) = mpsc::channel(1);
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        let mut line = String::new();
        loop {
            line.clear();
            match stdin.read_line(&mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) => {
                    if tx.blocking_send(line.clone()).is_err() {
                        return;
                    }
                }
            }
        }
    });
    rx
}

pub(crate) async fn run(command: AuthCommand) -> i32 {
    let AuthCommand::Login {
        provider,
        account,
        project,
    } = command;
    let request = LoginRequest {
        provider,
        account,
        project,
    };
    let client = InvokeClient::from_environment();
    let interrupt = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    let outcome = sign_in(
        &client,
        &request,
        stdin_lines(),
        interrupt,
        Duration::from_secs(2),
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    )
    .await;
    match &outcome {
        SignInOutcome::Connected(account) => println!("{}", format_connected(account, &request)),
        SignInOutcome::Failed(error) => eprintln!("cairn auth login: {error}"),
        SignInOutcome::Cancelled { .. } => {
            eprintln!("cairn auth login: cancelled; nothing was saved.")
        }
    }
    outcome.exit_code()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    #[derive(Default)]
    struct ScriptedApi {
        connect: Mutex<Option<Result<ConnectResponse, String>>>,
        polls: Mutex<VecDeque<Result<PollResponse, String>>>,
        submits: Mutex<VecDeque<Result<SubmitResponse, String>>>,
        calls: Mutex<Vec<String>>,
    }

    impl ScriptedApi {
        fn new(connect: Result<ConnectResponse, String>) -> Self {
            Self {
                connect: Mutex::new(Some(connect)),
                ..Default::default()
            }
        }

        fn submits(self, submits: Vec<Result<SubmitResponse, String>>) -> Self {
            *self.submits.lock().unwrap() = submits.into();
            self
        }

        fn polls(self, polls: Vec<Result<PollResponse, String>>) -> Self {
            *self.polls.lock().unwrap() = polls.into();
            self
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }

        fn record(&self, call: String) {
            self.calls.lock().unwrap().push(call);
        }
    }

    impl SignInApi for ScriptedApi {
        async fn connect(
            &self,
            _provider: AuthProvider,
            project: Option<&str>,
            account: Option<&str>,
        ) -> Result<ConnectResponse, String> {
            self.record(format!("connect {project:?} {account:?}"));
            self.connect.lock().unwrap().take().expect("one connect")
        }

        async fn poll(&self, login_id: &str) -> Result<PollResponse, String> {
            self.record(format!("poll {login_id}"));
            self.polls
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(PollResponse::Pending { manual_url: None }))
        }

        async fn submit(&self, login_id: &str, code: &str) -> Result<SubmitResponse, String> {
            self.record(format!("submit {login_id} {code}"));
            self.submits
                .lock()
                .unwrap()
                .pop_front()
                .expect("a scripted submit answer")
        }

        async fn cancel(&self, login_id: &str) -> Result<(), String> {
            self.record(format!("cancel {login_id}"));
            Ok(())
        }
    }

    fn account(id: &str) -> Account {
        Account {
            id: id.into(),
            label: "op@example.com".into(),
            email: Some("op@example.com".into()),
            plan: Some("max".into()),
        }
    }

    fn pending(manual_url: Option<&str>) -> Result<ConnectResponse, String> {
        Ok(ConnectResponse::Pending {
            login_id: "login-1".into(),
            manual_url: manual_url.map(Into::into),
            warning: None,
        })
    }

    const URL: &str = "https://claude.com/cai/oauth/authorize?code=true";

    fn new_account() -> LoginRequest {
        LoginRequest {
            provider: AuthProvider::Claude,
            account: None,
            project: None,
        }
    }

    fn typed(lines: &[&str], hold_open: bool) -> mpsc::Receiver<String> {
        let (tx, rx) = mpsc::channel(lines.len().max(1));
        for line in lines {
            tx.try_send(format!("{line}\n")).unwrap();
        }
        if hold_open {
            std::mem::forget(tx);
        }
        rx
    }

    struct Run {
        outcome: SignInOutcome,
        out: String,
        err: String,
    }

    async fn drive(
        api: &ScriptedApi,
        request: &LoginRequest,
        lines: mpsc::Receiver<String>,
        interrupt: impl Future<Output = ()>,
    ) -> Run {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let outcome = sign_in(
            api,
            request,
            lines,
            interrupt,
            Duration::from_millis(5),
            &mut out,
            &mut err,
        )
        .await;
        Run {
            outcome,
            out: String::from_utf8(out).unwrap(),
            err: String::from_utf8(err).unwrap(),
        }
    }

    #[tokio::test]
    async fn an_already_signed_in_profile_connects_without_a_prompt() {
        let api = ScriptedApi::new(Ok(ConnectResponse::Connected {
            account: account("acc_1"),
        }));
        let run = drive(
            &api,
            &new_account(),
            typed(&[], true),
            std::future::pending(),
        )
        .await;
        assert_eq!(run.outcome, SignInOutcome::Connected(account("acc_1")));
        assert_eq!(run.outcome.exit_code(), 0);
        assert!(run.out.is_empty(), "{}", run.out);
        assert_eq!(api.calls(), ["connect None None"]);
    }

    #[tokio::test]
    async fn an_incomplete_code_reprompts_under_the_same_session() {
        let api = ScriptedApi::new(pending(Some(URL))).submits(vec![
            Ok(SubmitResponse::InvalidCode {
                message: "Invalid code. Please make sure the full code was copied.".into(),
            }),
            Ok(SubmitResponse::Connected {
                account: account("acc_1"),
            }),
        ]);
        let run = drive(
            &api,
            &new_account(),
            typed(&["garbage", "", "good#state"], true),
            std::future::pending(),
        )
        .await;

        assert_eq!(run.outcome, SignInOutcome::Connected(account("acc_1")));
        assert_eq!(run.out, format!("{URL}\n"));
        assert!(run.err.contains("Invalid code."), "{}", run.err);
        assert!(run.err.contains("paste it again"), "{}", run.err);
        let submits: Vec<_> = api
            .calls()
            .into_iter()
            .filter(|call| call.starts_with("submit"))
            .collect();
        assert_eq!(
            submits,
            ["submit login-1 garbage", "submit login-1 good#state"],
            "the empty line is re-prompted locally, never submitted"
        );
        assert!(!api.calls().iter().any(|call| call.starts_with("cancel")));
    }

    #[tokio::test]
    async fn a_failed_exchange_reports_the_runner_and_does_not_cancel_a_dead_session() {
        let api = ScriptedApi::new(pending(Some(URL))).submits(vec![Err(
            "Login failed: Request failed with status code 400".into(),
        )]);
        let request = LoginRequest {
            provider: AuthProvider::Claude,
            account: Some("acc_9".into()),
            project: None,
        };
        let run = drive(
            &api,
            &request,
            typed(&["spent#code"], true),
            std::future::pending(),
        )
        .await;

        let SignInOutcome::Failed(message) = &run.outcome else {
            panic!("expected failure, got {:?}", run.outcome);
        };
        assert!(
            message.starts_with("Login failed: Request failed with status code 400\n"),
            "{message}"
        );
        assert!(
            message.contains("single-use; run `cairn auth login claude --account acc_9` again"),
            "{message}"
        );
        assert_eq!(run.outcome.exit_code(), 1);
        assert!(!api.calls().iter().any(|call| call.starts_with("cancel")));
    }

    #[tokio::test]
    async fn a_session_without_a_paste_url_is_cancelled() {
        let api = ScriptedApi::new(pending(None));
        let run = drive(
            &api,
            &new_account(),
            typed(&[], true),
            std::future::pending(),
        )
        .await;
        assert!(
            matches!(&run.outcome, SignInOutcome::Failed(message) if message.contains("no paste-code URL")),
            "{:?}",
            run.outcome
        );
        assert_eq!(api.calls(), ["connect None None", "cancel login-1"]);
    }

    #[tokio::test]
    async fn an_antigravity_link_that_arrives_late_is_shown_once_and_takes_the_code() {
        let reconnecting: PollResponse = serde_json::from_value(json!({
            "status": "reconnecting", "email": "op@example.com", "manualUrl": URL,
        }))
        .unwrap();
        let api = ScriptedApi::new(pending(None))
            .polls(vec![
                Ok(PollResponse::Pending { manual_url: None }),
                Ok(reconnecting),
                Ok(PollResponse::Pending {
                    manual_url: Some(URL.into()),
                }),
            ])
            .submits(vec![Ok(SubmitResponse::Connected {
                account: account("acc_1"),
            })]);
        let request = LoginRequest {
            provider: AuthProvider::Agy,
            ..new_account()
        };
        let (tx, rx) = mpsc::channel(2);
        tx.try_send("early\n".into()).unwrap();
        let typing = async {
            let polls = || {
                api.calls()
                    .iter()
                    .filter(|call| *call == "poll login-1")
                    .count()
            };
            while polls() < 4 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            tx.send("good\n".into()).await.unwrap();
        };
        let (run, ()) = tokio::join!(drive(&api, &request, rx, std::future::pending()), typing);

        assert_eq!(run.outcome, SignInOutcome::Connected(account("acc_1")));
        assert_eq!(run.out, format!("{URL}\n"));
        let calls = api.calls();
        assert!(!calls.iter().any(|call| call.starts_with("cancel")));
        assert_eq!(calls.last().unwrap(), "submit login-1 good");
    }

    #[tokio::test]
    async fn end_of_input_cancels_the_session() {
        let api = ScriptedApi::new(pending(Some(URL)));
        let run = drive(
            &api,
            &new_account(),
            typed(&[], false),
            std::future::pending(),
        )
        .await;
        assert_eq!(run.outcome, SignInOutcome::Cancelled { interrupted: false });
        assert_eq!(run.outcome.exit_code(), 1);
        assert_eq!(
            api.calls().last().map(String::as_str),
            Some("cancel login-1")
        );
    }

    #[tokio::test]
    async fn ctrl_c_cancels_the_session() {
        let api = ScriptedApi::new(pending(Some(URL)));
        let run = drive(
            &api,
            &new_account(),
            typed(&[], true),
            tokio::time::sleep(Duration::from_millis(20)),
        )
        .await;
        assert_eq!(run.outcome, SignInOutcome::Cancelled { interrupted: true });
        assert_eq!(run.outcome.exit_code(), 130);
        assert_eq!(
            api.calls().last().map(String::as_str),
            Some("cancel login-1")
        );
    }

    #[tokio::test]
    async fn a_session_that_settles_by_itself_ends_the_wait() {
        let api = ScriptedApi::new(pending(Some(URL))).polls(vec![
            Ok(PollResponse::Pending { manual_url: None }),
            Ok(PollResponse::Connected {
                account: account("acc_1"),
            }),
        ]);
        let run = drive(
            &api,
            &new_account(),
            typed(&[], true),
            std::future::pending(),
        )
        .await;
        assert_eq!(run.outcome, SignInOutcome::Connected(account("acc_1")));
        assert!(!api.calls().iter().any(|call| call.starts_with("submit")));
    }

    #[tokio::test]
    async fn an_expired_session_reports_the_runners_reason() {
        let api = ScriptedApi::new(pending(Some(URL))).polls(vec![Err(
            "Claude sign-in timed out before it finished.".into(),
        )]);
        let run = drive(
            &api,
            &new_account(),
            typed(&[], true),
            std::future::pending(),
        )
        .await;
        assert_eq!(
            run.outcome,
            SignInOutcome::Failed("Claude sign-in timed out before it finished.".into())
        );
    }

    #[test]
    fn connect_parses_the_runner_contract() {
        let pending: ConnectResponse = serde_json::from_value(json!({
            "status": "pending", "loginId": "abc", "manualUrl": URL,
        }))
        .unwrap();
        assert!(matches!(
            pending,
            ConnectResponse::Pending { login_id, manual_url: Some(url), .. } if login_id == "abc" && url == URL
        ));
        let invalid: SubmitResponse =
            serde_json::from_value(json!({ "status": "invalidCode", "message": "Invalid code." }))
                .unwrap();
        assert!(
            matches!(invalid, SubmitResponse::InvalidCode { message } if message == "Invalid code.")
        );
        let connected: PollResponse = serde_json::from_value(json!({
            "status": "connected",
            "account": {"id": "acc_1", "label": "op@example.com", "apiProvider": "anthropic",
                        "source": "configured", "authType": "claude_profile",
                        "email": "op@example.com", "plan": "max"}
        }))
        .unwrap();
        assert!(
            matches!(connected, PollResponse::Connected { account: a } if a == account("acc_1"))
        );
    }

    #[test]
    fn the_report_names_the_account_and_whether_it_was_new() {
        let report = format_connected(&account("acc_1"), &new_account());
        assert!(report.contains("account: acc_1 (new account)"), "{report}");
        assert!(report.contains("plan:    max"), "{report}");
        assert!(report.contains("can now route to this profile"), "{report}");
        let reauth = LoginRequest {
            provider: AuthProvider::Claude,
            account: Some("acc_1".into()),
            project: None,
        };
        assert!(format_connected(&account("acc_1"), &reauth).contains("(re-authenticated)"));
        let agy = LoginRequest {
            provider: AuthProvider::Agy,
            ..new_account()
        };
        assert_eq!(agy.command_line(), "cairn auth login agy");
        assert!(format_connected(&account("acc_1"), &agy).starts_with("Signed in to Antigravity:"));
    }
}
