use cairn_core::internal::orchestrator::claude_credentials::testing::{
    claude_feeds, keep_codex_logins_alive, sweep_claude_credentials,
};
use cairn_core::internal::orchestrator::Orchestrator;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_models::accounts::{ApiProvider, ProviderAuth};
use cairn_models::claude::feeds::testing::SyntheticBroker;
use cairn_models::claude::tokens::ClaudeOAuth;
use cairn_models::interface::session::{SecretEnv, SessionControl, SessionInput};
use cairn_models::subscription::testing::RotatingClaude;
use cairn_models::subscription::ModelHost;
use cairn_models::wire::MessageContent;
use cairn_session::agent_process::process::{ControlHandle, RunHandle};

use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};

const RUN: &str = "run-live";
const HOUR_MS: i64 = 60 * 60 * 1000;

type Pushes = Arc<Mutex<Vec<u64>>>;

struct RecordingControl(Pushes);

impl SessionControl for RecordingControl {
    fn open_turn(
        &mut self,
        _content: &MessageContent,
        _author: cairn_models::interface::session::InputAuthor,
    ) -> Result<(), cairn_models::interface::session::InputError> {
        Ok(())
    }
    fn send(
        &mut self,
        _input: &SessionInput<'_>,
    ) -> Result<(), cairn_models::interface::session::InputError> {
        Ok(())
    }
    fn interrupt(
        &mut self,
        _cause: cairn_models::interface::session::InterruptCause,
    ) -> Result<cairn_models::interface::session::InterruptDisposition, String> {
        Ok(cairn_models::interface::session::InterruptDisposition::SessionStays)
    }
    fn set_model(&mut self, _model: &str) -> Result<(), String> {
        Ok(())
    }
    fn set_permission_mode(&mut self, _mode: &str) -> Result<(), String> {
        Ok(())
    }
    fn update_credential(&mut self, _env: &SecretEnv, generation: u64) -> Result<(), String> {
        self.0.lock().unwrap().push(generation);
        Ok(())
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

async fn orchestrator(broker: &SyntheticBroker) -> (Orchestrator, String) {
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let db = LocalDb::open(root.join("orch.db")).await.unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .subscriptions(Arc::new(RotatingClaude::default()))
    .provider_secrets(Arc::new(broker.clone()))
    .build();
    let first = ClaudeOAuth::parse(
        &serde_json::json!({
            "accessToken": "at-1",
            "expiresAt": now_ms() + 8 * HOUR_MS,
        })
        .to_string(),
    )
    .unwrap()
    .stamped(1, now_ms());
    let account = orch
        .add_account(
            ApiProvider::Anthropic,
            "claude".to_string(),
            ProviderAuth::ClaudeProfile {
                oauth: Some(first.to_json()),
            },
            None,
        )
        .unwrap()
        .id;
    (orch, account)
}

fn pushed(pushes: &Pushes) -> Vec<u64> {
    pushes.lock().unwrap().clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_process_is_fed_while_its_handle_is_registered() {
    let (orch, account) = orchestrator(&SyntheticBroker::default()).await;
    let pushes = Pushes::default();
    let control: ControlHandle = Arc::new(Mutex::new(Some(
        Box::new(RecordingControl(pushes.clone())) as Box<dyn SessionControl>,
    )));
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        control.clone(),
        Some(format!("session-{RUN}")),
        None,
    );
    handle.credential_feed = Some(claude_feeds(&orch).register(RUN, &account, 1, control));
    orch.process_state
        .register_process(RUN.into(), handle)
        .unwrap();

    RotatingClaude::rotate(&orch, &account);
    let deadline = Instant::now() + Duration::from_secs(5);
    while pushed(&pushes).is_empty() {
        assert!(Instant::now() < deadline, "timed out waiting for the push");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(pushed(&pushes), vec![2]);

    assert!(orch.process_state.stop_and_remove(RUN));
    RotatingClaude::rotate(&orch, &account);
    sweep_claude_credentials(&orch);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(pushed(&pushes), vec![2], "a removed process is not fed");
    let metadata = ModelHost::store(&orch).metadata().unwrap().unwrap();
    assert_eq!(metadata.accounts.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_process_sweep_never_asks_for_a_locked_store() {
    let broker = SyntheticBroker::default();
    let (orch, account) = orchestrator(&broker).await;
    let _feed = claude_feeds(&orch).register(RUN, &account, 1, Arc::new(Mutex::new(None)));
    broker.set_unavailable(true);

    for _ in 0..3 {
        sweep_claude_credentials(&orch);
        keep_codex_logins_alive(&orch);
    }
    assert_eq!(broker.prompts(), 0);
}
