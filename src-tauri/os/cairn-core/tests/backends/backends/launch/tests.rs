use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use cairn_models::types::catalog::{
    claude_models, DiscoveredModel, ProviderModelCatalog, ServedVerb,
};

use cairn_core::internal::backends::launch::*;
use cairn_core::internal::backends::AgentBackend;
use cairn_core::internal::backends::CompletionError;
use cairn_core::internal::backends::CompletionFailure;
use cairn_core::internal::backends::CompletionOutcome;
use cairn_core::internal::backends::CompletionRequest;
use cairn_core::internal::backends::SessionConfig;
use cairn_core::internal::backends::{CompletionMessage, CompletionRole};
use cairn_core::internal::orchestrator::models::testing::bare_orchestrator;
use cairn_core::internal::orchestrator::models::testing::config;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_models::types::catalog::VerbKind;

const IMAGE_MODEL: &str = cairn_models::image::codex::CODEX_IMAGE_MODEL;

fn chat_model(id: &str) -> DiscoveredModel {
    let mut model = claude_models().remove(0);
    model.id = id.to_string();
    model.model = id.to_string();
    model.display_name = id.to_string();
    model
}

async fn codex_orchestrators() -> Vec<(&'static str, Orchestrator)> {
    let listed = bare_orchestrator().await;
    listed.turn_end_tails.set_inline(true);
    listed.seed_model_catalog_for_test(ProviderModelCatalog {
        backend: "codex".to_string(),
        models: vec![
            cairn_models::image::codex::discovered_model(),
            chat_model("gpt-5.5"),
        ],
        options: Vec::new(),
        refreshed_at: Some(1),
        error: None,
    });
    let failed = bare_orchestrator().await;
    failed.turn_end_tails.set_inline(true);
    failed.seed_model_catalog_for_test(ProviderModelCatalog {
        backend: "codex".to_string(),
        models: Vec::new(),
        options: Vec::new(),
        refreshed_at: None,
        error: Some("codex is not installed".to_string()),
    });
    vec![
        ("listed", listed),
        ("cold", bare_orchestrator().await),
        ("failed", failed),
    ]
}

struct Recording(Arc<AtomicUsize>);

impl AgentBackend for Recording {
    fn name(&self) -> &str {
        "Recording"
    }
    fn is_available(&self) -> Result<(), String> {
        Ok(())
    }
    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        Ok(Vec::new())
    }
    fn serves(&self, _: &Orchestrator, _: Option<&str>) -> Vec<ServedVerb> {
        Vec::new()
    }
    fn start_session(&self, _: SessionConfig, _: &Orchestrator, _: Admitted) -> Result<(), String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn complete(
        &self,
        _: CompletionRequest,
        _: &Orchestrator,
        _: Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(CompletionError::BackendUnavailable.into())
    }
    fn zero_data_retention(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        provider: &str,
        model: &str,
    ) -> Result<cairn_core::internal::backends::retention::ZdrMet, String> {
        cairn_core::internal::backends::backend_for_name(Some(provider))
            .zero_data_retention(orch, project_id, provider, model)
    }
    fn supports_resume(&self) -> bool {
        false
    }
    fn supports_warm_processes(&self) -> bool {
        false
    }
}

fn request(model: &str) -> CompletionRequest {
    CompletionRequest {
        system: None,
        messages: vec![CompletionMessage {
            role: CompletionRole::User,
            content: "hi".to_string(),
        }],
        model: model.to_string(),
        project_id: None,
        options: Default::default(),
        output_schema: None,
        timeout: std::time::Duration::from_secs(5),
        requirements: Default::default(),
        segments: Vec::new(),
        segment_codec: None,
        segment_frame: None,
    }
}

#[derive(Default)]
struct Chat(std::sync::Mutex<Vec<serde_json::Value>>);

impl cairn_models::interface::complete::Complete for Chat {
    fn complete(
        &self,
        call: cairn_models::interface::complete::CompletionCall<'_>,
    ) -> Result<cairn_models::interface::complete::CompletionReply, CompletionError> {
        self.0.lock().unwrap().push(call.body);
        Ok(cairn_models::interface::complete::CompletionReply::Chat(
            serde_json::from_value(serde_json::json!({
                "model": "openai/gpt-5",
                "choices": [{"message": {"role": "assistant", "content": "ok"}}]
            }))
            .unwrap(),
        ))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_gate_decides_zero_retention_for_every_openrouter_completion_and_session() {
    use cairn_core::internal::backends::retention::fixtures::{
        install_openrouter, require_zdr_of_openrouter, zdr_list,
    };
    use cairn_models::interface::retention::Requirements;
    use serde_json::json;

    let mut orch = bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let chat = Arc::new(Chat::default());
    let runtime = cairn_core::internal::orchestrator::models::ModelRuntime {
        complete: chat.clone(),
        ..orch.models_runtime().clone()
    };
    orch.set_models_runtime_for_test(runtime);
    install_openrouter(&orch);
    orch.seed_model_catalog_for_test(ProviderModelCatalog {
        backend: "claude".to_string(),
        models: claude_models(),
        options: Vec::new(),
        refreshed_at: Some(1),
        error: None,
    });
    zdr_list(&mut orch, &[("openai/gpt-5", "OpenAI", "openai", false)]);
    tokio::task::spawn_blocking(move || {
        let openrouter = cairn_core::internal::backends::openrouter::OpenRouterBackend;
        let required = |model: &str| CompletionRequest {
            requirements: Requirements::zero_data_retention(),
            ..request(model)
        };
        complete(&orch, "openrouter", &openrouter, required("openai/gpt-5")).unwrap();
        assert_eq!(
            chat.0.lock().unwrap()[0]["provider"],
            json!({"require_parameters": true, "zdr": true})
        );
        match complete(&orch, "openrouter", &openrouter, required("openai/gpt-4o")) {
            Err(LaunchError::Retention(_)) => {}
            other => panic!("expected the retention refusal, got {other:?}"),
        }
        let claude = cairn_core::internal::backends::claude::ClaudeBackend;
        match complete(&orch, "claude", &claude, required("opus")) {
            Err(LaunchError::Retention(_)) => {}
            other => panic!("expected the retention refusal, got {other:?}"),
        }
        assert_eq!(chat.0.lock().unwrap().len(), 1, "no refusal sent anything");

        require_zdr_of_openrouter(&orch);
        start_session(
            &orch,
            "openrouter",
            &openrouter,
            config("run-or", "session-or", "openai/gpt-4o", false),
        )
        .unwrap_err();
        complete(&orch, "openrouter", &openrouter, request("openai/gpt-5")).unwrap();
        assert_eq!(
            chat.0.lock().unwrap()[1]["provider"]["zdr"],
            json!(true),
            "a call that says nothing still carries the workspace's requirement"
        );
        assert_eq!(
            cairn_core::internal::backends::retention::admit(
                &orch,
                "claude",
                &claude,
                "opus",
                &Requirements::default(),
                None,
                VerbKind::Complete,
            ),
            Ok(None)
        );
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_contained_claude_launch_skips_the_host_network() {
    const CONTAINMENT: &str = "CAIRN_BENCH_CONTAINMENT";
    let contained = std::env::var_os(CONTAINMENT).is_some_and(|mode| mode == "project-v1");
    let orch = bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let claude = cairn_core::internal::backends::claude::ClaudeBackend;
    assert_eq!(
        claude.launch_needs_host_network(&orch, None, Some("sonnet")),
        !contained
    );
    if contained {
        return;
    }
    let name = format!(
        "{}::only_a_contained_claude_launch_skips_the_host_network",
        module_path!().split_once("::").unwrap().1
    );
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact", "--nocapture"])
        .env(CONTAINMENT, "project-v1")
        .output()
        .unwrap();
    let report = format!(
        "{}{}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(
        child.status.success() && report.contains("1 passed"),
        "{report}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn selection_passes_over_openrouter_models_the_workspace_retention_floor_rules_out() {
    use cairn_config::allotment::{model_ref, parse_allotment};
    use cairn_core::execution::model_selection::{testing::rung, SelectionSubject};
    use cairn_core::internal::backends::openrouter::models::decode_models;
    use cairn_core::internal::backends::retention::fixtures::{
        install_openrouter, require_zdr_of_openrouter, zdr_list,
    };
    use cairn_core::models::UpdateSettings;

    const PROJECT: &str = "project-coverage";
    const FREE: &str = "openrouter/stealth/ox-alpha";
    const ELIGIBLE: &str = "openrouter/openai/gpt-5";

    let mut orch = bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    orch.db.local.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
               VALUES ('ws-retention', 'Workspace', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project-coverage', 'ws-retention', 'Project', 'COVERAGE', '/tmp/cairn-retention-fixture', 1, 1);",
        )
        .await
        .unwrap();
    tokio::task::spawn_blocking(move || {
        install_openrouter(&orch);
        let mut models = orch.effective_models(None).unwrap();
        let band = models.bands()[0].id.clone();
        models
            .ladder
            .retain(|r| ![FREE, ELIGIBLE].contains(&model_ref(&r.model).as_str()));
        models
            .ladder
            .extend([rung(FREE, &band), rung(ELIGIBLE, &band)]);
        orch.update_settings(UpdateSettings {
            models: Some(models),
            ..Default::default()
        })
        .unwrap();
        orch.seed_model_catalog_for_test(ProviderModelCatalog {
            backend: "openrouter".into(),
            models: decode_models(
                r#"{"data":[
                    {"id":"stealth/ox-alpha","pricing":{"prompt":"0","completion":"0"}},
                    {"id":"openai/gpt-5","pricing":{"prompt":"0.00000125","completion":"0.00001"}}
                ]}"#,
            )
            .unwrap(),
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });

        let allotment = parse_allotment(&[FREE, ELIGIBLE]).unwrap();
        let pick = |orch: &Orchestrator| {
            orch.select_for_agent(
                PROJECT,
                None,
                &allotment,
                "test",
                SelectionSubject::default(),
            )
        };
        let listed = &[("openai/gpt-5", "OpenAI", "openai", false)];
        zdr_list(&mut orch, listed);
        assert_eq!(model_ref(&pick(&orch).unwrap().chosen), FREE);

        require_zdr_of_openrouter(&orch);
        let selected = pick(&orch).unwrap();
        assert_eq!(model_ref(&selected.chosen), ELIGIBLE);
        assert!(selected.candidates.iter().any(|c| c.model == FREE
            && c.ranked_cost().is_none()
            && c.note.starts_with("ruled out: zero data retention")
            && c.note.contains("has no endpoint for it")));

        zdr_list(&mut orch, &[]);
        let refusal = pick(&orch).unwrap_err();
        for expected in ["the workspace's OpenRouter setting", FREE, ELIGIBLE] {
            assert!(refusal.contains(expected), "{refusal}");
        }

        zdr_list(&mut orch, listed);
        let launched = Arc::new(AtomicUsize::new(0));
        start_session(
            &orch,
            "openrouter",
            &Recording(launched.clone()),
            config(
                "run-or",
                "session-or",
                selected.chosen.model.as_str(),
                false,
            ),
        )
        .unwrap();
        assert_eq!(launched.load(Ordering::SeqCst), 1);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_doors_refuse_a_model_that_does_not_serve_the_verb_before_the_backend_sees_it() {
    for (state, orch) in codex_orchestrators().await {
        tokio::task::spawn_blocking(move || doors_gate_on_the_verb(state, &orch))
            .await
            .unwrap();
    }
}

fn doors_gate_on_the_verb(state: &str, orch: &Orchestrator) {
    {
        let launched = Arc::new(AtomicUsize::new(0));
        let backend = Recording(launched.clone());

        start_session(
            orch,
            "codex",
            &backend,
            config("run-image", "session-image", IMAGE_MODEL, false),
        )
        .unwrap_err();
        match complete(orch, "codex", &backend, request(IMAGE_MODEL)) {
            Err(LaunchError::Unserved(refusal)) => {
                assert_eq!(refusal.verb, VerbKind::Complete);
            }
            other => panic!("expected the gate's refusal, got {other:?}"),
        }
        assert_eq!(
            launched.load(Ordering::SeqCst),
            0,
            "nothing reached the backend"
        );

        start_session(
            orch,
            "codex",
            &backend,
            config("run-chat", "session-chat", "gpt-5.5", false),
        )
        .unwrap();
        let mut unnamed = config("run-default", "session-default", "unused", false);
        unnamed.model = None;
        start_session(orch, "codex", &backend, unnamed).unwrap();
        assert!(matches!(
            complete(orch, "codex", &backend, request("gpt-5.5")),
            Err(LaunchError::Completion(CompletionFailure {
                error: CompletionError::BackendUnavailable,
                account_id: None,
            }))
        ));
        start_session(
            orch,
            "codex",
            &backend,
            config("run-new", "session-new", "gpt-6-preview", false),
        )
        .unwrap();
        assert_eq!(launched.load(Ordering::SeqCst), 4, "{state}");
    }
}
