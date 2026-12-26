use cairn_core::internal::backends::{CompletionOutcome, CompletionRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{Model, Preset};
use cairn_core::responses::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use serde_json::{json, Map, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

async fn test_orchestrator() -> Orchestrator {
    let temp = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(temp.join("responses.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp.join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    orch
}

#[tokio::test]
async fn capabilities_offer_no_image_only_model() {
    use cairn_models::types::catalog::{DiscoveredModel, ProviderModelCatalog};
    let orch = test_orchestrator().await;
    let chat = |id: &str| {
        let mut model: DiscoveredModel = cairn_models::image::codex::discovered_model();
        model.id = id.into();
        model.model = id.into();
        model.display_name = id.into();
        model.modalities = None;
        model.serves = None;
        model
    };
    let mut openrouter_image = cairn_models::image::codex::discovered_model();
    openrouter_image.id = "bfl/flux".into();
    openrouter_image.model = "bfl/flux".into();
    openrouter_image.serves.as_mut().unwrap()[0].wire =
        cairn_models::types::catalog::Wire::OpenRouterImages;
    for (backend, models) in [
        (
            "codex",
            vec![
                chat("gpt-coverage"),
                cairn_models::image::codex::discovered_model(),
            ],
        ),
        ("openrouter", vec![chat("chat/model"), openrouter_image]),
    ] {
        orch.seed_model_catalog_for_test(ProviderModelCatalog {
            backend: backend.to_string(),
            models,
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });
    }
    let capabilities = model_capabilities(&orch, None, None, None);
    let exact = |backend: &str| -> Vec<String> {
        capabilities
            .backends
            .iter()
            .filter(|capability| capability.backend == backend)
            .flat_map(|capability| capability.selections.iter())
            .filter(|selection| selection.kind == "model")
            .map(|selection| selection.model.clone())
            .collect()
    };
    assert_eq!(exact("codex"), ["gpt-coverage"]);
    assert_eq!(exact("openrouter"), ["chat/model"]);
}

async fn codex_image_orchestrator() -> Orchestrator {
    codex_image_orchestrator_discovered(true).await
}

async fn codex_image_orchestrator_discovered(discovered: bool) -> Orchestrator {
    use cairn_models::types::catalog::ProviderModelCatalog;
    let orch = test_orchestrator().await;
    assert!(orch.provider_enabled("codex"));
    let mut store = orch.get_credential_store().unwrap_or_else(|| {
        cairn_core_base::identity::local::credential_store_from_git_config(&orch.config_dir)
    });
    store.add_account(
        cairn_core::credentials::ApiProvider::OpenAI,
        "OpenAI key".into(),
        cairn_core::credentials::ProviderAuth::ApiKey {
            value: "sk-responses-test".into(),
        },
        None,
        0,
    );
    orch.save_credential_store(store).unwrap();
    if !discovered {
        return orch;
    }
    orch.seed_model_catalog_for_test(ProviderModelCatalog {
        backend: "codex".to_string(),
        models: vec![cairn_models::image::codex::discovered_model()],
        options: Vec::new(),
        refreshed_at: Some(1),
        error: None,
    });
    orch
}

fn image_pinned() -> ResponseDefinition {
    parse_definition(&format!(
            "---\nname: Image pinned\ndescription: pinned to an image model\nmodels: [codex/{}]\n---\nSay hi",
            cairn_models::image::codex::CODEX_IMAGE_MODEL
        ))
        .unwrap()
}

fn assert_names_the_image_model(text: &str) {
    let model = cairn_models::image::codex::CODEX_IMAGE_MODEL;
    assert!(
        text.contains(&format!("'{model}' on codex serves only image")),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_pin_to_an_image_model_fails_validation_and_invocation_naming_it() {
    let orch = codex_image_orchestrator().await;
    let definition = image_pinned();

    validate_runnable_model(&orch, &definition, None, None).unwrap_err();

    let refused = invoke_definition(
        &orch,
        &definition,
        &json!({}),
        "image-pinned",
        ResponseCaller::Internal {
            label: "test".into(),
        },
    )
    .await
    .unwrap_err();
    match &refused {
        ResponseError::BackendUnavailable(text) => {
            assert_names_the_image_model(text);
        }
        other => panic!("expected selection's refusal, got {other:?}"),
    }
    let journal = cairn_core_base::storage::list_response_invocations(
        &orch.db.local,
        "workspace",
        "image-pinned",
        10,
    )
    .await
    .unwrap();
    assert_eq!(journal.len(), 1, "the refusal is journaled");
}

#[test]
fn discovery_failure_represents_saved_exact_pin_as_recovery_only() {
    let selection =
        saved_discovery_selection("openrouter", "saved/model", Some("catalog offline")).unwrap();
    assert_eq!(selection.value, "openrouter/saved/model");
    assert!(!selection.runnable);
    assert!(saved_discovery_selection("openrouter", "removed/model", None).is_none());
}

fn definition() -> ResponseDefinition {
    parse_definition("---\nname: Test\ndescription: test response\nvariables:\n  - name: required\n    required: true\n  - name: optional\n    default: fallback\noutput: text\n---\n{{required}} / {{ optional }}").unwrap()
}

fn plan_definition(example_output: &str) -> Result<ResponseDefinition, String> {
    parse_definition(&format!(
            "---\nname: Plan\ndescription: plan response\nvariables:\n  - name: subject\n    required: true\noutput: plan\nexamples:\n  - input:\n      subject: parser\n    output: {example_output}\n---\nPlan {{{{subject}}}}"
        ))
}

#[test]
fn a_json_example_is_shown_in_the_order_the_grammar_enforces() {
    for authored in [
        r#"'{"summary":"s","content":"c","title":"t"}'"#,
        "{ summary: s, content: c, title: t }",
    ] {
        let definition = plan_definition(authored).unwrap();
        let schema = definition.output_schema().unwrap();
        let shown = example_output_text(&definition.examples[0].output, schema.as_ref()).unwrap();
        assert_eq!(
            shown, r#"{"title":"t","content":"c","summary":"s"}"#,
            "{authored}"
        );
    }
}

fn schema_definition(
    output_schema: &Value,
    example_output: &Value,
) -> Result<ResponseDefinition, String> {
    parse_definition(&format!(
            "---\nname: T\ndescription: t\noutput: {output_schema}\nexamples:\n  - input: {{}}\n    output: '{}'\n---\nWrite",
            example_output.to_string().replace('\'', "''")
        ))
}

#[test]
fn an_example_under_a_nullable_object_is_shown_in_its_object_branchs_order() {
    let schema = json!({
        "type": "object",
        "required": ["result"],
        "properties": {
            "result": {
                "anyOf": [
                    {
                        "type": "object",
                        "required": ["title"],
                        "properties": {
                            "title": { "type": "string" },
                            "summary": { "type": "string" }
                        }
                    },
                    { "type": "null" }
                ]
            }
        }
    });
    let definition = schema_definition(
        &schema,
        &json!({ "result": { "title": "t", "summary": "s" } }),
    )
    .unwrap();
    let shown = example_output_text(
        &definition.examples[0].output,
        definition.output_schema().unwrap().as_ref(),
    )
    .unwrap();
    assert_eq!(shown, r#"{"result":{"title":"t","summary":"s"}}"#);
}

#[test]
fn an_example_whose_branches_disagree_on_key_order_is_refused_at_load() {
    let branch = |required: &str| {
        json!({
            "type": "object",
            "required": [required],
            "properties": { "alpha": { "type": "string" }, "beta": { "type": "string" } }
        })
    };
    let schema = json!({
        "type": "object",
        "properties": { "pick": { "anyOf": [branch("alpha"), branch("beta")] } }
    });
    schema_definition(&schema, &json!({ "pick": { "alpha": "a", "beta": "b" } })).unwrap_err();
}

#[test]
fn an_example_that_cannot_teach_its_json_contract_is_refused() {
    plan_definition("'Title: t'").unwrap_err();
    plan_definition("{ title: t }").unwrap_err();
    let text = parse_definition(
            "---\nname: T\ndescription: t\noutput: text\nexamples:\n  - input: {}\n    output: 'Title: t'\n---\nWrite",
        )
        .unwrap();
    assert_eq!(
        example_output_text(&text.examples[0].output, None).unwrap(),
        "Title: t"
    );
}

fn pinned(timeout_secs: u64) -> ResponseDefinition {
    parse_definition(&format!(
            "---\nname: Pinned\ndescription: pinned response\nmodels: [openrouter/test-model]\ntimeout: {timeout_secs}s\n---\nAnswer"
        ))
        .unwrap()
}

#[test]
fn a_definition_timeout_past_the_run_batch_ceiling_is_refused() {
    let ceiling = MAX_RESPONSE_TIMEOUT.as_secs();
    assert_eq!(pinned(ceiling).timeout, MAX_RESPONSE_TIMEOUT);
    parse_definition(&format!(
            "---\nname: Pinned\ndescription: pinned response\nmodels: [openrouter/test-model]\ntimeout: {}s\n---\nAnswer",
            ceiling + 1
        ))
        .unwrap_err();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detached_request_logs_its_tail_once_it_returns() {
    const TARGET: &str = "cairn_core::responses";
    cairn_core::log_capture::capture_log(TARGET);
    let orch = test_orchestrator().await;
    let responses = orch.config_dir.join("responses");
    std::fs::create_dir_all(&responses).unwrap();
    for (id, prompt) in [("tail-answered", "Answer"), ("tail-detached", "Detach")] {
        std::fs::write(
                responses.join(format!("{id}.md")),
                format!("---\nname: Tail\ndescription: tail\nmodels: [openrouter/test-model]\ntimeout: 300s\n---\n{prompt}"),
            )
            .unwrap();
    }
    let (open_gate, gate) = std::sync::mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    test_completion::install(
        &orch.config_dir,
        Arc::new(move |_, request: CompletionRequest, _| {
            if request.messages.last().unwrap().content == "Detach" {
                gate.lock().unwrap().recv().unwrap();
            }
            Ok(CompletionOutcome {
                text: "answer".into(),
                reasoning: None,
                parsed: None,
                model: "test-model".into(),
                usage: Default::default(),
                latency_ms: 1,
                account_id: None,
                segment_stats: None,
            })
        }),
    );
    let caller = || ResponseCaller::Internal {
        label: "test".into(),
    };
    let lines_for = |id: &str| {
        let marker = format!(" response_id={id} ");
        cairn_core::log_capture::captured_log(TARGET)
            .into_iter()
            .filter(|line| line.contains(&marker))
            .collect::<Vec<_>>()
    };

    invoke(&orch, "tail-answered", &json!({}), caller(), None, None)
        .await
        .expect("the normal path answers its caller");

    let bound = InvocationBound {
        limit: Duration::from_secs(60),
        cap: None,
    };
    let (interrupter, interrupt) = interruption();
    let args = json!({});
    let (released, ()) = tokio::join!(
        invoke(
            &orch,
            "tail-detached",
            &args,
            caller(),
            Some(&bound),
            Some(&interrupt),
        ),
        async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            interrupter.interrupt(Interruption::Cancelled("stopped".into()));
        }
    );
    assert_eq!(released, Err(ResponseError::Cancelled("stopped".into())));
    assert!(
        lines_for("tail-detached").is_empty(),
        "nothing logs until the detached request returns"
    );
    open_gate.send(()).unwrap();

    let waited = std::time::Instant::now();
    let line = loop {
        if let Some(line) = lines_for("tail-detached").pop() {
            break line;
        }
        assert!(
            waited.elapsed() < Duration::from_secs(10),
            "the detached request never logged its return"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(lines_for("tail-detached").len(), 1, "exactly one line");
    let journal = cairn_core_base::storage::list_response_invocations(
        &orch.db.local,
        "workspace",
        "tail-detached",
        10,
    )
    .await
    .unwrap();
    let field = |key: &str| {
        line.split(' ')
            .find_map(|pair| pair.strip_prefix(&format!("{key}=")))
            .unwrap_or_else(|| panic!("no {key} in {line}"))
            .to_string()
    };
    assert_eq!(field("journal_id"), journal[0].id);
}

#[test]
fn shared_template_fixture_validates_and_renders_response_policy() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../src/test/fixtures/text-template.json");
    let cases: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    for case in cases {
        let mut response = definition();
        response.template = case["source"].as_str().unwrap().into();
        let names = case["response"]["names"].as_array().unwrap();
        let unique: std::collections::BTreeSet<_> =
            names.iter().map(|name| name.as_str().unwrap()).collect();
        response.variables = unique
            .iter()
            .map(|name| serde_json::from_value(json!({"name":name})).unwrap())
            .collect();
        response.validate().unwrap();
        assert_eq!(
            json!(template_variables(&response.template)),
            case["response"]["names"]
        );
        let args: Map<String, Value> = unique
            .iter()
            .map(|name| (name.to_string(), json!(format!("<{name}>"))))
            .collect();
        let expected: String = case["response"]["segments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|segment| {
                segment
                    .get("literal")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("<{}>", segment["name"].as_str().unwrap()))
            })
            .collect();
        assert_eq!(
            response.render(&Value::Object(args)).unwrap(),
            expected,
            "{}",
            case["name"]
        );
    }
}

#[test]
fn shared_template_escape_and_response_policy() {
    let response = parse_definition(
            "---\nname: Test\ndescription: test\n---\n\\{{missing}} {{ a.b }} {{my-field}} {{ a b }} {{#if x}} {{\"key\": 1}} {{}} {{"
        ).unwrap();
    assert_eq!(
        response.render(&json!({})).unwrap(),
        "{{missing}} {{ a.b }} {{my-field}} {{ a b }} {{#if x}} {{\"key\": 1}} {{}} {{"
    );
    parse_definition("---\nname: Test\ndescription: test\n---\n{{missing}}").unwrap_err();
}

#[test]
fn shared_template_preserves_response_value_policy() {
    let response = parse_definition(
            "---\nname: Test\ndescription: test\nvariables:\n  - name: value\n    required: true\n  - name: optional\n---\n{{value}}/{{ optional }}"
        ).unwrap();
    assert_eq!(
        response.render(&json!({"value": {"x":[1,2]}})).unwrap(),
        "{\"x\":[1,2]}/"
    );
    assert_eq!(
        response.render(&json!({"value": 1.2345})).unwrap(),
        "1.2345/"
    );
    assert_eq!(
        response.render(&json!({"value": "{{optional}}"})).unwrap(),
        "{{optional}}/"
    );
    response.render(&json!({})).unwrap_err();
    assert_eq!(
        definition().render(&json!({"required":"ok"})).unwrap(),
        "ok / fallback"
    );
}

#[test]
fn rejects_missing_and_undeclared_arguments() {
    definition()
        .render(&json!({"required": "ok", "extra": true}))
        .unwrap_err();
}

#[test]
fn validates_declared_variable_values() {
    let response = parse_definition(
            "---\nname: Test\ndescription: test\nvariables:\n  - name: surface\n    default: imessage\n    values: [imessage, telegram]\n---\n{{surface}}",
        )
        .unwrap();
    assert_eq!(response.render(&json!({})).unwrap(), "imessage");
    assert_eq!(
        response.render(&json!({"surface": "telegram"})).unwrap(),
        "telegram"
    );
    response.render(&json!({"surface": "email"})).unwrap_err();
    parse_definition(
            "---\nname: Test\ndescription: test\nvariables:\n  - name: surface\n    default: email\n    values: [imessage, telegram]\n---\n{{surface}}",
        )
        .unwrap_err();
}

#[test]
fn validates_text_and_json_schema_outputs() {
    assert_eq!(
        definition().validate_output("plain", None).unwrap(),
        ValidatedOutput::Text("plain".into())
    );
    let mut structured = definition();
    structured.output = OutputContract::Schema(
        json!({"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}),
    );
    assert!(matches!(
        structured.validate_output(r#"{"answer":"yes"}"#, None),
        Ok(ValidatedOutput::Json(_))
    ));
    structured
        .validate_output(r#"{"answer":1}"#, None)
        .unwrap_err();
}

#[test]
fn names_its_allotment_and_refuses_the_retired_model_keys() {
    for key in ["tier: sm", "model: exact", "backend: openrouter"] {
        parse_definition(&format!(
            "---\nname: Test\ndescription: test\n{key}\n---\nprompt"
        ))
        .unwrap_err();
    }
    let pinned = parse_definition(
            "---\nname: Test\ndescription: test\nmodels: [openrouter/exact]\noptions:\n  reasoningEffort: low\n---\nprompt"
        ).unwrap();
    let named: Vec<String> = pinned
        .models
        .iter()
        .flatten()
        .map(ToString::to_string)
        .collect();
    assert_eq!(named, ["openrouter/exact"]);
    let preset = Preset {
        model: Model::new("exact"),
        options: pinned.options,
    };
    assert_eq!(preset.to_extras().reasoning_effort.as_deref(), Some("low"));
}

#[test]
fn closed_model_validation_accepts_only_offered_selection_identities() {
    let capabilities = ResponseModelCapabilities {
        backends: vec![ResponseBackendCapability {
            backend: "openrouter".into(),
            label: "OpenRouter".into(),
            runnable: true,
            unavailable_reason: None,
            selections: vec![ResponseModelSelection {
                kind: "model".into(),
                value: "openrouter/auto".into(),
                label: "Exact".into(),
                backend: "openrouter".into(),
                model: "openrouter/auto".into(),
                legacy_values: vec![],
                runnable: true,
                unavailable_reason: None,
            }],
        }],
    };
    let naming = |model: &str| {
        let mut authored = definition();
        authored.models = Some(vec![
            cairn_config::allotment::AllotmentEntry::parse(model).unwrap()
        ]);
        authored
    };
    let authored = naming("openrouter/openrouter/auto");
    assert!(is_offered_model_selection_for_test(
        &authored,
        &capabilities
    ));
    assert!(!is_offered_model_selection_for_test(
        &naming("ghost/openrouter/auto"),
        &capabilities
    ));
    let mut unavailable = capabilities.clone();
    unavailable.backends[0].selections[0].runnable = false;
    assert!(!is_offered_model_selection_for_test(
        &authored,
        &unavailable
    ));
}
