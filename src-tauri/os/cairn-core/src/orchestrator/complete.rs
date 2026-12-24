use std::collections::HashMap;
use std::time::Duration;

use cairn_models::interface::retention::{CostSource, Requirements, ZeroDataRetention};
use cairn_models::interface::{Catalog, ModelScope, Models, NoOffer, OfferQuery};
use cairn_models::types::catalog::VerbKind;
use cairn_models::types::usage::MeteredUsage;
use serde_json::Value;

use super::Orchestrator;
use crate::backends::{CompletionMessage, CompletionRequest, CompletionRole};
use crate::models::decision::SegmentSource;
use crate::models::{Model, Preset, PresetOptionValue};
use crate::responses::{
    InvocationBound, InvocationInterrupt, OutputContract, PreparedCompletion, ResponseCaller,
    ResponseDefinition,
};

pub const COMPLETE_RESPONSE_ID: &str = "builtin:models-complete";

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10 * 60);

const OPTIONS: &[&str] = &["reasoningEffort", "serviceTier", "fastMode"];

const ALTERNATIVES_NAMED: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum DoorRole {
    User,
    Assistant,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DoorMessage {
    pub role: DoorRole,
    pub content: String,
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct CompleteDoorRequest {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub prompt: Option<String>,
    #[serde(default)]
    pub messages: Option<Vec<DoorMessage>>,
    #[serde(default)]
    pub system: Option<String>,
    #[serde(default)]
    pub options: HashMap<String, PresetOptionValue>,
    #[serde(default)]
    pub output: Option<Value>,
    #[serde(default)]
    pub segments: Vec<SegmentSource>,
    #[serde(default)]
    pub segment_codec: Option<String>,
    #[serde(default)]
    pub segment_frame: Option<String>,
    #[serde(default)]
    pub requirements: Requirements,
}

#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompleteUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompleteOutcome {
    pub text: String,
    pub reasoning: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured: Option<Value>,
    pub model: String,
    pub provider: String,
    pub usage: CompleteUsage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment_stats: Option<cairn_models::decide::segments::SegmentStats>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_source: Option<CostSource>,
    pub latency_ms: u64,
    pub history: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zero_data_retention: Option<ZeroDataRetention>,
    #[serde(skip)]
    pub rejected_usage: Option<CompleteUsage>,
}

fn complete_offers_named(catalog: &Catalog) -> String {
    let all: Vec<String> = catalog
        .offers_serving(VerbKind::Complete)
        .into_iter()
        .map(|offer| format!("{}/{}", offer.provider, offer.model))
        .collect();
    let mut named = all
        .iter()
        .take(ALTERNATIVES_NAMED)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if all.len() > ALTERNATIVES_NAMED {
        named.push_str(&format!(" and {} more", all.len() - ALTERNATIVES_NAMED));
    }
    named
}

pub fn check_output_schema(schema: &Value) -> Result<(), String> {
    if !schema.is_object() {
        return Err("`output` must be a JSON Schema object.".to_string());
    }
    jsonschema::validator_for(schema)
        .map(|_| ())
        .map_err(|error| format!("`output` is not a valid JSON Schema: {error}"))
}

fn conversation(request: &CompleteDoorRequest) -> Result<Vec<CompletionMessage>, String> {
    let messages = match (&request.prompt, &request.messages) {
        (Some(_), Some(_)) => {
            return Err("Give `prompt` or `messages`, not both.".to_string())
        }
        (None, None) => {
            return Err(
                "Give the text to complete: `prompt` (one user message) or `messages` (the conversation so far, ending with a user message)."
                    .to_string(),
            )
        }
        (Some(prompt), None) => vec![CompletionMessage {
            role: CompletionRole::User,
            content: prompt.clone(),
        }],
        (None, Some(messages)) => messages
            .iter()
            .map(|message| CompletionMessage {
                role: match message.role {
                    DoorRole::User => CompletionRole::User,
                    DoorRole::Assistant => CompletionRole::Assistant,
                },
                content: message.content.clone(),
            })
            .collect(),
    };
    if let Some(index) = messages
        .iter()
        .position(|message| message.content.trim().is_empty())
    {
        return Err(format!(
            "Message {index} is empty; every message needs content."
        ));
    }
    match messages.last() {
        Some(last) if last.role == CompletionRole::User => Ok(messages),
        Some(_) => Err(
            "`messages` must end with a user message: that is the turn the model answers."
                .to_string(),
        ),
        None => Err("`messages` is empty.".to_string()),
    }
}

impl Orchestrator {
    pub async fn complete_named(
        &self,
        project_id: Option<&str>,
        caller: ResponseCaller,
        args: Value,
        bound: &InvocationBound,
        interrupt: Option<&InvocationInterrupt>,
    ) -> Result<CompleteOutcome, String> {
        let request: CompleteDoorRequest = serde_json::from_value(args.clone()).map_err(|error| {
            format!(
                "cairn://models/complete takes {{model, prompt | messages, system?, options?, output?, segments?, segmentCodec?, segmentFrame?, requirements?}} in payload.args_json: {error}. Read cairn://models/complete for the shape."
            )
        })?;
        let catalog = self
            .catalog(&ModelScope {
                project_id: project_id.map(str::to_string),
            })
            .map_err(|error| format!("the model catalog is unavailable: {error}"))?;
        let Some(model) = request
            .model
            .as_deref()
            .map(str::trim)
            .filter(|model| !model.is_empty())
        else {
            let lead = "Name the model to complete with (a catalog id or provider/model): this door never chooses one";
            let offers = complete_offers_named(&catalog);
            return Err(if offers.is_empty() {
                let nothing = NoOffer {
                    verb: VerbKind::Complete,
                    requested: None,
                    detail: None,
                    ambiguous: false,
                };
                format!("{lead}. {nothing}")
            } else {
                format!("{lead}; offers that serve complete: {offers}.")
            });
        };
        let offer = catalog
            .offer_for(OfferQuery {
                requested: Some(model),
                ..OfferQuery::new(VerbKind::Complete)
            })
            .map_err(|mut refusal| {
                let offers = complete_offers_named(&catalog);
                if !offers.is_empty() && !refusal.ambiguous {
                    let suffix = format!("offers that serve complete: {offers}");
                    refusal.detail = Some(match refusal.detail.take() {
                        Some(detail) => format!("{detail}; {suffix}"),
                        None => suffix,
                    });
                }
                refusal.to_string()
            })?;
        let problems = super::decide::segment_input_problems(
            &request.segments,
            request.segment_codec.as_deref(),
            request.segment_frame.as_deref(),
        );
        if !problems.is_empty() {
            return Err(problems.join("; "));
        }
        if !request.segments.is_empty() {
            let capabilities = offer.completion_segments().ok_or_else(|| {
                format!(
                    "{}/{} does not advertise segment mounting for complete. Choose a segment-capable offer in cairn://models/catalog or omit segments.",
                    offer.provider, offer.model
                )
            })?;
            for (key, value, supported) in [
                (
                    "segmentCodec",
                    &request.segment_codec,
                    &capabilities.segment_codecs,
                ),
                (
                    "segmentFrame",
                    &request.segment_frame,
                    &capabilities.segment_frames,
                ),
            ] {
                if let Some(value) = value.as_ref().filter(|value| !supported.contains(value)) {
                    let choices = if supported.is_empty() {
                        "none advertised".to_string()
                    } else {
                        supported.join(", ")
                    };
                    return Err(format!(
                        "{}/{} does not advertise {key} {value:?} for complete (accepted: {choices}). Choose a listed value or omit {key} for the server's default.",
                        offer.provider, offer.model
                    ));
                }
            }
        }
        let messages = conversation(&request)?;
        if let Some(unknown) = request
            .options
            .keys()
            .find(|key| !OPTIONS.contains(&key.as_str()))
        {
            return Err(format!(
                "Unknown option '{unknown}'; a completion takes {}.",
                OPTIONS.join(", ")
            ));
        }
        if let Some(schema) = &request.output {
            check_output_schema(schema)?;
        }

        let zero_data_retention = crate::backends::retention::admit(
            self,
            &offer.provider,
            crate::backends::backend_for_name(Some(&offer.provider)).as_ref(),
            &offer.model,
            &request.requirements,
            project_id,
            VerbKind::Complete,
        )?
        .map(|admitted| admitted.report);

        let timeout = bound.limit.min(REQUEST_TIMEOUT);
        let definition = ResponseDefinition {
            name: "models-complete".to_string(),
            description: String::new(),
            models: Some(vec![cairn_config::allotment::AllotmentEntry::Model(
                crate::models::ModelSelection::new(
                    offer.provider.clone(),
                    Model::new(&offer.model),
                ),
            )]),
            options: request.options.clone(),
            tier: None,
            model: None,
            backend: None,
            variables: Vec::new(),
            output: request
                .output
                .clone()
                .map_or_else(OutputContract::default, OutputContract::Schema),
            timeout,
            examples: Vec::new(),
            template: String::new(),
        };
        let completion = CompletionRequest {
            system: request.system.clone(),
            messages,
            model: offer.model.clone(),
            project_id: project_id.map(str::to_string),
            options: Preset {
                model: Model::new(&offer.model),
                options: request.options.clone(),
            }
            .to_extras(),
            output_schema: request.output.clone(),
            timeout,
            requirements: request.requirements,
            segments: request.segments,
            segment_codec: request.segment_codec,
            segment_frame: request.segment_frame,
        };
        let rendered = match &request.system {
            Some(system) => format!("[system]\n{system}\n\n{}", completion.single_prompt()),
            None => completion.single_prompt(),
        };
        let outcome = crate::responses::invoke_prepared(
            self,
            &definition,
            PreparedCompletion {
                rendered,
                model: Model::new(&offer.model),
                backend: offer.provider.clone(),
                request: completion,
                output_schema: request.output.clone(),
            },
            COMPLETE_RESPONSE_ID,
            caller,
            &args,
            Some(bound),
            interrupt,
        )
        .await
        .map_err(|error| error.to_string())?;
        let history = match self.project_key(project_id).await {
            Some(key) => format!(
                "cairn://p/{key}/responses/{COMPLETE_RESPONSE_ID}/history/{}",
                outcome.seq
            ),
            None => format!(
                "cairn://responses/{COMPLETE_RESPONSE_ID}/history/{}",
                outcome.seq
            ),
        };
        let (cost, cost_source) = self.call_cost(
            project_id,
            &offer.provider,
            &offer.model,
            &MeteredUsage::from_prompt(
                outcome.input_tokens,
                outcome.cached_input_tokens,
                outcome.output_tokens,
                outcome.cost,
            ),
        );
        Ok(CompleteOutcome {
            text: outcome.text,
            reasoning: outcome.reasoning,
            structured: outcome.parsed,
            model: outcome.model,
            provider: outcome.backend,
            usage: CompleteUsage {
                input_tokens: outcome.input_tokens,
                output_tokens: outcome.output_tokens,
                cached_input_tokens: outcome.cached_input_tokens,
                reasoning_tokens: outcome.reasoning_tokens,
            },
            segment_stats: outcome.segment_stats,
            cost,
            cost_source,
            latency_ms: outcome.latency_ms,
            history,
            zero_data_retention,
            rejected_usage: outcome.rejected.map(|tokens| CompleteUsage {
                input_tokens: tokens.input_tokens,
                output_tokens: tokens.output_tokens,
                cached_input_tokens: tokens.cached_input_tokens,
                reasoning_tokens: tokens.reasoning_tokens,
            }),
        })
    }

    async fn project_key(&self, project_id: Option<&str>) -> Option<String> {
        self.db
            .local
            .query_opt(
                "SELECT key FROM projects WHERE id = ?1",
                (project_id?.to_string(),),
                |row| cairn_core_base::storage::RowExt::text(row, 0),
            )
            .await
            .ok()
            .flatten()
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::CompleteOutcome;
    use crate::backends::{CompletionOutcome, CompletionRequest};
    use crate::credentials::CustomProtocol;
    use crate::orchestrator::Orchestrator;
    use crate::responses::{InvocationBound, ResponseCaller};
    use cairn_models::types::usage::{Charge, Measure, Meter, MeteredUsage};
    use serde_json::Value;
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    pub async fn workspace(
        answers: Vec<&str>,
    ) -> (Orchestrator, Arc<Mutex<Vec<CompletionRequest>>>, String) {
        workspace_with_replies(
            answers
                .into_iter()
                .map(|text| (text, usage(None), None))
                .collect(),
        )
        .await
    }

    pub fn usage(detail: Option<u64>) -> MeteredUsage {
        let mut measures = vec![
            Measure {
                meter: Meter::tokens(Charge::Input),
                quantity: 12,
            },
            Measure {
                meter: Meter::tokens(Charge::Output),
                quantity: 3,
            },
        ];
        if let Some(quantity) = detail {
            measures.extend([
                Measure {
                    meter: Meter::tokens(Charge::CacheRead),
                    quantity,
                },
                Measure {
                    meter: Meter::tokens(Charge::Reasoning),
                    quantity,
                },
            ]);
        }
        MeteredUsage {
            measures,
            cost_usd: Some(0.0002),
        }
    }

    pub async fn workspace_with_replies(
        replies: Vec<(&str, MeteredUsage, Option<&str>)>,
    ) -> (Orchestrator, Arc<Mutex<Vec<CompletionRequest>>>, String) {
        let (orch, _, key) = crate::orchestrator::decide_fixtures::workspace_with_server(
            CustomProtocol::OpenAiChatCompletions,
            None,
            "qwen3",
            Vec::new(),
        )
        .await;
        let sent = Arc::new(Mutex::new(Vec::new()));
        let replies = Arc::new(Mutex::new(
            replies
                .into_iter()
                .map(|(text, usage, reasoning)| {
                    (text.to_string(), usage, reasoning.map(str::to_string))
                })
                .collect::<VecDeque<_>>(),
        ));
        let kept = sent.clone();
        crate::responses::test_completion::install(
            &orch.config_dir,
            Arc::new(move |_backend, request: CompletionRequest, _orch| {
                let model = request.model.clone();
                let segment_stats = (!request.segments.is_empty()).then_some(
                    cairn_models::decide::segments::SegmentStats {
                        checked_hits: 0,
                        server_hits: 0,
                        built: request.segments.len(),
                    },
                );
                kept.lock().unwrap().push(request);
                let (text, usage, reasoning) = replies
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("an unscripted request");
                Ok(CompletionOutcome {
                    text,
                    reasoning,
                    parsed: None,
                    model,
                    usage,
                    latency_ms: 40,
                    account_id: None,
                    segment_stats,
                })
            }),
        );
        (orch, sent, key)
    }

    pub fn bound() -> InvocationBound {
        crate::runs::batches::bounds::response_item_bound(Some(30_000))
    }

    pub fn caller() -> ResponseCaller {
        ResponseCaller::Internal {
            label: "test".into(),
        }
    }

    pub async fn complete(orch: &Orchestrator, args: Value) -> Result<CompleteOutcome, String> {
        orch.complete_named(None, caller(), args, &bound(), None)
            .await
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;

    use crate::backends::CompletionRole;

    use cairn_models::types::usage::MeteredUsage;
    use serde_json::json;

    #[tokio::test(flavor = "multi_thread")]
    async fn completion_reply_preserves_unknown_zero_and_reported_usage_and_reasoning() {
        let mut zero_usage = usage(Some(0));
        for measure in &mut zero_usage.measures {
            measure.quantity = 0;
        }
        let (orch, _, _) = workspace_with_replies(vec![
            ("unknown", MeteredUsage::default(), None),
            ("zero", zero_usage, Some("visible zero")),
            ("reported", usage(Some(7)), Some("visible reported")),
        ])
        .await;
        for (text, input, output, detail, reasoning) in [
            ("unknown", None, None, None, None),
            ("zero", Some(0), Some(0), Some(0), Some("visible zero")),
            (
                "reported",
                Some(19),
                Some(3),
                Some(7),
                Some("visible reported"),
            ),
        ] {
            let outcome = complete(&orch, json!({"model": "qwen3", "prompt": "answer"}))
                .await
                .unwrap();
            let reply = serde_json::to_value(outcome).unwrap();
            assert_eq!(reply["text"], text);
            assert!(reply.get("segmentStats").is_none());
            assert_eq!(reply["reasoning"], json!(reasoning));
            assert_eq!(
                reply["usage"],
                json!({
                    "inputTokens": input, "outputTokens": output,
                    "cachedInputTokens": detail, "reasoningTokens": detail
                })
            );
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn messages_and_a_schema_round_trip_through_the_contract_retry() {
        let (orch, sent, _) = workspace_with_replies(vec![
            ("not json", usage(Some(99)), Some("rejected attempt")),
            (r#"{"answer": 4}"#, usage(Some(7)), Some("accepted attempt")),
        ])
        .await;
        let outcome = complete(
            &orch,
            json!({"model": "qwen3",
                   "messages": [{"role": "user", "content": "2+2?"},
                                {"role": "assistant", "content": "Shall I show working?"},
                                {"role": "user", "content": "No, just the number."}],
                   "output": {"type": "object", "properties": {"answer": {"type": "integer"}},
                              "required": ["answer"]}}),
        )
        .await
        .unwrap();
        assert_eq!(outcome.structured, Some(json!({"answer": 4})));
        assert_eq!(outcome.reasoning.as_deref(), Some("accepted attempt"));
        assert_eq!(outcome.usage.cached_input_tokens, Some(7));
        assert_eq!(outcome.usage.reasoning_tokens, Some(7));
        let rejected = outcome
            .rejected_usage
            .expect("the rejected attempt's usage");
        assert_eq!(rejected.cached_input_tokens, Some(99));
        assert_eq!(rejected.input_tokens, Some(111));
        assert_eq!(rejected.output_tokens, Some(3));
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 2, "one corrective retry");
        assert_eq!(sent[0].messages.len(), 3);
        assert_eq!(sent[0].messages[1].role, CompletionRole::Assistant);
        assert!(sent[0].output_schema.is_some());
        assert!(sent[1]
            .messages
            .last()
            .unwrap()
            .content
            .contains("violated"));
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn the_door_rejects_unlisted_segment_formats_before_dispatch() {
        use cairn_models::types::catalog::{SegmentCapabilities, ServedVerb, Verb, Wire};

        let (orch, sent, key) = workspace(vec!["mounted"]).await;
        let mut catalog = orch.cached_model_catalog_for_test(&key);
        catalog.models[0].serves = Some(vec![ServedVerb {
            verb: Verb::Complete(SegmentCapabilities {
                supports_segments: true,
                segment_codecs: vec!["rht_lm_k3v2".into()],
                segment_frames: vec!["inkling-file-v1".into()],
            }),
            wire: Wire::OpenAiChatCompletions,
        }]);
        orch.seed_model_catalog_for_test(catalog);
        let mut args = json!({
            "model": "qwen3",
            "prompt": "answer",
            "segments": [{"content": "fn a() {}", "path": "src/a.rs"}],
            "segmentCodec": "rht_lm_k3v2",
            "segmentFrame": "inkling-file-v1",
        });
        for (field, supported) in [
            ("segmentCodec", "rht_lm_k3v2"),
            ("segmentFrame", "inkling-file-v1"),
        ] {
            args[field] = json!("unlisted");
            let refusal = complete(&orch, args.clone()).await.unwrap_err();
            assert!(
                refusal.contains(&format!("does not advertise {field}")),
                "{refusal}"
            );
            assert!(refusal.contains(supported), "{refusal}");
            args[field] = json!(supported);
        }
        assert!(sent.lock().unwrap().is_empty());
        let outcome = complete(&orch, args).await.unwrap();
        assert_eq!(outcome.text, "mounted");
        assert_eq!(
            serde_json::to_value(outcome).unwrap()["segmentStats"],
            json!({"checkedHits": 0, "serverHits": 0, "built": 1})
        );
        let sent = sent.lock().unwrap();
        assert_eq!(sent[0].segments[0].path, "src/a.rs");
        assert_eq!(sent[0].segment_codec.as_deref(), Some("rht_lm_k3v2"));
        assert_eq!(sent[0].segment_frame.as_deref(), Some("inkling-file-v1"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_door_refuses_naming_the_fix_and_sends_nothing() {
        let (orch, sent, _) = workspace(Vec::new()).await;
        orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
            backend: "claude".into(),
            models: cairn_models::types::catalog::claude_models(),
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });
        let serving = "offers that serve complete: claude/";
        for (args, expected) in [
            (json!({"prompt": "hi"}), "Name the model to complete with"),
            (json!({"model": "nowhere/model", "prompt": "hi"}), "no installed provider offers"),
            (json!({"model": "qwen3", "prompt": "hi", "messages": []}), "not both"),
            (json!({"model": "qwen3"}), "Give the text to complete"),
            (
                json!({"model": "qwen3", "messages": [{"role": "user", "content": "a"}, {"role": "assistant", "content": "b"}]}),
                "must end with a user message",
            ),
            (json!({"model": "qwen3", "prompt": "  "}), "Message 0 is empty"),
            (
                json!({"model": "qwen3", "prompt": "hi", "options": {"temperature": 0}}),
                "Unknown option 'temperature'; a completion takes reasoningEffort, serviceTier, fastMode",
            ),
            (json!({"model": "qwen3", "prompt": "hi", "output": "json"}), "must be a JSON Schema object"),
            (
                json!({"model": "qwen3", "prompt": "hi", "output": {"type": "nonsense"}}),
                "not a valid JSON Schema",
            ),
            (json!({"model": "qwen3", "text": "hi"}), "{model, prompt | messages, system?, options?, output?"),
            (json!({"model": "qwen3", "prompt": "hi", "segments": [{"content": ""}]}), "segment 0 has no content"),
            (json!({"model": "qwen3", "prompt": "hi", "segmentCodec": "codec"}), "segmentCodec is given without segments"),
            (json!({"model": "qwen3", "prompt": "hi", "segmentFrame": "frame"}), "segmentFrame is given without segments"),
            (json!({"model": "qwen3", "prompt": "hi", "segments": [{"content": "source"}]}), "does not advertise segment mounting for complete"),
        ] {
            let refusal = complete(&orch, args.clone()).await.unwrap_err();
            assert!(refusal.contains(expected), "{args}: {refusal}");
            if expected.starts_with("Name") || expected.starts_with("no installed") {
                assert!(refusal.contains(serving), "{args}: {refusal}");
                assert!(refusal.contains(" more"), "{args}: {refusal}");
            }
        }
        assert!(sent.lock().unwrap().is_empty(), "nothing was sent");
    }
}
