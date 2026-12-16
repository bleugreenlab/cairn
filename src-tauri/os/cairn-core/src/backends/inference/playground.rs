//! One playground call to a generation's trial engine, over the endpoints
//! every served call to a deployment uses ([`super::adapter`]), so the
//! deployment's key and withdrawal come from the one place they always do.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionReply, CompletionWire,
};
use cairn_models::interface::decide::DecisionRoute;
use cairn_models::interface::embed::{EmbedRoute, EMBED_TIMEOUT};
use cairn_models::wire::decisions::wire::{WireChoice, WireQuestion};
use cairn_models::wire::embeddings::openai::EmbeddingsResponse;
use cairn_models::wire::stream::StreamSink;
use cairn_models::wire::systemone::wire::{SystemOneAnswer, SystemOneResponse};
use cairn_models::wire::withdrawal::Withdrawal;
use cairn_models::wire::{embeddings, systemone};
use serde_json::{json, Value};

use super::adapter;
use crate::credentials::DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS;
use crate::orchestrator::inference_generate::trial::{
    DecisionShown, EmbedShown, OptionShown, PlaygroundInput, PlaygroundReply,
};
use crate::orchestrator::inference_route::Route;

/// How long one playground decision may take.
const DECIDE_TIMEOUT: Duration = Duration::from_secs(120);

/// The name the playground's one question is asked under.
const QUESTION: &str = "answer";

/// What a playground call the operator stopped answers.
const STOPPED: &str = "stopped";

/// How often a call's Stop flag is read while it runs.
const STOP_POLL: Duration = Duration::from_millis(25);

/// Send `input` to `route`'s engine, cut off the moment `cancel` is set or
/// the deployment is withdrawn. The call goes out under a withdrawal of its
/// own (the mechanism stopping a deployment uses), so a Stop closes its
/// connection, and the engine abandons the generation, whether it is a
/// streamed chat or one whole decision or embedding request. It returns only
/// once the call has ended.
pub(crate) fn try_trial(
    llm: &dyn Complete,
    route: &Route,
    input: &PlaygroundInput,
    cancel: &Arc<AtomicBool>,
    on_text: &mut dyn FnMut(&str),
) -> Result<PlaygroundReply, String> {
    let call = Withdrawal::new();
    let mut own = route.clone();
    own.withdrawal = call.clone();
    let finished = Arc::new(AtomicBool::new(false));
    let watch = {
        let (finished, cancel, deployment) = (
            Arc::clone(&finished),
            Arc::clone(cancel),
            route.withdrawal.clone(),
        );
        std::thread::spawn(move || {
            while !finished.load(Ordering::SeqCst) {
                if cancel.load(Ordering::SeqCst) || deployment.is_withdrawn() {
                    call.withdraw();
                    return;
                }
                std::thread::sleep(STOP_POLL);
            }
        })
    };
    let sent = send(llm, &own, input, cancel, on_text);
    finished.store(true, Ordering::SeqCst);
    let _ = watch.join();
    if cancel.load(Ordering::SeqCst) {
        return Err(STOPPED.into());
    }
    sent
}

/// Send `input` over `route`'s endpoints. A chat reply streams to `on_text`
/// as it arrives; a decision and an embedding come back whole.
fn send(
    llm: &dyn Complete,
    route: &Route,
    input: &PlaygroundInput,
    cancel: &Arc<AtomicBool>,
    on_text: &mut dyn FnMut(&str),
) -> Result<PlaygroundReply, String> {
    let started = Instant::now();
    match input {
        PlaygroundInput::Chat { prompt, image } => {
            let endpoint = adapter::endpoint(route);
            let body = chat_body(&route.served_name, prompt, image.as_deref());
            let mut sink = Sink { on_text };
            let response = llm
                .complete(CompletionCall::stream(
                    CompletionWire::Chat(&endpoint),
                    body,
                    &mut sink,
                    cancel,
                ))
                .and_then(CompletionReply::into_chat)
                .map_err(|error| error.to_string())?;
            let secs = started.elapsed().as_secs_f64();
            Ok(PlaygroundReply {
                tokens_per_sec: response
                    .usage
                    .as_ref()
                    .and_then(|usage| usage.completion_tokens)
                    .filter(|tokens| *tokens > 0 && secs > 0.0)
                    .map(|tokens| f64::from(tokens) / secs),
                ..PlaygroundReply::default()
            })
        }
        PlaygroundInput::Decide {
            text,
            question,
            options,
        } => {
            let DecisionRoute::SystemOne { endpoint, .. } = adapter::decision_route(route, None)
            else {
                return Err(
                    "this profile decides over chat logprobs, so it is tried as a chat".into(),
                );
            };
            let body = systemone::http::build_body(
                &route.served_name,
                Value::String(text.clone()),
                &[asked(question, options)],
                &systemone::http::SystemOneOptions::default(),
            );
            let reply = llm
                .complete(CompletionCall::whole(
                    CompletionWire::SystemOne(&endpoint),
                    body,
                    DECIDE_TIMEOUT,
                ))
                .and_then(CompletionReply::into_systemone)
                .map_err(|error| error.to_string())?;
            Ok(PlaygroundReply {
                decision: Some(decision_shown(question, options, &reply)?),
                ..PlaygroundReply::default()
            })
        }
        PlaygroundInput::Embed { a, b } => {
            let EmbedRoute::OpenAi(endpoint) = adapter::embed_route(route) else {
                return Err(
                    "this profile's embeddings are not served over openai-embeddings".into(),
                );
            };
            let body = embeddings::openai::build_body(
                &route.served_name,
                &[a.clone(), b.clone()],
                None,
                None,
            );
            let reply = llm
                .complete(CompletionCall::whole(
                    CompletionWire::Embeddings(&endpoint),
                    body,
                    EMBED_TIMEOUT,
                ))
                .and_then(CompletionReply::into_embeddings)
                .map_err(|error| error.to_string())?;
            Ok(PlaygroundReply {
                embed: Some(embed_shown(&reply)?),
                ..PlaygroundReply::default()
            })
        }
    }
}

/// One user message to `model`, with `image` (a data URL) beside the text
/// when there is one, capped as a custom provider's output is.
fn chat_body(model: &str, prompt: &str, image: Option<&str>) -> Value {
    let content = match image {
        Some(url) => json!([
            {"type": "text", "text": prompt},
            {"type": "image_url", "image_url": {"url": url}},
        ]),
        None => json!(prompt),
    };
    json!({
        "model": model,
        "messages": [{"role": "user", "content": content}],
        "max_tokens": DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS,
        "stream": true,
        "stream_options": {"include_usage": true},
    })
}

/// The one question asked: yes or no with no options, else a choice.
fn asked(question: &str, options: &[String]) -> WireQuestion {
    if options.is_empty() {
        return WireQuestion::Predicate {
            name: QUESTION.into(),
            instructions: question.into(),
        };
    }
    WireQuestion::Choice {
        name: QUESTION.into(),
        instructions: question.into(),
        choices: options
            .iter()
            .map(|option| WireChoice {
                value: option.trim().to_string(),
                description: None,
            })
            .collect(),
    }
}

/// Each option's probability, as `cairn://models/decide` reports them.
fn decision_shown(
    question: &str,
    options: &[String],
    reply: &SystemOneResponse,
) -> Result<DecisionShown, String> {
    let shown = match reply.answers.get(QUESTION) {
        Some(SystemOneAnswer::Noul { noul }) => vec![
            OptionShown {
                label: "yes".into(),
                p: *noul,
            },
            OptionShown {
                label: "no".into(),
                p: 1.0 - noul,
            },
        ],
        Some(SystemOneAnswer::Choice { probabilities, .. }) => options
            .iter()
            .map(|option| OptionShown {
                label: option.trim().to_string(),
                p: probabilities.get(option.trim()).copied().unwrap_or(0.0),
            })
            .collect(),
        Some(SystemOneAnswer::Refused { reason }) => {
            return Err(format!("the model refused the question: {reason}"))
        }
        Some(other) => return Err(format!("the model answered unreadably: {other:?}")),
        None => return Err("the model's reply answered no question".into()),
    };
    Ok(DecisionShown {
        question: question.to_string(),
        options: shown,
    })
}

/// The two vectors' width and cosine similarity.
fn embed_shown(reply: &EmbeddingsResponse) -> Result<EmbedShown, String> {
    let vector = |index: u32| {
        reply
            .data
            .iter()
            .find(|embedding| embedding.index == index)
            .map(|embedding| &embedding.embedding)
            .ok_or_else(|| format!("the reply has no vector for text {}", index + 1))
    };
    let (a, b) = (vector(0)?, vector(1)?);
    if a.len() != b.len() || a.is_empty() {
        return Err(format!(
            "the two vectors differ in width ({} and {})",
            a.len(),
            b.len()
        ));
    }
    let dot: f64 = a
        .iter()
        .zip(b)
        .map(|(x, y)| f64::from(*x) * f64::from(*y))
        .sum();
    let norm = |v: &[f32]| v.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>().sqrt();
    let denominator = norm(a) * norm(b);
    Ok(EmbedShown {
        width: a.len(),
        cosine: if denominator > 0.0 {
            dot / denominator
        } else {
            0.0
        },
    })
}

/// Hands each streamed piece of a chat reply on.
struct Sink<'a> {
    on_text: &'a mut dyn FnMut(&str),
}

impl StreamSink for Sink<'_> {
    fn append(&mut self, text: &str) -> Result<(), String> {
        (self.on_text)(text);
        Ok(())
    }

    fn append_thinking(&mut self, _text: &str) -> Result<(), String> {
        Ok(())
    }

    fn finalize(
        &mut self,
        _summary: cairn_models::wire::stream::StreamSummary,
    ) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use cairn_common::executor_protocol::DeploymentApiKey;
    use cairn_models::interface::complete::{CompletionError, Delivery};

    use super::*;

    /// What one call was sent to, and with what.
    #[derive(Debug, Default, Clone)]
    struct Sent {
        url: String,
        authorization: Option<String>,
        body: Value,
    }

    /// An engine that records the call and answers `reply`.
    struct Engine {
        sent: Mutex<Option<Sent>>,
        reply: Mutex<Option<CompletionReply>>,
    }

    impl Engine {
        fn answering(reply: CompletionReply) -> Self {
            Self {
                sent: Mutex::default(),
                reply: Mutex::new(Some(reply)),
            }
        }

        fn sent(&self) -> Sent {
            self.sent.lock().unwrap().clone().expect("one call")
        }
    }

    fn authorization(headers: &[(String, String)]) -> Option<String> {
        headers
            .iter()
            .find(|(name, _)| name == "authorization")
            .map(|(_, value)| value.clone())
    }

    impl Complete for Engine {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            let (url, headers) = match call.wire {
                CompletionWire::Chat(endpoint) => (endpoint.chat_url.clone(), &endpoint.headers),
                CompletionWire::SystemOne(endpoint) => (endpoint.url.clone(), &endpoint.headers),
                CompletionWire::Embeddings(endpoint) => (endpoint.url.clone(), &endpoint.headers),
                other => panic!("unexpected wire {}", other.family()),
            };
            *self.sent.lock().unwrap() = Some(Sent {
                url,
                authorization: authorization(headers),
                body: call.body,
            });
            if let Delivery::Stream { sink, .. } = call.delivery {
                sink.append("Hello").unwrap();
                sink.append(" there").unwrap();
            }
            Ok(self.reply.lock().unwrap().take().expect("one call"))
        }
    }

    fn route(decide_wire: &str) -> Route {
        Route {
            deployment: "verify-d-box".into(),
            pool: "box".into(),
            api_base: "http://10.0.0.5:8090/v1".into(),
            served_name: "served-model".into(),
            decide_wire: serde_json::from_value(json!(decide_wire)).unwrap(),
            decide_measured_by: crate::models::decision::MeasuredBy::Logprobs,
            context_length: None,
            api_key: Some(DeploymentApiKey::new("deployment-key".into())),
            withdrawal: Default::default(),
        }
    }

    fn run(engine: &Engine, route: &Route, input: PlaygroundInput) -> (PlaygroundReply, String) {
        let mut streamed = String::new();
        let reply = try_trial(
            engine,
            route,
            &input,
            &Arc::new(AtomicBool::new(false)),
            &mut |text| streamed.push_str(text),
        )
        .unwrap();
        (reply, streamed)
    }

    #[test]
    fn a_chat_prompt_streams_from_the_deployments_chat_route_with_its_key() {
        let engine = Engine::answering(CompletionReply::Chat(
            serde_json::from_value(json!({
                "choices": [],
                "usage": {"completion_tokens": 2}
            }))
            .unwrap(),
        ));
        let (reply, streamed) = run(
            &engine,
            &route("openai-chat"),
            PlaygroundInput::Chat {
                prompt: "hi".into(),
                image: Some("data:image/png;base64,AAAA".into()),
            },
        );
        assert_eq!(streamed, "Hello there");
        assert!(reply.tokens_per_sec.is_some());
        let sent = engine.sent();
        assert_eq!(sent.url, "http://10.0.0.5:8090/v1/chat/completions");
        assert_eq!(sent.authorization.as_deref(), Some("Bearer deployment-key"));
        assert_eq!(sent.body["model"], "served-model");
        assert_eq!(sent.body["messages"][0]["content"][0]["text"], "hi");
        assert_eq!(
            sent.body["messages"][0]["content"][1]["image_url"]["url"],
            "data:image/png;base64,AAAA"
        );
    }

    #[test]
    fn a_decision_goes_to_the_deployments_system_one_route_with_its_key() {
        let engine = Engine::answering(CompletionReply::SystemOne(
            systemone::http::read(r#"{"answers":{"answer":{"type":"noul","noul":0.97}}}"#).unwrap(),
        ));
        let (reply, _) = run(
            &engine,
            &route("systemone"),
            PlaygroundInput::Decide {
                text: "it crashes on start".into(),
                question: "is this a bug?".into(),
                options: Vec::new(),
            },
        );
        let sent = engine.sent();
        assert_eq!(sent.url, "http://10.0.0.5:8090/v1/systemone");
        assert_eq!(sent.authorization.as_deref(), Some("Bearer deployment-key"));
        assert_eq!(
            sent.body,
            systemone::http::build_body(
                "served-model",
                json!("it crashes on start"),
                &[asked("is this a bug?", &[])],
                &systemone::http::SystemOneOptions::default()
            )
        );
        let decision = reply.decision.unwrap();
        assert_eq!(decision.options[0].label, "yes");
        assert!((decision.options[0].p - 0.97).abs() < 1e-9);
        assert!((decision.options[1].p - 0.03).abs() < 1e-9);

        let choice = Engine::answering(CompletionReply::SystemOne(
            systemone::http::read(
                r#"{"answers":{"answer":{"type":"choice","choice":"low","probabilities":{"low":0.8,"high":0.2}}}}"#,
            )
            .unwrap(),
        ));
        let (reply, _) = run(
            &choice,
            &route("systemone"),
            PlaygroundInput::Decide {
                text: "t".into(),
                question: "how urgent?".into(),
                options: vec!["low".into(), "high".into()],
            },
        );
        let shown: Vec<(String, f64)> = reply
            .decision
            .unwrap()
            .options
            .into_iter()
            .map(|option| (option.label, option.p))
            .collect();
        assert_eq!(shown, vec![("low".into(), 0.8), ("high".into(), 0.2)]);
    }

    #[test]
    fn an_embedding_goes_to_the_deployments_embeddings_route_and_shows_width_and_cosine() {
        let engine = Engine::answering(CompletionReply::Embeddings(
            embeddings::openai::read(
                r#"{"data":[{"index":1,"embedding":[0.0,1.0]},{"index":0,"embedding":[1.0,1.0]}]}"#,
            )
            .unwrap(),
        ));
        let (reply, _) = run(
            &engine,
            &route("openai-chat"),
            PlaygroundInput::Embed {
                a: "cat".into(),
                b: "dog".into(),
            },
        );
        let sent = engine.sent();
        assert_eq!(sent.url, "http://10.0.0.5:8090/v1/embeddings");
        assert_eq!(sent.authorization.as_deref(), Some("Bearer deployment-key"));
        assert_eq!(sent.body["model"], "served-model");
        assert_eq!(sent.body["input"], json!(["cat", "dog"]));
        let embed = reply.embed.unwrap();
        assert_eq!(embed.width, 2);
        assert!((embed.cosine - std::f64::consts::FRAC_1_SQRT_2).abs() < 1e-6);
    }

    /// An engine that takes a request and never answers it. It reports when
    /// the request's first bytes arrive, and then when the caller closed the
    /// connection.
    fn hanging() -> (
        String,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Receiver<()>,
    ) {
        use std::io::Read;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let api_base = format!("http://{}/v1", listener.local_addr().unwrap());
        let (received, arrived) = std::sync::mpsc::channel();
        let (closed, heard) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buffer = [0u8; 4096];
            let mut told = false;
            while matches!(stream.read(&mut buffer), Ok(read) if read > 0) {
                if !told {
                    let _ = received.send(());
                    told = true;
                }
            }
            let _ = closed.send(());
        });
        (api_base, arrived, heard)
    }

    #[test]
    fn a_stop_closes_the_connection_of_an_in_flight_chat_decision_or_embedding() {
        let inputs = [
            (
                "openai-chat",
                PlaygroundInput::Chat {
                    prompt: "hi".into(),
                    image: None,
                },
            ),
            (
                "systemone",
                PlaygroundInput::Decide {
                    text: "t".into(),
                    question: "q".into(),
                    options: Vec::new(),
                },
            ),
            (
                "openai-chat",
                PlaygroundInput::Embed {
                    a: "a".into(),
                    b: "b".into(),
                },
            ),
        ];
        for (wire, input) in inputs {
            let (api_base, arrived, closed) = hanging();
            let mut route = route(wire);
            route.api_base = api_base;
            let cancel = Arc::new(AtomicBool::new(false));
            let stopper = Arc::clone(&cancel);
            // Stop only once the engine holds the request, so what is proven
            // is cutting off a call in flight, not refusing one not yet sent.
            let pressed = std::thread::spawn(move || {
                arrived
                    .recv_timeout(Duration::from_secs(10))
                    .expect("the request reached the engine");
                stopper.store(true, Ordering::SeqCst);
                Instant::now()
            });
            let stopped = try_trial(
                &cairn_models::complete::HttpComplete,
                &route,
                &input,
                &cancel,
                &mut |_| {},
            );
            let pressed = pressed.join().unwrap();
            assert_eq!(stopped, Err(STOPPED.to_string()), "{input:?}");
            assert!(pressed.elapsed() < Duration::from_secs(2), "{input:?}");
            closed
                .recv_timeout(Duration::from_secs(2))
                .unwrap_or_else(|_| panic!("the engine still holds {input:?}'s connection"));
        }
    }

    #[test]
    fn a_decision_on_a_chat_logprobs_profile_is_refused() {
        let engine = Engine {
            sent: Mutex::default(),
            reply: Mutex::default(),
        };
        let refused = try_trial(
            &engine,
            &route("openai-chat"),
            &PlaygroundInput::Decide {
                text: "t".into(),
                question: "q".into(),
                options: Vec::new(),
            },
            &Arc::new(AtomicBool::new(false)),
            &mut |_| {},
        );
        assert!(refused.is_err());
        assert!(engine.sent.lock().unwrap().is_none());
    }
}
