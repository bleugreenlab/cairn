use std::sync::Mutex;

use cairn_common::executor_protocol::DeploymentApiKey;
use cairn_models::interface::complete::{CompletionError, Delivery};

use cairn_core::internal::backends::inference::playground::*;
use cairn_core::internal::orchestrator::inference_generate::trial::PlaygroundInput;
use cairn_core::internal::orchestrator::inference_generate::trial::PlaygroundReply;
use cairn_core::internal::orchestrator::inference_route::Route;
use cairn_models::interface::complete::Complete;
use cairn_models::interface::complete::CompletionCall;
use cairn_models::interface::complete::CompletionReply;
use cairn_models::interface::complete::CompletionWire;
use cairn_models::wire::embeddings;
use cairn_models::wire::systemone;
use serde_json::json;
use serde_json::Value;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

#[derive(Debug, Default, Clone)]
struct Sent {
    url: String,
    authorization: Option<String>,
    body: Value,
}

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
        decide_measured_by: cairn_core::models::decision::MeasuredBy::Logprobs,
        segment_packers: vec![],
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
