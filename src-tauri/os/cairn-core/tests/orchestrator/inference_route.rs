use cairn_config::inference::InferenceProfileDeclaration;
use cairn_fleet::models::RequestHandle;
use cairn_inference::InferenceProfile;
use cairn_inference::InferenceProfileId;
use cairn_inference::Inventory;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use cairn_models::types::catalog::{Modality, VerbKind};

use cairn_core::internal::orchestrator::inference_route::*;

const FAST: Pace = Pace {
    poll_every: Duration::from_millis(2),
    slice: Duration::from_millis(1),
};

fn handle() -> RequestHandle {
    RequestHandle {
        id: 7,
        pool: "bginf-sp1+bginf-sp2".into(),
        deployment: "dsv4f-tp2".into(),
        model: "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp".into(),
    }
}

fn ready() -> Route {
    Route {
        deployment: "dsv4f-tp2".into(),
        pool: "bginf-sp1+bginf-sp2".into(),
        api_base: "http://10.20.20.40:8888/v1".into(),
        served_name: "deepseek-v4-flash-vision-exp".into(),
        decide_wire: Default::default(),
        decide_measured_by: cairn_core::models::decision::MeasuredBy::Logprobs,
        segment_packers: vec![],
        context_length: Some(1_048_576),
        api_key: None,
        withdrawal: Default::default(),
    }
}

fn waiting(said: &str) -> Asked {
    Asked::Waiting {
        handle: handle(),
        said: said.into(),
    }
}

fn patience<'a>(
    budget: Option<Duration>,
    cancelled: impl Fn() -> bool + 'a,
    heard: &'a RefCell<Vec<String>>,
) -> Patience<'a, impl Fn() -> bool + 'a, impl FnMut(&str) + 'a> {
    Patience {
        budget,
        model: "dsv4-flash",
        cancelled,
        waiting: move |said: &str| heard.borrow_mut().push(said.to_string()),
    }
}

#[test]
fn a_loaded_model_answers_without_waiting() {
    let heard = RefCell::new(Vec::new());
    let expected = ready();
    let route = wait(
        Asked::Ready(expected.clone()),
        &FAST,
        patience(None, || false, &heard),
        |_| panic!("a ready request is not polled"),
        |_| panic!("a ready request is not cancelled"),
    )
    .unwrap();
    assert_eq!(route, expected);
    assert!(heard.borrow().is_empty());
}

#[test]
fn an_unloaded_model_is_waited_on_visibly_until_it_is_ready() {
    let heard = RefCell::new(Vec::new());
    let polls = Cell::new(0);
    let route = wait(
        waiting("builds draining"),
        &FAST,
        patience(None, || false, &heard),
        |_| {
            polls.set(polls.get() + 1);
            Ok(match polls.get() {
                1 => waiting("builds draining"),
                2 | 3 => waiting("loading"),
                _ => Asked::Ready(ready()),
            })
        },
        |_| panic!("an answered wait cancels nothing"),
    )
    .unwrap();
    assert_eq!(route.served_name, "deepseek-v4-flash-vision-exp");
    assert_eq!(*heard.borrow(), ["builds draining", "loading"]);
}

#[test]
fn a_cancelled_caller_is_released_and_cancels_its_request() {
    let heard = RefCell::new(Vec::new());
    let cancelled = Cell::new(None);
    let error = wait(
        waiting("loading"),
        &FAST,
        patience(None, || true, &heard),
        |_| Ok(waiting("loading")),
        |handle| cancelled.set(Some(handle.id)),
    )
    .unwrap_err();
    assert_eq!(cancelled.get(), Some(7));
    assert!(error.contains("stopped waiting for dsv4-flash"), "{error}");
    assert!(error.contains("loading"), "{error}");
}

#[test]
fn a_spent_budget_releases_the_caller_and_leaves_the_request_to_load() {
    let heard = RefCell::new(Vec::new());
    let error = wait(
        waiting("loading, given up at 12:40"),
        &FAST,
        patience(Some(Duration::ZERO), || false, &heard),
        |_| panic!("a spent budget does not poll"),
        |_| panic!("a spent budget leaves the request queued"),
    )
    .unwrap_err();
    assert!(error.contains("stays queued"), "{error}");
    assert!(error.contains("request #7"), "{error}");
    assert!(error.contains("loading, given up at 12:40"), "{error}");
    assert_eq!(
        heard.into_inner(),
        ["loading, given up at 12:40"],
        "a decision reads this report as the model not being ready"
    );
}

#[test]
fn a_failed_load_ends_the_wait_with_its_reason() {
    let heard = RefCell::new(Vec::new());
    let error = wait(
        waiting("loading"),
        &FAST,
        patience(None, || false, &heard),
        |_| Err("dsv4f-tp2 did not load: health timed out".to_string()),
        |_| panic!("a failed request is not cancelled"),
    )
    .unwrap_err();
    assert_eq!(error, "dsv4f-tp2 did not load: health timed out");
}

#[test]
fn a_declaration_lies_over_the_record_and_one_for_no_profile_changes_nothing() {
    let mut inventory = Inventory::from_yaml(
        r#"
models:
  - {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
profiles:
  - id: dsv4f-tp2
    model: {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
    servedName: deepseek-v4-flash-vision-exp
    engine: {kind: command, start: ./start.sh}
    requirements: {machines: 1}
deployments: []
machines: []
"#,
    )
    .unwrap();
    let declarations = BTreeMap::from([
        (
            "dsv4f-tp2".to_string(),
            InferenceProfileDeclaration {
                verbs: Some(BTreeSet::from([VerbKind::Session, VerbKind::Decide])),
                input_modalities: Some(vec![Modality::Text, Modality::Image]),
                output_modalities: Some(vec![Modality::Text]),
            },
        ),
        (
            "gone".to_string(),
            InferenceProfileDeclaration {
                verbs: Some(BTreeSet::from([VerbKind::Embed])),
                ..Default::default()
            },
        ),
    ]);
    let before = inventory.clone();
    declare(&mut inventory, &declarations);
    let profile: &InferenceProfile = &inventory.profiles[&InferenceProfileId::from("dsv4f-tp2")];
    assert_eq!(
        profile.verbs,
        Some(BTreeSet::from([VerbKind::Session, VerbKind::Decide]))
    );
    assert_eq!(
        profile
            .modalities
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("text+image → text")
    );
    assert_eq!(inventory.profiles.len(), before.profiles.len());
}

mod key_tests {
    use cairn_core::internal::orchestrator::inference_keys;
    use cairn_core::internal::orchestrator::inference_route::testing::{probe, route};
    use cairn_core::surface_testing::sparks_db;
    use cairn_fleet::models::inventory::load_inventory;
    use cairn_fleet::models::records::testing::DSV4F;
    use cairn_fleet::pools::PoolKey;
    use cairn_inference::{Deployment, DeploymentId, Network};

    #[tokio::test]
    async fn an_engine_refusing_its_key_is_not_measured() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for (status, expected) in [
            ("401 Unauthorized", false),
            ("403 Forbidden", false),
            ("404 Not Found", true),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let deployment = Deployment {
                id: "d".into(),
                source: Default::default(),
                profile: "p".into(),
                machines: vec!["box".into()],
                head: "box".into(),
                api_port: listener.local_addr().unwrap().port(),
                api_path: "/v1".into(),
                health_path: "/health".into(),
                standby: false,
            };
            let server = cairn_common::task::spawn(async move {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut request = [0u8; 1024];
                    let read = socket.read(&mut request).await.unwrap();
                    let status = if request[..read].starts_with(b"GET /v1/models ") {
                        status
                    } else {
                        "200 OK"
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                }
            });
            let (_, answered) = probe(&deployment, "127.0.0.1", None, "m").await;
            assert_eq!(answered, expected, "{status}");
            server.abort();
        }
    }

    #[tokio::test]
    async fn a_route_is_refused_while_its_key_cannot_be_read() {
        let db = sparks_db("inference-route-unreadable-key").await;
        let inventory = load_inventory(&db).await.unwrap();
        let id = DeploymentId::from(DSV4F);
        inference_keys::ensure(&id).unwrap();
        let _broken = cairn_core::security::secret_store::break_for_test();
        let refused = route(
            &inventory,
            &Network::default(),
            &id,
            &PoolKey::from("pool"),
            None,
        )
        .await
        .unwrap_err();
        assert!(refused.contains("API key could not be read"), "{refused}");
    }
}
