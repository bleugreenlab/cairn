use cairn_config::inference::InferenceProfileDeclaration;
use cairn_core::internal::fleet::models::RequestHandle;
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
