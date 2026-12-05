use super::decide::DecisionFailure;
pub use super::typesafe_testing::*;
use crate::backends::typesafe::TYPESAFE_BACKEND_KEY;
use crate::backends::{backend_for_name, launch};
use cairn_models::interface::{ModelScope, Models, OfferQuery};
use cairn_models::types::catalog::VerbKind;
/// A request longer than Jev's context is refused as unanswerable as asked,
/// naming both limits and the header that lifts them, and the model stays
/// offered: it still answers shorter requests.
#[tokio::test(flavor = "multi_thread")]
async fn an_over_long_request_is_unanswerable_naming_the_limits_and_the_header() {
    let (orch, _) = workspace(true, true).await;
    let failure = orch
        .decide_named(None, request("typesafe/jev-latest"))
        .await
        .unwrap_err();
    let DecisionFailure::Unanswerable(text) = failure else {
        panic!("an over-long request is not a transient failure: {failure:?}");
    };
    for part in [
        "64k tokens per request",
        "32k per question",
        "TypeSafe-Danger-Zone-Long-Context: true",
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
    let catalog = orch.catalog(&ModelScope::default()).unwrap();
    assert!(catalog
        .offer_for(OfferQuery {
            requested: Some("typesafe/jev-latest"),
            ..OfferQuery::new(VerbKind::Decide)
        })
        .is_ok());
}
/// Without a key TypeSafe offers nothing, even for an id it would accept.
#[tokio::test(flavor = "multi_thread")]
async fn without_a_key_typesafe_offers_nothing() {
    let (orch, server) = workspace(false, false).await;
    let catalog = orch.catalog(&ModelScope::default()).unwrap();
    let typesafe = catalog
        .providers
        .iter()
        .find(|provider| provider.descriptor.key == TYPESAFE_BACKEND_KEY)
        .unwrap();
    assert!(typesafe.installed);
    assert!(typesafe.serves.is_empty());
    for model in ["jev-1.14.0", "typesafe/jev-1.14.0"] {
        assert!(
            catalog
                .offer_for(OfferQuery {
                    requested: Some(model),
                    ..OfferQuery::new(VerbKind::Decide)
                })
                .is_err(),
            "{model}"
        );
    }
    assert!(orch
        .decide_named(None, request("typesafe/jev-1.14.0"))
        .await
        .is_err());
    assert!(server.sent.lock().unwrap().is_empty());
}
/// TypeSafe serves no agent turn and no completion: both launch doors refuse
/// before the backend is reached, and the backend itself says why.
#[tokio::test(flavor = "multi_thread")]
async fn sessions_and_completions_are_refused() {
    let (orch, server) = workspace(true, false).await;
    let backend = backend_for_name(Some(TYPESAFE_BACKEND_KEY));
    let config = super::launch_coverage_tests::config(
        "run-typesafe",
        "session-typesafe",
        "jev-1.14.0",
        false,
    );
    let refused =
        launch::start_session(&orch, TYPESAFE_BACKEND_KEY, backend.as_ref(), config).unwrap_err();
    assert!(refused.contains("jev-1.14.0"), "{refused}");
    assert!(backend
        .response_completion_availability(&orch, None)
        .unwrap_err()
        .contains("decisions only"));
    assert!(server.sent.lock().unwrap().is_empty());
}
