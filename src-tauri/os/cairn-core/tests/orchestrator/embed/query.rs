use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_core::internal::orchestrator::embed::testing::{
    embed_query_once, hub_reply, provider_secret_backend, route_lost, workspace_with_hub,
    QueryRoutes,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_embeddings::embedder::Once;
use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionError, CompletionReply, CompletionWire,
};
use cairn_models::interface::embed::{EmbedError, EmbedRequest, Purpose, Width};
use cairn_secret_store::{Expected, SlotValue};

#[derive(Default)]
struct Authorizations(Mutex<Vec<String>>);

impl Complete for Authorizations {
    fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
        let CompletionWire::Embeddings(endpoint) = call.wire else {
            panic!("a hub embeds over the OpenAI wire");
        };
        let sent = endpoint
            .headers
            .iter()
            .find(|(name, _)| name == "authorization")
            .map(|(_, value)| value.clone());
        self.0.lock().unwrap().push(sent.unwrap_or_default());
        Ok(CompletionReply::Embeddings(
            serde_json::from_value(hub_reply(1)).unwrap(),
        ))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_query_sends_the_key_its_slot_holds_now() {
    let (mut orch, _, key) = workspace_with_hub(Vec::new()).await;
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();
    let sent = Arc::new(Authorizations::default());
    orch.models_runtime.complete = sent.clone();
    let ask = |orch: &Orchestrator| {
        embed_query_once(
            orch,
            &format!("{key}/qwen/qwen3-embedding-4b"),
            &EmbedRequest {
                texts: vec!["what is cairn".into()],
                purpose: Purpose::Query,
                width: Width::Native,
            },
            Duration::from_secs(5),
            &AtomicBool::new(false),
        )
    };
    ask(&orch).unwrap();

    let metadata = orch.provider_metadata().unwrap().unwrap();
    let account = &metadata.accounts[0];
    let (locator, label) = cairn_core::credentials::provider_slot(account).unwrap();
    let secrets = provider_secret_backend(&orch).unwrap();
    let held = secrets.lookup(&locator).unwrap().unwrap();
    let rotated = secrets
        .put(
            account.api_provider.as_str(),
            locator.clone(),
            label,
            SlotValue::single(
                cairn_core::credentials::API_KEY_FIELD,
                zeroize::Zeroizing::new("sk-hub-replaced".into()),
            ),
            held.provenance,
        )
        .unwrap();
    ask(&orch).unwrap();
    assert_eq!(
        *sent.0.lock().unwrap(),
        ["Bearer sk-hub", "Bearer sk-hub-replaced"]
    );

    assert!(secrets
        .remove_if(&locator, &Expected::from(&rotated))
        .unwrap());
    assert!(ask(&orch).is_err(), "an earlier key is not reused");
    assert_eq!(sent.0.lock().unwrap().len(), 2);
}

#[test]
fn a_query_route_is_resolved_again_when_its_endpoint_is_gone() {
    let routes: QueryRoutes<String> = QueryRoutes::new(std::time::Duration::from_secs(300));
    let endpoint = Mutex::new("sp1".to_string());
    let resolved = Mutex::new(0);
    let resolve = || -> Result<String, Once> {
        *resolved.lock().unwrap() += 1;
        Ok(endpoint.lock().unwrap().clone())
    };
    let live = Mutex::new("sp1".to_string());
    let send = |route: &String| -> Result<String, Once> {
        if *route == *live.lock().unwrap() {
            Ok(route.clone())
        } else {
            Err(Once::Failed(EmbedError::Completion(
                CompletionError::Unreachable(format!("{route} refused the connection")),
            )))
        }
    };
    let call = |selection: &str| routes.call(selection, resolve, send, route_lost).unwrap();

    assert_eq!(call("m"), "sp1");
    assert_eq!(call("m"), "sp1");
    assert_eq!(*resolved.lock().unwrap(), 1, "the route is reused");

    *endpoint.lock().unwrap() = "fedora".to_string();
    *live.lock().unwrap() = "fedora".to_string();
    assert_eq!(call("m"), "fedora");
    assert_eq!(*resolved.lock().unwrap(), 2, "resolved again once");
    assert_eq!(call("m"), "fedora");
    assert_eq!(*resolved.lock().unwrap(), 2);

    assert_eq!(call("other"), "fedora");
    assert_eq!(
        *resolved.lock().unwrap(),
        3,
        "a new selection resolves its own"
    );

    *live.lock().unwrap() = "nowhere".to_string();
    let fresh: QueryRoutes<String> = QueryRoutes::new(std::time::Duration::from_secs(300));
    assert!(fresh.call("m", resolve, send, route_lost).is_err());
    assert_eq!(*resolved.lock().unwrap(), 4);
}
