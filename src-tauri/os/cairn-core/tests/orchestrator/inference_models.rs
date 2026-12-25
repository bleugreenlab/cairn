pub use cairn_core::internal::orchestrator::inference_models::testing::*;
use cairn_core::internal::orchestrator::inference_models::*;
use cairn_inference::Model;
use cairn_inference::WeightFile;
use cairn_models::types::catalog::Modality;
use std::collections::BTreeMap;

#[derive(Default)]
struct ListingHub {
    bodies: BTreeMap<String, String>,
    calls: std::sync::Mutex<Vec<String>>,
}

impl Hub for ListingHub {
    fn fetch(&self, url: String, headers: Vec<(&'static str, String)>) -> Fetched<'_> {
        assert!(headers.is_empty(), "search is anonymous");
        let body = self
            .bodies
            .get(&url)
            .or_else(|| {
                url.contains("?search=")
                    .then(|| self.bodies.get("search"))
                    .flatten()
            })
            .cloned();
        self.calls.lock().unwrap().push(url);
        Box::pin(async move { Ok(body) })
    }
}

fn builds_url(base: &str) -> String {
    format!("{HUGGING_FACE}/api/models?filter=base_model:quantized:{base}&limit=1000&expand[]=pipeline_tag")
}

const SEARCH_INKLING: &str =
    include_str!("../../../cairn-inference/tests/fixtures/hf/search-inkling.list.json");
const INKLING_BUILDS: &str = include_str!(
    "../../../cairn-inference/tests/fixtures/hf/builds-thinkingmachines--Inkling-2-Mini.list.json"
);

#[tokio::test]
async fn search_folds_the_live_listing_into_one_model_per_base_with_its_build_count() {
    let mut hub = ListingHub::default();
    hub.bodies.insert("search".into(), SEARCH_INKLING.into());
    hub.bodies.insert(
        builds_url("thinkingmachines/Inkling-2-Mini"),
        INKLING_BUILDS.into(),
    );
    let results = search(&hub, " inkling &limit=999 ").await.unwrap();
    let bases: Vec<&str> = results.iter().map(|r| r.base.as_str()).collect();
    assert_eq!(
        bases,
        [
            "thinkingmachines/Inkling-2-Mini",
            "poseljacob/Inkling-2-Mini-tweet-v5",
            "AtomicChat/Inkling-2-Mini-Uncensored-GGUF",
            "harness-hub/Inkling-2-Mini-pi-adapted",
            "ccore/Inkling-2-Mini-3D-Coder",
            "nokeepai/Inkling-2-Mini-Unbound",
            "thinkingmachines/Inkling-2-Small",
        ],
        "twenty hits are seven models; a build of a build (Abiray's GGUF of \
             ISTA-DASLab's GGUF) folds into the model at the bottom"
    );
    let mini = &results[0];
    assert_eq!(mini.maker, "thinkingmachines");
    assert_eq!(mini.inputs, vec![Modality::Text, Modality::Image]);
    assert_eq!(mini.outputs, vec![Modality::Text]);
    let listed = serde_json::from_str::<Vec<serde_json::Value>>(INKLING_BUILDS)
        .unwrap()
        .len();
    assert_eq!(
        mini.builds,
        Some(listed),
        "every publisher's build counts, not only a trusted quantizer's"
    );
    assert!(listed > 100, "the count is not cut at a page of 100");
    assert_eq!(
        results[1].builds, None,
        "a listing that could not be read is unknown, not zero"
    );
    assert!(
        results[1].inputs.is_empty(),
        "no pipeline tag and no readable repository: modalities unknown"
    );

    let calls = hub.calls.lock().unwrap();
    let url = reqwest::Url::parse(&calls[0]).unwrap();
    assert_eq!(url.path(), "/api/models");
    let params: BTreeMap<_, _> = url.query_pairs().into_owned().collect();
    assert_eq!(params["search"], "inkling &limit=999");
    assert_eq!(params["limit"], "20");
    assert!(!params.contains_key("full"));
    assert!(
        calls.iter().all(|call| !call.contains("author=")),
        "build counts are never restricted to one publisher: {calls:#?}"
    );
}

#[tokio::test]
async fn an_untagged_quantized_hit_folds_by_its_name_into_a_hit_of_that_name() {
    let mut hub = ListingHub::default();
    hub.bodies.insert(
        "search".into(),
        r#"[{"id":"someone/Model-GGUF","tags":["gguf"]},
                {"id":"org/Model","pipeline_tag":"feature-extraction"},
                {"id":"else/Other-4bit","tags":["mlx"]}]"#
            .into(),
    );
    hub.bodies.insert(
            builds_url("org/Model"),
            r#"[{"id":"someone/Model-GGUF"},{"id":"SOMEONE/Model-GGUF"},{"id":"org/Model"},{"id":"mlx-community/Model-4bit"}]"#.into(),
        );
    let results = search(&hub, "model").await.unwrap();
    let bases: Vec<&str> = results.iter().map(|r| r.base.as_str()).collect();
    assert_eq!(bases, ["org/Model", "else/Other"]);
    assert_eq!(results[0].outputs, vec![Modality::Embeddings]);
    assert_eq!(
        results[0].builds,
        Some(2),
        "deduplicated, the base itself left out"
    );
    let listed = builds(&hub, "org/Model").await.unwrap();
    assert_eq!(
        listed,
        vec![
            Build {
                repo: "someone/Model-GGUF".into(),
                quantization: Some("GGUF".into())
            },
            Build {
                repo: "mlx-community/Model-4bit".into(),
                quantization: Some("4bit".into())
            },
        ]
    );
}

#[tokio::test]
async fn search_validates_before_fetch_and_bounds_and_validates_the_response() {
    let mut hub = ListingHub::default();
    assert!(search(&hub, "bad\nquery").await.is_err());
    assert!(search(&hub, &"x".repeat(201)).await.is_err());
    assert!(search(&hub, "  ").await.unwrap().is_empty());
    assert!(hub.calls.lock().unwrap().is_empty());
    hub.bodies
        .insert("search".into(), "x".repeat(SEARCH_BYTES + 1));
    assert!(search(&hub, "x").await.unwrap_err().contains("too large"));
    hub.bodies.insert("search".into(), "{}".into());
    assert!(search(&hub, "x").await.unwrap_err().contains("invalid"));
    hub.bodies.insert(
        "search".into(),
        r#"[{"id":"org/a"},{"id":"ORG/a"},{"id":"bad?url"},{"id":"org/b","modelId":"org/b"}]"#
            .into(),
    );
    assert_eq!(
        search(&hub, "x")
            .await
            .unwrap()
            .iter()
            .map(|r| r.base.as_str())
            .collect::<Vec<_>>(),
        ["org/a", "org/b"]
    );
}

#[tokio::test]
async fn registering_a_derivative_registers_its_base_and_says_so() {
    let db = cairn_core_base::storage::migrated_test_db("inference-models-derivative").await;
    let hub = FakeHub::fixtures();
    let registered = register_detailed(&db, &hub, "nvidia/Qwen3.6-35B-A3B-NVFP4", None)
        .await
        .unwrap();
    assert_eq!(registered.model, "Qwen/Qwen3.6-35B-A3B");
    let inventory = cairn_core::internal::orchestrator::inference::load_inventory(&db)
        .await
        .unwrap();
    let model = &inventory.models["Qwen/Qwen3.6-35B-A3B"];
    assert_eq!(
        model.revision.as_deref(),
        Some("995ad96eacd98c81ed38be0c5b274b04031597b0")
    );
    assert_eq!(model.facts.kv_layers, Some(10));
    assert!(!inventory
        .models
        .contains_key("nvidia/Qwen3.6-35B-A3B-NVFP4"));
}

#[tokio::test]
async fn the_gguf_repo_resolves_to_the_embedder_not_its_base() {
    let hub = FakeHub::fixtures();
    let resolved = resolve(&hub, "Qwen/Qwen3-Embedding-4B-GGUF", None)
        .await
        .unwrap();
    assert_eq!(resolved.model.repo, "Qwen/Qwen3-Embedding-4B");
}

#[tokio::test]
async fn a_missing_or_gated_repo_is_refused_by_name() {
    let mut hub = FakeHub::fixtures();
    let refusal = read_repo(&hub, "nobody/Nothing", None).await.unwrap_err();
    assert_eq!(
        refusal,
        "Hugging Face has no repository nobody/Nothing at revision main"
    );
    hub.add(
            "meta-llama/Gated",
            r#"{"id":"meta-llama/Gated","sha":"0123456789abcdef0123456789abcdef01234567","gated":"manual","siblings":[]}"#,
            None,
        );
    let refusal = read_repo(&hub, "meta-llama/Gated", None).await.unwrap_err();
    assert!(refusal.contains("is gated"), "{refusal}");
}
#[tokio::test]
async fn a_weight_file_is_read_back_pinned_to_its_revision() {
    let hub = FakeHub::fixtures();
    let repo = "Qwen/Qwen3-Embedding-4B-GGUF";
    let file = weight_file(&hub, repo, "main", "Qwen3-Embedding-4B-Q8_0.gguf")
        .await
        .unwrap();
    assert_eq!(
        file,
        WeightFile {
            repo: repo.into(),
            revision: "f4602530db1d980e16da9d7d3a70294cf5c190be".into(),
            path: "Qwen3-Embedding-4B-Q8_0.gguf".into(),
            sha256: "b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d".into(),
            size: Some(4_279_660_224),
        }
    );
    let missing = weight_file(&hub, repo, "", "nope.gguf").await.unwrap_err();
    assert_eq!(
        missing,
        format!("{repo} at f4602530db1d has no weight file nope.gguf")
    );
}

#[tokio::test]
async fn weight_sources_take_trusted_derivatives_and_the_gguf_by_name() {
    let hub = FakeHub::fixtures();
    let qwen = Model::named("Qwen/Qwen3.6-35B-A3B");
    let (sources, _) = weight_sources(&hub, &qwen).await.unwrap();
    let repos: Vec<&str> = sources.iter().map(|s| s.repo.as_str()).collect();
    assert_eq!(
        repos,
        vec![
            "Qwen/Qwen3.6-35B-A3B",
            "nvidia/Qwen3.6-35B-A3B-NVFP4",
            "mlx-community/Qwen3.6-35B-A3B-4bit"
        ],
        "someone/... is not a trusted quantizer"
    );
    assert!(sources[2].mlx, "the MLX community's weights are MLX's");
    let embedder = Model::named("Qwen/Qwen3-Embedding-4B");
    let (sources, _) = weight_sources(&hub, &embedder).await.unwrap();
    let repos: Vec<&str> = sources.iter().map(|s| s.repo.as_str()).collect();
    assert_eq!(
        repos,
        vec![
            "Qwen/Qwen3-Embedding-4B",
            "mlx-community/Qwen3-Embedding-4B-4bit-DWQ",
            "Qwen/Qwen3-Embedding-4B-GGUF"
        ]
    );
}
