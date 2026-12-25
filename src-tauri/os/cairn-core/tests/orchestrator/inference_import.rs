use cairn_core::internal::orchestrator::inference::load_inventory;
use cairn_core::internal::orchestrator::inference::write_inventory;
use cairn_core::internal::orchestrator::inference::Authoring;
use cairn_core::internal::orchestrator::inference::Removals;
use cairn_core::internal::orchestrator::inference_import::*;
use cairn_core::internal::orchestrator::inference_models::testing::FakeHub;
use cairn_core::internal::orchestrator::inference_models::HUGGING_FACE;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use cairn_inference::import;
use cairn_inference::import::ImportSpec;
use cairn_inference::Engine;
use cairn_inference::InferenceProfile;
use cairn_inference::Inventory;
use cairn_inference::ProfileOrigin;
use std::collections::BTreeMap;

const COMMIT: &str = "f3d76450e075d5f89698aed2e865655f0b7eeb1c";
const REPO: &str = "https://github.com/MiaAI-Lab/DeepSeek-v4-Flash-DSpark-2x-DGX-Spark";

fn hub() -> FakeHub {
    let mut hub = FakeHub::fixtures();
    let raw = "https://raw.githubusercontent.com/MiaAI-Lab/DeepSeek-v4-Flash-DSpark-2x-DGX-Spark";
    hub.bodies.insert(
            "https://api.github.com/repos/MiaAI-Lab/DeepSeek-v4-Flash-DSpark-2x-DGX-Spark/commits/f3d7645".into(),
            format!("{{\"sha\":\"{COMMIT}\"}}"),
        );
    hub.bodies.insert(
        format!("{raw}/{COMMIT}/docker-compose.dspark.yml"),
        include_str!("../../../cairn-inference/tests/fixtures/import/docker-compose.dspark.yml")
            .into(),
    );
    hub.bodies.insert(
        format!("{raw}/{COMMIT}/.env.dspark.example"),
        include_str!("../../../cairn-inference/tests/fixtures/import/env.dspark.example").into(),
    );
    hub
}

fn pairs(list: &[(&str, &str)]) -> BTreeMap<String, String> {
    list.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn spec() -> ImportSpec {
    ImportSpec {
        url: REPO.into(),
        commit: "f3d7645".into(),
        compose: "docker-compose.dspark.yml".into(),
        service: "vllm-dspark".into(),
        env_files: vec![".env.dspark.example".into()],
        env: pairs(&[
            ("VLLM_HOST", "{host}"),
            ("VLLM_PORT", "{port}"),
            ("SERVED_MODEL_NAME", "{servedName}"),
            ("DSPARK_MODEL", "{model}"),
            ("DSPARK_REVISION", "{revision}"),
            ("MASTER_ADDR", "{head.link}"),
            ("NNODES", "{machines}"),
        ]),
        ranks: Some(vec![
            pairs(&[("NODE_RANK", "0"), ("VLLM_HOST_IP", "{self.link}")]),
            pairs(&[
                ("NODE_RANK", "1"),
                ("HEADLESS", "1"),
                ("VLLM_HOST_IP", "{self.link}"),
            ]),
        ]),
        host_paths: BTreeMap::from([
            ("/cache/huggingface".into(), import::HostPath::HfCache),
            ("/tmp".into(), import::HostPath::Drop),
        ]),
        model: "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp".into(),
        weights: None,
        image: None,
        id: None,
    }
}

#[tokio::test]
async fn the_dspark_profile_imports_pinned_and_says_how_to_verify() {
    let db = cairn_core_base::storage::migrated_test_db("inference-import-dspark").await;
    let hub = hub();
    cairn_core::internal::orchestrator::inference_models::register(
        &db,
        &hub,
        "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp",
        None,
    )
    .await
    .unwrap();
    import(&db, &hub, &spec()).await.unwrap();
    let inventory = load_inventory(&db).await.unwrap();
    let profile = &inventory.profiles[&"deepseek-v4-flash-vision-exp-fp8-vllm-x2".into()];
    assert_eq!(
        profile.served_name,
        "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp"
    );
    assert_eq!(profile.quantization.as_deref(), Some("fp8"));
    assert_eq!(profile.requirements.machines, 2);
    assert!(profile.model.weights.len() > 40);
    assert!(profile
        .model
        .weights
        .iter()
        .all(|w| w.revision == "6821d6ad3681a4b137b066b76094fa82ebd0a380"));
    assert!(matches!(&profile.origin, ProfileOrigin::Imported { commit, .. } if commit == COMMIT));
    assert_eq!(profile.problems(), vec![]);
}

#[tokio::test]
async fn an_import_names_what_it_lacks_and_needs_a_registered_model() {
    let db = cairn_core_base::storage::migrated_test_db("inference-import-refusals").await;
    let hub = hub();
    import(&db, &hub, &spec()).await.unwrap_err().to_string();
    cairn_core::internal::orchestrator::inference_models::register(
        &db,
        &hub,
        "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp",
        None,
    )
    .await
    .unwrap();
    let bare = ImportSpec {
        ranks: None,
        ..spec()
    };
    let refusal = import(&db, &hub, &bare).await.unwrap_err();
    let ImportRefusal::Compile(needs) = &refusal else {
        panic!("a spec without ranks names the key it lacks: {refusal}");
    };
    assert_eq!(
        needs
            .missing
            .iter()
            .map(|m| m.key.as_str())
            .collect::<Vec<_>>(),
        ["ranks"]
    );
    let elsewhere = ImportSpec {
        url: "https://gitlab.com/a/b".into(),
        ..spec()
    };
    import(&db, &hub, &elsewhere).await.unwrap_err().to_string();
}

async fn snapshot(db: &LocalDb) -> (Vec<(String, i64)>, String) {
    let tables = db
        .query_all(
            "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name".to_string(),
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let mut counts = Vec::new();
    for table in tables {
        let count = db
            .query_one(format!("SELECT COUNT(*) FROM \"{table}\""), (), |row| {
                row.i64(0)
            })
            .await
            .unwrap();
        counts.push((table, count));
    }
    (counts, load_inventory(db).await.unwrap().to_yaml())
}

async fn registered(name: &str) -> (LocalDb, FakeHub) {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    let hub = hub();
    cairn_core::internal::orchestrator::inference_models::register(
        &db,
        &hub,
        "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp",
        None,
    )
    .await
    .unwrap();
    (db, hub)
}

#[tokio::test]
async fn a_preview_answers_what_the_import_would_write_and_writes_nothing() {
    let (db, hub) = registered("inference-import-preview").await;
    let before = snapshot(&db).await;
    let (said, data) = preview(&db, &hub, &spec()).await.unwrap();
    assert_eq!(snapshot(&db).await, before, "a preview writes nothing");
    assert!(
        said.starts_with(&format!(
            "Preview of profile deepseek-v4-flash-vision-exp-fp8-vllm-x2 from {REPO} at {COMMIT}"
        )),
        "{said}"
    );
    assert_eq!(data["preview"], true);
    assert_eq!(
        data["source"]["commit"], COMMIT,
        "the ref resolved to its commit"
    );
    assert_eq!(data["source"]["url"], REPO);
    assert_eq!(data["references"], serde_json::json!([]));
    assert_eq!(data["replaces"], false);
    assert_eq!(data["problems"], serde_json::json!([]));

    import(&db, &hub, &spec()).await.unwrap();
    let inventory = load_inventory(&db).await.unwrap();
    let written = &inventory.profiles[&"deepseek-v4-flash-vision-exp-fp8-vllm-x2".into()];
    assert_eq!(
        data["profile"],
        serde_json::to_value(written).unwrap(),
        "with no secrets, the candidate is exactly the profile the import writes"
    );
    let (said, data) = preview(&db, &hub, &spec()).await.unwrap();
    assert_eq!(data["replaces"], true);
    assert!(said.contains("importing this would replace it"), "{said}");
}

fn secret_hub() -> FakeHub {
    let mut hub = hub();
    let raw = "https://raw.githubusercontent.com/MiaAI-Lab/DeepSeek-v4-Flash-DSpark-2x-DGX-Spark";
    let compose = include_str!(
            "../../../cairn-inference/tests/fixtures/import/docker-compose.dspark.yml"
        )
        .replace(
            "      HF_HOME: /cache/huggingface\n",
            "      HF_HOME: /cache/huggingface\n      HF_TOKEN: \"${HF_TOKEN}\"\n      GITHUB_TOKEN: \"${GITHUB_TOKEN:-}\"\n",
        );
    assert!(compose.contains("${HF_TOKEN}"));
    hub.bodies
        .insert(format!("{raw}/{COMMIT}/docker-compose.secret.yml"), compose);
    hub.bodies.insert(
        format!("{raw}/{COMMIT}/.env.secret"),
        "GITHUB_TOKEN=ghp_filesecret456789\n".into(),
    );
    hub
}

fn secret_spec() -> ImportSpec {
    ImportSpec {
        compose: "docker-compose.secret.yml".into(),
        env_files: vec![".env.dspark.example".into(), ".env.secret".into()],
        ..spec()
    }
}

fn container_env(profile: &serde_json::Value) -> std::collections::BTreeMap<String, String> {
    let profile: InferenceProfile = serde_json::from_value(profile.clone()).unwrap();
    let Engine::Container(container) = profile.engine else {
        panic!("an import compiles a container");
    };
    container.env
}

#[tokio::test]
async fn a_preview_keeps_secrets_as_named_references_and_never_shows_their_values() {
    let db = cairn_core_base::storage::migrated_test_db("inference-import-preview-secrets").await;
    let hub = secret_hub();
    cairn_core::internal::orchestrator::inference_models::register(
        &db,
        &hub,
        "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp",
        None,
    )
    .await
    .unwrap();

    let refusal = import(&db, &hub, &secret_spec()).await.unwrap_err();
    let ImportRefusal::Compile(needs) = &refusal else {
        panic!("{refusal}");
    };
    assert!(
        needs.missing.iter().any(|m| m.key == "env.HF_TOKEN"),
        "{refusal}"
    );

    let before = snapshot(&db).await;
    let (said, data) = preview(&db, &hub, &secret_spec()).await.unwrap();
    assert_eq!(snapshot(&db).await, before, "a preview writes nothing");
    let env = container_env(&data["profile"]);
    assert_eq!(env["HF_TOKEN"], "${HF_TOKEN}");
    assert_eq!(env["GITHUB_TOKEN"], "${GITHUB_TOKEN}");
    assert_eq!(
        data["references"],
        serde_json::json!(["GITHUB_TOKEN", "HF_TOKEN"])
    );
    assert!(
        data["notes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|note| note.as_str().unwrap().contains("${GITHUB_TOKEN}")),
        "{data}"
    );
    let shown = format!("{said}\n{data}");
    assert!(!shown.contains("ghp_filesecret456789"), "{shown}");

    let given = {
        let mut spec = secret_spec();
        spec.env
            .insert("HF_TOKEN".into(), "hf_specsecret123456".into());
        spec
    };
    let (said, data) = preview(&db, &hub, &given).await.unwrap();
    assert_eq!(snapshot(&db).await, before, "a preview writes nothing");
    assert_eq!(container_env(&data["profile"])["HF_TOKEN"], "${HF_TOKEN}");
    let shown = format!("{said}\n{data}");
    assert!(!shown.contains("hf_specsecret123456"), "{shown}");
    assert!(!shown.contains("ghp_filesecret456789"), "{shown}");

    import(&db, &hub, &given).await.unwrap();
    let inventory = load_inventory(&db).await.unwrap();
    let written = &inventory.profiles[&"deepseek-v4-flash-vision-exp-fp8-vllm-x2".into()];
    let env = container_env(&serde_json::to_value(written).unwrap());
    assert_eq!(env["HF_TOKEN"], "hf_specsecret123456");
    assert_eq!(env["GITHUB_TOKEN"], "ghp_filesecret456789");
}

#[tokio::test]
async fn a_preview_that_would_carry_a_withheld_value_another_way_is_refused() {
    let db = cairn_core_base::storage::migrated_test_db("inference-import-preview-leak").await;
    let hub = secret_hub();
    cairn_core::internal::orchestrator::inference_models::register(
        &db,
        &hub,
        "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp",
        None,
    )
    .await
    .unwrap();
    let mut spec = secret_spec();
    spec.env
        .insert("HF_TOKEN".into(), "hf_specsecret123456".into());
    spec.env
        .insert("HF_HUB_OFFLINE".into(), "hf_specsecret123456".into());
    let before = snapshot(&db).await;
    let refusal = preview(&db, &hub, &spec).await.unwrap_err().to_string();
    assert_eq!(snapshot(&db).await, before);
    assert!(
        refusal.contains("the value given for HF_TOKEN"),
        "{refusal}"
    );
    assert!(!refusal.contains("hf_specsecret123456"), "{refusal}");
}

#[tokio::test]
async fn a_previewed_reference_cannot_be_written_until_its_entry_is_dropped() {
    let db = cairn_core_base::storage::migrated_test_db("inference-import-preview-write").await;
    let hub = secret_hub();
    cairn_core::internal::orchestrator::inference_models::register(
        &db,
        &hub,
        "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp",
        None,
    )
    .await
    .unwrap();
    let mut spec = secret_spec();
    spec.env
        .insert("HF_TOKEN".into(), "hf_specsecret123456".into());
    let (said, data) = preview(&db, &hub, &spec).await.unwrap();
    let problems: Vec<&str> = data["problems"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p.as_str().unwrap())
        .collect();
    assert!(
        problems
            .iter()
            .any(|p| p.contains("env HF_TOKEN reads ${HF_TOKEN}") && p.contains("on the host")),
        "{problems:?}"
    );
    assert!(
        problems
            .iter()
            .any(|p| p.contains("env GITHUB_TOKEN reads ${GITHUB_TOKEN}")),
        "{problems:?}"
    );

    let profile: InferenceProfile = serde_json::from_value(data["profile"].clone()).unwrap();
    let write = |profile: InferenceProfile| {
        let mut records = Inventory::default();
        records.insert_profile(profile);
        Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        }
    };
    let before = snapshot(&db).await;
    let refusal = write_inventory(&db, &write(profile.clone()))
        .await
        .unwrap_err();
    assert_eq!(snapshot(&db).await, before);
    assert!(refusal.contains("reads ${HF_TOKEN}"), "{refusal}");
    for value in ["hf_specsecret123456", "ghp_filesecret456789"] {
        assert!(!refusal.contains(value), "{refusal}");
        assert!(!format!("{said}\n{data}").contains(value));
    }

    let mut dropped = profile;
    let Engine::Container(container) = &mut dropped.engine else {
        unreachable!()
    };
    container.env.remove("HF_TOKEN");
    container.env.remove("GITHUB_TOKEN");
    assert_eq!(dropped.problems(), vec![]);
    write_inventory(&db, &write(dropped)).await.unwrap();
}

#[tokio::test]
async fn a_tagged_image_is_pinned_to_the_digest_of_its_manifest() {
    let mut hub = FakeHub::default();
    hub.bodies.insert(
        "https://ghcr.io/token?scope=repository:ggml-org/llama.cpp:pull".into(),
        r#"{"token":"t"}"#.into(),
    );
    hub.bodies.insert(
        "https://ghcr.io/v2/ggml-org/llama.cpp/manifests/server-vulkan".into(),
        "{}".into(),
    );
    let pinned = pin_image(&hub, "ghcr.io/ggml-org/llama.cpp:server-vulkan")
        .await
        .unwrap();
    assert_eq!(
            pinned,
            "ghcr.io/ggml-org/llama.cpp@sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
        );
    assert_eq!(
        image_parts("vllm/vllm-openai:v0.12.0"),
        Some((
            "docker.io".into(),
            "vllm/vllm-openai".into(),
            "v0.12.0".into()
        ))
    );
    assert!(pin_image(&hub, "quay.io/x/y:1")
        .await
        .unwrap_err()
        .contains("give the image pinned by digest"));
    let _ = HUGGING_FACE;
}
