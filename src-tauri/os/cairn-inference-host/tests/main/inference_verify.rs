use cairn_core::internal::orchestrator::inference_records;
use cairn_core::internal::orchestrator::inference_records::{
    insert_generation, load_verification, load_verifications, Gate, GenerationRow,
};
use std::collections::BTreeMap;

use cairn_common::executor_protocol::DeploymentApiKey;
use cairn_core::internal::orchestrator::inference::{
    load_inventory, write_inventory, Authoring, Removals,
};
use cairn_core::internal::orchestrator::inference::{save_profile, WriteError};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_fleet::models::rules::Pin;
use cairn_fleet::models::store::load_pins;
use cairn_fleet::models::store::{delete_pin, save_pin, StoredPin};
use cairn_fleet::pools::Pool;
use cairn_inference::control::{FailureCause, Phase};
use cairn_inference::verify::{self, ChatSample, DecideSample, EmbedSample};
use cairn_inference::{
    AcceleratorFamily, DeploymentId, InferenceProfile, InferenceProfileId, Inventory, Network,
    ProfileOrigin, Server,
};
use cairn_inference_host::inference_generate::promotion::{self};
use cairn_inference_host::inference_verify::*;
use std::sync::Mutex;

const PROFILE: &str = r#"
models:
  - {name: chat/Model}
  - name: Qwen/Qwen3-Embedding-4B
    facts: {verbs: [embed], modalities: {input: [text], output: [embeddings]}}
  - {name: decide/Model}
profiles:
  - id: embed
    model:
      name: Qwen/Qwen3-Embedding-4B
      weights: [{repo: Qwen/Qwen3-Embedding-4B-GGUF, revision: f4602530db1d980e16da9d7d3a70294cf5c190be, path: Qwen3-Embedding-4B-Q8_0.gguf, sha256: b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d}]
    servedName: Qwen/Qwen3-Embedding-4B
    quantization: q8_0
    engine:
      kind: container
      image: ghcr.io/ggml-org/llama.cpp@sha256:afdc5265d1cfc729ad3ebaac59fd60e5d15c3b7aef455d7dc16bc1dccbc4dc64
      server: llamaCpp
      args: [-m, "{weights}", --port, "{port}", -c, "40960"]
      mounts: [{from: {kind: hfCache}, to: /models, readOnly: true}]
      host: {networkHost: true}
    requirements: {machines: 1}
  - id: chat
    model:
      name: chat/Model
      weights: [{repo: chat/Model, revision: abc, path: m.safetensors, sha256: b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d}]
    servedName: chat/Model
    verbs: [complete]
    engine:
      kind: container
      image: x@sha256:afdc5265d1cfc729ad3ebaac59fd60e5d15c3b7aef455d7dc16bc1dccbc4dc64
      server: vllm
      args: [vllm, serve, "{model}", --port, "{port}", --max-model-len, "262144"]
      host: {networkHost: true}
    requirements: {machines: 1}
  - id: decide
    model:
      name: decide/Model
      weights: [{repo: decide/Model, revision: abc, path: m.safetensors, sha256: b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d}]
    servedName: decide/Model
    verbs: [decide]
    decideWire: systemone
    decideMeasuredBy: native
    engine:
      kind: container
      image: x@sha256:afdc5265d1cfc729ad3ebaac59fd60e5d15c3b7aef455d7dc16bc1dccbc4dc64
      server: vllm
      args: [serve, "{model}", --port, "{port}"]
      host: {networkHost: true}
    requirements: {machines: 1}
  - id: logprobs
    model:
      name: decide/Model
      weights: [{repo: decide/Model, revision: abc, path: m.safetensors, sha256: b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d}]
    servedName: decide/Model
    verbs: [decide]
    decideWire: openai-chat
    engine:
      kind: container
      image: x@sha256:afdc5265d1cfc729ad3ebaac59fd60e5d15c3b7aef455d7dc16bc1dccbc4dc64
      server: vllm
      args: [vllm, serve, "{model}", --port, "{port}"]
      host: {networkHost: true}
    requirements: {machines: 1}
  - id: old
    model: {name: chat/Model}
    servedName: old
    engine: {kind: command, start: ./old.sh, stop: ./stop-old.sh}
    requirements: {machines: 1}
deployments:
  - {id: old, profile: old, machines: [box], head: box, apiPort: 9000, apiPath: /v1, healthPath: /v1/models}
machines:
  - {name: box, address: 10.0.0.9}
"#;

fn solo() -> Pool {
    Pool::of_one("box")
}

pub(crate) struct Fake<'a> {
    db: &'a LocalDb,
    pub(crate) calls: Mutex<Vec<String>>,
    cancel_while_starting: Mutex<bool>,
    starting: Mutex<Option<String>>,
    cancel_said: Mutex<Option<Result<String, String>>>,
    failures: Mutex<Vec<(String, FailureCause)>>,
    foreign_server: Mutex<Option<Failure>>,
    now: Mutex<i64>,
    refuse_pin: Mutex<Option<String>>,
    pending: Mutex<Option<String>>,
    refuse_request: Mutex<Option<String>>,
    kv_tokens: Mutex<u64>,
    skip_settle: Mutex<bool>,
    decide_only: Mutex<bool>,
    decide_answers: Mutex<usize>,
    decisions: Mutex<u32>,
}

impl<'a> Fake<'a> {
    fn new(db: &'a LocalDb) -> Self {
        Self {
            db,
            calls: Mutex::default(),
            cancel_while_starting: Mutex::default(),
            starting: Mutex::default(),
            cancel_said: Mutex::default(),
            failures: Mutex::default(),
            foreign_server: Mutex::default(),
            now: Mutex::new(1_000_000),
            refuse_pin: Mutex::default(),
            pending: Mutex::default(),
            refuse_request: Mutex::default(),
            kv_tokens: Mutex::new(100_000),
            skip_settle: Mutex::default(),
            decide_only: Mutex::default(),
            decide_answers: Mutex::new(2),
            decisions: Mutex::default(),
        }
    }

    async fn set(&self, deployment: &str, phase: Phase) {
        let json = serde_json::to_string(&phase).unwrap();
        self.db
                .execute(
                    "INSERT INTO inference_deployment_state (deployment_id, phase_json, command_id, updated_at)
                     VALUES (?1, ?2, NULL, 0)
                     ON CONFLICT(deployment_id) DO UPDATE SET phase_json = excluded.phase_json",
                    params![deployment, json],
                )
                .await
                .unwrap();
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    async fn save_pin(&self, deployment: &str, holder: &str) {
        let inventory = load_inventory(self.db).await.unwrap();
        let model = inventory
            .deployments
            .get(&DeploymentId::from(deployment))
            .and_then(|d| inventory.profiles.get(&d.profile))
            .map(|profile| profile.model.name.clone())
            .unwrap_or_default();
        save_pin(
            self.db,
            &DeploymentId::from(deployment),
            &StoredPin {
                model,
                pin: Pin {
                    holder: holder.to_string(),
                    at: self.now_ms(),
                },
            },
        )
        .await
        .unwrap();
    }

    async fn come_up(&self, deployment: String) {
        let now = self.now_ms();
        let failure = {
            let mut failures = self.failures.lock().unwrap();
            (!failures.is_empty()).then(|| failures.remove(0))
        };
        match failure {
            Some((reason, cause)) => {
                self.set(
                    &deployment,
                    Phase::Failed {
                        at_ms: now,
                        reason,
                        was_healthy: false,
                        cause,
                    },
                )
                .await
            }
            None => {
                self.set(
                    &deployment,
                    Phase::Healthy {
                        since_ms: now,
                        load_ms: Some(42_000),
                    },
                )
                .await;
                self.db
                                .execute(
                                    "INSERT INTO inference_deployment_loads
                                       (deployment_id, profile_id, requested_at, finished_at, outcome, load_ms, footprint_json, timing_json)
                                     VALUES (?1, 'r', ?2, ?2, 'healthy', 42000, '{\"box\":9663676416}',
                                             '{\"totalMs\":42000,\"downloadMs\":30000,\"prepareMs\":2000,\"engineLoadMs\":10000,\"weights\":{\"transferred\":0,\"cached\":0,\"filesFetched\":0,\"filesCached\":0}}')",
                                    params![deployment, now],
                                )
                                .await
                                .unwrap();
            }
        }
    }
}

impl Act for Fake<'_> {
    fn pin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("pin {deployment} {holder}"));
            if let Some(why) = self.refuse_pin.lock().unwrap().clone() {
                return Err(why);
            }
            self.save_pin(&deployment, &holder).await;
            if *self.cancel_while_starting.lock().unwrap() {
                let now = self.now_ms();
                self.set(
                    &deployment,
                    Phase::Starting {
                        since_ms: now,
                        requested_ms: now,
                        leftover: Default::default(),
                    },
                )
                .await;
                *self.starting.lock().unwrap() = holder.strip_prefix("verify:").map(str::to_string);
            } else {
                *self.pending.lock().unwrap() = Some(deployment);
            }
            Ok("pinned".into())
        })
    }

    fn unload(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("unload {deployment} {holder}"));
            delete_pin(self.db, &DeploymentId::from(deployment.as_str()))
                .await
                .unwrap();
            self.set(
                &deployment,
                Phase::Stopped {
                    since_ms: self.now_ms(),
                },
            )
            .await;
            Ok("unloaded".into())
        })
    }

    fn request(
        &self,
        deployment: String,
        model: String,
        pool: String,
        requester: String,
    ) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("request {deployment} {model} {pool} {requester}"));
            match self.refuse_request.lock().unwrap().clone() {
                Some(why) => Err(why),
                None => Ok("requested".into()),
            }
        })
    }

    fn unpin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(format!("unpin {deployment} {holder}"));
            delete_pin(self.db, &DeploymentId::from(deployment.as_str()))
                .await
                .unwrap();
            Ok("released".into())
        })
    }

    fn get(&self, url: String, _key: Option<DeploymentApiKey>) -> Pending<'_, Option<String>> {
        let kv = *self.kv_tokens.lock().unwrap();
        Box::pin(async move {
            if url.ends_with("/v1/models") {
                Some(r#"{"data":[{"id":"x","max_model_len":262144}]}"#.into())
            } else if url.ends_with("/metrics") {
                Some(format!(
                    "vllm:cache_config_info{{kv_cache_size_tokens=\"{kv}\"}} 1\n"
                ))
            } else if url.ends_with("/version") {
                Some(r#"{"version":"0.32.0"}"#.into())
            } else {
                None
            }
        })
    }

    fn chat(
        &self,
        _api_base: String,
        _model: String,
        _key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<ChatSample, Failure>> {
        let refused = *self.decide_only.lock().unwrap();
        let foreign = self.foreign_server.lock().unwrap().take();
        Box::pin(async move {
            if let Some(failure) = foreign {
                return Err(failure);
            }
            if refused {
                return Err(Failure::profile(
                    "the chat benchmark request failed: HTTP status client error (400 Bad Request)",
                ));
            }
            Ok(ChatSample {
                ttft_ms: 200.0,
                total_ms: 5_300.0,
                prompt_tokens: 1_000,
                completion_tokens: 256,
            })
        })
    }

    fn embed(
        &self,
        _api_base: String,
        _model: String,
        _key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<EmbedSample, Failure>> {
        let refused = *self.decide_only.lock().unwrap();
        Box::pin(async move {
            if refused {
                return Err(Failure::profile("the embeddings benchmark request failed: HTTP status client error (400 Bad Request)"));
            }
            Ok(EmbedSample {
                total_ms: 500.0,
                tokens: 1_000,
            })
        })
    }

    fn decide(
        &self,
        _api_base: String,
        _model: String,
        _key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<DecideSample, Failure>> {
        *self.decisions.lock().unwrap() += 1;
        let serves = *self.decide_only.lock().unwrap();
        let answered = *self.decide_answers.lock().unwrap();
        Box::pin(async move {
            if !serves {
                return Err(Failure::profile("the decision benchmark request failed: HTTP status client error (404 Not Found)"));
            }
            Ok(DecideSample {
                total_ms: 40.0,
                asked: 2,
                answered,
            })
        })
    }

    fn sleep(&self, ms: u64) -> Pending<'_, ()> {
        *self.now.lock().unwrap() += ms as i64;
        let pending = self.pending.lock().unwrap().take();
        let cancelling = self.starting.lock().unwrap().take();
        Box::pin(async move {
            if let Some(deployment) = pending {
                self.come_up(deployment).await;
            }
            if let Some(id) = cancelling {
                let said = cancel(self.db, self, &id, "cancelled by operator").await;
                *self.cancel_said.lock().unwrap() = Some(said);
            }
        })
    }

    fn now_ms(&self) -> i64 {
        *self.now.lock().unwrap()
    }

    fn network(&self) -> Network {
        Network::default()
    }

    fn settled(&self, verification: String) -> Pending<'_, ()> {
        let skip = *self.skip_settle.lock().unwrap();
        Box::pin(async move {
            if !skip {
                promotion::settled(self.db, &verification).await;
            }
        })
    }

    fn runs_changed(&self) -> Pending<'_, ()> {
        Box::pin(async {})
    }

    fn replay_settlements(&self) -> Pending<'_, ()> {
        Box::pin(async {})
    }
}

#[test]
fn the_configured_context_is_recorded_and_an_unenforced_one_fails() {
    let omlx = |context: Option<u64>| {
        InferenceProfile {
            decide_wire: None,
            decide_measured_by: None,
            decide_supports_segments: None,
            decide_supports_images: None,
            decide_supports_post_context_adapters: None,
            decide_segment_codecs: vec![],
            decide_segment_frames: vec![],
segment_packers: vec![],
            engine: cairn_inference::Engine::Native(cairn_inference::Native {
                server: Server::Omlx,
                artifact: cairn_inference::Artifact {
                    url: "https://github.com/jundot/omlx/releases/download/v0.8.4/omlx-0.8.4-cp312-cp312-macosx_15_0_universal2.whl".into(),
                    version: "0.8.4".into(),
                    sha256: "0".repeat(64),
                    packaging: cairn_inference::Packaging::Wheel {
                        python: "3.12".into(),
                        resolved_before: "2026-11-23".into(),
                    },
                },
                program: "omlx".into(),
                args: vec!["serve".into()],
                env: BTreeMap::new(),
                context,
                disk_cache_bytes: None,
            }),
            ..cairn_core::internal::orchestrator::inference_records::testing::profile("inkling", 1)
        }
    };
    let (context, unenforced) = served_context(&omlx(Some(131_072)), Some(1_048_576));
    assert_eq!(context, Some(131_072));
    assert_eq!(
            unenforced.as_deref(),
            Some("its configured context of 131072 tokens is not enforced: the endpoint reports a maximum of 1048576")
        );
    assert_eq!(
        served_context(&omlx(Some(131_072)), Some(131_072)),
        (Some(131_072), None)
    );
    assert_eq!(
        served_context(&omlx(Some(131_072)), None),
        (Some(131_072), None),
        "an endpoint that reports nothing says nothing"
    );
    assert_eq!(
        served_context(&omlx(None), Some(1_048_576)),
        (Some(1_048_576), None),
        "unconfigured: the endpoint's maximum is what is served"
    );
}

async fn seeded(name: &str) -> LocalDb {
    cairn_core::security::secret_store::open_for_test();
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    write_inventory(&db, &Authoring::Replace(PROFILE.into()))
        .await
        .unwrap();
    db
}

async fn own(db: &LocalDb, profile: &str) -> GenerationRow {
    use cairn_core::internal::orchestrator::inference_records::testing::{generation, owned};
    let inventory = load_inventory(db).await.unwrap();
    let row = owned(&inventory.profiles[&InferenceProfileId::from(profile)], 1);
    db.execute(
        "INSERT INTO inference_generated_profiles
               (profile_id, generation_id, revision, profile_digest, surface_digest, active)
             VALUES (?1, ?2, ?3, ?4, ?5, 1)",
        params![
            row.profile.clone(),
            row.generation.clone(),
            row.revision,
            row.profile_digest.clone(),
            row.surface_digest.clone()
        ],
    )
    .await
    .unwrap();
    let generation = generation(&row, None);
    insert_generation(db, &generation).await.unwrap();
    generation
}

async fn confirm(db: &LocalDb) {
    db.execute(
            "UPDATE inference_generations SET profile_artifact_id = 'artifact',
                    profile_revision = draft_revision,
                    profile_surface_digest = (SELECT surface_digest FROM inference_generated_profiles
                                               WHERE profile_id = draft_profile),
                    profile_verification_id = verification_id, profile_confirmed_at = 1
              WHERE id = 'g'",
            (),
        )
        .await
        .unwrap();
}

async fn edit(db: &LocalDb, profile: &str, from: &str, to: &str) -> Result<String, WriteError> {
    let yaml = cairn_core::internal::orchestrator::inference::profile_yaml(db, profile)
        .await
        .unwrap();
    assert!(yaml.contains(from), "{yaml}");
    save_profile(db, Some(profile), &yaml.replace(from, to)).await
}

#[tokio::test]
async fn a_draft_is_verified_only_on_its_generations_pool() {
    let db = seeded("inference-verify-other-pool").await;
    own(&db, "embed").await;
    let why = begin(
        &db,
        "embed",
        &Pool::of_one("else"),
        &Network::default(),
        "operator",
        1,
    )
    .await
    .unwrap_err();
    assert!(why.contains("not else"), "{why}");
    assert!(load_verifications(&db).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_draft_is_claimed_once_held_while_it_runs_and_promoted_only_once_its_profile_is_confirmed(
) {
    let db = seeded("inference-verify-draft-claim").await;
    let generation = own(&db, "embed").await;
    let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
        .await
        .unwrap();
    assert!(!plan.replayed);
    let bound =
        cairn_core::internal::orchestrator::inference_records::get_generation(&db, &generation.id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(bound.verification_id.as_deref(), Some(plan.id.as_str()));
    let again = begin(&db, "embed", &solo(), &Network::default(), "agent", 2)
        .await
        .unwrap();
    assert!(again.replayed);
    assert_eq!(again.id, plan.id);
    assert_eq!(load_verifications(&db).await.unwrap().len(), 1);
    let refused = edit(&db, "embed", "40960", "32768").await.unwrap_err();
    assert!(String::from(refused).contains(&format!("verification {} is running", plan.id)));
    let removed = cairn_core::internal::orchestrator::inference::delete_profile(&db, "embed").await;
    assert!(removed.is_err());

    let fake = Fake::new(&db);
    *fake.kv_tokens.lock().unwrap() = 262_144;
    assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
    assert_eq!(
        fake.calls()[1..],
        [
            "request verify-embed-box Qwen/Qwen3-Embedding-4B box trial:g".to_string(),
            format!("unpin verify-embed-box verify:{}", plan.id),
        ]
    );
    assert_eq!(
        inference_records::load_owned(&db).await.unwrap()["embed"].promoted,
        None
    );
    assert!(Gate::load(&db)
        .await
        .unwrap()
        .unpromoted_profiles(&load_inventory(&db).await.unwrap())
        .contains("embed"));
    confirm(&db).await;
    assert_eq!(
        promotion::settle(&db, &plan.id).await.unwrap().as_deref(),
        Some("embed")
    );
    let owned = &inference_records::load_owned(&db).await.unwrap()["embed"];
    assert_eq!(owned.promoted.as_deref(), Some(plan.id.as_str()));
    let gate = Gate::load(&db).await.unwrap();
    assert!(!gate
        .unpromoted_profiles(&load_inventory(&db).await.unwrap())
        .contains("embed"));

    edit(&db, "embed", "40960", "32768").await.unwrap();
    edit(&db, "embed", "32768", "40960").await.unwrap();
    assert_eq!(
        inference_records::load_owned(&db).await.unwrap()["embed"].promoted,
        None
    );
    let inventory = load_inventory(&db).await.unwrap();
    assert!(Gate::load(&db)
        .await
        .unwrap()
        .unpromoted_profiles(&inventory)
        .contains("embed"));
}

#[tokio::test]
async fn a_failure_of_the_profile_spends_its_revision() {
    for (name, profile) in [("oom", "embed"), ("engine-error", "chat")] {
        let db = seeded(&format!("inference-verify-draft-spent-{name}")).await;
        own(&db, profile).await;
        let fake = Fake::new(&db);
        match name {
            "oom" => fake
                .failures
                .lock()
                .unwrap()
                .push(("out of memory".into(), FailureCause::Profile)),
            _ => *fake.decide_only.lock().unwrap() = true,
        }
        let plan = begin(
            &db,
            profile,
            &solo(),
            &Network::default(),
            "agent",
            fake.now_ms(),
        )
        .await
        .unwrap();
        assert!(
            matches!(run(&db, &fake, &plan).await.unwrap(), Outcome::Failed(_)),
            "{name}"
        );
        let stored = load_verification(&db, &plan.id).await.unwrap().unwrap();
        assert_eq!(stored.cause, Some(FailureCause::Profile), "{name}");
        assert_eq!(
            inference_records::load_owned(&db).await.unwrap()[profile].promoted,
            None
        );
        let why = begin(
            &db,
            profile,
            &solo(),
            &Network::default(),
            "agent",
            fake.now_ms(),
        )
        .await
        .unwrap_err();
        assert!(
            why.contains(&format!("already had its one verification, {}", plan.id))
                && why.contains("write a revised draft"),
            "{name}: {why}"
        );
    }
}

#[tokio::test]
async fn a_failure_outside_the_profile_leaves_its_revision_verifiable_again() {
    for (name, profile) in [
        ("pin-refused", "embed"),
        ("transfer", "embed"),
        ("foreign-server", "chat"),
        ("cancelled", "embed"),
    ] {
        let db = seeded(&format!("inference-verify-draft-infra-{name}")).await;
        let generation = own(&db, profile).await;
        let fake = roomy(&db);
        match name {
                "pin-refused" => {
                    *fake.refuse_pin.lock().unwrap() =
                        Some("pool box is pinned by the operator".into())
                }
                "transfer" => fake.failures.lock().unwrap().push((
                    "pinned file o/m@r/a on rank 0 could not be downloaded".into(),
                    FailureCause::Infrastructure,
                )),
                "foreign-server" => {
                    *fake.foreign_server.lock().unwrap() = Some(Failure::infrastructure(
                        "the chat benchmark request failed: HTTP status client error (401 Unauthorized)",
                    ))
                }
                _ => *fake.cancel_while_starting.lock().unwrap() = true,
            }
        let first = begin(
            &db,
            profile,
            &solo(),
            &Network::default(),
            "agent",
            fake.now_ms(),
        )
        .await
        .unwrap();
        assert_ne!(
            run(&db, &fake, &first).await.unwrap(),
            Outcome::Passed,
            "{name}"
        );
        let stored = load_verification(&db, &first.id).await.unwrap().unwrap();
        assert!(stored.infrastructure_failure(), "{name}: {stored:?}");

        *fake.refuse_pin.lock().unwrap() = None;
        *fake.cancel_while_starting.lock().unwrap() = false;
        let again = begin(
            &db,
            profile,
            &solo(),
            &Network::default(),
            "agent",
            fake.now_ms(),
        )
        .await
        .unwrap_or_else(|why| panic!("{name}: the same revision is verified again: {why}"));
        assert_ne!(again.id, first.id, "{name}: a fresh claim, not a replay");
        let row = cairn_core::internal::orchestrator::inference_records::get_generation(
            &db,
            &generation.id,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            (row.draft_revision, row.verification_id.as_deref()),
            (generation.draft_revision, Some(again.id.as_str())),
            "{name}: no new revision, and the claim moved to the new verification"
        );
        assert_eq!(
            run(&db, &fake, &again).await.unwrap(),
            Outcome::Passed,
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_generated_draft_that_does_not_fit_its_cache_fails_and_is_not_rewritten() {
    let db = seeded("inference-verify-draft-no-clamp").await;
    own(&db, "chat").await;
    let before =
        load_inventory(&db).await.unwrap().profiles[&InferenceProfileId::from("chat")].clone();
    let plan = begin(&db, "chat", &solo(), &Network::default(), "agent", 1)
        .await
        .unwrap();
    let fake = Fake::new(&db);
    let outcome = run(&db, &fake, &plan).await.unwrap();
    assert!(
        matches!(&outcome, Outcome::Failed(why) if why.contains("100000-token KV cache")),
        "{outcome:?}"
    );
    assert_eq!(
        load_inventory(&db).await.unwrap().profiles[&InferenceProfileId::from("chat")],
        before,
        "the claimed revision is not clamped in place"
    );
    assert_eq!(
        inference_records::load_owned(&db).await.unwrap()["chat"].promoted,
        None
    );
}

#[tokio::test]
async fn the_final_start_refuses_an_unpromoted_draft_and_starts_only_its_claim() {
    use cairn_core::internal::orchestrator::inference_records::load_states;
    use cairn_core::internal::orchestrator::inference_records::testing::FakeHeads;
    use cairn_inference::control::Request;
    use cairn_inference_host::inference_control::{launch, request};

    let db = seeded("inference-verify-final-start").await;
    own(&db, "embed").await;
    write_inventory(
            &db,
            &Authoring::Patch {
                upsert: Some(
                    "deployments:\n  - {id: embed-box, profile: embed, machines: [box], head: box, apiPort: 8090, apiPath: /v1, healthPath: /v1/models}\n"
                        .into(),
                ),
                remove: Removals::default(),
            },
        )
        .await
        .unwrap();
    let heads = FakeHeads::default();
    heads.attach("box", 100, 0);
    request(&db, &heads, "embed-box", Request::Start, 1)
        .await
        .unwrap();
    launch(&db, &heads, &"embed-box".into(), 2).await.unwrap();
    assert!(heads.starts().is_empty(), "nothing was sent");
    let phase = &load_states(&db).await.unwrap()[&DeploymentId::from("embed-box")].phase;
    assert!(
        format!("{phase:?}").contains("no verification of it has passed"),
        "{phase:?}"
    );

    let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 3)
        .await
        .unwrap();
    request(&db, &heads, plan.deployment.as_str(), Request::Start, 4)
        .await
        .unwrap();
    launch(&db, &heads, &plan.deployment, 5).await.unwrap();
    assert_eq!(heads.starts(), vec![plan.deployment.to_string()]);
    request(&db, &heads, "embed-box", Request::Start, 6)
        .await
        .unwrap();
    launch(&db, &heads, &"embed-box".into(), 7).await.unwrap();
    assert_eq!(heads.starts(), vec![plan.deployment.to_string()]);
}

#[tokio::test]
async fn a_pass_pins_records_its_measurements_and_unloads() {
    let db = seeded("inference-verify-pass").await;
    let fake = Fake::new(&db);
    let plan = begin(&db, "embed", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap();
    assert_eq!(plan.deployment.as_str(), "verify-embed-box");
    assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
    let holder = format!("verify:{}", plan.id);
    assert_eq!(
        fake.calls(),
        vec![
            format!("pin verify-embed-box {holder}"),
            format!("unload verify-embed-box {holder}"),
        ]
    );
    let row = &load_verifications(&db).await.unwrap()[0];
    assert_eq!(row.outcome, "passed");
    assert_eq!(row.stage, "done");
    assert_eq!(row.pool, "box");
    assert_eq!(row.load_ms, Some(42_000));
    assert_eq!(
        row.timing.as_ref().and_then(|timing| timing.engine_load_ms),
        Some(10_000),
        "the verification keeps how its load divided"
    );
    assert_eq!(row.footprint.as_ref().unwrap()["box"], 9 << 30);
    assert_eq!(row.embed_tps, Some(2_000.0));
    assert_eq!(row.engine_version.as_deref(), Some("0.32.0"));
    assert!(!row.stale(&load_inventory(&db).await.unwrap()));
}

#[tokio::test]
async fn a_decide_only_system_one_profile_is_benchmarked_with_decisions() {
    let db = seeded("inference-verify-systemone").await;
    let fake = Fake::new(&db);
    *fake.decide_only.lock().unwrap() = true;
    let plan = begin(&db, "decide", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap();
    assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
    assert_eq!(
        *fake.decisions.lock().unwrap(),
        4,
        "one warm-up, then three samples"
    );
    let row = &load_verifications(&db).await.unwrap()[0];
    assert_eq!(
        (row.outcome.as_str(), row.stage.as_str()),
        ("passed", "done")
    );
    assert_eq!(row.decide_ms, Some(40));
    assert_eq!(
        (row.ttft_ms, row.decode_tps, row.embed_tps),
        (None, None, None)
    );

    let db = seeded("inference-verify-systemone-unanswered").await;
    let fake = Fake::new(&db);
    *fake.decide_only.lock().unwrap() = true;
    *fake.decide_answers.lock().unwrap() = 0;
    let plan = begin(&db, "decide", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap();
    assert!(matches!(
        run(&db, &fake, &plan).await.unwrap(),
        Outcome::Failed(why) if why.contains("answered none of its 2 questions")
    ));
    let row = &load_verifications(&db).await.unwrap()[0];
    assert_eq!(
        (row.outcome.as_str(), row.stage.as_str()),
        ("failed", "benchmark")
    );
}

#[tokio::test]
async fn a_decide_only_chat_logprobs_profile_is_benchmarked_over_chat() {
    let db = seeded("inference-verify-logprobs").await;
    let fake = Fake::new(&db);
    let plan = begin(&db, "logprobs", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap();
    assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
    assert_eq!(*fake.decisions.lock().unwrap(), 0);
    let row = &load_verifications(&db).await.unwrap()[0];
    assert_eq!(row.decode_tps, Some(50.0));
    assert_eq!(row.decide_ms, None);
}

#[test]
fn the_decision_benchmark_counts_only_recognised_answers() {
    use cairn_models::wire::systemone::http;
    let questions = decide_questions();
    let body = http::build_body(
        "m",
        verify::decide_state().into(),
        &questions,
        &http::SystemOneOptions::default(),
    );
    let asked: Vec<&String> = body["questions"].as_object().unwrap().keys().collect();
    assert_eq!(asked, ["marks_a_path", "material"]);
    let reply = http::read(
        r#"{"answers": {
                "marks_a_path": {"type": "noul", "noul": 0.97},
                "material": {"type": "box"}
            }}"#,
    )
    .unwrap();
    assert_eq!(answered(&questions, &reply), 1);
    assert_eq!(
        answered(&questions, &http::read(r#"{"answers": {}}"#).unwrap()),
        0
    );
}

async fn load_plan(db: &LocalDb, profile: &str) -> Planned {
    Planned {
        then_keep: Some("operator".into()),
        ..begin(db, profile, &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn a_load_s_pass_hands_the_pin_to_a_request_and_never_stops_it() {
    let db = seeded("inference-verify-keep").await;
    let fake = Fake::new(&db);
    let plan = load_plan(&db, "embed").await;
    assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
    let holder = format!("verify:{}", plan.id);
    assert_eq!(
        fake.calls(),
        vec![
            format!("pin verify-embed-box {holder}"),
            "request verify-embed-box Qwen/Qwen3-Embedding-4B box operator".to_string(),
            format!("unpin verify-embed-box {holder}"),
        ],
        "the request is recorded while the pin holds it, and nothing unloads it"
    );
    assert!(matches!(
        phase(&db, &plan.deployment).await.unwrap(),
        Some(Phase::Healthy { .. })
    ));
    let row = &load_verifications(&db).await.unwrap()[0];
    assert_eq!(
        (row.outcome.as_str(), row.reason.as_deref()),
        ("passed", None)
    );
    assert_eq!(row.embed_tps, Some(2_000.0));
}

#[tokio::test]
async fn a_load_s_failure_unloads_as_any_verification_does() {
    let db = seeded("inference-verify-keep-fail").await;
    let fake = Fake::new(&db);
    fake.failures.lock().unwrap().push((
        "CUDA driver version is insufficient for CUDA runtime version".into(),
        FailureCause::Profile,
    ));
    let plan = load_plan(&db, "chat").await;
    assert!(matches!(
        run(&db, &fake, &plan).await.unwrap(),
        Outcome::Failed(_)
    ));
    let holder = format!("verify:{}", plan.id);
    assert_eq!(
        fake.calls(),
        vec![
            format!("pin verify-chat-box {holder}"),
            format!("unload verify-chat-box {holder}"),
        ]
    );
    assert_eq!(load_verifications(&db).await.unwrap()[0].outcome, "failed");
}

#[tokio::test]
async fn a_load_s_pass_placement_will_not_lease_is_unloaded_and_says_why() {
    let db = seeded("inference-verify-keep-refused").await;
    let fake = Fake::new(&db);
    *fake.refuse_request.lock().unwrap() = Some("verify-embed-box is in no pool".into());
    let plan = load_plan(&db, "embed").await;
    assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
    assert_eq!(
        fake.calls().last().unwrap(),
        &format!("unload verify-embed-box verify:{}", plan.id)
    );
    let row = &load_verifications(&db).await.unwrap()[0];
    assert_eq!(
            row.reason.as_deref(),
            Some("passed; afterwards: it could not be kept loaded for operator: verify-embed-box is in no pool")
        );
}

#[tokio::test]
async fn a_load_stops_at_the_first_pass_even_when_asked_for_every_profile() {
    let db = seeded("inference-verify-keep-first").await;
    let fake = Fake::new(&db);
    let results = verify_in_order(
        &db,
        &fake,
        vec!["embed".into(), "chat".into()],
        &solo(),
        "operator",
        true,
        Some("operator"),
        None,
    )
    .await
    .unwrap();
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0].1, Outcome::Passed);
    assert!(fake.calls().iter().all(|call| !call.starts_with("unload")));
}

#[tokio::test]
async fn a_pin_waits_for_this_runs_load_not_the_last_ones_failure() {
    let db = seeded("inference-verify-this-run").await;
    let fake = Fake::new(&db);
    fake.set(
        "verify-chat-box",
        Phase::Failed {
            at_ms: 5,
            reason: "an earlier run's failure".into(),
            was_healthy: false,
            cause: FailureCause::Profile,
        },
    )
    .await;
    let plan = begin(
        &db,
        "chat",
        &solo(),
        &Network::default(),
        "operator",
        fake.now_ms(),
    )
    .await
    .unwrap();
    assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
}

#[tokio::test]
async fn a_kv_failure_clamps_the_profile_and_the_revision_passes() {
    let db = seeded("inference-verify-clamp").await;
    let fake = Fake::new(&db);
    fake.failures.lock().unwrap().push((
            "ValueError: The model's max seq len (262144) is larger than the maximum number of tokens that can be stored in KV cache (120000).".into(),
            FailureCause::Profile,
        ));
    let results = verify_in_order(
        &db,
        &fake,
        vec!["chat".into()],
        &Pool::of_one("box"),
        "operator",
        false,
        None,
        None,
    )
    .await
    .unwrap();
    assert!(
        matches!(
            results[0].1,
            Outcome::Clamped {
                context: 119_808,
                ..
            }
        ),
        "{results:?}"
    );
    assert_eq!(results[1].1, Outcome::Passed);
    let inventory = load_inventory(&db).await.unwrap();
    let chat = &inventory.profiles[&InferenceProfileId::from("chat")];
    assert_eq!(
        verify::context_of(chat),
        Some(99_328),
        "the pass measured 100000 tokens of KV cache and clamped again"
    );
    let rows = load_verifications(&db).await.unwrap();
    let failed = rows.iter().find(|r| r.outcome == "failed").unwrap();
    assert_eq!(failed.stage, "start");
    assert!(failed.stale(&inventory), "the profile changed after it ran");
    let passed = rows.iter().find(|r| r.outcome == "passed").unwrap();
    assert!(
        !passed.stale(&inventory),
        "the pass measured the clamp it made"
    );
    assert_eq!(passed.decode_tps, Some(50.0));
    assert_eq!(passed.kv_tokens, Some(100_000));
}

#[tokio::test]
async fn a_failure_is_recorded_and_the_deployment_unloaded() {
    let db = seeded("inference-verify-fail").await;
    let fake = Fake::new(&db);
    fake.failures.lock().unwrap().push((
        "CUDA driver version is insufficient for CUDA runtime version".into(),
        FailureCause::Profile,
    ));
    let plan = begin(&db, "chat", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap();
    let outcome = run(&db, &fake, &plan).await.unwrap();
    assert!(matches!(&outcome, Outcome::Failed(why) if why.contains("driver")));
    assert_eq!(
        fake.calls().last().unwrap(),
        &format!("unload verify-chat-box verify:{}", plan.id)
    );
    let row = &load_verifications(&db).await.unwrap()[0];
    assert_eq!(
        (row.outcome.as_str(), row.stage.as_str()),
        ("failed", "start")
    );
}

#[tokio::test]
async fn a_refused_pin_fails_with_placements_reason_and_changes_nothing() {
    let db = seeded("inference-verify-refused").await;
    let fake = Fake::new(&db);
    *fake.refuse_pin.lock().unwrap() =
        Some("verify-embed-box cannot run: box is in no detected pool".into());
    let plan = begin(&db, "embed", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap();
    let outcome = run(&db, &fake, &plan).await.unwrap();
    assert_eq!(
        outcome,
        Outcome::Failed("verify-embed-box cannot run: box is in no detected pool".into())
    );
    assert_eq!(
        fake.calls(),
        vec![format!("pin verify-embed-box verify:{}", plan.id)],
        "nothing was acquired, so nothing is unloaded"
    );
}

#[tokio::test]
async fn a_pool_pinned_by_someone_else_is_refused_and_boot_recovers_a_running_one() {
    let db = seeded("inference-verify-pinned").await;
    let old = DeploymentId::from("old");
    save_pin(
        &db,
        &old,
        &StoredPin {
            model: "chat/Model".into(),
            pin: Pin {
                holder: "agent-7".into(),
                at: 0,
            },
        },
    )
    .await
    .unwrap();
    let refusal = begin(&db, "chat", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap_err();
    assert!(
        refusal.contains("pinned by agent-7 (chat/Model)"),
        "{refusal}"
    );

    delete_pin(&db, &old).await.unwrap();
    let plan = begin(&db, "chat", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap();
    let fake = Fake::new(&db);
    assert_eq!(
        recover(fake.db, &fake).await.unwrap(),
        vec![plan.id.clone()]
    );
    let row = &load_verifications(&db).await.unwrap()[0];
    assert_eq!(row.reason.as_deref(), Some("orch restarted"));
    assert_eq!(
        fake.calls(),
        vec![format!("unload verify-chat-box verify:{}", plan.id)]
    );
}

#[tokio::test]
async fn a_profile_that_cannot_render_fails_before_anything_is_stopped() {
    let db = seeded("inference-verify-render").await;
    let mut inventory = load_inventory(&db).await.unwrap();
    let mut linked = inventory.profiles[&InferenceProfileId::from("chat")].clone();
    if let cairn_inference::Engine::Container(container) = &mut linked.engine {
        container.args.push("{self.link}".into());
    }
    inventory.insert_profile(linked);
    write_inventory(&db, &Authoring::Replace(inventory.to_yaml()))
        .await
        .unwrap();
    let refusal = begin(&db, "chat", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap_err();
    assert!(
        refusal.contains("failed at render, before anything was stopped"),
        "{refusal}"
    );
    assert!(refusal.contains("no link address"), "{refusal}");
    let row = &load_verifications(&db).await.unwrap()[0];
    assert_eq!(
        (row.outcome.as_str(), row.stage.as_str()),
        ("failed", "render")
    );
}

#[tokio::test]
async fn an_enrolled_executor_is_verified_where_it_connected_from() {
    let db = seeded("inference-verify-observed").await;
    let mut inventory = load_inventory(&db).await.unwrap();
    inventory.machines.clear();
    write_inventory(&db, &Authoring::Replace(inventory.to_yaml()))
        .await
        .unwrap();

    let refusal = begin(&db, "embed", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap_err();
    assert_eq!(
            refusal,
            "profile embed cannot be verified on pool box: box's address is unknown: no executor named box is attached and it has no machine record; enrol it as an executor or add a machine record"
        );
    assert!(load_verifications(&db).await.unwrap().is_empty());

    let observed = Network {
        connections: BTreeMap::from([("box".to_string(), "10.0.0.7".parse().unwrap())]),
        ..Network::default()
    };
    let plan = begin(&db, "embed", &solo(), &observed, "operator", 1)
        .await
        .unwrap();
    assert_eq!(
        plan.head.to_string(),
        "10.0.0.7 (observed from its connection)"
    );
}

#[tokio::test]
async fn one_verification_holds_a_pool_at_a_time() {
    let db = seeded("inference-verify-one").await;
    let first = begin(&db, "chat", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap();
    let refusal = begin(&db, "embed", &solo(), &Network::default(), "operator", 2)
        .await
        .unwrap_err();
    assert_eq!(
        refusal,
        format!(
            "pool box is already being verified (verification {}); wait for it to finish",
            first.id
        )
    );
}

#[tokio::test]
async fn a_verification_cancelled_mid_download_ends_and_frees_its_pool() {
    let db = seeded("inference-verify-cancel").await;
    let fake = Fake::new(&db);
    *fake.cancel_while_starting.lock().unwrap() = true;
    let plan = begin(&db, "embed", &solo(), &Network::default(), "operator", 1)
        .await
        .unwrap();
    assert_eq!(
        run(&db, &fake, &plan).await.unwrap(),
        Outcome::Cancelled("cancelled by operator".into())
    );
    let said = fake.cancel_said.lock().unwrap().clone().unwrap().unwrap();
    assert!(said.contains("so pool box is free"), "{said}");
    let holder = format!("verify:{}", plan.id);
    assert_eq!(
        fake.calls()[..2],
        [
            format!("pin verify-embed-box {holder}"),
            format!("unload verify-embed-box {holder}"),
        ],
        "the cancel itself unloads it"
    );
    let row = load_verification(&db, &plan.id).await.unwrap().unwrap();
    assert_eq!(
        (
            row.outcome.as_str(),
            row.stage.as_str(),
            row.reason.as_deref()
        ),
        ("cancelled", "start", Some("cancelled by operator"))
    );
    assert!(row.finished_at.is_some());
    assert_eq!((row.load_ms, row.embed_tps), (None, None));
    assert!(
        load_pins(&db).await.unwrap().is_empty(),
        "its lease is gone"
    );
    assert!(matches!(
        phase(&db, &plan.deployment).await.unwrap(),
        Some(Phase::Stopped { .. })
    ));

    let next = begin(
        &db,
        "chat",
        &solo(),
        &Network::default(),
        "operator",
        fake.now_ms(),
    )
    .await
    .unwrap();
    assert!(!next.replayed);
    assert_eq!(
        cancel(&db, &fake, &plan.id, "again").await.unwrap_err(),
        format!(
            "verification {} already ended cancelled; there is nothing to cancel",
            plan.id
        )
    );
}

#[tokio::test]
async fn a_cancel_ends_a_sequence_of_verifications() {
    let db = seeded("inference-verify-cancel-sequence").await;
    let fake = Fake::new(&db);
    *fake.cancel_while_starting.lock().unwrap() = true;
    let results = verify_in_order(
        &db,
        &fake,
        vec!["embed".into(), "chat".into()],
        &solo(),
        "operator",
        true,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(results.len(), 1, "{results:?}");
    assert!(matches!(results[0].1, Outcome::Cancelled(_)));
}

fn orchestrator(db: LocalDb) -> cairn_core::internal::orchestrator::Orchestrator {
    use std::sync::Arc;
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(cairn_core_base::db::DbState::new(
        Arc::new(db),
        Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.join("search.db")).unwrap(),
        ),
    ));
    cairn_core::internal::orchestrator::Orchestrator::builder(
        state,
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

#[tokio::test]
async fn cancelling_a_run_cancels_its_verification_and_frees_the_pool() {
    let orch = orchestrator(seeded("inference-verify-run-cancel").await);
    let db = orch.db.local.clone();
    own(&db, "embed").await;
    let run_id = wanted(&db).await;
    let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
        .await
        .unwrap();
    let fake = Fake::new(&db);
    fake.save_pin(plan.deployment.as_str(), &holder(&plan.id))
        .await;
    fake.set(
        plan.deployment.as_str(),
        Phase::Starting {
            since_ms: 2,
            requested_ms: 1,
            leftover: Default::default(),
        },
    )
    .await;
    let refusal = begin(&db, "chat", &solo(), &Network::default(), "operator", 3)
        .await
        .unwrap_err();
    assert!(refusal.contains("already being verified"), "{refusal}");

    cairn_inference_host::inference_run::cancel(&orch, run_id, "operator")
        .await
        .unwrap();
    let row = load_verification(&db, &plan.id).await.unwrap().unwrap();
    assert_eq!(
        (row.outcome.as_str(), row.reason.as_deref()),
        ("cancelled", Some("its generation g ended cancelled"))
    );
    assert!(
        load_pins(&db).await.unwrap().is_empty(),
        "its lease is gone"
    );
    assert!(
        begin(&db, "chat", &solo(), &Network::default(), "operator", 4)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn only_its_requesters_and_the_operator_may_cancel_a_verification() {
    let db = seeded("inference-verify-may-cancel").await;
    own(&db, "embed").await;
    wanted(&db).await;
    let plan = begin(
        &db,
        "embed",
        &solo(),
        &Network::default(),
        "cairn://p/x/9/1/profiler",
        1,
    )
    .await
    .unwrap();
    let row = load_verification(&db, &plan.id).await.unwrap().unwrap();
    for (actor, may) in [
        ("cairn://p/x/9/1/profiler", true),
        ("cairn://p/x/1/1/agent", true),
        ("operator", true),
        ("cairn://p/x/2/1/builder", false),
    ] {
        assert_eq!(may_cancel(&db, &row, actor).await.unwrap(), may, "{actor}");
    }
}

#[test]
fn candidates_take_imported_then_generated_more_precise_first() {
    let mut inventory = Inventory::from_yaml(PROFILE).unwrap();
    let mut generated = inventory.profiles[&InferenceProfileId::from("chat")].clone();
    generated.id = "chat-gen".into();
    generated.origin = ProfileOrigin::Generated {
        run: None,
        model_revision: "abc".into(),
        starting_template: Some("vllm-openai".into()),
        sources: vec![],
        answers: vec![],
    };
    inventory.insert_profile(generated);
    let mut imported = inventory.profiles[&InferenceProfileId::from("chat")].clone();
    imported.id = "chat-imp".into();
    imported.origin = ProfileOrigin::Imported {
        url: "u".into(),
        commit: "c".into(),
        compose: "c".into(),
        service: "s".into(),
    };
    inventory.insert_profile(imported);
    assert_eq!(
        candidates(&inventory, "chat/model", 1, Some(AcceleratorFamily::Nvidia)),
        vec![
            InferenceProfileId::from("chat-imp"),
            "chat".into(),
            "chat-gen".into()
        ]
    );
}

fn roomy(db: &LocalDb) -> Fake<'_> {
    let fake = Fake::new(db);
    *fake.kv_tokens.lock().unwrap() = 300_000;
    fake
}

async fn wanted(db: &LocalDb) -> i64 {
    db.query_one(
            "INSERT INTO inference_runs (model, pool_id, requested_by, generation_id, created_at, updated_at)
             VALUES ('Qwen/Qwen3-Embedding-4B', 'box', 'operator', 'g', 1, 1) RETURNING id",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
}

async fn deployments(db: &LocalDb) -> Vec<String> {
    load_inventory(db)
        .await
        .unwrap()
        .deployments
        .keys()
        .map(ToString::to_string)
        .collect()
}

#[tokio::test]
async fn a_runs_draft_trial_runs_under_its_ordinary_id_and_is_kept_for_its_card() {
    let db = seeded("inference-verify-run-trial").await;
    own(&db, "embed").await;
    let run_id = wanted(&db).await;
    let fake = roomy(&db);
    let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
        .await
        .unwrap();
    assert_eq!(
        plan.deployment.as_str(),
        "embed-box",
        "the claim chose the final ordinary id; nothing is renamed later"
    );
    assert_eq!(plan.run, Some(run_id));
    assert_eq!(
        plan.then_keep.as_deref(),
        Some("trial:g"),
        "kept for the card, not the run, until the profile is confirmed"
    );
    assert!(plan.created_deployment);
    assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
    let holder = format!("verify:{}", plan.id);
    assert_eq!(
        fake.calls(),
        vec![
            format!("pin embed-box {holder}"),
            "request embed-box Qwen/Qwen3-Embedding-4B box trial:g".to_string(),
            format!("unpin embed-box {holder}"),
        ],
        "kept loaded under the ordinary id the run adopts once its profile is confirmed"
    );
    let owned = inference_records::load_owned(&db).await.unwrap();
    assert_eq!(owned["embed"].promoted, None);
    let row = load_verification(&db, &plan.id).await.unwrap().unwrap();
    assert_eq!(
        (row.outcome.as_str(), row.reason.as_deref()),
        ("passed", None)
    );
    assert_eq!(row.generation_id.as_deref(), Some("g"));
    assert_eq!(row.run_id, Some(run_id));
    let bound: String = db
        .query_one(
            "SELECT verification_id FROM inference_runs WHERE id = ?1",
            params![run_id],
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(bound, plan.id);
    assert!(
        deployments(&db).await.contains(&"embed-box".to_string()),
        "the ordinary deployment stays for the load confirming its profile starts"
    );
}

#[tokio::test]
async fn a_trial_no_run_wants_is_kept_for_its_card_under_its_verify_id() {
    let db = seeded("inference-verify-run-none").await;
    own(&db, "embed").await;
    let fake = roomy(&db);
    let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
        .await
        .unwrap();
    assert_eq!(plan.deployment.as_str(), "verify-embed-box");
    assert_eq!(
        (plan.run, plan.then_keep.as_deref()),
        (None, Some("trial:g"))
    );
    assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
    assert_eq!(
        fake.calls().last().unwrap(),
        &format!("unpin verify-embed-box verify:{}", plan.id)
    );
    assert!(!fake.calls().iter().any(|call| call.starts_with("unload")));
}

#[tokio::test]
async fn a_trial_whose_draft_moved_on_before_its_pass_settled_is_unloaded() {
    let db = seeded("inference-verify-trial-moved").await;
    own(&db, "embed").await;
    let fake = roomy(&db);
    let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
        .await
        .unwrap();
    db.execute(
        "UPDATE inference_generations SET state = 'cancelled' WHERE id = 'g'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
    let calls = fake.calls();
    assert!(
        !calls.iter().any(|call| call.starts_with("request")),
        "{calls:?}"
    );
    assert_eq!(
        calls.last().unwrap(),
        &format!("unload verify-embed-box verify:{}", plan.id)
    );
}

#[tokio::test]
async fn a_runs_failed_verification_removes_only_the_deployment_its_claim_wrote() {
    let db = seeded("inference-verify-run-fail").await;
    own(&db, "embed").await;
    wanted(&db).await;
    let fake = roomy(&db);
    fake.failures
        .lock()
        .unwrap()
        .push(("out of memory".into(), FailureCause::Profile));
    let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
        .await
        .unwrap();
    assert!(matches!(
        run(&db, &fake, &plan).await.unwrap(),
        Outcome::Failed(_)
    ));
    assert!(fake.calls().last().unwrap().starts_with("unload embed-box"));
    assert!(!deployments(&db).await.contains(&"embed-box".to_string()));
}

#[tokio::test]
async fn a_run_reuses_an_identical_deployment_and_leaves_it_on_failure() {
    let db = seeded("inference-verify-run-reuse").await;
    let inventory = load_inventory(&db).await.unwrap();
    let profile = inventory.profiles[&InferenceProfileId::from("embed")].clone();
    let mut records = Inventory::default();
    records.insert_deployment(
        deployment_on(&inventory, &profile, "embed-box".into(), &solo()).unwrap(),
    );
    write_inventory(
        &db,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        },
    )
    .await
    .unwrap();
    own(&db, "embed").await;
    wanted(&db).await;
    let fake = roomy(&db);
    fake.failures
        .lock()
        .unwrap()
        .push(("out of memory".into(), FailureCause::Profile));
    let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
        .await
        .unwrap();
    assert!(!plan.created_deployment);
    run(&db, &fake, &plan).await.unwrap();
    assert!(deployments(&db).await.contains(&"embed-box".to_string()));
}

#[tokio::test]
async fn a_run_refuses_to_overwrite_a_different_deployment_under_its_ordinary_id() {
    let db = seeded("inference-verify-run-conflict").await;
    let inventory = load_inventory(&db).await.unwrap();
    let profile = inventory.profiles[&InferenceProfileId::from("embed")].clone();
    let mut other = deployment_on(&inventory, &profile, "embed-box".into(), &solo()).unwrap();
    other.api_path = "/v2".into();
    let mut records = Inventory::default();
    records.insert_deployment(other.clone());
    write_inventory(
        &db,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        },
    )
    .await
    .unwrap();
    own(&db, "embed").await;
    wanted(&db).await;
    let why = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
        .await
        .unwrap_err();
    assert!(why.contains("rather than overwritten"), "{why}");
    assert!(load_verifications(&db).await.unwrap().is_empty());
    assert_eq!(
        load_inventory(&db).await.unwrap().deployments[&DeploymentId::from("embed-box")],
        other
    );
}

#[tokio::test]
async fn boot_unloads_a_draft_trial_whose_pin_a_crash_left_and_any_other() {
    let db = seeded("inference-verify-run-recover").await;
    own(&db, "embed").await;
    let run_id = wanted(&db).await;
    let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
        .await
        .unwrap();
    run(&db, &roomy(&db), &plan).await.unwrap();
    save_pin(
        &db,
        &DeploymentId::from("embed-box"),
        &StoredPin {
            model: "Qwen/Qwen3-Embedding-4B".into(),
            pin: Pin {
                holder: format!("verify:{}", plan.id),
                at: 0,
            },
        },
    )
    .await
    .unwrap();
    save_pin(
        &db,
        &DeploymentId::from("old"),
        &StoredPin {
            model: "chat/Model".into(),
            pin: Pin {
                holder: "verify:someone-else".into(),
                at: 0,
            },
        },
    )
    .await
    .unwrap();
    let fake = roomy(&db);
    assert!(recover(&db, &fake).await.unwrap().is_empty());
    let holder = format!("verify:{}", plan.id);
    let calls = fake.calls();
    assert!(
        !calls.contains(&format!(
            "request embed-box Qwen/Qwen3-Embedding-4B box run:{run_id}"
        )),
        "{calls:?}"
    );
    assert!(
        calls.contains(&format!("unload embed-box {holder}")),
        "{calls:?}"
    );
    assert!(
        calls.contains(&"unload old verify:someone-else".to_string()),
        "{calls:?}"
    );
}
