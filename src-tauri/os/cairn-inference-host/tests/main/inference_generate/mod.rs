mod answers;
mod lifecycle;
mod profile;
mod promotion;
mod replacement;
mod scope;
mod settlement;
mod summary;
mod trial;

use cairn_common::executor_protocol::{GpuDevice, GpuMemory, GpuVendor, MachineMemory};
use cairn_common::wire_vocabulary::MeasurementReading;
use cairn_core::internal::orchestrator::inference::load_inventory;
use cairn_core::internal::orchestrator::inference_records::{
    get_generation, hardware_from, insert_generation, runnable_surface, surface_digest,
    GenerationRow, StatedHardware, GIB, RUNNING, VERIFIED,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::pools::Pool;
use cairn_fleet::pools::PoolMember;
use cairn_inference::fit::{Arch, HwMemory, MachineHw, PoolHw};
use cairn_inference::hf::RepoFiles;
use cairn_inference::{
    fit, AcceleratorFamily, Engine, InferenceProfile, InferenceProfileId, Inventory, MachineName,
    Model, Network, ProfileOrigin, RecordSource,
};
use cairn_inference_host::inference_generate::*;
use cairn_inference_host::inference_models::testing::FakeHub;
use cairn_inference_host::inference_models::{register, HUGGING_FACE};
use serde_json::Value;
use std::collections::BTreeMap;

fn bbs_hw() -> PoolHw {
    PoolHw {
        machines: vec![MachineHw {
            name: "bbs".into(),
            family: AcceleratorFamily::Nvidia,
            gpu: "NVIDIA GeForce RTX 4090".into(),
            memory: HwMemory::Discrete { vram: 24 * GIB },
            arch: Arch::X86_64,
            wired_limit: None,
        }],
        linked: false,
    }
}

const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

#[test]
fn a_native_surface_names_context_and_a_draft_only_when_the_profile_sets_them() {
    let mut profile: InferenceProfile = serde_json::from_value(serde_json::json!({
        "id": "inkling-2-mini-4bit-omlx-metal-x1",
        "model": {
            "name": "thinkingmachines/Inkling-2-Mini",
            "weights": [{"repo": "mlx-community/Inkling-2-Mini-4bit", "revision": "r", "path": "model.safetensors", "sha256": SHA}],
        },
        "servedName": "Inkling-2-Mini",
        "engine": {
            "kind": "native",
            "server": "omlx",
            "artifact": {
                "url": "https://github.com/jundot/omlx/releases/download/v0.8.4/omlx-0.8.4-cp312-cp312-macosx_15_0_universal2.whl",
                "version": "0.8.4",
                "sha256": SHA,
                "packaging": {"kind": "wheel", "python": "3.12", "resolvedBefore": "2026-11-23"},
            },
            "program": "omlx",
            "args": ["serve", "--port", "{port}"],
        },
        "requirements": {"machines": 1, "accelerator": {"family": "apple", "runtime": "metal"}},
    }))
    .unwrap();
    let Engine::Native(native) = &profile.engine else {
        unreachable!()
    };
    let before = serde_json::json!({
        "schema": 2,
        "engine": "native",
        "weights": profile.model.weights,
        "configFiles": profile.model.config_files,
        "server": native.server,
        "accelerator": profile.requirements.accelerator,
        "artifact": native.artifact,
        "program": native.program,
        "args": native.args,
        "env": native.env,
    });
    let unset = runnable_surface(&profile).unwrap();
    assert_eq!(unset, before);
    assert_eq!(surface_digest(&unset), surface_digest(&before));
    let Engine::Native(native) = &mut profile.engine else {
        unreachable!()
    };
    native.context = Some(131_072);
    let set = runnable_surface(&profile).unwrap();
    assert_eq!(set["context"], 131_072);
    assert_ne!(surface_digest(&set), surface_digest(&before));
    assert!(set.get("draft").is_none());
    profile.model.draft = Some(cairn_inference::DraftModel {
        weights: profile.model.weights.clone(),
        block_size: Some(8),
        ..Default::default()
    });
    let drafted = runnable_surface(&profile).unwrap();
    assert_eq!(drafted["draft"]["blockSize"], 8);
    assert_ne!(surface_digest(&drafted), surface_digest(&set));
}

async fn registered(db: &LocalDb) {
    let mut hub = FakeHub::fixtures();
    hub.bodies.insert(
        format!("{HUGGING_FACE}/api/models?filter=base_model:quantized:Qwen/Qwen3-Embedding-4B&limit=100"),
        "[]".into(),
    );
    register(db, &hub, "Qwen/Qwen3-Embedding-4B", None)
        .await
        .unwrap();
}

fn generation(id: &str, job: &str) -> GenerationRow {
    GenerationRow {
        id: id.into(),
        project_id: "p".into(),
        issue_id: None,
        job_id: job.into(),
        mode: "agent".into(),
        execution_id: Some(format!("exec-{id}")),
        attempts: 0,
        draft_revision: 0,
        draft_digest: None,
        verification_id: None,
        cleanup_pending: false,
        node_uri: "cairn://p/prj/9/1/wf".into(),
        model: "Qwen/Qwen3-Embedding-4B".into(),
        pool: "bbs".into(),
        state: RUNNING.into(),
        draft_profile: None,
        draft_written_at: None,
        profile_artifact_id: None,
        profile_revision: None,
        profile_surface_digest: None,
        profile_verification_id: None,
        profile_confirmed_at: None,
        hardware: BTreeMap::new(),
        outcome: None,
        started_at: 1,
        finished_at: None,
    }
}

fn profile_yaml(id: &str, engine: &str) -> String {
    format!(
        r#"
id: {id}
model:
  name: Qwen/Qwen3-Embedding-4B
  weights:
    - {{repo: Qwen/Qwen3-Embedding-4B-GGUF, revision: abc, path: Qwen3-Embedding-4B-Q8_0.gguf, sha256: {SHA}}}
servedName: Qwen/Qwen3-Embedding-4B
origin: {{kind: generated, run: cairn://p/forged/1/1/x, modelRevision: forged}}
engine: {engine}
requirements:
  machines: 1
  memory: {{kind: discrete, vram: 8000000000, host: 0}}
"#
    )
}

const CONTAINER: &str = "{kind: container, image: \"ghcr.io/ggml-org/llama.cpp@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\", server: llamaCpp, args: [-m, \"{weights}\"]}";

fn write(id: &str) -> Value {
    serde_json::json!({
        "profile": profile_yaml(id, CONTAINER),
        "sources": [{"url": "https://github.com/ggml-org/llama.cpp", "title": "llama.cpp"}],
        "answers": [{"question": "Quantization", "answer": "q8_0"}],
        "startingTemplate": "llamacpp-cuda",
    })
}

fn radeon_8060s() -> GpuDevice {
    use cairn_common::executor_protocol::{UnifiedAllocationSource, UnifiedPool};
    GpuDevice {
        index: 0,
        vendor: GpuVendor::Amd,
        model: "AMD Radeon 8060S Graphics".into(),
        uuid: None,
        cores: None,
        memory: MeasurementReading::Measured {
            value: GpuMemory::Unified {
                gpu_allocated_bytes: MeasurementReading::Measured { value: 4 * GIB },
                source: UnifiedAllocationSource::AmdgpuGtt,
                pool: MeasurementReading::Measured {
                    value: UnifiedPool::HostMemory,
                },
                apertures: None,
                wired_limit_bytes: None,
            },
        },
        utilization_millis: MeasurementReading::Measured { value: 0 },
    }
}

#[test]
fn a_machine_s_accelerator_is_its_reported_gpu_s_and_unknown_is_refused_by_name() {
    use cairn_common::wire_vocabulary::MeasurementGap;
    let fedora = MachineName::from("fedora");
    let memory = MeasurementReading::Measured {
        value: MachineMemory {
            total_bytes: 125 * GIB,
            available_bytes: 88 * GIB,
        },
    };

    let unread = MeasurementReading::Unavailable {
        reason: MeasurementGap::UnsupportedPlatform,
        detail: Some("NVML not loadable".into()),
    };
    let why = hardware_from(&fedora, "x86_64", &unread, &memory).unwrap_err();
    assert_eq!(
        why,
        "fedora's accelerator is unknown: it has not reported its GPUs (NVML not loadable); attach fedora's executor where it can read its GPU (NVML for NVIDIA, amdgpu for AMD) so it reports one, then try again"
    );
    let none = MeasurementReading::Measured { value: vec![] };
    let why = hardware_from(&fedora, "x86_64", &none, &memory).unwrap_err();
    assert!(
        why.starts_with("fedora's accelerator is unknown: it reports no GPU it can read;"),
        "{why}"
    );
    assert!(!why.contains("state"), "{why}");

    let unattached =
        pool_hardware(&Pool::of_one("fedora"), &BTreeMap::new(), &BTreeMap::new()).unwrap_err();
    assert_eq!(
        unattached,
        "fedora is not attached, so its hardware is unknown; attach its executor so it reports its GPU, then try again"
    );

    let read = MeasurementReading::Measured {
        value: vec![radeon_8060s()],
    };
    let halo = hardware_from(&fedora, "x86_64", &read, &memory).unwrap();
    assert_eq!(halo.family, AcceleratorFamily::Amd);
    assert_eq!(halo.memory, HwMemory::Unified { total: 125 * GIB });
    assert_eq!(
        fit::templates_for(
            cairn_inference::engine_pins::EnginePins::embedded().templates(),
            &PoolHw {
                machines: vec![halo],
                linked: false,
            }
        )
        .unwrap()
        .iter()
        .map(|t| t.id.as_str())
        .collect::<Vec<_>>(),
        vec!["llamacpp-vulkan", "llamacpp-rocm", "vllm-rocm"]
    );
}

#[test]
fn a_starting_profile_from_another_accelerator_s_template_is_refused_naming_the_right_ones() {
    let stated = StatedHardware {
        family: AcceleratorFamily::Amd,
        gpu: Some("AMD Radeon 8060S".into()),
        memory_gib: 125.0,
        unified: true,
        arch: "x86_64".into(),
    };
    let halo = PoolHw {
        machines: vec![stated.machine(&"fedora".into()).unwrap()],
        linked: false,
    };
    let model = Model::named("Qwen/Qwen3-Embedding-4B");
    let files = RepoFiles::default();
    let why = starting_profile("llamacpp-cuda", &model, &files, "x@q8_0", None, &halo).unwrap_err();
    assert_eq!(
        why,
        "template llamacpp-cuda runs on nvidia (cuda), and the pool's accelerator is amd; the templates that serve this pool are llamacpp-vulkan, llamacpp-rocm, vllm-rocm"
    );
    let why = starting_profile("llamacpp-rocm", &model, &files, "x@q8_0", None, &halo).unwrap_err();
    assert!(
        why.starts_with("the model has no weight source x@q8_0"),
        "a serving template passes on to the source: {why}"
    );
    let why =
        starting_profile("llamacpp-rocm", &model, &files, "x@q8_0", None, &bbs_hw()).unwrap_err();
    assert_eq!(
        why,
        "template llamacpp-rocm runs on amd (rocm), and the pool's accelerator is nvidia; the templates that serve this pool are vllm-openai, llamacpp-cuda"
    );
}

#[test]
fn a_pool_is_named_by_its_machines_in_any_order() {
    assert_eq!(pool_key("bginf-sp2+bginf-sp1"), "bginf-sp1+bginf-sp2");
    assert_eq!(pool_key(" bbs "), "bbs");
}

#[test]
fn a_generation_is_refused_up_front_for_an_unregistered_model_unread_hardware_or_no_address() {
    let mut inventory = Inventory::default();
    let pool = Pool::of_one("bbs");
    let unreached = Network::default();
    let preflight = |inventory: &Inventory, network: &Network, hw| {
        preflight(inventory, network, "Qwen/Qwen3-Embedding-4B", &pool, hw)
    };
    let refusal = preflight(&inventory, &unreached, Ok(bbs_hw())).unwrap_err();
    assert!(refusal.contains("is not registered"), "{refusal}");

    inventory.models.insert(
        "Qwen/Qwen3-Embedding-4B".into(),
        Model {
            name: "Qwen/Qwen3-Embedding-4B".into(),
            source: Default::default(),
            revision: None,
            facts: Default::default(),
            read_at: None,
        },
    );
    let refusal = preflight(&inventory, &unreached, Err("bbs is not attached".into())).unwrap_err();
    assert_eq!(refusal, "bbs is not attached");

    let refusal = preflight(&inventory, &unreached, Ok(bbs_hw())).unwrap_err();
    assert_eq!(
        refusal,
        "no profile generated for pool bbs could be verified: bbs's address is unknown: no executor named bbs is attached and it has no machine record; enrol it as an executor or add a machine record"
    );

    let attached = Network {
        connections: BTreeMap::from([("bbs".to_string(), "10.10.10.10".parse().unwrap())]),
        ..Network::default()
    };
    assert!(preflight(&inventory, &attached, Ok(bbs_hw())).is_ok());
    inventory.insert_machine(cairn_inference::MachineRecord {
        name: "bbs".into(),
        source: RecordSource::Cairn,
        address: "10.10.10.10".into(),
    });
    assert!(preflight(&inventory, &unreached, Ok(bbs_hw())).is_ok());
}

#[test]
fn the_agent_reads_the_hardware_fit_uses() {
    let mut pool = Pool::of_one("bbs");
    pool.members = vec![PoolMember {
        machine: "bbs".into(),
        link_address: None,
    }];
    let attached = Network {
        connections: BTreeMap::from([("bbs".to_string(), "10.10.10.10".parse().unwrap())]),
        ..Network::default()
    };
    let facts = pool_facts(
        &pool,
        &bbs_hw(),
        &Inventory::default(),
        &attached,
        &BTreeMap::new(),
    );
    assert_eq!(
        facts.machines[0].address.as_deref(),
        Some("10.10.10.10 (observed from its connection)")
    );
    assert_eq!(facts.machines[0].memory, "discrete");
    assert_eq!(
        facts.machines[0].usable_bytes,
        bbs_hw().machines[0].usable_bytes().ok()
    );
    assert!(!facts.machines[0].blackwell);
}

const REPLACEMENT_HOME: &str = "cairn://p/prj/10/1/generator";

async fn replacement_fixture(
    db: &LocalDb,
) -> cairn_inference_host::inference_generate::replacement::Target {
    registered(db).await;
    insert_generation(db, &generation("old", "old-job"))
        .await
        .unwrap();
    write_generated(db, "cairn://p/prj/9/1/wf", "old-job", &write("a"))
        .await
        .unwrap();
    db.execute(
        "UPDATE inference_generations SET state = 'verified', finished_at = 2 WHERE id = 'old'",
        (),
    )
    .await
    .unwrap();
    let mut edited =
        load_inventory(db).await.unwrap().profiles[&InferenceProfileId::from("a")].clone();
    let Engine::Container(container) = &mut edited.engine else {
        panic!("container")
    };
    container.args.extend(["--ctx-size".into(), "4096".into()]);
    cairn_core::internal::orchestrator::inference::save_profile(
        db,
        Some("a"),
        &serde_yaml::to_string(&edited).unwrap(),
    )
    .await
    .unwrap();
    let target = cairn_inference_host::inference_generate::replacement::capture(
        db,
        "Qwen/Qwen3-Embedding-4B",
        "a",
    )
    .await
    .unwrap();
    let mut next = generation("new", "new-job");
    next.node_uri = REPLACEMENT_HOME.into();
    insert_generation(db, &next).await.unwrap();
    let captured = target.clone();
    db.write(move |conn| {
        let captured = captured.clone();
        Box::pin(async move {
            cairn_inference_host::inference_generate::replacement::record_in(conn, "new", &captured)
                .await
        })
    })
    .await
    .unwrap();
    target
}

async fn saved_body(db: &LocalDb) -> String {
    db.query_opt(
        "SELECT body_json FROM inference_profiles WHERE id = 'a'",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test]
async fn a_replacement_claims_only_its_exact_target_at_the_first_accepted_write() {
    let db = cairn_core_base::storage::migrated_test_db("generation-replacement-door").await;
    let target = replacement_fixture(&db).await;
    assert_eq!(saved_body(&db).await, target.body);
    let refusal = write_generated(&db, REPLACEMENT_HOME, "new-job", &write("another"))
        .await
        .unwrap_err();
    assert!(refusal.contains("exact id"), "{refusal}");
    assert_eq!(saved_body(&db).await, target.body);
    assert!(get_generation(&db, "new")
        .await
        .unwrap()
        .unwrap()
        .draft_profile
        .is_none());

    let (_, data) = write_generated(&db, REPLACEMENT_HOME, "new-job", &write("a"))
        .await
        .unwrap();
    let row = get_generation(&db, "new").await.unwrap().unwrap();
    assert_eq!((row.attempts, row.draft_revision), (2, 1));
    assert_eq!(row.draft_profile.as_deref(), Some("a"));
    assert!(row.profile_artifact_id.is_none());
    assert!(row.verification_id.is_none());
    assert_eq!(data["profile"], "a");
    let receipt = db
        .query_opt(
            "SELECT generation_id, revision, inventory_revision, promoted_verification_id
             FROM inference_generated_profiles WHERE profile_id = 'a'",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?, row.opt_text(3)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        receipt,
        ("new".into(), 1, target.inventory_revision + 1, None)
    );
    let inventory = load_inventory(&db).await.unwrap();
    assert!(
        cairn_core::internal::orchestrator::inference_records::Gate::load(&db)
            .await
            .unwrap()
            .unpromoted_profiles(&inventory)
            .contains("a")
    );
    assert!(
        matches!(&inventory.profiles[&InferenceProfileId::from("a")].origin,
        ProfileOrigin::Generated { run: Some(run), .. } if run == REPLACEMENT_HOME)
    );
    assert!(
        write_generated(&db, "cairn://p/prj/9/1/wf", "old-job", &write("a"))
            .await
            .is_err()
    );
    let old = get_generation(&db, "old").await.unwrap().unwrap();
    assert_eq!((old.state.as_str(), old.attempts), (VERIFIED, 1));
    assert!(owned_draft_surface(&db, &old).await.unwrap().is_none());
    assert!(owned_draft_surface(&db, &row).await.unwrap().is_some());

    finalize_generation(&db, "new", FAILED, None).await.unwrap();
    assert!(!load_inventory(&db)
        .await
        .unwrap()
        .profiles
        .contains_key(&InferenceProfileId::from("a")));
    assert_eq!(
        cairn_inference_host::inference_generate::replacement::load(&db, "new")
            .await
            .unwrap()
            .unwrap()
            .body,
        target.body
    );
}

#[tokio::test]
async fn a_replacement_refuses_edit_and_undo_even_if_bytes_and_clock_match_its_capture() {
    let db = cairn_core_base::storage::migrated_test_db("generation-replacement-stale").await;
    let target = replacement_fixture(&db).await;
    let original =
        load_inventory(&db).await.unwrap().profiles[&InferenceProfileId::from("a")].clone();
    let mut edited = original.clone();
    let Engine::Container(container) = &mut edited.engine else {
        panic!("container")
    };
    container.args.push("--verbose".into());
    for profile in [&edited, &original] {
        cairn_core::internal::orchestrator::inference::save_profile(
            &db,
            Some("a"),
            &serde_yaml::to_string(profile).unwrap(),
        )
        .await
        .unwrap();
    }
    db.execute(
        "UPDATE inference_profiles SET updated_at = ?1 WHERE id = 'a'",
        (target.updated_at,),
    )
    .await
    .unwrap();
    assert_eq!(saved_body(&db).await, target.body);
    let refusal = write_generated(&db, REPLACEMENT_HOME, "new-job", &write("a"))
        .await
        .unwrap_err();
    assert!(refusal.contains("written again"), "{refusal}");
    let row = get_generation(&db, "new").await.unwrap().unwrap();
    assert_eq!((row.attempts, row.draft_revision), (1, 0));
    assert!(row.draft_profile.is_none());
    finalize_generation(&db, "new", CANCELLED, None)
        .await
        .unwrap();
    assert_eq!(saved_body(&db).await, target.body);
    let inventory = load_inventory(&db).await.unwrap();
    assert!(
        cairn_core::internal::orchestrator::inference_records::Gate::load(&db)
            .await
            .unwrap()
            .unpromoted_profiles(&inventory)
            .contains("a")
    );
}

#[tokio::test]
async fn a_refused_inventory_write_rolls_back_replacement_ownership_and_can_retry_its_capture() {
    let db = cairn_core_base::storage::migrated_test_db("generation-replacement-rollback").await;
    let target = replacement_fixture(&db).await;
    db.execute(
        "CREATE TRIGGER refuse_replacement BEFORE UPDATE ON inference_profiles
             WHEN NEW.id = 'a' BEGIN SELECT RAISE(ABORT, 'replacement inventory refused'); END",
        (),
    )
    .await
    .unwrap();
    let refusal = write_generated(&db, REPLACEMENT_HOME, "new-job", &write("a"))
        .await
        .unwrap_err();
    assert!(
        refusal.contains("replacement inventory refused"),
        "{refusal}"
    );
    assert_eq!(saved_body(&db).await, target.body);
    let owner = db.query_opt(
        "SELECT generation_id, inventory_revision FROM inference_generated_profiles WHERE profile_id = 'a'",
        (), |row| Ok((row.text(0)?, row.i64(1)?)),
    ).await.unwrap().unwrap();
    assert_eq!(owner, ("old".into(), target.inventory_revision));
    let row = get_generation(&db, "new").await.unwrap().unwrap();
    assert_eq!((row.attempts, row.draft_revision), (1, 0));
    assert!(row.draft_profile.is_none());
    db.execute("DROP TRIGGER refuse_replacement", ())
        .await
        .unwrap();
    write_generated(&db, REPLACEMENT_HOME, "new-job", &write("a"))
        .await
        .unwrap();
    let row = get_generation(&db, "new").await.unwrap().unwrap();
    assert_eq!((row.attempts, row.draft_revision), (2, 1));
}

#[tokio::test]
async fn a_failed_draft_id_refuses_import_but_a_fresh_import_is_startable() {
    use cairn_inference_host::inference_import::{persist, Candidate};
    let db = cairn_core_base::storage::migrated_test_db("generation-reserved-import").await;
    registered(&db).await;
    insert_generation(&db, &generation("old", "old-job"))
        .await
        .unwrap();
    write_generated(&db, "cairn://p/prj/9/1/wf", "old-job", &write("a"))
        .await
        .unwrap();
    finalize_generation(&db, "old", FAILED, None).await.unwrap();
    assert!(load_inventory(&db).await.unwrap().profiles.is_empty());
    let mut profile: InferenceProfile =
        serde_yaml::from_str(&profile_yaml("a", CONTAINER)).unwrap();
    profile.origin = ProfileOrigin::Imported {
        url: "https://github.com/example/server".into(),
        commit: "abc".into(),
        compose: "compose.yaml".into(),
        service: "server".into(),
    };
    let candidate = |profile| Candidate {
        spec: cairn_inference::import::ImportSpec::default(),
        profile,
        notes: vec![],
        references: vec![],
    };
    let refused = persist(&db, candidate(profile.clone()))
        .await
        .unwrap_err()
        .to_string();
    assert!(refused.contains("reserved by generation old"), "{refused}");
    assert!(refused.contains("a-new"), "{refused}");
    assert!(load_inventory(&db).await.unwrap().profiles.is_empty());
    profile.id = "a-new".into();
    persist(&db, candidate(profile)).await.unwrap();
    let inventory = load_inventory(&db).await.unwrap();
    let deployment = serde_yaml::from_str(
        "{id: fresh, profile: a-new, machines: [bbs], head: bbs, apiPort: 8090, apiPath: /v1, healthPath: /v1/models}"
    ).unwrap();
    let gate = cairn_core::internal::orchestrator::inference_records::Gate::load(&db)
        .await
        .unwrap();
    assert!(gate.start_refusal(&inventory, &deployment).is_none());
}

#[tokio::test]
async fn a_deleted_generated_id_is_refused_inside_the_inventory_save_transaction() {
    use cairn_core::internal::orchestrator::inference::{delete_profile, diff_rows, save_rows};
    let db = cairn_core_base::storage::migrated_test_db("generation-reserved-save").await;
    registered(&db).await;
    insert_generation(&db, &generation("old", "old-job"))
        .await
        .unwrap();
    write_generated(&db, "cairn://p/prj/9/1/wf", "old-job", &write("a"))
        .await
        .unwrap();
    delete_profile(&db, "a").await.unwrap();
    let before = load_inventory(&db).await.unwrap();
    let mut next = before.clone();
    let mut profile: InferenceProfile =
        serde_yaml::from_str(&profile_yaml("a", CONTAINER)).unwrap();
    profile.origin = ProfileOrigin::Authored;
    next.insert_profile(profile);
    let refused = save_rows(&db, diff_rows(&before, &next), 2)
        .await
        .unwrap_err();
    assert!(refused.contains("reserved by generation old"), "{refused}");
    assert_eq!(load_inventory(&db).await.unwrap(), before);
}

#[tokio::test]
async fn a_removed_profile_id_is_reusable_only_after_its_generation_ends() {
    let db = cairn_core_base::storage::migrated_test_db("generation-reuse-cleaned-id").await;
    registered(&db).await;
    let home = "cairn://p/prj/9/1/wf";
    insert_generation(&db, &generation("old", "old-job"))
        .await
        .unwrap();
    write_generated(&db, home, "old-job", &write("a"))
        .await
        .unwrap();
    cairn_core::internal::orchestrator::inference::delete_profile(&db, "a")
        .await
        .unwrap();
    insert_generation(&db, &generation("new", "new-job"))
        .await
        .unwrap();
    let refusal = write_generated(&db, home, "new-job", &write("a"))
        .await
        .unwrap_err();
    assert!(
        refusal.contains("belongs to another generation"),
        "{refusal}"
    );
    finalize_generation(&db, "old", CANCELLED, None)
        .await
        .unwrap();
    write_generated(&db, home, "new-job", &write("a"))
        .await
        .unwrap();
    let receipt = db.query_opt(
        "SELECT generation_id, active, promoted_verification_id FROM inference_generated_profiles WHERE profile_id = 'a'",
        (), |row| Ok((row.text(0)?, row.i64(1)?, row.opt_text(2)?)),
    ).await.unwrap().unwrap();
    assert_eq!(receipt, ("new".into(), 1, None));
    let old = get_generation(&db, "old").await.unwrap().unwrap();
    assert_eq!((old.state.as_str(), old.attempts), (CANCELLED, 1));
    let new = get_generation(&db, "new").await.unwrap().unwrap();
    assert_eq!((new.attempts, new.draft_revision), (2, 1));
}

#[tokio::test]
async fn editing_and_undoing_a_draft_does_not_restore_its_profile() {
    let db = cairn_core_base::storage::migrated_test_db("generation-edit-undo-consent").await;
    registered(&db).await;
    insert_generation(&db, &generation("g", "job"))
        .await
        .unwrap();
    let (_, data) = write_generated(&db, "cairn://p/prj/9/1/wf", "job", &write("a"))
        .await
        .unwrap();
    db.execute(
        "UPDATE inference_generations SET profile_surface_digest = ?1, profile_revision = 1,
             profile_artifact_id = 'old-artifact', profile_verification_id = 'old-verification'
             WHERE id = 'g'",
        (data["surfaceDigest"].as_str().unwrap(),),
    )
    .await
    .unwrap();
    let original =
        load_inventory(&db).await.unwrap().profiles[&InferenceProfileId::from("a")].clone();
    let mut edited = original.clone();
    let Engine::Container(container) = &mut edited.engine else {
        panic!("container")
    };
    container.args.extend(["--ctx-size".into(), "4096".into()]);
    for profile in [&edited, &original] {
        cairn_core::internal::orchestrator::inference::save_profile(
            &db,
            Some("a"),
            &serde_yaml::to_string(profile).unwrap(),
        )
        .await
        .unwrap();
    }
    let row = get_generation(&db, "g").await.unwrap().unwrap();
    assert!(row.profile_artifact_id.is_none());
    assert!(row.profile_surface_digest.is_none());
    assert!(row.profile_verification_id.is_none());
    assert_eq!((row.attempts, row.draft_revision), (1, 1));
    let revision = db
        .query_opt(
            "SELECT inventory_revision FROM inference_generated_profiles WHERE profile_id = 'a'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        revision, 3,
        "writing, editing and undoing each advance the inventory revision"
    );
}

#[tokio::test]
async fn legacy_workflows_cannot_submit_candidates_or_count_submissions() {
    let db = cairn_core_base::storage::migrated_test_db("generation-legacy-write-refused").await;
    let mut legacy = generation("legacy", "old-workflow");
    legacy.mode = "workflow".into();
    legacy.execution_id = None;
    insert_generation(&db, &legacy).await.unwrap();
    let refusal = write_generated(&db, &legacy.node_uri, &legacy.job_id, &write("a"))
        .await
        .unwrap_err();
    assert!(refusal.contains("bound node"), "{refusal}");
    assert_eq!(
        get_generation(&db, "legacy")
            .await
            .unwrap()
            .unwrap()
            .attempts,
        0
    );
    assert!(load_inventory(&db).await.unwrap().profiles.is_empty());
}

#[tokio::test]
async fn refused_submissions_are_counted_and_never_end_the_generation() {
    let db = cairn_core_base::storage::migrated_test_db("generation-refused-counted").await;
    insert_generation(&db, &generation("g", "job"))
        .await
        .unwrap();
    for attempt in 1..=5 {
        assert!(write_generated(
            &db,
            "cairn://p/prj/9/1/wf",
            "job",
            &serde_json::json!({"profile": {}})
        )
        .await
        .is_err());
        let row = get_generation(&db, "g").await.unwrap().unwrap();
        assert_eq!(row.attempts, attempt);
        assert_eq!(row.draft_revision, 0);
        assert_eq!(row.state, RUNNING, "no number of submissions ends it");
        assert!(load_inventory(&db).await.unwrap().profiles.is_empty());
    }
}

#[tokio::test]
async fn concurrent_submissions_are_each_counted_once() {
    let db = cairn_core_base::storage::migrated_test_db("generation-concurrent-count").await;
    insert_generation(&db, &generation("g", "job"))
        .await
        .unwrap();
    let invalid = serde_json::json!({"profile": {}});
    let results = futures_util::future::join_all(
        (0..8).map(|_| write_generated(&db, "cairn://p/prj/9/1/wf", "job", &invalid)),
    )
    .await;
    assert!(results.iter().all(Result::is_err));
    let row = get_generation(&db, "g").await.unwrap().unwrap();
    assert_eq!(row.attempts, 8);
    assert_eq!(row.state, RUNNING);
}

#[tokio::test]
async fn a_fourth_and_fifth_accepted_candidate_are_each_a_new_revision() {
    let db = cairn_core_base::storage::migrated_test_db("generation-fifth-candidate").await;
    registered(&db).await;
    let mut row = generation("g", "job");
    row.mode = "agent".into();
    row.execution_id = Some("execution".into());
    let home = row.node_uri.clone();
    insert_generation(&db, &row).await.unwrap();
    let refusal = write_generated(&db, "wrong-node", "job", &write("a"))
        .await
        .unwrap_err();
    assert!(refusal.contains("bound node"), "{refusal}");
    assert_eq!(get_generation(&db, "g").await.unwrap().unwrap().attempts, 0);
    for attempt in 1..=5 {
        let (_, data) = write_generated(&db, &home, "job", &write("a"))
            .await
            .unwrap();
        let row = get_generation(&db, "g").await.unwrap().unwrap();
        assert_eq!((row.attempts, row.draft_revision), (attempt, attempt));
        assert_eq!(row.state, RUNNING);
        assert_eq!(data["revision"], attempt);
        assert!(row.profile_artifact_id.is_none());
        let inventory = load_inventory(&db).await.unwrap();
        let profile = &inventory.profiles[&InferenceProfileId::from("a")];
        assert_eq!(
            row.draft_digest.as_deref(),
            Some(cairn_core::internal::orchestrator::inference_records::digest(profile).as_str())
        );
        let receipt = db
            .query_opt(
                "SELECT revision, profile_digest, active, promoted_verification_id
                 FROM inference_generated_profiles WHERE profile_id = 'a'",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?, row.i64(2)?, row.opt_text(3)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt, (attempt, row.draft_digest.unwrap(), 1, None));
    }
}

#[tokio::test]
async fn a_generated_write_is_stamped_from_its_caller_and_only_its_agent_writes_one() {
    let db = cairn_core_base::storage::migrated_test_db("inference-generate-write").await;
    registered(&db).await;
    let refusal = write_generated(&db, "cairn://p/prj/9/1/wf", "j-none", &write("a"))
        .await
        .unwrap_err();
    assert!(
        refusal.starts_with("only the agent of an open profile generation"),
        "{refusal}"
    );

    insert_generation(&db, &generation("g1", "j-wf"))
        .await
        .unwrap();
    let mut draft = write("a");
    draft["profile"] = Value::String(format!(
        "{}\ndecideWire: systemone\ndecideMeasuredBy: logprobs\n",
        draft["profile"].as_str().unwrap()
    ));
    let (said, data) = write_generated(&db, "cairn://p/prj/9/1/wf", "j-wf", &draft)
        .await
        .unwrap();
    assert!(said.contains("added profile a"), "{said}");
    assert_eq!(
        (data["profile"].as_str(), data["generation"].as_str()),
        (Some("a"), Some("g1"))
    );
    assert_eq!(data["surfaceDigest"].as_str().map(str::len), Some(64));
    let inventory = load_inventory(&db).await.unwrap();
    let written = &inventory.profiles[&InferenceProfileId::from("a")];
    assert_eq!(
        written.decide_wire,
        Some(cairn_inference::profile::DecideWire::SystemOne)
    );
    assert_eq!(
        written.decision_measurement(),
        cairn_core::models::decision::MeasuredBy::Logprobs
    );
    let ProfileOrigin::Generated {
        run,
        model_revision,
        starting_template,
        sources,
        answers,
    } = &written.origin
    else {
        panic!("{:?}", written.origin)
    };
    assert_eq!(
        run.as_deref(),
        Some("cairn://p/prj/9/1/wf"),
        "stamped, not forged"
    );
    assert_ne!(model_revision, "forged");
    assert_eq!(starting_template.as_deref(), Some("llamacpp-cuda"));
    assert_eq!(sources[0].url, "https://github.com/ggml-org/llama.cpp");
    assert_eq!(answers[0].answer, "q8_0");
    assert_eq!(
        get_generation(&db, "g1")
            .await
            .unwrap()
            .unwrap()
            .draft_profile
            .as_deref(),
        Some("a")
    );

    write_generated(&db, "cairn://p/prj/9/1/wf", "j-wf", &write("b"))
        .await
        .unwrap();
    let inventory = load_inventory(&db).await.unwrap();
    assert!(!inventory
        .profiles
        .contains_key(&InferenceProfileId::from("a")));
    assert!(inventory
        .profiles
        .contains_key(&InferenceProfileId::from("b")));
}

#[tokio::test]
async fn a_generated_write_is_refused_with_its_problems_and_never_takes_another_profile() {
    let db = cairn_core_base::storage::migrated_test_db("inference-generate-refused").await;
    registered(&db).await;
    insert_generation(&db, &generation("g1", "j-wf"))
        .await
        .unwrap();

    let shell = serde_json::json!({
        "profile": profile_yaml("c", "{kind: command, start: ./run.sh}"),
    });
    let refusal = write_generated(&db, "cairn://p/prj/9/1/wf", "j-wf", &shell)
        .await
        .unwrap_err();
    assert!(
        refusal.contains("a command engine is the operator's"),
        "{refusal}"
    );

    let tagged = serde_json::json!({
        "profile": profile_yaml("c", "{kind: container, image: \"ghcr.io/x:latest\", server: llamaCpp}"),
    });
    let refusal = write_generated(&db, "cairn://p/prj/9/1/wf", "j-wf", &tagged)
        .await
        .unwrap_err();
    assert!(refusal.contains("is not pinned by digest"), "{refusal}");

    let mut other = generation("g0", "j-other");
    other.state = "verified".into();
    insert_generation(&db, &other).await.unwrap();
    write_generated(&db, "cairn://p/prj/9/1/wf", "j-wf", &write("taken"))
        .await
        .unwrap();
    insert_generation(&db, &generation("g2", "j-wf2"))
        .await
        .unwrap();
    let refusal = write_generated(&db, "cairn://p/prj/9/1/wf", "j-wf2", &write("taken"))
        .await
        .unwrap_err();
    assert!(
        refusal.contains("exists already and is not this generation's draft"),
        "{refusal}"
    );
}

#[tokio::test]
async fn a_generated_draft_reaches_no_host_device_and_checks_out_no_source() {
    let db = cairn_core_base::storage::migrated_test_db("inference-generate-host").await;
    registered(&db).await;
    insert_generation(&db, &generation("g1", "j-wf"))
        .await
        .unwrap();
    let devices = serde_json::json!({"profile": profile_yaml("d", "{kind: container, image: \"ghcr.io/x@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\", server: llamaCpp, host: {devices: [/dev/nvme0n1]}}")});
    let refusal = write_generated(&db, "cairn://p/prj/9/1/wf", "j-wf", &devices)
        .await
        .unwrap_err();
    assert!(
        refusal.contains("no host devices beyond the GPUs (/dev/nvme0n1)"),
        "{refusal}"
    );
    let files = serde_json::json!({"profile": profile_yaml("f", "{kind: container, image: \"ghcr.io/x@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\", server: llamaCpp, files: {url: \"https://github.com/o/r\", commit: 0123456789abcdef0123456789abcdef01234567}}")});
    let refusal = write_generated(&db, "cairn://p/prj/9/1/wf", "j-wf", &files)
        .await
        .unwrap_err();
    assert!(
        refusal.contains("checks out no source repository"),
        "{refusal}"
    );
    let writable = serde_json::json!({"profile": profile_yaml("w", "{kind: container, image: \"ghcr.io/x@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\", server: llamaCpp, mounts: [{from: {kind: hfCache}, to: /models, readOnly: false}]}")});
    let refusal = write_generated(&db, "cairn://p/prj/9/1/wf", "j-wf", &writable)
        .await
        .unwrap_err();
    assert!(
        refusal.contains("drop readOnly: false from the mount at /models"),
        "{refusal}"
    );
    let unconfigured = serde_json::json!({"profile": profile_yaml("v", "{kind: container, image: \"ghcr.io/x@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\", server: vllm, mounts: [{from: {kind: hfCache}, to: /root/.cache/huggingface}]}")});
    insert_generation(&db, &generation("g-config", "j-config"))
        .await
        .unwrap();
    let refusal = write_generated(&db, "cairn://p/prj/9/1/wf", "j-config", &unconfigured)
        .await
        .unwrap_err();
    assert!(refusal.contains("model.configFiles"), "{refusal}");
}
