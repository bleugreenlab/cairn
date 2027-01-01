use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use crate::execution_lifetime::Preemption;
use crate::model_room::RunningBatch;
use cairn_common::executor_protocol::{DeploymentOperation, EngineMemoryReading, StartTiming};
use cairn_common::wire_vocabulary::Measurement;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_inference::control::Phase;
use cairn_inference::{AcceleratorFamily, Deployment, DeploymentId, Inventory, Network};

use super::{
    digest, load_states, surface_of, GenerationRow, Heads, MachineReading, Owned, VerificationRow,
    RUNNING,
};
use cairn_inference::{
    Engine, InferenceProfile, MachineRecord, ModelRef, RecordSource, Requirements,
};

#[derive(Default)]
pub struct FakeHeads {
    pub sent: Mutex<Vec<(String, String, String, DeploymentOperation)>>,
    pub readings: Mutex<BTreeMap<String, MachineReading>>,
    pub refuse: Mutex<Option<String>>,
    pub running: Mutex<BTreeMap<String, Vec<RunningBatch>>>,
    pub preempted: Mutex<Vec<(String, Preemption)>>,
    pub network: Mutex<Network>,
}

impl Heads for FakeHeads {
    fn send(
        &self,
        executor: &str,
        command_id: &str,
        deployment: &str,
        operation: DeploymentOperation,
    ) -> Result<(), String> {
        if let Some(why) = self.refuse.lock().unwrap().clone() {
            return Err(why);
        }
        self.sent.lock().unwrap().push((
            executor.into(),
            command_id.into(),
            deployment.into(),
            operation,
        ));
        Ok(())
    }
    fn readings(&self) -> BTreeMap<String, MachineReading> {
        self.readings.lock().unwrap().clone()
    }
    fn running(&self, machines: &BTreeSet<String>) -> BTreeMap<String, Vec<RunningBatch>> {
        self.running
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| machines.contains(*name))
            .map(|(name, batches)| (name.clone(), batches.clone()))
            .collect()
    }
    fn preempt(&self, request_id: &str, _attempt_id: &str, preemption: Preemption) -> bool {
        for batches in self.running.lock().unwrap().values_mut() {
            for batch in batches.iter_mut().filter(|b| b.request_id == request_id) {
                batch.preempted = true;
            }
        }
        self.preempted
            .lock()
            .unwrap()
            .push((request_id.to_string(), preemption));
        true
    }
    fn network(&self) -> Network {
        self.network.lock().unwrap().clone()
    }
}

impl FakeHeads {
    pub fn attach(&self, name: &str, free_gib: u64, allocated_gib: u64) {
        self.readings.lock().unwrap().insert(
            name.into(),
            MachineReading {
                gpu_allocated_bytes: Some(allocated_gib << 30),
                engines: Measurement::default(),
                free_bytes: Some(free_gib << 30),
                owed_bytes: 0,
                free_is_host_memory: true,
                capacity_limited: false,
                total_bytes: Some(SPARK_TOTAL_GIB << 30),
                usable_bytes: None,
            },
        );
    }
    pub fn usable(&self, name: &str, gib: u64) {
        let mut readings = self.readings.lock().unwrap();
        readings.get_mut(name).expect("attached first").usable_bytes = Some(gib << 30);
    }
    pub fn owe(&self, name: &str, gib: u64) {
        let mut readings = self.readings.lock().unwrap();
        readings.get_mut(name).expect("attached first").owed_bytes = gib << 30;
    }
    pub fn detach(&self, name: &str) {
        self.readings.lock().unwrap().remove(name);
    }
    pub fn apple(&self, name: &str, engines: Vec<EngineMemoryReading>) {
        self.apple_at(name, 1, engines);
    }
    pub fn apple_at(
        &self,
        name: &str,
        measured_at_unix_ms: u64,
        engines: Vec<EngineMemoryReading>,
    ) {
        let mut readings = self.readings.lock().unwrap();
        let reading = readings.get_mut(name).expect("attached first");
        reading.gpu_allocated_bytes = None;
        reading.engines = Measurement::measured(measured_at_unix_ms, engines);
    }
    pub fn run(&self, name: &str, request_id: &str, restartable: bool, resident_gib: u64) {
        self.running
            .lock()
            .unwrap()
            .entry(name.into())
            .or_default()
            .push(RunningBatch {
                request_id: request_id.into(),
                attempt_id: format!("{request_id}-a"),
                restartable,
                resident_bytes: Some(resident_gib << 30),
                owed_bytes: 0,
                preempted: false,
            });
    }
    pub fn last_sent(&self) -> (String, String, String, DeploymentOperation) {
        self.sent
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("something was sent")
    }
    pub fn starts(&self) -> Vec<String> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, _, op)| matches!(op, DeploymentOperation::Start { .. }))
            .map(|(_, _, deployment, _)| deployment.clone())
            .collect()
    }
}

pub const SP1: &str = "bginf-sp1";

pub const SP2: &str = "bginf-sp2";

pub const DSV4F: &str = "dsv4f-tp2";

pub const QWEN: &str = "qwen36-fast";

pub const SPARK_TOTAL_GIB: u64 = 122;

pub fn profile(id: &str, machines: u32) -> InferenceProfile {
    InferenceProfile {
        decide_wire: None,
        decide_measured_by: None,
        decide_supports_segments: None,
        decide_supports_images: None,
        decide_supports_post_context_adapters: None,
        decide_segment_codecs: vec![],
        decide_segment_frames: vec![],
        segment_packers: vec![],
        id: id.into(),
        source: RecordSource::Cairn,
        model: ModelRef {
            name: id.into(),
            weights: Vec::new(),
            config_files: Vec::new(),
            draft: None,
        },
        served_name: id.into(),
        upstream_id: None,
        verbs: None,
        modalities: None,
        quantization: None,
        origin: Default::default(),
        engine: Engine::Command {
            start: format!("./start-{id}.sh"),
            stop: Some(format!("./stop-{id}.sh")),
            description: Some("vllm (vllm/vllm-openai:v0.32.0)".into()),
        },
        requirements: Requirements {
            machines,
            accelerator: None,
            interconnect: None,
            memory: None,
        },
        notes: None,
    }
}

pub fn deployment(id: &str, machines: &[&str]) -> Deployment {
    Deployment {
        id: id.into(),
        source: RecordSource::Cairn,
        profile: id.into(),
        machines: machines.iter().map(|m| (*m).into()).collect(),
        head: machines[0].into(),
        api_port: 8888,
        api_path: "/v1".into(),
        health_path: "/v1/models".into(),
        standby: false,
    }
}

pub async fn seeded_sparks_db(name: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    let mut inventory = Inventory::default();
    inventory.insert_model(cairn_inference::Model::named(DSV4F));
    inventory.insert_model(cairn_inference::Model::named(QWEN));
    inventory.insert_profile(profile(DSV4F, 2));
    inventory.insert_deployment(deployment(DSV4F, &[SP1, SP2]));
    inventory.insert_profile(profile(QWEN, 1));
    let mut qwen = deployment(QWEN, &[SP1]);
    qwen.api_port = 8001;
    inventory.insert_deployment(qwen);
    for (name, address) in [(SP1, "10.20.20.40"), (SP2, "10.20.20.41")] {
        inventory.insert_machine(MachineRecord {
            name: name.into(),
            source: RecordSource::Cairn,
            address: address.into(),
        });
    }
    inventory.validate().expect("the test inventory is valid");
    let rows: Vec<(&str, String, String)> = inventory
        .models
        .values()
        .map(|m| {
            (
                "inference_models",
                m.name.clone(),
                serde_json::to_string(m).unwrap(),
            )
        })
        .chain(inventory.profiles.values().map(|r| {
            (
                "inference_profiles",
                r.id.to_string(),
                serde_json::to_string(r).unwrap(),
            )
        }))
        .chain(inventory.deployments.values().map(|d| {
            (
                "inference_deployments",
                d.id.to_string(),
                serde_json::to_string(d).unwrap(),
            )
        }))
        .chain(inventory.machines.values().map(|m| {
            (
                "inference_machines",
                m.name.to_string(),
                serde_json::to_string(m).unwrap(),
            )
        }))
        .collect();
    for (table, id, body) in rows {
        db.execute(
            format!(
                "INSERT INTO {table} (id, source, body_json, created_at, updated_at)
                     VALUES (?1, 'cairn', ?2, 0, 0)"
            ),
            params![id, body],
        )
        .await
        .unwrap();
    }
    db
}

pub async fn phase(db: &LocalDb, id: &str) -> Phase {
    load_states(db).await.unwrap()[&DeploymentId::from(id)]
        .phase
        .clone()
}

pub fn apple(id: &str) -> InferenceProfile {
    InferenceProfile {
        decide_wire: None,
        decide_measured_by: None,
        decide_supports_segments: None,
        decide_supports_images: None,
        decide_supports_post_context_adapters: None,
        decide_segment_codecs: vec![],
        decide_segment_frames: vec![],
        segment_packers: vec![],
        requirements: Requirements {
            machines: 1,
            accelerator: Some(cairn_inference::Accelerator {
                family: AcceleratorFamily::Apple,
                runtime: cairn_inference::AcceleratorRuntime::Metal,
            }),
            interconnect: None,
            memory: Some(cairn_inference::MemoryPerMachine::Unified {
                system: cairn_inference::SystemRamBytes(34_000_000_000),
            }),
        },
        ..profile(id, 1)
    }
}

pub fn engine(
    deployment: &str,
    state: cairn_common::executor_protocol::EngineMemoryState,
    bytes: Option<u64>,
) -> EngineMemoryReading {
    EngineMemoryReading {
        name: cairn_inference::render::container_name(deployment, 0),
        root_pid: Some(28_993),
        root_start: Some("Tue Dec 1 10:44:27 2026".into()),
        members: 1,
        bytes,
        peak_bytes: None,
        source: cairn_common::executor_protocol::EngineMemorySource::DarwinPhysFootprintTree,
        state,
        live_usage: None,
    }
}

pub fn split_timing() -> StartTiming {
    StartTiming {
        total_ms: 524_000,
        download_ms: 511_000,
        prepare_ms: 8_000,
        engine_load_ms: Some(5_000),
        ..StartTiming::default()
    }
}

pub fn owned(profile: &InferenceProfile, revision: i64) -> Owned {
    Owned {
        profile: profile.id.to_string(),
        generation: "g".into(),
        revision,
        profile_digest: digest(profile),
        surface_digest: surface_of(profile),
        promoted: None,
        active: true,
    }
}

pub fn generation(owned: &Owned, claim: Option<&str>) -> GenerationRow {
    GenerationRow {
        id: "g".into(),
        project_id: "p".into(),
        issue_id: None,
        job_id: "job".into(),
        mode: "agent".into(),
        execution_id: Some("exec".into()),
        attempts: 1,
        draft_revision: owned.revision,
        draft_digest: Some(owned.profile_digest.clone()),
        verification_id: claim.map(str::to_string),
        cleanup_pending: false,
        node_uri: "cairn://p/x/1/1/agent".into(),
        model: "chat/Model".into(),
        pool: "box".into(),
        state: RUNNING.into(),
        draft_profile: Some(owned.profile.clone()),
        draft_written_at: Some(1),
        profile_artifact_id: claim.map(|_| "artifact".into()),
        profile_revision: claim.map(|_| owned.revision),
        profile_surface_digest: claim.map(|_| owned.surface_digest.clone()),
        profile_verification_id: claim.map(str::to_string),
        profile_confirmed_at: claim.map(|_| 3),
        hardware: BTreeMap::new(),
        outcome: None,
        started_at: 0,
        finished_at: None,
    }
}

pub fn verification(id: &str, deployment: &str, profile: &InferenceProfile) -> VerificationRow {
    VerificationRow {
        id: id.into(),
        profile: "d".into(),
        profile_digest: digest(profile),
        pool: "box".into(),
        deployment: deployment.into(),
        machines: vec!["box".into()],
        requested_by: "agent".into(),
        started_at: 0,
        finished_at: None,
        outcome: "passed".into(),
        stage: "done".into(),
        reason: None,
        load_ms: None,
        footprint: None,
        footprint_source: None,
        timing: None,
        context_tokens: None,
        endpoint_max_tokens: None,
        kv_tokens: None,
        ttft_ms: None,
        decode_tps: None,
        prefill_tps: None,
        embed_tps: None,
        decide_ms: None,
        engine_version: None,
        generation_id: None,
        run_id: None,
        created_deployment: false,
        cause: None,
    }
}
