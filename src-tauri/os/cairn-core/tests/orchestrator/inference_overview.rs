use cairn_common::executor_protocol::{StartProgress, StartStep};
use cairn_common::wire_vocabulary::Measurement;
use cairn_core::internal::fleet::models::requests::{Request, RequestState};
use cairn_core::internal::fleet::models::rules::{Pin, Why};
use cairn_core::internal::fleet::models::settings::{EffectiveSettings, MeasuredLoad};
use cairn_core::internal::fleet::models::{DeploymentPlacement, RequestView, ResidentView};
use cairn_core::internal::fleet::models::{ModelsView, PoolView};
use cairn_core::internal::orchestrator::inference::Refusal;
use cairn_core::internal::orchestrator::inference_control;
use cairn_core::internal::orchestrator::inference_control::LoadRow;
use cairn_core::internal::orchestrator::inference_overview::*;
use cairn_core::internal::orchestrator::inference_verify::VerificationRow;
use cairn_fleet::pools::PoolKey;
use cairn_fleet::pools::PoolMember;
use cairn_inference::control::Phase;
use cairn_inference::metrics::EngineSummary;
use cairn_inference::served::EngineMeasure;
use cairn_inference::{
    AcceleratorFamily, DeploymentId, Engine, InferenceProfile, InferenceProfileId, Inventory,
    Model, ValidationError,
};
use cairn_models::types::catalog::Modality;
use std::collections::{BTreeMap, BTreeSet};

const GIB: u64 = 1 << 30;
const DSV4: &str = "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp";
const QWEN: &str = "Qwen/Qwen3.6-35B-A3B";
const EMBED: &str = "Qwen/Qwen3-Embedding-4B";
const SPARKS: &str = "sp1+sp2";

fn inventory() -> Inventory {
    Inventory::from_yaml(
        r#"
models:
  - {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
  - {name: Qwen/Qwen3.6-35B-A3B}
  - {name: Qwen/Qwen3-Embedding-4B}
profiles:
  - id: dsv4f-tp2
    model: {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
    servedName: deepseek-v4-flash-vision-exp
    modalities: {input: [text, image], output: [text]}
    engine: {kind: command, start: ./start.sh, description: vLLM dspark image}
    requirements: {machines: 2}
  - id: qwen36-fast
    model: {name: Qwen/Qwen3.6-35B-A3B}
    servedName: qwen36-fast
    engine: {kind: command, start: ./start.sh}
    requirements: {machines: 1, memory: {kind: unified, system: 200000000000}}
  - id: qwen3-embed-4b
    model: {name: Qwen/Qwen3-Embedding-4B}
    servedName: qwen3-embedding-4b
    verbs: [embed]
    engine: {kind: command, start: ./start.sh}
    requirements: {machines: 1}
deployments:
  - {id: dsv4f-tp2, profile: dsv4f-tp2, machines: [sp1, sp2], head: sp1, apiPort: 8888, apiPath: /v1, healthPath: /v1/models}
  - {id: qwen36-fast, profile: qwen36-fast, machines: [sp1], head: sp1, apiPort: 8000, apiPath: /v1, healthPath: /v1/models}
  - {id: qwen3-embed-4b, profile: qwen3-embed-4b, machines: [fedora], head: fedora, apiPort: 8090, apiPath: /v1, healthPath: /health}
"#,
    )
    .unwrap()
}

fn pool_view(machines: &[&str], warm: &str) -> PoolView {
    PoolView {
        key: PoolKey::of(machines.iter().copied()),
        members: machines
            .iter()
            .map(|machine| PoolMember {
                machine: machine.to_string(),
                link_address: None,
            })
            .collect(),
        rate_gbps: None,
        settings: EffectiveSettings::derive(None, None),
        warm_model: Some(warm.to_string()),
        idle_override_secs: None,
        idle_since: None,
        residents: Vec::new(),
        models: Vec::new(),
        holds: Vec::new(),
    }
}

fn placed(deployment: &str, model: &str, pool: &str) -> DeploymentPlacement {
    DeploymentPlacement {
        deployment: deployment.into(),
        model: model.into(),
        pool: Some(PoolKey::from(pool)),
        refused: None,
    }
}

fn placement() -> ModelsView {
    ModelsView {
        pools: vec![
            pool_view(&["sp1", "sp2"], DSV4),
            pool_view(&["fedora"], EMBED),
        ],
        deployments: vec![
            placed("dsv4f-tp2", DSV4, SPARKS),
            placed("qwen36-fast", QWEN, SPARKS),
            placed("qwen3-embed-4b", EMBED, "fedora"),
        ],
        ..ModelsView::default()
    }
}

fn resident(deployment: &str, model: &str, chosen_at: i64) -> ResidentView {
    ResidentView {
        deployment: deployment.into(),
        model: model.into(),
        pool: SPARKS.into(),
        machines: ["sp1".to_string(), "sp2".to_string()].into(),
        phase: None,
        why: Why::Adopted,
        why_said: String::new(),
        chosen_at,
        loading_since: None,
        healthy_since: None,
        restarted: None,
        hold: None,
        pin: None,
        footprint: BTreeMap::new(),
        unified: true,
    }
}

fn spark(allocated: Option<u64>) -> MachineFacts {
    MachineFacts {
        gpu: Some("NVIDIA GB10".into()),
        family: Some(AcceleratorFamily::Nvidia),
        memory: Some((122 * GIB, 20 * GIB)),
        gpu_allocated_bytes: allocated,
        engines: Measurement::default(),
    }
}

fn healthy_load(ms: u64, footprint: &[(&str, u64)]) -> LoadRow {
    LoadRow {
        profile: String::new(),
        requested_at: 0,
        sent_at: Some(0),
        finished_at: 0,
        healthy: true,
        load_ms: Some(ms),
        reason: None,
        footprint: Some(footprint.iter().map(|(m, b)| (m.to_string(), *b)).collect()),
        footprint_source: Some(inference_control::FootprintSource::GpuReading),
        peak: None,
        timing: Some(engine_loaded(ms)),
    }
}

fn engine_loaded(ms: u64) -> cairn_common::executor_protocol::StartTiming {
    cairn_common::executor_protocol::StartTiming {
        total_ms: ms,
        engine_load_ms: Some(ms),
        ..Default::default()
    }
}

fn waiting(id: i64, deployment: &str, at: i64) -> RequestView {
    RequestView {
        request: Request {
            id,
            pool: SPARKS.into(),
            deployment: deployment.into(),
            model: DSV4.into(),
            requester: "operator".into(),
            at,
            state: RequestState::Waiting,
        },
        wait: None,
        said: String::new(),
    }
}

struct World {
    inventory: Inventory,
    phases: BTreeMap<DeploymentId, Phase>,
    loads: BTreeMap<DeploymentId, Vec<LoadRow>>,
    progress: BTreeMap<DeploymentId, StartProgress>,
    models: ModelsView,
    machines: BTreeMap<String, MachineFacts>,
    engines: BTreeMap<DeploymentId, EngineSummary>,
    measures: BTreeMap<DeploymentId, EngineMeasure>,
    verifications: Vec<VerificationRow>,
    edited: BTreeSet<String>,
    unpromoted: BTreeSet<String>,
    regenerable: BTreeSet<String>,
}

impl World {
    fn new() -> Self {
        Self {
            inventory: inventory(),
            phases: BTreeMap::new(),
            loads: BTreeMap::new(),
            progress: BTreeMap::new(),
            models: placement(),
            machines: BTreeMap::new(),
            engines: BTreeMap::new(),
            measures: BTreeMap::new(),
            verifications: Vec::new(),
            edited: BTreeSet::new(),
            unpromoted: BTreeSet::new(),
            regenerable: BTreeSet::new(),
        }
    }

    fn overview(&self) -> InferenceOverview {
        self.sources().overview()
    }

    fn sources(&self) -> Sources<'_> {
        static NO_REVERIFY: BTreeMap<
            String,
            cairn_core::internal::orchestrator::inference_reverify::ReverifyOffer,
        > = BTreeMap::new();
        static NO_CANDIDATES: BTreeSet<String> = BTreeSet::new();
        Sources {
            inventory: &self.inventory,
            phases: &self.phases,
            loads: &self.loads,
            progress: &self.progress,
            models: &self.models,
            machines: &self.machines,
            engines: &self.engines,
            measures: &self.measures,
            verifications: &self.verifications,
            edited: &self.edited,
            unpromoted: &self.unpromoted,
            regenerable: &self.regenerable,
            pins: cairn_inference::engine_pins::EnginePins::embedded(),
            reverify: &NO_REVERIFY,
            candidates: &NO_CANDIDATES,
            now: 600_000,
        }
    }

    fn sparks(&mut self) -> &mut PoolView {
        &mut self.models.pools[0]
    }
}

fn pool<'a>(overview: &'a InferenceOverview, id: &str) -> &'a InferencePool {
    overview.pools.iter().find(|p| p.id == id).unwrap()
}

#[test]
fn a_ready_model_shows_its_rates_and_holds_its_share_of_unified_memory() {
    let mut world = World::new();
    world.phases.insert(
        "dsv4f-tp2".into(),
        Phase::Healthy {
            since_ms: 0,
            load_ms: Some(400_000),
        },
    );
    world.machines.insert("sp1".into(), spark(Some(90 * GIB)));
    world.machines.insert("sp2".into(), spark(Some(90 * GIB)));
    world.engines.insert(
        "dsv4f-tp2".into(),
        EngineSummary {
            requests_per_min: Some(3.1),
            generated_tokens_per_sec: Some(46.0),
            ..EngineSummary::default()
        },
    );
    let overview = world.overview();
    let sparks = pool(&overview, SPARKS);
    assert_eq!(sparks.running.len(), 1);
    let running = &sparks.running[0];
    assert_eq!(running.model, DSV4);
    assert_eq!(running.state, RunningState::Ready);
    assert!(!running.pinned);
    assert_eq!(
        running.rates,
        Some(Rates {
            requests_per_min: Some(3.1),
            tokens_per_sec: Some(46.0)
        })
    );
    assert_eq!(
        sparks.memory,
        Some(PoolMemory {
            total_bytes: 244 * GIB,
            model_bytes: 180 * GIB,
            other_bytes: 24 * GIB,
            free_bytes: 40 * GIB,
        })
    );
    assert_eq!(sparks.warm.as_deref(), Some(DSV4));
    assert_eq!(sparks.machines[0].gpu.as_deref(), Some("NVIDIA GB10"));
    assert_eq!(
        sparks
            .loadable
            .iter()
            .map(|l| (l.model.as_str(), l.blocked.as_deref()))
            .collect::<Vec<_>>(),
        [
            (EMBED, Some("no deployment here")),
            (QWEN, Some("won't fit"))
        ]
    );
}

#[test]
fn a_pool_shows_the_link_detection_measured_between_its_machines() {
    let mut world = World::new();
    assert_eq!(pool(&world.overview(), SPARKS).link, None);
    world.sparks().rate_gbps = Some(200);
    assert_eq!(
        pool(&world.overview(), SPARKS).link,
        Some(InferenceLink {
            machines: ["sp1".into(), "sp2".into()],
            bytes_per_sec: 25_000_000_000,
        })
    );
    assert_eq!(pool(&world.overview(), "fedora").link, None);
}

#[test]
fn discrete_vram_is_the_pool_memory_and_no_reading_draws_nothing() {
    let mut world = World::new();
    world.machines.insert(
        "fedora".into(),
        MachineFacts {
            gpu: Some("RTX 4090".into()),
            family: Some(AcceleratorFamily::Nvidia),
            memory: Some((24 * GIB, 20 * GIB)),
            gpu_allocated_bytes: Some(4 * GIB),
            engines: Measurement::default(),
        },
    );
    let overview = world.overview();
    assert_eq!(
        pool(&overview, "fedora").memory,
        Some(PoolMemory {
            total_bytes: 24 * GIB,
            model_bytes: 0,
            other_bytes: 4 * GIB,
            free_bytes: 20 * GIB,
        })
    );
    assert_eq!(pool(&overview, SPARKS).memory, None);
    assert_eq!(pool(&overview, SPARKS).machines[0].memory_bytes, None);
}

#[test]
fn a_loading_model_says_how_long_against_its_latest_load_and_who_waits() {
    let mut world = World::new();
    world.phases.insert(
        "dsv4f-tp2".into(),
        Phase::Starting {
            since_ms: 400_000,
            requested_ms: 420_000,
            leftover: Default::default(),
        },
    );
    world.loads.insert(
        "dsv4f-tp2".into(),
        vec![
            healthy_load(300_000, &[("sp1", 100 * GIB)]),
            healthy_load(420_000, &[]),
        ],
    );
    world.models.requests = vec![
        waiting(1, "dsv4f-tp2", 410_000),
        waiting(2, "dsv4f-tp2", 415_000),
    ];
    let overview = world.overview();
    let running = &pool(&overview, SPARKS).running[0];
    assert_eq!(running.state, RunningState::Loading);
    assert_eq!(
        running.loading,
        Some(Loading {
            elapsed_ms: 180_000,
            expected_ms: Some(300_000),
            waiting: 2,
            step: None,
            download: None,
        }),
        "the newer load, not the slower"
    );
}

#[test]
fn a_loading_model_expects_its_engine_load_and_shows_its_download() {
    use cairn_common::executor_protocol::{StartTiming, WeightBytes};

    let mut world = World::new();
    world.phases.insert(
        "dsv4f-tp2".into(),
        Phase::Starting {
            since_ms: 400_000,
            requested_ms: 420_000,
            leftover: Default::default(),
        },
    );
    let mut first = healthy_load(524_000, &[]);
    first.timing = Some(StartTiming {
        total_ms: 524_000,
        download_ms: 511_000,
        prepare_ms: 8_000,
        engine_load_ms: Some(5_000),
        ..StartTiming::default()
    });
    let mut legacy = healthy_load(524_000, &[]);
    legacy.timing = None;
    world
        .loads
        .insert("dsv4f-tp2".into(), vec![legacy.clone(), first]);
    world.progress.insert(
        "dsv4f-tp2".into(),
        StartProgress {
            step: StartStep::Weights,
            rank: 1,
            weights: WeightBytes {
                done: 6_000_000_000,
                cached: 727,
                total: Some(16_800_000_000),
            },
        },
    );
    let overview = world.overview();
    let loading = pool(&overview, SPARKS).running[0].loading.unwrap();
    assert_eq!(
        loading.expected_ms,
        Some(5_000),
        "the unsplit load is passed over"
    );
    assert_eq!(loading.step, Some(StartStep::Weights));
    assert_eq!(
        loading.download,
        Some(DownloadProgress {
            bytes: 6_000_000_727,
            total: Some(16_800_000_000)
        })
    );

    world.loads.insert("dsv4f-tp2".into(), vec![legacy]);
    world.progress.clear();
    let overview = world.overview();
    let loading = pool(&overview, SPARKS).running[0].loading.unwrap();
    assert_eq!(
        (loading.expected_ms, loading.download),
        (None, None),
        "a startup total is never an estimate"
    );
}

#[test]
fn a_request_not_yet_started_already_reads_as_loading() {
    let mut world = World::new();
    world.models.requests = vec![waiting(1, "qwen36-fast", 540_000)];
    let overview = world.overview();
    let running = &pool(&overview, SPARKS).running[0];
    assert_eq!(running.model, QWEN);
    assert_eq!(running.loading.unwrap().elapsed_ms, 60_000);
    assert_eq!(running.loading.unwrap().waiting, 1);
}

#[test]
fn a_resident_placed_and_not_yet_started_reads_as_loading_since_it_was_chosen() {
    let mut world = World::new();
    world.sparks().residents = vec![ResidentView {
        why: Why::Warm { idle_since: 0 },
        ..resident("dsv4f-tp2", DSV4, 500_000)
    }];
    let overview = world.overview();
    let running = &pool(&overview, SPARKS).running[0];
    assert_eq!(running.model, DSV4);
    assert_eq!(running.state, RunningState::Loading);
    assert_eq!(running.loading.unwrap().elapsed_ms, 100_000);
    assert_eq!(running.loading.unwrap().waiting, 0);
}

#[test]
fn a_pinned_model_says_so() {
    let mut world = World::new();
    world.phases.insert(
        "dsv4f-tp2".into(),
        Phase::Healthy {
            since_ms: 0,
            load_ms: None,
        },
    );
    world.sparks().residents = vec![ResidentView {
        pin: Some(Pin {
            holder: OPERATOR.into(),
            at: 0,
        }),
        ..resident("dsv4f-tp2", DSV4, 0)
    }];
    assert!(pool(&world.overview(), SPARKS).running[0].pinned);
}

#[test]
fn a_profile_bigger_than_a_machine_will_not_fit() {
    let mut world = World::new();
    world.machines.insert("sp1".into(), spark(None));
    world.machines.insert("sp2".into(), spark(None));
    let overview = world.overview();
    let sparks = pool(&overview, SPARKS);
    let qwen = sparks.loadable.iter().find(|l| l.model == QWEN).unwrap();
    assert_eq!(qwen.blocked.as_deref(), Some("won't fit"));
    assert_eq!(qwen.size_bytes, Some(200_000_000_000));
    let deepseek = sparks.loadable.iter().find(|l| l.model == DSV4).unwrap();
    assert_eq!(deepseek.blocked, None);
    assert_eq!(deepseek.profile.as_deref(), Some("dsv4f-tp2"));
    assert_eq!(deepseek.size_bytes, Some(2 * 122 * GIB));
    let model = overview.models.iter().find(|m| m.name == QWEN).unwrap();
    assert!(!model.profiles[0].fit[0].fits);
    assert_eq!(model.profiles[0].fit[0].pool, SPARKS);
}

#[test]
fn unload_idle_is_placement_s_window_and_says_whether_the_operator_set_it() {
    let mut world = World::new();
    assert_eq!(
        pool(&world.overview(), SPARKS).unload_idle,
        UnloadIdle {
            secs: 30 * 60,
            auto: true
        }
    );
    let two_minutes = Some(MeasuredLoad { secs: 120 });
    world.sparks().settings = EffectiveSettings::derive(None, two_minutes);
    assert_eq!(
        pool(&world.overview(), SPARKS).unload_idle,
        UnloadIdle {
            secs: 15 * 60,
            auto: true
        }
    );
    world.sparks().settings = EffectiveSettings::derive(Some(600), two_minutes);
    assert_eq!(
        pool(&world.overview(), SPARKS).unload_idle,
        UnloadIdle {
            secs: 600,
            auto: false
        }
    );
}

#[test]
fn models_group_profiles_by_real_name_with_facts_and_measured_fit() {
    let mut world = World::new();
    world.loads.insert(
        "dsv4f-tp2".into(),
        vec![healthy_load(
            420_000,
            &[("sp1", 101 * GIB), ("sp2", 99 * GIB)],
        )],
    );
    let load = &mut world
        .loads
        .get_mut(&DeploymentId::from("dsv4f-tp2"))
        .unwrap()[0];
    load.footprint_source = Some(inference_control::FootprintSource::EngineTree);
    load.peak = Some(BTreeMap::from([
        ("sp1".into(), 110 * GIB),
        ("sp2".into(), 108 * GIB),
    ]));
    world.measures.insert(
        "dsv4f-tp2".into(),
        EngineMeasure {
            max_model_len: Some(1_048_576),
            kv_cache_tokens: None,
        },
    );
    let overview = world.overview();
    let names: Vec<&str> = overview.models.iter().map(|m| m.name.as_str()).collect();
    assert_eq!(names, [DSV4, EMBED, QWEN]);
    let deepseek = &overview.models[0];
    assert_eq!(deepseek.maker.as_deref(), Some("deepseek-ai"));
    assert_eq!(deepseek.facts.inputs, [Modality::Text, Modality::Image]);
    assert_eq!(deepseek.facts.context_tokens, Some(1_048_576));
    let profile = &deepseek.profiles[0];
    assert_eq!(profile.machines, 2);
    assert_eq!(profile.engine, "command");
    assert_eq!(profile.origin, "authored");
    assert!(!profile.verifiable);
    assert!(!profile.in_use);
    assert_eq!(
        profile.fit,
        [ProfileFit {
            pool: SPARKS.into(),
            fits: true,
            memory_bytes: Some(200 * GIB),
            peak_bytes: Some(218 * GIB),
            load_ms: Some(420_000),
            decode_tokens_per_sec: None,
            first_token_ms: None,
            verified_at: None,
            failed: None,
            verifying: false,
            predicted: false,
        }]
    );
    let embedder = &overview.models[1];
    assert_eq!(embedder.facts.outputs, [Modality::Embeddings]);
    assert_eq!(embedder.profiles[0].fit, []);
}

fn verification(profile: &str, pool: &str, outcome: &str) -> VerificationRow {
    VerificationRow {
        id: format!("{profile}-{pool}-{outcome}"),
        profile: profile.into(),
        profile_digest: String::new(),
        pool: pool.into(),
        deployment: format!("verify-{profile}-{pool}"),
        machines: Vec::new(),
        requested_by: OPERATOR.into(),
        started_at: 0,
        finished_at: None,
        outcome: outcome.into(),
        stage: String::new(),
        reason: (outcome == "failed").then(|| "out of memory".to_string()),
        load_ms: Some(300_000),
        footprint: Some(BTreeMap::from([("fedora".to_string(), 9 * GIB)])),
        footprint_source: None,
        timing: Some(engine_loaded(300_000)),
        context_tokens: None,
        endpoint_max_tokens: None,
        kv_tokens: None,
        ttft_ms: None,
        decode_tps: None,
        prefill_tps: None,
        embed_tps: Some(2_400.0),
        decide_ms: None,
        engine_version: None,
        generation_id: None,
        run_id: None,
        created_deployment: false,
        cause: None,
    }
}

#[test]
fn a_registered_model_shows_with_no_profile_and_its_facts_from_the_record() {
    let mut world = World::new();
    let mut fresh = Model::named("org/Fresh-7B");
    fresh.facts.parameters = Some(7_000_000_000);
    fresh.facts.context = Some(32_768);
    world.inventory.insert_model(fresh);
    let overview = world.overview();
    let fresh = overview
        .models
        .iter()
        .find(|m| m.name == "org/Fresh-7B")
        .unwrap();
    assert!(fresh.profiles.is_empty());
    assert_eq!(fresh.facts.parameters, Some(7_000_000_000));
    assert_eq!(fresh.facts.context_tokens, Some(32_768));
    assert_eq!(fresh.blocked, None);
    assert!(overview
        .pools
        .iter()
        .all(|pool| pool.loadable.iter().all(|l| l.model != "org/Fresh-7B")));
}

#[test]
fn a_profile_s_fit_is_its_newest_verification_per_pool() {
    let mut world = World::new();
    let mut passed = verification("qwen3-embed-4b", "fedora", "passed");
    passed.ttft_ms = Some(67);
    passed.finished_at = Some(1_000);
    world.verifications = vec![
        passed,
        verification("qwen3-embed-4b", "fedora", "failed"),
        verification("qwen3-embed-4b", SPARKS, "running"),
    ];
    let overview = world.overview();
    let embedder = overview.models.iter().find(|m| m.name == EMBED).unwrap();
    assert_eq!(
        embedder.profiles[0].fit,
        [
            ProfileFit {
                pool: "fedora".into(),
                fits: true,
                memory_bytes: Some(9 * GIB),
                peak_bytes: None,
                load_ms: Some(300_000),
                decode_tokens_per_sec: Some(2_400.0),
                first_token_ms: Some(67),
                verified_at: Some(1_000),
                failed: None,
                verifying: false,
                predicted: false,
            },
            ProfileFit {
                pool: SPARKS.into(),
                fits: true,
                memory_bytes: None,
                peak_bytes: None,
                load_ms: None,
                decode_tokens_per_sec: None,
                first_token_ms: None,
                verified_at: None,
                failed: None,
                verifying: true,
                predicted: false,
            },
        ]
    );
}

#[test]
fn every_pool_offers_every_model_and_greys_only_what_cannot_run_there() {
    let mut world = World::new();
    world.models.pools = vec![
        pool_view(&["sp1"], QWEN),
        pool_view(&["sp2"], QWEN),
        pool_view(&["fedora"], EMBED),
    ];
    world.models.deployments = vec![
        DeploymentPlacement {
            refused: Some("no fast link joins sp1 and sp2, so they are not one pool".into()),
            pool: None,
            ..placed("dsv4f-tp2", DSV4, SPARKS)
        },
        placed("qwen36-fast", QWEN, "sp1"),
        placed("qwen3-embed-4b", EMBED, "fedora"),
    ];
    world.models.pools[0].idle_since = Some(599_000);
    let overview = world.overview();
    let offered = |id: &str| {
        pool(&overview, id)
            .loadable
            .iter()
            .map(|l| (l.model.clone(), l.blocked.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        offered("sp1"),
        [
            (QWEN.to_string(), None),
            (DSV4.to_string(), Some("needs sp1+sp2 link".to_string())),
            (EMBED.to_string(), Some("no deployment here".to_string())),
        ]
    );
    assert_eq!(
        offered("fedora"),
        [
            (EMBED.to_string(), None),
            (DSV4.to_string(), Some("needs ×2".to_string())),
            (QWEN.to_string(), Some("no deployment here".to_string())),
        ]
    );
    let deepseek = overview.models.iter().find(|m| m.name == DSV4).unwrap();
    assert_eq!(
        deepseek.blocked.as_deref(),
        Some("no link between sp1 and sp2")
    );
    let qwen = overview.models.iter().find(|m| m.name == QWEN).unwrap();
    assert_eq!(qwen.blocked, None);
}

#[test]
fn a_verification_s_deployment_loads_only_once_it_passed() {
    let mut world = World::new();
    world
        .inventory
        .insert_deployment(cairn_inference::Deployment {
            id: "verify-qwen3-embed-4b-sp1+sp2".into(),
            source: cairn_inference::RecordSource::Cairn,
            profile: "qwen3-embed-4b".into(),
            head: "sp1".into(),
            machines: vec!["sp1".into()],
            api_port: 8090,
            api_path: "/v1".into(),
            health_path: "/v1/models".into(),
            standby: false,
        });
    world
        .models
        .deployments
        .push(placed("verify-qwen3-embed-4b-sp1+sp2", EMBED, SPARKS));
    world.verifications = vec![verification("qwen3-embed-4b", SPARKS, "failed")];
    let blocked = |world: &World| {
        pool(&world.overview(), SPARKS)
            .loadable
            .iter()
            .find(|l| l.model == EMBED)
            .unwrap()
            .blocked
            .clone()
    };
    assert_eq!(blocked(&world).as_deref(), Some("failed verify"));
    world.verifications = vec![verification("qwen3-embed-4b", SPARKS, "running")];
    assert_eq!(blocked(&world).as_deref(), Some("verifying"));
    world.verifications = vec![verification("qwen3-embed-4b", SPARKS, "passed")];
    assert_eq!(blocked(&world), None);
}

fn embed_container(bytes: u64) -> InferenceProfile {
    Inventory::from_yaml(&format!(
        r#"
models:
  - {{name: Qwen/Qwen3-Embedding-4B}}
profiles:
  - id: qwen3-embed-4b-gguf
    model:
      name: Qwen/Qwen3-Embedding-4B
      weights: [{{repo: Qwen/Qwen3-Embedding-4B-GGUF, revision: f4602530db1d980e16da9d7d3a70294cf5c190be, path: Qwen3-Embedding-4B-Q8_0.gguf, sha256: b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d}}]
    servedName: Qwen/Qwen3-Embedding-4B
    verbs: [embed]
    quantization: q8_0
    engine:
      kind: container
      image: ghcr.io/ggml-org/llama.cpp@sha256:afdc5265d1cfc729ad3ebaac59fd60e5d15c3b7aef455d7dc16bc1dccbc4dc64
      server: llamaCpp
      args: [-m, "{{weights}}", --port, "{{port}}"]
    requirements: {{machines: 1, memory: {{kind: unified, system: {bytes}}}}}
"#
    ))
    .unwrap()
    .profiles
    .into_values()
    .next()
    .unwrap()
}

fn sparks_with_embed_container(bytes: u64) -> World {
    let mut world = World::new();
    world.machines.insert("sp1".into(), spark(None));
    world.machines.insert("sp2".into(), spark(None));
    world.inventory.insert_profile(embed_container(bytes));
    world
}

#[test]
fn a_run_loads_what_is_here_writes_what_is_verified_and_otherwise_generates() {
    use cairn_core::internal::orchestrator::inference_run::RunChoice;
    let mut world = sparks_with_embed_container(10 * GIB);
    let sparks = PoolKey::from(SPARKS);
    let choice =
        |world: &World, model: &str| world.sources().run_choice(&sparks, model, None).unwrap();
    assert_eq!(
        choice(&world, DSV4),
        RunChoice::Generate,
        "a deployment here that nothing verified is not run as it is, though the load menu offers it"
    );
    world.verifications = vec![verification("dsv4f-tp2", SPARKS, "passed")];
    assert_eq!(
        choice(&world, DSV4),
        RunChoice::Load {
            profile: "dsv4f-tp2".into()
        },
        "a verified deployment here a load would take is a plain request"
    );
    world.verifications.clear();
    assert_eq!(
        choice(&world, EMBED),
        RunChoice::Generate,
        "a fitting profile nothing verified here is not quietly verified: the run generates"
    );
    world.verifications = vec![verification("qwen3-embed-4b-gguf", SPARKS, "passed")];
    assert_eq!(
        choice(&world, EMBED),
        RunChoice::Materialize {
            profile: "qwen3-embed-4b-gguf".into()
        },
        "verified here with no deployment here: its ordinary deployment is written"
    );
    let built_from = |source: &str| {
        world
            .sources()
            .run_choice(&sparks, EMBED, Some(source))
            .unwrap()
    };
    assert_eq!(
        built_from("qwen/qwen3-embedding-4b-gguf"),
        RunChoice::Materialize {
            profile: "qwen3-embed-4b-gguf".into()
        },
        "a chosen build its verified profile's weights come from loads it"
    );
    assert_eq!(
        built_from("mlx-community/Qwen3-Embedding-4B-4bit-DWQ"),
        RunChoice::Generate,
        "another build has no verified profile: the run generates with it"
    );
    let ready = world.sources().ready_lines(EMBED, None);
    assert_eq!(
        ready
            .iter()
            .find(|(pool, _)| pool == SPARKS)
            .unwrap()
            .1
            .as_deref(),
        Some("9 GiB · q8_0 · llama.cpp"),
        "a ready pool says what it loads: its measured size, build and engine"
    );
    world.verifications = vec![verification("qwen3-embed-4b-gguf", "fedora", "passed")];
    assert_eq!(
        choice(&world, EMBED),
        RunChoice::Generate,
        "a pass on another pool says nothing about this one"
    );
    world.verifications = vec![verification("qwen3-embed-4b-gguf", SPARKS, "passed")];
    world.unpromoted.insert("qwen3-embed-4b-gguf".into());
    assert_eq!(
        choice(&world, EMBED),
        RunChoice::Generate,
        "an unpromoted generated draft is never taken"
    );
    assert_eq!(choice(&world, "nobody/Unregistered"), RunChoice::Generate);
    assert!(world
        .sources()
        .run_choice(&PoolKey::from("nowhere"), EMBED, None)
        .is_err());
}

#[test]
fn a_fitting_container_profile_with_no_deployment_here_loads_by_verifying_first() {
    let world = sparks_with_embed_container(10 * GIB);
    let overview = world.overview();
    let sparks = pool(&overview, SPARKS);
    assert_eq!(
        sparks
            .loadable
            .iter()
            .map(|l| (l.model.as_str(), l.blocked.as_deref(), l.verifies))
            .collect::<Vec<_>>(),
        [
            (DSV4, None, false),
            (EMBED, None, true),
            (QWEN, Some("won't fit"), false)
        ],
        "what loads at once first, then what verifies first, then what cannot"
    );
    assert_eq!(
        sparks.loadable[1],
        LoadableModel {
            model: EMBED.into(),
            profile: Some("qwen3-embed-4b-gguf".into()),
            size_bytes: Some(10 * GIB),
            blocked: None,
            verifies: true,
        }
    );
    let sources = world.sources();
    assert_eq!(
        sources.load_verifies(&PoolKey::from(SPARKS), EMBED),
        Some(vec![InferenceProfileId::from("qwen3-embed-4b-gguf")])
    );
    assert_eq!(sources.load_verifies(&PoolKey::from(SPARKS), DSV4), None);
    let fedora = pool(&overview, "fedora");
    let embed = fedora.loadable.iter().find(|l| l.model == EMBED).unwrap();
    assert_eq!(
        (embed.profile.as_deref(), embed.verifies),
        (Some("qwen3-embed-4b"), false)
    );
    assert_eq!(sources.load_verifies(&PoolKey::from("fedora"), EMBED), None);
    let qwen = fedora.loadable.iter().find(|l| l.model == QWEN).unwrap();
    assert_eq!(
        (qwen.blocked.as_deref(), qwen.verifies),
        (Some("no deployment here"), false)
    );
    assert_eq!(sources.load_verifies(&PoolKey::from("fedora"), QWEN), None);
}

#[test]
fn exact_profile_load_and_overview_share_pool_eligibility_without_fallback() {
    const GGUF: &str = "qwen3-embed-4b-gguf";
    let mut world = sparks_with_embed_container(10 * GIB);
    let sources = world.sources();
    assert_eq!(
        sources.exact_load(&SPARKS.into(), EMBED, GGUF).unwrap(),
        Some(vec![GGUF.into()])
    );
    assert!(sources
        .exact_load(&SPARKS.into(), EMBED, "qwen3-embed-4b")
        .is_err());
    assert!(sources.exact_load(&SPARKS.into(), QWEN, GGUF).is_err());
    assert!(sources.exact_load(&"missing".into(), EMBED, GGUF).is_err());
    assert!(sources
        .exact_load(&SPARKS.into(), EMBED, "missing")
        .is_err());
    let overview = world.overview();
    let profile = overview
        .models
        .iter()
        .find(|m| m.name == EMBED)
        .unwrap()
        .profiles
        .iter()
        .find(|p| p.id == GGUF)
        .unwrap();
    assert_eq!(
        profile.loadable.iter().find(|l| l.pool == SPARKS).unwrap(),
        &ProfileLoadable {
            pool: SPARKS.into(),
            blocked: None,
            verifies: true
        }
    );
    world.unpromoted.insert(GGUF.into());
    assert!(world
        .sources()
        .exact_load(&SPARKS.into(), EMBED, GGUF)
        .unwrap_err()
        .contains("draft"));
    assert_eq!(world.sources().load_verifies(&SPARKS.into(), EMBED), None);
    world.unpromoted.clear();
    world.inventory.insert_profile(embed_container(200 * GIB));
    assert_eq!(
        world
            .sources()
            .exact_load(&SPARKS.into(), EMBED, GGUF)
            .unwrap_err(),
        "won't fit"
    );
}

#[test]
fn an_unpromoted_generated_profile_is_neither_offered_nor_loaded() {
    let mut world = sparks_with_embed_container(10 * GIB);
    world.unpromoted.insert("qwen3-embed-4b-gguf".into());
    world.regenerable.insert("qwen3-embed-4b-gguf".into());
    let overview = world.overview();
    let regenerable: Vec<(&str, bool)> = overview
        .models
        .iter()
        .flat_map(|model| &model.profiles)
        .map(|profile| (profile.id.as_str(), profile.regenerable))
        .collect();
    assert!(regenerable.contains(&("qwen3-embed-4b-gguf", true)));
    assert!(regenerable
        .iter()
        .all(|(id, regenerable)| *regenerable == (*id == "qwen3-embed-4b-gguf")));
    let embed = pool(&overview, SPARKS)
        .loadable
        .iter()
        .find(|l| l.model == EMBED)
        .unwrap();
    assert_ne!(embed.profile.as_deref(), Some("qwen3-embed-4b-gguf"));
    assert!(!embed.verifies);
    assert_eq!(
        world.sources().load_verifies(&PoolKey::from(SPARKS), EMBED),
        None
    );
}

#[test]
fn a_container_profile_too_big_for_the_pool_stays_greyed() {
    let world = sparks_with_embed_container(200 * GIB);
    let overview = world.overview();
    let embed = pool(&overview, SPARKS)
        .loadable
        .iter()
        .find(|l| l.model == EMBED)
        .unwrap();
    assert_eq!(
        (embed.blocked.as_deref(), embed.verifies, embed.size_bytes),
        (Some("won't fit"), false, Some(200 * GIB))
    );
    assert_eq!(
        world.sources().load_verifies(&PoolKey::from(SPARKS), EMBED),
        None
    );
}

#[test]
fn the_drill_down_shows_how_it_runs_but_never_its_shell() {
    let world = World::new();
    let detail = world.sources().running_detail(&"dsv4f-tp2".into()).unwrap();
    assert_eq!(detail.model, DSV4);
    assert_eq!(detail.config.engine, "command");
    assert_eq!(detail.config.runs.as_deref(), Some("vLLM dspark image"));
    assert_eq!(detail.config.machines, ["sp1", "sp2"]);
    assert_eq!(detail.config.port, 8888);
    let json = serde_json::to_string(&detail).unwrap();
    assert!(!json.contains("start.sh"), "{json}");
}

#[test]
fn a_profile_edited_since_it_was_verified_says_so_and_loads_by_verifying_first() {
    const GGUF: &str = "qwen3-embed-4b-gguf";
    const VERIFY: &str = "verify-qwen3-embed-4b-gguf-sp1+sp2";
    let mut world = sparks_with_embed_container(10 * GIB);
    world
        .inventory
        .insert_deployment(cairn_inference::Deployment {
            id: VERIFY.into(),
            source: cairn_inference::RecordSource::Cairn,
            profile: GGUF.into(),
            head: "sp1".into(),
            machines: vec!["sp1".into()],
            api_port: 8090,
            api_path: "/v1".into(),
            health_path: "/v1/models".into(),
            standby: false,
        });
    world.models.deployments.push(placed(VERIFY, EMBED, SPARKS));
    let mut passed = verification(GGUF, SPARKS, "passed");
    passed.profile_digest = cairn_core::internal::orchestrator::inference_verify::digest(
        &world.inventory.profiles[&InferenceProfileId::from(GGUF)],
    );
    let observe = |world: &mut World, rows: Vec<VerificationRow>| {
        (world.verifications, world.edited) = current_verifications(rows, &world.inventory);
        let overview = world.overview();
        let profile = overview
            .models
            .iter()
            .find(|m| m.name == EMBED)
            .unwrap()
            .profiles
            .iter()
            .find(|p| p.id == GGUF)
            .unwrap()
            .clone();
        let offer = pool(&overview, SPARKS)
            .loadable
            .iter()
            .find(|l| l.model == EMBED)
            .unwrap()
            .clone();
        (profile, offer)
    };

    let (profile, offer) = observe(&mut world, vec![passed.clone()]);
    assert!(!profile.edited);
    assert_eq!(profile.fit.len(), 1, "the pass is its fit");
    assert_eq!(
        (offer.blocked, offer.verifies),
        (None, false),
        "a plain load"
    );

    let Engine::Container(container) = &mut world
        .inventory
        .profiles
        .get_mut(&InferenceProfileId::from(GGUF))
        .unwrap()
        .engine
    else {
        unreachable!()
    };
    container.args.extend(["--parallel".into(), "4".into()]);
    let (profile, offer) = observe(&mut world, vec![passed]);
    assert!(profile.edited);
    assert!(
        profile.fit.is_empty(),
        "the pass measured what it no longer is"
    );
    assert_eq!(
        (offer.profile.as_deref(), offer.blocked, offer.verifies),
        (Some(GGUF), None, true),
        "loading it verifies the edit first"
    );
    assert_eq!(
        world.sources().load_verifies(&PoolKey::from(SPARKS), EMBED),
        Some(vec![InferenceProfileId::from(GGUF)])
    );
}

#[test]
fn each_refusal_of_a_save_lands_at_the_field_it_is_about() {
    use ValidationError as V;
    let profile = embed_container(10 * GIB);
    let yaml = serde_yaml::to_string(&profile).unwrap();
    let id = profile.id.clone();
    let refusals = [
        Refusal::Invalid(V::BadImageDigest {
            profile: id.clone(),
            image: "llama.cpp:latest".into(),
        }),
        Refusal::Invalid(V::BadWeightFile {
            profile: id.clone(),
            index: 1,
            problem: "no path",
        }),
        Refusal::Invalid(V::UnknownPlaceholder {
            profile: id.clone(),
            placeholder: "port".into(),
        }),
        Refusal::Invalid(V::RanksMismatch {
            profile: id.clone(),
            ranks: 2,
            machines: 1,
        }),
        Refusal::Invalid(V::UnknownProfile {
            deployment: "embed".into(),
            profile: "embed-before".into(),
        }),
        Refusal::Invalid(V::EmptyStart {
            profile: "another".into(),
        }),
        Refusal::Taken(id.clone()),
        Refusal::Said("deployment embed is healthy; stop it first".into()),
    ];
    let problems = profile_problems(&refusals, &yaml, Some("embed-before"));
    assert_eq!(
        problems
            .iter()
            .map(|p| p.field.as_deref())
            .collect::<Vec<_>>(),
        [
            Some("image"),
            Some("weights.1"),
            Some("args"),
            Some("yaml"),
            Some("id"),
            None,
            Some("id"),
            None
        ]
    );
    assert_eq!(
        profile_problems(
            &[Refusal::Unparsed("bad indentation".into())],
            "id: [",
            None
        ),
        [ProfileProblem {
            field: Some("yaml".into()),
            message: "the document does not parse: bad indentation".into(),
        }]
    );
}
