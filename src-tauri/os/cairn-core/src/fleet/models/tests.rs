use super::requests::{choose_deployment, HoldCause, Request, RequestId, RequestState, Wait};
use super::rules::{
    plan_with_workspace_fence, Acquirable, Activity, Input, Left, Memory, Pin, Plan, Preference,
    State, Why, RESTOP_AFTER_MS,
};
use super::settings::{EffectiveSettings, MeasuredLoad, Ms, Setting, SettingOrigin};
pub use super::testing::*;
use crate::orchestrator::inference_control::LoadRow;
use cairn_fleet::pools::{Pool, PoolKey};
use cairn_inference::control::Phase;
use cairn_inference::DeploymentId;
use std::collections::{BTreeMap, BTreeSet};
pub(crate) async fn seed_catalog_placement(orch: &crate::orchestrator::Orchestrator, model: &str) {
    use cairn_models::types::catalog::VerbKind;
    let mut book = orch.fleet.models.book.lock().await;
    let mut deployment = acquirable("catalog-edit", model, &["catalog-box"], "catalog-box");
    deployment.verbs = BTreeSet::from([VerbKind::Complete, VerbKind::Session, VerbKind::Decide]);
    book.catalog
        .insert(deployment.deployment.clone(), deployment);
    book.pools.push(pool(&["catalog-box"]));
}
const MIN: Ms = 60_000;
/// What `store::last_answered` reads from the table, over requests in memory.
fn last_answered(requests: &[Request]) -> BTreeMap<DeploymentId, Ms> {
    let mut last: BTreeMap<DeploymentId, Ms> = BTreeMap::new();
    for request in requests {
        if let RequestState::Ready { at } = request.state {
            let entry = last.entry(request.deployment.clone()).or_default();
            *entry = (*entry).max(at);
        }
    }
    last
}
/// Every window ten minutes, so the arithmetic is legible.
fn ten_minutes() -> EffectiveSettings {
    let setting = Setting {
        secs: 600,
        origin: SettingOrigin::Operator,
    };
    EffectiveSettings {
        idle: setting,
        min_residency: setting,
        load_bound: setting,
    }
}
/// Placement over the Sparks, stepped pass by pass.
struct Harness {
    pools: Vec<Pool>,
    catalog: BTreeMap<DeploymentId, Acquirable>,
    state: State,
    phases: BTreeMap<DeploymentId, Phase>,
    requests: Vec<Request>,
    pins: BTreeMap<DeploymentId, Pin>,
    preferences: BTreeMap<PoolKey, Preference>,
    settings: BTreeMap<PoolKey, EffectiveSettings>,
    activity: Activity,
    /// What placement weighs residents sharing a machine by; empty, every
    /// figure is unknown and each model has its machines to itself.
    needs: BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    capacity: BTreeMap<String, u64>,
    /// Machines a whole-machine lease holds.
    held: BTreeSet<String>,
    workspace_fence: BTreeSet<String>,
    last: Option<Plan>,
}
impl Harness {
    /// Placement starting at 0 with nothing running.
    fn new() -> Self {
        Self {
            pools: vec![pool(&["sp1", "sp2"])],
            catalog: catalog(),
            state: State::default(),
            phases: BTreeMap::new(),
            requests: Vec::new(),
            pins: BTreeMap::new(),
            preferences: BTreeMap::new(),
            settings: BTreeMap::from([(SPARKS.into(), ten_minutes())]),
            activity: Activity::default(),
            needs: BTreeMap::new(),
            capacity: BTreeMap::new(),
            held: BTreeSet::new(),
            workspace_fence: BTreeSet::new(),
            last: None,
        }
    }

    /// Placement starting at 0 with `id` healthy since then, adopted.
    fn with_loaded(id: &str) -> Self {
        let mut harness = Self::new();
        harness.phases.insert(d(id), healthy(0));
        harness.tick(0);
        harness
    }

    fn tick(&mut self, now: Ms) -> Plan {
        let waiting: Vec<Request> = self
            .requests
            .iter()
            .filter(|r| r.state == RequestState::Waiting)
            .cloned()
            .collect();
        let demand = last_answered(&self.requests);
        let plan = plan_with_workspace_fence(
            &self.state,
            Input {
                now,
                pools: &self.pools,
                catalog: &self.catalog,
                phases: &self.phases,
                waiting: &waiting,
                demand: &demand,
                pins: &self.pins,
                preferences: &self.preferences,
                settings: &self.settings,
                activity: &self.activity,
                memory: Memory {
                    needs: &self.needs,
                    capacity: &self.capacity,
                },
                held: &self.held,
            },
            &self.workspace_fence,
        );
        self.state = plan.state.clone();
        for (id, state) in &plan.settled {
            let request = self.requests.iter_mut().find(|r| r.id == *id).unwrap();
            request.state = state.clone();
        }
        // A room refusal is reported once, and read once.
        self.activity.refused.clear();
        self.last = Some(plan.clone());
        plan
    }

    fn refused(&mut self, names: &[&str]) {
        self.activity.refused = machines(names);
    }

    fn residents(&self) -> Vec<&str> {
        self.state.residents.keys().map(|id| id.as_str()).collect()
    }

    fn wait(&self, id: RequestId) -> &Wait {
        &self.last.as_ref().unwrap().waits[&id]
    }

    fn state_of(&self, id: RequestId) -> &RequestState {
        &self.requests.iter().find(|r| r.id == id).unwrap().state
    }

    fn left(&self) -> Vec<(&str, &Left)> {
        self.last
            .as_ref()
            .unwrap()
            .departures
            .iter()
            .map(|d| (d.deployment.as_str(), &d.why))
            .collect()
    }
}
#[test]
fn workspace_teardown_stops_only_deployments_entirely_on_fenced_hosts() {
    let mut h = Harness::with_loaded("dsv4f-tp2");
    h.workspace_fence = machines(&["sp1"]);
    assert!(h.tick(1_000).stops.is_empty());
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
    h.workspace_fence = machines(&["sp1", "sp2"]);
    assert_eq!(h.tick(2_000).stops, [d("dsv4f-tp2")]);
    h.phases.remove(&d("dsv4f-tp2"));
    h.requests.push(request(1, "dsv4f-tp2", 3_000));
    assert!(h.tick(4_000).starts.is_empty());
    assert!(h.residents().is_empty());
}

/// A leased machine is emptied at once, whatever the idle and residency
/// windows say, and placement puts nothing there until the hold ends.
#[test]
fn a_held_machine_evicts_unpinned_residents_at_once_and_places_nothing_until_released() {
    let mut h = Harness::with_loaded("qwen36-fast");
    h.tick(1_000);
    assert_eq!(
        h.residents(),
        ["qwen36-fast"],
        "inside its residency window"
    );
    h.held = machines(&["sp1"]);
    let plan = h.tick(2_000);
    assert!(h.residents().is_empty());
    assert_eq!(
        h.left(),
        [(
            "qwen36-fast",
            &Left::MachineLeased {
                machines: vec!["sp1".to_string()]
            }
        )]
    );
    assert_eq!(
        plan.stops,
        [d("qwen36-fast")],
        "the eviction is stopped on this pass"
    );

    // A request for a model on the held machine waits, and is not failed.
    h.requests.push(request(1, "qwen36-fast", 3_000));
    let plan = h.tick(4_000);
    assert!(plan.starts.is_empty());
    assert_eq!(
        h.wait(1),
        &Wait::MachineLeased {
            machines: vec!["sp1".to_string()]
        }
    );
    assert_eq!(h.state_of(1), &RequestState::Waiting);
    // A model on the other machine is placed as usual.
    h.requests.push(request(2, "other", 4_500));
    h.tick(5_000);
    assert_eq!(h.residents(), ["other"]);

    h.held.clear();
    h.tick(6_000);
    assert!(
        h.residents().contains(&"qwen36-fast"),
        "released, the request is placed"
    );
}

#[test]
fn a_pin_on_a_held_machine_is_not_acquired_and_a_held_pool_warms_nothing() {
    let mut h = Harness::new();
    h.held = machines(&["sp2"]);
    h.pins.insert(
        d("other"),
        Pin {
            holder: "op".into(),
            at: 0,
        },
    );
    h.preferences.insert(
        SPARKS.into(),
        Preference {
            warm_model: Some("qwen".into()),
            idle_override_secs: None,
        },
    );
    h.tick(0);
    h.tick(11 * MIN);
    assert!(
        h.residents().is_empty(),
        "nothing is placed on a pool with a held member"
    );
}

#[test]
fn a_pinned_resident_rehydrated_onto_a_held_machine_stays() {
    let mut h = Harness::with_loaded("qwen36-fast");
    h.pins.insert(
        d("qwen36-fast"),
        Pin {
            holder: "op".into(),
            at: 0,
        },
    );
    h.held = machines(&["sp1"]);
    h.tick(1_000);
    assert_eq!(
        h.residents(),
        ["qwen36-fast"],
        "a pin is never broken silently"
    );
}

#[test]
fn a_request_routes_around_a_held_machine() {
    use super::requests::choose_deployment_around;
    let catalog: BTreeMap<DeploymentId, Acquirable> = [
        acquirable("a-on-sp1", "m", &["sp1"], SPARKS),
        acquirable("b-on-sp2", "m", &["sp2"], SPARKS),
    ]
    .into_iter()
    .map(|a| (a.deployment.clone(), a))
    .collect();
    let none = BTreeMap::new();
    let choose = |held: &[&str]| {
        choose_deployment_around(
            &catalog,
            &none,
            &BTreeSet::new(),
            &machines(held),
            "m",
            None,
            None,
        )
    };
    assert_eq!(choose(&[]), Ok(d("a-on-sp1")));
    assert_eq!(choose(&["sp1"]), Ok(d("b-on-sp2")));
    assert_eq!(
        choose(&["sp1", "sp2"]),
        Ok(d("a-on-sp1")),
        "all held: it waits on one"
    );
}

#[test]
fn a_request_for_an_unloaded_model_acquires_it_and_asks_for_the_start() {
    let mut h = Harness::new();
    h.requests.push(request(1, "dsv4f-tp2", 1_000));
    let plan = h.tick(2_000);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
    assert!(matches!(
        h.state.residents[&d("dsv4f-tp2")].why,
        Why::Requested { request: 1, .. }
    ));
    assert_eq!(h.wait(1), &Wait::Starting);
    assert_eq!(plan.starts, [d("dsv4f-tp2")]);
    assert!(plan.stops.is_empty());
}
#[test]
fn a_request_waits_visibly_through_fit_load_and_ready() {
    let mut h = Harness::new();
    h.requests.push(request(1, "dsv4f-tp2", 0));
    h.tick(1_000);
    h.phases.insert(
        d("dsv4f-tp2"),
        Phase::Reserving {
            since_ms: 1_000,
            waiting_on: Some("memory: sp2 has 64.0 GiB free and needs 101.0 GiB".into()),
        },
    );
    let plan = h.tick(2_000);
    assert!(
        plan.starts.is_empty(),
        "reserving: the start is placement's to launch"
    );
    let Wait::Fitting { since, waiting_on } = h.wait(1) else {
        panic!("fitting: {:?}", h.wait(1));
    };
    assert_eq!(*since, 1_000);
    assert!(waiting_on
        .as_deref()
        .unwrap()
        .contains("sp2 has 64.0 GiB free"));

    h.phases.insert(d("dsv4f-tp2"), starting(3_000));
    h.tick(4_000);
    assert_eq!(
        h.wait(1),
        &Wait::Loading {
            since: 3_000,
            bound_at: 3_000 + 10 * MIN
        }
    );

    h.phases.insert(d("dsv4f-tp2"), healthy(5 * MIN));
    h.tick(6 * MIN);
    assert_eq!(h.state_of(1), &RequestState::Ready { at: 6 * MIN });
    assert_eq!(
        h.state.residents[&d("dsv4f-tp2")].healthy_since,
        Some(5 * MIN),
        "residency counts from the first healthy observation"
    );
}
#[test]
fn what_runs_unasked_is_adopted_and_an_unknown_deployment_is_left_alone() {
    let mut h = Harness::new();
    h.phases.insert(d("qwen36-fast"), healthy(0));
    let plan = h.tick(MIN);
    assert_eq!(h.residents(), ["qwen36-fast"], "found answering: adopted");
    assert_eq!(
        h.state.residents[&d("qwen36-fast")].healthy_since,
        Some(MIN),
        "its residency counts from the adoption"
    );
    assert!(plan.stops.is_empty() && plan.starts.is_empty());
    assert!(
        !h.state.residents.contains_key(&d("other")),
        "a deployment with no phase is unknown: never started or stopped on that account"
    );

    // Unknown again (its row is gone): it keeps its residency, and nothing
    // stops it.
    h.phases.remove(&d("qwen36-fast"));
    let plan = h.tick(2 * MIN);
    assert_eq!(
        h.state.residents[&d("qwen36-fast")].healthy_since,
        Some(MIN)
    );
    assert!(plan.stops.is_empty());
}
#[test]
fn a_resident_waits_for_what_placement_released_to_stop() {
    let mut h = Harness::with_loaded("qwen36-fast");
    h.requests.push(request(1, "dsv4f-tp2", 30 * MIN));
    let plan = h.tick(30 * MIN);
    assert_eq!(
        h.residents(),
        ["dsv4f-tp2"],
        "qwen36-fast was idle and gave way"
    );
    assert_eq!(
        h.left(),
        [("qwen36-fast", &Left::Displaced { by: d("dsv4f-tp2") })]
    );
    assert_eq!(plan.stops, [d("qwen36-fast")]);
    assert!(
        plan.starts.is_empty(),
        "not while sp1 still holds the other model"
    );
    assert_eq!(
        h.wait(1),
        &Wait::Unloading {
            deployments: vec![d("qwen36-fast")]
        }
    );

    h.phases
        .insert(d("qwen36-fast"), Phase::Stopped { since_ms: 31 * MIN });
    let plan = h.tick(31 * MIN);
    assert_eq!(plan.starts, [d("dsv4f-tp2")]);
    assert!(h.state.released.is_empty(), "stopped: done with");
}
#[test]
fn an_idle_resident_is_evicted_when_work_is_refused_its_room() {
    let mut h = Harness::with_loaded("dsv4f-tp2");
    h.refused(&["sp1"]);
    let plan = h.tick(30 * MIN);
    assert!(h.residents().is_empty());
    assert_eq!(
        h.left(),
        [(
            "dsv4f-tp2",
            &Left::Evicted {
                machines: vec!["sp1".into()]
            }
        )]
    );
    assert_eq!(plan.stops, [d("dsv4f-tp2")]);
}
#[test]
fn only_the_residents_on_the_refusing_machines_are_evicted() {
    let mut h = Harness::new();
    h.phases.insert(d("qwen36-fast"), healthy(0));
    h.phases.insert(d("other"), healthy(0));
    h.tick(0);
    h.refused(&["sp2"]);
    h.tick(30 * MIN);
    assert_eq!(h.residents(), ["qwen36-fast"], "sp1 refused nothing");
}
#[test]
fn a_model_requested_within_its_idle_window_stays_while_work_is_refused() {
    let mut h = Harness::with_loaded("dsv4f-tp2");
    h.requests
        .push(ready(request(1, "dsv4f-tp2", 25 * MIN), 25 * MIN));
    h.refused(&["sp1"]);
    h.tick(30 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
    h.refused(&["sp1"]);
    h.tick(35 * MIN);
    assert!(h.residents().is_empty(), "idle since 25m plus 10m");
}
#[test]
fn an_idle_model_stays_when_nothing_is_refused_its_room() {
    let mut h = Harness::with_loaded("dsv4f-tp2");
    h.activity.running = machines(&["sp1", "sp2"]);
    h.tick(60 * MIN);
    assert_eq!(
        h.residents(),
        ["dsv4f-tp2"],
        "batches beside it are no reason"
    );
}
#[test]
fn an_idle_resident_reads_the_same_evictable_instant_on_every_pass() {
    let mut h = Harness::with_loaded("dsv4f-tp2");
    let first = h.tick(30 * MIN).evictable_at[&d("dsv4f-tp2")];
    let second = h.tick(31 * MIN).evictable_at[&d("dsv4f-tp2")];
    assert_eq!(first, second, "nothing changed, so nothing is republished");
    assert!(
        first.is_some_and(|at| at <= 30 * MIN),
        "the hold that lapsed, not the pass's clock: {first:?}"
    );
}
#[test]
fn the_minimum_residency_holds_a_fresh_load_against_refusals() {
    let mut h = Harness::new();
    h.settings.insert(
        SPARKS.into(),
        EffectiveSettings {
            min_residency: Setting {
                secs: 1_200,
                origin: SettingOrigin::Operator,
            },
            ..ten_minutes()
        },
    );
    h.phases.insert(d("dsv4f-tp2"), healthy(0));
    h.tick(0);
    h.refused(&["sp1"]);
    h.tick(19 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
    let hold = h.last.as_ref().unwrap().holds[&d("dsv4f-tp2")]
        .clone()
        .unwrap();
    assert_eq!(hold.because, HoldCause::Residency);
    assert_eq!(hold.until, Some(20 * MIN));
    h.refused(&["sp1"]);
    h.tick(20 * MIN);
    assert!(h.residents().is_empty());
}
#[test]
fn a_load_in_progress_is_not_evicted() {
    let mut h = Harness::new();
    h.requests.push(request(1, "dsv4f-tp2", 0));
    h.tick(0);
    h.requests[0].state = RequestState::Cancelled { at: MIN };
    h.phases.insert(d("dsv4f-tp2"), starting(MIN));
    h.refused(&["sp1"]);
    h.tick(2 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"], "mid-load");
    h.phases.insert(d("dsv4f-tp2"), healthy(3 * MIN));
    h.refused(&["sp1"]);
    h.tick(12 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"], "inside its residency");
    h.refused(&["sp1"]);
    h.tick(13 * MIN);
    assert!(h.residents().is_empty());
}
#[test]
fn a_chosen_model_that_never_started_yields_at_once() {
    let mut h = Harness::new();
    h.requests.push(request(1, "dsv4f-tp2", 0));
    h.tick(0);
    h.requests[0].state = RequestState::Cancelled { at: 1 };
    h.refused(&["sp2"]);
    h.tick(2);
    assert!(h.residents().is_empty());
}
#[test]
fn a_model_still_waiting_to_fit_yields_at_once_with_no_request() {
    let mut h = Harness::new();
    h.requests.push(request(1, "dsv4f-tp2", 0));
    h.tick(0);
    h.phases.insert(d("dsv4f-tp2"), reserving(0));
    h.requests[0].state = RequestState::Cancelled { at: 1 };
    h.refused(&["sp1"]);
    let plan = h.tick(2);
    assert!(h.residents().is_empty(), "never loaded: nothing to protect");
    assert_eq!(
        plan.stops,
        [d("dsv4f-tp2")],
        "the stop from reserving sends nothing"
    );
}
#[test]
fn a_model_with_requests_waiting_on_it_is_never_evicted() {
    let mut h = Harness::new();
    h.requests.push(request(1, "dsv4f-tp2", 0));
    h.tick(0);
    // Never loaded, so nothing but the waiting request protects it.
    h.phases.insert(d("dsv4f-tp2"), reserving(0));
    h.refused(&["sp1"]);
    h.tick(5 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
    assert!(matches!(
        h.last.as_ref().unwrap().holds[&d("dsv4f-tp2")],
        Some(super::requests::Hold {
            because: HoldCause::Wanted { requests: 1 },
            ..
        })
    ));
}
fn with_warm(h: &mut Harness, model: &str) {
    h.preferences.insert(
        SPARKS.into(),
        Preference {
            warm_model: Some(model.into()),
            idle_override_secs: None,
        },
    );
}
#[test]
fn an_idle_pool_places_its_warm_model_after_its_idle_window() {
    let mut h = Harness::new();
    with_warm(&mut h, "deepseek");
    h.tick(0);
    h.tick(9 * MIN);
    assert!(h.residents().is_empty());
    let plan = h.tick(10 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
    assert_eq!(
        h.state.residents[&d("dsv4f-tp2")].why,
        Why::Warm { idle_since: 0 }
    );
    assert_eq!(plan.starts, [d("dsv4f-tp2")]);
}
#[test]
fn running_batches_and_room_refusals_restart_the_pool_idle_window() {
    let mut h = Harness::new();
    with_warm(&mut h, "deepseek");
    h.tick(0);
    h.activity.running = machines(&["sp2"]);
    h.tick(MIN);
    h.activity.running.clear();
    h.tick(10 * MIN);
    assert!(h.residents().is_empty(), "a batch ran a minute in");
    h.refused(&["sp1"]);
    h.tick(10 * MIN + 1);
    h.tick(20 * MIN);
    assert!(
        h.residents().is_empty(),
        "a refusal restarts the window too"
    );
    h.tick(20 * MIN + 1);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
}
#[test]
fn after_an_eviction_the_warm_model_returns_only_once_the_pool_is_idle() {
    let mut h = Harness::new();
    with_warm(&mut h, "deepseek");
    h.phases.insert(d("dsv4f-tp2"), healthy(0));
    h.tick(0);
    h.refused(&["sp1"]);
    h.tick(30 * MIN);
    assert!(h.residents().is_empty());
    h.activity.running = machines(&["sp1"]);
    h.tick(35 * MIN);
    h.activity.running.clear();
    h.tick(44 * MIN);
    assert!(h.residents().is_empty());
    h.tick(45 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
}
#[test]
fn an_idle_pool_replaces_an_idle_other_model_with_its_warm_model() {
    let mut h = Harness::with_loaded("qwen36-fast");
    with_warm(&mut h, "deepseek");
    h.tick(9 * MIN);
    assert_eq!(h.residents(), ["qwen36-fast"]);
    h.tick(10 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
    assert_eq!(
        h.left(),
        [("qwen36-fast", &Left::Displaced { by: d("dsv4f-tp2") })]
    );
}
#[test]
fn a_warm_model_that_fails_is_retried_once_a_window() {
    let mut h = Harness::new();
    with_warm(&mut h, "deepseek");
    h.tick(0);
    h.tick(10 * MIN);
    h.phases
        .insert(d("dsv4f-tp2"), failed(11 * MIN, "out of memory"));
    h.tick(11 * MIN);
    assert!(h.residents().is_empty());
    h.tick(20 * MIN);
    assert!(h.residents().is_empty(), "counted from the failure");
    h.tick(21 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
}
#[test]
fn a_pin_acquires_its_model_displaces_others_and_holds_against_refusals() {
    let mut h = Harness::with_loaded("qwen36-fast");
    h.requests.push(ready(request(1, "qwen36-fast", MIN), MIN));
    h.pins.insert(
        d("dsv4f-tp2"),
        Pin {
            holder: "operator".into(),
            at: 2 * MIN,
        },
    );
    h.tick(2 * MIN);
    assert_eq!(
        h.residents(),
        ["dsv4f-tp2"],
        "a pin wins over a recent request"
    );
    assert_eq!(
        h.state.residents[&d("dsv4f-tp2")].why,
        Why::Pinned {
            holder: "operator".into()
        }
    );
    h.phases.insert(d("dsv4f-tp2"), healthy(3 * MIN));
    h.refused(&["sp1", "sp2"]);
    h.tick(90 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"], "never idle");
    h.requests.push(request(2, "other", 91 * MIN));
    h.tick(91 * MIN);
}
#[test]
fn a_pinned_deployment_is_started_but_a_failure_since_the_pin_stands() {
    let mut h = Harness::new();
    h.phases
        .insert(d("dsv4f-tp2"), failed(MIN, "before the pin"));
    h.pins.insert(
        d("dsv4f-tp2"),
        Pin {
            holder: "operator".into(),
            at: 2 * MIN,
        },
    );
    let plan = h.tick(2 * MIN);
    assert_eq!(plan.starts, [d("dsv4f-tp2")]);
    h.phases
        .insert(d("dsv4f-tp2"), failed(3 * MIN, "since the pin"));
    h.requests.push(request(1, "dsv4f-tp2", 3 * MIN));
    let plan = h.tick(4 * MIN);
    assert!(plan.starts.is_empty(), "not retried while pinned");
    assert!(plan.stops.is_empty(), "and not released");
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
    assert!(
        matches!(h.state_of(1), RequestState::Failed { reason, .. } if reason.contains("since the pin"))
    );
}

/// A pin is a standing lease (tenet 1321): an engine that dies under a pinned
/// model that had come healthy is started again, and what waits on it waits
/// for the restart instead of failing. A load that then fails still stands.
#[test]
fn a_pinned_resident_whose_engine_dies_is_started_again() {
    let mut h = Harness::new();
    h.pins.insert(
        d("dsv4f-tp2"),
        Pin {
            holder: "operator".into(),
            at: 0,
        },
    );
    h.tick(0);
    h.phases.insert(d("dsv4f-tp2"), healthy(MIN));
    h.tick(2 * MIN);
    h.phases.insert(
        d("dsv4f-tp2"),
        died(3 * MIN, "it stopped answering its health check"),
    );
    h.requests.push(request(1, "dsv4f-tp2", 3 * MIN));
    let plan = h.tick(4 * MIN);
    assert_eq!(plan.starts, [d("dsv4f-tp2")]);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
    assert_eq!(h.state_of(1), &RequestState::Waiting);
    assert_eq!(h.wait(1), &Wait::Starting);
    let restart = h.state.residents[&d("dsv4f-tp2")]
        .restarted
        .clone()
        .expect("the restart is recorded");
    assert_eq!(
        (restart.at, restart.failed_at, restart.by),
        (4 * MIN, 3 * MIN, None)
    );
    assert!(
        h.state.residents[&d("dsv4f-tp2")].healthy_since.is_none(),
        "what comes back is a new load"
    );

    h.phases.insert(d("dsv4f-tp2"), starting(5 * MIN));
    assert!(h.tick(5 * MIN).starts.is_empty());
    h.phases
        .insert(d("dsv4f-tp2"), failed(6 * MIN, "out of memory"));
    let plan = h.tick(6 * MIN);
    assert!(plan.starts.is_empty(), "a failed load is not retried");
    assert!(
        matches!(h.state_of(1), RequestState::Failed { reason, .. } if reason.contains("out of memory"))
    );
}

/// The 12-05 incident: the orch's own machine rebooted under a pinned model,
/// so placement starts with an empty book, a pin from before, and an engine
/// that died after it had come healthy. It starts it again on its first pass.
#[test]
fn placement_starting_on_a_pinned_model_whose_engine_died_starts_it_again() {
    let mut h = Harness::new();
    h.pins.insert(
        d("dsv4f-tp2"),
        Pin {
            holder: "cairn://p/cairn/models".into(),
            at: 0,
        },
    );
    h.phases.insert(
        d("dsv4f-tp2"),
        died(10 * MIN, "it stopped answering its health check"),
    );
    h.requests.push(request(1, "dsv4f-tp2", 11 * MIN));
    let plan = h.tick(11 * MIN);
    assert_eq!(plan.starts, [d("dsv4f-tp2")]);
    assert_eq!(h.state_of(1), &RequestState::Waiting);
}

/// An engine that dies under a model nothing holds lets its machines go,
/// saying so, and the next request acquires it again.
#[test]
fn an_unheld_resident_whose_engine_dies_lets_its_machines_go() {
    let mut h = Harness::with_loaded("qwen36-fast");
    h.phases
        .insert(d("qwen36-fast"), died(MIN, "its engine is gone"));
    let plan = h.tick(MIN);
    assert!(h.residents().is_empty());
    assert!(plan.starts.is_empty());
    assert_eq!(
        h.left(),
        [(
            "qwen36-fast",
            &Left::Lost {
                reason: "its engine is gone".into()
            }
        )]
    );
    h.requests.push(request(1, "qwen36-fast", 2 * MIN));
    let plan = h.tick(2 * MIN);
    assert_eq!(plan.starts, [d("qwen36-fast")]);
}
#[test]
fn the_loaded_model_keeps_its_machines_until_its_idle_window_ends() {
    let mut h = Harness::with_loaded("dsv4f-tp2");
    h.requests
        .push(ready(request(1, "dsv4f-tp2", 20 * MIN), 20 * MIN));
    h.requests.push(request(2, "qwen36-fast", 21 * MIN));
    h.tick(21 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
    let Wait::Held { by } = h.wait(2) else {
        panic!("{:?}", h.wait(2));
    };
    assert_eq!(by[0].because, HoldCause::RecentRequest);
    assert_eq!(by[0].until, Some(30 * MIN));
    h.tick(30 * MIN);
    assert_eq!(h.residents(), ["qwen36-fast"]);
}
#[test]
fn queue_depth_does_not_move_a_model_off_its_machines() {
    let mut h = Harness::with_loaded("dsv4f-tp2");
    h.requests
        .push(ready(request(1, "dsv4f-tp2", 20 * MIN), 20 * MIN));
    for id in 2..12 {
        h.requests.push(request(id, "qwen36-fast", 21 * MIN));
    }
    h.tick(25 * MIN);
    assert_eq!(h.residents(), ["dsv4f-tp2"]);
}
#[test]
fn a_request_on_free_machines_joins_without_displacing_anything() {
    let mut h = Harness::with_loaded("qwen36-fast");
    h.requests.push(request(1, "other", MIN));
    let plan = h.tick(MIN);
    assert_eq!(h.residents(), ["other", "qwen36-fast"]);
    assert!(plan.departures.is_empty());
    assert_eq!(plan.starts, [d("other")]);
}
/// Each Spark with room for 100 GiB of models, and `sizes` (deployment,
/// GiB) as what each needs on each of its machines; a deployment the
/// catalog lacks is added on sp1.
fn sized(h: &mut Harness, sizes: &[(&str, u64)]) {
    for machine in ["sp1", "sp2"] {
        h.capacity.insert(machine.into(), 100 << 30);
    }
    for (id, gib) in sizes {
        h.catalog
            .entry(d(id))
            .or_insert_with(|| acquirable(id, id, &["sp1"], SPARKS));
        let machines = h.catalog[&d(id)].machines.clone();
        h.needs.insert(
            d(id),
            machines.into_iter().map(|m| (m, gib << 30)).collect(),
        );
    }
}
#[test]
fn models_that_fit_together_share_a_machine() {
    let mut h = Harness::with_loaded("qwen36-fast");
    sized(
        &mut h,
        &[("qwen36-fast", 30), ("inkling", 20), ("third", 40)],
    );
    h.requests.push(request(1, "inkling", MIN));
    let plan = h.tick(MIN);
    assert_eq!(h.residents(), ["inkling", "qwen36-fast"]);
    assert!(plan.departures.is_empty());
    assert_eq!(plan.starts, [d("inkling")]);
    assert_eq!(h.wait(1), &Wait::Starting);

    h.requests.push(request(2, "third", 2 * MIN));
    let plan = h.tick(2 * MIN);
    assert_eq!(
        h.residents(),
        ["inkling", "qwen36-fast", "third"],
        "90 GiB of 100"
    );
    assert!(plan.departures.is_empty());
}
#[test]
fn a_model_that_does_not_fit_displaces_only_the_idlest_that_makes_room() {
    let mut h = Harness::new();
    sized(&mut h, &[("qwen36-fast", 30), ("inkling", 30), ("big", 60)]);
    h.phases.insert(d("qwen36-fast"), healthy(0));
    h.phases.insert(d("inkling"), healthy(0));
    h.tick(0);
    // inkling answered last: qwen36-fast is the idler.
    h.requests.push(ready(request(1, "qwen36-fast", MIN), MIN));
    h.requests
        .push(ready(request(2, "inkling", 5 * MIN), 5 * MIN));
    h.requests.push(request(3, "big", 30 * MIN));
    let plan = h.tick(30 * MIN);
    assert_eq!(h.residents(), ["big", "inkling"], "60 + 30 of 100");
    assert_eq!(
        h.left(),
        [("qwen36-fast", &Left::Displaced { by: d("big") })]
    );
    assert_eq!(plan.stops, [d("qwen36-fast")]);
    assert!(
        plan.starts.is_empty(),
        "not while qwen36-fast still holds its room"
    );
    assert_eq!(
        h.wait(3),
        &Wait::Unloading {
            deployments: vec![d("qwen36-fast")]
        }
    );
    h.phases
        .insert(d("qwen36-fast"), Phase::Stopped { since_ms: 31 * MIN });
    assert_eq!(h.tick(31 * MIN).starts, [d("big")]);
}
#[test]
fn a_model_that_cannot_fit_displaces_nothing_and_waits_on_what_holds_its_room() {
    let mut h = Harness::new();
    sized(&mut h, &[("qwen36-fast", 30), ("inkling", 50), ("big", 60)]);
    h.phases.insert(d("qwen36-fast"), healthy(0));
    h.phases.insert(d("inkling"), healthy(0));
    h.tick(0);
    h.requests
        .push(ready(request(1, "inkling", 25 * MIN), 25 * MIN));
    h.requests.push(request(2, "big", 30 * MIN));
    let plan = h.tick(30 * MIN);
    assert_eq!(
        h.residents(),
        ["inkling", "qwen36-fast"],
        "the idle qwen36-fast going would leave 60 + 50 of 100: it stays"
    );
    assert!(plan.departures.is_empty());
    let Wait::Held { by } = h.wait(2) else {
        panic!("{:?}", h.wait(2));
    };
    assert_eq!(
        by.iter()
            .map(|hold| hold.deployment.as_str())
            .collect::<Vec<_>>(),
        ["inkling"]
    );
}
#[test]
fn a_model_whose_footprint_is_unknown_has_its_machines_to_itself() {
    let mut h = Harness::with_loaded("qwen36-fast");
    sized(&mut h, &[("inkling", 20)]);
    h.requests.push(request(1, "inkling", 30 * MIN));
    h.tick(30 * MIN);
    assert_eq!(h.residents(), ["inkling"], "qwen36-fast's need is unknown");
    assert_eq!(
        h.left(),
        [("qwen36-fast", &Left::Displaced { by: d("inkling") })]
    );
}
#[test]
fn work_refused_room_evicts_only_the_idlest_resident_there() {
    let mut h = Harness::new();
    sized(&mut h, &[("qwen36-fast", 30), ("inkling", 30)]);
    h.phases.insert(d("qwen36-fast"), healthy(0));
    h.phases.insert(d("inkling"), healthy(0));
    h.tick(0);
    h.requests
        .push(ready(request(1, "inkling", 5 * MIN), 5 * MIN));
    h.refused(&["sp1"]);
    h.tick(30 * MIN);
    assert_eq!(h.residents(), ["inkling"]);
    assert_eq!(
        h.left(),
        [(
            "qwen36-fast",
            &Left::Evicted {
                machines: vec!["sp1".into()]
            }
        )]
    );
    h.refused(&["sp1"]);
    h.tick(31 * MIN);
    assert!(h.residents().is_empty(), "refused again: the next goes");
}
#[test]
fn a_pin_displaces_only_what_it_does_not_fit_beside() {
    let mut h = Harness::with_loaded("qwen36-fast");
    sized(&mut h, &[("qwen36-fast", 30), ("inkling", 20), ("big", 75)]);
    let pin = |at| Pin {
        holder: "operator".into(),
        at,
    };
    h.pins.insert(d("inkling"), pin(MIN));
    h.tick(MIN);
    assert_eq!(h.residents(), ["inkling", "qwen36-fast"]);
    assert!(h.left().is_empty());

    h.pins.insert(d("big"), pin(2 * MIN));
    h.tick(2 * MIN);
    assert_eq!(
        h.residents(),
        ["big", "inkling"],
        "75 + 20 of 100 once the unpinned one goes, held or not"
    );
    assert_eq!(
        h.left(),
        [("qwen36-fast", &Left::Displaced { by: d("big") })]
    );
}
#[test]
fn an_earlier_request_keeps_its_machines_against_a_later_one() {
    let mut h = Harness::with_loaded("qwen36-fast");
    h.requests.push(ready(request(1, "qwen36-fast", MIN), MIN));
    // dsv4f-tp2 asks first and waits for qwen36-fast on sp1; other asks later
    // for sp2, which dsv4f-tp2 is owed.
    h.requests.push(request(2, "dsv4f-tp2", 2 * MIN));
    h.requests.push(request(3, "other", 3 * MIN));
    h.tick(3 * MIN);
    assert_eq!(h.residents(), ["qwen36-fast"]);
    assert_eq!(
        h.wait(3),
        &Wait::Queued {
            behind: 2,
            deployment: d("dsv4f-tp2")
        }
    );
    h.tick(11 * MIN);
    assert_eq!(
        h.residents(),
        ["dsv4f-tp2"],
        "the earlier request goes first"
    );
}
#[test]
fn a_load_past_its_bound_fails_its_requests_and_is_released() {
    let mut h = Harness::new();
    h.requests.push(request(1, "dsv4f-tp2", 0));
    h.tick(0);
    h.phases.insert(d("dsv4f-tp2"), starting(MIN));
    h.tick(2 * MIN);
    let plan = h.tick(11 * MIN);
    assert!(h.residents().is_empty());
    assert!(matches!(
        h.state_of(1),
        RequestState::Failed { reason, .. }
            if reason == "dsv4f-tp2 failed to load: it did not come healthy within the load bound of 10m (operator)"
    ));
    assert_eq!(plan.stops, [d("dsv4f-tp2")]);
}
#[test]
fn a_reported_failure_fails_the_attempt_but_an_old_one_does_not() {
    let mut h = Harness::new();
    h.phases.insert(d("dsv4f-tp2"), failed(0, "an old failure"));
    h.requests.push(request(1, "dsv4f-tp2", MIN));
    let plan = h.tick(MIN);
    assert_eq!(plan.starts, [d("dsv4f-tp2")], "failed before it was chosen");
    assert_eq!(h.state_of(1), &RequestState::Waiting);
    h.phases
        .insert(d("dsv4f-tp2"), failed(2 * MIN, "out of memory"));
    h.tick(2 * MIN);
    assert!(matches!(
        h.state_of(1),
        RequestState::Failed { reason, .. } if reason == "dsv4f-tp2 failed to load: out of memory"
    ));
}
#[test]
fn a_released_failure_is_stopped_again_only_after_a_minute() {
    let mut h = Harness::new();
    h.requests.push(request(1, "dsv4f-tp2", 0));
    h.tick(0);
    h.phases.insert(d("dsv4f-tp2"), failed(MIN, "crashed"));
    let plan = h.tick(MIN);
    assert!(plan.stops.is_empty());
    assert!(h.state.released.contains(&d("dsv4f-tp2")));
    let plan = h.tick(MIN + RESTOP_AFTER_MS);
    assert_eq!(plan.stops, [d("dsv4f-tp2")]);
}
#[test]
fn a_request_for_a_deployment_that_cannot_run_fails_naming_why() {
    let mut h = Harness::new();
    let unjoined = h.catalog.get_mut(&d("dsv4f-tp2")).unwrap();
    unjoined.pool = None;
    unjoined.refused = Some("no fast link joins sp1 and sp2, so they are not one pool".into());
    h.requests.push(request(1, "dsv4f-tp2", 0));
    h.tick(0);
    assert!(matches!(
        h.state_of(1),
        RequestState::Failed { reason, .. }
            if reason == "dsv4f-tp2 cannot run: no fast link joins sp1 and sp2, so they are not one pool"
    ));
    assert!(h.residents().is_empty());
}
#[test]
fn a_gang_must_lie_in_one_detected_pool_off_builds_only_machines() {
    let joined = [pool(&["sp1", "sp2"]), pool(&["fedora"]), pool(&["bbs"])];
    let catalog = super::rules::catalog(&inventory(), &joined, &BTreeMap::new());
    assert_eq!(catalog[&d("dsv4f-tp2")].pool, Some(SPARKS.into()));
    assert_eq!(
        catalog[&d("dsv4f-tp2")].model,
        "deepseek-ai/DeepSeek-V4-Flash"
    );
    assert_eq!(catalog[&d("embed-fedora")].pool, Some("fedora".into()));

    let reserved = super::rules::catalog(
        &inventory(),
        &joined,
        &BTreeMap::from([("sp1".into(), crate::fleet::MachineRole::ExplicitOnly)]),
    );
    assert_eq!(reserved[&d("dsv4f-tp2")].pool, None);
    assert!(reserved[&d("dsv4f-tp2")]
        .refused
        .as_deref()
        .is_some_and(|reason| reason.contains("sp1 is explicit only")));
    let mut warm = Harness::new();
    with_warm(&mut warm, "deepseek");
    warm.catalog = reserved;
    warm.tick(0);
    warm.tick(20 * MIN);
    assert!(warm.residents().is_empty());

    let unjoined = [pool(&["sp1"]), pool(&["sp2"]), pool(&["fedora"])];
    let catalog = super::rules::catalog(&inventory(), &unjoined, &BTreeMap::new());
    assert_eq!(
        catalog[&d("dsv4f-tp2")].pool,
        None,
        "an x2 profile on pools of one"
    );
}
#[test]
fn a_request_names_a_real_model_and_is_never_served_by_another() {
    let pools = [pool(&["sp1", "sp2"]), pool(&["fedora"]), pool(&["bbs"])];
    let catalog = super::rules::catalog(&inventory(), &pools, &BTreeMap::new());
    let none = BTreeMap::new();
    assert_eq!(
        choose_deployment(
            &catalog,
            &none,
            &BTreeSet::new(),
            "DEEPSEEK-AI/deepseek-v4-flash",
            None,
            None
        ),
        Ok(d("dsv4f-tp2")),
        "exact, case-insensitive"
    );
    for not_a_name in ["dsv4-flash", "deepseek-v4-flash", "dsv4f-tp2", "deepseek"] {
        assert!(
            choose_deployment(&catalog, &none, &BTreeSet::new(), not_a_name, None, None).is_err(),
            "{not_a_name}: an alias, a served name, an id or a partial name is not a model"
        );
    }
    // Two pools serve the embedder: an idle pool is preferred over one
    // already holding a model, then the lowest id; a named pool narrows it.
    assert_eq!(
        choose_deployment(
            &catalog,
            &none,
            &BTreeSet::new(),
            "Qwen/Qwen3-Embedding-4B",
            None,
            None
        ),
        Ok(d("embed-bbs"))
    );
    assert_eq!(
        choose_deployment(
            &catalog,
            &none,
            &BTreeSet::new(),
            "Qwen/Qwen3-Embedding-4B",
            None,
            Some(&"fedora".into())
        ),
        Ok(d("embed-fedora"))
    );
    let busy_bbs = BTreeMap::from([(
        d("other-on-bbs"),
        super::rules::Resident {
            deployment: d("other-on-bbs"),
            model: "x".into(),
            pool: "bbs".into(),
            machines: machines(&["bbs"]),
            chosen_at: 0,
            loading_since: None,
            healthy_since: Some(0),
            why: Why::Adopted,
            restarted: None,
        },
    )]);
    assert_eq!(
        choose_deployment(
            &catalog,
            &busy_bbs,
            &BTreeSet::new(),
            "Qwen/Qwen3-Embedding-4B",
            None,
            None
        ),
        Ok(d("embed-fedora"))
    );
}
/// A request made to serve a verb goes only to a deployment whose profile
/// serves it, whatever placement would otherwise prefer; when none does it
/// is refused naming what each serves.
#[test]
fn a_request_for_a_verb_goes_only_to_a_deployment_that_serves_it() {
    use cairn_models::types::catalog::VerbKind;
    let pools = [pool(&["sp1", "sp2"]), pool(&["fedora"]), pool(&["bbs"])];
    // The bbs profile uses registered embedding facts. The fedora profile
    // declares chat, and a third profile serves decisions via settings.
    let mut inventory = inventory();
    let embed = "Qwen/Qwen3-Embedding-4B";
    inventory.models.get_mut(embed).unwrap().facts.verbs = Some([VerbKind::Embed].into());

    let mut chat = inventory.profiles[&"embed".into()].clone();
    chat.id = "chat-declared".into();
    chat.verbs = Some([VerbKind::Complete, VerbKind::Session].into());
    let mut fedora = inventory.deployments[&d("embed-fedora")].clone();
    fedora.profile = chat.id.clone();
    inventory.insert_profile(chat);
    inventory.insert_deployment(fedora.clone());

    let mut decide = inventory.profiles[&"embed".into()].clone();
    decide.id = "decide-declared".into();
    fedora.id = "decide-fedora".into();
    fedora.profile = decide.id.clone();
    inventory.insert_profile(decide);
    inventory.insert_deployment(fedora);
    let mut catalog = super::rules::catalog(&inventory, &pools, &BTreeMap::new());
    super::overlay_catalog_verbs(
        &mut catalog,
        &inventory,
        &BTreeMap::from([(
            "decide-declared".into(),
            cairn_config::inference::InferenceProfileDeclaration {
                verbs: Some([VerbKind::Decide].into()),
                ..Default::default()
            },
        )]),
    );
    assert_eq!(
        catalog[&d("embed-fedora")].verbs,
        BTreeSet::from([VerbKind::Complete, VerbKind::Session])
    );
    assert_eq!(
        catalog[&d("embed-bbs")].verbs,
        BTreeSet::from([VerbKind::Embed])
    );

    // fedora resident would be preferred, but it only serves chat.
    let fedora_resident = BTreeMap::from([(
        d("embed-fedora"),
        super::rules::Resident {
            deployment: d("embed-fedora"),
            model: embed.into(),
            pool: "fedora".into(),
            machines: machines(&["fedora"]),
            chosen_at: 0,
            loading_since: None,
            healthy_since: Some(0),
            why: Why::Adopted,
            restarted: None,
        },
    )]);
    assert_eq!(
        choose_deployment(
            &catalog,
            &fedora_resident,
            &BTreeSet::new(),
            embed,
            Some(VerbKind::Embed),
            None
        ),
        Ok(d("embed-bbs"))
    );
    assert_eq!(
        choose_deployment(
            &catalog,
            &fedora_resident,
            &BTreeSet::new(),
            embed,
            Some(VerbKind::Session),
            None
        ),
        Ok(d("embed-fedora"))
    );
    assert_eq!(
        choose_deployment(
            &catalog,
            &fedora_resident,
            &BTreeSet::new(),
            embed,
            Some(VerbKind::Decide),
            None
        ),
        Ok(d("decide-fedora"))
    );
    // Narrowed to a pool whose deployments do not embed.
    choose_deployment(
        &catalog,
        &fedora_resident,
        &BTreeSet::new(),
        embed,
        Some(VerbKind::Embed),
        Some(&"fedora".into()),
    )
    .unwrap_err();
    // No deployment of the model serves the verb at all.
    choose_deployment(
        &catalog,
        &fedora_resident,
        &BTreeSet::new(),
        embed,
        Some(VerbKind::Image),
        None,
    )
    .unwrap_err();
}
/// A standby deployment serves its model only while none of the model's other
/// deployments can answer: the embedder's primary on bbs and its standby on
/// fedora. The standby has the lower id, so id order would pick it.
#[test]
fn a_standby_serves_only_while_the_primary_cannot_answer() {
    use super::rules::Resident;
    use cairn_models::types::catalog::VerbKind;
    const MODEL: &str = "nvidia/Nemotron-3-Embed-8B-BF16";
    const BBS: &str = "nemotron-on-bbs";
    const FEDORA: &str = "nemotron-a-standby-on-fedora";
    let embedder = |id: &str, machine: &str, standby: bool| {
        let mut acquirable = acquirable(id, MODEL, &[machine], machine);
        acquirable.verbs = BTreeSet::from([VerbKind::Embed]);
        acquirable.standby = standby;
        acquirable
    };
    let catalog: BTreeMap<DeploymentId, Acquirable> = [
        embedder(BBS, "bbs", false),
        embedder(FEDORA, "fedora", true),
        acquirable("other-on-bbs", "other", &["bbs"], "bbs"),
    ]
    .into_iter()
    .map(|a| (a.deployment.clone(), a))
    .collect();
    let resident = |id: &str, model: &str, machine: &str| {
        (
            d(id),
            Resident {
                deployment: d(id),
                model: model.into(),
                pool: machine.into(),
                machines: machines(&[machine]),
                chosen_at: 0,
                loading_since: None,
                healthy_since: Some(0),
                why: Why::Adopted,
                restarted: None,
            },
        )
    };
    let choose = |catalog: &BTreeMap<DeploymentId, Acquirable>,
                  residents: &BTreeMap<DeploymentId, Resident>,
                  stalled: &[&str]| {
        let stalled: BTreeSet<DeploymentId> = stalled.iter().map(|id| d(id)).collect();
        choose_deployment(
            catalog,
            residents,
            &stalled,
            MODEL,
            Some(VerbKind::Embed),
            None,
        )
    };
    let mut bbs_gone = catalog.clone();
    let gone = bbs_gone.get_mut(&d(BBS)).unwrap();
    gone.pool = None;
    gone.refused = Some("bbs is in no detected pool".into());

    // Both can answer: the primary.
    assert_eq!(choose(&catalog, &BTreeMap::new(), &[]), Ok(d(BBS)));
    // bbs is busy (another model holds its machine): the request waits for
    // bbs rather than moving.
    let bbs_busy = BTreeMap::from([resident("other-on-bbs", "other", "bbs")]);
    assert_eq!(choose(&catalog, &bbs_busy, &[]), Ok(d(BBS)));
    // bbs resident and healthy while its machine drops out of detection for
    // a moment: still bbs.
    let bbs_loaded = BTreeMap::from([resident(BBS, MODEL, "bbs")]);
    assert_eq!(choose(&bbs_gone, &bbs_loaded, &[]), Ok(d(BBS)));
    // bbs in no detected pool (a driver outage, a reboot): fedora.
    assert_eq!(choose(&bbs_gone, &BTreeMap::new(), &[]), Ok(d(FEDORA)));
    // bbs's engine died after it had been healthy (a reboot): placement
    // restarts it, but while its machine is away it answers nothing: fedora.
    let mut bbs_restarting = bbs_loaded.clone();
    bbs_restarting.get_mut(&d(BBS)).unwrap().healthy_since = None;
    assert_eq!(choose(&bbs_gone, &bbs_restarting, &[]), Ok(d(FEDORA)));
    // Its machine back, the restart is what the request waits for: bbs.
    assert_eq!(choose(&catalog, &bbs_restarting, &[]), Ok(d(BBS)));
    // bbs pinned and its load failed since the pin: resident and in its
    // pool, but not retried until started by hand, so fedora.
    assert_eq!(choose(&catalog, &bbs_loaded, &[BBS]), Ok(d(FEDORA)));
    // bbs back, fedora still loaded from the outage: the model returns to
    // bbs.
    let fedora_loaded = BTreeMap::from([resident(FEDORA, MODEL, "fedora")]);
    assert_eq!(choose(&catalog, &fedora_loaded, &[]), Ok(d(BBS)));
}
/// A load recorded before starts were split, or by an executor that does
/// not split them: `secs` to health, all of it unaccounted.
fn unsplit_load(secs: u64) -> LoadRow {
    LoadRow {
        timing: None,
        ..load(secs, 0)
    }
}
fn failed_load() -> LoadRow {
    LoadRow {
        healthy: false,
        load_ms: None,
        reason: Some("the start command exited 1".into()),
        timing: None,
        ..load(0, 0)
    }
}
/// The Sparks pool's windows with `history`, each deployment's loads newest
/// first as `load_history` reads them.
fn sparks_windows(history: &[(&str, Vec<LoadRow>)]) -> EffectiveSettings {
    let history = history
        .iter()
        .map(|(id, loads)| (d(id), loads.clone()))
        .collect();
    let key: PoolKey = SPARKS.into();
    super::pool_settings(
        &[pool(&["sp1", "sp2"])],
        &catalog(),
        &history,
        &BTreeMap::new(),
    )[&key]
}
fn measured(secs: u64) -> SettingOrigin {
    SettingOrigin::Measured(MeasuredLoad { secs })
}
/// The 11-02 bbs case: a first load of 3m 31s, then two of 12 s. The
/// windows follow the 12 s reload, down to their floors.
#[test]
fn a_pools_windows_follow_its_latest_load_not_its_slowest() {
    let windows = sparks_windows(&[("dsv4f-tp2", vec![load(12, 0), load(12, 0), load(211, 0)])]);
    assert_eq!(windows.idle.origin, measured(12));
    assert_eq!(
        (
            windows.idle.secs,
            windows.min_residency.secs,
            windows.load_bound.secs
        ),
        (15 * 60, 10 * 60, 5 * 60)
    );

    let failed_since = sparks_windows(&[("dsv4f-tp2", vec![failed_load(), load(12, 0)])]);
    assert_eq!(
        failed_since.idle.origin,
        measured(12),
        "a failed start measures nothing"
    );
}
/// A load that was never split measures nothing, however recent: legacy
/// rows keep the built-in windows rather than a startup total.
#[test]
fn a_pool_with_no_measured_engine_load_keeps_the_built_in_windows() {
    for history in [
        vec![],
        vec![("dsv4f-tp2", vec![failed_load()])],
        vec![("dsv4f-tp2", vec![unsplit_load(524)])],
    ] {
        let windows = sparks_windows(&history);
        assert_eq!(windows, EffectiveSettings::default());
    }
    let older = sparks_windows(&[("dsv4f-tp2", vec![unsplit_load(524), load(12, 0)])]);
    assert_eq!(
        older.idle.origin,
        measured(12),
        "an older split load still counts"
    );
}
/// Inkling-2-Mini's first load: 8m 44s to health, 8m 31s of it fetching
/// weights, 5 s of engine load. The windows derive from the 5 s, so all three
/// sit at their floors.
#[test]
fn a_first_load_that_downloaded_its_weights_counts_only_its_engine_load() {
    let windows = sparks_windows(&[("dsv4f-tp2", vec![load(5, 511 + 8)])]);
    assert_eq!(windows.idle.origin, measured(5));
    assert_eq!(
        (
            windows.idle.secs,
            windows.min_residency.secs,
            windows.load_bound.secs
        ),
        (15 * 60, 10 * 60, 5 * 60)
    );
    assert_eq!(
        windows.idle.to_string(),
        "15m (from the latest measured engine load of 5s)"
    );
}
/// One pool's windows cover reloading whichever model it holds: the slowest
/// of its deployments' latest loads.
#[test]
fn a_pool_takes_the_slowest_of_its_deployments_latest_loads() {
    let windows = sparks_windows(&[
        ("dsv4f-tp2", vec![load(300, 0), load(600, 0)]),
        ("qwen36-fast", vec![load(40, 0)]),
    ]);
    assert_eq!(windows.idle.origin, measured(300));
}
#[tokio::test(flavor = "multi_thread")]
async fn a_cached_catalog_reads_live_placement_and_phase_changes() {
    use cairn_db::turso::params;
    use cairn_models::interface::{ModelScope, Models};
    use cairn_models::types::catalog::{claude_models, ModelAvailability, ProviderModelCatalog};

    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    let mut discovered = claude_models().remove(0);
    discovered.id = "deepseek".into();
    discovered.model = "deepseek".into();
    discovered.canonical_slug = None;
    discovered.serves = Some(vec![cairn_models::types::catalog::ServedVerb {
        verb: cairn_models::types::catalog::Verb::Complete,
        wire: cairn_models::types::catalog::Wire::OpenAiChatCompletions,
    }]);
    let cached = ProviderModelCatalog {
        backend: "inference".into(),
        models: vec![discovered],
        options: vec![],
        refreshed_at: Some(42),
        error: None,
    };
    orch.seed_model_catalog_for_test(cached.clone());
    {
        let mut book = orch.fleet.models.book.lock().await;
        book.catalog = catalog();
        book.catalog.get_mut(&d("dsv4f-tp2")).unwrap().verbs = BTreeSet::from([
            cairn_models::types::catalog::VerbKind::Complete,
            cairn_models::types::catalog::VerbKind::Session,
        ]);
        book.pools = vec![pool(&["sp1", "sp2"])];
        book.settings.insert(
            SPARKS.into(),
            EffectiveSettings::derive(None, Some(MeasuredLoad { secs: 1211 })),
        );
        let resident = super::rules::Resident::chosen(
            &book.catalog[&d("dsv4f-tp2")],
            SPARKS.into(),
            Why::Adopted,
            1000,
        );
        book.state.residents.insert(d("dsv4f-tp2"), resident);
    }
    let read = || {
        let catalog = Models::catalog(&orch, &ModelScope::workspace()).unwrap();
        let provider = catalog
            .providers
            .iter()
            .find(|p| p.descriptor.key == "inference")
            .unwrap();
        assert_eq!(provider.models.as_ref().unwrap().refreshed_at, Some(42));
        provider.models.as_ref().unwrap().models[0]
            .availability
            .clone()
            .unwrap()
    };
    for (phase, expected) in [
        (
            Phase::Healthy {
                since_ms: 1000,
                load_ms: None,
            },
            ModelAvailability::Loaded {
                pool: SPARKS.into(),
            },
        ),
        (
            Phase::Stopped { since_ms: 2000 },
            ModelAvailability::Loadable {
                pool: SPARKS.into(),
                expected_load_ms: Some(1211000),
            },
        ),
    ] {
        orch.db
            .local
            .execute(
                "INSERT OR REPLACE INTO inference_deployment_state
                (deployment_id, phase_json, command_id, updated_at) VALUES (?1, ?2, NULL, 1)",
                params!["dsv4f-tp2", serde_json::to_string(&phase).unwrap()],
            )
            .await
            .unwrap();
        assert_eq!(read(), expected);
        let raw = orch.get_model_catalog();
        assert_eq!(raw[0].models[0].availability, Some(expected));
    }
    {
        let mut book = orch.fleet.models.book.lock().await;
        book.state.residents.clear();
        let mut fast = acquirable("z-fast", "deepseek", &["fast"], "fast");
        fast.verbs = book.catalog[&d("dsv4f-tp2")].verbs.clone();
        book.catalog.insert(d("z-fast"), fast);
        book.pools.push(pool(&["fast"]));
        book.settings.insert(
            "fast".into(),
            EffectiveSettings::derive(None, Some(MeasuredLoad { secs: 10 })),
        );
    }
    // Placement chooses the earlier deployment id, not the shortest load estimate.
    assert_eq!(
        read(),
        ModelAvailability::Loadable {
            pool: SPARKS.into(),
            expected_load_ms: Some(1211000),
        }
    );
    // A read must not write its availability back to the discovery cache.
    assert_eq!(orch.cached_model_catalog_for_test("inference"), cached);
    orch.fleet.models.book.lock().await.pools.clear();
    let catalog = Models::catalog(&orch, &ModelScope::workspace()).unwrap();
    assert!(catalog
        .providers
        .iter()
        .find(|p| p.descriptor.key == "inference")
        .unwrap()
        .models
        .as_ref()
        .unwrap()
        .models
        .is_empty());
}

/// A trial engine whose admission is withdrawn (its profile edited) is still
/// resident until the sweep stops it, and in that window an ordinary request
/// for its model must not be served by it.
#[test]
fn a_trial_resident_stays_reserved_after_its_admission_is_withdrawn() {
    use super::requests::choose_deployment;
    use super::rules::{catalog as catalog_of, Resident};
    use crate::orchestrator::inference_generate::promotion::tests::{generation, owned};
    use crate::orchestrator::inference_generate::promotion::Gate;
    use crate::orchestrator::inference_generate::trial::tests::verification;
    use cairn_inference::{Deployment, InferenceProfile, Inventory};

    const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let draft: InferenceProfile = serde_yaml::from_str(&format!(
        r#"
id: d
model:
  name: chat/Model
  weights: [{{repo: chat/Model, revision: abc, path: m.gguf, sha256: {SHA}}}]
servedName: chat/Model
engine:
  kind: container
  image: "ghcr.io/ggml-org/llama.cpp@sha256:{SHA}"
  server: llamaCpp
  args: [-m, "{{weights}}"]
requirements: {{machines: 1}}
"#
    ))
    .unwrap();
    let trial: Deployment = serde_yaml::from_str(
        "{id: verify-d-box, profile: d, machines: [box], head: box, apiPort: 8090, apiPath: /v1, healthPath: /v1/models}",
    )
    .unwrap();
    let row = owned(&draft, 1);
    let mut awaiting = generation(&row, Some("v"));
    awaiting.profile_confirmed_at = None;
    let mut pass = verification("v", "verify-d-box", &draft);
    pass.generation_id = Some("g".into());
    let gate = Gate::of(
        [(row.profile.clone(), row.clone())].into(),
        vec![awaiting],
        vec![pass],
    );
    let pools = [Pool::of_one("box")];
    let gated = |profile: &InferenceProfile| {
        let mut inventory = Inventory::default();
        inventory.insert_profile(profile.clone());
        inventory.insert_deployment(trial.clone());
        let mut catalog = catalog_of(&inventory, &pools, &BTreeMap::new());
        super::gate_catalog(&gate, &inventory, &mut catalog);
        catalog
    };
    let admitted = gated(&draft);
    let id = d("verify-d-box");
    assert_eq!(admitted[&id].reserved_for.as_deref(), Some("trial:g"));
    let residents = BTreeMap::from([(
        id.clone(),
        Resident::chosen(&admitted[&id], "box".into(), Why::Adopted, 0),
    )]);

    let mut edited = draft.clone();
    edited.served_name = "chat/Other".into();
    for catalog in [admitted, gated(&edited)] {
        assert!(
            choose_deployment(
                &super::open_to(catalog.clone(), "run:1"),
                &residents,
                &BTreeSet::new(),
                "chat/Model",
                None,
                None
            )
            .is_err(),
            "another requester never reaches the draft"
        );
        assert_eq!(
            choose_deployment(
                &super::open_to(catalog, "trial:g"),
                &residents,
                &BTreeSet::new(),
                "chat/Model",
                None,
                None
            ),
            Ok(id.clone())
        );
    }
}
