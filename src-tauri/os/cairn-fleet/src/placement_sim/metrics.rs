use super::engine::TraceRun;
use cairn_common::executor_protocol::PlacementWorkClass;
use cairn_common::wire_vocabulary::CellPriority;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GateFailure {
    pub id: String,
    pub scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    pub observed: f64,
    pub limit: f64,
    pub detail: String,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Metrics {
    pub priority_weighted_queue_wait_ms: f64,
    pub interactive_p50_wait_ms: f64,
    pub interactive_p95_wait_ms: f64,
    pub interactive_max_wait_ms: u64,
    pub check_p50_completion_ms: f64,
    pub check_p95_completion_ms: f64,
    pub admission_violations: u64,
    pub admission_violations_by_kind: BTreeMap<String, u64>,
    pub horizon_expirations: u64,
    pub horizon_expirations_by_class: BTreeMap<String, u64>,
    pub horizon_expiration_delta_by_class: BTreeMap<String, f64>,
    pub max_starvation_ms: u64,
    pub max_starvation_by_class: BTreeMap<String, u64>,
    pub wait_p95_by_class: BTreeMap<String, f64>,
    pub imputed_service_time_share: f64,
    pub imputed_placements: u64,
    pub unsupported_share: f64,
    pub primary_imputation_x1_0: f64,
    pub primary_imputation_x2_0: f64,
    pub fleet_utilization: f64,
    pub shared_memory_refusals: u64,
    pub headroom_holds_lost: u64,
    pub headroom_reasks: u64,
    pub offers_refused_at_delivery: u64,
    pub offers_refused_at_delivery_by_class: BTreeMap<String, u64>,
    pub grouped_host_busy_seconds: f64,
    pub dispatcher_cpu_us_per_decision: f64,
    pub memory_safety_starts: u64,
    pub memory_safety_starts_by_class: BTreeMap<String, u64>,
    pub memory_safety_regressions: u64,
    pub memory_safety_regressions_by_class: BTreeMap<String, u64>,
    pub memory_safety_regression_delta: f64,
    pub memory_safety_regression_delta_by_class: BTreeMap<String, f64>,
    pub completed_entries: u64,
    pub completed_entries_by_class: BTreeMap<String, u64>,
    pub completion_shortfall_delta: f64,
    pub completion_shortfall_delta_by_class: BTreeMap<String, f64>,
}
pub fn work_classes() -> impl Iterator<Item = &'static str> {
    PlacementWorkClass::ALL
        .into_iter()
        .map(PlacementWorkClass::as_str)
}
pub fn priority_name(p: CellPriority) -> &'static str {
    match p {
        CellPriority::AgentInteractive => "agentInteractive",
        CellPriority::WriteCheck => "writeCheck",
        CellPriority::ReviewCheck => "reviewCheck",
    }
}
fn weight(p: CellPriority) -> f64 {
    match p {
        CellPriority::AgentInteractive => 4.0,
        CellPriority::WriteCheck => 2.0,
        CellPriority::ReviewCheck => 1.0,
    }
}
fn quantile(mut v: Vec<u64>, p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_unstable();
    v[((v.len() as f64 * p).ceil() as usize).saturating_sub(1)] as f64
}
pub fn measure(runs: &[TraceRun]) -> Metrics {
    let mut m = Metrics::default();
    let (mut weighted, mut weights) = (0.0, 0.0);
    let (mut interactive, mut checks) = (Vec::new(), Vec::new());
    let mut waits: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    let (mut service, mut imputed, mut busy, mut capacity) = (0_u128, 0_u128, 0_u128, 0_u128);
    let (mut placements, mut unsupported, mut decisions) = (0_u64, 0_u64, 0_usize);
    let mut cpu = 0.0;
    for r in runs {
        for e in &r.entries {
            let wait = e
                .first_start_ms
                .unwrap_or(e.exit_ms)
                .saturating_sub(e.waiting_since_ms);
            weighted += weight(e.priority) * wait as f64;
            weights += weight(e.priority);
            let class = priority_name(e.priority).to_string();
            waits.entry(class.clone()).or_default().push(wait);
            let maximum = m.max_starvation_by_class.entry(class).or_default();
            *maximum = (*maximum).max(wait);
            m.max_starvation_ms = m.max_starvation_ms.max(wait);
            if e.priority == CellPriority::AgentInteractive {
                interactive.push(wait)
            } else if e.completed {
                checks.push(e.exit_ms.saturating_sub(e.waiting_since_ms))
            }
            if e.expired {
                m.horizon_expirations += 1;
                *m.horizon_expirations_by_class
                    .entry(format!(
                        "{}/{}",
                        priority_name(e.priority),
                        e.mobility.as_str()
                    ))
                    .or_default() += 1;
            }
            if e.completed {
                m.completed_entries += 1;
                *m.completed_entries_by_class
                    .entry(e.work_class.as_str().to_owned())
                    .or_default() += 1;
            }
        }
        m.memory_safety_starts += r.memory_safety_starts;
        m.memory_safety_regressions += r.memory_safety_regressions;
        m.offers_refused_at_delivery += r.offers_refused_at_delivery;
        for (total, raw) in [
            (
                &mut m.offers_refused_at_delivery_by_class,
                &r.offers_refused_at_delivery_by_class,
            ),
            (
                &mut m.memory_safety_starts_by_class,
                &r.memory_safety_starts_by_class,
            ),
            (
                &mut m.memory_safety_regressions_by_class,
                &r.memory_safety_regressions_by_class,
            ),
        ] {
            for (class, n) in raw {
                *total.entry(class.clone()).or_default() += n;
            }
        }
        for entry in &r.seeded_entries {
            if entry.expired {
                m.horizon_expirations += 1;
                *m.horizon_expirations_by_class
                    .entry(format!(
                        "{}/{}",
                        priority_name(entry.priority),
                        entry.mobility.as_str()
                    ))
                    .or_default() += 1;
            }
        }
        for (kind, count) in &r.violations {
            *m.admission_violations_by_kind
                .entry(
                    kind.strip_prefix("admission_violation:")
                        .unwrap_or(kind)
                        .to_owned(),
                )
                .or_default() += count;
            m.admission_violations += count;
        }
        for p in &r.placements {
            placements += 1;
            service += u128::from(p.service_ms);
            if p.imputed {
                m.imputed_placements += 1;
                imputed += u128::from(p.service_ms);
            }
            unsupported += u64::from(p.unsupported_reason.is_some());
        }
        m.shared_memory_refusals += r.shared_memory_refusals;
        m.headroom_holds_lost += r.headroom_holds_lost;
        m.headroom_reasks += r.headroom_reasks;
        m.grouped_host_busy_seconds += r.grouped_host_busy_ms as f64 / 1000.0;
        busy += r.busy_core_ms;
        capacity += r.capacity_core_ms;
        cpu += r.dispatcher_cpu_us.iter().sum::<f64>();
        decisions += r.dispatcher_cpu_us.len();
    }
    m.priority_weighted_queue_wait_ms = if weights > 0.0 {
        weighted / weights
    } else {
        0.0
    };
    m.interactive_p50_wait_ms = quantile(interactive.clone(), 0.5);
    m.interactive_p95_wait_ms = quantile(interactive.clone(), 0.95);
    m.interactive_max_wait_ms = interactive.into_iter().max().unwrap_or(0);
    m.check_p50_completion_ms = quantile(checks.clone(), 0.5);
    m.check_p95_completion_ms = quantile(checks, 0.95);
    m.wait_p95_by_class = waits
        .into_iter()
        .map(|(k, v)| (k, quantile(v, 0.95)))
        .collect();
    m.imputed_service_time_share = if service > 0 {
        imputed as f64 / service as f64
    } else {
        0.0
    };
    m.unsupported_share = if placements > 0 {
        unsupported as f64 / placements as f64
    } else {
        0.0
    };
    m.fleet_utilization = if capacity > 0 {
        busy as f64 / capacity as f64
    } else {
        0.0
    };
    m.dispatcher_cpu_us_per_decision = if decisions > 0 {
        cpu / decisions as f64
    } else {
        0.0
    };
    m
}
pub fn gates(
    m: &Metrics,
    base: &Metrics,
    bounds: &BTreeMap<String, u64>,
    trace: Option<&str>,
) -> Vec<GateFailure> {
    let mut failures = Vec::new();
    let mut add = |id: String, observed: f64, limit: f64, detail: &str| {
        failures.push(GateFailure {
            id,
            scope: "aggregate".into(),
            trace_id: trace.map(str::to_owned),
            observed,
            limit,
            detail: detail.into(),
        });
    };
    for (kind, n) in &m.admission_violations_by_kind {
        if *n > 0 {
            let kind = kind.strip_prefix("admission_violation:").unwrap_or(kind);
            add(
                format!("admission_violation:{kind}"),
                *n as f64,
                0.0,
                "Independent admission audit",
            );
        }
    }
    for (class, n) in &m.horizon_expirations_by_class {
        let baseline = *base.horizon_expirations_by_class.get(class).unwrap_or(&0);
        if *n > baseline {
            add(
                format!("horizon_expirations_increase:{class}"),
                *n as f64 - baseline as f64,
                0.0,
                "Expiration increase over integrity-checked split baseline",
            );
        }
    }
    for (class, n) in &m.max_starvation_by_class {
        if let Some(limit) = bounds.get(class) {
            if n > limit {
                add(
                    format!("starvation_bound:{class}"),
                    *n as f64,
                    *limit as f64,
                    "Absolute tuning-frozen bound",
                );
            }
        }
    }
    for ((gate, _), (total, by_class)) in BASELINE_GATES.into_iter().zip(baseline_deltas(m, base)) {
        let detail = "Increase over the same seed's integrity-checked split baseline";
        if total > 0.0 {
            add(gate.into(), total, 0.0, detail);
        }
        for (class, delta) in by_class {
            if delta > 0.0 {
                add(format!("{gate}:{class}"), delta, 0.0, detail);
            }
        }
    }
    failures
}
const BASELINE_GATES: [(&str, &str); 2] = [
    (
        "memory_safety_regression_increase",
        "memory_safety_regression_delta",
    ),
    (
        "completion_shortfall_increase",
        "completion_shortfall_delta",
    ),
];
fn baseline_deltas(m: &Metrics, base: &Metrics) -> [(f64, BTreeMap<String, f64>); 2] {
    fn difference(
        (left, left_by): (u64, &BTreeMap<String, u64>),
        (right, right_by): (u64, &BTreeMap<String, u64>),
    ) -> (f64, BTreeMap<String, f64>) {
        let count = |by: &BTreeMap<String, u64>, class| *by.get(class).unwrap_or(&0) as f64;
        let by_class = work_classes()
            .map(|class| {
                (
                    class.to_owned(),
                    count(left_by, class) - count(right_by, class),
                )
            })
            .collect();
        (left as f64 - right as f64, by_class)
    }
    [
        difference(
            (
                m.memory_safety_regressions,
                &m.memory_safety_regressions_by_class,
            ),
            (
                base.memory_safety_regressions,
                &base.memory_safety_regressions_by_class,
            ),
        ),
        difference(
            (base.completed_entries, &base.completed_entries_by_class),
            (m.completed_entries, &m.completed_entries_by_class),
        ),
    ]
}
pub fn gate_definitions(bounds: &BTreeMap<String, u64>) -> Vec<serde_json::Value> {
    let mut gates = Vec::new();
    for kind in ADMISSION_KINDS {
        gates.push(serde_json::json!({"id":format!("admission_violation:{kind}"),"metric":format!("admission_violations.{kind}"),"scope":"aggregate","op":"==","limit":0}));
    }
    for priority in PRIORITIES {
        for mobility in MOBILITIES {
            let class = format!("{priority}/{mobility}");
            gates.push(serde_json::json!({"id":format!("horizon_expirations_increase:{class}"),"metric":format!("horizon_expiration_delta.{class}"),"scope":"aggregate","op":"<=","limit":0}));
        }
        gates.push(serde_json::json!({"id":format!("starvation_bound:{priority}"),"metric":format!("max_starvation_ms.{priority}"),"scope":"aggregate","op":"<=","limit":bounds.get(priority).copied().unwrap_or(0)}));
    }
    for (gate, metric) in BASELINE_GATES {
        gates.push(
            serde_json::json!({"id":gate,"metric":metric,"scope":"aggregate","op":"<=","limit":0}),
        );
        for class in work_classes() {
            gates.push(serde_json::json!({"id":format!("{gate}:{class}"),"metric":format!("{metric}.{class}"),"scope":"aggregate","op":"<=","limit":0}));
        }
    }
    gates
}
pub fn starvation_bounds(m: &Metrics) -> BTreeMap<String, u64> {
    ["reviewCheck", "writeCheck", "agentInteractive"]
        .into_iter()
        .map(|class| {
            let maximum = u128::from(*m.max_starvation_by_class.get(class).unwrap_or(&0));
            (
                class.to_string(),
                ((maximum * 3).div_ceil(2000) * 1000).min(u128::from(u64::MAX)) as u64,
            )
        })
        .collect()
}

pub const PRIORITIES: [&str; 3] = ["reviewCheck", "writeCheck", "agentInteractive"];
pub const MOBILITIES: [&str; 2] = ["pinnedOrColocated", "spillEligible"];
pub const ADMISSION_KINDS: [&str; 24] = [
    "process_fit",
    "unannounced_offer",
    "candidate_set",
    "role",
    "pin",
    "selector",
    "mobility",
    "verdict_platform",
    "peer_features",
    "detached",
    "away",
    "drain",
    "compile_slots",
    "cores",
    "memory_budget",
    "shared_memory",
    "disk_budget",
    "memory",
    "disk",
    "pressure",
    "closure",
    "provisioning",
    "stranded",
    "early_expiration",
];
const WORK_CLASS_MAPS: [&str; 6] = [
    "offers_refused_at_delivery",
    "memory_safety_starts",
    "memory_safety_regressions",
    "memory_safety_regression_delta",
    "completed_entries",
    "completion_shortfall_delta",
];
const MAP_PREFIXES: [(&str, &str); 11] = [
    (
        "offers_refused_at_delivery_by_class",
        "offers_refused_at_delivery",
    ),
    ("memory_safety_starts_by_class", "memory_safety_starts"),
    (
        "memory_safety_regressions_by_class",
        "memory_safety_regressions",
    ),
    (
        "memory_safety_regression_delta_by_class",
        "memory_safety_regression_delta",
    ),
    ("completed_entries_by_class", "completed_entries"),
    (
        "completion_shortfall_delta_by_class",
        "completion_shortfall_delta",
    ),
    ("admission_violations_by_kind", "admission_violations"),
    ("horizon_expirations_by_class", "horizon_expirations"),
    (
        "horizon_expiration_delta_by_class",
        "horizon_expiration_delta",
    ),
    ("max_starvation_by_class", "max_starvation_ms"),
    ("wait_p95_by_class", "wait_p95_ms"),
];
pub fn set_baseline_deltas(metrics: &mut Metrics, baseline: &Metrics) {
    let [(regressions, regressions_by_class), (shortfall, shortfall_by_class)] =
        baseline_deltas(metrics, baseline);
    metrics.memory_safety_regression_delta = regressions;
    metrics.memory_safety_regression_delta_by_class = regressions_by_class;
    metrics.completion_shortfall_delta = shortfall;
    metrics.completion_shortfall_delta_by_class = shortfall_by_class;
    for priority in PRIORITIES {
        for mobility in MOBILITIES {
            let class = format!("{priority}/{mobility}");
            let count = *metrics
                .horizon_expirations_by_class
                .get(&class)
                .unwrap_or(&0);
            let base = *baseline
                .horizon_expirations_by_class
                .get(&class)
                .unwrap_or(&0);
            metrics
                .horizon_expiration_delta_by_class
                .insert(class, count as f64 - base as f64);
        }
    }
}
pub fn flat(metrics: &Metrics) -> Result<BTreeMap<String, serde_json::Value>, String> {
    let value = serde_json::to_value(metrics).map_err(|e| e.to_string())?;
    let mut output = BTreeMap::new();
    for (name, value) in value.as_object().ok_or("metrics object absent")? {
        if let Some((_, prefix)) = MAP_PREFIXES.iter().find(|(field, _)| *field == name) {
            for (key, number) in value.as_object().ok_or("metric map absent")? {
                if !number.as_f64().is_some_and(f64::is_finite) {
                    return Err("non-finite metric leaf".into());
                }
                output.insert(format!("{prefix}.{key}"), number.clone());
            }
        } else {
            if !value.as_f64().is_some_and(f64::is_finite) {
                return Err("non-finite scalar metric".into());
            }
            output.insert(name.clone(), value.clone());
        }
    }
    for kind in ADMISSION_KINDS {
        output
            .entry(format!("admission_violations.{kind}"))
            .or_insert(serde_json::json!(0));
    }
    for priority in PRIORITIES {
        output
            .entry(format!("max_starvation_ms.{priority}"))
            .or_insert(serde_json::json!(0));
        output
            .entry(format!("wait_p95_ms.{priority}"))
            .or_insert(serde_json::json!(0));
        for mobility in MOBILITIES {
            for prefix in ["horizon_expirations", "horizon_expiration_delta"] {
                output
                    .entry(format!("{prefix}.{priority}/{mobility}"))
                    .or_insert(serde_json::json!(0));
            }
        }
    }
    for prefix in WORK_CLASS_MAPS {
        for class in work_classes() {
            output
                .entry(format!("{prefix}.{class}"))
                .or_insert(serde_json::json!(0));
        }
    }
    Ok(output)
}
pub fn serialize_wire<S: serde::Serializer>(
    metrics: &Metrics,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    flat(metrics)
        .map_err(serde::ser::Error::custom)?
        .serialize(serializer)
}
pub fn deserialize_wire<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Metrics, D::Error> {
    let mut wire = BTreeMap::<String, serde_json::Value>::deserialize(deserializer)?;
    for prefix in WORK_CLASS_MAPS {
        for retired in ["mergeQueue", "MergeQueue"] {
            let Some(old) = wire.remove(&format!("{prefix}.{retired}")) else {
                continue;
            };
            let review = format!("{prefix}.{}", PlacementWorkClass::ReviewChecks.as_str());
            let current = wire
                .get_mut(&review)
                .ok_or_else(|| serde::de::Error::custom(format!("missing metric {review}")))?;
            *current = if matches!(
                prefix,
                "memory_safety_regression_delta" | "completion_shortfall_delta"
            ) {
                current
                    .as_f64()
                    .zip(old.as_f64())
                    .and_then(|(a, b)| serde_json::Number::from_f64(a + b))
            } else {
                current
                    .as_u64()
                    .zip(old.as_u64())
                    .and_then(|(a, b)| a.checked_add(b))
                    .map(serde_json::Number::from)
            }
            .map(serde_json::Value::Number)
            .ok_or_else(|| {
                serde::de::Error::custom(format!("invalid legacy metric {prefix}.{retired}"))
            })?;
        }
    }
    if let Some(missing) = flat(&Metrics::default())
        .map_err(serde::de::Error::custom)?
        .into_keys()
        .find(|name| !wire.contains_key(name))
    {
        return Err(serde::de::Error::custom(format!(
            "missing metric {missing}"
        )));
    }
    let mut rich = serde_json::to_value(Metrics::default()).map_err(serde::de::Error::custom)?;
    for (name, number) in wire {
        if !number.as_f64().is_some_and(f64::is_finite) {
            return Err(serde::de::Error::custom("non-finite metric"));
        }
        if let Some((prefix, key)) = name.split_once('.') {
            let field = MAP_PREFIXES
                .iter()
                .find(|(_, wire)| *wire == prefix)
                .map(|(field, _)| *field)
                .ok_or_else(|| serde::de::Error::custom("unknown metric prefix"))?;
            rich[field]
                .as_object_mut()
                .ok_or_else(|| serde::de::Error::custom("invalid metric map"))?
                .insert(key.into(), number);
        } else {
            if !rich.as_object().is_some_and(|o| o.contains_key(&name)) {
                return Err(serde::de::Error::custom("unknown metric"));
            }
            rich[name] = number;
        }
    }
    serde_json::from_value(rich).map_err(serde::de::Error::custom)
}
