//! Offline, split-isolated placement research. The CLI never selects a policy.
//!
//! A frozen split is one self-contained file, `<split>.frozen.jsonl`: the verbatim extracted
//! corpus JSONL followed by exactly one compact [`Baseline`] line. Three digests describe it:
//! `corpora.<split>.sha256` is the plain byte SHA-256 of the whole file (what the evaluator
//! snapshots and hashes, and what a returned envelope reports as `corpus_sha256`);
//! `domain.baseline_digests.<split>_sha256` is the SHA-256 of the Baseline line's bytes; and the
//! raw corpus digest, the SHA-256 of the corpus prefix, is what the Baseline and its embedded
//! results record, so the file never has to contain its own digest.
//!
//! `run` reads nothing but that file. Every piece of policy it scores under (seeds, starvation
//! bounds, unsupported-share ceiling, and the weight and imputation constants it checks) is the
//! Baseline's [`Policy`]. The evaluator's whole-file digest check against its external frozen
//! manifest is the trust root, and it re-enforces the hard gates from that manifest itself. So a
//! baseline checkout or a candidate branched from the frozen base scores correctly while its
//! in-tree registration is still the unfrozen template; only `freeze` reads that template.
mod audit;
pub mod corpus;
pub mod engine;
pub mod extract;
pub mod metrics;
pub mod protocol_era;
#[cfg(test)]
mod replay_dump;
mod sanitize;
pub mod service;

use corpus::{Corpus, Split};
use engine::TraceRun;
use metrics::{GateFailure, Metrics};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};

/// The checked-in, unfrozen registration template, which `freeze` resolves against the
/// production worktree it runs in. `run` never reads it.
const REGISTRATION: &str = "bench/execution-placement/preregistration.json";
/// Mirrors the weights `metrics` applies, which are code rather than data.
const PRIORITY_WEIGHTS: [(&str, u64); 3] = [
    ("reviewCheck", 1),
    ("writeCheck", 2),
    ("agentInteractive", 4),
];
#[cfg(test)]
const MANIFEST: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../bench/execution-placement/preregistration.json"
);
fn registration() -> Result<Value, String> {
    read_json(
        &std::env::current_dir()
            .map_err(|e| e.to_string())?
            .join(REGISTRATION),
    )
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraceResult {
    pub trace_id: String,
    pub split: Split,
    pub primary: f64,
    pub gates_passed: bool,
    #[serde(
        serialize_with = "metrics::serialize_wire",
        deserialize_with = "metrics::deserialize_wire"
    )]
    pub metrics: Metrics,
    pub gate_failures: Vec<GateFailure>,
    pub raw: TraceRun,
    pub baseline_tail_ratios: BTreeMap<String, Option<f64>>,
    pub command_class_coverage: corpus::Coverage,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultEnvelope {
    pub schema_version: u32,
    pub benchmark_id: String,
    pub split: Split,
    pub corpus_sha256: String,
    pub seed: u64,
    pub candidate_id: String,
    pub status: String,
    pub primary: f64,
    #[serde(
        serialize_with = "metrics::serialize_wire",
        deserialize_with = "metrics::deserialize_wire"
    )]
    pub metrics: Metrics,
    pub gates_passed: bool,
    pub gate_failures: Vec<GateFailure>,
    pub per_trace: Vec<TraceResult>,
    pub command_class_coverage: corpus::Coverage,
}
/// The production base's same-split results, embedded as a frozen split file's final line.
/// `raw_corpus_sha256` and every embedded result's `corpus_sha256` are the raw corpus digest.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Baseline {
    schema_version: u32,
    split: Split,
    raw_corpus_sha256: String,
    base_commit: String,
    benchmark_binary_sha256: String,
    policy: Policy,
    #[serde(deserialize_with = "unique_seeds")]
    results: BTreeMap<u64, ResultEnvelope>,
}
/// Reads the seed-keyed baseline results, refusing a repeated seed instead of keeping the last.
fn unique_seeds<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<u64, ResultEnvelope>, D::Error> {
    struct Seeds;
    impl<'de> serde::de::Visitor<'de> for Seeds {
        type Value = BTreeMap<u64, ResultEnvelope>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("seed-keyed baseline results")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut results = BTreeMap::new();
            while let Some((seed, result)) = map.next_entry::<u64, ResultEnvelope>()? {
                if results.insert(seed, result).is_some() {
                    return Err(serde::de::Error::custom(format!(
                        "duplicate baseline seed {seed}"
                    )));
                }
            }
            Ok(results)
        }
    }
    deserializer.deserialize_map(Seeds)
}
/// The frozen runtime policy. Seeds, bounds and the unsupported ceiling are campaign data; the
/// weights and imputation fields restate code constants so a file frozen under other semantics
/// is refused rather than silently scored under these.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    seeds: Vec<u64>,
    starvation_bounds_ms: BTreeMap<String, u64>,
    max_unsupported_share: f64,
    priority_weights: BTreeMap<String, u64>,
    support_threshold: u64,
    primary_multiplier: f64,
    sensitivity_multipliers: [f64; 3],
}
fn validate_policy(policy: &Policy) -> Result<(), String> {
    let bounded = policy
        .starvation_bounds_ms
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    if policy.priority_weights != BTreeMap::from(PRIORITY_WEIGHTS.map(|(p, w)| (p.to_owned(), w)))
        || policy.support_threshold != service::SUPPORT_THRESHOLD as u64
        || policy.primary_multiplier != service::PRIMARY_MULTIPLIER
        || policy.sensitivity_multipliers != service::SENSITIVITY_MULTIPLIERS
        || policy.seeds.is_empty()
        || policy.seeds.windows(2).any(|pair| pair[0] >= pair[1])
        || !(0.0..=1.0).contains(&policy.max_unsupported_share)
        || bounded != BTreeSet::from(metrics::PRIORITIES)
    {
        return Err("frozen policy disagrees with placement benchmark semantics".into());
    }
    Ok(())
}
/// The policy `freeze` embeds: the template's registered values plus the tuning bounds.
fn template_policy(
    manifest: &Value,
    starvation_bounds_ms: &BTreeMap<String, u64>,
) -> Result<Policy, String> {
    let domain = &manifest["domain"];
    let policy: Policy = serde_json::from_value(json!({
        "seeds": manifest["seeds"],
        "starvation_bounds_ms": starvation_bounds_ms,
        "max_unsupported_share": domain["max_unsupported_share"],
        "priority_weights": domain["priority_weights"],
        "support_threshold": domain["imputation"]["support_threshold"],
        "primary_multiplier": domain["imputation"]["primary_multiplier"],
        "sensitivity_multipliers": domain["imputation"]["multipliers"],
    }))
    .map_err(|e| format!("malformed registered policy: {e}"))?;
    validate_policy(&policy)?;
    Ok(policy)
}
struct FrozenSplit {
    corpus: Corpus,
    baseline: Baseline,
}
/// Shared-room functions a grouped replay runs and a placement_sim test reaches. `mark_granted`
/// runs only when seeding grouped occupancy already running at capture, which no test covers.
const SHARED_ROOM_FNS: [&str; 6] = [
    "configure",
    "recover",
    "refresh",
    "can_offer",
    "charge_offer",
    "resolve",
];
/// Exercised (never candidate-editable) only when groups are configured.
const SHARED_ROOM: &str = "src-tauri/os/cairn-core/src/fleet/dispatcher/shared_room.rs";
fn push_absent(list: &mut Value, entry: String) -> Result<(), String> {
    let list = list
        .as_array_mut()
        .ok_or("manifest path list is not an array")?;
    if !list.iter().any(|p| p == entry.as_str()) {
        list.push(json!(entry));
    }
    Ok(())
}
/// What freeze discloses about one split beyond its digests. None of it is runtime policy.
struct Disclosure {
    groups: usize,
    evidence: corpus::EvidenceCoverage,
    hard_key: corpus::EvidenceCoverage,
    release: corpus::ReleasePolicy,
    busy_seconds: f64,
    /// Largest baseline unsupported share across seeds.
    unsupported_share: f64,
    /// Arrivals per work class by requested selection: default, full, absent (no request join).
    requested_selection: BTreeMap<&'static str, [u64; 3]>,
    /// Smallest and largest frozen offer latency across the split's traces.
    offer_latency_ms: (u64, u64),
    /// Class-prior exposure of the split's arrivals and of its (arrival, machine) pairs.
    class_prior: [ExposureCounts; 2],
    /// Arrivals by the origin of their joined durable request. Own-request provenance only: the
    /// join can attach after the arrival and later subscribers can lift a seat, so no category is
    /// a resolved seat.
    request_origin: corpus::RequestOriginCounts,
    /// The split's peer-protocol basis, recorded versions and retired-feature requirements.
    peer_protocol: protocol_era::PeerProtocolInventory,
    /// Command and residency counts over the split's stored arrivals and seeded occupants.
    admission: corpus::AdmissionKindEvidence,
    admission_model: corpus::AdmissionModel,
    /// Rows of every registered runner-event kind inside the split's retained spans.
    runner_events: corpus::RunnerEventCoverage,
}
/// How one (arrival, machine) pair's recorded sizing compares with the class-prior charge that
/// post-8490 production would apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Exposure {
    Above,
    NotAbove,
    NoHardKeyRecord,
    NoProcessEvidenceRecord,
}
/// `above` is an upper bound within the evaluable pairs: the rationale's `sample_count` and
/// `fallback`, which also suppress the class prior, are not in the corpus. `above` plus the
/// unknown counts is the conservative corpus-level bound.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ExposureCounts {
    above: u64,
    not_above: u64,
    no_hard_key_record: u64,
    no_process_evidence_record: u64,
}
impl ExposureCounts {
    fn add(&mut self, exposure: Exposure) {
        *match exposure {
            Exposure::Above => &mut self.above,
            Exposure::NotAbove => &mut self.not_above,
            Exposure::NoHardKeyRecord => &mut self.no_hard_key_record,
            Exposure::NoProcessEvidenceRecord => &mut self.no_process_evidence_record,
        } += 1;
    }
    fn to_json(self) -> Value {
        let evaluable = self.above + self.not_above;
        json!({
            "total": evaluable + self.no_hard_key_record + self.no_process_evidence_record,
            "evaluable": evaluable,
            "above": self.above,
            "not_above": self.not_above,
            "unknown": {
                "no_hard_key_record": self.no_hard_key_record,
                "no_process_evidence_record": self.no_process_evidence_record,
            },
        })
    }
}
/// Production's `charge_class_prior` raises unmeasured work whose demand is a class prior to
/// `min(demand, prior_share_ceiling)`. The comparison is with the raw recorded charge, not the
/// replayed one: the measured stamp only raises a charge and depends on machine capacity that
/// changes mid-trace, so the raw charge over-approximates exposure in every reachable state.
/// A pair the process fit refuses is not exposed to the charge.
/// Only a missing record is unknown. A null budget or bound is what production saw, and
/// `prior_share_ceiling` uses whichever is present, leaving the prior uncapped when neither is.
fn class_prior_exposure(
    arrival: &corpus::Arrival,
    machine: &corpus::Machine,
) -> Result<Exposure, String> {
    use cairn_common::executor_protocol::{ExecutorCapabilities, ResourceReservationSource};
    let Some(facts) = arrival.hard_key_facts_by_machine.get(&machine.id) else {
        return Ok(Exposure::NoHardKeyRecord);
    };
    let Some(evidence) = arrival.process_evidence_by_machine.get(&machine.id) else {
        return Ok(Exposure::NoProcessEvidenceRecord);
    };
    let Some(prior) = evidence
        .demand
        .as_ref()
        .filter(|demand| demand.basis.is_class_prior() && demand.peak_bytes > 0)
    else {
        return Ok(Exposure::NotAbove);
    };
    if arrival.reservation.source != ResourceReservationSource::Unmeasured
        || audit::hard_process_refusal(arrival, &machine.id)
    {
        return Ok(Exposure::NotAbove);
    }
    // prior_share_ceiling reads only the budget and the service bound; every other capability
    // is serde-defaulted.
    let capabilities: ExecutorCapabilities = serde_json::from_value(json!({
        "os": machine.os,
        "arch": machine.arch,
        "logicalCores": machine.cores,
        "memoryBudgetBytes": facts.memory_budget_bytes,
        "serviceBounds": {"memoryMaxBytes": facts.bound_bytes},
    }))
    .map_err(|e| format!("frozen capabilities of {}: {e}", machine.id))?;
    let process = prior.demand_bytes();
    let charged = super::selection::prior_share_ceiling(&capabilities)
        .map_or(process, |share| process.min(share));
    Ok(if charged > arrival.reservation.memory_charge_bytes() {
        Exposure::Above
    } else {
        Exposure::NotAbove
    })
}
/// Arrival and pair counts over every trace arrival and every corpus machine. An arrival is
/// above if any pair is, else unknown if any pair is (a missing hard-key record first), else
/// not above.
fn class_prior_exposure_counts(corpus: &Corpus) -> Result<[ExposureCounts; 2], String> {
    let (mut arrivals, mut pairs) = (ExposureCounts::default(), ExposureCounts::default());
    for arrival in corpus.traces.iter().flat_map(|t| &t.arrivals) {
        let mut outcomes = Vec::with_capacity(corpus.machines.len());
        for machine in &corpus.machines {
            let exposure = class_prior_exposure(arrival, machine)?;
            pairs.add(exposure);
            outcomes.push(exposure);
        }
        arrivals.add(
            [
                Exposure::Above,
                Exposure::NoHardKeyRecord,
                Exposure::NoProcessEvidenceRecord,
            ]
            .into_iter()
            .find(|e| outcomes.contains(e))
            .unwrap_or(Exposure::NotAbove),
        );
    }
    Ok([arrivals, pairs])
}
fn disclosure(
    corpus: &Corpus,
    results: &BTreeMap<u64, ResultEnvelope>,
) -> Result<Disclosure, String> {
    use corpus::RequestedSelectionProvenance;
    let mut requested_selection: BTreeMap<_, _> =
        metrics::work_classes().map(|c| (c, [0; 3])).collect();
    for arrival in corpus.traces.iter().flat_map(|t| &t.arrivals) {
        let slot = match arrival.requested_selection {
            Some(RequestedSelectionProvenance::Default) => 0,
            Some(RequestedSelectionProvenance::Full) => 1,
            None => 2,
        };
        if let Some(counts) = requested_selection.get_mut(arrival.work_class.as_str()) {
            counts[slot] += 1;
        }
    }
    Ok(Disclosure {
        class_prior: class_prior_exposure_counts(corpus)?,
        request_origin: corpus.request_origin_counts(),
        peer_protocol: corpus.peer_protocol_inventory()?,
        admission: corpus.admission_kind_evidence(),
        admission_model: corpus.header.admission_model,
        runner_events: corpus.header.runner_events.clone(),
        requested_selection,
        groups: corpus.host_memory_groups.len(),
        evidence: corpus.header.evidence_coverage.clone(),
        hard_key: corpus.header.hard_key_input_coverage.clone(),
        release: corpus.header.release_policy.clone(),
        busy_seconds: results
            .values()
            .map(|r| r.metrics.grouped_host_busy_seconds)
            .fold(0.0, f64::max),
        unsupported_share: results
            .values()
            .map(|r| r.metrics.unsupported_share)
            .fold(0.0, f64::max),
        offer_latency_ms: (
            corpus
                .traces
                .iter()
                .map(|t| t.offer_latency_ms)
                .min()
                .unwrap_or(0),
            corpus
                .traces
                .iter()
                .map(|t| t.offer_latency_ms)
                .max()
                .unwrap_or(0),
        ),
    })
}
/// Writes the shared-memory, process-evidence, hard-key-input, release and peer-protocol
/// disclosures. Both splits come from one capture, so they must agree on the group configuration,
/// the new base's first journal and the peer-protocol basis.
fn disclose(manifest: &mut Value, tuning: &Disclosure, heldout: &Disclosure) -> Result<(), String> {
    if tuning.groups != heldout.groups {
        return Err("host memory groups differ between splits".into());
    }
    if tuning.release.new_base_first_journal_unix_ms
        != heldout.release.new_base_first_journal_unix_ms
    {
        return Err("new base first journal differs between splits".into());
    }
    // The engine paces zero-latency refusal retries 1 ms apart to guarantee termination. With a
    // non-zero frozen latency that guard never binds; at zero it would shape corpus timings.
    if tuning.offer_latency_ms.0 == 0 || heldout.offer_latency_ms.0 == 0 {
        return Err("frozen offer latency is 0 ms, where the retry pacing guard would bind".into());
    }
    if tuning.admission_model != heldout.admission_model
        || tuning.runner_events.boundary != heldout.runner_events.boundary
    {
        return Err("admission model or runner-event boundary differs between splits".into());
    }
    let peer_protocol_era =
        protocol_era::disclosure(&tuning.peer_protocol, &heldout.peer_protocol)?;
    let ceiling = manifest["domain"]["max_unsupported_share"]
        .as_f64()
        .ok_or("registered max_unsupported_share is not a number")?;
    // Headroom is how far the worst baseline seed sits below the ceiling; negative means the
    // baseline itself would be reported unsupported_counterfactual.
    let unsupported = |d: &Disclosure| json!({"share": d.unsupported_share, "headroom": ceiling - d.unsupported_share});
    let share = |c: &corpus::EvidenceCoverage| {
        json!({
            "arrivals": c.absent_arrival_share(),
            "machine_pairs": c.absent_machine_pair_share(),
        })
    };
    let domain = &mut manifest["domain"];
    domain["shared_memory"] = json!({
        "configured_groups": tuning.groups,
        "basis": if tuning.groups > 0 { "capture_snapshot" } else { "none" },
        "baseline_grouped_busy_seconds": {
            "tuning": tuning.busy_seconds,
            "heldout": heldout.busy_seconds,
        },
    });
    domain["process_evidence_absent_share"] = json!({
        "tuning": share(&tuning.evidence),
        "heldout": share(&heldout.evidence),
    });
    domain["hard_key_input_absent_share"] = json!({
        "tuning": share(&tuning.hard_key),
        "heldout": share(&heldout.hard_key),
    });
    let latency =
        |d: &Disclosure| json!({"min": d.offer_latency_ms.0, "max": d.offer_latency_ms.1});
    domain["offer_latency_ms"] = json!({"tuning": latency(tuning), "heldout": latency(heldout)});
    let selection = |d: &Disclosure| {
        d.requested_selection
            .iter()
            .map(|(class, [default, full, absent])| {
                (
                    class.to_string(),
                    json!({"default": default, "full": full, "absent": absent}),
                )
            })
            .collect::<serde_json::Map<_, _>>()
    };
    let exposure = |d: &Disclosure| {
        let [arrivals, pairs] = d.class_prior;
        json!({"arrivals": arrivals.to_json(), "pairs": pairs.to_json()})
    };
    domain["class_prior_exposure"] =
        json!({"tuning": exposure(tuning), "heldout": exposure(heldout)});
    let origin =
        |d: &Disclosure| serde_json::to_value(&d.request_origin).map_err(|e| e.to_string());
    domain["request_origin_evidence"] =
        json!({"tuning": origin(tuning)?, "heldout": origin(heldout)?});
    domain["peer_protocol_era"] = peer_protocol_era;
    domain["admission_kind_evidence"] = json!({
        "model": tuning.admission_model,
        "tuning": tuning.admission,
        "heldout": heldout.admission,
    });
    domain["runner_event_evidence"] =
        json!({"tuning": tuning.runner_events, "heldout": heldout.runner_events});
    domain["requested_selection"] =
        json!({"tuning": selection(tuning), "heldout": selection(heldout)});
    domain["baseline_unsupported_share"] =
        json!({"tuning": unsupported(tuning), "heldout": unsupported(heldout)});
    domain["release_policy"] = json!({
        "new_base_first_journal_unix_ms": tuning.release.new_base_first_journal_unix_ms,
        "arrivals_by_split": {
            "tuning": tuning.release.arrivals,
            "heldout": heldout.release.arrivals,
        },
    });
    if tuning.groups > 0 {
        for function in SHARED_ROOM_FNS {
            push_absent(
                &mut domain["exercised_paths"],
                format!("{SHARED_ROOM}#{function}"),
            )?;
        }
    }
    Ok(())
}
fn frozen_name(split: Split) -> String {
    format!("{}.frozen.jsonl", split_name(split))
}
/// Separates a frozen split file into its corpus and Baseline and checks that they agree. No
/// external digest is consulted here: the evaluator's whole-file digest is the trust root.
fn open_frozen(bytes: &[u8], split: Split) -> Result<FrozenSplit, String> {
    let body = bytes
        .strip_suffix(b"\n")
        .ok_or("malformed frozen split file")?;
    let start = body.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    let (raw, line) = (&bytes[..start], &body[start..]);
    if serde_json::from_slice::<Value>(line)
        .ok()
        .is_some_and(|v| v.get("record").is_some())
    {
        return Err("baseline missing from frozen split file".into());
    }
    let baseline: Baseline =
        serde_json::from_slice(line).map_err(|e| format!("malformed baseline: {e}"))?;
    let raw_sha = corpus::sha256(raw);
    if baseline.raw_corpus_sha256 != raw_sha {
        return Err("frozen corpus digest mismatch".into());
    }
    let corpus = Corpus::parse_jsonl(raw, split)?;
    if baseline.schema_version != 1
        || baseline.split != split
        || baseline.results.iter().any(|(seed, result)| {
            result.seed != *seed || result.split != split || result.corpus_sha256 != raw_sha
        })
    {
        return Err("baseline identity mismatch".into());
    }
    validate_policy(&baseline.policy)?;
    if !baseline.results.keys().eq(baseline.policy.seeds.iter()) {
        return Err("baseline seeds differ from the frozen policy seeds".into());
    }
    Ok(FrozenSplit { corpus, baseline })
}
/// Lays out a frozen split file and proves it reopens; returns it with its Baseline line digest.
fn frozen_split(raw: &[u8], baseline: &Baseline) -> Result<(Vec<u8>, String), String> {
    if !raw.ends_with(b"\n") {
        return Err("extracted corpus must end with a newline".into());
    }
    let line = serde_json::to_vec(baseline).map_err(|e| e.to_string())?;
    let mut bytes = raw.to_vec();
    bytes.extend_from_slice(&line);
    bytes.push(b'\n');
    open_frozen(&bytes, baseline.split)?;
    Ok((bytes, corpus::sha256(&line)))
}
fn validate_registration(manifest: &Value) -> Result<(), String> {
    if manifest["schema_version"] != 1
        || manifest["benchmark_id"] != "execution-placement"
        || manifest["primary_metric"]["name"] != "priority_weighted_queue_wait_ms"
        || manifest["primary_metric"]["unit"] != "ms"
        || manifest["primary_metric"]["direction"] != "minimize"
        || manifest["domain"]["priority_weights"]
            != json!({"reviewCheck":1,"writeCheck":2,"agentInteractive":4})
        || manifest["repeats"] != 3
        || manifest["seeds"] != json!([0, 1, 2])
        || manifest["domain"]["max_unsupported_share"].as_f64() != Some(0.25)
        || manifest["domain"]["command_class_coverage_min"].as_f64() != Some(0.8)
        || manifest["domain"]["imputation"]["support_threshold"].as_u64()
            != Some(service::SUPPORT_THRESHOLD as u64)
        || manifest["domain"]["imputation"]["primary_multiplier"].as_f64()
            != Some(service::PRIMARY_MULTIPLIER)
        || manifest["domain"]["exclusions"]["max_excluded_arrival_share"].as_f64() != Some(0.1)
    {
        return Err("registration disagrees with placement benchmark semantics".into());
    }
    let registered = manifest["registered_metrics"]
        .as_object()
        .ok_or("missing registered metrics")?
        .keys()
        .cloned()
        .collect::<BTreeSet<_>>();
    let emitted = metrics::flat(&Metrics::default())?
        .into_keys()
        .collect::<BTreeSet<_>>();
    if registered != emitted {
        return Err("registered metric keys differ from wire projection".into());
    }
    Ok(())
}
fn read_json(path: &Path) -> Result<Value, String> {
    serde_json::from_slice(&std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?)
        .map_err(|e| e.to_string())
}
fn split_name(split: Split) -> &'static str {
    match split {
        Split::Tuning => "tuning",
        Split::Heldout => "heldout",
    }
}
fn field<'a>(value: &'a Value, key: &str) -> Result<&'a str, String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing preregistration {key}"))
}
fn tail_ratios(m: &Metrics, base: &Metrics) -> BTreeMap<String, Option<f64>> {
    m.max_starvation_by_class
        .iter()
        .map(|(class, max)| {
            let denominator = *base.max_starvation_by_class.get(class).unwrap_or(&0);
            (
                format!("{class}/max"),
                if denominator > 0 {
                    Some(*max as f64 / denominator as f64)
                } else {
                    None
                },
            )
        })
        .chain(m.wait_p95_by_class.iter().map(|(class, p95)| {
            let denominator = *base.wait_p95_by_class.get(class).unwrap_or(&0.0);
            (
                format!("{class}/p95"),
                if denominator > 0.0 {
                    Some(*p95 / denominator)
                } else {
                    None
                },
            )
        }))
        .collect()
}
fn simulate(corpus: &Corpus, seed: u64, multiplier: f64) -> Result<Vec<TraceRun>, String> {
    let model = service::ServiceModel::build(corpus);
    corpus
        .traces
        .iter()
        .map(|trace| engine::run_trace(corpus, trace, &model, seed, multiplier))
        .collect()
}
/// The only baseline-free measurement path is used while freezing the production base.
fn evaluate(
    corpus: &Corpus,
    sha: &str,
    seed: u64,
    candidate: Option<String>,
    base: Option<&ResultEnvelope>,
    limits: &BTreeMap<String, u64>,
    unsupported_limit: f64,
) -> Result<ResultEnvelope, String> {
    let runs = simulate(corpus, seed, 1.25)?;
    let low = simulate(corpus, seed, 1.0)?;
    let high = simulate(corpus, seed, 2.0)?;
    finish_evaluation(
        corpus,
        sha,
        seed,
        candidate,
        base,
        (limits, unsupported_limit),
        [runs, low, high],
    )
}
fn finish_evaluation(
    corpus: &Corpus,
    sha: &str,
    seed: u64,
    candidate: Option<String>,
    base: Option<&ResultEnvelope>,
    guard: (&BTreeMap<String, u64>, f64),
    simulations: [Vec<TraceRun>; 3],
) -> Result<ResultEnvelope, String> {
    let (limits, unsupported_limit) = guard;
    let [runs, low, high] = simulations;
    let mut measured = metrics::measure(&runs);
    measured.primary_imputation_x1_0 = metrics::measure(&low).priority_weighted_queue_wait_ms;
    measured.primary_imputation_x2_0 = metrics::measure(&high).priority_weighted_queue_wait_ms;
    let mut per_trace = Vec::new();
    let mut failures = Vec::new();
    for (index, raw) in runs.into_iter().enumerate() {
        let mut m = metrics::measure(std::slice::from_ref(&raw));
        m.primary_imputation_x1_0 =
            metrics::measure(std::slice::from_ref(&low[index])).priority_weighted_queue_wait_ms;
        m.primary_imputation_x2_0 =
            metrics::measure(std::slice::from_ref(&high[index])).priority_weighted_queue_wait_ms;
        let baseline = match base {
            Some(base) => {
                &base
                    .per_trace
                    .iter()
                    .find(|t| t.trace_id == raw.trace_id)
                    .ok_or("baseline trace missing")?
                    .metrics
            }
            None => &m,
        };
        let trace_failures = metrics::gates(&m, baseline, limits, Some(&raw.trace_id));
        let ratios = tail_ratios(&m, baseline);
        let mut coverage = corpus::Coverage::default();
        for arrival in &corpus.traces[index].arrivals {
            if matches!(
                arrival.priority,
                cairn_common::wire_vocabulary::CellPriority::ReviewCheck
                    | cairn_common::wire_vocabulary::CellPriority::WriteCheck
            ) {
                coverage.check_arrivals += 1;
                coverage.classified_checks += u64::from(
                    !arrival
                        .flags
                        .contains(&corpus::Derivation::CommandClassUnknown),
                );
            }
        }
        let baseline = baseline.clone();
        metrics::set_baseline_deltas(&mut m, &baseline);
        per_trace.push(TraceResult {
            trace_id: raw.trace_id.clone(),
            split: corpus.header.split,
            primary: m.priority_weighted_queue_wait_ms,
            gates_passed: trace_failures.is_empty(),
            metrics: m,
            gate_failures: trace_failures,
            raw,
            baseline_tail_ratios: ratios,
            command_class_coverage: coverage,
        });
    }
    // Pooled expiration checks prevent many individually small regressions being concealed.
    let baseline = base.map(|b| &b.metrics).unwrap_or(&measured);
    failures.extend(metrics::gates(&measured, baseline, limits, None));
    let baseline = baseline.clone();
    metrics::set_baseline_deltas(&mut measured, &baseline);
    let definitions = metrics::gate_definitions(limits);
    if failures.iter().any(|failure| {
        !definitions.iter().any(|gate| {
            gate["id"] == failure.id
                && gate["scope"] == failure.scope
                && gate["limit"].as_f64() == Some(failure.limit)
        })
    }) {
        return Err("undeclared gate failure id".into());
    }
    let gates_passed = failures.is_empty();
    let status = if !gates_passed {
        "gate_failed"
    } else if measured.unsupported_share > unsupported_limit {
        "unsupported_counterfactual"
    } else {
        "ok"
    };
    let result = ResultEnvelope {
        schema_version: 1,
        benchmark_id: "execution-placement".into(),
        split: corpus.header.split,
        corpus_sha256: sha.into(),
        seed,
        candidate_id: candidate
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| "manual".into()),
        status: status.into(),
        primary: measured.priority_weighted_queue_wait_ms,
        metrics: measured,
        gates_passed,
        gate_failures: failures,
        per_trace,
        command_class_coverage: corpus.header.command_class_coverage.clone(),
    };
    validate_result(&result)?;
    Ok(result)
}
fn validate_result(result: &ResultEnvelope) -> Result<(), String> {
    if !result.primary.is_finite()
        || result.primary != result.metrics.priority_weighted_queue_wait_ms
    {
        return Err("invalid primary".into());
    }
    let mut seen = BTreeSet::new();
    for trace in &result.per_trace {
        if !seen.insert(&trace.trace_id) {
            return Err("duplicate trace id".into());
        }
    }
    fn finite(v: &Value) -> bool {
        match v {
            Value::Number(n) => n.as_f64().is_some_and(f64::is_finite),
            Value::Array(a) => a.iter().all(finite),
            Value::Object(o) => o.values().all(finite),
            Value::Null => false,
            _ => true,
        }
    }
    let value = serde_json::to_value(&result.metrics).map_err(|e| e.to_string())?;
    let traces_finite = result.per_trace.iter().all(|trace| {
        trace.primary.is_finite()
            && trace.primary == trace.metrics.priority_weighted_queue_wait_ms
            && serde_json::to_value(&trace.metrics).is_ok_and(|v| finite(&v))
            && trace.raw.dispatcher_cpu_us.iter().all(|v| v.is_finite())
            && trace
                .baseline_tail_ratios
                .values()
                .flatten()
                .all(|v| v.is_finite())
    });
    let gates_finite = result
        .gate_failures
        .iter()
        .all(|g| g.observed.is_finite() && g.limit.is_finite());
    if !finite(&value) || !traces_finite || !gates_finite {
        return Err("non-finite metric".into());
    }
    Ok(())
}
/// Scores one frozen split file under the policy its own Baseline carries, reading nothing
/// else; the returned envelope's `corpus_sha256` is that file's digest.
pub fn run_split(
    split: Split,
    frozen: &Path,
    seed: u64,
    candidate: Option<String>,
) -> Result<ResultEnvelope, String> {
    let metadata =
        std::fs::symlink_metadata(frozen).map_err(|e| format!("{}: {e}", frozen.display()))?;
    if !metadata.is_file() {
        return Err("--corpus must name one regular frozen split file".into());
    }
    let bytes = std::fs::read(frozen).map_err(|e| format!("{}: {e}", frozen.display()))?;
    let FrozenSplit { corpus, baseline } = open_frozen(&bytes, split)?;
    let policy = &baseline.policy;
    if !policy.seeds.contains(&seed) {
        return Err("seed is not preregistered".into());
    }
    let base = baseline.results.get(&seed).ok_or("baseline seed missing")?;
    evaluate(
        &corpus,
        &corpus::sha256(&bytes),
        seed,
        candidate,
        Some(base),
        &policy.starvation_bounds_ms,
        policy.max_unsupported_share,
    )
}
fn atomic_write(path: &Path, bytes: &[u8], replace: bool) -> Result<(), String> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temporary = tempfile::NamedTempFile::new_in(parent).map_err(|e| e.to_string())?;
    temporary
        .as_file_mut()
        .write_all(bytes)
        .map_err(|e| e.to_string())?;
    temporary
        .as_file_mut()
        .sync_all()
        .map_err(|e| e.to_string())?;
    if replace {
        temporary.persist(path).map_err(|e| e.to_string())?;
    } else {
        temporary
            .persist_noclobber(path)
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}
fn atomic_json(path: &Path, value: &impl Serialize) -> Result<(), String> {
    atomic_write(
        path,
        &serde_json::to_vec(value).map_err(|e| e.to_string())?,
        true,
    )
}
/// Writes `<split>.frozen.jsonl` for both splits and the frozen campaign manifest,
/// `preregistration.json`, into the extraction directory, outside the repository. The tuning
/// file, its digests and the tuning-only starvation bounds are persisted in
/// `preregistration.fragment.json` before any heldout byte is read.
pub fn freeze(directory: &Path) -> Result<Value, String> {
    let mut manifest = registration()?;
    validate_registration(&manifest)?;
    if manifest["domain"]["frozen"] == true {
        return Err("registration is already frozen".into());
    }
    for path in [
        "preregistration.json",
        "preregistration.fragment.json",
        "tuning.frozen.jsonl",
        "heldout.frozen.jsonl",
    ] {
        if directory.join(path).exists() {
            return Err(format!("freeze output already exists: {path}"));
        }
    }
    let clean = cairn_common::spawn::command("git")
        .args(["status", "--porcelain"])
        .output()
        .map_err(|e| e.to_string())?;
    if !clean.status.success() || !clean.stdout.is_empty() {
        return Err("freeze requires a clean production worktree".into());
    }
    let source = read_json(&directory.join("provenance/source.json"))?;
    let summary = &source["summary"];
    manifest["domain"]["schema_provenance"] = json!({
        "version": field(summary, "schema_version")?,
        "ledger_sha256": field(summary, "schema_ledger_sha256")?,
        "capacity_source": field(summary, "capacity_source")?,
        "capacity_snapshot_sha256": field(summary, "capacity_snapshot_sha256")?
    });
    manifest["domain"]["benchmark_binary_sha256"] = json!(corpus::sha256(
        &std::fs::read(std::env::current_exe().map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?
    ));
    let outside: corpus::RunnerEventCoverage =
        serde_json::from_value(summary["outside_retained_spans"].clone())
            .map_err(|e| format!("extraction summary outside_retained_spans: {e}"))?;
    outside.validate(corpus::RunnerEventBoundary::OutsideRetainedSpansV1)?;
    let base = cairn_common::spawn::command("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .map_err(|e| e.to_string())?;
    if !base.status.success() {
        return Err("cannot identify base commit".into());
    }
    let base = String::from_utf8(base.stdout)
        .map_err(|e| e.to_string())?
        .trim()
        .to_string();
    let corpus_id = field(summary, "corpus_id")?.to_owned();
    let mut frozen_bounds = BTreeMap::new();
    let mut policy = None;
    let mut disclosures = Vec::new();
    let mut cpu = Vec::new();
    let mut tuning_corpus = None;
    for split in [Split::Tuning, Split::Heldout] {
        let name = split_name(split);
        let path = directory.join(name).join(format!("{name}.jsonl"));
        let raw = std::fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let raw_sha = corpus::sha256(&raw);
        let corpus = Corpus::parse_jsonl(&raw, split)?;
        if corpus.header.corpus_id != corpus_id {
            return Err("split corpus identity differs from extraction provenance".into());
        }
        corpus
            .header
            .command_class_coverage
            .require_freeze_coverage()?;
        corpus.header.exclusions.require_freeze_coverage()?;
        corpus
            .header
            .runner_events
            .require_journal_integrity()
            .map_err(|e| format!("{name}: {e}"))?;
        if split == Split::Heldout {
            // Recomputed from the split files freeze was given, never read from a header.
            let separation = corpus::split_separation(
                tuning_corpus.as_ref().ok_or("tuning split is not open")?,
                &corpus,
            )?;
            manifest["domain"]["split_separation"] =
                serde_json::to_value(&separation).map_err(|e| e.to_string())?;
        }
        manifest["domain"]["exclusions"]["by_split"][name] =
            serde_json::to_value(&corpus.header.exclusions).map_err(|e| e.to_string())?;
        let mut results = BTreeMap::new();
        for seed in [0, 1, 2] {
            let result = evaluate(&corpus, &raw_sha, seed, None, None, &BTreeMap::new(), 0.25)?;
            if result.metrics.admission_violations > 0 {
                return Err("production baseline violates admission".into());
            }
            if split == Split::Tuning {
                for (class, bound) in metrics::starvation_bounds(&result.metrics) {
                    let n = frozen_bounds.entry(class).or_insert(0);
                    *n = (*n).max(bound);
                }
                cpu.push(result.metrics.dispatcher_cpu_us_per_decision);
            }
            results.insert(seed, result);
        }
        if split == Split::Tuning {
            if !results
                .values()
                .any(|r| r.per_trace.iter().any(|t| t.raw.compile_contention))
            {
                return Err("no tuning compile contention".into());
            }
            manifest["domain"]["starvation_bounds_ms"] = json!(frozen_bounds);
            manifest["hard_gates"] = json!(metrics::gate_definitions(&frozen_bounds));
            policy = Some(template_policy(&manifest, &frozen_bounds)?);
        }
        disclosures.push(disclosure(&corpus, &results)?);
        if split == Split::Tuning {
            tuning_corpus = Some(corpus.clone());
        }
        let baseline = Baseline {
            schema_version: 1,
            split,
            raw_corpus_sha256: raw_sha,
            base_commit: base.clone(),
            benchmark_binary_sha256: field(&manifest["domain"], "benchmark_binary_sha256")?
                .to_owned(),
            policy: policy.clone().ok_or("tuning policy is not frozen")?,
            results,
        };
        let (frozen, baseline_sha) = frozen_split(&raw, &baseline)?;
        atomic_write(&directory.join(frozen_name(split)), &frozen, false)?;
        manifest["corpora"][name]["sha256"] = json!(corpus::sha256(&frozen));
        manifest["domain"]["baseline_digests"][format!("{name}_sha256")] = json!(baseline_sha);
        manifest["domain"]["corpus_id"] = json!(corpus_id);
        if split == Split::Tuning {
            // The tuning-only guard is durable before the heldout file is opened.
            atomic_json(&directory.join("preregistration.fragment.json"), &manifest)?;
        }
    }
    disclose(&mut manifest, &disclosures[0], &disclosures[1])?;
    manifest["domain"]["runner_event_evidence"]["outside_retained_spans"] =
        serde_json::to_value(&outside).map_err(|e| e.to_string())?;
    cpu.sort_by(f64::total_cmp);
    manifest["domain"]["noise_protocol"]["measured_cpu_us_per_decision"] =
        json!({"median":cpu[1],"iqr":(cpu[2]-cpu[0])/2.0,"samples":cpu});
    manifest["base_commit"] = json!(base);
    manifest["domain"]["frozen"] = json!(true);
    atomic_write(
        &directory.join("preregistration.json"),
        &serde_json::to_vec(&manifest).map_err(|e| e.to_string())?,
        false,
    )?;
    Ok(manifest)
}
fn parse_flags(args: &[String], allowed: &[&str]) -> Result<BTreeMap<String, String>, String> {
    let (pairs, remainder) = args.as_chunks::<2>();
    if !remainder.is_empty() {
        return Err("every flag requires a value".into());
    }
    let mut flags = BTreeMap::new();
    for pair in pairs {
        if !allowed.contains(&pair[0].as_str())
            || flags.insert(pair[0].clone(), pair[1].clone()).is_some()
        {
            return Err(format!("unknown or duplicate flag {}", pair[0]));
        }
    }
    Ok(flags)
}
fn required<'a>(flags: &'a BTreeMap<String, String>, key: &str) -> Result<&'a str, String> {
    flags
        .get(key)
        .map(String::as_str)
        .ok_or_else(|| format!("required {key}"))
}
pub async fn run_cli(args: &[String]) -> Result<Option<ResultEnvelope>, String> {
    let (command, args) = args
        .split_first()
        .ok_or("expected extract, freeze or run")?;
    match command.as_str() {
        "extract" => {
            let f = parse_flags(args, &["--clone", "--out"])?;
            let summary = extract::extract(
                Path::new(required(&f, "--clone")?),
                Path::new(required(&f, "--out")?),
            )
            .await?;
            println!(
                "{}",
                serde_json::to_string(&summary).map_err(|e| e.to_string())?
            );
            Ok(None)
        }
        "freeze" => {
            let f = parse_flags(args, &["--corpus"])?;
            println!("{}", freeze(Path::new(required(&f, "--corpus")?))?);
            Ok(None)
        }
        "run" => {
            let f = parse_flags(
                args,
                &[
                    "--split",
                    "--corpus",
                    "--seed",
                    "--result-file",
                    "--result-out",
                    "--candidate-id",
                ],
            )?;
            let split = match required(&f, "--split")? {
                "tuning" => Split::Tuning,
                "heldout" => Split::Heldout,
                _ => return Err("split must be tuning or heldout".into()),
            };
            let frozen = match f.get("--corpus") {
                Some(p) => PathBuf::from(p),
                None if split == Split::Heldout => {
                    return Err("heldout requires evaluator-supplied --corpus".into())
                }
                None => PathBuf::from(
                    std::env::var_os("CAIRN_HOME")
                        .ok_or("CAIRN_HOME required for default tuning corpus")?,
                )
                .join("research/execution-placement/current/tuning.frozen.jsonl"),
            };
            let seed = f
                .get("--seed")
                .map(|s| s.parse::<u64>())
                .transpose()
                .map_err(|e| e.to_string())?
                .unwrap_or(0);
            let result = run_split(split, &frozen, seed, f.get("--candidate-id").cloned())?;
            if f.contains_key("--result-file") && f.contains_key("--result-out") {
                return Err("use only one result-file flag".into());
            }
            if let Some(path) = f.get("--result-file").or_else(|| f.get("--result-out")) {
                atomic_json(Path::new(path), &result)?
            }
            println!(
                "{}",
                serde_json::to_string(&result).map_err(|e| e.to_string())?
            );
            Ok(Some(result))
        }
        _ => Err("expected extract, freeze or run".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::{
        executor_protocol::{PlacementMobility, PlacementWorkClass},
        wire_vocabulary::CellPriority,
    };
    use engine::EntryOutcome;

    fn raw() -> TraceRun {
        TraceRun {
            trace_id: "h:0000000000000001".into(),
            entries: vec![
                EntryOutcome {
                    entry_id: "h:0000000000000002".into(),
                    priority: CellPriority::AgentInteractive,
                    work_class: PlacementWorkClass::AgentSessions,
                    mobility: PlacementMobility::PinnedOrColocated,
                    waiting_since_ms: 10,
                    first_start_ms: Some(110),
                    exit_ms: 310,
                    completed: true,
                    expired: false,
                    withdrawn: false,
                },
                EntryOutcome {
                    entry_id: "h:0000000000000003".into(),
                    priority: CellPriority::ReviewCheck,
                    work_class: PlacementWorkClass::ReviewChecks,
                    mobility: PlacementMobility::SpillEligible,
                    waiting_since_ms: 20,
                    first_start_ms: None,
                    exit_ms: 520,
                    completed: false,
                    expired: true,
                    withdrawn: false,
                },
            ],
            ..TraceRun::default()
        }
    }

    #[test]
    fn waits_include_expired_entries_and_use_chosen_priority_weights() {
        let m = metrics::measure(&[raw()]);
        assert_eq!(m.priority_weighted_queue_wait_ms, 180.0);
        assert_eq!(m.interactive_p95_wait_ms, 100.0);
        assert_eq!(
            m.horizon_expirations_by_class["reviewCheck/spillEligible"],
            1
        );
        assert_eq!(metrics::starvation_bounds(&m)["reviewCheck"], 1000);
        assert_eq!(m.completed_entries, 1);
        assert_eq!(m.completed_entries_by_class["agentSessions"], 1);
        let mut unsafe_metrics = m.clone();
        unsafe_metrics
            .admission_violations_by_kind
            .insert("admission_violation:compile_slots".into(), 1);
        unsafe_metrics.memory_safety_regressions = 1;
        unsafe_metrics
            .memory_safety_regressions_by_class
            .insert("reviewChecks".into(), 1);
        // The same seed's baseline completed what the candidate did not.
        let shortfall = metrics::gates(&Metrics::default(), &m, &BTreeMap::new(), None);
        assert!(shortfall
            .iter()
            .any(|f| f.id == "completion_shortfall_increase:agentSessions"));
        assert!(shortfall
            .iter()
            .all(|f| metrics::gate_definitions(&BTreeMap::new())
                .iter()
                .any(|g| g["id"] == f.id)));
        let failures = metrics::gates(
            &unsafe_metrics,
            &Metrics::default(),
            &BTreeMap::from([("agentInteractive".into(), 50)]),
            Some("trace"),
        );
        assert!(failures
            .iter()
            .all(|f| metrics::gate_definitions(&BTreeMap::from([(
                "agentInteractive".into(),
                50
            )]))
            .iter()
            .any(|g| g["id"] == f.id)));
        assert!(failures
            .iter()
            .any(|f| f.id == "admission_violation:compile_slots" && f.scope == "aggregate"));
        assert!(failures.iter().any(|f| f.id
            == "horizon_expirations_increase:reviewCheck/spillEligible"
            && f.scope == "aggregate"));
        assert!(failures
            .iter()
            .any(|f| f.id == "starvation_bound:agentInteractive" && f.scope == "aggregate"));
        for id in [
            "memory_safety_regression_increase",
            "memory_safety_regression_increase:reviewChecks",
        ] {
            assert!(failures
                .iter()
                .any(|f| f.id == id && f.scope == "aggregate"));
        }
    }

    #[tokio::test]
    async fn heldout_without_explicit_corpus_is_an_integrity_error() {
        let args = ["run", "--split", "heldout"].map(str::to_string);
        assert!(run_cli(&args)
            .await
            .unwrap_err()
            .contains("evaluator-supplied"));
        assert!(parse_flags(
            &["--seed".into(), "0".into(), "--seed".into(), "1".into()],
            &["--seed"]
        )
        .is_err());
    }

    #[test]
    fn atomic_output_drops_scratch_on_success_and_error() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("result.json");
        atomic_json(&path, &json!({"schema_version":1})).unwrap();
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
        // Persisting onto a directory fails after creating and writing the temporary file.
        assert!(atomic_json(directory.path(), &json!({"schema_version":1})).is_err());
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
        assert_eq!(read_json(&path).unwrap()["schema_version"], 1);
    }
}

#[cfg(test)]
mod envelope_tests {
    use super::*;

    /// Builds a split's production baseline the way `freeze` does, for every registered seed.
    fn frozen_fixture(corpus: &Corpus, limits: &BTreeMap<String, u64>) -> (Vec<u8>, Baseline) {
        let raw = corpus.to_jsonl().unwrap();
        let raw_sha = corpus::sha256(&raw);
        let policy = template_policy(&read_json(Path::new(MANIFEST)).unwrap(), limits).unwrap();
        let results = policy
            .seeds
            .iter()
            .map(|&seed| {
                let base = evaluate(corpus, &raw_sha, seed, None, None, limits, 0.25).unwrap();
                assert_eq!(base.status, "ok");
                (seed, base)
            })
            .collect();
        let baseline = Baseline {
            schema_version: 1,
            split: corpus.header.split,
            raw_corpus_sha256: raw_sha,
            base_commit: "fixture-base".into(),
            benchmark_binary_sha256: "fixture-binary".into(),
            policy,
            results,
        };
        (raw, baseline)
    }
    /// Appends a Baseline line without the consistency checks `frozen_split` applies.
    fn seal(raw: &[u8], baseline: &Baseline) -> Vec<u8> {
        let mut bytes = raw.to_vec();
        bytes.extend(serde_json::to_vec(baseline).unwrap());
        bytes.push(b'\n');
        bytes
    }
    fn register(manifest: &mut Value, split: Split, frozen: &[u8], baseline_sha: &str) {
        let name = split_name(split);
        manifest["corpora"][name]["sha256"] = json!(corpus::sha256(frozen));
        manifest["domain"]["baseline_digests"][format!("{name}_sha256")] = json!(baseline_sha);
    }
    fn refused(split: Split, path: &Path, seed: u64, bytes: &[u8]) -> String {
        std::fs::write(path, bytes).unwrap();
        run_split(split, path, seed, None).unwrap_err()
    }

    /// `freeze` reads each split through `Corpus::parse_jsonl`, which applies the shared era
    /// validator before any baseline is computed. Seeded occupants are held to the same rule.
    #[test]
    fn freeze_input_refuses_post_cutoff_and_missing_queued_at_on_arrivals_and_seeded_occupants() {
        use corpus::{InitialRunning, SEAT_MODEL_CUTOFF_UNIX_MS};
        /// Places the latest queue time at `queued_at`. Ordinary arrivals share one trace origin,
        /// so they move together; a seeded occupant's clamped clock is free to move alone.
        fn latest_queued_at(mut corpus: Corpus, seeded: bool, queued_at: u64) -> Corpus {
            let trace = &mut corpus.traces[0];
            if seeded {
                trace.initial_running[0].arrival.queued_at_unix_ms = queued_at;
            } else {
                let last = trace.arrivals.iter().map(|a| a.at_ms).max().unwrap();
                for arrival in &mut trace.arrivals {
                    arrival.queued_at_unix_ms = queued_at - last + arrival.at_ms;
                }
            }
            corpus
        }
        let read =
            |corpus: &Corpus| Corpus::parse_jsonl(&corpus.to_jsonl().unwrap(), Split::Tuning);
        let mut corpus = engine::tests::fixture();
        let mut resident = corpus.traces[0].arrivals[0].clone();
        resident.id = "era-resident".into();
        corpus.traces[0].initial_running.push(InitialRunning {
            arrival: resident,
            machine: "m01".into(),
            remaining_ms: 500,
        });
        read(&corpus).unwrap();
        for seeded in [false, true] {
            let last_valid =
                latest_queued_at(corpus.clone(), seeded, SEAT_MODEL_CUTOFF_UNIX_MS - 1);
            read(&last_valid).unwrap();
            let at_cutoff = latest_queued_at(corpus.clone(), seeded, SEAT_MODEL_CUTOFF_UNIX_MS);
            assert!(read(&at_cutoff).unwrap_err().contains("seat deployment"));

            let mut records: Vec<Value> = corpus
                .to_jsonl()
                .unwrap()
                .split(|b| *b == b'\n')
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_slice(line).unwrap())
                .collect();
            let trace = &mut records[2]["data"];
            let arrival = if seeded {
                &mut trace["initial_running"][0]["arrival"]
            } else {
                &mut trace["arrivals"][0]
            };
            arrival
                .as_object_mut()
                .unwrap()
                .remove("queued_at_unix_ms")
                .unwrap();
            let mut missing = Vec::new();
            for record in &records {
                serde_json::to_writer(&mut missing, record).unwrap();
                missing.push(b'\n');
            }
            assert!(Corpus::parse_jsonl(&missing, Split::Tuning)
                .unwrap_err()
                .contains("queued_at_unix_ms"));
        }
    }

    #[test]
    fn frozen_split_file_checks_integrity_and_emits_all_three_measured_statuses() {
        // The exported tuning file carries the mutation proof's name-tie and safety-dominance traces.
        let mut corpus = engine::tests::campaign_fixture();
        let temporary = tempfile::tempdir().unwrap();
        let directory = temporary.path();
        let limits = BTreeMap::from(metrics::PRIORITIES.map(|p| (p.to_owned(), 10_000)));
        let (raw, baseline) = frozen_fixture(&corpus, &limits);
        let tuning_disclosure = disclosure(&corpus, &baseline.results).unwrap();
        let (frozen, baseline_sha) = frozen_split(&raw, &baseline).unwrap();
        // The corpus is the file's verbatim prefix and nothing inside records the file's digest.
        let frozen_sha = corpus::sha256(&frozen);
        assert!(frozen.starts_with(&raw));
        assert_ne!(frozen_sha, baseline.raw_corpus_sha256);
        assert_eq!(
            baseline.results[&0].corpus_sha256,
            baseline.raw_corpus_sha256
        );

        let mut manifest = read_json(Path::new(MANIFEST)).unwrap();
        validate_registration(&manifest).unwrap();
        let mut drifted = manifest.clone();
        drifted["domain"]["priority_weights"]["agentInteractive"] = json!(1);
        assert!(validate_registration(&drifted).is_err());
        manifest["base_commit"] = json!("fixture-base");
        manifest["domain"]["frozen"] = json!(true);
        manifest["domain"]["corpus_id"] = json!(corpus.header.corpus_id);
        manifest["domain"]["benchmark_binary_sha256"] = json!("fixture-binary");
        manifest["domain"]["starvation_bounds_ms"] = json!(limits);
        manifest["hard_gates"] = json!(metrics::gate_definitions(&limits));
        register(&mut manifest, Split::Tuning, &frozen, &baseline_sha);
        let path = directory.join("tuning.frozen.jsonl");
        std::fs::write(&path, &frozen).unwrap();
        let ok = run_split(Split::Tuning, &path, 0, Some("fixture".into())).unwrap();
        assert_eq!(ok.status, "ok");
        assert_eq!(ok.corpus_sha256, frozen_sha);
        // Requested selection is disclosed provenance only: the service model, placements,
        // metrics, gates and reservation digests must not move with it. Only CPU timing varies.
        // Seeded occupants are arrivals too, so the shared base carries one, and every variant
        // differs from the others only in the value set on arrivals and seeded occupants alike.
        let mut seeded = corpus.clone();
        let mut resident = seeded.traces[0].arrivals[0].clone();
        resident.id = "inertness-resident".into();
        seeded.traces[0]
            .initial_running
            .push(corpus::InitialRunning {
                arrival: resident,
                machine: "m01".into(),
                remaining_ms: 500,
            });
        let inert = |selection: Option<corpus::RequestedSelectionProvenance>| {
            let mut variant = seeded.clone();
            for arrival in variant.traces.iter_mut().flat_map(|t| {
                t.arrivals
                    .iter_mut()
                    .chain(t.initial_running.iter_mut().map(|r| &mut r.arrival))
            }) {
                arrival.requested_selection = selection;
            }
            let service = format!("{:?}", service::ServiceModel::build(&variant));
            let result = evaluate(
                &variant,
                &frozen_sha,
                0,
                Some("fixture".into()),
                Some(&baseline.results[&0]),
                &limits,
                0.25,
            )
            .unwrap();
            let mut value = serde_json::to_value(&result).unwrap();
            value["metrics"]
                .as_object_mut()
                .unwrap()
                .remove("dispatcher_cpu_us_per_decision")
                .unwrap();
            for trace in value["per_trace"].as_array_mut().unwrap() {
                trace["metrics"]
                    .as_object_mut()
                    .unwrap()
                    .remove("dispatcher_cpu_us_per_decision")
                    .unwrap();
            }
            (service, value)
        };
        let default = inert(Some(corpus::RequestedSelectionProvenance::Default));
        // Equal variants prove nothing unless the shared seeded base actually replays.
        assert_eq!(default.1["status"], "ok");
        assert!(default.1["per_trace"][0]["raw"]["seeded_entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["entry_id"] == "inertness-resident"));
        assert_eq!(
            inert(Some(corpus::RequestedSelectionProvenance::Full)),
            default
        );
        assert_eq!(inert(None), default);

        // Class-prior exposure on two machines. m1 carries one case per arrival; m2 holds a
        // capped pair below the recorded charge for every arrival but the last, which has no
        // records there, so arrival precedence (above, then unknown, then not above) shows.
        {
            use crate::fleet::placement_facts::HardKeyFacts;
            use crate::fleet::resource_profiles::{ProcessDemand, ProcessEvidence, SlotTree};
            use cairn_common::executor_protocol::{ProcessDemandBasis, ResourceReservationSource};
            const GIB: u64 = 1 << 30;
            let facts = |budget: Option<u64>, bound: Option<u64>| HardKeyFacts {
                total_bytes: Some(128 * GIB),
                standing_bytes: Some(0),
                memory_budget_bytes: budget,
                bound_bytes: bound,
                context: "fixture".into(),
                kernel_kills: true,
                memory_fit_demand_bytes: None,
                memory_fit_floor_bytes: None,
            };
            let prior = ProcessEvidence {
                demand: Some(ProcessDemand {
                    peak_bytes: 8 * GIB,
                    name: Some("rustc".into()),
                    suite: None,
                    measured_on: None,
                    kills_here: None,
                    basis: ProcessDemandBasis::ClassPrior {
                        platform: None,
                        compiles: None,
                    },
                }),
                ..ProcessEvidence::default()
            };
            let mut exposed = corpus.clone();
            exposed.machines.truncate(2);
            assert_eq!(exposed.machines.len(), 2);
            let (m1, m2) = (
                exposed.machines[0].id.clone(),
                exposed.machines[1].id.clone(),
            );
            let mut template = exposed.traces[0].arrivals[0].clone();
            template.reservation.memory_bytes = GIB;
            template.reservation.measured_peak_bytes = None;
            template.reservation.source = ResourceReservationSource::Unmeasured;
            template.hard_key_facts_by_machine =
                BTreeMap::from([(m2.clone(), facts(Some(64 * GIB), Some(GIB)))]);
            template.process_evidence_by_machine = BTreeMap::from([(m2.clone(), prior.clone())]);
            let case = |m1_facts: Option<HardKeyFacts>, m1_evidence: bool| {
                let mut arrival = template.clone();
                if let Some(f) = m1_facts {
                    arrival.hard_key_facts_by_machine.insert(m1.clone(), f);
                }
                if m1_evidence {
                    arrival
                        .process_evidence_by_machine
                        .insert(m1.clone(), prior.clone());
                }
                arrival
            };
            // Budget cap 48 GiB leaves the 8 GiB prior above the recorded 1 GiB.
            let above = case(Some(facts(Some(64 * GIB), None)), true);
            // A 1 GiB service bound caps the prior at 768 MiB, under the recorded 1 GiB.
            let below = case(Some(facts(Some(64 * GIB), Some(GIB))), true);
            // Both caps null: evaluable, and production charges the prior uncapped.
            let uncapped = case(Some(facts(None, None)), true);
            let no_hard_key = case(None, true);
            let mut own_evidence = above.clone();
            own_evidence.reservation.source = ResourceReservationSource::Learned;
            let no_evidence = case(Some(facts(Some(64 * GIB), None)), false);
            let mut above_only_here = above.clone();
            above_only_here.hard_key_facts_by_machine.remove(&m2);
            above_only_here.process_evidence_by_machine.remove(&m2);
            // A tree measured at m1's slot width stamps the replayed charge to 32 GiB, above the
            // prior, yet the pair stays above: exposure compares with the raw recorded 1 GiB.
            let mut stamped = above.clone();
            stamped
                .process_evidence_by_machine
                .get_mut(&m1)
                .unwrap()
                .slot_tree = Some(SlotTree {
                jobs: engine::compile_slots(&exposed.machines[0]).width,
                tree_bytes: 32 * GIB,
            });
            assert_eq!(
                engine::replayed_reservation(&stamped, &exposed.machines[0]).memory_charge_bytes(),
                32 * GIB
            );
            assert_eq!(stamped.reservation.memory_charge_bytes(), GIB);
            exposed.traces.truncate(1);
            exposed.traces[0].arrivals = vec![
                above,
                below,
                uncapped,
                no_hard_key,
                own_evidence,
                no_evidence,
                above_only_here,
                stamped,
            ];
            let [arrivals, pairs] = class_prior_exposure_counts(&exposed).unwrap();
            let counts =
                |above, not_above, no_hard_key_record, no_process_evidence_record| ExposureCounts {
                    above,
                    not_above,
                    no_hard_key_record,
                    no_process_evidence_record,
                };
            assert_eq!(arrivals, counts(4, 2, 1, 1));
            assert_eq!(pairs, counts(4, 9, 2, 1));
            assert_eq!(
                pairs.to_json(),
                json!({"total": 16, "evaluable": 13, "above": 4, "not_above": 9,
                    "unknown": {"no_hard_key_record": 2, "no_process_evidence_record": 1}})
            );
        }

        // Every integrity failure is an error, never a policy outcome. The file must also be
        // self-consistent, since the run has no registration to fall back on.
        let probe = directory.join("probe.jsonl");
        assert!(run_split(Split::Tuning, directory, 0, None)
            .unwrap_err()
            .contains("regular frozen split file"));
        assert!(refused(Split::Tuning, &probe, 99, &frozen).contains("not preregistered"));
        let mut thinned = baseline.clone();
        thinned.results.remove(&1);
        assert!(refused(Split::Tuning, &probe, 1, &seal(&raw, &thinned))
            .contains("baseline seeds differ"));
        let mut stripped = serde_json::to_value(&baseline).unwrap();
        stripped["results"]["0"]["metrics"]
            .as_object_mut()
            .unwrap()
            .remove("completed_entries")
            .unwrap();
        let mut unfrozen_count = raw.clone();
        unfrozen_count.extend(serde_json::to_vec(&stripped).unwrap());
        unfrozen_count.push(b'\n');
        assert!(refused(Split::Tuning, &probe, 0, &unfrozen_count)
            .contains("missing metric completed_entries"));
        let repeated = serde_json::to_string(&baseline).unwrap().replacen(
            "\"results\":{",
            &format!(
                "\"results\":{{\"0\":{},",
                serde_json::to_string(&baseline.results[&0]).unwrap()
            ),
            1,
        );
        let mut repeated_seed = raw.clone();
        repeated_seed.extend(repeated.as_bytes());
        repeated_seed.push(b'\n');
        assert!(
            refused(Split::Tuning, &probe, 0, &repeated_seed).contains("duplicate baseline seed 0")
        );
        let mut tampered = frozen.clone();
        tampered[raw.len() / 2] ^= 1;
        assert!(
            refused(Split::Tuning, &probe, 0, &tampered).contains("frozen corpus digest mismatch")
        );
        assert!(refused(Split::Tuning, &probe, 0, &raw).contains("baseline missing"));
        let mut foreign = baseline.clone();
        foreign.results.get_mut(&0).unwrap().corpus_sha256 = frozen_sha.clone();
        assert!(refused(Split::Tuning, &probe, 0, &seal(&raw, &foreign))
            .contains("baseline identity mismatch"));
        let mut drifted_policy = baseline.clone();
        drifted_policy
            .policy
            .priority_weights
            .insert("agentInteractive".into(), 1);
        assert!(
            refused(Split::Tuning, &probe, 0, &seal(&raw, &drifted_policy))
                .contains("frozen policy disagrees")
        );
        assert!(refused(Split::Heldout, &probe, 0, &frozen).contains("split mismatch"));

        let model = service::ServiceModel::build(&corpus);
        let bad_runs = |multiplier| {
            corpus
                .traces
                .iter()
                .map(|trace| {
                    engine::run_with_policy(
                        &corpus,
                        trace,
                        &model,
                        0,
                        multiplier,
                        engine::tests::Overcommit::default(),
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>()
        };
        let failed = finish_evaluation(
            &corpus,
            &frozen_sha,
            0,
            Some("fixture".into()),
            Some(&baseline.results[&0]),
            (&limits, 0.25),
            [bad_runs(1.25), bad_runs(1.0), bad_runs(2.0)],
        )
        .unwrap();
        assert_eq!(failed.status, "gate_failed");
        assert!(!failed.gates_passed);
        assert!(failed
            .gate_failures
            .iter()
            .all(|g| g.scope == "aggregate" && g.trace_id.is_none()));
        // The service model pools evidence across traces, so every trace loses its history.
        for trace in &mut corpus.traces {
            trace.service_evidence.clear();
            for arrival in &mut trace.arrivals {
                arrival.historical_machine = None;
                arrival.observed_duration_ms = None;
            }
        }
        let unsupported = evaluate(
            &corpus,
            &frozen_sha,
            0,
            Some("fixture".into()),
            None,
            &BTreeMap::new(),
            0.25,
        )
        .unwrap();
        assert_eq!(unsupported.status, "unsupported_counterfactual");
        assert!(unsupported.gates_passed && unsupported.gate_failures.is_empty());

        let mut heldout = engine::tests::fixture();
        heldout.header.split = Split::Heldout;
        for trace in &mut heldout.traces {
            trace.split = Split::Heldout;
        }
        let (heldout_raw, heldout_baseline) = frozen_fixture(&heldout, &limits);
        let (heldout_frozen, heldout_baseline_sha) =
            frozen_split(&heldout_raw, &heldout_baseline).unwrap();
        register(
            &mut manifest,
            Split::Heldout,
            &heldout_frozen,
            &heldout_baseline_sha,
        );
        // The fixture manifest carries freeze's disclosures with the fixture's real values.
        let template_paths = manifest["domain"]["exercised_paths"].clone();
        let template_allowlist = manifest["allowlisted_paths"].clone();
        let mut split_groups = disclosure(&heldout, &heldout_baseline.results).unwrap();
        split_groups.groups += 1;
        assert!(disclose(&mut manifest.clone(), &tuning_disclosure, &split_groups).is_err());
        let mut other_basis = disclosure(&heldout, &heldout_baseline.results).unwrap();
        other_basis.peer_protocol.basis += 1;
        assert!(disclose(&mut manifest.clone(), &tuning_disclosure, &other_basis).is_err());
        let mut instant = disclosure(&heldout, &heldout_baseline.results).unwrap();
        instant.offer_latency_ms.0 = 0;
        assert!(
            disclose(&mut manifest.clone(), &tuning_disclosure, &instant)
                .unwrap_err()
                .contains("offer latency is 0 ms")
        );
        let mut tuning_groups = disclosure(&corpus, &baseline.results).unwrap();
        tuning_groups.groups += 1;
        let mut grouped = manifest.clone();
        disclose(&mut grouped, &tuning_groups, &split_groups).unwrap();
        assert_eq!(
            grouped["domain"]["shared_memory"]["basis"],
            "capture_snapshot"
        );
        let claimed: Vec<_> = grouped["domain"]["exercised_paths"].as_array().unwrap()
            [template_paths.as_array().unwrap().len()..]
            .to_vec();
        let expected: Vec<_> = SHARED_ROOM_FNS
            .iter()
            .map(|f| json!(format!("{SHARED_ROOM}#{f}")))
            .collect();
        assert_eq!(claimed, expected);
        assert_eq!(grouped["allowlisted_paths"], template_allowlist);
        disclose(
            &mut manifest,
            &tuning_disclosure,
            &disclosure(&heldout, &heldout_baseline.results).unwrap(),
        )
        .unwrap();
        let exposed = &manifest["domain"]["class_prior_exposure"]["heldout"];
        let [arrivals, pairs] = class_prior_exposure_counts(&heldout).unwrap();
        assert_eq!(exposed["arrivals"], arrivals.to_json());
        assert_eq!(exposed["pairs"], pairs.to_json());
        let arrival_count: usize = heldout.traces.iter().map(|t| t.arrivals.len()).sum();
        // Hand-built arrivals retain no request join, so every one counts as no_join.
        assert_eq!(
            manifest["domain"]["request_origin_evidence"]["heldout"],
            json!({"request_origin_requested_cadence": 0, "request_origin_ordinary": 0,
                "request_origin_main_cadence": 0, "joined_origin_incomplete": 0,
                "joined_origin_conflict": 0, "no_join": arrival_count})
        );
        assert_eq!(
            manifest["domain"]["admission_kind_evidence"],
            json!({
                "model": "attempt-sentinel-v1",
                "tuning": corpus.admission_kind_evidence(),
                "heldout": {"arrivals": {"command": arrival_count, "residency": 0},
                    "initial_running": {"command": 0, "residency": 0}},
            })
        );
        let unobserved =
            serde_json::to_value(corpus::RunnerEventCoverage::from_rows([]).unwrap()).unwrap();
        assert_eq!(
            manifest["domain"]["runner_event_evidence"],
            json!({"tuning": unobserved, "heldout": unobserved})
        );
        let era = &manifest["domain"]["peer_protocol_era"];
        assert_eq!(
            era["heldout"],
            heldout.peer_protocol_inventory().unwrap().to_json()
        );
        // The hand-built fixtures require no peer feature: nothing is derived or exercised.
        assert_eq!(
            era["heldout"]["basis"],
            engine::tests::HISTORICAL_FIXTURE_PEER_PROTOCOL
        );
        assert_eq!(era["tuning"]["derived_satisfaction"], false);
        assert_eq!(
            exposed["pairs"]["total"].as_u64(),
            Some((heldout.machines.len() * arrival_count) as u64)
        );
        assert_eq!(manifest["domain"]["shared_memory"]["basis"], "none");
        assert_eq!(manifest["domain"]["exercised_paths"], template_paths);
        let worst = heldout_baseline
            .results
            .values()
            .map(|r| r.metrics.unsupported_share)
            .fold(0.0, f64::max);
        let disclosed = &manifest["domain"]["baseline_unsupported_share"]["heldout"];
        assert_eq!(disclosed["share"].as_f64(), Some(worst));
        assert_eq!(disclosed["headroom"].as_f64(), Some(0.25 - worst));
        let selections = manifest["domain"]["requested_selection"]["heldout"]
            .as_object()
            .unwrap();
        assert_eq!(selections.len(), metrics::work_classes().count());
        let counted: u64 = selections
            .values()
            .flat_map(|c| [&c["default"], &c["full"], &c["absent"]])
            .map(|n| n.as_u64().unwrap())
            .sum();
        assert_eq!(
            counted as usize,
            heldout
                .traces
                .iter()
                .map(|t| t.arrivals.len())
                .sum::<usize>()
        );
        assert_eq!(manifest["allowlisted_paths"], template_allowlist);
        let heldout_path = directory.join("heldout.frozen.jsonl");
        std::fs::write(&heldout_path, &heldout_frozen).unwrap();
        let heldout_ok =
            run_split(Split::Heldout, &heldout_path, 0, Some("fixture".into())).unwrap();
        assert_eq!(heldout_ok.status, "ok");
        assert_eq!(heldout_ok.corpus_sha256, corpus::sha256(&heldout_frozen));
        for result in [&ok, &heldout_ok, &failed, &unsupported] {
            let value = serde_json::to_value(result).unwrap();
            assert!(value["metrics"]
                .as_object()
                .unwrap()
                .values()
                .all(Value::is_number));
            assert!(value["per_trace"][0]["metrics"]
                .as_object()
                .unwrap()
                .values()
                .all(Value::is_number));
            let decoded: ResultEnvelope = serde_json::from_value(value).unwrap();
            assert_eq!(decoded.primary, result.primary);
            assert_eq!(decoded.candidate_id, "fixture");
        }
        let mut invalid = ok.clone();
        invalid.metrics.interactive_p95_wait_ms = f64::NAN;
        assert!(validate_result(&invalid).is_err());
        if let Some(path) = std::env::var_os("CAIRN_PLACEMENT_CONTRACT_FIXTURES") {
            let path = PathBuf::from(path);
            atomic_json(&path.join("manifest.json"), &manifest).unwrap();
            atomic_json(&path.join("ok.json"), &ok).unwrap();
            atomic_json(&path.join("heldout_ok.json"), &heldout_ok).unwrap();
            atomic_json(&path.join("gate_failed.json"), &failed).unwrap();
            atomic_json(&path.join("unsupported_counterfactual.json"), &unsupported).unwrap();
            // Runtime fixtures: the self-contained frozen files the native CLI scores.
            atomic_write(&path.join(frozen_name(Split::Tuning)), &frozen, true).unwrap();
            atomic_write(
                &path.join(frozen_name(Split::Heldout)),
                &heldout_frozen,
                true,
            )
            .unwrap();
        }
    }
}
