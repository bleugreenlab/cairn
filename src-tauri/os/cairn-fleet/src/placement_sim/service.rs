//! Split-local service estimates. No shared cache may cross the evaluation boundary.
use super::corpus::{Arrival, Corpus};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const SUPPORT_THRESHOLD: usize = 5;
pub const PRIMARY_MULTIPLIER: f64 = 1.25;
pub const SENSITIVITY_MULTIPLIERS: [f64; 3] = [1.0, 1.25, 2.0];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServiceProvenance {
    Observed,
    Transferred,
    Imputed,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnsupportedReason {
    MachineClassUnsupported,
    NeverRan,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceEstimate {
    pub duration_ms: u64,
    pub provenance: ServiceProvenance,
    pub unsupported_counterfactual: Option<UnsupportedReason>,
    pub missing_warmth_evidence: bool,
}
#[derive(Debug, Clone, Default)]
pub struct WarmthTracker {
    last: BTreeMap<String, Option<String>>,
}
impl WarmthTracker {
    pub fn is_warm(&self, machine: &str, affinity: &Option<String>) -> bool {
        affinity.is_some() && self.last.get(machine) == Some(affinity)
    }
    pub fn record(&mut self, machine: &str, affinity: Option<String>) {
        self.last.insert(machine.to_owned(), affinity);
    }
}
#[derive(Debug, Clone, Default)]
pub struct ServiceModel {
    supported: BTreeMap<(String, String), f64>,
    medians: BTreeMap<(String, String), f64>,
    p75: BTreeMap<String, f64>,
    warmth: BTreeMap<String, f64>,
}
fn quantile(mut values: Vec<u64>, fraction: f64) -> f64 {
    values.sort_unstable();
    if values.is_empty() {
        return 1.0;
    }
    if fraction == 0.5 && values.len().is_multiple_of(2) {
        let middle = values.len() / 2;
        return (values[middle - 1].max(1) as f64 + values[middle].max(1) as f64) / 2.0;
    }
    let rank = ((values.len() as f64 * fraction).ceil() as usize).saturating_sub(1);
    values[rank.min(values.len() - 1)].max(1) as f64
}
fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    if values.len().is_multiple_of(2) {
        (values[middle - 1] + values[middle]) / 2.0
    } else {
        values[middle]
    }
}
impl ServiceModel {
    pub fn build(corpus: &Corpus) -> Self {
        let mut samples: BTreeMap<(String, String), Vec<u64>> = BTreeMap::new();
        let mut classes: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        let mut warmth: BTreeMap<(String, String), (Vec<u64>, Vec<u64>)> = BTreeMap::new();
        // Every trace belongs to the header's split; ignore invalid foreign evidence
        // defensively even though Corpus::load rejects it at the boundary.
        for trace in corpus
            .traces
            .iter()
            .filter(|t| t.split == corpus.header.split)
        {
            for arrival in &trace.arrivals {
                if let (Some(machine), Some(duration)) =
                    (&arrival.historical_machine, arrival.observed_duration_ms)
                {
                    let class = arrival.work_class.as_str().to_owned();
                    samples
                        .entry((machine.clone(), class.clone()))
                        .or_default()
                        .push(duration);
                    classes.entry(class).or_default().push(duration);
                }
            }
            for evidence in &trace.service_evidence {
                let pair = warmth
                    .entry((
                        evidence.machine.clone(),
                        evidence.work_class.as_str().into(),
                    ))
                    .or_default();
                match evidence.warm {
                    Some(true) => pair.0.push(evidence.duration_ms),
                    Some(false) => pair.1.push(evidence.duration_ms),
                    None => {}
                }
            }
        }
        let mut ratios: BTreeMap<String, Vec<f64>> = BTreeMap::new();
        for ((_, class), (warm, cold)) in warmth {
            if !warm.is_empty() && !cold.is_empty() {
                ratios
                    .entry(class)
                    .or_default()
                    .push(quantile(cold, 0.5) / quantile(warm, 0.5));
            }
        }
        let medians = samples
            .iter()
            .map(|(key, values)| (key.clone(), quantile(values.clone(), 0.5)))
            .collect();
        Self {
            medians,
            supported: samples
                .into_iter()
                .filter(|(_, v)| v.len() >= SUPPORT_THRESHOLD)
                .map(|(key, values)| (key, quantile(values, 0.5)))
                .collect(),
            p75: classes
                .into_iter()
                .map(|(key, v)| (key, quantile(v, 0.75)))
                .collect(),
            warmth: ratios
                .into_iter()
                .map(|(key, v)| (key, median(v)))
                .collect(),
        }
    }
    pub fn estimate(
        &self,
        arrival: &Arrival,
        machine: &str,
        warm: bool,
        multiplier: f64,
    ) -> ServiceEstimate {
        let class = arrival.work_class.as_str().to_owned();
        let historical = arrival.historical_machine.as_deref();
        let source = historical
            .and_then(|h| self.supported.get(&(h.into(), class.clone())))
            .copied();
        let target = self
            .supported
            .get(&(machine.into(), class.clone()))
            .copied();
        let observed = arrival.observed_duration_ms.map(|d| d.max(1) as f64);
        let (mut duration, provenance, unsupported) = if let Some(base) =
            observed.filter(|_| historical == Some(machine))
        {
            (base, ServiceProvenance::Observed, None)
        } else if let (Some(base), Some(from), Some(to)) = (observed, source, target) {
            (
                base * (to / from).clamp(0.5, 2.0),
                ServiceProvenance::Transferred,
                None,
            )
        } else {
            let base = observed.unwrap_or_else(|| {
                self.p75.get(&class).copied().unwrap_or_else(|| {
                    super::super::resource_profiles::duration_prior(arrival.command_class) as f64
                })
            });
            let reference = historical
                .and_then(|h| self.medians.get(&(h.into(), class.clone())))
                .copied()
                .unwrap_or_else(|| self.p75.get(&class).copied().unwrap_or(base));
            let slowest = self
                .supported
                .iter()
                .filter(|((_, c), _)| c == &class)
                .map(|(_, duration)| *duration / reference.max(1.0))
                .fold(1.0, f64::max);
            let multiplier = if multiplier.is_finite() && multiplier > 0.0 {
                multiplier
            } else {
                PRIMARY_MULTIPLIER
            };
            (
                base * slowest * multiplier,
                ServiceProvenance::Imputed,
                Some(if observed.is_none() {
                    UnsupportedReason::NeverRan
                } else {
                    UnsupportedReason::MachineClassUnsupported
                }),
            )
        };
        let factor = self.warmth.get(&class).copied().unwrap_or(1.0);
        // Rebase the observed historical warmth onto the counterfactual warmth.
        if warm != arrival.historical_warm {
            duration *= if warm {
                1.0 / factor.max(f64::MIN_POSITIVE)
            } else {
                factor
            };
        }
        ServiceEstimate {
            duration_ms: duration.ceil().clamp(1.0, u64::MAX as f64) as u64,
            provenance,
            unsupported_counterfactual: unsupported,
            missing_warmth_evidence: !self.warmth.contains_key(&class),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::corpus::{
        AdmissionModel, CorpusHeader, Coverage, Derivation, RunnerEventCoverage, SeatModel,
        SizingEra, Split, Trace, SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS,
    };
    use super::super::engine::tests::HISTORICAL_FIXTURE_PEER_PROTOCOL;
    use super::*;
    use serde_json::json;
    fn arrival(id: &str, machine: &str, duration: u64) -> Arrival {
        serde_json::from_value(json!({
            "id":id,"at_ms":0,"queued_at_unix_ms":SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS,"request_origin":"no_join","waiting_since_ms":0,"horizon_ms":10000,"reserve_from_ms":9000,"sequence":0,
            "priority":"reviewCheck","work_class":"reviewChecks","command_class":"cargoTest","admission_kind":"command","mobility":"spillEligible",
            "reservation":{"memoryBytes":0,"diskGrowthBytes":0,"concurrencyUnits":0},
            "learned_estimate":null,"process_evidence_by_machine":{},"requestedSelection":null,"hard_key_facts_by_machine":{},"standing":false,"project":"h:0000000000000000","repository":"h:0000000000000001",
            "affinity":"h:0000000000000002","selector":null,"pinned_machine":null,"home_machine":null,
            "required_peer_features":[],"verdict_platforms":[],"historical_machine":machine,
            "observed_duration_ms":duration,"historical_warm":false,"withdrawal_ms":null,"flags":[]
        })).unwrap()
    }
    #[test]
    fn supported_transfers_clamp_and_imputation_is_split_local_and_sensitive() {
        let mut arrivals = Vec::new();
        for index in 0..5 {
            arrivals.push(arrival(&format!("a{index}"), "m01", 100));
            arrivals.push(arrival(&format!("b{index}"), "m02", 1000));
        }
        let trace = Trace {
            id: "trace".into(),
            split: Split::Tuning,
            source_start_ms: 0,
            duration_ms: 10000,
            offer_latency_ms: 0,
            initially_attached: vec![],
            arrivals,
            initial_running: vec![],
            events: vec![],
            service_evidence: vec![
                super::super::corpus::ServiceEvidence {
                    machine: "m01".into(),
                    work_class: cairn_common::executor_protocol::PlacementWorkClass::ReviewChecks,
                    duration_ms: 100,
                    warm: Some(true),
                },
                super::super::corpus::ServiceEvidence {
                    machine: "m01".into(),
                    work_class: cairn_common::executor_protocol::PlacementWorkClass::ReviewChecks,
                    duration_ms: 200,
                    warm: Some(false),
                },
            ],
        };
        let mut corpus = Corpus {
            header: CorpusHeader {
                corpus_id: "c".into(),
                schema_version: 1,
                sizing_era: SizingEra::Pre8490,
                seat_model: SeatModel::Pre1502,
                peer_protocol_basis: HISTORICAL_FIXTURE_PEER_PROTOCOL,
                admission_model: AdmissionModel::AttemptSentinelV1,
                split: Split::Tuning,
                flags: vec![Derivation::SyntheticQueuedAt],
                command_class_coverage: Coverage::default(),
                exclusions: Default::default(),
                evidence_coverage: Default::default(),
                hard_key_input_coverage: Default::default(),
                release_policy: Default::default(),
                runner_events: RunnerEventCoverage::from_rows([]).unwrap(),
            },
            machines: vec![],
            host_memory_groups: Default::default(),
            traces: vec![trace],
        };
        let model = ServiceModel::build(&corpus);
        let a = corpus.traces[0].arrivals[0].clone();
        assert_eq!(model.estimate(&a, "m01", false, 1.25).duration_ms, 100);
        assert_eq!(model.estimate(&a, "m01", true, 1.25).duration_ms, 50);
        let transferred = model.estimate(&a, "m02", false, 1.25);
        assert_eq!(transferred.provenance, ServiceProvenance::Transferred);
        assert_eq!(transferred.duration_ms, 200);
        let imputed = model.estimate(&a, "m03", false, 1.25);
        assert_eq!(imputed.duration_ms, 1250);
        assert_eq!(
            imputed.unsupported_counterfactual,
            Some(UnsupportedReason::MachineClassUnsupported)
        );
        assert_eq!(model.estimate(&a, "m03", false, 1.0).duration_ms, 1000);
        assert_eq!(model.estimate(&a, "m03", false, 2.0).duration_ms, 2000);
        let mut never = a.clone();
        never.observed_duration_ms = None;
        never.historical_machine = None;
        assert_eq!(
            model
                .estimate(&never, "m01", false, 1.25)
                .unsupported_counterfactual,
            Some(UnsupportedReason::NeverRan)
        );
        let mut foreign = corpus.traces[0].clone();
        foreign.split = Split::Heldout;
        for a in &mut foreign.arrivals {
            a.observed_duration_ms = Some(1);
        }
        corpus.traces.push(foreign);
        assert_eq!(
            ServiceModel::build(&corpus)
                .estimate(&a, "m03", false, 1.25)
                .duration_ms,
            1250
        );
        corpus.traces[0].arrivals.retain(|a| a.id != "b4");
        assert_eq!(
            ServiceModel::build(&corpus)
                .estimate(&corpus.traces[0].arrivals[0], "m02", false, 1.25)
                .provenance,
            ServiceProvenance::Imputed
        );
        corpus.traces[0].arrivals.push(arrival("b4", "m02", 1000));
        corpus.traces[0].arrivals.retain(|a| a.id != "a4");
        assert_eq!(
            ServiceModel::build(&corpus)
                .estimate(&a, "m03", false, 1.25)
                .duration_ms,
            1250
        );
        let mut tracker = WarmthTracker::default();
        assert!(!tracker.is_warm("m01", &None));
        tracker.record("m01", Some("affinity".into()));
        assert!(tracker.is_warm("m01", &Some("affinity".into())));
        tracker.record("m01", None);
        assert!(!tracker.is_warm("m01", &Some("affinity".into())));
    }
}
