//! The closed peer-protocol era a corpus replays under.
//!
//! A corpus stores what its capture saw: each machine's recorded protocol version, and each
//! arrival's required peer features as the names the journal recorded. Both mean what they meant
//! to the journal-writing runner. Extraction records its own build's `EXECUTOR_PROTOCOL_VERSION`
//! as `peer_protocol_basis`, not a measured journal-writer version. Replay uses that declared
//! basis; no preflight binds the two builds. The replaying runner's `PeerFeature` vocabulary and
//! minimum supported protocol have since moved. [`PeerProtocolEra`] is the one translation
//! between the two: candidate filtering, the independent audit (and through both, every
//! capacity-replacement event's machine) and extraction read nothing else.
use super::corpus::{Arrival, Corpus, Machine};
use cairn_common::executor_protocol::{
    PeerFeature, PeerProtocol, EXECUTOR_PROTOCOL_VERSION, MIN_SUPPORTED_EXECUTOR_PROTOCOL,
};
use cairn_common::wire_vocabulary::CellAdmissionKind;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

/// A `PeerFeature` gate deleted when the minimum supported protocol rose past it. A corpus
/// captured before the deletion can still require it by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RetiredPeerFeature {
    /// The variant's name, as the journal recorded it.
    pub name: &'static str,
    /// The version whose ledger paragraph gated it.
    pub since: u32,
    /// The first runner protocol whose `PeerFeature` no longer has it.
    pub retired_in: u32,
    /// A `main` commit from before the retirement whose ledger still gated the feature: the
    /// immutable source the row's other fields are read from.
    pub gated_at: &'static str,
    /// The provenance of the change that deleted the gate and raised the minimum. A row added by
    /// the retiring PR itself names the retiring issue (`"cairn://p/cairn/<N>"`), never a commit
    /// SHA: the issue exists from filing, so the row does not change when the branch is carried
    /// or squash-merged, and it resolves to both the PR and the landing commit. A branch SHA
    /// changes on every carry and is never the commit that lands on `main`. Rows written after
    /// their retirement had already landed may name that `main` commit instead.
    pub retired_by: &'static str,
    /// The minimum established by that retiring revision.
    pub minimum_raised_to: u32,
}

/// Closed: a recorded name that is neither here nor in `PeerFeature::ALL` is refused, never
/// dropped. Each entry is historical source, read at the last commit that still had the variant.
pub const RETIRED_PEER_FEATURES: [RetiredPeerFeature; 26] = [
    // `Older executors: gated by [`PeerFeature::WholeMemoryCharge`]` under `Version 185` in
    // `executor_protocol.rs` at 1c70cbb9c7a8 (protocol 192). 2350a07c8702 (protocol 193)
    // replaced that line with a raise of the minimum to 185 and deleted the variant.
    RetiredPeerFeature {
        name: "WholeMemoryCharge",
        since: 185,
        retired_in: 193,
        gated_at: "1c70cbb9c7a8",
        retired_by: "2350a07c8702",
        minimum_raised_to: 185,
    },
    // `Older executors: gated by [`PeerFeature::ItemSandboxMode`]` under `Version 186` at
    // 190e0e511728 (protocol 193). 245dd9c332ee (protocol 194) replaced it with a raise of the
    // minimum to 186 and deleted the variant.
    RetiredPeerFeature {
        name: "ItemSandboxMode",
        since: 186,
        retired_in: 194,
        gated_at: "190e0e511728",
        retired_by: "245dd9c332ee",
        minimum_raised_to: 186,
    },
    RetiredPeerFeature {
        name: "LiveStorageGuard",
        since: 187,
        retired_in: 195,
        gated_at: "17a65dbffb3969c6268fdd20dc92767b6b0b99ba",
        retired_by: "037cbb066ec292b88dc0f7e6e33178cedeebe5ca",
        minimum_raised_to: 187,
    },
    RetiredPeerFeature {
        name: "BoundedBatchPreparation",
        since: 188,
        retired_in: 196,
        gated_at: "f52b55611b9b74aec5d1af1e885c4faa3ba4b9dc",
        retired_by: "4a338592cde6096d9f9ba8fab6eb52df543a20ec",
        minimum_raised_to: 188,
    },
    RetiredPeerFeature {
        name: "HealthOnlyUpdate",
        since: 189,
        retired_in: 197,
        gated_at: "813b588eb72eeb4af7eb8f4cfd8d584f06eeddc5",
        retired_by: "f8ff8e29930e46b3fc47ed09625f577706e36302",
        minimum_raised_to: 189,
    },
    RetiredPeerFeature {
        name: "OperatorLoginShell",
        since: 190,
        retired_in: 198,
        gated_at: "f9e16d4496549027ec91f7e936b3c3d7f2d2020e",
        retired_by: "cairn://p/cairn/8888",
        minimum_raised_to: 190,
    },
    RetiredPeerFeature {
        name: "BlobPeerTransfer",
        since: 191,
        retired_in: 199,
        gated_at: "27a9fcfc2fffe6282e20780ddf3b8bb0de17fcd4",
        retired_by: "cairn://p/cairn/8794",
        minimum_raised_to: 191,
    },
    RetiredPeerFeature {
        name: "OperatorUnsandboxed",
        since: 192,
        retired_in: 200,
        gated_at: "70e03abd78918530a5cbfafca11560df31d60651",
        retired_by: "cairn://p/cairn/9095",
        minimum_raised_to: 192,
    },
    RetiredPeerFeature {
        name: "PreviewSandbox",
        since: 193,
        retired_in: 201,
        gated_at: "b648a486960f38875489d8c5e4724729c40ed877",
        retired_by: "cairn://p/cairn/9125",
        minimum_raised_to: 193,
    },
    RetiredPeerFeature {
        name: "ResidencySupersededRefusal",
        since: 194,
        retired_in: 202,
        gated_at: "bee179763530957ae0d97e44a4edbb343054f78a",
        retired_by: "cairn://p/cairn/9281",
        minimum_raised_to: 194,
    },
    RetiredPeerFeature {
        name: "LocalWeightReuse",
        since: 195,
        retired_in: 203,
        gated_at: "037cbb066ec2",
        retired_by: "cairn://p/cairn/9088",
        minimum_raised_to: 195,
    },
    RetiredPeerFeature {
        name: "ResidencyBesideAlone",
        since: 196,
        retired_in: 204,
        gated_at: "0f0e9a48574e77cb063785c38074a89c4688f707",
        retired_by: "cairn://p/cairn/9344",
        minimum_raised_to: 196,
    },
    RetiredPeerFeature {
        name: "BranchPreviewResidency",
        since: 197,
        retired_in: 205,
        gated_at: "5986db18e954",
        retired_by: "cairn://p/cairn/9431",
        minimum_raised_to: 197,
    },
    RetiredPeerFeature {
        name: "StatedAdmission",
        since: 198,
        retired_in: 206,
        gated_at: "32f346153afb",
        retired_by: "cairn://p/cairn/9596",
        minimum_raised_to: 198,
    },
    RetiredPeerFeature {
        name: "ObjectPlaneMirror",
        since: 199,
        retired_in: 207,
        gated_at: "ebd7d225354d",
        retired_by: "cairn://p/cairn/9885",
        minimum_raised_to: 199,
    },
    RetiredPeerFeature {
        name: "WithheldLogins",
        since: 200,
        retired_in: 208,
        gated_at: "18c8f55ac269",
        retired_by: "cairn://p/cairn/9890",
        minimum_raised_to: 200,
    },
    RetiredPeerFeature {
        name: "OperatorActStop",
        since: 201,
        retired_in: 209,
        gated_at: "6a9c04021c65",
        retired_by: "cairn://p/cairn/9983",
        minimum_raised_to: 201,
    },
    RetiredPeerFeature {
        name: "PreviewTemp",
        since: 202,
        retired_in: 210,
        gated_at: "545117ab8a87",
        retired_by: "cairn://p/cairn/9882",
        minimum_raised_to: 202,
    },
    RetiredPeerFeature {
        name: "StandingGrants",
        since: 203,
        retired_in: 211,
        gated_at: "fda1bec7b1f0",
        retired_by: "cairn://p/cairn/10113",
        minimum_raised_to: 203,
    },
    RetiredPeerFeature {
        name: "HeldScratchInput",
        since: 204,
        retired_in: 212,
        gated_at: "cairn://p/cairn/9344",
        retired_by: "cairn://p/cairn/10117",
        minimum_raised_to: 204,
    },
    RetiredPeerFeature {
        name: "MergeQueueLanes",
        since: 205,
        retired_in: 213,
        gated_at: "cairn://p/cairn/9431",
        retired_by: "cairn://p/cairn/10141",
        minimum_raised_to: 205,
    },
    RetiredPeerFeature {
        name: "IdleMemoryFallback",
        since: 206,
        retired_in: PeerFeature::WarmCellRoom.since(),
        gated_at: "cairn://p/cairn/9596",
        retired_by: "cairn://p/cairn/10211",
        minimum_raised_to: 206,
    },
    RetiredPeerFeature {
        name: "ExecutorPrivateRoots",
        since: 207,
        retired_in: PeerFeature::WindowsPublisherCorroboration.since(),
        gated_at: "cairn://p/cairn/9885",
        retired_by: "cairn://p/cairn/9942",
        minimum_raised_to: 207,
    },
    RetiredPeerFeature {
        name: "KernelFloor",
        since: 208,
        retired_in: PeerFeature::PairedInferenceWitness.since(),
        gated_at: "cairn://p/cairn/9890",
        retired_by: "cairn://p/cairn/9964",
        minimum_raised_to: 208,
    },
    RetiredPeerFeature {
        name: "ExactScratchContention",
        since: 209,
        retired_in: PeerFeature::ProjectCaches.since(),
        gated_at: "cairn://p/cairn/9983",
        retired_by: "cairn://p/cairn/10139",
        minimum_raised_to: 209,
    },
    RetiredPeerFeature {
        name: "AdapterStaging",
        since: 210,
        retired_in: PeerFeature::DedicatedAdapterStaging.since(),
        gated_at: "cairn://p/cairn/9882",
        retired_by: "cairn://p/cairn/10337",
        minimum_raised_to: 210,
    },
];

/// What a recorded requirement means under an era.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequiredPeerFeature {
    /// A live gate: the machine's replayed protocol must support it.
    Gated(PeerFeature),
    /// A retired gate. Every protocol replay accepts is at or above the minimum, which is at or
    /// above its `since`, so its satisfaction is derived rather than checked.
    ImpliedByMinimum(RetiredPeerFeature),
}

impl RequiredPeerFeature {
    pub fn satisfied_by(self, peer: PeerProtocol) -> bool {
        match self {
            Self::Gated(feature) => peer.supports(feature),
            Self::ImpliedByMinimum(_) => true,
        }
    }
}

/// The declared extraction protocol, against which recorded versions and feature names are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerProtocolEra {
    basis: u32,
}

impl PeerProtocolEra {
    /// The declared extraction era. A basis newer than this runner, or older than the oldest
    /// executor it accepts, cannot be replayed faithfully.
    pub fn of(basis: u32) -> Result<Self, String> {
        if basis > EXECUTOR_PROTOCOL_VERSION {
            return Err(format!(
                "peer_protocol_basis {basis} is above this runner's v{EXECUTOR_PROTOCOL_VERSION}"
            ));
        }
        if basis < MIN_SUPPORTED_EXECUTOR_PROTOCOL {
            return Err(format!(
                "peer_protocol_basis {basis} is below minimum v{MIN_SUPPORTED_EXECUTOR_PROTOCOL}"
            ));
        }
        Ok(Self { basis })
    }

    pub fn basis(self) -> u32 {
        self.basis
    }

    /// The protocol replay holds a machine recorded at `recorded` to: exactly that version, with
    /// exactly its own features, the basis included. No feature newer than the basis can be
    /// required of a machine (see [`Self::requirement`]), so feature admission needs no
    /// promotion, and a peer-dependent judgement such as [`Self::judged_kind`] sees the recorded
    /// peer. A machine above the basis or below this runner's minimum cannot be replayed
    /// faithfully.
    pub fn machine(self, recorded: u32) -> Result<PeerProtocol, String> {
        let basis = self.basis;
        if recorded > basis {
            return Err(format!(
                "peer protocol {recorded} is above peer_protocol_basis {basis}"
            ));
        }
        match PeerProtocol::accept(recorded) {
            Some(peer) => Ok(peer),
            None => Err(format!(
                "peer protocol {recorded} is below minimum v{MIN_SUPPORTED_EXECUTOR_PROTOCOL}"
            )),
        }
    }

    /// What the recorded requirement `name` means under this era. A live feature newer than the
    /// basis cannot have been required by its capture. A name `PeerFeature` no longer has resolves
    /// only through [`RETIRED_PEER_FEATURES`]; any other name is refused.
    pub fn requirement(self, name: &str) -> Result<RequiredPeerFeature, String> {
        let basis = self.basis;
        if let Some(feature) = PeerFeature::ALL.into_iter().find(|f| f.name() == name) {
            let since = feature.since();
            if since > basis {
                return Err(format!(
                    "peer feature {name} needs v{since}, above peer_protocol_basis {basis}"
                ));
            }
            return Ok(RequiredPeerFeature::Gated(feature));
        }
        let Some(retired) = RETIRED_PEER_FEATURES.into_iter().find(|r| r.name == name) else {
            return Err(format!("unknown peer feature {name}"));
        };
        self.implied_by_minimum(retired)?;
        Ok(RequiredPeerFeature::ImpliedByMinimum(retired))
    }

    /// A retired name's satisfaction is derived from the minimum, so it needs the minimum to cover
    /// its `since` and a basis that predates its retirement.
    fn implied_by_minimum(self, retired: RetiredPeerFeature) -> Result<(), String> {
        let basis = self.basis;
        let name = retired.name;
        let since = retired.since;
        let retired_in = retired.retired_in;
        if basis >= retired_in {
            return Err(format!(
                "peer feature {name} was retired in v{retired_in}, at or before basis {basis}"
            ));
        }
        if since > MIN_SUPPORTED_EXECUTOR_PROTOCOL {
            return Err(format!(
                "retired {name} v{since} is above minimum v{MIN_SUPPORTED_EXECUTOR_PROTOCOL}"
            ));
        }
        Ok(())
    }

    pub fn requirements(self, names: &[String]) -> Result<Vec<RequiredPeerFeature>, String> {
        names.iter().map(|name| self.requirement(name)).collect()
    }

    /// Whether replay may place `entry` on `machine` as far as peer protocol goes. It fails closed
    /// on anything the era refuses, although corpus validation refuses that before replay starts.
    pub fn admits(self, entry: &Arrival, machine: &Machine) -> bool {
        let Ok(peer) = self.machine(machine.peer_protocol_version) else {
            return false;
        };
        entry
            .required_peer_features
            .iter()
            .all(|name| self.requirement(name).is_ok_and(|r| r.satisfied_by(peer)))
    }

    /// The admission kind a runner judges for recorded `kind` on `machine`: production's one
    /// judgement, applied to the machine's recorded peer. Corpus validation reads every machine
    /// through [`Self::machine`] first, so a refusal here is a harness fault, returned rather
    /// than defaulted.
    pub fn judged_kind(
        self,
        kind: CellAdmissionKind,
        machine: &Machine,
    ) -> Result<CellAdmissionKind, String> {
        let peer = self
            .machine(machine.peer_protocol_version)
            .map_err(|error| format!("machine {}: {error}", machine.id))?;
        // Every peer replay accepts is at or above the minimum, past the retired
        // `ResidencyBesideAlone` gate, so it judges each kind as itself.
        let _ = peer;
        Ok(kind)
    }

    /// The distinct retired names `arrival` requires.
    fn retired_names(self, arrival: &Arrival) -> Result<BTreeSet<&'static str>, String> {
        let mut names = BTreeSet::new();
        for required in self.requirements(&arrival.required_peer_features)? {
            if let RequiredPeerFeature::ImpliedByMinimum(retired) = required {
                names.insert(retired.name);
            }
        }
        Ok(names)
    }
}

/// What freeze discloses about one split's peer-protocol era, counted from the stored bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerProtocolInventory {
    pub basis: u32,
    /// Snapshot machines by recorded protocol version.
    pub machine_versions: BTreeMap<u32, u64>,
    /// Capacity-replacement events' machines by recorded protocol version, counted apart from
    /// the snapshot.
    pub capacity_event_versions: BTreeMap<u32, u64>,
    /// Every retired-table name, with the arrivals and seeded occupants that require it.
    pub retired_requirements: BTreeMap<&'static str, RetiredRequirementCounts>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct RetiredRequirementCounts {
    pub arrivals: u64,
    pub seeded_occupants: u64,
}

impl PeerProtocolInventory {
    /// Whether any requirement was satisfied only by derivation through the retired table, rather
    /// than checked against a recorded version.
    pub fn derived_satisfaction(&self) -> bool {
        self.retired_requirements
            .values()
            .any(|counts| counts.arrivals + counts.seeded_occupants > 0)
    }

    pub fn to_json(&self) -> Value {
        json!({
            "basis": self.basis,
            "machine_versions": self.machine_versions,
            "capacity_event_versions": self.capacity_event_versions,
            "retired_requirements": self.retired_requirements,
            "derived_satisfaction": self.derived_satisfaction(),
        })
    }
}

/// Freeze's `peer_protocol_era` disclosure: the constants replay read, the retired table, and each
/// split's inventory. Both splits come from one capture, so they must share one basis.
pub fn disclosure(
    tuning: &PeerProtocolInventory,
    heldout: &PeerProtocolInventory,
) -> Result<Value, String> {
    if tuning.basis != heldout.basis {
        return Err("peer_protocol_basis differs between splits".into());
    }
    Ok(json!({
        "runner_protocol": EXECUTOR_PROTOCOL_VERSION,
        "minimum_supported_protocol": MIN_SUPPORTED_EXECUTOR_PROTOCOL,
        "retired_features": RETIRED_PEER_FEATURES,
        "tuning": tuning.to_json(),
        "heldout": heldout.to_json(),
    }))
}

impl Corpus {
    /// The era every replay consumer reads, once every recorded version and requirement has been
    /// read through it: the snapshot machines, every capacity-replacement event's machine, and
    /// every arrival and seeded occupant.
    pub fn peer_protocol_era(&self) -> Result<PeerProtocolEra, String> {
        let era = PeerProtocolEra::of(self.header.peer_protocol_basis)?;
        for machine in &self.machines {
            if let Err(error) = era.machine(machine.peer_protocol_version) {
                return Err(format!("machine {}: {error}", machine.id));
            }
        }
        for trace in &self.traces {
            for event in &trace.events {
                let Some(machine) = &event.capacity else {
                    continue;
                };
                if let Err(error) = era.machine(machine.peer_protocol_version) {
                    return Err(format!("capacity event {}: {error}", machine.id));
                }
            }
            for arrival in &trace.arrivals {
                if let Err(error) = era.requirements(&arrival.required_peer_features) {
                    return Err(format!("arrival {}: {error}", arrival.id));
                }
            }
            for running in &trace.initial_running {
                if let Err(error) = era.requirements(&running.arrival.required_peer_features) {
                    return Err(format!("seeded occupant {}: {error}", running.arrival.id));
                }
            }
        }
        Ok(era)
    }

    /// Counts, from the stored bytes, what freeze discloses about the split's peer-protocol era.
    pub fn peer_protocol_inventory(&self) -> Result<PeerProtocolInventory, String> {
        let era = self.peer_protocol_era()?;
        let mut inventory = PeerProtocolInventory {
            basis: era.basis(),
            machine_versions: BTreeMap::new(),
            capacity_event_versions: BTreeMap::new(),
            retired_requirements: RETIRED_PEER_FEATURES
                .iter()
                .map(|retired| (retired.name, RetiredRequirementCounts::default()))
                .collect(),
        };
        for machine in &self.machines {
            *inventory
                .machine_versions
                .entry(machine.peer_protocol_version)
                .or_default() += 1;
        }
        for trace in &self.traces {
            for event in &trace.events {
                if let Some(machine) = &event.capacity {
                    *inventory
                        .capacity_event_versions
                        .entry(machine.peer_protocol_version)
                        .or_default() += 1;
                }
            }
            for arrival in &trace.arrivals {
                for name in era.retired_names(arrival)? {
                    inventory
                        .retired_requirements
                        .entry(name)
                        .or_default()
                        .arrivals += 1;
                }
            }
            for running in &trace.initial_running {
                for name in era.retired_names(&running.arrival)? {
                    inventory
                        .retired_requirements
                        .entry(name)
                        .or_default()
                        .seeded_occupants += 1;
                }
            }
        }
        Ok(inventory)
    }
}

#[cfg(test)]
mod tests {
    use super::super::corpus::{InitialRunning, MachineEvent, MachineEventKind, Split};
    use super::super::engine::run_trace;
    use super::super::engine::tests::{
        fixture, fixture_at_oldest_live_gate, HISTORICAL_FIXTURE_PEER_PROTOCOL as HISTORICAL,
    };
    use super::super::service::ServiceModel;
    use super::*;

    #[test]
    fn every_machine_replays_at_its_recorded_version_the_basis_included() {
        for basis in [HISTORICAL, EXECUTOR_PROTOCOL_VERSION] {
            let era = PeerProtocolEra::of(basis).unwrap();
            for version in MIN_SUPPORTED_EXECUTOR_PROTOCOL..=basis {
                let replayed = era.machine(version).unwrap();
                assert_eq!(
                    replayed,
                    PeerProtocol::accept(version).unwrap(),
                    "v{version}"
                );
                assert_eq!(replayed.version(), version);
            }
        }
        // A machine at the basis is not promoted: it lacks every gate newer than the basis.
        let at_basis = PeerProtocolEra::of(HISTORICAL)
            .unwrap()
            .machine(HISTORICAL)
            .unwrap();
        for feature in PeerFeature::ALL {
            assert_eq!(
                at_basis.supports(feature),
                feature.since() <= HISTORICAL,
                "{}",
                feature.name()
            );
        }
    }

    #[test]
    fn judged_kind_reads_the_recorded_peer_and_never_replays_the_command_era() {
        use cairn_common::wire_vocabulary::CellAdmissionKind::{Command, Residency};
        let mut machine = fixture().machines[0].clone();
        let current = EXECUTOR_PROTOCOL_VERSION;
        for (basis, recorded) in [
            (HISTORICAL, HISTORICAL),
            (current, HISTORICAL),
            (current, current),
        ] {
            let era = PeerProtocolEra::of(basis).unwrap();
            machine.peer_protocol_version = recorded;
            let context = format!("basis {basis}, recorded {recorded}");
            assert_eq!(era.judged_kind(Command, &machine), Ok(Command), "{context}");
            assert_eq!(
                era.judged_kind(Residency, &machine),
                Ok(Residency),
                "{context}"
            );
        }
        // A v195 peer judged an acquisition as a command. That era is below the minimum, so a
        // capture from it is refused rather than read with today's judgement.
        let command_era = 195;
        assert!(command_era < MIN_SUPPORTED_EXECUTOR_PROTOCOL);
        let error = PeerProtocolEra::of(command_era).unwrap_err();
        assert!(error.contains("below minimum"), "{error}");
        machine.peer_protocol_version = command_era;
        let error = PeerProtocolEra::of(HISTORICAL)
            .unwrap()
            .judged_kind(Residency, &machine)
            .unwrap_err();
        assert!(error.contains("below minimum"), "{error}");
        for basis in MIN_SUPPORTED_EXECUTOR_PROTOCOL..=EXECUTOR_PROTOCOL_VERSION {
            let era = PeerProtocolEra::of(basis).unwrap();
            for recorded in MIN_SUPPORTED_EXECUTOR_PROTOCOL..=basis {
                machine.peer_protocol_version = recorded;
                for kind in [Command, Residency] {
                    assert_eq!(era.judged_kind(kind, &machine), Ok(kind));
                }
            }
            for refused in [basis + 1, MIN_SUPPORTED_EXECUTOR_PROTOCOL - 1] {
                machine.peer_protocol_version = refused;
                let error = era.judged_kind(Residency, &machine).unwrap_err();
                assert!(error.starts_with("machine m01: peer protocol"), "{error}");
            }
        }
    }

    #[test]
    fn newer_machines_below_minimum_machines_and_invalid_bases_are_refused() {
        let era = PeerProtocolEra::of(HISTORICAL).unwrap();
        assert!(era.machine(HISTORICAL + 1).is_err());
        assert!(era.machine(EXECUTOR_PROTOCOL_VERSION).is_err());
        assert!(era.machine(MIN_SUPPORTED_EXECUTOR_PROTOCOL - 1).is_err());
        assert!(era.machine(0).is_err());
        for basis in [
            0,
            MIN_SUPPORTED_EXECUTOR_PROTOCOL - 1,
            EXECUTOR_PROTOCOL_VERSION + 1,
        ] {
            assert!(PeerProtocolEra::of(basis).is_err(), "{basis}");
        }
        assert!(PeerProtocolEra::of(MIN_SUPPORTED_EXECUTOR_PROTOCOL).is_ok());
        assert!(PeerProtocolEra::of(EXECUTOR_PROTOCOL_VERSION).is_ok());
    }

    #[test]
    fn a_live_feature_newer_than_the_basis_and_every_unknown_name_are_refused() {
        for feature in PeerFeature::ALL {
            let name = feature.name();
            let at_since = PeerProtocolEra::of(feature.since()).unwrap();
            assert_eq!(
                at_since.requirement(name),
                Ok(RequiredPeerFeature::Gated(feature))
            );
            let before = PeerProtocolEra::of(feature.since() - 1).unwrap();
            assert!(before.requirement(name).is_err(), "{name}");
        }
        for basis in MIN_SUPPORTED_EXECUTOR_PROTOCOL..=EXECUTOR_PROTOCOL_VERSION {
            let era = PeerProtocolEra::of(basis).unwrap();
            for name in ["", "NoSuchFeature", "wholeMemoryCharge"] {
                let error = era.requirement(name).unwrap_err();
                assert!(error.contains("unknown peer feature"), "{basis} {error}");
            }
        }
    }

    #[test]
    fn a_retired_name_is_implied_by_the_minimum_only_under_a_basis_before_its_retirement() {
        let table: Vec<_> = RETIRED_PEER_FEATURES
            .iter()
            .map(|retired| {
                (
                    retired.name,
                    retired.since,
                    retired.retired_in,
                    retired.gated_at,
                    retired.retired_by,
                    retired.minimum_raised_to,
                )
            })
            .collect();
        assert_eq!(
            table,
            [
                (
                    "WholeMemoryCharge",
                    185,
                    193,
                    "1c70cbb9c7a8",
                    "2350a07c8702",
                    185
                ),
                (
                    "ItemSandboxMode",
                    186,
                    194,
                    "190e0e511728",
                    "245dd9c332ee",
                    186
                ),
                (
                    "LiveStorageGuard",
                    187,
                    195,
                    "17a65dbffb3969c6268fdd20dc92767b6b0b99ba",
                    "037cbb066ec292b88dc0f7e6e33178cedeebe5ca",
                    187
                ),
                (
                    "BoundedBatchPreparation",
                    188,
                    196,
                    "f52b55611b9b74aec5d1af1e885c4faa3ba4b9dc",
                    "4a338592cde6096d9f9ba8fab6eb52df543a20ec",
                    188
                ),
                (
                    "HealthOnlyUpdate",
                    189,
                    197,
                    "813b588eb72eeb4af7eb8f4cfd8d584f06eeddc5",
                    "f8ff8e29930e46b3fc47ed09625f577706e36302",
                    189
                ),
                (
                    "OperatorLoginShell",
                    190,
                    198,
                    "f9e16d4496549027ec91f7e936b3c3d7f2d2020e",
                    "cairn://p/cairn/8888",
                    190
                ),
                (
                    "BlobPeerTransfer",
                    191,
                    199,
                    "27a9fcfc2fffe6282e20780ddf3b8bb0de17fcd4",
                    "cairn://p/cairn/8794",
                    191
                ),
                (
                    "OperatorUnsandboxed",
                    192,
                    200,
                    "70e03abd78918530a5cbfafca11560df31d60651",
                    "cairn://p/cairn/9095",
                    192
                ),
                (
                    "PreviewSandbox",
                    193,
                    201,
                    "b648a486960f38875489d8c5e4724729c40ed877",
                    "cairn://p/cairn/9125",
                    193
                ),
                (
                    "ResidencySupersededRefusal",
                    194,
                    202,
                    "bee179763530957ae0d97e44a4edbb343054f78a",
                    "cairn://p/cairn/9281",
                    194
                ),
                (
                    "LocalWeightReuse",
                    195,
                    203,
                    "037cbb066ec2",
                    "cairn://p/cairn/9088",
                    195
                ),
                (
                    "ResidencyBesideAlone",
                    196,
                    204,
                    "0f0e9a48574e77cb063785c38074a89c4688f707",
                    "cairn://p/cairn/9344",
                    196
                ),
                (
                    "BranchPreviewResidency",
                    197,
                    205,
                    "5986db18e954",
                    "cairn://p/cairn/9431",
                    197
                ),
                (
                    "StatedAdmission",
                    198,
                    206,
                    "32f346153afb",
                    "cairn://p/cairn/9596",
                    198
                ),
                (
                    "ObjectPlaneMirror",
                    199,
                    207,
                    "ebd7d225354d",
                    "cairn://p/cairn/9885",
                    199
                ),
                (
                    "WithheldLogins",
                    200,
                    208,
                    "18c8f55ac269",
                    "cairn://p/cairn/9890",
                    200
                ),
                (
                    "OperatorActStop",
                    201,
                    209,
                    "6a9c04021c65",
                    "cairn://p/cairn/9983",
                    201
                ),
                (
                    "PreviewTemp",
                    202,
                    210,
                    "545117ab8a87",
                    "cairn://p/cairn/9882",
                    202
                ),
                (
                    "StandingGrants",
                    203,
                    211,
                    "fda1bec7b1f0",
                    "cairn://p/cairn/10113",
                    203
                ),
                (
                    "HeldScratchInput",
                    204,
                    212,
                    "cairn://p/cairn/9344",
                    "cairn://p/cairn/10117",
                    204
                ),
                (
                    "MergeQueueLanes",
                    205,
                    213,
                    "cairn://p/cairn/9431",
                    "cairn://p/cairn/10141",
                    205
                ),
                (
                    "IdleMemoryFallback",
                    206,
                    PeerFeature::WarmCellRoom.since(),
                    "cairn://p/cairn/9596",
                    "cairn://p/cairn/10211",
                    206
                ),
                (
                    "ExecutorPrivateRoots",
                    207,
                    PeerFeature::WindowsPublisherCorroboration.since(),
                    "cairn://p/cairn/9885",
                    "cairn://p/cairn/9942",
                    207
                ),
                (
                    "KernelFloor",
                    208,
                    PeerFeature::PairedInferenceWitness.since(),
                    "cairn://p/cairn/9890",
                    "cairn://p/cairn/9964",
                    208
                ),
                (
                    "ExactScratchContention",
                    209,
                    PeerFeature::ProjectCaches.since(),
                    "cairn://p/cairn/9983",
                    "cairn://p/cairn/10139",
                    209
                ),
                (
                    "AdapterStaging",
                    210,
                    PeerFeature::DedicatedAdapterStaging.since(),
                    "cairn://p/cairn/9882",
                    "cairn://p/cairn/10337",
                    210
                ),
            ]
        );
        assert!(RETIRED_PEER_FEATURES
            .windows(2)
            .all(|pair| pair[0].since < pair[1].since));
        for retired in RETIRED_PEER_FEATURES {
            let name = retired.name;
            assert!(!retired.gated_at.is_empty(), "{name}");
            assert!(!retired.retired_by.is_empty(), "{name}");
            assert!(PeerFeature::ALL.iter().all(|live| live.name() != name));
            assert!(retired.since <= retired.minimum_raised_to, "{name}");
            assert!(
                retired.minimum_raised_to <= MIN_SUPPORTED_EXECUTOR_PROTOCOL,
                "{name}"
            );
            assert!(retired.retired_in <= EXECUTOR_PROTOCOL_VERSION, "{name}");
            for basis in MIN_SUPPORTED_EXECUTOR_PROTOCOL..=EXECUTOR_PROTOCOL_VERSION {
                let era = PeerProtocolEra::of(basis).unwrap();
                if basis >= retired.retired_in {
                    assert!(era.requirement(name).is_err(), "{name} under {basis}");
                    continue;
                }
                let required = era.requirement(name).unwrap();
                assert_eq!(required, RequiredPeerFeature::ImpliedByMinimum(retired));
                for version in MIN_SUPPORTED_EXECUTOR_PROTOCOL..=basis {
                    assert!(required.satisfied_by(era.machine(version).unwrap()));
                }
            }
        }
        let above_minimum = RetiredPeerFeature {
            name: "AboveMinimum",
            since: MIN_SUPPORTED_EXECUTOR_PROTOCOL + 1,
            retired_in: EXECUTOR_PROTOCOL_VERSION + 1,
            gated_at: "synthetic",
            retired_by: "synthetic",
            minimum_raised_to: MIN_SUPPORTED_EXECUTOR_PROTOCOL + 1,
        };
        let era = PeerProtocolEra::of(EXECUTOR_PROTOCOL_VERSION).unwrap();
        assert!(era.implied_by_minimum(above_minimum).is_err());
    }

    #[test]
    fn retired_requirements_keep_their_bytes_and_are_counted_as_derived() {
        let mut corpus = fixture();
        assert_eq!(corpus.header.peer_protocol_basis, HISTORICAL);
        let mut resident = corpus.traces[0].arrivals[0].clone();
        resident.id = "retired-resident".into();
        resident.required_peer_features = vec!["HeldScratchInput".into(), "MergeQueueLanes".into()];
        corpus.traces[0].initial_running.push(InitialRunning {
            arrival: resident,
            machine: "m01".into(),
            remaining_ms: 500,
        });
        corpus.traces[0].arrivals[0].required_peer_features = vec!["HeldScratchInput".into()];
        let bytes = corpus.to_jsonl().unwrap();
        let text = String::from_utf8(bytes.clone()).unwrap();
        let arrival = r#""required_peer_features":["HeldScratchInput"]"#;
        let seeded = r#""required_peer_features":["HeldScratchInput","MergeQueueLanes"]"#;
        assert!(text.contains(arrival) && text.contains(seeded));
        let parsed = Corpus::parse_jsonl(&bytes, Split::Tuning).unwrap();
        assert_eq!(parsed.to_jsonl().unwrap(), bytes);
        assert_eq!(
            parsed.peer_protocol_inventory().unwrap().to_json(),
            json!({"basis": HISTORICAL, "machine_versions": {HISTORICAL.to_string(): 1},
                "capacity_event_versions": {},
                "retired_requirements": {
                    "BlobPeerTransfer": {"arrivals": 0, "seeded_occupants": 0},
                    "BoundedBatchPreparation": {"arrivals": 0, "seeded_occupants": 0},
                    "HeldScratchInput": {"arrivals": 1, "seeded_occupants": 1},
                    "HealthOnlyUpdate": {"arrivals": 0, "seeded_occupants": 0},
                    "IdleMemoryFallback": {"arrivals": 0, "seeded_occupants": 0},
                    "BranchPreviewResidency": {"arrivals": 0, "seeded_occupants": 0},
                    "ItemSandboxMode": {"arrivals": 0, "seeded_occupants": 0},
                    "KernelFloor": {"arrivals": 0, "seeded_occupants": 0},
                    "LiveStorageGuard": {"arrivals": 0, "seeded_occupants": 0},
                    "LocalWeightReuse": {"arrivals": 0, "seeded_occupants": 0},
                    "MergeQueueLanes": {"arrivals": 0, "seeded_occupants": 0},
                    "ObjectPlaneMirror": {"arrivals": 0, "seeded_occupants": 0},
                    "OperatorActStop": {"arrivals": 0, "seeded_occupants": 0},
                    "OperatorLoginShell": {"arrivals": 0, "seeded_occupants": 0},
                    "OperatorUnsandboxed": {"arrivals": 0, "seeded_occupants": 0},
                    "PreviewSandbox": {"arrivals": 0, "seeded_occupants": 0},
                    "PreviewTemp": {"arrivals": 0, "seeded_occupants": 0},
                    "ResidencyBesideAlone": {"arrivals": 0, "seeded_occupants": 0},
                    "ResidencySupersededRefusal": {"arrivals": 0, "seeded_occupants": 0},
                    "StandingGrants": {"arrivals": 0, "seeded_occupants": 0},
                    "MergeQueueLanes": {"arrivals": 0, "seeded_occupants": 1},
                    "IdleMemoryFallback": {"arrivals": 0, "seeded_occupants": 0},
                    "ExecutorPrivateRoots": {"arrivals": 0, "seeded_occupants": 0},
                    "ExactScratchContention": {"arrivals": 0, "seeded_occupants": 0},
                    "AdapterStaging": {"arrivals": 0, "seeded_occupants": 0},
                    "StatedAdmission": {"arrivals": 0, "seeded_occupants": 0},
                    "WholeMemoryCharge": {"arrivals": 0, "seeded_occupants": 0},
                    "WithheldLogins": {"arrivals": 0, "seeded_occupants": 0}},
                "derived_satisfaction": true})
        );
        // The basis is required and must be one this runner can replay.
        let basis_field = format!("\"peer_protocol_basis\":{HISTORICAL}");
        let unbased = text.replacen(&format!("{basis_field},"), "", 1);
        assert_ne!(unbased, text);
        assert!(Corpus::parse_jsonl(unbased.as_bytes(), Split::Tuning).is_err());
        let zero = text.replacen(&basis_field, "\"peer_protocol_basis\":0", 1);
        let error = Corpus::parse_jsonl(zero.as_bytes(), Split::Tuning).unwrap_err();
        assert!(error.contains("peer_protocol_basis 0"), "{error}");
        // At its retirement a retired name is refused, and an unknown name is never dropped.
        let mut retired = corpus.clone();
        retired.header.peer_protocol_basis = 212;
        retired.machines[0].peer_protocol_version = 212;
        let error = retired.validate().unwrap_err();
        assert!(error.contains("HeldScratchInput"), "{error}");
        let mut unknown = fixture();
        unknown.traces[0].arrivals[1].required_peer_features = vec!["Unknown".into()];
        let error = unknown.validate().unwrap_err();
        assert!(error.contains("unknown peer feature"), "{error}");
    }

    #[test]
    fn capacity_events_and_seeded_occupants_are_read_through_the_same_era() {
        let (at_gate, _) = fixture_at_oldest_live_gate();
        let basis = at_gate.header.peer_protocol_basis;
        let with_capacity_event = |version: u32| {
            let mut corpus = at_gate.clone();
            let mut capacity = corpus.machines[0].clone();
            capacity.peer_protocol_version = version;
            corpus.traces[0].events.push(MachineEvent {
                at_ms: 1,
                sequence: 0,
                machine: "m01".into(),
                kind: MachineEventKind::DrainOff,
                capacity: Some(capacity),
            });
            corpus
        };
        let older = basis - 1;
        let with_older = with_capacity_event(older);
        let inventory = with_older.peer_protocol_inventory().unwrap();
        assert_eq!(inventory.machine_versions.get(&basis), Some(&1));
        assert_eq!(inventory.capacity_event_versions.get(&older), Some(&1));
        assert!(!inventory.derived_satisfaction());
        for version in [basis + 1, MIN_SUPPORTED_EXECUTOR_PROTOCOL - 1] {
            let invalid = with_capacity_event(version);
            let error = invalid.validate().unwrap_err();
            assert!(error.contains("capacity event"), "{error}");
            let model = ServiceModel::build(&invalid);
            let run = run_trace(&invalid, &invalid.traces[0], &model, 0, 1.25);
            assert!(run.unwrap_err().contains("capacity event"));
        }
        let mut seeded = fixture();
        let mut resident = seeded.traces[0].arrivals[0].clone();
        resident.id = "protocol-resident".into();
        seeded.traces[0].initial_running.push(InitialRunning {
            arrival: resident,
            machine: "m01".into(),
            remaining_ms: 500,
        });
        seeded.validate().unwrap();
        for name in ["LiveStorageGuard", "Unknown"] {
            let mut invalid = seeded.clone();
            let occupant = &mut invalid.traces[0].initial_running[0].arrival;
            occupant.required_peer_features = vec![name.into()];
            let error = invalid.validate().unwrap_err();
            assert!(error.contains("seeded occupant"), "{error}");
        }
    }
}
