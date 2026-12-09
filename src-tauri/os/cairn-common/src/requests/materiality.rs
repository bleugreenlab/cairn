//! Which differences between the facts a card showed and the facts standing at
//! the press matter, and how. One function rules for every consumer: whether a
//! recomputation republishes, whether an acceptance binds to current facts or
//! answers `changed`, the line that says what changed, and any signed material
//! projection. Every typed facts record is destructured with no `..`, so a new
//! field fails to compile until it has a ruling; a JSON document key nobody
//! ruled on is [`FactField::UnknownField`], which is material.
//!
//! The same table rules an acceptance a runner restart interrupted before any
//! machine was sent its act (tenet 1512): the facts it bound are compared
//! with the facts measured in the new boot exactly as a card's are at the
//! press, and [`carries_after_acceptance`] and [`method_permits_carry`] add
//! the two rulings the press does not need.
//!
//! A label a phone screen presents as the approved act (the machine's display
//! name, for one) must be inside whatever material projection the phone
//! signs, or be shown there as visibly unsigned context: a signed kind must
//! not inherit a printed label as if the signature covered it.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    ActorFacts, DrainAcceptance, ExecutorFloorWitness, FencedCommandAcceptance, FencedCommandAct,
    FencedCommandCommitFacts, FencedCommandExecutorFacts, FencedCommandFacts, RequestKind,
};
use crate::secret_slot::SecretSlotFacts;

/// What a difference does to an acceptance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Class {
    /// Part of the request's frozen target: a difference is an integrity
    /// failure, refused.
    Frozen,
    /// No later press can make the request acceptable.
    Unacceptable,
    /// The operator must read it again before accepting.
    Material,
    /// A label the card prints; accepted, bound to current facts.
    Printed,
    /// Neither printed nor authorised; accepted, bound to current facts, and
    /// never a reason to publish a facts version.
    Immaterial,
}

/// One fact a card's facts carry, named by what it means to the operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FactField {
    /// Whether the request can be accepted at all, and why not.
    Availability,
    /// A document key no ruling names.
    UnknownField,
    /// Who is asking: the cohort's revision moved.
    Requesters,
    // fenced_command
    FrozenAct,
    ExecutorDevice,
    CredentialFloor,
    Interpreter,
    SandboxMode,
    ConnectionGeneration,
    ExecutorBuild,
    BootGeneration,
    FloorFingerprint,
    FloorMeasuredAt,
    ExecutorName,
    ExecutorOs,
    Consequence,
    ScratchHead,
    // lift_drain
    DrainTarget,
    DrainGeneration,
    DrainOwners,
    DrainMachineRevision,
    DrainOwnerGenerations,
    DrainOwnerDetail,
    ExecutorUri,
    // rebuild
    CandidateCommit,
    RequiredCommits,
    RunningBuild,
    SourceProject,
    CompileStatus,
    SigningIdentity,
    CheckWorse,
    CheckBetter,
    CheckRun,
    CommitsSinceRunning,
    ExpectedDuration,
    ObservedAt,
    Readiness,
    // secret_slot
    SlotSpec,
    SlotPresence,
    SlotMcp,
    SlotNextGeneration,
    SlotSuggestedImport,
}

impl FactField {
    /// Every field, in declaration order.
    pub const ALL: [FactField; 42] = [
        FactField::Availability,
        FactField::UnknownField,
        FactField::Requesters,
        FactField::FrozenAct,
        FactField::ExecutorDevice,
        FactField::CredentialFloor,
        FactField::Interpreter,
        FactField::SandboxMode,
        FactField::ConnectionGeneration,
        FactField::ExecutorBuild,
        FactField::BootGeneration,
        FactField::FloorFingerprint,
        FactField::FloorMeasuredAt,
        FactField::ExecutorName,
        FactField::ExecutorOs,
        FactField::Consequence,
        FactField::ScratchHead,
        FactField::DrainTarget,
        FactField::DrainGeneration,
        FactField::DrainOwners,
        FactField::DrainMachineRevision,
        FactField::DrainOwnerGenerations,
        FactField::DrainOwnerDetail,
        FactField::ExecutorUri,
        FactField::CandidateCommit,
        FactField::RequiredCommits,
        FactField::RunningBuild,
        FactField::SourceProject,
        FactField::CompileStatus,
        FactField::SigningIdentity,
        FactField::CheckWorse,
        FactField::CheckBetter,
        FactField::CheckRun,
        FactField::CommitsSinceRunning,
        FactField::ExpectedDuration,
        FactField::ObservedAt,
        FactField::Readiness,
        FactField::SlotSpec,
        FactField::SlotPresence,
        FactField::SlotMcp,
        FactField::SlotNextGeneration,
        FactField::SlotSuggestedImport,
    ];

    /// The ruling. Exhaustive, so a new field has none until one is written.
    pub const fn class(self) -> Class {
        use FactField::*;
        match self {
            // A secret slot's suggested import is part of the requester's
            // frozen target (`secret_slot::TARGET_KEYS`): the card prints its
            // path, and it comes from an untrusted requester, so a difference
            // can only be an integrity failure, never a rebind.
            FrozenAct | DrainTarget | SlotSuggestedImport => Class::Frozen,
            // The act is frozen to the device, so a second press cannot help.
            ExecutorDevice => Class::Unacceptable,
            Availability | UnknownField | CredentialFloor | Interpreter | SandboxMode => {
                Class::Material
            }
            // The owner being lifted, and whether lifting it returns the
            // machine to work.
            DrainGeneration | DrainOwners => Class::Material,
            CandidateCommit | RequiredCommits | RunningBuild | SourceProject | CompileStatus
            | SigningIdentity | CheckWorse => Class::Material,
            SlotSpec | SlotPresence | SlotMcp => Class::Material,
            ExecutorName | ExecutorOs | Consequence | ExecutorUri | DrainOwnerDetail
            | CheckBetter | CommitsSinceRunning | Readiness => Class::Printed,
            // Not printed: they identify a re-measurement, a reconnect or the
            // scratch the card cannot show. The claim still requires the
            // accepted values to stand.
            ConnectionGeneration | ExecutorBuild | BootGeneration | FloorFingerprint
            | FloorMeasuredAt | ScratchHead => Class::Immaterial,
            Requesters
            | DrainMachineRevision
            | DrainOwnerGenerations
            | CheckRun
            | ExpectedDuration
            | ObservedAt
            | SlotNextGeneration => Class::Immaterial,
        }
    }

    /// How the operator reads the field's name.
    pub const fn label(self) -> &'static str {
        use FactField::*;
        match self {
            Availability => "availability",
            UnknownField => "a fact this card does not describe",
            Requesters => "who is asking",
            FrozenAct => "the act",
            ExecutorDevice => "the device behind this executor",
            CredentialFloor => "credential floor",
            Interpreter => "interpreter",
            SandboxMode => "sandbox",
            ConnectionGeneration => "connection",
            ExecutorBuild => "executor build",
            BootGeneration => "executor boot",
            FloorFingerprint => "floor measurement inputs",
            FloorMeasuredAt => "floor measurement time",
            ExecutorName => "machine name",
            ExecutorOs => "machine OS",
            Consequence => "consequence",
            ScratchHead => "$TMPDIR contents",
            DrainTarget => "the machine being lifted",
            DrainGeneration => "the operator drain",
            DrainOwners => "other drain owners",
            DrainMachineRevision => "machine revision",
            DrainOwnerGenerations => "other owners' records",
            DrainOwnerDetail => "drain reasons",
            ExecutorUri => "machine address",
            CandidateCommit => "candidate commit",
            RequiredCommits => "required commits",
            RunningBuild => "running build",
            SourceProject => "source project",
            CompileStatus => "compile status",
            SigningIdentity => "signing identity",
            CheckWorse => "a check result got worse",
            CheckBetter => "a check result improved",
            CheckRun => "check run times",
            CommitsSinceRunning => "commits since the running build",
            ExpectedDuration => "expected duration",
            ObservedAt => "observation time",
            Readiness => "readiness",
            SlotSpec => "the slot",
            SlotPresence => "stored value",
            SlotMcp => "MCP server configuration",
            SlotNextGeneration => "next generation",
            SlotSuggestedImport => "suggested import",
        }
    }
}

/// One difference between what a card showed and what stands now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactChange {
    pub field: FactField,
    pub class: Class,
    pub from: String,
    pub to: String,
}

/// The facts a card showed: a stored facts version.
#[derive(Debug, Clone, Copy)]
pub struct Shown<'a> {
    pub facts: &'a ActorFacts,
    /// Why the card was unacceptable when it was shown, if it was.
    pub unavailable: Option<&'a str>,
    pub revision: i64,
}

/// The facts standing now. When they cannot be read, `facts` is the last
/// available document and `unavailable` says why.
#[derive(Debug, Clone, Copy)]
pub struct Current<'a> {
    pub facts: &'a ActorFacts,
    pub unavailable: Option<&'a str>,
    pub revision: i64,
    /// Commits the active requesters require that the current candidate does
    /// not contain (rebuild only; empty otherwise).
    pub uncovered_commits: &'a [String],
}

struct Diff(Vec<FactChange>);

impl Diff {
    fn push(&mut self, field: FactField, from: impl Into<String>, to: impl Into<String>) {
        let (from, to) = (from.into(), to.into());
        if from != to
            && !self
                .0
                .iter()
                .any(|c| c.field == field && c.from == from && c.to == to)
        {
            self.0.push(FactChange {
                field,
                class: field.class(),
                from,
                to,
            });
        }
    }

    fn eq<T: PartialEq + Serialize>(&mut self, field: FactField, from: &T, to: &T) {
        if from != to {
            self.push(field, show(from), show(to));
        }
    }

    fn json(&mut self, field: FactField, from: Option<&Value>, to: Option<&Value>) {
        if from != to {
            self.push(field, text(from), text(to));
        }
    }
}

/// A value as the card prints it: its JSON form, with strings bare and an
/// absent value named, never Rust's debug rendering.
fn show<T: Serialize>(value: &T) -> String {
    text(serde_json::to_value(value).ok().as_ref())
}

fn text(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "absent".into(),
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
    }
}

/// Every difference between `shown` and `current`, classed.
pub fn compare(kind: RequestKind, shown: &Shown<'_>, current: &Current<'_>) -> Vec<FactChange> {
    let mut diff = Diff(Vec::new());
    match (shown.unavailable, current.unavailable) {
        (None, None) => {}
        (from, to) if from == to => {}
        (from, to) => diff.push(
            FactField::Availability,
            from.map_or("available".into(), |why| format!("unavailable: {why}")),
            to.map_or("available".into(), |why| format!("unavailable: {why}")),
        ),
    }
    if shown.revision != current.revision {
        diff.push(
            FactField::Requesters,
            shown.revision.to_string(),
            current.revision.to_string(),
        );
    }
    if !current.uncovered_commits.is_empty() {
        diff.push(
            FactField::RequiredCommits,
            "contained in the candidate",
            format!(
                "the candidate lacks {}",
                current.uncovered_commits.join(", ")
            ),
        );
    }
    actor_facts(&mut diff, kind, shown.facts, current.facts);
    diff.0
}

fn actor_facts(diff: &mut Diff, kind: RequestKind, shown: &ActorFacts, current: &ActorFacts) {
    let ActorFacts {
        document,
        running_version,
        main_commit,
        candidate_commit,
        base_commit,
        policy_project_id,
        drain,
        fenced_command,
    } = shown;
    diff.eq(
        FactField::RunningBuild,
        running_version,
        &current.running_version,
    );
    diff.eq(
        FactField::CandidateCommit,
        main_commit,
        &current.main_commit,
    );
    diff.eq(
        FactField::CandidateCommit,
        candidate_commit,
        &current.candidate_commit,
    );
    diff.eq(FactField::SourceProject, base_commit, &current.base_commit);
    diff.eq(
        FactField::SourceProject,
        policy_project_id,
        &current.policy_project_id,
    );
    match (drain, &current.drain) {
        (Some(from), Some(to)) => drain_acceptance(diff, from, to),
        (from, to) => diff.eq(FactField::DrainTarget, from, to),
    }
    match (fenced_command, &current.fenced_command) {
        (Some(from), Some(to)) => fenced_acceptance(diff, from, to),
        (from, to) => diff.eq(FactField::FrozenAct, from, to),
    }
    match kind {
        RequestKind::FencedCommand => fenced_document(diff, document, &current.document),
        RequestKind::LiftDrain => drain_document(diff, document, &current.document),
        RequestKind::Rebuild => rebuild_document(diff, document, &current.document),
        RequestKind::SecretSlot => slot_document(diff, document, &current.document),
    }
}

fn fenced_acceptance(
    diff: &mut Diff,
    shown: &FencedCommandAcceptance,
    current: &FencedCommandAcceptance,
) {
    let FencedCommandAcceptance {
        act,
        witness,
        scratch_head,
    } = shown;
    frozen_act(diff, act, &current.act);
    let ExecutorFloorWitness {
        connection_generation,
        executor_build_id,
        boot_generation,
        floor_fingerprint,
        floor_measured_at_unix_ms,
    } = witness;
    let now = &current.witness;
    diff.eq(
        FactField::ConnectionGeneration,
        connection_generation,
        &now.connection_generation,
    );
    diff.eq(
        FactField::ExecutorBuild,
        executor_build_id,
        &now.executor_build_id,
    );
    diff.eq(
        FactField::BootGeneration,
        boot_generation,
        &now.boot_generation,
    );
    diff.eq(
        FactField::FloorFingerprint,
        floor_fingerprint,
        &now.floor_fingerprint,
    );
    diff.eq(
        FactField::FloorMeasuredAt,
        floor_measured_at_unix_ms,
        &now.floor_measured_at_unix_ms,
    );
    diff.eq(FactField::ScratchHead, scratch_head, &current.scratch_head);
}

fn frozen_act(diff: &mut Diff, shown: &FencedCommandAct, current: &FencedCommandAct) {
    let FencedCommandAct {
        executor_id,
        device_id,
        project_id,
        branch,
        commit,
        cwd,
        command,
        timeout_ms,
        node,
        declaration,
        sandbox,
    } = shown;
    let field = FactField::FrozenAct;
    diff.eq(field, executor_id, &current.executor_id);
    diff.eq(field, device_id, &current.device_id);
    diff.eq(field, project_id, &current.project_id);
    diff.eq(field, branch, &current.branch);
    diff.eq(field, commit, &current.commit);
    diff.eq(field, cwd, &current.cwd);
    diff.eq(field, command, &current.command);
    diff.eq(field, timeout_ms, &current.timeout_ms);
    diff.eq(field, node, &current.node);
    diff.eq(field, declaration, &current.declaration);
    diff.eq(field, sandbox, &current.sandbox);
}

fn fenced_document(diff: &mut Diff, shown: &Value, current: &Value) {
    let (Ok(shown_card), Ok(current_card)) = (
        FencedCommandFacts::deserialize(shown),
        FencedCommandFacts::deserialize(current),
    ) else {
        diff.json(FactField::UnknownField, Some(shown), Some(current));
        return;
    };
    let FencedCommandFacts {
        executor,
        commit,
        cwd,
        command,
        interpreter,
        sandbox,
        timeout_ms,
        node,
        consequence,
        declaration,
    } = &shown_card;
    let now = &current_card;
    let FencedCommandExecutorFacts {
        name,
        os,
        executor_id,
        device_id,
        credential_floor,
    } = executor;
    diff.eq(FactField::ExecutorName, name, &now.executor.name);
    diff.eq(FactField::ExecutorOs, os, &now.executor.os);
    diff.eq(FactField::FrozenAct, executor_id, &now.executor.executor_id);
    diff.eq(
        FactField::ExecutorDevice,
        device_id,
        &now.executor.device_id,
    );
    diff.eq(
        FactField::CredentialFloor,
        credential_floor,
        &now.executor.credential_floor,
    );
    let FencedCommandCommitFacts {
        id,
        branch,
        diff_uri,
    } = commit;
    diff.eq(FactField::FrozenAct, id, &now.commit.id);
    diff.eq(FactField::FrozenAct, branch, &now.commit.branch);
    diff.eq(FactField::FrozenAct, diff_uri, &now.commit.diff_uri);
    diff.eq(FactField::FrozenAct, cwd, &now.cwd);
    diff.eq(FactField::FrozenAct, command, &now.command);
    diff.eq(FactField::Interpreter, interpreter, &now.interpreter);
    diff.eq(FactField::SandboxMode, sandbox, &now.sandbox);
    diff.eq(FactField::FrozenAct, timeout_ms, &now.timeout_ms);
    diff.eq(FactField::FrozenAct, node, &now.node);
    diff.eq(FactField::Consequence, consequence, &now.consequence);
    diff.eq(FactField::FrozenAct, declaration, &now.declaration);
}

fn drain_acceptance(diff: &mut Diff, shown: &DrainAcceptance, current: &DrainAcceptance) {
    let DrainAcceptance {
        executor_id,
        drain_key,
        owner,
        generation,
        machine_revision,
    } = shown;
    diff.eq(FactField::DrainTarget, executor_id, &current.executor_id);
    diff.eq(FactField::DrainTarget, drain_key, &current.drain_key);
    diff.eq(FactField::DrainTarget, owner, &current.owner);
    diff.eq(FactField::DrainGeneration, generation, &current.generation);
    diff.eq(
        FactField::DrainMachineRevision,
        machine_revision,
        &current.machine_revision,
    );
}

/// The keys of a JSON object, or none for anything else.
fn object(value: &Value) -> BTreeMap<&str, &Value> {
    value
        .as_object()
        .map(|map| map.iter().map(|(k, v)| (k.as_str(), v)).collect())
        .unwrap_or_default()
}

fn keys<'a>(
    shown: &BTreeMap<&'a str, &Value>,
    current: &BTreeMap<&'a str, &Value>,
) -> BTreeSet<&'a str> {
    shown.keys().chain(current.keys()).copied().collect()
}

fn drain_document(diff: &mut Diff, shown: &Value, current: &Value) {
    let (from, to) = (object(shown), object(current));
    for key in keys(&from, &to) {
        let (a, b) = (from.get(key).copied(), to.get(key).copied());
        match key {
            "executor" => {
                let (ea, eb) = (
                    a.map(object).unwrap_or_default(),
                    b.map(object).unwrap_or_default(),
                );
                for inner in keys(&ea, &eb) {
                    let field = match inner {
                        "uri" => FactField::ExecutorUri,
                        "id" | "drainKey" => FactField::DrainTarget,
                        _ => FactField::UnknownField,
                    };
                    diff.json(field, ea.get(inner).copied(), eb.get(inner).copied());
                }
            }
            "machineRevision" => diff.json(FactField::DrainMachineRevision, a, b),
            "owners" => drain_owners(diff, a, b),
            _ => diff.json(FactField::UnknownField, a, b),
        }
    }
}

fn drain_owners(diff: &mut Diff, shown: Option<&Value>, current: Option<&Value>) {
    let by_owner = |value: Option<&Value>| -> BTreeMap<String, Value> {
        value
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|record| (text(record.get("owner")), record.clone()))
            .collect()
    };
    let (from, to) = (by_owner(shown), by_owner(current));
    let others = |map: &BTreeMap<String, Value>| -> Vec<String> {
        map.keys()
            .filter(|owner| *owner != "operator")
            .cloned()
            .collect()
    };
    let (others_from, others_to) = (others(&from), others(&to));
    if others_from != others_to {
        let list = |owners: &[String]| {
            if owners.is_empty() {
                "none".to_string()
            } else {
                owners.join(", ")
            }
        };
        diff.push(FactField::DrainOwners, list(&others_from), list(&others_to));
    }
    for (owner, record) in &from {
        let Some(now) = to.get(owner) else { continue };
        let (ra, rb) = (object(record), object(now));
        for key in keys(&ra, &rb) {
            let field = match key {
                "owner" => continue,
                // The operator's own generation is ruled through the drain
                // acceptance beside the document.
                "generation" if owner == "operator" => FactField::DrainGeneration,
                "generation" => FactField::DrainOwnerGenerations,
                "reason" | "provenance" => FactField::DrainOwnerDetail,
                _ => FactField::UnknownField,
            };
            diff.json(field, ra.get(key).copied(), rb.get(key).copied());
        }
    }
}

fn rebuild_document(diff: &mut Diff, shown: &Value, current: &Value) {
    let (from, to) = (object(shown), object(current));
    for key in keys(&from, &to) {
        let (a, b) = (from.get(key).copied(), to.get(key).copied());
        let field = match key {
            "observedAt" => FactField::ObservedAt,
            "readiness" => FactField::Readiness,
            "running" => FactField::RunningBuild,
            "source" => FactField::SourceProject,
            "candidate" => FactField::CandidateCommit,
            "commitsSinceRunning" => FactField::CommitsSinceRunning,
            "expectedDuration" => FactField::ExpectedDuration,
            "signingIdentity" => FactField::SigningIdentity,
            "checks" => {
                checks(diff, a, b);
                continue;
            }
            "compile" => {
                compile(diff, a, b);
                continue;
            }
            _ => FactField::UnknownField,
        };
        diff.json(field, a, b);
    }
}

const CHECK_KEYS: [&str; 6] = [
    "check",
    "platform",
    "verdict",
    "commit",
    "ranAt",
    "ageSeconds",
];

type CheckKey = (String, String);

fn check_rows(value: Option<&Value>) -> BTreeMap<CheckKey, &Value> {
    value
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|row| ((text(row.get("check")), text(row.get("platform"))), row))
        .collect()
}

fn check_name((check, platform): &CheckKey) -> String {
    if platform == "absent" {
        check.clone()
    } else {
        format!("{check} ({platform})")
    }
}

fn checks(diff: &mut Diff, shown: Option<&Value>, current: Option<&Value>) {
    let (from, to) = (check_rows(shown), check_rows(current));
    let names: BTreeSet<&CheckKey> = from.keys().chain(to.keys()).collect();
    for name in names {
        let (a, b) = (from.get(name).copied(), to.get(name).copied());
        let verdict =
            |row: Option<&Value>| row.map_or("absent".to_string(), |r| text(r.get("verdict")));
        let (va, vb) = (verdict(a), verdict(b));
        if va != vb {
            // Only a verdict that is now `passed` is better and printed;
            // every other difference (failed, pending, or a check appearing
            // failing or vanishing) is worse and re-asks.
            let field = if vb == "passed" {
                FactField::CheckBetter
            } else {
                FactField::CheckWorse
            };
            diff.push(
                field,
                format!("{} {va}", check_name(name)),
                format!("{} {vb}", check_name(name)),
            );
        }
        let (ra, rb) = (
            a.map(object).unwrap_or_default(),
            b.map(object).unwrap_or_default(),
        );
        if a.is_some() && b.is_some() {
            for key in keys(&ra, &rb) {
                if key == "verdict" {
                    continue;
                }
                let field = if CHECK_KEYS.contains(&key) {
                    FactField::CheckRun
                } else {
                    FactField::UnknownField
                };
                diff.json(field, ra.get(key).copied(), rb.get(key).copied());
            }
        }
    }
}

fn compile(diff: &mut Diff, shown: Option<&Value>, current: Option<&Value>) {
    let verdicts = |value: Option<&Value>| -> Value {
        match value {
            Some(Value::Array(rows)) => Value::Array(
                rows.iter()
                    .map(|row| row.get("verdict").cloned().unwrap_or(Value::Null))
                    .collect(),
            ),
            other => other.cloned().unwrap_or(Value::Null),
        }
    };
    let (va, vb) = (verdicts(shown), verdicts(current));
    if va != vb {
        diff.json(FactField::CompileStatus, Some(&va), Some(&vb));
    } else if shown != current {
        diff.json(FactField::CheckRun, shown, current);
    }
}

fn slot_document(diff: &mut Diff, shown: &Value, current: &Value) {
    let (Ok(from), Ok(to)) = (
        SecretSlotFacts::deserialize(shown),
        SecretSlotFacts::deserialize(current),
    ) else {
        diff.json(FactField::UnknownField, Some(shown), Some(current));
        return;
    };
    let SecretSlotFacts {
        spec,
        suggested_import,
        replace,
        current: presence,
        next_generation,
        mcp,
    } = &from;
    diff.eq(FactField::SlotSpec, spec, &to.spec);
    diff.eq(
        FactField::SlotSuggestedImport,
        suggested_import,
        &to.suggested_import,
    );
    if replace != &to.replace {
        let state = |replace: bool| {
            if replace {
                "a value is stored"
            } else {
                "no value is stored"
            }
        };
        diff.push(FactField::SlotPresence, state(*replace), state(to.replace));
    } else {
        diff.eq(FactField::SlotPresence, presence, &to.current);
    }
    diff.eq(
        FactField::SlotNextGeneration,
        next_generation,
        &to.next_generation,
    );
    match (mcp, &to.mcp) {
        (Some(a), Some(b)) if a != b => diff.push(
            FactField::SlotMcp,
            format!("{} {}", a.server, a.fingerprint),
            format!("{} {}", b.server, b.fingerprint),
        ),
        (a, b) => diff.eq(FactField::SlotMcp, a, b),
    }
}

/// Whether these changes are worth a facts version: anything the card prints
/// or the operator authorises.
pub fn needs_republish(changes: &[FactChange]) -> bool {
    changes
        .iter()
        .any(|change| change.class != Class::Immaterial)
}

/// Whether an acceptance must be asked again before it binds.
pub fn needs_reask(changes: &[FactChange]) -> bool {
    changes
        .iter()
        .any(|change| matches!(change.class, Class::Material | Class::Unacceptable))
}

/// What an acceptance interrupted by a runner restart needs beyond the
/// press's own rulings before the runner may carry it to the facts measured
/// in the new boot. The caller has already refused a `Frozen` change and
/// re-asked on [`needs_reask`]; what is left is the `$TMPDIR` the act runs
/// with. At the press a scratch write is immaterial because the claim then
/// requires the bound head to stand; a carry would bind past a write the
/// operator never saw, so a moved head re-asks.
///
/// The credential floor is not exempted for an act filed with no sandbox:
/// the press requires the floor of every `fenced_command`, so a carry does
/// too, and is never looser than the press.
pub fn carries_after_acceptance(kind: RequestKind, changes: &[FactChange]) -> Result<(), String> {
    if kind == RequestKind::FencedCommand
        && changes
            .iter()
            .any(|change| change.field == FactField::ScratchHead)
    {
        return Err(
            "the requesting node's $TMPDIR changed while the runner was down; nothing ran".into(),
        );
    }
    Ok(())
}

/// Whether the ceremony behind an interrupted acceptance lets the runner bind
/// it to other facts than the ones it covered. A method that signs the act
/// covered exactly the facts shown, and a restart always moves some of them
/// (the executor's boot, at least), so it is asked again. The one gate every
/// carry passes through.
pub fn method_permits_carry(
    appearance: &crate::identity::AppearanceSnapshot,
    changes: &[FactChange],
) -> Result<(), String> {
    if appearance.evidence().verification.method().signs_act() && !changes.is_empty() {
        return Err(
            "the acceptance was signed over this machine's measurement, and the runner restarted since; accept again".into(),
        );
    }
    Ok(())
}

/// The one line that says what changed, for the card and the logs.
pub fn summary(changes: &[FactChange]) -> String {
    let mut lines = Vec::new();
    for change in changes.iter().filter(|c| c.class != Class::Immaterial) {
        lines.push(match change.field {
            FactField::Availability => match change.to.strip_prefix("unavailable: ") {
                Some(why) => format!("This request can no longer be accepted: {why}"),
                None => "This request can be accepted again".to_string(),
            },
            FactField::CheckWorse | FactField::CheckBetter => {
                format!("{}: {} to {}", change.field.label(), change.from, change.to)
            }
            field => {
                let label = field.label();
                let mut first = label.chars();
                let label = first
                    .next()
                    .map(|c| c.to_uppercase().collect::<String>() + first.as_str())
                    .unwrap_or_default();
                format!("{label} changed from {} to {}", change.from, change.to)
            }
        });
    }
    if lines.is_empty() {
        let moved: BTreeSet<&str> = changes.iter().map(|c| c.field.label()).collect();
        if moved.is_empty() {
            return "Nothing on this card changed".into();
        }
        return format!(
            "The machine was re-measured since this card was shown ({}); nothing it prints changed",
            moved.into_iter().collect::<Vec<_>>().join(", ")
        );
    }
    lines.join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ordinal(field: FactField) -> usize {
        FactField::ALL
            .iter()
            .position(|candidate| *candidate == field)
            .expect("every field is listed in ALL")
    }

    /// Exhaustive: a variant added without a place in ALL fails to compile
    /// here (no ruling yet) or fails the position lookup.
    fn listed(field: FactField) -> bool {
        use FactField::*;
        match field {
            Availability
            | UnknownField
            | Requesters
            | FrozenAct
            | ExecutorDevice
            | CredentialFloor
            | Interpreter
            | SandboxMode
            | ConnectionGeneration
            | ExecutorBuild
            | BootGeneration
            | FloorFingerprint
            | FloorMeasuredAt
            | ExecutorName
            | ExecutorOs
            | Consequence
            | ScratchHead
            | DrainTarget
            | DrainGeneration
            | DrainOwners
            | DrainMachineRevision
            | DrainOwnerGenerations
            | DrainOwnerDetail
            | ExecutorUri
            | CandidateCommit
            | RequiredCommits
            | RunningBuild
            | SourceProject
            | CompileStatus
            | SigningIdentity
            | CheckWorse
            | CheckBetter
            | CheckRun
            | CommitsSinceRunning
            | ExpectedDuration
            | ObservedAt
            | Readiness
            | SlotSpec
            | SlotPresence
            | SlotMcp
            | SlotNextGeneration
            | SlotSuggestedImport => ordinal(field) < FactField::ALL.len(),
        }
    }

    #[test]
    fn every_field_is_listed_once_and_has_a_class() {
        let unique: BTreeSet<FactField> = FactField::ALL.into_iter().collect();
        assert_eq!(unique.len(), FactField::ALL.len());
        for field in FactField::ALL {
            assert!(listed(field));
            let _ = field.class();
            assert!(!field.label().is_empty());
        }
    }

    fn act() -> FencedCommandAct {
        FencedCommandAct {
            executor_id: "exec".into(),
            device_id: "device-3f2a".into(),
            project_id: "project".into(),
            branch: "agent/x".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "log show".into(),
            timeout_ms: 1000,
            node: "cairn://p/x/1/1/builder".into(),
            declaration: None,
            sandbox: None,
        }
    }

    fn fenced(generation: u64, floor: &str, name: &str, scratch: Option<&str>) -> ActorFacts {
        let act = act();
        ActorFacts {
            document: json!({
                "executor": {"name": name, "os": "macos", "executorId": act.executor_id, "deviceId": act.device_id, "credentialFloor": floor},
                "commit": {"id": act.commit, "branch": act.branch, "diffUri": "x/diff"},
                "cwd": "", "command": act.command, "interpreter": "bash", "timeoutMs": 1000, "node": act.node,
            }),
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: Some(FencedCommandAcceptance {
                act,
                witness: ExecutorFloorWitness {
                    connection_generation: generation,
                    executor_build_id: "build".into(),
                    boot_generation: "boot".into(),
                    floor_fingerprint: format!("fp{generation}"),
                    floor_measured_at_unix_ms: generation,
                },
                scratch_head: scratch.map(str::to_string),
            }),
        }
    }

    fn run(kind: RequestKind, shown: &ActorFacts, current: &ActorFacts) -> Vec<FactChange> {
        compare(
            kind,
            &Shown {
                facts: shown,
                unavailable: None,
                revision: 1,
            },
            &Current {
                facts: current,
                unavailable: None,
                revision: 1,
                uncovered_commits: &[],
            },
        )
    }

    fn slot(import: Option<&str>) -> ActorFacts {
        ActorFacts {
            document: json!({
                "current": null, "mcp": null, "nextGeneration": 1, "replace": false,
                "spec": {"consumer": {"kind": "mcp_server", "server": "linear"},
                    "fields": [{"name": "token", "label": "API token"}],
                    "label": "Linear", "name": "linear.api", "scope": "workspace"},
                "suggestedImport": import.map(|path| json!({"path": path, "map": {"token": "LINEAR_TOKEN"}})),
            }),
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: None,
        }
    }

    #[test]
    fn a_different_suggested_import_is_frozen_never_rebound() {
        let changes = run(
            RequestKind::SecretSlot,
            &slot(Some("~/.config/linear.env")),
            &slot(Some("~/.ssh/id_ed25519")),
        );
        assert!(
            changes
                .iter()
                .any(|change| change.field == FactField::SlotSuggestedImport
                    && change.class == Class::Frozen),
            "{changes:?}"
        );
        assert!(run(RequestKind::SecretSlot, &slot(None), &slot(None)).is_empty());
    }

    #[test]
    fn a_re_measurement_and_a_scratch_write_are_immaterial() {
        let changes = run(
            RequestKind::FencedCommand,
            &fenced(1, "refused", "mbp", Some("h1")),
            &fenced(2, "refused", "mbp", Some("h2")),
        );
        assert!(!changes.is_empty());
        assert!(!needs_republish(&changes), "{changes:?}");
        assert!(!needs_reask(&changes));
        assert!(summary(&changes).contains("nothing it prints changed"));
    }

    #[test]
    fn the_floor_and_availability_re_ask_and_a_rename_is_printed() {
        let floor = run(
            RequestKind::FencedCommand,
            &fenced(1, "refused", "mbp", None),
            &fenced(1, "unmeasured", "mbp", None),
        );
        assert!(needs_reask(&floor));
        assert!(floor.iter().any(|c| c.field == FactField::CredentialFloor));
        assert!(summary(&floor).contains("Credential floor changed from refused to unmeasured"));

        let renamed = run(
            RequestKind::FencedCommand,
            &fenced(1, "refused", "mbp", None),
            &fenced(1, "refused", "studio", None),
        );
        assert!(needs_republish(&renamed) && !needs_reask(&renamed));

        let facts = fenced(1, "refused", "mbp", None);
        let gone = compare(
            RequestKind::FencedCommand,
            &Shown {
                facts: &facts,
                unavailable: None,
                revision: 1,
            },
            &Current {
                facts: &facts,
                unavailable: Some("mbp is not connected"),
                revision: 1,
                uncovered_commits: &[],
            },
        );
        assert!(needs_reask(&gone));
        assert_eq!(
            summary(&gone),
            "This request can no longer be accepted: mbp is not connected"
        );
    }

    #[test]
    fn a_different_act_is_frozen() {
        let shown = fenced(1, "refused", "mbp", None);
        let mut current = shown.clone();
        current.fenced_command.as_mut().unwrap().act.command = "rm -rf /".into();
        let changes = run(RequestKind::FencedCommand, &shown, &current);
        assert!(changes.iter().any(|c| c.class == Class::Frozen));
    }

    fn drain(generation: u64, revision: u64, owners: Value) -> ActorFacts {
        ActorFacts {
            document: json!({"executor": {"uri": "cairn://executors/a", "id": "id", "drainKey": "k"}, "machineRevision": revision, "owners": owners}),
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: Some(DrainAcceptance {
                executor_id: "id".into(),
                drain_key: "k".into(),
                owner: "operator".into(),
                generation,
                machine_revision: revision,
            }),
            fenced_command: None,
        }
    }

    #[test]
    fn another_drain_owner_re_asks_and_a_revision_alone_does_not() {
        let op = json!({"owner": "operator", "reason": "r", "generation": 1, "provenance": null});
        let thread = json!({"owner": "thread", "reason": "t", "generation": 4, "provenance": null});
        let alone = run(
            RequestKind::LiftDrain,
            &drain(1, 3, json!([op.clone()])),
            &drain(1, 4, json!([op.clone()])),
        );
        assert!(!needs_republish(&alone), "{alone:?}");
        let joined = run(
            RequestKind::LiftDrain,
            &drain(1, 3, json!([op.clone()])),
            &drain(1, 4, json!([op, thread])),
        );
        assert!(needs_reask(&joined));
        assert!(joined.iter().any(|c| c.field == FactField::DrainOwners));
    }

    fn rebuild(candidate: &str, checks: Value, observed: i64) -> ActorFacts {
        ActorFacts {
            document: json!({"observedAt": observed, "candidate": {"branch": "main", "commit": candidate}, "checks": checks}),
            running_version: Some("0.1.0".into()),
            main_commit: Some(candidate.into()),
            candidate_commit: Some(candidate.into()),
            base_commit: None,
            policy_project_id: Some("p".into()),
            drain: None,
            fenced_command: None,
        }
    }

    #[test]
    fn only_a_worse_check_or_a_new_candidate_re_asks_a_rebuild() {
        let check = |verdict: &str, ran: i64| json!([{"check": "api", "platform": "linux", "verdict": verdict, "commit": "c", "ranAt": ran, "ageSeconds": 5}]);
        let aged = run(
            RequestKind::Rebuild,
            &rebuild("a", check("passed", 1), 1),
            &rebuild("a", check("passed", 2), 9),
        );
        assert!(!needs_republish(&aged), "{aged:?}");
        let worse = run(
            RequestKind::Rebuild,
            &rebuild("a", check("passed", 1), 1),
            &rebuild("a", check("failed", 2), 1),
        );
        assert!(needs_reask(&worse));
        let better = run(
            RequestKind::Rebuild,
            &rebuild("a", check("pending", 1), 1),
            &rebuild("a", check("passed", 2), 1),
        );
        assert!(
            needs_republish(&better) && !needs_reask(&better),
            "{better:?}"
        );
        // A check the card did not show at all is worse unless it passed.
        for appeared in ["failed", "pending"] {
            let changes = run(
                RequestKind::Rebuild,
                &rebuild("a", json!([]), 1),
                &rebuild("a", check(appeared, 2), 1),
            );
            assert!(
                changes
                    .iter()
                    .any(|c| c.field == FactField::CheckWorse && c.class == Class::Material),
                "{appeared}: {changes:?}"
            );
        }
        let appeared_passing = run(
            RequestKind::Rebuild,
            &rebuild("a", json!([]), 1),
            &rebuild("a", check("passed", 2), 1),
        );
        assert!(!needs_reask(&appeared_passing), "{appeared_passing:?}");
        let advanced = run(
            RequestKind::Rebuild,
            &rebuild("a", check("passed", 1), 1),
            &rebuild("b", check("passed", 1), 1),
        );
        assert!(advanced
            .iter()
            .any(|c| c.field == FactField::CandidateCommit && c.class == Class::Material));
    }

    #[test]
    fn a_join_is_immaterial_unless_the_candidate_lacks_its_commit() {
        let facts = rebuild("a", json!([]), 1);
        let shown = Shown {
            facts: &facts,
            unavailable: None,
            revision: 1,
        };
        let joined = compare(
            RequestKind::Rebuild,
            &shown,
            &Current {
                facts: &facts,
                unavailable: None,
                revision: 2,
                uncovered_commits: &[],
            },
        );
        assert!(!joined.is_empty() && !needs_republish(&joined));
        let lacking = ["b".repeat(40)];
        let lacks = compare(
            RequestKind::Rebuild,
            &shown,
            &Current {
                facts: &facts,
                unavailable: None,
                revision: 2,
                uncovered_commits: &lacking,
            },
        );
        assert!(needs_reask(&lacks));
    }

    #[test]
    fn an_unruled_document_key_is_material() {
        let shown = rebuild("a", json!([]), 1);
        let mut current = shown.clone();
        current.document["somethingNew"] = json!(true);
        assert!(needs_reask(&run(RequestKind::Rebuild, &shown, &current)));
    }
}
