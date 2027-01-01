use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

use super::{
    ActorFacts, DrainAcceptance, ExecutorFloorWitness, FencedCommandAcceptance, FencedCommandAct,
    FencedCommandCommitFacts, FencedCommandExecutorFacts, FencedCommandFacts, RequestKind,
    UpstreamContributionAct,
};
use crate::approvals::put_text;
use crate::identity::{IdentityValidationError, SignedCoverage, SignedDigest};
use crate::secret_slot::SecretSlotFacts;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Class {
    Frozen,
    Unacceptable,
    Material,
    Printed,
    Immaterial,
}

impl Class {
    pub const fn signed(self) -> bool {
        match self {
            Class::Frozen | Class::Unacceptable | Class::Material => true,
            Class::Printed | Class::Immaterial => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FactField {
    Availability,
    UnknownField,
    Requesters,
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
    ReadAlternative,
    DrainTarget,
    DrainGeneration,
    DrainOwners,
    DrainMachineRevision,
    DrainOwnerGenerations,
    DrainOwnerDetail,
    ExecutorUri,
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
    DatabaseBackup,
    ObservedAt,
    Readiness,
    SlotSpec,
    SlotPresence,
    SlotMcp,
    SlotNextGeneration,
    SlotSuggestedImport,
    ContributionTarget,
    ContributionTip,
    ContributionHead,
    ContributionPr,
    ContributionCommits,
    ContributionUpstream,
    ContributionNotice,
    ContributionReview,
    ContributionProse,
    ContributionAccount,
    ContributionEvidence,
    ThreadAct,
    GrantAct,
    BucketAct,
    SettingsTarget,
    SettingsValue,
    SettingsFromDigest,
    SettingsSummary,
    SettingsRationale,
    SettingsProposer,
    SettingsOperatorEdit,
    SettingsFloor,
    SettingsRevision,
    PreferencesAct,
}

impl FactField {
    pub const ALL: [FactField; 68] = [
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
        FactField::ReadAlternative,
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
        FactField::DatabaseBackup,
        FactField::ObservedAt,
        FactField::Readiness,
        FactField::SlotSpec,
        FactField::SlotPresence,
        FactField::SlotMcp,
        FactField::SlotNextGeneration,
        FactField::SlotSuggestedImport,
        FactField::ContributionTarget,
        FactField::ContributionTip,
        FactField::ContributionHead,
        FactField::ContributionPr,
        FactField::ContributionCommits,
        FactField::ContributionUpstream,
        FactField::ContributionNotice,
        FactField::ContributionReview,
        FactField::ContributionProse,
        FactField::ContributionAccount,
        FactField::ContributionEvidence,
        FactField::ThreadAct,
        FactField::GrantAct,
        FactField::BucketAct,
        FactField::SettingsTarget,
        FactField::SettingsValue,
        FactField::SettingsFromDigest,
        FactField::SettingsSummary,
        FactField::SettingsRationale,
        FactField::SettingsProposer,
        FactField::SettingsOperatorEdit,
        FactField::SettingsFloor,
        FactField::SettingsRevision,
        FactField::PreferencesAct,
    ];

    pub const fn class(self) -> Class {
        use FactField::*;
        match self {
            // WHY: The suggested import path comes from the requester and is part of the frozen target, not a value the operator can rebind.
            FrozenAct | DrainTarget | SlotSuggestedImport | ThreadAct | GrantAct | BucketAct => {
                Class::Frozen
            }
            ContributionTarget | SettingsTarget | SettingsProposer | PreferencesAct => {
                Class::Frozen
            }
            SettingsValue | SettingsFromDigest | SettingsSummary | SettingsOperatorEdit
            | SettingsFloor | SettingsRevision => Class::Material,
            SettingsRationale => Class::Immaterial,
            ContributionTip | ContributionHead | ContributionPr => Class::Material,
            ContributionCommits | ContributionUpstream | ContributionNotice => Class::Printed,
            // WHY: The approval gate checks the review again at acceptance and claim; the signed head does not bind the review row.
            ContributionReview => Class::Printed,
            ContributionProse | ContributionAccount | ContributionEvidence => Class::Material,
            // WHY: The act is frozen to the device, so another press cannot make it acceptable.
            ExecutorDevice => Class::Unacceptable,
            Availability | UnknownField | CredentialFloor | Interpreter | SandboxMode => {
                Class::Material
            }
            DrainGeneration | DrainOwners => Class::Material,
            CandidateCommit | RequiredCommits | RunningBuild | SourceProject | CompileStatus
            | SigningIdentity | CheckWorse => Class::Material,
            SlotSpec | SlotPresence | SlotMcp => Class::Material,
            ExecutorName | ExecutorOs | Consequence | ExecutorUri | DrainOwnerDetail
            | CheckBetter | CommitsSinceRunning | DatabaseBackup | Readiness => Class::Printed,
            // WHY: Even unprinted witnesses must still stand at claim under the accepted binding.
            ConnectionGeneration | ExecutorBuild | BootGeneration | FloorFingerprint
            | FloorMeasuredAt | ScratchHead => Class::Immaterial,
            ReadAlternative => Class::Immaterial,
            Requesters
            | DrainMachineRevision
            | DrainOwnerGenerations
            | CheckRun
            | ExpectedDuration
            | ObservedAt
            | SlotNextGeneration => Class::Immaterial,
        }
    }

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
            ReadAlternative => "the read that covers this command",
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
            DatabaseBackup => "the last database backup",
            ObservedAt => "observation time",
            Readiness => "readiness",
            SlotSpec => "the slot",
            SlotPresence => "stored value",
            SlotMcp => "MCP server configuration",
            SlotNextGeneration => "next generation",
            SlotSuggestedImport => "suggested import",
            ContributionTarget => "the pull request and ref",
            ContributionTip => "origin's tip of the PR branch",
            ContributionHead => "the commit to push",
            ContributionPr => "the pull request on GitHub",
            ContributionCommits => "commits and diffs",
            ContributionUpstream => "upstream's default branch",
            ContributionNotice => "notes",
            ContributionReview => "the review approving the head",
            ContributionProse => "the pull request's title and body",
            ContributionAccount => "the GitHub account it opens as",
            ContributionEvidence => "the review and checks at the head",
            ThreadAct => "the requested thread",
            GrantAct => "the requested grant",
            BucketAct => "the requested bucket",
            SettingsTarget => "the settings section",
            SettingsValue => "the proposed value",
            SettingsFromDigest => "the original settings",
            SettingsSummary => "the change summary",
            SettingsRationale => "the proposer’s rationale",
            SettingsProposer => "the proposer",
            SettingsOperatorEdit => "the operator edit",
            SettingsFloor => "the verification floor",
            SettingsRevision => "the draft revision",
            PreferencesAct => "the proposed project preferences",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactChange {
    pub field: FactField,
    pub class: Class,
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, Copy)]
pub struct Shown<'a> {
    pub facts: &'a ActorFacts,
    pub unavailable: Option<&'a str>,
    pub revision: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct Current<'a> {
    pub facts: &'a ActorFacts,
    pub unavailable: Option<&'a str>,
    pub revision: i64,
    pub uncovered_commits: &'a [String],
}

trait Walk {
    fn typed<T: PartialEq + Serialize>(
        &mut self,
        field: FactField,
        key: &str,
        shown: &T,
        current: &T,
    );
    fn json(&mut self, field: FactField, key: &str, shown: Option<&Value>, current: Option<&Value>);
    fn text(&mut self, field: FactField, key: &str, shown: String, current: String);
}

struct Diff(Vec<FactChange>);

impl Diff {
    fn push(&mut self, field: FactField, from: String, to: String) {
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
}

impl Walk for Diff {
    fn typed<T: PartialEq + Serialize>(&mut self, field: FactField, _: &str, from: &T, to: &T) {
        if from != to {
            self.push(field, show(from), show(to));
        }
    }

    fn json(&mut self, field: FactField, _: &str, from: Option<&Value>, to: Option<&Value>) {
        if from != to {
            self.push(field, text(from), text(to));
        }
    }

    fn text(&mut self, field: FactField, _: &str, from: String, to: String) {
        self.push(field, from, to);
    }
}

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

pub fn compare(kind: RequestKind, shown: &Shown<'_>, current: &Current<'_>) -> Vec<FactChange> {
    let mut diff = Diff(Vec::new());
    walk(&mut diff, kind, shown, current);
    diff.0
}

fn walk<W: Walk>(w: &mut W, kind: RequestKind, shown: &Shown<'_>, current: &Current<'_>) {
    let availability = |why: Option<&str>| {
        why.map_or_else(|| "available".into(), |why| format!("unavailable: {why}"))
    };
    w.text(
        FactField::Availability,
        "availability",
        availability(shown.unavailable),
        availability(current.unavailable),
    );
    w.text(
        FactField::Requesters,
        "revision",
        shown.revision.to_string(),
        current.revision.to_string(),
    );
    let covered = "contained in the candidate".to_string();
    let uncovered = if current.uncovered_commits.is_empty() {
        covered.clone()
    } else {
        format!(
            "the candidate lacks {}",
            current.uncovered_commits.join(", ")
        )
    };
    w.text(
        FactField::RequiredCommits,
        "uncovered_commits",
        covered,
        uncovered,
    );
    actor_facts(w, kind, shown.facts, current.facts);
}

fn actor_facts<W: Walk>(w: &mut W, kind: RequestKind, shown: &ActorFacts, current: &ActorFacts) {
    let ActorFacts {
        document,
        running_version,
        main_commit,
        candidate_commit,
        base_commit,
        policy_project_id,
        drain,
        fenced_command,
        upstream_contribution,
        upstream_contribution_open,
    } = shown;
    w.typed(
        FactField::RunningBuild,
        "running_version",
        running_version,
        &current.running_version,
    );
    w.typed(
        FactField::CandidateCommit,
        "main_commit",
        main_commit,
        &current.main_commit,
    );
    w.typed(
        FactField::CandidateCommit,
        "candidate_commit",
        candidate_commit,
        &current.candidate_commit,
    );
    w.typed(
        FactField::SourceProject,
        "base_commit",
        base_commit,
        &current.base_commit,
    );
    w.typed(
        FactField::SourceProject,
        "policy_project_id",
        policy_project_id,
        &current.policy_project_id,
    );
    match (drain, &current.drain) {
        (Some(from), Some(to)) => drain_acceptance(w, from, to),
        (from, to) => w.typed(FactField::DrainTarget, "drain", from, to),
    }
    match (fenced_command, &current.fenced_command) {
        (Some(from), Some(to)) => fenced_acceptance(w, from, to),
        (from, to) => w.typed(FactField::FrozenAct, "fenced_command", from, to),
    }
    // WHY: Omit the field when absent on both sides to keep other kinds' existing signed projections valid.
    match (upstream_contribution, &current.upstream_contribution) {
        (None, None) => {}
        (Some(from), Some(to)) => contribution_acceptance(w, from, to),
        (from, to) => w.typed(
            FactField::ContributionTarget,
            "upstream_contribution",
            from,
            to,
        ),
    }
    match (
        upstream_contribution_open,
        &current.upstream_contribution_open,
    ) {
        (None, None) => {}
        (Some(from), Some(to)) => open_acceptance(w, from, to),
        (from, to) => w.typed(
            FactField::ContributionTarget,
            "upstream_contribution_open",
            from,
            to,
        ),
    }
    match kind {
        RequestKind::FencedCommand => fenced_document(w, document, &current.document),
        RequestKind::LiftDrain => drain_document(w, document, &current.document),
        RequestKind::Rebuild => rebuild_document(w, document, &current.document),
        RequestKind::SecretSlot => slot_document(w, document, &current.document),
        RequestKind::UpstreamContribution => contribution_document(w, document, &current.document),
        RequestKind::CreateThread => thread_document(w, document, &current.document),
        RequestKind::SearchUpgrade => search_upgrade_document(w, document, &current.document),
        RequestKind::Grant => grant_document(w, document, &current.document),
        RequestKind::CreateBucket => bucket_document(w, document, &current.document),
        RequestKind::SettingsChange => settings_document(w, document, &current.document),
        RequestKind::ProjectPreferences => preferences_document(w, document, &current.document),
    }
}

fn preferences_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
    let (Ok(from), Ok(to)) = (
        super::ProjectPreferencesFacts::deserialize(shown),
        super::ProjectPreferencesFacts::deserialize(current),
    ) else {
        w.json(
            FactField::UnknownField,
            "document",
            Some(shown),
            Some(current),
        );
        return;
    };
    w.typed(
        FactField::PreferencesAct,
        "document.act",
        &from.act,
        &to.act,
    );
}

fn settings_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
    let (Ok(from), Ok(to)) = (
        super::SettingsChangeFacts::deserialize(shown),
        super::SettingsChangeFacts::deserialize(current),
    ) else {
        w.json(
            FactField::UnknownField,
            "document",
            Some(shown),
            Some(current),
        );
        return;
    };
    w.typed(
        FactField::SettingsTarget,
        "document.section",
        &from.section,
        &to.section,
    );
    // WHY: a device signature covers every entry walked here, so a workspace draft
    // keeps the exact bytes it had before a draft could name a project.
    if from.project.is_some() || to.project.is_some() {
        w.typed(
            FactField::SettingsTarget,
            "document.project",
            &from.project,
            &to.project,
        );
    }
    w.typed(
        FactField::SettingsValue,
        "document.value",
        &from.value,
        &to.value,
    );
    w.typed(
        FactField::SettingsFromDigest,
        "document.fromDigest",
        &from.from_digest,
        &to.from_digest,
    );
    w.typed(
        FactField::SettingsSummary,
        "document.summary",
        &from.summary,
        &to.summary,
    );
    w.typed(
        FactField::SettingsRationale,
        "document.rationale",
        &from.rationale,
        &to.rationale,
    );
    w.typed(
        FactField::SettingsProposer,
        "document.proposer",
        &from.proposer,
        &to.proposer,
    );
    w.typed(
        FactField::SettingsOperatorEdit,
        "document.editedByOperator",
        &from.edited_by_operator,
        &to.edited_by_operator,
    );
    w.typed(
        FactField::SettingsFloor,
        "document.floor",
        &from.floor,
        &to.floor,
    );
    w.typed(
        FactField::SettingsRevision,
        "document.revision",
        &from.revision,
        &to.revision,
    );
}

fn bucket_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
    let (Ok(from), Ok(to)) = (
        super::CreateBucketFacts::deserialize(shown),
        super::CreateBucketFacts::deserialize(current),
    ) else {
        w.json(
            FactField::UnknownField,
            "document",
            Some(shown),
            Some(current),
        );
        return;
    };
    w.typed(FactField::BucketAct, "document.act", &from.act, &to.act);
}

fn grant_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
    let (Ok(from), Ok(to)) = (
        super::GrantFacts::deserialize(shown),
        super::GrantFacts::deserialize(current),
    ) else {
        w.json(
            FactField::UnknownField,
            "document",
            Some(shown),
            Some(current),
        );
        return;
    };
    let super::GrantFacts { act, .. } = &from;
    w.typed(FactField::GrantAct, "document.act", act, &to.act);
}

fn search_upgrade_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
    let (Ok(from), Ok(to)) = (
        super::SearchUpgradeFacts::deserialize(shown),
        super::SearchUpgradeFacts::deserialize(current),
    ) else {
        w.json(
            FactField::UnknownField,
            "document",
            Some(shown),
            Some(current),
        );
        return;
    };
    w.typed(
        FactField::FrozenAct,
        "document.target",
        &from.target,
        &to.target,
    );
}

fn contribution_acceptance<W: Walk>(
    w: &mut W,
    shown: &UpstreamContributionAct,
    current: &UpstreamContributionAct,
) {
    let UpstreamContributionAct {
        act,
        upstream_full_name,
        pr_number,
        origin_repository,
        head_ref,
        expected_old,
        new_head,
        new_tree,
        refspec,
        prior_branch_head,
        title,
        body,
        in_reply_to,
        thread_root,
        github_account_id,
    } = shown;
    let key = |name: &str| format!("upstream_contribution.{name}");
    w.typed(
        FactField::ContributionTarget,
        &key("inReplyTo"),
        in_reply_to,
        &current.in_reply_to,
    );
    w.typed(
        FactField::ContributionTarget,
        &key("threadRoot"),
        thread_root,
        &current.thread_root,
    );
    w.typed(
        FactField::ContributionProse,
        &key("title"),
        title,
        &current.title,
    );
    w.typed(
        FactField::ContributionProse,
        &key("body"),
        body,
        &current.body,
    );
    w.typed(
        FactField::ContributionAccount,
        &key("githubAccountId"),
        github_account_id,
        &current.github_account_id,
    );
    w.typed(
        FactField::ContributionTarget,
        &key("act"),
        act,
        &current.act,
    );
    w.typed(
        FactField::ContributionTarget,
        &key("upstreamFullName"),
        upstream_full_name,
        &current.upstream_full_name,
    );
    w.typed(
        FactField::ContributionTarget,
        &key("prNumber"),
        pr_number,
        &current.pr_number,
    );
    w.typed(
        FactField::ContributionTarget,
        &key("originRepository"),
        origin_repository,
        &current.origin_repository,
    );
    w.typed(
        FactField::ContributionTarget,
        &key("headRef"),
        head_ref,
        &current.head_ref,
    );
    w.typed(
        FactField::ContributionTip,
        &key("expectedOld"),
        expected_old,
        &current.expected_old,
    );
    w.typed(
        FactField::ContributionHead,
        &key("newHead"),
        new_head,
        &current.new_head,
    );
    w.typed(
        FactField::ContributionHead,
        &key("newTree"),
        new_tree,
        &current.new_tree,
    );
    w.typed(
        FactField::ContributionHead,
        &key("refspec"),
        refspec,
        &current.refspec,
    );
    w.typed(
        FactField::ContributionHead,
        &key("priorBranchHead"),
        prior_branch_head,
        &current.prior_branch_head,
    );
}

fn open_acceptance<W: Walk>(
    w: &mut W,
    shown: &super::UpstreamContributionOpen,
    current: &super::UpstreamContributionOpen,
) {
    let super::UpstreamContributionOpen {
        upstream_full_name,
        base_ref,
        base_sha,
        origin_repository,
        head_branch,
        head_sha,
        head_tree,
        fork_ref_before,
        title,
        title_sha256,
        draft,
        github_account_id,
        github_login,
        review_verdict_uri,
        check_observations,
        contribution_check_observations,
        authorship,
        stack,
    } = shown;
    let key = |name: &str| format!("upstream_contribution_open.{name}");
    let target = FactField::ContributionTarget;
    w.typed(
        target,
        &key("upstreamFullName"),
        upstream_full_name,
        &current.upstream_full_name,
    );
    w.typed(target, &key("baseRef"), base_ref, &current.base_ref);
    w.typed(
        target,
        &key("originRepository"),
        origin_repository,
        &current.origin_repository,
    );
    w.typed(
        target,
        &key("headBranch"),
        head_branch,
        &current.head_branch,
    );
    let tip = FactField::ContributionTip;
    w.typed(tip, &key("baseSha"), base_sha, &current.base_sha);
    w.typed(
        tip,
        &key("forkRefBefore"),
        fork_ref_before,
        &current.fork_ref_before,
    );
    let head = FactField::ContributionHead;
    w.typed(head, &key("headSha"), head_sha, &current.head_sha);
    w.typed(head, &key("headTree"), head_tree, &current.head_tree);
    let prose = FactField::ContributionProse;
    w.typed(prose, &key("title"), title, &current.title);
    w.typed(
        prose,
        &key("titleSha256"),
        title_sha256,
        &current.title_sha256,
    );
    w.typed(prose, &key("draft"), draft, &current.draft);
    w.typed(prose, &key("authorship"), authorship, &current.authorship);
    w.typed(
        FactField::ContributionAccount,
        &key("githubAccountId"),
        github_account_id,
        &current.github_account_id,
    );
    w.typed(
        FactField::ContributionNotice,
        &key("githubLogin"),
        github_login,
        &current.github_login,
    );
    let evidence = FactField::ContributionEvidence;
    w.typed(
        evidence,
        &key("reviewVerdictUri"),
        review_verdict_uri,
        &current.review_verdict_uri,
    );
    w.typed(
        evidence,
        &key("checkObservations"),
        check_observations,
        &current.check_observations,
    );
    w.typed(
        evidence,
        &key("contributionCheckObservations"),
        contribution_check_observations,
        &current.contribution_check_observations,
    );
    w.typed(evidence, &key("stack"), stack, &current.stack);
}

fn contribution_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
    let (from, to) = (object(shown), object(current));
    for key in keys(&from, &to) {
        let (a, b) = (from.get(key).copied(), to.get(key).copied());
        let field = match key {
            "observedAt" => FactField::ObservedAt,
            "act" => FactField::ContributionTarget,
            "pr" => FactField::ContributionPr,
            "movedOutsideCairn" => FactField::ContributionTip,
            "commits" | "commitCount" | "netDiff" | "roundDiff" => FactField::ContributionCommits,
            "upstream" => FactField::ContributionUpstream,
            "notes" | "credential" | "grandfathered" => FactField::ContributionNotice,
            "review" => FactField::ContributionReview,
            "dependency" => FactField::ContributionEvidence,
            "refs" | "forkRef" | "upstreamMoved" => FactField::ContributionUpstream,
            "diff" | "provenance" => FactField::ContributionCommits,
            "declaredChecks" | "compliance" | "account" | "requestedBy" | "replyTo"
            | "currentTitle" => FactField::ContributionNotice,
            "title" | "draft" | "finalBody" | "segments" | "fields" => FactField::ContributionProse,
            "checks" => {
                checks(w, a, b);
                continue;
            }
            _ => FactField::UnknownField,
        };
        w.json(field, &format!("document.{key}"), a, b);
    }
}

fn thread_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
    let (Ok(from), Ok(to)) = (
        super::CreateThreadFacts::deserialize(shown),
        super::CreateThreadFacts::deserialize(current),
    ) else {
        w.json(
            FactField::UnknownField,
            "document",
            Some(shown),
            Some(current),
        );
        return;
    };
    let super::CreateThreadFacts { act } = &from;
    w.typed(FactField::ThreadAct, "document.act", act, &to.act);
}

fn fenced_acceptance<W: Walk>(
    w: &mut W,
    shown: &FencedCommandAcceptance,
    current: &FencedCommandAcceptance,
) {
    let FencedCommandAcceptance {
        act,
        witness,
        scratch_head,
    } = shown;
    frozen_act(w, act, &current.act);
    let ExecutorFloorWitness {
        connection_generation,
        executor_build_id,
        boot_generation,
        floor_fingerprint,
        floor_measured_at_unix_ms,
    } = witness;
    let now = &current.witness;
    w.typed(
        FactField::ConnectionGeneration,
        "fenced_command.witness.connection_generation",
        connection_generation,
        &now.connection_generation,
    );
    w.typed(
        FactField::ExecutorBuild,
        "fenced_command.witness.executor_build_id",
        executor_build_id,
        &now.executor_build_id,
    );
    w.typed(
        FactField::BootGeneration,
        "fenced_command.witness.boot_generation",
        boot_generation,
        &now.boot_generation,
    );
    w.typed(
        FactField::FloorFingerprint,
        "fenced_command.witness.floor_fingerprint",
        floor_fingerprint,
        &now.floor_fingerprint,
    );
    w.typed(
        FactField::FloorMeasuredAt,
        "fenced_command.witness.floor_measured_at_unix_ms",
        floor_measured_at_unix_ms,
        &now.floor_measured_at_unix_ms,
    );
    w.typed(
        FactField::ScratchHead,
        "fenced_command.scratch_head",
        scratch_head,
        &current.scratch_head,
    );
}

fn frozen_act<W: Walk>(w: &mut W, shown: &FencedCommandAct, current: &FencedCommandAct) {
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
    let key = |name: &str| format!("fenced_command.act.{name}");
    w.typed(
        field,
        &key("executor_id"),
        executor_id,
        &current.executor_id,
    );
    w.typed(field, &key("device_id"), device_id, &current.device_id);
    w.typed(field, &key("project_id"), project_id, &current.project_id);
    w.typed(field, &key("branch"), branch, &current.branch);
    w.typed(field, &key("commit"), commit, &current.commit);
    w.typed(field, &key("cwd"), cwd, &current.cwd);
    w.typed(field, &key("command"), command, &current.command);
    w.typed(field, &key("timeout_ms"), timeout_ms, &current.timeout_ms);
    w.typed(field, &key("node"), node, &current.node);
    w.typed(
        field,
        &key("declaration"),
        declaration,
        &current.declaration,
    );
    w.typed(field, &key("sandbox"), sandbox, &current.sandbox);
}

const FENCED_DOCUMENT_KEYS: [&str; 12] = [
    "alone",
    "readAlternative",
    "executor",
    "commit",
    "cwd",
    "command",
    "interpreter",
    "sandbox",
    "timeoutMs",
    "node",
    "consequence",
    "declaration",
];
const FENCED_EXECUTOR_KEYS: [&str; 5] = ["name", "os", "executorId", "deviceId", "credentialFloor"];
const FENCED_COMMIT_KEYS: [&str; 3] = ["id", "branch", "diffUri"];

fn fenced_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
    let (Ok(shown_card), Ok(current_card)) = (
        FencedCommandFacts::deserialize(shown),
        FencedCommandFacts::deserialize(current),
    ) else {
        w.json(
            FactField::UnknownField,
            "document",
            Some(shown),
            Some(current),
        );
        return;
    };
    unruled_keys(w, "document", shown, current, &FENCED_DOCUMENT_KEYS);
    unruled_keys(
        w,
        "document.executor",
        &shown["executor"],
        &current["executor"],
        &FENCED_EXECUTOR_KEYS,
    );
    unruled_keys(
        w,
        "document.commit",
        &shown["commit"],
        &current["commit"],
        &FENCED_COMMIT_KEYS,
    );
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
        alone,
        read_alternative,
    } = &shown_card;
    let now = &current_card;
    let FencedCommandExecutorFacts {
        name,
        os,
        executor_id,
        device_id,
        credential_floor,
    } = executor;
    w.typed(
        FactField::ExecutorName,
        "document.executor.name",
        name,
        &now.executor.name,
    );
    w.typed(
        FactField::ExecutorOs,
        "document.executor.os",
        os,
        &now.executor.os,
    );
    w.typed(
        FactField::FrozenAct,
        "document.executor.executorId",
        executor_id,
        &now.executor.executor_id,
    );
    w.typed(
        FactField::ExecutorDevice,
        "document.executor.deviceId",
        device_id,
        &now.executor.device_id,
    );
    w.typed(
        FactField::CredentialFloor,
        "document.executor.credentialFloor",
        credential_floor,
        &now.executor.credential_floor,
    );
    let FencedCommandCommitFacts {
        id,
        branch,
        diff_uri,
    } = commit;
    w.typed(
        FactField::FrozenAct,
        "document.commit.id",
        id,
        &now.commit.id,
    );
    w.typed(
        FactField::FrozenAct,
        "document.commit.branch",
        branch,
        &now.commit.branch,
    );
    w.typed(
        FactField::FrozenAct,
        "document.commit.diffUri",
        diff_uri,
        &now.commit.diff_uri,
    );
    w.typed(FactField::FrozenAct, "document.cwd", cwd, &now.cwd);
    w.typed(
        FactField::FrozenAct,
        "document.command",
        command,
        &now.command,
    );
    w.typed(
        FactField::Interpreter,
        "document.interpreter",
        interpreter,
        &now.interpreter,
    );
    w.typed(
        FactField::SandboxMode,
        "document.sandbox",
        sandbox,
        &now.sandbox,
    );
    w.typed(
        FactField::FrozenAct,
        "document.timeoutMs",
        timeout_ms,
        &now.timeout_ms,
    );
    w.typed(FactField::FrozenAct, "document.node", node, &now.node);
    w.typed(
        FactField::Consequence,
        "document.consequence",
        consequence,
        &now.consequence,
    );
    w.typed(FactField::Consequence, "document.alone", alone, &now.alone);
    w.typed(
        FactField::ReadAlternative,
        "document.readAlternative",
        read_alternative,
        &now.read_alternative,
    );
    w.typed(
        FactField::FrozenAct,
        "document.declaration",
        declaration,
        &now.declaration,
    );
}

fn drain_acceptance<W: Walk>(w: &mut W, shown: &DrainAcceptance, current: &DrainAcceptance) {
    let DrainAcceptance {
        executor_id,
        drain_key,
        owner,
        generation,
        machine_revision,
    } = shown;
    w.typed(
        FactField::DrainTarget,
        "drain.executor_id",
        executor_id,
        &current.executor_id,
    );
    w.typed(
        FactField::DrainTarget,
        "drain.drain_key",
        drain_key,
        &current.drain_key,
    );
    w.typed(FactField::DrainTarget, "drain.owner", owner, &current.owner);
    w.typed(
        FactField::DrainGeneration,
        "drain.generation",
        generation,
        &current.generation,
    );
    w.typed(
        FactField::DrainMachineRevision,
        "drain.machine_revision",
        machine_revision,
        &current.machine_revision,
    );
}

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

// WHY: Serde drops unnamed document keys, so the raw walk must report them before either comparison or signing.
fn unruled_keys<W: Walk>(w: &mut W, at: &str, shown: &Value, current: &Value, ruled: &[&str]) {
    let (from, to) = (object(shown), object(current));
    for key in keys(&from, &to) {
        if !ruled.contains(&key) {
            w.json(
                FactField::UnknownField,
                &format!("{at}.{key}"),
                from.get(key).copied(),
                to.get(key).copied(),
            );
        }
    }
}

fn drain_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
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
                    w.json(
                        field,
                        &format!("document.executor.{inner}"),
                        ea.get(inner).copied(),
                        eb.get(inner).copied(),
                    );
                }
            }
            "machineRevision" => w.json(
                FactField::DrainMachineRevision,
                "document.machineRevision",
                a,
                b,
            ),
            "owners" => drain_owners(w, a, b),
            _ => w.json(FactField::UnknownField, &format!("document.{key}"), a, b),
        }
    }
}

fn drain_owners<W: Walk>(w: &mut W, shown: Option<&Value>, current: Option<&Value>) {
    let by_owner = |value: Option<&Value>| -> BTreeMap<String, Value> {
        value
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|record| (text(record.get("owner")), record.clone()))
            .collect()
    };
    let (from, to) = (by_owner(shown), by_owner(current));
    let others = |map: &BTreeMap<String, Value>| -> String {
        let owners: Vec<&str> = map
            .keys()
            .filter(|owner| *owner != "operator")
            .map(String::as_str)
            .collect();
        if owners.is_empty() {
            "none".to_string()
        } else {
            owners.join(", ")
        }
    };
    w.text(
        FactField::DrainOwners,
        "document.owners",
        others(&from),
        others(&to),
    );
    for (owner, record) in &from {
        let Some(now) = to.get(owner) else { continue };
        let (ra, rb) = (object(record), object(now));
        for key in keys(&ra, &rb) {
            let field = match key {
                "owner" => continue,
                // WHY: The drain acceptance beside the document rules on the operator's own generation.
                "generation" if owner == "operator" => FactField::DrainGeneration,
                "generation" => FactField::DrainOwnerGenerations,
                "reason" | "provenance" => FactField::DrainOwnerDetail,
                _ => FactField::UnknownField,
            };
            w.json(
                field,
                &format!("document.owners.{owner}.{key}"),
                ra.get(key).copied(),
                rb.get(key).copied(),
            );
        }
    }
}

fn rebuild_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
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
            "databaseBackup" => FactField::DatabaseBackup,
            "signingIdentity" => FactField::SigningIdentity,
            "checks" => {
                checks(w, a, b);
                continue;
            }
            "compile" => {
                compile(w, a, b);
                continue;
            }
            _ => FactField::UnknownField,
        };
        w.json(field, &format!("document.{key}"), a, b);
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

fn checks<W: Walk>(w: &mut W, shown: Option<&Value>, current: Option<&Value>) {
    let (from, to) = (check_rows(shown), check_rows(current));
    let names: BTreeSet<&CheckKey> = from.keys().chain(to.keys()).collect();
    for name in names {
        let (a, b) = (from.get(name).copied(), to.get(name).copied());
        let verdict =
            |row: Option<&Value>| row.map_or("absent".to_string(), |r| text(r.get("verdict")));
        let (va, vb) = (verdict(a), verdict(b));
        // WHY: A passing verdict is an improvement and unsigned; a disappearing or newly failing check requires another press.
        let field = if vb == "passed" {
            FactField::CheckBetter
        } else {
            FactField::CheckWorse
        };
        let label = check_name(name);
        w.text(
            field,
            &format!("document.checks.{label}.verdict"),
            format!("{label} {va}"),
            format!("{label} {vb}"),
        );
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
                w.json(
                    field,
                    &format!("document.checks.{label}.{key}"),
                    ra.get(key).copied(),
                    rb.get(key).copied(),
                );
            }
        }
    }
}

fn compile<W: Walk>(w: &mut W, shown: Option<&Value>, current: Option<&Value>) {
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
    w.json(
        FactField::CompileStatus,
        "document.compile.verdicts",
        Some(&va),
        Some(&vb),
    );
    if va == vb {
        w.json(FactField::CheckRun, "document.compile", shown, current);
    }
}

const SLOT_DOCUMENT_KEYS: [&str; 7] = [
    "spec",
    "suggestedImport",
    "replace",
    "current",
    "nextGeneration",
    "mcp",
    "bindingFixed",
];

fn slot_document<W: Walk>(w: &mut W, shown: &Value, current: &Value) {
    let (Ok(from), Ok(to)) = (
        SecretSlotFacts::deserialize(shown),
        SecretSlotFacts::deserialize(current),
    ) else {
        w.json(
            FactField::UnknownField,
            "document",
            Some(shown),
            Some(current),
        );
        return;
    };
    unruled_keys(w, "document", shown, current, &SLOT_DOCUMENT_KEYS);
    let SecretSlotFacts {
        spec,
        suggested_import,
        replace,
        current: presence,
        next_generation,
        mcp,
        binding_fixed,
    } = &from;
    w.typed(FactField::SlotSpec, "document.spec", spec, &to.spec);
    w.typed(
        FactField::SlotSpec,
        "document.bindingFixed",
        binding_fixed,
        &to.binding_fixed,
    );
    w.typed(
        FactField::SlotSuggestedImport,
        "document.suggestedImport",
        suggested_import,
        &to.suggested_import,
    );
    let state = |replace: bool| {
        if replace {
            "a value is stored"
        } else {
            "no value is stored"
        }
        .to_string()
    };
    w.text(
        FactField::SlotPresence,
        "document.replace",
        state(*replace),
        state(to.replace),
    );
    if replace == &to.replace {
        w.typed(
            FactField::SlotPresence,
            "document.current",
            presence,
            &to.current,
        );
    }
    w.typed(
        FactField::SlotNextGeneration,
        "document.nextGeneration",
        next_generation,
        &to.next_generation,
    );
    match (mcp, &to.mcp) {
        (Some(a), Some(b)) if a != b => w.text(
            FactField::SlotMcp,
            "document.mcp",
            format!("{} {}", a.server, a.fingerprint),
            format!("{} {}", b.server, b.fingerprint),
        ),
        (a, b) => w.typed(FactField::SlotMcp, "document.mcp", a, b),
    }
}

pub fn needs_republish(changes: &[FactChange]) -> bool {
    changes
        .iter()
        .any(|change| change.class != Class::Immaterial)
}

pub fn needs_reask(changes: &[FactChange]) -> bool {
    changes
        .iter()
        .any(|change| matches!(change.class, Class::Material | Class::Unacceptable))
}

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

pub fn method_permits_carry(
    appearance: &crate::identity::AppearanceSnapshot,
    changes: &[FactChange],
) -> Result<(), String> {
    use crate::identity::SignedAct;
    match appearance.evidence().verification.signed_act() {
        SignedAct::Unsigned => Ok(()),
        SignedAct::Covers(_) | SignedAct::Unrecorded if changes.is_empty() => Ok(()),
        SignedAct::Covers(_) | SignedAct::Unrecorded => Err(
            "the acceptance was signed over this machine's measurement, and the runner restarted since; accept again".into(),
        ),
    }
}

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

// WHY: Change the projection version and domain together when the signed bytes change.
pub const MATERIAL_PROJECTION_VERSION: u32 = 1;

const MATERIAL_PROJECTION_DOMAIN_V1: &[u8] = b"cairn.request.material_projection.v1\0";

const MAX_CHALLENGE_ID_LEN: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ProjectionError {
    #[error("the card carries a fact no ruling names ({key}), so it cannot be signed")]
    UnruledFact { key: String },
    #[error("the projection's challenge id must be nonblank printable text of at most {MAX_CHALLENGE_ID_LEN} bytes")]
    InvalidChallengeId,
    #[error("a fact is too long to encode")]
    LengthOverflow,
    #[error("a fact could not be encoded: {0}")]
    Unencodable(String),
    #[error("the signature covers material projection version {version}, which this runner does not compute")]
    UnsupportedVersion { version: u32 },
    #[error("the signature covers a secret act, not an operator request's material projection")]
    NotAMaterialProjection,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterialProjection {
    kind: RequestKind,
    challenge_id: String,
    bytes: Vec<u8>,
}

impl MaterialProjection {
    pub fn version(&self) -> u32 {
        MATERIAL_PROJECTION_VERSION
    }
    pub fn kind(&self) -> RequestKind {
        self.kind
    }
    pub fn challenge_id(&self) -> &str {
        &self.challenge_id
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(&self.bytes).into()
    }
    pub fn signed(&self) -> Result<SignedDigest, IdentityValidationError> {
        SignedDigest::new(
            SignedCoverage::MaterialProjection {
                version: MATERIAL_PROJECTION_VERSION,
            },
            self.digest(),
        )
    }
}

pub fn project(
    kind: RequestKind,
    current: &Current<'_>,
    challenge_id: &str,
) -> Result<MaterialProjection, ProjectionError> {
    if challenge_id.trim().is_empty()
        || challenge_id.len() > MAX_CHALLENGE_ID_LEN
        || challenge_id.chars().any(char::is_control)
    {
        return Err(ProjectionError::InvalidChallengeId);
    }
    let mut projector = Projector::default();
    let shown = Shown {
        facts: current.facts,
        unavailable: current.unavailable,
        revision: current.revision,
    };
    walk(&mut projector, kind, &shown, current);
    if let Some(error) = projector.refused {
        return Err(error);
    }
    let mut bytes = Vec::with_capacity(projector.entries.len() + 128);
    bytes.extend_from_slice(MATERIAL_PROJECTION_DOMAIN_V1);
    put(&mut bytes, kind.as_str())?;
    put(&mut bytes, challenge_id)?;
    bytes.extend_from_slice(&projector.count.to_be_bytes());
    bytes.extend_from_slice(&projector.entries);
    Ok(MaterialProjection {
        kind,
        challenge_id: challenge_id.to_string(),
        bytes,
    })
}

pub fn projection_carries(
    signed: &SignedDigest,
    kind: RequestKind,
    now: &Current<'_>,
    challenge_id: &str,
) -> Result<bool, ProjectionError> {
    match *signed.coverage() {
        SignedCoverage::MaterialProjection {
            version: MATERIAL_PROJECTION_VERSION,
        } => {}
        SignedCoverage::MaterialProjection { version } => {
            return Err(ProjectionError::UnsupportedVersion { version })
        }
        SignedCoverage::SecretAct { .. } | SignedCoverage::OperatorAct { .. } => {
            return Err(ProjectionError::NotAMaterialProjection)
        }
    }
    Ok(hex::encode(project(kind, now, challenge_id)?.digest()) == signed.digest_sha256())
}

fn put(out: &mut Vec<u8>, value: &str) -> Result<(), ProjectionError> {
    put_text(out, value).map_err(|_| ProjectionError::LengthOverflow)
}

fn put_count(out: &mut Vec<u8>, count: usize) -> Result<(), ProjectionError> {
    let count = u32::try_from(count).map_err(|_| ProjectionError::LengthOverflow)?;
    out.extend_from_slice(&count.to_be_bytes());
    Ok(())
}

fn put_value(out: &mut Vec<u8>, value: &Value) -> Result<(), ProjectionError> {
    match value {
        Value::Null => out.push(0),
        Value::Bool(false) => out.push(1),
        Value::Bool(true) => out.push(2),
        Value::Number(number) => {
            out.push(3);
            put(out, &number.to_string())?;
        }
        Value::String(text) => {
            out.push(4);
            put(out, text)?;
        }
        Value::Array(items) => {
            out.push(5);
            put_count(out, items.len())?;
            for item in items {
                put_value(out, item)?;
            }
        }
        Value::Object(map) => {
            out.push(6);
            put_count(out, map.len())?;
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|(a, _), (b, _)| a.as_bytes().cmp(b.as_bytes()));
            for (key, value) in entries {
                put(out, key)?;
                put_value(out, value)?;
            }
        }
    }
    Ok(())
}

#[derive(Default)]
struct Projector {
    entries: Vec<u8>,
    count: u32,
    refused: Option<ProjectionError>,
}

impl Projector {
    fn entry(
        &mut self,
        field: FactField,
        key: &str,
        value: impl FnOnce() -> Result<Value, String>,
    ) {
        if self.refused.is_some() {
            return;
        }
        if field == FactField::UnknownField {
            self.refused = Some(ProjectionError::UnruledFact { key: key.into() });
            return;
        }
        if !field.class().signed() {
            return;
        }
        let encoded = value()
            .map_err(ProjectionError::Unencodable)
            .and_then(|value| {
                let mut entry = Vec::new();
                put(&mut entry, &show(&field))?;
                put(&mut entry, key)?;
                put_value(&mut entry, &value)?;
                Ok(entry)
            })
            .and_then(|entry| {
                let count = self
                    .count
                    .checked_add(1)
                    .ok_or(ProjectionError::LengthOverflow)?;
                Ok((entry, count))
            });
        match encoded {
            Ok((entry, count)) => {
                self.entries.extend_from_slice(&entry);
                self.count = count;
            }
            Err(error) => self.refused = Some(error),
        }
    }
}

impl Walk for Projector {
    fn typed<T: PartialEq + Serialize>(&mut self, field: FactField, key: &str, _: &T, now: &T) {
        self.entry(field, key, || {
            serde_json::to_value(now).map_err(|error| error.to_string())
        });
    }

    fn json(&mut self, field: FactField, key: &str, _: Option<&Value>, now: Option<&Value>) {
        self.entry(field, key, || Ok(now.cloned().unwrap_or(Value::Null)));
    }

    fn text(&mut self, field: FactField, key: &str, _: String, now: String) {
        self.entry(field, key, || Ok(Value::String(now)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::SecretActPurpose;
    use serde_json::json;

    fn ordinal(field: FactField) -> usize {
        FactField::ALL
            .iter()
            .position(|candidate| *candidate == field)
            .expect("every field is listed in ALL")
    }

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
            | ReadAlternative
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
            | DatabaseBackup
            | ObservedAt
            | Readiness
            | SlotSpec
            | SlotPresence
            | SlotMcp
            | SlotNextGeneration
            | SlotSuggestedImport
            | ContributionTarget
            | ContributionTip
            | ContributionHead
            | ContributionPr
            | ContributionCommits
            | ContributionUpstream
            | ContributionNotice
            | ContributionReview
            | ContributionProse
            | ContributionAccount
            | ContributionEvidence
            | ThreadAct
            | GrantAct
            | BucketAct
            | SettingsTarget
            | SettingsValue
            | SettingsFromDigest
            | SettingsSummary
            | SettingsRationale
            | SettingsProposer
            | SettingsOperatorEdit
            | SettingsFloor
            | SettingsRevision
            | PreferencesAct => ordinal(field) < FactField::ALL.len(),
        }
    }

    #[test]
    fn a_read_alternative_never_republishes_or_reasks() {
        let shown = fenced(1, "refused", "studio", None);
        let mut current = shown.clone();
        current.document["readAlternative"] = json!("cairn://logs?process=orch");
        let changes = run(RequestKind::FencedCommand, &shown, &current);
        assert!(!changes.is_empty(), "the difference is seen");
        assert!(
            changes
                .iter()
                .all(|change| change.field == FactField::ReadAlternative
                    && change.class == Class::Immaterial),
            "{changes:?}"
        );
        assert!(!needs_republish(&changes));
        assert!(!needs_reask(&changes));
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
            upstream_contribution: None,
            upstream_contribution_open: None,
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
            upstream_contribution: None,
            upstream_contribution_open: None,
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
    fn a_newer_review_of_the_same_head_is_printed_not_material() {
        let update = |version: i64| ActorFacts {
            upstream_contribution: None,
            upstream_contribution_open: None,
            document: json!({
                "act": "update",
                "review": {"verdictUri": "cairn://p/x/1/1/review/verdict", "version": version,
                    "commit": "a".repeat(40), "reviewerNode": "cairn://p/x/1/1/review"},
            }),
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: None,
        };
        let changes = run(RequestKind::UpstreamContribution, &update(2), &update(3));
        assert_eq!(changes.len(), 1, "{changes:?}");
        assert_eq!(changes[0].field, FactField::ContributionReview);
        assert_eq!(changes[0].class, Class::Printed);
        assert!(needs_republish(&changes));
        assert!(!needs_reask(&changes));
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
            upstream_contribution: None,
            upstream_contribution_open: None,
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
            upstream_contribution: None,
            upstream_contribution_open: None,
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
        let mut backed_up = rebuild("a", json!([]), 1);
        backed_up.document["databaseBackup"] = json!({"configured": true, "currentAsOf": 9});
        let changes = run(
            RequestKind::Rebuild,
            &rebuild("a", json!([]), 1),
            &backed_up,
        );
        assert!(
            needs_republish(&changes) && !needs_reask(&changes),
            "{changes:?}"
        );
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
        let shown = fenced(1, "refused", "mbp", None);
        let mut current = shown.clone();
        current.document["executor"]["somethingNew"] = json!(true);
        assert!(needs_reask(&run(
            RequestKind::FencedCommand,
            &shown,
            &current
        )));
    }

    const CHALLENGE: &str = "chl_7d1f0c2e9b8a46f3a5c4e2d1b0f9e8d7";

    fn standing(facts: &ActorFacts) -> Current<'_> {
        Current {
            facts,
            unavailable: None,
            revision: 1,
            uncovered_commits: &[],
        }
    }

    fn projected(facts: &ActorFacts) -> MaterialProjection {
        project(RequestKind::FencedCommand, &standing(facts), CHALLENGE).unwrap()
    }

    #[test]
    fn labels_witnesses_and_requesters_leave_the_projection_identical() {
        let shown = projected(&fenced(1, "refused", "mbp", Some("h1")));
        let moved = fenced(2, "refused", "studio", Some("h2"));
        assert_eq!(projected(&moved), shown);
        let joined = Current {
            revision: 9,
            ..standing(&moved)
        };
        assert_eq!(
            project(RequestKind::FencedCommand, &joined, CHALLENGE)
                .unwrap()
                .bytes(),
            shown.bytes()
        );
    }

    #[test]
    fn the_floor_confinement_act_availability_and_challenge_each_change_the_projection() {
        let base = fenced(1, "refused", "mbp", None);
        let shown = projected(&base);
        let mut variants = vec![("floor", fenced(1, "unmeasured", "mbp", None))];
        let mut interpreter = base.clone();
        interpreter.document["interpreter"] = json!("zsh");
        variants.push(("interpreter", interpreter));
        let mut sandbox = base.clone();
        sandbox.fenced_command.as_mut().unwrap().act.sandbox =
            Some(super::super::FencedCommandSandbox::Unsandboxed);
        variants.push(("act sandbox", sandbox));
        let mut device = base.clone();
        device.fenced_command.as_mut().unwrap().act.device_id = "device-0000".into();
        variants.push(("act device", device));
        let mut card_device = base.clone();
        card_device.document["executor"]["deviceId"] = json!("device-0000");
        variants.push(("card device", card_device));
        let mut command = base.clone();
        command.fenced_command.as_mut().unwrap().act.command = "rm -rf /".into();
        variants.push(("command", command));
        for (label, facts) in &variants {
            assert_ne!(projected(facts).bytes(), shown.bytes(), "{label}");
        }
        let unavailable = Current {
            unavailable: Some("mbp is not connected"),
            ..standing(&base)
        };
        assert_ne!(
            project(RequestKind::FencedCommand, &unavailable, CHALLENGE)
                .unwrap()
                .bytes(),
            shown.bytes()
        );
        let other = project(RequestKind::FencedCommand, &standing(&base), "chl_other").unwrap();
        assert_ne!(other.digest(), shown.digest());
        assert_eq!(other.challenge_id(), "chl_other");
    }

    #[test]
    fn a_signature_carries_only_under_its_version_and_digest() {
        let shown = fenced(1, "refused", "mbp", None);
        let signed = projected(&shown).signed().unwrap();
        let carries = |facts: &ActorFacts, challenge: &str| {
            projection_carries(
                &signed,
                RequestKind::FencedCommand,
                &standing(facts),
                challenge,
            )
        };
        assert!(carries(&fenced(3, "refused", "studio", Some("h")), CHALLENGE).unwrap());
        assert!(!carries(&fenced(1, "unmeasured", "mbp", None), CHALLENGE).unwrap());
        assert!(!carries(&shown, "chl_another_ceremony").unwrap());
        let future = SignedDigest::new(
            SignedCoverage::MaterialProjection {
                version: MATERIAL_PROJECTION_VERSION + 1,
            },
            projected(&shown).digest(),
        )
        .unwrap();
        for purpose in [
            SecretActPurpose::Slot,
            SecretActPurpose::Issue,
            SecretActPurpose::Reset,
            SecretActPurpose::Restore,
        ] {
            let secret = SignedDigest::new(
                SignedCoverage::SecretAct {
                    purpose,
                    version: MATERIAL_PROJECTION_VERSION,
                },
                projected(&shown).digest(),
            )
            .unwrap();
            assert_eq!(
                projection_carries(
                    &secret,
                    RequestKind::FencedCommand,
                    &standing(&shown),
                    CHALLENGE
                )
                .unwrap_err(),
                ProjectionError::NotAMaterialProjection
            );
        }
        assert_eq!(
            projection_carries(
                &future,
                RequestKind::FencedCommand,
                &standing(&shown),
                CHALLENGE
            )
            .unwrap_err(),
            ProjectionError::UnsupportedVersion {
                version: MATERIAL_PROJECTION_VERSION + 1
            }
        );
    }

    #[test]
    fn an_unruled_fact_or_a_malformed_challenge_refuses_the_projection() {
        let mut facts = fenced(1, "refused", "mbp", None);
        facts.document["somethingNew"] = json!(true);
        assert_eq!(
            project(RequestKind::FencedCommand, &standing(&facts), CHALLENGE).unwrap_err(),
            ProjectionError::UnruledFact {
                key: "document.somethingNew".into()
            }
        );
        let mut facts = rebuild("a", json!([]), 1);
        facts.document["somethingNew"] = json!(true);
        assert!(project(RequestKind::Rebuild, &standing(&facts), CHALLENGE).is_err());
        let facts = fenced(1, "refused", "mbp", None);
        for bad in ["", " ", "chl\n1", &"c".repeat(257)] {
            assert_eq!(
                project(RequestKind::FencedCommand, &standing(&facts), bad).unwrap_err(),
                ProjectionError::InvalidChallengeId
            );
        }
    }

    #[test]
    fn every_kind_projects_under_its_own_domain() {
        let op = json!({"owner": "operator", "reason": "r", "generation": 1, "provenance": null});
        let check = json!([{"check": "api", "platform": "linux", "verdict": "failed", "commit": "c", "ranAt": 1, "ageSeconds": 5}]);
        let mut kinds = vec![];
        for (kind, facts) in [
            (RequestKind::LiftDrain, drain(1, 3, json!([op]))),
            (RequestKind::Rebuild, rebuild("a", check, 1)),
            (RequestKind::SecretSlot, slot(Some("~/.config/linear.env"))),
            (
                RequestKind::FencedCommand,
                fenced(1, "refused", "mbp", None),
            ),
        ] {
            let projection = project(kind, &standing(&facts), CHALLENGE).unwrap();
            assert_eq!(projection.kind(), kind);
            assert_eq!(projection.version(), MATERIAL_PROJECTION_VERSION);
            let mut head = MATERIAL_PROJECTION_DOMAIN_V1.to_vec();
            put(&mut head, kind.as_str()).unwrap();
            assert!(projection.bytes().starts_with(&head), "{kind:?}");
            kinds.push(projection.digest());
        }
        assert_eq!(kinds.iter().collect::<BTreeSet<_>>().len(), kinds.len());
    }

    // WHY: This digest pins the phone and security-key wire contract; an encoding change also requires a version change.
    #[test]
    fn the_projection_encoding_is_pinned() {
        let projection = projected(&fenced(1, "refused", "mbp", Some("h1")));
        assert_eq!(
            hex::encode(projection.digest()),
            "69952781d03116240eded1d5b925c2e2d4b55dd65be8c0039cf38960069c8c99",
            "{}",
            String::from_utf8_lossy(projection.bytes())
        );
    }

    #[test]
    fn a_restart_carries_only_an_unsigned_acceptance_past_a_moved_fact() {
        use crate::identity::{
            Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
            PrincipalRef, ProofAlgorithm, SignedAct, VerificationMethod, VerificationRecord,
            VerificationStatus, VerificationStrength,
        };
        fn appearance(verification: VerificationRecord) -> AppearanceSnapshot {
            AppearanceSnapshot::new(
                PrincipalRef::Human {
                    issuer: "https://issuer.example".into(),
                    subject: "operator".into(),
                    organization: None,
                },
                AppearanceEvidence::new(
                    AppearanceTransport::AuthenticatedDesktop,
                    Address::Resource {
                        node: "cairn://p/demo/1/1/builder".into(),
                    },
                    verification,
                    1,
                    None,
                )
                .unwrap(),
                Vec::new(),
                None,
            )
            .unwrap()
        }
        let projection =
            SignedDigest::new(SignedCoverage::MaterialProjection { version: 1 }, [7; 32]).unwrap();
        let key = |signed: SignedDigest| {
            VerificationRecord::security_key_user_presence(
                "ceremony-1".into(),
                CredentialRef::new("security-key:sk_33c0dabe7ef94071a321966b3819b3e5").unwrap(),
                ProofAlgorithm::P256EcdsaSha256,
                signed,
                1,
            )
            .unwrap()
        };
        let phone = VerificationRecord::new(
            VerificationMethod::SecureEnclaveUserPresence,
            VerificationStatus::Verified,
            Some("approvals.cairn.computer".into()),
            Some("enrollment-1".into()),
            Some("ceremony-1".into()),
            Some(CredentialRef::new("approval-key-1").unwrap()),
            VerificationStrength::new("service-verified-phone-approval").unwrap(),
            1,
            vec![ProofAlgorithm::P256EcdsaSha256, ProofAlgorithm::Ed25519],
        )
        .unwrap();
        let session = VerificationRecord::new(
            VerificationMethod::NodeSession,
            VerificationStatus::Verified,
            None,
            None,
            Some("session-1".into()),
            None,
            VerificationStrength::new("session-bound").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let moved = run(
            RequestKind::FencedCommand,
            &fenced(1, "floor", "mac", None),
            &fenced(2, "floor", "mac", None),
        );
        assert!(!moved.is_empty());

        let signed = [
            ("phone, no recorded coverage", phone.clone()),
            (
                "phone, material projection",
                phone.with_signed(projection.clone()).unwrap(),
            ),
            ("key, material projection", key(projection)),
            (
                "key, secret act",
                key(SignedDigest::new(
                    SignedCoverage::SecretAct {
                        purpose: SecretActPurpose::Slot,
                        version: 1,
                    },
                    [7; 32],
                )
                .unwrap()),
            ),
        ];
        for (label, verification) in signed {
            assert_ne!(verification.signed_act(), SignedAct::Unsigned, "{label}");
            let appearance = appearance(verification);
            assert_eq!(method_permits_carry(&appearance, &[]), Ok(()), "{label}");
            let refused = method_permits_carry(&appearance, &moved).unwrap_err();
            assert!(refused.contains("signed"), "{label}: {refused}");
        }
        assert_eq!(session.signed_act(), SignedAct::Unsigned);
        let unsigned = appearance(session);
        assert_eq!(method_permits_carry(&unsigned, &[]), Ok(()));
        assert_eq!(method_permits_carry(&unsigned, &moved), Ok(()));
    }
}
