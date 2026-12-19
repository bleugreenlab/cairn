//! Recovery: what a red batch's evidence says to do next.
//!
//! [`step`] is a pure function of what is persisted: the red batch, its
//! members and their diffs, the failure identities it observed, its incident,
//! the recovery children it already started, and the exact base's own
//! evidence. It holds nothing between calls, so the driver calls it on every
//! tick from rows and a restart resumes wherever the rows stand. Each call
//! answers the next actions: start a child, ask for exact-base evidence,
//! hold, or settle the red batch.
//!
//! The order of judgment (docs/checks.md, "Recovery"):
//!
//! 1. A failure the exact base already shows is inherited, never blamed: when
//!    every failure is, the members wait for the base to move.
//! 2. A batch of one is its own witness.
//! 3. Failures matched to exactly one member's diff make it the suspect: a
//!    survivor batch of the others and a probe of the suspect alone run
//!    together, and the suspect is ejected only when the survivor landed and
//!    the probe reproduced the red.
//! 4. Otherwise the members are bisected in check-in order, then bounded
//!    cross-half pairs are tried; a pair whose members are each clean alone
//!    convicts the later check-in as an interaction.
//! 5. Failures attributed to several suspects, each to one, are judged per
//!    suspect on its own solo probe.
//! 6. Before any ejection the incident's breaker counts a fix re-entry's
//!    round, and escalates instead once the bound is reached.
//! 7. A P0 unblock is judged against the exact base alone.

use std::collections::{BTreeMap, BTreeSet};

use cairn_db::storage::check_in_risk::NonTrainingReason;
use cairn_db::storage::merge_queue::{BatchPurpose, EntryWait};
use serde::{Deserialize, Serialize};

use super::evidence::{ExactBaseEvidence, FailureIdentity, FailureKind};
use super::ports::EjectionKind;

pub type Identities = BTreeSet<FailureIdentity>;

/// How many cross-half pairs bisection tries before it escalates.
pub const PAIR_BOUND: usize = 9;

/// A lane as a failure names it: its suite and the platform it ran on.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaneRef {
    pub suite: String,
    pub platform: String,
}

impl LaneRef {
    pub fn of(identity: &FailureIdentity) -> Self {
        Self {
            suite: identity.suite.clone(),
            platform: identity.platform.clone(),
        }
    }
}

fn lanes_of<'a>(identities: impl IntoIterator<Item = &'a FailureIdentity>) -> Vec<LaneRef> {
    identities
        .into_iter()
        .map(LaneRef::of)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Lines `start..=end` of `path` on the member's side of its diff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hunk {
    pub path: String,
    pub start: u32,
    pub end: u32,
}

/// What a member changed against its fork point.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MemberDiff {
    /// Every path it touched, old and new names.
    pub paths: BTreeSet<String>,
    pub hunks: Vec<Hunk>,
}

/// A member of the red batch, in check-in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryMember {
    pub entry_id: String,
    pub fix_round: i64,
    pub incident_ref: Option<String>,
    pub diff: MemberDiff,
}

/// Where a recovery child stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChildVerdict {
    /// Still running, or not yet settled.
    Pending,
    /// Every lane green; a survivor is now publishing.
    Green,
    /// A survivor that landed.
    Landed,
    Red(Identities),
    /// A lane did not run to an answer about the code.
    Infrastructure,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryChild {
    pub batch_id: String,
    pub purpose: BatchPurpose,
    pub members: Vec<String>,
    pub verdict: ChildVerdict,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryIncident {
    pub id: String,
    pub rounds: i64,
    pub window_started_ms: Option<i64>,
}

/// Everything recovery reads, from persisted rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryView {
    pub purpose: BatchPurpose,
    pub base_sha: String,
    pub members: Vec<RecoveryMember>,
    /// What the red batch's lanes failed.
    pub red: Identities,
    pub incident: RecoveryIncident,
    pub children: Vec<RecoveryChild>,
    /// The exact base's evidence for each red lane; for a P0 unblock, for
    /// every lane the batch ran.
    pub exact_base: BTreeMap<LaneRef, ExactBaseEvidence>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryPolicy {
    pub breaker_rounds: u32,
    pub breaker_window_ms: i64,
    pub now_ms: i64,
}

/// What an outcome tells judgment's risk ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RiskVerdict {
    /// The head was judged on its own suite run.
    SoloSuite {
        passed: bool,
        exact_base_verified: bool,
        failures: Identities,
    },
    /// The head collides with `partner`: each is clean alone, together red.
    PairwiseCollision {
        partner: String,
    },
    NonTraining(NonTrainingReason),
}

/// A member the red was matched to, and the failures that matched it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Suspect {
    pub entry_id: String,
    pub matched: Vec<FailureIdentity>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ejection {
    pub entry_id: String,
    pub kind: EjectionKind,
    /// The breaker tripped: the entry leaves with an escalation, not a
    /// confirmed ejection that opens another fix.
    pub escalated: bool,
    pub failures: Identities,
}

/// How the red batch ends: these entries ejected, every other entry it still
/// holds requeued into `wait`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settlement {
    pub unresolved_interaction: bool,
    pub ejected: Vec<Ejection>,
    pub wait: Option<EntryWait>,
    /// The base a `base_red` wait holds the requeued entries off.
    pub wait_base: Option<String>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryAction {
    SetSuspects(Vec<Suspect>),
    /// Verify `members` fresh on the parent's base, under its full manifest.
    RunSurvivor {
        members: Vec<String>,
    },
    /// Run `members` alone on the parent's base, on `lanes` only.
    RunProbe {
        members: Vec<String>,
        lanes: Vec<LaneRef>,
    },
    RequestExactBase {
        lane: LaneRef,
    },
    /// Count one breaker round for this fix re-entry's ejection.
    CountRound {
        entry_id: String,
    },
    Settle(Settlement),
    /// A P0 unblock lands with its inherited reds; those lanes are never
    /// promoted as main's verdict.
    Publish {
        tolerated: Vec<LaneRef>,
    },
    /// Ask a person, with what was tried.
    Escalate {
        reason: String,
        history: Vec<String>,
        /// The breaker tripped: the incident settles escalated.
        breaker: bool,
    },
    Risk {
        entry_id: String,
        verdict: RiskVerdict,
    },
    /// Nothing to do until evidence arrives.
    Hold,
}

fn reproduces(verdict: &ChildVerdict, signature: &Identities) -> bool {
    matches!(verdict, ChildVerdict::Red(failures) if !signature.is_empty() && signature.is_subset(failures))
}

struct Judge<'a> {
    view: &'a RecoveryView,
    policy: &'a RecoveryPolicy,
    out: Vec<RecoveryAction>,
}

impl<'a> Judge<'a> {
    /// The newest child of `purpose` over exactly `members`.
    fn child(&self, purpose: BatchPurpose, members: &[String]) -> Option<&'a RecoveryChild> {
        let mut wanted = members.to_vec();
        wanted.sort();
        self.view.children.iter().rev().find(|child| {
            let mut held = child.members.clone();
            held.sort();
            child.purpose == purpose && held == wanted
        })
    }

    /// The probe of `members` on `lanes`: its verdict, or `None` after
    /// asking for it.
    fn probe(&mut self, members: &[String], lanes: &[LaneRef]) -> Option<&'a ChildVerdict> {
        match self.child(BatchPurpose::RecoveryProbe, members) {
            Some(child) => Some(&child.verdict),
            None => {
                self.out.push(RecoveryAction::RunProbe {
                    members: members.to_vec(),
                    lanes: lanes.to_vec(),
                });
                None
            }
        }
    }

    fn survivor(&mut self, members: &[String]) -> Option<&'a ChildVerdict> {
        match self.child(BatchPurpose::Survivor, members) {
            Some(child) => Some(&child.verdict),
            None => {
                self.out.push(RecoveryAction::RunSurvivor {
                    members: members.to_vec(),
                });
                None
            }
        }
    }

    fn hold(mut self) -> Vec<RecoveryAction> {
        self.out.push(RecoveryAction::Hold);
        self.out
    }

    fn risk(&mut self, entry_id: &str, verdict: RiskVerdict) {
        self.out.push(RecoveryAction::Risk {
            entry_id: entry_id.to_string(),
            verdict,
        });
    }

    /// Requeue every entry the red batch holds, blaming none.
    fn release(
        mut self,
        entries: &[String],
        reason: &str,
        wait: Option<EntryWait>,
        why: NonTrainingReason,
    ) -> Vec<RecoveryAction> {
        for entry in entries {
            self.risk(entry, RiskVerdict::NonTraining(why));
        }
        self.out.push(RecoveryAction::Settle(Settlement {
            unresolved_interaction: false,
            ejected: Vec::new(),
            wait,
            wait_base: None,
            reason: reason.to_string(),
        }));
        self.out
    }

    fn all_ids(&self) -> Vec<String> {
        self.view
            .members
            .iter()
            .map(|m| m.entry_id.clone())
            .collect()
    }

    /// Rounds spent in the incident's current window.
    fn rounds_in_window(&self) -> i64 {
        let incident = &self.view.incident;
        match incident.window_started_ms {
            Some(started) if self.policy.now_ms - started <= self.policy.breaker_window_ms => {
                incident.rounds
            }
            _ => 0,
        }
    }

    /// Eject `convicted`, each with its risk verdict, through the breaker.
    fn convict(
        mut self,
        convicted: Vec<(String, Identities, RiskVerdict)>,
        history: Vec<String>,
    ) -> Vec<RecoveryAction> {
        let mut rounds = self.rounds_in_window();
        let mut ejected = Vec::with_capacity(convicted.len());
        for (entry_id, failures, verdict) in convicted {
            let member = self.view.members.iter().find(|m| m.entry_id == entry_id);
            let fix_reentry = member.is_some_and(|m| {
                m.fix_round > 0 && m.incident_ref.as_deref() == Some(self.view.incident.id.as_str())
            });
            let mut escalated = false;
            if fix_reentry {
                rounds += 1;
                self.out.push(RecoveryAction::CountRound {
                    entry_id: entry_id.clone(),
                });
                if rounds >= i64::from(self.policy.breaker_rounds) {
                    escalated = true;
                    self.out.push(RecoveryAction::Escalate {
                        reason: format!(
                            "{entry_id} was ejected on incident {} {rounds} times; the queue \
                             stops repairing it",
                            self.view.incident.id
                        ),
                        history: history.clone(),
                        breaker: true,
                    });
                }
            }
            self.risk(&entry_id, verdict);
            ejected.push(Ejection {
                entry_id,
                kind: EjectionKind::CodeFailure,
                escalated,
                failures,
            });
        }
        self.out.push(RecoveryAction::Settle(Settlement {
            unresolved_interaction: false,
            ejected,
            wait: None,
            wait_base: None,
            reason: "recovery:ejected".into(),
        }));
        self.out
    }

    fn strict_everywhere(&self, lanes: &[LaneRef]) -> bool {
        lanes.iter().all(|lane| {
            matches!(
                self.view.exact_base.get(lane),
                Some(ExactBaseEvidence::Strict { .. })
            )
        })
    }

    /// Convict `convicted` once a survivor of everyone else landed.
    fn convict_retaining(
        self,
        convicted: Vec<(String, Identities, RiskVerdict)>,
        history: Vec<String>,
    ) -> Vec<RecoveryAction> {
        let retained: Vec<String> = self
            .all_ids()
            .into_iter()
            .filter(|id| !convicted.iter().any(|(c, ..)| c == id))
            .collect();
        if retained.is_empty() {
            return self.convict(convicted, history);
        }
        self.after_survivor(retained, convicted, history)
    }

    fn after_survivor(
        mut self,
        retained: Vec<String>,
        convicted: Vec<(String, Identities, RiskVerdict)>,
        history: Vec<String>,
    ) -> Vec<RecoveryAction> {
        match self.survivor(&retained) {
            None | Some(ChildVerdict::Pending | ChildVerdict::Green) => self.hold(),
            Some(ChildVerdict::Landed) => self.convict(convicted, history),
            Some(ChildVerdict::Red(_) | ChildVerdict::Infrastructure) => {
                let held: Vec<String> = convicted.into_iter().map(|(id, ..)| id).collect();
                self.release(
                    &held,
                    "recovery:survivor_red",
                    None,
                    NonTrainingReason::Unattributed,
                )
            }
        }
    }

    /// Rule 3: one suspect, its probe and a survivor of everyone else.
    fn suspect(mut self, suspect: &str, signature: &Identities) -> Vec<RecoveryAction> {
        let lanes = lanes_of(signature);
        let others: Vec<String> = self
            .all_ids()
            .into_iter()
            .filter(|id| id != suspect)
            .collect();
        let probe = self.probe(&[suspect.to_string()], &lanes);
        let survivor = self.survivor(&others);
        let history = vec![format!(
            "{suspect} alone, with the survivor {} verified apart",
            others.join(", ")
        )];
        let unblamed = |judge: Self, reason: &str| {
            judge.release(
                &[suspect.to_string()],
                reason,
                None,
                NonTrainingReason::Unattributed,
            )
        };
        match (probe, survivor) {
            (Some(ChildVerdict::Infrastructure), _) => self.release(
                &[suspect.to_string()],
                "recovery:infrastructure",
                Some(EntryWait::Infrastructure),
                NonTrainingReason::Infra,
            ),
            (Some(verdict), _)
                if !matches!(verdict, ChildVerdict::Pending) && !reproduces(verdict, signature) =>
            {
                unblamed(self, "recovery:no_contrast")
            }
            (_, Some(ChildVerdict::Red(found))) => {
                if signature.is_subset(found) {
                    self.out.push(RecoveryAction::SetSuspects(Vec::new()));
                }
                unblamed(self, "recovery:survivor_red")
            }
            (_, Some(ChildVerdict::Infrastructure)) => self.release(
                &[suspect.to_string()],
                "recovery:infrastructure",
                Some(EntryWait::Infrastructure),
                NonTrainingReason::Infra,
            ),
            (Some(probe), Some(ChildVerdict::Landed)) if reproduces(probe, signature) => {
                let verdict = RiskVerdict::SoloSuite {
                    passed: false,
                    exact_base_verified: self.strict_everywhere(&lanes),
                    failures: signature.clone(),
                };
                self.convict(
                    vec![(suspect.to_string(), signature.clone(), verdict)],
                    history,
                )
            }
            _ => self.hold(),
        }
    }

    /// Rule 4: bisect by check-in order, then bounded cross-half pairs.
    fn bisect(mut self, signature: &Identities) -> Vec<RecoveryAction> {
        let lanes = lanes_of(signature);
        let mut range = self.all_ids();
        let mut history = Vec::new();
        loop {
            if range.len() == 1 {
                return self.suspect(&range[0], signature);
            }
            let split = range.len().div_ceil(2);
            let (a, b) = (range[..split].to_vec(), range[split..].to_vec());
            let pa = self.probe(&a, &lanes);
            let pb = self.probe(&b, &lanes);
            let (Some(pa), Some(pb)) = (pa, pb) else {
                return self.hold();
            };
            if [pa, pb].contains(&&ChildVerdict::Infrastructure) {
                let all = self.all_ids();
                return self.release(
                    &all,
                    "recovery:infrastructure",
                    Some(EntryWait::Infrastructure),
                    NonTrainingReason::Infra,
                );
            }
            if [pa, pb].contains(&&ChildVerdict::Pending) {
                return self.hold();
            }
            history.push(format!(
                "{} alone {}; {} alone {}",
                a.join(", "),
                verdict_word(pa, signature),
                b.join(", "),
                verdict_word(pb, signature)
            ));
            if reproduces(pa, signature) {
                range = a;
            } else if reproduces(pb, signature) {
                range = b;
            } else {
                return self.pairs(&a, &b, signature, history);
            }
        }
    }

    fn pairs(
        mut self,
        a: &[String],
        b: &[String],
        signature: &Identities,
        mut history: Vec<String>,
    ) -> Vec<RecoveryAction> {
        let lanes = lanes_of(signature);
        let pairs = a
            .iter()
            .flat_map(|x| b.iter().map(move |y| (x.clone(), y.clone())))
            .take(PAIR_BOUND);
        for (x, y) in pairs {
            let Some(verdict) = self.probe(&[x.clone(), y.clone()], &lanes) else {
                return self.hold();
            };
            match verdict {
                ChildVerdict::Pending => return self.hold(),
                ChildVerdict::Infrastructure => {
                    let all = self.all_ids();
                    return self.release(
                        &all,
                        "recovery:infrastructure",
                        Some(EntryWait::Infrastructure),
                        NonTrainingReason::Infra,
                    );
                }
                verdict if reproduces(verdict, signature) => {
                    history.push(format!("{x} with {y} red"));
                    return self.pair(&x, &y, signature, history);
                }
                _ => history.push(format!("{x} with {y} green")),
            }
        }
        history.push(format!("no pair within {PAIR_BOUND} reproduced the red"));
        let all = self.all_ids();
        self.out.push(RecoveryAction::Escalate {
            reason: "recovery could not attribute the red to any member or pair".into(),
            history,
            breaker: false,
        });
        for entry in &all {
            self.risk(
                entry,
                RiskVerdict::NonTraining(NonTrainingReason::Unattributed),
            );
        }
        self.out.push(RecoveryAction::Settle(Settlement {
            unresolved_interaction: true,
            ejected: Vec::new(),
            wait: None,
            wait_base: None,
            reason: "recovery:unresolved".into(),
        }));
        self.out
    }

    /// A red pair: each member alone decides whether one is the culprit or
    /// the later check-in is an interaction.
    fn pair(
        mut self,
        earlier: &str,
        later: &str,
        signature: &Identities,
        history: Vec<String>,
    ) -> Vec<RecoveryAction> {
        let lanes = lanes_of(signature);
        let solo_earlier = self.probe(&[earlier.to_string()], &lanes);
        let solo_later = self.probe(&[later.to_string()], &lanes);
        let (Some(solo_earlier), Some(solo_later)) = (solo_earlier, solo_later) else {
            return self.hold();
        };
        if [solo_earlier, solo_later].contains(&&ChildVerdict::Pending) {
            return self.hold();
        }
        if reproduces(solo_earlier, signature) {
            return self.suspect(earlier, signature);
        }
        if reproduces(solo_later, signature) {
            return self.suspect(later, signature);
        }
        if [solo_earlier, solo_later].contains(&&ChildVerdict::Infrastructure) {
            let all = self.all_ids();
            return self.release(
                &all,
                "recovery:infrastructure",
                Some(EntryWait::Infrastructure),
                NonTrainingReason::Infra,
            );
        }
        let verdict = RiskVerdict::PairwiseCollision {
            partner: earlier.to_string(),
        };
        self.convict_retaining(
            vec![(later.to_string(), signature.clone(), verdict)],
            history,
        )
    }

    /// Rule 5: several suspects, each judged on its own solo probe.
    fn suspects(mut self, suspects: &[Suspect]) -> Vec<RecoveryAction> {
        let mut pending = false;
        let mut convicted = Vec::new();
        let mut history = Vec::new();
        for suspect in suspects {
            let signature: Identities = suspect.matched.iter().cloned().collect();
            match self.probe(
                std::slice::from_ref(&suspect.entry_id),
                &lanes_of(&signature),
            ) {
                None | Some(ChildVerdict::Pending) => pending = true,
                Some(ChildVerdict::Infrastructure) => {
                    let all = self.all_ids();
                    return self.release(
                        &all,
                        "recovery:infrastructure",
                        Some(EntryWait::Infrastructure),
                        NonTrainingReason::Infra,
                    );
                }
                Some(verdict) if reproduces(verdict, &signature) => {
                    history.push(format!("{} alone red", suspect.entry_id));
                    let risk = RiskVerdict::SoloSuite {
                        passed: false,
                        exact_base_verified: self.strict_everywhere(&lanes_of(&signature)),
                        failures: signature.clone(),
                    };
                    convicted.push((suspect.entry_id.clone(), signature, risk));
                }
                Some(_) => history.push(format!("{} alone green", suspect.entry_id)),
            }
        }
        if pending {
            return self.hold();
        }
        if convicted.is_empty() {
            let all = self.all_ids();
            return self.release(
                &all,
                "recovery:no_contrast",
                None,
                NonTrainingReason::Unattributed,
            );
        }
        self.convict_retaining(convicted, history)
    }

    /// Rule 7: a P0 unblock, judged against the exact base alone.
    fn p0(mut self) -> Vec<RecoveryAction> {
        let Some(member) = self.view.members.first() else {
            return self.hold();
        };
        let entry = member.entry_id.clone();
        let mut red_by_lane: BTreeMap<LaneRef, Identities> = BTreeMap::new();
        for identity in &self.view.red {
            red_by_lane
                .entry(LaneRef::of(identity))
                .or_default()
                .insert(identity.clone());
        }
        let refuse = |judge: Self, failures: Identities, why: &str| {
            let mut judge = judge;
            judge.out.push(RecoveryAction::Escalate {
                reason: format!("P0 unblock {entry} refused: {why}"),
                history: Vec::new(),
                breaker: false,
            });
            let verdict = RiskVerdict::NonTraining(NonTrainingReason::Unattributed);
            judge.convict(vec![(entry.clone(), failures, verdict)], Vec::new())
        };
        let mut owed = Vec::new();
        for (lane, failures) in &red_by_lane {
            match self.view.exact_base.get(lane) {
                None | Some(ExactBaseEvidence::Absent) => owed.push(lane.clone()),
                Some(ExactBaseEvidence::Unusable { reason }) => {
                    let why = format!("the base's {} evidence is unusable ({reason})", lane.suite);
                    return refuse(self, failures.clone(), &why);
                }
                Some(ExactBaseEvidence::Strict { failures: base, .. }) => {
                    let new: Identities = failures.difference(base).cloned().collect();
                    if !new.is_empty() {
                        return refuse(self, new, "it fails what the base does not");
                    }
                }
            }
        }
        if !owed.is_empty() {
            for lane in owed {
                self.out.push(RecoveryAction::RequestExactBase { lane });
            }
            return self.hold();
        }
        // Every red is inherited. It lands only when it fixes something the
        // base fails.
        let fixes = self.view.exact_base.iter().any(|(lane, evidence)| {
            let ExactBaseEvidence::Strict { failures: base, .. } = evidence else {
                return false;
            };
            let candidate = red_by_lane.get(lane).cloned().unwrap_or_default();
            !base.is_subset(&candidate)
        });
        if !fixes {
            let red = self.view.red.clone();
            return refuse(self, red, "it fixes nothing the base fails");
        }
        self.risk(
            &entry,
            RiskVerdict::NonTraining(NonTrainingReason::Unattributed),
        );
        self.out.push(RecoveryAction::Publish {
            tolerated: red_by_lane.into_keys().collect(),
        });
        self.out
    }
}

fn verdict_word(verdict: &ChildVerdict, signature: &Identities) -> &'static str {
    match verdict {
        verdict if reproduces(verdict, signature) => "red",
        ChildVerdict::Red(_) => "red otherwise",
        _ => "green",
    }
}

/// Which members' diffs a failure points into.
fn points_into(identity: &FailureIdentity, member: &RecoveryMember) -> bool {
    let diff = &member.diff;
    match &identity.kind {
        FailureKind::Compile {
            primary_span: Some(span),
            ..
        } => {
            let (file, line) = match span.rsplit_once(':') {
                Some((file, line)) => (file, line.parse::<u32>().ok()),
                None => (span.as_str(), None),
            };
            let same = |path: &str| path == file || path.ends_with(&format!("/{file}"));
            diff.paths.iter().any(|path| same(path))
                && line.is_none_or(|line| {
                    let hunks: Vec<&Hunk> = diff.hunks.iter().filter(|h| same(&h.path)).collect();
                    hunks.is_empty() || hunks.iter().any(|h| (h.start..=h.end).contains(&line))
                })
        }
        FailureKind::Compile { .. } => false,
        FailureKind::Test { id } => diff.paths.iter().any(|path| test_names(id, path)),
        FailureKind::Lint { id } | FailureKind::Audit { id } => {
            diff.paths.iter().any(|path| id.contains(path.as_str()))
        }
    }
}

/// Whether test `id` names `path`: it contains the path, or one of its
/// segments is the file's stem (the parent directory's name for a module
/// root such as `mod.rs` or `tests.rs`).
fn test_names(id: &str, path: &str) -> bool {
    if id.contains(path) {
        return true;
    }
    let mut parts = path.rsplit('/');
    let file = parts.next().unwrap_or(path);
    let stem = file.split('.').next().unwrap_or(file);
    let stem = match stem {
        "mod" | "lib" | "main" | "tests" | "index" => match parts.next() {
            Some(dir) => dir,
            None => return false,
        },
        stem => stem,
    };
    !stem.is_empty()
        && id
            .split([':', '/', '.', ' '])
            .any(|segment| segment == stem)
}

/// The members each failure points into.
pub fn attribute(members: &[RecoveryMember], failures: &Identities) -> Vec<Suspect> {
    members
        .iter()
        .filter_map(|member| {
            let matched: Vec<FailureIdentity> = failures
                .iter()
                .filter(|identity| points_into(identity, member))
                .cloned()
                .collect();
            (!matched.is_empty()).then(|| Suspect {
                entry_id: member.entry_id.clone(),
                matched,
            })
        })
        .collect()
}

/// The incident signature of a failure set: its canonical JSON, sorted.
pub fn signature(failures: &Identities) -> String {
    serde_json::to_string(&failures.iter().collect::<Vec<_>>())
        .expect("failure identities serialize")
}

/// The next recovery actions for a red batch.
pub fn step(view: &RecoveryView, policy: &RecoveryPolicy) -> Vec<RecoveryAction> {
    let judge = Judge {
        view,
        policy,
        out: Vec::new(),
    };
    if view.purpose == BatchPurpose::MainRedFix {
        return judge.p0();
    }
    // Rule 1: failures the exact base already shows are inherited.
    let mut fresh = Identities::new();
    let mut owed = BTreeSet::new();
    for identity in &view.red {
        let lane = LaneRef::of(identity);
        match view.exact_base.get(&lane) {
            Some(ExactBaseEvidence::Strict { failures, .. }) if failures.contains(identity) => {}
            None | Some(ExactBaseEvidence::Absent) => {
                owed.insert(lane);
                fresh.insert(identity.clone());
            }
            Some(_) => {
                fresh.insert(identity.clone());
            }
        }
    }
    let decided: Identities = fresh
        .iter()
        .filter(|identity| !owed.contains(&LaneRef::of(identity)))
        .cloned()
        .collect();
    let mut judge = judge;
    if decided.is_empty() && !owed.is_empty() {
        for lane in owed {
            judge.out.push(RecoveryAction::RequestExactBase { lane });
        }
        return judge.hold();
    }
    if fresh.is_empty() {
        let all = judge.all_ids();
        for entry in &all {
            judge.risk(
                entry,
                RiskVerdict::NonTraining(NonTrainingReason::Unattributed),
            );
        }
        judge.out.push(RecoveryAction::Settle(Settlement {
            unresolved_interaction: false,
            ejected: Vec::new(),
            wait: Some(EntryWait::BaseRed),
            wait_base: Some(view.base_sha.clone()),
            reason: "base_red".into(),
        }));
        return judge.out;
    }
    // Rule 2: a batch of one is its own witness.
    if let [only] = view.members.as_slice() {
        let lanes = lanes_of(&fresh);
        let verdict = RiskVerdict::SoloSuite {
            passed: false,
            exact_base_verified: judge.strict_everywhere(&lanes),
            failures: fresh.clone(),
        };
        return judge.convict(vec![(only.entry_id.clone(), fresh, verdict)], Vec::new());
    }
    // Rules 3 to 5: attribution.
    let suspects = attribute(&view.members, &fresh);
    judge
        .out
        .push(RecoveryAction::SetSuspects(suspects.clone()));
    let attributed_once = fresh.iter().all(|identity| {
        suspects
            .iter()
            .filter(|suspect| suspect.matched.contains(identity))
            .count()
            == 1
    });
    match suspects.as_slice() {
        [one] if attributed_once => judge.suspect(&one.entry_id, &fresh),
        [_, _, ..] if attributed_once => judge.suspects(&suspects),
        _ => judge.bisect(&fresh),
    }
}

#[cfg(test)]
mod tests;
