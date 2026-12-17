//! Tenets: the human checkpoint for threads.
//!
//! A thread proposes a statement of how the project does things, and the
//! operator answers `yes`, `no`, or `your_call`. `your_call` approves exactly
//! as `yes` does; it is kept apart because it records that the operator simply
//! trusted the thread, which calibrates how far a thread is trusted.
//!
//! The statement is the one sentence the operator answers at a glance. What a
//! decision rests on (why, the alternatives ruled out, and where it was
//! argued) goes in the optional rationale beneath it, so a yes records the
//! rejection without burying the line the verdict is given on.
//!
//! A tenet is amended in place by its proposing thread (`revisions`): every
//! change is a numbered revision, the earlier ones stay readable, and a
//! reworded statement on an approved tenet goes to the operator on the same
//! number, with the approved wording in force until he answers. The status
//! transitions are the proposing thread withdrawing an unanswered proposal,
//! the operator answering one, and a later approved tenet superseding earlier
//! approved ones: a different rule replacing this one is a successor, which
//! names every tenet it ends in `supersedes`; when it missed one, the operator
//! may add it to the approved successor (`add_supersedes`). The proposing
//! thread may also dismiss an evidence row that misreads the work
//! (`evidence::dismissal`), which records its judgment beside the row and
//! leaves the tenet itself untouched.
//!
//! This module is the only writer of the `tenets` table. Every write emits a
//! `db-change` for `tenets` and, when it can change what a held execution's
//! gate reads, nudges the gate sweep.

pub mod evidence;
mod policy;
mod read;
mod revisions;
mod ruling_import;
mod verdict;
mod write;

#[cfg(test)]
mod tests;

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    use cairn_common::identity::PrincipalRef;
    use cairn_core_base::services::testing::CapturingEmitter;
    use cairn_core_base::storage::LocalDb;

    pub const PROJECT: &str = "p";

    pub const DESIGN: &str = "t-design";

    pub async fn fixture(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t-design', 'p', 'design', 'active', 'none', 1, 1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t-channels', 'p', 'channels', 'active', 'none', 1, 1);
             INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment)
               VALUES ('j-design', 't-design', 'p', 'thread', 'thread', 'running', 1, 1, 'thread');
             INSERT INTO jobs (id, thread_id, parent_job_id, project_id, node_name, status, created_at, updated_at, uri_segment)
               VALUES ('j-design-task', 't-design', 'j-design', 'p', 'Explore', 'running', 1, 1, 'explore');
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i', 'p', 7, 'T', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e', 'build', 'i', 'p', 'running', 1, 1);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
               VALUES ('j-builder', 'e', 'i', 'p', 'Builder', 'running', 1, 1, 'builder');",
        )
        .await
        .unwrap();
        db
    }

    pub fn proposer(thread_id: &str, name: &str) -> Proposer {
        Proposer {
            project_id: PROJECT.into(),
            thread_id: thread_id.into(),
            principal: PrincipalRef::Agent {
                node: format!("cairn://p/prj/{name}"),
                run_id: Some("run-1".into()),
            },
        }
    }

    pub fn design() -> Proposer {
        proposer(DESIGN, "design")
    }

    pub fn proposal(statement: &str) -> Proposal {
        Proposal {
            statement: statement.into(),
            rationale: None,
            supersedes: Vec::new(),
            origin: TenetOrigin::Standing,
        }
    }

    pub fn human() -> PrincipalRef {
        PrincipalRef::Human {
            issuer: "https://auth.example".into(),
            subject: "alice".into(),
            organization: None,
        }
    }

    /// An answer to revision 1, the proposal as made.
    pub fn by(verdict: Verdict, principal: PrincipalRef) -> Answer {
        at_revision(verdict, principal, 1)
    }

    pub fn at_revision(verdict: Verdict, principal: PrincipalRef, revision: i64) -> Answer {
        Answer {
            verdict,
            comment: None,
            principal,
            revision,
        }
    }

    /// Amend tenet `number` as `thread`.
    pub async fn amend_as(
        db: &LocalDb,
        number: i64,
        thread: &str,
        amendment: Amendment,
    ) -> Result<Amended, String> {
        super::amend(
            db,
            &CapturingEmitter::new(),
            30,
            PROJECT,
            number,
            thread,
            &design().principal,
            amendment,
        )
        .await
    }

    pub fn reworded(statement: &str, reason: &str) -> Amendment {
        Amendment {
            statement: Some(statement.into()),
            reason: reason.into(),
            ..Amendment::default()
        }
    }

    pub fn added(addition: &str, reason: &str) -> Amendment {
        Amendment {
            addition: Some(addition.into()),
            reason: reason.into(),
            ..Amendment::default()
        }
    }

    pub async fn propose_ok(db: &LocalDb, who: &Proposer, proposal: Proposal) -> TenetRow {
        propose(db, &CapturingEmitter::new(), 10, who, proposal)
            .await
            .unwrap()
    }

    pub async fn answer_with(
        db: &LocalDb,
        number: i64,
        answer: Answer,
    ) -> Result<Answered, String> {
        super::answer(db, &CapturingEmitter::new(), 20, PROJECT, number, answer).await
    }

    pub async fn view(db: &LocalDb, number: i64) -> TenetView {
        get(db, PROJECT, number).await.unwrap().unwrap()
    }

    /// 2026-11-03 12:00 UTC.
    pub const NOV_3: i64 = 1_793_707_200;

    /// Record `sign` evidence on tenet `number` from `source`, as the judge does.
    pub async fn judged(db: &LocalDb, number: i64, source: &str, sign: &str, confidence: f64) {
        let tenet_id = view(db, number).await.row.id;
        let event = format!("event-{source}");
        db.execute(
            "INSERT INTO tenet_evidence_events (id, project_id, source_uri, source_kind, dedupe_key,
                 owner_device_id, text, state, created_at)
             VALUES (?1, 'p', ?2, 'issue_resolution', ?1, 'device', 'work', 'done', 1)",
            cairn_db::turso::params![event.as_str(), source],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO tenet_evidence (id, project_id, tenet_id, event_id, source_uri, sign,
                 confidence, measured_by, model, owner_device_id, evaluated_at)
             VALUES (?1, 'p', ?2, ?3, ?4, ?5, ?6, 'native', 'm', 'device', ?7)",
            cairn_db::turso::params![
                format!("evidence-{source}"),
                tenet_id.as_str(),
                event.as_str(),
                source,
                sign,
                confidence,
                NOV_3
            ],
        )
        .await
        .unwrap();
    }

    /// An approved #1 with two contradictions and one support.
    pub async fn judged_tenet(name: &str) -> LocalDb {
        let db = fixture(name).await;
        let tenet = propose_ok(
            &db,
            &design(),
            proposal("If the repo opens, the mirror guard retires."),
        )
        .await;
        answer_with(&db, tenet.number, by(Verdict::Yes, human()))
            .await
            .unwrap();
        judged(&db, 1, "cairn://p/prj/5314", "contradicts", 0.71).await;
        judged(&db, 1, "cairn://p/prj/5984", "contradicts", 0.70).await;
        judged(&db, 1, "cairn://p/prj/4801", "supports", 0.9).await;
        db
    }

    pub async fn dismiss_as(
        db: &LocalDb,
        number: i64,
        thread: &str,
        source: &str,
        reason: &str,
    ) -> Result<evidence::Dismissed, String> {
        evidence::dismiss(
            db,
            &CapturingEmitter::new(),
            NOV_3,
            PROJECT,
            number,
            thread,
            evidence::Dismissal {
                source_uri: source.into(),
                reason: reason.into(),
            },
        )
        .await
    }
}

use cairn_common::identity::PrincipalRef;
use serde::{Deserialize, Serialize};

use cairn_core_base::services::EventEmitter;

pub use policy::{
    load_policy, operator_only_policy_refusal, release_label, set_release, TenetPolicy,
    TenetRelease, OPERATOR_ONLY_POLICY_REFUSAL, RATIFIED_REFUSAL,
};
/// Whether the thread `acting` may take a proposing-thread act (withdraw,
/// dismiss, amend) on a tenet `proposing` proposed: the same decision a
/// read's affordance makes when it moves those acts out of a reader's list,
/// so what a read offers and what a write allows cannot drift.
pub(crate) fn proposer_may_act(proposing: &str, acting: &str) -> bool {
    use cairn_common::read::{ActionAuthority, ActionFacts, ReadCaller};
    !ActionAuthority::ProposingThread.closed_to(
        &ReadCaller {
            is_agent: true,
            acting_thread: Some(acting.to_string()),
        },
        &ActionFacts {
            proposing_thread: Some(proposing.to_string()),
        },
    )
}

pub use read::{
    for_thread, get, list, list_counted, pending_count, proposing_thread_id, resolve_number,
    rows_by_ids, status_filter, thread_for_home, AddedSupersession, EvidenceDismissal,
    TenetEvidence, TenetFilter, TenetGate, TenetView,
};
pub(crate) use read::{lookup_conn, TenetLookup};
pub use revisions::{
    amend, non_proposer_refusal as amend_non_proposer_refusal, revision_diff, Amended, Amendment,
    RevisionState, TenetRevision, AMEND_KEYS, MAX_REASON_CHARS,
};
pub use ruling_import::{import_database, import_thread_rulings, ImportReport, ProjectImport};
pub(crate) use verdict::ensure_decision_comment;
pub use write::{
    add_supersedes, answer, propose, withdraw, Answer, Answered, Proposal, Proposer, Withdrawal,
};
pub use write::{allocate_number_conn, insert_conn, NewTenet};
pub(crate) use write::{release_deleted_thread_conn, ReleasedTenets};

/// The table this module owns, as `db-change` names it.
pub const TABLE: &str = "tenets";

/// The gate fact that names a tenet in `execution_gates.predicate_json`, as
/// `{fact: "tenet_verdict", tenet: <canonical tenet URI>, ...}`. The read
/// projection's `gates` field finds executions through it.
pub const TENET_GATE_FACT: &str = "tenet_verdict";

/// The ceiling on a proposal's statement, in characters: one sentence the
/// operator answers at a glance. A precise sentence naming Cairn things by
/// their real names (a URI shape, a package, a verb) runs to about 250; a
/// paragraph starts near 300, so this refuses the paragraph, not the names.
/// The contract's `statement` note and the thread agent prompt state the same
/// number, pinned by a test.
pub const MAX_STATEMENT_CHARS: usize = 250;

/// An abuse bound on a proposal's rationale, in characters, not a prose limit:
/// the rationale is where the argument behind a tenet survives whole, and it is
/// as long as that argument needs. The glance surfaces collapse it; storage
/// does not cut it. The bound exists because the rationale is copied whole into
/// the verdict message and every released issue's approval comment, so a
/// runaway payload (a pasted file) would multiply.
pub const MAX_RATIONALE_CHARS: usize = 32 * 1024;

pub const OVER_LENGTH_REFUSAL: &str = "a tenet statement is one sentence the operator answers at a glance (≤250 chars); put the reasoning, rejected alternatives, and provenance links in `rationale`";

pub const RATIONALE_OVER_LENGTH_REFUSAL: &str = "a tenet's rationale is the argument behind it, not an attached document; this one is past the 32768-character bound, which exists only to stop a runaway payload";

/// Why an agent cannot record a verdict, and where the operator records one.
pub const AGENT_VERDICT_REFUSAL: &str =
    "verdicts belong to the operator: a tenet is answered in the desktop app, from the proposing thread's Tenets facet, the proposal's card in the chat, or the project Tenets tab, never by an agent";

/// The refusal for a proposal in the retired question-with-options shape,
/// with `prefix` naming where the proposal sits in the payload (`payload.`).
pub fn retired_proposal_shape_refusal(prefix: &str) -> String {
    format!(
        "a tenet is one statement the operator answers yes or no: send {prefix}statement, \
         \"this is how we do things\", in place of `question` and `options`, which are retired. \
         Alternatives you ruled out belong in {prefix}rationale."
    )
}

/// The refusal for a filing (an executions-collection append, or the
/// `execution` block of an issue create, at `prefix`) that carries `proposal`
/// or `tenet`. A filing neither proposes nor names a tenet: proposing is the
/// tenets collection's append, and a filing holds on a tenet only through a
/// `tenet_verdict` clause in its own `after`. `None` when neither key is there.
pub fn filing_tenet_keys_refusal(
    object: Option<&serde_json::Value>,
    prefix: &str,
) -> Option<String> {
    let map = object?.as_object()?;
    let named: Vec<String> = ["proposal", "tenet"]
        .into_iter()
        .filter(|key| map.contains_key(*key))
        .map(|key| format!("`{prefix}{key}`"))
        .collect();
    if named.is_empty() {
        return None;
    }
    Some(format!(
        "Unknown payload key(s): {}. A filing neither proposes nor names a tenet: propose one \
         with an append to cairn://p/PROJECT/tenets, and to hold this filing on its verdict, \
         name it in `{prefix}after` as {{fact:\"tenet_verdict\", \
         tenet:\"cairn://p/PROJECT/tenets/N\", outcome:\"answered\"}}.",
        named.join(", ")
    ))
}

/// The refusal for a tenet write that is neither an act nor an amendment:
/// `keys` are the payload keys a tenet takes no part of.
pub fn unknown_keys_refusal(keys: &[String]) -> String {
    format!(
        "a tenet patch takes no {}: amend a tenet with {}, or send {{withdraw:true}} or {{dismiss:{{source, reason}}}}",
        keys.iter()
            .map(|key| format!("`{key}`"))
            .collect::<Vec<_>>()
            .join(", "),
        revisions::AMEND_KEYS
    )
}

/// The refusal for the retired `erratum` key: a correction to the rationale
/// is an amendment.
pub const ERRATUM_REFUSAL: &str = "errata are amendments now: append the correction to the rationale with `{addition: \"...\", reason: \"...\"}`, which keeps every earlier revision readable";

/// The refusal for replacing or deleting a tenet whole.
pub const WHOLE_TENET_REFUSAL: &str = "a tenet is not replaced or deleted: amend it with a patch carrying `reason` and any of `statement`, `rationale` or `addition`, withdraw a pending proposal with `{withdraw:true}`, or propose a successor with `supersedes` when a different rule replaces it";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TenetStatus {
    Proposed,
    Approved,
    Declined,
    Withdrawn,
    Superseded,
}

impl TenetStatus {
    pub const ALL: [TenetStatus; 5] = [
        TenetStatus::Proposed,
        TenetStatus::Approved,
        TenetStatus::Declined,
        TenetStatus::Withdrawn,
        TenetStatus::Superseded,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            TenetStatus::Proposed => "proposed",
            TenetStatus::Approved => "approved",
            TenetStatus::Declined => "declined",
            TenetStatus::Withdrawn => "withdrawn",
            TenetStatus::Superseded => "superseded",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|status| status.as_str() == value)
    }

    /// Whether the operator has answered this tenet. A superseded tenet was
    /// approved before its successor was, so it keeps its verdict.
    pub fn has_verdict(self) -> bool {
        matches!(
            self,
            TenetStatus::Approved | TenetStatus::Declined | TenetStatus::Superseded
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TenetOrigin {
    /// Proposed by a filing's own `proposal` key, which no filing takes any
    /// more. Nothing produces this origin now; it stays so existing rows read.
    #[serde(rename = "filing-gate")]
    FilingGate,
    /// Proposed on its own through the tenets collection.
    #[serde(rename = "standing")]
    Standing,
    /// Imported from a thread's pre-tenet rulings.
    #[serde(rename = "migrated-ruling")]
    MigratedRuling,
}

impl TenetOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            TenetOrigin::FilingGate => "filing-gate",
            TenetOrigin::Standing => "standing",
            TenetOrigin::MigratedRuling => "migrated-ruling",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        [
            TenetOrigin::FilingGate,
            TenetOrigin::Standing,
            TenetOrigin::MigratedRuling,
        ]
        .into_iter()
        .find(|origin| origin.as_str() == value)
    }
}

/// How a verdict was attributed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AnswerSource {
    /// A signed-in person, recorded as their Human principal.
    Principal,
    /// The desktop with no signed-in person, recorded as this machine's
    /// device identity.
    Device,
    /// A ruling imported with its verdict already given.
    Migrated,
}

impl AnswerSource {
    pub fn as_str(self) -> &'static str {
        match self {
            AnswerSource::Principal => "principal",
            AnswerSource::Device => "device",
            AnswerSource::Migrated => "migrated",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        [
            AnswerSource::Principal,
            AnswerSource::Device,
            AnswerSource::Migrated,
        ]
        .into_iter()
        .find(|source| source.as_str() == value)
    }

    /// Which source an answering principal records as. Only the operator
    /// answers: a signed-in person, or the desktop's own device identity.
    pub fn for_answerer(principal: &PrincipalRef) -> Result<Self, String> {
        match principal {
            PrincipalRef::Human { .. } => Ok(AnswerSource::Principal),
            PrincipalRef::Machine { .. } => Ok(AnswerSource::Device),
            PrincipalRef::Agent { .. } | PrincipalRef::External { .. } => {
                Err(AGENT_VERDICT_REFUSAL.to_string())
            }
        }
    }
}

/// The operator's answer to a proposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// This is how we do things: the tenet is approved.
    Yes,
    /// It is not: the tenet is declined.
    No,
    /// Approved on the thread's judgment rather than the operator's own.
    YourCall,
}

impl Verdict {
    pub const ALL: [Verdict; 3] = [Verdict::Yes, Verdict::No, Verdict::YourCall];

    /// The stored `verdict` column, and how every payload spells it.
    pub fn as_str(self) -> &'static str {
        match self {
            Verdict::Yes => "yes",
            Verdict::No => "no",
            Verdict::YourCall => "your_call",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|verdict| verdict.as_str() == value)
    }

    /// The status this verdict gives a proposal.
    pub fn status(self) -> TenetStatus {
        match self {
            Verdict::Yes | Verdict::YourCall => TenetStatus::Approved,
            Verdict::No => TenetStatus::Declined,
        }
    }

    /// A verdict as a payload spells it: `"yes"`, `"no"`, or `"your_call"`.
    pub fn from_value(value: &serde_json::Value) -> Result<Self, String> {
        value
            .as_str()
            .and_then(|text| Self::parse(text.trim()))
            .ok_or_else(|| "verdict must be \"yes\", \"no\", or \"your_call\"".to_string())
    }
}

/// One stored tenet, exactly as persisted.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetRow {
    pub id: String,
    pub project_id: String,
    pub number: i64,
    pub proposing_thread_id: String,
    pub slug: Option<String>,
    /// What the tenet says: how the project does things, in one sentence.
    pub statement: String,
    /// Why, the alternatives ruled out, and where it was argued, for every
    /// origin: a migrated ruling's rationale lives here too. `None` on a tenet
    /// proposed without one, on a proposal that predates the field, and on a
    /// ruling that recorded none.
    pub rationale: Option<String>,
    pub status: TenetStatus,
    pub verdict: Option<Verdict>,
    pub comment: Option<String>,
    pub answered_by: Option<PrincipalRef>,
    pub answer_source: Option<AnswerSource>,
    pub answered_at: Option<i64>,
    /// The tenets this one replaces, ascending: one `tenet_supersessions` row
    /// each, in effect once this tenet is approved.
    pub supersedes: Vec<i64>,
    /// The revision in force: 1 until the proposing thread amends the tenet.
    pub revision: i64,
    /// The revision the operator's verdict answered.
    pub answered_revision: Option<i64>,
    pub origin: TenetOrigin,
    /// A migrated ruling's import record: its provenance and the `legacy_key`
    /// the import is idempotent by. Rulings imported before their rationale
    /// had a column also carry a copy of it here, which nothing reads.
    pub legacy: Option<serde_json::Value>,
    pub contradiction_alerted_at: Option<i64>,
    pub proposer: PrincipalRef,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Record the operator's verdict ([`answer`]) and rouse the proposing thread
/// the verdict was delivered to. This is the operator's answering act for any
/// caller holding an orchestrator.
pub async fn answer_and_wake(
    orch: &crate::orchestrator::Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    number: i64,
    verdict: Answer,
) -> Result<Answered, String> {
    let answered = answer(
        db,
        orch.services.emitter.as_ref(),
        orch.services.clock.now(),
        project_id,
        number,
        verdict,
    )
    .await?;
    // The answer's own transaction announced the thread rollup it cleared
    // (`stored_status::notifications::tenet_closed`).
    if let Some(session) = answered.wake.as_deref() {
        if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
            orch,
            session,
            crate::messages::queued::DeliveryUrgency::Steer,
        ) {
            tracing::warn!(%error, "tenet #{number}'s verdict is queued, but rousing its thread failed");
        }
    }
    Ok(answered)
}

/// Announce a change to the tenets table to the desktop.
///
/// The frame names its project because the thread status rollup reads this
/// table: a scoped frame rebuilds that one project's sidebar, where an unscoped
/// one would rebuild every project's.
pub fn emit_changed(emitter: &dyn EventEmitter, project_id: &str, action: &str) {
    if let Err(error) = emitter.emit(
        "db-change",
        serde_json::json!({"table": TABLE, "projectId": project_id, "action": action}),
    ) {
        tracing::warn!(%error, "failed to emit tenets db-change notification");
    }
}

/// The canonical address of tenet `number` in `project_key`.
pub fn tenet_uri(project_key: &str, number: i64) -> String {
    cairn_uri::build_project_tenet_uri(project_key, &number.to_string())
}
