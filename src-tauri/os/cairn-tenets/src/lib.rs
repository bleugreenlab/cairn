mod cascade;
pub mod evidence;
pub mod launch;
mod policy;
mod read;
mod retire;
mod revisions;
mod ruling_import;
mod structure;
mod tree;
mod verdict;
mod write;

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
                node: format!("cairn://p/prj/t/{name}"),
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

    #[doc(hidden)]
    pub fn remote_appearance(principal: PrincipalRef) -> AppearanceSnapshot {
        use cairn_common::identity::{
            Address, AppearanceEvidence, AppearanceTransport, CredentialRef, KeyBacking,
            KeyBackingEvidence, VerificationRecord,
        };

        let verification = VerificationRecord::enrolled_device_credential(
            "test-enrollment".into(),
            "2".into(),
            CredentialRef::new("remote-client:test-enrollment").unwrap(),
            KeyBackingEvidence::new(KeyBacking::OsBacked, KeyBacking::OsBacked),
            10,
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::RemoteClient,
            Address::Device {
                enrollment_id: "test-enrollment".into(),
            },
            verification,
            10,
            None,
        )
        .unwrap();
        AppearanceSnapshot::new(principal, evidence, Vec::new(), None).unwrap()
    }

    pub fn by(verdict: Verdict, principal: PrincipalRef) -> Answer {
        at_revision(verdict, principal, 1)
    }

    pub fn at_revision(verdict: Verdict, principal: PrincipalRef, revision: i64) -> Answer {
        Answer {
            verdict,
            comment: None,
            principal,
            appearance: None,
            revision,
        }
    }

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
        recipients: std::sync::Arc<dyn RecipientHost>,
        number: i64,
        answer: Answer,
    ) -> Result<Answered, String> {
        super::answer(
            db,
            recipients,
            &CapturingEmitter::new(),
            20,
            PROJECT,
            number,
            answer,
        )
        .await
    }

    pub async fn view(db: &LocalDb, number: i64) -> TenetView {
        get(db, PROJECT, number).await.unwrap().unwrap()
    }

    pub const NOV_3: i64 = 1_793_707_200;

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

    pub async fn judged_tenet(
        name: &str,
        recipients: std::sync::Arc<dyn RecipientHost>,
    ) -> LocalDb {
        let db = fixture(name).await;
        let tenet = propose_ok(
            &db,
            &design(),
            proposal("If the repo opens, the mirror guard retires."),
        )
        .await;
        answer_with(&db, recipients, tenet.number, by(Verdict::Yes, human()))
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

use cairn_attention::runtime::RecipientHost;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use serde::{Deserialize, Serialize};

use cairn_core_base::services::EventEmitter;

pub use policy::{
    load_policy, operator_only_policy_refusal, release_label, set_release, TenetPolicy,
    TenetRelease, OPERATOR_ONLY_POLICY_REFUSAL, RATIFIED_REFUSAL,
};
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
    fold_approved_passages, for_thread, get, list, list_counted, pending_count,
    proposing_thread_id, resolve_number, rows_by_ids, status_filter, thread_for_home,
    AddedSupersession, EvidenceDismissal, TenetEvidence, TenetFilter, TenetGate, TenetView,
};
pub use read::{lookup_conn, TenetLookup};
pub use retire::{propose_retirement, retired_at_conn};
pub use revisions::{
    amend, non_proposer_refusal as amend_non_proposer_refusal, revision_diff, Amended, Amendment,
    RevisionState, TenetRevision, AMEND_KEYS, MAX_REASON_CHARS,
};
pub use ruling_import::{import_database, import_thread_rulings, ImportReport, ProjectImport};
pub use structure::{
    governs_matches, has_structure_keys, parse_structure, restructure, Boundary, Governs,
    GovernsKind, Restructure, Restructured, RowStructure, Structure, STRUCTURE_KEYS,
};
pub use tree::{
    tree, AncestorRef, BoundaryLink, CascadeImpact, Placement, SubtreeReview, TenetNode,
    TenetPlace, TenetRef, TenetTree, TenetTreeFields, TreeParent,
};
pub use verdict::ensure_decision_comment;
pub use write::{
    add_supersedes, add_supersedes_waking, answer, propose, propose_structured, withdraw, Answer,
    Answered, Proposal, Proposer, Withdrawal,
};
pub use write::{allocate_number_conn, insert_conn, NewTenet};
#[doc(hidden)]
pub use write::{release_deleted_thread_conn, ReleasedTenets};

pub const TABLE: &str = "tenets";

pub const TENET_GATE_FACT: &str = "tenet_verdict";

pub const MAX_STATEMENT_CHARS: usize = 250;

pub const MAX_RATIONALE_CHARS: usize = 32 * 1024;

pub const OVER_LENGTH_REFUSAL: &str = "a tenet statement is one sentence the operator answers at a glance (≤250 chars); put the reasoning, rejected alternatives, and provenance links in `rationale`";

pub const RATIONALE_OVER_LENGTH_REFUSAL: &str = "a tenet's rationale is the argument behind it, not an attached document; this one is past the 32768-character bound, which exists only to stop a runaway payload";

pub const AGENT_VERDICT_REFUSAL: &str =
    "verdicts belong to the operator: a tenet is answered in the desktop app, from the proposing thread's Tenets facet, the proposal's card in the chat, or the project Tenets tab, never by an agent";

pub fn retired_proposal_shape_refusal(prefix: &str) -> String {
    format!(
        "a tenet is one statement the operator answers yes or no: send {prefix}statement, \
         \"this is how we do things\", in place of `question` and `options`, which are retired. \
         Alternatives you ruled out belong in {prefix}rationale."
    )
}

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

pub fn unknown_keys_refusal(keys: &[String]) -> String {
    format!(
        "a tenet patch takes no {}: amend a tenet with {}, or send {{withdraw:true}}, {{retire:true, reason}} or {{dismiss:{{source, reason}}}}",
        keys.iter()
            .map(|key| format!("`{key}`"))
            .collect::<Vec<_>>()
            .join(", "),
        revisions::AMEND_KEYS
    )
}

pub const ERRATUM_REFUSAL: &str = "errata are amendments now: append the correction to the rationale with `{addition: \"...\", reason: \"...\"}`, which keeps every earlier revision readable";

pub const WHOLE_TENET_REFUSAL: &str = "a tenet is not replaced or deleted: amend it with a patch carrying `reason` and any of `statement`, `rationale` or `addition`, withdraw a pending proposal with `{withdraw:true}`, propose a successor with `supersedes` when a different rule replaces it, or ask the operator to end an approved one that nothing replaces with `{retire:true, reason}`";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TenetStatus {
    Proposed,
    Approved,
    Declined,
    Withdrawn,
    Superseded,
    Retired,
}

impl TenetStatus {
    pub const ALL: [TenetStatus; 6] = [
        TenetStatus::Proposed,
        TenetStatus::Approved,
        TenetStatus::Declined,
        TenetStatus::Withdrawn,
        TenetStatus::Superseded,
        TenetStatus::Retired,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            TenetStatus::Proposed => "proposed",
            TenetStatus::Approved => "approved",
            TenetStatus::Declined => "declined",
            TenetStatus::Withdrawn => "withdrawn",
            TenetStatus::Superseded => "superseded",
            TenetStatus::Retired => "retired",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|status| status.as_str() == value)
    }

    pub fn has_verdict(self) -> bool {
        matches!(
            self,
            TenetStatus::Approved
                | TenetStatus::Declined
                | TenetStatus::Superseded
                | TenetStatus::Retired
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TenetOrigin {
    #[serde(rename = "filing-gate")]
    FilingGate,
    #[serde(rename = "standing")]
    Standing,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AnswerSource {
    Principal,
    Device,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Yes,
    No,
    YourCall,
}

impl Verdict {
    pub const ALL: [Verdict; 3] = [Verdict::Yes, Verdict::No, Verdict::YourCall];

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

    pub fn status(self) -> TenetStatus {
        match self {
            Verdict::Yes | Verdict::YourCall => TenetStatus::Approved,
            Verdict::No => TenetStatus::Declined,
        }
    }

    pub fn from_value(value: &serde_json::Value) -> Result<Self, String> {
        value
            .as_str()
            .and_then(|text| Self::parse(text.trim()))
            .ok_or_else(|| "verdict must be \"yes\", \"no\", or \"your_call\"".to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetRow {
    pub id: String,
    pub project_id: String,
    pub number: i64,
    pub proposing_thread_id: String,
    pub slug: Option<String>,
    pub statement: String,
    pub rationale: Option<String>,
    pub status: TenetStatus,
    pub verdict: Option<Verdict>,
    pub comment: Option<String>,
    pub answered_by: Option<PrincipalRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub answer_appearance: Option<AppearanceSnapshot>,
    pub answer_source: Option<AnswerSource>,
    pub answered_at: Option<i64>,
    pub supersedes: Vec<i64>,
    pub revision: i64,
    pub answered_revision: Option<i64>,
    pub origin: TenetOrigin,
    pub legacy: Option<serde_json::Value>,
    pub contradiction_alerted_at: Option<i64>,
    pub proposer: PrincipalRef,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(skip)]
    pub structure: RowStructure,
}

pub trait TenetHost: Send + Sync {
    fn now(&self) -> i64;
    fn emitter(&self) -> &dyn EventEmitter;
    fn recipients(&self) -> std::sync::Arc<dyn RecipientHost>;
    fn nudge(&self, job_id: &str) -> Result<(), String>;
}

pub fn rouse(host: &dyn TenetHost, sessions: &[String]) {
    for session in sessions {
        if let Err(error) = host.nudge(session) {
            tracing::warn!(%error, "a tenet change is queued for {session}, but rousing it failed");
        }
    }
}

pub async fn answer_and_wake(
    host: &dyn TenetHost,
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    number: i64,
    verdict: Answer,
) -> Result<Answered, String> {
    let answered = answer(
        db,
        host.recipients(),
        host.emitter(),
        host.now(),
        project_id,
        number,
        verdict,
    )
    .await?;
    if let Some(session) = answered.wake.as_deref() {
        if let Err(error) = host.nudge(session) {
            tracing::warn!(%error, "tenet #{number}'s verdict is queued, but rousing its thread failed");
        }
    }
    rouse(host, answered.requester_wake.as_slice());
    rouse(host, &answered.cascade_wakes);
    Ok(answered)
}

pub fn emit_changed(emitter: &dyn EventEmitter, project_id: &str, action: &str) {
    if let Err(error) = emitter.emit(
        "db-change",
        serde_json::json!({"table": TABLE, "projectId": project_id, "action": action}),
    ) {
        tracing::warn!(%error, "failed to emit tenets db-change notification");
    }
}

pub fn tenet_uri(project_key: &str, number: i64) -> String {
    cairn_uri::build_project_tenet_uri(project_key, &number.to_string())
}

pub fn parse_tenet_uri(raw: &str) -> Result<(String, i64), String> {
    match cairn_uri::parse_uri(raw.trim()) {
        Some(cairn_uri::CairnResource::ProjectTenet { project, key }) => key
            .parse::<i64>()
            .ok()
            .filter(|number| *number > 0)
            .map(|number| (project, number))
            .ok_or_else(|| {
                format!("tenet '{raw}' must name a tenet by number, like cairn://p/CAIRN/tenets/12")
            }),
        _ => Err(format!(
            "tenet '{raw}' is not a tenet URI like cairn://p/CAIRN/tenets/12"
        )),
    }
}

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}
