//! The `after:` gate predicate vocabulary: the fact sources that answer "is
//! this predicate true *now*?" for a held execution.
//!
//! ## Level resolution, not event sourcing
//!
//! Every fact source here is LEVEL-RESOLVABLE. [`GateFact::resolve`] answers by
//! querying current state; it never consumes an event. A satisfying transition
//! only prompts a re-evaluation that the next scheduler tick would have done
//! anyway. This is the whole design: an event-sourced gate strands an execution
//! forever when an event drops — a restart between a commit and its dispatch, a
//! transition committed on a replica this host never observed, a merge that
//! happened while we were offline — and "silently never starts" is exactly the
//! outcome the asymmetric-release ruling forbids. Level resolution costs one
//! tick of latency in the worst case instead.
//!
//! ## Three outcomes, not a bool
//!
//! [`GateOutcome`] separates `Refuted` (the fact reached a value that
//! contradicts the clause) from `NoEvidence` (nothing has borne on it yet).
//! Collapsing them would make a gate that is *quiet* indistinguishable from a
//! gate that is merely unsatisfied, and a quiet gate is invisible.
//!
//! ## Clause objects are the only authoring form
//!
//! A predicate is a [`TriggerClause`] — the same `BTreeMap<String, Value>` that
//! routes and thread definition graphs use — discriminated by its `fact` key.
//! The prose form ("after cairn/4724 merges") is [`GateFact::render`]'s output,
//! a RENDERING, not a grammar. Two predicate languages over one fact space
//! drift; this is ruled, not preferred.
//!
//! ## Extending it
//!
//! Because the clause is opaque and discriminated by `fact`, a new fact becomes
//! expressible by registering one [`GateFact`] with [`GateVocabulary::register`]
//! — no schema change, no migration of stored predicates. The `decision` and
//! `discussion` arms are deliberately left OPEN rather than stubbed: until those
//! entities exist, an unknown fact is refused BY NAME so an author learns the
//! vocabulary from the refusal.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use cairn_common::adjustment::Adjustment;
use cairn_config::project_source::ConfigRevision;
use cairn_db::turso::params;
use serde_json::Value;

use crate::config::project_settings::ChecksContract;
use crate::execution::cache::{
    get_exact_check_observation, get_reusable_check_result, ReusableCheckLookup,
};
use crate::execution::check_identity::{
    verdict_environment_names, verdict_platforms, workspace_input_hash, workspace_inputs_reusable,
    CHECK_RESULT_SCHEMA_VERSION,
};
use crate::execution::check_parsers::ParsedCheckResult;
use crate::execution::checks::{
    check_platform_identity, check_result_key, check_toolchain_identity, is_base_relative,
    load_checks_contract_at_commit, ChangeBasis, CheckChange, CommitChecksContract,
};
use crate::execution::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot};
use crate::issues::relations::{canonicalize_issue_uri, resolve_issue_uri};
use crate::models::IssueStatus;
use crate::orchestrator::Orchestrator;
use crate::routes::{value_matches, FieldKind, TriggerClause};
use cairn_core_base::jj::JjEnv;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

/// A boxed, sendable future borrowing for `'a`: the object-safe return of an async trait method.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

pub(super) const GATE_CLAUSE_EXAMPLE: &str =
    r#"{"fact":"issue_resolution","issue":"cairn://p/PROJECT/N","resolution":"merged"}"#;

/// The terminal resolutions an issue can reach. An issue that has not reached
/// one of these bears no `issue_resolution` value at all, which is why an
/// omitted `resolution` field means "resolved, either way" rather than "any
/// status whatsoever".
pub(crate) const GATE_RESOLUTIONS: &[&str] = &["merged", "closed", "done"];
/// Pull-request states. `open` is not terminal; the other two are.
pub(crate) const GATE_PR_STATES: &[&str] = &["open", "merged", "closed"];
/// The verdicts a check observation can carry.
pub(crate) const GATE_VERDICTS: &[&str] = &["passed", "failed"];

/// What the evidence says about one gate predicate right now.
///
/// Only `Satisfied` latches. `Refuted` and `NoEvidence` are both "not yet", and
/// they are kept apart because they render differently: a gate nothing has
/// borne on is quiet, a gate with contrary evidence is answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateOutcome {
    Satisfied,
    Refuted,
    NoEvidence,
}

impl GateOutcome {
    /// The stored form, for a gate row's `last_outcome`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Satisfied => "satisfied",
            Self::Refuted => "refuted",
            Self::NoEvidence => "no_evidence",
        }
    }

    /// The evidence-state phrase a census appends to [`GateFact::render`]. One
    /// home for these strings so a held execution reads the same everywhere it
    /// is shown.
    pub fn evidence_phrase(self) -> &'static str {
        match self {
            Self::Satisfied => "satisfied",
            Self::Refuted => "evidence says no",
            Self::NoEvidence => "no verdict yet",
        }
    }
}

/// What a resolver may read. Carries the orchestrator rather than a bare
/// connection because `check_verdict` has to reach the gated ref's repository to
/// compute the check identity its verdict must match, and a fact source that
/// could not do that would have to be answered by a hand-rolled query instead.
pub struct GateContext<'a> {
    orch: &'a Orchestrator,
    now: i64,
}

impl<'a> GateContext<'a> {
    pub fn new(orch: &'a Orchestrator, now: i64) -> Self {
        Self { orch, now }
    }

    /// Unix seconds this resolution is being taken as of.
    pub fn now(&self) -> i64 {
        self.now
    }

    pub(crate) fn orch(&self) -> &Orchestrator {
        self.orch
    }

    /// The database that owns the project `issue_uri` names — the private DB
    /// for a local project, its replica for a team project.
    ///
    /// Evidence is routed by the CLAUSE's project, not by the database the held
    /// execution lives in: a gate may name an issue in any project, and a team
    /// issue's rows exist only in its replica. Reading the private DB for it
    /// would find nothing and foreclose a live issue as nonexistent.
    pub(crate) async fn db_for_issue(&self, issue_uri: &str) -> Arc<LocalDb> {
        match cairn_uri::parse_uri(issue_uri) {
            Some(cairn_uri::CairnResource::Issue { project, .. }) => {
                self.orch.db.for_project(&project).await
            }
            _ => self.orch.db.local.clone(),
        }
    }
}

/// One fact source in the gate vocabulary.
///
/// Every source implements the same five operations, and that uniformity is
/// what keeps the vocabulary cheap to extend: adding a fact is writing one impl,
/// not threading a new case through the sweep, the census, and the scheduler.
pub trait GateFact: Send + Sync + std::fmt::Debug {
    /// The `fact` key that discriminates this source's clauses.
    fn fact(&self) -> &'static str;

    /// Every field this source accepts, in declaration order. This is the ONE
    /// declaration: [`crate::routes::FactRegistry`] indexes gate sources from
    /// it, so the registry cannot describe a field the validator refuses.
    fn fields(&self) -> &'static [(&'static str, FieldKind)];

    /// A well-formed example of this source's clause.
    fn example(&self) -> TriggerClause;

    /// Authoring-time refusal: unknown field, unparseable URI, malformed
    /// timestamp, value outside a closed set. Field membership is checked for
    /// every source by [`validate_fields`]; an impl adds only its value checks.
    fn validate(&self, clause: &TriggerClause) -> Result<(), String>;

    /// Is this predicate true right now? Answered by query, never by an event.
    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>>;

    /// `Some(reason)` when no future event can satisfy this predicate.
    fn foreclosed<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>>;

    /// The census phrase, without an evidence-state suffix.
    fn render(&self, clause: &TriggerClause) -> String;

    /// When this predicate could next become true on its own. Only `clock`
    /// answers; the scheduler folds `min(next_due_at)` into its sleep bound so a
    /// `not-before` releases on time rather than up to a tick late.
    fn next_due_at(&self, _clause: &TriggerClause) -> Option<i64> {
        None
    }
}

/// The registered gate fact sources, in declaration order.
///
/// Order is load-bearing exactly once: an unknown-fact refusal names the known
/// vocabulary, and it should read in the order the vocabulary is documented
/// rather than in hash order.
#[derive(Debug, Clone)]
pub struct GateVocabulary {
    sources: Vec<Arc<dyn GateFact>>,
}

impl Default for GateVocabulary {
    fn default() -> Self {
        Self {
            sources: vec![
                Arc::new(IssueResolutionFact),
                Arc::new(PrStateFact),
                Arc::new(ArtifactConfirmedFact),
                Arc::new(CheckVerdictFact),
                Arc::new(ClockFact),
                Arc::new(TenetVerdictFact),
                Arc::new(RequestFact),
                Arc::new(CriterionFact),
            ],
        }
    }
}

impl GateVocabulary {
    /// Add a fact source, or replace a same-named one in place. Registering is
    /// the WHOLE cost of a new predicate: stored predicates are opaque JSON
    /// discriminated by `fact`, so nothing is migrated and no column changes.
    pub fn register(&mut self, fact: Arc<dyn GateFact>) {
        match self
            .sources
            .iter_mut()
            .find(|existing| existing.fact() == fact.fact())
        {
            Some(slot) => *slot = fact,
            None => self.sources.push(fact),
        }
    }

    pub fn sources(&self) -> &[Arc<dyn GateFact>] {
        &self.sources
    }

    /// The known fact names, in declaration order.
    pub fn fact_names(&self) -> Vec<&'static str> {
        self.sources.iter().map(|source| source.fact()).collect()
    }

    /// The source a clause names, or a refusal that names the whole vocabulary.
    ///
    /// The by-name refusal is the open extension point's user interface: until
    /// `decision` and `discussion` have entities to resolve against, an author
    /// who reaches for one learns what does exist instead of getting silence.
    pub fn source_for(&self, clause: &TriggerClause) -> Result<&Arc<dyn GateFact>, String> {
        let Some(fact) = clause.get("fact").and_then(Value::as_str) else {
            return Err(format!(
                "a gate predicate needs a 'fact' key naming one of: {}; e.g. {GATE_CLAUSE_EXAMPLE}",
                self.fact_names().join(", ")
            ));
        };
        self.sources
            .iter()
            .find(|source| source.fact() == fact)
            .ok_or_else(|| {
                format!(
                    "unknown gate fact '{fact}' \u{2014} known: {}",
                    self.fact_names().join(", ")
                )
            })
    }

    /// Validate a canonical clause without inventing values or dropping fields.
    pub fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        let source = self.source_for(clause)?;
        validate_fields(source.as_ref(), clause)?;
        source.validate(clause)
    }

    /// Normalize the unambiguous authoring spellings before validating. Record
    /// key moves even when the fact's validator subsequently refuses the value.
    pub(super) fn normalize(
        &self,
        clause: &mut TriggerClause,
        path: &str,
        adjustments: &mut Vec<Adjustment>,
    ) -> Result<(), String> {
        const OUTCOME_KEYS: &[&str] = &["resolution", "state", "outcome", "status", "verdict"];

        let alias = match clause_str(clause, "fact") {
            Some("issue_merged") => {
                Some(("issue_merged", "issue_resolution", "resolution", "merged"))
            }
            Some("issue_closed") => {
                Some(("issue_closed", "issue_resolution", "resolution", "closed"))
            }
            Some("issue_done") => Some(("issue_done", "issue_resolution", "resolution", "done")),
            Some("pr_merged") => Some(("pr_merged", "pr_state", "state", "merged")),
            _ => None,
        };
        let source = if let Some((_, fact, _, _)) = alias {
            self.sources
                .iter()
                .find(|source| source.fact() == fact)
                .ok_or_else(|| format!("unknown gate fact '{fact}'"))?
        } else {
            self.source_for(clause)?
        };

        let mut outcome_fields = source
            .fields()
            .iter()
            .map(|(key, _)| *key)
            .filter(|key| OUTCOME_KEYS.contains(key));
        if let Some(canonical) = outcome_fields
            .next()
            .filter(|_| outcome_fields.next().is_none())
        {
            let mut supplied = OUTCOME_KEYS
                .iter()
                .copied()
                .filter(|key| clause.contains_key(*key));
            let first = supplied.next();
            if let (Some(first), Some(second)) = (first, supplied.next()) {
                return Err(format!(
                    "gate fact '{}' names its outcome twice with '{first}' and '{second}'; keep only '{canonical}'",
                    source.fact()
                ));
            }
            if let Some(key) = first.filter(|key| *key != canonical) {
                let value = clause.remove(key).expect("the supplied field exists");
                clause.insert(canonical.into(), value);
                adjustments.push(Adjustment::new(
                    format!("{path}.{key}"),
                    format!("`{key}`"),
                    format!("`{canonical}`"),
                    "this gate fact names its outcome with that field",
                ));
            }
        }

        if let Some((received, fact, key, implied)) = alias {
            let expected = Value::String(implied.into());
            if let Some(value) = clause.get(key) {
                if value != &expected
                    && !value
                        .as_array()
                        .is_some_and(|values| values.as_slice() == std::slice::from_ref(&expected))
                {
                    return Err(format!(
                        "gate fact '{received}' implies {key}={expected}, but the clause supplied {key}={value}"
                    ));
                }
            } else {
                clause.insert(key.into(), expected);
            }
            clause.insert("fact".into(), Value::String(fact.into()));
            adjustments.push(Adjustment::new(
                format!("{path}.fact"),
                format!("`{received}`"),
                format!("`{fact}` with `{key}: \"{implied}\"`"),
                "this fact shorthand names one gate outcome",
            ));
        }
        Ok(())
    }

    pub async fn resolve(
        &self,
        ctx: &GateContext<'_>,
        clause: &TriggerClause,
    ) -> DbResult<GateOutcome> {
        self.source_for(clause)
            .map_err(DbError::Row)?
            .resolve(ctx, clause)
            .await
    }

    pub async fn foreclosed(
        &self,
        ctx: &GateContext<'_>,
        clause: &TriggerClause,
    ) -> DbResult<Option<String>> {
        self.source_for(clause)
            .map_err(DbError::Row)?
            .foreclosed(ctx, clause)
            .await
    }

    pub fn render(&self, clause: &TriggerClause) -> String {
        match self.source_for(clause) {
            Ok(source) => source.render(clause),
            // An unrenderable clause is still a gate someone is held behind, so
            // it renders as itself rather than vanishing from the census.
            Err(_) => render_clause(clause),
        }
    }

    /// A notification's waiting phrase for a validated non-clock clause.
    pub(crate) fn waiting_fact(&self, clause: &TriggerClause) -> Option<String> {
        let issue = || {
            let uri = issue_uri(clause).ok()?;
            Some(uri.strip_prefix("cairn://p/")?.to_owned())
        };
        let phrase = |field, any| field_phrase(clause, field, any);
        Some(match self.source_for(clause).ok()?.fact() {
            "issue_resolution" => {
                let verb = |state: &str| match state {
                    "merged" => "merges",
                    "closed" => "closes",
                    "done" => "is marked done",
                    _ => "is resolved",
                };
                let states = match clause.get("resolution") {
                    Some(Value::Array(states)) if !states.is_empty() => states
                        .iter()
                        .filter_map(Value::as_str)
                        .map(verb)
                        .collect::<Vec<_>>()
                        .join(" or "),
                    Some(Value::String(state)) => verb(state).to_owned(),
                    None => "is resolved".to_owned(),
                    _ => return None,
                };
                format!("{} {states}", issue()?)
            }
            "pr_state" => format!(
                "a pull request on {} is {}",
                issue()?,
                phrase("state", "present")
            ),
            "artifact_confirmed" => {
                let artifact = match clause.get("artifact") {
                    None => "an artifact".to_owned(),
                    Some(Value::String(name)) if !name.trim().is_empty() => name.clone(),
                    Some(Value::Array(names)) if !names.is_empty() => names
                        .iter()
                        .map(Value::as_str)
                        .collect::<Option<Vec<_>>>()?
                        .join(" or "),
                    _ => return None,
                };
                format!("{artifact} on {} is confirmed", issue()?)
            }
            "check_verdict" => format!(
                "the {} check on {} is {}",
                clause_str(clause, "check")?,
                issue()?,
                phrase("verdict", "decided")
            ),
            "request" => format!(
                "request {} is {}",
                request_id(clause).ok()?,
                phrase("outcome", "answered")
            ),
            "tenet_verdict" => {
                let (project, number) = tenet_address(clause).ok()?;
                format!(
                    "tenet {project}/{number} is {}",
                    phrase("outcome", "answered")
                )
            }
            "criterion" => {
                let criterion = match clause_str(clause, "metric") {
                    Some(metric) => format!("the {metric} criterion"),
                    None => "a success criterion".to_owned(),
                };
                format!(
                    "{criterion} on {} is {}",
                    issue()?,
                    phrase("outcome", "answered")
                )
            }
            _ => return None,
        })
    }

    pub fn next_due_at(&self, clause: &TriggerClause) -> Option<i64> {
        self.source_for(clause).ok()?.next_due_at(clause)
    }
}

/// Field membership, shared by every source so `fields()` is the only place a
/// field is declared.
///
/// Gate clauses have no `presence` and no `Prefix` forms: those belong to
/// matching a live event, and a level-resolved fact has no stream to prefix.
/// They fall through to the unknown-field refusal, which is correct.
pub fn validate_fields(source: &dyn GateFact, clause: &TriggerClause) -> Result<(), String> {
    let known: Vec<&str> = source.fields().iter().map(|(name, _)| *name).collect();
    for key in clause.keys() {
        if key == "fact" {
            continue;
        }
        if !known.contains(&key.as_str()) {
            return Err(format!(
                "unknown field '{key}' for gate fact '{}' \u{2014} known: {}",
                source.fact(),
                known.join(", ")
            ));
        }
    }
    Ok(())
}

fn render_clause(clause: &TriggerClause) -> String {
    serde_json::to_string(clause).unwrap_or_else(|_| format!("{clause:?}"))
}

fn clause_str<'a>(clause: &'a TriggerClause, key: &str) -> Option<&'a str> {
    clause.get(key).and_then(Value::as_str)
}

/// Whether a scalar fact value satisfies a clause field, where an absent field
/// means "any". The array form goes through the shared membership matcher
/// unchanged, so `resolution: ["merged", "closed"]` means here exactly what it
/// means in a route trigger.
fn field_matches(clause: &TriggerClause, key: &str, actual: &str) -> Option<bool> {
    clause
        .get(key)
        .map(|expected| value_matches(&Value::String(actual.to_string()), expected))
}

/// How a clause field reads in prose: a scalar as itself, an array as
/// "a or b", an absent field as `any`.
fn field_phrase(clause: &TriggerClause, key: &str, any: &str) -> String {
    match clause.get(key) {
        None => any.to_string(),
        Some(Value::Array(values)) => {
            let rendered: Vec<String> = values.iter().map(scalar_phrase).collect();
            match rendered.split_last() {
                Some((last, [])) => last.clone(),
                Some((last, rest)) => format!("{} or {last}", rest.join(", ")),
                None => any.to_string(),
            }
        }
        Some(value) => scalar_phrase(value),
    }
}

fn scalar_phrase(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| value.to_string())
}

/// Read and canonicalize the `issue` field every entity-scoped fact carries.
fn issue_uri(clause: &TriggerClause) -> Result<String, String> {
    let raw = clause_str(clause, "issue")
        .ok_or_else(|| "a gate on an issue needs an 'issue' field".to_string())?;
    canonicalize_issue_uri(raw)
}

/// The terminal resolution an issue has reached, or `None` while it is still
/// live. A live issue bears no `issue_resolution` value at all — that is what
/// makes `NoEvidence` the honest answer rather than `Refuted`.
fn terminal_resolution(status: &IssueStatus) -> Option<&'static str> {
    match status {
        IssueStatus::Merged => Some("merged"),
        IssueStatus::Closed => Some("closed"),
        IssueStatus::Done => Some("done"),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// issue_resolution
// ---------------------------------------------------------------------------

/// `{fact: "issue_resolution", issue: "cairn://p/CAIRN/4724", resolution: "merged"}`
///
/// The fact bears a value only once the issue is RESOLVED, which is what makes
/// an omitted `resolution` mean "resolved either way" rather than the vacuous
/// "any status". A live issue yields `NoEvidence`.
#[derive(Debug, Clone, Copy)]
pub struct IssueResolutionFact;

const ISSUE_RESOLUTION_FIELDS: &[(&str, FieldKind)] = &[
    ("issue", FieldKind::Scalar),
    ("resolution", FieldKind::Scalar),
];

impl GateFact for IssueResolutionFact {
    fn fact(&self) -> &'static str {
        "issue_resolution"
    }

    fn fields(&self) -> &'static [(&'static str, FieldKind)] {
        ISSUE_RESOLUTION_FIELDS
    }

    fn example(&self) -> TriggerClause {
        BTreeMap::from([
            ("fact".into(), Value::String(self.fact().into())),
            ("issue".into(), Value::String("cairn://p/CAIRN/123".into())),
            ("resolution".into(), Value::String("merged".into())),
        ])
    }

    fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        issue_uri(clause)?;
        validate_enum(clause, "resolution", GATE_RESOLUTIONS)
    }

    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>> {
        Box::pin(async move {
            Ok(match issue_resolution_state(ctx, clause).await? {
                IssueResolutionState::Missing
                | IssueResolutionState::Unreachable
                | IssueResolutionState::Live => GateOutcome::NoEvidence,
                IssueResolutionState::Resolved { matched: true, .. } => GateOutcome::Satisfied,
                IssueResolutionState::Resolved { matched: false, .. } => GateOutcome::Refuted,
            })
        })
    }

    fn foreclosed<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(async move {
            let uri = issue_uri(clause).map_err(DbError::Row)?;
            Ok(match issue_resolution_state(ctx, clause).await? {
                // A resolution is a one-way door: an issue that closed without
                // merging can never become merged, so a gate on `merged` will never
                // be satisfied and the filing thread should hear about it now.
                // `done` is worded apart: the work succeeded, but as a report, so
                // the waiter learns that no code landed rather than that it failed.
                IssueResolutionState::Resolved {
                    matched: false,
                    actual: "done",
                } => Some(format!(
                    "{uri} was resolved done with no code landed; a resolution is terminal, so it \
                 can never become {}",
                    field_phrase(clause, "resolution", "resolved")
                )),
                IssueResolutionState::Resolved {
                    matched: false,
                    actual,
                } => Some(format!(
                    "{uri} is {actual}; a resolution is terminal, so it can never become {}",
                    field_phrase(clause, "resolution", "resolved")
                )),
                IssueResolutionState::Missing => Some(format!("{uri} no longer exists")),
                _ => None,
            })
        })
    }

    fn render(&self, clause: &TriggerClause) -> String {
        format!(
            "issue {} {}",
            clause_str(clause, "issue").unwrap_or("?"),
            field_phrase(clause, "resolution", "resolved")
        )
    }
}

enum IssueResolutionState {
    /// The project is here and the issue is not: it was deleted, or never
    /// existed. Nothing can bring it back, so this forecloses.
    Missing,
    /// The issue's PROJECT is not in the database the clause routed to — a team
    /// replica not yet open, a route not yet loaded. That is this host not being
    /// able to see the issue, not the issue being gone, so it is silence and
    /// never a foreclosure.
    Unreachable,
    Live,
    Resolved {
        actual: &'static str,
        matched: bool,
    },
}

/// Resolve and foreclose ask the same question of the same row, so they ask it
/// once, in one place.
async fn issue_resolution_state(
    ctx: &GateContext<'_>,
    clause: &TriggerClause,
) -> DbResult<IssueResolutionState> {
    let uri = issue_uri(clause).map_err(DbError::Row)?;
    let clause = clause.clone();
    ctx.db_for_issue(&uri)
        .await
        .read(move |conn| {
            let uri = uri.clone();
            let clause = clause.clone();
            Box::pin(async move {
                let Some(issue) = resolve_issue_uri(conn, &uri).await? else {
                    return Ok(if project_present(conn, &uri).await? {
                        IssueResolutionState::Missing
                    } else {
                        IssueResolutionState::Unreachable
                    });
                };
                let Some(actual) = terminal_resolution(&issue.status) else {
                    return Ok(IssueResolutionState::Live);
                };
                Ok(IssueResolutionState::Resolved {
                    actual,
                    matched: field_matches(&clause, "resolution", actual).unwrap_or(true),
                })
            })
        })
        .await
}

/// Whether the issue a clause names can still bear evidence. The distinction is
/// the same one [`IssueResolutionState`] draws: an issue gone from a project
/// this database holds can never answer again, while a project this host cannot
/// see is silence, never a verdict.
enum TargetPresence {
    Present,
    Missing,
    Unreachable,
}

async fn target_presence(ctx: &GateContext<'_>, uri: &str) -> DbResult<TargetPresence> {
    let uri = uri.to_string();
    ctx.db_for_issue(&uri)
        .await
        .read(move |conn| {
            let uri = uri.clone();
            Box::pin(async move {
                if resolve_issue_uri(conn, &uri).await?.is_some() {
                    return Ok(TargetPresence::Present);
                }
                Ok(if project_present(conn, &uri).await? {
                    TargetPresence::Missing
                } else {
                    TargetPresence::Unreachable
                })
            })
        })
        .await
}

/// The foreclosure every issue-scoped fact shares: a gate whose target issue
/// was deleted can never be satisfied, whatever it was waiting to see there.
async fn deleted_target(ctx: &GateContext<'_>, clause: &TriggerClause) -> DbResult<Option<String>> {
    let uri = issue_uri(clause).map_err(DbError::Row)?;
    Ok(match target_presence(ctx, &uri).await? {
        TargetPresence::Missing => Some(format!("{uri} no longer exists")),
        TargetPresence::Present | TargetPresence::Unreachable => None,
    })
}

/// Whether the project `issue_uri` names has a row in this database.
async fn project_present(
    conn: &cairn_core_base::storage::TrackedConnection,
    issue_uri: &str,
) -> DbResult<bool> {
    let Some(cairn_uri::CairnResource::Issue { project, .. }) = cairn_uri::parse_uri(issue_uri)
    else {
        return Ok(false);
    };
    let mut rows = conn
        .query(
            "SELECT 1 FROM projects WHERE key = ?1 COLLATE NOCASE LIMIT 1",
            params![cairn_uri::canonical_project(&project)],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

// ---------------------------------------------------------------------------
// pr_state
// ---------------------------------------------------------------------------

/// `{fact: "pr_state", issue: "cairn://p/CAIRN/4724", state: "merged"}`
#[derive(Debug, Clone, Copy)]
pub struct PrStateFact;

const PR_STATE_FIELDS: &[(&str, FieldKind)] =
    &[("issue", FieldKind::Scalar), ("state", FieldKind::Scalar)];

impl GateFact for PrStateFact {
    fn fact(&self) -> &'static str {
        "pr_state"
    }

    fn fields(&self) -> &'static [(&'static str, FieldKind)] {
        PR_STATE_FIELDS
    }

    fn example(&self) -> TriggerClause {
        BTreeMap::from([
            ("fact".into(), Value::String(self.fact().into())),
            ("issue".into(), Value::String("cairn://p/CAIRN/123".into())),
            ("state".into(), Value::String("merged".into())),
        ])
    }

    fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        issue_uri(clause)?;
        validate_enum(clause, "state", GATE_PR_STATES)
    }

    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>> {
        Box::pin(async move {
            let Some(status) = pr_status(ctx, clause).await? else {
                return Ok(GateOutcome::NoEvidence);
            };
            Ok(match field_matches(clause, "state", &status) {
                Some(true) | None => GateOutcome::Satisfied,
                // An open PR that was asked to be merged is not evidence against
                // the gate, only evidence it has not happened yet.
                Some(false) if !pr_status_is_terminal(&status) => GateOutcome::NoEvidence,
                Some(false) => GateOutcome::Refuted,
            })
        })
    }

    fn foreclosed<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(async move {
            // "No pull request" is silence only while the issue exists to open one.
            if let Some(reason) = deleted_target(ctx, clause).await? {
                return Ok(Some(reason));
            }
            let Some(status) = pr_status(ctx, clause).await? else {
                return Ok(None);
            };
            if pr_status_is_terminal(&status)
                && field_matches(clause, "state", &status) == Some(false)
            {
                return Ok(Some(format!(
                    "the pull request on {} is {status}, which is terminal; it can never become {}",
                    clause_str(clause, "issue").unwrap_or("?"),
                    field_phrase(clause, "state", "resolved")
                )));
            }
            Ok(None)
        })
    }

    fn render(&self, clause: &TriggerClause) -> String {
        format!(
            "pull request on {} {}",
            clause_str(clause, "issue").unwrap_or("?"),
            field_phrase(clause, "state", "in any state")
        )
    }
}

fn pr_status_is_terminal(status: &str) -> bool {
    matches!(status, "merged" | "closed")
}

async fn pr_status(ctx: &GateContext<'_>, clause: &TriggerClause) -> DbResult<Option<String>> {
    let uri = issue_uri(clause).map_err(DbError::Row)?;
    ctx.db_for_issue(&uri)
        .await
        .read(move |conn| {
            let uri = uri.clone();
            Box::pin(async move {
                let Some(issue) = resolve_issue_uri(conn, &uri).await? else {
                    return Ok(None);
                };
                let mut rows = conn
                    .query(
                        "SELECT status FROM merge_requests
                          WHERE issue_id = ?1
                          ORDER BY opened_at DESC, rowid DESC
                          LIMIT 1",
                        params![issue.issue_id.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some(row.text(0)?)),
                    None => Ok(None),
                }
            })
        })
        .await
}

// ---------------------------------------------------------------------------
// artifact_confirmed
// ---------------------------------------------------------------------------

/// `{fact: "artifact_confirmed", issue: "cairn://p/CAIRN/4724", artifact: "plan"}`
///
/// Never refutes, and forecloses only when its issue is deleted: an artifact
/// that has not been confirmed can always be written and confirmed later, but
/// not on an issue that no longer exists.
#[derive(Debug, Clone, Copy)]
pub struct ArtifactConfirmedFact;

const ARTIFACT_CONFIRMED_FIELDS: &[(&str, FieldKind)] = &[
    ("issue", FieldKind::Scalar),
    ("artifact", FieldKind::Scalar),
];

impl GateFact for ArtifactConfirmedFact {
    fn fact(&self) -> &'static str {
        "artifact_confirmed"
    }

    fn fields(&self) -> &'static [(&'static str, FieldKind)] {
        ARTIFACT_CONFIRMED_FIELDS
    }

    fn example(&self) -> TriggerClause {
        BTreeMap::from([
            ("fact".into(), Value::String(self.fact().into())),
            ("issue".into(), Value::String("cairn://p/CAIRN/123".into())),
            ("artifact".into(), Value::String("plan".into())),
        ])
    }

    fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        issue_uri(clause)?;
        Ok(())
    }

    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>> {
        Box::pin(async move {
            let confirmed = confirmed_artifact_types(ctx, clause).await?;
            let satisfied = confirmed
                .iter()
                .any(|kind| field_matches(clause, "artifact", kind).unwrap_or(true));
            Ok(if satisfied {
                GateOutcome::Satisfied
            } else {
                GateOutcome::NoEvidence
            })
        })
    }

    fn foreclosed<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(deleted_target(ctx, clause))
    }

    fn render(&self, clause: &TriggerClause) -> String {
        format!(
            "{} confirmed on {}",
            field_phrase(clause, "artifact", "any artifact"),
            clause_str(clause, "issue").unwrap_or("?")
        )
    }
}

async fn confirmed_artifact_types(
    ctx: &GateContext<'_>,
    clause: &TriggerClause,
) -> DbResult<Vec<String>> {
    let uri = issue_uri(clause).map_err(DbError::Row)?;
    ctx.db_for_issue(&uri)
        .await
        .read(move |conn| {
            let uri = uri.clone();
            Box::pin(async move {
                let Some(issue) = resolve_issue_uri(conn, &uri).await? else {
                    return Ok(Vec::new());
                };
                let mut rows = conn
                    .query(
                        "SELECT DISTINCT a.artifact_type
                           FROM artifacts a
                           JOIN jobs j ON j.id = a.job_id
                          WHERE j.issue_id = ?1 AND a.confirmed = 1",
                        params![issue.issue_id.as_str()],
                    )
                    .await?;
                let mut kinds = Vec::new();
                while let Some(row) = rows.next().await? {
                    kinds.push(row.text(0)?);
                }
                Ok(kinds)
            })
        })
        .await
}

// ---------------------------------------------------------------------------
// request
// ---------------------------------------------------------------------------

/// Install-local request evidence, even when the held execution lives in a team
/// replica. Acceptance is historical membership, not the request's current state.
#[derive(Debug, Clone, Copy)]
pub struct RequestFact;

impl GateFact for RequestFact {
    fn fact(&self) -> &'static str {
        "request"
    }

    fn fields(&self) -> &'static [(&'static str, FieldKind)] {
        &[
            ("request", FieldKind::Scalar),
            ("outcome", FieldKind::Scalar),
        ]
    }

    fn example(&self) -> TriggerClause {
        BTreeMap::from([
            ("fact".into(), Value::String("request".into())),
            (
                "request".into(),
                Value::String("cairn://requests/request-1".into()),
            ),
            ("outcome".into(), Value::String("done".into())),
        ])
    }

    fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        request_id(clause)?;
        match clause_str(clause, "outcome") {
            Some("accepted" | "done") => Ok(()),
            _ => Err("request outcome must be exactly 'accepted' or 'done'".into()),
        }
    }

    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>> {
        Box::pin(async move {
            self.validate(clause).map_err(DbError::Row)?;
            let Some(id) = gated_request(ctx, clause).await? else {
                return Ok(request_evidence_outcome(
                    None,
                    clause_str(clause, "outcome") == Some("accepted"),
                ));
            };
            let evidence =
                cairn_db::storage::requests::request_gate_state(&ctx.orch().db.local, &id).await?;
            Ok(request_evidence_outcome(
                evidence.as_ref().map(|value| (value.state, value.accepted)),
                clause_str(clause, "outcome") == Some("accepted"),
            ))
        })
    }

    fn foreclosed<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(async move {
            use cairn_common::requests::RequestState;
            self.validate(clause).map_err(DbError::Row)?;
            let named = request_id(clause).map_err(DbError::Row)?;
            let uri = cairn_uri::CairnResource::Request { id: named }.to_uri();
            // Propagate unreadable storage: an unavailable database is not a missing
            // request and must never permanently foreclose a live gate.
            let id = gated_request(ctx, clause).await?;
            let evidence = match &id {
                Some(id) => {
                    cairn_db::storage::requests::request_gate_state(&ctx.orch().db.local, id)
                        .await?
                }
                None => None,
            };
            let accepted = clause_str(clause, "outcome") == Some("accepted");
            if request_evidence_outcome(
                evidence.as_ref().map(|value| (value.state, value.accepted)),
                accepted,
            ) == GateOutcome::Satisfied
            {
                return Ok(None);
            }
            Ok(match evidence {
                None => Some(format!("request {uri} no longer exists")),
                Some(value)
                    if matches!(
                        value.state,
                        RequestState::Declined | RequestState::Withdrawn
                    ) =>
                {
                    let id = id.unwrap_or_default();
                    let report =
                        cairn_db::storage::requests::get_request(&ctx.orch().db.local, &id)
                            .await?
                            .and_then(|request| request.report);
                    let reason = report
                        .as_ref()
                        .and_then(|report| report.get("reason"))
                        .and_then(Value::as_str);
                    Some(match reason {
                        Some(reason) => format!(
                            "request {uri} was {}; recorded reason: {reason:?}",
                            value.state.as_str()
                        ),
                        None => format!("request {uri} was {}", value.state.as_str()),
                    })
                }
                _ => None,
            })
        })
    }

    fn render(&self, clause: &TriggerClause) -> String {
        format!(
            "{} {}",
            clause_str(clause, "request").unwrap_or("?"),
            clause_str(clause, "outcome").unwrap_or("?")
        )
    }
}

/// The stored id of the request a gate names, by its number or, for a gate
/// armed before requests were numbered, its storage id. `None` when it names
/// no request.
async fn gated_request(ctx: &GateContext<'_>, clause: &TriggerClause) -> DbResult<Option<String>> {
    use cairn_db::storage::address_numbers::{resolve, Numbered};
    let named = request_id(clause).map_err(DbError::Row)?;
    Ok(resolve(
        &ctx.orch().db.local,
        Numbered::OperatorRequest,
        None,
        &named,
    )
    .await
    .map_err(DbError::Row)?
    .map(|resolved| resolved.id))
}

fn request_id(clause: &TriggerClause) -> Result<String, String> {
    let raw = clause_str(clause, "request")
        .ok_or_else(|| "request gate needs a canonical 'request' URI".to_string())?;
    // `cairn://requests/<n>`; a gate armed before numbering names the storage id.
    match cairn_uri::parse_uri(raw) {
        Some(cairn_uri::CairnResource::Request { id })
            if raw == format!("cairn://requests/{id}") =>
        {
            Ok(id)
        }
        _ => Err(
            "request gate needs exactly cairn://requests/<n>, without a query, alias or selector"
                .into(),
        ),
    }
}

fn request_evidence_outcome(
    evidence: Option<(cairn_common::requests::RequestState, bool)>,
    accepted: bool,
) -> GateOutcome {
    use cairn_common::requests::RequestState;
    match evidence {
        Some((_, true)) if accepted => GateOutcome::Satisfied,
        Some((RequestState::Done, _)) if !accepted => GateOutcome::Satisfied,
        Some((RequestState::Declined | RequestState::Withdrawn, _)) | None => GateOutcome::Refuted,
        _ => GateOutcome::NoEvidence,
    }
}

// ---------------------------------------------------------------------------
// clock
// ---------------------------------------------------------------------------

/// `{fact: "clock", notBefore: "2026-09-05T12:00:00Z"}`
///
/// This extends the shared vocabulary in place rather than forking a second
/// mechanism for "wait until": one fact source whose resolver reads the clock
/// and whose [`GateFact::next_due_at`] feeds the scheduler's sleep bound.
#[derive(Debug, Clone, Copy)]
pub struct ClockFact;

const CLOCK_FIELDS: &[(&str, FieldKind)] = &[("notBefore", FieldKind::Scalar)];

impl GateFact for ClockFact {
    fn fact(&self) -> &'static str {
        "clock"
    }

    fn fields(&self) -> &'static [(&'static str, FieldKind)] {
        CLOCK_FIELDS
    }

    fn example(&self) -> TriggerClause {
        BTreeMap::from([
            ("fact".into(), Value::String(self.fact().into())),
            (
                "notBefore".into(),
                Value::String("2026-09-05T12:00:00Z".into()),
            ),
        ])
    }

    fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        not_before(clause).map(|_| ())
    }

    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>> {
        Box::pin(async move {
            let at = not_before(clause).map_err(DbError::Row)?;
            Ok(if ctx.now() >= at {
                GateOutcome::Satisfied
            } else {
                GateOutcome::NoEvidence
            })
        })
    }

    /// The clock NEVER forecloses. Every instant it waits for arrives.
    fn foreclosed<'a>(
        &'a self,
        _ctx: &'a GateContext<'a>,
        _clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(async move { Ok(None) })
    }

    fn render(&self, clause: &TriggerClause) -> String {
        format!(
            "not before {}",
            clause_str(clause, "notBefore").unwrap_or("?")
        )
    }

    fn next_due_at(&self, clause: &TriggerClause) -> Option<i64> {
        not_before(clause).ok()
    }
}

fn not_before(clause: &TriggerClause) -> Result<i64, String> {
    let raw = clause_str(clause, "notBefore")
        .ok_or_else(|| "clock needs a 'notBefore' RFC 3339 timestamp".to_string())?;
    chrono::DateTime::parse_from_rfc3339(raw)
        .map(|at| at.timestamp())
        .map_err(|error| format!("notBefore '{raw}' is not an RFC 3339 timestamp: {error}"))
}

// ---------------------------------------------------------------------------
// criterion
// ---------------------------------------------------------------------------

/// What a criterion gate can wait for. `answered` is any verdict, not enough
/// data included.
pub(crate) const GATE_CRITERION_OUTCOMES: &[&str] = &["met", "missed", "answered"];

/// `{fact: "criterion", issue: "cairn://p/CAIRN/8614", metric?: NAME, outcome: "met"}`
///
/// An issue's success criteria (cairn/8651). With `metric`, the clause
/// follows that one criterion's verdict; without it, `met` holds when every
/// live criterion is met, `missed` when any is missed, and `answered` when
/// every criterion that was not dropped has a verdict. Level-resolved: the
/// verdict is stored, so this is a read of the issue's criteria.
#[derive(Debug, Clone, Copy)]
pub struct CriterionFact;

const CRITERION_FIELDS: &[(&str, FieldKind)] = &[
    ("issue", FieldKind::Scalar),
    ("metric", FieldKind::Scalar),
    ("outcome", FieldKind::Scalar),
];

/// An issue's live criteria as a gate sees them.
enum CriteriaEvidence {
    /// The issue is gone from a project this database holds.
    Missing,
    /// This host cannot see the issue's project.
    Unreachable,
    Present {
        states: Vec<cairn_db::storage::criteria::CriterionState>,
        resolved: bool,
    },
}

async fn criteria_evidence(
    ctx: &GateContext<'_>,
    clause: &TriggerClause,
) -> DbResult<CriteriaEvidence> {
    let uri = issue_uri(clause).map_err(DbError::Row)?;
    let metric = clause_str(clause, "metric").map(str::to_string);
    ctx.db_for_issue(&uri)
        .await
        .read(move |conn| {
            let (uri, metric) = (uri.clone(), metric.clone());
            Box::pin(async move {
                let Some(issue) = resolve_issue_uri(conn, &uri).await? else {
                    return Ok(if project_present(conn, &uri).await? {
                        CriteriaEvidence::Missing
                    } else {
                        CriteriaEvidence::Unreachable
                    });
                };
                let states =
                    cairn_db::storage::criteria::issue_criteria_conn(conn, &issue.issue_id)
                        .await?
                        .into_iter()
                        .filter(|criterion| {
                            metric
                                .as_deref()
                                .is_none_or(|metric| criterion.metric_name == metric)
                        })
                        .map(|criterion| criterion.state)
                        .collect();
                Ok(CriteriaEvidence::Present {
                    states,
                    resolved: terminal_resolution(&issue.status).is_some(),
                })
            })
        })
        .await
}

/// The verdict a clause reads from `states`, and why it can never come true
/// when that is so.
fn criterion_outcome(
    outcome: &str,
    states: &[cairn_db::storage::criteria::CriterionState],
    resolved: bool,
) -> (GateOutcome, Option<&'static str>) {
    use cairn_db::storage::criteria::CriterionState as S;
    let all = |f: fn(&S) -> bool| !states.is_empty() && states.iter().all(f);
    let any = |f: fn(&S) -> bool| states.iter().any(f);
    let settled = all(|state| state.is_terminal());
    if states.is_empty() {
        // No criterion yet: one may still be filed until the issue resolves.
        return if resolved {
            (
                GateOutcome::Refuted,
                Some("carries no success criterion, and a resolved issue takes none"),
            )
        } else {
            (GateOutcome::NoEvidence, None)
        };
    }
    if all(|state| *state == S::Dropped) {
        return (
            GateOutcome::Refuted,
            Some("had every success criterion dropped, so none will be judged"),
        );
    }
    match outcome {
        "met" => {
            if all(|state| *state == S::Met) {
                (GateOutcome::Satisfied, None)
            } else if any(|state| matches!(state, S::Missed | S::Insufficient | S::Dropped)) {
                (GateOutcome::Refuted, Some("has a success criterion that was missed, answered not enough data, or dropped"))
            } else {
                (GateOutcome::NoEvidence, None)
            }
        }
        "missed" => {
            if any(|state| *state == S::Missed) {
                (GateOutcome::Satisfied, None)
            } else if settled {
                (
                    GateOutcome::Refuted,
                    Some("has every success criterion answered or dropped, none missed"),
                )
            } else {
                (GateOutcome::NoEvidence, None)
            }
        }
        _ => {
            let answered = states
                .iter()
                .filter(|state| **state != S::Dropped)
                .all(|state| state.is_answered());
            if answered {
                (GateOutcome::Satisfied, None)
            } else {
                (GateOutcome::NoEvidence, None)
            }
        }
    }
}

/// [`criterion_outcome`] as `(outcome, foreclosed)`, for the criteria tests.
#[cfg(test)]
pub(crate) fn criterion_outcome_for_tests(
    outcome: &str,
    states: &[cairn_db::storage::criteria::CriterionState],
    resolved: bool,
) -> (GateOutcome, bool) {
    let (gate, why) = criterion_outcome(outcome, states, resolved);
    (gate, why.is_some())
}

impl GateFact for CriterionFact {
    fn fact(&self) -> &'static str {
        "criterion"
    }

    fn fields(&self) -> &'static [(&'static str, FieldKind)] {
        CRITERION_FIELDS
    }

    fn example(&self) -> TriggerClause {
        BTreeMap::from([
            ("fact".into(), Value::String(self.fact().into())),
            ("issue".into(), Value::String("cairn://p/CAIRN/123".into())),
            ("outcome".into(), Value::String("answered".into())),
        ])
    }

    fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        issue_uri(clause)?;
        if let Some(metric) = clause.get("metric") {
            let name = metric
                .as_str()
                .ok_or_else(|| "metric is a metric name".to_string())?;
            if let Some(refusal) = cairn_db::storage::metrics::metric_name_refusal(name) {
                return Err(refusal);
            }
        }
        match clause.get("outcome") {
            Some(Value::String(outcome)) if GATE_CRITERION_OUTCOMES.contains(&outcome.as_str()) => {
                Ok(())
            }
            _ => Err(format!(
                "a criterion gate needs outcome: one of {}",
                GATE_CRITERION_OUTCOMES.join(", ")
            )),
        }
    }

    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>> {
        Box::pin(async move {
            let outcome = clause_str(clause, "outcome").unwrap_or("answered");
            Ok(match criteria_evidence(ctx, clause).await? {
                CriteriaEvidence::Missing | CriteriaEvidence::Unreachable => {
                    GateOutcome::NoEvidence
                }
                CriteriaEvidence::Present { states, resolved } => {
                    criterion_outcome(outcome, &states, resolved).0
                }
            })
        })
    }

    fn foreclosed<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(async move {
            let uri = issue_uri(clause).map_err(DbError::Row)?;
            let outcome = clause_str(clause, "outcome").unwrap_or("answered");
            Ok(match criteria_evidence(ctx, clause).await? {
                CriteriaEvidence::Missing => Some(format!("{uri} no longer exists")),
                CriteriaEvidence::Unreachable => None,
                CriteriaEvidence::Present { states, resolved } => {
                    criterion_outcome(outcome, &states, resolved).1.map(|why| {
                        match clause_str(clause, "metric") {
                            Some(metric) => format!("{uri} (criterion on {metric}) {why}"),
                            None => format!("{uri} {why}"),
                        }
                    })
                }
            })
        })
    }

    fn render(&self, clause: &TriggerClause) -> String {
        let issue = clause_str(clause, "issue").unwrap_or("?");
        let outcome = clause_str(clause, "outcome").unwrap_or("answered");
        match clause_str(clause, "metric") {
            Some(metric) => format!("criterion {metric} on {issue} {outcome}"),
            None => format!("success criteria of {issue} {outcome}"),
        }
    }
}

// ---------------------------------------------------------------------------
// tenet_verdict
// ---------------------------------------------------------------------------

/// What a tenet gate can wait for: the release policies a project can hold
/// (`crate::tenets::TenetRelease`).
pub(crate) const GATE_TENET_OUTCOMES: &[&str] = &["answered", "ratified"];

/// `{fact: "tenet_verdict", tenet: "cairn://p/CAIRN/tenets/12", outcome: "answered"}`
///
/// The operator's verdict on a tenet. A filing holds on a tenet only by
/// naming this clause in its own `after`, so the clause says what it waits
/// for instead of reading a policy that may have changed since.
///
/// `answered` is satisfied by an approval, including one later superseded:
/// the approval was given, and the filing it released was released on it.
/// `ratified` is never satisfied today. No verified authenticator path
/// exists, so the policy setter refuses it; a clause written with it simply
/// waits.
#[derive(Debug, Clone, Copy)]
pub struct TenetVerdictFact;

const TENET_VERDICT_FIELDS: &[(&str, FieldKind)] =
    &[("tenet", FieldKind::Scalar), ("outcome", FieldKind::Scalar)];

impl GateFact for TenetVerdictFact {
    fn fact(&self) -> &'static str {
        crate::tenets::TENET_GATE_FACT
    }

    fn fields(&self) -> &'static [(&'static str, FieldKind)] {
        TENET_VERDICT_FIELDS
    }

    fn example(&self) -> TriggerClause {
        BTreeMap::from([
            ("fact".into(), Value::String(self.fact().into())),
            (
                "tenet".into(),
                Value::String("cairn://p/CAIRN/tenets/12".into()),
            ),
            ("outcome".into(), Value::String("answered".into())),
        ])
    }

    fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        tenet_address(clause)?;
        if clause.get("outcome").is_none() {
            return Err(
                "a tenet gate needs an 'outcome' naming what releases it: answered or ratified"
                    .into(),
            );
        }
        validate_enum(clause, "outcome", GATE_TENET_OUTCOMES)
    }

    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>> {
        Box::pin(async move {
            use crate::tenets::{TenetLookup, TenetStatus};
            let TenetLookup::Found(tenet) = tenet_lookup(ctx, clause).await? else {
                return Ok(GateOutcome::NoEvidence);
            };
            let answered = field_matches(clause, "outcome", "answered").unwrap_or(false);
            Ok(match tenet.status {
                TenetStatus::Approved | TenetStatus::Superseded if answered => {
                    GateOutcome::Satisfied
                }
                TenetStatus::Declined => GateOutcome::Refuted,
                _ => GateOutcome::NoEvidence,
            })
        })
    }

    fn foreclosed<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(async move {
            use crate::tenets::{TenetLookup, TenetStatus};
            let (_, number) = tenet_address(clause).map_err(DbError::Row)?;
            Ok(match tenet_lookup(ctx, clause).await? {
                // A verdict is given once, so a declined tenet is never approved.
                TenetLookup::Found(tenet) if tenet.status == TenetStatus::Declined => {
                    Some(match tenet.comment.as_deref() {
                        Some(comment) => format!("tenet #{number} declined: {comment}"),
                        None => format!("tenet #{number} declined, with no comment"),
                    })
                }
                TenetLookup::Found(tenet) if tenet.status == TenetStatus::Withdrawn => Some(
                    format!("tenet #{number} was withdrawn by the thread that proposed it"),
                ),
                TenetLookup::Missing => Some(format!("tenet #{number} no longer exists")),
                TenetLookup::Found(_) | TenetLookup::Unreachable => None,
            })
        })
    }

    fn render(&self, clause: &TriggerClause) -> String {
        let tenet = match tenet_address(clause) {
            Ok((_, number)) => format!("tenet #{number}"),
            Err(_) => "tenet ?".to_string(),
        };
        match clause_str(clause, "outcome") {
            Some("ratified") => format!("{tenet} ratified (verified authenticator)"),
            _ => format!("{tenet} answered (unverified desktop answer)"),
        }
    }
}

/// The project key and number a tenet URI names. A gate names a tenet by its
/// canonical number, never by a migrated ruling's slug alias.
pub(crate) fn parse_tenet_uri(raw: &str) -> Result<(String, i64), String> {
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

/// A tenet URI in its canonical stored form, so a gate row matches the tenet's
/// own address by string.
pub(crate) fn canonicalize_tenet_uri(raw: &str) -> Result<String, String> {
    let (project, number) = parse_tenet_uri(raw)?;
    Ok(crate::tenets::tenet_uri(&project, number))
}

fn tenet_address(clause: &TriggerClause) -> Result<(String, i64), String> {
    let raw = clause_str(clause, "tenet")
        .ok_or_else(|| "a tenet gate needs a 'tenet' field naming the tenet's URI".to_string())?;
    parse_tenet_uri(raw)
}

/// Read the tenet a clause names from the database that owns its project.
async fn tenet_lookup(
    ctx: &GateContext<'_>,
    clause: &TriggerClause,
) -> DbResult<crate::tenets::TenetLookup> {
    let (project, number) = tenet_address(clause).map_err(DbError::Row)?;
    ctx.orch()
        .db
        .for_project(&project)
        .await
        .read(move |conn| {
            let project = project.clone();
            Box::pin(async move { crate::tenets::lookup_conn(conn, &project, number).await })
        })
        .await
}

fn validate_enum(clause: &TriggerClause, key: &str, allowed: &[&str]) -> Result<(), String> {
    let values: Vec<&Value> = match clause.get(key) {
        None => return Ok(()),
        Some(Value::Array(values)) => values.iter().collect(),
        Some(value) => vec![value],
    };
    for value in values {
        if !value.as_str().is_some_and(|value| allowed.contains(&value)) {
            return Err(format!(
                "{key} {value} is not one of: {}",
                allowed.join(", ")
            ));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// check_verdict
// ---------------------------------------------------------------------------

/// `{fact: "check_verdict", check: "rust-tests", issue: "cairn://p/CAIRN/4724", verdict: "passed"}`
///
/// A row saying `passed` is not a verdict. A gate keyed on `passed` alone fires
/// on a lie, and nothing is watching, because the gate's whole purpose is that
/// no thread turn is required. So the discriminators come from
/// [`get_reusable_check_result`] rather than a WHERE clause written here: it is
/// the codebase's only honest "is this a verdict" predicate, and duplicating it
/// guarantees drift.
///
/// Never forecloses: a red today says nothing about tomorrow's commit.
#[derive(Debug, Clone, Copy)]
pub struct CheckVerdictFact;

const CHECK_VERDICT_FIELDS: &[(&str, FieldKind)] = &[
    ("check", FieldKind::Scalar),
    ("issue", FieldKind::Scalar),
    ("verdict", FieldKind::Scalar),
];

impl GateFact for CheckVerdictFact {
    fn fact(&self) -> &'static str {
        "check_verdict"
    }

    fn fields(&self) -> &'static [(&'static str, FieldKind)] {
        CHECK_VERDICT_FIELDS
    }

    fn example(&self) -> TriggerClause {
        BTreeMap::from([
            ("fact".into(), Value::String(self.fact().into())),
            ("check".into(), Value::String("rust-tests".into())),
            ("issue".into(), Value::String("cairn://p/CAIRN/123".into())),
            ("verdict".into(), Value::String("passed".into())),
        ])
    }

    fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        issue_uri(clause)?;
        let check = clause_str(clause, "check").unwrap_or_default();
        if check.trim().is_empty() {
            return Err("check_verdict needs a 'check' field naming a configured check".into());
        }
        validate_enum(clause, "verdict", GATE_VERDICTS)
    }

    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>> {
        Box::pin(async move {
            let uri = issue_uri(clause).map_err(DbError::Row)?;
            let check = clause_str(clause, "check")
                .ok_or_else(|| DbError::Row("check_verdict needs a 'check' field".into()))?;
            // A coordinate we cannot resolve is an absence of evidence, not a
            // failure: an issue with no branch yet, a branch that does not resolve,
            // a commit whose contract does not declare the check. Level resolution
            // must be total, so the sweep is never poisoned by one gate.
            let Some(coordinate) = check_verdict_coordinate(ctx, &uri, check).await else {
                return Ok(GateOutcome::NoEvidence);
            };
            check_verdict_evidence(
                ctx.db_for_issue(&uri).await,
                &coordinate,
                clause.get("verdict"),
            )
            .map_err(DbError::internal)
        })
    }

    /// A check verdict NEVER forecloses. A red is a fact about one tree; a later
    /// commit produces a different tree and can go green.
    fn foreclosed<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(
            // A verdict is produced on the issue's own work, which a deleted issue
            // will never have again.
            deleted_target(ctx, clause),
        )
    }

    fn render(&self, clause: &TriggerClause) -> String {
        format!(
            "check {} {} on {}",
            clause_str(clause, "check").unwrap_or("?"),
            field_phrase(clause, "verdict", "decided"),
            clause_str(clause, "issue").unwrap_or("?")
        )
    }
}

/// Everything the reuse guard needs to be asked about one check at one ref.
///
/// Split out from the resolver because the two halves fail for different
/// reasons and are worth testing apart: computing this needs the gated ref's
/// repository, while judging the stored evidence against it is pure database.
#[derive(Debug, Clone)]
pub(crate) struct CheckVerdictCoordinate {
    pub project_id: String,
    pub check_name: String,
    /// Computed from the definition that governs the gated ref. This is how the
    /// definition participates without its revision being compared directly: an
    /// InTree verdict produced under a sibling branch's definition hashes
    /// differently, and a Workspace verdict produced under different effective
    /// inputs (the check, setup, requires, populate, runner declarations) folds
    /// a different projection, so neither matches.
    pub input_hash: String,
    /// The configuration revision that governs the gated ref. It selects which
    /// provenance family may answer, never an equal store revision: a Workspace
    /// verdict reused across store revisions with the same projection is still
    /// evidence about this ref.
    pub governing_revision: ConfigRevision,
    pub verdict_platforms: Vec<String>,
    pub verdict_environment_hash: String,
    pub scope: CheckVerdictScope,
}

#[derive(Debug, Clone)]
pub(crate) enum CheckVerdictScope {
    ByKey,
    ExactHead { commit: String, tree_hash: String },
}

/// Whether the store holds an authoritative verdict for this coordinate.
///
/// The reuse guard supplies `reusable`, `complete`, `failure_kind IS NULL`,
/// the declared platform set, `result_schema_version`, `check_semantics_id`
/// (the check-semantics identity), and `verdict_environment_hash` (declared
/// variables and runtime-instrument versions). Lanes that cannot reuse by key require an observation on the
/// exact head and governing revision instead. Neither path admits a narrowed
/// selection.
///
/// ## Why reuse by key does not compare the whole tree
///
/// The plan asked for a match on `tree_hash` rather than `commit_sha`, so that
/// a rebase does not invalidate a verdict. `input_hash` already delivers that
/// purpose and more, and comparing `tree_hash` on top of it is wrong twice over.
///
/// `input_hash` IS the content identity: [`check_result_key`] hashes the
/// check's impact-matched tree entries, its command, platform, and toolchain,
/// falling back to whole-tree keying for a check that declares no inputs. It is
/// computed here from the definition governing the gated ref (its own commit's
/// for InTree, the selected store revision's for Workspace), which is how the
/// definition participates — a verdict produced under another definition of the
/// check hashes differently and cannot match.
/// Matching it survives a rebase, and also survives a commit that touched none
/// of the check's inputs, which is the whole reason input-hash keying exists.
///
/// `check_result_cache.tree_hash` would not have meant what it looks like it
/// means. The table's conflict key is
/// `(project_id, check_name, input_hash, environment_fingerprint, result_schema_version)`
/// — `tree_hash` is NOT in it, and every evaluation re-stamps the column so the
/// tree-keyed `/checks` listing still shows the check at the current head. So
/// the field records the most recent tree a verdict was STAMPED ONTO, not the
/// tree it was produced on. Comparing it would have held a gate forever the
/// first time an unrelated evaluation of the same inputs re-stamped the row
/// (the false negative), while a cache-hit re-stamp onto the gated tree would
/// have passed the comparison without proving anything (the false positive).
pub(crate) fn check_verdict_evidence(
    db: Arc<LocalDb>,
    coordinate: &CheckVerdictCoordinate,
    expected: Option<&Value>,
) -> Result<GateOutcome, String> {
    let lookup = ReusableCheckLookup {
        project_id: &coordinate.project_id,
        check_name: &coordinate.check_name,
        input_hash: &coordinate.input_hash,
        verdict_platforms: &coordinate.verdict_platforms,
        executor_ids: None,
        check_semantics_id: cairn_checkenv::check_semantics_identity(),
        verdict_environment_hash: &coordinate.verdict_environment_hash,
        result_schema_version: CHECK_RESULT_SCHEMA_VERSION as i64,
        governing_revision: &coordinate.governing_revision,
    };
    let evidence = match &coordinate.scope {
        CheckVerdictScope::ByKey => get_reusable_check_result(db, lookup)?
            .map(|result| (result.entry.passed, result.entry.target_results_json)),
        CheckVerdictScope::ExactHead { commit, tree_hash } => {
            get_exact_check_observation(db, lookup, commit, tree_hash)?
        }
    };
    let Some((passed, parsed)) = evidence else {
        return Ok(GateOutcome::NoEvidence);
    };
    if selection_is_narrowed(parsed.as_deref()) {
        return Ok(GateOutcome::NoEvidence);
    }
    let verdict = if passed { "passed" } else { "failed" };
    Ok(match expected {
        None if passed => GateOutcome::Satisfied,
        None => GateOutcome::Refuted,
        Some(expected) if value_matches(&Value::String(verdict.into()), expected) => {
            GateOutcome::Satisfied
        }
        Some(_) => GateOutcome::Refuted,
    })
}

/// Whether the stored parse ASSERTS the run covered less than the whole check.
///
/// A reusable green over a `vitest related` selection is honest, and it is not
/// "this check is green on this ref" — so `filtered` and `empty` are refused.
/// So is `fast`: the rust-tests fast tier deferred every test that ran past its
/// per-test budget, so its green never speaks for the whole suite.
///
/// It is refusal by ASSERTION rather than a requirement that the row claim
/// `full`, and the store is why. Only nextest reports a selection kind at all;
/// tsc records `unknown` and every non-parsed lane records no
/// `target_results_json` whatsoever. Across the whole result store there is not
/// one reusable PASSING row carrying `full` — every `full` row is a rust-tests
/// red. Requiring `full` would therefore have foreclosed all 28 lanes forever,
/// the same shape of error as the `EXISTS(check_test_results)` guard this
/// deliberately does not carry: a green with zero per-test rows is the ordinary
/// case (rust-fmt alone has thousands), and `reusable = 1` already encodes
/// non-empty selection where it is meaningful, since an empty selection forces
/// `reusable = 0`.
///
/// Toolchain drift is the reuse guard's to refuse, not this function's: the
/// verdict environment carries the versions of the check's declared runtime
/// instruments, so a verdict produced under another version of one of them
/// never reaches here.
fn selection_is_narrowed(parsed: Option<&str>) -> bool {
    parsed
        .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok())
        .is_some_and(|parsed| matches!(parsed.selection.as_str(), "filtered" | "empty" | "fast"))
}

/// Resolve the gated ref and compute the check identity a verdict on it must
/// have. `None` whenever the coordinate cannot be established, which the caller
/// reads as `NoEvidence`.
async fn check_verdict_coordinate(
    ctx: &GateContext<'_>,
    issue_uri: &str,
    check_name: &str,
) -> Option<CheckVerdictCoordinate> {
    let (project_id, repository, branch, integration_target) =
        gated_ref(ctx, issue_uri).await.ok().flatten()?;
    let source_db = ctx.db_for_issue(issue_uri).await;
    let repository = PathBuf::from(repository);
    let jj_binary_path = ctx.orch().jj_binary_path.clone();
    let config_dir = ctx.orch().config_dir.clone();
    let coordinate_repository = {
        let jj_binary_path = jj_binary_path.clone();
        let config_dir = config_dir.clone();
        let repository = repository.clone();
        tokio::task::spawn_blocking(move || {
            let jj = JjEnv::resolve(&jj_binary_path, &config_dir);
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &repository)
        })
        .await
        .ok()?
        .ok()?
    };
    let commit = cairn_vcs::resolve_coordinate(&coordinate_repository, &branch)
        .await
        .ok()?;
    // The loader resolves the project's selected source once and is where the
    // execution gate lives: a project whose checks may not execute declares
    // none here. Revision, contract and policy all come from that one read.
    let CommitChecksContract {
        contract:
            ChecksContract {
                checks,
                extra_inputs,
                ..
            },
        governing_revision,
        workspace_policy,
        ..
    } = load_checks_contract_at_commit(
        &source_db,
        &ctx.orch().config_dir,
        &project_id,
        &repository,
        &commit,
    )
    .await?;
    let check = checks.get(check_name)?;
    // A Workspace lane that populates mutable checkout content records no
    // reusable verdict, so nothing in the store can answer for this ref.
    if workspace_policy
        .as_ref()
        .is_some_and(|policy| !workspace_inputs_reusable(policy))
    {
        return None;
    }

    let jj = JjEnv::resolve(&jj_binary_path, &config_dir);
    let tree_hash = cairn_core_base::jj::logical_tree_hash(&jj, &repository, &commit).ok()?;
    let entries = cairn_core_base::jj::tree_entries(&jj, &repository, &commit).ok();
    let blobs = TreeBlobs {
        jj: &jj,
        repository: &repository,
    };
    let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
    // A Workspace verdict answers only for code whose runner honours the sealed
    // declarations; this ref's evaluated tree is asked, as its lanes were.
    if workspace_policy.is_some()
        && crate::execution::inputs::workspace_runner_support(&snapshot).is_err()
    {
        return None;
    }
    let inputs = ResolvedInputs::resolve(&checks, &extra_inputs, &snapshot);
    // A base-relative verdict answers for its tree measured against one change,
    // so the coordinate names the change the branch's own cadences measure: its
    // fork point with its integration target. One that cannot be resolved names
    // none, and no verdict answers it.
    // A base-subtracting verdict is likewise keyed by the base finding set its
    // lane was shipped, read from that same fork point; without one it has no
    // key a branch lane records under.
    let subtracts = crate::execution::lint_baseline::subtracts_base_findings(check_name);
    let mut changed = None;
    let mut base_entries = None;
    let mut base_findings = None;
    if is_base_relative(check_name, check) || subtracts {
        if let Ok(fork) =
            cairn_vcs::merge_base(&coordinate_repository, &commit, &integration_target).await
        {
            changed = cairn_core_base::jj::logical_changed_files(
                &jj,
                &coordinate_repository,
                &fork.base,
                &commit,
            )
            .ok();
            base_entries = crate::execution::checks::key_base_entries(
                &checks,
                &jj,
                &coordinate_repository,
                &fork.base,
                &commit,
                changed.as_deref().unwrap_or(&[]),
            );
            if subtracts {
                let (jj, object_repository, repository, base, head, label, name, project) = (
                    jj.clone(),
                    repository.clone(),
                    coordinate_repository.clone(),
                    fork.base.clone(),
                    commit.clone(),
                    integration_target.clone(),
                    check_name.to_string(),
                    project_id.clone(),
                );
                let db = ctx.db_for_issue(issue_uri).await;
                let governing = crate::execution::lint_baseline::BaselineGoverning::sealed(
                    &governing_revision,
                    &checks,
                    &extra_inputs,
                    workspace_policy.as_ref(),
                );
                base_findings = tokio::task::spawn_blocking(move || {
                    crate::execution::lint_baseline::lint_baseline_for(
                        &crate::execution::lint_baseline::LintBaselineSource {
                            governing: &governing,
                            jj: &jj,
                            object_repository: &object_repository,
                            repository: &repository,
                            base: &base,
                            head: &head,
                            base_label: Some(&label),
                        },
                        db,
                        &project,
                        [name.as_str()],
                    )
                })
                .await
                .ok()?;
            }
        }
        if subtracts && changed.is_none() {
            return None;
        }
    }
    let basis = match changed.as_deref() {
        Some(changed) => ChangeBasis::Against {
            changed,
            base_entries: base_entries.as_deref(),
            base_findings: base_findings.as_ref(),
        },
        None => ChangeBasis::Unknown,
    };
    let input_hash = check_result_key(
        check,
        inputs.for_check(check_name),
        entries.as_deref(),
        &tree_hash,
        &check_platform_identity(),
        check_toolchain_identity(),
        CheckChange {
            name: check_name,
            basis,
        },
    );
    // The same fold the write, review and status paths key Workspace lanes by.
    let input_hash = match &workspace_policy {
        Some(policy) => workspace_input_hash(&input_hash, check, policy, &extra_inputs),
        None => input_hash,
    };
    let runtime = crate::execution::check_identity::verdict_runtime(check);
    let scope = if runtime.reuse_refusal().is_some() {
        CheckVerdictScope::ExactHead { commit, tree_hash }
    } else {
        CheckVerdictScope::ByKey
    };
    let expected_toolchain = cairn_checkenv::expected_toolchain_identity_in(&repository);
    Some(CheckVerdictCoordinate {
        project_id,
        check_name: check_name.to_string(),
        input_hash,
        governing_revision,
        scope,
        verdict_platforms: verdict_platforms(check),
        verdict_environment_hash: cairn_checkenv::verdict_environment_with_runtime(
            &cairn_checkenv::verdict_environment_hash(verdict_environment_names(check), |name| {
                std::env::var(name).ok()
            }),
            &crate::execution::check_identity::expected_verdict_runtime(
                &runtime,
                &expected_toolchain,
            ),
        ),
    })
}

/// The issue's project, repository, working branch, and that branch's
/// integration target — the ref a check verdict on that issue would be about,
/// and what its change is measured against. The newest branched job wins, which
/// is the same branch every other surface calls "the issue's branch".
async fn gated_ref(
    ctx: &GateContext<'_>,
    issue_uri: &str,
) -> DbResult<Option<(String, String, String, String)>> {
    let uri = issue_uri.to_string();
    ctx.db_for_issue(issue_uri)
        .await
        .read(move |conn| {
            let uri = uri.clone();
            Box::pin(async move {
                let Some(issue) = resolve_issue_uri(conn, &uri).await? else {
                    return Ok(None);
                };
                let mut rows = conn
                    .query(
                        "SELECT i.project_id, p.repo_path, j.branch,
                                COALESCE(j.base_branch, p.default_branch, 'main')
                           FROM issues i
                           JOIN projects p ON p.id = i.project_id
                           JOIN jobs j ON j.issue_id = i.id AND j.branch IS NOT NULL
                          WHERE i.id = ?1
                          ORDER BY j.created_at DESC, j.rowid DESC
                          LIMIT 1",
                        params![issue.issue_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let (Some(repository), Some(branch)) = (row.opt_text(1)?, row.opt_text(2)?) else {
                    return Ok(None);
                };
                Ok(Some((row.text(0)?, repository, branch, row.text(3)?)))
            })
        })
        .await
}

/// A fact source that does not exist in the shipped vocabulary, standing in for
/// the deliberately open `decision` arm. Shared with the registry tests, which
/// assert that registering it moves the shared authoring surface too.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::execution::cache::{FreshCheckObservationWrite, SealedCheckCoordinate};

    /// A genuine reusable green in the rust-fmt SHAPE: no parse and no per-test
    /// rows at all. That population is the overwhelming majority of the result
    /// store, and getting it wrong is how a verdict guard forecloses every lane.
    pub(crate) fn green_observation(
        id: &str,
        project_id: &str,
        input: &str,
        tree: &str,
        environment: &str,
    ) -> FreshCheckObservationWrite {
        FreshCheckObservationWrite {
            executor_protocol_version: None,
            manual_handle: None,
            publication_id: None,
            sealed_coordinate: SealedCheckCoordinate::new(
                "commit-gated",
                ConfigRevision::InTreeCommit("commit-gated".to_string()),
                tree,
                input,
            ),
            id: id.to_string(),
            public_handle: format!("{id:0<24}"),
            infra_reset_scopes: Vec::new(),
            nested_sandbox_lane: None,
            compile_diagnostic_json: None,
            failure_signature: None,
            placement_facts: None,
            substrate_shape: None,
            selection: None,
            deferred_count: 0,
            plan_audit_state: None,
            plan_audit_note: None,
            audit_findings: Vec::new(),
            phases: None,
            execution_warmth: None,
            cell_origin: None,
            build_jobs: None,
            project_id: project_id.to_string(),
            commit_sha: "commit-gated".to_string(),
            governing_revision: ConfigRevision::InTreeCommit("commit-gated".to_string()),
            tree_hash: tree.to_string(),
            check_name: "rust-fmt".to_string(),
            input_hash: input.to_string(),
            environment_fingerprint: environment.to_string(),
            verdict_platform: Some("linux".to_string()),
            verdict_arch: Some("x86_64".to_string()),
            verdict_environment_hash: Some(environment.to_string()),
            exit_code: 0,
            verdict: "passed".to_string(),
            failure_kind: None,
            complete: true,
            reusable: true,
            non_reusable_reason: None,
            parser_version: 1,
            result_schema_version: CHECK_RESULT_SCHEMA_VERSION as i64,
            ran_at: 100,
            duration_ms: 50,
            job_id: None,
            run_id: None,
            cadence: "write".to_string(),
            executor_id: None,
            executor_device_id: None,
            executor_connection_generation: None,
            executor_cell_id: None,
            executor_lease_epoch: None,
            executor_started_at_unix_ms: None,
            executor_finished_at_unix_ms: None,
            runner_build_id: Some(cairn_checkenv::implementation_identity().to_string()),
            check_semantics_id: Some(cairn_checkenv::check_semantics_identity().to_string()),
            toolchain_fingerprint: Some("tools".to_string()),
            output_tail: "ok".to_string(),
            target_results_json: None,
            tests: Vec::new(),
        }
    }

    #[derive(Debug)]
    pub(crate) struct DecisionFact;

    const DECISION_FIELDS: &[(&str, FieldKind)] = &[
        ("decision", FieldKind::Scalar),
        ("state", FieldKind::Scalar),
    ];

    impl GateFact for DecisionFact {
        fn fact(&self) -> &'static str {
            "decision"
        }

        fn fields(&self) -> &'static [(&'static str, FieldKind)] {
            DECISION_FIELDS
        }

        fn example(&self) -> TriggerClause {
            BTreeMap::from([
                ("fact".into(), Value::String("decision".into())),
                ("decision".into(), Value::from(12)),
                ("state".into(), Value::String("ratified".into())),
            ])
        }

        fn validate(&self, _clause: &TriggerClause) -> Result<(), String> {
            Ok(())
        }

        fn resolve<'a>(
            &'a self,
            _ctx: &'a GateContext<'a>,
            clause: &'a TriggerClause,
        ) -> BoxFuture<'a, DbResult<GateOutcome>> {
            Box::pin(async move {
                Ok(match clause_str(clause, "state") {
                    Some("ratified") => GateOutcome::Satisfied,
                    _ => GateOutcome::NoEvidence,
                })
            })
        }

        fn foreclosed<'a>(
            &'a self,
            _ctx: &'a GateContext<'a>,
            _clause: &'a TriggerClause,
        ) -> BoxFuture<'a, DbResult<Option<String>>> {
            Box::pin(async move { Ok(None) })
        }

        fn render(&self, clause: &TriggerClause) -> String {
            format!(
                "decision {} {}",
                clause
                    .get("decision")
                    .map(scalar_phrase)
                    .unwrap_or_default(),
                field_phrase(clause, "state", "decided")
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::cache::{
        record_fresh_check_observation, CheckTestResultRow, FreshCheckObservationWrite,
        SealedCheckCoordinate,
    };
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, SearchIndex};

    const TREE: &str = "tree-gated";
    const INPUT: &str = "input-gated";
    const ENVIRONMENT: &str = "env-gated";

    fn clause(pairs: &[(&str, Value)]) -> TriggerClause {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), value.clone()))
            .collect()
    }

    fn text(value: &str) -> Value {
        Value::String(value.to_string())
    }

    async fn gate_env(name: &str) -> (Orchestrator, Arc<LocalDb>) {
        let db = Arc::new(migrated_test_db(name).await);
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p1', 'default', 'Cairn', 'CAIRN', '/tmp/cairn', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES ('i1', 'p1', 123, 'Target', 'active', 'active', 'none', 1, 1);
            ",
        )
        .await
        .unwrap();
        (orch, db)
    }

    async fn set_issue_status(db: &LocalDb, status: &str) {
        db.execute(
            "UPDATE issues SET status = ?1 WHERE id = 'i1'",
            (status.to_string(),),
        )
        .await
        .unwrap();
    }

    fn issue_clause(fact: &str, extra: &[(&str, Value)]) -> TriggerClause {
        let mut pairs = vec![("fact", text(fact)), ("issue", text("cairn://p/CAIRN/123"))];
        pairs.extend(extra.iter().cloned());
        clause(&pairs)
    }

    async fn seed_request_evidence(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
             VALUES('evidence-cohort','default','rebuild','open',1,1);
             INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
             VALUES('request-1','default','rebuild','install','evidence-cohort','accepted',1,1);"
        ).await.unwrap();
    }

    #[tokio::test]
    async fn request_gate_resolves_after_missed_notification_and_reboot_from_private_db() {
        let (orch, db) = gate_env("request-level").await;
        seed_request_evidence(&db).await;
        let mut accepted = RequestFact.example();
        accepted.insert("outcome".into(), text("accepted"));
        let done = RequestFact.example();
        let ctx = GateContext::new(&orch, 1);
        // State alone is never operator-accepted membership.
        assert_eq!(
            RequestFact.resolve(&ctx, &accepted).await.unwrap(),
            GateOutcome::NoEvidence
        );
        assert_eq!(
            RequestFact.resolve(&ctx, &done).await.unwrap(),
            GateOutcome::NoEvidence
        );
        db.execute("UPDATE requests SET state='done' WHERE id='request-1'", ())
            .await
            .unwrap();

        // No evidence-change notifier is called. Recreate both connection and
        // orchestrator; the only evidence carried across boot is the database.
        let reopened = Arc::new(LocalDb::open(db.path()).await.unwrap());
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            reopened,
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let rebooted = Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build();
        let ctx = GateContext::new(&rebooted, 2);
        assert_eq!(
            RequestFact.resolve(&ctx, &done).await.unwrap(),
            GateOutcome::Satisfied
        );
        assert_eq!(
            RequestFact.resolve(&ctx, &accepted).await.unwrap(),
            GateOutcome::NoEvidence
        );
        assert!(RequestFact.foreclosed(&ctx, &done).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn request_gate_unreadable_is_not_missing_and_terminal_refusals_foreclose() {
        let (orch, db) = gate_env("request-unreadable").await;
        seed_request_evidence(&db).await;
        let done = RequestFact.example();
        let ctx = GateContext::new(&orch, 1);
        for state in ["open", "failed"] {
            db.execute("UPDATE requests SET state=?1", params![state])
                .await
                .unwrap();
            assert_eq!(
                RequestFact.resolve(&ctx, &done).await.unwrap(),
                GateOutcome::NoEvidence
            );
            assert!(RequestFact.foreclosed(&ctx, &done).await.unwrap().is_none());
        }
        for state in ["declined", "withdrawn"] {
            let (terminal_orch, terminal_db) = gate_env("request-terminal-refusal").await;
            seed_request_evidence(&terminal_db).await;
            let terminal_ctx = GateContext::new(&terminal_orch, 1);
            terminal_db
                .execute(
                    "UPDATE requests SET state=?1,report_json=?2",
                    params![
                        state,
                        serde_json::json!({"reason":"operator declined this change"}).to_string()
                    ],
                )
                .await
                .unwrap();
            let reason = RequestFact
                .foreclosed(&terminal_ctx, &done)
                .await
                .unwrap()
                .unwrap();
            if state == "declined" {
                assert!(reason.contains("operator declined this change"));
            }
        }
        let mut missing = done.clone();
        missing.insert("request".into(), text("cairn://requests/missing"));
        assert!(RequestFact
            .foreclosed(&ctx, &missing)
            .await
            .unwrap()
            .unwrap()
            .contains("no longer exists"));
        db.execute_script("ALTER TABLE requests RENAME TO requests_unreadable;")
            .await
            .unwrap();
        assert!(RequestFact.resolve(&ctx, &done).await.is_err());
        assert!(RequestFact.foreclosed(&ctx, &done).await.is_err());
    }

    #[test]
    fn request_gates_require_exact_uri_and_closed_scalar_outcome() {
        let vocabulary = GateVocabulary::default();
        let valid = RequestFact.example();
        vocabulary.validate(&valid).unwrap();
        for uri in [
            "cairn://requests",
            "request-1",
            "cairn://requests/r?state=open",
            "cairn://requests/r/",
            "cairn://requests/r/accepted",
            "cairn:~/requests/r",
        ] {
            let mut invalid = valid.clone();
            invalid.insert("request".into(), text(uri));
            assert!(vocabulary.validate(&invalid).is_err(), "{uri}");
        }
        for outcome in [Value::Null, text("failed"), serde_json::json!(["done"])] {
            let mut invalid = valid.clone();
            invalid.insert("outcome".into(), outcome);
            assert!(vocabulary.validate(&invalid).is_err());
        }
        let mut invalid = valid;
        invalid.insert("ask".into(), text("latest"));
        assert!(vocabulary.validate(&invalid).is_err());
    }

    #[test]
    fn request_acceptance_is_historical_membership_not_current_state() {
        use cairn_common::requests::RequestState::*;
        for state in [Open, Accepted, Acting, Done, Failed, Declined, Withdrawn] {
            assert_eq!(
                request_evidence_outcome(Some((state, true)), true),
                GateOutcome::Satisfied
            );
        }
        // Linked success can fulfill a request without ever accepting it.
        assert_eq!(
            request_evidence_outcome(Some((Done, false)), true),
            GateOutcome::NoEvidence
        );
        assert_eq!(
            request_evidence_outcome(Some((Accepted, false)), true),
            GateOutcome::NoEvidence
        );
        assert_eq!(
            request_evidence_outcome(Some((Done, false)), false),
            GateOutcome::Satisfied
        );
        for state in [Open, Accepted, Acting, Failed] {
            assert_eq!(
                request_evidence_outcome(Some((state, true)), false),
                GateOutcome::NoEvidence
            );
        }
        for state in [Declined, Withdrawn] {
            assert_eq!(
                request_evidence_outcome(Some((state, false)), true),
                GateOutcome::Refuted
            );
            assert_eq!(
                request_evidence_outcome(Some((state, true)), false),
                GateOutcome::Refuted
            );
        }
        assert_eq!(request_evidence_outcome(None, true), GateOutcome::Refuted);
        assert_eq!(request_evidence_outcome(None, false), GateOutcome::Refuted);
    }

    // -- authoring refusals ------------------------------------------------

    #[test]
    fn gate_authoring_round_trips_lossless_mappings_and_refuses_without_guessing() {
        use super::super::authoring::parse_authored_after;
        use serde_json::json;

        let vocabulary = GateVocabulary::default();
        let parse = |input: &TriggerClause, adjustments: &mut Vec<Adjustment>| {
            parse_authored_after(Some(&json!([input])), "payload.after", adjustments)
        };
        for source in vocabulary.sources() {
            let canonical = source.example();
            let mut notes = Vec::new();
            assert_eq!(
                parse(&canonical, &mut notes).unwrap().as_slice(),
                std::slice::from_ref(&canonical)
            );
            assert!(notes.is_empty());

            if let Some(key) = ["resolution", "state", "outcome", "verdict"]
                .into_iter()
                .find(|key| canonical.contains_key(*key))
            {
                for alias in ["resolution", "state", "outcome", "verdict", "status"] {
                    if alias == key {
                        continue;
                    }
                    let mut authored = canonical.clone();
                    let value = authored.remove(key).unwrap();
                    authored.insert(alias.into(), value);
                    let mut notes = Vec::new();
                    let mapped = parse(&authored, &mut notes).unwrap();
                    assert_eq!(mapped.as_slice(), std::slice::from_ref(&canonical));
                    assert_eq!(notes.len(), 1);
                    assert_eq!(notes[0].location, format!("payload.after[0].{alias}"));
                    assert_eq!(parse(&mapped[0], &mut Vec::new()).unwrap(), mapped);

                    authored.insert(alias.into(), text("banana"));
                    let error = parse(&authored, &mut Vec::new()).unwrap_err();
                    let mut invalid = canonical.clone();
                    invalid.insert(key.into(), text("banana"));
                    assert!(error.starts_with("Adjusted: "), "{error}");
                    assert!(
                        error.ends_with(&vocabulary.validate(&invalid).unwrap_err()),
                        "{error}"
                    );
                    assert!(!error.contains("Corrected:"), "{error}");

                    authored.insert(key.into(), canonical[key].clone());
                    let error = parse(&authored, &mut Vec::new()).unwrap_err();
                    assert!(error.contains("names its outcome twice"), "{error}");
                    assert!(!error.contains("Corrected:"), "{error}");
                }
            }

            for (key, value) in [("unexpected", text("keep me")), ("fact", Value::Null)] {
                let mut invalid = canonical.clone();
                invalid.insert(key.into(), value);
                let error = parse(&invalid, &mut Vec::new()).unwrap_err();
                assert!(!error.contains("Corrected:"), "{error}");
            }
        }

        for (alias, fact, key, implied) in [
            ("issue_merged", "issue_resolution", "resolution", "merged"),
            ("issue_closed", "issue_resolution", "resolution", "closed"),
            ("issue_done", "issue_resolution", "resolution", "done"),
            ("pr_merged", "pr_state", "state", "merged"),
        ] {
            let mut notes = Vec::new();
            let mut authored = issue_clause(alias, &[]);
            let canonical = issue_clause(fact, &[(key, text(implied))]);
            assert_eq!(
                parse(&authored, &mut notes).unwrap().as_slice(),
                std::slice::from_ref(&canonical)
            );
            assert_eq!(notes.len(), 1);
            assert_eq!(notes[0].location, "payload.after[0].fact");
            assert_eq!(parse(&canonical, &mut Vec::new()).unwrap(), [canonical]);

            authored.insert(key.into(), text("banana"));
            let error = parse(&authored, &mut Vec::new()).unwrap_err();
            assert!(
                error.contains(&format!("implies {key}=\"{implied}\"")),
                "{error}"
            );
            assert!(
                error.contains(&format!("supplied {key}=\"banana\"")),
                "{error}"
            );
            assert!(!error.contains("Corrected:"), "{error}");
        }
    }

    #[test]
    fn the_documented_vocabulary_table_validates_as_written() {
        let vocabulary = GateVocabulary::default();
        for case in [
            issue_clause("issue_resolution", &[("resolution", text("merged"))]),
            issue_clause("issue_resolution", &[]),
            issue_clause(
                "issue_resolution",
                &[("resolution", Value::from(vec!["merged", "closed"]))],
            ),
            issue_clause("pr_state", &[("state", text("merged"))]),
            issue_clause("artifact_confirmed", &[("artifact", text("plan"))]),
            issue_clause(
                "check_verdict",
                &[("check", text("rust-tests")), ("verdict", text("passed"))],
            ),
            clause(&[
                ("fact", text("clock")),
                ("notBefore", text("2026-09-05T12:00:00Z")),
            ]),
            clause(&[
                ("fact", text("tenet_verdict")),
                ("tenet", text("cairn://p/CAIRN/tenets/12")),
                ("outcome", text("answered")),
            ]),
        ] {
            vocabulary
                .validate(&case)
                .unwrap_or_else(|why| panic!("{case:?} is refused: {why}"));
        }
    }

    // -- issue_resolution ---------------------------------------------------

    #[tokio::test]
    async fn issue_resolution_reuses_the_shared_membership_matcher() {
        let (orch, db) = gate_env("gate-issue-array.db").await;
        let ctx = GateContext::new(&orch, 0);
        let either = issue_clause(
            "issue_resolution",
            &[("resolution", Value::from(vec!["merged", "closed"]))],
        );
        let any = issue_clause("issue_resolution", &[]);

        for resolution in ["merged", "closed"] {
            set_issue_status(&db, resolution).await;
            assert_eq!(
                IssueResolutionFact.resolve(&ctx, &either).await.unwrap(),
                GateOutcome::Satisfied
            );
            assert_eq!(
                IssueResolutionFact.resolve(&ctx, &any).await.unwrap(),
                GateOutcome::Satisfied,
                "an omitted field means any, over the values this fact can bear"
            );
            assert_eq!(
                IssueResolutionFact.foreclosed(&ctx, &either).await.unwrap(),
                None
            );
        }
    }

    #[tokio::test]
    async fn a_missing_issue_forecloses_rather_than_waiting_forever() {
        let (orch, _db) = gate_env("gate-issue-missing.db").await;
        let ctx = GateContext::new(&orch, 0);
        let gone = clause(&[
            ("fact", text("issue_resolution")),
            ("issue", text("cairn://p/CAIRN/999")),
            ("resolution", text("merged")),
        ]);
        assert_eq!(
            IssueResolutionFact.resolve(&ctx, &gone).await.unwrap(),
            GateOutcome::NoEvidence
        );
        assert!(IssueResolutionFact
            .foreclosed(&ctx, &gone)
            .await
            .unwrap()
            .is_some());
    }

    // -- pr_state -----------------------------------------------------------

    async fn set_pr_status(db: &LocalDb, status: &str) {
        db.execute(
            "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                        target_branch, status, opened_at, updated_at)
             VALUES ('mr1', 'j1', 'p1', 'i1', 'PR', 'feature', 'main', ?1, 1, 1)
             ON CONFLICT(id) DO UPDATE SET status = excluded.status",
            (status.to_string(),),
        )
        .await
        .unwrap();
    }

    /// A deleted target forecloses every issue-scoped fact, while "no pull
    /// request yet" and an unreachable project stay silent.
    #[tokio::test]
    async fn a_deleted_target_forecloses_where_no_pr_yet_and_an_unseen_project_do_not() {
        let (orch, db) = gate_env("gate-deleted-target.db").await;
        let ctx = GateContext::new(&orch, 0);
        let pr = issue_clause("pr_state", &[("state", text("merged"))]);
        let artifact = issue_clause("artifact_confirmed", &[("artifact", text("plan"))]);
        let check = issue_clause(
            "check_verdict",
            &[("check", text("rust-tests")), ("verdict", text("passed"))],
        );
        let unseen = clause(&[
            ("fact", text("pr_state")),
            ("issue", text("cairn://p/ELSEWHERE/1")),
            ("state", text("merged")),
        ]);

        assert_eq!(
            PrStateFact.foreclosed(&ctx, &pr).await.unwrap(),
            None,
            "no PR yet"
        );
        assert_eq!(
            ArtifactConfirmedFact
                .foreclosed(&ctx, &artifact)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            CheckVerdictFact.foreclosed(&ctx, &check).await.unwrap(),
            None
        );
        assert_eq!(
            PrStateFact.foreclosed(&ctx, &unseen).await.unwrap(),
            None,
            "a project this host cannot see is silence"
        );

        db.execute("DELETE FROM issues WHERE id = 'i1'", ())
            .await
            .unwrap();
        assert_eq!(
            PrStateFact.resolve(&ctx, &pr).await.unwrap(),
            GateOutcome::NoEvidence
        );
        let gone = Some("cairn://p/cairn/123 no longer exists".to_string());
        assert_eq!(PrStateFact.foreclosed(&ctx, &pr).await.unwrap(), gone);
        assert_eq!(
            ArtifactConfirmedFact
                .foreclosed(&ctx, &artifact)
                .await
                .unwrap(),
            gone
        );
        assert_eq!(
            CheckVerdictFact.foreclosed(&ctx, &check).await.unwrap(),
            gone
        );
        assert_eq!(PrStateFact.foreclosed(&ctx, &unseen).await.unwrap(), None);
    }

    #[tokio::test]
    async fn pr_state_separates_not_yet_from_evidence_against() {
        let (orch, db) = gate_env("gate-pr-state.db").await;
        let ctx = GateContext::new(&orch, 0);
        let merged = issue_clause("pr_state", &[("state", text("merged"))]);

        assert_eq!(
            PrStateFact.resolve(&ctx, &merged).await.unwrap(),
            GateOutcome::NoEvidence,
            "no pull request at all is silence"
        );

        set_pr_status(&db, "open").await;
        assert_eq!(
            PrStateFact.resolve(&ctx, &merged).await.unwrap(),
            GateOutcome::NoEvidence,
            "an open PR has not answered the question yet"
        );
        assert_eq!(PrStateFact.foreclosed(&ctx, &merged).await.unwrap(), None);

        set_pr_status(&db, "merged").await;
        assert_eq!(
            PrStateFact.resolve(&ctx, &merged).await.unwrap(),
            GateOutcome::Satisfied
        );

        set_pr_status(&db, "closed").await;
        assert_eq!(
            PrStateFact.resolve(&ctx, &merged).await.unwrap(),
            GateOutcome::Refuted
        );
        assert!(PrStateFact
            .foreclosed(&ctx, &merged)
            .await
            .unwrap()
            .is_some());
    }

    // -- artifact_confirmed -------------------------------------------------

    #[tokio::test]
    async fn artifact_confirmed_waits_and_never_forecloses_while_its_issue_exists() {
        let (orch, db) = gate_env("gate-artifact.db").await;
        let ctx = GateContext::new(&orch, 0);
        let plan = issue_clause("artifact_confirmed", &[("artifact", text("plan"))]);
        db.execute_script(
            "
            INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
             VALUES ('j1', 'p1', 'i1', 'complete', 1, 1);
            INSERT INTO artifacts(id, job_id, artifact_type, data, confirmed, created_at, updated_at)
             VALUES ('a1', 'j1', 'plan', '{}', 0, 1, 1);
            ",
        )
        .await
        .unwrap();

        assert_eq!(
            ArtifactConfirmedFact.resolve(&ctx, &plan).await.unwrap(),
            GateOutcome::NoEvidence,
            "an unconfirmed plan is not yet, never no"
        );
        assert_eq!(
            ArtifactConfirmedFact.foreclosed(&ctx, &plan).await.unwrap(),
            None
        );

        db.execute("UPDATE artifacts SET confirmed = 1 WHERE id = 'a1'", ())
            .await
            .unwrap();
        assert_eq!(
            ArtifactConfirmedFact.resolve(&ctx, &plan).await.unwrap(),
            GateOutcome::Satisfied
        );
        assert_eq!(
            ArtifactConfirmedFact
                .resolve(
                    &ctx,
                    &issue_clause("artifact_confirmed", &[("artifact", text("create-pr"))])
                )
                .await
                .unwrap(),
            GateOutcome::NoEvidence,
            "a confirmed plan says nothing about a confirmed PR"
        );
    }

    // -- check_verdict ------------------------------------------------------

    /// The default fixture is the rust-fmt SHAPE: a genuine reusable green that
    /// persists no parse and no per-test rows at all. That population is the
    /// overwhelming majority of the result store, and getting it wrong is how a
    /// verdict guard forecloses every lane.
    fn observation(id: &str, input: &str) -> FreshCheckObservationWrite {
        super::test_support::green_observation(id, "p1", input, TREE, ENVIRONMENT)
    }

    fn reseal(mut observation: FreshCheckObservationWrite) -> FreshCheckObservationWrite {
        observation.sealed_coordinate = SealedCheckCoordinate::new(
            observation.commit_sha.clone(),
            observation.governing_revision.clone(),
            observation.tree_hash.clone(),
            observation.input_hash.clone(),
        );
        observation
    }

    fn coordinate(input: &str) -> CheckVerdictCoordinate {
        CheckVerdictCoordinate {
            project_id: "p1".to_string(),
            check_name: "rust-fmt".to_string(),
            input_hash: input.to_string(),
            governing_revision: ConfigRevision::InTreeCommit("commit-gated".to_string()),
            verdict_platforms: vec!["linux".to_string()],
            verdict_environment_hash: ENVIRONMENT.to_string(),
            scope: CheckVerdictScope::ByKey,
        }
    }

    /// A green nextest parse under `selection` whose one passing test is both
    /// tallied and stored, so recording judges it by its selection alone.
    fn parsed_as(
        mut observation: FreshCheckObservationWrite,
        selection: &str,
    ) -> FreshCheckObservationWrite {
        observation.target_results_json = Some(format!(
            "{{\"schemaVersion\":1,\"complete\":true,\"selection\":\"{selection}\",\"tests\":[{{\"id\":\"crate::the_test\",\"status\":\"passed\"}}],\"undeclaredSkips\":0,\"parser\":\"nextest\",\"passed\":1,\"failed\":0,\"suiteFailures\":0,\"skipped\":0,\"failures\":[]}}"
        ));
        observation.tests = vec![CheckTestResultRow {
            test_id: "crate::the_test".to_string(),
            status: "passed".to_string(),
            duration_ms: None,
            attempt_count: Some(1),
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
            duration_approximate: false,
        }];
        observation
    }

    fn passed() -> Value {
        text("passed")
    }

    #[tokio::test]
    async fn a_non_reusable_check_gate_needs_a_full_verdict_on_its_exact_head() {
        let (_orch, db) = gate_env("gate-check-exact-head.db").await;
        let input = "input-exact-head";
        let mut gate = coordinate(input);
        gate.scope = CheckVerdictScope::ExactHead {
            commit: "commit-gated".to_string(),
            tree_hash: TREE.to_string(),
        };
        let non_reusable = |id| {
            let mut row = observation(id, input);
            row.reusable = false;
            row.non_reusable_reason = Some("no declared toolchains".to_string());
            row
        };
        // Even the same tree and input hash cannot answer for another commit.
        let mut sibling = non_reusable("obs-other-head");
        sibling.commit_sha = "commit-sibling".to_string();
        sibling.governing_revision = ConfigRevision::InTreeCommit(sibling.commit_sha.clone());
        record_fresh_check_observation(db.clone(), reseal(sibling)).unwrap();
        assert_eq!(
            check_verdict_evidence(db.clone(), &gate, Some(&passed())).unwrap(),
            GateOutcome::NoEvidence
        );

        let mut filtered = parsed_as(non_reusable("obs-own-filtered"), "filtered");
        filtered.ran_at += 1;
        record_fresh_check_observation(db.clone(), reseal(filtered)).unwrap();
        assert_eq!(
            check_verdict_evidence(db.clone(), &gate, Some(&passed())).unwrap(),
            GateOutcome::NoEvidence
        );

        let mut partial = non_reusable("obs-own-partial");
        partial.selection = Some("partial".to_string());
        partial.ran_at += 2;
        record_fresh_check_observation(db.clone(), reseal(partial)).unwrap();
        assert_eq!(
            check_verdict_evidence(db.clone(), &gate, Some(&passed())).unwrap(),
            GateOutcome::NoEvidence
        );

        let mut own = non_reusable("obs-own-full");
        own.ran_at += 3;
        record_fresh_check_observation(db.clone(), reseal(own)).unwrap();
        assert_eq!(
            check_verdict_evidence(db.clone(), &gate, Some(&passed())).unwrap(),
            GateOutcome::Satisfied
        );
        assert_eq!(
            check_verdict_evidence(db, &coordinate(input), Some(&passed())).unwrap(),
            GateOutcome::NoEvidence
        );
    }

    #[tokio::test]
    async fn an_unnarrowed_parse_still_satisfies_a_check_gate() {
        // tsc and every non-nextest parser record `unknown`; not one reusable
        // PASSING row in the whole store carries `full`.
        let (_orch, db) = gate_env("gate-check-unknown.db").await;
        for (id, input, selection) in [
            ("obs-unknown", "input-unknown", "unknown"),
            ("obs-full", "input-full", "full"),
        ] {
            let observed = parsed_as(observation(id, input), selection);
            record_fresh_check_observation(db.clone(), reseal(observed)).unwrap();
            assert_eq!(
                check_verdict_evidence(db.clone(), &coordinate(input), Some(&passed())).unwrap(),
                GateOutcome::Satisfied,
                "a {selection} selection is not a narrowed one"
            );
        }
    }

    #[tokio::test]
    async fn a_passed_row_that_is_not_a_verdict_never_satisfies_a_check_gate() {
        let (_orch, db) = gate_env("gate-check-discipline.db").await;

        // Non-reusable.
        let mut not_reusable = observation("obs-not-reusable", "input-not-reusable");
        not_reusable.reusable = false;
        not_reusable.non_reusable_reason = Some("test selection was empty".to_string());
        record_fresh_check_observation(db.clone(), reseal(not_reusable)).unwrap();

        // Carries a failure kind.
        let mut abnormal = observation("obs-failure-kind", "input-failure-kind");
        abnormal.failure_kind = Some("timed_out".to_string());
        record_fresh_check_observation(db.clone(), reseal(abnormal)).unwrap();

        // Ran on a platform the project does not gate on.
        let mut elsewhere = observation("obs-platform", "input-platform");
        elsewhere.verdict_platform = Some("windows".to_string());
        record_fresh_check_observation(db.clone(), reseal(elsewhere)).unwrap();

        // Incomplete: the producer never enumerated its selected manifest.
        let mut incomplete = observation("obs-incomplete", "input-incomplete");
        incomplete.complete = false;
        record_fresh_check_observation(db.clone(), reseal(incomplete)).unwrap();

        // A narrowed, related-mode selection: honest, and not "green on this ref".
        let filtered = parsed_as(observation("obs-filtered", "input-filtered"), "filtered");
        record_fresh_check_observation(db.clone(), reseal(filtered)).unwrap();

        // A fast-tier green: everything past the per-test budget was deferred.
        let fast = parsed_as(observation("obs-fast", "input-fast"), "fast");
        record_fresh_check_observation(db.clone(), reseal(fast)).unwrap();

        for input in [
            "input-not-reusable",
            "input-failure-kind",
            "input-platform",
            "input-incomplete",
            "input-filtered",
            "input-fast",
        ] {
            assert_eq!(
                check_verdict_evidence(db.clone(), &coordinate(input), Some(&passed())).unwrap(),
                GateOutcome::NoEvidence,
                "{input} is a passed row, not a verdict"
            );
        }
    }

    #[tokio::test]
    async fn a_restamped_row_does_not_hold_the_gate_forever() {
        // The regression for the masked-verdict defect. `check_result_cache`'s
        // conflict key does not include `tree_hash`, and every evaluation
        // re-stamps the column, so ONE row carries whichever tree touched it
        // last. A guard that compared that column against the gated tree would
        // report NoEvidence forever the moment an unrelated evaluation of the
        // same inputs — a doc-only commit, exactly what input-hash keying exists
        // to serve — moved the stamp.
        let (_orch, db) = gate_env("gate-check-restamp.db").await;
        record_fresh_check_observation(db.clone(), observation("obs-at-gated-tree", INPUT))
            .unwrap();
        assert_eq!(
            check_verdict_evidence(db.clone(), &coordinate(INPUT), Some(&passed())).unwrap(),
            GateOutcome::Satisfied
        );

        // A later evaluation at a DIFFERENT whole tree, same input hash.
        let mut later = observation("obs-elsewhere", INPUT);
        later.tree_hash = "tree-doc-only-commit".to_string();
        later.commit_sha = "commit-doc-only".to_string();
        later.governing_revision = ConfigRevision::InTreeCommit("commit-doc-only".to_string());
        later.ran_at = 900;
        record_fresh_check_observation(db.clone(), reseal(later)).unwrap();

        let restamped = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT tree_hash, COUNT(*) FROM check_result_cache
                              WHERE input_hash = ?1 AND row_family = 'verdict'",
                            params![INPUT],
                        )
                        .await?;
                    let row = rows.next().await?.expect("the cache row survives");
                    Ok((row.text(0)?, row.i64(1)?))
                })
            })
            .await
            .unwrap();
        assert_eq!(
            restamped,
            ("tree-doc-only-commit".to_string(), 1),
            "one row, re-stamped onto the newer tree"
        );

        assert_eq!(
            check_verdict_evidence(db, &coordinate(INPUT), Some(&passed())).unwrap(),
            GateOutcome::Satisfied,
            "the verdict for these inputs is still authoritative after a re-stamp"
        );
    }

    #[tokio::test]
    async fn a_verdict_for_other_inputs_is_not_evidence_about_these() {
        // What actually discriminates content: the input hash, computed from the
        // gated ref's own check definition.
        let (_orch, db) = gate_env("gate-check-inputs.db").await;
        record_fresh_check_observation(db.clone(), observation("obs-other", "input-other"))
            .unwrap();
        assert_eq!(
            check_verdict_evidence(db, &coordinate(INPUT), Some(&passed())).unwrap(),
            GateOutcome::NoEvidence
        );
    }

    #[tokio::test]
    async fn a_red_verdict_refutes_a_green_gate_without_foreclosing_it() {
        let (orch, db) = gate_env("gate-check-red.db").await;
        let mut red = observation("obs-red", INPUT);
        red.exit_code = 1;
        red.verdict = "failed".to_string();
        record_fresh_check_observation(db.clone(), reseal(red)).unwrap();

        assert_eq!(
            check_verdict_evidence(db.clone(), &coordinate(INPUT), Some(&passed())).unwrap(),
            GateOutcome::Refuted
        );
        assert_eq!(
            check_verdict_evidence(db, &coordinate(INPUT), Some(&text("failed"))).unwrap(),
            GateOutcome::Satisfied
        );
        // A red is a fact about one tree. The next commit produces another.
        let ctx = GateContext::new(&orch, 0);
        let gate = issue_clause(
            "check_verdict",
            &[("check", text("rust-fmt")), ("verdict", text("passed"))],
        );
        assert_eq!(
            CheckVerdictFact.foreclosed(&ctx, &gate).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn an_unresolvable_gated_ref_is_silence_not_a_swept_failure() {
        let (orch, _db) = gate_env("gate-check-refless.db").await;
        let ctx = GateContext::new(&orch, 0);
        let gate = issue_clause(
            "check_verdict",
            &[("check", text("rust-fmt")), ("verdict", text("passed"))],
        );
        assert_eq!(
            CheckVerdictFact.resolve(&ctx, &gate).await.unwrap(),
            GateOutcome::NoEvidence,
            "an issue with no branch cannot poison the sweep"
        );
    }
}
