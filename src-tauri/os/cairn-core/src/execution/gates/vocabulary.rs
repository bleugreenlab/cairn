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
    check_result_key_for_executed_command, verdict_environment_names, verdict_platforms,
    workspace_input_hash, workspace_inputs_reusable, CHECK_RESULT_SCHEMA_VERSION,
};
use crate::execution::check_parsers::ParsedCheckResult;
use crate::execution::checks::{
    check_platform_identity, check_toolchain_identity, is_base_relative,
    load_checks_contract_at_commit, replan_one_check, ChangeBasis, CheckChange,
    CommitChecksContract,
};
use crate::execution::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot};
use crate::execution::selection::{related_check_command, whole_suite_command};
use crate::issues::relations::{canonicalize_issue_uri, resolve_issue_uri};
use crate::models::IssueStatus;
use crate::orchestrator::Orchestrator;
use crate::routes::{value_matches, FieldKind, TriggerClause};
use cairn_core_base::jj::JjEnv;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

pub(super) const GATE_CLAUSE_EXAMPLE: &str =
    r#"{"fact":"issue_resolution","issue":"cairn://p/PROJECT/N","resolution":"merged"}"#;

pub(crate) const GATE_RESOLUTIONS: &[&str] = &["merged", "closed", "done"];
pub(crate) const GATE_PR_STATES: &[&str] = &["open", "merged", "closed"];
pub(crate) const GATE_VERDICTS: &[&str] = &["passed", "failed"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateOutcome {
    Satisfied,
    Refuted,
    NoEvidence,
}

impl GateOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Satisfied => "satisfied",
            Self::Refuted => "refuted",
            Self::NoEvidence => "no_evidence",
        }
    }

    pub fn evidence_phrase(self) -> &'static str {
        match self {
            Self::Satisfied => "satisfied",
            Self::Refuted => "evidence says no",
            Self::NoEvidence => "no verdict yet",
        }
    }
}

pub struct GateContext<'a> {
    orch: &'a Orchestrator,
    now: i64,
}

impl<'a> GateContext<'a> {
    pub fn new(orch: &'a Orchestrator, now: i64) -> Self {
        Self { orch, now }
    }

    pub fn now(&self) -> i64 {
        self.now
    }

    pub(crate) fn orch(&self) -> &Orchestrator {
        self.orch
    }

    #[doc(hidden)]
    pub async fn db_for_issue(&self, issue_uri: &str) -> Arc<LocalDb> {
        match cairn_uri::parse_uri(issue_uri) {
            Some(cairn_uri::CairnResource::Issue { project, .. }) => {
                self.orch.db.for_project(&project).await
            }
            _ => self.orch.db.local.clone(),
        }
    }
}

pub trait GateFact: Send + Sync + std::fmt::Debug {
    fn fact(&self) -> &'static str;

    fn fields(&self) -> &'static [(&'static str, FieldKind)];

    fn example(&self) -> TriggerClause;

    fn validate(&self, clause: &TriggerClause) -> Result<(), String>;

    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>>;

    fn foreclosed<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>>;

    fn render(&self, clause: &TriggerClause) -> String;

    fn next_due_at(&self, _clause: &TriggerClause) -> Option<i64> {
        None
    }
}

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
                Arc::new(QueryFact),
            ],
        }
    }
}

impl GateVocabulary {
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

    pub fn fact_names(&self) -> Vec<&'static str> {
        self.sources.iter().map(|source| source.fact()).collect()
    }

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

    pub fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        let source = self.source_for(clause)?;
        validate_fields(source.as_ref(), clause)?;
        source.validate(clause)
    }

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
            Err(_) => render_clause(clause),
        }
    }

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

#[derive(Debug)]
struct QueryFact;

impl GateFact for QueryFact {
    fn fact(&self) -> &'static str {
        "query"
    }

    fn fields(&self) -> &'static [(&'static str, FieldKind)] {
        &[
            ("sql", FieldKind::Scalar),
            ("comparison", FieldKind::Scalar),
            ("threshold", FieldKind::Scalar),
        ]
    }

    fn example(&self) -> TriggerClause {
        BTreeMap::from([
            ("fact".into(), Value::from(self.fact())),
            ("sql".into(), Value::from("SELECT count(*) FROM executions")),
            ("comparison".into(), Value::from("=")),
            ("threshold".into(), Value::from(0)),
        ])
    }

    fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
        super::query::QuerySpec::parse(clause).map(|_| ())
    }

    fn resolve<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<GateOutcome>> {
        Box::pin(async move {
            let spec = super::query::QuerySpec::parse(clause).map_err(DbError::Row)?;
            let value = spec
                .read(&ctx.orch().db.local)
                .await
                .map_err(|error| DbError::Row(error.to_string()))?;
            Ok(if spec.matches(value) {
                GateOutcome::Satisfied
            } else {
                GateOutcome::Refuted
            })
        })
    }

    fn foreclosed<'a>(
        &'a self,
        _ctx: &'a GateContext<'a>,
        _clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(async { Ok(None) })
    }

    fn render(&self, clause: &TriggerClause) -> String {
        format!(
            "SQL query `{}` (wants {} {})",
            clause_str(clause, "sql").unwrap_or("?"),
            clause_str(clause, "comparison").unwrap_or("?"),
            field_phrase(clause, "threshold", "?")
        )
    }
}

fn render_clause(clause: &TriggerClause) -> String {
    serde_json::to_string(clause).unwrap_or_else(|_| format!("{clause:?}"))
}

fn clause_str<'a>(clause: &'a TriggerClause, key: &str) -> Option<&'a str> {
    clause.get(key).and_then(Value::as_str)
}

fn field_matches(clause: &TriggerClause, key: &str, actual: &str) -> Option<bool> {
    clause
        .get(key)
        .map(|expected| value_matches(&Value::String(actual.to_string()), expected))
}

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

fn issue_uri(clause: &TriggerClause) -> Result<String, String> {
    let raw = clause_str(clause, "issue")
        .ok_or_else(|| "a gate on an issue needs an 'issue' field".to_string())?;
    canonicalize_issue_uri(raw)
}

fn terminal_resolution(status: &IssueStatus) -> Option<&'static str> {
    match status {
        IssueStatus::Merged => Some("merged"),
        IssueStatus::Closed => Some("closed"),
        IssueStatus::Done => Some("done"),
        _ => None,
    }
}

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
    Missing,
    Unreachable,
    Live,
    Resolved { actual: &'static str, matched: bool },
}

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

async fn deleted_target(ctx: &GateContext<'_>, clause: &TriggerClause) -> DbResult<Option<String>> {
    let uri = issue_uri(clause).map_err(DbError::Row)?;
    Ok(match target_presence(ctx, &uri).await? {
        TargetPresence::Missing => Some(format!("{uri} no longer exists")),
        TargetPresence::Present | TargetPresence::Unreachable => None,
    })
}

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

#[doc(hidden)]
pub fn request_evidence_outcome(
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

pub(crate) const GATE_CRITERION_OUTCOMES: &[&str] = &["met", "missed", "answered"];

#[derive(Debug, Clone, Copy)]
pub struct CriterionFact;

const CRITERION_FIELDS: &[(&str, FieldKind)] = &[
    ("issue", FieldKind::Scalar),
    ("metric", FieldKind::Scalar),
    ("outcome", FieldKind::Scalar),
];

enum CriteriaEvidence {
    Missing,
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

#[doc(hidden)]
pub fn criterion_outcome(
    outcome: &str,
    states: &[cairn_db::storage::criteria::CriterionState],
    resolved: bool,
) -> (GateOutcome, Option<&'static str>) {
    use cairn_db::storage::criteria::CriterionState as S;
    let all = |f: fn(&S) -> bool| !states.is_empty() && states.iter().all(f);
    let any = |f: fn(&S) -> bool| states.iter().any(f);
    let settled = all(|state| state.is_terminal());
    if states.is_empty() {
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

pub(crate) const GATE_TENET_OUTCOMES: &[&str] = &["answered", "ratified"];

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
                TenetStatus::Approved | TenetStatus::Superseded | TenetStatus::Retired
                    if answered =>
                {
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

pub(crate) fn canonicalize_tenet_uri(raw: &str) -> Result<String, String> {
    let (project, number) = parse_tenet_uri(raw)?;
    Ok(crate::tenets::tenet_uri(&project, number))
}

fn tenet_address(clause: &TriggerClause) -> Result<(String, i64), String> {
    let raw = clause_str(clause, "tenet")
        .ok_or_else(|| "a tenet gate needs a 'tenet' field naming the tenet's URI".to_string())?;
    parse_tenet_uri(raw)
}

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

    fn foreclosed<'a>(
        &'a self,
        ctx: &'a GateContext<'a>,
        clause: &'a TriggerClause,
    ) -> BoxFuture<'a, DbResult<Option<String>>> {
        Box::pin(deleted_target(ctx, clause))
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

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct CheckVerdictCoordinate {
    pub project_id: String,
    pub check_name: String,
    pub input_hash: String,
    pub template_input_hash: Option<String>,
    pub governing_revision: ConfigRevision,
    pub verdict_platforms: Vec<String>,
    pub verdict_environment_hash: String,
    pub scope: CheckVerdictScope,
}

impl CheckVerdictCoordinate {
    fn lookup<'a>(&'a self, input_hash: &'a str) -> ReusableCheckLookup<'a> {
        ReusableCheckLookup {
            project_id: &self.project_id,
            check_name: &self.check_name,
            input_hash,
            verdict_platforms: &self.verdict_platforms,
            executor_ids: None,
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash: &self.verdict_environment_hash,
            result_schema_version: CHECK_RESULT_SCHEMA_VERSION as i64,
            governing_revision: &self.governing_revision,
        }
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub enum CheckVerdictScope {
    ByKey,
    ExactHead { commit: String, tree_hash: String },
}

#[doc(hidden)]
pub fn check_verdict_evidence(
    db: Arc<LocalDb>,
    coordinate: &CheckVerdictCoordinate,
    expected: Option<&Value>,
) -> Result<GateOutcome, String> {
    let lookup = coordinate.lookup(&coordinate.input_hash);
    let template_lookup = coordinate
        .template_input_hash
        .as_deref()
        .map(|input_hash| coordinate.lookup(input_hash));
    let evidence = match &coordinate.scope {
        CheckVerdictScope::ByKey => {
            let mut newest = get_reusable_check_result(db.clone(), lookup)?;
            if let Some(template_lookup) = template_lookup {
                let templated = get_reusable_check_result(db, template_lookup)?;
                newest = match (newest, templated) {
                    (Some(related), Some(templated))
                        if templated.entry.ran_at > related.entry.ran_at =>
                    {
                        Some(templated)
                    }
                    (related, templated) => related.or(templated),
                };
            }
            newest.map(|result| (result.entry.passed, result.entry.target_results_json))
        }
        CheckVerdictScope::ExactHead { commit, tree_hash } => {
            match (
                get_exact_check_observation(db.clone(), lookup, commit, tree_hash)?,
                template_lookup,
            ) {
                (None, Some(template_lookup)) => {
                    get_exact_check_observation(db, template_lookup, commit, tree_hash)?
                }
                (evidence, _) => evidence,
            }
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

fn selection_is_narrowed(parsed: Option<&str>) -> bool {
    parsed
        .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok())
        .is_some_and(|parsed| matches!(parsed.selection.as_str(), "filtered" | "empty" | "fast"))
}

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
    if workspace_policy.is_some()
        && crate::execution::inputs::workspace_runner_support(&snapshot).is_err()
    {
        return None;
    }
    let inputs = ResolvedInputs::resolve(&checks, &extra_inputs, &snapshot);
    let subtracts = crate::execution::lint_baseline::subtracts_base_findings(check_name);
    let judged_against_base = is_base_relative(check_name, check) || subtracts;
    let templated = whole_suite_command(check).is_ok_and(|whole| whole != check.command);
    let mut changed = None;
    let mut base_entries = None;
    let mut base_findings = None;
    if judged_against_base || templated {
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
            if judged_against_base {
                base_entries = crate::execution::checks::key_base_entries(
                    &checks,
                    &jj,
                    &coordinate_repository,
                    &fork.base,
                    &commit,
                    changed.as_deref().unwrap_or(&[]),
                );
            }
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
    let key = |command: &str| {
        let input_hash = check_result_key_for_executed_command(
            check,
            command,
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
        match &workspace_policy {
            Some(policy) => workspace_input_hash(&input_hash, check, policy, &extra_inputs),
            None => input_hash,
        }
    };
    let expected_toolchain = cairn_checkenv::expected_toolchain_identity_in(&repository);
    let plan = changed
        .as_deref()
        .filter(|_| templated)
        .and_then(|changed| {
            replan_one_check(check_name, check, &inputs, changed, &expected_toolchain)
        });
    let command = related_check_command(check, plan.as_ref());
    let input_hash = key(command);
    let template_input_hash = (command != check.command).then(|| key(&check.command));
    let runtime = crate::execution::check_identity::verdict_runtime(check);
    let scope = if runtime.reuse_refusal().is_some() {
        CheckVerdictScope::ExactHead { commit, tree_hash }
    } else {
        CheckVerdictScope::ByKey
    };
    Some(CheckVerdictCoordinate {
        project_id,
        check_name: check_name.to_string(),
        input_hash,
        template_input_hash,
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod test_support {
    use super::*;

    #[derive(Debug)]
    #[doc(hidden)]
    pub struct DecisionFact;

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
