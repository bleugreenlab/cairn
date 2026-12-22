//! Clone-only typed extraction; diagnostic strings never enter the corpus.
use super::corpus::*;
use super::protocol_era::PeerProtocolEra;
use super::sanitize::{Provenance, Sanitizer};
use super::service::WarmthTracker;
use crate::runner_events::RunnerEventKind;
use cairn_common::executor_protocol::{
    admission_kind_of_attempt, CellCommandClass, PlacementWorkClass, EXECUTOR_PROTOCOL_VERSION,
};
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
use cairn_db::turso::{Builder, Connection, Value};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
type Res<T> = Result<T, String>;
const QUEUE: &str = "SELECT event_id,entry_id,request_id,project_id,state,executor_id,generation,decline_reason,constraints_json,scoring_json,horizon_unix_ms,created_at,sequence,attempt_id FROM execution_queue ORDER BY created_at,entry_id,sequence,event_id";
const RUNNER: &str = "SELECT id,kind,occurred_at_ms,executor_id,detail_json FROM runner_events ORDER BY occurred_at_ms,id";
const OBS: &str = "SELECT id,project_id,commit_sha,check_name,executor_id,executor_connection_generation,executor_started_at_unix_ms,duration_ms,phase_compile_ms,execution_warmth,executor_device_id,toolchain_fingerprint,executor_finished_at_unix_ms FROM check_result_observations ORDER BY executor_started_at_unix_ms,id";
#[derive(Debug, Clone)]
pub struct ExtractOptions {
    pub clone: PathBuf,
    pub capacity_snapshot: CaptureSnapshot,
    pub capacity_snapshot_sha256: String,
    pub base_commit: String,
    pub suite_commands: BTreeMap<(String, String, String), String>,
    pub salt: [u8; 32],
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractionSummary {
    pub corpus_id: String,
    pub tuning_sha256: String,
    pub heldout_sha256: String,
    pub tuning_coverage: Coverage,
    pub heldout_coverage: Coverage,
    pub schema_version: String,
    pub schema_ledger_sha256: String,
    pub capacity_source: String,
    pub capacity_snapshot_sha256: String,
    pub excluded_bursts: usize,
    pub tuning_exclusions: Exclusions,
    pub heldout_exclusions: Exclusions,
    /// Runner-event rows outside every retained trace span of both splits, read from the whole
    /// table. Not assigned to a split, and no completeness claim for unreplayed time.
    pub outside_retained_spans: RunnerEventCoverage,
}
pub struct ExtractedCorpus {
    pub tuning: Corpus,
    pub heldout: Corpus,
    pub provenance: Provenance,
    pub summary: ExtractionSummary,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Constraints {
    #[serde(default)]
    selector: Option<cairn_common::executor_protocol::ExecutorSelector>,
    #[serde(default)]
    repository: String,
    #[serde(default)]
    pinned_executor_id: Option<String>,
    #[serde(default)]
    verdict_platforms: Vec<String>,
    mobility: cairn_common::executor_protocol::PlacementMobility,
    #[serde(default)]
    required_peer_features: Vec<String>,
    #[serde(default)]
    home_affinity: Option<Home>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Home {
    previous_executor_id: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Scoring {
    priority: CellPriority,
    reservation: cairn_common::executor_protocol::ResourceReservation,
    #[serde(default)]
    affinity_key: Option<String>,
    #[serde(default)]
    work_class: Option<PlacementWorkClass>,
    #[serde(default)]
    command_class: Option<CellCommandClass>,
    #[serde(default)]
    waiting_since_unix_ms: Option<u64>,
    #[serde(default)]
    learned_estimate: Option<cairn_common::executor_protocol::LearnedResourceEstimate>,
    #[serde(default)]
    standing: bool,
}
#[derive(Clone)]
struct Row {
    event: String,
    entry: String,
    request: String,
    project: String,
    state: String,
    machine: Option<String>,
    generation: u64,
    decline: Option<String>,
    constraints: String,
    scoring: String,
    horizon: u64,
    at: u64,
    sequence: u64,
    source_order: u64,
    /// Read only to derive the entry's admission kind; never stored or tokenized.
    attempt: String,
}
/// One `runner_events` row as split coverage counts it.
struct RunnerRow {
    at: u64,
    kind: RunnerEventKind,
    id: String,
}
struct JoinedRequest {
    project: String,
    revision: String,
    suite: String,
    selection: RequestedSelectionProvenance,
    origin: RequestOrigin,
}
struct UnknownResident {
    start: u64,
    end: u64,
}
struct Historical {
    known_arrival: bool,
    arrival: Arrival,
    queued: u64,
    claim: Option<u64>,
    end: u64,
    rows: Vec<Row>,
}
struct Observation {
    id: String,
    project: String,
    revision: String,
    suite: String,
    machine: String,
    generation: u64,
    at: u64,
    duration: u64,
    compile: bool,
    warm: Option<bool>,
    device: Option<String>,
    toolchain: Option<String>,
    finished: u64,
}
fn text(v: &Value) -> Res<String> {
    if let Value::Text(s) = v {
        Ok(s.clone())
    } else {
        Err("expected text".into())
    }
}
fn opt_text(v: &Value) -> Option<String> {
    if let Value::Text(s) = v {
        Some(s.clone())
    } else {
        None
    }
}
fn int(v: &Value) -> Res<u64> {
    if let Value::Integer(n) = v {
        u64::try_from(*n).map_err(|_| "negative integer".into())
    } else {
        Err("expected integer".into())
    }
}
fn opt_int(v: &Value) -> u64 {
    if let Value::Integer(n) = v {
        (*n).max(0) as u64
    } else {
        0
    }
}
fn nullable_text(v: &Value) -> Res<Option<String>> {
    match v {
        Value::Null => Ok(None),
        Value::Text(s) => Ok(Some(s.clone())),
        _ => Err("expected text or null".into()),
    }
}
/// One entry's admission kind under `AdmissionModel::AttemptSentinelV1`. Every journal row of an
/// entry is written from that entry's one request, so an empty or changing attempt id is a
/// journal this model cannot read: refuse it rather than classify the entry from one row.
fn entry_admission_kind(rows: &[Row]) -> Res<CellAdmissionKind> {
    let (first, rest) = rows.split_first().ok_or("journal entry has no rows")?;
    if first.attempt.is_empty() {
        return Err("journal entry has an empty attempt_id".into());
    }
    if rest.iter().any(|row| row.attempt != first.attempt) {
        return Err("journal entry's attempt_id differs between its rows".into());
    }
    Ok(admission_kind_of_attempt(&first.attempt))
}
/// Refuses a stored kind the vocabulary does not register, rather than skipping the row.
fn runner_event_kind(raw: &str) -> Res<RunnerEventKind> {
    RunnerEventKind::ALL
        .into_iter()
        .find(|kind| kind.as_str() == raw)
        .ok_or_else(|| "runner_events row has an unregistered kind".into())
}
/// The availability effect of one `executor_self_update` row. A phase outside these lists is a
/// transition the replay cannot place, so extraction refuses it instead of dropping it.
fn self_update_effect(detail: &Json) -> Res<MachineEventKind> {
    if let Some(refusing) = detail.get("refusing") {
        return match refusing.as_bool() {
            Some(true) => Ok(MachineEventKind::Away),
            Some(false) => Ok(MachineEventKind::Back),
            None => Err("executor_self_update refusing flag is not a boolean".into()),
        };
    }
    match detail.get("phase") {
        Some(Json::String(phase)) => match phase.as_str() {
            "draining" | "directed" | "restarting" | "refusalStarted" => Ok(MachineEventKind::Away),
            "complete" | "restarted" | "idle" | "updated" | "halted" | "deferred" | "excluded"
            | "abandoned" | "refusalEnded" => Ok(MachineEventKind::Back),
            _ => Err("executor_self_update row has an unrecognized phase".into()),
        },
        Some(_) => Err("executor_self_update phase is not a string".into()),
        None => Err("executor_self_update row has neither a phase nor a refusing flag".into()),
    }
}
/// A modeled row changes one machine's state, so it must name that machine.
fn modeled_executor(
    kind: RunnerEventKind,
    executor: Option<String>,
    ordinal: usize,
) -> Res<String> {
    executor.ok_or_else(|| format!("{} row {ordinal} names no executor", kind.as_str()))
}
/// Indices of `rows` inside any closed span, each row once however many spans hold it.
fn covered_runner_rows(rows: &[RunnerRow], spans: &[(u64, u64)]) -> Vec<usize> {
    rows.iter()
        .enumerate()
        .filter(|(_, row)| {
            spans
                .iter()
                .any(|(start, end)| row.at >= *start && row.at <= *end)
        })
        .map(|(index, _)| index)
        .collect()
}
/// Absolute retained reaches of traces: the one interval set that per-split and capture-wide
/// runner-event coverage count against, and the one split separation checks.
fn retained_spans<'a>(
    traces: impl IntoIterator<Item = &'a Trace>,
    origin_unix_ms: u64,
) -> Res<Vec<(u64, u64)>> {
    traces
        .into_iter()
        .map(|trace| absolute_retained_reach(trace, origin_unix_ms))
        .collect()
}
async fn query(conn: &Connection, sql: &str) -> Res<Vec<Vec<Value>>> {
    const PAGE: usize = 2048;
    let mut out = Vec::new();
    loop {
        let paged = format!("{sql} LIMIT {PAGE} OFFSET {}", out.len());
        let mut rows = conn.query(&paged, ()).await.map_err(|e| e.to_string())?;
        let mut count = 0;
        while let Some(row) = rows.next().await.map_err(|e| e.to_string())? {
            let mut values = Vec::new();
            for i in 0..row.column_count() {
                values.push(row.get_value(i).map_err(|e| e.to_string())?);
            }
            out.push(values);
            count += 1;
        }
        if count < PAGE {
            return Ok(out);
        }
    }
}
fn platform(s: &str) -> Res<String> {
    match s {
        "macos" | "linux" | "windows" => Ok(s.into()),
        "darwin" => Ok("macos".into()),
        _ => Err("unknown OS".into()),
    }
}
fn sanitize_machine(mut m: Machine, s: &mut Sanitizer) -> Res<Machine> {
    m.id = s.machine(&m.id);
    m.os = platform(&m.os)?;
    if !["aarch64", "x86_64", "arm64", "x64"].contains(&m.arch.as_str()) {
        return Err("unknown architecture".into());
    }
    m.toolchains = m.toolchains.iter().map(|t| s.token(t)).collect();
    Ok(m)
}
#[derive(Clone)]
struct ResolvedCommand {
    command: String,
    identity: Option<String>,
}
fn revision_command(repo: &str, revision: &str, suite: &str) -> Option<ResolvedCommand> {
    if revision.is_empty() || revision.starts_with('-') {
        return None;
    }
    let output = cairn_common::spawn::command("git")
        .args([
            "-C",
            repo,
            "show",
            &format!("{revision}:.cairn/config.yaml"),
        ])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let config: serde_yaml::Value = serde_yaml::from_slice(&output.stdout).ok()?;
    let check: cairn_config::project_settings::CheckCommand =
        serde_yaml::from_value(config.get("checks")?.get(suite)?.clone()).ok()?;
    Some(ResolvedCommand {
        identity: Some(crate::check_declaration::configured_check_resource_key(
            suite, &check,
        )),
        command: check.command,
    })
}
fn command(
    o: &ExtractOptions,
    repos: &BTreeMap<String, String>,
    cache: &mut BTreeMap<(String, String, String), Option<ResolvedCommand>>,
    p: &str,
    r: &str,
    s: &str,
) -> Option<ResolvedCommand> {
    let key = (p.into(), r.into(), s.into());
    if let Some(cmd) = o.suite_commands.get(&key) {
        return Some(ResolvedCommand {
            command: cmd.clone(),
            identity: None,
        });
    }
    cache
        .entry(key)
        .or_insert_with(|| {
            let repo = repos.get(p)?;
            revision_command(repo, r, s).or_else(|| revision_command(repo, &o.base_commit, s))
        })
        .clone()
}
fn is_check(p: CellPriority) -> bool {
    matches!(p, CellPriority::ReviewCheck | CellPriority::WriteCheck)
}
pub async fn extract_with_options(o: &ExtractOptions) -> Res<ExtractedCorpus> {
    cairn_db::storage::census::refuse_live_directory(&o.clone)?;
    if !o.clone.is_file() {
        return Err("clone does not exist".into());
    }
    // Read-only must be known to the engine, not only its file handles:
    // recovery and checkpoint paths also consult this flag.
    let db = Builder::new_local(o.clone.to_str().ok_or("non-UTF8 path")?)
        .read_only(true)
        .build()
        .await
        .map_err(|e| e.to_string())?;
    let conn = db.connect().map_err(|e| e.to_string())?;
    let ledger = query(
        &conn,
        "SELECT version,name,applied_at FROM cairn_schema_migrations ORDER BY version",
    )
    .await?;
    let ledger_bytes = serde_json::to_vec(
        &ledger
            .iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        Value::Text(s) => s.clone(),
                        Value::Integer(n) => n.to_string(),
                        _ => String::new(),
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>(),
    )
    .map_err(|e| e.to_string())?;
    let version = ledger
        .last()
        .and_then(|r| opt_text(&r[0]))
        .ok_or("missing schema ledger")?;
    let schema_sha = sha256(&ledger_bytes);
    let mut s = Sanitizer::new(o.salt, version.clone(), schema_sha.clone());
    let mut grouped: BTreeMap<String, Vec<Row>> = BTreeMap::new();
    let source = query(&conn, QUEUE).await?;
    let first_post_base_journal_at_ms = source
        .iter()
        .filter_map(|row| {
            let scoring: Json = serde_json::from_str(&opt_text(&row[9])?).ok()?;
            (scoring.get("placement_replay_schema_version")?.as_u64()? == 2)
                .then(|| int(&row[11]).ok())
                .flatten()
        })
        .min();
    if o.capacity_snapshot.first_post_base_journal_at_ms.is_some()
        && o.capacity_snapshot.first_post_base_journal_at_ms != first_post_base_journal_at_ms
    {
        return Err("snapshot cutoff disagrees with clone journal marker".into());
    }
    let runner_source = query(&conn, RUNNER).await?;
    let mut appearances = Vec::new();
    for r in &source {
        if let Some(machine) = opt_text(&r[5]) {
            appearances.push((int(&r[11])?, machine));
        }
    }
    for r in &runner_source {
        // Null-executor rows are read only to be counted; they name no machine.
        if let Some(machine) = nullable_text(&r[3])? {
            appearances.push((int(&r[2])?, machine));
        }
    }
    appearances.sort();
    for (_, machine) in appearances {
        s.machine(&machine);
    }
    for r in &ledger {
        s.source(
            "schema",
            "cairn_schema_migrations",
            &text(&r[0])?,
            "SELECT version,name,applied_at FROM cairn_schema_migrations ORDER BY version",
        );
    }
    s.source(
        "capacity",
        "capacity_snapshot",
        &o.capacity_snapshot_sha256,
        "CAIRN_PLACEMENT_CAPACITY_SNAPSHOT",
    );

    let window_end = source
        .iter()
        .map(|r| int(&r[11]))
        .collect::<Res<Vec<_>>>()?
        .into_iter()
        .max()
        .ok_or("empty journal")?;
    validate_capture_window(window_end)?;
    for (source_order, r) in source.into_iter().enumerate() {
        let machine = opt_text(&r[5]);
        if let Some(id) = &machine {
            s.machine(id);
        }
        let row = Row {
            event: text(&r[0])?,
            entry: text(&r[1])?,
            request: text(&r[2])?,
            project: text(&r[3])?,
            state: text(&r[4])?,
            machine,
            generation: opt_int(&r[6]),
            decline: opt_text(&r[7]),
            constraints: text(&r[8])?,
            scoring: text(&r[9])?,
            horizon: int(&r[10])?,
            at: int(&r[11])?,
            sequence: int(&r[12])?,
            source_order: source_order as u64,
            attempt: text(&r[13])?,
        };
        grouped.entry(row.entry.clone()).or_default().push(row);
    }
    let repos = query(&conn, "SELECT id,repo_path FROM projects ORDER BY id")
        .await?
        .into_iter()
        .map(|r| Ok((text(&r[0])?, text(&r[1])?)))
        .collect::<Res<BTreeMap<_, _>>>()?;
    let mut requests: BTreeMap<String, Vec<JoinedRequest>> = BTreeMap::new();
    // PRAGMA statements cannot take the LIMIT/OFFSET added by query().
    let mut columns = conn
        .query("PRAGMA table_info(check_requests)", ())
        .await
        .map_err(|e| e.to_string())?;
    let mut has_cadence = false;
    while let Some(row) = columns.next().await.map_err(|e| e.to_string())? {
        if row.get::<String>(1).map_err(|e| e.to_string())? == "cadence" {
            has_cadence = true;
        }
    }
    drop(columns);
    let request_sql = format!(
        "SELECT request_id,project_id,commit_sha,suite,id,selection,consumer,{} FROM check_requests WHERE request_id IS NOT NULL ORDER BY id",
        if has_cadence {
            "cadence"
        } else {
            "NULL AS cadence"
        }
    );
    for r in query(&conn, &request_sql).await? {
        let token = s.token(&text(&r[0])?);
        s.source(&token, "check_requests", &text(&r[4])?, &request_sql);
        // Consumer is context only; it never establishes a cadence or seat.
        let selection = match crate::check_declaration::RequestedSelection::from_stored(
            opt_text(&r[5]).as_deref(),
        ) {
            crate::check_declaration::RequestedSelection::Related => {
                RequestedSelectionProvenance::Default
            }
            crate::check_declaration::RequestedSelection::Full => {
                RequestedSelectionProvenance::Full
            }
        };
        requests
            .entry(text(&r[0])?)
            .or_default()
            .push(JoinedRequest {
                project: text(&r[1])?,
                revision: opt_text(&r[2]).unwrap_or_else(|| o.base_commit.clone()),
                suite: text(&r[3])?,
                selection,
                origin: RequestOrigin::from_cadence(opt_text(&r[7]).as_deref()),
            });
    }
    let mut observations = Vec::new();
    for r in query(&conn, OBS).await? {
        let Some(machine) = opt_text(&r[4]) else {
            continue;
        };
        observations.push(Observation {
            id: text(&r[0])?,
            project: text(&r[1])?,
            revision: text(&r[2])?,
            suite: text(&r[3])?,
            machine,
            generation: opt_int(&r[5]),
            at: opt_int(&r[6]),
            duration: int(&r[7])?,
            compile: opt_int(&r[8]) > 0,
            device: opt_text(&r[10]),
            toolchain: opt_text(&r[11]),
            finished: opt_int(&r[12]),
            warm: match opt_text(&r[9]).as_deref() {
                Some("preparedWarmSlot") => Some(true),
                Some("cold" | "repositoryOnly") => Some(false),
                _ => None,
            },
        });
    }
    let mut names = Vec::new();
    for r in query(&conn,"SELECT enrolled_endpoint_id,executor_name FROM executor_enrollments WHERE device_kind='executor' ORDER BY enrolled_endpoint_id").await? {
        if let Some(name)=opt_text(&r[1]) {names.push((text(&r[0])?,name));}
    }
    for m in &o.capacity_snapshot.machines {
        names.push((m.id.clone(), m.id.clone()));
        if m.colocated {
            names.push((m.id.clone(), "colocated".into()));
        }
    }
    let mut cache = BTreeMap::new();
    let mut history = Vec::new();
    let mut unknown_residents = Vec::new();
    for rows in grouped.into_values() {
        let admission_kind = entry_admission_kind(&rows)?;
        let initial = rows.iter().find(|r| r.state == "queued" && r.sequence == 0);
        let known_arrival = initial.is_some();
        let Some(first) = initial.or_else(|| rows.iter().find(|r| r.state == "claimed")) else {
            if let Some(terminal) = rows.iter().find(|r| r.state == "completed") {
                unknown_residents.push(UnknownResident {
                    start: 0,
                    end: terminal.at,
                });
            }
            continue;
        };
        if !known_arrival && serde_json::from_str::<Scoring>(&first.scoring).is_err() {
            let end = rows
                .iter()
                .rev()
                .find(|r| matches!(r.state.as_str(), "completed" | "cancelled" | "expired"))
                .map(|r| r.at)
                .unwrap_or(window_end);
            unknown_residents.push(UnknownResident {
                start: first.at,
                end,
            });
            let id = s.token(&first.entry);
            for row in &rows {
                s.source(&id, "execution_queue", &row.event, QUEUE);
            }
            continue;
        }
        let c: Constraints =
            serde_json::from_str(&first.constraints).map_err(|e| format!("constraints: {e}"))?;
        let score: Scoring =
            serde_json::from_str(&first.scoring).map_err(|e| format!("arrival scoring: {e}"))?;
        let claim = rows.iter().rev().find(|r| r.state == "claimed");
        let terminal = rows
            .iter()
            .rev()
            .find(|r| matches!(r.state.as_str(), "completed" | "cancelled" | "expired"));
        let end = terminal.map(|r| r.at).unwrap_or(window_end);
        let duration = claim
            .zip(terminal.filter(|r| r.state == "completed"))
            .and_then(|(a, b)| b.at.checked_sub(a.at));
        let matched: Vec<_> = claim
            .map(|cl| {
                observations
                    .iter()
                    .filter(|v| {
                        Some(&v.machine) == cl.machine.as_ref()
                            && v.generation == cl.generation
                            && v.at.abs_diff(cl.at) <= 2000
                    })
                    .collect()
            })
            .unwrap_or_default();
        let mut flags = Vec::new();
        let mut classified = score.command_class;
        if classified.is_none() {
            let mut classes = Vec::new();
            if let Some(joined) = requests.get(&first.request) {
                for request in joined {
                    if let Some(cmd) = command(
                        o,
                        &repos,
                        &mut cache,
                        &request.project,
                        &request.revision,
                        &request.suite,
                    ) {
                        classes.push(CellCommandClass::classify(&cmd.command));
                    }
                }
            }
            if classes.is_empty() {
                for obs in &matched {
                    if let Some(cmd) = command(
                        o,
                        &repos,
                        &mut cache,
                        &obs.project,
                        &obs.revision,
                        &obs.suite,
                    ) {
                        classes.push(CellCommandClass::classify(&cmd.command));
                    }
                }
            }
            classified = (!classes.is_empty())
                .then(|| crate::check_declaration::heaviest_command_class(classes));
            if matched.iter().any(|v| v.compile)
                && !classified.is_some_and(|c| c.is_compile_class())
            {
                classified = Some(CellCommandClass::CargoTest);
            }
            flags.push(if classified.is_some() {
                Derivation::CommandClass
            } else {
                Derivation::CommandClassUnknown
            });
        }
        let work_class = score.work_class.unwrap_or_else(|| {
            flags.push(Derivation::WorkClass);
            if is_check(score.priority) {
                crate::check_declaration::check_placement_work_class(score.priority)
            } else {
                PlacementWorkClass::AgentSessions
            }
        });
        let waiting_since = score
            .waiting_since_unix_ms
            .filter(|time| *time > 0)
            .unwrap_or(first.at)
            .min(first.at);
        if score.waiting_since_unix_ms != Some(waiting_since) {
            flags.push(Derivation::WaitingSince);
        }
        if c.required_peer_features.is_empty() {
            flags.push(Derivation::PeerFeatures);
        }
        // Names are kept as recorded; the capture's own era refuses any it cannot read.
        let capture = PeerProtocolEra::of(EXECUTOR_PROTOCOL_VERSION)?;
        capture.requirements(&c.required_peer_features)?;
        let id = s.token(&first.entry);
        for row in &rows {
            s.source(&id, "execution_queue", &row.event, QUEUE);
        }
        let selector = c
            .selector
            .map(|sel| -> Res<Selector> {
                Ok(Selector {
                    name_token:sel.name.as_deref().map(|name|s.token(name)),
                    machine:sel.name.as_deref().map(|name| {
                        let ids:BTreeSet<_>=names.iter().filter(|(_,candidate)|cairn_common::executor_protocol::executor_names_match(name,candidate)).map(|(id,_)|id.as_str()).collect();
                        if ids.len()!=1 {return Err("named selector does not resolve to exactly one frozen executor".to_owned());}
                        Ok(s.machine(ids.into_iter().next().unwrap()))
                    }).transpose()?,
                    os: sel.os.as_deref().map(platform).transpose()?,
                    required_toolchains: sel
                        .required_toolchains
                        .iter()
                        .map(|t| s.token(t))
                        .collect(),
                })
            })
            .transpose()?;
        let mut process_evidence_by_machine = BTreeMap::new();
        let mut hard_key_facts_by_machine = BTreeMap::new();
        for row in &rows {
            let raw: Json = serde_json::from_str(&row.scoring).map_err(|e| e.to_string())?;
            if let Some(map) = raw.get("hardKeyFactsByExecutor") {
                let map = map.as_object().ok_or("invalid hard-key facts map")?;
                for (machine, value) in map {
                    let key = s.machine(machine);
                    if let std::collections::btree_map::Entry::Vacant(entry) =
                        hard_key_facts_by_machine.entry(key)
                    {
                        let mut facts: super::super::placement_facts::HardKeyFacts =
                            serde_json::from_value(value.clone())
                                .map_err(|e| format!("hard-key facts: {e}"))?;
                        facts.context = s.token(&facts.context);
                        entry.insert(facts);
                    }
                }
            }
            if let Some(map) = raw.get("processEvidenceByExecutor") {
                let map = map.as_object().ok_or("invalid process evidence map")?;
                for (machine, value) in map {
                    let key = s.machine(machine);
                    if let std::collections::btree_map::Entry::Vacant(entry) =
                        process_evidence_by_machine.entry(key)
                    {
                        let evidence = serde_json::from_value(value.clone())
                            .map_err(|e| format!("process evidence: {e}"))?;
                        entry.insert(s.process_evidence(evidence));
                    }
                }
            }
        }
        let mut selection = None;
        if let Some(joined) = requests.get(&first.request) {
            for request in joined {
                if selection.is_some_and(|previous| previous != request.selection) {
                    return Err("conflicting requested selections for one arrival".into());
                }
                selection = Some(request.selection);
            }
        }
        let arrival = Arrival {
            id,
            at_ms: first.at,
            queued_at_unix_ms: first.at,
            request_origin: RequestOrigin::of_joined(
                requests
                    .get(&first.request)
                    .into_iter()
                    .flatten()
                    .map(|r| r.origin),
            ),
            waiting_since_ms: waiting_since,
            horizon_ms: first.horizon,
            reserve_from_ms: if score.priority == CellPriority::AgentInteractive {
                first.horizon
            } else if score.standing {
                first.at
            } else {
                super::super::queue::HeadroomPlan::new(waiting_since).reserve_from_unix_ms
            },
            sequence: first.source_order,
            priority: score.priority,
            work_class,
            command_class: classified.unwrap_or_default(),
            admission_kind,
            requested_selection: selection,
            mobility: c.mobility,
            reservation: score.reservation,
            learned_estimate: score.learned_estimate,
            process_evidence_by_machine,
            hard_key_facts_by_machine,
            standing: score.standing,
            project: s.token(&first.project),
            repository: s.token(&c.repository),
            affinity: score.affinity_key.as_deref().map(|v| s.token(v)),
            selector,
            pinned_machine: c.pinned_executor_id.as_deref().map(|v| s.machine(v)),
            home_machine: c
                .home_affinity
                .as_ref()
                .and_then(|h| h.previous_executor_id.as_ref())
                .map(|id| s.machine(id)),
            required_peer_features: c.required_peer_features.clone(),
            verdict_platforms: c
                .verdict_platforms
                .iter()
                .map(|v| platform(v))
                .collect::<Res<Vec<_>>>()?,
            historical_machine: claim
                .and_then(|r| r.machine.as_deref())
                .map(|m| s.machine(m)),
            observed_duration_ms: duration,
            historical_warm: false,
            withdrawal_ms: terminal.filter(|r| r.state == "cancelled").map(|r| r.at),
            flags,
        };
        history.push(Historical {
            known_arrival,
            arrival,
            queued: first.at,
            claim: claim.map(|r| r.at),
            end,
            rows,
        });
    }
    history.sort_by_key(|h| (h.queued, h.arrival.id.clone()));
    let mut warmth = WarmthTracker::default();
    let mut starts: Vec<_> = history.iter_mut().filter(|h| h.claim.is_some()).collect();
    starts.sort_by_key(|h| (h.claim, h.arrival.id.clone()));
    for h in starts {
        if let Some(m) = &h.arrival.historical_machine {
            h.arrival.historical_warm = warmth.is_warm(m, &h.arrival.affinity);
            warmth.record(m, h.arrival.affinity.clone());
        }
    }
    let mut machines = BTreeMap::new();
    for m in &o.capacity_snapshot.machines {
        let mut m = sanitize_machine(m.clone(), &mut s)?;
        m.derived = true;
        machines.insert(m.id.clone(), m);
    }
    let host_memory_groups: BTreeMap<_, _> = o
        .capacity_snapshot
        .host_memory_groups
        .iter()
        .map(|(id, group)| {
            let mut group = group.clone();
            group.members = group
                .members
                .iter()
                .map(|member| s.machine(member))
                .collect();
            (s.token(id), group)
        })
        .collect();
    let mut events = Vec::new();
    let mut runner_rows = Vec::with_capacity(runner_source.len());
    let mut attributed = 0u64;
    for (ordinal, r) in runner_source.into_iter().enumerate() {
        let at = int(&r[2])?;
        let kind = runner_event_kind(&text(&r[1])?)
            .map_err(|e| format!("{e} (row {ordinal} of the runner_events read)"))?;
        let executor = nullable_text(&r[3])?;
        // Sequences number executor-attributed rows only, so reading null-executor rows cannot
        // reorder modeled events against journal-derived ones at equal times.
        let seq = attributed;
        attributed += u64::from(executor.is_some());
        runner_rows.push(RunnerRow {
            at,
            kind,
            id: text(&r[0])?,
        });
        let modeled = match runner_event_class(kind) {
            RunnerEventClass::Modeled(modeled) => modeled,
            RunnerEventClass::Ignored(_) => continue,
        };
        let machine = s.machine(&modeled_executor(kind, executor, ordinal)?);
        let detail: Json = serde_json::from_str(&text(&r[4])?).map_err(|e| e.to_string())?;
        let mut capacity = None;
        let kind = match modeled {
            ModeledRunnerEvent::Attach => {
                if let Some(c) = detail.get("capacity") {
                    let fallback = machines
                        .get(&machine)
                        .ok_or("attach snapshot needs frozen disk/total-memory fallback")?;
                    let n = |key: &str| c.get(key).and_then(Json::as_u64);
                    let mut m = fallback.clone();
                    m.os = platform(c["os"].as_str().ok_or("missing capacity OS")?)?;
                    m.arch = c["arch"]
                        .as_str()
                        .filter(|arch| ["aarch64", "x86_64", "arm64", "x64"].contains(arch))
                        .ok_or("unknown capacity architecture")?
                        .into();
                    m.role =
                        serde_json::from_value(c["role"].clone()).map_err(|e| e.to_string())?;
                    m.cores = n("logicalCores")
                        .ok_or("missing cores")?
                        .try_into()
                        .map_err(|_| "cores overflow")?;
                    m.concurrency_limit = n("concurrencyLimit")
                        .ok_or("missing concurrency")?
                        .try_into()
                        .map_err(|_| "concurrency overflow")?;
                    m.total_memory_bytes = n("totalMemoryBytes").unwrap_or(m.total_memory_bytes);
                    m.memory_budget_bytes = n("memoryBudgetBytes").unwrap_or(m.memory_budget_bytes);
                    m.compile_slots = n("compileSlots")
                        .ok_or("missing compile slots")?
                        .try_into()
                        .map_err(|_| "slots overflow")?;
                    m.peer_protocol_version = n("peerProtocolVersion")
                        .ok_or("missing peer protocol")?
                        .try_into()
                        .map_err(|_| "protocol overflow")?;
                    m.colocated = c["colocated"].as_bool().ok_or("missing colocated")?;
                    m.derived = n("totalMemoryBytes").is_none();
                    capacity = Some(m);
                }
                MachineEventKind::Attach
            }
            ModeledRunnerEvent::Detach => MachineEventKind::Detach,
            ModeledRunnerEvent::Drain => {
                if detail["enabled"].as_bool().ok_or("missing drain state")? {
                    MachineEventKind::DrainOn
                } else {
                    MachineEventKind::DrainOff
                }
            }
            ModeledRunnerEvent::SelfUpdate => self_update_effect(&detail)?,
        };
        s.source(&machine, "runner_events", &text(&r[0])?, RUNNER);
        events.push(MachineEvent {
            at_ms: at,
            sequence: seq,
            machine,
            kind,
            capacity,
        });
    }
    let mut journal: Vec<_> = history.iter().flat_map(|h| h.rows.iter()).collect();
    journal.sort_by_key(|r| (r.at, r.entry.clone(), r.sequence));
    let mut closures = BTreeSet::new();
    for (seq, r) in journal.iter().enumerate() {
        let Some(raw) = &r.machine else {
            continue;
        };
        let machine = s.machine(raw);
        if r.state == "claimed" {
            for disk in [false, true] {
                if closures.remove(&(machine.clone(), disk)) {
                    events.push(MachineEvent {
                        at_ms: r.at,
                        sequence: seq as u64,
                        machine: machine.clone(),
                        kind: if disk {
                            MachineEventKind::DiskClose
                        } else {
                            MachineEventKind::PressureClose
                        },
                        capacity: None,
                    });
                }
            }
        }
        if let Some(reason @ ("pressure" | "disk")) = r.decline.as_deref() {
            let disk = reason == "disk";
            if closures.insert((machine.clone(), disk)) {
                events.push(MachineEvent {
                    at_ms: r.at,
                    sequence: seq as u64,
                    machine,
                    kind: if disk {
                        MachineEventKind::DiskOpen
                    } else {
                        MachineEventKind::PressureOpen
                    },
                    capacity: None,
                });
            }
        }
    }
    events.sort_by_key(|e| (e.at_ms, e.sequence));
    for h in &history {
        for id in h
            .arrival
            .historical_machine
            .iter()
            .chain(h.arrival.pinned_machine.iter())
            .chain(h.arrival.home_machine.iter())
            .chain(h.arrival.selector.iter().filter_map(|v| v.machine.as_ref()))
        {
            if !machines.contains_key(id) {
                return Err(format!("missing frozen capacity {id}"));
            }
        }
    }
    if machines.is_empty() {
        return Err("no frozen capacity".into());
    }
    let machines: Vec<_> = machines.into_values().collect();
    let windows = burst_windows(&history);
    let kept: Vec<_> = windows
        .iter()
        .copied()
        .filter(|(start, end)| {
            let a: Vec<_> = history
                .iter()
                .filter(|h| h.known_arrival && h.queued >= *start && h.queued <= *end)
                .collect();
            a.len() >= 20
                || a.iter().any(|h| {
                    waiting_intervals(h)
                        .iter()
                        .any(|(start, end)| end - start >= 30_000)
                })
        })
        .collect();
    let bounded = split_bounds(&history, &kept);
    let (_, boundary) = split_windows(&bounded)?;
    let boundary = boundary[0].0;
    let tw: Vec<_> = kept
        .iter()
        .copied()
        .filter(|(start, _)| *start < boundary)
        .collect();
    let hw: Vec<_> = kept
        .iter()
        .copied()
        .filter(|(start, _)| *start >= boundary)
        .collect();
    let window_start = history.first().ok_or("no arrivals")?.queued;
    s.provenance
        .time_origins
        .insert("extraction_start_unix_ms".into(), window_start);
    let profiles=query(&conn,"SELECT command_identity,executor_class,warmth,updated_at_unix_ms,recent_duration_ms,os,arch,toolchain_fingerprint FROM command_duration_profiles ORDER BY command_identity,executor_class,warmth").await?;
    let corpus_id = s.token(&format!("{schema_sha}:{window_end}"));
    let mut profile_sources = Vec::new();
    for obs in &observations {
        let Some(resolved) = command(
            o,
            &repos,
            &mut cache,
            &obs.project,
            &obs.revision,
            &obs.suite,
        ) else {
            continue;
        };
        let Some(identity) = resolved.identity else {
            continue;
        };
        let Some(device) = &obs.device else {
            continue;
        };
        let Some(toolchain) = &obs.toolchain else {
            continue;
        };
        let Some(machine) = o
            .capacity_snapshot
            .machines
            .iter()
            .find(|m| m.id == obs.machine)
        else {
            continue;
        };
        let Some(h) = history.iter().find(|h| {
            h.claim.is_some_and(|at| at.abs_diff(obs.at) <= 2000)
                && h.rows.iter().any(|r| {
                    r.machine.as_ref() == Some(&obs.machine) && r.generation == obs.generation
                })
        }) else {
            continue;
        };
        profile_sources.push(ProfileSource {
            identity,
            context: format!("{device}:{}", obs.machine),
            os: machine.os.clone(),
            arch: machine.arch.clone(),
            toolchain: toolchain.clone(),
            class: h.arrival.work_class,
            at: obs.at,
            finished: if obs.finished > 0 {
                obs.finished
            } else {
                obs.at.saturating_add(obs.duration)
            },
            duration: obs.duration,
            warm: obs.warm,
        });
    }
    let mut build = |split: Split, windows: &[(u64, u64)]| -> Res<Corpus> {
        let mut traces = Vec::new();
        let mut coverage = Coverage::default();
        let mut exclusions = Exclusions::default();
        for (start, wait_end) in windows {
            let members: Vec<_> = history
                .iter()
                .filter(|h| h.known_arrival && h.queued >= *start && h.queued <= *wait_end)
                .collect();
            let trace_end = members
                .iter()
                .map(|h| h.end)
                .max()
                .unwrap_or(*wait_end)
                .max(*wait_end);
            let end = &trace_end;
            let reason = if unknown_residents
                .iter()
                .any(|r| r.start <= *end && r.end > *start)
            {
                Some(ExclusionReason::MissingInitialContext)
            } else if history.iter().any(|h| {
                !h.known_arrival
                    && h.arrival.observed_duration_ms.is_none()
                    && h.claim.is_some_and(|claim| claim < *start)
                    && h.end > *start
            }) {
                Some(ExclusionReason::UnknownInitialRemaining)
            } else {
                None
            };
            if let Some(reason) = reason {
                exclusions.excluded_arrivals += members.len() as u64;
                exclusions.excluded_regions += 1;
                exclusions.excluded_span_ms += end - start;
                if let Some(count) = exclusions.by_reason.iter_mut().find(|c| c.reason == reason) {
                    count.arrivals += members.len() as u64;
                    count.regions += 1;
                    count.span_ms += end - start;
                } else {
                    exclusions.by_reason.push(ExclusionCount {
                        reason,
                        arrivals: members.len() as u64,
                        regions: 1,
                        span_ms: end - start,
                    });
                }
                continue;
            }
            exclusions.retained_arrivals += members.len() as u64;
            exclusions.retained_regions += 1;
            exclusions.retained_span_ms += end - start;
            let mut arrivals = Vec::new();
            for h in &members {
                if is_check(h.arrival.priority) {
                    coverage.check_arrivals += 1;
                    if !h.arrival.flags.contains(&Derivation::CommandClassUnknown) {
                        coverage.classified_checks += 1;
                    }
                }
                arrivals.push(rebase(h.arrival.clone(), *start));
            }
            let initial_running = history
                .iter()
                .filter_map(|h| {
                    seeded_machine(h, *start).map(|machine| InitialRunning {
                        arrival: rebase(h.arrival.clone(), *start),
                        machine: machine.to_owned(),
                        remaining_ms: h.end - *start,
                    })
                })
                .collect();
            let mut trace_events = Vec::new();
            let mut state: BTreeMap<(String, u8), MachineEvent> = BTreeMap::new();
            for e in events.iter().filter(|e| e.at_ms < *start) {
                let category = match e.kind {
                    MachineEventKind::Attach | MachineEventKind::Detach => 0,
                    MachineEventKind::Away | MachineEventKind::Back => 1,
                    MachineEventKind::DrainOn | MachineEventKind::DrainOff => 2,
                    MachineEventKind::PressureOpen | MachineEventKind::PressureClose => 3,
                    MachineEventKind::DiskOpen | MachineEventKind::DiskClose => 4,
                };
                state.insert((e.machine.clone(), category), e.clone());
            }
            let initially_attached = machines
                .iter()
                .filter(|m| {
                    let previous = state.get(&(m.id.clone(), 0));
                    let first = events.iter().find(|e| {
                        e.machine == m.id
                            && matches!(e.kind, MachineEventKind::Attach | MachineEventKind::Detach)
                    });
                    previous.is_some_and(|e| e.kind == MachineEventKind::Attach)
                        || (previous.is_none()
                            && !first.is_some_and(|e| e.kind == MachineEventKind::Attach))
                })
                .map(|m| m.id.clone())
                .collect();
            for ((_, category), mut e) in state {
                if category > 0 || (e.kind == MachineEventKind::Attach && e.capacity.is_some()) {
                    e.at_ms = 0;
                    trace_events.push(e);
                }
            }
            for e in events
                .iter()
                .filter(|e| e.at_ms >= *start && e.at_ms <= *end)
            {
                let mut e = e.clone();
                e.at_ms -= *start;
                trace_events.push(e);
            }
            let mut evidence = Vec::new();
            for obs in observations
                .iter()
                .filter(|v| v.at >= *start && v.at.saturating_add(v.duration) <= *end)
            {
                if let Some(h) = members.iter().find(|h| {
                    h.claim.is_some_and(|c| c.abs_diff(obs.at) <= 2000)
                        && h.rows.iter().any(|r| {
                            r.machine.as_ref() == Some(&obs.machine)
                                && r.generation == obs.generation
                        })
                }) {
                    let machine = s.machine(&obs.machine);
                    s.source(&h.arrival.id, "check_result_observations", &obs.id, OBS);
                    evidence.push(ServiceEvidence {
                        machine,
                        work_class: h.arrival.work_class,
                        duration_ms: obs.duration,
                        warm: obs.warm,
                    });
                }
            }
            add_profile_evidence(
                &profiles,
                *start,
                *end,
                &profile_sources,
                &mut evidence,
                &mut s,
            )?;
            let mut latency = Vec::new();
            for h in &members {
                let mut offer = None;
                for r in &h.rows {
                    if r.state == "offered" {
                        offer = Some(r.at);
                    }
                    if r.state == "claimed" {
                        if let Some(at) = offer.take() {
                            latency.push(r.at.saturating_sub(at));
                        }
                    }
                }
            }
            latency.sort_unstable();
            let latency = latency.get(latency.len() / 2).copied().unwrap_or(0);
            traces.push(Trace {
                id: s.token(&format!("trace:{start}:{end}")),
                split,
                source_start_ms: start - window_start,
                duration_ms: end - start,
                offer_latency_ms: latency,
                initially_attached,
                arrivals,
                initial_running,
                events: trace_events,
                service_evidence: evidence,
            });
        }
        exclusions.excluded_fraction = exclusions.excluded_share();
        // The reach split separation checks, seed tails included, in journal time.
        let spans = retained_spans(&traces, window_start)?;
        let covered = covered_runner_rows(&runner_rows, &spans);
        for &index in &covered {
            let row = &runner_rows[index];
            // Modeled rows were sourced per machine when read.
            if let RunnerEventClass::Ignored(_) = runner_event_class(row.kind) {
                s.source(row.kind.as_str(), "runner_events", &row.id, RUNNER);
            }
        }
        let runner_events =
            RunnerEventCoverage::from_rows(covered.iter().map(|&index| runner_rows[index].kind))?;
        exclusions.retained_fraction =
            if exclusions.retained_arrivals + exclusions.excluded_arrivals > 0 {
                1.0 - exclusions.excluded_fraction
            } else {
                0.0
            };
        let evidence: Vec<_> = traces
            .iter()
            .flat_map(|t| t.service_evidence.iter().cloned())
            .collect();
        let supported_warmth = warmth_classes(&evidence);
        for trace in &mut traces {
            for arrival in &mut trace.arrivals {
                if !supported_warmth.contains(arrival.work_class.as_str()) {
                    arrival.flags.push(Derivation::MissingWarmthEvidence);
                }
            }
        }
        let mut evidence_coverage = EvidenceCoverage::default();
        let mut hard_key_input_coverage = EvidenceCoverage::default();
        let mut release_policy = ReleasePolicy {
            new_base_first_journal_unix_ms: first_post_base_journal_at_ms,
            arrivals: ReleaseArrivals::default(),
        };
        for trace in &mut traces {
            let origin = window_start.saturating_add(trace.source_start_ms);
            for arrival in &mut trace.arrivals {
                let hard_key_missing = machines
                    .iter()
                    .filter(|m| !arrival.hard_key_facts_by_machine.contains_key(&m.id))
                    .count() as u64;
                hard_key_input_coverage.arrivals += 1;
                hard_key_input_coverage.machine_pairs += machines.len() as u64;
                hard_key_input_coverage.absent_arrivals += u64::from(hard_key_missing > 0);
                hard_key_input_coverage.absent_machine_pairs += hard_key_missing;
                if hard_key_missing > 0 {
                    arrival.flags.push(Derivation::HardKeyInputAbsent);
                }
                evidence_coverage.arrivals += 1;
                evidence_coverage.machine_pairs += machines.len() as u64;
                let missing = machines
                    .iter()
                    .filter(|m| !arrival.process_evidence_by_machine.contains_key(&m.id))
                    .count() as u64;
                evidence_coverage.absent_arrivals += u64::from(missing > 0);
                evidence_coverage.absent_machine_pairs += missing;
                if missing > 0 {
                    arrival.flags.push(Derivation::ProcessEvidenceAbsent);
                }
                if release_policy
                    .new_base_first_journal_unix_ms
                    .is_some_and(|at| origin.saturating_add(arrival.at_ms) >= at)
                {
                    release_policy.arrivals.after += 1;
                } else {
                    release_policy.arrivals.before += 1;
                }
            }
        }
        let mut flags = vec![
            Derivation::StandingResidentsZero,
            Derivation::CapacitySnapshotAtExtraction,
        ];
        for trace in &traces {
            for arrival in &trace.arrivals {
                for flag in &arrival.flags {
                    if !flags.contains(flag) {
                        flags.push(*flag);
                    }
                }
            }
        }
        Ok(Corpus {
            header: CorpusHeader {
                corpus_id: corpus_id.clone(),
                schema_version: SCHEMA_VERSION,
                sizing_era: SizingEra::Pre8490,
                seat_model: SeatModel::Pre1502,
                peer_protocol_basis: EXECUTOR_PROTOCOL_VERSION,
                admission_model: AdmissionModel::AttemptSentinelV1,
                split,
                flags,
                command_class_coverage: coverage,
                evidence_coverage,
                hard_key_input_coverage,
                release_policy,
                exclusions,
                runner_events,
            },
            machines: machines.clone(),
            host_memory_groups: host_memory_groups.clone(),
            traces,
        })
    };
    let tuning = build(Split::Tuning, &tw)?;
    let heldout = build(Split::Heldout, &hw)?;
    // Independent of the bound: recomputed from the stored records, as freeze does again.
    split_separation(&tuning, &heldout)?;
    let retained = retained_spans(tuning.traces.iter().chain(&heldout.traces), window_start)?;
    let inside: BTreeSet<usize> = covered_runner_rows(&runner_rows, &retained)
        .into_iter()
        .collect();
    let outside_retained_spans = RunnerEventCoverage::outside_retained_spans(
        runner_rows
            .iter()
            .enumerate()
            .filter(|(index, _)| !inside.contains(index))
            .map(|(_, row)| row.kind),
    )?;
    tuning.validate()?;
    heldout.validate()?;
    let summary = ExtractionSummary {
        corpus_id,
        tuning_sha256: sha256(&tuning.to_jsonl()?),
        heldout_sha256: sha256(&heldout.to_jsonl()?),
        tuning_coverage: tuning.header.command_class_coverage.clone(),
        heldout_coverage: heldout.header.command_class_coverage.clone(),
        schema_version: version,
        schema_ledger_sha256: schema_sha,
        capacity_source: "snapshot_at_extraction".into(),
        capacity_snapshot_sha256: o.capacity_snapshot_sha256.clone(),
        excluded_bursts: windows.len() - kept.len(),
        tuning_exclusions: tuning.header.exclusions.clone(),
        heldout_exclusions: heldout.header.exclusions.clone(),
        outside_retained_spans,
    };
    Ok(ExtractedCorpus {
        tuning,
        heldout,
        provenance: s.provenance,
        summary,
    })
}
fn validate_capture_window(window_end: u64) -> Res<()> {
    if window_end >= SEAT_MODEL_CUTOFF_UNIX_MS {
        return Err("capture window reaches seat deployment".into());
    }
    Ok(())
}
/// The machine a measured resident occupies when a region starting at `region_start` opens.
/// Replay seeds exactly these residents, and the split bound takes the end of exactly these, so
/// the two cannot disagree. A resident whose end is unknown is never measured here; it keeps the
/// unknown-resident recovery or exclusion path.
fn seeded_machine(h: &Historical, region_start: u64) -> Option<&str> {
    let measured = h.arrival.observed_duration_ms.is_some();
    let running = h.claim.is_some_and(|claim| claim < region_start) && h.end > region_start;
    if measured && running {
        h.arrival.historical_machine.as_deref()
    } else {
        None
    }
}
/// Each kept window with the latest source time its outcomes can reach: its wait end, every
/// known arrival queued by then, and every measured resident seeded into it or any earlier
/// window. Cumulative, so a cut after a window bounds everything before it. Initial-only residents
/// only constrain the cut; they never become arrivals or region edges.
fn split_bounds(history: &[Historical], kept: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut reach = 0;
    kept.iter()
        .map(|&(start, wait_end)| {
            let members = history
                .iter()
                .filter(|h| h.known_arrival && h.queued <= wait_end)
                .map(|h| h.end);
            let seeds = history
                .iter()
                .filter(|h| seeded_machine(h, start).is_some())
                .map(|h| h.end);
            reach = members.chain(seeds).fold(reach.max(wait_end), u64::max);
            (start, reach)
        })
        .collect()
}
fn rebase(mut a: Arrival, start: u64) -> Arrival {
    a.at_ms = a.at_ms.saturating_sub(start);
    a.waiting_since_ms = a.waiting_since_ms.saturating_sub(start);
    a.horizon_ms = a.horizon_ms.saturating_sub(start);
    a.reserve_from_ms = a.reserve_from_ms.saturating_sub(start);
    a.withdrawal_ms = a.withdrawal_ms.map(|v| v.saturating_sub(start));
    a
}
fn waiting_intervals(h: &Historical) -> Vec<(u64, u64)> {
    let mut intervals = Vec::new();
    let mut waiting = None;
    for row in &h.rows {
        match row.state.as_str() {
            "queued" => {
                if waiting.is_none() {
                    waiting = Some(row.at);
                }
            }
            "claimed" | "completed" | "cancelled" | "expired" => {
                if let Some(start) = waiting.take() {
                    intervals.push((start, row.at.max(start)));
                }
            }
            _ => {}
        }
    }
    if let Some(start) = waiting {
        intervals.push((start, h.end.max(start)));
    }
    intervals
}
fn merge_regions(mut intervals: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    intervals.sort_unstable();
    let mut regions: Vec<(u64, u64)> = Vec::new();
    for (start, end) in intervals {
        if let Some(last) = regions.last_mut() {
            if start.saturating_sub(last.1) < 300_000 {
                last.1 = last.1.max(end);
                continue;
            }
        }
        regions.push((start, end));
    }
    regions
}
fn burst_windows(history: &[Historical]) -> Vec<(u64, u64)> {
    // Each entry's interval hull is its identity edge. Merging those hulls
    // reaches the temporal/shared-identity fixed point before any filtering.
    let mut hulls = Vec::new();
    for h in history.iter().filter(|h| h.known_arrival) {
        let intervals = waiting_intervals(h);
        if let (Some(first), Some(last)) = (intervals.first(), intervals.last()) {
            hulls.push((first.0, last.1));
        }
    }
    loop {
        let regions = merge_regions(hulls.clone());
        let mut changed = false;
        for (start, _) in &regions {
            for h in history.iter().filter(|h| {
                h.known_arrival
                    && h.arrival.observed_duration_ms.is_none()
                    && h.queued < *start
                    && h.claim.is_some_and(|claim| claim < *start)
                    && h.end > *start
            }) {
                let bridge = (h.queued, *start);
                if !hulls.contains(&bridge) {
                    hulls.push(bridge);
                    changed = true;
                }
            }
        }
        if !changed {
            return regions;
        }
    }
}
type ReplayWindow = (u64, u64);
type ReplayWindows = Vec<ReplayWindow>;
fn split_windows(w: &[ReplayWindow]) -> Res<(ReplayWindows, ReplayWindows)> {
    if w.len() < 2 {
        return Err("need two whole qualifying bursts".into());
    }
    let target = (w.len() as f64 * 0.7).round() as usize;
    let cut = (1..w.len())
        .filter(|i| w[*i].0.saturating_sub(w[*i - 1].1) >= PURGE_GAP_MS)
        .min_by_key(|i| i.abs_diff(target))
        .ok_or("no one-hour purge gap between bursts")?;
    Ok((w[..cut].to_vec(), w[cut..].to_vec()))
}
struct ProfileSource {
    identity: String,
    context: String,
    os: String,
    arch: String,
    toolchain: String,
    class: PlacementWorkClass,
    at: u64,
    finished: u64,
    duration: u64,
    warm: Option<bool>,
}
fn add_profile_evidence(
    profiles: &[Vec<Value>],
    start: u64,
    end: u64,
    sources: &[ProfileSource],
    evidence: &mut Vec<ServiceEvidence>,
    s: &mut Sanitizer,
) -> Res<()> {
    // A profile stores no per-sample timestamps. Its newest stamp alone does
    // not establish split ownership. Accept a retained window only when every
    // value is reproduced by the latest same-identity/context observations and
    // all those source runs start AND finish inside this trace.
    let direct_classes = warmth_classes(evidence);
    for r in profiles {
        let identity = text(&r[0])?;
        let context = text(&r[1])?;
        let warm = match text(&r[2])?.as_str() {
            "preparedWarmSlot" => true,
            "cold" | "repositoryOnly" => false,
            _ => continue,
        };
        let updated = int(&r[3])?;
        if updated < start || updated > end {
            continue;
        }
        let durations: Vec<u64> = serde_json::from_str(&text(&r[4])?).map_err(|e| e.to_string())?;
        if durations.is_empty() {
            continue;
        }
        let os = text(&r[5])?;
        let arch = text(&r[6])?;
        let toolchain = text(&r[7])?;
        let mut matching: Vec<_> = sources
            .iter()
            .filter(|v| {
                v.identity == identity
                    && v.context == context
                    && v.os == os
                    && v.arch == arch
                    && v.toolchain == toolchain
                    && v.warm == Some(warm)
                    && v.finished <= updated
            })
            .collect();
        matching.sort_by_key(|v| (v.finished, v.at));
        if matching.len() < durations.len() {
            continue;
        }
        let tail = &matching[matching.len() - durations.len()..];
        if tail
            .iter()
            .zip(&durations)
            .any(|(v, d)| v.duration != *d || v.at < start || v.finished > end)
        {
            continue;
        }
        if tail
            .last()
            .is_none_or(|v| v.finished.abs_diff(updated) > 2000)
        {
            continue;
        }
        let class = tail[0].class;
        if direct_classes.contains(class.as_str()) {
            continue;
        }
        if tail.iter().any(|v| v.class != class) {
            continue;
        }
        let group = s.token(&format!(
            "profile:{identity}:{context}:{os}:{arch}:{toolchain}"
        ));
        s.source(&group,"command_duration_profiles",&format!("{identity}:{context}:{}",text(&r[2])?),
            "SELECT command_identity,executor_class,warmth,updated_at_unix_ms,recent_duration_ms,os,arch,toolchain_fingerprint FROM command_duration_profiles ORDER BY command_identity,executor_class,warmth");
        for duration in durations {
            evidence.push(ServiceEvidence {
                machine: group.clone(),
                work_class: class,
                duration_ms: duration,
                warm: Some(warm),
            });
        }
    }
    Ok(())
}

fn output_path(out: &Path) -> Res<PathBuf> {
    if !out.is_absolute() {
        return Err("output must be absolute".into());
    }
    if out.exists() {
        return Err("output must be a new directory".into());
    }
    let parent = out
        .parent()
        .ok_or("output has no parent")?
        .canonicalize()
        .map_err(|e| e.to_string())?;
    let candidate = parent.join(out.file_name().ok_or("output has no name")?);
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .ok_or("repository root absent")?
        .canonicalize()
        .map_err(|e| e.to_string())?;
    let cwd = std::env::current_dir()
        .map_err(|e| e.to_string())?
        .canonicalize()
        .map_err(|e| e.to_string())?;
    let mut forbidden = vec![
        PathBuf::from("/tmp"),
        PathBuf::from("/private/tmp"),
        PathBuf::from("/var/tmp"),
        repo,
        cwd,
    ];
    for name in ["TMPDIR", "XDG_CACHE_HOME", "CAIRN_TOOL_CACHE"] {
        if let Some(path) = std::env::var_os(name) {
            forbidden.push(PathBuf::from(path));
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        forbidden.push(PathBuf::from(home).join(".cache"));
    }
    if candidate.components().any(|p| p.as_os_str() == ".cache")
        || forbidden
            .iter()
            .any(|p| candidate.starts_with(p.canonicalize().unwrap_or_else(|_| p.clone())))
    {
        return Err("unsafe corpus output location".into());
    }
    Ok(candidate)
}
struct OutputGuard {
    path: PathBuf,
    committed: bool,
}
impl Drop for OutputGuard {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}
fn write_extracted(out: &Path, data: &ExtractedCorpus) -> Res<()> {
    std::fs::create_dir(out).map_err(|e| e.to_string())?;
    let mut guard = OutputGuard {
        path: out.into(),
        committed: false,
    };
    for name in ["tuning", "heldout", "provenance"] {
        std::fs::create_dir(out.join(name)).map_err(|e| e.to_string())?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // Restrict the entire corpus, not only the salt-bearing directory.
        std::fs::set_permissions(out, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| e.to_string())?;
    }
    std::fs::write(out.join("tuning/tuning.jsonl"), data.tuning.to_jsonl()?)
        .map_err(|e| e.to_string())?;
    std::fs::write(out.join("heldout/heldout.jsonl"), data.heldout.to_jsonl()?)
        .map_err(|e| e.to_string())?;
    let p = out.join("provenance");
    std::fs::write(
        p.join("source.json"),
        serde_json::to_vec(&serde_json::json!({
            "summary":data.summary,"salt_hex":data.provenance.salt_hex,
            "tokens":data.provenance.tokens,"time_origins":data.provenance.time_origins,
        }))
        .map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    let mut lines = Vec::new();
    for row in &data.provenance.sources {
        serde_json::to_writer(&mut lines, row).map_err(|e| e.to_string())?;
        lines.push(b'\n');
    }
    std::fs::write(p.join("provenance.jsonl"), lines).map_err(|e| e.to_string())?;
    guard.committed = true;
    Ok(())
}
pub async fn extract(clone: &Path, out: &Path) -> Res<ExtractionSummary> {
    let clone = if clone.is_dir() {
        clone.join("cairn.db")
    } else {
        clone.to_path_buf()
    };
    let clone = clone.as_path();
    cairn_db::storage::census::refuse_live_directory(clone)?;
    let out = output_path(out)?;
    let snapshot = PathBuf::from(
        std::env::var_os("CAIRN_PLACEMENT_CAPACITY_SNAPSHOT")
            .ok_or("CAIRN_PLACEMENT_CAPACITY_SNAPSHOT required")?,
    );
    if !snapshot.is_absolute() {
        return Err("snapshot path must be absolute".into());
    }
    let bytes = std::fs::read(snapshot).map_err(|e| e.to_string())?;
    let capacity_snapshot = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    let mut salt = [0; 32];
    use rand::RngCore;
    rand::rngs::OsRng.fill_bytes(&mut salt);
    let options = ExtractOptions {
        clone: clone.into(),
        capacity_snapshot,
        capacity_snapshot_sha256: sha256(&bytes),
        base_commit: std::env::var("CAIRN_PLACEMENT_BASE_COMMIT")
            .map_err(|_| "CAIRN_PLACEMENT_BASE_COMMIT required")?,
        suite_commands: BTreeMap::new(),
        salt,
    };
    let data = extract_with_options(&options).await?;
    write_extracted(&out, &data)?;
    Ok(data.summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pre_seat_window_and_joined_origin_boundaries() {
        assert!(validate_capture_window(SEAT_MODEL_CUTOFF_UNIX_MS - 1).is_ok());
        assert!(validate_capture_window(SEAT_MODEL_CUTOFF_UNIX_MS).is_err());
        assert!(validate_capture_window(SEAT_MODEL_CUTOFF_UNIX_MS + 1).is_err());
        use RequestOrigin::*;
        for (cadence, expected) in [
            (Some("requested"), RequestOriginRequestedCadence),
            (Some("write"), RequestOriginOrdinary),
            (Some("handoff"), RequestOriginOrdinary),
            (Some("carried"), RequestOriginOrdinary),
            (Some("main_cadence"), RequestOriginMainCadence),
            (Some("unknown"), JoinedOriginIncomplete),
            (None, JoinedOriginIncomplete),
        ] {
            assert_eq!(RequestOrigin::from_cadence(cadence), expected);
            assert_eq!(RequestOrigin::of_joined([expected, expected]), expected);
        }
        assert_eq!(RequestOrigin::of_joined([]), NoJoin);
        assert_eq!(
            RequestOrigin::of_joined([
                RequestOrigin::from_cadence(Some("write")),
                RequestOrigin::from_cadence(Some("handoff")),
            ]),
            RequestOriginOrdinary
        );
        assert_eq!(
            RequestOrigin::of_joined([RequestOriginRequestedCadence, RequestOriginOrdinary,]),
            JoinedOriginConflict
        );
        assert_eq!(
            RequestOrigin::of_joined([RequestOriginOrdinary, JoinedOriginIncomplete,]),
            JoinedOriginConflict
        );
    }
    use serde_json::json;
    fn machine() -> Machine {
        serde_json::from_value(json!({
        "id":"secret-host","os":"linux","arch":"x86_64","role":"general","cores":8,
        "concurrency_limit":8,"total_memory_bytes":34359738368u64,"memory_budget_bytes":17179869184u64,
        "compile_slots":1,"toolchains":["secret-toolchain"],"disk_free_bytes":1099511627776u64,
        "peer_protocol_version":cairn_common::executor_protocol::PeerProtocol::CURRENT.version(),
        "colocated":true,"derived":false
    })).unwrap()
    }
    fn snapshot(path: &Path) -> Vec<Option<Vec<u8>>> {
        cairn_db::storage::db_set_paths(path)
            .iter()
            .map(|p| std::fs::read(p).ok())
            .collect()
    }
    #[tokio::test]
    async fn migrated_extraction_joins_classifies_splits_and_preserves_source() {
        let db = cairn_core_base::storage::migrated_test_db("placement-extraction").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
            VALUES('p','w','P','P','/Users/operator/secret',1,1);",
        )
        .await
        .unwrap();
        let sentinel = "/Users/operator/secret fake-api-key secret@example.com 123e4567-e89b-12d3-a456-426614174000";
        let constraints = json!({"repository":sentinel,"mobility":"spillEligible","selector":{"name":"secret-host"},"verdictPlatforms":["linux"],"homeAffinity":{"previousExecutorId":null}});
        let scoring = json!({"priority":"reviewCheck","reservation":{"memoryBytes":1,"diskGrowthBytes":0,"concurrencyUnits":1},"affinityKey":sentinel,"placementDecision":{"diagnostic":sentinel}});
        for (burst, start) in [(0, 1_000_000u64), (1, 10_000_000)] {
            for item in 0..3 {
                let start = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + start + item * 5000;
                let id = format!("raw-entry-{burst}-{item}");
                let request = format!("physical-{burst}-{item}");
                // One heldout arrival is a residency acquisition; every other id is distinct and
                // raw, so the corpus must carry only the derived kind.
                let attempt = if burst == 1 && item == 0 {
                    cairn_common::executor_protocol::RESIDENCY_ACQUIRE_ATTEMPT_ID.to_owned()
                } else {
                    format!("raw-attempt-{burst}-{item}")
                };
                for (sequence, state, at) in [
                    (0, "queued", start),
                    (1, "offered", start + 39_990),
                    (2, "claimed", start + 40_000),
                    (3, "completed", start + 50_000),
                ] {
                    let mut row_scoring = scoring.clone();
                    if burst == 1 {
                        row_scoring["placement_replay_schema_version"] = json!(2);
                    }
                    if sequence > 0 && item == 0 {
                        let evidence = super::super::super::resource_profiles::ProcessEvidence {
                            demand: Some(super::super::super::resource_profiles::ProcessDemand {
                                peak_bytes: if sequence == 1 { 50 } else { 99 },
                                name: Some(sentinel.into()),
                                suite: Some(sentinel.into()),
                                measured_on: Some(sentinel.into()),
                                kills_here: None,
                                basis: Default::default(),
                            }),
                            ..Default::default()
                        };
                        row_scoring["processEvidenceByExecutor"] = json!({"secret-host": evidence});
                        row_scoring["hardKeyFactsByExecutor"] = json!({"secret-host": {
                            "total_bytes": null,
                            "standing_bytes": 7,
                            "memory_budget_bytes": 100,
                            "bound_bytes": null,
                            "context": sentinel,
                            "kernel_kills": true,
                            "memory_fit_demand_bytes": if sequence == 1 { 150 } else { 199 },
                            "memory_fit_floor_bytes": 125
                        }});
                    }
                    db.execute("INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,detail,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES(?1,?2,?3,'incarnation',?4,?11,'p',?5,'secret-host',7,?6,?7,?8,?9,?10)",
                        cairn_db::turso::params![format!("{id}-{sequence}"),id.clone(),sequence as i64,request.clone(),state,sentinel,constraints.to_string(),row_scoring.to_string(),(start+100_000) as i64,at as i64,attempt.clone()]).await.unwrap();
                }
                if item == 0 {
                    db.execute("INSERT INTO check_requests(id,project_id,suite,consumer,requester_ref,priority,state,commit_sha,request_id,accepted_at_ms,state_since_ms,updated_ms,selection) VALUES(?1,'p','rust-tests','requested','operator','reviewCheck','recorded','base',?2,1,1,1,?3)",
                        cairn_db::turso::params![format!("request-{burst}"),request,if burst == 0 { None } else { Some("full") }]).await.unwrap();
                }
                if item == 1 {
                    db.execute("INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,executor_id,executor_connection_generation,executor_started_at_unix_ms,phase_compile_ms,execution_warmth,output_tail) VALUES(?1,'p','base','tree','unknown-suite','input','env',0,'passed',1,1,1,1,?2,10000,'review','secret-host',7,?3,1000,'cold',?4)",
                        cairn_db::turso::params![format!("observation-{burst}"),(start+50_000) as i64,(start+40_000) as i64,sentinel]).await.unwrap();
                }
            }
        }
        // A completed resident that began before the first kept burst.
        for (seq, state, at) in [
            (0, "queued", 100_000u64),
            (1, "claimed", 100_001),
            (2, "completed", 1_045_000),
        ] {
            db.execute("INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES(?1,'resident',?2,'inc','resident','a','p',?3,'secret-host',7,?4,?5,?7,?6)",
                cairn_db::turso::params![format!("resident-{seq}"),seq as i64,state,constraints.to_string(),scoring.to_string(),(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + at) as i64,(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + 2_000_000) as i64]).await.unwrap();
        }
        // Ignored kinds with and without an executor: inside a span, on both closed edges, between
        // the splits and just past the heldout end. The attributed row's detail is not JSON, so it
        // passes only if ignored rows are classified before their machine or detail is read.
        for (id, kind, executor, at, detail) in [
            ("rt-retention", "retention_pass", None, 1_020_000u64, "{}"),
            ("rt-started", "runner_started", None, 10_000_000, "{}"),
            (
                "rt-probe",
                "executor_reach_probed",
                Some("secret-host"),
                10_030_000,
                "not json",
            ),
            (
                "rt-refused",
                "operator_request_accept_refused",
                None,
                10_060_000,
                "{}",
            ),
            ("rt-between", "runtime_stall", None, 5_000_000, "{}"),
            ("rt-gap", "journal_gap", None, 5_000_001u64, "{}"),
            ("rt-after", "retention_pass", None, 10_060_001, "{}"),
        ] {
            db.execute("INSERT INTO runner_events(id,runner_incarnation,kind,occurred_at_ms,executor_id,detail_json) VALUES(?1,'inc',?2,?3,?4,?5)",
                cairn_db::turso::params![id,kind,(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + at) as i64,executor,detail]).await.unwrap();
        }
        let path = db.path().to_owned();
        drop(db);
        let before = snapshot(&path);
        let options = ExtractOptions {
            clone: path.clone(),
            capacity_snapshot: CaptureSnapshot {
                machines: vec![
                    machine(),
                    Machine {
                        id: "second-host".into(),
                        ..machine()
                    },
                ],
                host_memory_groups: BTreeMap::new(),
                first_post_base_journal_at_ms: None,
            },
            capacity_snapshot_sha256: "snapshot".into(),
            base_commit: "base".into(),
            suite_commands: BTreeMap::from([(
                ("p".into(), "base".into(), "rust-tests".into()),
                "cargo test -p example".into(),
            )]),
            salt: [17; 32],
        };
        let result = extract_with_options(&options).await.unwrap();
        assert_eq!(snapshot(&path), before, "source database trio changed");
        let variant = tempfile::tempdir().unwrap();
        let variant_path = variant.path().join("cairn.db");
        for (from, to) in cairn_db::storage::db_set_paths(&path)
            .into_iter()
            .zip(cairn_db::storage::db_set_paths(&variant_path))
        {
            if from.exists() {
                std::fs::copy(from, to).unwrap();
            }
        }
        let variant_db = cairn_core_base::storage::LocalDb::open(&variant_path)
            .await
            .unwrap();
        variant_db
            .execute("UPDATE check_requests SET cadence='requested'", ())
            .await
            .unwrap();
        drop(variant_db);
        let mut variant_options = options.clone();
        variant_options.clone = variant_path.clone();
        let present = extract_with_options(&variant_options).await.unwrap();
        for corpus in [&present.tuning, &present.heldout] {
            assert_eq!(
                corpus.traces[0].arrivals[0].request_origin,
                RequestOrigin::RequestOriginRequestedCadence
            );
        }
        let variant_db = cairn_core_base::storage::LocalDb::open(&variant_path)
            .await
            .unwrap();
        // Model the older schema without removing rows or rebuilding their joins.
        variant_db
            .execute(
                "ALTER TABLE check_requests RENAME COLUMN cadence TO historical_cadence",
                (),
            )
            .await
            .unwrap();
        drop(variant_db);
        let absent = extract_with_options(&variant_options).await.unwrap();
        for corpus in [&absent.tuning, &absent.heldout] {
            assert_eq!(
                corpus.traces[0].arrivals[0].request_origin,
                RequestOrigin::JoinedOriginIncomplete
            );
            assert_eq!(corpus.request_origin_counts().joined_origin_incomplete, 1);
            assert_eq!(corpus.request_origin_counts().no_join, 2);
        }
        let variant_db = cairn_core_base::storage::LocalDb::open(&variant_path)
            .await
            .unwrap();
        variant_db.execute("INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES('orphan-claim','orphan',1,'inc','orphan','a','p','claimed','secret-host',7,?1,?2,?3,?4)",
            cairn_db::turso::params![constraints.to_string(),scoring.to_string(),(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + 20_000_000) as i64,(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + 500_000) as i64]).await.unwrap();
        drop(variant_db);
        let mut variant_options = options.clone();
        variant_options.clone = variant_path;
        let excluded = extract_with_options(&variant_options).await.unwrap();
        for corpus in [&excluded.tuning, &excluded.heldout] {
            assert!(
                corpus.traces.is_empty(),
                "excluded regions must not supply service evidence"
            );
            assert_eq!(corpus.header.exclusions.excluded_arrivals, 3);
            assert_eq!(corpus.header.exclusions.excluded_regions, 1);
            assert_eq!(
                corpus.header.exclusions.by_reason[0].reason,
                ExclusionReason::UnknownInitialRemaining
            );
            assert!(corpus.header.exclusions.require_freeze_coverage().is_err());
            // Rows existed in the excluded regions; an excluded region counts none of them.
            assert!(corpus
                .header
                .runner_events
                .kinds
                .iter()
                .all(|c| c.rows == 0));
            assert_eq!(
                corpus.admission_kind_evidence(),
                AdmissionKindEvidence::default()
            );
        }
        let mut mismatched_options = options.clone();
        mismatched_options
            .capacity_snapshot
            .first_post_base_journal_at_ms = Some(1);
        assert!(extract_with_options(&mismatched_options)
            .await
            .err()
            .unwrap()
            .contains("cutoff disagrees"));
        assert_eq!(
            result
                .tuning
                .header
                .release_policy
                .new_base_first_journal_unix_ms,
            Some(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + 10_000_000)
        );
        assert_eq!(result.tuning.traces.len(), 1);
        assert_eq!(result.heldout.traces.len(), 1);
        for corpus in [&result.tuning, &result.heldout] {
            assert_eq!(corpus.header.seat_model, SeatModel::Pre1502);
            assert!(!corpus.header.flags.contains(&Derivation::SyntheticQueuedAt));
            assert_eq!(
                corpus.traces[0].arrivals[0].request_origin,
                RequestOrigin::JoinedOriginIncomplete
            );
            assert_eq!(
                corpus.traces[0].arrivals[1].request_origin,
                RequestOrigin::NoJoin
            );
            for arrival in &corpus.traces[0].arrivals {
                let mut encoded = serde_json::to_value(arrival).unwrap();
                assert!(encoded.get("request_origin").is_some());
                encoded.as_object_mut().unwrap().remove("request_origin");
                assert!(serde_json::from_value::<Arrival>(encoded).is_err());
            }
            let mut missing_era = serde_json::to_value(&corpus.header).unwrap();
            missing_era.as_object_mut().unwrap().remove("seat_model");
            assert!(serde_json::from_value::<CorpusHeader>(missing_era).is_err());
            let mut unknown_era = serde_json::to_value(&corpus.header).unwrap();
            unknown_era["seat_model"] = json!("post-1502");
            assert!(serde_json::from_value::<CorpusHeader>(unknown_era).is_err());
            for arrival in &corpus.traces[0].arrivals {
                let mut encoded = serde_json::to_value(arrival).unwrap();
                encoded.as_object_mut().unwrap().remove("admission_kind");
                assert!(serde_json::from_value::<Arrival>(encoded.clone()).is_err());
                // A raw attempt id is not a kind.
                encoded["admission_kind"] = json!("acquire");
                assert!(serde_json::from_value::<Arrival>(encoded).is_err());
            }
            let header = serde_json::to_value(&corpus.header).unwrap();
            assert_eq!(header["admission_model"], "attempt-sentinel-v1");
            assert_eq!(
                header["runner_events"]["boundary"],
                "retained-trace-spans-v1"
            );
            for (field, value) in [
                ("admission_model", None),
                ("admission_model", Some(json!("attempt-sentinel-v2"))),
                ("runner_events", None),
            ] {
                let mut changed = header.clone();
                match value {
                    Some(value) => changed[field] = value,
                    None => drop(changed.as_object_mut().unwrap().remove(field)),
                }
                assert!(
                    serde_json::from_value::<CorpusHeader>(changed).is_err(),
                    "{field}"
                );
            }
            let mut short = corpus.clone();
            short.header.runner_events.kinds.pop();
            assert!(short
                .validate()
                .unwrap_err()
                .contains("registered vocabulary"));
            let mut reordered = corpus.clone();
            reordered.header.runner_events.kinds.swap(0, 1);
            assert!(reordered
                .validate()
                .unwrap_err()
                .contains("registered vocabulary"));
            assert_eq!(corpus.request_origin_counts().joined_origin_incomplete, 1);
            assert_eq!(corpus.request_origin_counts().no_join, 2);
            for arrival in &corpus.traces[0].arrivals {
                assert_eq!(
                    arrival.queued_at_unix_ms,
                    result.provenance.time_origins["extraction_start_unix_ms"]
                        + corpus.traces[0].source_start_ms
                        + arrival.at_ms
                );
            }
            // The same validation boundary covers live arrivals and seeded occupants.
            for initial in [false, true] {
                let mut invalid = corpus.clone();
                if initial {
                    let mut arrival = invalid.traces[0].arrivals[0].clone();
                    arrival.id = "seeded-seat-validation".into();
                    invalid.traces[0].initial_running.push(InitialRunning {
                        machine: arrival.historical_machine.clone().unwrap(),
                        arrival,
                        remaining_ms: 1,
                    });
                }
                let a = if initial {
                    &mut invalid.traces[0]
                        .initial_running
                        .last_mut()
                        .unwrap()
                        .arrival
                } else {
                    &mut invalid.traces[0].arrivals[0]
                };
                a.queued_at_unix_ms = QUEUED_AT_EPOCH_FLOOR_UNIX_MS - 1;
                assert!(invalid.validate().unwrap_err().contains("epoch floor"));
                let a = if initial {
                    &mut invalid.traces[0]
                        .initial_running
                        .last_mut()
                        .unwrap()
                        .arrival
                } else {
                    &mut invalid.traces[0].arrivals[0]
                };
                a.queued_at_unix_ms = SEAT_MODEL_CUTOFF_UNIX_MS;
                assert!(invalid.validate().unwrap_err().contains("seat deployment"));
                let mut encoded = serde_json::to_value(&invalid).unwrap();
                let a = if initial {
                    &mut encoded["traces"][0]["initial_running"][0]["arrival"]
                } else {
                    &mut encoded["traces"][0]["arrivals"][0]
                };
                a.as_object_mut().unwrap().remove("queued_at_unix_ms");
                assert!(serde_json::from_value::<Corpus>(encoded).is_err());
                let mut encoded = serde_json::to_value(&invalid).unwrap();
                let a = if initial {
                    &mut encoded["traces"][0]["initial_running"][0]["arrival"]
                } else {
                    &mut encoded["traces"][0]["arrivals"][0]
                };
                a.as_object_mut().unwrap().remove("request_origin");
                assert!(serde_json::from_value::<Corpus>(encoded).is_err());
            }
            let mut inconsistent = corpus.clone();
            inconsistent.traces[0].arrivals[0].queued_at_unix_ms += 1;
            assert!(inconsistent
                .validate()
                .unwrap_err()
                .contains("inconsistent"));
            let mut relative = corpus.clone();
            for a in &mut relative.traces[0].arrivals {
                a.queued_at_unix_ms = a.at_ms;
            }
            assert!(relative.validate().unwrap_err().contains("epoch floor"));
            corpus.validate().unwrap();
            let mut invalid_standing = corpus.clone();
            let arrival = &mut invalid_standing.traces[0].arrivals[0];
            arrival.standing = true;
            arrival.reserve_from_ms = arrival.at_ms + 1;
            assert!(invalid_standing
                .validate()
                .unwrap_err()
                .contains("immediate entitlement"));
            let arrival = &mut invalid_standing.traces[0].arrivals[0];
            arrival.reserve_from_ms = arrival.at_ms;
            invalid_standing.validate().unwrap();
            assert_eq!(corpus.header.sizing_era, SizingEra::Pre8490);
            let basis = corpus.header.peer_protocol_basis;
            assert_eq!(basis, EXECUTOR_PROTOCOL_VERSION);
            let header = serde_json::to_value(&corpus.header).unwrap();
            assert_eq!(header["sizing_era"], "pre-8490");
            let decoded: CorpusHeader = serde_json::from_value(header.clone()).unwrap();
            assert_eq!(decoded.sizing_era, SizingEra::Pre8490);
            let mut absent = header.clone();
            absent.as_object_mut().unwrap().remove("sizing_era");
            assert!(serde_json::from_value::<CorpusHeader>(absent).is_err());
            let mut unbased = header.clone();
            unbased
                .as_object_mut()
                .unwrap()
                .remove("peer_protocol_basis");
            assert!(serde_json::from_value::<CorpusHeader>(unbased).is_err());
            let mut unknown = header;
            unknown["sizing_era"] = json!("post-8490");
            assert!(serde_json::from_value::<CorpusHeader>(unknown).is_err());
        }
        for (corpus, expected) in [
            (&result.tuning, RequestedSelectionProvenance::Default),
            (&result.heldout, RequestedSelectionProvenance::Full),
        ] {
            let selections: Vec<_> = corpus.traces[0]
                .arrivals
                .iter()
                .map(|a| a.requested_selection)
                .collect();
            assert_eq!(selections, vec![Some(expected), None, None]);
            let serialized = serde_json::to_value(&selections).unwrap();
            let expected_label = match expected {
                RequestedSelectionProvenance::Default => "default",
                RequestedSelectionProvenance::Full => "full",
            };
            assert_eq!(serialized, json!([expected_label, null, null]));
            for arrival in &corpus.traces[0].arrivals {
                let encoded = serde_json::to_value(arrival).unwrap();
                assert!(encoded.get("selection").is_none());
                assert_eq!(
                    encoded.get("requestedSelection"),
                    Some(&serde_json::to_value(arrival.requested_selection).unwrap())
                );
                let decoded: Arrival = serde_json::from_value(encoded.clone()).unwrap();
                assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
                let mut old_field = encoded;
                let requested = old_field
                    .as_object_mut()
                    .unwrap()
                    .remove("requestedSelection")
                    .unwrap();
                old_field["selection"] = requested;
                assert!(serde_json::from_value::<Arrival>(old_field).is_err());
            }
        }
        assert_eq!(result.tuning.traces[0].initial_running.len(), 1);
        assert_eq!(
            result.heldout.traces[0].arrivals[0].admission_kind,
            CellAdmissionKind::Residency
        );
        assert_eq!(
            result.tuning.admission_kind_evidence(),
            AdmissionKindEvidence {
                arrivals: AdmissionKindCounts {
                    command: 3,
                    residency: 0
                },
                initial_running: AdmissionKindCounts {
                    command: 1,
                    residency: 0
                },
            }
        );
        // Zero seeded occupants is an observation, not an omission.
        assert_eq!(
            result.heldout.admission_kind_evidence(),
            AdmissionKindEvidence {
                arrivals: AdmissionKindCounts {
                    command: 2,
                    residency: 1
                },
                initial_running: AdmissionKindCounts::default(),
            }
        );
        let observed = |c: &RunnerEventCoverage| {
            assert_eq!(c.kinds.len(), RunnerEventKind::ALL.len());
            c.kinds
                .iter()
                .filter(|k| k.rows > 0)
                .map(|k| (k.kind.clone(), k.rows))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            observed(&result.tuning.header.runner_events),
            vec![("retention_pass".to_owned(), 1)]
        );
        assert_eq!(
            observed(&result.heldout.header.runner_events),
            vec![
                ("runner_started".to_owned(), 1),
                ("executor_reach_probed".to_owned(), 1),
                ("operator_request_accept_refused".to_owned(), 1),
            ]
        );
        let outside = &result.summary.outside_retained_spans;
        assert_eq!(
            outside.boundary,
            RunnerEventBoundary::OutsideRetainedSpansV1
        );
        assert_eq!(
            outside
                .kinds
                .iter()
                .filter(|k| k.rows > 0)
                .map(|k| (k.kind.as_str(), k.rows))
                .collect::<Vec<_>>(),
            vec![
                ("runtime_stall", 1),
                ("journal_gap", 1),
                ("retention_pass", 1)
            ]
        );
        assert!(result
            .tuning
            .header
            .command_class_coverage
            .require_freeze_coverage()
            .is_err());
        assert!(result.tuning.header.release_policy.arrivals.before > 0);
        assert_eq!(result.tuning.header.release_policy.arrivals.after, 0);
        assert_eq!(result.heldout.header.release_policy.arrivals.before, 0);
        assert!(result.heldout.header.release_policy.arrivals.after > 0);
        for corpus in [&result.tuning, &result.heldout] {
            assert_eq!(corpus.header.hard_key_input_coverage.arrivals, 3);
            assert_eq!(corpus.header.hard_key_input_coverage.absent_arrivals, 3);
            assert_eq!(corpus.header.hard_key_input_coverage.machine_pairs, 6);
            assert_eq!(
                corpus.header.hard_key_input_coverage.absent_machine_pairs,
                5
            );
            assert!(corpus.traces[0]
                .arrivals
                .iter()
                .all(|a| a.flags.contains(&Derivation::HardKeyInputAbsent)));
            let facts = corpus.traces[0]
                .arrivals
                .iter()
                .flat_map(|a| a.hard_key_facts_by_machine.values())
                .next()
                .unwrap();
            assert_eq!(facts.total_bytes, None);
            assert_eq!(facts.standing_bytes, Some(7));
            assert_eq!(facts.bound_bytes, None);
            assert_eq!(facts.memory_fit_demand_bytes, Some(150));
            assert_eq!(facts.memory_fit_floor_bytes, Some(125));
            assert!(facts.context.starts_with("h:"));
            assert_eq!(corpus.header.evidence_coverage.arrivals, 3);
            assert_eq!(corpus.header.evidence_coverage.absent_arrivals, 3);
            assert_eq!(corpus.header.evidence_coverage.machine_pairs, 6);
            assert_eq!(corpus.header.evidence_coverage.absent_machine_pairs, 5);
            assert!(corpus.traces[0]
                .arrivals
                .iter()
                .all(|a| a.flags.contains(&Derivation::ProcessEvidenceAbsent)));
            let evidence = corpus.traces[0]
                .arrivals
                .iter()
                .flat_map(|a| a.process_evidence_by_machine.values())
                .next()
                .unwrap();
            let demand = evidence.demand.as_ref().unwrap();
            assert_eq!(demand.measured_on.as_deref(), Some(facts.context.as_str()));
            assert_eq!(demand.peak_bytes, 50, "first survey wins");
            assert!(demand.name.as_ref().unwrap().starts_with("h:"));
        }
        let tuning = &result.tuning.traces[0];
        let heldout = &result.heldout.traces[0];
        assert!(heldout.source_start_ms >= tuning.source_start_ms + tuning.duration_ms + 3_600_000);
        let tuning_ids: BTreeSet<_> = tuning
            .arrivals
            .iter()
            .map(|a| &a.id)
            .chain(tuning.initial_running.iter().map(|r| &r.arrival.id))
            .collect();
        assert!(heldout.arrivals.iter().all(|a| !tuning_ids.contains(&a.id)));
        assert_eq!(
            tuning
                .arrivals
                .iter()
                .filter(|a| a.command_class.is_compile_class())
                .count(),
            2
        );
        assert_eq!(
            tuning
                .arrivals
                .iter()
                .filter(|a| a.flags.contains(&Derivation::CommandClassUnknown))
                .count(),
            1
        );
        let bytes = [
            result.tuning.to_jsonl().unwrap(),
            result.heldout.to_jsonl().unwrap(),
        ]
        .concat();
        let output = String::from_utf8(bytes).unwrap();
        fn strings(value: &Json, out: &mut Vec<String>) {
            match value {
                Json::String(s) => out.push(s.clone()),
                Json::Array(a) => a.iter().for_each(|v| strings(v, out)),
                Json::Object(o) => o.values().for_each(|v| strings(v, out)),
                _ => {}
            }
        }
        let mut vocabulary = vec![
            "attempt-sentinel-v1".to_owned(),
            "command".into(),
            "residency".into(),
        ];
        strings(
            &serde_json::to_value(RunnerEventCoverage::from_rows([]).unwrap()).unwrap(),
            &mut vocabulary,
        );
        fn allowed(value: &Json, vocabulary: &[String]) {
            match value {
                Json::String(s) => {
                    let opaque = s.strip_prefix("h:").is_some_and(|s| {
                        s.len() == 16
                            && s.bytes()
                                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
                    }) || s
                        .strip_prefix('m')
                        .is_some_and(|s| s.len() >= 2 && s.bytes().all(|c| c.is_ascii_digit()));
                    assert!(
                        opaque
                            || [
                                "header",
                                "machines",
                                "trace",
                                "tuning",
                                "heldout",
                                "pre-8490",
                                "pre-1502",
                                "joined_origin_incomplete",
                                "no_join",
                                "default",
                                "full",
                                "linux",
                                "x86_64",
                                "general",
                                "reviewCheck",
                                "reviewChecks",
                                "cargoTest",
                                "other",
                                "spillEligible",
                                "unmeasured",
                                "work_class",
                                "waiting_since",
                                "command_class",
                                "command_class_unknown",
                                "peer_features",
                                "capacity_snapshot_at_extraction",
                                "standing_residents_zero",
                                "missing_warmth_evidence",
                                "process_evidence_absent",
                                "hard_key_input_absent",
                                "thisPlatform",
                            ]
                            .contains(&s.as_str())
                            || vocabulary.iter().any(|v| v == s),
                        "non-allowlisted output string {s}"
                    );
                }
                Json::Array(a) => {
                    for value in a {
                        allowed(value, vocabulary);
                    }
                }
                Json::Object(o) => {
                    for value in o.values() {
                        allowed(value, vocabulary);
                    }
                }
                _ => {}
            }
        }
        for line in output.lines() {
            allowed(&serde_json::from_str::<Json>(line).unwrap(), &vocabulary);
        }
        for secret in [
            "/Users/",
            "secret@example.com",
            "fake-api-key",
            "secret-host",
            "secret-toolchain",
            "raw-entry",
            "raw-attempt",
            cairn_common::executor_protocol::RESIDENCY_ACQUIRE_ATTEMPT_ID,
        ] {
            assert!(!output.contains(secret), "{secret}");
        }
        assert!(serde_json::to_string(&result.provenance)
            .unwrap()
            .contains("secret@example.com"));
        // Attempts are never tokenized, so not even the evaluator-only provenance holds them.
        assert!(!serde_json::to_string(&result.provenance)
            .unwrap()
            .contains("raw-attempt"));
        let out = tempfile::tempdir().unwrap();
        let output_path = out.path().join("corpus");
        write_extracted(&output_path, &result).unwrap();
        assert!(output_path.join("provenance/source.json").is_file());
        let loaded = Corpus::load(
            &output_path.join("tuning/tuning.jsonl"),
            &result.summary.tuning_sha256,
            Split::Tuning,
        )
        .unwrap();
        assert_eq!(loaded.traces.len(), 1);
        assert!(Corpus::load(
            &output_path.join("tuning/tuning.jsonl"),
            "wrong",
            Split::Tuning
        )
        .is_err());
        let failed = out.path().join("failed");
        std::fs::create_dir(&failed).unwrap();
        {
            let _guard = OutputGuard {
                path: failed.clone(),
                committed: false,
            };
        }
        assert!(!failed.exists());
    }
    #[test]
    fn split_requires_whole_bursts_and_a_full_purge_hour() {
        assert!(split_windows(&[(0, 100), (200, 300)]).is_err());
        let (a, b) =
            split_windows(&[(0, 100), (4_000_000, 4_000_100), (8_000_000, 8_000_100)]).unwrap();
        assert!(b[0].0 - a.last().unwrap().1 >= 3_600_000);
    }
    fn journal_row(attempt: &str) -> Row {
        Row {
            event: "event".into(),
            entry: "entry".into(),
            request: "request".into(),
            project: "p".into(),
            state: "queued".into(),
            machine: None,
            generation: 0,
            decline: None,
            constraints: String::new(),
            scoring: String::new(),
            horizon: 0,
            at: 0,
            sequence: 0,
            source_order: 0,
            attempt: attempt.into(),
        }
    }
    #[test]
    fn entry_admission_kind_maps_only_the_sentinel_and_refuses_unreadable_attempts() {
        use cairn_common::executor_protocol::RESIDENCY_ACQUIRE_ATTEMPT_ID as ACQUIRE;
        assert_eq!(
            entry_admission_kind(&[journal_row(ACQUIRE), journal_row(ACQUIRE)]).unwrap(),
            CellAdmissionKind::Residency
        );
        // Generated, fence, start-process and near-miss ids are all commands.
        for attempt in [
            "0193c2d4-attempt",
            "fence",
            "start-process",
            "acquire-2",
            "Acquire",
        ] {
            assert_eq!(
                entry_admission_kind(&[journal_row(attempt)]).unwrap(),
                CellAdmissionKind::Command,
                "{attempt}"
            );
        }
        assert!(entry_admission_kind(&[]).unwrap_err().contains("no rows"));
        assert!(entry_admission_kind(&[journal_row("")])
            .unwrap_err()
            .contains("empty attempt_id"));
        // The first row alone would classify residency; the changed second row refuses it.
        assert!(
            entry_admission_kind(&[journal_row(ACQUIRE), journal_row("raw")])
                .unwrap_err()
                .contains("differs between its rows")
        );
        assert_eq!(
            modeled_executor(RunnerEventKind::ExecutorDetached, Some("host".into()), 3).unwrap(),
            "host"
        );
        assert!(modeled_executor(RunnerEventKind::ExecutorDetached, None, 3)
            .unwrap_err()
            .contains("executor_detached row 3 names no executor"));
    }
    #[test]
    fn runner_event_vocabulary_is_closed_and_self_update_phases_fail_closed() {
        let mut modeled = Vec::new();
        for kind in RunnerEventKind::ALL {
            assert_eq!(runner_event_kind(kind.as_str()).unwrap(), kind);
            if let RunnerEventClass::Modeled(m) = runner_event_class(kind) {
                modeled.push((kind, m));
            }
        }
        assert_eq!(
            modeled,
            vec![
                (
                    RunnerEventKind::ExecutorAttached,
                    ModeledRunnerEvent::Attach
                ),
                (
                    RunnerEventKind::ExecutorDrainChanged,
                    ModeledRunnerEvent::Drain
                ),
                (
                    RunnerEventKind::ExecutorDetached,
                    ModeledRunnerEvent::Detach
                ),
                (
                    RunnerEventKind::ExecutorSelfUpdate,
                    ModeledRunnerEvent::SelfUpdate
                ),
            ]
        );
        // The six health and operator kinds main added are named, counted and never replayed.
        use IgnoredRunnerEvent::{DatabaseWriteHealth, OperatorAction};
        for (kind, class) in [
            (RunnerEventKind::DatabaseWriteStalled, DatabaseWriteHealth),
            (RunnerEventKind::DatabaseWriteRecovered, DatabaseWriteHealth),
            (
                RunnerEventKind::DatabaseWriteSelfRestart,
                DatabaseWriteHealth,
            ),
            (
                RunnerEventKind::DatabaseWriteSelfRestartDeclined,
                DatabaseWriteHealth,
            ),
            (
                RunnerEventKind::OperatorRequestAcceptChanged,
                OperatorAction,
            ),
            (
                RunnerEventKind::OperatorRequestAcceptRefused,
                OperatorAction,
            ),
        ] {
            assert_eq!(runner_event_class(kind), RunnerEventClass::Ignored(class));
        }
        let every = RunnerEventCoverage::from_rows(RunnerEventKind::ALL).unwrap();
        every
            .validate(RunnerEventBoundary::RetainedTraceSpansV1)
            .unwrap();
        assert!(every
            .validate(RunnerEventBoundary::OutsideRetainedSpansV1)
            .unwrap_err()
            .contains("wrong boundary"));
        assert!(every.kinds.iter().all(|c| c.rows == 1));
        let names: BTreeSet<_> = every.kinds.iter().map(|c| c.kind.as_str()).collect();
        assert_eq!(
            names.len(),
            RunnerEventKind::ALL.len(),
            "stored kind strings are distinct"
        );
        for raw in ["executor_teleported", "", "Executor_Attached"] {
            assert!(
                runner_event_kind(raw).unwrap_err().contains("unregistered"),
                "{raw:?}"
            );
        }
        use MachineEventKind::{Away, Back};
        for (detail, effect) in [
            (json!({"phase": "draining"}), Away),
            (json!({"phase": "directed"}), Away),
            (json!({"phase": "refusalStarted"}), Away),
            (json!({"phase": "updated"}), Back),
            (json!({"phase": "halted"}), Back),
            (json!({"phase": "deferred"}), Back),
            (json!({"phase": "excluded"}), Back),
            (json!({"phase": "abandoned"}), Back),
            (json!({"phase": "restarted"}), Back),
            (json!({"phase": "refusalEnded"}), Back),
            (json!({"refusing": true}), Away),
            (json!({"refusing": false}), Back),
        ] {
            assert_eq!(self_update_effect(&detail).unwrap(), effect, "{detail}");
        }
        for (detail, refusal) in [
            (json!({"phase": "teleporting"}), "unrecognized phase"),
            (json!({"phase": 7}), "not a string"),
            (json!({"refusing": "yes"}), "not a boolean"),
            (json!({}), "neither a phase nor a refusing flag"),
        ] {
            assert!(
                self_update_effect(&detail).unwrap_err().contains(refusal),
                "{detail}"
            );
        }
    }
    #[test]
    fn split_runner_coverage_counts_each_row_once_within_closed_spans() {
        let row = |at, kind| RunnerRow {
            at,
            kind,
            id: format!("row-{at}"),
        };
        let rows = [
            row(4, RunnerEventKind::RetentionPass),
            row(5, RunnerEventKind::RunnerStarted),
            row(10, RunnerEventKind::RetentionPass),
            row(20, RunnerEventKind::OperatorRequestAcceptRefused),
            row(21, RunnerEventKind::RetentionPass),
        ];
        // Retained reaches within one split can overlap; each row still counts once.
        let covered = covered_runner_rows(&rows, &[(5, 10), (8, 20)]);
        assert_eq!(covered, vec![1, 2, 3]);
        let coverage =
            RunnerEventCoverage::from_rows(covered.iter().map(|&i| rows[i].kind)).unwrap();
        let count = |kind: RunnerEventKind| {
            coverage
                .kinds
                .iter()
                .find(|c| c.kind == kind.as_str())
                .unwrap()
                .rows
        };
        assert_eq!(count(RunnerEventKind::RetentionPass), 1);
        assert_eq!(count(RunnerEventKind::RunnerStarted), 1);
        assert_eq!(count(RunnerEventKind::OperatorRequestAcceptRefused), 1);
        assert_eq!(coverage.kinds.iter().map(|c| c.rows).sum::<u64>(), 3);
        // No retained span: every registered kind is still listed, with zero rows.
        assert!(covered_runner_rows(&rows, &[]).is_empty());
        let empty = serde_json::to_value(RunnerEventCoverage::from_rows([]).unwrap()).unwrap();
        assert_eq!(
            empty["kinds"].as_array().unwrap().len(),
            RunnerEventKind::ALL.len()
        );
        assert!(empty["kinds"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["rows"] == 0));
    }
    #[test]
    fn a_journal_gap_inside_retained_spans_refuses_freeze() {
        RunnerEventCoverage::from_rows([])
            .unwrap()
            .require_journal_integrity()
            .unwrap();
        // Every other ignored class is counted and still freezable.
        RunnerEventCoverage::from_rows(
            RunnerEventKind::ALL
                .into_iter()
                .filter(|k| *k != RunnerEventKind::JournalGap),
        )
        .unwrap()
        .require_journal_integrity()
        .unwrap();
        let gapped = RunnerEventCoverage::from_rows([
            RunnerEventKind::JournalGap,
            RunnerEventKind::JournalGap,
        ])
        .unwrap();
        assert!(gapped
            .require_journal_integrity()
            .unwrap_err()
            .starts_with("2 runner-event journal gap"));
    }
    fn seed(corpus: &Corpus, id: &str, remaining_ms: u64) -> InitialRunning {
        let mut arrival = corpus.traces[0].arrivals[0].clone();
        arrival.id = id.into();
        InitialRunning {
            machine: "m01".into(),
            arrival,
            remaining_ms,
        }
    }
    /// Tuning: two traces at [0, 1000] and [2000, 3000], both seeding `resident`.
    fn tuning_pair() -> Corpus {
        let mut corpus = super::super::engine::tests::fixture();
        let mut second = corpus.traces[0].clone();
        second.id = "second".into();
        second.source_start_ms = 2000;
        for arrival in &mut second.arrivals {
            arrival.id = format!("second-{}", arrival.id);
        }
        let resident = seed(&corpus, "resident", 50);
        corpus.traces[0].initial_running.push(resident.clone());
        second.initial_running.push(resident);
        corpus.traces.push(second);
        corpus
    }
    fn heldout_at(source_start_ms: u64) -> Corpus {
        let mut corpus = super::super::engine::tests::fixture();
        corpus.header.split = Split::Heldout;
        for trace in &mut corpus.traces {
            trace.split = Split::Heldout;
            trace.id = "heldout".into();
            trace.source_start_ms = source_start_ms;
            for arrival in &mut trace.arrivals {
                arrival.id = format!("heldout-{}", arrival.id);
            }
        }
        corpus
    }
    #[test]
    fn split_separation_refuses_cross_split_identity_overlap_and_short_purge() {
        let tuning = tuning_pair();
        // Within one split a resident may be seeded twice; each record counts.
        assert_eq!(tuning.admission_kind_evidence().initial_running.command, 2);
        assert_eq!(
            split_separation(&tuning, &heldout_at(3000 + PURGE_GAP_MS)).unwrap(),
            SplitSeparation {
                tuning_reach_ms: Some(3000),
                heldout_first_start_ms: Some(3000 + PURGE_GAP_MS),
                gap_ms: Some(PURGE_GAP_MS),
                overlapping_trace_pairs: 0,
                shared_identities: 0,
            }
        );
        let short = split_separation(&tuning, &heldout_at(3000 + PURGE_GAP_MS - 1)).unwrap_err();
        assert!(short.contains("less than the purge hour"), "{short}");
        let overlap = split_separation(&tuning, &heldout_at(2500)).unwrap_err();
        assert!(
            overlap.contains("tuning second [2000, 3000] overlaps heldout heldout"),
            "{overlap}"
        );
        // A seeded occupant's recorded end extends its trace's reach past the trace end.
        let mut long = tuning_pair();
        long.traces[1].initial_running[0].remaining_ms = 10_000;
        let reach = split_separation(&long, &heldout_at(3000 + PURGE_GAP_MS)).unwrap_err();
        assert!(reach.contains("last tuning reach 12000"), "{reach}");
        // Seed and seed across splits.
        let mut seeded = heldout_at(3000 + PURGE_GAP_MS);
        let resident = seed(&seeded, "resident", 50);
        seeded.traces[0].initial_running.push(resident);
        let shared = split_separation(&tuning, &seeded).unwrap_err();
        assert!(
            shared.contains("identity resident is tuning seeded in trace"),
            "{shared}"
        );
        assert!(shared.contains("seeded in second [2000, 3000]"), "{shared}");
        assert!(shared.contains("heldout seeded in heldout"), "{shared}");
        // Member and seed across splits.
        let mut crossed = heldout_at(3000 + PURGE_GAP_MS);
        let member = seed(&crossed, "e1", 50);
        crossed.traces[0].initial_running.push(member);
        let role = split_separation(&tuning, &crossed).unwrap_err();
        assert!(
            role.contains("identity e1 is tuning member of trace"),
            "{role}"
        );
        assert!(role.contains("heldout seeded in heldout"), "{role}");
        // Reaches from split files freeze did not write are checked, never wrapped or saturated.
        let mut far = heldout_at(3000 + PURGE_GAP_MS);
        far.traces[0].source_start_ms = u64::MAX - 10;
        let overflow = split_separation(&tuning, &far).unwrap_err();
        assert!(
            overflow.contains("trace heldout reach overflows"),
            "{overflow}"
        );
        let mut long_seed = tuning_pair();
        long_seed.traces[1].initial_running[0].remaining_ms = u64::MAX;
        let overflow = split_separation(&long_seed, &heldout_at(3000 + PURGE_GAP_MS)).unwrap_err();
        assert!(
            overflow.contains("trace second reach overflows"),
            "{overflow}"
        );
        // A reach of exactly u64::MAX is representable, but adding the purge hour is not.
        let mut edge = tuning_pair();
        edge.traces[1].source_start_ms = u64::MAX - 1000;
        let overflow = split_separation(&edge, &heldout_at(3000 + PURGE_GAP_MS)).unwrap_err();
        assert!(
            overflow.contains("plus the purge hour overflows"),
            "{overflow}"
        );
        // Only one capture's own splits, in order.
        assert!(split_separation(&heldout_at(0), &tuning)
            .unwrap_err()
            .contains("one capture"));
    }
    #[test]
    fn retained_reach_includes_seed_tails_for_counting_and_separation_alike() {
        const ORIGIN: u64 = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS;
        let mut tuning = super::super::engine::tests::fixture(); // trace `trace` at [0, 1000]
        let tail = seed(&tuning, "resident", 5000);
        tuning.traces[0].initial_running.push(tail);
        // The seed outlives the member trace and sets the reach.
        assert_eq!(retained_reach(&tuning.traces[0]).unwrap(), (0, 5000));
        let spans = retained_spans(&tuning.traces, ORIGIN).unwrap();
        assert_eq!(spans, vec![(ORIGIN, ORIGIN + 5000)]);
        // Counting and separation use the same interval.
        let separated = split_separation(&tuning, &heldout_at(5000 + PURGE_GAP_MS)).unwrap();
        assert_eq!(separated.tuning_reach_ms, Some(spans[0].1 - ORIGIN));
        assert!(
            split_separation(&tuning, &heldout_at(5000 + PURGE_GAP_MS - 1))
                .unwrap_err()
                .contains("last tuning reach 5000")
        );
        // A gap after the members end but before the seed ends is inside and refuses freeze.
        // One millisecond past the seed's end is outside, counted once for the capture.
        let rows = [
            RunnerRow {
                at: ORIGIN + 3000,
                kind: RunnerEventKind::JournalGap,
                id: "gap-in-tail".into(),
            },
            RunnerRow {
                at: ORIGIN + 5001,
                kind: RunnerEventKind::JournalGap,
                id: "gap-after".into(),
            },
        ];
        let covered = covered_runner_rows(&rows, &spans);
        assert_eq!(covered, vec![0]);
        let inside = RunnerEventCoverage::from_rows(covered.iter().map(|&i| rows[i].kind)).unwrap();
        assert!(inside
            .require_journal_integrity()
            .unwrap_err()
            .starts_with("1 runner-event journal gap"));
        let outside = RunnerEventCoverage::outside_retained_spans([rows[1].kind]).unwrap();
        outside
            .validate(RunnerEventBoundary::OutsideRetainedSpansV1)
            .unwrap();
        outside.require_journal_integrity().unwrap_err();
        // The conversion to journal time and the reach itself are checked, never wrapped.
        let shifted = retained_spans(&tuning.traces, u64::MAX - 10).unwrap_err();
        assert!(
            shifted.contains(
                "Tuning trace trace reach 5000 overflows the extraction origin 18446744073709551605"
            ),
            "{shifted}"
        );
        let mut far = tuning.clone();
        far.traces[0].source_start_ms = u64::MAX - 10;
        let reach = retained_reach(&far.traces[0]).unwrap_err();
        assert!(
            reach.contains(
                "Tuning trace trace reach overflows: source start 18446744073709551605 plus span 5000"
            ),
            "{reach}"
        );
    }
}

fn warmth_classes(evidence: &[ServiceEvidence]) -> BTreeSet<String> {
    let mut pairs: BTreeMap<(&str, &str), u8> = BTreeMap::new();
    for e in evidence {
        let mask = match e.warm {
            Some(true) => 1,
            Some(false) => 2,
            None => 0,
        };
        *pairs
            .entry((&e.machine, e.work_class.as_str()))
            .or_default() |= mask;
    }
    pairs
        .into_iter()
        .filter(|(_, mask)| *mask == 3)
        .map(|((_, class), _)| class.into())
        .collect()
}

#[cfg(test)]
mod profile_tests {
    use super::*;
    fn source(at: u64, finished: u64, duration: u64, warm: bool) -> ProfileSource {
        ProfileSource {
            identity: "identity".into(),
            context: "device:executor".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            toolchain: "rust".into(),
            class: PlacementWorkClass::ReviewChecks,
            at,
            finished,
            duration,
            warm: Some(warm),
        }
    }
    fn profile(warm: &str, updated: u64, durations: &str) -> Vec<Value> {
        vec![
            Value::Text("identity".into()),
            Value::Text("device:executor".into()),
            Value::Text(warm.into()),
            Value::Integer(updated as i64),
            Value::Text(durations.into()),
            Value::Text("linux".into()),
            Value::Text("x86_64".into()),
            Value::Text("rust".into()),
        ]
    }
    #[test]
    fn only_fully_attributed_profile_windows_supply_warmth() {
        let sources = vec![
            source(1900, 2000, 100, true),
            source(3800, 4000, 200, false),
        ];
        let profiles = vec![
            profile("preparedWarmSlot", 2000, "[100]"),
            profile("cold", 4000, "[200]"),
        ];
        let mut sanitizer = Sanitizer::new([1; 32], "v".into(), "sha".into());
        let mut evidence = Vec::new();
        add_profile_evidence(
            &profiles,
            1000,
            5000,
            &sources,
            &mut evidence,
            &mut sanitizer,
        )
        .unwrap();
        assert!(warmth_classes(&evidence).contains("reviewChecks"));
        assert_eq!(evidence.len(), 2);
        let mut crossing = Vec::new();
        add_profile_evidence(
            &profiles,
            3000,
            5000,
            &sources,
            &mut crossing,
            &mut sanitizer,
        )
        .unwrap();
        assert!(warmth_classes(&crossing).is_empty());
        let mut unattributed = Vec::new();
        add_profile_evidence(
            &[profile("preparedWarmSlot", 2000, "[50,100]")],
            1000,
            5000,
            &sources,
            &mut unattributed,
            &mut sanitizer,
        )
        .unwrap();
        assert!(
            unattributed.is_empty(),
            "newest timestamp must not admit undated old samples"
        );
    }
}

#[cfg(test)]
mod region_tests {
    use super::*;
    use serde_json::json;
    fn history(id: &str, states: &[(&str, u64)], end: u64) -> Historical {
        let claim = states
            .iter()
            .rev()
            .find(|(state, _)| *state == "claimed")
            .map(|(_, at)| *at);
        let observed = states
            .iter()
            .find(|(state, _)| *state == "completed")
            .and_then(|(_, at)| claim.map(|start| at - start));
        let rows = states
            .iter()
            .enumerate()
            .map(|(sequence, (state, at))| Row {
                event: format!("{id}-{sequence}"),
                entry: id.into(),
                request: id.into(),
                project: "p".into(),
                state: (*state).into(),
                machine: Some("m01".into()),
                generation: 1,
                decline: None,
                constraints: String::new(),
                scoring: String::new(),
                horizon: 10_000_000,
                at: *at,
                sequence: sequence as u64,
                source_order: sequence as u64,
                attempt: id.into(),
            })
            .collect();
        let arrival:Arrival=serde_json::from_value(json!({
            "id":id,"at_ms":states[0].1,"queued_at_unix_ms":states[0].1,"request_origin":"no_join","waiting_since_ms":states[0].1,"horizon_ms":10000000,"reserve_from_ms":900000,"sequence":0,
            "priority":"reviewCheck","work_class":"reviewChecks","command_class":"cargoTest","admission_kind":"command","mobility":"spillEligible",
            "reservation":{"memoryBytes":1,"diskGrowthBytes":0,"concurrencyUnits":1},"learned_estimate":null,"process_evidence_by_machine":{},"requestedSelection":null,"hard_key_facts_by_machine":{},"standing":false,
            "project":"h:0000000000000000","repository":"h:0000000000000000","affinity":null,"selector":null,
            "pinned_machine":null,"home_machine":null,"required_peer_features":[],"verdict_platforms":[],
            "historical_machine":"m01","observed_duration_ms":observed,"historical_warm":false,"withdrawal_ms":null,"flags":[]
        })).unwrap();
        Historical {
            known_arrival: true,
            arrival,
            queued: states[0].1,
            claim,
            end,
            rows,
        }
    }
    #[test]
    fn identity_and_temporal_edges_close_before_filter_or_split() {
        let linked = history(
            "linked",
            &[
                ("queued", 0),
                ("claimed", 1000),
                ("queued", 2_000_000),
                ("claimed", 2_040_000),
                ("completed", 2_050_000),
            ],
            2_050_000,
        );
        let inside = history(
            "inside",
            &[
                ("queued", 1_000_000),
                ("claimed", 1_001_000),
                ("completed", 1_002_000),
            ],
            1_002_000,
        );
        let later = history(
            "later",
            &[
                ("queued", 6_000_000),
                ("claimed", 6_040_000),
                ("completed", 6_050_000),
            ],
            6_050_000,
        );
        let regions = burst_windows(&[linked, inside, later]);
        assert_eq!(regions, vec![(0, 2_040_000), (6_000_000, 6_040_000)]);
        let (tuning, heldout) = split_windows(&regions).unwrap();
        assert_eq!(tuning.len(), 1);
        assert_eq!(heldout.len(), 1);
        // This entry's total lifetime exceeds 30s, but neither wait does.
        let short_waits = history(
            "short",
            &[
                ("queued", 0),
                ("claimed", 1),
                ("queued", 2_000_000),
                ("claimed", 2_000_001),
                ("completed", 2_000_002),
            ],
            2_000_002,
        );
        assert!(waiting_intervals(&short_waits)
            .iter()
            .all(|(start, end)| end - start < 30_000));
    }
    #[test]
    fn censored_known_arrival_extends_backward_instead_of_dropping_occupancy() {
        let censored = history("censored", &[("queued", 0), ("claimed", 1)], 5_000_000);
        let later = history(
            "later",
            &[
                ("queued", 1_000_000),
                ("claimed", 1_040_000),
                ("completed", 1_050_000),
            ],
            1_050_000,
        );
        assert_eq!(burst_windows(&[censored, later]), vec![(0, 1_040_000)]);
        let exclusions = Exclusions {
            retained_arrivals: 89,
            excluded_arrivals: 11,
            ..Default::default()
        };
        assert!(exclusions.require_freeze_coverage().is_err());
        let exclusions = Exclusions {
            retained_arrivals: 90,
            excluded_arrivals: 10,
            ..Default::default()
        };
        assert!(exclusions.require_freeze_coverage().is_ok());
    }
    const HOUR: u64 = PURGE_GAP_MS;
    /// A measured resident with no recorded arrival: claimed at 1, ended four hours later.
    fn initial_only(end: u64) -> Historical {
        let mut resident = history("resident", &[("claimed", 1), ("completed", end)], end);
        resident.known_arrival = false;
        resident
    }
    fn waiting_region(id: &str, queued: u64) -> Historical {
        history(
            id,
            &[
                ("queued", queued),
                ("claimed", queued + 35_000),
                ("completed", queued + 40_000),
            ],
            queued + 40_000,
        )
    }
    #[test]
    fn an_initial_only_resident_pushes_the_cut_past_its_end_or_refuses() {
        let resident = initial_only(4 * HOUR);
        let first = waiting_region("first", HOUR);
        let second = waiting_region("second", 3 * HOUR);
        assert_eq!(seeded_machine(&resident, HOUR), Some("m01"));
        assert_eq!(seeded_machine(&resident, 3 * HOUR), Some("m01"));
        let pair = [resident, first, second];
        let kept = burst_windows(&pair);
        assert_eq!(
            kept,
            vec![(HOUR, HOUR + 35_000), (3 * HOUR, 3 * HOUR + 35_000)]
        );
        // Without the seed term the purge passed and the resident seeded both splits.
        // With it, the resident's end bounds both windows and no legal cut remains.
        assert_eq!(
            split_bounds(&pair, &kept),
            vec![(HOUR, 4 * HOUR), (3 * HOUR, 4 * HOUR)]
        );
        assert!(split_windows(&split_bounds(&pair, &kept))
            .unwrap_err()
            .contains("no one-hour purge gap"));
        // A later region a full purge hour after the resident's end takes the cut, and the
        // resident seeds only tuning; one millisecond sooner refuses.
        for (third_start, legal) in [(5 * HOUR, true), (5 * HOUR - 1, false)] {
            let [resident, first, second] = pair.each_ref().map(history_clone);
            let third = waiting_region("third", third_start);
            let all = [resident, first, second, third];
            let kept = burst_windows(&all);
            let bounded = split_bounds(&all, &kept);
            match split_windows(&bounded) {
                Ok((tuning, heldout)) => {
                    assert!(legal);
                    assert_eq!(tuning.len(), 2);
                    assert_eq!(bounded[1], (3 * HOUR, 4 * HOUR));
                    assert_eq!(heldout, vec![(third_start, third_start + 40_000)]);
                    assert_eq!(seeded_machine(&all[0], third_start), None);
                }
                Err(error) => {
                    assert!(!legal);
                    assert!(error.contains("no one-hour purge gap"));
                }
            }
        }
    }
    fn history_clone(h: &Historical) -> Historical {
        Historical {
            known_arrival: h.known_arrival,
            arrival: h.arrival.clone(),
            queued: h.queued,
            claim: h.claim,
            end: h.end,
            rows: h.rows.clone(),
        }
    }
    #[test]
    fn an_unknown_end_resident_neither_seeds_nor_bounds() {
        // Claimed, never completed: no measured end, so the existing exclusion path owns it.
        let mut unknown = history("unknown", &[("claimed", 1)], 10 * HOUR);
        unknown.known_arrival = false;
        assert_eq!(unknown.arrival.observed_duration_ms, None);
        assert_eq!(seeded_machine(&unknown, HOUR), None);
        let region = waiting_region("region", HOUR);
        let both = [unknown, region];
        let kept = burst_windows(&both);
        assert_eq!(split_bounds(&both, &kept), vec![(HOUR, HOUR + 40_000)]);
    }
}
