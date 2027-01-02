use super::super::corpus::*;
use super::super::sanitize::Sanitizer;
use super::regions::validate_capture_window;
use super::rows::*;
use super::ExtractOptions;
use cairn_db::turso::{Connection, Value};
use serde_json::Value as Json;
use std::collections::BTreeMap;

pub(super) struct CaptureFacts {
    pub(super) version: String,
    pub(super) schema_sha: String,
    pub(super) first_post_base_journal_at_ms: Option<u64>,
    pub(super) first_v3_journal_at_ms: Option<u64>,
    pub(super) window_end: u64,
    pub(super) repos: BTreeMap<String, String>,
    pub(super) requests: BTreeMap<String, Vec<JoinedRequest>>,
    pub(super) observations: Vec<Observation>,
    pub(super) names: Vec<(String, String)>,
}

pub(super) struct Capture {
    pub(super) facts: CaptureFacts,
    pub(super) grouped: BTreeMap<String, Vec<Row>>,
    pub(super) runner_source: Vec<Vec<Value>>,
    pub(super) sanitizer: Sanitizer,
}

pub(super) async fn read_capture(conn: &Connection, o: &ExtractOptions) -> Res<Capture> {
    let ledger = query(conn, LEDGER, &[0]).await?;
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
    let source = query(conn, QUEUE, &[11, 1, 12, 0]).await?;
    let mut first_post_base_journal_at_ms = None;
    let mut first_v3_journal_at_ms = None;
    for row in &source {
        let Some(version) = opt_text(&row[9])
            .and_then(|scoring| serde_json::from_str::<Json>(&scoring).ok())
            .and_then(|scoring| scoring["placement_replay_schema_version"].as_u64())
        else {
            continue;
        };
        let at = int(&row[11])?;
        if version >= 2 {
            first_post_base_journal_at_ms.get_or_insert(at);
        }
        if version == 3 {
            first_v3_journal_at_ms.get_or_insert(at);
        }
    }
    if o.capacity_snapshot.first_post_base_journal_at_ms.is_some()
        && o.capacity_snapshot.first_post_base_journal_at_ms != first_post_base_journal_at_ms
    {
        return Err("snapshot cutoff disagrees with clone journal marker".into());
    }
    let runner_source = query(conn, RUNNER, &[2, 0]).await?;
    let mut appearances = Vec::new();
    for r in &source {
        if let Some(machine) = opt_text(&r[5]) {
            appearances.push((int(&r[11])?, machine));
        }
    }
    for r in &runner_source {
        if let Some(machine) = nullable_text(&r[3])? {
            appearances.push((int(&r[2])?, machine));
        }
    }
    appearances.sort();
    for (_, machine) in appearances {
        s.machine(&machine);
    }
    for r in &ledger {
        s.source("schema", "cairn_schema_migrations", &text(&r[0])?, LEDGER);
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
    if first_v3_journal_at_ms.is_none() {
        validate_capture_window(window_end)?;
    }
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
    let repos = query(conn, "SELECT id,repo_path FROM projects ORDER BY id", &[0])
        .await?
        .into_iter()
        .map(|r| Ok((text(&r[0])?, text(&r[1])?)))
        .collect::<Res<BTreeMap<_, _>>>()?;
    let mut requests: BTreeMap<String, Vec<JoinedRequest>> = BTreeMap::new();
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
    for r in query(conn, &request_sql, &[4]).await? {
        let token = s.token(&text(&r[0])?);
        s.source(&token, "check_requests", &text(&r[4])?, &request_sql);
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
    for r in query(conn, OBS, &[6, 0]).await? {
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
    for r in query(conn,"SELECT enrolled_endpoint_id,executor_name FROM executor_enrollments WHERE device_kind='executor' ORDER BY enrolled_endpoint_id", &[0]).await? {
        if let Some(name)=opt_text(&r[1]) {names.push((text(&r[0])?,name));}
    }
    for m in &o.capacity_snapshot.machines {
        names.push((m.id.clone(), m.id.clone()));
        if m.colocated {
            names.push((m.id.clone(), "colocated".into()));
        }
    }
    Ok(Capture {
        facts: CaptureFacts {
            version,
            schema_sha,
            first_post_base_journal_at_ms,
            first_v3_journal_at_ms,
            window_end,
            repos,
            requests,
            observations,
            names,
        },
        grouped,
        runner_source,
        sanitizer: s,
    })
}
