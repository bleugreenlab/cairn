// WHY: The instance's running runner holds a process lock on its own database, so this module never
// opens the file: it asks that runner to run the read-only `cairn://db` projection over `/api/mcp`,
// which re-validates the statement policy on its side.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures_util::future::join_all;

use cairn_common::paths;
use cairn_common::protocol::{CallbackRequest, CallbackResponse};
use cairn_common::read::{ReadBatchEnvelope, SegmentKind};

const DEV_DB_HTTP_TIMEOUT: Duration = Duration::from_secs(10);

const DEV_DB_PROBE_TIMEOUT: Duration = Duration::from_millis(300);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DevInstance {
    pub key: String,
    pub branch: String,
    pub home: PathBuf,
    pub runner_port: u16,
}

#[derive(Debug)]
pub(crate) enum ResolveError {
    NoInstances,
    NotFound {
        selector: String,
        available: Vec<String>,
    },
    NoneRunning {
        available: Vec<String>,
    },
    AmbiguousRunning {
        running: Vec<String>,
    },
}

impl ResolveError {
    pub fn message(&self) -> String {
        match self {
            ResolveError::NoInstances => "No dev instance is registered. Launch one with `bun run dev:instance`, then query it with cairn://dev/db?sql=<read-only SQL>.".to_string(),
            ResolveError::NotFound { selector, available } => {
                if available.is_empty() {
                    format!("No dev instance matches '{selector}', and none are registered. Launch one with `bun run dev:instance --branch {selector}`.")
                } else {
                    format!("No dev instance matches '{selector}'. Registered: {}. Select one with ?at=<key>.", available.join(", "))
                }
            }
            ResolveError::NoneRunning { available } => format!("Several dev instances are registered ({}) but none are running. Start one with `bun run dev:instance`, or read cairn://dev to see their state.", available.join(", ")),
            ResolveError::AmbiguousRunning { running } => format!("Multiple dev instances are running ({}). Select one with ?at=<key>.", running.join(", ")),
        }
    }
}

fn load_registry() -> BTreeMap<String, u32> {
    let Some(path) = paths::dev_instance_registry_path() else {
        return BTreeMap::new();
    };
    let Ok(text) = std::fs::read_to_string(&path) else {
        return BTreeMap::new();
    };
    serde_json::from_str::<BTreeMap<String, u32>>(&text).unwrap_or_default()
}

fn instances_from(home_root: &Path, registry: &BTreeMap<String, u32>) -> Vec<DevInstance> {
    let mut instances: Vec<DevInstance> = registry
        .iter()
        .filter_map(|(branch, slot)| {
            let key = paths::dev_instance_slug(branch)?;
            let port =
                paths::DEV_INSTANCE_RUNNER_PORT_BASE.checked_add(u16::try_from(*slot).ok()?)?;
            let home = home_root.join(format!("{}{key}", paths::DEV_INSTANCE_HOME_PREFIX));
            Some(DevInstance {
                key,
                branch: branch.clone(),
                home,
                runner_port: port,
            })
        })
        .collect();
    instances.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| a.branch.cmp(&b.branch)));
    instances.dedup_by(|a, b| a.key == b.key);
    instances
}

fn discover_instances() -> Vec<DevInstance> {
    let Some(home_root) = paths::os_home_dir() else {
        return Vec::new();
    };
    instances_from(&home_root, &load_registry())
        .into_iter()
        .filter(|inst| inst.home.is_dir())
        .collect()
}

fn keys(instances: &[DevInstance]) -> Vec<String> {
    instances.iter().map(|i| i.key.clone()).collect()
}

fn select_by_key(instances: Vec<DevInstance>, selector: &str) -> Result<DevInstance, ResolveError> {
    let slug = paths::dev_instance_slug(selector);
    instances
        .iter()
        .find(|inst| slug.as_deref() == Some(inst.key.as_str()))
        .cloned()
        .ok_or_else(|| ResolveError::NotFound {
            selector: selector.to_string(),
            available: keys(&instances),
        })
}

fn select_default(
    instances: Vec<DevInstance>,
    running_keys: &[String],
) -> Result<DevInstance, ResolveError> {
    match instances.len() {
        0 => Err(ResolveError::NoInstances),
        1 => Ok(instances.into_iter().next().unwrap()),
        _ => {
            let running: Vec<DevInstance> = instances
                .iter()
                .filter(|inst| running_keys.contains(&inst.key))
                .cloned()
                .collect();
            match running.len() {
                1 => Ok(running.into_iter().next().unwrap()),
                0 => Err(ResolveError::NoneRunning {
                    available: keys(&instances),
                }),
                _ => Err(ResolveError::AmbiguousRunning {
                    running: keys(&running),
                }),
            }
        }
    }
}

pub(crate) async fn resolve_instance(selector: Option<&str>) -> Result<DevInstance, ResolveError> {
    let instances = discover_instances();
    match selector {
        Some(sel) => select_by_key(instances, sel),
        None => {
            if instances.len() <= 1 {
                return select_default(instances, &[]);
            }
            let running = running_keys(&instances).await;
            select_default(instances, &running)
        }
    }
}

async fn running_keys(instances: &[DevInstance]) -> Vec<String> {
    let probes = instances
        .iter()
        .map(|inst| async move { is_running(inst.runner_port).await.then(|| inst.key.clone()) });
    join_all(probes).await.into_iter().flatten().collect()
}

async fn is_running(port: u16) -> bool {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    matches!(
        tokio::time::timeout(DEV_DB_PROBE_TIMEOUT, tokio::net::TcpStream::connect(addr)).await,
        Ok(Ok(_))
    )
}

// WHY: `sql` rides raw and last because the receiving `cairn://db` parser takes it literally
// (`RAW_VALUE_KEYS`); encoding it here would double-escape a `%`.
fn build_db_uri(sql: &str, offset: usize, limit: Option<usize>, allow_scan: bool) -> String {
    let mut uri = format!("cairn://db?offset={offset}");
    if let Some(limit) = limit {
        uri.push_str(&format!("&limit={limit}"));
    }
    if allow_scan {
        uri.push_str("&allow_scan=true");
    }
    uri.push_str("&sql=");
    uri.push_str(sql);
    uri
}

// WHY: SQL rows are escaped to single lines, so the first blank line after the frame header marks
// the start of the appended affordance.
fn extract_db_body(text: &str) -> String {
    let after_header = match text.split_once('\n') {
        Some((first, rest)) if first.starts_with("=== ") && first.ends_with(" ===") => rest,
        _ => text,
    };
    after_header
        .split("\n\n")
        .next()
        .unwrap_or(after_header)
        .trim_end()
        .to_string()
}

pub(crate) async fn query_db(
    instance: &DevInstance,
    sql: &str,
    offset: usize,
    limit: Option<usize>,
    allow_scan: bool,
) -> Result<String, String> {
    let token = cairn_common::auth::load_mcp_token_from(&instance.home).ok_or_else(|| {
        format!(
            "Could not read dev instance '{}' MCP secret at {}. Make sure the instance is running with `bun run dev:instance`.",
            instance.key,
            instance.home.join("mcp_auth_secret").display()
        )
    })?;

    let inner_uri = build_db_uri(sql, offset, limit, allow_scan);
    let request = CallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "read_batch".to_string(),
        payload: serde_json::json!({ "paths": [inner_uri] }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let url = format!("http://127.0.0.1:{}/api/mcp", instance.runner_port);

    let response = cairn_tls::client()
        .post(&url)
        .timeout(DEV_DB_HTTP_TIMEOUT)
        .header("Authorization", format!("Bearer {token}"))
        .json(&request)
        .send()
        .await
        .map_err(|error| {
            format!(
                "Dev instance '{}' is not reachable on runner port {} ({error}). Start it with `bun run dev:instance`, or pick another with cairn://dev/db?at=<key>.",
                instance.key, instance.runner_port
            )
        })?;

    let status = response.status();
    let body = response.text().await.map_err(|error| {
        format!(
            "Failed to read dev instance '{}' response: {error}",
            instance.key
        )
    })?;
    if !status.is_success() {
        return Err(format!(
            "Dev instance '{}' callback returned HTTP {}. Its MCP secret may have rotated; relaunch the instance.",
            instance.key,
            status.as_u16()
        ));
    }

    let callback: CallbackResponse = serde_json::from_str(&body).map_err(|error| {
        format!(
            "Could not parse dev instance '{}' response: {error}",
            instance.key
        )
    })?;
    let envelope: ReadBatchEnvelope = serde_json::from_str(&callback.result).map_err(|error| {
        format!(
            "Could not parse dev instance '{}' read envelope: {error}",
            instance.key
        )
    })?;
    relay_db_result(envelope)
}

fn relay_db_result(envelope: ReadBatchEnvelope) -> Result<String, String> {
    let body = extract_db_body(&envelope.text);
    if envelope
        .segments
        .iter()
        .any(|segment| segment.kind == SegmentKind::Error)
    {
        Err(body)
    } else {
        Ok(body)
    }
}

async fn query_pid(instance: &DevInstance) -> Result<u32, String> {
    let token = cairn_common::auth::load_mcp_token_from(&instance.home).ok_or_else(|| {
        format!(
            "MCP secret unreadable at {}",
            instance.home.join("mcp_auth_secret").display()
        )
    })?;

    let request = CallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "process_info".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let url = format!("http://127.0.0.1:{}/api/mcp", instance.runner_port);

    let response = cairn_tls::client()
        .post(&url)
        .timeout(DEV_DB_HTTP_TIMEOUT)
        .header("Authorization", format!("Bearer {token}"))
        .json(&request)
        .send()
        .await
        .map_err(|error| {
            format!(
                "not reachable on runner port {} ({error})",
                instance.runner_port
            )
        })?;

    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|error| format!("response unreadable: {error}"))?;
    if !status.is_success() {
        return Err(format!(
            "callback returned HTTP {} (secret may have rotated; relaunch)",
            status.as_u16()
        ));
    }

    let callback: CallbackResponse =
        serde_json::from_str(&body).map_err(|error| format!("response unparseable: {error}"))?;
    parse_pid_body(&callback.result)
}

fn parse_pid_body(result: &str) -> Result<u32, String> {
    if result.trim() == cairn_mcp::dispatch::NO_ATTACHED_UI_PID {
        return Err("no desktop UI is attached; launch or reconnect the dev GUI".to_string());
    }
    result
        .trim()
        .parse::<u32>()
        .map_err(|_| format!("returned an unexpected process id: {result:?}"))
}

async fn partition_live() -> (Vec<DevInstance>, usize) {
    let instances = discover_instances();
    if instances.is_empty() {
        return (Vec::new(), 0);
    }
    let running = running_keys(&instances).await;
    let total = instances.len();
    let live: Vec<DevInstance> = instances
        .into_iter()
        .filter(|inst| running.contains(&inst.key))
        .collect();
    let stopped = total - live.len();
    (live, stopped)
}

fn instance_line(inst: &DevInstance) -> String {
    format!(
        "- {} branch={} port={}",
        inst.key, inst.branch, inst.runner_port
    )
}

pub(crate) async fn render_collection() -> String {
    let (live, stopped) = partition_live().await;
    let mut lines = Vec::new();
    if live.is_empty() && stopped == 0 {
        lines.push(
            "No dev instances are registered. Launch one with `bun run dev:instance`.".to_string(),
        );
    } else if live.is_empty() {
        lines.push(format!(
            "No dev instances are running ({stopped} registered but stopped). Start one with `bun run dev:instance`."
        ));
    } else {
        lines.push(format!(
            "{} running dev instance{}:",
            live.len(),
            if live.len() == 1 { "" } else { "s" }
        ));
        for inst in &live {
            lines.push(instance_line(inst));
        }
        if stopped > 0 {
            lines.push(format!(
                "({stopped} other registered instance{} stopped; not shown)",
                if stopped == 1 { " is" } else { "s are" }
            ));
        }
    }
    lines.push(String::new());
    lines.push("Process-introspection tools for a running instance you launched:".to_string());
    lines.push("- cairn://dev/db   read-only SQL against the instance database (?sql=<read-only SQL>, ?at=<branch-or-key>)".to_string());
    lines.push("- cairn://dev/pid  OS process id(s) of running instance(s), to target with external tools like Axon (?at=<branch-or-key>)".to_string());
    lines.join("\n")
}

pub(crate) async fn render_listing() -> String {
    let (live, stopped) = partition_live().await;
    if live.is_empty() && stopped == 0 {
        return "No dev instances are registered. Launch one with `bun run dev:instance`, then query it with cairn://dev/db?sql=<read-only SQL>.".to_string();
    }
    if live.is_empty() {
        return format!(
            "No dev instances are running ({stopped} registered but stopped). Start one with `bun run dev:instance`, then query cairn://dev/db?sql=<read-only SQL>."
        );
    }
    let mut lines = vec![format!(
        "{} running dev instance{} (query with cairn://dev/db?at=<key>&sql=<read-only SQL>):",
        live.len(),
        if live.len() == 1 { "" } else { "s" }
    )];
    for inst in &live {
        lines.push(instance_line(inst));
    }
    if stopped > 0 {
        lines.push(format!(
            "({stopped} other registered instance{} stopped; not shown)",
            if stopped == 1 { " is" } else { "s are" }
        ));
    }
    lines.push(
        "The selector accepts the branch name or its slug key. With exactly one running instance, ?at= is optional.".to_string(),
    );
    lines.join("\n")
}

pub(crate) async fn render_pids(selector: Option<&str>) -> Result<String, String> {
    let instances = discover_instances();
    if instances.is_empty() {
        return Ok("No dev instance is registered. Launch one with `bun run dev:instance`, then read cairn://dev/pid.".to_string());
    }
    if let Some(sel) = selector {
        return match select_by_key(instances, sel) {
            Ok(inst) => query_pid(&inst).await.map(|pid| {
                format!(
                    "- {} branch={} pid={} port={}",
                    inst.key, inst.branch, pid, inst.runner_port
                )
            }),
            Err(error) => Err(error.message()),
        };
    }
    let running = running_keys(&instances).await;
    let live: Vec<&DevInstance> = instances
        .iter()
        .filter(|inst| running.contains(&inst.key))
        .collect();
    if live.is_empty() {
        return Ok(format!(
            "No dev instances are running ({} registered but stopped). Start one with `bun run dev:instance`, then read cairn://dev/pid.",
            instances.len()
        ));
    }
    Ok(join_all(live.iter().map(|inst| pid_line(inst)))
        .await
        .join("\n"))
}

async fn pid_line(inst: &DevInstance) -> String {
    match query_pid(inst).await {
        Ok(pid) => format!(
            "- {} branch={} pid={} port={}",
            inst.key, inst.branch, pid, inst.runner_port
        ),
        Err(error) => format!(
            "- {} branch={} unavailable ({error})",
            inst.key, inst.branch
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry(entries: &[(&str, u32)]) -> BTreeMap<String, u32> {
        entries
            .iter()
            .map(|(branch, slot)| (branch.to_string(), *slot))
            .collect()
    }

    #[test]
    fn instances_from_derives_key_home_and_port() {
        let root = Path::new("/home/u");
        let reg = registry(&[("agent/cairn-1928-builder-0", 3)]);
        let instances = instances_from(root, &reg);
        assert_eq!(instances.len(), 1);
        let inst = &instances[0];
        assert_eq!(inst.key, "agent-cairn-1928-builder-0");
        assert_eq!(
            inst.home,
            Path::new("/home/u/.cairn-dev-agent-cairn-1928-builder-0")
        );
    }

    #[test]
    fn instances_from_skips_unsluggable_branches() {
        let reg = registry(&[("///", 1), ("main", 2)]);
        let instances = instances_from(Path::new("/h"), &reg);
        assert_eq!(keys(&instances), vec!["main".to_string()]);
    }

    #[test]
    fn select_by_key_accepts_branch_or_slug() {
        let reg = registry(&[("feature/Foo Bar", 1)]);
        let instances = instances_from(Path::new("/h"), &reg);
        assert!(select_by_key(instances.clone(), "feature/Foo Bar").is_ok());
        assert!(select_by_key(instances.clone(), "feature-foo-bar").is_ok());
        let err = select_by_key(instances, "nope").unwrap_err();
        assert!(matches!(err, ResolveError::NotFound { .. }));
    }

    #[test]
    fn select_default_rules() {
        assert!(matches!(
            select_default(vec![], &[]).unwrap_err(),
            ResolveError::NoInstances
        ));

        let many = instances_from(Path::new("/h"), &registry(&[("a", 1), ("b", 2)]));
        let one = instances_from(Path::new("/h"), &registry(&[("solo", 1)]));
        assert_eq!(select_default(one, &[]).unwrap().key, "solo");
        assert_eq!(
            select_default(many.clone(), &["b".to_string()])
                .unwrap()
                .key,
            "b"
        );
        assert!(matches!(
            select_default(many.clone(), &[]).unwrap_err(),
            ResolveError::NoneRunning { .. }
        ));
        assert!(matches!(
            select_default(many, &["a".to_string(), "b".to_string()]).unwrap_err(),
            ResolveError::AmbiguousRunning { .. }
        ));
    }

    #[test]
    fn build_db_uri_keeps_sql_raw_and_round_trips() {
        let sql = "SELECT * FROM issues WHERE title LIKE '%bug%' AND a & b";
        let uri = build_db_uri(sql, 5, Some(10), true);
        let split = cairn_common::query::split_target_query(&uri).unwrap();
        assert_eq!(
            split
                .params
                .iter()
                .find(|param| param.key == "sql")
                .map(|param| param.value.as_str()),
            Some(sql)
        );
        assert_eq!(
            split
                .params
                .iter()
                .find(|param| param.key == "allow_scan")
                .map(|param| param.value.as_str()),
            Some("true")
        );
    }

    #[test]
    fn extract_db_body_strips_frame_and_affordance() {
        let text = "=== cairn://db?sql=... [2 rows] ===\nid\tname\n1\tA\n2\tB\n\n## Live database SQL projection\n### filters\n- sql=...";
        assert_eq!(extract_db_body(text), "id\tname\n1\tA\n2\tB");
        let envelope = ReadBatchEnvelope {
            text: "=== cairn://db?sql=... [error] ===\nUse &allow_scan=true.\n\n## Live database SQL projection".into(),
            images: Vec::new(),
            segments: vec![cairn_common::read::SegmentMeta::new(
                "cairn://db",
                SegmentKind::Error,
                cairn_common::read::NaturalUnit::Line,
                cairn_common::read::BodyFormat::Text,
            )],
            affordances: Vec::new(),
            bodies: None,
        };
        assert_eq!(
            relay_db_result(envelope),
            Err("Use &allow_scan=true.".into())
        );
    }

    #[test]
    fn parse_pid_body_reads_a_bare_pid() {
        assert_eq!(parse_pid_body("12345").unwrap(), 12345);
        assert_eq!(parse_pid_body("  678\n").unwrap(), 678);
    }

    #[test]
    fn parse_pid_body_rejects_non_numeric() {
        assert!(parse_pid_body("").is_err());
        assert!(parse_pid_body("Unknown tool: process_info").is_err());
    }
}
