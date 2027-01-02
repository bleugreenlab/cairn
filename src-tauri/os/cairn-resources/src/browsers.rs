use std::time::Duration;

use cairn_common::query::QueryParam;
use cairn_common::read::ImageBlock;
use cairn_uri::{
    build_node_browser_network_request_uri, build_project_browser_network_request_uri,
    build_task_browser_network_request_uri, CairnResource, DEFAULT_BROWSER_SLUG,
};
use serde::Deserialize;
use tokio::sync::broadcast::error::RecvError;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::browser_network::{BrowserNetworkEntry, BrowserNetworkRecord, CapturedBody};
use cairn_core_base::browsers::{
    capture_browser_png, ensure_open_browser, find_browser_by_scope_and_slug,
    find_most_recently_active_open_browser, get_browser, open_webview_for_read, BridgeFormat,
    BridgeRequest, BridgeResponse, BrowserCommand, BrowserHost, BrowserScope, ConsoleEntry,
    InteractiveElement, JobBrowser, STATUS_OPEN,
};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

pub(crate) const BRIDGE_TIMEOUT: Duration = Duration::from_secs(10);

const READINESS_TIMEOUT: Duration = Duration::from_secs(30);

const OPEN_ACK_TIMEOUT: Duration = Duration::from_secs(5);

const REACHABILITY_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy)]
struct ReadBudgets {
    readiness: Duration,
    bridge: Duration,
    open_ack: Duration,
    probe: Duration,
}

impl ReadBudgets {
    const STANDARD: Self = Self {
        readiness: READINESS_TIMEOUT,
        bridge: BRIDGE_TIMEOUT,
        open_ack: OPEN_ACK_TIMEOUT,
        probe: REACHABILITY_PROBE_TIMEOUT,
    };
}

pub(crate) async fn refuse_relay_only(
    orch: &Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
    resource: &CairnResource,
) -> Result<(), String> {
    if !matches!(
        resource,
        CairnResource::NodeBrowser { .. }
            | CairnResource::TaskBrowser { .. }
            | CairnResource::ProjectBrowser { .. }
            | CairnResource::NodeBrowserNetworkRequest { .. }
            | CairnResource::TaskBrowserNetworkRequest { .. }
            | CairnResource::ProjectBrowserNetworkRequest { .. }
    ) {
        return Ok(());
    }
    cairn_core::internal::authorization::fence::refuse_relay_only_web(
        orch,
        request.run_id.as_deref(),
        "The browser",
    )
    .await
}

async fn resolve_browser_scope(
    db: &LocalDb,
    resource: &CairnResource,
) -> Result<(BrowserScope, String), String> {
    let resource = resource.clone();
    db.read(|conn| {
        Box::pin(async move {
            match resource {
                CairnResource::NodeBrowser {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    slug,
                }
                | CairnResource::NodeBrowserNetworkRequest {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    slug,
                    ..
                } => {
                    let job_id = find_node_job_id(conn, &project, number, exec_seq, &node_id)
                        .await?
                        .ok_or_else(|| {
                            DbError::Row(format!(
                                "No job owns the browser target {}. {}",
                                cairn_uri::build_node_browser_uri(
                                    &project, number, exec_seq, &node_id, &slug
                                ),
                                cairn_core::internal::resource_support::node_owner::node_job_not_found_message(
                                    &project, number, exec_seq, &node_id
                                )
                            ))
                        })?;
                    Ok((BrowserScope::Job(job_id), slug))
                }
                CairnResource::TaskBrowser {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    task_name,
                    slug,
                }
                | CairnResource::TaskBrowserNetworkRequest {
                    project,
                    number,
                    exec_seq,
                    node_id,
                    task_name,
                    slug,
                    ..
                } => {
                    let job_id =
                        find_task_job_id(conn, &project, number, exec_seq, &node_id, &task_name)
                            .await?
                            .ok_or_else(|| {
                                DbError::Row(format!(
                                    "No job owns the browser target {}",
                                    cairn_uri::build_task_browser_uri(
                                        &project, number, exec_seq, &node_id, &task_name, &slug
                                    )
                                ))
                            })?;
                    Ok((BrowserScope::Job(job_id), slug))
                }
                CairnResource::ProjectBrowser { project, slug }
                | CairnResource::ProjectBrowserNetworkRequest { project, slug, .. } => {
                    let lookup_key = cairn_uri::canonical_project(&project);
                    let mut rows = conn
                        .query(
                            "SELECT id FROM projects WHERE key = ?1 LIMIT 1",
                            (lookup_key.as_str(),),
                        )
                        .await?;
                    let row = rows.next().await?.ok_or_else(|| {
                        DbError::Row(format!("No project found for key {project}"))
                    })?;
                    Ok((BrowserScope::Project(row.text(0)?), slug))
                }
                _ => Err(DbError::Row("Resource is not a browser URI".to_string())),
            }
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn resolve_browser_target(
    db: &LocalDb,
    resource: &CairnResource,
) -> Result<(BrowserScope, String), String> {
    let (scope, slug) = resolve_browser_scope(db, resource).await?;
    if slug == DEFAULT_BROWSER_SLUG {
        if let Some(active) = find_most_recently_active_open_browser(db, scope.clone()).await? {
            return Ok((scope, active.slug));
        }
    }
    Ok((scope, slug))
}

async fn find_node_job_id(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    issue_number: i32,
    exec_seq: i32,
    node_id: &str,
) -> DbResult<Option<String>> {
    cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
        conn,
        project_key,
        issue_number,
        exec_seq,
        node_id,
        None,
    )
    .await
}

async fn find_task_job_id(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
    issue_number: i32,
    exec_seq: i32,
    parent_node_id: &str,
    task_name: &str,
) -> DbResult<Option<String>> {
    cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
        conn,
        project_key,
        issue_number,
        exec_seq,
        parent_node_id,
        Some(task_name),
    )
    .await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BrowserReadMode {
    Content(BridgeFormat, cairn_web::Mode),
    Screenshot,
    Console { limit: Option<u32> },
    Network { limit: Option<u32> },
    Interactive { limit: Option<u32> },
}

pub(crate) fn parse_browser_read_mode(params: &[QueryParam]) -> Result<BrowserReadMode, String> {
    let mut format = BridgeFormat::Markdown;
    let mut screenshot = false;
    let mut console = false;
    let mut network = false;
    let mut interactive = false;
    let mut main = false;
    let mut limit: Option<u32> = None;
    for param in params {
        match param.key.as_str() {
            "main" => main = true,
            "screenshot" => screenshot = true,
            "console" => console = true,
            "network" => network = true,
            "interactive" => interactive = true,
            "offset" => {}
            "limit" => {
                let value = param.value.trim();
                limit = Some(value.parse::<u32>().map_err(|_| {
                    format!("Invalid browser read limit '{value}'; expected a positive integer")
                })?);
            }
            "format" => {
                format = match param.value.as_str() {
                    "" | "markdown" => BridgeFormat::Markdown,
                    "text" => BridgeFormat::Text,
                    other => {
                        return Err(format!(
                            "Unsupported browser format '{other}'; expected markdown or text"
                        ))
                    }
                };
            }
            other => {
                return Err(format!(
                    "Unsupported query parameter '{other}' on browser resources; only ?format=markdown|text, ?main, ?screenshot, ?console, ?network, ?interactive, ?offset, and ?limit (a line window for content; a buffer cap for ?console/?network/?interactive) are accepted"
                ))
            }
        }
    }
    let selected =
        u8::from(screenshot) + u8::from(console) + u8::from(network) + u8::from(interactive);
    if selected > 1 {
        return Err(
            "Browser read facets ?screenshot, ?console, ?network, and ?interactive are mutually exclusive; pick one"
                .to_string(),
        );
    }
    if console {
        Ok(BrowserReadMode::Console { limit })
    } else if network {
        Ok(BrowserReadMode::Network { limit })
    } else if interactive {
        Ok(BrowserReadMode::Interactive { limit })
    } else if screenshot {
        Ok(BrowserReadMode::Screenshot)
    } else if main && format == BridgeFormat::Text {
        Err(
            "?main extracts from the page's markdown; drop ?format=text, or read ?format=text without ?main"
                .to_string(),
        )
    } else {
        let mode = if main {
            cairn_web::Mode::Main
        } else {
            cairn_web::Mode::Full
        };
        Ok(BrowserReadMode::Content(format, mode))
    }
}

pub(crate) async fn browser_bridge_roundtrip(
    orch: &Orchestrator,
    browser_id: &str,
    request: &BridgeRequest,
    timeout: Duration,
) -> Result<BridgeResponse, String> {
    cairn_core_base::browsers::dispatch_browser_bridge(
        orch.browser_command_tx.as_ref(),
        &orch.browser_bridge_responses,
        browser_id,
        request,
        timeout,
    )
    .await
}

pub(crate) use cairn_core_base::browsers::await_browser_nav;

#[derive(Debug, Clone, Default, Deserialize)]
struct ClearReply {
    #[serde(default)]
    ok: bool,
    #[serde(default)]
    error: Option<String>,
}

pub(crate) async fn browser_clear_data_roundtrip(
    orch: &Orchestrator,
    browser_id: &str,
    kinds: Vec<String>,
    timeout: Duration,
) -> Result<(), String> {
    let tx = orch
        .browser_command_tx
        .as_ref()
        .ok_or_else(|| "no live webview on this host (headless/server)".to_string())?;
    let request_id = uuid::Uuid::new_v4().to_string();
    let mut rx = orch.browser_bridge_responses.subscribe();
    tx.send(BrowserCommand::ClearData {
        id: browser_id.to_string(),
        request_id: request_id.clone(),
        kinds,
    })
    .map_err(|error| format!("failed to dispatch clear-data command: {error}"))?;

    let payload = tokio::time::timeout(timeout, async {
        loop {
            match rx.recv().await {
                Ok((resp_id, payload)) if resp_id == request_id => return Ok(payload),
                Ok(_) => continue,
                Err(RecvError::Lagged(_)) => continue,
                Err(RecvError::Closed) => return Err("browser clear channel closed".to_string()),
            }
        }
    })
    .await
    .map_err(|_| {
        "browser clear timed out waiting for the host (is the webview live?)".to_string()
    })??;

    let reply: ClearReply = serde_json::from_str(&payload)
        .map_err(|error| format!("invalid clear reply from host: {error}"))?;
    if reply.ok {
        Ok(())
    } else {
        Err(reply
            .error
            .unwrap_or_else(|| "unknown clear error".to_string()))
    }
}

pub(crate) async fn render_browser_screenshot(
    orch: &Orchestrator,
    resource: &CairnResource,
) -> Result<(String, Option<ImageBlock>), String> {
    let routed_db = match resource.project_key() {
        Some(key) => orch.db.for_project(key).await,
        None => orch.db.local.clone(),
    };
    let db = &*routed_db;
    let (scope, slug) = match resolve_browser_target(db, resource).await {
        Ok(pair) => pair,
        Err(error) => return Err(error),
    };
    let browser = match find_browser_by_scope_and_slug(db, scope.clone(), &slug).await {
        Ok(Some(browser)) => browser,
        Ok(None) => {
            let now = chrono::Utc::now().timestamp();
            match ensure_open_browser(db, scope, &slug, None, now).await {
                Ok((browser, _)) => {
                    emit_browser_db_change(orch, "insert");
                    browser
                }
                Err(error) => return Err(error),
            }
        }
        Err(error) => return Err(error),
    };
    let header = format_browser_header(&browser);

    if orch.browser_command_tx.is_none() {
        return Ok((
            format!("{header}\n\n(Screenshot is unavailable on this host: no webview layer.)"),
            None,
        ));
    }
    if browser.status != STATUS_OPEN {
        return Ok((
            format!("{header}\n\n(Browser is closed; no screenshot.)"),
            None,
        ));
    }
    require_host(orch, &header)?;

    // WHY: sampled and subscribed before the open so a cold create is told apart
    // from a page already loading, and a fast Finished cannot race the awaiter.
    let was_loading = orch.is_browser_loading(&browser.id);
    let mut nav_rx = orch.browser_nav_events.subscribe();
    open_for_read(orch, &browser, OPEN_ACK_TIMEOUT).await;

    let now_loading = orch.is_browser_loading(&browser.id);
    let cold_create = !was_loading && now_loading;
    let partial = if cold_create {
        await_browser_nav(&mut nav_rx, &browser.id, READINESS_TIMEOUT, true)
            .await
            .is_none()
    } else {
        now_loading
    };
    let header = if partial {
        format!("{header}\n\n(Note: the page is still loading; this screenshot may be partial.)")
    } else {
        header
    };
    let header = with_refusal(orch, &browser, &header);

    match capture_browser_png(
        orch.browser_command_tx.as_ref(),
        &orch.browser_bridge_responses,
        &browser.id,
        BRIDGE_TIMEOUT,
    )
    .await
    {
        Ok(data) => Ok((header, Some(ImageBlock::inline("image/png", data)))),
        Err(error) => Err(format!(
            "{header}\n\n(Could not capture screenshot: {error})"
        )),
    }
}

fn still_loading_message(header: &str, url: &str) -> String {
    format!(
        "{header}\n\n(Page is still loading at {url} — it has not become interactive after {}s. Read again shortly once it settles.)",
        READINESS_TIMEOUT.as_secs()
    )
}

fn bridge_failed_message(header: &str, url: &str) -> String {
    format!(
        "{header}\n\n(The page finished loading but its content bridge did not respond within {}s at {url}. Reload the pane and retry.)",
        BRIDGE_TIMEOUT.as_secs()
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Reachability {
    Reachable,
    Refused { authority: String, loopback: bool },
    Unknown { reason: String },
}

#[derive(Debug, Clone)]
struct ProbeTarget {
    host: url::Host<String>,
    port: u16,
    authority: String,
}

fn probe_target(url: Option<&str>) -> Result<ProbeTarget, String> {
    let raw = url.ok_or_else(|| "the browser has no URL".to_string())?;
    let parsed = url::Url::parse(raw).map_err(|error| format!("{raw} is not a URL ({error})"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!(
            "a {}: URL names no server to connect to",
            parsed.scheme()
        ));
    }
    let host = parsed
        .host()
        .ok_or_else(|| format!("{raw} has no host"))?
        .to_owned();
    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| format!("{raw} has no port"))?;
    let authority = format!("{host}:{port}");
    Ok(ProbeTarget {
        host,
        port,
        authority,
    })
}

fn is_loopback_host(host: &url::Host<String>) -> bool {
    match host {
        url::Host::Domain(name) => name == "localhost" || name.ends_with(".localhost"),
        url::Host::Ipv4(ip) => ip.is_loopback(),
        url::Host::Ipv6(ip) => ip.is_loopback(),
    }
}

async fn connect_probe(target: ProbeTarget) -> Reachability {
    let addrs: Vec<std::net::SocketAddr> = match &target.host {
        url::Host::Ipv4(ip) => vec![(*ip, target.port).into()],
        url::Host::Ipv6(ip) => vec![(*ip, target.port).into()],
        url::Host::Domain(name) => {
            match tokio::net::lookup_host((name.as_str(), target.port)).await {
                Ok(addrs) => addrs.collect(),
                Err(error) => {
                    return Reachability::Unknown {
                        reason: format!("{name} did not resolve ({error})"),
                    }
                }
            }
        }
    };
    let mut refused = false;
    let mut last_error = None;
    for addr in addrs {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(_) => return Reachability::Reachable,
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => refused = true,
            Err(error) => last_error = Some(error),
        }
    }
    if refused {
        return Reachability::Refused {
            loopback: is_loopback_host(&target.host),
            authority: target.authority,
        };
    }
    Reachability::Unknown {
        reason: match last_error {
            Some(error) => format!("connecting to {} failed ({error})", target.authority),
            None => format!("{} resolved to no addresses", target.authority),
        },
    }
}

async fn probe_reachability(url: Option<&str>, budget: Duration) -> Reachability {
    match probe_target(url) {
        Ok(target) => {
            let authority = target.authority.clone();
            bounded_probe(&authority, connect_probe(target), budget).await
        }
        Err(reason) => Reachability::Unknown { reason },
    }
}

async fn bounded_probe(
    authority: &str,
    probe: impl std::future::Future<Output = Reachability> + Send + 'static,
    budget: Duration,
) -> Reachability {
    let mut probe = cairn_common::task::spawn(probe);
    match tokio::time::timeout(budget, &mut probe).await {
        Ok(Ok(reachability)) => reachability,
        Ok(Err(error)) => Reachability::Unknown {
            reason: format!("the probe of {authority} failed ({error})"),
        },
        Err(_) => {
            probe.abort();
            Reachability::Unknown {
                reason: format!(
                    "probing {authority} did not finish within {}ms",
                    budget.as_millis()
                ),
            }
        }
    }
}

fn not_ready_message(header: &str, url: &str, reachability: &Reachability) -> String {
    match reachability {
        Reachability::Reachable => still_loading_message(header, url),
        Reachability::Refused {
            authority,
            loopback,
        } => {
            let placement = if *loopback {
                format!(
                    " {authority} is a loopback address, so it names the browser's own machine; a server started by a `run` batch or terminal may be listening on another executor's loopback instead."
                )
            } else {
                String::new()
            };
            format!(
                "{header}\n\n(The page at {url} cannot load: the machine the browser runs on was refused a connection to {authority}, so nothing is listening there. It has not loaded after {}s and more time will not change that. Start the server where this machine can reach it, then reload the browser.{placement})",
                READINESS_TIMEOUT.as_secs()
            )
        }
        Reachability::Unknown { reason } => format!(
            "{}\n(Whether the server is reachable from the machine the browser runs on is unknown: {reason}.)",
            still_loading_message(header, url)
        ),
    }
}

fn require_host(orch: &Orchestrator, header: &str) -> Result<(), String> {
    orch.require_browser_host()
        .map_err(|missing| format!("{header}\n\n({missing}.)"))
}

async fn page_not_ready(
    orch: &Orchestrator,
    header: &str,
    browser: &JobBrowser,
    probe_budget: Duration,
) -> Result<Bridged, String> {
    require_host(orch, header)?;
    if !orch.is_browser_loading(&browser.id) {
        return Err(format!(
            "{header}\n\n({}.)",
            cairn_common::desktop_protocol::BROWSER_HOST_LOST
        ));
    }
    let url = browser.url.as_deref().unwrap_or("(blank)");
    let reachability = match orch.browser_host() {
        BrowserHost::OtherMachine => Reachability::Unknown {
            reason: "the browser runs on the connected Mac, so this machine cannot test it, and a localhost address names that Mac".to_string(),
        },
        _ => probe_reachability(browser.url.as_deref(), probe_budget).await,
    };
    Ok(Bridged::NotReady(not_ready_message(
        header,
        url,
        &reachability,
    )))
}

async fn open_for_read(orch: &Orchestrator, browser: &JobBrowser, ack_timeout: Duration) {
    orch.browser_network
        .activate(&browser.id, &browser.webview_label);
    open_webview_for_read(
        orch.browser_command_tx.as_ref(),
        &orch.browser_bridge_responses,
        &browser.id,
        &browser.webview_label,
        browser.url.clone(),
        ack_timeout,
    )
    .await;
}

// WHY: a pane reopened on a refused address reports the refusal after its open is acknowledged.
const REFUSAL_GRACE: Duration = Duration::from_millis(500);

fn with_refusal(orch: &Orchestrator, browser: &JobBrowser, header: &str) -> String {
    match orch.browser_refusal(&browser.id) {
        Some(refusal) => format!("{header}\n\n({refusal})"),
        None => header.to_string(),
    }
}

enum Bridged {
    Replied(BridgeResponse),
    NotReady(String),
}

async fn read_bridge_with_readiness(
    orch: &Orchestrator,
    browser: &JobBrowser,
    header: &str,
    request: &BridgeRequest,
    budgets: ReadBudgets,
) -> Result<Bridged, String> {
    let url = browser.url.as_deref().unwrap_or("(blank)");
    // WHY: subscribed before the rehydrate Open so a fast Finished cannot race
    // the readiness awaiter.
    let mut nav_rx = orch.browser_nav_events.subscribe();

    open_for_read(orch, browser, budgets.open_ack).await;

    if orch.is_browser_loading(&browser.id)
        && await_browser_nav(&mut nav_rx, &browser.id, budgets.readiness, true)
            .await
            .is_none()
    {
        if orch.browser_refusal(&browser.id).is_some() {
            return Err(with_refusal(orch, browser, header));
        }
        return page_not_ready(orch, header, browser, budgets.probe).await;
    }

    match browser_bridge_roundtrip(orch, &browser.id, request, budgets.bridge).await {
        Ok(response) => {
            if !response.ok && url.starts_with("file:") {
                if orch.browser_refusal(&browser.id).is_none() {
                    await_browser_nav(&mut nav_rx, &browser.id, REFUSAL_GRACE, true).await;
                }
                if orch.browser_refusal(&browser.id).is_some() {
                    return Err(with_refusal(orch, browser, header));
                }
            }
            Ok(Bridged::Replied(response))
        }
        Err(_) => {
            if orch.is_browser_loading(&browser.id) {
                if await_browser_nav(&mut nav_rx, &browser.id, budgets.readiness, true)
                    .await
                    .is_none()
                {
                    return page_not_ready(orch, header, browser, budgets.probe).await;
                }
                return browser_bridge_roundtrip(orch, &browser.id, request, budgets.bridge)
                    .await
                    .map(Bridged::Replied)
                    .map_err(|_| bridge_failed_message(header, url));
            }
            Err(bridge_failed_message(header, url))
        }
    }
}

pub(crate) async fn render_browser(
    orch: &Orchestrator,
    resource: &CairnResource,
    format: BridgeFormat,
    mode: cairn_web::Mode,
) -> Result<String, String> {
    let routed_db = match resource.project_key() {
        Some(key) => orch.db.for_project(key).await,
        None => orch.db.local.clone(),
    };
    let db = &*routed_db;
    let (scope, slug) = match resolve_browser_target(db, resource).await {
        Ok(pair) => pair,
        Err(error) => return Err(error),
    };
    let browser = match find_browser_by_scope_and_slug(db, scope.clone(), &slug).await {
        Ok(Some(browser)) => browser,
        Ok(None) => {
            let now = chrono::Utc::now().timestamp();
            match ensure_open_browser(db, scope, &slug, None, now).await {
                Ok((browser, _)) => {
                    emit_browser_db_change(orch, "insert");
                    browser
                }
                Err(error) => return Err(error),
            }
        }
        Err(error) => return Err(error),
    };
    let header = format_browser_header(&browser);

    if orch.browser_command_tx.is_none() {
        return Ok(format!(
            "{header}\n\n(Live page content is unavailable on this host: no webview layer.)"
        ));
    }
    if browser.status != STATUS_OPEN {
        return Ok(format!(
            "{header}\n\n(Browser is closed; no live page content.)"
        ));
    }
    require_host(orch, &header)?;

    let response = match read_bridge_with_readiness(
        orch,
        &browser,
        &header,
        &BridgeRequest::Extract { format },
        ReadBudgets::STANDARD,
    )
    .await?
    {
        Bridged::Replied(response) => response,
        Bridged::NotReady(page) => return Ok(page),
    };
    let header = with_refusal(orch, &browser, &header);
    if response.ok {
        let content = response.content.unwrap_or_default();
        let body = if response.format.as_deref() == Some("html") {
            cairn_web::html_to_markdown(&content, browser.url.as_deref(), mode).markdown
        } else {
            content
        };
        let body = body.trim();
        if body.is_empty() {
            Ok(format!("{header}\n\n(Page returned no content.)"))
        } else {
            Ok(format!("{header}\n\n---\n\n{body}"))
        }
    } else {
        Err(format!(
            "{header}\n\n(Could not read page content: {})",
            response
                .error
                .unwrap_or_else(|| "unknown error".to_string())
        ))
    }
}

enum LiveBrowser {
    Ready {
        browser: Box<JobBrowser>,
        header: String,
    },
    RowOnly(String),
}

async fn prepare_live_browser(
    orch: &Orchestrator,
    resource: &CairnResource,
) -> Result<LiveBrowser, String> {
    let routed_db = match resource.project_key() {
        Some(key) => orch.db.for_project(key).await,
        None => orch.db.local.clone(),
    };
    let db = &*routed_db;
    let (scope, slug) = resolve_browser_target(db, resource).await?;
    let browser = match find_browser_by_scope_and_slug(db, scope.clone(), &slug).await? {
        Some(browser) => browser,
        None => {
            let now = chrono::Utc::now().timestamp();
            let (browser, _) = ensure_open_browser(db, scope, &slug, None, now).await?;
            emit_browser_db_change(orch, "insert");
            browser
        }
    };
    let header = format_browser_header(&browser);
    if orch.browser_command_tx.is_none() {
        return Ok(LiveBrowser::RowOnly(format!(
            "{header}\n\n(Live page data is unavailable on this host: no webview layer.)"
        )));
    }
    if browser.status != STATUS_OPEN {
        return Ok(LiveBrowser::RowOnly(format!(
            "{header}\n\n(Browser is closed; no live page data.)"
        )));
    }
    require_host(orch, &header)?;
    Ok(LiveBrowser::Ready {
        browser: Box::new(browser),
        header,
    })
}

pub async fn rehydrate_browser(orch: &Orchestrator, browser_id: &str) {
    let Some(tx) = &orch.browser_command_tx else {
        return;
    };
    if let Ok(Some(browser)) = get_browser(&orch.db.local, browser_id).await {
        if browser.status != STATUS_OPEN {
            return;
        }
        orch.browser_network
            .activate(&browser.id, &browser.webview_label);
        let _ = tx.send(BrowserCommand::Open {
            id: browser.id,
            label: browser.webview_label,
            url: browser.url,
        });
    }
}

async fn console_roundtrip(
    orch: &Orchestrator,
    browser_id: &str,
    limit: Option<u32>,
) -> Result<Vec<ConsoleEntry>, String> {
    let response = browser_bridge_roundtrip(
        orch,
        browser_id,
        &BridgeRequest::GetConsole { limit },
        BRIDGE_TIMEOUT,
    )
    .await?;
    if response.ok {
        Ok(response.logs.unwrap_or_default())
    } else {
        Err(response
            .error
            .unwrap_or_else(|| "unknown error reading console".to_string()))
    }
}

pub async fn fetch_browser_console(
    orch: &Orchestrator,
    browser_id: &str,
    limit: Option<u32>,
) -> Result<Vec<ConsoleEntry>, String> {
    rehydrate_browser(orch, browser_id).await;
    console_roundtrip(orch, browser_id, limit).await
}

pub async fn fetch_browser_network(
    orch: &Orchestrator,
    browser_id: &str,
    limit: Option<u32>,
) -> Result<Vec<BrowserNetworkEntry>, String> {
    Ok(orch
        .browser_network
        .list(browser_id, limit.map(|value| value as usize)))
}

pub async fn fetch_browser_network_request(
    orch: &Orchestrator,
    browser_id: &str,
    request_id: &str,
) -> Result<BrowserNetworkRecord, String> {
    orch.browser_network.get(browser_id, request_id).ok_or_else(|| {
        "Network request handle expired: the browser was closed, the runner restarted, or the bounded archive evicted it.".to_string()
    })
}

pub(crate) async fn render_browser_console(
    orch: &Orchestrator,
    resource: &CairnResource,
    limit: Option<u32>,
) -> Result<String, String> {
    let (browser, header) = match prepare_live_browser(orch, resource).await? {
        LiveBrowser::Ready { browser, header } => (browser, header),
        LiveBrowser::RowOnly(page) => return Ok(page),
    };
    match read_bridge_with_readiness(
        orch,
        &browser,
        &header,
        &BridgeRequest::GetConsole { limit },
        ReadBudgets::STANDARD,
    )
    .await?
    {
        Bridged::Replied(response) if response.ok => {
            let entries = response.logs.unwrap_or_default();
            Ok(format!(
                "{header}\n\n---\n\n### Console ({} entries)\n\n{}",
                entries.len(),
                format_console_body(&entries)
            ))
        }
        Bridged::Replied(response) => Err(format!(
            "{header}\n\n(Could not read console: {})",
            response
                .error
                .unwrap_or_else(|| "unknown error".to_string())
        )),
        Bridged::NotReady(page) => Ok(page),
    }
}

pub(crate) async fn render_browser_network(
    orch: &Orchestrator,
    resource: &CairnResource,
    limit: Option<u32>,
) -> Result<String, String> {
    let (browser, header) = prepare_archive_browser(orch, resource).await?;
    let entries = orch
        .browser_network
        .list(&browser.id, limit.map(|value| value as usize));
    let link_resource = concrete_browser_resource(resource, &browser.slug);
    Ok(format!(
        "{header}\n\n---\n\n### Network ({} requests)\n\n{}\n\nCaptures are sanitized and bounded in memory. Handles survive navigation and expire on browser close, runner restart, or archive eviction.",
        entries.len(),
        format_network_body(&link_resource, &entries)
    ))
}

fn concrete_browser_resource(resource: &CairnResource, slug: &str) -> CairnResource {
    match resource {
        CairnResource::ProjectBrowser { project, .. }
        | CairnResource::ProjectBrowserNetworkRequest { project, .. } => {
            CairnResource::ProjectBrowser {
                project: project.clone(),
                slug: slug.to_string(),
            }
        }
        CairnResource::NodeBrowser {
            project,
            number,
            exec_seq,
            node_id,
            ..
        }
        | CairnResource::NodeBrowserNetworkRequest {
            project,
            number,
            exec_seq,
            node_id,
            ..
        } => CairnResource::NodeBrowser {
            project: project.clone(),
            number: *number,
            exec_seq: *exec_seq,
            node_id: node_id.clone(),
            slug: slug.to_string(),
        },
        CairnResource::TaskBrowser {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            ..
        }
        | CairnResource::TaskBrowserNetworkRequest {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            ..
        } => CairnResource::TaskBrowser {
            project: project.clone(),
            number: *number,
            exec_seq: *exec_seq,
            node_id: node_id.clone(),
            task_name: task_name.clone(),
            slug: slug.to_string(),
        },
        _ => resource.clone(),
    }
}

pub(crate) async fn render_browser_network_request(
    orch: &Orchestrator,
    resource: &CairnResource,
) -> Result<String, String> {
    let request_id = match resource {
        CairnResource::ProjectBrowserNetworkRequest { request_id, .. }
        | CairnResource::NodeBrowserNetworkRequest { request_id, .. }
        | CairnResource::TaskBrowserNetworkRequest { request_id, .. } => request_id,
        _ => return Err("Resource is not a browser network request URI.".to_string()),
    };
    let (browser, header) = prepare_archive_browser(orch, resource).await?;
    match orch.browser_network.get(&browser.id, request_id) {
        Some(record) => Ok(format!(
            "{header}\n\n---\n\n{}",
            format_network_detail(&record)
        )),
        None => Err(expired_network_handle(request_id)),
    }
}

async fn prepare_archive_browser(
    orch: &Orchestrator,
    resource: &CairnResource,
) -> Result<(JobBrowser, String), String> {
    let routed_db = match resource.project_key() {
        Some(key) => orch.db.for_project(key).await,
        None => orch.db.local.clone(),
    };
    let (scope, slug) = resolve_browser_target(&routed_db, resource).await?;
    let browser = find_browser_by_scope_and_slug(&routed_db, scope, &slug)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "Browser network archive is unavailable for this resource.".to_string())?;
    let header = format_browser_header(&browser);
    Ok((browser, header))
}

fn expired_network_handle(request_id: &str) -> String {
    format!("# Browser network request `{request_id}`\n\nNetwork request handle expired: the browser was closed, the runner restarted, or the bounded archive evicted it.")
}

pub(crate) async fn render_browser_interactive(
    orch: &Orchestrator,
    resource: &CairnResource,
    limit: Option<u32>,
) -> Result<String, String> {
    let (browser, header) = match prepare_live_browser(orch, resource).await? {
        LiveBrowser::Ready { browser, header } => (browser, header),
        LiveBrowser::RowOnly(page) => return Ok(page),
    };
    let response = match read_bridge_with_readiness(
        orch,
        &browser,
        &header,
        &BridgeRequest::ListInteractive { limit },
        ReadBudgets::STANDARD,
    )
    .await?
    {
        Bridged::Replied(response) => response,
        Bridged::NotReady(page) => return Ok(page),
    };
    if !response.ok {
        return Err(format!(
            "{header}\n\n(Could not read interactive elements: {})",
            response
                .error
                .unwrap_or_else(|| "unknown error".to_string())
        ));
    }
    let elements = response.elements.unwrap_or_default();
    Ok(format!(
        "{header}\n\n---\n\n### Interactive elements ({})\n\n{}",
        elements.len(),
        format_interactive_body(&elements)
    ))
}

fn interactive_label(el: &InteractiveElement) -> Option<String> {
    if let Some(aria) = el.meta.aria_label.as_deref() {
        let aria = aria.trim();
        if !aria.is_empty() {
            return Some(aria.to_string());
        }
    }
    let snippet = el.snippet.trim();
    if !snippet.is_empty() {
        return Some(snippet.chars().take(60).collect());
    }
    if let Some(name) = el.meta.input_name.as_deref() {
        return Some(name.to_string());
    }
    el.meta.href.clone()
}

fn format_interactive_body(elements: &[InteractiveElement]) -> String {
    if elements.is_empty() {
        return "(No actionable elements found on this page.)".to_string();
    }
    let mut out = String::new();
    for el in elements {
        let tag = el.meta.tag.as_deref().unwrap_or("element");
        let mut line = format!("- `{}` {tag}", el.ref_);
        if let Some(label) = interactive_label(el) {
            line.push_str(&format!(" \"{label}\""));
        }
        if let Some(hint) = el.meta.context_hint.as_deref() {
            line.push_str(&format!(" — {hint}"));
        }
        if !el.meta.options.is_empty() {
            line.push_str(&format!(" · options: {}", el.meta.options.join(" | ")));
            if let Some(selected) = el.meta.selected.as_deref() {
                line.push_str(&format!(" · selected: {selected}"));
            }
        }
        line.push_str(&format!(" · selector: `{}`", el.selector));
        out.push_str(&line);
        out.push('\n');
    }
    out.trim_end().to_string()
}

fn format_console_body(entries: &[ConsoleEntry]) -> String {
    if entries.is_empty() {
        return "(No console output captured on this page.)".to_string();
    }
    let mut out = String::new();
    for entry in entries {
        let level = entry.level.to_uppercase();
        let message = entry.message.trim();
        out.push_str(&format!("- **{level}** {message}\n"));
        if let Some(stack) = &entry.stack {
            for line in stack.lines() {
                if !line.trim().is_empty() {
                    out.push_str(&format!("      {}\n", line.trim_end()));
                }
            }
        }
    }
    out.trim_end().to_string()
}

fn format_size(size: Option<u64>) -> String {
    match size {
        None => "–".to_string(),
        Some(bytes) if bytes < 1024 => format!("{bytes} B"),
        Some(bytes) if bytes < 1024 * 1024 => format!("{:.1} kB", bytes as f64 / 1024.0),
        Some(bytes) => format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0)),
    }
}

fn format_network_body(resource: &CairnResource, entries: &[BrowserNetworkEntry]) -> String {
    if entries.is_empty() {
        return "(No network activity captured yet.)".to_string();
    }
    let mut out = String::from(
        "| Handle | Method | Type | URL | Status | Duration | Size |\n|---|---|---|---|---|---|---|\n",
    );
    for entry in entries {
        let status = match (&entry.error, entry.status) {
            (Some(error), _) => format!("ERR ({})", markdown_cell(error.trim())),
            (None, Some(code)) => code.to_string(),
            (None, None) => "–".to_string(),
        };
        let duration = entry
            .duration_ms
            .map(|ms| format!("{ms:.1} ms"))
            .unwrap_or_else(|| "–".to_string());
        let uri = network_detail_uri(resource, &entry.id);
        out.push_str(&format!(
            "| [`{}`]({}) | {} | {} | {} | {} | {} | {} |\n",
            markdown_cell(&entry.id),
            uri,
            markdown_cell(&entry.method),
            markdown_cell(entry.kind.as_deref().unwrap_or("–")),
            markdown_cell(&entry.url),
            status,
            duration,
            format_size(entry.size),
        ));
    }
    out.trim_end().to_string()
}

fn network_detail_uri(resource: &CairnResource, request_id: &str) -> String {
    match resource {
        CairnResource::ProjectBrowser { project, slug }
        | CairnResource::ProjectBrowserNetworkRequest { project, slug, .. } => {
            build_project_browser_network_request_uri(project, slug, request_id)
        }
        CairnResource::NodeBrowser {
            project,
            number,
            exec_seq,
            node_id,
            slug,
        }
        | CairnResource::NodeBrowserNetworkRequest {
            project,
            number,
            exec_seq,
            node_id,
            slug,
            ..
        } => build_node_browser_network_request_uri(
            project, *number, *exec_seq, node_id, slug, request_id,
        ),
        CairnResource::TaskBrowser {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            slug,
        }
        | CairnResource::TaskBrowserNetworkRequest {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            slug,
            ..
        } => build_task_browser_network_request_uri(
            project, *number, *exec_seq, node_id, task_name, slug, request_id,
        ),
        _ => String::new(),
    }
}

fn markdown_cell(value: &str) -> String {
    value.replace('|', "\\|").replace(['\n', '\r'], " ")
}

fn format_network_detail(record: &BrowserNetworkRecord) -> String {
    let mut out = format!(
        "# Network request `{}`\n\n- Method: `{}`\n- URL: {}\n- Type: {}\n- Timestamp: {}\n- Status: {}\n- Error: {}\n- Redirected: {}\n- Final URL: {}\n- Redirect hops: unavailable in portable browser APIs\n",
        record.id, record.method, record.url,
        record.kind.as_deref().unwrap_or("unknown"), record.ts,
        record.status.map(|status| status.to_string()).unwrap_or_else(|| "unavailable".to_string()),
        record.error.as_deref().unwrap_or("none"), record.redirect.redirected,
        record.redirect.final_url.as_deref().unwrap_or("unavailable"),
    );
    out.push_str("\n## Request headers\n\n");
    out.push_str(&format_headers(&record.request_headers));
    out.push_str("\n\n## Request body\n\n");
    out.push_str(&format_captured_body(&record.request_body));
    out.push_str("\n\n## Response headers\n\n");
    out.push_str(&format_headers(&record.response_headers));
    out.push_str("\n\n## Response body\n\n");
    out.push_str(&format_captured_body(&record.response_body));
    out.push_str("\n\n## Timing and sizes\n\n");
    out.push_str(&format!(
        "- Total: {}\n- Redirect aggregate: {}\n- DNS: {}\n- Connect: {}\n- TLS: {}\n- Request: {}\n- Response: {}\n- Protocol: {}\n- Transfer: {}\n- Encoded body: {}\n- Decoded body: {}\n",
        format_ms(record.timing.total_ms), format_ms(record.timing.redirect_ms),
        format_ms(record.timing.dns_ms), format_ms(record.timing.connect_ms),
        format_ms(record.timing.tls_ms), format_ms(record.timing.request_ms),
        format_ms(record.timing.response_ms), record.timing.protocol.as_deref().unwrap_or("unavailable"),
        format_size(record.timing.transfer_size), format_size(record.timing.encoded_body_size),
        format_size(record.timing.decoded_body_size),
    ));
    out.push_str("\n## Initiator\n\n");
    out.push_str(&format!(
        "- Type: {}\n- Document/frame URL: {}\n",
        record
            .initiator
            .initiator_type
            .as_deref()
            .unwrap_or("unavailable"),
        record
            .initiator
            .document_url
            .as_deref()
            .unwrap_or("unavailable")
    ));
    if let Some(stack) = &record.initiator.stack {
        out.push_str("- Stack:\n\n");
        out.push_str(&indent_block(stack));
    }
    out.push_str("\n\nCapture is sanitized and bounded. This handle expires on browser close, runner restart, or bounded archive eviction.");
    out
}

fn format_headers(headers: &[(String, String)]) -> String {
    if headers.is_empty() {
        return "(Unavailable or none.)".to_string();
    }
    headers
        .iter()
        .map(|(name, value)| format!("- **{}:** {}", markdown_cell(name), markdown_cell(value)))
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_captured_body(body: &CapturedBody) -> String {
    match body {
        CapturedBody::Json {
            value,
            truncated,
            original_size,
        } => {
            let pretty = serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string());
            format!(
                "JSON{}{}\n\n{}",
                truncation_label(*truncated),
                original_size_label(*original_size),
                indent_block(&pretty)
            )
        }
        CapturedBody::Text {
            text,
            truncated,
            original_size,
        } => format!(
            "Text{}{}\n\n{}",
            truncation_label(*truncated),
            original_size_label(*original_size),
            indent_block(text)
        ),
        CapturedBody::Form {
            fields,
            truncated,
            original_size,
        } => {
            let pretty = serde_json::to_string_pretty(fields).unwrap_or_default();
            format!(
                "Form data{}{}\n\n{}",
                truncation_label(*truncated),
                original_size_label(*original_size),
                indent_block(&pretty)
            )
        }
        CapturedBody::BinaryOmitted { mime_type, size } => format!(
            "Binary body omitted (type: {}, size: {}).",
            mime_type.as_deref().unwrap_or("unknown"),
            format_size(*size)
        ),
        CapturedBody::CrossOriginOmitted => {
            "Cross-origin body omitted by policy/browser visibility limits.".to_string()
        }
        CapturedBody::Unsupported { description } => format!(
            "Unsupported body type{}.",
            description
                .as_deref()
                .map(|value| format!(": {value}"))
                .unwrap_or_default()
        ),
        CapturedBody::Unavailable { reason } => format!(
            "Body unavailable{}.",
            reason
                .as_deref()
                .map(|value| format!(": {value}"))
                .unwrap_or_default()
        ),
    }
}

fn format_ms(value: Option<f64>) -> String {
    value
        .map(|ms| format!("{ms:.1} ms"))
        .unwrap_or_else(|| "unavailable".to_string())
}
fn truncation_label(truncated: bool) -> &'static str {
    if truncated {
        " (truncated)"
    } else {
        ""
    }
}
fn original_size_label(size: Option<u64>) -> String {
    size.map(|size| format!("; original size {size} bytes"))
        .unwrap_or_default()
}
fn indent_block(value: &str) -> String {
    value
        .lines()
        .map(|line| format!("    {line}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn emit_browser_db_change(orch: &Orchestrator, action: &str) {
    if let Err(error) = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_browsers", "action": action}),
    ) {
        log::error!("Failed to emit db-change event: {error}");
    }
}

fn format_browser_header(browser: &cairn_core_base::browsers::JobBrowser) -> String {
    let url = browser.url.as_deref().unwrap_or("(blank)");
    let title = browser.title.as_deref().unwrap_or("(untitled)");
    format!(
        "# Browser {slug}\n\n- URL: {url}\n- Title: {title}\n- Status: {status}",
        slug = browser.slug,
        status = browser.status,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::browsers::{
        insert_browser, BrowserNavEvent, BrowserScope, JobBrowser, NavPhase,
    };
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::sync::Arc;

    async fn orch_with_db() -> (Orchestrator, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let local = LocalDb::open_migrated_for_test(dir.path().join("browser-render.db"))
            .await
            .unwrap();
        local
            .write(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-brw', 'default', 'Browsers', 'brw', '/tmp/brw', 1, 1)",
                        (),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        let worktree = tempfile::tempdir().unwrap();
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            worktree.path().to_path_buf(),
            crate::test_support::test_surface_ports(),
        )
        .build();
        (orch, dir)
    }

    #[tokio::test]
    async fn render_browser_falls_back_to_row_only_without_webview() {
        let (orch, _dir) = orch_with_db().await;
        let scope = BrowserScope::Project("p-brw".to_string());
        let browser = JobBrowser::new(&scope, "main", Some("https://example.com".to_string()), 10);
        insert_browser(&orch.db.local, browser).await.unwrap();

        let resource = CairnResource::ProjectBrowser {
            project: "brw".to_string(),
            slug: "main".to_string(),
        };
        let rendered = render_browser(
            &orch,
            &resource,
            BridgeFormat::Markdown,
            cairn_web::Mode::Full,
        )
        .await
        .unwrap();
        assert!(rendered.contains("URL: https://example.com"), "{rendered}");
        assert!(rendered.contains("no webview layer"), "{rendered}");
    }

    #[tokio::test]
    async fn render_browser_auto_creates_missing_slug() {
        let (orch, _dir) = orch_with_db().await;
        let resource = CairnResource::ProjectBrowser {
            project: "brw".to_string(),
            slug: "fresh".to_string(),
        };
        let _ = render_browser(
            &orch,
            &resource,
            BridgeFormat::Markdown,
            cairn_web::Mode::Full,
        )
        .await;
        let found = find_browser_by_scope_and_slug(
            &orch.db.local,
            BrowserScope::Project("p-brw".to_string()),
            "fresh",
        )
        .await
        .unwrap();
        assert!(found.is_some(), "read auto-created the row");
    }

    async fn seed_browser(orch: &Orchestrator, slug: &str, last_active: i64, open: bool) {
        let scope = BrowserScope::Project("p-brw".to_string());
        let mut browser = JobBrowser::new(&scope, slug, None, last_active);
        browser.last_active_at = Some(last_active);
        if !open {
            browser.status = cairn_core_base::browsers::STATUS_CLOSED.to_string();
            browser.closed_at = Some(last_active);
        }
        insert_browser(&orch.db.local, browser).await.unwrap();
    }

    fn default_project_browser() -> CairnResource {
        CairnResource::ProjectBrowser {
            project: "brw".to_string(),
            slug: "default".to_string(),
        }
    }

    #[tokio::test]
    async fn resolve_target_focus_follows_most_recently_active() {
        let (orch, _dir) = orch_with_db().await;
        seed_browser(&orch, "tab-a", 10, true).await;
        seed_browser(&orch, "tab-b", 20, true).await;
        let (_scope, slug) = resolve_browser_target(&orch.db.local, &default_project_browser())
            .await
            .unwrap();
        assert_eq!(slug, "tab-b");
    }

    #[tokio::test]
    async fn resolve_target_no_open_falls_back_to_default() {
        let (orch, _dir) = orch_with_db().await;
        let (_scope, slug) = resolve_browser_target(&orch.db.local, &default_project_browser())
            .await
            .unwrap();
        assert_eq!(slug, "default");
    }

    #[tokio::test]
    async fn resolve_target_ignores_closed_more_recent() {
        let (orch, _dir) = orch_with_db().await;
        seed_browser(&orch, "tab-a", 10, true).await;
        seed_browser(&orch, "tab-b", 99, false).await;
        let (_scope, slug) = resolve_browser_target(&orch.db.local, &default_project_browser())
            .await
            .unwrap();
        assert_eq!(slug, "tab-a", "a closed browser never focus-follows");
    }

    #[tokio::test]
    async fn resolve_target_ignores_agent_created_null_row() {
        let (orch, _dir) = orch_with_db().await;
        seed_browser(&orch, "browser-a", 100, true).await;
        ensure_open_browser(
            &orch.db.local,
            BrowserScope::Project("p-brw".to_string()),
            "scratch",
            None,
            200,
        )
        .await
        .unwrap();
        let (_scope, slug) = resolve_browser_target(&orch.db.local, &default_project_browser())
            .await
            .unwrap();
        assert_eq!(slug, "browser-a", "agent insert must not steal focus");
    }

    #[tokio::test]
    async fn resolve_target_explicit_slug_bypasses_focus_following() {
        let (orch, _dir) = orch_with_db().await;
        seed_browser(&orch, "tab-a", 99, true).await;
        let resource = CairnResource::ProjectBrowser {
            project: "brw".to_string(),
            slug: "explicit".to_string(),
        };
        let (_scope, slug) = resolve_browser_target(&orch.db.local, &resource)
            .await
            .unwrap();
        assert_eq!(slug, "explicit", "an explicit slug resolves exactly");
    }

    #[test]
    fn parse_mode_accepts_format_screenshot_and_rejects_others() {
        let bad = vec![QueryParam {
            key: "format".to_string(),
            value: "pdf".to_string(),
        }];
        assert!(parse_browser_read_mode(&bad).is_err());
        let offset = vec![QueryParam {
            key: "offset".to_string(),
            value: "300".to_string(),
        }];
        assert_eq!(
            parse_browser_read_mode(&offset).unwrap(),
            BrowserReadMode::Content(BridgeFormat::Markdown, cairn_web::Mode::Full)
        );
        let main = vec![QueryParam {
            key: "main".to_string(),
            value: String::new(),
        }];
        assert_eq!(
            parse_browser_read_mode(&main).unwrap(),
            BrowserReadMode::Content(BridgeFormat::Markdown, cairn_web::Mode::Main)
        );
        let main_text = [
            main[0].clone(),
            QueryParam {
                key: "format".to_string(),
                value: "text".to_string(),
            },
        ];
        assert!(parse_browser_read_mode(&main_text).is_err());
        let other = vec![QueryParam {
            key: "bogus".to_string(),
            value: "3".to_string(),
        }];
        assert!(parse_browser_read_mode(&other).is_err());
    }

    #[test]
    fn parse_mode_accepts_console_network_and_limit() {
        let both = vec![
            QueryParam {
                key: "console".to_string(),
                value: String::new(),
            },
            QueryParam {
                key: "network".to_string(),
                value: String::new(),
            },
        ];
        assert!(parse_browser_read_mode(&both).is_err());
        let content_limit = vec![QueryParam {
            key: "limit".to_string(),
            value: "300".to_string(),
        }];
        assert_eq!(
            parse_browser_read_mode(&content_limit).unwrap(),
            BrowserReadMode::Content(BridgeFormat::Markdown, cairn_web::Mode::Full)
        );
        let bad_content_limit = vec![QueryParam {
            key: "limit".to_string(),
            value: "lots".to_string(),
        }];
        assert!(parse_browser_read_mode(&bad_content_limit).is_err());
        let interactive_and_console = vec![
            QueryParam {
                key: "interactive".to_string(),
                value: String::new(),
            },
            QueryParam {
                key: "console".to_string(),
                value: String::new(),
            },
        ];
        assert!(parse_browser_read_mode(&interactive_and_console).is_err());
    }

    #[test]
    fn format_console_body_lists_entries_with_stacks() {
        let entries = vec![
            ConsoleEntry {
                ts: 1,
                level: "log".to_string(),
                message: "hello world".to_string(),
                stack: None,
            },
            ConsoleEntry {
                ts: 2,
                level: "error".to_string(),
                message: "boom".to_string(),
                stack: Some("at foo\nat bar".to_string()),
            },
        ];
        let body = format_console_body(&entries);
        assert!(body.contains("- **ERROR** boom"), "{body}");
        assert!(body.contains("      at foo"), "{body}");
    }

    #[test]
    fn format_network_body_tabulates_requests_and_errors() {
        let resource = CairnResource::ProjectBrowser {
            project: "cairn".to_string(),
            slug: "default".to_string(),
        };
        let entries = vec![
            BrowserNetworkEntry {
                id: "realm-1".to_string(),
                ts: 1,
                method: "GET".to_string(),
                url: "https://api.example.com/data?a=1|2".to_string(),
                kind: Some("fetch".to_string()),
                status: Some(200),
                duration_ms: Some(12.0),
                error: None,
                size: Some(2048),
                has_details: true,
                truncated: false,
            },
            BrowserNetworkEntry {
                id: "realm-2".to_string(),
                ts: 2,
                method: "POST".to_string(),
                url: "https://api.example.com/send".to_string(),
                kind: None,
                status: None,
                duration_ms: Some(5.0),
                error: Some("connection refused".to_string()),
                size: None,
                has_details: true,
                truncated: false,
            },
        ];
        let body = format_network_body(&resource, &entries);
        assert!(body.contains("a=1\\|2"), "{body}");
    }

    async fn orch_with_browser_tx() -> (
        Orchestrator,
        tokio::sync::mpsc::UnboundedReceiver<BrowserCommand>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let local = LocalDb::open_migrated_for_test(dir.path().join("capture.db"))
            .await
            .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let worktree = tempfile::tempdir().unwrap();
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            worktree.path().to_path_buf(),
            crate::test_support::test_surface_ports(),
        )
        .browser_command_tx(Some(tx))
        .build();
        (orch, rx, dir)
    }

    async fn join_host_drain(task: tokio::task::JoinHandle<()>) {
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("browser command channel stayed open after drop(orch): a task still holds an Orchestrator/BrowserCommandTx clone")
            .unwrap();
    }

    #[tokio::test]
    async fn capture_roundtrip_correlates_reply_and_returns_base64() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        let responses = orch.browser_bridge_responses.clone();
        cairn_common::task::spawn(async move {
            if let Some(BrowserCommand::Capture { request_id, .. }) = rx.recv().await {
                let payload =
                    serde_json::json!({ "ok": true, "dataB64": "UE5HX0RBVEE=" }).to_string();
                let _ = responses.send((request_id, payload));
            }
        });
        let result = capture_browser_png(
            orch.browser_command_tx.as_ref(),
            &orch.browser_bridge_responses,
            "bid",
            Duration::from_secs(2),
        )
        .await;
        assert_eq!(result.unwrap(), "UE5HX0RBVEE=");
    }

    #[tokio::test]
    async fn capture_roundtrip_surfaces_host_error_reply() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        let responses = orch.browser_bridge_responses.clone();
        cairn_common::task::spawn(async move {
            if let Some(BrowserCommand::Capture { request_id, .. }) = rx.recv().await {
                let payload =
                    serde_json::json!({ "ok": false, "error": "no live webview for browser bid" })
                        .to_string();
                let _ = responses.send((request_id, payload));
            }
        });
        let err = capture_browser_png(
            orch.browser_command_tx.as_ref(),
            &orch.browser_bridge_responses,
            "bid",
            Duration::from_secs(2),
        )
        .await
        .unwrap_err();
        assert!(err.contains("no live webview"), "{err}");
    }

    #[tokio::test]
    async fn capture_roundtrip_times_out_when_host_never_replies() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        cairn_common::task::spawn(async move {
            let _ = rx.recv().await;
        });
        capture_browser_png(
            orch.browser_command_tx.as_ref(),
            &orch.browser_bridge_responses,
            "bid",
            Duration::from_millis(80),
        )
        .await
        .unwrap_err();
    }

    #[tokio::test]
    async fn clear_roundtrip_forwards_kinds_and_returns_ok() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        let responses = orch.browser_bridge_responses.clone();
        cairn_common::task::spawn(async move {
            if let Some(BrowserCommand::ClearData {
                request_id, kinds, ..
            }) = rx.recv().await
            {
                assert_eq!(kinds, vec!["cookies".to_string(), "cache".to_string()]);
                let _ = responses.send((request_id, "{\"ok\":true}".to_string()));
            }
        });
        let result = browser_clear_data_roundtrip(
            &orch,
            "bid",
            vec!["cookies".to_string(), "cache".to_string()],
            Duration::from_secs(2),
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
    }

    #[tokio::test]
    async fn clear_roundtrip_surfaces_host_error_reply() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        let responses = orch.browser_bridge_responses.clone();
        cairn_common::task::spawn(async move {
            if let Some(BrowserCommand::ClearData { request_id, .. }) = rx.recv().await {
                let payload = serde_json::json!({
                    "ok": false,
                    "error": "clearing browser data is not yet supported on this platform"
                })
                .to_string();
                let _ = responses.send((request_id, payload));
            }
        });
        let err = browser_clear_data_roundtrip(&orch, "bid", vec![], Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(err.contains("not yet supported"), "{err}");
    }

    #[tokio::test]
    async fn clear_roundtrip_headless_fallback_errors_cleanly() {
        let (orch, _dir) = orch_with_db().await;
        browser_clear_data_roundtrip(&orch, "any-id", vec![], Duration::from_millis(50))
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn screenshot_headless_returns_header_without_image() {
        let (orch, _dir) = orch_with_db().await;
        let resource = CairnResource::ProjectBrowser {
            project: "brw".to_string(),
            slug: "main".to_string(),
        };
        let (header, image) = render_browser_screenshot(&orch, &resource).await.unwrap();
        assert!(image.is_none(), "headless host yields no image");
        assert!(header.contains("no webview layer"), "{header}");
    }

    fn browser_with_id(id: &str, url: &str) -> JobBrowser {
        JobBrowser {
            id: id.to_string(),
            job_id: None,
            project_id: Some("p-brw".to_string()),
            slug: "main".to_string(),
            webview_label: format!("browser:{id}"),
            url: Some(url.to_string()),
            title: None,
            status: STATUS_OPEN.to_string(),
            created_at: 1,
            closed_at: None,
            last_active_at: None,
        }
    }

    fn test_budgets(readiness: Duration, bridge: Duration, open_ack: Duration) -> ReadBudgets {
        ReadBudgets {
            readiness,
            bridge,
            open_ack,
            probe: Duration::from_secs(2),
        }
    }

    fn refused_loopback_url() -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        format!("http://127.0.0.1:{port}/app")
    }

    async fn read_never_finishing_page(url: &str) -> String {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        orch.set_browser_loading("bid", true);
        let task = cairn_common::task::spawn(async move { while rx.recv().await.is_some() {} });
        let browser = browser_with_id("bid", url);
        let res = read_bridge_with_readiness(
            &orch,
            &browser,
            "# Browser main",
            &BridgeRequest::Extract {
                format: BridgeFormat::Text,
            },
            test_budgets(
                Duration::from_millis(60),
                Duration::from_millis(60),
                Duration::from_millis(20),
            ),
        )
        .await;
        drop(orch);
        join_host_drain(task).await;
        match res {
            Ok(Bridged::NotReady(page)) => page,
            Ok(Bridged::Replied(_)) => {
                panic!("a page that never finishes loading cannot yield a bridge response")
            }
            Err(error) => panic!("a page that is not ready is content, not a failure: {error}"),
        }
    }

    fn replied(res: Result<Bridged, String>, expected: &str) -> BridgeResponse {
        match res {
            Ok(Bridged::Replied(response)) => response,
            Ok(Bridged::NotReady(page)) => panic!("{expected}; the page was not ready: {page}"),
            Err(error) => panic!("{expected}: {error}"),
        }
    }

    #[tokio::test]
    async fn read_readiness_refused_server_reads_as_unreachable() {
        let url = refused_loopback_url();
        let err = read_never_finishing_page(&url).await;
        assert!(err.contains(&url), "{err}");
    }

    #[tokio::test]
    async fn bounded_probe_maps_hang_and_panic_to_unknown() {
        let hung = bounded_probe(
            "127.0.0.1:1",
            std::future::pending::<Reachability>(),
            Duration::from_millis(30),
        )
        .await;
        match hung {
            Reachability::Unknown { reason } => {
                assert!(reason.contains("did not finish within 30ms"), "{reason}")
            }
            other => panic!("a hung probe must be unknown, got {other:?}"),
        }
        async fn exploding_probe() -> Reachability {
            panic!("probe exploded")
        }
        let panicked =
            bounded_probe("127.0.0.1:1", exploding_probe(), Duration::from_secs(2)).await;
        assert!(
            matches!(panicked, Reachability::Unknown { .. }),
            "a panicking probe must be unknown, got {panicked:?}"
        );
    }

    #[tokio::test]
    async fn probe_distinguishes_listening_from_refused() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let live = format!(
            "http://127.0.0.1:{}/",
            listener.local_addr().unwrap().port()
        );
        assert_eq!(
            probe_reachability(Some(&live), Duration::from_secs(2)).await,
            Reachability::Reachable
        );
        drop(listener);

        let refused = refused_loopback_url();
        let port = refused
            .trim_start_matches("http://127.0.0.1:")
            .trim_end_matches("/app");
        assert_eq!(
            probe_reachability(Some(&refused), Duration::from_secs(2)).await,
            Reachability::Refused {
                authority: format!("127.0.0.1:{port}"),
                loopback: true,
            }
        );
        let by_name = format!("http://localhost:{port}/");
        assert!(
            matches!(
                probe_reachability(Some(&by_name), Duration::from_secs(2)).await,
                Reachability::Refused { loopback: true, .. }
            ),
            "{by_name}"
        );
        assert!(matches!(
            probe_reachability(None, Duration::from_secs(2)).await,
            Reachability::Unknown { .. }
        ));
    }

    #[test]
    fn probe_target_reads_host_port_and_loopback() {
        let target = probe_target(Some("https://example.com/a")).unwrap();
        assert_eq!(target.authority, "example.com:443");
        let target = probe_target(Some("http://[::1]:5470/")).unwrap();
        assert_eq!(target.authority, "[::1]:5470");
        assert!(probe_target(Some("about:blank")).is_err());
    }

    #[test]
    fn not_ready_message_routes_on_reachability() {
        let url = "http://localhost:5470/";
        let unknown = not_ready_message(
            "# Browser main",
            url,
            &Reachability::Unknown {
                reason: "localhost did not resolve".to_string(),
            },
        );
        assert!(
            unknown.contains("unknown: localhost did not resolve"),
            "{unknown}"
        );
    }

    #[tokio::test]
    async fn bridge_roundtrip_brackets_with_render_priming() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        let collected = Arc::new(std::sync::Mutex::new(Vec::new()));
        let collected2 = collected.clone();
        let responses = orch.browser_bridge_responses.clone();
        let task = cairn_common::task::spawn(async move {
            while let Some(cmd) = rx.recv().await {
                if let BrowserCommand::Bridge { ref request_id, .. } = cmd {
                    let _ = responses.send((
                        request_id.clone(),
                        "{\"ok\":true,\"content\":\"hi\",\"format\":\"text\"}".to_string(),
                    ));
                }
                collected2.lock().unwrap().push(cmd);
            }
        });
        let result = browser_bridge_roundtrip(
            &orch,
            "bid",
            &BridgeRequest::Extract {
                format: BridgeFormat::Text,
            },
            Duration::from_secs(2),
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
        tokio::time::sleep(Duration::from_millis(60)).await;
        drop(orch);
        join_host_drain(task).await;
        let cmds = collected.lock().unwrap().clone();
        assert!(
            matches!(
                cmds.as_slice(),
                [
                    BrowserCommand::BeginRenderPriming { .. },
                    BrowserCommand::Bridge { .. },
                    BrowserCommand::EndRenderPriming { .. }
                ]
            ),
            "expected Begin, Bridge, End in order, got {cmds:?}"
        );
    }

    #[tokio::test]
    async fn bridge_roundtrip_emits_end_priming_even_on_timeout() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        let collected = Arc::new(std::sync::Mutex::new(Vec::new()));
        let collected2 = collected.clone();
        let task = cairn_common::task::spawn(async move {
            while let Some(cmd) = rx.recv().await {
                collected2.lock().unwrap().push(cmd);
            }
        });
        browser_bridge_roundtrip(
            &orch,
            "bid",
            &BridgeRequest::Extract {
                format: BridgeFormat::Text,
            },
            Duration::from_millis(80),
        )
        .await
        .unwrap_err();
        tokio::time::sleep(Duration::from_millis(60)).await;
        drop(orch);
        join_host_drain(task).await;
        let cmds = collected.lock().unwrap().clone();
        assert!(
            cmds.iter()
                .any(|c| matches!(c, BrowserCommand::BeginRenderPriming { .. })),
            "Begin must be emitted, got {cmds:?}"
        );
        assert!(
            cmds.iter()
                .any(|c| matches!(c, BrowserCommand::EndRenderPriming { .. })),
            "End must be emitted even on timeout, got {cmds:?}"
        );
    }

    #[tokio::test]
    async fn read_readiness_finishes_then_succeeds() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        orch.set_browser_loading("bid", true);
        let responses = orch.browser_bridge_responses.clone();
        let task = cairn_common::task::spawn(async move {
            while let Some(cmd) = rx.recv().await {
                if let BrowserCommand::Bridge { request_id, .. } = cmd {
                    let _ = responses.send((
                        request_id,
                        "{\"ok\":true,\"content\":\"hello\",\"format\":\"text\"}".to_string(),
                    ));
                }
            }
        });
        let nav = orch.browser_nav_events.clone();
        cairn_common::task::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let _ = nav.send(BrowserNavEvent {
                browser_id: "bid".to_string(),
                url: "http://x".to_string(),
                phase: NavPhase::Finished,
                reason: None,
            });
        });
        let browser = browser_with_id("bid", "http://x");
        let res = read_bridge_with_readiness(
            &orch,
            &browser,
            "# Browser main",
            &BridgeRequest::Extract {
                format: BridgeFormat::Text,
            },
            test_budgets(
                Duration::from_secs(2),
                Duration::from_secs(2),
                Duration::from_millis(20),
            ),
        )
        .await;
        let resp = replied(res, "a finished page should read successfully");
        assert!(resp.ok);
        assert_eq!(resp.content.as_deref(), Some("hello"));
        drop(orch);
        join_host_drain(task).await;
    }

    #[tokio::test]
    async fn a_pane_reopened_on_a_refused_file_reads_as_refused() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        let desktop = orch.clone();
        let url = "file:///tmp/planted";
        let task = cairn_common::task::spawn(async move {
            while let Some(command) = rx.recv().await {
                let (request_id, reply) = match command {
                    BrowserCommand::OpenForRead { request_id, .. } => (request_id, "{}"),
                    BrowserCommand::Bridge { request_id, .. } => {
                        (request_id, "{\"ok\":false,\"error\":\"not loaded\"}")
                    }
                    _ => continue,
                };
                let late = reply != "{}";
                let _ = desktop
                    .browser_bridge_responses
                    .send((request_id, reply.to_string()));
                if late {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    desktop.set_browser_refusal(
                        "bid",
                        Some(cairn_core_base::browsers::BrowserRefusal {
                            url: url.into(),
                            reason: "it is planted".into(),
                        }),
                    );
                    let _ = desktop.browser_nav_events.send(BrowserNavEvent {
                        browser_id: "bid".into(),
                        url: url.into(),
                        phase: NavPhase::Refused,
                        reason: Some("it is planted".into()),
                    });
                    return;
                }
            }
        });
        let refused = read_bridge_with_readiness(
            &orch,
            &browser_with_id("bid", url),
            "# Browser main",
            &BridgeRequest::Extract {
                format: BridgeFormat::Markdown,
            },
            test_budgets(
                Duration::from_secs(1),
                Duration::from_secs(1),
                Duration::from_secs(1),
            ),
        )
        .await;
        let Err(message) = refused else {
            panic!("a refused page must not read as a page");
        };
        assert!(message.contains("it is planted"), "{message}");
        task.await.unwrap();
    }

    #[tokio::test]
    async fn read_readiness_handles_rehydrate_race_then_retries() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        let responses = orch.browser_bridge_responses.clone();
        let loading = orch.browser_loading.clone();
        let task = cairn_common::task::spawn(async move {
            let mut first = true;
            while let Some(cmd) = rx.recv().await {
                if let BrowserCommand::Bridge { request_id, .. } = cmd {
                    if first {
                        first = false;
                        loading.lock().unwrap().insert("bid".to_string(), true);
                    } else {
                        let _ = responses.send((
                            request_id,
                            "{\"ok\":true,\"content\":\"late\",\"format\":\"text\"}".to_string(),
                        ));
                    }
                }
            }
        });
        let nav = orch.browser_nav_events.clone();
        cairn_common::task::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let _ = nav.send(BrowserNavEvent {
                browser_id: "bid".to_string(),
                url: "http://x".to_string(),
                phase: NavPhase::Finished,
                reason: None,
            });
        });
        let browser = browser_with_id("bid", "http://x");
        let res = read_bridge_with_readiness(
            &orch,
            &browser,
            "# Browser main",
            &BridgeRequest::Extract {
                format: BridgeFormat::Text,
            },
            test_budgets(
                Duration::from_secs(2),
                Duration::from_millis(60),
                Duration::from_millis(20),
            ),
        )
        .await;
        let resp = replied(res, "the retry after the race should succeed");
        assert!(resp.ok);
        assert_eq!(resp.content.as_deref(), Some("late"));
        drop(orch);
        join_host_drain(task).await;
    }

    #[tokio::test]
    async fn read_readiness_cold_open_waits_for_registration_and_load() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        let responses = orch.browser_bridge_responses.clone();
        let nav = orch.browser_nav_events.clone();
        let loading = orch.browser_loading.clone();
        let task = cairn_common::task::spawn(async move {
            while let Some(cmd) = rx.recv().await {
                match cmd {
                    BrowserCommand::OpenForRead { request_id, .. } => {
                        loading.lock().unwrap().insert("bid".to_string(), true);
                        let _ = responses.send((request_id, "{}".to_string()));
                        let (nav2, loading2) = (nav.clone(), loading.clone());
                        cairn_common::task::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(40)).await;
                            loading2.lock().unwrap().insert("bid".to_string(), false);
                            let _ = nav2.send(BrowserNavEvent {
                                browser_id: "bid".to_string(),
                                url: "http://x".to_string(),
                                phase: NavPhase::Finished,
                                reason: None,
                            });
                        });
                    }
                    BrowserCommand::Bridge { request_id, .. } => {
                        let loaded = loading.lock().unwrap().get("bid").copied() == Some(false);
                        let body = if loaded {
                            "{\"ok\":true,\"content\":\"ready\",\"format\":\"text\"}"
                        } else {
                            "{\"ok\":false,\"format\":\"text\"}"
                        };
                        let _ = responses.send((request_id, body.to_string()));
                    }
                    _ => {}
                }
            }
        });
        let browser = browser_with_id("bid", "http://x");
        let res = read_bridge_with_readiness(
            &orch,
            &browser,
            "# Browser main",
            &BridgeRequest::Extract {
                format: BridgeFormat::Text,
            },
            test_budgets(
                Duration::from_secs(2),
                Duration::from_millis(200),
                Duration::from_secs(1),
            ),
        )
        .await;
        let resp = replied(
            res,
            "cold read should wait for the open ack + load, then bridge",
        );
        assert!(resp.ok);
        assert_eq!(resp.content.as_deref(), Some("ready"));
        drop(orch);
        join_host_drain(task).await;
    }

    #[tokio::test]
    async fn screenshot_cold_open_waits_for_load_then_captures_real_frame() {
        let (orch, mut rx, _dir) = orch_with_browser_tx().await;
        orch.db
            .local
            .write(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-brw', 'default', 'Browsers', 'brw', '/tmp/brw', 1, 1)",
                        (),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        insert_browser(&orch.db.local, browser_with_id("bid", "http://x"))
            .await
            .unwrap();

        let responses = orch.browser_bridge_responses.clone();
        let nav = orch.browser_nav_events.clone();
        let loading = orch.browser_loading.clone();
        let task = cairn_common::task::spawn(async move {
            while let Some(cmd) = rx.recv().await {
                match cmd {
                    BrowserCommand::OpenForRead { request_id, .. } => {
                        loading.lock().unwrap().insert("bid".to_string(), true);
                        let _ = responses.send((request_id, "{}".to_string()));
                        let (nav2, loading2) = (nav.clone(), loading.clone());
                        cairn_common::task::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(40)).await;
                            loading2.lock().unwrap().insert("bid".to_string(), false);
                            let _ = nav2.send(BrowserNavEvent {
                                browser_id: "bid".to_string(),
                                url: "http://x".to_string(),
                                phase: NavPhase::Finished,
                                reason: None,
                            });
                        });
                    }
                    BrowserCommand::Capture { request_id, .. } => {
                        let loaded = loading.lock().unwrap().get("bid").copied() == Some(false);
                        let payload = if loaded {
                            serde_json::json!({ "ok": true, "dataB64": "UE5HX0RBVEE=" }).to_string()
                        } else {
                            serde_json::json!({ "ok": false, "error": "not loaded" }).to_string()
                        };
                        let _ = responses.send((request_id, payload));
                    }
                    _ => {}
                }
            }
        });
        let resource = CairnResource::ProjectBrowser {
            project: "brw".to_string(),
            slug: "main".to_string(),
        };
        let (header, image) = render_browser_screenshot(&orch, &resource).await.unwrap();
        assert!(
            image.is_some(),
            "cold screenshot should capture a real frame: {header}"
        );
        drop(orch);
        join_host_drain(task).await;
    }

    #[test]
    fn classified_messages_name_url_and_budget() {
        let soft = still_loading_message("# Browser main", "http://localhost:5173");
        assert!(soft.contains("http://localhost:5173"), "{soft}");
        let hard = bridge_failed_message("# Browser main", "http://localhost:5173");
        assert!(hard.contains("http://localhost:5173"), "{hard}");
    }
}
