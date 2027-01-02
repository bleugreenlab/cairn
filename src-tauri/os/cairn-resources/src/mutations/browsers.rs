use std::time::Duration;

use cairn_uri::CairnResource;

use crate::browsers::{
    browser_bridge_roundtrip, browser_clear_data_roundtrip, resolve_browser_target, BRIDGE_TIMEOUT,
};
use cairn_common::desktop_protocol::BROWSER_HOST_LOST;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::browsers::{
    ensure_open_browser, find_browser_by_scope_and_slug, mark_browser_closed, BridgeRequest,
    BrowserCommand, BrowserNavEvent, BrowserRefusal, JobBrowser, NavPhase,
};
use tokio::sync::broadcast::{error::RecvError, Receiver};
use tokio::time::Instant;

const DEFAULT_WAIT_FOR_MS: u64 = 5000;

const DEFAULT_WAIT_NAV_MS: u64 = 10_000;

// WHY: long enough for a real navigation to start, short enough not to stall a no-op click.
const NAV_CONFIRM_WINDOW: Duration = Duration::from_millis(1200);

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct BrowserInteractionArgs {
    pub selector: Option<String>,
    pub text: Option<String>,
    pub handle: Option<String>,
    pub to_selector: Option<String>,
    pub to_text: Option<String>,
    pub to_handle: Option<String>,
    pub mode: Option<String>,
    pub steps: Option<u32>,
    pub delay_ms: Option<u64>,
    pub value: Option<String>,
    pub to: Option<String>,
    pub by: Option<i64>,
    pub timeout_ms: Option<u64>,
    pub submit: Option<bool>,
    pub kinds: Option<Vec<String>>,
}

// WHY: mirrors the content script default, so the host await budget covers the page pacing.
const DEFAULT_DRAG_STEPS: u32 = 10;

const DEFAULT_DRAG_DELAY_MS: u64 = 16;

fn locator_label(
    handle: &Option<String>,
    selector: &Option<String>,
    text: &Option<String>,
) -> String {
    handle
        .clone()
        .or_else(|| selector.clone())
        .or_else(|| text.as_ref().map(|text| format!("\"{text}\"")))
        .unwrap_or_else(|| "element".to_string())
}

fn emit_db_change(orch: &Orchestrator, action: &str) {
    if let Err(error) = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_browsers", "action": action}),
    ) {
        log::error!("Failed to emit db-change event: {error}");
    }
}

fn send_command(orch: &Orchestrator, command: BrowserCommand) {
    if let Some(tx) = &orch.browser_command_tx {
        if let Err(error) = tx.send(command) {
            log::error!("Failed to send browser command: {error}");
        }
    }
}

const LOCAL_FILE_ANSWER: Duration = Duration::from_secs(5);

fn local_file(url: &str) -> Option<url::Url> {
    let mut parsed = url::Url::parse(url).ok()?;
    parsed.set_fragment(None);
    (parsed.scheme() == "file").then_some(parsed)
}

#[derive(Debug, PartialEq, Eq)]
enum NavOutcome {
    Navigated(String),
    Refused(String),
    Unconfirmed(String),
    Nothing,
}

fn require_host(orch: &Orchestrator, slug: &str) -> Result<(), String> {
    orch.require_browser_host()
        .map_err(|missing| format!("Browser '{slug}': {missing}."))
}

fn refusal_text(event: BrowserNavEvent) -> String {
    if event.url.is_empty() {
        return event.reason.unwrap_or_default();
    }
    BrowserRefusal {
        url: event.url,
        reason: event
            .reason
            .unwrap_or_else(|| "it gave no reason.".to_string()),
    }
    .to_string()
}

// WHY: the pane is shared and WebKit does not say what started a load, so a refusal seen during an
// action's wait may belong to an earlier action or to the operator.
fn pane_refusal(slug: &str, detail: &str, refusal: &str) -> String {
    format!("Browser '{slug}': {detail}. While this action waited, the pane refused a load that this action or something else in the pane started. {refusal}")
}

fn last_refusal(orch: &Orchestrator, browser_id: &str) -> Option<String> {
    orch.browser_refusal(browser_id)
        .map(|refusal| refusal.to_string())
}

async fn next_event(
    events: &mut Receiver<BrowserNavEvent>,
    browser_id: &str,
    deadline: Instant,
) -> Option<BrowserNavEvent> {
    loop {
        match tokio::time::timeout_at(deadline, events.recv()).await {
            Ok(Ok(event)) if event.browser_id == browser_id => return Some(event),
            Ok(Ok(_)) | Ok(Err(RecvError::Lagged(_))) => continue,
            Ok(Err(RecvError::Closed)) | Err(_) => return None,
        }
    }
}

async fn await_local_file(
    events: &mut Receiver<BrowserNavEvent>,
    browser_id: &str,
    asked: &url::Url,
    budget: Duration,
) -> NavOutcome {
    let deadline = Instant::now() + budget;
    while let Some(event) = next_event(events, browser_id, deadline).await {
        if !event.url.is_empty() && local_file(&event.url).as_ref() != Some(asked) {
            continue;
        }
        match event.phase {
            NavPhase::Started | NavPhase::ActionRefused => {}
            NavPhase::Finished => return NavOutcome::Navigated(event.url),
            NavPhase::Refused => return NavOutcome::Refused(refusal_text(event)),
        }
    }
    NavOutcome::Unconfirmed(asked.to_string())
}

// WHY: the desktop checks a local file again after it reports the start, so for one of those only a
// finish or a refusal says what happened.
async fn await_navigation(
    events: &mut Receiver<BrowserNavEvent>,
    browser_id: &str,
    budget: Duration,
    require_finished: bool,
) -> NavOutcome {
    let mut deadline = Instant::now() + budget;
    let mut opening = None;
    while let Some(event) = next_event(events, browser_id, deadline).await {
        match event.phase {
            NavPhase::Refused => return NavOutcome::Refused(refusal_text(event)),
            NavPhase::ActionRefused if opening.is_none() && !require_finished => {
                return NavOutcome::Refused(refusal_text(event))
            }
            NavPhase::ActionRefused => {}
            NavPhase::Finished => return NavOutcome::Navigated(event.url),
            NavPhase::Started if opening.is_some() || require_finished => {}
            NavPhase::Started if local_file(&event.url).is_some() => {
                deadline = deadline.max(Instant::now() + LOCAL_FILE_ANSWER);
                opening = Some(event.url);
            }
            NavPhase::Started => return NavOutcome::Navigated(event.url),
        }
    }
    opening.map_or(NavOutcome::Nothing, NavOutcome::Unconfirmed)
}

// WHY: a refusal this action cannot own is kept and reported, but it must not end the wait, or the
// action's own navigation would go unseen. Only the page the action saw start can end it that way.
async fn await_action_navigation(
    events: &mut Receiver<BrowserNavEvent>,
    browser_id: &str,
) -> (NavOutcome, Option<String>) {
    let mut deadline = Instant::now() + NAV_CONFIRM_WINDOW;
    let mut opening: Option<String> = None;
    let mut seen = None;
    while let Some(event) = next_event(events, browser_id, deadline).await {
        match event.phase {
            NavPhase::Refused if event.url.is_empty() || opening.as_ref() == Some(&event.url) => {
                return (NavOutcome::Refused(refusal_text(event)), None)
            }
            NavPhase::Refused | NavPhase::ActionRefused => seen = Some(refusal_text(event)),
            NavPhase::Finished => return (NavOutcome::Navigated(event.url), seen),
            NavPhase::Started if opening.is_some() => {}
            NavPhase::Started if local_file(&event.url).is_some() => {
                deadline = deadline.max(Instant::now() + LOCAL_FILE_ANSWER);
                opening = Some(event.url);
            }
            NavPhase::Started => return (NavOutcome::Navigated(event.url), seen),
        }
    }
    (
        opening.map_or(NavOutcome::Nothing, NavOutcome::Unconfirmed),
        seen,
    )
}

pub(super) async fn apply_browser_ensure(
    orch: &Orchestrator,
    resource: &CairnResource,
    url: Option<String>,
) -> Result<String, String> {
    let (scope, slug) = resolve_browser_target(&orch.db.local, resource).await?;
    require_host(orch, &slug)?;
    let now = chrono::Utc::now().timestamp();
    let (browser, inserted) =
        ensure_open_browser(&orch.db.local, scope, &slug, url.clone(), now).await?;
    orch.browser_network
        .activate(&browser.id, &browser.webview_label);
    let _turn = match url.as_deref().and_then(local_file) {
        Some(_) => Some(orch.browser_turn(&browser.id).await),
        None => None,
    };
    // WHY: subscribe before the commands go out so a fast answer cannot race the waiter.
    let mut events = orch.browser_nav_events.subscribe();
    if url.is_some() {
        orch.set_browser_refusal(&browser.id, None);
    }
    send_command(
        orch,
        BrowserCommand::Open {
            id: browser.id.clone(),
            label: browser.webview_label.clone(),
            url: browser.url.clone(),
        },
    );
    if let Some(url) = url.clone() {
        send_command(
            orch,
            BrowserCommand::Navigate {
                id: browser.id.clone(),
                url,
            },
        );
    }
    emit_db_change(orch, if inserted { "insert" } else { "update" });
    if let Some(asked) = url.as_deref().and_then(local_file) {
        let answer = if orch.browser_command_tx.is_some() {
            await_local_file(&mut events, &browser.id, &asked, LOCAL_FILE_ANSWER).await
        } else {
            NavOutcome::Nothing
        };
        match answer {
            NavOutcome::Navigated(_) => {}
            NavOutcome::Refused(refusal) => return Err(format!("Browser '{slug}': {refusal}")),
            NavOutcome::Unconfirmed(_) | NavOutcome::Nothing => {
                if let Some(refusal) = orch.browser_refusal(&browser.id) {
                    return Err(format!("Browser '{slug}': {refusal}"));
                }
                return Ok(format!(
                    "Asked browser '{slug}' to open {asked}, but the desktop has not confirmed it, so the page is not confirmed open. Read the browser to see what it shows."
                ));
            }
        }
    }
    Ok(match (inserted, &url) {
        (true, Some(url)) => format!("Opened browser '{slug}' at {url}"),
        (true, None) => format!("Opened browser '{slug}'"),
        (false, Some(url)) => format!("Navigated browser '{slug}' to {url}"),
        (false, None) => format!("Browser '{slug}' ready"),
    })
}

pub(crate) async fn apply_browser_action(
    orch: &Orchestrator,
    resource: &CairnResource,
    action: String,
    args: BrowserInteractionArgs,
) -> Result<String, String> {
    let (scope, slug) = resolve_browser_target(&orch.db.local, resource).await?;
    require_host(orch, &slug)?;
    let now = chrono::Utc::now().timestamp();
    let (browser, _) = ensure_open_browser(&orch.db.local, scope, &slug, None, now).await?;
    orch.browser_network
        .activate(&browser.id, &browser.webview_label);
    send_command(
        orch,
        BrowserCommand::Open {
            id: browser.id.clone(),
            label: browser.webview_label.clone(),
            url: browser.url.clone(),
        },
    );
    match action.as_str() {
        "back" => {
            send_command(orch, BrowserCommand::Back { id: browser.id.clone() });
            Ok(format!("Browser '{slug}': back"))
        }
        "forward" => {
            send_command(orch, BrowserCommand::Forward { id: browser.id.clone() });
            Ok(format!("Browser '{slug}': forward"))
        }
        "reload" => {
            send_command(
                orch,
                BrowserCommand::Reload {
                    id: browser.id.clone(),
                    url: browser.url.clone(),
                },
            );
            Ok(format!("Browser '{slug}': reload"))
        }
        "click" | "type" | "select" | "drag" | "scroll" | "waitFor" => {
            run_browser_interaction(orch, &browser, &slug, &action, args).await
        }
        "waitForNavigation" => wait_for_navigation(orch, &browser, &slug, args, false).await,
        "waitForLoad" => wait_for_navigation(orch, &browser, &slug, args, true).await,
        "clearData" => {
            let kinds = args.kinds.unwrap_or_default();
            let summary = if kinds.is_empty() {
                "cookies + cache".to_string()
            } else {
                kinds.join(" + ")
            };
            browser_clear_data_roundtrip(orch, &browser.id, kinds, BRIDGE_TIMEOUT).await?;
            Ok(format!("Browser '{slug}': cleared {summary}"))
        }
        other => Err(format!(
            "unknown browser action '{other}'; expected back|forward|reload|click|type|select|drag|scroll|waitFor|waitForNavigation|waitForLoad|clearData"
        )),
    }
}

fn build_interaction_request(
    action: &str,
    args: BrowserInteractionArgs,
) -> Result<(BridgeRequest, Duration), String> {
    match action {
        "click" => {
            if args.selector.is_none() && args.text.is_none() && args.handle.is_none() {
                return Err("click requires selector, text, or handle".to_string());
            }
            Ok((
                BridgeRequest::Click {
                    selector: args.selector,
                    text: args.text,
                    handle: args.handle,
                },
                BRIDGE_TIMEOUT,
            ))
        }
        "type" => {
            let value = args
                .value
                .ok_or_else(|| "type requires value".to_string())?;
            if args.selector.is_none() && args.text.is_none() && args.handle.is_none() {
                return Err(
                    "type requires selector, text, or handle to locate the field".to_string(),
                );
            }
            Ok((
                BridgeRequest::Type {
                    selector: args.selector,
                    text: args.text,
                    handle: args.handle,
                    value,
                    submit: args.submit,
                },
                BRIDGE_TIMEOUT,
            ))
        }
        "select" => {
            let value = args
                .value
                .ok_or_else(|| "select requires value (an option label or value)".to_string())?;
            if args.selector.is_none() && args.text.is_none() && args.handle.is_none() {
                return Err(
                    "select requires selector, text, or handle to locate the dropdown".to_string(),
                );
            }
            Ok((
                BridgeRequest::Select {
                    selector: args.selector,
                    text: args.text,
                    handle: args.handle,
                    value,
                },
                BRIDGE_TIMEOUT,
            ))
        }
        "drag" => {
            if args.selector.is_none() && args.text.is_none() && args.handle.is_none() {
                return Err("drag requires selector, text, or handle for the source".to_string());
            }
            if args.to_selector.is_none() && args.to_text.is_none() && args.to_handle.is_none() {
                return Err(
                    "drag requires toSelector, toText, or toHandle for the destination".to_string(),
                );
            }
            if let Some(mode) = &args.mode {
                if mode != "auto" && mode != "pointer" && mode != "html5" {
                    return Err(format!(
                        "drag mode must be auto, pointer, or html5, got '{mode}'"
                    ));
                }
            }
            let steps = args.steps.unwrap_or(DEFAULT_DRAG_STEPS).clamp(1, 60);
            let delay_ms = args.delay_ms.unwrap_or(DEFAULT_DRAG_DELAY_MS).min(200);
            let budget = BRIDGE_TIMEOUT
                + Duration::from_millis(u64::from(steps) * delay_ms)
                + Duration::from_secs(1);
            Ok((
                BridgeRequest::Drag {
                    selector: args.selector,
                    text: args.text,
                    handle: args.handle,
                    to_selector: args.to_selector,
                    to_text: args.to_text,
                    to_handle: args.to_handle,
                    mode: args.mode,
                    steps: args.steps,
                    delay_ms: args.delay_ms,
                },
                budget,
            ))
        }
        "scroll" => {
            if args.selector.is_none()
                && args.text.is_none()
                && args.handle.is_none()
                && args.to.is_none()
                && args.by.is_none()
            {
                return Err(
                    "scroll requires selector, text, handle, to (top|bottom), or by".to_string(),
                );
            }
            if let Some(to) = &args.to {
                if to != "top" && to != "bottom" {
                    return Err(format!("scroll to must be top or bottom, got '{to}'"));
                }
            }
            Ok((
                BridgeRequest::Scroll {
                    selector: args.selector,
                    text: args.text,
                    handle: args.handle,
                    to: args.to,
                    by: args.by,
                },
                BRIDGE_TIMEOUT,
            ))
        }
        "waitFor" => {
            let selector = args
                .selector
                .ok_or_else(|| "waitFor requires selector".to_string())?;
            let timeout_ms = args.timeout_ms.unwrap_or(DEFAULT_WAIT_FOR_MS);
            let budget = Duration::from_millis(timeout_ms.saturating_add(5000));
            Ok((
                BridgeRequest::WaitFor {
                    selector,
                    timeout_ms,
                },
                budget,
            ))
        }
        other => Err(format!("unknown browser interaction action '{other}'")),
    }
}

async fn run_browser_interaction(
    orch: &Orchestrator,
    browser: &JobBrowser,
    slug: &str,
    action: &str,
    args: BrowserInteractionArgs,
) -> Result<String, String> {
    let expects_nav = action == "click" || (action == "type" && args.submit == Some(true));
    let _turn = match expects_nav {
        true => Some(orch.browser_turn(&browser.id).await),
        false => None,
    };
    // WHY: subscribe before the bridge round-trip so a fast navigation cannot race the awaiter.
    let mut nav_rx = expects_nav.then(|| orch.browser_nav_events.subscribe());
    if expects_nav {
        orch.set_browser_refusal(&browser.id, None);
    }

    let drag_ends = (action == "drag").then(|| {
        (
            locator_label(&args.handle, &args.selector, &args.text),
            locator_label(&args.to_handle, &args.to_selector, &args.to_text),
        )
    });

    let (request, timeout) = build_interaction_request(action, args)?;
    let response = browser_bridge_roundtrip(orch, &browser.id, &request, timeout).await?;
    if response.ok {
        let detail = match action {
            "waitFor" => "element appeared".to_string(),
            "click" => "clicked".to_string(),
            "type" => "typed".to_string(),
            "scroll" => "scrolled".to_string(),
            "select" => match response.label.as_deref() {
                Some(label) => format!("selected \"{label}\""),
                None => "selected".to_string(),
            },
            "drag" => {
                let (from, to) = drag_ends.unwrap_or_default();
                let mode = response.mode.as_deref().unwrap_or("pointer");
                let outcome = match response.accepted {
                    Some(true) => "drop accepted".to_string(),
                    Some(false) => {
                        "drop target did not accept (no dragover handler called preventDefault)"
                            .to_string()
                    }
                    None => "verify the result with a read".to_string(),
                };
                format!("dragged {from} onto {to} ({mode}); {outcome}")
            }
            _ => "ok".to_string(),
        };
        if let Some(rx) = nav_rx.as_mut() {
            let (outcome, seen) = await_action_navigation(rx, &browser.id).await;
            let (detail, refusal) = match outcome {
                NavOutcome::Navigated(url) => (format!("{detail}; navigated to {url}"), seen),
                NavOutcome::Refused(refusal) => (detail, Some(refusal)),
                NavOutcome::Unconfirmed(url) => (
                    format!("{detail}; {url} started to open, but it is not confirmed open"),
                    seen.or_else(|| last_refusal(orch, &browser.id)),
                ),
                NavOutcome::Nothing => (
                    format!("{detail}; no navigation occurred"),
                    seen.or_else(|| last_refusal(orch, &browser.id)),
                ),
            };
            return Ok(match refusal {
                Some(lost) if lost == BROWSER_HOST_LOST => {
                    format!("Browser '{slug}': {detail}, but {lost}.")
                }
                Some(refusal) => pane_refusal(slug, &detail, &refusal),
                None => format!("Browser '{slug}': {detail}"),
            });
        }
        Ok(format!("Browser '{slug}': {detail}"))
    } else if response.timed_out == Some(true) {
        Err(format!(
            "Browser '{slug}': {action} timed out waiting for the selector"
        ))
    } else {
        Err(format!(
            "Browser '{slug}': {action} failed: {}",
            response
                .error
                .unwrap_or_else(|| "no element matched".to_string())
        ))
    }
}

async fn wait_for_navigation(
    orch: &Orchestrator,
    browser: &JobBrowser,
    slug: &str,
    args: BrowserInteractionArgs,
    require_finished: bool,
) -> Result<String, String> {
    let timeout_ms = args.timeout_ms.unwrap_or(DEFAULT_WAIT_NAV_MS);
    let mut rx = orch.browser_nav_events.subscribe();
    // WHY: a Mac that left before the subscription has already sent its last event.
    require_host(orch, slug)?;
    let timeout = Duration::from_millis(timeout_ms);
    let outcome = await_navigation(&mut rx, &browser.id, timeout, require_finished).await;
    Ok(match outcome {
        NavOutcome::Navigated(url) if require_finished => {
            format!("Browser '{slug}': loaded {url}")
        }
        NavOutcome::Navigated(url) => format!("Browser '{slug}': navigated to {url}"),
        NavOutcome::Refused(lost) if lost == BROWSER_HOST_LOST => {
            return Err(format!("Browser '{slug}': {lost}."))
        }
        NavOutcome::Refused(refusal) => format!("Browser '{slug}': {refusal}"),
        NavOutcome::Unconfirmed(url) => {
            format!("Browser '{slug}': {url} started to open, but it is not confirmed open")
        }
        NavOutcome::Nothing => {
            require_host(orch, slug)?;
            let what = if require_finished {
                "load"
            } else {
                "navigation"
            };
            format!("Browser '{slug}': no {what} within {timeout_ms}ms")
        }
    })
}

pub(super) async fn apply_browser_delete(
    orch: &Orchestrator,
    resource: &CairnResource,
) -> Result<String, String> {
    let (scope, slug) = resolve_browser_target(&orch.db.local, resource).await?;
    let browser = find_browser_by_scope_and_slug(&orch.db.local, scope, &slug)
        .await?
        .ok_or_else(|| format!("No browser open at slug '{slug}'"))?;
    let now = chrono::Utc::now().timestamp();
    mark_browser_closed(&orch.db.local, &browser.id, now).await?;
    cairn_core_base::browsers::release_live_browser(
        &orch.browser_network,
        orch.browser_command_tx.as_ref(),
        &browser,
    );
    emit_db_change(orch, "delete");
    Ok(format!("Closed browser '{slug}'"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn click_requires_a_locator() {
        assert!(build_interaction_request("click", BrowserInteractionArgs::default()).is_err());
        build_interaction_request(
            "click",
            BrowserInteractionArgs {
                selector: Some("button".into()),
                ..Default::default()
            },
        )
        .unwrap();
    }

    #[test]
    fn select_requires_a_value_and_a_locator() {
        build_interaction_request(
            "select",
            BrowserInteractionArgs {
                selector: Some("#group".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        build_interaction_request(
            "select",
            BrowserInteractionArgs {
                value: Some("Admins".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        build_interaction_request(
            "select",
            BrowserInteractionArgs {
                handle: Some("e3".into()),
                value: Some("Admins".into()),
                ..Default::default()
            },
        )
        .unwrap();
    }

    #[test]
    fn drag_requires_both_ends() {
        build_interaction_request(
            "drag",
            BrowserInteractionArgs {
                to_handle: Some("e9".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        build_interaction_request(
            "drag",
            BrowserInteractionArgs {
                handle: Some("e1".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        build_interaction_request(
            "drag",
            BrowserInteractionArgs {
                handle: Some("e1".into()),
                to_handle: Some("e9".into()),
                mode: Some("telekinesis".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
    }

    #[test]
    fn drag_budget_covers_its_own_pacing() {
        let (_, budget) = build_interaction_request(
            "drag",
            BrowserInteractionArgs {
                handle: Some("e1".into()),
                to_selector: Some("#zone".into()),
                steps: Some(40),
                delay_ms: Some(50),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            budget,
            BRIDGE_TIMEOUT + Duration::from_millis(2000) + Duration::from_secs(1)
        );
        let (_, clamped) = build_interaction_request(
            "drag",
            BrowserInteractionArgs {
                handle: Some("e1".into()),
                to_handle: Some("e2".into()),
                steps: Some(9000),
                delay_ms: Some(9000),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            clamped,
            BRIDGE_TIMEOUT + Duration::from_millis(60 * 200) + Duration::from_secs(1)
        );
    }

    #[test]
    fn handle_is_a_valid_locator() {
        build_interaction_request(
            "click",
            BrowserInteractionArgs {
                handle: Some("e7".into()),
                ..Default::default()
            },
        )
        .unwrap();
    }

    #[test]
    fn type_requires_value_and_locator() {
        assert!(build_interaction_request(
            "type",
            BrowserInteractionArgs {
                selector: Some("#q".into()),
                ..Default::default()
            }
        )
        .is_err());
        build_interaction_request(
            "type",
            BrowserInteractionArgs {
                selector: Some("#q".into()),
                value: Some("hi".into()),
                submit: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
    }

    #[test]
    fn scroll_validates_to_and_requires_some_target() {
        assert!(build_interaction_request("scroll", BrowserInteractionArgs::default()).is_err());
        assert!(build_interaction_request(
            "scroll",
            BrowserInteractionArgs {
                to: Some("sideways".into()),
                ..Default::default()
            }
        )
        .is_err());
        build_interaction_request(
            "scroll",
            BrowserInteractionArgs {
                to: Some("bottom".into()),
                ..Default::default()
            },
        )
        .unwrap();
    }

    #[test]
    fn wait_for_requires_selector_and_budgets_over_timeout() {
        assert!(build_interaction_request("waitFor", BrowserInteractionArgs::default()).is_err());
        let (_, budget) = build_interaction_request(
            "waitFor",
            BrowserInteractionArgs {
                selector: Some(".ready".into()),
                timeout_ms: Some(3000),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(budget > Duration::from_millis(3000));
    }

    use cairn_common::desktop_protocol::RefusedLoad;
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::browsers::{
        ensure_open_browser, list_browsers_by_scope, BrowserHost, BrowserNavReport, BrowserScope,
    };
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::sync::Arc;
    use tokio::sync::mpsc::UnboundedReceiver;

    async fn orch_with_tx() -> (
        Orchestrator,
        UnboundedReceiver<BrowserCommand>,
        tempfile::TempDir,
    ) {
        orch_with_host(BrowserHost::Here).await
    }

    async fn orch_with_host(
        host: BrowserHost,
    ) -> (
        Orchestrator,
        UnboundedReceiver<BrowserCommand>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let local = LocalDb::open_migrated_for_test(dir.path().join("browser-mut.db"))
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
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            worktree.path().to_path_buf(),
            crate::test_support::test_surface_ports(),
        )
        .browser_command_tx(Some(tx))
        .browser_host(Arc::new(move || host))
        .build();
        (orch, rx, dir)
    }

    #[tokio::test]
    async fn with_no_mac_every_read_and_write_says_so_and_sends_nothing() {
        use cairn_common::desktop_protocol::NO_BROWSER_HOST;
        let (orch, mut rx, _dir) = orch_with_host(BrowserHost::Absent).await;
        let browser = default_browser();
        let click = BrowserInteractionArgs {
            selector: Some("a".into()),
            ..Default::default()
        };
        let url = Some("https://example.com".to_string());
        for said in [
            apply_browser_ensure(&orch, &browser, url).await,
            apply_browser_action(&orch, &browser, "click".into(), click).await,
            crate::browsers::render_browser(
                &orch,
                &browser,
                cairn_core_base::browsers::BridgeFormat::Text,
                cairn_web::Mode::Full,
            )
            .await,
            crate::browsers::render_browser_screenshot(&orch, &browser)
                .await
                .map(|(text, _)| text),
            crate::browsers::render_browser_console(&orch, &browser, None).await,
        ] {
            let said = said.unwrap_err();
            assert!(said.contains(NO_BROWSER_HOST), "{said}");
        }
        assert!(drain(&mut rx).is_empty());
    }

    fn drain(rx: &mut UnboundedReceiver<BrowserCommand>) -> Vec<BrowserCommand> {
        let mut out = Vec::new();
        while let Ok(cmd) = rx.try_recv() {
            out.push(cmd);
        }
        out
    }

    fn default_browser() -> CairnResource {
        CairnResource::ProjectBrowser {
            project: "brw".into(),
            slug: "default".into(),
        }
    }

    #[tokio::test]
    async fn ensure_emits_open_is_idempotent_and_navigates() {
        let (orch, mut rx, _dir) = orch_with_tx().await;
        let resource = default_browser();

        apply_browser_ensure(&orch, &resource, None).await.unwrap();
        let cmds = drain(&mut rx);
        assert!(
            matches!(cmds.as_slice(), [BrowserCommand::Open { .. }]),
            "create emits exactly one Open (the dead-webview rehydrate signal), got {cmds:?}"
        );

        apply_browser_ensure(&orch, &resource, Some("https://example.com".into()))
            .await
            .unwrap();
        let cmds = drain(&mut rx);
        assert!(
            matches!(
                cmds.as_slice(),
                [BrowserCommand::Open { .. }, BrowserCommand::Navigate { .. }]
            ),
            "navigate emits Open then Navigate, got {cmds:?}"
        );

        let rows = list_browsers_by_scope(&orch.db.local, BrowserScope::Project("p-brw".into()))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1, "idempotent: exactly one row");
        assert_eq!(rows[0].url.as_deref(), Some("https://example.com"));
    }

    #[tokio::test]
    async fn losing_the_mac_ends_a_wait_whose_page_never_started() {
        for action in ["waitForNavigation", "waitForLoad"] {
            let (orch, mut rx, _dir) = orch_with_tx().await;
            let args = BrowserInteractionArgs {
                timeout_ms: Some(60_000),
                ..Default::default()
            };
            let browser = default_browser();
            let waited = apply_browser_action(&orch, &browser, action.into(), args);
            let lost = async {
                let Some(BrowserCommand::Open { id, .. }) = rx.recv().await else {
                    panic!("the action opens its pane first");
                };
                while orch.browser_nav_events.receiver_count() == 0 {
                    tokio::task::yield_now().await;
                }
                assert!(!orch.is_browser_loading(&id));
                orch.lose_browser_panes([id]);
            };
            let (waited, ()) = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(waited, lost)
            })
            .await
            .expect("the wait ends with the Mac");
            assert!(waited.unwrap_err().contains(BROWSER_HOST_LOST), "{action}");
        }
    }

    const PAGE: &str = "file:///tmp/a%20page/index.html";

    fn answer_navigations(
        orch: &Orchestrator,
        mut commands: UnboundedReceiver<BrowserCommand>,
        phase: NavPhase,
    ) {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            while let Some(command) = commands.recv().await {
                let BrowserCommand::Navigate { id, url } = command else {
                    continue;
                };
                for (url, phase) in [
                    (
                        "https://example.com/earlier".to_string(),
                        NavPhase::Finished,
                    ),
                    (url.clone(), NavPhase::Started),
                    (url, phase),
                ] {
                    let _ = orch.browser_nav_events.send(BrowserNavEvent {
                        browser_id: id.clone(),
                        url,
                        phase,
                        reason: (phase == NavPhase::Refused).then(|| "it is planted".into()),
                    });
                }
            }
        });
    }

    #[tokio::test]
    async fn opening_a_local_file_reports_what_the_desktop_did() {
        let (orch, rx, _dir) = orch_with_tx().await;
        answer_navigations(&orch, rx, NavPhase::Finished);
        let opened = apply_browser_ensure(&orch, &default_browser(), Some(PAGE.into()))
            .await
            .unwrap();
        assert_eq!(opened, format!("Opened browser 'default' at {PAGE}"));

        let (orch, rx, _dir) = orch_with_tx().await;
        answer_navigations(&orch, rx, NavPhase::Refused);
        let refused = apply_browser_ensure(&orch, &default_browser(), Some(PAGE.into()))
            .await
            .unwrap_err();
        assert!(refused.contains(PAGE), "{refused}");
        assert!(refused.contains("it is planted"), "{refused}");
    }

    #[tokio::test]
    async fn a_silent_desktop_is_never_reported_as_success() {
        let (orch, _rx, _dir) = orch_with_tx().await;
        let asked = local_file(PAGE).unwrap();
        let mut events = orch.browser_nav_events.subscribe();
        let answer = await_local_file(&mut events, "any", &asked, Duration::from_millis(20)).await;
        assert_eq!(answer, NavOutcome::Unconfirmed(PAGE.into()));

        let mut headless = orch;
        headless.browser_command_tx = None;
        let message = apply_browser_ensure(&headless, &default_browser(), Some(PAGE.into()))
            .await
            .unwrap();
        assert!(message.contains("not confirmed open"), "{message}");
        assert!(!message.contains("Opened") && !message.contains("Navigated"));
    }

    async fn click_while_the_desktop_reports(events: Vec<(&'static str, NavPhase)>) -> String {
        let (orch, mut rx, _dir) = orch_with_tx().await;
        let desktop = orch.clone();
        cairn_common::task::spawn(async move {
            while let Some(command) = rx.recv().await {
                let BrowserCommand::Bridge { id, request_id, .. } = command else {
                    continue;
                };
                let _ = desktop
                    .browser_bridge_responses
                    .send((request_id, "{\"ok\":true}".to_string()));
                for (url, phase) in &events {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    let _ = desktop.browser_nav_events.send(BrowserNavEvent {
                        browser_id: id.clone(),
                        url: url.to_string(),
                        phase: *phase,
                        reason: (*phase == NavPhase::Refused).then(|| "it is planted".into()),
                    });
                }
            }
        });
        let args = BrowserInteractionArgs {
            selector: Some("a".into()),
            ..Default::default()
        };
        apply_browser_action(&orch, &default_browser(), "click".into(), args)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_click_waits_past_the_start_of_a_local_file_for_its_outcome() {
        use NavPhase::{Finished, Refused, Started};
        let refused = click_while_the_desktop_reports(vec![(PAGE, Started), (PAGE, Refused)]).await;
        assert!(refused.contains("it is planted"), "{refused}");
        assert!(!refused.contains("navigated to"), "{refused}");

        let opened = click_while_the_desktop_reports(vec![
            (PAGE, Started),
            ("https://example.com/frame", Started),
            (PAGE, Finished),
        ])
        .await;
        assert!(opened.contains(&format!("navigated to {PAGE}")), "{opened}");

        let elsewhere =
            click_while_the_desktop_reports(vec![(PAGE, NavPhase::ActionRefused)]).await;
        for refused in [refused, elsewhere] {
            assert!(
                refused.contains("this action or something else in the pane"),
                "a refusal nobody can attribute is not the click's own: {refused}"
            );
            assert!(refused.contains(PAGE), "{refused}");
        }

        let operators = "file:///tmp/operators";
        for (phase, own) in [
            (
                NavPhase::ActionRefused,
                vec![("https://example.com/own", Started)],
            ),
            (Refused, vec![("https://example.com/own", Started)]),
            (Refused, vec![(PAGE, Started), (PAGE, Finished)]),
        ] {
            let expected = format!("navigated to {}", own[0].0);
            let events = std::iter::once((operators, phase)).chain(own).collect();
            let clicked = click_while_the_desktop_reports(events).await;
            assert!(
                clicked.contains(&expected) && clicked.contains(operators),
                "the click reports its own navigation and the refusal before it: {clicked}"
            );
        }
        let during = click_while_the_desktop_reports(vec![
            (PAGE, Started),
            (operators, Refused),
            (PAGE, Finished),
        ])
        .await;
        assert!(during.contains(&format!("navigated to {PAGE}")), "{during}");

        let web = click_while_the_desktop_reports(vec![("https://example.com/", Started)]).await;
        assert!(web.contains("navigated to https://example.com/"), "{web}");
    }

    const NO_DOWNLOAD: &str = "it does not save copies of local files.";

    fn refusal_report(id: &str, load: RefusedLoad) -> BrowserNavReport {
        BrowserNavReport::refused(id, PAGE, NO_DOWNLOAD, load)
    }

    fn start_report(id: &str) -> BrowserNavReport {
        BrowserNavReport {
            browser_id: id.to_string(),
            url: Some(PAGE.into()),
            phase: Some(NavPhase::Started),
            reason: None,
            loading: Some(true),
            main_frame: true,
        }
    }

    #[tokio::test]
    async fn a_refused_download_reaches_the_write_and_the_click_that_met_it() {
        let (orch, mut rx, _dir) = orch_with_tx().await;
        let desktop = orch.clone();
        cairn_common::task::spawn(async move {
            while let Some(command) = rx.recv().await {
                match command {
                    BrowserCommand::Navigate { id, .. } => {
                        desktop.record_browser_navigation(start_report(&id));
                        desktop.record_browser_navigation(refusal_report(&id, RefusedLoad::Page));
                    }
                    BrowserCommand::Bridge { id, request_id, .. } => {
                        let _ = desktop
                            .browser_bridge_responses
                            .send((request_id, "{\"ok\":true}".to_string()));
                        desktop.record_browser_navigation(refusal_report(&id, RefusedLoad::Action));
                    }
                    _ => {}
                }
            }
        });
        let asked = std::time::Instant::now();
        let opened = apply_browser_ensure(&orch, &default_browser(), Some(PAGE.into())).await;
        assert!(opened.unwrap_err().contains(NO_DOWNLOAD));
        assert!(
            asked.elapsed() < NAV_CONFIRM_WINDOW,
            "the write did not wait out a timeout"
        );
        let click = BrowserInteractionArgs {
            selector: Some("a".into()),
            ..Default::default()
        };
        let clicked = apply_browser_action(&orch, &default_browser(), "click".into(), click)
            .await
            .unwrap();
        assert!(clicked.contains(NO_DOWNLOAD), "{clicked}");
    }

    #[tokio::test]
    async fn a_click_does_not_take_the_refusal_another_click_caused() {
        let (orch, mut rx, _dir) = orch_with_tx().await;
        let desktop = orch.clone();
        cairn_common::task::spawn(async move {
            while let Some(command) = rx.recv().await {
                let BrowserCommand::Bridge {
                    id,
                    request_id,
                    request_json,
                } = command
                else {
                    continue;
                };
                let _ = desktop
                    .browser_bridge_responses
                    .send((request_id, "{\"ok\":true}".to_string()));
                if request_json.contains("#refused") {
                    let desktop = desktop.clone();
                    cairn_common::task::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        desktop.record_browser_navigation(refusal_report(&id, RefusedLoad::Action));
                    });
                }
            }
        });
        let pane = default_browser();
        let click = |selector: &str| {
            let args = BrowserInteractionArgs {
                selector: Some(selector.into()),
                ..Default::default()
            };
            apply_browser_action(&orch, &pane, "click".into(), args)
        };
        ensure_open_browser(
            &orch.db.local,
            BrowserScope::Project("p-brw".into()),
            "default",
            None,
            10,
        )
        .await
        .unwrap();
        for refused_first in [true, false] {
            let (refused, idle) = if refused_first {
                tokio::join!(click("#refused"), click("#idle"))
            } else {
                let (idle, refused) = tokio::join!(click("#idle"), click("#refused"));
                (refused, idle)
            };
            let (refused, idle) = (refused.unwrap(), idle.unwrap());
            assert!(refused.contains(NO_DOWNLOAD), "{refused}");
            assert!(idle.contains("no navigation occurred"), "{idle}");
        }
    }

    #[tokio::test]
    async fn a_refusal_elsewhere_in_the_pane_does_not_end_a_page_load() {
        let (orch, _rx, _dir) = orch_with_tx().await;
        let mut events = orch.browser_nav_events.subscribe();
        let mut reader = orch.browser_nav_events.subscribe();
        orch.record_browser_navigation(start_report("b"));
        orch.record_browser_navigation(refusal_report("b", RefusedLoad::Frame));
        orch.record_browser_navigation(refusal_report("b", RefusedLoad::Action));
        orch.record_browser_navigation(BrowserNavReport {
            phase: Some(NavPhase::Finished),
            loading: Some(false),
            ..start_report("b")
        });
        let (outcome, seen) = await_action_navigation(&mut events, "b").await;
        assert_eq!(outcome, NavOutcome::Navigated(PAGE.into()));
        assert!(seen.is_some_and(|refusal| refusal.contains(NO_DOWNLOAD)));
        let read = cairn_core_base::browsers::await_browser_nav(
            &mut reader,
            "b",
            NAV_CONFIRM_WINDOW,
            true,
        );
        assert_eq!(read.await.as_deref(), Some(PAGE));
    }

    #[tokio::test(start_paused = true)]
    async fn a_local_file_that_only_starts_is_not_reported_as_open() {
        let (tx, mut events) = tokio::sync::broadcast::channel(4);
        tx.send(BrowserNavEvent {
            browser_id: "b".into(),
            url: PAGE.into(),
            phase: NavPhase::Started,
            reason: None,
        })
        .unwrap();
        let outcome = await_action_navigation(&mut events, "b").await;
        assert_eq!(outcome, (NavOutcome::Unconfirmed(PAGE.into()), None));
    }

    #[tokio::test]
    async fn action_ensures_live_before_driving() {
        let (orch, mut rx, _dir) = orch_with_tx().await;
        apply_browser_action(
            &orch,
            &default_browser(),
            "back".into(),
            BrowserInteractionArgs::default(),
        )
        .await
        .unwrap();
        let cmds = drain(&mut rx);
        assert!(
            matches!(
                cmds.as_slice(),
                [BrowserCommand::Open { .. }, BrowserCommand::Back { .. }]
            ),
            "action ensures the webview is live (Open) before driving it, got {cmds:?}"
        );
    }

    #[tokio::test]
    async fn advertised_actions_match_handled_set() {
        let (orch, mut rx, _dir) = orch_with_tx().await;
        let replies = orch.browser_bridge_responses.clone();
        cairn_common::task::spawn(async move {
            while let Some(command) = rx.recv().await {
                if let BrowserCommand::ClearData { request_id, .. } = command {
                    let _ = replies.send((request_id, "{\"ok\":true}".to_string()));
                }
            }
        });
        for action in cairn_common::contract::BROWSER_ACTIONS {
            let args = if action.starts_with("waitForNav") || *action == "waitForLoad" {
                BrowserInteractionArgs {
                    timeout_ms: Some(20),
                    ..Default::default()
                }
            } else {
                BrowserInteractionArgs::default()
            };
            let result =
                apply_browser_action(&orch, &default_browser(), (*action).to_string(), args).await;
            let err = result.err().unwrap_or_default();
            assert!(
                !err.contains("unknown browser action"),
                "advertised action '{action}' is not handled by apply_browser_action: {err}"
            );
        }
        let err = apply_browser_action(
            &orch,
            &default_browser(),
            "frobnicate".into(),
            BrowserInteractionArgs::default(),
        )
        .await
        .unwrap_err();
        assert!(
            err.contains("unknown browser action"),
            "an unadvertised verb must be rejected, got {err}"
        );
    }

    #[tokio::test]
    async fn reload_carries_the_stored_url_so_it_never_drifts_to_root() {
        let (orch, mut rx, _dir) = orch_with_tx().await;
        let resource = default_browser();
        apply_browser_ensure(&orch, &resource, Some("https://example.com/login".into()))
            .await
            .unwrap();
        drain(&mut rx);

        apply_browser_action(
            &orch,
            &resource,
            "reload".into(),
            BrowserInteractionArgs::default(),
        )
        .await
        .unwrap();
        let cmds = drain(&mut rx);
        let reload_url = cmds.iter().find_map(|cmd| match cmd {
            BrowserCommand::Reload { url, .. } => Some(url.clone()),
            _ => None,
        });
        assert_eq!(
            reload_url,
            Some(Some("https://example.com/login".to_string())),
            "reload must carry the stored url, got {cmds:?}"
        );
    }

    #[tokio::test]
    async fn wait_for_navigation_times_out_cleanly() {
        let (orch, _rx, _dir) = orch_with_tx().await;
        let (browser, _) = ensure_open_browser(
            &orch.db.local,
            BrowserScope::Project("p-brw".into()),
            "default",
            None,
            10,
        )
        .await
        .unwrap();
        wait_for_navigation(
            &orch,
            &browser,
            "default",
            BrowserInteractionArgs {
                timeout_ms: Some(20),
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn wait_for_navigation_resolves_on_published_event() {
        let (orch, _rx, _dir) = orch_with_tx().await;
        let (browser, _) = ensure_open_browser(
            &orch.db.local,
            BrowserScope::Project("p-brw".into()),
            "default",
            None,
            10,
        )
        .await
        .unwrap();
        let tx = orch.browser_nav_events.clone();
        let id = browser.id.clone();
        let waiter = cairn_common::task::spawn(async move {
            wait_for_navigation(
                &orch,
                &browser,
                "default",
                BrowserInteractionArgs {
                    timeout_ms: Some(2000),
                    ..Default::default()
                },
                false,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = tx.send(BrowserNavEvent {
            browser_id: id,
            url: "https://example.com/next".into(),
            phase: NavPhase::Started,
            reason: None,
        });
        let msg = waiter.await.unwrap().unwrap();
        assert!(
            msg.contains("navigated to https://example.com/next"),
            "{msg}"
        );
    }
}
