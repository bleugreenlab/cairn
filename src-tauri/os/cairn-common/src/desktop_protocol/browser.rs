use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NavPhase {
    Started,
    Finished,
    Refused,
    ActionRefused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusedLoad {
    Page,
    Frame,
    Action,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowserNavReport {
    pub browser_id: String,
    pub url: Option<String>,
    pub phase: Option<NavPhase>,
    #[serde(default)]
    pub reason: Option<String>,
    pub loading: Option<bool>,
    // WHY: the desktop app and cairn-orch can run different builds, and an app that predates this
    // field sends none.
    #[serde(default = "reports_the_page")]
    pub main_frame: bool,
}

fn reports_the_page() -> bool {
    true
}

impl BrowserNavReport {
    // WHY: a refused link download or new window ends the action that asked for it while the page
    // it came from stays open, so it has a phase of its own.
    pub fn refused(browser_id: &str, url: &str, reason: &str, load: RefusedLoad) -> Self {
        Self {
            browser_id: browser_id.to_string(),
            url: Some(url.to_string()),
            phase: Some(match load {
                RefusedLoad::Page | RefusedLoad::Frame => NavPhase::Refused,
                RefusedLoad::Action => NavPhase::ActionRefused,
            }),
            reason: Some(reason.to_string()),
            loading: (load == RefusedLoad::Page).then_some(false),
            main_frame: load == RefusedLoad::Page,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum BrowserCommand {
    Open {
        id: String,
        label: String,
        url: Option<String>,
    },
    // WHY: Wait for the request-correlated open acknowledgement before sampling readiness; the native closure registers the view and marks a fresh view loading.
    OpenForRead {
        id: String,
        label: String,
        url: Option<String>,
        request_id: String,
    },
    Navigate {
        id: String,
        url: String,
    },
    Back {
        id: String,
    },
    Forward {
        id: String,
    },
    Reload {
        id: String,
        // WHY: Reload in place to preserve history if the live URL still matches; otherwise navigate back to the saved URL rather than reloading the app shell.
        url: Option<String>,
    },
    Bridge {
        id: String,
        request_id: String,
        request_json: String,
    },
    // WHY: Native capture bypasses the content script so it works even on about:blank; failures are correlated replies, not timeouts.
    Capture {
        id: String,
        request_id: String,
    },
    ClearData {
        id: String,
        request_id: String,
        kinds: Vec<String>,
    },
    // WHY: Hidden macOS views throttle page timers; nested holds keep the view realized off-screen until the last bridge request releases it.
    BeginRenderPriming {
        id: String,
    },
    EndRenderPriming {
        id: String,
    },
    Close {
        id: String,
        label: String,
    },
    RenderPage {
        request_id: String,
        url: String,
        budget_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hold_while_title: Option<String>,
    },
}

impl BrowserCommand {
    pub fn browser_id(&self) -> Option<&str> {
        match self {
            Self::Open { id, .. }
            | Self::OpenForRead { id, .. }
            | Self::Navigate { id, .. }
            | Self::Back { id }
            | Self::Forward { id }
            | Self::Reload { id, .. }
            | Self::Bridge { id, .. }
            | Self::Capture { id, .. }
            | Self::ClearData { id, .. }
            | Self::BeginRenderPriming { id }
            | Self::EndRenderPriming { id }
            | Self::Close { id, .. } => Some(id),
            Self::RenderPage { .. } => None,
        }
    }

    pub fn request_id(&self) -> Option<&str> {
        match self {
            Self::OpenForRead { request_id, .. }
            | Self::Bridge { request_id, .. }
            | Self::Capture { request_id, .. }
            | Self::ClearData { request_id, .. }
            | Self::RenderPage { request_id, .. } => Some(request_id),
            Self::Open { .. }
            | Self::Navigate { .. }
            | Self::Back { .. }
            | Self::Forward { .. }
            | Self::Reload { .. }
            | Self::BeginRenderPriming { .. }
            | Self::EndRenderPriming { .. }
            | Self::Close { .. } => None,
        }
    }
}

pub const BROWSER_COMMAND_EVENT: &str = "browser-command";

pub const BROWSER_REPLY: &str = "submit_browser_bridge_reply";
pub const BROWSER_NETWORK_REPORT: &str = "submit_browser_network_capture";

// WHY: an enrolled Mac sends these inside `remote_browser_report`, its only way to answer, so the
// commands themselves stay refused to every remote device.
pub const REMOTE_BROWSER_REPORT: &str = "remote_browser_report";
pub const BROWSER_REPORTS: &[&str] = &[
    BROWSER_REPLY,
    BROWSER_NETWORK_REPORT,
    "_desktop_browser_nav_event",
    "_desktop_update_browser_url_title",
];

pub const NO_BROWSER_HOST: &str = "no Mac with the Cairn app open is connected, and the browser runs in that app. Open Cairn on the Mac, then try again";

pub const BROWSER_HOST_LOST: &str = "the Mac that runs the browser disconnected before it answered, so this may or may not have taken effect. Try again once it reconnects";

// WHY: Before the first commit, WebKit can queue eval without ever invoking completion; reply immediately instead of timing out.
pub const BRIDGE_PAGE_NOT_COMMITTED: &str =
    "page has not loaded yet; retry once navigation commits";

pub const MAX_CAPTURE_PAYLOAD_BYTES: usize = 256 * 1024;

pub const MAX_CAPTURES_PER_BATCH: usize = 128;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_navigation_report_without_a_frame_is_about_the_page() {
        for (phase, expected) in [
            (json!("started"), Some(NavPhase::Started)),
            (json!("finished"), Some(NavPhase::Finished)),
            (json!(null), None),
        ] {
            let report: BrowserNavReport = serde_json::from_value(json!({
                "browserId": "b",
                "url": "https://example.com/",
                "phase": phase,
                "loading": true,
            }))
            .unwrap();
            assert_eq!(
                report,
                BrowserNavReport {
                    browser_id: "b".into(),
                    url: Some("https://example.com/".into()),
                    phase: expected,
                    reason: None,
                    loading: Some(true),
                    main_frame: true,
                }
            );
        }
    }

    #[test]
    fn browser_command_wire_keeps_camel_case_tags_and_snake_case_fields() {
        let cases = [
            (
                BrowserCommand::OpenForRead {
                    id: "b".into(),
                    label: "tab".into(),
                    url: None,
                    request_id: "r".into(),
                },
                json!({"kind":"openForRead", "id":"b", "label":"tab", "url":null, "request_id":"r"}),
            ),
            (
                BrowserCommand::ClearData {
                    id: "b".into(),
                    request_id: "r".into(),
                    kinds: vec!["cookies".into()],
                },
                json!({"kind":"clearData", "id":"b", "request_id":"r", "kinds":["cookies"]}),
            ),
            (
                BrowserCommand::RenderPage {
                    request_id: "r".into(),
                    url: "https://crates.io/".into(),
                    budget_ms: 10_000,
                    hold_while_title: None,
                },
                json!({"kind":"renderPage", "request_id":"r", "url":"https://crates.io/", "budget_ms":10000}),
            ),
            (
                BrowserCommand::RenderPage {
                    request_id: "r".into(),
                    url: "https://stackoverflow.com/".into(),
                    budget_ms: 10_000,
                    hold_while_title: Some("Just a moment...".into()),
                },
                json!({"kind":"renderPage", "request_id":"r", "url":"https://stackoverflow.com/", "budget_ms":10000, "hold_while_title":"Just a moment..."}),
            ),
        ];
        for (command, wire) in cases {
            assert_eq!(serde_json::to_value(&command).unwrap(), wire);
            assert_eq!(
                serde_json::from_value::<BrowserCommand>(wire).unwrap(),
                command
            );
        }

        // WHY: Both the request boundary and native navigation apply the same public-host policy.
        use crate::net::is_public_host;
        let public = |raw: &str| is_public_host(&url::Url::parse(raw).unwrap().host().unwrap());
        for open in [
            "https://crates.io/",
            "https://8.8.8.8/",
            "https://[2606:4700::1111]/",
            "https://[::ffff:8.8.8.8]/",
            "https://example.com./",
        ] {
            assert!(public(open), "{open} is public");
        }
        for closed in [
            "https://localhost/",
            "https://app.localhost/",
            "https://printer.local/",
            "https://nas.lan/",
            "https://metadata.google.internal/",
            "https://router.home.arpa/",
            "https://intranet/",
            "https://127.0.0.1/",
            "https://2130706433/",
            "https://0.0.0.0/",
            "https://10.1.2.3/",
            "https://172.20.0.1/",
            "https://192.168.1.1/",
            "https://100.100.0.1/",
            "https://169.254.169.254/",
            "https://192.0.0.8/",
            "https://198.18.0.1/",
            "https://203.0.113.9/",
            "https://224.0.0.1/",
            "https://255.255.255.255/",
            "https://[::1]/",
            "https://[::]/",
            "https://[::ffff:127.0.0.1]/",
            "https://[::7f00:1]/",
            "https://[64:ff9b::a00:1]/",
            "https://[2002:c0a8:101::]/",
            "https://[fe80::1]/",
            "https://[fd00::1]/",
            "https://[ff02::1]/",
            "https://[2001:db8::1]/",
        ] {
            assert!(!public(closed), "{closed} is not public");
        }
    }
}
