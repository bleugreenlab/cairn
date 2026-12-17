use std::fmt;

use dom_smoothie::dom_query::{Document, Selection};

use crate::extract::text_len;

// WHY: measured client-rendered shells carried at most 19 characters of text and the shortest real page 236; stay between them.
pub const SHELL_MAX_CHARS: usize = 200;

// WHY: the shortest server-rendered page measured around a mount node (npmjs.com) carried 1,823 characters; stay below it.
pub const NOSCRIPT_MAX_CHARS: usize = 1_000;

const CHALLENGE_MAX_CHARS: usize = 2_000;

const DATADOME_HOST: &str = "captcha-delivery.com";

const HIDDEN: &str = "script, style, noscript, template";

const MOUNTS: [(&str, &str); 7] = [
    ("#root", "#root"),
    ("#app", "#app"),
    ("#__next", "#__next"),
    ("#__nuxt", "#__nuxt"),
    ("#svelte", "#svelte"),
    ("[data-reactroot]", "[data-reactroot]"),
    (".ember-application", "ember-application"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageKind {
    Content,
    Shell(ShellReason),
    Challenge(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShellReason {
    NoText { chars: usize },
    EmptyMount(&'static str),
    Noscript,
}

impl fmt::Display for ShellReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ShellReason::NoText { chars } => write!(f, "{chars} characters of text"),
            ShellReason::EmptyMount(mount) => write!(f, "empty {mount} mount node"),
            ShellReason::Noscript => f.write_str("a noscript notice asks for JavaScript"),
        }
    }
}

pub fn page_kind(html: &str) -> PageKind {
    let document = Document::from(html);
    let title = crate::extract::document_title(&document);
    classify(&document, title.as_deref())
}

pub(crate) fn classify(document: &Document, title: Option<&str>) -> PageKind {
    let visible = visible_chars(document);
    if let Some(vendor) = challenge(document, title, visible) {
        return PageKind::Challenge(vendor);
    }
    if !document.select("script").exists() {
        return PageKind::Content;
    }
    if visible < SHELL_MAX_CHARS {
        return PageKind::Shell(ShellReason::NoText { chars: visible });
    }
    if visible >= NOSCRIPT_MAX_CHARS {
        return PageKind::Content;
    }
    for (selector, name) in MOUNTS {
        let mount = document.select(selector);
        if mount.length() == 1 && visible_chars_of(&mount) == 0 {
            return PageKind::Shell(ShellReason::EmptyMount(name));
        }
    }
    let asks_for_javascript = document
        .select("noscript")
        .nodes()
        .iter()
        .any(|node| node.text().to_lowercase().contains("javascript"));
    if asks_for_javascript {
        return PageKind::Shell(ShellReason::Noscript);
    }
    PageKind::Content
}

fn challenge(document: &Document, title: Option<&str>, visible: usize) -> Option<&'static str> {
    if visible >= CHALLENGE_MAX_CHARS {
        return None;
    }
    let text_with_noscript = document.select("html").text();
    let cloudflare = matches!(
        title,
        Some("Just a moment...") | Some("Attention Required! | Cloudflare")
    ) || document
        .select("#challenge-form, [id^='cf-chl'], [class*='cf-chl']")
        .exists()
        || text_with_noscript.contains("Enable JavaScript and cookies to continue")
        || text_with_noscript.contains("Checking your browser");
    if cloudflare {
        return Some("cloudflare");
    }
    if text_with_noscript.contains(DATADOME_HOST)
        || document
            .select("iframe[src*='captcha-delivery.com'], script[src*='captcha-delivery.com']")
            .exists()
    {
        return Some("datadome");
    }
    if document.select("#px-captcha").exists() {
        return Some("perimeterx");
    }
    if text_with_noscript.contains("Access Denied") && text_with_noscript.contains("Reference #") {
        return Some("akamai");
    }
    None
}

fn visible_chars(document: &Document) -> usize {
    visible_chars_of(&document.select("body"))
}

fn visible_chars_of(selection: &Selection<'_>) -> usize {
    let hidden: usize = selection
        .select(HIDDEN)
        .nodes()
        .iter()
        .map(|node| text_len(&node.text()))
        .sum();
    text_len(&selection.text()).saturating_sub(hidden)
}
