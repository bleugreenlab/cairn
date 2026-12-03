//! What a fetched HTML page is: the content itself, a client-rendered shell
//! whose content only a browser would produce, or a bot check standing in
//! front of the content.
//!
//! The verdict is read from the parsed document before anything is stripped,
//! so a shell's scripts, mount node and `<noscript>` notice are still there to
//! be seen. It decides whether a static fetch is worth rendering; it never
//! changes the conversion itself.

use std::fmt;

use dom_smoothie::dom_query::{Document, Selection};

/// A page with at least one script and less visible text than this is a shell
/// whatever else it holds: nothing a reader came for fits in it. Measured
/// (12-02): client-rendered pages (crates.io, bsky.app, hn.algolia.com,
/// app.netlify.com, excalidraw.com) carried 0 to 19 characters; the shortest
/// page that held its content (medium.com's front page) carried 236.
pub const SHELL_MAX_CHARS: usize = 200;

/// The most visible text a page with an empty framework mount node, or a
/// `<noscript>` asking for JavaScript, may carry and still be a shell. Above
/// it the server rendered real content around the mount point: the shortest
/// such page measured (12-02) was npmjs.com's, 1,823 characters around `#app`.
pub const NOSCRIPT_MAX_CHARS: usize = 1_000;

/// A bot-check marker only counts on a page this short, so an article that
/// mentions Cloudflare or quotes its interstitial is not taken for one.
const CHALLENGE_MAX_CHARS: usize = 2_000;

/// Elements whose text is not shown to a reader.
const HIDDEN: &str = "script, style, noscript, template";

/// The mount points single-page frameworks render into, with the name an
/// output line gives each.
const MOUNTS: [(&str, &str); 7] = [
    ("#root", "#root"),
    ("#app", "#app"),
    ("#__next", "#__next"),
    ("#__nuxt", "#__nuxt"),
    ("#svelte", "#svelte"),
    ("[data-reactroot]", "[data-reactroot]"),
    (".ember-application", "ember-application"),
];

/// What a fetched page is, as far as reading it goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageKind {
    /// The page carries its content (and every body that is not HTML).
    Content,
    /// A client-rendered shell: the content arrives only once scripts run.
    Shell(ShellReason),
    /// A bot check from the named vendor in place of the page.
    Challenge(&'static str),
}

/// Why a page was taken for a client-rendered shell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShellReason {
    /// Scripts and almost no visible text.
    NoText { chars: usize },
    /// Scripts and an empty framework mount node.
    EmptyMount(&'static str),
    /// Scripts and a `<noscript>` notice asking for JavaScript.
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

/// What an HTML page is, judged on the document as served or rendered, with
/// its scripts and `<noscript>` still in place: some bot checks show their
/// hand only there.
pub fn page_kind(html: &str) -> PageKind {
    let document = Document::from(html);
    let title = crate::extract::document_title(&document);
    classify(&document, title.as_deref())
}

/// Classify a parsed page. Bot checks are recognised first, since a challenge
/// page is also short and script-driven.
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

/// The vendor whose bot check this page is, if it is one.
fn challenge(document: &Document, title: Option<&str>, visible: usize) -> Option<&'static str> {
    if visible >= CHALLENGE_MAX_CHARS {
        return None;
    }
    // The whole text, `<noscript>` included: Cloudflare's "Enable JavaScript
    // and cookies" notice lives there.
    let text = document.select("html").text();
    let cloudflare = matches!(
        title,
        Some("Just a moment...") | Some("Attention Required! | Cloudflare")
    ) || document
        .select("#challenge-form, [id^='cf-chl'], [class*='cf-chl']")
        .exists()
        || text.contains("Enable JavaScript and cookies to continue")
        || text.contains("Checking your browser");
    if cloudflare {
        return Some("cloudflare");
    }
    // DataDome loads its captcha from this host, by iframe or by an inline
    // script naming it (nytimes.com answers 403 with the latter).
    if text.contains("captcha-delivery.com")
        || document
            .select("iframe[src*='captcha-delivery.com'], script[src*='captcha-delivery.com']")
            .exists()
    {
        return Some("datadome");
    }
    if document.select("#px-captcha").exists() {
        return Some("perimeterx");
    }
    if text.contains("Access Denied") && text.contains("Reference #") {
        return Some("akamai");
    }
    None
}

/// The length of the body's visible text: everything but scripts, styles,
/// `<noscript>` and templates.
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

/// Text length with whitespace runs collapsed, matching extraction's measure.
fn text_len(text: &str) -> usize {
    text.split_whitespace().map(|word| word.len() + 1).sum()
}
