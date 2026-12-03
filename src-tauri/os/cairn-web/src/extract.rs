//! HTML to markdown, optionally through main-content extraction.
//!
//! Extraction is dom_smoothie's Readability. Two DOM edits run before it so
//! section headings survive: a heading's self-anchor (`<h2><a href="#x">Title</a></h2>`,
//! as mdBook and MDN write them) is unwrapped to its text, and a wrapper
//! holding nothing but a heading and its decorations (Wikipedia's
//! `<div class="mw-heading">`) is unwrapped so the heading stands in the
//! content flow. Without the second, Readability drops every Wikipedia section
//! title; the first turns `## [Syntax](#syntax)` into `## Syntax`.

use dom_smoothie::dom_query::{Document, NodeRef};
use dom_smoothie::Readability;

use crate::classify::{classify, PageKind};
use crate::Mode;

/// The least share of the page's text an extraction must keep to be trusted.
/// Measured on real pages (12-02): sound extractions kept 10% (a GitHub repo
/// page) to 93% (an mdBook chapter), with MDN reference pages near 13%, while
/// Readability's failure on a Hacker News thread kept one comment of 849, 0.7%.
const MIN_MAIN_SHARE: f64 = 0.05;

/// The least text, in characters, an extraction must keep to be trusted:
/// Readability's own article threshold (its `char_threshold` default). Below
/// it Readability still returns its best attempt, which on a page with no
/// article (a sign-in form) keeps a label and drops the controls. The
/// shortest sound extraction measured, an MDN header reference, kept 1,461.
const MIN_MAIN_CHARS: usize = 500;

const HEADINGS: &str = "h1, h2, h3, h4, h5, h6";

/// A converted HTML page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    /// The page's title, when it has one.
    pub title: Option<String>,
    pub markdown: String,
    /// The share of the page's text, in percent, that main-content extraction
    /// kept. `None` when nothing was cut: a [`Mode::Full`] read, or a
    /// [`Mode::Main`] read that fell back to the whole page.
    pub kept_percent: Option<u8>,
    /// Whether the page held its content, was a client-rendered shell, or was
    /// a bot check, judged on the page as served.
    pub kind: PageKind,
}

/// Convert an HTML page to markdown. `url` is the page's absolute address,
/// which extraction resolves relative links against. [`Mode::Main`] falls back
/// to the whole page whenever extraction finds no article, keeps less than
/// [`MIN_MAIN_CHARS`] of text, or keeps less than [`MIN_MAIN_SHARE`] of the
/// page's text, so a page with no article never comes back emptier than it is.
pub fn html_to_markdown(html: &str, url: Option<&str>, mode: Mode) -> Page {
    let document = Document::from(html);
    let title = document_title(&document);
    let kind = classify(&document, title.as_deref());
    if mode == Mode::Main {
        if let Some(page) = main_content(document.clone(), url, kind) {
            return page;
        }
    }
    Page {
        title,
        markdown: htmd::convert(html).unwrap_or_else(|_| html.to_string()),
        kept_percent: None,
        kind,
    }
}

fn main_content(document: Document, url: Option<&str>, kind: PageKind) -> Option<Page> {
    let page_text = text_len(&document.select("body").text());
    keep_headings(&document);
    // An address Readability will not take (relative, `about:blank`) only
    // costs link resolution, never the extraction.
    let url = url.filter(|url| url.starts_with("http://") || url.starts_with("https://"));
    let article = Readability::with_document(document, url, None)
        .ok()?
        .parse()
        .ok()?;
    let content = article.content.to_string();
    let main_text = text_len(&Document::from(content.as_str()).select("body").text());
    if main_text < MIN_MAIN_CHARS || (main_text as f64) < (page_text as f64) * MIN_MAIN_SHARE {
        return None;
    }
    let markdown = htmd::convert(&content).ok()?;
    let title = article.title.trim();
    let kept = (main_text as f64 / page_text.max(1) as f64 * 100.0).round();
    Some(Page {
        title: (!title.is_empty()).then(|| title.to_string()),
        markdown,
        kept_percent: Some(kept.min(100.0) as u8),
        kind,
    })
}

/// The DOM edits that keep section headings through Readability; see the
/// module doc.
fn keep_headings(document: &Document) {
    for anchor in document.select(HEADINGS).select("a[href^='#']").nodes() {
        // `unwrap_node` lifts a node's siblings out of its parent, so calling
        // it on the anchor's first child removes the anchor and keeps its text.
        match anchor.first_child() {
            Some(child) => child.unwrap_node(),
            None => anchor.remove_from_parent(),
        }
    }
    for heading in document.select(HEADINGS).nodes() {
        if wraps_only(heading) {
            heading.unwrap_node();
        }
    }
}

/// Whether `heading`'s parent is a `div` holding nothing but it and inline
/// decorations (an edit link, a permalink).
fn wraps_only(heading: &NodeRef) -> bool {
    let Some(parent) = heading.parent() else {
        return false;
    };
    parent.node_name().as_deref() == Some("div")
        && parent
            .element_children()
            .iter()
            .filter(|child| child.id != heading.id)
            .all(|child| child.node_name().as_deref() == Some("span"))
}

/// The page without what a reader never sees and conversion must never
/// leak: scripts (and the config blobs frameworks inline in them), styles,
/// `<noscript>`, templates, links and metas. A rendered document arrives
/// whole, so it can be classified first; this is what is then converted.
pub fn without_noise(html: &str) -> String {
    let document = Document::from(html);
    document
        .select("script, style, noscript, template, link, meta")
        .remove();
    document.html().to_string()
}

pub(crate) fn document_title(document: &Document) -> Option<String> {
    let title = document.select("head title").text();
    let title = title.split_whitespace().collect::<Vec<_>>().join(" ");
    (!title.is_empty()).then_some(title)
}

/// Visible text length with whitespace runs collapsed, so markup indentation
/// does not count as content.
fn text_len(text: &str) -> usize {
    text.split_whitespace().map(|word| word.len() + 1).sum()
}
