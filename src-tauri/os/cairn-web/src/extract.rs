use dom_smoothie::dom_query::{Document, NodeRef};
use dom_smoothie::Readability;

use crate::classify::{classify, PageKind};
use crate::Mode;

// WHY: measured sound extractions kept 10% to 93% of page text; Readability's failure on a Hacker News thread kept 0.7%.
const MIN_MAIN_SHARE: f64 = 0.05;

// WHY: matches Readability's char_threshold default as a fixed policy; the shortest sound extraction measured kept 1,461.
const MIN_MAIN_CHARS: usize = 500;

const HEADINGS: &str = "h1, h2, h3, h4, h5, h6";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub title: Option<String>,
    pub markdown: String,
    pub kept_percent: Option<u8>,
    pub kind: PageKind,
}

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
    let absolute_url = url.filter(|url| url.starts_with("http://") || url.starts_with("https://"));
    let article = Readability::with_document(document, absolute_url, None)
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

fn keep_headings(document: &Document) {
    for anchor in document.select(HEADINGS).select("a[href^='#']").nodes() {
        remove_keeping_children(anchor);
    }
    for heading in document.select(HEADINGS).nodes() {
        if wraps_only(heading) {
            heading.unwrap_node();
        }
    }
}

fn remove_keeping_children(element: &NodeRef) {
    match element.first_child() {
        Some(child) => child.unwrap_node(),
        None => element.remove_from_parent(),
    }
}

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

pub(crate) fn text_len(text: &str) -> usize {
    text.split_whitespace().map(|word| word.len() + 1).sum()
}
