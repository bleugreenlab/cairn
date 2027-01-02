use tantivy::schema::TantivyDocument;
use tantivy::snippet::SnippetGenerator;

use super::terms::Sought;
use crate::models::Excerpt;

const SNIPPET_SCAN_BYTES: usize = 32 * 1024;

pub(super) const SNIPPET_CHARS: usize = 150;

const SNIPPET_WINDOW_BYTES: usize = 4 * 1024;

const SNIPPET_SEARCH_BYTES: usize = 256 * 1024;

const QUOTE_LEAD_BYTES: usize = 48;

const QUOTE_WINDOW_BYTES: usize = 400;

pub(super) fn snippet_text(
    generator: &SnippetGenerator,
    doc: &TantivyDocument,
    body: &str,
    sought: &Sought,
) -> Excerpt {
    let quoted = first_found(body, &sought.quoted).map(|at| {
        window(
            body,
            at.saturating_sub(QUOTE_LEAD_BYTES),
            QUOTE_WINDOW_BYTES,
        )
    });
    let snippet = match quoted {
        Some(around) => generator.snippet(around),
        None if body.len() <= SNIPPET_SCAN_BYTES => generator.snippet_from_doc(doc),
        None => generator.snippet(match_window(body, &sought.words)),
    };
    if snippet.fragment().is_empty() {
        Excerpt::head(body, SNIPPET_CHARS)
    } else {
        Excerpt::of_fragment(body, snippet.fragment(), snippet.highlighted())
    }
}

fn match_window<'a>(body: &'a str, words: &[String]) -> &'a str {
    let at = first_found(body, words).unwrap_or(0);
    window(
        body,
        at.saturating_sub(SNIPPET_WINDOW_BYTES / 2),
        SNIPPET_WINDOW_BYTES,
    )
}

fn first_found(body: &str, sought: &[String]) -> Option<usize> {
    if sought.is_empty() {
        return None;
    }
    let mut searched = body.len().min(SNIPPET_SEARCH_BYTES);
    while !body.is_char_boundary(searched) {
        searched -= 1;
    }
    let folded = body[..searched].to_ascii_lowercase();
    sought
        .iter()
        .filter_map(|text| folded.find(text.as_str()))
        .min()
}

fn window(body: &str, mut start: usize, bytes: usize) -> &str {
    while !body.is_char_boundary(start) {
        start -= 1;
    }
    let mut end = (start + bytes).min(body.len());
    while !body.is_char_boundary(end) {
        end += 1;
    }
    &body[start..end]
}
