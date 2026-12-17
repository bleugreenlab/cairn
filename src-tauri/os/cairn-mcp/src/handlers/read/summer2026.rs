use std::collections::HashSet;
use std::sync::LazyLock;

use cairn_common::read::{NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};
use cairn_symbols::search_util::{order_grep_lines, render_grep_lines, GrepLine};

use crate::handlers::read::error_segment;
use crate::handlers::search::{self, GrepPayload};

pub(crate) fn grep_segment(
    uri: String,
    bytes: &[u8],
    label: &str,
    payload: &GrepPayload,
) -> ReadSegment {
    let lines = match search::collect_single_file_grep(bytes, label, payload) {
        Ok(lines) => lines,
        Err(error) => return error_segment(uri, error),
    };
    let output_mode = payload.output_mode.as_deref().unwrap_or("content");
    let show_line_numbers = payload.line_numbers.unwrap_or(true);
    let (before, after) = search::grep_context_window(payload);
    let context_requested = before > 0 || after > 0;
    let rendered = match output_mode {
        "content" => prefixed_rows(lines, show_line_numbers, context_requested),
        _ => render_grep_lines(
            lines,
            output_mode,
            show_line_numbers,
            false,
            context_requested,
        ),
    };
    let body = slice_output_lines(
        rendered,
        &payload.pattern,
        payload.offset.unwrap_or(0) as usize,
        payload.head_limit,
    );
    let (match_count, file_count) = body_counts(&body, output_mode, &payload.pattern);
    let mut meta = SegmentMeta::new(
        uri,
        SegmentKind::Grep,
        NaturalUnit::Match,
        cairn_common::read::BodyFormat::Matches,
    );
    meta.match_count = match_count;
    meta.file_count = (output_mode == "files_with_matches").then_some(file_count);
    ReadSegment::text(body, meta)
}

fn prefixed_rows(mut lines: Vec<GrepLine>, show_line_numbers: bool, context: bool) -> String {
    order_grep_lines(&mut lines);
    let mut rendered: Vec<String> = Vec::with_capacity(lines.len());
    let mut previous: Option<(&str, u64)> = None;
    for line in &lines {
        if context
            && previous
                .is_some_and(|(path, number)| path != line.path || line.line_number > number + 1)
        {
            rendered.push("--".to_string());
        }
        let sep = if line.is_match { ':' } else { '-' };
        let (path, text) = (line.path.as_str(), line.text.as_str());
        rendered.push(
            match (
                path.is_empty(),
                show_line_numbers.then_some(line.line_number),
            ) {
                (true, Some(n)) => format!("{n}{sep}{text}"),
                (true, None) => text.to_string(),
                (false, Some(n)) => format!("{path}:{n}{sep}{text}"),
                (false, None) => format!("{path}{sep}{text}"),
            },
        );
        previous = Some((path, line.line_number));
    }
    rendered.join("\n")
}

fn slice_output_lines(
    output: String,
    pattern: &str,
    offset: usize,
    head_limit: Option<u32>,
) -> String {
    if output.is_empty() {
        return search::grep_no_matches_body(pattern, None);
    }
    let lines: Vec<&str> = output.lines().collect();
    if offset >= lines.len() {
        return String::new();
    }
    let rest = &lines[offset..];
    let kept = match head_limit {
        Some(limit) => &rest[..rest.len().min(limit as usize)],
        None => rest,
    };
    kept.join("\n")
}

// WHY: frozen to reproduce archived bytes; the era's count regexes are kept
// exactly, misreadings included, and must not be fixed.
fn body_counts(body: &str, output_mode: &str, pattern: &str) -> (Option<usize>, usize) {
    if body == search::grep_no_matches_body(pattern, None) {
        return match output_mode {
            "files_with_matches" => (None, 0),
            _ => (Some(0), 0),
        };
    }
    match output_mode {
        "files_with_matches" => (None, body.lines().filter(|line| !line.is_empty()).count()),
        "count" => {
            let (mut matches, mut files) = (0usize, 0usize);
            for line in body.lines() {
                let Some((_, tally)) = line.rsplit_once(':') else {
                    continue;
                };
                let Ok(tally) = tally.parse::<usize>() else {
                    continue;
                };
                matches += tally;
                files += 1;
            }
            (Some(matches), files)
        }
        _ => {
            let (matches, files) = content_counts(body);
            (Some(matches), files)
        }
    }
}

fn content_counts(body: &str) -> (usize, usize) {
    static MATCH_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"^(.*?):\d+:").unwrap());
    static CONTEXT_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"^(.*?):\d+-").unwrap());
    static BARE_MATCH_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"^\d+:").unwrap());

    let mut matches = 0usize;
    let mut files: HashSet<&str> = HashSet::new();
    for line in body.lines() {
        if line == "--" {
            continue;
        }
        if let Some(caps) = MATCH_RE.captures(line) {
            matches += 1;
            files.insert(caps.get(1).map_or("", |m| m.as_str()));
        } else if BARE_MATCH_RE.is_match(line) {
            matches += 1;
        } else if let Some(caps) = CONTEXT_RE.captures(line) {
            files.insert(caps.get(1).map_or("", |m| m.as_str()));
        }
    }
    (matches, files.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(pattern: &str, head_limit: Option<u32>, context: Option<u32>) -> GrepPayload {
        GrepPayload {
            pattern: pattern.to_string(),
            path: None,
            glob: None,
            file_type: None,
            output_mode: Some("content".to_string()),
            context,
            after_context: None,
            before_context: None,
            context_alias: None,
            case_insensitive: None,
            line_numbers: None,
            head_limit,
            offset: None,
            multiline: None,
            line_window: None,
            only_matching: None,
            exclude: None,
            lines_unaddressable: false,
            whole_lines: false,
        }
    }

    #[test]
    fn no_match_is_the_no_matches_message_counted_as_zero() {
        let segment = grep_segment(
            "file:f.txt?grep=absent".into(),
            b"nothing here\n",
            "f.txt",
            &payload("absent", None, None),
        );
        assert_eq!(segment.body, "No matches found for pattern 'absent'");
        assert_eq!(segment.meta.match_count, Some(0));
    }
}
