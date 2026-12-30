use cairn_common::token_meter::TokenMeter;
use regex::Regex;
use std::sync::OnceLock;

pub use cairn_domain::ReadSegmentTokens;

// WHY: must agree with the frontend normalizeToolName on which tool names are reads.
pub fn is_read_tool(name: &str) -> bool {
    let base = name.rsplit("__").next().unwrap_or(name);
    base.eq_ignore_ascii_case("read")
}

pub fn extract_paths(input: &serde_json::Value) -> Vec<String> {
    cairn_common::call_shape::shaped("read", input)
        .get("paths")
        .and_then(|p| p.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn header_suffix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    // WHY: the read composer writes an en dash (U+2013) in "lines A–B", so the header pattern must match it.
    RE.get_or_init(|| {
        Regex::new(
            r" \[(?:lines \d+\u{2013}\d+ of \d+|\d+ matches(?: in \d+ files)?|\d+ files|truncated)\]$",
        )
        .expect("header suffix regex compiles")
    })
}

fn strip_header_suffix(target: &str) -> String {
    header_suffix_re().replace(target, "").into_owned()
}

fn header_inner(line: &str) -> Option<&str> {
    let inner = line.strip_prefix("=== ")?.strip_suffix(" ===")?;
    if inner.is_empty() {
        None
    } else {
        Some(inner)
    }
}

fn header_matches_target(inner: &str, target: &str) -> bool {
    inner == target || inner.starts_with(&format!("{target} ["))
}

fn is_uri_shaped(inner: &str) -> bool {
    const SCHEMES: [&str; 5] = ["cairn://", "cairn:~", "file:", "http://", "https://"];
    let stripped = strip_header_suffix(inner);
    SCHEMES.iter().any(|scheme| stripped.starts_with(scheme))
}

fn is_frame_header(inner: &str, expected: &[String]) -> bool {
    expected
        .iter()
        .any(|target| header_matches_target(inner, target))
        || is_uri_shaped(inner)
}

fn is_framed(output: &str, expected: &[String]) -> bool {
    output
        .lines()
        .find(|line| !line.trim().is_empty())
        .and_then(header_inner)
        .map(|inner| is_frame_header(inner, expected))
        .unwrap_or(false)
}

fn split_framed_sections(output: &str, expected: &[String]) -> Vec<(String, String)> {
    let mut sections: Vec<(String, Vec<String>)> = Vec::new();
    let mut current: Option<String> = None;
    let mut body: Vec<String> = Vec::new();

    for line in output.split('\n') {
        if let Some(inner) = header_inner(line) {
            if is_frame_header(inner, expected) {
                if let Some(header) = current.take() {
                    sections.push((header, std::mem::take(&mut body)));
                }
                current = Some(inner.to_string());
                continue;
            }
        }
        if current.is_some() {
            body.push(line.to_string());
        }
    }
    if let Some(header) = current.take() {
        sections.push((header, std::mem::take(&mut body)));
    }

    sections
        .into_iter()
        .map(|(header, mut lines)| {
            while lines.last().map(|l| is_batch_truncated(l)).unwrap_or(false) {
                lines.pop();
            }
            (header, lines.join("\n"))
        })
        .collect()
}

fn is_batch_truncated(line: &str) -> bool {
    line.starts_with("--- batch truncated: ") && line.ends_with(" ---")
}

fn image_reference_line_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?m)^!\[.*\]\(([^)\s]+)\)$").expect("image reference regex compiles")
    })
}

fn stored_image_uri(body: &str) -> Option<String> {
    image_reference_line_re()
        .captures_iter(body)
        .map(|caps| caps[1].to_string())
        .find(|uri| {
            matches!(
                cairn_uri::parse_uri(uri),
                Some(cairn_uri::CairnResource::ProjectImage { .. })
            )
        })
}

// WHY: mirrors the frontend extractOutput; an MCP text-array body is unwrapped the same way on both sides.
fn extract_output(result: &str) -> String {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(result) {
        if let Some(arr) = value.as_array() {
            let has_mcp = arr.iter().any(|item| item.get("type").is_some());
            if has_mcp {
                return arr
                    .iter()
                    .filter(|item| item.get("type").and_then(|t| t.as_str()) == Some("text"))
                    .filter_map(|item| item.get("text").and_then(|t| t.as_str()))
                    .collect::<Vec<_>>()
                    .join("\n");
            }
        }
    }
    result.to_string()
}

pub fn read_segment_tokens(
    result_body: &str,
    expected: &[String],
    meter: &dyn TokenMeter,
) -> Vec<ReadSegmentTokens> {
    let output = extract_output(result_body);
    let output = cairn_common::run_contract::without_call_line(&output);
    let whole = || {
        vec![ReadSegmentTokens {
            target: expected.first().cloned().unwrap_or_default(),
            tokens: i64::from(meter.count(&output)),
            image_uri: stored_image_uri(&output),
        }]
    };
    if !is_framed(&output, expected) {
        return whole();
    }

    let sections = split_framed_sections(&output, expected);
    if sections.is_empty() {
        return whole();
    }

    let positional = !expected.is_empty() && sections.len() == expected.len();
    sections
        .into_iter()
        .enumerate()
        .map(|(index, (header, body))| {
            let target = if positional {
                expected[index].clone()
            } else {
                expected
                    .iter()
                    .find(|target| header_matches_target(&header, target))
                    .cloned()
                    .unwrap_or_else(|| strip_header_suffix(&header))
            };
            ReadSegmentTokens {
                target,
                tokens: i64::from(meter.count(&body)),
                image_uri: stored_image_uri(&body),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_read_tool_matches_unified_read_and_mcp_prefix() {
        assert!(is_read_tool("Read"));
    }

    #[test]
    fn divergent_resource_header_maps_to_input_path_positionally() {
        let body = "=== file:a.rs [lines 1\u{2013}2 of 2] ===\nfn a() {}\n=== cairn:~/issues?limit=2 [2 of 9 issues] ===\nissue list here";
        let segs = read_segment_tokens(
            body,
            &["file:a.rs".into(), "cairn://p/RB/issues?limit=2".into()],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        assert_eq!(segs.len(), 2);
        assert_eq!(segs[0].target, "file:a.rs");
        assert_eq!(segs[1].target, "cairn://p/RB/issues?limit=2");
        assert!(segs[1].tokens > 0);
    }

    #[test]
    fn unframed_single_read_with_internal_uri_line_stays_whole() {
        let body = "intro line\n=== file:other.rs ===\nmore content";
        let segs = read_segment_tokens(
            body,
            &["file:a.rs".into()],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].target, "file:a.rs");
        let whole = read_segment_tokens(
            "intro line\nmore content",
            &["file:a.rs".into()],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        assert!(segs[0].tokens >= whole[0].tokens);
    }

    #[test]
    fn the_call_line_is_charged_to_no_target() {
        let body = "=== file:a.rs ===\nbody";
        let count = |body: &str| {
            read_segment_tokens(
                body,
                &["file:a.rs".into()],
                &crate::token_meters::O200K_TOKEN_METER,
            )[0]
            .tokens
        };
        assert_eq!(
            count(&format!("{body}\n\nCall cairn:~/calls/12.")),
            count(body)
        );
    }

    #[test]
    fn empty_body_yields_zero_token_segment() {
        let segs = read_segment_tokens(
            "",
            &["file:a.rs".into()],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].target, "file:a.rs");
        assert_eq!(segs[0].tokens, 0);
    }

    #[test]
    fn no_expected_targets_still_splits_on_headers() {
        let segs = read_segment_tokens(
            "=== file:a.rs ===\nbody\n=== file:b.rs ===\nmore",
            &[],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        assert_eq!(segs.len(), 2);
    }

    #[test]
    fn unexpected_header_line_in_content_is_not_a_boundary() {
        let body = "=== file:a.rs ===\nprefix\n=== not a target ===\nsuffix";
        let segs = read_segment_tokens(
            body,
            &["file:a.rs".into()],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].target, "file:a.rs");
    }

    const STORED: &str =
        "cairn://p/cairn/images/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    #[test]
    fn image_reference_is_lifted_onto_the_segment_that_read_it() {
        let body =
            format!("=== file:a.rs ===\nfn a() {{}}\n=== file:plot.png ===\n![plot.png]({STORED})");
        let segs = read_segment_tokens(
            &body,
            &["file:a.rs".into(), "file:plot.png".into()],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        assert_eq!(segs.len(), 2);
        assert_eq!(segs[0].image_uri, None);
        assert_eq!(segs[1].image_uri.as_deref(), Some(STORED));
    }

    #[test]
    fn each_image_in_a_batch_keeps_its_own_reference() {
        let stored = [
            "cairn://p/cairn/7/images/1",
            "cairn://p/cairn/t/ui/images/2",
            "cairn://p/cairn/images/3",
        ];
        let paths = ["cairn:~/scratch/a.png", "file:shot[1].png", "file:c.png"].map(String::from);
        let body = paths
            .iter()
            .zip(stored)
            .map(|(path, uri)| {
                let label = path.rsplit(['/', ':']).next().unwrap();
                format!("=== {path} ===\n![{label}]({uri})")
            })
            .collect::<Vec<_>>()
            .join("\n");
        let segs = read_segment_tokens(&body, &paths, &crate::token_meters::O200K_TOKEN_METER);
        let lifted: Vec<_> = segs
            .iter()
            .map(|seg| seg.image_uri.as_deref().unwrap())
            .collect();
        assert_eq!(lifted, stored);
    }

    #[test]
    fn unframed_single_image_read_carries_its_reference() {
        let segs = read_segment_tokens(
            &format!("![fig.png]({STORED})"),
            &["file:fig.png".into()],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].image_uri.as_deref(), Some(STORED));
    }

    #[test]
    fn a_markdown_image_in_file_content_is_not_a_durable_reference() {
        let body =
            "=== file:README.md ===\n![logo](docs/logo.png)\n![remote](https://example.com/x.png)";
        let segs = read_segment_tokens(
            body,
            &["file:README.md".into()],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        assert_eq!(segs[0].image_uri, None);
    }

    #[test]
    fn trailing_batch_truncated_marker_is_dropped() {
        let body = "=== file:a.rs ===\nbody\n--- batch truncated: too big ---";
        let with = read_segment_tokens(
            body,
            &["file:a.rs".into()],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        let without = read_segment_tokens(
            "=== file:a.rs ===\nbody",
            &["file:a.rs".into()],
            &crate::token_meters::O200K_TOKEN_METER,
        );
        assert_eq!(with[0].tokens, without[0].tokens);
    }
}
