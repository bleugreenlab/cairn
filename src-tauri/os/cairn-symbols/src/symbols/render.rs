use std::collections::BTreeSet;
use std::path::Path;

use super::walk::{read_text, SourceAccess};
use crate::search_util::{order_grep_lines, render_grep_lines, GrepLine};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Rendered {
    pub body: String,
    pub(crate) suffix: Option<String>,
    pub matches: usize,
    pub files: usize,
    pub lines: Vec<GrepLine>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocationHit {
    pub(crate) path: String,
    pub(crate) line: u32,
    pub(crate) snippet: String,
}

impl Rendered {
    pub(crate) fn message(body: impl Into<String>) -> Self {
        Self {
            body: body.into(),
            suffix: None,
            matches: 0,
            files: 0,
            lines: Vec::new(),
        }
    }

    pub fn did_not_run(&self) -> bool {
        self.matches == 0 && self.suffix.is_none()
    }

    pub(crate) fn counted(body: impl Into<String>, matches: usize, files: usize) -> Self {
        Self {
            body: body.into(),
            suffix: None,
            matches,
            files,
            lines: Vec::new(),
        }
    }
}

pub(crate) fn render_locations(hits: &[LocationHit]) -> Rendered {
    render_grep(hits.iter().map(match_line).collect(), false)
}

fn match_line(hit: &LocationHit) -> GrepLine {
    GrepLine {
        path: hit.path.clone(),
        line_number: hit.line as u64,
        is_match: true,
        text: hit.snippet.clone(),
    }
}

fn render_grep(mut lines: Vec<GrepLine>, context_requested: bool) -> Rendered {
    order_grep_lines(&mut lines);
    let matches = lines.iter().filter(|line| line.is_match).count();
    if matches == 0 {
        return Rendered {
            body: "no results".to_string(),
            suffix: Some("0 matches".to_string()),
            matches: 0,
            files: 0,
            lines: Vec::new(),
        };
    }
    let files = lines
        .iter()
        .filter(|line| line.is_match)
        .map(|line| line.path.as_str())
        .collect::<BTreeSet<_>>()
        .len();
    let suffix = if files > 1 {
        format!("{matches} matches in {files} files")
    } else {
        format!("{matches} matches")
    };
    Rendered {
        body: render_grep_lines(lines.clone(), "content", true, false, context_requested),
        suffix: Some(suffix),
        matches,
        files,
        lines,
    }
}

pub(crate) fn render_locations_with_text_context(
    sources: &std::collections::HashMap<&str, &str>,
    hits: &[LocationHit],
    before: usize,
    after: usize,
) -> Rendered {
    render_locations_with_source(hits, before, after, |path| sources.get(path).copied())
}

pub(crate) fn render_locations_with_context(
    root: &Path,
    hits: &[LocationHit],
    before: usize,
    after: usize,
    access: &dyn SourceAccess,
) -> Rendered {
    render_locations_with_source(hits, before, after, |path| {
        read_text(access, &root.join(path)).ok()
    })
}

fn render_locations_with_source<S: AsRef<str>>(
    hits: &[LocationHit],
    before: usize,
    after: usize,
    mut source: impl FnMut(&str) -> Option<S>,
) -> Rendered {
    let mut groups: Vec<(String, Vec<&LocationHit>)> = Vec::new();
    for hit in hits {
        match groups.last_mut() {
            Some((path, group)) if *path == hit.path => group.push(hit),
            _ => groups.push((hit.path.clone(), vec![hit])),
        }
    }

    let mut lines: Vec<GrepLine> = Vec::new();
    for (path, group) in &groups {
        let Some(src) = source(path) else {
            lines.extend(group.iter().copied().map(match_line));
            continue;
        };
        let src_lines: Vec<&str> = src.as_ref().lines().collect();
        let total = src_lines.len();
        let match_lines: BTreeSet<usize> = group.iter().map(|h| h.line as usize).collect();
        for hit in group {
            let at = hit.line as usize;
            let start = at.saturating_sub(before).max(1);
            let end = (at + after).min(total);
            if at > total || start > end {
                lines.push(match_line(hit));
                continue;
            }
            for number in start..=end {
                lines.push(GrepLine {
                    path: path.clone(),
                    line_number: number as u64,
                    is_match: match_lines.contains(&number),
                    text: src_lines.get(number - 1).copied().unwrap_or("").to_string(),
                });
            }
        }
    }

    render_grep(lines, before > 0 || after > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(path: &str, line: u32, snippet: &str) -> LocationHit {
        LocationHit {
            path: path.to_string(),
            line,
            snippet: snippet.to_string(),
        }
    }

    #[test]
    fn renders_single_file_locations() {
        let hits = vec![
            hit("src/lib.rs", 10, "fn target() {"),
            hit("src/lib.rs", 42, "target();"),
        ];
        let r = render_locations(&hits);
        assert_eq!(r.suffix.as_deref(), Some("2 matches"));
        assert_eq!((r.matches, r.files), (2, 1));
        assert_eq!(r.body, "src/lib.rs\n10:fn target() {\n42:target();");
    }

    #[test]
    fn counts_survive_paths_that_look_like_rows_or_separators() {
        let hits = vec![hit("1:odd.rs", 3, "hit"), hit("--", 4, "hit")];
        let r = render_locations(&hits);
        assert_eq!(
            (r.matches, r.files),
            (2, 2),
            "`1:odd.rs` renders a heading like a match row and `--` one like a group separator, so counts come from hits, not the body"
        );
        assert_eq!(r.suffix.as_deref(), Some("2 matches in 2 files"));
    }

    #[test]
    fn renders_multi_file_suffix() {
        let hits = vec![
            hit("a.rs", 1, "x"),
            hit("b.rs", 2, "y"),
            hit("a.rs", 3, "z"),
        ];
        let r = render_locations(&hits);
        assert_eq!(r.suffix.as_deref(), Some("3 matches in 2 files"));
    }

    #[test]
    fn empty_renders_zero_matches() {
        let r = render_locations(&[]);
        assert_eq!(r.suffix.as_deref(), Some("0 matches"));
        assert_eq!(r.body, "no results");
    }

    #[test]
    fn context_renders_match_and_surrounding_lines() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("a.rs"),
            "line one\nline two\nMATCH here\nline four\nline five\n",
        )
        .unwrap();
        let hits = vec![hit("a.rs", 3, "MATCH here")];
        let r = render_locations_with_context(
            dir.path(),
            &hits,
            1,
            1,
            &crate::symbols::walk::Unguarded,
        );
        assert_eq!(r.body, "a.rs\n2-line two\n3:MATCH here\n4-line four");
        assert_eq!(r.suffix.as_deref(), Some("1 matches"));
    }

    #[test]
    fn noncontiguous_hits_get_separator() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.rs"), "a\nb\nM1\nd\ne\nf\ng\nM2\ni\n").unwrap();
        let hits = vec![hit("a.rs", 3, "M1"), hit("a.rs", 8, "M2")];
        let r = render_locations_with_context(
            dir.path(),
            &hits,
            1,
            1,
            &crate::symbols::walk::Unguarded,
        );
        assert!(r.body.contains("\n--\n"), "body: {}", r.body);
        assert_eq!(r.body.matches("a.rs").count(), 1, "body: {}", r.body);
        assert!(r.body.contains("\n3:M1"));
        assert!(r.body.contains("\n8:M2"));
    }

    #[test]
    fn touching_windows_merge_without_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.rs"), "a\nM1\nc\nM2\ne\n").unwrap();
        let hits = vec![hit("a.rs", 2, "M1"), hit("a.rs", 4, "M2")];
        let r = render_locations_with_context(
            dir.path(),
            &hits,
            1,
            1,
            &crate::symbols::walk::Unguarded,
        );
        assert!(!r.body.contains("--"), "body: {}", r.body);
        assert_eq!(r.body.matches("3-c").count(), 1);
    }

    #[test]
    fn context_empty_hits_render_no_results() {
        let dir = tempfile::tempdir().unwrap();
        let r =
            render_locations_with_context(dir.path(), &[], 1, 1, &crate::symbols::walk::Unguarded);
        assert_eq!(r.body, "no results");
        assert_eq!(r.suffix.as_deref(), Some("0 matches"));
    }

    #[test]
    fn missing_file_falls_back_to_snippet_rows() {
        let dir = tempfile::tempdir().unwrap();
        let hits = vec![hit("gone.rs", 5, "snippet text")];
        let r = render_locations_with_context(
            dir.path(),
            &hits,
            2,
            2,
            &crate::symbols::walk::Unguarded,
        );
        assert_eq!(r.body, "gone.rs\n5:snippet text");
        assert_eq!(r.suffix.as_deref(), Some("1 matches"));
    }
}
