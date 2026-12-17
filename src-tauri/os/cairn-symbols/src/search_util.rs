use std::path::{Path, PathBuf};

pub fn path_within_any(full_path: &Path, dirs: &[PathBuf]) -> bool {
    if dirs.is_empty() {
        return false;
    }
    let resolved = if full_path.exists() {
        full_path.canonicalize().ok()
    } else {
        full_path
            .ancestors()
            .find(|ancestor| ancestor.exists())
            .and_then(|ancestor| ancestor.canonicalize().ok())
    };
    let Some(resolved) = resolved else {
        return false;
    };
    dirs.iter().any(|dir| {
        let dir_canon = dir.canonicalize().unwrap_or_else(|_| dir.clone());
        resolved.starts_with(&dir_canon)
    })
}

pub fn build_glob_matcher(pattern: &str) -> Result<globset::GlobSet, String> {
    // WHY: literal_separator(false) lets * cross /, matching the ripgrep grep handler and the warm index.
    let glob = globset::GlobBuilder::new(pattern)
        .literal_separator(false)
        .build()
        .map_err(|e| format!("Invalid glob pattern '{}': {}", pattern, e))?;
    globset::GlobSetBuilder::new()
        .add(glob)
        .build()
        .map_err(|e| format!("Failed to build glob matcher: {}", e))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrepLine {
    pub path: String,
    pub line_number: u64,
    pub is_match: bool,
    pub text: String,
}

pub fn order_grep_lines(lines: &mut Vec<GrepLine>) {
    lines.sort_by(|left, right| {
        left.path
            .cmp(&right.path)
            .then_with(|| left.line_number.cmp(&right.line_number))
            .then_with(|| right.is_match.cmp(&left.is_match))
    });
    lines.dedup_by(|later, earlier| {
        later.path == earlier.path && later.line_number == earlier.line_number
    });
}

pub fn render_grep_lines(
    lines: Vec<GrepLine>,
    output_mode: &str,
    show_line_numbers: bool,
    native_output: bool,
    context_requested: bool,
) -> String {
    render_grep_rows(
        lines,
        output_mode,
        show_line_numbers,
        native_output,
        context_requested,
    )
    .0
}

pub fn render_grep_rows(
    mut lines: Vec<GrepLine>,
    output_mode: &str,
    show_line_numbers: bool,
    native_output: bool,
    context_requested: bool,
) -> (String, Vec<usize>) {
    order_grep_lines(&mut lines);

    let (rows, units): (Vec<String>, Vec<bool>) = match output_mode {
        "files_with_matches" => {
            let mut paths: Vec<&str> = lines
                .iter()
                .filter(|line| line.is_match)
                .map(|line| line.path.as_str())
                .collect();
            paths.dedup();
            paths
                .into_iter()
                .map(|path| (path.to_string(), true))
                .unzip()
        }
        "count" => {
            let mut counts: Vec<(&str, usize)> = Vec::new();
            for line in lines.iter().filter(|line| line.is_match) {
                match counts.last_mut() {
                    Some((path, count)) if *path == line.path => *count += 1,
                    _ => counts.push((line.path.as_str(), 1)),
                }
            }
            counts
                .into_iter()
                .map(|(path, count)| {
                    let row = if path.is_empty() {
                        count.to_string()
                    } else {
                        format!("{path}:{count}")
                    };
                    (row, true)
                })
                .unzip()
        }
        _ => {
            // WHY: native_output is returned as piped ripgrep's own output to a translated shell search, so it keeps per-row path prefixes.
            let heading_style = !native_output;
            let mut rendered: Vec<String> = Vec::with_capacity(lines.len() + 2);
            let mut units: Vec<bool> = Vec::with_capacity(lines.len() + 2);
            let mut previous: Option<(&str, u64)> = None;
            for line in &lines {
                let headed = heading_style && !line.path.is_empty();
                if headed && previous.is_none_or(|(path, _)| path != line.path) {
                    if !rendered.is_empty() {
                        rendered.push(String::new());
                        units.push(false);
                    }
                    rendered.push(line.path.clone());
                    units.push(false);
                } else if context_requested
                    && previous.is_some_and(|(path, number)| {
                        path != line.path || line.line_number > number + 1
                    })
                {
                    rendered.push("--".to_string());
                    units.push(false);
                }
                let separator = if line.is_match { ':' } else { '-' };
                rendered.push(format_grep_line(
                    if headed { "" } else { line.path.as_str() },
                    show_line_numbers.then_some(line.line_number),
                    separator,
                    &line.text,
                    native_output,
                ));
                units.push(line.is_match);
                previous = Some((line.path.as_str(), line.line_number));
            }
            (rendered, units)
        }
    };

    let mut ends = Vec::new();
    let mut lines_so_far = 0;
    for (row, unit) in rows.iter().zip(units) {
        lines_so_far += row.matches('\n').count() + 1;
        if unit {
            ends.push(lines_so_far);
        }
    }
    (rows.join("\n"), ends)
}

fn format_grep_line(
    relative: &str,
    line_number: Option<u64>,
    sep: char,
    text: &str,
    native_output: bool,
) -> String {
    if native_output && sep == '-' {
        return match (relative.is_empty(), line_number) {
            (true, Some(n)) => format!("{n}-{text}"),
            (true, None) => text.to_string(),
            (false, Some(n)) => format!("{relative}-{n}-{text}"),
            (false, None) => format!("{relative}-{text}"),
        };
    }
    match (relative.is_empty(), line_number) {
        (true, Some(n)) => format!("{n}{sep}{text}"),
        (true, None) => text.to_string(),
        (false, Some(n)) => format!("{relative}:{n}{sep}{text}"),
        (false, None) => format!("{relative}{sep}{text}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn line(path: &str, number: u64, is_match: bool, text: &str) -> GrepLine {
        GrepLine {
            path: path.to_string(),
            line_number: number,
            is_match,
            text: text.to_string(),
        }
    }

    #[test]
    fn overlapping_context_windows_emit_each_line_once() {
        let lines = vec![
            line("a.rs", 1, false, "one"),
            line("a.rs", 2, false, "two"),
            line("a.rs", 3, true, "MATCH"),
            line("a.rs", 4, false, "four"),
            line("a.rs", 5, false, "five"),
            line("a.rs", 4, false, "four"),
            line("a.rs", 5, false, "five"),
            line("a.rs", 6, true, "MATCH"),
            line("a.rs", 7, false, "seven"),
            line("a.rs", 8, false, "eight"),
        ];
        assert_eq!(
            render_grep_lines(lines, "content", true, false, true),
            "a.rs\n1-one\n2-two\n3:MATCH\n4-four\n5-five\n6:MATCH\n7-seven\n8-eight"
        );
    }

    #[test]
    fn a_match_inside_another_matchs_context_renders_as_a_match() {
        let lines = vec![
            line("a.rs", 1, true, "MATCH one"),
            line("a.rs", 2, false, "MATCH two"),
            line("a.rs", 1, false, "MATCH one"),
            line("a.rs", 2, true, "MATCH two"),
        ];
        assert_eq!(
            render_grep_lines(lines, "content", true, false, true),
            "a.rs\n1:MATCH one\n2:MATCH two"
        );
    }

    #[test]
    fn a_path_appears_once_per_file_group_with_gaps_separated_inside_it() {
        let lines = vec![
            line("a.rs", 5, true, "first"),
            line("a.rs", 6, false, "adjacent"),
            line("a.rs", 20, true, "second"),
            line("b.rs", 1, true, "third"),
        ];
        assert_eq!(
            render_grep_lines(lines.clone(), "content", true, false, true),
            "a.rs\n5:first\n6-adjacent\n--\n20:second\n\nb.rs\n1:third"
        );
        assert_eq!(
            render_grep_lines(lines, "content", true, false, false),
            "a.rs\n5:first\n6-adjacent\n20:second\n\nb.rs\n1:third"
        );
    }

    #[test]
    fn native_output_keeps_ripgrep_path_prefixes_and_separators() {
        let lines = vec![
            line("src/a.txt", 3, false, "before"),
            line("src/a.txt", 4, true, "match"),
            line("src/b.txt", 1, true, "other"),
        ];
        assert_eq!(
            render_grep_lines(lines.clone(), "content", true, true, true),
            "src/a.txt-3-before\nsrc/a.txt:4:match\n--\nsrc/b.txt:1:other",
            "a translated shell search returns this body as piped ripgrep's own output"
        );
        let lines = vec![
            line("src/a.txt", 3, false, "before"),
            line("src/a.txt", 4, true, "match"),
        ];
        assert_eq!(
            render_grep_lines(lines, "content", false, true, true),
            "src/a.txt-before\nsrc/a.txt:match"
        );
    }

    #[test]
    fn projections_order_by_path_and_ignore_context_lines() {
        let lines = vec![
            line("b.rs", 9, true, "x"),
            line("a.rs", 2, true, "x"),
            line("b.rs", 1, true, "x"),
            line("b.rs", 2, false, "context does not count"),
        ];
        assert_eq!(
            render_grep_lines(lines.clone(), "files_with_matches", true, false, false),
            "a.rs\nb.rs"
        );
        assert_eq!(
            render_grep_lines(lines, "count", true, false, false),
            "a.rs:1\nb.rs:2"
        );
    }

    #[test]
    fn an_in_memory_body_renders_without_a_path_prefix() {
        let lines = vec![
            GrepLine {
                path: String::new(),
                line_number: 2,
                is_match: true,
                text: "needle".to_string(),
            },
            GrepLine {
                path: String::new(),
                line_number: 3,
                is_match: false,
                text: "after".to_string(),
            },
        ];
        assert_eq!(
            render_grep_lines(lines, "content", true, false, true),
            "2:needle\n3-after"
        );
    }

    #[test]
    fn path_within_any_matches_only_listed_subtrees() {
        let temp = tempdir().unwrap();
        let secrets = temp.path().join("secrets");
        std::fs::create_dir_all(&secrets).unwrap();
        std::fs::write(secrets.join("creds"), "x").unwrap();
        let public = temp.path().join("public.txt");
        std::fs::write(&public, "y").unwrap();

        let dirs = vec![secrets.clone()];
        assert!(path_within_any(&secrets.join("creds"), &dirs));
        assert!(!path_within_any(&public, &dirs));
        assert!(path_within_any(&secrets.join("new/deep"), &dirs));
        assert!(!path_within_any(&public, &[]));
    }
}
