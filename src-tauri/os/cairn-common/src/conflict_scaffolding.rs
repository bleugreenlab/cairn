pub const JJ_CONFLICT_README: &str = "JJ-CONFLICT-README";
pub const JJ_CONFLICT_BASE_PREFIX: &str = ".jjconflict-base-";
pub const JJ_CONFLICT_SIDE_PREFIX: &str = ".jjconflict-side-";

pub fn is_conflict_scaffolding_entry(name: &str) -> bool {
    let name = name.trim_end_matches('/');
    name == JJ_CONFLICT_README
        || name.starts_with(JJ_CONFLICT_BASE_PREFIX)
        || name.starts_with(JJ_CONFLICT_SIDE_PREFIX)
}

pub fn conflict_scaffolding_in_root_listing(listing: &str) -> Vec<String> {
    listing
        .lines()
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .filter(|entry| is_conflict_scaffolding_entry(entry))
        .map(ToOwned::to_owned)
        .collect()
}

pub fn conflict_scaffolding_refusal(what: &str, commit: &str, entries: &[String]) -> String {
    format!(
        "this branch cannot be built on any machine: refusing to {what} commit {commit}: its tree carries jj conflict scaffolding ({}). \
         Exporting a conflict-flagged commit writes the destination side of every conflicted \
         file into the top-level tree with no markers, so this tree is not a resolved merge. \
         Commit a real resolution, then use `cairn:~/rebase` with `action:\"replay\"`; \
         `take-committed-tip` preserves the conflict flag and cannot clear this condition. \
         If a clean resolution commit cannot be authored, read `cairn:~/rebase` and preview \
         `action:\"rebuild\"` with the last clean source commit, its owner-attested original cut, \
         and the expected flagged tip. Only the owning isolated node may rebuild; source provenance \
         and the complete recovered delta must pass its loss checks. Otherwise an operator must recover the branch.",
        entries.join(", ")
    )
}

pub const CONFLICT_MARKER_PREFIXES: [&str; 4] = ["<<<<<<<", "|||||||", "=======", ">>>>>>>"];

// WHY: git's per-path `conflict-marker-size` attribute can raise marker length,
// and seven is its default and floor, so markers match seven or more.
pub const MIN_CONFLICT_MARKER_SIZE: usize = 7;

pub fn conflict_marker_prefix(line: &str) -> Option<&'static str> {
    let line = line.strip_suffix('\r').unwrap_or(line);
    let first = line.chars().next()?;
    let canonical = CONFLICT_MARKER_PREFIXES
        .into_iter()
        .find(|prefix| prefix.starts_with(first))?;
    let run = line
        .chars()
        .take_while(|character| *character == first)
        .count();
    if run < MIN_CONFLICT_MARKER_SIZE {
        return None;
    }
    let rest = &line[run..];
    (rest.is_empty() || rest.starts_with(' ')).then_some(canonical)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictMarkerHit {
    pub path: String,
    pub line: usize,
    pub marker: &'static str,
}

pub fn conflict_markers_in_content(path: &str, content: &[u8]) -> Vec<ConflictMarkerHit> {
    let Ok(text) = std::str::from_utf8(content) else {
        return Vec::new();
    };
    text.lines()
        .enumerate()
        .filter_map(|(index, line)| {
            conflict_marker_prefix(line).map(|marker| ConflictMarkerHit {
                path: path.to_string(),
                line: index + 1,
                marker,
            })
        })
        .collect()
}

fn render_marker_hits(hits: &[ConflictMarkerHit]) -> String {
    let mut by_path: Vec<(&str, Vec<&ConflictMarkerHit>)> = Vec::new();
    for hit in hits {
        match by_path.iter_mut().find(|(path, _)| *path == hit.path) {
            Some((_, entries)) => entries.push(hit),
            None => by_path.push((hit.path.as_str(), vec![hit])),
        }
    }
    by_path
        .into_iter()
        .map(|(path, entries)| {
            let lines = entries
                .iter()
                .map(|hit| format!("{}:{}", hit.line, hit.marker))
                .collect::<Vec<_>>()
                .join(", ");
            format!("  {path} — {lines}")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkerSource {
    ProposedContent,
    WorkingTree,
}

impl MarkerSource {
    fn disposition(self) -> &'static str {
        match self {
            Self::ProposedContent => {
                "Nothing was committed, and because an in-worktree write publishes a tree rather \
                 than touching your checkout, nothing was written to disk either — the markers \
                 exist only in this call. Send the content again with every marker line removed."
            }
            Self::WorkingTree => {
                "Nothing was committed and your working tree was left exactly as it is, so the \
                 resolution in progress is intact. Resolve every marker above — keep the content \
                 you want and delete the marker lines — then commit again."
            }
        }
    }
}

pub fn conflict_marker_refusal(
    what: &str,
    hits: &[ConflictMarkerHit],
    escape_key: &str,
    source: MarkerSource,
) -> String {
    let files = hits
        .iter()
        .map(|hit| hit.path.as_str())
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    format!(
        "Refusing to {what}: {} file(s) contain Git conflict markers, and conflict scaffolding \
         must never become durable history.\n{}\n{} If a marker is a deliberate literal example in \
         documentation or a test fixture, re-send this call with `{escape_key}` set to a short \
         reason and it will be recorded with the commit.",
        files,
        render_marker_hits(hits),
        source.disposition()
    )
}

pub fn conflict_marker_bypass_note(hits: &[ConflictMarkerHit], reason: &str) -> String {
    let files = hits
        .iter()
        .map(|hit| hit.path.as_str())
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    format!(
        "⚠️ Conflict-marker guard bypassed for {files} file(s) — reason: {reason}\n{}",
        render_marker_hits(hits)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFLICTED_ROOT: &str = ".jjconflict-base-0\n.jjconflict-side-0\n.jjconflict-side-1\nJJ-CONFLICT-README\nother.txt\nshared.txt\n";

    #[test]
    fn every_scaffolding_entry_of_a_real_conflicted_export_is_detected() {
        assert_eq!(
            conflict_scaffolding_in_root_listing(CONFLICTED_ROOT),
            vec![
                ".jjconflict-base-0",
                ".jjconflict-side-0",
                ".jjconflict-side-1",
                "JJ-CONFLICT-README",
            ]
        );
    }

    #[test]
    fn higher_numbered_and_slash_suffixed_sidecars_are_scaffolding() {
        assert!(is_conflict_scaffolding_entry(".jjconflict-base-12/"));
    }

    #[test]
    fn lookalike_paths_are_not_scaffolding() {
        assert!(!is_conflict_scaffolding_entry("jjconflict-side-0"));
        assert!(!is_conflict_scaffolding_entry(".jjconflict"));
        assert!(!is_conflict_scaffolding_entry("docs/JJ-CONFLICT-README"));
        assert!(!is_conflict_scaffolding_entry("JJ-CONFLICT-README.md"));
    }

    const DIFF3_CONFLICT: &str = "fn main() {\n<<<<<<< HEAD\n    ours();\n||||||| base\n    original();\n=======\n    theirs();\n>>>>>>> main\n}\n";

    #[test]
    fn every_marker_of_a_real_diff3_conflict_is_located() {
        let hits = conflict_markers_in_content("src/main.rs", DIFF3_CONFLICT.as_bytes());
        assert_eq!(
            hits.iter()
                .map(|hit| (hit.line, hit.marker))
                .collect::<Vec<_>>(),
            vec![
                (2, "<<<<<<<"),
                (4, "|||||||"),
                (6, "======="),
                (8, ">>>>>>>")
            ],
        );
        assert!(hits.iter().all(|hit| hit.path == "src/main.rs"));
    }

    #[test]
    fn a_partially_resolved_file_is_still_refused() {
        let hits = conflict_markers_in_content("a.rs", b"ours();\ntheirs();\n>>>>>>> main\n");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].line, 3);
    }

    const LONG_MARKER_CONFLICT: &str =
        "line1\n<<<<<<<<<<<< HEAD\nOURS\n============\nTHEIRS\n>>>>>>>>>>>> other\n";

    #[test]
    fn a_conflict_using_a_configured_larger_marker_size_is_caught() {
        let hits = conflict_markers_in_content("f.txt", LONG_MARKER_CONFLICT.as_bytes());
        assert_eq!(
            hits.iter()
                .map(|hit| (hit.line, hit.marker))
                .collect::<Vec<_>>(),
            vec![(2, "<<<<<<<"), (4, "======="), (6, ">>>>>>>")],
            "a 12-character marker is the same marker, reported under its canonical name"
        );
    }

    #[test]
    fn lookalike_lines_are_not_markers() {
        assert!(conflict_marker_prefix("======").is_none(), "6 chars");
        assert!(
            conflict_marker_prefix("  <<<<<<< HEAD").is_none(),
            "indented"
        );
        assert!(
            conflict_marker_prefix("=======x").is_none(),
            "a run must end at a space or the line's end"
        );
        assert!(conflict_marker_prefix("").is_none(), "empty line");
    }

    #[test]
    fn a_bare_marker_and_a_labelled_marker_both_count() {
        assert_eq!(conflict_marker_prefix("=======\r"), Some("======="));
    }

    #[test]
    fn binary_content_is_not_scanned() {
        let mut blob = vec![0x00, 0xff, 0xfe];
        blob.extend_from_slice(b"\n<<<<<<< HEAD\n");
        assert!(conflict_markers_in_content("logo.png", &blob).is_empty());
    }
}
