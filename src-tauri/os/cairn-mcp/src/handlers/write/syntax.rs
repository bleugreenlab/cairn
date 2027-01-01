use std::collections::{HashMap, HashSet};
use std::path::Path;

use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::ChangeMode;
use cairn_core::internal::callback::write_report::{AppliedChange, IndexedChange};
use cairn_symbols::symbols::syntax::{introduced_errors, is_checked};

use super::file_mutations::{logical_paths_for_changes, snapshot_text};
use super::logical_snapshot::LogicalSnapshot;

pub(super) type Baselines = HashMap<String, Option<String>>;

pub(super) fn baselines(changes: &[ChangeItem], start: &LogicalSnapshot) -> Baselines {
    let mut baselines = Baselines::new();
    for (index, item) in changes.iter().enumerate() {
        if !matches!(
            item.mode,
            ChangeMode::Create
                | ChangeMode::Replace
                | ChangeMode::Append
                | ChangeMode::Patch
                | ChangeMode::UnifiedPatch
        ) {
            continue;
        }
        let paths =
            logical_paths_for_changes(Path::new(""), &[IndexedChange { index, item }], false);
        for path in paths.unwrap_or_default() {
            let target = format!("file:{path}");
            let before = snapshot_text(start, &target);
            if is_checked(Path::new(&path), before.map_or(0, str::len)) {
                baselines
                    .entry(target)
                    .or_insert_with(|| before.map(str::to_owned));
            }
        }
    }
    baselines
}

pub(super) fn note_introduced_errors(
    applied: &mut [AppliedChange],
    baselines: &Baselines,
    end: &LogicalSnapshot,
) {
    let mut seen = HashSet::new();
    for item in applied.iter_mut().rev() {
        if item.kind != "file" || !seen.insert(item.target.clone()) {
            continue;
        }
        if !matches!(
            item.mode.as_str(),
            "create" | "replace" | "append" | "patch" | "unified_patch"
        ) {
            continue;
        }
        let (Some(before), Some(after)) = (
            baselines.get(&item.target),
            snapshot_text(end, &item.target),
        ) else {
            continue;
        };
        if before.as_deref() == Some(after) {
            continue;
        }
        let path = item.target.strip_prefix("file:").unwrap_or(&item.target);
        for error in introduced_errors(Path::new(path), before.as_deref(), after) {
            item.summary.push_str(&format!(
                "\nSyntax warning ({}:{}): {}",
                error.line, error.column, error.description
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_files_that_can_warn_keep_their_starting_text() {
        let large = "x".repeat(cairn_symbols::symbols::syntax::MAX_SOURCE_BYTES + 1);
        let start: LogicalSnapshot = [
            ("edited.rs", Some("fn a() {}")),
            ("untouched.rs", Some("fn b() {}")),
            ("large.rs", Some(large.as_str())),
            ("notes.md", Some("notes")),
            ("gone.rs", Some("fn c() {}")),
            ("new.rs", None),
        ]
        .into_iter()
        .map(|(path, text)| {
            (
                format!("file:{path}"),
                text.map(|text| text.as_bytes().to_vec()),
            )
        })
        .collect();
        let changes: Vec<ChangeItem> = serde_json::from_value(json!([
            {"target": "file:edited.rs", "mode": "patch"},
            {"target": "file:large.rs", "mode": "append"},
            {"target": "file:notes.md", "mode": "replace"},
            {"target": "file:gone.rs", "mode": "delete"},
            {"target": "file:untouched.rs", "mode": "rename"},
            {"target": "cairn:~/todos", "mode": "append"},
            {"target": "file:", "mode": "unified_patch", "payload": {
                "patch": "*** Begin Patch\n*** Add File: new.rs\n+fn d() {}\n*** End Patch\n"
            }}
        ]))
        .unwrap();
        assert_eq!(
            baselines(&changes, &start),
            Baselines::from([
                ("file:edited.rs".into(), Some("fn a() {}".into())),
                ("file:new.rs".into(), None),
            ])
        );
    }
}
