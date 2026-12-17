use std::collections::HashSet;
use std::ops::Range;

use cairn_symbols::symbols::SupportLang;
use serde_yaml::{Mapping, Value};

use cairn_symbols::symbols::engine::{self, SymbolNode};

struct Edit {
    range: Range<usize>,
    text: String,
}

pub fn merge_into_yaml(
    original: &str,
    target: &Mapping,
    managed_top_level_keys: &[&str],
) -> Result<String, String> {
    let orig_value: Value =
        serde_yaml::from_str(original).map_err(|e| format!("parse original yaml: {e}"))?;
    let orig_map = match &orig_value {
        Value::Mapping(m) => m,
        // WHY: the generated default config is comment-only and parses as null.
        Value::Null => return append_all_pairs(original, target),
        _ => return Err("original yaml root is not a mapping".to_string()),
    };

    let ast = engine::parse(original, SupportLang::Yaml);
    let root = ast.root();

    if root.dfs().any(|n| {
        let kind = n.kind();
        let kind = kind.as_ref();
        kind.contains("anchor") || kind.contains("alias")
    }) {
        return Err("anchors/aliases present".to_string());
    }

    let docs: Vec<_> = root
        .children()
        .filter(|c| c.kind().as_ref() == "document")
        .collect();
    if docs.len() != 1 {
        return Err(format!("expected exactly 1 document, found {}", docs.len()));
    }

    let mapping_node = docs[0]
        .dfs()
        .find(|n| n.kind().as_ref() == "block_mapping")
        .ok_or_else(|| "no top-level block mapping".to_string())?;

    let mut edits = Vec::new();
    merge_level(
        original,
        &mapping_node,
        orig_map,
        target,
        true,
        managed_top_level_keys,
        &mut edits,
    )?;

    if edits.is_empty() {
        return Ok(original.to_string());
    }
    apply_edits(original, edits)
}

fn merge_level(
    src: &str,
    node: &SymbolNode,
    orig: &Mapping,
    target: &Mapping,
    is_top: bool,
    managed: &[&str],
    edits: &mut Vec<Edit>,
) -> Result<(), String> {
    let pairs = mapping_pairs(node);
    if pairs.is_empty() {
        return Err("empty block mapping".to_string());
    }

    let first_start = pairs[0].2.range().start;
    let child_col = first_start - line_start(src, first_start);

    let mut seen: HashSet<String> = HashSet::new();
    let mut last_pair_end = 0usize;

    for (key, value_node, pair_node) in &pairs {
        seen.insert(key.clone());
        let pstart = pair_node.range().start;
        let pend = pair_node.range().end;
        last_pair_end = last_pair_end.max(pend);
        let col = pstart - line_start(src, pstart);

        match target.get(key.as_str()) {
            None => {
                let deletable = if is_top {
                    managed.contains(&key.as_str())
                } else {
                    true
                };
                if deletable {
                    let (ds, de) = deletion_span(src, pstart, pend, col);
                    edits.push(Edit {
                        range: ds..de,
                        text: String::new(),
                    });
                }
            }
            Some(tv) => {
                let ov = orig.get(key.as_str());
                if ov == Some(tv) {
                    continue;
                }
                if let (Some(Value::Mapping(om)), Value::Mapping(tm)) = (ov, tv) {
                    if !tm.is_empty() {
                        if let Some(child) = value_node.as_ref().and_then(child_block_mapping) {
                            merge_level(src, &child, om, tm, false, managed, edits)?;
                            continue;
                        }
                    }
                }
                let rendered = render_pair(key, tv)?;
                edits.push(Edit {
                    range: pstart..pend,
                    text: reindent(&rendered, col),
                });
            }
        }
    }

    let mut append_text = String::new();
    for (k, v) in target {
        let key = k
            .as_str()
            .ok_or_else(|| "non-string key in target".to_string())?;
        if seen.contains(key) {
            continue;
        }
        let rendered = render_pair(key, v)?;
        append_text.push_str(&indent_block(&rendered, child_col));
        append_text.push('\n');
    }
    if !append_text.is_empty() {
        let (pos, prefix) = match src[last_pair_end..].find('\n') {
            Some(i) => (last_pair_end + i + 1, ""),
            None => (src.len(), "\n"),
        };
        edits.push(Edit {
            range: pos..pos,
            text: format!("{prefix}{append_text}"),
        });
    }
    Ok(())
}

fn append_all_pairs(original: &str, target: &Mapping) -> Result<String, String> {
    let mut rendered = String::new();
    for (k, v) in target {
        let key = k
            .as_str()
            .ok_or_else(|| "non-string key in target".to_string())?;
        rendered.push_str(&render_pair(key, v)?);
    }
    if rendered.is_empty() {
        return Ok(original.to_string());
    }
    let mut out = original.to_string();
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(&rendered);
    Ok(out)
}

fn mapping_pairs<'r>(
    mapping: &SymbolNode<'r>,
) -> Vec<(String, Option<SymbolNode<'r>>, SymbolNode<'r>)> {
    let mut out = Vec::new();
    for child in mapping.children() {
        if child.kind().as_ref() != "block_mapping_pair" {
            continue;
        }
        let Some(key_node) = child.field("key") else {
            continue;
        };
        out.push((logical_key(&key_node), child.field("value"), child));
    }
    out
}

fn logical_key(key_node: &SymbolNode) -> String {
    let raw = key_node.text();
    let raw = raw.trim();
    serde_yaml::from_str::<Value>(raw)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| raw.to_string())
}

fn child_block_mapping<'r>(value_node: &SymbolNode<'r>) -> Option<SymbolNode<'r>> {
    if value_node.kind().as_ref() == "block_mapping" {
        return Some(value_node.clone());
    }
    value_node
        .dfs()
        .find(|n| n.kind().as_ref() == "block_mapping")
}

fn render_pair(key: &str, value: &Value) -> Result<String, String> {
    let mut m = Mapping::new();
    m.insert(Value::String(key.to_string()), value.clone());
    serde_yaml::to_string(&Value::Mapping(m)).map_err(|e| format!("render {key}: {e}"))
}

fn deletion_span(src: &str, pstart: usize, pend: usize, col: usize) -> (usize, usize) {
    let mut ds = line_start(src, pstart);
    let mut de = match src[pend..].find('\n') {
        Some(i) => pend + i + 1,
        None => src.len(),
    };
    // WHY: tree-sitter attaches a trailing same-indent comment to the previous
    // pair's value; trim it back so it stays with the entry it annotates.
    while de > ds {
        let content_end = de - 1;
        let ls = line_start(src, content_end);
        if ls <= pstart {
            break;
        }
        let line = &src[ls..content_end];
        let indent = line.len() - line.trim_start().len();
        if indent == col && line.trim_start().starts_with('#') {
            de = ls;
        } else {
            break;
        }
    }
    if col > 0 {
        while ds > 0 {
            let prev_nl = ds - 1;
            let pls = line_start(src, prev_nl);
            let line = &src[pls..prev_nl];
            let indent = line.len() - line.trim_start().len();
            if indent == col && line.trim_start().starts_with('#') {
                ds = pls;
            } else {
                break;
            }
        }
    }
    (ds, de)
}

fn reindent(rendered: &str, indent: usize) -> String {
    let pad = " ".repeat(indent);
    rendered
        .trim_end_matches('\n')
        .split('\n')
        .enumerate()
        .map(|(i, line)| {
            if i == 0 || line.is_empty() {
                line.to_string()
            } else {
                format!("{pad}{line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn indent_block(rendered: &str, indent: usize) -> String {
    let pad = " ".repeat(indent);
    rendered
        .trim_end_matches('\n')
        .split('\n')
        .map(|line| {
            if line.is_empty() {
                line.to_string()
            } else {
                format!("{pad}{line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn line_start(src: &str, byte: usize) -> usize {
    src[..byte].rfind('\n').map(|i| i + 1).unwrap_or(0)
}

fn apply_edits(src: &str, mut edits: Vec<Edit>) -> Result<String, String> {
    edits.sort_by_key(|e| e.range.start);
    let mut last_end = 0usize;
    for e in &edits {
        if e.range.start < last_end {
            return Err("overlapping edits".to_string());
        }
        last_end = last_end.max(e.range.end);
    }
    let mut out = String::with_capacity(src.len());
    let mut cursor = 0usize;
    for e in edits {
        out.push_str(&src[cursor..e.range.start]);
        out.push_str(&e.text);
        cursor = e.range.end;
    }
    out.push_str(&src[cursor..]);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn managed() -> &'static [&'static str] {
        &[
            "setupCommands",
            "terminalCommands",
            "checks",
            "defaultBranch",
            "references",
            "worktree",
            "tierDefaults",
            "backends",
            "mcpServers",
            "ciCommands",
            "copyFiles",
        ]
    }

    fn map_of(yaml: &str) -> Mapping {
        match serde_yaml::from_str::<Value>(yaml).unwrap() {
            Value::Mapping(m) => m,
            _ => panic!("not a mapping"),
        }
    }

    #[test]
    fn comment_only_document_with_empty_target_is_byte_identical() {
        let original = "# only comments\n";
        let out = merge_into_yaml(original, &Mapping::new(), managed()).unwrap();
        assert_eq!(out, original);
    }

    #[test]
    fn noop_save_is_byte_identical() {
        let original = "# Cairn Project Configuration\nchecks:\n  # frontend check\n  frontend:\n    command: vitest related {changedFiles}\n    when: review\n  typecheck:\n    command: tsc --noEmit\nsetupCommands:\n- npm install\n";
        let target = map_of(
            "checks:\n  frontend:\n    command: vitest related {changedFiles}\n    when: review\n  typecheck:\n    command: tsc --noEmit\nsetupCommands:\n- npm install\n",
        );
        let out = merge_into_yaml(original, &target, managed()).unwrap();
        assert_eq!(out, original, "no-op save must be byte-identical");
    }

    #[test]
    fn scoped_edit_preserves_sibling_comments() {
        let original = "# Cairn Project Configuration\nchecks:\n  # frontend runs vitest\n  frontend:\n    command: vitest related {changedFiles}\n    when: review\n  # typecheck runs tsc\n  typecheck:\n    command: tsc --noEmit\n";
        let target = map_of(
            "checks:\n  frontend:\n    command: NEWCMD\n    when: review\n  typecheck:\n    command: tsc --noEmit\n",
        );
        let out = merge_into_yaml(original, &target, managed()).unwrap();
        assert!(out.contains("# frontend runs vitest"), "out:\n{out}");
        assert!(out.contains("# typecheck runs tsc"), "out:\n{out}");
        assert!(out.contains("# Cairn Project Configuration"), "out:\n{out}");
        let reparsed = map_of(&out);
        assert_eq!(reparsed, target);
    }

    #[test]
    fn adds_a_check() {
        let original =
            "checks:\n  frontend:\n    command: vitest\n    when: write\n    policy: advisory\n";
        let target = map_of(
            "checks:\n  frontend:\n    command: vitest\n    when: write\n    policy: advisory\n  lint:\n    command: eslint\n    when: write\n    policy: advisory\n",
        );
        let out = merge_into_yaml(original, &target, managed()).unwrap();
        assert_eq!(map_of(&out), target);
    }

    #[test]
    fn removes_a_check_with_attached_comment() {
        let original = "checks:\n  # frontend check\n  frontend:\n    command: vitest\n  # typecheck check\n  typecheck:\n    command: tsc\n";
        let target = map_of("checks:\n  typecheck:\n    command: tsc\n");
        let out = merge_into_yaml(original, &target, managed()).unwrap();
        assert!(!out.contains("frontend"), "out:\n{out}");
        assert!(out.contains("# typecheck check"), "out:\n{out}");
        assert_eq!(map_of(&out), target);
    }

    #[test]
    fn clears_top_level_key_when_absent() {
        let original =
            "# header\nsetupCommands:\n- npm install\nchecks:\n  frontend:\n    command: vitest\n";
        let target = map_of("setupCommands:\n- npm install\n");
        let out = merge_into_yaml(original, &target, managed()).unwrap();
        assert!(out.contains("# header"), "out:\n{out}");
        assert_eq!(map_of(&out), target);
    }

    #[test]
    fn bails_on_multi_document() {
        let original = "a: 1\n---\nb: 2\n";
        let target = map_of("a: 2\n");
        assert!(merge_into_yaml(original, &target, managed()).is_err());
    }

    #[test]
    fn bails_on_anchors() {
        let original = "base: &base\n  x: 1\nchild:\n  <<: *base\n";
        let target = map_of("base:\n  x: 2\n");
        assert!(merge_into_yaml(original, &target, managed()).is_err());
    }

    #[test]
    fn changed_sequence_replaced_wholesale() {
        let original = "setupCommands:\n- npm install\n- npm test\n";
        let target = map_of("setupCommands:\n- bun install\n");
        let out = merge_into_yaml(original, &target, managed()).unwrap();
        assert_eq!(map_of(&out), target);
    }
}
