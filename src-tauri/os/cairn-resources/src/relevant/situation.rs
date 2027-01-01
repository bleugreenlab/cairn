use std::collections::BTreeSet;

use cairn_attention::message_render::parse_direct_envelope;
use cairn_db::storage::tool_calls::{ItemOutcome, StoredPayload, ToolCall};
use cairn_impact::{Emphasis, QueryText};
use cairn_uri::{build_issue_uri, build_project_tenet_uri, build_skill_uri, CairnResource};
use serde_json::Value;

const MAX_TEXT_BYTES: usize = 16 * 1024;
const ATTENTION_MARK: &str = "Attention update (";

fn bounded(text: &str) -> &str {
    let mut end = text.len().min(MAX_TEXT_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn without_reminders(text: &str) -> String {
    let (open, close) = ("<system-reminder>", "</system-reminder>");
    let mut out = String::new();
    let mut rest = text;
    while let Some((before, after)) = rest.split_once(open) {
        out.push_str(before);
        rest = after.split_once(close).map_or("", |(_, after)| after);
    }
    out.push_str(rest);
    out
}

fn message(text: &str) -> String {
    let text = text.trim();
    let words = match parse_direct_envelope(text) {
        Some((_, words)) => words,
        None => text.to_owned(),
    };
    let references = format!("\n{}\n", cairn_common::references::REFERENCES_HEADING);
    words
        .split(&references)
        .next()
        .unwrap_or_default()
        .trim()
        .to_owned()
}

pub fn trigger(event_type: &str, content: &str) -> String {
    if event_type != "attention:briefing" {
        return message(&without_reminders(content));
    }
    let resolved = serde_json::from_str::<serde_json::Value>(content)
        .ok()
        .and_then(|value| value.get("resolved")?.as_str().map(str::to_owned))
        .unwrap_or_default();
    let mut updates = Vec::new();
    let mut rest = resolved.as_str();
    while let Some(at) = rest.find(ATTENTION_MARK) {
        let body = &rest[at + ATTENTION_MARK.len()..];
        let end = body
            .find(&format!("\n{ATTENTION_MARK}"))
            .unwrap_or(body.len());
        let (header, words) = body[..end].split_once('\n').unwrap_or((&body[..end], ""));
        updates.push((!header.starts_with("passive"), message(words)));
        rest = &body[end..];
    }
    let woken = updates.iter().any(|(wakes, _)| *wakes);
    updates
        .into_iter()
        .filter(|(wakes, _)| *wakes || !woken)
        .map(|(_, words)| words)
        .collect::<Vec<_>>()
        .join("\n")
}

#[derive(Debug, Default)]
pub struct Sources {
    pub focus: String,
    pub assignment: String,
    pub message: String,
    pub todos: String,
    pub plan: String,
    pub working: String,
}

impl Sources {
    pub fn texts(&self) -> Vec<QueryText> {
        [
            (&self.focus, Emphasis::Everything),
            (&self.assignment, Emphasis::FirstLine),
            (&self.message, Emphasis::FirstLine),
            (&self.todos, Emphasis::Nothing),
            (&self.plan, Emphasis::FirstLine),
            (&self.working, Emphasis::Nothing),
        ]
        .into_iter()
        .filter(|(text, _)| !text.trim().is_empty())
        .map(|(text, emphasis)| QueryText {
            text: bounded(text).to_owned(),
            emphasis,
        })
        .collect()
    }
}

pub fn canonical(target: &str, project: &str) -> Option<String> {
    let target = target.trim().split('?').next()?.trim_end_matches('/');
    if let Some(path) = target.strip_prefix("file:") {
        let path = path.strip_prefix("./").unwrap_or(path);
        if path.is_empty() || path.starts_with('/') {
            return None;
        }
        return Some(if path.starts_with(cairn_impact::skill_path_prefix()) {
            super::document_uri(path).1
        } else {
            format!("file:{path}")
        });
    }
    let absolute = match target.strip_prefix("cairn:@") {
        Some(rest) => format!("cairn://p/{project}{rest}"),
        None => target.to_owned(),
    };
    match cairn_uri::parse_uri(&absolute)? {
        CairnResource::Skill { skill_id, .. } | CairnResource::ProjectSkill { skill_id, .. } => {
            Some(build_skill_uri(&skill_id, &[]))
        }
        CairnResource::ProjectTenet { project, key } => {
            Some(build_project_tenet_uri(&project.to_lowercase(), &key))
        }
        other => {
            let number = other.issue_number().filter(|number| *number > 0)?;
            Some(build_issue_uri(&other.project()?.to_lowercase(), number))
        }
    }
}

pub(super) fn targets(call: &ToolCall) -> Vec<String> {
    let StoredPayload::Stored(payload) = &call.payload else {
        return Vec::new();
    };
    let text = |value: &Value| value.as_str().map(str::to_owned);
    let listed = |key: &str| payload.get(key).and_then(Value::as_array);
    let reads = listed("paths")
        .into_iter()
        .flatten()
        .map(|path| text(path).into_iter().collect::<Vec<_>>());
    let writes = listed("changes").into_iter().flatten().map(|change| {
        if change["mode"] != "unified_patch" {
            return text(&change["target"]).into_iter().collect();
        }
        change["payload"]["patch"]
            .as_str()
            .unwrap_or_default()
            .lines()
            .filter_map(|line| {
                let named = line.strip_prefix("*** ")?;
                ["Add File: ", "Update File: ", "Delete File: "]
                    .iter()
                    .find_map(|action| named.strip_prefix(action))
                    .map(|path| format!("file:{}", path.trim()))
            })
            .collect()
    });
    reads
        .chain(writes)
        .enumerate()
        .filter(|(index, _)| call.items.get(*index) != Some(&ItemOutcome::Failed))
        .flat_map(|(_, targets)| targets)
        .collect()
}

pub fn mentions(texts: &[QueryText], project: &str) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    for QueryText { text, .. } in texts {
        let mut previous = "";
        for word in text.split(|ch: char| {
            ch.is_whitespace()
                || matches!(
                    ch,
                    '(' | ')' | '[' | ']' | '`' | ',' | ';' | '"' | '<' | '>'
                )
        }) {
            let word = word
                .trim_end_matches(['.', ':', '!', '?', '*'])
                .trim_start_matches('*');
            if word.is_empty() {
                continue;
            }
            if word.starts_with("cairn:") {
                found.extend(canonical(word, project));
            } else if let Some(number) = word
                .split_once('/')
                .filter(|(key, _)| key.eq_ignore_ascii_case(project))
                .and_then(|(_, number)| number.parse::<i32>().ok())
                .filter(|number| *number > 0)
            {
                found.insert(build_issue_uri(project, number));
            } else if previous.eq_ignore_ascii_case("tenet")
                || previous.eq_ignore_ascii_case("tenets")
            {
                if let Ok(number) = word.trim_start_matches('#').parse::<u32>() {
                    found.insert(build_project_tenet_uri(project, &number.to_string()));
                }
            }
            previous = word;
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_briefing_keeps_what_woke_the_agent_without_its_wrappers() {
        let content = serde_json::json!({"active": [], "resolved": concat!(
            "Attention update (wake): cairn://p/prj/t/ui\n\n",
            "[Direct message from cairn://p/prj/t/ops] Fix the pager.\n\n",
            "## References\n\n- [Issue](cairn://p/prj/9): Old\n\n",
            "Attention update (passive): cairn://p/prj/t/ui\n\nA rebuild finished."
        )})
        .to_string();
        assert_eq!(trigger("attention:briefing", &content), "Fix the pager.");
        assert_eq!(
            trigger("user", "Look <system-reminder>noise</system-reminder>here"),
            "Look here"
        );
        assert_eq!(trigger("attention:briefing", "not json"), "");
    }

    #[test]
    fn mentions_and_reads_share_one_address_form() {
        let texts = [QueryText {
            text: "See cairn://p/prj/12/1/builder/plan, prj/13, tenet #14 and `cairn:@/tenets/15`."
                .into(),
            emphasis: Emphasis::Nothing,
        }];
        assert_eq!(
            mentions(&texts, "prj").into_iter().collect::<Vec<_>>(),
            [
                "cairn://p/prj/12",
                "cairn://p/prj/13",
                "cairn://p/prj/tenets/14",
                "cairn://p/prj/tenets/15"
            ]
        );
        assert_eq!(
            canonical("file:./src/a.rs?limit=2", "prj").as_deref(),
            Some("file:src/a.rs")
        );
        assert_eq!(
            canonical("file:.cairn/skills/ui/SKILL.md", "prj"),
            canonical("cairn://skills/ui", "prj")
        );
        assert_eq!(canonical("cairn://p/prj/t/ui/chat", "prj"), None);
    }
}
