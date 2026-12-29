use std::collections::BTreeMap;

use cairn_common::requests::{BodySegment, SegmentAuthor, SegmentPart};
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub heading: String,
    pub required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Value {
    pub event_id: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Disclosure {
    pub text: String,
    pub config_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Section {
    pub part: SegmentPart,
    pub text: String,
    pub author: Option<SegmentAuthor>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rendered {
    pub body: String,
    pub body_sha256: String,
    pub segments: Vec<BodySegment>,
    pub sections: Vec<Section>,
    pub agent_drafts: BTreeMap<String, String>,
}

pub fn sha256_hex(text: &str) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(text.as_bytes()))
}

fn same_heading(a: &str, b: &str) -> bool {
    heading_key(a) == heading_key(b)
}

fn heading_key(text: &str) -> String {
    use unicode_normalization::UnicodeNormalization;
    let visible: String = text
        .trim()
        .trim_start_matches('#')
        .chars()
        .filter(|c| !default_ignorable(*c))
        .collect();
    let nfkc: String = visible.nfkc().collect();
    let skeleton: String = unicode_security::skeleton(&nfkc).collect();
    let folded: String = skeleton
        .to_lowercase()
        .to_uppercase()
        .to_lowercase()
        .nfkc()
        .collect();
    let skeleton: String = unicode_security::skeleton(&folded).collect();
    skeleton
        .to_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn default_ignorable(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{034F}'
            | '\u{061C}'
            | '\u{115F}'..='\u{1160}'
            | '\u{17B4}'..='\u{17B5}'
            | '\u{180B}'..='\u{180F}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{3164}'
            | '\u{FE00}'..='\u{FE0F}'
            | '\u{FEFF}'
            | '\u{FFA0}'
            | '\u{FFF0}'..='\u{FFF8}'
            | '\u{1BCA0}'..='\u{1BCA3}'
            | '\u{1D173}'..='\u{1D17A}'
            | '\u{E0000}'..='\u{E0FFF}'
    )
}

// WHY: heading attributes (`{#id}`) are not GitHub's Markdown, so they stay off.
fn options() -> Options {
    Options::ENABLE_TABLES
        | Options::ENABLE_STRIKETHROUGH
        | Options::ENABLE_TASKLISTS
        | Options::ENABLE_FOOTNOTES
        | Options::ENABLE_GFM
}

struct Found {
    start: usize,
    end: usize,
    level: usize,
    title: String,
    top: bool,
}

#[derive(Default)]
struct Scan {
    top: Vec<Found>,
    nested: Vec<String>,
    html_heading: bool,
}

fn html_heading_tag(html: &str) -> bool {
    let lower = html.to_ascii_lowercase();
    lower.match_indices("<h").any(|(at, _)| {
        let rest = &lower.as_bytes()[at + 2..];
        matches!(rest.first(), Some(b'1'..=b'6'))
            && matches!(
                rest.get(1),
                None | Some(b'>' | b'/' | b' ' | b'\t' | b'\n' | b'\r')
            )
    })
}

fn scan(markdown: &str) -> Scan {
    let mut scan = Scan::default();
    let mut open = 0usize;
    let mut current: Option<Found> = None;
    for (event, range) in Parser::new_ext(markdown, options()).into_offset_iter() {
        match event {
            Event::Start(Tag::Heading { level, .. }) => {
                current = Some(Found {
                    start: range.start,
                    end: range.end,
                    level: level as usize,
                    title: String::new(),
                    top: open == 0,
                });
                open += 1;
            }
            Event::End(TagEnd::Heading(_)) => {
                open = open.saturating_sub(1);
                if let Some(found) = current.take() {
                    if found.top {
                        scan.top.push(found);
                    } else {
                        scan.nested.push(found.title);
                    }
                }
            }
            Event::Start(_) => open += 1,
            Event::End(_) => open = open.saturating_sub(1),
            Event::Text(text) | Event::Code(text) => {
                if let Some(found) = &mut current {
                    found.title.push_str(&text);
                }
            }
            Event::Html(html) | Event::InlineHtml(html) => {
                scan.html_heading |= html_heading_tag(&html);
            }
            _ => {}
        }
    }
    scan
}

fn line_start(text: &str, at: usize) -> usize {
    text[..at].rfind('\n').map_or(0, |newline| newline + 1)
}

fn line_end(text: &str, at: usize) -> usize {
    if at == 0 || text[..at].ends_with('\n') {
        return at;
    }
    text[at..]
        .find('\n')
        .map_or(text.len(), |newline| at + newline + 1)
}

struct Split {
    heading: Option<(usize, String)>,
    head: String,
    under: String,
}

fn split(draft: &str) -> Vec<Split> {
    let found = scan(draft).top;
    let mut sections = Vec::new();
    let first = found
        .first()
        .map_or(draft.len(), |heading| line_start(draft, heading.start));
    if first > 0 {
        sections.push(Split {
            heading: None,
            head: String::new(),
            under: draft[..first].to_string(),
        });
    }
    for (index, heading) in found.iter().enumerate() {
        let start = line_start(draft, heading.start);
        let end = found
            .get(index + 1)
            .map_or(draft.len(), |next| line_start(draft, next.start));
        let head_end = line_end(draft, heading.end).clamp(start, end);
        sections.push(Split {
            heading: Some((heading.level, heading.title.trim().to_string())),
            head: draft[start..head_end].to_string(),
            under: draft[head_end..end].to_string(),
        });
    }
    sections
}

fn without_blank_ends(text: &str) -> &str {
    let mut rest = text.trim_end();
    while let Some(newline) = rest.find('\n') {
        if !rest[..newline].trim().is_empty() {
            break;
        }
        rest = &rest[newline + 1..];
    }
    if rest.trim().is_empty() {
        ""
    } else {
        rest
    }
}

pub fn refusal(draft: &str, fields: &[Field]) -> Option<String> {
    if fields.is_empty() {
        return None;
    }
    let scan = scan(draft);
    let nested = scan.nested.iter().find_map(|title| {
        fields
            .iter()
            .find(|field| same_heading(title, &field.heading))
    });
    if let Some(field) = nested {
        return Some(format!(
            "the pull request body heads `{heading}`, which this project reserves for the \
             operator, inside a list, a quote or a footnote. Rewrite the body with `## {heading}` \
             as a top-level heading, or without it",
            heading = field.heading.trim()
        ));
    }
    if scan.html_heading {
        return Some(
            "the pull request body uses a raw HTML heading (`<h1>` to `<h6>`), which cannot be \
             kept apart from the headings this project reserves for the operator. Rewrite the \
             body with Markdown headings"
                .into(),
        );
    }
    None
}

pub fn render(
    draft: &str,
    contribution: &str,
    fields: &[Field],
    values: &BTreeMap<String, Value>,
    disclosure: Option<&Disclosure>,
) -> Result<Rendered, String> {
    if let Some(why) = refusal(draft, fields) {
        return Err(why);
    }
    let mut sections: Vec<Section> = Vec::new();
    let mut agent_drafts = BTreeMap::new();
    let mut placed = Vec::new();
    let agent = |text: String| Section {
        part: SegmentPart::AgentPart,
        text,
        author: Some(SegmentAuthor::Contribution {
            id: contribution.to_string(),
        }),
    };
    let field_section = |field: &Field, heading_line: String| {
        let value = values
            .get(&field.name)
            .filter(|v| !v.text.trim().is_empty());
        let part = SegmentPart::Field {
            name: field.name.clone(),
            required: field.required,
        };
        match value {
            Some(value) => Section {
                part,
                text: format!("{}\n\n{}", heading_line.trim_end(), value.text.trim_end()),
                author: Some(SegmentAuthor::Supply {
                    event_id: value.event_id.clone(),
                }),
            },
            None => Section {
                part,
                text: String::new(),
                author: None,
            },
        }
    };
    let mut protecting: Option<(usize, String)> = None;
    let note = |name: &str, text: &str, drafts: &mut BTreeMap<String, String>| {
        let text = text.trim();
        if !text.is_empty() {
            let entry = drafts.entry(name.to_string()).or_default();
            if !entry.is_empty() {
                entry.push_str("\n\n");
            }
            entry.push_str(text);
        }
    };
    for Split {
        heading,
        head,
        under,
    } in split(draft)
    {
        if let (Some((level, _)), Some((protected, name))) = (&heading, &protecting) {
            if level > protected {
                let name = name.clone();
                note(&name, &format!("{head}{under}"), &mut agent_drafts);
                continue;
            }
        }
        protecting = None;
        let field = heading.as_ref().and_then(|(level, title)| {
            fields
                .iter()
                .find(|f| same_heading(title, &f.heading))
                .map(|field| (*level, field))
        });
        match field {
            Some((level, field)) => {
                note(&field.name, &under, &mut agent_drafts);
                protecting = Some((level, field.name.clone()));
                if !placed.contains(&field.name) {
                    placed.push(field.name.clone());
                    let canonical = format!("{} {}", "#".repeat(level), field.heading.trim());
                    sections.push(field_section(field, canonical));
                }
            }
            None => {
                let text = format!("{head}{under}");
                match sections.last_mut() {
                    Some(last) if last.part == SegmentPart::AgentPart => last.text.push_str(&text),
                    _ => sections.push(agent(text)),
                }
            }
        }
    }
    for field in fields.iter().filter(|f| !placed.contains(&f.name)) {
        sections.push(field_section(field, format!("## {}", field.heading.trim())));
    }
    if let Some(disclosure) = disclosure {
        sections.push(Section {
            part: SegmentPart::Disclosure,
            text: disclosure.text.clone(),
            author: Some(SegmentAuthor::Config {
                sha256: disclosure.config_sha256.clone(),
            }),
        });
    }
    for section in &mut sections {
        if section.part != SegmentPart::Disclosure {
            section.text = without_blank_ends(&section.text).to_string();
        }
    }
    sections.retain(|s| s.part != SegmentPart::AgentPart || !s.text.is_empty());
    let published: Vec<&str> = sections
        .iter()
        .map(|s| s.text.as_str())
        .filter(|text| !text.is_empty())
        .collect();
    let mut body = published.join("\n\n");
    if !body.ends_with('\n') {
        body.push('\n');
    }
    let shown = scan(&body).top;
    for section in &sections {
        let (SegmentPart::Field { name, .. }, false) = (&section.part, section.text.is_empty())
        else {
            continue;
        };
        let Some(field) = fields.iter().find(|field| &field.name == name) else {
            continue;
        };
        let headed = shown
            .iter()
            .filter(|found| same_heading(&found.title, &field.heading))
            .count();
        if headed != 1 {
            return Err(format!(
                "the pull request body would not show `{}` as one heading of its own; the agent's \
                 text leaves a block open before it (a code fence, for example). Rewrite the body \
                 so every block it opens is closed",
                field.heading.trim()
            ));
        }
    }
    let segments = sections
        .iter()
        .map(|section| BodySegment {
            part: section.part.clone(),
            sha256: match (&section.part, &section.author) {
                (SegmentPart::Field { name, .. }, Some(_)) => values
                    .get(name)
                    .map(|value| sha256_hex(&value.text))
                    .unwrap_or_default(),
                _ => sha256_hex(&section.text),
            },
            author: section.author.clone(),
        })
        .collect();
    Ok(Rendered {
        body_sha256: sha256_hex(&body),
        body,
        segments,
        sections,
        agent_drafts,
    })
}

pub fn lead(mut rendered: Rendered, line: String) -> Rendered {
    rendered.body = format!("{line}\n\n{}", rendered.body);
    rendered.body_sha256 = sha256_hex(&rendered.body);
    rendered.segments.insert(
        0,
        BodySegment {
            part: SegmentPart::DependsOn,
            sha256: sha256_hex(&line),
            author: None,
        },
    );
    rendered.sections.insert(
        0,
        Section {
            part: SegmentPart::DependsOn,
            text: line,
            author: None,
        },
    );
    rendered
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Compliance {
    pub headings: Vec<(String, bool)>,
    pub required_fields: Vec<(String, bool)>,
}

pub fn compliance(template: Option<&str>, rendered: &Rendered) -> Compliance {
    let present: Vec<String> = split(&rendered.body)
        .into_iter()
        .filter_map(|section| section.heading.map(|(_, title)| title))
        .collect();
    let headings = template
        .map(|template| {
            split(template)
                .into_iter()
                .filter_map(|section| section.heading.map(|(_, title)| title))
                .map(|title| {
                    let found = present.iter().any(|p| same_heading(p, &title));
                    (title, found)
                })
                .collect()
        })
        .unwrap_or_default();
    let required_fields = rendered
        .segments
        .iter()
        .filter_map(|segment| match &segment.part {
            SegmentPart::Field {
                name,
                required: true,
            } => Some((name.clone(), segment.author.is_some())),
            _ => None,
        })
        .collect();
    Compliance {
        headings,
        required_fields,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields() -> Vec<Field> {
        vec![
            Field {
                name: "tldr".into(),
                heading: "TL;DR".into(),
                required: true,
            },
            Field {
                name: "testing".into(),
                heading: "Testing".into(),
                required: false,
            },
        ]
    }

    fn value(event: &str, text: &str) -> Value {
        Value {
            event_id: event.into(),
            text: text.into(),
        }
    }

    const DRAFT: &str = "Ports the prefill cache.\n\n## TL;DR\nagent's own summary\n\n## Design\nA cache.\n\n```\n## not a heading\n```\n";

    #[test]
    fn fields_take_the_operators_text_and_the_agents_never_publishes() {
        let values = BTreeMap::from([("tldr".to_string(), value("s1", "Faster prefill."))]);
        let disclosure = Disclosure {
            text: "Written with AI assistance.".into(),
            config_sha256: "9".repeat(64),
        };
        let rendered = render(DRAFT, "c1", &fields(), &values, Some(&disclosure)).unwrap();
        assert_eq!(
            rendered.body,
            "Ports the prefill cache.\n\n## TL;DR\n\nFaster prefill.\n\n## Design\nA cache.\n\n```\n## not a heading\n```\n\nWritten with AI assistance.\n"
        );
        assert!(!rendered.body.contains("agent's own summary"));
        assert_eq!(rendered.agent_drafts["tldr"], "agent's own summary");
        assert_eq!(rendered.body_sha256, sha256_hex(&rendered.body));
        let parts: Vec<_> = rendered.segments.iter().map(|s| s.part.clone()).collect();
        assert_eq!(
            parts,
            [
                SegmentPart::AgentPart,
                SegmentPart::Field {
                    name: "tldr".into(),
                    required: true
                },
                SegmentPart::AgentPart,
                SegmentPart::Field {
                    name: "testing".into(),
                    required: false
                },
                SegmentPart::Disclosure,
            ]
        );
        assert_eq!(rendered.segments[1].sha256, sha256_hex("Faster prefill."));
        assert_eq!(
            rendered.segments[1].author,
            Some(SegmentAuthor::Supply {
                event_id: "s1".into()
            })
        );
        assert_eq!(rendered.segments[3].author, None);
        assert_eq!(
            rendered.segments[4].author,
            Some(SegmentAuthor::Config {
                sha256: "9".repeat(64)
            })
        );
    }

    #[test]
    fn a_nested_or_repeated_field_heading_publishes_no_agent_text() {
        let draft = "Intro.\n\n## TL;DR\nagent summary\n\n### Details\nagent detail\n\n## Design\nA cache.\n\n## TL;DR\nagent again\n";
        let values = BTreeMap::from([("tldr".to_string(), value("s1", "Faster prefill."))]);
        let rendered = render(draft, "c1", &fields(), &values, None).unwrap();
        for leaked in [
            "agent summary",
            "agent detail",
            "agent again",
            "### Details",
        ] {
            assert!(
                !rendered.body.contains(leaked),
                "{leaked}: {}",
                rendered.body
            );
        }
        assert_eq!(
            rendered.body.matches("## TL;DR").count(),
            1,
            "{}",
            rendered.body
        );
        assert!(
            rendered.body.contains("## Design\nA cache."),
            "{}",
            rendered.body
        );
        let prefill = &rendered.agent_drafts["tldr"];
        assert!(prefill.contains("agent summary") && prefill.contains("agent again"));
    }

    #[test]
    fn a_missing_anchor_is_added_in_declared_order() {
        let values = BTreeMap::from([
            ("tldr".to_string(), value("s1", "Short.")),
            ("testing".to_string(), value("s2", "pytest -q")),
        ]);
        let rendered = render("Body only.\n", "c1", &fields(), &values, None).unwrap();
        assert_eq!(
            rendered.body,
            "Body only.\n\n## TL;DR\n\nShort.\n\n## Testing\n\npytest -q\n"
        );
        let compliance = compliance(Some("## TL;DR\n## Testing\n## Checklist\n"), &rendered);
        assert_eq!(
            compliance.headings,
            [
                ("TL;DR".to_string(), true),
                ("Testing".to_string(), true),
                ("Checklist".to_string(), false)
            ]
        );
        assert_eq!(compliance.required_fields, [("tldr".to_string(), true)]);
    }

    fn written() -> BTreeMap<String, Value> {
        BTreeMap::from([("tldr".to_string(), value("s1", "Faster prefill."))])
    }

    #[test]
    fn every_heading_form_github_renders_is_protected() {
        for heading in [
            "  ## TL;DR",
            "   ## TL;DR ##",
            "TL;DR\n---",
            "TL;DR\n=====",
            "## TL\u{200B};DR",
            "## tl;dr",
            "## *TL;DR*",
        ] {
            let draft = format!("Intro.\n\n{heading}\nagent summary\n\n## Design\nA cache.\n");
            let rendered = render(&draft, "c1", &fields(), &written(), None)
                .unwrap_or_else(|why| panic!("{heading:?}: {why}"));
            assert!(
                !rendered.body.contains("agent summary"),
                "{heading:?}: {}",
                rendered.body
            );
            assert!(
                rendered.body.contains("TL;DR\n\nFaster prefill.\n"),
                "{heading:?}: {}",
                rendered.body
            );
            assert_eq!(rendered.body.matches("TL;DR").count(), 1, "{heading:?}");
            assert!(
                rendered.agent_drafts["tldr"].starts_with("agent summary"),
                "{heading:?}"
            );
        }
    }

    #[test]
    fn a_heading_that_reads_as_a_fields_is_protected_in_any_spelling() {
        let field = |name: &str, heading: &str| Field {
            name: name.into(),
            heading: heading.into(),
            required: false,
        };
        for (heading, spoof) in [
            ("Änderung", "## änderung"),
            ("Café", "## Cafe\u{301}"),
            ("Maße", "## MASSE"),
            ("Summary", "## Summ\u{0430}ry"),
            ("TL;DR", "## \u{0422}L;DR"),
            ("Summary", "## \u{FF33}ummary"),
        ] {
            let fields = [field("f", heading)];
            let values = BTreeMap::from([("f".to_string(), value("s1", "Operator text."))]);
            let draft = format!("Intro.\n\n{spoof}\nagent text\n\n## Design\nA cache.\n");
            let rendered = render(&draft, "c1", &fields, &values, None)
                .unwrap_or_else(|why| panic!("{spoof:?}: {why}"));
            assert!(
                !rendered.body.contains("agent text"),
                "{spoof:?}: {}",
                rendered.body
            );
            assert!(
                rendered
                    .body
                    .contains(&format!("## {heading}\n\nOperator text.\n")),
                "{spoof:?}: {}",
                rendered.body
            );
            assert_eq!(rendered.agent_drafts["f"], "agent text", "{spoof:?}");
        }
        assert!(!same_heading("Summary", "Summit"));
    }

    #[test]
    fn code_that_only_looks_like_a_fence_hides_no_heading() {
        for before in ["    ```\n", "- ```\n  x\n  ```\n", "```foo`bar\n"] {
            let draft = format!("{before}\n## TL;DR\nagent summary\n");
            let rendered = render(&draft, "c1", &fields(), &written(), None)
                .unwrap_or_else(|why| panic!("{before:?}: {why}"));
            assert!(
                !rendered.body.contains("agent summary"),
                "{before:?}: {}",
                rendered.body
            );
        }
    }

    #[test]
    fn a_heading_the_split_cannot_separate_refuses_the_draft() {
        for draft in [
            "> ## TL;DR\n> agent summary\n",
            "- ## TL;DR\n  agent summary\n",
            "Text.[^1]\n\n[^1]: note\n\n    ## TL;DR\n",
        ] {
            let why = render(draft, "c1", &fields(), &written(), None).unwrap_err();
            assert!(why.contains("`## TL;DR`"), "{draft:?}: {why}");
        }
        for draft in [
            "<h2>TL;DR</h2>\nagent summary\n",
            "Intro <h3 class=\"x\">TL;DR</h3>\n",
        ] {
            let why = render(draft, "c1", &fields(), &written(), None).unwrap_err();
            assert!(why.contains("raw HTML heading"), "{draft:?}: {why}");
        }
        let why = render(
            "Intro.\n\n```\nunclosed\n",
            "c1",
            &fields(),
            &written(),
            None,
        )
        .unwrap_err();
        assert!(why.contains("leaves a block open"), "{why}");
        assert!(render("<h2>TL;DR</h2>\n", "c1", &[], &BTreeMap::new(), None).is_ok());
    }
}
