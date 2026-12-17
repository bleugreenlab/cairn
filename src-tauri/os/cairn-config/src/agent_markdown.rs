//! Agent configuration import/export.
//!
//! This module handles parsing agent markdown files for import/export.
//! Supports Claude Code-compatible format.

use crate::allotment::{parse_allotment, retired_model_key, AllotmentEntry};
use crate::models::{Fence, LegacyOnEscape, LegacySandbox};
use serde::{Deserialize, Serialize};

/// Agent frontmatter from markdown files (Claude Code compatible).
///
/// Unknown keys are ignored rather than refused. That is how the retired
/// `tools` and `disallowedTools` keys still load: every agent is granted the
/// three Cairn verbs and nothing else is grantable, but files imported from
/// Claude Code plugins and older workspace files still carry them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentFrontmatter {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    name: String,
    description: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    bundles: Vec<String>,
    /// The pools and `provider/model` pairs this agent selects within.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    models: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seed_budget_tokens: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seed_eras: Option<i32>,
    /// The role reads and reports: it never changes files, commits, or runs
    /// project checks. Its assembled prompt leaves out the authoring sections.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    read_only: bool,
    /// Optional lucide icon name (kebab-case, e.g. `hammer`) giving the agent a
    /// compact visual identity. Absent means no icon (a `Bot` fallback renders).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    icon: Option<String>,
    /// Worktree fence behavior for sandbox escapes.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    fence: Option<Fence>,
    /// Skills to inject into the prompt
    #[serde(skip_serializing_if = "Option::is_none")]
    skills: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hooks: Option<serde_json::Value>,
    /// Retired model keys, read only so a file still naming one is refused
    /// with the instruction rather than run on the workspace default.
    #[serde(default, skip_serializing)]
    tier: Option<serde_yaml::Value>,
    #[serde(default, skip_serializing)]
    model: Option<serde_yaml::Value>,
    #[serde(default, skip_serializing, alias = "backendPreference")]
    backend: Option<serde_yaml::Value>,
    /// Legacy permission fields accepted on read and collapsed into `fence`.
    #[serde(default)]
    #[serde(skip_serializing)]
    sandbox: Option<LegacySandbox>,
    #[serde(default)]
    #[serde(skip_serializing)]
    on_escape: Option<LegacyOnEscape>,
}

/// Parsed agent with inference metadata
#[derive(Debug, Clone)]
pub struct ParsedAgent {
    pub id: String,
    pub id_generated: bool,
    pub name: String,
    pub description: String,
    pub prompt: String,
    /// Empty when the file names no `models`: the workspace default applies.
    pub models: Vec<AllotmentEntry>,
    pub fence: Option<Fence>,
    pub hooks: Option<serde_json::Value>,
    pub skills: Option<Vec<String>>,
    pub icon: Option<String>,
    pub bundles: Vec<String>,
    pub seed_budget_tokens: Option<i32>,
    pub seed_eras: Option<i32>,
    pub read_only: bool,
}

/// Generate a slug from a name (for ID generation)
fn slugify(name: &str) -> String {
    name.to_lowercase()
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '-' })
        .collect::<String>()
        .split('-')
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("-")
}

/// Parse agent markdown file with YAML frontmatter
///
/// Supports Claude Code-compatible format:
/// ```markdown
/// ---
/// name: Agent Name
/// description: Description
/// models: [md]
/// onEscape: allow
/// ---
///
/// # Agent prompt content in markdown
/// ```
pub fn parse_agent_markdown(content: &str) -> Result<ParsedAgent, String> {
    let (frontmatter_str, prompt) = crate::markdown_frontmatter::split_yaml_frontmatter(content)?;

    // Parse YAML frontmatter
    let mut frontmatter: AgentFrontmatter = serde_yaml::from_str(frontmatter_str)
        .map_err(|e| format!("Failed to parse frontmatter: {}", e))?;
    crate::contextual_packages::normalize_bundles(&mut frontmatter.bundles)?;

    // Validate required fields
    if frontmatter.name.is_empty() {
        return Err("Agent name cannot be empty".to_string());
    }
    if frontmatter.description.is_empty() {
        return Err("Agent description cannot be empty".to_string());
    }
    for (key, present) in [
        ("tier", frontmatter.tier.is_some()),
        ("model", frontmatter.model.is_some()),
        ("backend", frontmatter.backend.is_some()),
    ] {
        if let Some(instruction) = present.then(|| retired_model_key(key)).flatten() {
            return Err(instruction);
        }
    }
    let models = match &frontmatter.models {
        Some(raw) => parse_allotment(raw)?,
        None => Vec::new(),
    };

    // Generate ID if not provided
    let (id, id_generated) = if let Some(id) = frontmatter.id {
        if id.is_empty() {
            return Err("Agent id cannot be empty if provided".to_string());
        }
        (id, false)
    } else {
        (slugify(&frontmatter.name), true)
    };

    let fence = frontmatter.fence.or_else(|| {
        Some(Fence::from_legacy(
            frontmatter.sandbox,
            frontmatter.on_escape,
        ))
    });

    Ok(ParsedAgent {
        id,
        id_generated,
        name: frontmatter.name,
        description: frontmatter.description,
        prompt,
        models,
        fence,
        hooks: frontmatter.hooks,
        skills: frontmatter.skills,
        icon: frontmatter.icon,
        bundles: frontmatter.bundles,
        seed_budget_tokens: frontmatter.seed_budget_tokens,
        seed_eras: frontmatter.seed_eras,
        read_only: frontmatter.read_only,
    })
}

/// Parameters for converting an agent to markdown
pub struct AgentExportData<'a> {
    #[allow(dead_code)]
    pub id: &'a str,
    pub name: &'a str,
    pub description: &'a str,
    pub models: &'a [AllotmentEntry],
    pub prompt: &'a str,
    pub fence: Option<Fence>,
    pub skills: Option<&'a [String]>,
    pub hooks: Option<&'a serde_json::Value>,
    /// Optional lucide icon name; an `icon:` line is emitted only when set.
    pub icon: Option<&'a str>,
    pub bundles: &'a [String],
    pub seed_budget_tokens: Option<i32>,
    pub seed_eras: Option<i32>,
    pub read_only: bool,
}

/// Convert agent to Claude Code-compatible markdown format for export.
///
/// The frontmatter is the [`AgentFrontmatter`] the loader deserializes,
/// serialized by `serde_yaml`, so every value the loader accepts is quoted
/// as YAML needs and the written file reloads to the same agent. Defaults
/// are omitted: no `id`, no `fence` when it is `ask`, no empty lists.
pub fn agent_to_markdown(data: AgentExportData) -> String {
    let AgentExportData {
        id: _,
        name,
        description,
        models,
        prompt,
        fence,
        skills,
        hooks,
        icon,
        bundles,
        seed_budget_tokens,
        seed_eras,
        read_only,
    } = data;

    let frontmatter = AgentFrontmatter {
        id: None,
        name: name.to_string(),
        description: description.to_string(),
        bundles: bundles.to_vec(),
        models: (!models.is_empty()).then(|| models.iter().map(ToString::to_string).collect()),
        seed_budget_tokens,
        seed_eras,
        read_only,
        icon: icon.map(str::to_string),
        fence: fence.filter(|f| *f != Fence::Ask),
        skills: skills
            .filter(|list| !list.is_empty())
            .map(<[String]>::to_vec),
        hooks: hooks.cloned(),
        tier: None,
        model: None,
        backend: None,
        sandbox: None,
        on_escape: None,
    };
    // Strings, integers, booleans, unit enums and a JSON value always have a
    // YAML form, so serialization cannot fail.
    let yaml = serde_yaml::to_string(&frontmatter).expect("agent frontmatter serializes");
    let yaml = yaml.strip_prefix("---\n").unwrap_or(&yaml);

    format!("---\n{yaml}---\n\n{prompt}")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An export with every optional field unset, for tests to override.
    fn export<'a>(name: &'a str, prompt: &'a str) -> AgentExportData<'a> {
        AgentExportData {
            id: "agent",
            name,
            description: "desc",
            models: &[],
            prompt,
            fence: None,
            skills: None,
            hooks: None,
            icon: None,
            bundles: &[],
            seed_budget_tokens: None,
            seed_eras: None,
            read_only: false,
        }
    }

    #[test]
    fn read_only_roundtrips_and_is_omitted_when_false() {
        let parsed =
            parse_agent_markdown("---\nname: Scout\ndescription: d\nreadOnly: true\n---\n\np")
                .unwrap();
        assert!(parsed.read_only);
        let markdown = agent_to_markdown(AgentExportData {
            read_only: true,
            ..export("Scout", "p")
        });
        assert!(markdown.contains("readOnly: true\n"), "{markdown}");
        assert!(parse_agent_markdown(&markdown).unwrap().read_only);

        let plain = agent_to_markdown(export("Plain", "p"));
        assert!(!plain.contains("readOnly"), "{plain}");
        assert!(!parse_agent_markdown(&plain).unwrap().read_only);
    }

    #[test]
    fn empty_tools_roundtrips_through_writer_and_loader() {
        // Mirrors exactly what the Settings agent form writes: no tools (the form
        // has no tools editor and passes `tools: []`) plus an allotment. This is
        // the save/load asymmetry from CAIRN-1656 — the written file must reload.
        let models = vec![
            AllotmentEntry::Pool("lg".into()),
            AllotmentEntry::parse("claude/fable").unwrap(),
        ];
        let markdown = agent_to_markdown(AgentExportData {
            models: &models,
            ..export("My Agent", "prompt")
        });
        let parsed = parse_agent_markdown(&markdown).expect("empty-tools agent must reload");
        assert_eq!(parsed.name, "My Agent");
        assert_eq!(parsed.models, models);
    }

    #[test]
    fn explicit_null_tools_field_is_accepted() {
        // Pre-fix files written by the old writer carry a bare `tools:` line,
        // which YAML parses as null. The loader must recover them, not reject.
        let content =
            "---\nname: Legacy\ndescription: legacy agent\ntools: \nmodels: [md]\n---\n\nprompt";
        let parsed = parse_agent_markdown(content).expect("null tools must parse");
        assert_eq!(parsed.name, "Legacy");
    }

    #[test]
    fn parses_crlf_frontmatter() {
        let content = "---\r\nname: Windows Agent\r\ndescription: A bundled agent with CRLF line endings\r\ntools: Read, Grep\r\n---\r\n\r\nPrompt";
        let parsed = parse_agent_markdown(content).expect("CRLF frontmatter must parse");
        assert_eq!(parsed.name, "Windows Agent");
        assert_eq!(parsed.prompt, "Prompt");
    }

    /// A file still naming a retired model key is refused with the
    /// instruction, never run on the workspace default in silence.
    #[test]
    fn retired_model_keys_are_refused_with_the_instruction() {
        for (line, key) in [
            ("tier: lg", "`tier:`"),
            ("model: sonnet", "`model:`"),
            ("backend: codex", "`backend:`"),
            ("backendPreference: codex", "`backend:`"),
        ] {
            let content = format!("---\nname: Old\ndescription: old agent\n{line}\n---\n\nprompt");
            let error = parse_agent_markdown(&content).unwrap_err();
            assert!(error.contains(key), "{line}: {error}");
        }
    }

    #[test]
    fn an_empty_or_malformed_allotment_is_refused() {
        let empty = "---\nname: A\ndescription: d\nmodels: []\n---\n\np";
        parse_agent_markdown(empty).unwrap_err();
        let malformed = "---\nname: A\ndescription: d\nmodels: [claude/]\n---\n\np";
        parse_agent_markdown(malformed).unwrap_err();
    }

    #[test]
    fn test_parse_claude_code_format() {
        let content = r#"---
name: Test Agent
description: A test agent
tools: Read, Grep, Glob
models: [sm, codex/gpt-5.6-luna]
permissionMode: plan
---

# Test Prompt

This is the agent's system prompt.
"#;

        let agent = parse_agent_markdown(content).unwrap();
        assert_eq!(agent.name, "Test Agent");
        assert_eq!(agent.id, "test-agent");
        assert!(agent.id_generated);
        assert_eq!(
            agent.models,
            vec![
                AllotmentEntry::Pool("sm".into()),
                AllotmentEntry::parse("codex/gpt-5.6-luna").unwrap()
            ]
        );
        assert!(agent.prompt.contains("# Test Prompt"));
    }

    #[test]
    fn test_parse_legacy_cairn_format() {
        let content = r#"---
id: test-agent
name: Test Agent
description: A test agent
runMode: plan
tools:
  - Read
  - Glob
version: 0.5.0
---

# Test Prompt

This is the agent's system prompt.
"#;

        let agent = parse_agent_markdown(content).unwrap();
        assert_eq!(agent.id, "test-agent");
        assert!(!agent.id_generated);
        assert_eq!(agent.name, "Test Agent");
    }

    #[test]
    fn test_slugify() {
        assert_eq!(slugify("DB Reader!"), "db-reader");
    }

    #[test]
    fn test_parse_missing_frontmatter() {
        let content = "# Just a prompt\n\nNo frontmatter here";
        assert!(parse_agent_markdown(content).is_err());
    }

    #[test]
    fn test_agent_to_markdown_with_skills() {
        let skills = vec!["api-conventions".to_string(), "error-handling".to_string()];
        let markdown = agent_to_markdown(AgentExportData {
            description: "Creates plans",
            fence: Some(Fence::Allow),
            skills: Some(&skills),
            ..export("Planner", "Plan stuff.")
        });

        assert!(!markdown.contains("ools"), "{markdown}");
        assert!(markdown.contains("skills:"));
        assert!(
            markdown.contains("skills:\n- api-conventions\n- error-handling\n"),
            "{markdown}"
        );
        assert!(markdown.contains("fence: allow"));
    }

    #[test]
    fn test_legacy_sandbox_on_escape_parsing() {
        let content = r#"---
name: Editor
description: Edits code
tools: Read
sandbox: full
onEscape: allow
---

Prompt
"#;

        let agent = parse_agent_markdown(content).unwrap();
        assert_eq!(agent.fence, Some(Fence::Allow));
    }

    /// Files imported from Claude Code plugins and older workspace files still
    /// carry `tools` and `disallowedTools`. Every agent gets the three Cairn
    /// verbs and nothing else is grantable, so both keys load and are ignored,
    /// in either the comma-separated or the YAML-list form, and a re-export
    /// drops them.
    #[test]
    fn retired_tool_list_keys_are_ignored() {
        for keys in [
            "tools: Read, Write, Edit, WebFetch\ndisallowedTools: Bash",
            "tools:\n  - Read\n  - mcp__deck__draw\ndisallowedTools:\n  - mcp__cairn__run",
            "tools:\ndisallowedTools:",
        ] {
            let content =
                format!("---\nname: Imported\ndescription: from a plugin\n{keys}\n---\n\nPrompt");
            let agent = parse_agent_markdown(&content)
                .unwrap_or_else(|error| panic!("{keys:?} must parse: {error}"));
            assert_eq!(agent.name, "Imported");
            assert_eq!(agent.prompt, "Prompt");
            let markdown = agent_to_markdown(export(&agent.name, &agent.prompt));
            assert!(!markdown.contains("ools"), "{keys:?}: {markdown}");
        }
    }

    #[test]
    fn test_hooks_roundtrip() {
        let content = r#"---
name: Builder
description: Builds things
tools: Read, Write
hooks:
  PreToolUse:
    - matcher: "Bash"
      hooks:
        - type: command
          command: "./scripts/validate.sh"
---

Build stuff.
"#;

        let agent = parse_agent_markdown(content).unwrap();
        assert!(agent.hooks.is_some());

        // Export and verify hooks are preserved
        let markdown = agent_to_markdown(AgentExportData {
            description: &agent.description,
            hooks: agent.hooks.as_ref(),
            ..export(&agent.name, &agent.prompt)
        });

        assert!(markdown.contains("hooks:"));
        assert!(markdown.contains("PreToolUse"));
    }

    #[test]
    fn test_icon_roundtrip() {
        let content = r#"---
name: Builder
description: Builds things
tools: Read, Write
icon: hammer
---

Build stuff.
"#;

        let agent = parse_agent_markdown(content).unwrap();
        assert_eq!(agent.icon.as_deref(), Some("hammer"));

        // Export and verify the icon line is preserved, then re-parse.
        let markdown = agent_to_markdown(AgentExportData {
            description: &agent.description,
            icon: agent.icon.as_deref(),
            bundles: &agent.bundles,
            ..export(&agent.name, &agent.prompt)
        });

        let reparsed = parse_agent_markdown(&markdown).unwrap();
        assert_eq!(reparsed.icon.as_deref(), Some("hammer"));
    }

    /// Every value the loader accepts must survive the writer: values that
    /// YAML would read as structure, a comment, another type or a block are
    /// quoted, and the reparsed agent carries them byte for byte.
    #[test]
    fn frontmatter_scalars_roundtrip() {
        let awkward = [
            "Owns one issue from plan to merge: plans, reviews",
            "# not a comment",
            "- leading dash",
            "'single'",
            "\"double\"",
            "line one\nline two",
            "trailing newline\n",
            "two trailing newlines\n\n",
            "ends with colon:",
            "yes",
            "null",
            "123",
            "[bracket",
            "{brace",
            "*star",
            "&anchor",
            "!tag",
            "|pipe",
            ">fold",
            "%percent",
            "a, b",
            " leading space",
            "---",
        ];
        let bundles = vec!["rust".to_string()];
        let hooks = serde_json::json!({
            "PreToolUse": [{ "matcher": "Bash: run", "hooks": [{ "type": "command", "command": "echo 'a: b' # c" }] }]
        });
        for value in awkward {
            let skills = vec![value.to_string(), "plain-skill".to_string()];
            let markdown = agent_to_markdown(AgentExportData {
                description: value,
                skills: Some(&skills),
                icon: Some(value),
                bundles: &bundles,
                hooks: Some(&hooks),
                ..export(value, "Prompt body.")
            });
            let parsed = parse_agent_markdown(&markdown)
                .unwrap_or_else(|error| panic!("{value:?} must reload: {error}\n{markdown}"));
            assert_eq!(parsed.name, value, "{markdown}");
            assert_eq!(parsed.description, value, "{markdown}");
            assert_eq!(parsed.icon.as_deref(), Some(value), "{markdown}");
            assert_eq!(parsed.skills.as_deref(), Some(&skills[..]), "{markdown}");
            assert_eq!(parsed.bundles, bundles, "{markdown}");
            assert_eq!(parsed.hooks.as_ref(), Some(&hooks), "{markdown}");
            assert_eq!(parsed.prompt, "Prompt body.", "{markdown}");

            // With every optional field unset the description is the last
            // field, so a block scalar ends right at the closing fence.
            let bare = agent_to_markdown(AgentExportData {
                description: value,
                ..export("Bare", "p")
            });
            let parsed = parse_agent_markdown(&bare)
                .unwrap_or_else(|error| panic!("{value:?} must reload: {error}\n{bare}"));
            assert_eq!(parsed.description, value, "{bare}");
        }
    }

    #[test]
    fn plain_values_stay_plain() {
        let markdown = agent_to_markdown(AgentExportData {
            description: "Creates plans",
            icon: Some("hammer"),
            ..export("Planner", "p")
        });
        assert!(
            markdown.starts_with("---\nname: Planner\ndescription: Creates plans\n"),
            "{markdown}"
        );
        assert!(markdown.contains("\nicon: hammer\n"), "{markdown}");
        assert!(markdown.ends_with("---\n\np"), "{markdown}");
    }

    #[test]
    fn test_icon_omitted_when_absent() {
        // An agent with no icon must not emit an `icon:` line and must reload
        // with `icon == None` — no save/load asymmetry for the optional field.
        let markdown = agent_to_markdown(export("Plain", "Do stuff."));

        let parsed = parse_agent_markdown(&markdown).unwrap();
        assert!(parsed.icon.is_none());
    }
}
