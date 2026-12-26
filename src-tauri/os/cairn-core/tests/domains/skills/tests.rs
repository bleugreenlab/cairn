use cairn_core::models::slugify;
use cairn_core::skills::*;

#[test]
fn skill_parent_metadata_round_trips_and_requires_a_distinct_string_slug() {
    let prefix = "---\nname: child\ndescription: A child\n";
    let plain = parse_skill_markdown(&format!("{prefix}---\n\nBody")).unwrap();
    assert_eq!(plain.parent, None);
    let scalars = format!(
            "{prefix}metadata:\n  version: 1.0\n  internal: true\n  display-name: 2.0\n  parent: guide\n---\n\nBody"
        );
    let parsed = parse_skill_markdown(&scalars).unwrap();
    assert_eq!(parsed.name, "2.0");
    assert_eq!(parsed.parent.as_deref(), Some("guide"));
    let markdown = skill_to_markdown_spec(SkillExportDataSpec {
        slug: "child",
        display_name: "Child Tools",
        parent: Some("123"),
        description: "A child",
        allowed_tools: None,
        bundles: &[],
        prompt: "Body",
    });
    let parsed = parse_skill_markdown(&markdown).unwrap();
    assert_eq!(parsed.parent.as_deref(), Some("123"));
    assert_eq!(parsed.name, "Child Tools");
    for invalid in ["123", "null", "[parent]", "Bad-Parent", "child"] {
        let content = format!("{prefix}metadata:\n  parent: {invalid}\n---\n\nBody");
        assert!(parse_skill_markdown(&content).is_err(), "{invalid}");
    }
}

#[test]
fn test_parse_skill_markdown_legacy() {
    let content = r#"---
name: Code Review
description: Review code for quality and best practices
allowedTools: Read, Grep, Glob
model: sonnet
---

# Code Review

Review the code thoroughly, checking for:
- Bug risks
- Performance issues
- Security vulnerabilities
"#;

    let result = parse_skill_markdown(content);
    assert!(result.is_ok());

    let skill = result.unwrap();
    assert_eq!(skill.name, "Code Review");
    assert_eq!(skill.id, "code-review");
    assert!(skill.id_generated);
    assert_eq!(
        skill.allowed_tools,
        Some(vec![
            "Read".to_string(),
            "Grep".to_string(),
            "Glob".to_string()
        ])
    );
    assert!(skill.prompt.contains("# Code Review"));
}

#[test]
fn test_parse_spec_format() {
    let content = r#"---
name: testing
description: Test structure and patterns
allowed-tools: Read Grep Glob
metadata:
  model: sonnet
  display-name: Testing
---

# Testing

Test content here.
"#;

    let result = parse_skill_markdown(content).unwrap();
    assert_eq!(result.name, "Testing");
    assert_eq!(result.id, "testing");
    assert_eq!(
        result.allowed_tools,
        Some(vec![
            "Read".to_string(),
            "Grep".to_string(),
            "Glob".to_string()
        ])
    );
}

#[test]
fn test_parse_legacy_array_format() {
    let content = r#"---
name: Array Tools
description: Skill with YAML array tools
allowedTools:
  - Read
  - Glob
---

Prompt here.
"#;

    let result = parse_skill_markdown(content).unwrap();
    assert_eq!(
        result.allowed_tools,
        Some(vec!["Read".to_string(), "Glob".to_string()])
    );
}

#[test]
fn parses_crlf_frontmatter() {
    let content = "---\r\nname: windows-skill\r\ndescription: A bundled skill with CRLF line endings\r\n---\r\n\r\nPrompt";
    let parsed = parse_skill_markdown(content).expect("CRLF frontmatter must parse");
    assert_eq!(parsed.id, "windows-skill");
    assert_eq!(parsed.name, "windows-skill");
    assert_eq!(parsed.prompt, "Prompt");
}

#[test]
fn test_parse_skill_no_tools() {
    let content = r#"---
name: Simple Skill
description: A skill without tool restrictions
---

Do something simple.
"#;

    let result = parse_skill_markdown(content).unwrap();
    assert!(result.allowed_tools.is_none());
}

#[test]
fn generated_skill_ids_are_valid_skill_names() {
    for name in ["DB Reader!", "Réviseur", "日本", "!!!"] {
        validate_skill_name(&slugify(name)).unwrap();
    }
}

#[test]
fn test_parse_missing_frontmatter() {
    let content = "# Just a prompt\n\nNo frontmatter here";
    let result = parse_skill_markdown(content);
    assert!(result.is_err());
}

#[test]
fn test_export_spec_compliant() {
    let tools = vec!["Read".to_string(), "Grep".to_string()];
    let markdown = skill_to_markdown_spec(SkillExportDataSpec {
        parent: None,
        slug: "testing",
        display_name: "Testing",
        description: "A test skill",
        allowed_tools: Some(&tools),
        bundles: &["coding".into()],
        prompt: "# Test Prompt\n\nThis is the prompt.",
    });

    assert!(markdown.contains("name: testing"));
    assert!(markdown.contains("allowed-tools: Read Grep"));
    assert!(!markdown.contains("display-name"));
    assert!(markdown.contains("# Test Prompt"));
}

#[test]
fn test_export_with_display_name() {
    let markdown = skill_to_markdown_spec(SkillExportDataSpec {
        parent: None,
        slug: "code-review",
        display_name: "Code Review Pro",
        description: "Reviews code",
        allowed_tools: None,
        bundles: &[],
        prompt: "Prompt.",
    });

    assert!(markdown.contains("display-name: Code Review Pro"));
}

#[test]
fn test_skill_to_markdown_compat() {
    let tools = vec!["Read".to_string(), "Grep".to_string()];
    let markdown = skill_to_markdown(SkillExportData {
        name: "Test Skill",
        description: "A test skill",
        allowed_tools: Some(&tools),
        prompt: "# Test Prompt\n\nThis is the prompt.",
    });

    assert!(markdown.contains("name: Test Skill"));
    assert!(markdown.contains("allowed-tools: Read Grep"));
    assert!(markdown.contains("# Test Prompt"));
}

#[test]
fn test_validate_skill_name_valid() {
    assert!(validate_skill_name("my-skill-123").is_ok());
    assert!(validate_skill_name("a").is_ok());
}

#[test]
fn test_validate_skill_name_invalid() {
    assert!(validate_skill_name("").is_err());
    assert!(validate_skill_name("Code Review").is_err());
    assert!(validate_skill_name("-leading").is_err());
    assert!(validate_skill_name("trailing-").is_err());
    assert!(validate_skill_name("double--hyphen").is_err());
    let long_name = "a".repeat(65);
    assert!(validate_skill_name(&long_name).is_err());
}

#[test]
fn test_replace_section_basic() {
    let prompt =
        "# Intro\n\nSome intro text.\n\n## Details\n\nOld details.\n\n## Conclusion\n\nEnd.";
    let result = replace_section_in_prompt(prompt, "## Details", "New details here.").unwrap();
    assert!(result.contains("New details here."));
    assert!(!result.contains("Old details."));
    assert!(result.contains("## Conclusion"));
    assert!(result.contains("# Intro"));
}

#[test]
fn test_replace_section_at_end() {
    let prompt = "# Intro\n\nText.\n\n## Last\n\nOld last.";
    let result = replace_section_in_prompt(prompt, "## Last", "New last.").unwrap();
    assert!(result.contains("New last."));
    assert!(!result.contains("Old last."));
}

#[test]
fn test_replace_section_not_found() {
    let prompt = "# Intro\n\nText.";
    let result = replace_section_in_prompt(prompt, "## Missing", "Content");
    assert!(result.is_err());
}

#[test]
fn test_replace_section_preserves_sub_headings() {
    let prompt = "## A\n\nA content.\n\n### A1\n\nSub content.\n\n## B\n\n### B1\n\nB sub.";
    let result = replace_section_in_prompt(prompt, "## A", "Replaced A.").unwrap();
    assert!(result.contains("Replaced A."));
    assert!(!result.contains("A content."));
    assert!(!result.contains("Sub content."));
    assert!(result.contains("## B"));
    assert!(result.contains("### B1"));
    assert!(result.contains("B sub."));
}

#[test]
fn test_replace_section_higher_level_heading_stops() {
    let prompt = "## Section\n\nContent.\n\n# Top Level\n\nTop content.";
    let result = replace_section_in_prompt(prompt, "## Section", "New content.").unwrap();
    assert!(result.contains("New content."));
    assert!(result.contains("# Top Level"));
    assert!(result.contains("Top content."));
}

#[test]
fn test_skill_to_markdown_emits_display_name() {
    let tools = vec!["Read".to_string()];
    let markdown = skill_to_markdown(SkillExportData {
        name: "TestNG Framework",
        description: "Testing tool",
        allowed_tools: Some(&tools),
        prompt: "Prompt.",
    });

    assert!(markdown.contains("display-name: TestNG Framework"));
}

#[test]
fn test_validate_skill_name_boundary_64_chars() {
    let name = "a".repeat(64);
    assert!(validate_skill_name(&name).is_ok());
}

#[test]
fn every_core_pack_skill_parses_under_its_directory_name() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packs/core/skills");
    let mut parsed = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(&root).unwrap() {
        let dir = entry.unwrap().path();
        let file = dir.join("SKILL.md");
        if !file.is_file() {
            continue;
        }
        let skill = parse_skill_markdown(&std::fs::read_to_string(&file).unwrap())
            .unwrap_or_else(|error| panic!("{}: {error}", file.display()));
        assert_eq!(
            skill.id,
            dir.file_name().unwrap().to_string_lossy(),
            "{}",
            file.display()
        );
        parsed.insert(skill.id, skill.parent);
    }
    assert!(!parsed.is_empty());
    for (id, parent) in &parsed {
        cairn_core::config::skills::validate_group_relationship(&parsed, id, parent.as_deref())
            .unwrap();
    }
}
