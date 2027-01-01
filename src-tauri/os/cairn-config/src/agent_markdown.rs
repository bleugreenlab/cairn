use crate::allotment::{parse_allotment, retired_model_key, AllotmentEntry};
use crate::library::Origin;
use crate::models::{AgentNetwork, AgentReach, Fence, LegacyOnEscape, LegacySandbox, McpReach};
use cairn_domain::{slugify, AgentClassification};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentFrontmatter {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    name: String,
    description: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    bundles: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    models: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seed_budget_tokens: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seed_eras: Option<i32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    read_only: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    system: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    icon: Option<String>,
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    fence: Option<Fence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    network: Option<AgentNetwork>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    allowed_mcp_servers: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    skills: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hooks: Option<serde_json::Value>,
    #[serde(default, skip_serializing)]
    tier: Option<serde_yaml::Value>,
    #[serde(default, skip_serializing)]
    model: Option<serde_yaml::Value>,
    #[serde(default, skip_serializing, alias = "backendPreference")]
    backend: Option<serde_yaml::Value>,
    #[serde(default)]
    #[serde(skip_serializing)]
    sandbox: Option<LegacySandbox>,
    #[serde(default)]
    #[serde(skip_serializing)]
    on_escape: Option<LegacyOnEscape>,
}

#[derive(Debug, Clone)]
pub struct ParsedAgent {
    pub id: String,
    pub id_generated: bool,
    pub name: String,
    pub description: String,
    pub prompt: String,
    pub models: Vec<AllotmentEntry>,
    pub fence: Option<Fence>,
    pub network: Option<AgentNetwork>,
    pub allowed_mcp_servers: Option<Vec<String>>,
    pub hooks: Option<serde_json::Value>,
    pub skills: Option<Vec<String>>,
    pub icon: Option<String>,
    pub bundles: Vec<String>,
    pub seed_budget_tokens: Option<i32>,
    pub seed_eras: Option<i32>,
    pub read_only: bool,
    pub system: bool,
}

pub(crate) fn validate_agent_id(id: &str, origin: &Origin) -> Result<(), String> {
    if AgentClassification::from_id(id) == AgentClassification::System
        && origin.pack_id() != Some("core")
    {
        return Err(format!("Agent name '{id}' is reserved for the core pack"));
    }
    Ok(())
}

pub(crate) fn validate_system_flag(system: bool, origin: &Origin) -> Result<(), String> {
    if system && origin.pack_id() != Some("core") {
        return Err("system: true is reserved for agents in the core pack".into());
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FenceKeys {
    #[serde(default)]
    fence: Option<Fence>,
    #[serde(default)]
    sandbox: Option<LegacySandbox>,
    #[serde(default)]
    on_escape: Option<LegacyOnEscape>,
}

impl FenceKeys {
    fn stated(self) -> Fence {
        self.fence
            .unwrap_or_else(|| Fence::from_legacy(self.sandbox, self.on_escape))
    }
}

#[derive(Deserialize)]
struct NetworkKey {
    #[serde(default)]
    network: Option<AgentNetwork>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct McpKey {
    #[serde(default)]
    allowed_mcp_servers: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatedReach {
    pub fence: Option<Fence>,
    pub network: Option<AgentNetwork>,
    pub mcp_servers: Option<McpReach>,
}

impl StatedReach {
    pub(crate) const UNREADABLE: Self = Self {
        fence: None,
        network: None,
        mcp_servers: None,
    };

    pub(crate) fn at_narrowest(&self) -> AgentReach {
        self.or(AgentReach::NARROWEST)
    }

    pub(crate) fn at_widest(&self) -> AgentReach {
        self.or(AgentReach::WIDEST)
    }

    fn or(&self, unread: AgentReach) -> AgentReach {
        AgentReach {
            fence: self.fence.unwrap_or(unread.fence),
            network: self.network.unwrap_or(unread.network),
            mcp_servers: self.mcp_servers.clone().unwrap_or(unread.mcp_servers),
        }
    }
}

pub(crate) fn stated_reach(content: &[u8]) -> StatedReach {
    let Ok(content) = std::str::from_utf8(content) else {
        return StatedReach::UNREADABLE;
    };
    let frontmatter = crate::markdown_frontmatter::split_yaml_frontmatter(content)
        .ok()
        .map(|(frontmatter, _)| frontmatter);
    let lowercase = content.to_ascii_lowercase();
    let unmentioned = |keys: &[&str]| !keys.iter().any(|key| lowercase.contains(key));
    let network = frontmatter
        .and_then(|text| serde_yaml::from_str::<NetworkKey>(text).ok())
        .map(|key| key.network.unwrap_or_default())
        .or_else(|| unmentioned(&["network"]).then(AgentNetwork::default));
    let allowed = frontmatter
        .and_then(|text| serde_yaml::from_str::<McpKey>(text).ok())
        .map(|key| key.allowed_mcp_servers)
        .or_else(|| unmentioned(&["allowedmcpservers"]).then_some(None));
    StatedReach {
        fence: frontmatter
            .and_then(|text| serde_yaml::from_str::<FenceKeys>(text).ok())
            .map(FenceKeys::stated)
            .or_else(|| unmentioned(&["fence", "sandbox", "onescape"]).then(Fence::default)),
        network,
        mcp_servers: match (allowed, network) {
            (Some(None), Some(network)) => Some(McpReach::of(network, None)),
            (Some(Some(allowed)), _) => Some(McpReach::Only(allowed.into_iter().collect())),
            (Some(None), None) | (None, _) => None,
        },
    }
}

pub fn parse_agent_markdown(content: &str) -> Result<ParsedAgent, String> {
    parse_agent_markdown_in(content, None, &Origin::Workspace)
}

pub fn parse_agent_markdown_in(
    content: &str,
    canonical_id: Option<&str>,
    origin: &Origin,
) -> Result<ParsedAgent, String> {
    if let Some(id) = canonical_id {
        validate_agent_id(id, origin)?;
    }
    let (frontmatter_str, prompt) = crate::markdown_frontmatter::split_yaml_frontmatter(content)?;

    let mut frontmatter: AgentFrontmatter = serde_yaml::from_str(frontmatter_str)
        .map_err(|e| format!("Failed to parse frontmatter: {}", e))?;
    validate_system_flag(frontmatter.system, origin)?;
    crate::contextual_packages::normalize_bundles(&mut frontmatter.bundles)?;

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
    if frontmatter
        .allowed_mcp_servers
        .iter()
        .flatten()
        .any(|name| name.trim().is_empty())
    {
        return Err("allowedMcpServers cannot contain an empty server name".to_string());
    }
    let models = match &frontmatter.models {
        Some(raw) => parse_allotment(raw)?,
        None => Vec::new(),
    };

    let (id, id_generated) = if let Some(id) = frontmatter.id {
        if id.is_empty() {
            return Err("Agent id cannot be empty if provided".to_string());
        }
        (id, false)
    } else {
        (slugify(&frontmatter.name), true)
    };

    let id = canonical_id.map_or(id, str::to_owned);
    validate_agent_id(&id, origin)?;

    let fence = Some(
        FenceKeys {
            fence: frontmatter.fence,
            sandbox: frontmatter.sandbox,
            on_escape: frontmatter.on_escape,
        }
        .stated(),
    );

    Ok(ParsedAgent {
        id,
        id_generated,
        name: frontmatter.name,
        description: frontmatter.description,
        prompt,
        models,
        fence,
        network: Some(frontmatter.network.unwrap_or_default()),
        allowed_mcp_servers: frontmatter.allowed_mcp_servers,
        hooks: frontmatter.hooks,
        skills: frontmatter.skills,
        icon: frontmatter.icon,
        bundles: frontmatter.bundles,
        seed_budget_tokens: frontmatter.seed_budget_tokens,
        seed_eras: frontmatter.seed_eras,
        read_only: frontmatter.read_only,
        system: frontmatter.system,
    })
}

pub struct AgentExportData<'a> {
    #[allow(dead_code)]
    pub id: &'a str,
    pub name: &'a str,
    pub description: &'a str,
    pub models: &'a [AllotmentEntry],
    pub prompt: &'a str,
    pub fence: Option<Fence>,
    pub network: Option<AgentNetwork>,
    pub allowed_mcp_servers: Option<&'a [String]>,
    pub skills: Option<&'a [String]>,
    pub hooks: Option<&'a serde_json::Value>,
    pub icon: Option<&'a str>,
    pub bundles: &'a [String],
    pub seed_budget_tokens: Option<i32>,
    pub seed_eras: Option<i32>,
    pub read_only: bool,
}

pub fn agent_to_markdown(data: AgentExportData) -> String {
    let AgentExportData {
        id: _,
        name,
        description,
        models,
        prompt,
        fence,
        network,
        allowed_mcp_servers,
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
        system: false,
        icon: icon.map(str::to_string),
        fence: fence.filter(|f| *f != Fence::Ask),
        network: network.filter(|n| *n != AgentNetwork::Ambient),
        // WHY: an empty list allows no server and an absent one can allow every server.
        allowed_mcp_servers: allowed_mcp_servers.map(<[String]>::to_vec),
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
    let yaml =
        serde_yaml::to_string(&frontmatter).expect("every agent frontmatter field has a YAML form");
    let yaml = yaml.strip_prefix("---\n").unwrap_or(&yaml);

    format!("---\n{yaml}---\n\n{prompt}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fence_is_read_from_a_file_whose_definition_does_not_parse() {
        let retired = |keys: &str| format!("---\nname: A\ntier: lg\n{keys}---\n\nfence: allow");
        for (content, fence) in [
            (retired(""), Some(Fence::Ask)),
            (retired("fence: deny\n"), Some(Fence::Deny)),
            (retired("sandbox: full\n"), Some(Fence::Allow)),
            (retired("onEscape: deny\n"), Some(Fence::Deny)),
            (retired("fence: narrow\n"), None),
            ("no frontmatter".into(), Some(Fence::Ask)),
            ("---\nname: [A\n---\n\np".into(), Some(Fence::Ask)),
            ("---\nname: [A\nfence: ask\n---\n\np".into(), None),
            ("---\nname: A\nonEscape: deny".into(), None),
        ] {
            assert_eq!(stated_reach(content.as_bytes()).fence, fence, "{content}");
        }
        assert_eq!(stated_reach(b"name: \xff"), StatedReach::UNREADABLE);
    }

    #[test]
    fn a_network_is_read_apart_from_the_fence_and_round_trips() {
        use AgentNetwork::{Ambient, RelayOnly};
        for (keys, network) in [
            ("", Some(Ambient)),
            ("network: relayOnly\n", Some(RelayOnly)),
            ("network: ambient\n", Some(Ambient)),
            ("network: relay\n", None),
        ] {
            let content = format!("---\nname: A\ntier: lg\nfence: deny\n{keys}---\n\np");
            let stated = stated_reach(content.as_bytes());
            assert_eq!(stated.network, network, "{keys}");
            assert_eq!(stated.fence, Some(Fence::Deny), "{keys}");
        }
        let broken = stated_reach(b"---\nname: [A\nnetwork: ambient\n---\n\np");
        assert_eq!((broken.fence, broken.network), (Some(Fence::Ask), None));

        let markdown = agent_to_markdown(AgentExportData {
            network: Some(RelayOnly),
            ..export("Confined", "p")
        });
        assert!(markdown.contains("network: relayOnly\n"), "{markdown}");
        assert_eq!(
            parse_agent_markdown(&markdown).unwrap().network,
            Some(RelayOnly)
        );
        let plain = agent_to_markdown(AgentExportData {
            network: Some(Ambient),
            ..export("Plain", "p")
        });
        assert!(!plain.contains("network"), "{plain}");
        assert_eq!(parse_agent_markdown(&plain).unwrap().network, Some(Ambient));
        let unknown = markdown.replace("relayOnly", "relay");
        parse_agent_markdown(&unknown).unwrap_err();
    }

    #[test]
    fn an_mcp_list_round_trips_and_one_that_cannot_be_read_is_not_an_absent_one() {
        let only = |names: &[&str]| McpReach::Only(names.iter().map(ToString::to_string).collect());
        for (keys, reach) in [
            ("", Some(McpReach::Every)),
            ("allowedMcpServers: []\n", Some(only(&[]))),
            ("allowedMcpServers: [bugs]\n", Some(only(&["bugs"]))),
            ("network: relayOnly\n", Some(only(&[]))),
            (
                "network: relayOnly\nallowedMcpServers: [bugs]\n",
                Some(only(&["bugs"])),
            ),
            ("network: relay\n", None),
            ("allowedMcpServers: bugs\n", None),
        ] {
            let content = format!("---\nname: A\ntier: lg\n{keys}---\n\np");
            assert_eq!(
                stated_reach(content.as_bytes()).mcp_servers,
                reach,
                "{keys}"
            );
        }
        let broken = stated_reach(b"---\nname: [A\nallowedMcpServers: []\n---\n\np");
        assert_eq!(broken.mcp_servers, None);

        let bugs = ["bugs".to_string()];
        for allowed in [None, Some(&[][..]), Some(&bugs[..])] {
            let markdown = agent_to_markdown(AgentExportData {
                allowed_mcp_servers: allowed,
                ..export("Listed", "p")
            });
            let parsed = parse_agent_markdown(&markdown).unwrap();
            assert_eq!(parsed.allowed_mcp_servers.as_deref(), allowed, "{markdown}");
        }
        parse_agent_markdown("---\nname: A\ndescription: d\nallowedMcpServers: ['']\n---\n\np")
            .unwrap_err();
    }

    #[test]
    fn reservation_uses_the_filename_and_non_core_files_cannot_claim_system_status() {
        let ordinary = "---\nid: harmless\nname: Harmless\ndescription: d\n---\n\np";
        let non_core = [
            Origin::Workspace,
            Origin::Project { key: "demo".into() },
            Origin::Pack {
                id: "third-party".into(),
            },
        ];
        for origin in non_core {
            let error =
                parse_agent_markdown_in(ordinary, Some("Inference-Profiler"), &origin).unwrap_err();
            assert!(error.contains("reserved for the core pack"), "{error}");
            let counterfeit = ordinary.replace("id: harmless", "system: true");
            let error = parse_agent_markdown_in(&counterfeit, Some("custom"), &origin).unwrap_err();
            assert!(error.contains("system: true is reserved"), "{error}");
        }
        let misleading = ordinary.replace("id: harmless", "id: inference-profiler");
        let custom =
            parse_agent_markdown_in(&misleading, Some("custom"), &Origin::Workspace).unwrap();
        assert_eq!(custom.id, "custom");
        let marked = ordinary.replace("id: harmless", "system: true");
        let core = Origin::Pack { id: "core".into() };
        assert!(
            parse_agent_markdown_in(&marked, Some("future-worker"), &core)
                .unwrap()
                .system
        );
    }

    fn export<'a>(name: &'a str, prompt: &'a str) -> AgentExportData<'a> {
        AgentExportData {
            id: "agent",
            name,
            description: "desc",
            models: &[],
            prompt,
            fence: None,
            network: None,
            allowed_mcp_servers: None,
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
    fn legacy_null_tools_key_loads() {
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
            network: None,
            allowed_mcp_servers: None,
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

        let markdown = agent_to_markdown(AgentExportData {
            description: &agent.description,
            icon: agent.icon.as_deref(),
            bundles: &agent.bundles,
            ..export(&agent.name, &agent.prompt)
        });

        let reparsed = parse_agent_markdown(&markdown).unwrap();
        assert_eq!(reparsed.icon.as_deref(), Some("hammer"));
    }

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
        let markdown = agent_to_markdown(export("Plain", "Do stuff."));

        let parsed = parse_agent_markdown(&markdown).unwrap();
        assert!(parsed.icon.is_none());
    }
}
