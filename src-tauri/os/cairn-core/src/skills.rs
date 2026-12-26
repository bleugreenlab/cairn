use crate::models::slugify;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SkillFrontmatter {
    name: String,
    description: String,
    #[serde(
        default,
        alias = "allowedTools",
        deserialize_with = "deserialize_allowed_tools",
        skip_serializing_if = "Option::is_none"
    )]
    allowed_tools: Option<AllowedToolsValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    license: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    compatibility: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metadata: Option<SkillMetadata>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    bundles: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AllowedToolsValue(Vec<String>);

impl Serialize for AllowedToolsValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.0.join(" "))
    }
}

impl AllowedToolsValue {
    pub fn tools(&self) -> &[String] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

fn deserialize_allowed_tools<'de, D>(deserializer: D) -> Result<Option<AllowedToolsValue>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de;

    struct ToolsVisitor;

    impl<'de> de::Visitor<'de> for ToolsVisitor {
        type Value = Option<AllowedToolsValue>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str(
                "a space-delimited string, comma-separated string, array of strings, or null",
            )
        }

        fn visit_none<E>(self) -> Result<Option<AllowedToolsValue>, E>
        where
            E: de::Error,
        {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Option<AllowedToolsValue>, E>
        where
            E: de::Error,
        {
            Ok(None)
        }

        fn visit_str<E>(self, value: &str) -> Result<Option<AllowedToolsValue>, E>
        where
            E: de::Error,
        {
            if value.is_empty() {
                return Ok(None);
            }
            let tools: Vec<String> = if value.contains(',') {
                value
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            } else {
                value.split_whitespace().map(|s| s.to_string()).collect()
            };
            if tools.is_empty() {
                Ok(None)
            } else {
                Ok(Some(AllowedToolsValue(tools)))
            }
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Option<AllowedToolsValue>, A::Error>
        where
            A: de::SeqAccess<'de>,
        {
            let mut tools = Vec::new();
            while let Some(tool) = seq.next_element::<String>()? {
                tools.push(tool);
            }
            if tools.is_empty() {
                Ok(None)
            } else {
                Ok(Some(AllowedToolsValue(tools)))
            }
        }
    }

    deserializer.deserialize_any(ToolsVisitor)
}

#[derive(Debug, Clone)]
pub struct ParsedSkill {
    pub id: String,
    pub parent: Option<String>,
    pub id_generated: bool,
    pub name: String,
    pub description: String,
    pub prompt: String,
    pub allowed_tools: Option<Vec<String>>,
    pub bundles: Vec<String>,
}

pub fn validate_skill_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("Skill name cannot be empty".to_string());
    }
    if name.len() > 64 {
        return Err("Skill name must be 64 characters or fewer".to_string());
    }
    if name.starts_with('-') || name.ends_with('-') {
        return Err("Skill name cannot start or end with a hyphen".to_string());
    }
    if name.contains("--") {
        return Err("Skill name cannot contain consecutive hyphens".to_string());
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return Err(
            "Skill name must contain only lowercase letters, digits, and hyphens".to_string(),
        );
    }
    Ok(())
}

#[derive(Debug, Clone, Default, Serialize)]
struct SkillMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    parent: Option<serde_yaml::Value>,
    #[serde(flatten)]
    other: HashMap<String, String>,
}

impl<'de> Deserialize<'de> for SkillMetadata {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::{Error, MapAccess, Visitor};

        struct MetadataVisitor;

        impl<'de> Visitor<'de> for MetadataVisitor {
            type Value = SkillMetadata;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a skill metadata map")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut metadata = SkillMetadata::default();
                while let Some(key) = map.next_key::<String>()? {
                    if key == "parent" {
                        if metadata.parent.is_some() {
                            return Err(A::Error::duplicate_field("parent"));
                        }
                        metadata.parent = Some(map.next_value()?);
                    } else {
                        metadata.other.insert(key, map.next_value()?);
                    }
                }
                Ok(metadata)
            }
        }

        deserializer.deserialize_map(MetadataVisitor)
    }
}

pub fn validate_skill_parent(id: &str, parent: Option<&str>) -> Result<(), String> {
    if let Some(parent) = parent {
        validate_skill_name(parent).map_err(|error| format!("Invalid metadata.parent: {error}"))?;
        if parent == id {
            return Err(format!("Skill {id} cannot be its own parent"));
        }
    }
    Ok(())
}

pub fn parse_skill_markdown(content: &str) -> Result<ParsedSkill, String> {
    let (frontmatter_str, prompt) = crate::markdown_frontmatter::split_yaml_frontmatter(content)?;

    let mut frontmatter: SkillFrontmatter = serde_yaml::from_str(frontmatter_str)
        .map_err(|e| format!("Failed to parse frontmatter: {}", e))?;
    crate::config::contextual_packages::normalize_bundles(&mut frontmatter.bundles)?;

    if frontmatter.name.is_empty() {
        return Err("Skill name cannot be empty".to_string());
    }
    if frontmatter.description.is_empty() {
        return Err("Skill description cannot be empty".to_string());
    }

    let allowed_tools = frontmatter
        .allowed_tools
        .map(|atv| atv.0)
        .filter(|v| !v.is_empty());

    let (id, id_generated) = if let Some(id) = frontmatter.id {
        if id.is_empty() {
            return Err("Skill id cannot be empty if provided".to_string());
        }
        (id, false)
    } else {
        (slugify(&frontmatter.name), true)
    };

    let parent = frontmatter
        .metadata
        .as_ref()
        .and_then(|m| m.parent.as_ref())
        .map(|value| {
            value
                .as_str()
                .ok_or("metadata.parent must be a string")
                .map(str::to_owned)
        })
        .transpose()?;
    validate_skill_parent(&id, parent.as_deref())?;
    let display_name = frontmatter
        .metadata
        .as_ref()
        .and_then(|m| m.other.get("display-name").cloned())
        .unwrap_or(frontmatter.name);

    Ok(ParsedSkill {
        id,
        parent,
        id_generated,
        name: display_name,
        description: frontmatter.description,
        prompt,
        allowed_tools,
        bundles: frontmatter.bundles,
    })
}

pub struct SkillExportData<'a> {
    pub name: &'a str,
    pub description: &'a str,
    pub allowed_tools: Option<&'a [String]>,
    pub prompt: &'a str,
}

pub fn skill_to_markdown(data: SkillExportData) -> String {
    let SkillExportData {
        name,
        description,
        allowed_tools,
        prompt,
    } = data;

    let mut frontmatter = format!("---\nname: {}\ndescription: {}\n", name, description);

    if let Some(tools) = allowed_tools {
        if !tools.is_empty() {
            frontmatter.push_str(&format!("allowed-tools: {}\n", tools.join(" ")));
        }
    }

    let slug = slugify(name);
    let needs_display_name = name != slug && titlecase(&slug) != name;

    if needs_display_name {
        frontmatter.push_str("metadata:\n");
        if needs_display_name {
            frontmatter.push_str(&format!("  display-name: {}\n", name));
        }
    }

    frontmatter.push_str("---\n\n");
    frontmatter.push_str(prompt);

    frontmatter
}

pub struct SkillExportDataSpec<'a> {
    pub parent: Option<&'a str>,
    pub slug: &'a str,
    pub display_name: &'a str,
    pub description: &'a str,
    pub allowed_tools: Option<&'a [String]>,
    pub bundles: &'a [String],
    pub prompt: &'a str,
}

pub fn skill_to_markdown_spec(data: SkillExportDataSpec) -> String {
    let SkillExportDataSpec {
        parent,
        slug,
        display_name,
        description,
        allowed_tools,
        bundles,
        prompt,
    } = data;

    let mut frontmatter = format!("---\nname: {}\ndescription: {}\n", slug, description);

    if let Some(tools) = allowed_tools {
        if !tools.is_empty() {
            frontmatter.push_str(&format!("allowed-tools: {}\n", tools.join(" ")));
        }
    }

    if !bundles.is_empty() {
        frontmatter.push_str(&format!("bundles: [{}]\n", bundles.join(", ")));
    }

    let needs_display_name = display_name != slug && titlecase(slug) != display_name;

    if needs_display_name || parent.is_some() {
        frontmatter.push_str("metadata:\n");
        if needs_display_name {
            frontmatter.push_str(&format!("  display-name: {}\n", display_name));
        }
        if let Some(parent) = parent {
            frontmatter.push_str(&format!("  parent: '{parent}'\n"));
        }
    }

    frontmatter.push_str("---\n\n");
    frontmatter.push_str(prompt);

    frontmatter
}

pub fn titlecase_slug(slug: &str) -> String {
    titlecase(slug)
}

fn titlecase(slug: &str) -> String {
    slug.split('-')
        .map(|word| {
            let mut chars = word.chars();
            match chars.next() {
                None => String::new(),
                Some(c) => {
                    let mut s = c.to_uppercase().to_string();
                    s.extend(chars);
                    s
                }
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn replace_section_in_prompt(
    prompt: &str,
    heading: &str,
    new_content: &str,
) -> Result<String, String> {
    let heading_trimmed = heading.trim();

    let level = heading_trimmed.chars().take_while(|&c| c == '#').count();
    if level == 0 {
        return Err("Heading must start with '#'".to_string());
    }
    let heading_prefix = "#".repeat(level);

    let lines: Vec<&str> = prompt.lines().collect();

    let start_idx = lines
        .iter()
        .position(|line| {
            let trimmed = line.trim();
            trimmed == heading_trimmed
                || (trimmed.starts_with(&heading_prefix)
                    && !trimmed.starts_with(&format!("{}#", heading_prefix))
                    && trimmed[level..].trim() == heading_trimmed[level..].trim())
        })
        .ok_or_else(|| format!("Heading not found: {}", heading_trimmed))?;

    let end_idx = lines
        .iter()
        .enumerate()
        .skip(start_idx + 1)
        .find(|(_, line)| {
            let trimmed = line.trim();
            if !trimmed.starts_with('#') {
                return false;
            }
            let line_level = trimmed.chars().take_while(|&c| c == '#').count();
            line_level <= level
        })
        .map(|(i, _)| i)
        .unwrap_or(lines.len());

    let mut result = Vec::new();
    result.extend_from_slice(&lines[..=start_idx]);
    result.push("");
    for line in new_content.lines() {
        result.push(line);
    }
    if end_idx < lines.len() {
        result.push("");
        result.extend_from_slice(&lines[end_idx..]);
    }

    Ok(result.join("\n"))
}
