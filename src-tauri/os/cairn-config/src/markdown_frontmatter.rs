pub fn split_yaml_frontmatter(content: &str) -> Result<(&str, String), String> {
    let content = content.strip_prefix('\u{feff}').unwrap_or(content);
    let after_start = content
        .strip_prefix("---\n")
        .or_else(|| content.strip_prefix("---\r\n"))
        .ok_or_else(|| "Missing frontmatter start delimiter".to_string())?;

    // WHY: the frontmatter keeps its final line break, which a block scalar in
    // the last field reads as part of its value.
    let (frontmatter_end, prompt_start) = match after_start.find("\n---\n") {
        Some(idx) => (idx + "\n".len(), idx + "\n---\n".len()),
        None => match after_start.find("\r\n---\r\n") {
            Some(idx) => (idx + "\r\n".len(), idx + "\r\n---\r\n".len()),
            None => return Err("Missing frontmatter end delimiter".to_string()),
        },
    };

    let frontmatter = &after_start[..frontmatter_end];
    let prompt = after_start[prompt_start..].trim().to_string();
    Ok((frontmatter, prompt))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tolerates_utf8_bom_before_frontmatter() {
        let (frontmatter, prompt) =
            split_yaml_frontmatter("\u{feff}---\r\nname: test\r\n---\r\n\r\nPrompt").unwrap();
        assert_eq!(frontmatter, "name: test\r\n");
        assert_eq!(prompt, "Prompt");
    }
}
