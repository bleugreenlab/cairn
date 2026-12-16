/// Split markdown with YAML frontmatter into the raw frontmatter body and prompt.
///
/// Markdown frontmatter delimiters are line-oriented, so accept both LF and CRLF
/// files. Windows installers and editors can materialize bundled Markdown with
/// CRLF endings; requiring the literal `---\n` byte sequence makes valid files
/// look delimiter-free.
pub fn split_yaml_frontmatter(content: &str) -> Result<(&str, String), String> {
    let content = content.strip_prefix('\u{feff}').unwrap_or(content);
    let after_start = content
        .strip_prefix("---\n")
        .or_else(|| content.strip_prefix("---\r\n"))
        .ok_or_else(|| "Missing frontmatter start delimiter".to_string())?;

    // The frontmatter keeps the line break that ends its last line: a block
    // scalar (`|`) in the last field reads that break as part of its value.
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
