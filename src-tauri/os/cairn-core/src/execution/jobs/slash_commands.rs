use super::*;

pub fn resolve_skill_slash_command(
    orch: &Orchestrator,
    message: &str,
    project_id: &str,
) -> Result<String, String> {
    let mut skill_blocks: Vec<String> = Vec::new();
    let mut roots = None;

    for word in message.split_whitespace() {
        if !word.starts_with('/') {
            continue;
        }
        let id = &word[1..];
        if id.is_empty() || id == "compact" {
            continue;
        }
        let roots = match &roots {
            Some(roots) => roots,
            None => roots.insert(orch.library_roots(Some(project_id))?),
        };
        if let Ok(Some(skill)) = crate::config::skills::get_skill(roots, id) {
            skill_blocks.push(format!(
                "<skill name=\"{}\">\n{}\n</skill>",
                skill.name, skill.prompt
            ));
        }
    }

    if skill_blocks.is_empty() {
        return Ok(message.to_string());
    }

    Ok(format!("{}\n\n{}", skill_blocks.join("\n\n"), message))
}
