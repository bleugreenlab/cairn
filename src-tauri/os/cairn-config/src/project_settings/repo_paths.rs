pub(super) fn validate_repo_relative(path: &str) -> Result<(), String> {
    if path.trim().is_empty() {
        return Err("a path is blank".into());
    }
    if path.contains('\0') {
        return Err(format!("`{path}` contains a NUL byte"));
    }
    let drive = path.as_bytes().get(1) == Some(&b':');
    if path.starts_with('/') || path.starts_with('\\') || drive {
        return Err(format!("`{path}` is absolute; paths are repo-relative"));
    }
    if path.split(['/', '\\']).any(|component| component == "..") {
        return Err(format!("`{path}` climbs out of the repository with `..`"));
    }
    Ok(())
}

pub(super) fn validate_repo_glob(glob: &str) -> Result<(), String> {
    validate_repo_relative(glob)?;
    let mut in_class = false;
    let mut alternation_depth = 0usize;
    for c in glob.chars() {
        match c {
            ']' if in_class => in_class = false,
            _ if in_class => {}
            '[' => in_class = true,
            '{' => alternation_depth += 1,
            '}' if alternation_depth == 0 => {
                return Err(format!("`{glob}` closes a `{{` it never opened"));
            }
            '}' => alternation_depth -= 1,
            _ => {}
        }
    }
    if in_class || alternation_depth > 0 {
        return Err(format!("`{glob}` leaves a `[` or `{{` unclosed"));
    }
    Ok(())
}
