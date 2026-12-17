fn extract_cd_target(command: &str) -> Option<String> {
    let trimmed = command.trim();
    let rest = trimmed.strip_prefix("cd ")?;
    let rest = rest.trim_start();
    if rest.is_empty() || rest.starts_with('&') || rest.starts_with(';') {
        return None;
    }
    if let Some(inner) = rest.strip_prefix('"') {
        let end = inner.find('"')?;
        return Some(inner[..end].to_string());
    }
    if let Some(inner) = rest.strip_prefix('\'') {
        let end = inner.find('\'')?;
        return Some(inner[..end].to_string());
    }
    let path = rest.split_whitespace().next()?;
    let path = path.trim_end_matches(';');
    if path == "-" || path.is_empty() {
        return None;
    }
    Some(path.to_string())
}

pub(super) fn expand_tilde(path: &str) -> String {
    if path == "~" {
        std::env::var("HOME").unwrap_or_else(|_| "~".to_string())
    } else if let Some(rest) = path.strip_prefix("~/") {
        let home = std::env::var("HOME").unwrap_or_default();
        format!("{home}/{rest}")
    } else {
        path.to_string()
    }
}

pub(super) fn normalize_path(path: &str, cwd: &str) -> String {
    let expanded = expand_tilde(path);
    let p = std::path::Path::new(&expanded);
    let absolute = if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::path::Path::new(cwd).join(p)
    };
    let mut normalized = std::path::PathBuf::new();
    for component in absolute.components() {
        use std::path::Component;
        match component {
            Component::ParentDir => {
                if !normalized.as_os_str().is_empty() {
                    normalized.pop();
                }
            }
            Component::CurDir => {}
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized.to_string_lossy().to_string()
}

pub(super) fn check_cd_commands<'a, I>(headers: I, cwd: &str, repo_root: Option<&str>) -> String
where
    I: IntoIterator<Item = &'a str>,
{
    let normalized_cwd = normalize_path(cwd, cwd);
    let normalized_repo = repo_root.map(|r| normalize_path(r, cwd));

    let mut noted_cwd = false;
    let mut noted_repo = false;
    let mut notes: Vec<String> = Vec::new();
    for header in headers {
        let Some(target) = extract_cd_target(header) else {
            continue;
        };
        let normalized_target = normalize_path(&target, cwd);
        if normalized_target == normalized_cwd && !noted_cwd {
            noted_cwd = true;
            notes.push(format!(
                "\u{2139}\u{fe0f} Note: `cd {target}` \u{2014} your working directory is already \
                 `{cwd}`; you do not need to prefix commands with `cd`."
            ));
        } else if let Some(ref repo) = normalized_repo {
            if normalized_target == *repo && !noted_repo {
                noted_repo = true;
                notes.push(format!(
                    "\u{26a0}\u{fe0f} Warning: `cd {target}` targets the user's live checkout. \
                     Repository commands run in executor cells; the agent process residence \
                     (`{cwd}`) is scratch and does not grant live-checkout authority."
                ));
            }
        }
    }
    notes.join("\n\n")
}
