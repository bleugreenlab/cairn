//! Working-directory hygiene: path normalization, `cd`-command advisory notes,
//! and branch-checkout tracked-change verification.

/// Extract the target path from a command that begins with `cd`.
///
/// Returns `None` when the command does not start with `cd ` or when no usable
/// path argument can be extracted (e.g., `cd` with no argument, or `cd -`).
/// Handles quoted paths (`cd "/path"`, `cd '/path'`) and paths followed by
/// `&&`, `;`, or other shell operators (`cd /path && git status`).
fn extract_cd_target(command: &str) -> Option<String> {
    let trimmed = command.trim();
    // Must start with `cd ` — not a longer command like `cdda` or `cdiff`.
    let rest = trimmed.strip_prefix("cd ")?;
    let rest = rest.trim_start();
    if rest.is_empty() || rest.starts_with('&') || rest.starts_with(';') {
        return None; // `cd` with no path argument
    }
    // Handle quoted paths: the cd target is inside the quotes.
    if let Some(inner) = rest.strip_prefix('"') {
        let end = inner.find('"')?;
        return Some(inner[..end].to_string());
    }
    if let Some(inner) = rest.strip_prefix('\'') {
        let end = inner.find('\'')?;
        return Some(inner[..end].to_string());
    }
    // Unquoted: the path is the first whitespace-delimited token. Strip a
    // trailing `;` that separates the cd from a subsequent command.
    let path = rest.split_whitespace().next()?;
    let path = path.trim_end_matches(';');
    if path == "-" || path.is_empty() {
        return None;
    }
    Some(path.to_string())
}

/// Expand a leading `~` to the home directory.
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

/// Lexically normalize a path: expand `~`, make absolute relative to `cwd`, and
/// resolve `.` and `..` components without touching the filesystem. This is a
/// pure string operation — no canonicalize, no symlink resolution — so it works
/// for paths that may not exist yet and stays consistent across comparisons.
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
            Component::CurDir => {} // skip `.`
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized.to_string_lossy().to_string()
}

/// Scan resolved command headers for `cd` commands and produce advisory notes.
/// Notes are deduplicated per batch.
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
