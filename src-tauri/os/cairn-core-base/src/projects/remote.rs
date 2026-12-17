use std::path::Path;

use cairn_db::{db_records::DbProject, error::CairnError};

use super::crud;
use crate::{services::GitClient, storage::LocalDb};

pub fn normalize_remote_url(value: &str) -> Result<String, CairnError> {
    let value = value.trim().trim_end_matches('/');
    if value.is_empty() || value.starts_with("file://") || Path::new(value).is_absolute() {
        return Err(CairnError::Internal(
            "Remote must be an HTTPS or SSH Git URL".to_string(),
        ));
    }
    let valid_url = ["https://", "ssh://"].iter().any(|prefix| {
        value.strip_prefix(prefix).is_some_and(|rest| {
            let mut parts = rest.split('/');
            parts.next().is_some_and(|host| !host.is_empty())
                && parts.next().is_some_and(|segment| !segment.is_empty())
        })
    });
    let valid_scp = value.split_once(':').is_some_and(|(authority, path)| {
        authority.contains('@')
            && !authority.contains('/')
            && path.contains('/')
            && !path.starts_with('/')
            && !path.split('/').any(str::is_empty)
    });
    if !valid_url && !valid_scp {
        return Err(CairnError::Internal(
            "Remote must be an HTTPS or SSH Git URL".to_string(),
        ));
    }
    Ok(value.to_string())
}

pub fn attach_remote(
    git: &dyn GitClient,
    repo_path: &Path,
    default_branch: &str,
    remote_url: &str,
) -> Result<(), CairnError> {
    if !git.is_repo(repo_path).map_err(CairnError::Internal)? {
        return Err(CairnError::Internal(format!(
            "{} is not a git repository",
            repo_path.display()
        )));
    }

    git.set_remote(repo_path, "origin", remote_url)
        .map_err(|e| CairnError::Internal(format!("Failed to attach origin remote: {e}")))?;
    git.push_branch(repo_path, default_branch).map_err(|e| {
        CairnError::Internal(format!("Failed to push {default_branch} to origin: {e}"))
    })?;

    Ok(())
}

pub async fn find_project_by_remote_full_name(
    db: &LocalDb,
    git: &dyn GitClient,
    full_name: &str,
) -> Result<Option<DbProject>, CairnError> {
    let target = normalize_full_name(full_name)?;

    for project in crud::list_db(db).await? {
        if project.repo_path.is_empty() {
            continue;
        }

        let repo_path = Path::new(&project.repo_path);
        let Ok(remote_url) = git.remote_get_url(repo_path) else {
            continue;
        };
        let Ok(remote_full_name) = normalize_full_name_from_url(&remote_url) else {
            continue;
        };

        if remote_full_name.eq_ignore_ascii_case(&target) {
            return Ok(Some(project));
        }
    }

    Ok(None)
}

pub fn is_default_branch_push(git_ref: &str, default_branch: &str) -> bool {
    git_ref == format!("refs/heads/{default_branch}")
}

fn normalize_full_name(full_name: &str) -> Result<String, CairnError> {
    let trimmed = full_name.trim().trim_end_matches(".git");
    let parts: Vec<&str> = trimmed.split('/').collect();
    if parts.len() == 2 && !parts[0].is_empty() && !parts[1].is_empty() {
        Ok(format!("{}/{}", parts[0], parts[1]))
    } else {
        Err(CairnError::Internal(format!(
            "Invalid GitHub repository full name: {full_name}"
        )))
    }
}

fn normalize_full_name_from_url(url: &str) -> Result<String, CairnError> {
    let (owner, repo) = parse_repo_from_url(url).map_err(CairnError::Internal)?;
    normalize_full_name(&format!("{owner}/{repo}"))
}

/// Extract owner and repo from a GitHub URL or repo path.
pub fn parse_repo_from_url(url: &str) -> Result<(String, String), String> {
    let url = url.trim_end_matches(".git");

    if url.contains("github.com") {
        let parts: Vec<&str> = url.split('/').collect();
        if parts.len() >= 2 {
            let repo = parts[parts.len() - 1];
            let owner = parts[parts.len() - 2]
                .split(':')
                .next_back()
                .unwrap_or(parts[parts.len() - 2]);
            return Ok((owner.to_string(), repo.to_string()));
        }
    } else if url.contains('/') {
        let parts: Vec<&str> = url.split('/').collect();
        if parts.len() == 2 {
            return Ok((parts[0].to_string(), parts[1].to_string()));
        }
    }

    Err(format!("Could not parse owner/repo from: {}", url))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_supported_git_remotes_and_rejects_unsafe_inputs() {
        assert_eq!(
            normalize_remote_url(" https://github.com/cairn/cairn.git/ ").unwrap(),
            "https://github.com/cairn/cairn.git"
        );
        assert_eq!(
            normalize_remote_url("git@github.com:cairn/cairn.git").unwrap(),
            "git@github.com:cairn/cairn.git"
        );
        for value in [
            "",
            "/tmp/repo",
            "file:///tmp/repo",
            "../scratch/repo",
            ".cairn/build-slots/1",
        ] {
            assert!(normalize_remote_url(value).is_err(), "accepted {value}");
        }
    }
}
