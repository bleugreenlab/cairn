#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialFailure {
    pub line_index: usize,
    pub line: String,
    pub host: Option<String>,
    pub repository: Option<String>,
}

impl CredentialFailure {
    pub fn is_github(&self) -> bool {
        self.host.as_deref() == Some("github.com")
    }
}

pub fn credential_failure(text: &str) -> Option<CredentialFailure> {
    credential_failure_in(text.lines())
}

pub fn credential_failure_in<'a>(
    lines: impl IntoIterator<Item = &'a str>,
) -> Option<CredentialFailure> {
    let lines: Vec<&str> = lines.into_iter().collect();
    let remote_unreadable = lines.iter().any(|line| {
        line.trim()
            .to_ascii_lowercase()
            .starts_with("fatal: could not read from remote repository")
    });
    let (line_index, host) = lines.iter().enumerate().find_map(|(index, line)| {
        auth_line_host(line, remote_unreadable).map(|host| (index, host))
    })?;
    let line = lines[line_index].trim().to_string();
    let repository = lines.iter().find_map(|line| repository_named_by(line));
    let host = host.or_else(|| repository.as_deref().and_then(url_host));
    Some(CredentialFailure {
        line_index,
        line,
        host,
        repository,
    })
}

fn auth_line_host(line: &str, remote_unreadable: bool) -> Option<Option<String>> {
    let line = line.trim();
    let lower = line.to_ascii_lowercase();
    for prefix in [
        "fatal: could not read username for '",
        "fatal: could not read password for '",
        "fatal: authentication failed for '",
    ] {
        if lower.starts_with(prefix) {
            let url = line[prefix.len()..].split('\'').next().unwrap_or_default();
            return Some(url_host(url));
        }
    }
    if lower.starts_with("fatal: ") && lower.contains("terminal prompts disabled") {
        return Some(quoted_url(line).and_then(url_host));
    }
    if remote_unreadable {
        if let Some((who, said)) = lower.split_once(": ") {
            if who.contains('@')
                && !who.contains(char::is_whitespace)
                && said.starts_with("permission denied (publickey")
            {
                return Some(scp_host(line));
            }
        }
    }
    const LIBGIT2: &str = "failed to authenticate when downloading repository";
    if lower.starts_with(LIBGIT2) {
        let url = line[LIBGIT2.len()..]
            .trim_start_matches(':')
            .split_whitespace()
            .next();
        return Some(url.and_then(url_host));
    }
    None
}

fn repository_named_by(line: &str) -> Option<String> {
    let trimmed = line.trim();
    let lower = trimmed.to_ascii_lowercase();
    if let Some(rest) = trimmed.strip_prefix("unable to update ") {
        return rest
            .split_whitespace()
            .next()
            .and_then(normalise_repository);
    }
    if lower.contains("git fetch ") || lower.contains("git ls-remote ") {
        return trimmed
            .split('\'')
            .skip(1)
            .step_by(2)
            .find_map(normalise_repository);
    }
    if let Some(at) = lower.find("failed to authenticate when downloading repository: ") {
        let rest = &trimmed[at + "failed to authenticate when downloading repository: ".len()..];
        return rest
            .split_whitespace()
            .next()
            .and_then(normalise_repository);
    }
    if let Some(at) = lower.find("authentication failed for '") {
        let quoted = &trimmed[at + "authentication failed for '".len()..];
        return quoted.split('\'').next().and_then(normalise_repository);
    }
    None
}

pub fn normalise_repository(url: &str) -> Option<String> {
    let url = url.trim().split(['?', '#']).next()?.trim_end_matches('/');
    let url = url.strip_suffix(".git").unwrap_or(url);
    let (canonical, path) = if let Some((scheme, rest)) = url.split_once("://") {
        let scheme = scheme.to_ascii_lowercase();
        let (authority, path) = rest.split_once('/')?;
        let (user, host) = match authority.rsplit_once('@') {
            Some((user, host)) => (Some(user), host),
            None => (None, authority),
        };
        let host = host.to_ascii_lowercase();
        let canonical = match user.filter(|_| !scheme.starts_with("http")) {
            Some(user) => format!("{scheme}://{user}@{host}/{path}"),
            None => format!("{scheme}://{host}/{path}"),
        };
        (canonical, path)
    } else {
        let (user, rest) = url.split_once('@')?;
        let (host, path) = rest.split_once(':')?;
        (format!("{user}@{}:{path}", host.to_ascii_lowercase()), path)
    };
    (!path.trim_matches('/').is_empty()).then_some(canonical)
}

pub fn anonymous_url(repository: &str) -> Option<String> {
    let repository = normalise_repository(repository)?;
    if repository.starts_with("https://") || repository.starts_with("http://") {
        return Some(repository);
    }
    if url_host(&repository)? != "github.com" {
        return None;
    }
    let path = match repository.split_once("://") {
        Some((_, rest)) => rest.split_once('/')?.1,
        None => repository.split_once(':')?.1,
    };
    Some(format!(
        "https://github.com/{}",
        path.trim_start_matches('/')
    ))
}

fn quoted_url(line: &str) -> Option<&str> {
    line.split('\'')
        .skip(1)
        .step_by(2)
        .find(|span| span.contains("://") || span.contains('@'))
}

pub fn url_host(url: &str) -> Option<String> {
    let url = url.trim();
    let authority = match url.split_once("://") {
        Some((_, rest)) => rest.split('/').next()?,
        None => url.split_once(':')?.0,
    };
    let host = authority.rsplit('@').next()?;
    let host = host.split(':').next()?;
    (!host.is_empty()).then(|| host.to_ascii_lowercase())
}

fn scp_host(line: &str) -> Option<String> {
    let (prefix, _) = line.split_once(": ")?;
    let host = prefix.rsplit('@').next()?;
    (!host.is_empty() && !host.contains(' ')).then(|| host.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    const TM_230_TAIL: &str = "stderr:\n\
        fatal: could not read Username for 'https://github.com': No such device or address\n\
        fatal: could not read Username for 'https://github.com': No such device or address\n\
        error: failed to get `tm-cards` as a dependency of package `tm-board v0.1.0`\n\
        \n\
        Caused by:\n\
        \x20 unable to update https://github.com/bleugreen/tm-cards?rev=3ef623eea69d3605f15c4b75a46f83a2922138ed#3ef623ee\n\
        \n\
        Caused by:\n\
        \x20 revision 3ef623eea69d3605f15c4b75a46f83a2922138ed not found\n\
        \n\
        Caused by:\n\
        \x20 process didn't exit successfully: `git fetch --no-tags --quiet --force --update-head-ok 'https://github.com/bleugreen/tm-cards' '+3ef623ee:refs/commit/3ef623ee'` (exit status: 128)";

    #[test]
    fn each_git_credential_failure_names_its_line_host_and_repository() {
        let tm_cards = Some("https://github.com/bleugreen/tm-cards".to_string());
        let github = Some("github.com".to_string());
        for (text, line_index, host, repository) in [
            (TM_230_TAIL, 1, github.clone(), tm_cards.clone()),
            (
                "fatal: could not read Password for 'https://u@github.com': terminal prompts disabled",
                0,
                github.clone(),
                None,
            ),
            (
                "remote: Invalid username or token.\nfatal: Authentication failed for 'https://github.com/bleugreen/tm-cards.git/'",
                1,
                github.clone(),
                tm_cards.clone(),
            ),
            (
                "git@github.com: Permission denied (publickey).\nfatal: Could not read from remote repository.\n\nPlease make sure you have the correct access rights",
                0,
                github.clone(),
                None,
            ),
            (
                "Caused by:\n  failed to authenticate when downloading repository: ssh://git@github.com/bleugreen/tm-cards.git\n\n  * attempted ssh-agent authentication, but no usernames succeeded: `git`",
                1,
                github.clone(),
                Some("ssh://git@github.com/bleugreen/tm-cards".to_string()),
            ),
            (
                "Caused by:\n  unable to update https://github.com/bleugreen/tm-cards?rev=3ef6#3ef6\n\nCaused by:\n  failed to authenticate when downloading repository\n",
                4,
                github.clone(),
                tm_cards.clone(),
            ),
        ] {
            let failure = credential_failure(text).unwrap_or_else(|| panic!("{text}"));
            assert_eq!(failure.line_index, line_index, "{text}");
            assert_eq!(failure.line, text.lines().nth(line_index).unwrap().trim());
            assert_eq!(failure.host, host, "{text}");
            assert_eq!(failure.repository, repository, "{text}");
        }
    }

    #[test]
    fn cargos_wrappers_and_lookalikes_are_not_a_credential_failure() {
        for text in [
            "error: failed to get `tm-cards` as a dependency\n\nCaused by:\n  failed to load source for dependency `tm-cards`\n\nCaused by:\n  revision 3ef623ee not found",
            "dev@bginf-sp1: Permission denied (publickey).",
            "error[E0425]: cannot find value `turn_id` in this scope",
            "could not read Username for 'https://github.com'",
            "error[E0308]: mismatched types\n    --> os/cairn-core/src/execution/checks.rs:6287:9\n     |\n6287 |         fatal: could not read Username for 'https://github.com': No such device or address\n     |         ^^^^^ expected `&str`, found `()`\nerror: could not compile `cairn-core` (lib test) due to 1 previous error",
            "warning: this could be simplified\n   --> src/git_credential.rs:12:5\n   |\n12 |     \"git@github.com: Permission denied (publickey).\\nfatal: Could not read from remote repository.\",\n13 |     \"failed to authenticate when downloading repository\",\n14 |     \"fatal: could not read Password for 'https://github.com': terminal prompts disabled\",",
            "",
        ] {
            assert_eq!(credential_failure(text), None, "{text}");
        }
    }

    #[test]
    fn one_repository_has_one_name_and_an_anonymous_address() {
        let https = "https://github.com/Owner/repo";
        for (url, canonical, anonymous) in [
            ("HTTPS://GitHub.com/Owner/repo.git/", https, Some(https)),
            (
                "https://user:token@github.com/Owner/repo",
                https,
                Some(https),
            ),
            (
                "ssh://git@GitHub.com/Owner/repo.git",
                "ssh://git@github.com/Owner/repo",
                Some(https),
            ),
            (
                "git@GitHub.com:Owner/repo.git",
                "git@github.com:Owner/repo",
                Some(https),
            ),
            (
                "git@gitlab.com:Owner/repo",
                "git@gitlab.com:Owner/repo",
                None,
            ),
        ] {
            assert_eq!(
                normalise_repository(url).as_deref(),
                Some(canonical),
                "{url}"
            );
            assert_eq!(anonymous_url(url).as_deref(), anonymous, "{url}");
        }
        assert_eq!(normalise_repository("https://github.com/"), None);
        assert_eq!(normalise_repository("owner/repo"), None);
    }

    #[test]
    fn hosts_are_read_from_every_remote_form() {
        for (url, host) in [
            ("https://user@GitHub.com/owner/repo", "github.com"),
            ("ssh://git@github.com:22/owner/repo", "github.com"),
            ("git@github.com:owner/repo.git", "github.com"),
        ] {
            assert_eq!(url_host(url).as_deref(), Some(host), "{url}");
        }
    }
}
