use std::collections::HashMap;
use std::sync::OnceLock;

// WHY: Git's own listing omits settings that start programs, such as `filter.<driver>.process`, so
// the table also carries entries read from its documentation and entries other tools write.
const TABLE: &str = include_str!("git_settings.txt");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Safe,
    Pinned,
    Refused,
}

fn table() -> &'static HashMap<&'static str, Verdict> {
    static PARSED: OnceLock<HashMap<&'static str, Verdict>> = OnceLock::new();
    PARSED.get_or_init(|| {
        TABLE
            .lines()
            .filter(|line| !line.starts_with('#'))
            .filter_map(|line| {
                let (verdict, key) = line.split_once(' ')?;
                let verdict = match verdict {
                    "safe" => Verdict::Safe,
                    "pinned" => Verdict::Pinned,
                    _ => Verdict::Refused,
                };
                Some((key, verdict))
            })
            .collect()
    })
}

pub fn listed_version() -> &'static str {
    TABLE
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("# git "))
        .unwrap_or_default()
}

pub fn newer_than_listed(version_output: &str) -> bool {
    let parts = |text: &str| -> Option<(u32, u32)> {
        let mut parts = text.split('.');
        Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
    };
    let running = version_output
        .trim()
        .strip_prefix("git version ")
        .and_then(|rest| parts(rest.split_whitespace().next()?));
    match (running, parts(listed_version())) {
        (Some(running), Some(listed)) => running > listed,
        _ => true,
    }
}

// WHY: a subsection may itself hold dots, so only the first and last ones separate anything.
pub fn classify(key: &str) -> Option<Verdict> {
    let key = key.to_ascii_lowercase();
    let (section, rest) = key.split_once('.')?;
    let table = table();
    let look = |name: String| table.get(name.as_str()).copied();
    match rest.rsplit_once('.') {
        None => look(format!("{section}.{rest}")).or_else(|| look(format!("{section}.*"))),
        Some((_, name)) if section == "http" => look(format!("http.{name}")),
        Some((subsection, name)) => look(format!("{section}.{subsection}.{name}"))
            .or_else(|| look(format!("{section}.*.{name}")))
            .or_else(|| look(format!("{section}.{subsection}.*")))
            .or_else(|| look(format!("{section}.*.*"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_line_of_the_table_carries_one_known_verdict() {
        let mut seen = std::collections::HashSet::new();
        for line in TABLE.lines().skip(1) {
            let (verdict, key) = line.split_once(' ').expect(line);
            assert!(matches!(verdict, "safe" | "pinned" | "refused"), "{line}");
            assert!(seen.insert(key), "{key} is listed twice");
        }
        assert!(!listed_version().is_empty());
    }

    #[test]
    fn program_settings_are_refused_whatever_their_subsection() {
        for key in [
            "filter.evil.process",
            "filter.a.b.c.smudge",
            "diff.x.textconv",
            "merge.x.driver",
            "core.sshCommand",
            "credential.https://example.com/a.b.helper",
            "credential.https://example.com.anything",
            "remote.origin.uploadpack",
            "gpg.ssh.program",
            "gpg.ssh.defaultKeyCommand",
            "hook.lint.command",
            "http.https://example.com/.proxy",
            "pager.log",
            "core.worktree",
        ] {
            assert_eq!(classify(key), Some(Verdict::Refused), "{key}");
        }
    }

    #[test]
    fn ordinary_settings_are_safe_and_unknown_ones_have_no_verdict() {
        for key in [
            "core.repositoryformatversion",
            "remote.origin.url",
            "branch.feature/a.b.merge",
            "http.https://github.com/.extraheader",
            "credential.https://github.com.username",
            "include.path",
        ] {
            assert_eq!(classify(key), Some(Verdict::Safe), "{key}");
        }
        assert_eq!(classify("core.hooksPath"), Some(Verdict::Pinned));
        for key in ["core.invented", "lfs.customtransfer.x.path", "nosection"] {
            assert_eq!(classify(key), None, "{key}");
        }
    }

    #[test]
    fn the_installed_git_lists_no_unmarked_setting() {
        let output = crate::spawn::command("git")
            .args(["help", "--config"])
            .output()
            .unwrap();
        let listed = String::from_utf8(output.stdout).unwrap();
        let mut checked = 0;
        for line in listed.lines() {
            let line = line.trim();
            if !line.contains('.') || line.contains(' ') || line.contains('\'') {
                continue;
            }
            let mut key = String::new();
            let mut inside = false;
            for c in line.chars() {
                match c {
                    '<' => {
                        inside = true;
                        key.push('x');
                    }
                    '>' => inside = false,
                    _ if inside => {}
                    '*' => key.push('x'),
                    c => key.push(c),
                }
            }
            // WHY: git also lists headings for whole families, and one `includeIf` condition, which
            // Apple's Git 2.50.1 spells with a trailing colon.
            let not_settings = [
                "extensions.x",
                "feature.x",
                "bundle.x",
                "http.x.x",
                "hasconfig:remote.x.url",
                "hasconfig:remote.x.url:",
            ];
            if not_settings.contains(&key.as_str()) {
                continue;
            }
            checked += 1;
            assert!(
                classify(&key).is_some(),
                "`{line}` has no verdict in git_settings.txt"
            );
        }
        assert!(checked > 500, "git listed only {checked} settings");
    }

    #[test]
    fn a_newer_or_unreadable_git_version_is_reported() {
        assert!(!newer_than_listed("git version 2.43.0"));
        assert!(!newer_than_listed("git version 2.39.5 (Apple Git-154)"));
        assert!(newer_than_listed("git version 3.0.0"));
        assert!(newer_than_listed("nonsense"));
    }
}
