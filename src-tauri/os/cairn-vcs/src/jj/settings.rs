use std::path::{Path, PathBuf};

use toml::Value;

const TABLE: &str = include_str!("settings.txt");

fn is_safe(path: &[String]) -> Option<bool> {
    TABLE.lines().skip(1).find_map(|line| {
        let (verdict, pattern) = line.split_once(' ')?;
        let mut segments = path.iter();
        for expected in pattern.split('.') {
            if expected == "**" {
                return segments.next().map(|_| verdict == "safe");
            }
            let segment = segments.next()?;
            if expected != "*" && expected != segment {
                return None;
            }
        }
        segments.next().is_none().then_some(verdict == "safe")
    })
}

fn flatten(value: &Value, path: &mut Vec<String>, out: &mut Vec<(Vec<String>, Value)>) {
    match value {
        Value::Table(table) => {
            for (key, value) in table {
                path.push(key.clone());
                flatten(value, path, out);
                path.pop();
            }
        }
        leaf => out.push((path.clone(), leaf.clone())),
    }
}

fn settings_in(file: &Path) -> Result<Vec<(Vec<String>, Value)>, String> {
    let text = match std::fs::read_to_string(file) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("{} could not be read: {error}", file.display())),
    };
    let parsed: toml::Table = text
        .parse()
        .map_err(|error| format!("{} could not be parsed: {error}", file.display()))?;
    let mut settings = Vec::new();
    flatten(&Value::Table(parsed), &mut Vec::new(), &mut settings);
    Ok(settings)
}

// WHY: jj keeps a repository's settings here, outside the repository and whatever JJ_CONFIG says.
fn jj_config_home() -> Option<PathBuf> {
    std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|home| Path::new(&home).join(".config")))
        .map(|config| config.join("jj"))
}

fn config_files(jj_dir: &Path, config_home: &Path) -> Result<Vec<PathBuf>, String> {
    let mut repo = jj_dir.join("repo");
    if repo.is_file() {
        let target = std::fs::read_to_string(&repo)
            .map_err(|error| format!("{} could not be read: {error}", repo.display()))?;
        repo = jj_dir.join(target.trim_end_matches('\n'));
    }
    let mut files = Vec::new();
    for (dir, legacy, id_file, store) in [
        (repo.as_path(), "config.toml", "config-id", "repos"),
        (
            jj_dir,
            "workspace-config.toml",
            "workspace-config-id",
            "workspaces",
        ),
    ] {
        files.push(dir.join(legacy));
        let id_file = dir.join(id_file);
        match std::fs::read_to_string(&id_file) {
            Ok(id) => files.push(config_home.join(store).join(id).join("config.toml")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(format!("{} could not be read: {error}", id_file.display())),
        }
    }
    Ok(files)
}

pub(super) fn check(cwd: &Path, args: &[&str], cairn_config: &Path) -> Result<(), String> {
    let config_home = jj_config_home()
        .ok_or("Cairn did not run jj: this account has no home folder to read its settings from")?;
    check_in(cwd, args, cairn_config, &config_home)
        .map_err(|reason| format!("Cairn did not run jj: {reason}"))
}

fn check_in(
    cwd: &Path,
    args: &[&str],
    cairn_config: &Path,
    config_home: &Path,
) -> Result<(), String> {
    #[cfg(any(test, feature = "test-utils"))]
    let fixture = cairn_common::git_command::local_remotes_for_test();
    #[cfg(not(any(test, feature = "test-utils")))]
    let fixture = false;
    if !fixture
        && args
            .windows(2)
            .any(|pair| pair[0] == "git" && matches!(pair[1], "fetch" | "push" | "clone"))
    {
        return Err(
            "on this host Cairn moves commits with its own checked git commands, not through jj"
                .into(),
        );
    }
    let unsettled = |reason: String| {
        format!(
            "{reason}, so the settings jj reads could change after Cairn checks them. On this host \
             only the account that runs cairn-orch may be able to write them"
        )
    };
    if let Some(reason) = cairn_common::sole_writer::refusal_even_if_missing(cairn_config) {
        return Err(unsettled(reason));
    }
    let Some(jj_dir) = cwd
        .ancestors()
        .map(|dir| dir.join(".jj"))
        .find(|dir| dir.is_dir())
    else {
        return Ok(());
    };
    let trusted = settings_in(cairn_config)?;
    let mut places = vec![jj_dir.clone()];
    for file in config_files(&jj_dir, config_home)? {
        for setting in settings_in(&file)? {
            let why = match is_safe(&setting.0) {
                Some(true) => continue,
                Some(false) => "can start a program",
                None => "is not a setting Cairn knows",
            };
            if trusted.contains(&setting) {
                continue;
            }
            return Err(format!(
                "{} sets `{}`, which {why}. On this host a repository's own settings may not do \
                 that, because this account holds the key to Cairn's secret store. To allow it, \
                 move the setting to Cairn's own jj config, {}",
                file.display(),
                setting.0.join("."),
                cairn_config.display()
            ));
        }
        if file.exists() {
            places.push(file);
        }
    }
    let repo = jj_dir.join("repo");
    if repo.exists() {
        places.push(repo);
    }
    for place in places {
        if let Some(reason) = cairn_common::sole_writer::refusal(&place) {
            return Err(unsettled(reason));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixture {
        root: tempfile::TempDir,
        bin: String,
    }

    impl Fixture {
        fn new() -> Option<Self> {
            let bin = crate::jj::testing::jj_bin()?;
            let root = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(root.path().join("repo")).unwrap();
            std::fs::write(
                root.path().join("cairn.toml"),
                "ui.paginate = \"never\"\nuser.name = \"a\"\nuser.email = \"a@example.invalid\"\n",
            )
            .unwrap();
            let fixture = Self { root, bin };
            fixture.jj(&["git", "init", "--colocate"]);
            Some(fixture)
        }

        fn repo(&self) -> PathBuf {
            self.root.path().join("repo")
        }

        fn jj(&self, args: &[&str]) -> String {
            let output = std::process::Command::new(&self.bin)
                .args(args)
                .current_dir(self.repo())
                .env("HOME", self.root.path())
                .env("XDG_CONFIG_HOME", self.root.path().join("config"))
                .env("JJ_CONFIG", self.root.path().join("cairn.toml"))
                .stdin(std::process::Stdio::null())
                .output()
                .unwrap();
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        }

        fn check(&self, args: &[&str]) -> Result<(), String> {
            check_in(
                &self.repo(),
                args,
                &self.root.path().join("cairn.toml"),
                &self.root.path().join("config/jj"),
            )
        }
    }

    fn path(key: &str) -> Vec<String> {
        key.split('.').map(str::to_string).collect()
    }

    #[test]
    fn the_table_belongs_to_the_pinned_jj() {
        let version = include_str!("../../Cargo.toml")
            .lines()
            .find_map(|line| line.strip_prefix("jj-lib = \"="))
            .unwrap()
            .trim_end_matches('"');
        assert_eq!(
            TABLE.lines().next(),
            Some(format!("# jj {version}").as_str())
        );
        for line in TABLE.lines().skip(1) {
            assert!(
                line.starts_with("safe ") || line.starts_with("refused "),
                "{line}"
            );
        }
    }

    #[test]
    fn program_settings_are_refused_and_unknown_ones_have_no_verdict() {
        for key in [
            "signing.backends.gpg.program",
            "git.executable-path",
            "ui.diff-formatter",
            "ui.pager",
            "ui.pager.command",
            "merge-tools.x.program",
            "fix.tools.x.command",
            "fsmonitor.backend",
            "aliases.x",
            "--when.commands",
        ] {
            assert_eq!(is_safe(&path(key)), Some(false), "{key}");
        }
        assert_eq!(is_safe(&path("user.name")), Some(true));
        assert_eq!(is_safe(&path("colors.diff.added")), Some(true));
        assert_eq!(is_safe(&path("ui.invented")), None);
        assert_eq!(is_safe(&path("user")), None);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn the_installed_jj_has_no_unmarked_default_setting() {
        let Some(fixture) = Fixture::new() else {
            return;
        };
        let listed: toml::Table = fixture
            .jj(&["config", "list", "--include-defaults"])
            .parse()
            .unwrap();
        let mut settings = Vec::new();
        flatten(&Value::Table(listed), &mut Vec::new(), &mut settings);
        assert!(settings.len() > 100, "jj listed only {}", settings.len());
        let unmarked: Vec<String> = settings
            .iter()
            .filter(|(key, _)| is_safe(key).is_none())
            .map(|(key, _)| key.join("."))
            .collect();
        assert!(
            unmarked.is_empty(),
            "no verdict in settings.txt: {unmarked:?}"
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn repository_and_workspace_settings_are_refused_wherever_jj_reads_them() {
        for (relative, scope) in [
            (".jj/repo/config.toml", None),
            (".jj/workspace-config.toml", None),
            ("", Some("--repo")),
            ("", Some("--workspace")),
        ] {
            let Some(fixture) = Fixture::new() else {
                return;
            };
            assert_eq!(fixture.check(&["status"]), Ok(()));
            let file = match scope {
                None => fixture.repo().join(relative),
                Some(scope) => PathBuf::from(fixture.jj(&["config", "path", scope])),
            };
            let program = "[signing.backends.gpg]\nprogram = \"/x\"\n";
            std::fs::write(&file, program).unwrap();
            let refusal = fixture.check(&["status"]).unwrap_err();
            assert!(
                refusal.contains("signing.backends.gpg.program"),
                "{refusal}"
            );

            let config = fixture.root.path().join("cairn.toml");
            let mut own = std::fs::read_to_string(&config).unwrap();
            own.push_str(program);
            std::fs::write(&config, own).unwrap();
            assert_eq!(fixture.check(&["status"]), Ok(()));
        }
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_migrated_legacy_file_and_a_second_workspace_are_still_checked() {
        let Some(fixture) = Fixture::new() else {
            return;
        };
        std::fs::write(
            fixture.repo().join(".jj/repo/config.toml"),
            "ui.color = \"never\"\nui.pager = \"/x\"\n",
        )
        .unwrap();
        fixture.jj(&["workspace", "add", "../second"]);
        let moved = fixture.jj(&["config", "path", "--repo"]);
        assert!(std::fs::read_to_string(&moved)
            .unwrap()
            .contains("ui.pager"));
        std::fs::remove_file(fixture.repo().join(".jj/repo/config.toml")).unwrap();
        assert!(fixture.check(&["status"]).unwrap_err().contains("ui.pager"));
        let second = check_in(
            &fixture.root.path().join("second"),
            &["status"],
            &fixture.root.path().join("cairn.toml"),
            &fixture.root.path().join("config/jj"),
        );
        assert!(second.unwrap_err().contains("ui.pager"));
    }

    #[cfg(unix)]
    #[test]
    fn a_shared_cairn_jj_config_or_the_shared_folder_of_a_missing_one_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("jj");
        let config = folder.join("config.toml");
        let mode = |path: &Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        let check = || check_in(root.path(), &["status"], &config, root.path());
        std::fs::create_dir(&folder).unwrap();
        mode(&folder, 0o755);
        assert_eq!(check(), Ok(()));
        mode(&folder, 0o777);
        assert!(check().unwrap_err().contains("every account"));
        mode(&folder, 0o755);
        std::fs::write(&config, "").unwrap();
        mode(&config, 0o644);
        assert_eq!(check(), Ok(()));
        mode(&config, 0o666);
        assert!(check().unwrap_err().contains("every account"));
    }

    #[test]
    fn jj_never_starts_git_transfers_on_a_dedicated_host() {
        if cairn_common::git_command::local_remotes_for_test() {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let refusal = check_in(
            root.path(),
            &["git", "fetch"],
            &root.path().join("cairn.toml"),
            root.path(),
        );
        assert!(refusal.unwrap_err().contains("checked git commands"));
    }
}
