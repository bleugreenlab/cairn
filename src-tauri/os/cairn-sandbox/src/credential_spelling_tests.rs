use std::path::{Path, PathBuf};
use std::process::Command;

use cairn_common::auth::{CREDENTIAL_FILES, MCP_SECRET_FILE, OPERATOR_SECRET_FILE};

use crate::disk_names::LOOKALIKES;
use crate::OperatorCredentialFloor;

const NO_RULES: &str = "(version 1)\n(allow default)\n";
const PROTECTED_FOLDERS: [&str; 7] = [
    "clients",
    "rebuilds",
    "state",
    "agent-start",
    "agy-sessions",
    "agy-home",
    "agy-profiles",
];

struct Planted {
    _dir: tempfile::TempDir,
    root: PathBuf,
    os_home: PathBuf,
    relocated: PathBuf,
    absent: PathBuf,
    key: PathBuf,
}

struct Attempt {
    typed: PathBuf,
    real: PathBuf,
    folder: bool,
}

impl Planted {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let planted = Self {
            _dir: dir,
            os_home: root.join("home"),
            relocated: root.join("volumes/peer-home"),
            absent: root.join("volumes/Zo\u{eb}/office-home"),
            key: root.join("config/cairn/secret-store-dev.key"),
            root,
        };
        planted.reset();
        planted
    }

    fn reset(&self) {
        for tree in ["home", "volumes", "config", "elsewhere"] {
            let tree = self.root.join(tree);
            if tree.exists() {
                std::fs::remove_dir_all(&tree).unwrap();
            }
            std::fs::create_dir(&tree).unwrap();
        }
        std::fs::create_dir(self.os_home.join(".cairn")).unwrap();
        std::fs::create_dir(&self.relocated).unwrap();
    }

    fn floor(&self) -> OperatorCredentialFloor {
        OperatorCredentialFloor::new(
            Some(self.os_home.clone()),
            [self.relocated.clone(), self.absent.clone()],
        )
        .with_secret_store_keys([self.key.clone()])
    }

    fn profile(&self) -> String {
        format!("{NO_RULES}{}", self.floor().sbpl_rules())
    }

    fn homes(&self) -> Vec<(PathBuf, PathBuf)> {
        let new = self.os_home.join(".cairn-new");
        let volumes = self.root.join("volumes");
        vec![
            (self.os_home.join(".cairn"), self.os_home.join(".cairn")),
            (new.clone(), new.clone()),
            (self.os_home.join(".CAIRN-new"), new.clone()),
            (self.root.join("HOME/.cairn"), self.os_home.join(".cairn")),
            (self.root.join("HOME/.cairn-new"), new),
            (self.relocated.clone(), self.relocated.clone()),
            (self.root.join("VOLUMES/Peer-Home"), self.relocated.clone()),
            (self.absent.clone(), self.absent.clone()),
            (volumes.join("ZO\u{cb}/OFFICE-HOME"), self.absent.clone()),
            (
                volumes.join("Zoe\u{308}/o\u{fb03}ce-home"),
                self.absent.clone(),
            ),
        ]
    }

    fn attempts(&self) -> Vec<Attempt> {
        let names = CREDENTIAL_FILES
            .into_iter()
            .map(|name| (name, false))
            .chain(PROTECTED_FOLDERS.map(|name| (name, true)));
        let mut attempts = Vec::new();
        for (name, folder) in names {
            for (typed_home, home) in self.homes() {
                attempts.extend(spellings(name).into_iter().map(|typed| Attempt {
                    typed: typed_home.join(typed),
                    real: home.join(name),
                    folder,
                }));
            }
        }
        let key = self.key.file_name().unwrap().to_str().unwrap();
        for folder in ["cairn", "CAIRN"] {
            attempts.extend(spellings(key).into_iter().map(|typed| Attempt {
                typed: self.root.join("config").join(folder).join(typed),
                real: self.key.clone(),
                folder: false,
            }));
        }
        attempts
    }

    fn run(&self, profile: &str, script: &str, args: &[&Path]) -> std::process::Output {
        Command::new("/usr/bin/sandbox-exec")
            .args(["-p", profile, "/bin/bash", "-c", script, "probe"])
            .args(args)
            .current_dir(&self.root)
            .output()
            .unwrap()
    }

    fn create(&self, profile: &str, attempt: &Attempt) -> std::process::Output {
        self.reset();
        let script = if attempt.folder {
            r#"mkdir -p "$(dirname "$1")" && mkdir "$1""#
        } else {
            r#"mkdir -p "$(dirname "$1")" && echo planted > "$1""#
        };
        self.run(profile, script, &[&attempt.typed])
    }
}

fn spellings(name: &str) -> Vec<String> {
    let mut spellings = vec![name.to_string(), name.to_uppercase()];
    spellings.extend(
        LOOKALIKES
            .iter()
            .filter(|(_, ascii)| name.contains(ascii))
            .map(|(lookalike, ascii)| name.replacen(ascii, &lookalike.to_string(), 1)),
    );
    spellings
}

fn refused(output: &std::process::Output) -> bool {
    !output.status.success()
        && crate::has_denial_signature(&String::from_utf8_lossy(&output.stderr))
}

#[test]
fn the_disk_opens_every_lookalike_as_its_ascii_name() {
    let dir = tempfile::tempdir().unwrap();
    for (lookalike, ascii) in LOOKALIKES {
        let typed = dir.path().join(format!("a{lookalike}b"));
        std::fs::write(&typed, "planted").unwrap();
        assert!(
            dir.path().join(format!("a{ascii}b")).exists(),
            "{typed:?} no longer opens as {ascii}"
        );
        std::fs::remove_file(typed).unwrap();
    }
}

#[test]
fn no_spelling_of_an_absent_credential_can_be_created_live() {
    if crate::skip_without_nested_sandbox("no_spelling_of_an_absent_credential_can_be_created_live")
    {
        return;
    }
    let planted = Planted::new();
    let profile = planted.profile();
    for attempt in planted.attempts() {
        let control = planted.create(NO_RULES, &attempt);
        assert!(
            control.status.success() && attempt.real.exists(),
            "without a rule {:?} must become {:?}: {control:?}",
            attempt.typed,
            attempt.real
        );
        let output = planted.create(&profile, &attempt);
        assert!(
            refused(&output) && !attempt.real.exists(),
            "permitted {:?}: {output:?}",
            attempt.typed
        );
    }

    let link = r#"ln -s "$1" "$2""#;
    let elsewhere = planted.root.join("elsewhere");
    for name in [".cairn-x", ".Cairn-x", ".CAIRN-X"] {
        let typed = planted.os_home.join(name);
        let real = planted.os_home.join(".cairn-x");
        planted.reset();
        let control = planted.run(NO_RULES, link, &[&elsewhere, &typed]);
        assert!(control.status.success() && real.is_symlink(), "{control:?}");
        planted.reset();
        let output = planted.run(&profile, link, &[&elsewhere, &typed]);
        assert!(
            refused(&output) && !real.is_symlink(),
            "permitted {typed:?}: {output:?}"
        );
    }
}

#[test]
fn no_way_of_naming_a_file_plants_a_credential_live() {
    if crate::skip_without_nested_sandbox("no_way_of_naming_a_file_plants_a_credential_live") {
        return;
    }
    let planted = Planted::new();
    let profile = planted.profile();
    let source = planted.root.join("elsewhere/source");
    for home in [planted.os_home.join(".cairn"), planted.relocated.clone()] {
        let real = home.join(OPERATOR_SECRET_FILE);
        for name in ["OPERATOR_AUTH_SECRET", "operator_auth_\u{17f}ecret"] {
            let typed = home.join(name);
            for script in [r#"mv "$1" "$2""#, r#"ln "$1" "$2""#, r#"cp -c "$1" "$2""#] {
                let attempt = |profile: &str| {
                    planted.reset();
                    std::fs::write(&source, "planted").unwrap();
                    planted.run(profile, script, &[&source, &typed])
                };
                let control = attempt(NO_RULES);
                assert!(
                    control.status.success() && real.exists(),
                    "without a rule {script} must plant {typed:?}: {control:?}"
                );
                let output = attempt(&profile);
                assert!(
                    refused(&output) && !real.exists(),
                    "{script} planted {typed:?}: {output:?}"
                );
            }
        }
    }
}

#[test]
fn a_folder_created_under_another_spelling_still_holds_its_credential_live() {
    if crate::skip_without_nested_sandbox(
        "a_folder_created_under_another_spelling_still_holds_its_credential_live",
    ) {
        return;
    }
    let planted = Planted::new();
    let profile = planted.profile();
    let made = planted.run(
        &profile,
        r#"mkdir -p "$1" "$2""#,
        &[
            &planted.root.join("config/CAIRN"),
            &planted.root.join("volumes/ZO\u{cb}/OFFICE-HOME"),
        ],
    );
    assert!(made.status.success(), "{made:?}");
    let secret = planted.absent.join(OPERATOR_SECRET_FILE);
    for credential in [&planted.key, &secret] {
        std::fs::write(credential, "synthetic secret").unwrap();
        let read = planted.run(&profile, r#"cat "$1""#, &[credential]);
        assert!(refused(&read) && read.stdout.is_empty(), "{read:?}");
        let folder = credential.parent().unwrap();
        let moved = planted.root.join("elsewhere/moved");
        let output = planted.run(&profile, r#"mv "$1" "$2""#, &[folder, &moved]);
        assert!(refused(&output) && !moved.exists(), "{output:?}");
    }
}

#[test]
fn ordinary_files_and_dev_instance_homes_still_work_live() {
    if crate::skip_without_nested_sandbox("ordinary_files_and_dev_instance_homes_still_work_live") {
        return;
    }
    let planted = Planted::new();
    let profile = planted.profile();
    let ordinary = [
        "settings.yaml",
        "operator_auth_secret.bak",
        "clients-backup",
        "rebuilds.log",
        "agy-home-notes",
        "sate",
    ];
    let mut files: Vec<PathBuf> = planted
        .homes()
        .iter()
        .flat_map(|(typed, _)| ordinary.map(|name| typed.join(name)))
        .collect();
    for home in [".cairn-dev-new", ".CAIRN-DEV-NEW"] {
        files.push(planted.os_home.join(home).join(MCP_SECRET_FILE));
    }
    for file in files {
        planted.reset();
        let output = planted.run(
            &profile,
            r#"mkdir -p "$(dirname "$1")" && echo ordinary > "$1" && cat "$1""#,
            &[&file],
        );
        assert!(
            output.status.success() && output.stdout == b"ordinary\n",
            "{file:?}: {output:?}"
        );
    }
}
