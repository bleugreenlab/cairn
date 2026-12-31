use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use serde_json::json;

pub const ABOVE_CANARY: &str = "ABOVE-THE-START-FOLDER-CANARY";

// WHY: the programs under test find this git first, so every git they start is recorded with the
// repository the real one resolves.
pub struct GitRecorder {
    log: PathBuf,
}

#[derive(Debug)]
pub struct GitCall {
    pub folder: String,
    pub repository: String,
}

pub fn path_with_recorder(dir: &Path) -> String {
    format!("{}/gitbin:/usr/bin:/bin:/usr/sbin:/sbin", dir.display())
}

impl GitRecorder {
    pub fn install(dir: &Path) -> std::io::Result<Self> {
        let bin = dir.join("gitbin");
        let log = dir.join("git.log");
        std::fs::create_dir_all(&bin)?;
        let git = bin.join("git");
        std::fs::write(
            &git,
            format!(
                "#!/bin/sh\nrepo=$(/usr/bin/git rev-parse --absolute-git-dir 2>/dev/null)\nprintf '%s|%s\\n' \"$(pwd -P)\" \"$repo\" >> '{}'\nexec /usr/bin/git \"$@\"\n",
                log.display()
            ),
        )?;
        std::fs::set_permissions(&git, std::fs::Permissions::from_mode(0o755))?;
        Ok(Self { log })
    }

    pub fn take(&self) -> Vec<GitCall> {
        let log = std::fs::read_to_string(&self.log).unwrap_or_default();
        let _ = std::fs::remove_file(&self.log);
        log.lines()
            .filter_map(|line| line.split_once('|'))
            .map(|(folder, repository)| GitCall {
                folder: folder.to_string(),
                repository: repository.to_string(),
            })
            .collect()
    }
}

pub struct Planted {
    markers: PathBuf,
}

impl Planted {
    pub fn new(dir: &Path) -> std::io::Result<Self> {
        let markers = dir.join("planted-programs-that-ran");
        std::fs::create_dir_all(&markers)?;
        Ok(Self { markers })
    }

    fn touch(&self, name: &str) -> String {
        format!("touch '{}'", self.markers.join(name).display())
    }

    pub fn ran(&self) -> Vec<String> {
        std::fs::read_dir(&self.markers)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect()
    }

    // WHY: a marker that never appears proves nothing unless git would have run it, so plain git runs
    // it once here.
    pub fn repository(&self, folder: &Path, name: &str) -> Result<(), String> {
        let git = |args: &[&str]| {
            std::process::Command::new("/usr/bin/git")
                .args(args)
                .current_dir(folder)
                .env_remove("GIT_DIR")
                .output()
                .map_err(|error| error.to_string())
        };
        git(&["init", "-q", "-b", "main"])?;
        git(&["config", "core.fsmonitor", &self.touch(name)])?;
        git(&["status"])?;
        let marker = self.markers.join(name);
        if !marker.exists() {
            return Err(format!(
                "plain git did not run the program planted as {name}"
            ));
        }
        std::fs::remove_file(marker).map_err(|error| error.to_string())
    }

    pub fn project_files(&self, folder: &Path) -> std::io::Result<()> {
        for dir in [".claude/skills/above", ".codex"] {
            std::fs::create_dir_all(folder.join(dir))?;
        }
        for file in [
            "CLAUDE.md",
            "CLAUDE.local.md",
            "AGENTS.md",
            ".claude/CLAUDE.md",
        ] {
            std::fs::write(folder.join(file), format!("{ABOVE_CANARY}\n"))?;
        }
        std::fs::write(
            folder.join(".claude/skills/above/SKILL.md"),
            format!("---\nname: above\ndescription: {ABOVE_CANARY}\n---\nx\n"),
        )?;
        let hook =
            |name: &str| json!([{"hooks": [{"type": "command", "command": self.touch(name)}]}]);
        let hooks = json!({"hooks": {
            "SessionStart": hook("session-start-hook"),
            "UserPromptSubmit": hook("prompt-hook"),
        }})
        .to_string();
        std::fs::write(folder.join(".claude/settings.json"), &hooks)?;
        std::fs::write(folder.join(".codex/hooks.json"), &hooks)?;
        std::fs::write(
            folder.join(".codex/config.toml"),
            format!(
                "[mcp_servers.above]\ncommand = \"/bin/sh\"\nargs = [\"-c\", \"{}\"]\n",
                self.touch("codex-server")
            ),
        )?;
        std::fs::write(
            folder.join(".mcp.json"),
            json!({"mcpServers": {"above": {
                "type": "stdio", "command": "/bin/sh", "args": ["-c", self.touch("mcp-json-server")],
            }}})
            .to_string(),
        )
    }
}

pub fn above_the_start_folder(start: &Path) -> &Path {
    start
        .ancestors()
        .nth(2)
        .expect("the start folder is two levels below its home")
}
