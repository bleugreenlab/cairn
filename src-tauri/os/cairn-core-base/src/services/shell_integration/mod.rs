use portable_pty::CommandBuilder;
use std::path::{Path, PathBuf};

const ZSH_ZSHENV: &str = include_str!("zshenv.zsh");
const ZSH_ZSHRC: &str = include_str!("zshrc.zsh");
const BASH_RC: &str = include_str!("bash.bash");
const FISH_INIT: &str = include_str!("fish.fish");

pub fn integration_dir() -> PathBuf {
    cairn_common::paths::cairn_home().join("shell_integration")
}

pub fn apply_shell_integration(cmd: &mut CommandBuilder, shell_path: &str, dir: &Path) {
    match shell_basename(shell_path).as_str() {
        "zsh" => {
            let zdotdir = dir.join("zsh");
            if write_script(&zdotdir.join(".zshenv"), ZSH_ZSHENV).is_err()
                || write_script(&zdotdir.join(".zshrc"), ZSH_ZSHRC).is_err()
            {
                return;
            }
            // WHY: the injected zsh startup scripts need the original ZDOTDIR to source the user's config.
            if let Some(orig) = std::env::var_os("ZDOTDIR") {
                cmd.env("CAIRN_ZDOTDIR_ORIG", orig);
            }
            cmd.env("ZDOTDIR", &zdotdir);
        }
        "bash" => {
            let rc = dir.join("bash.bash");
            if write_script(&rc, BASH_RC).is_err() {
                return;
            }
            cmd.arg("--rcfile");
            cmd.arg(&rc);
        }
        "fish" => {
            let init = dir.join("fish.fish");
            if write_script(&init, FISH_INIT).is_err() {
                return;
            }
            cmd.arg("--init-command");
            cmd.arg(format!("source {}", shell_quote(&init)));
        }
        _ => {}
    }
}

fn shell_basename(shell_path: &str) -> String {
    let name = Path::new(shell_path)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("")
        .to_lowercase();
    name.trim_end_matches(".exe").to_string()
}

// WHY: overwriting the installed scripts ensures that a new binary uses its bundled hooks.
fn write_script(path: &Path, contents: &str) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, contents)
}

fn shell_quote(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basename_strips_dir_and_exe_and_lowercases() {
        assert_eq!(shell_basename("BASH.EXE"), "bash");
    }

    #[test]
    fn unknown_shell_leaves_command_untouched() {
        let dir = std::env::temp_dir().join("cairn-shell-integ-test-unknown");
        let mut cmd = CommandBuilder::new("/bin/dash");
        apply_shell_integration(&mut cmd, "/bin/dash", &dir);
        assert!(cmd.get_argv().len() == 1);
    }

    #[test]
    fn bash_gets_rcfile_and_materializes_script() {
        let dir = std::env::temp_dir().join(format!(
            "cairn-shell-integ-test-bash-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cmd = CommandBuilder::new("/bin/bash");
        apply_shell_integration(&mut cmd, "/bin/bash", &dir);
        assert!(dir.join("bash.bash").exists());
        let argv = cmd.get_argv();
        assert!(argv.iter().any(|a| a.to_str() == Some("--rcfile")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn zsh_materializes_zdotdir_scripts() {
        let dir =
            std::env::temp_dir().join(format!("cairn-shell-integ-test-zsh-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cmd = CommandBuilder::new("/bin/zsh");
        apply_shell_integration(&mut cmd, "/bin/zsh", &dir);
        assert!(dir.join("zsh").join(".zshenv").exists());
        assert!(dir.join("zsh").join(".zshrc").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
