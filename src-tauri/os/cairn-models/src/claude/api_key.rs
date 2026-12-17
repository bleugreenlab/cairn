use std::path::{Path, PathBuf};

use cairn_common::claude_stores::CLAUDE_API_KEY_HOME_DIR as API_KEY_HOME_DIR;

use crate::interface::session::SecretEnv;

pub const API_KEY_ENV: &str = "ANTHROPIC_API_KEY";

pub fn api_key_home(config_dir: &Path) -> PathBuf {
    config_dir.join(API_KEY_HOME_DIR)
}

pub fn prepare_api_key_home(config_dir: &Path) -> Result<PathBuf, String> {
    if config_dir.as_os_str().is_empty() {
        return Err(
            "API-key Claude launches have no home: the credential store has no configuration root"
                .to_string(),
        );
    }
    let home = api_key_home(config_dir);
    std::fs::create_dir_all(&home)
        .map_err(|e| format!("could not create {}: {e}", home.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("could not restrict {}: {e}", home.display()))?;
    }
    crate::claude::settings::ensure_cleanup_period(&home)?;
    Ok(home)
}

pub fn api_key_launch(key: &str, home: &Path) -> SecretEnv {
    SecretEnv::new()
        .with(API_KEY_ENV, key)
        .with("CLAUDE_CONFIG_DIR", home.to_string_lossy())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_home_is_under_the_configuration_root_and_owner_only() {
        let root = tempfile::tempdir().unwrap();
        let home = prepare_api_key_home(root.path()).unwrap();
        assert_eq!(home, api_key_home(root.path()));
        assert!(home.starts_with(root.path()));
        assert!(home.is_dir());
        assert!(!crate::claude::settings::ensure_cleanup_period(&home).unwrap());
        if let Some(user_home) = std::env::var_os("HOME").map(PathBuf::from) {
            assert_ne!(home, user_home);
            assert_ne!(home, user_home.join(".claude"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&home).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700);
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o755)).unwrap();
            prepare_api_key_home(root.path()).unwrap();
            let mode = std::fs::metadata(&home).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700);
        }
    }

    #[test]
    fn no_configuration_root_is_no_home() {
        assert!(prepare_api_key_home(Path::new("")).is_err());
    }

    #[test]
    fn the_launch_carries_the_key_and_the_home_and_nothing_else() {
        let home = Path::new("/config/claude-api-key");
        let env = api_key_launch("sk-SENTINEL", home);
        assert_eq!(
            env.names().collect::<Vec<_>>(),
            [API_KEY_ENV, "CLAUDE_CONFIG_DIR"]
        );
        assert!(env.contains_value("sk-SENTINEL"));
        assert!(env.contains_value("/config/claude-api-key"));
    }
}
