use std::path::{Path, PathBuf};
use std::sync::Once;

pub struct ProbeHome(PathBuf);

impl ProbeHome {
    pub fn create() -> std::io::Result<Self> {
        static CLEARED: Once = Once::new();
        Self::create_in(&cairn_common::paths::codex_probe_homes(), &CLEARED)
    }

    fn create_in(homes: &Path, cleared: &Once) -> std::io::Result<Self> {
        cleared.call_once(|| {
            if let Err(error) = std::fs::remove_dir_all(homes) {
                if error.kind() != std::io::ErrorKind::NotFound {
                    log::warn!("could not remove earlier Codex probe homes: {error}");
                }
            }
        });
        let home = Self(homes.join(uuid::Uuid::new_v4().to_string()));
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&home.0)?;
        Ok(home)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ProbeHome {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_probe_home_is_in_the_cairn_home_and_goes_with_its_probe() {
        assert_eq!(
            ProbeHome::create().unwrap().path().parent(),
            Some(cairn_common::paths::codex_probe_homes().as_path())
        );

        let dir = tempfile::tempdir().unwrap();
        let (homes, cleared) = (dir.path().join("homes"), Once::new());
        std::fs::create_dir_all(homes.join("left-by-a-crash")).unwrap();
        let home = ProbeHome::create_in(&homes, &cleared).unwrap();
        assert!(!homes.join("left-by-a-crash").exists());
        std::fs::write(home.path().join("config.toml"), "").unwrap();
        let beside = ProbeHome::create_in(&homes, &cleared).unwrap();
        assert!(home.path().join("config.toml").exists());
        let path = home.path().to_path_buf();
        drop(home);
        assert!(!path.exists());
        assert!(beside.path().exists());
    }
}
