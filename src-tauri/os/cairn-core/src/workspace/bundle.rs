pub use cairn_packs::install::*;

use std::path::Path;

pub(crate) fn migrate_desktop_automation(
    git: &dyn cairn_core_base::services::GitClient,
    fs: &dyn cairn_core_base::services::FileSystem,
    config_dir: &Path,
) -> Result<Option<Vec<String>>, String> {
    use crate::config::{pack, settings};
    use cairn_config::fleet::{MachineServiceKey, AXON_MACHINE_SERVICE};

    let notes = settings::migrate_desktop_automation(config_dir)?;
    let key: MachineServiceKey = AXON_MACHINE_SERVICE.parse()?;
    if !settings::load_fleet(config_dir)
        .machine_services
        .machines_for(&key)
        .is_empty()
        && pack::lock::read_lock(config_dir, "axon").is_none()
    {
        let source = pack::source_dir(config_dir)
            .ok_or("Cannot migrate Axon selection: no recorded app resource directory")?;
        sync_one_pack(git, fs, &source, config_dir, "axon")?;
    }
    Ok(notes)
}
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub fn shipped_resources() -> &'static Path {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(2)
            .expect("cairn-core manifest is nested under src-tauri")
    }

    pub fn migrate_desktop_automation(
        git: &dyn cairn_core_base::services::GitClient,
        fs: &dyn cairn_core_base::services::FileSystem,
        config_dir: &Path,
    ) -> Result<Option<Vec<String>>, String> {
        super::migrate_desktop_automation(git, fs, config_dir)
    }
}
