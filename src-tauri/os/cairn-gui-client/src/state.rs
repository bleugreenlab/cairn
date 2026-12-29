use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::fsutil;
use crate::key::{KeyBacking, KeyMaterial};

const FILE: &str = "device.json";
const VERSION: u32 = 1;
const MAX_STATE_BYTES: u64 = 64 * 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeviceState {
    pub version: u32,
    pub enrollment_id: String,
    pub credential: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_credential: Option<String>,
    pub key_backing: KeyBacking,
    pub public_key: String,
    pub key: KeyMaterial,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
}

impl DeviceState {
    pub fn new(
        enrollment_id: String,
        credential: String,
        key_backing: KeyBacking,
        public_key: String,
        key: KeyMaterial,
    ) -> Self {
        Self {
            version: VERSION,
            enrollment_id,
            credential,
            pending_credential: None,
            key_backing,
            public_key,
            key,
            expires_at: None,
        }
    }
}

impl std::fmt::Debug for DeviceState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeviceState")
            .field("enrollment_id", &self.enrollment_id)
            .field("key_backing", &self.key_backing)
            .field("pending", &self.pending_credential.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub struct DeviceStore {
    dir: PathBuf,
}

impl DeviceStore {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn load(&self) -> io::Result<Option<DeviceState>> {
        let path = self.dir.join(FILE);
        let file = match std::fs::File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut bytes = Vec::new();
        io::Read::read_to_end(&mut io::Read::take(file, MAX_STATE_BYTES + 1), &mut bytes)?;
        if bytes.len() as u64 > MAX_STATE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "device state is too large",
            ));
        }
        let state: DeviceState = serde_json::from_slice(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if state.version != VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unsupported device state version {}", state.version),
            ));
        }
        Ok(Some(state))
    }

    pub fn save(&self, state: &DeviceState) -> io::Result<()> {
        let bytes = serde_json::to_vec_pretty(state)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        fsutil::write_atomic_private(&self.dir.join(FILE), &bytes)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn sample() -> DeviceState {
        DeviceState::new(
            "enrollment".into(),
            "credential".into(),
            KeyBacking::PrivateFile,
            "pk".into(),
            KeyMaterial::File {
                pkcs8: "key".into(),
            },
        )
    }

    #[test]
    fn state_is_written_private_and_round_trips() {
        let root = tempfile::tempdir().unwrap();
        let store = DeviceStore::new(root.path().join("device"));
        assert!(store.load().unwrap().is_none());
        let mut state = sample();
        state.pending_credential = Some("next".into());
        store.save(&state).unwrap();
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(store.dir()), 0o700);
        assert_eq!(mode(&store.dir().join("device.json")), 0o600);
        let loaded = store.load().unwrap().unwrap();
        assert_eq!(loaded.pending_credential.as_deref(), Some("next"));
        let json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(store.dir().join("device.json")).unwrap())
                .unwrap();
        assert_eq!(json["key"]["file"]["pkcs8"], "key");
        assert_eq!(json["keyBacking"], "private_file");
        let leftovers = std::fs::read_dir(store.dir()).unwrap().count();
        assert_eq!(leftovers, 1);
    }
}
