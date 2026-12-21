use std::io;
use std::path::Path;

use cairn_common::remote_gui::{self, Protocol};
use serde::Deserialize;

use crate::dial::RunnerIdentity;
use crate::key::KeyBacking;

const MAX_BOOTSTRAP_BYTES: u64 = 16 * 1024;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Bootstrap {
    pub version: u32,
    pub address: String,
    pub pin: String,
    pub display_name: String,
    pub key_backing: KeyBacking,
    pub protocol: Protocol,
    pub bundle: String,
}

impl Bootstrap {
    pub fn load(path: &Path) -> io::Result<Self> {
        let invalid = |message: String| io::Error::new(io::ErrorKind::InvalidData, message);
        let file = std::fs::File::open(path)?;
        let mut bytes = Vec::new();
        io::Read::read_to_end(
            &mut io::Read::take(file, MAX_BOOTSTRAP_BYTES + 1),
            &mut bytes,
        )?;
        if bytes.len() as u64 > MAX_BOOTSTRAP_BYTES {
            return Err(invalid("bootstrap file is too large".into()));
        }
        let bootstrap: Self =
            serde_json::from_slice(&bytes).map_err(|error| invalid(error.to_string()))?;
        if bootstrap.version != 1 {
            return Err(invalid(format!(
                "unsupported bootstrap version {}",
                bootstrap.version
            )));
        }
        if !remote_gui::is_digest(&bootstrap.pin) || !remote_gui::is_digest(&bootstrap.bundle) {
            return Err(invalid(
                "bootstrap pin or bundle is not a SHA-256 digest".into(),
            ));
        }
        if bootstrap.address.is_empty() {
            return Err(invalid("bootstrap has no runner address".into()));
        }
        Ok(bootstrap)
    }

    pub fn runner(&self) -> RunnerIdentity {
        RunnerIdentity {
            address: self.address.clone(),
            pin: self.pin.clone(),
        }
    }
}
