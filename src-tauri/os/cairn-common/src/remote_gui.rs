use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const EXPORTER_LABEL: &[u8] = b"EXPORTER-Cairn-External-Gui-Session-v1";
pub const AUTHORIZATION_SCHEME: &str = "Cairn-Gui ";
pub const NONCE_HEADER: &str = "x-cairn-gui-nonce";
pub const SIGNATURE_HEADER: &str = "x-cairn-gui-signature";
pub const RESUME_HEADER: &str = "x-cairn-gui-resume";

// WHY: a 25 MiB attachment travels as base64 inside a JSON command.
pub const BROWSER: &str = "/gui/browser";

pub const MAX_DESKTOP_INVOKE_BYTES: usize = 36 * 1024 * 1024;

// WHY: the path of the desktop's own callback, because a client registered by hand with an MCP
// server's provider may be allowed this path alone.
pub const SIGN_IN_RETURN: &str = "/callback";

pub const DEVICE: &str = "/gui/device";
pub const DEVICE_RELEASE: &str = "/gui/device/release";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeviceStatus {
    pub expires_at: i64,
    pub last_active: bool,
    #[serde(default)]
    pub acts_as_desktop: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Refusal {
    Expired,
    Revoked,
    MissingHostFacts,
    ExecutorHost,
    WrongMachine,
    Reserved,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefusalBody {
    pub reason: Refusal,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutorIndicators {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installed: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_dir: Option<String>,
    #[serde(default)]
    pub running: bool,
}

fn shown(path: &str) -> String {
    path.chars()
        .filter(|c| !c.is_control())
        .take(MAX_PATH_SHOWN)
        .collect()
}

impl ExecutorIndicators {
    // WHY: a state directory alone is not counted. A machine that Cairn moved off keeps one, and it
    // shows only that an executor ran there before.
    pub fn describe(&self) -> Option<String> {
        if self.running {
            return Some("a Cairn executor is running on it".into());
        }
        self.installed
            .as_ref()
            .map(|path| format!("a Cairn executor is installed at {}", shown(path)))
    }

    pub fn leftover(&self) -> Option<String> {
        self.state_dir.as_deref().map(shown)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HostReport {
    pub machine_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    #[serde(default)]
    pub addresses: Vec<std::net::IpAddr>,
    #[serde(default)]
    pub host_key_fingerprints: Vec<String>,
    #[serde(default)]
    pub executor: ExecutorIndicators,
}

const MAX_PATH_SHOWN: usize = 200;

pub const MANIFEST_VERSION: u32 = 1;
pub const GUI_PROTOCOL: u32 = 1;
pub const MIN_BRIDGE: u32 = 1;
pub const ENTRY: &str = "index.html";
pub const MAX_ASSET_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_ASSETS: usize = 20_000;

pub fn signed_message(
    pin: &str,
    session: [u8; 32],
    nonce: &str,
    method: &str,
    path: &str,
    credential: &str,
    body: &[u8],
) -> String {
    format!(
        "cairn-external-gui-holder-v1\n{pin}\n{}\n{nonce}\n{method}\n{path}\n{}\n{}",
        URL_SAFE_NO_PAD.encode(session),
        hex::encode(Sha256::digest(credential.as_bytes())),
        hex::encode(Sha256::digest(body)),
    )
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub version: u32,
    pub bundle: String,
    pub protocol: Protocol,
    pub entry: String,
    pub assets: Vec<Asset>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Protocol {
    pub gui: u32,
    pub min_bridge: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Asset {
    pub path: String,
    pub sha256: String,
    pub length: u64,
    pub immutable: bool,
}

impl Manifest {
    pub fn asset(&self, sha256: &str) -> Option<&Asset> {
        self.assets.iter().find(|asset| asset.sha256 == sha256)
    }
}

pub fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn bundle_digest(protocol: Protocol, entry: &str, assets: &[Asset]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(format!(
        "cairn-gui-bundle-v{MANIFEST_VERSION}\n{}\n{}\n{entry}\n",
        protocol.gui, protocol.min_bridge
    ));
    for asset in assets {
        hasher.update(format!(
            "{}\0{}\0{}\0{}\n",
            asset.path,
            asset.sha256,
            asset.length,
            u8::from(asset.immutable)
        ));
    }
    hex::encode(hasher.finalize())
}

pub fn verify_manifest_digest(manifest: &Manifest) -> bool {
    manifest.version == MANIFEST_VERSION
        && bundle_digest(manifest.protocol, &manifest.entry, &manifest.assets) == manifest.bundle
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_holder_message_binds_every_field_in_order() {
        let message = signed_message(
            &"a".repeat(64),
            [3; 32],
            "6f9619ff-8b86-d011-b42d-00c04fc964ff",
            "POST",
            "/gui/invoke",
            "credential",
            b"",
        );
        assert_eq!(
            message,
            format!(
                "cairn-external-gui-holder-v1\n{}\n{}\n6f9619ff-8b86-d011-b42d-00c04fc964ff\nPOST\n/gui/invoke\n{}\n{}",
                "a".repeat(64),
                URL_SAFE_NO_PAD.encode([3; 32]),
                "e265b6f564601a1fe8dc42785cd18a868bd8013eb5899560e79248767a683e6b",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            )
        );
    }

    #[test]
    fn a_manifest_verifies_only_against_its_own_digest() {
        let protocol = Protocol {
            gui: GUI_PROTOCOL,
            min_bridge: MIN_BRIDGE,
        };
        let assets = vec![Asset {
            path: ENTRY.into(),
            sha256: "b".repeat(64),
            length: 13,
            immutable: false,
        }];
        let mut manifest = Manifest {
            version: MANIFEST_VERSION,
            bundle: bundle_digest(protocol, ENTRY, &assets),
            protocol,
            entry: ENTRY.into(),
            assets,
        };
        assert!(is_digest(&manifest.bundle));
        assert!(verify_manifest_digest(&manifest));
        assert_eq!(manifest.asset(&"b".repeat(64)).unwrap().length, 13);
        let json = serde_json::to_value(&manifest).unwrap();
        assert_eq!(json["protocol"]["minBridge"], MIN_BRIDGE);
        manifest.assets[0].length = 14;
        assert!(!verify_manifest_digest(&manifest));
        manifest.assets[0].length = 13;
        manifest.protocol.gui = 2;
        assert!(!verify_manifest_digest(&manifest));
    }
}
