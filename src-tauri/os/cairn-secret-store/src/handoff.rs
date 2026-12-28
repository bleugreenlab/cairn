use std::fmt;
use std::path::Path;

use base64::{engine::general_purpose::STANDARD, Engine};
use cairn_common::auth::SECRET_STORE_FILE;
use cairn_common::installation_move::{
    BoxOffer, KeyPacket, MoveBinding, PACKET_FORMAT, PACKET_VERSION,
};
use cairn_common::pq::xwing_hpke as hpke;
use rand::RngCore;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::custody::{KeyCustody, KeyRead};
use crate::format;
use crate::lease::{acquire_credential_lease, DEFAULT_LEASE_WAIT};
use crate::restore;
use crate::seal::{Dek, Keys};
use crate::store::{install_key, mint_lease, stage_store, sweep_leftovers, LEASE_SCOPE};
use crate::SealedFileStore;

const INFO: &[u8] = b"cairn.installation-move.data-key.v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandoffRefusal {
    InvalidRecipient(String),
    RecipientNotApproved { approved: String, offered: String },
    Malformed(String),
    AnotherMove,
    NotForThisMachine { addressed: String, held: String },
    StoreChanged,
    DoesNotOpen,
    StoreInvalid(String),
    StoreExists,
    AnotherKeyHeld,
    Unavailable(String),
    Write(String),
}

impl fmt::Display for HandoffRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRecipient(reason) => {
                write!(f, "The target machine's key cannot be used: {reason}.")
            }
            Self::RecipientNotApproved { approved, offered } => write!(
                f,
                "The target machine is not the one that was approved. Approved: {approved}. Offered: {offered}. The data key was not released."
            ),
            Self::Malformed(reason) => {
                write!(f, "The moved data key cannot be read: {reason}.")
            }
            Self::AnotherMove => {
                f.write_str("The moved data key belongs to a different move. Nothing was installed.")
            }
            Self::NotForThisMachine { addressed, held } => write!(
                f,
                "The moved data key is addressed to {addressed}, and this machine's key is {held}. Nothing was installed."
            ),
            Self::StoreChanged => f.write_str(
                "The secret store file is not the one the data key was released with. Nothing was installed.",
            ),
            Self::DoesNotOpen => {
                f.write_str("The moved data key does not open. Nothing was installed.")
            }
            Self::StoreInvalid(reason) => {
                write!(f, "The moved secret store cannot be used: {reason}. Nothing was installed.")
            }
            Self::StoreExists => f.write_str(
                "This home already holds a different secret store. Nothing was replaced.",
            ),
            Self::AnotherKeyHeld => f.write_str(
                "This machine already holds a data key for a different secret store. Nothing was replaced.",
            ),
            Self::Unavailable(reason) => {
                write!(f, "The secret store cannot be moved right now: {reason}")
            }
            Self::Write(reason) => write!(f, "The moved secret store could not be written: {reason}"),
        }
    }
}

impl std::error::Error for HandoffRefusal {}

#[derive(Clone, PartialEq, Eq)]
pub struct RecipientPublicKey(Box<[u8; hpke::PUBLIC_KEY_BYTES]>);

impl fmt::Debug for RecipientPublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RecipientPublicKey({})", self.fingerprint())
    }
}

impl RecipientPublicKey {
    pub fn parse(text: &str) -> Result<Self, HandoffRefusal> {
        let bytes = STANDARD
            .decode(text.trim())
            .map_err(|_| HandoffRefusal::InvalidRecipient("it is not base64".into()))?;
        <[u8; hpke::PUBLIC_KEY_BYTES]>::try_from(bytes.as_slice())
            .map(|bytes| Self(Box::new(bytes)))
            .map_err(|_| {
                HandoffRefusal::InvalidRecipient(format!(
                    "it is {} bytes, not {}",
                    bytes.len(),
                    hpke::PUBLIC_KEY_BYTES
                ))
            })
    }

    pub fn encode(&self) -> String {
        STANDARD.encode(self.0.as_ref())
    }

    pub fn fingerprint(&self) -> String {
        hex::encode(Sha256::digest(self.0.as_ref()))
    }
}

// WHY: no Debug, Display or serde on the private half.
pub struct RecipientKey(Zeroizing<[u8; hpke::SEED_BYTES]>);

impl RecipientKey {
    pub fn generate() -> Self {
        let mut seed = Zeroizing::new([0u8; hpke::SEED_BYTES]);
        rand::rngs::OsRng.fill_bytes(seed.as_mut());
        Self(seed)
    }

    pub fn public(&self) -> RecipientPublicKey {
        RecipientPublicKey(Box::new(hpke::public_key(&self.0)))
    }
}

#[cfg(unix)]
pub struct RecipientKeyFile(crate::custody::private_file::PrivateFile);

#[cfg(unix)]
impl RecipientKeyFile {
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        Self(crate::custody::private_file::PrivateFile::new(path.into()))
    }

    pub fn create(&self) -> Result<RecipientKey, String> {
        for leftover in self.0.leftovers() {
            std::fs::remove_file(&leftover)
                .map_err(|error| format!("cannot remove {}: {error}", leftover.display()))?;
        }
        let key = RecipientKey::generate();
        self.0
            .create(&Zeroizing::new(STANDARD.encode(key.0.as_ref())))?;
        Ok(key)
    }

    pub fn load(&self) -> Result<Option<RecipientKey>, String> {
        let Some(text) = self.0.read()? else {
            return Ok(None);
        };
        let decoded = Zeroizing::new(
            STANDARD
                .decode(text.trim())
                .map_err(|_| "it does not hold a key".to_string())?,
        );
        if decoded.len() != hpke::SEED_BYTES {
            return Err("it does not hold a key".into());
        }
        let mut seed = Zeroizing::new([0u8; hpke::SEED_BYTES]);
        seed.copy_from_slice(&decoded);
        Ok(Some(RecipientKey(seed)))
    }

    pub fn destroy(&self) -> Result<(), String> {
        self.0.remove()
    }
}

pub struct MovedStore {
    pub packet: KeyPacket,
    pub store: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstalledStore {
    pub key_id: String,
    pub epoch: u64,
    pub slots: usize,
    pub key_was_held: bool,
}

fn aad(packet: &KeyPacket) -> Vec<u8> {
    let version = packet.version.to_string();
    let epoch = packet.epoch.to_string();
    let mut out = Vec::new();
    for field in [
        packet.format.as_str(),
        &version,
        &packet.binding.move_id,
        &packet.binding.installation_id,
        &packet.binding.instance_id,
        &packet.recipient_fingerprint,
        &packet.key_id,
        &epoch,
        &packet.store_sha256,
    ] {
        out.extend((field.len() as u64).to_be_bytes());
        out.extend(field.as_bytes());
    }
    out
}

impl SealedFileStore {
    pub fn seal_for_move(
        &self,
        offer: &BoxOffer,
        approved_fingerprint: &str,
        binding: &MoveBinding,
    ) -> Result<MovedStore, HandoffRefusal> {
        let offered = offer.fingerprint();
        if offered != approved_fingerprint {
            return Err(HandoffRefusal::RecipientNotApproved {
                approved: approved_fingerprint.to_string(),
                offered,
            });
        }
        let recipient = RecipientPublicKey::parse(&offer.recipient_key)?;
        let (store, file, keys) = self
            .capture()
            .map_err(|error| HandoffRefusal::Unavailable(error.reason().to_string()))?;
        let mut packet = KeyPacket {
            format: PACKET_FORMAT.into(),
            version: PACKET_VERSION,
            binding: binding.clone(),
            recipient_fingerprint: recipient.fingerprint(),
            key_id: file.key_id.clone(),
            epoch: file.epoch,
            store_sha256: hex::encode(Sha256::digest(&store)),
            enc: String::new(),
            ciphertext: String::new(),
        };
        let mut randomness = Zeroizing::new([0u8; hpke::ENCAPSULATION_RANDOMNESS_BYTES]);
        rand::rngs::OsRng.fill_bytes(randomness.as_mut());
        let (enc, ciphertext) = hpke::seal_base(
            recipient.0.as_ref(),
            INFO,
            &aad(&packet),
            keys.dek().bytes(),
            &randomness,
        )
        .map_err(|error| HandoffRefusal::InvalidRecipient(error.to_string()))?;
        packet.enc = STANDARD.encode(enc);
        packet.ciphertext = STANDARD.encode(ciphertext);
        Ok(MovedStore { packet, store })
    }
}

fn open_packet(
    recipient: &RecipientKey,
    expected: &MoveBinding,
    packet: &KeyPacket,
) -> Result<Keys, HandoffRefusal> {
    if packet.format != PACKET_FORMAT || packet.version != PACKET_VERSION {
        return Err(HandoffRefusal::Malformed(format!(
            "it is {} version {}, which this Cairn does not read",
            packet.format, packet.version
        )));
    }
    if packet.binding != *expected {
        return Err(HandoffRefusal::AnotherMove);
    }
    let held = recipient.public().fingerprint();
    if packet.recipient_fingerprint != held {
        return Err(HandoffRefusal::NotForThisMachine {
            addressed: packet.recipient_fingerprint.clone(),
            held,
        });
    }
    let decode = |field: &str, name: &str| {
        STANDARD
            .decode(field)
            .map_err(|_| HandoffRefusal::Malformed(format!("its {name} is not base64")))
    };
    let plaintext = hpke::open_base(
        &recipient.0,
        &decode(&packet.enc, "encapsulation")?,
        INFO,
        &aad(packet),
        &decode(&packet.ciphertext, "ciphertext")?,
    )
    .map(Zeroizing::new)
    .map_err(|_| HandoffRefusal::DoesNotOpen)?;
    let dek = Dek::from_bytes(&plaintext).ok_or(HandoffRefusal::DoesNotOpen)?;
    let keys = Keys::derive(&dek);
    if keys.key_id != packet.key_id {
        return Err(HandoffRefusal::DoesNotOpen);
    }
    Ok(keys)
}

pub fn install_moved_store(
    home: &Path,
    custody: &dyn KeyCustody,
    recipient: &RecipientKey,
    expected: &MoveBinding,
    packet: &KeyPacket,
    store: &[u8],
) -> Result<InstalledStore, HandoffRefusal> {
    let keys = open_packet(recipient, expected, packet)?;
    if hex::encode(Sha256::digest(store)) != packet.store_sha256 {
        return Err(HandoffRefusal::StoreChanged);
    }
    let file = std::str::from_utf8(store)
        .map_err(|_| "it is not text".to_string())
        .and_then(format::parse)
        .map_err(HandoffRefusal::StoreInvalid)?;
    restore::verify(&keys, &file).map_err(HandoffRefusal::StoreInvalid)?;

    let _mint = mint_lease(custody, DEFAULT_LEASE_WAIT).map_err(HandoffRefusal::Unavailable)?;
    sweep_leftovers(custody);
    let _lease = acquire_credential_lease(home, LEASE_SCOPE, DEFAULT_LEASE_WAIT)
        .map_err(|error| HandoffRefusal::Unavailable(error.to_string()))?;
    let key_was_held = match custody.load() {
        KeyRead::Present(dek) if Keys::derive(&dek).key_id == keys.key_id => true,
        KeyRead::Present(_) => return Err(HandoffRefusal::AnotherKeyHeld),
        KeyRead::Absent => false,
        KeyRead::Unavailable(reason) => return Err(HandoffRefusal::Unavailable(reason)),
    };
    place_store(home, store)?;
    if !key_was_held {
        install_key(custody, &keys).map_err(HandoffRefusal::Unavailable)?;
    }
    Ok(InstalledStore {
        key_id: file.key_id,
        epoch: file.epoch,
        slots: file.slots.len(),
        key_was_held,
    })
}

fn place_store(home: &Path, store: &[u8]) -> Result<(), HandoffRefusal> {
    let path = home.join(SECRET_STORE_FILE);
    match std::fs::symlink_metadata(&path) {
        Ok(meta) => {
            let same = meta.file_type().is_file()
                && std::fs::read(&path)
                    .map_err(|error| {
                        HandoffRefusal::Write(format!("cannot read {}: {error}", path.display()))
                    })?
                    .as_slice()
                    == store;
            return if same {
                Ok(())
            } else {
                Err(HandoffRefusal::StoreExists)
            };
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(HandoffRefusal::Write(format!(
                "cannot inspect {}: {error}",
                path.display()
            )))
        }
    }
    stage_store(home, store)
        .map_err(HandoffRefusal::Write)?
        .persist_noclobber(&path)
        .map_err(|error| {
            HandoffRefusal::Write(format!("cannot place {}: {}", path.display(), error.error))
        })?;
    #[cfg(unix)]
    std::fs::File::open(home)
        .and_then(|dir| dir.sync_all())
        .map_err(|error| {
            HandoffRefusal::Write(format!("cannot settle {}: {error}", home.display()))
        })?;
    Ok(())
}
