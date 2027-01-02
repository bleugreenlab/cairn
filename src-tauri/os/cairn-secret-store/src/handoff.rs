use std::fmt;
use std::path::Path;

use base64::{engine::general_purpose::STANDARD, Engine};
use cairn_common::auth::SECRET_STORE_FILE;
use cairn_common::installation_move::{
    BoxOffer, KeyPacket, MoveBinding, SealedStore, PACKET_FORMAT, PACKET_VERSION,
};
use cairn_common::pq::xwing_hpke as hpke;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::custody::{KeyCustody, KeyRead};
use crate::format::{self, StoreFile};
use crate::lease::{acquire_credential_lease, DEFAULT_LEASE_WAIT};
use crate::restore;
use crate::seal::{Dek, Keys};
use crate::store::{install_key, mint_lease, stage_store, sweep_leftovers, LEASE_SCOPE};
use crate::{SealedFileStore, Unavailable};

const INFO: &[u8] = b"cairn.installation-move.data-key.v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandoffRefusal {
    InvalidRecipient(String),
    RecipientNotApproved { approved: String, offered: String },
    Malformed(String),
    AnotherMove,
    NotForThisMachine { addressed: String, held: String },
    StoreChanged,
    NotTheCopiedStore,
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
            Self::NotTheCopiedStore => f.write_str(
                "The secret store is not the one the approved copy was made with. Nothing was released or installed. Abandon this move and start a new one.",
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

    pub fn place(&self, key: &RecipientKey) -> Result<(), String> {
        for leftover in self.0.leftovers() {
            std::fs::remove_file(&leftover)
                .map_err(|error| format!("cannot remove {}: {error}", leftover.display()))?;
        }
        self.0
            .create(&Zeroizing::new(STANDARD.encode(key.0.as_ref())))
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NeverStarted {
    pub binding: MoveBinding,
    pub key_id: String,
    pub challenge: String,
}

impl NeverStarted {
    pub fn challenge(binding: MoveBinding, key_id: String) -> Self {
        let mut bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        Self {
            binding,
            key_id,
            challenge: hex::encode(bytes),
        }
    }

    fn statement(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for field in [
            "cairn.installation-move.v1: this installation never started here",
            &self.binding.move_id,
            &self.binding.installation_id,
            &self.binding.instance_id,
            &self.key_id,
            &self.challenge,
        ] {
            out.extend((field.len() as u64).to_be_bytes());
            out.extend(field.as_bytes());
        }
        out
    }
}

// WHY: this proves only that the answer came from a holder of the data key. The caller must have
// checked, under the owner lock, that the home never started, and must record the answer durably
// before it leaves. Someone who already holds the key, or a box rolled back from a disk snapshot,
// can still forge or outlive an answer; both are accepted.
pub fn answer_never_started(
    custody: &dyn KeyCustody,
    pending: Option<(&RecipientKey, &KeyPacket)>,
    claim: &NeverStarted,
) -> Result<String, HandoffRefusal> {
    let held = match custody.load() {
        KeyRead::Present(dek) => Some(Keys::derive(&dek)),
        KeyRead::Unavailable(reason) => return Err(HandoffRefusal::Unavailable(reason)),
        KeyRead::Absent => None,
    };
    // WHY: a machine that already held another store's key can never install this one, so the packet
    // has to be enough for it to answer.
    let keys = match (held, pending) {
        (Some(keys), _) if keys.key_id == claim.key_id => keys,
        (_, Some((recipient, packet))) => open_packet(recipient, &claim.binding, packet)?,
        (Some(_), None) => return Err(HandoffRefusal::AnotherKeyHeld),
        (None, None) => {
            return Err(HandoffRefusal::Unavailable(
                "this machine holds neither the data key nor a packet it can open".into(),
            ))
        }
    };
    if keys.key_id != claim.key_id {
        return Err(HandoffRefusal::AnotherKeyHeld);
    }
    Ok(keys.never_started_tag(&claim.statement()))
}

pub fn never_started_is_proved(
    custody: &dyn KeyCustody,
    claim: &NeverStarted,
    answer: &str,
) -> Result<bool, HandoffRefusal> {
    match custody.load() {
        KeyRead::Present(dek) => {
            let keys = Keys::derive(&dek);
            Ok(keys.key_id == claim.key_id
                && keys.never_started_matches(&claim.statement(), answer))
        }
        KeyRead::Absent => Err(HandoffRefusal::Unavailable(
            "this machine no longer holds the data key".into(),
        )),
        KeyRead::Unavailable(reason) => Err(HandoffRefusal::Unavailable(reason)),
    }
}

pub fn destroy_moved_key(custody: &dyn KeyCustody, key_id: &str) -> Result<(), HandoffRefusal> {
    let _mint = mint_lease(custody, DEFAULT_LEASE_WAIT).map_err(HandoffRefusal::Unavailable)?;
    sweep_leftovers(custody);
    match custody.load() {
        KeyRead::Absent => Ok(()),
        KeyRead::Unavailable(reason) => Err(HandoffRefusal::Unavailable(reason)),
        KeyRead::Present(dek) if Keys::derive(&dek).key_id != key_id => {
            Err(HandoffRefusal::AnotherKeyHeld)
        }
        KeyRead::Present(_) => {
            custody.destroy().map_err(HandoffRefusal::Write)?;
            match custody.load() {
                KeyRead::Absent => Ok(()),
                _ => Err(HandoffRefusal::Write(
                    "the data key is still held after it was destroyed".into(),
                )),
            }
        }
    }
}

// WHY: asked before anything is installed, so it takes no lease, and a key kept in a file is looked for
// only there. A development build on a Mac would otherwise read the login keychain as well.
pub fn held_key_id(custody: &dyn KeyCustody) -> Result<Option<String>, String> {
    let read = custody
        .load_without_prompting()
        .unwrap_or_else(|| custody.load());
    match read {
        KeyRead::Absent => Ok(None),
        KeyRead::Present(dek) => Ok(Some(Keys::derive(&dek).key_id)),
        KeyRead::Unavailable(reason) => Err(reason),
    }
}

pub fn key_id_without_prompting(custody: &dyn KeyCustody) -> Option<String> {
    match custody.load_without_prompting()? {
        KeyRead::Present(dek) => Some(Keys::derive(&dek).key_id),
        KeyRead::Absent | KeyRead::Unavailable(_) => None,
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

fn describe(bytes: &[u8], file: &StoreFile) -> SealedStore {
    SealedStore {
        key_id: file.key_id.clone(),
        epoch: file.epoch,
        sha256: hex::encode(Sha256::digest(bytes)),
    }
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
    pub fn sealed_store(&self) -> Result<SealedStore, Unavailable> {
        self.capture()
            .map(|(bytes, file, _)| describe(&bytes, &file))
    }

    // WHY: `copied` is compared with the very bytes captured for the packet, so a write between the
    // check and the capture cannot slip in.
    pub fn seal_for_move(
        &self,
        offer: &BoxOffer,
        approved_fingerprint: &str,
        binding: &MoveBinding,
        copied: &SealedStore,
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
        let live = describe(&store, &file);
        if live != *copied {
            return Err(HandoffRefusal::NotTheCopiedStore);
        }
        let mut packet = KeyPacket {
            format: PACKET_FORMAT.into(),
            version: PACKET_VERSION,
            binding: binding.clone(),
            recipient_fingerprint: recipient.fingerprint(),
            key_id: live.key_id,
            epoch: live.epoch,
            store_sha256: live.sha256,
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
    copied: &SealedStore,
    packet: &KeyPacket,
    store: &[u8],
) -> Result<InstalledStore, HandoffRefusal> {
    let keys = open_packet(recipient, expected, packet)?;
    if packet.sealed_store() != *copied {
        return Err(HandoffRefusal::NotTheCopiedStore);
    }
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
