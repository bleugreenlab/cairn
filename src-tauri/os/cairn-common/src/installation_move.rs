use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::duration::format_timeout_ms;
use crate::operator_act::{encode, Audience, Challenge, EncodedAct, OperatorAct};
use crate::owner_only;
use crate::pq::xwing_hpke::PUBLIC_KEY_BYTES;
use crate::security_key::RP_ID;

pub const PACKET_FORMAT: &str = "cairn-moved-data-key";
pub const PACKET_VERSION: u32 = 1;

pub const MOVE_FILE: &str = "move.json";
pub const RECORD_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MoveBinding {
    pub move_id: String,
    pub installation_id: String,
    pub instance_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KeyPacket {
    pub format: String,
    pub version: u32,
    pub binding: MoveBinding,
    pub recipient_fingerprint: String,
    pub key_id: String,
    pub epoch: u64,
    pub store_sha256: String,
    pub enc: String,
    pub ciphertext: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SealedStore {
    pub key_id: String,
    pub epoch: u64,
    pub sha256: String,
}

impl KeyPacket {
    pub fn sealed_store(&self) -> SealedStore {
        SealedStore {
            key_id: self.key_id.clone(),
            epoch: self.epoch,
            sha256: self.store_sha256.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BoxOffer {
    pub recipient_key: String,
    pub gui_certificate_pin: String,
}

impl BoxOffer {
    // WHY: one fingerprint over both keys, so the operator's one comparison also vouches for the
    // certificate his Mac will connect to.
    pub fn fingerprint(&self) -> String {
        let mut hasher = Sha256::new();
        for field in [
            "cairn.installation-move.box-offer.v1",
            &self.recipient_key,
            &self.gui_certificate_pin,
        ] {
            hasher.update((field.len() as u64).to_be_bytes());
            hasher.update(field.as_bytes());
        }
        hex::encode(hasher.finalize())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MovedSnapshot {
    pub snapshot_id: String,
    pub manifest_sha256: String,
}

impl MovedSnapshot {
    fn made_at(&self) -> Option<String> {
        let (day, time) = self.snapshot_id.split_once('Z')?.0.split_once('T')?;
        let digits =
            |text: &str, len| text.len() == len && text.bytes().all(|b| b.is_ascii_digit());
        (digits(day, 8) && digits(time, 6)).then(|| {
            format!(
                "{}-{}-{} {}:{} UTC",
                &day[..4],
                &day[4..6],
                &day[6..],
                &time[..2],
                &time[2..4]
            )
        })
    }
}

// WHY: the snapshot's digest and the store's identity were computed here, from the bytes that were
// restored. Those bytes are removed afterwards, so the later steps compare with this.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RestoredCopy {
    pub snapshot: MovedSnapshot,
    pub secret_store: SealedStore,
    pub installation_id: String,
    pub instance_id: String,
}

// WHY: names what was answered for, so a retire that is run again after a stop destroys those keys and
// no others, whatever it is told then.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetiredCopy {
    pub answer: String,
    pub binding: MoveBinding,
    pub key_id: String,
    pub challenge: String,
    pub recipient_fingerprint: String,
    #[serde(alias = "keysDestroyed")]
    pub settled: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub data_key_kept: bool,
}

fn is_sha256(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(crate) fn ceremony_nonce(ceremony_id: &str) -> Result<&[u8; 32], String> {
    ceremony_id
        .strip_prefix("skc_")
        .and_then(|suffix| suffix.as_bytes().try_into().ok())
        .ok_or_else(|| "Invalid ceremony nonce".into())
}

pub const RELEASE_WINDOW_MS: i64 = 12 * 60 * 60 * 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MoveDirection {
    Outbound,
    Return,
}

impl MoveDirection {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Outbound => "outbound",
            Self::Return => "return",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MoveTerms {
    pub move_id: String,
    pub direction: MoveDirection,
    pub target_name: String,
    pub target_home: String,
    pub source_machine: String,
    pub source_home: String,
    pub offer: BoxOffer,
    pub ssh_host_key_fingerprints: Vec<String>,
    pub release_by_ms: i64,
    pub snapshot: MovedSnapshot,
}

impl MoveTerms {
    pub fn encode(
        &self,
        installation_id: &str,
        ceremony_id: &str,
        issued_at_ms: i64,
        expires_at_ms: i64,
    ) -> Result<EncodedAct, String> {
        for (name, value) in [
            ("move id", &self.move_id),
            ("target name", &self.target_name),
            ("target home", &self.target_home),
            ("source machine", &self.source_machine),
            ("source home", &self.source_home),
            ("snapshot", &self.snapshot.snapshot_id),
        ] {
            if value.trim().is_empty() {
                return Err(format!("The move names no {name}"));
            }
        }
        let pin = &self.offer.gui_certificate_pin;
        if !is_sha256(pin) {
            return Err("The target machine's certificate pin is not a SHA-256 fingerprint".into());
        }
        if !is_sha256(&self.snapshot.manifest_sha256) {
            return Err("The move's snapshot has no SHA-256 digest".into());
        }
        let recipient = STANDARD
            .decode(&self.offer.recipient_key)
            .ok()
            .filter(|key| key.len() == PUBLIC_KEY_BYTES)
            .ok_or("The target machine's key cannot be read")?;
        if self.ssh_host_key_fingerprints.is_empty()
            || !self.ssh_host_key_fingerprints.iter().all(|key| {
                key.strip_prefix("SHA256:")
                    .is_some_and(|digest| !digest.is_empty() && !digest.contains(','))
            })
        {
            return Err(
                "The move needs the SHA-256 fingerprints of the box's SSH host keys".into(),
            );
        }
        if self.release_by_ms <= issued_at_ms
            || self.release_by_ms > issued_at_ms.saturating_add(RELEASE_WINDOW_MS)
        {
            return Err("The data key must be released within 12 hours of the approval".into());
        }
        let made_at = self
            .snapshot
            .made_at()
            .ok_or("The move's snapshot does not say when it was made")?;
        let nonce = ceremony_nonce(ceremony_id)?;
        let time = |ms: i64| u64::try_from(ms).map_err(|error| error.to_string());
        let release_by_ms = time(self.release_by_ms)?;
        let window =
            format_timeout_ms(time(self.release_by_ms - issued_at_ms)?.next_multiple_of(60_000));
        let offer = self.offer.fingerprint();
        let (target, home) = (&self.target_name, &self.target_home);
        let (from, machine) = (&self.source_home, &self.source_machine);
        let summary = match self.direction {
            MoveDirection::Outbound => format!(
                "Move this Cairn installation to {target}, from the copy made {made_at}. After the release Cairn runs there and no longer here. Approve only if your own SSH or console session on {target} shows this fingerprint: {offer}. Do not compare it with a value Cairn shows you. Secrets go to {home} and must be released within {window}. From: {from} on {machine}. No other prompt follows."
            ),
            MoveDirection::Return => format!(
                "Move this Cairn installation back to {target}, from the copy made {made_at}. After the release Cairn runs on {target} and no longer on {machine}. Secrets go to {home} and must be released within {window}. Only the key that the Cairn app made on {target} for this can open them, and the app has checked that this is the one named here: {offer}. From: {from} on {machine}. No other prompt follows."
            ),
        };
        encode(
            &OperatorAct::InstallationMove {
                move_id: &self.move_id,
                direction: self.direction.as_str(),
                target_name: &self.target_name,
                target_home: &self.target_home,
                source_machine: &self.source_machine,
                source_home: &self.source_home,
                offer_fingerprint: &offer,
                recipient_key_fingerprint: &hex::encode(Sha256::digest(&recipient)),
                gui_certificate_pin: pin,
                ssh_host_key_fingerprints: &self.ssh_host_key_fingerprints.join(","),
                release_by_ms,
                snapshot_id: &self.snapshot.snapshot_id,
                manifest_sha256: &self.snapshot.manifest_sha256,
            },
            Audience {
                installation_id,
                rp_id: RP_ID,
            },
            Challenge {
                nonce,
                issued_at_ms: time(issued_at_ms)?,
                expires_at_ms: time(expires_at_ms)?,
            },
            &summary,
        )
        .map_err(|error| error.to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Reservation {
    NotOwed,
    Owed,
    Reserved,
}

// WHY: kept with the move, so an export after a restart leaves behind what the operator chose and
// nothing else can change it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExportChoices {
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub leave_behind: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub archive_path_chosen: bool,
}

// WHY: what the other machine last answered after the key was released. Anything but `Started` still owes
// it the same packet or a start, which finishing again settles.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OtherSide {
    #[default]
    Unknown,
    Installed,
    Started,
}

impl OtherSide {
    fn is_unknown(&self) -> bool {
        *self == Self::Unknown
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "phase",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MovePhase {
    Incoming {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        offer: Option<BoxOffer>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        restored: Option<Box<RestoredCopy>>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        clearing: bool,
    },
    Quiet {
        reservation: Reservation,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        build_id: Option<String>,
        // WHY: cleared before another export starts, so what is here is the newest finished one, and
        // an approval of an earlier one stops counting.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        export: Option<MovedSnapshot>,
        #[serde(default)]
        choices: ExportChoices,
    },
    Abandoned,
    Released {
        packet: Box<KeyPacket>,
        // WHY: the exported copy is the whole database, and nothing else would remove it, because a
        // released home never starts again. Kept here so that a stop does not lose the debt.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        export_remains: bool,
        // WHY: the challenge an answer from the other machine has to match, kept so that an answer
        // that arrives after a restart still does.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        way_back: Option<String>,
        #[serde(default, skip_serializing_if = "OtherSide::is_unknown")]
        other_side: OtherSide,
    },
    Installed {
        offer: BoxOffer,
        binding: MoveBinding,
    },
    Arrived,
    Retired {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        copy: Option<Box<RetiredCopy>>,
    },
}

impl MovePhase {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Incoming { .. } => "incoming",
            Self::Quiet { .. } => "quiet",
            Self::Abandoned => "abandoned",
            Self::Released { .. } => "released",
            Self::Installed { .. } => "installed",
            Self::Arrived => "arrived",
            Self::Retired { .. } => "retired",
        }
    }
}

// WHY: the account that runs cairn-orch on the other machine. It is only an address: every connection
// checks the host's key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SshDestination {
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

impl SshDestination {
    pub fn check(&self) -> Result<(), String> {
        let plain = |text: &str| {
            !text.is_empty()
                && !text.starts_with('-')
                && text
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ':' | '%'))
        };
        match self.target.split_once('@') {
            Some((user, host)) if plain(user) && plain(host) => Ok(()),
            _ => Err("Name the other machine as user@host".into()),
        }
    }
}

// WHY: a record without one takes part in a move away.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "role",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ReturnTrip {
    Leaving {
        to_home: String,
    },
    // WHY: `held_key` is read before anything is installed. Read later, a key that `install` placed
    // just before a stop would look like one this machine had all along.
    Arriving {
        final_home: PathBuf,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        held_key: Option<String>,
    },
    Replaced {
        by: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MoveRecord {
    pub version: u32,
    pub move_id: String,
    pub since_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination: Option<SshDestination>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub return_trip: Option<ReturnTrip>,
    pub state: MovePhase,
}

impl MoveRecord {
    pub fn direction(&self) -> MoveDirection {
        match self.return_trip {
            Some(ReturnTrip::Leaving { .. } | ReturnTrip::Arriving { .. }) => MoveDirection::Return,
            Some(ReturnTrip::Replaced { .. }) | None => MoveDirection::Outbound,
        }
    }

    pub fn final_home<'a>(&'a self, home: &'a Path) -> &'a Path {
        match &self.return_trip {
            Some(ReturnTrip::Arriving { final_home, .. }) => final_home,
            _ => home,
        }
    }

    // WHY: once it has started, the home is an ordinary one that its owner may move.
    pub fn waits_elsewhere(&self, home: &Path) -> bool {
        let final_home = self.final_home(home);
        final_home != home
            && !matches!(self.state, MovePhase::Arrived)
            && home.canonicalize().ok().as_deref() != Some(final_home)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(
    tag = "name",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MoveStep {
    Connecting,
    Pausing,
    Preparing,
    Copying,
    Sending { sent: u64, total: u64 },
    Receiving { received: u64, total: u64 },
    Restoring,
    Checking,
    Approving,
    Confirming,
    Releasing,
    Installing,
    Starting,
}

pub const STAGING_DIR: &str = "backup-staging";

// WHY: inside the staging folder, which the next ordinary start empties, so an abandoned move leaves no
// copy behind.
pub fn copy_folder(home: &Path) -> PathBuf {
    home.join(STAGING_DIR).join("installation-move")
}

fn beside(home: &Path, suffix: &str) -> Result<PathBuf, String> {
    let name = home
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| format!("{} has no usable name", home.display()))?;
    Ok(home.with_file_name(format!("{name}{suffix}")))
}

pub fn stage_home(home: &Path) -> Result<PathBuf, String> {
    beside(home, ".returning")
}

pub fn replaced_home(home: &Path, move_id: &str) -> Result<PathBuf, String> {
    beside(home, &format!(".before-return-{move_id}"))
}

pub fn checkouts_file(home: &Path) -> PathBuf {
    home.join("state/move-checkouts.json")
}

pub fn listed_checkouts(home: &Path) -> Result<serde_json::Value, String> {
    let file = checkouts_file(home);
    let failed = |error: &dyn std::fmt::Display| format!("read {}: {error}", file.display());
    crate::owner_only::read(&file)
        .map_err(|error| failed(&error))?
        .map_or(Ok(serde_json::json!([])), |bytes| {
            serde_json::from_slice(&bytes).map_err(|error| failed(&error))
        })
}

pub fn record_path(home: &Path) -> PathBuf {
    home.join("state").join(MOVE_FILE)
}

pub fn read_record(home: &Path) -> Result<Option<MoveRecord>, String> {
    let path = record_path(home);
    let unreadable = |reason: String| {
        format!(
            "The record of this installation's move, {}, cannot be read: {reason}. Cairn does not start while it is unclear whether the installation now runs on another machine.",
            path.display()
        )
    };
    let Some(bytes) = owner_only::read(&path).map_err(|error| unreadable(error.to_string()))?
    else {
        return Ok(None);
    };
    let record: MoveRecord =
        serde_json::from_slice(&bytes).map_err(|error| unreadable(error.to_string()))?;
    if record.version != RECORD_VERSION {
        return Err(unreadable(format!(
            "it is version {}, which this Cairn does not read",
            record.version
        )));
    }
    Ok(Some(record))
}

pub fn write_record(home: &Path, record: &MoveRecord) -> std::io::Result<()> {
    let bytes = serde_json::to_vec_pretty(record).map_err(std::io::Error::other)?;
    owner_only::replace(&record_path(home), &bytes)
}

// WHY: while it exists this record is what stops a waiting home from starting, so clearing the home
// removes it last.
pub fn remove_record(home: &Path) -> std::io::Result<()> {
    let path = record_path(home);
    match std::fs::remove_file(&path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

pub fn released_refusal(move_id: &str) -> String {
    format!(
        "This installation was moved to another machine (move {move_id}), so it does not start here. Two running copies would act as one installation. To come back, use the move's rollback."
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartMode {
    Ordinary,
    Quiet(MoveRecord),
    Incoming(MoveRecord),
    First(MoveRecord),
}

// WHY: only cairn-orch asks this. cairn-server and the app ask ordinary_start_refusal, so a home
// in any other mode stays closed to them.
pub fn start_mode(home: &Path) -> Result<StartMode, String> {
    let Some(refusal) = ordinary_start_refusal(home) else {
        return Ok(StartMode::Ordinary);
    };
    match read_record(home)? {
        Some(record) if record.waits_elsewhere(home) => Err(refusal),
        Some(record) => match record.state {
            MovePhase::Quiet { .. } => Ok(StartMode::Quiet(record)),
            MovePhase::Incoming { .. } => Ok(StartMode::Incoming(record)),
            MovePhase::Installed { .. } => Ok(StartMode::First(record)),
            _ => Err(refusal),
        },
        None => Err(refusal),
    }
}

pub fn ordinary_start_refusal(home: &Path) -> Option<String> {
    let record = match read_record(home) {
        Ok(None) => return None,
        Ok(Some(record)) => record,
        Err(refusal) => return Some(refusal),
    };
    if record.waits_elsewhere(home) {
        return Some(format!(
            "This home is being prepared to take the place of {}, so it does not start here (move {}).",
            record.final_home(home).display(),
            record.move_id
        ));
    }
    match record.state {
        MovePhase::Abandoned | MovePhase::Arrived => None,
        MovePhase::Released { .. } | MovePhase::Retired { .. } => {
            Some(released_refusal(&record.move_id))
        }
        MovePhase::Installed { .. } => Some(format!(
            "This installation has arrived but not started here yet (move {}). Start it with `cairn-orch start`.",
            record.move_id
        )),
        MovePhase::Incoming { .. } => Some(format!(
            "This home is waiting for an installation to arrive (move {}), so it does not start yet.",
            record.move_id
        )),
        MovePhase::Quiet { .. } => Some(format!(
            "This installation is quiet while it moves to another machine (move {}). Finish the move or abandon it to use Cairn here again.",
            record.move_id
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_quiet_incoming_and_installed_homes_have_a_mode_of_their_own() {
        let home = tempfile::tempdir().unwrap();
        assert_eq!(start_mode(home.path()), Ok(StartMode::Ordinary));
        for (state, expected) in [
            (
                MovePhase::Quiet {
                    reservation: Reservation::Owed,
                    build_id: None,
                    export: None,
                    choices: Default::default(),
                },
                Some(StartMode::Quiet as fn(MoveRecord) -> StartMode),
            ),
            (
                MovePhase::Incoming {
                    offer: None,
                    restored: None,
                    clearing: false,
                },
                Some(StartMode::Incoming),
            ),
            (installed(), Some(StartMode::First)),
            (released(), None),
            (retired(), None),
        ] {
            let record = record(state);
            write_record(home.path(), &record).unwrap();
            match expected {
                Some(mode) => assert_eq!(start_mode(home.path()), Ok(mode(record))),
                None => assert!(start_mode(home.path()).is_err(), "{record:?}"),
            }
        }
        for state in [MovePhase::Abandoned, MovePhase::Arrived] {
            write_record(home.path(), &record(state)).unwrap();
            assert_eq!(start_mode(home.path()), Ok(StartMode::Ordinary));
        }
        std::fs::write(record_path(home.path()), "{").unwrap();
        assert!(start_mode(home.path()).is_err());
    }

    #[test]
    fn a_returning_home_starts_only_from_its_final_path() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let (home, stage) = (root.join("home"), root.join("home.returning"));
        let arriving = |state| MoveRecord {
            return_trip: Some(ReturnTrip::Arriving {
                final_home: home.clone(),
                held_key: None,
            }),
            ..record(state)
        };
        let waiting = MovePhase::Incoming {
            offer: None,
            restored: None,
            clearing: false,
        };
        for state in [waiting, installed()] {
            write_record(&stage, &arriving(state.clone())).unwrap();
            let refusal = start_mode(&stage).unwrap_err();
            assert!(refusal.contains("take the place of"), "{refusal}");
            assert_eq!(ordinary_start_refusal(&stage), Some(refusal), "{state:?}");
        }
        write_record(&home, &arriving(installed())).unwrap();
        assert!(matches!(start_mode(&home), Ok(StartMode::First(_))));
        write_record(&stage, &arriving(MovePhase::Arrived)).unwrap();
        assert_eq!(start_mode(&stage), Ok(StartMode::Ordinary));
        assert_eq!(
            arriving(MovePhase::Arrived).direction(),
            MoveDirection::Return
        );
        assert_eq!(record(released()).direction(), MoveDirection::Outbound);
    }

    #[test]
    fn a_retired_copy_written_under_the_old_name_still_reads() {
        let old = serde_json::json!({
            "answer": "a", "binding": packet().binding, "keyId": "k_1", "challenge": "c",
            "recipientFingerprint": "f", "keysDestroyed": true,
        });
        let copy: RetiredCopy = serde_json::from_value(old).unwrap();
        assert!(copy.settled && !copy.data_key_kept);
    }

    #[test]
    fn a_destination_is_one_account_on_one_host() {
        let check = |target: &str| {
            SshDestination {
                target: target.into(),
                port: None,
            }
            .check()
        };
        for good in ["cairn@halo", "cairn-orch@10.0.0.4", "cairn@fe80::1%en0"] {
            assert_eq!(check(good), Ok(()), "{good}");
        }
        for bad in [
            "",
            "halo",
            "@halo",
            "cairn@",
            "-oProxyCommand=x@halo",
            "cairn@-halo",
            "cairn@halo ls",
            "cairn@a@b",
            "cairn@$(id)",
        ] {
            assert!(check(bad).is_err(), "{bad}");
        }
    }

    // WHY: these words are inside the signed bytes, so two builds that word them differently refuse
    // each other's approvals. Change this text only on purpose.
    #[test]
    fn the_prompt_words_are_fixed() {
        let mut terms = MoveTerms {
            move_id: "move-1".into(),
            direction: MoveDirection::Outbound,
            target_name: "halo".into(),
            target_home: "/home/cairn-orch/.cairn".into(),
            source_machine: "mac-1".into(),
            source_home: "/Users/op/.cairn".into(),
            offer: BoxOffer {
                recipient_key: STANDARD.encode([7u8; PUBLIC_KEY_BYTES]),
                gui_certificate_pin: "c".repeat(64),
            },
            ssh_host_key_fingerprints: vec!["SHA256:host".into()],
            release_by_ms: 1_000 + RELEASE_WINDOW_MS,
            snapshot: MovedSnapshot {
                snapshot_id: "20261229T120000Z-0a1b2c".into(),
                manifest_sha256: "d".repeat(64),
            },
        };
        let ceremony = format!("skc_{}", "0".repeat(32));
        let words = |terms: &MoveTerms| {
            terms
                .encode("install-1", &ceremony, 1_000, 121_000)
                .unwrap()
                .summary
        };
        let offer = terms.offer.fingerprint();
        assert_eq!(
            words(&terms),
            format!("Move this Cairn installation to halo, from the copy made 2026-12-29 12:00 UTC. After the release Cairn runs there and no longer here. Approve only if your own SSH or console session on halo shows this fingerprint: {offer}. Do not compare it with a value Cairn shows you. Secrets go to /home/cairn-orch/.cairn and must be released within 12 h. From: /Users/op/.cairn on mac-1. No other prompt follows.")
        );
        terms.direction = MoveDirection::Return;
        assert_eq!(
            words(&terms),
            format!("Move this Cairn installation back to halo, from the copy made 2026-12-29 12:00 UTC. After the release Cairn runs on halo and no longer on mac-1. Secrets go to /home/cairn-orch/.cairn and must be released within 12 h. Only the key that the Cairn app made on halo for this can open them, and the app has checked that this is the one named here: {offer}. From: /Users/op/.cairn on mac-1. No other prompt follows.")
        );
    }

    #[test]
    fn a_retired_record_without_an_answer_still_reads() {
        let home = tempfile::tempdir().unwrap();
        write_record(home.path(), &record(retired())).unwrap();
        let text = std::fs::read_to_string(record_path(home.path())).unwrap();
        assert!(!text.contains("answer"));
        assert_eq!(read_record(home.path()).unwrap().unwrap().state, retired());
    }

    fn record(state: MovePhase) -> MoveRecord {
        MoveRecord {
            return_trip: None,
            version: RECORD_VERSION,
            destination: None,
            move_id: "move-1".into(),
            since_ms: 1,
            state,
        }
    }

    fn released() -> MovePhase {
        MovePhase::Released {
            packet: packet(),
            export_remains: true,
            way_back: Some("challenge".into()),
            other_side: OtherSide::Unknown,
        }
    }

    fn retired() -> MovePhase {
        MovePhase::Retired { copy: None }
    }

    fn installed() -> MovePhase {
        MovePhase::Installed {
            offer: BoxOffer {
                recipient_key: "key".into(),
                gui_certificate_pin: "pin".into(),
            },
            binding: packet().binding,
        }
    }

    fn packet() -> Box<KeyPacket> {
        Box::new(KeyPacket {
            format: PACKET_FORMAT.into(),
            version: PACKET_VERSION,
            binding: MoveBinding {
                move_id: "move-1".into(),
                installation_id: "installation".into(),
                instance_id: "instance".into(),
            },
            recipient_fingerprint: "f".into(),
            key_id: "k_1".into(),
            epoch: 1,
            store_sha256: "s".into(),
            enc: "e".into(),
            ciphertext: "c".into(),
        })
    }

    #[test]
    fn a_box_fingerprint_changes_with_either_key() {
        let offer = BoxOffer {
            recipient_key: "key".into(),
            gui_certificate_pin: "pin".into(),
        };
        let other_key = BoxOffer {
            recipient_key: "other".into(),
            ..offer.clone()
        };
        let other_pin = BoxOffer {
            gui_certificate_pin: "other".into(),
            ..offer.clone()
        };
        let shifted = BoxOffer {
            recipient_key: "keyp".into(),
            gui_certificate_pin: "in".into(),
        };
        for changed in [other_key, other_pin, shifted] {
            assert_ne!(changed.fingerprint(), offer.fingerprint(), "{changed:?}");
        }
    }

    #[test]
    fn only_an_absent_settled_or_arrived_record_starts_ordinarily() {
        let home = tempfile::tempdir().unwrap();
        assert_eq!(ordinary_start_refusal(home.path()), None);
        for (state, starts) in [
            (
                MovePhase::Incoming {
                    offer: None,
                    restored: None,
                    clearing: false,
                },
                false,
            ),
            (
                MovePhase::Quiet {
                    reservation: Reservation::Owed,
                    build_id: None,
                    export: None,
                    choices: Default::default(),
                },
                false,
            ),
            (MovePhase::Abandoned, true),
            (released(), false),
            (retired(), false),
            (installed(), false),
            (MovePhase::Arrived, true),
        ] {
            let written = record(state);
            write_record(home.path(), &written).unwrap();
            assert_eq!(read_record(home.path()).unwrap(), Some(written.clone()));
            assert_eq!(
                ordinary_start_refusal(home.path()).is_none(),
                starts,
                "{written:?}"
            );
        }
    }

    #[test]
    fn an_unreadable_record_refuses() {
        let home = tempfile::tempdir().unwrap();
        write_record(home.path(), &record(MovePhase::Arrived)).unwrap();
        let path = record_path(home.path());
        let mut newer = record(MovePhase::Arrived);
        newer.version += 1;
        for bytes in [
            Vec::new(),
            b"{ not json".to_vec(),
            serde_json::to_vec(&newer).unwrap(),
        ] {
            std::fs::write(&path, bytes).unwrap();
            assert!(ordinary_start_refusal(home.path())
                .unwrap()
                .contains("cannot be read"));
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_record_that_is_linked_or_open_to_others_refuses() {
        use std::os::unix::fs::PermissionsExt;
        let home = tempfile::tempdir().unwrap();
        write_record(home.path(), &record(MovePhase::Arrived)).unwrap();
        let path = record_path(home.path());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(ordinary_start_refusal(home.path()).is_some());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(ordinary_start_refusal(home.path()).is_none());
        let elsewhere = home.path().join("elsewhere.json");
        std::fs::rename(&path, &elsewhere).unwrap();
        std::os::unix::fs::symlink(&elsewhere, &path).unwrap();
        assert!(ordinary_start_refusal(home.path()).is_some());
        std::fs::remove_file(&elsewhere).unwrap();
        assert!(
            ordinary_start_refusal(home.path()).is_some(),
            "a dangling link is not an absent record"
        );
    }
}
