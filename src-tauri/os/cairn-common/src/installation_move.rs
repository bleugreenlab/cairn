use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::owner_only;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Reservation {
    NotOwed,
    Owed,
    Reserved,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "phase",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MovePhase {
    Incoming,
    Quiet { reservation: Reservation },
    Abandoned,
    Released { packet: Box<KeyPacket> },
    Arrived,
    Retired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MoveRecord {
    pub version: u32,
    pub move_id: String,
    pub since_ms: i64,
    pub state: MovePhase,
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

pub fn released_refusal(move_id: &str) -> String {
    format!(
        "This installation was moved to another machine (move {move_id}), so it does not start here. Two running copies would act as one installation. To come back, use the move's rollback."
    )
}

pub fn ordinary_start_refusal(home: &Path) -> Option<String> {
    let record = match read_record(home) {
        Ok(None) => return None,
        Ok(Some(record)) => record,
        Err(refusal) => return Some(refusal),
    };
    match record.state {
        MovePhase::Abandoned | MovePhase::Arrived => None,
        MovePhase::Released { .. } | MovePhase::Retired => Some(released_refusal(&record.move_id)),
        MovePhase::Incoming => Some(format!(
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

    fn record(state: MovePhase) -> MoveRecord {
        MoveRecord {
            version: RECORD_VERSION,
            move_id: "move-1".into(),
            since_ms: 1,
            state,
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
            (MovePhase::Incoming, false),
            (
                MovePhase::Quiet {
                    reservation: Reservation::Owed,
                },
                false,
            ),
            (MovePhase::Abandoned, true),
            (MovePhase::Released { packet: packet() }, false),
            (MovePhase::Retired, false),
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
