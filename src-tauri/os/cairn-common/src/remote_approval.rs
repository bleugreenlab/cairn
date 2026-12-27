use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::operator_act::ascii;

pub const DOMAIN: &[u8] = b"cairn.remote_approval.v1\0";
pub const MAX_TEXT_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidText {
    #[error("The approval has no text to show; nothing was approved")]
    Empty,
    #[error("The approval's text is too long to show in full; nothing was approved")]
    TooLong,
    #[error(
        "The approval's text holds characters that cannot be shown safely; nothing was approved"
    )]
    Unprintable,
}

pub fn escape(text: &str) -> String {
    text.split('\n').map(ascii).collect::<Vec<_>>().join("\n")
}

pub fn check_text(text: &str) -> Result<(), InvalidText> {
    if text.trim().is_empty() {
        return Err(InvalidText::Empty);
    }
    if text.len() > MAX_TEXT_BYTES {
        return Err(InvalidText::TooLong);
    }
    if !text
        .bytes()
        .all(|b| b == b'\n' || (b' '..=b'~').contains(&b))
    {
        return Err(InvalidText::Unprintable);
    }
    Ok(())
}

pub fn signed_hash(
    installation_id: &str,
    enrollment_id: &str,
    ceremony_id: &str,
    act_hash: &[u8; 32],
    text: &str,
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(DOMAIN);
    for field in [installation_id, enrollment_id, ceremony_id] {
        put(&mut hash, field);
    }
    hash.update(act_hash);
    put(&mut hash, text);
    hash.finalize().into()
}

fn put(hash: &mut Sha256, field: &str) {
    let len = u32::try_from(field.len()).expect("approval fields are far below 4 GiB");
    hash.update(len.to_be_bytes());
    hash.update(field.as_bytes());
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Shown {
    pub installation_id: String,
    pub enrollment_id: String,
    pub act_hash: [u8; 32],
    pub text: String,
}

impl Shown {
    pub fn signed_hash(&self, ceremony_id: &str) -> [u8; 32] {
        signed_hash(
            &self.installation_id,
            &self.enrollment_id,
            ceremony_id,
            &self.act_hash,
            &self.text,
        )
    }

    pub fn covers(
        &self,
        enrollment_id: &str,
        ceremony_id: &str,
        client_data_hash: &[u8; 32],
    ) -> bool {
        self.enrollment_id == enrollment_id
            && check_text(&self.text).is_ok()
            && self.signed_hash(ceremony_id) == *client_data_hash
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shown() -> Shown {
        Shown {
            installation_id: "install".into(),
            enrollment_id: "enrollment".into(),
            act_hash: [7; 32],
            text: "Widen a fence".into(),
        }
    }

    #[test]
    fn the_hash_is_the_documented_layout() {
        let mut bytes = DOMAIN.to_vec();
        for field in ["install", "enrollment", "skc_1"] {
            bytes.extend((field.len() as u32).to_be_bytes());
            bytes.extend(field.as_bytes());
        }
        bytes.extend([7; 32]);
        bytes.extend(13u32.to_be_bytes());
        bytes.extend(b"Widen a fence");
        let expected: [u8; 32] = Sha256::digest(&bytes).into();
        assert_eq!(shown().signed_hash("skc_1"), expected);
    }

    #[test]
    fn every_bound_field_changes_the_hash_and_a_mismatch_is_not_covered() {
        let base = shown();
        let hash = base.signed_hash("skc_1");
        assert!(base.covers("enrollment", "skc_1", &hash));
        assert!(!base.covers("another", "skc_1", &hash));
        assert!(!base.covers("enrollment", "skc_2", &hash));
        for altered in [
            Shown {
                installation_id: "other".into(),
                ..base.clone()
            },
            Shown {
                enrollment_id: "other".into(),
                ..base.clone()
            },
            Shown {
                act_hash: [8; 32],
                ..base.clone()
            },
            Shown {
                text: "Widen another fence".into(),
                ..base.clone()
            },
        ] {
            assert_ne!(altered.signed_hash("skc_1"), hash);
            assert!(!altered.covers("enrollment", "skc_1", &hash));
        }
    }

    #[test]
    fn text_that_could_mislead_is_escaped_or_refused() {
        assert_eq!(escape("a\nb\u{202e}c"), "a\nb\\u{202e}c");
        assert_eq!(check_text(&escape("a\r\u{1b}[2J")), Ok(()));
        assert_eq!(check_text("a\u{202e}b"), Err(InvalidText::Unprintable));
        assert_eq!(check_text(" \n"), Err(InvalidText::Empty));
        assert_eq!(
            check_text(&"a".repeat(MAX_TEXT_BYTES + 1)),
            Err(InvalidText::TooLong)
        );
    }
}
