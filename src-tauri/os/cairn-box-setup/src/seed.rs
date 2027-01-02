use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::pairing::is_setup_id;
use crate::{Fingerprint, StickToken};

pub const VOLUME_LABEL: &str = "CAIRN-SEED";
pub const FILE_NAME: &str = "SEED.JSN";
pub const MAX_SEED_BYTES: usize = 4096;
const FORMAT: &str = "cairn-box-seed-v1";
const MAX_ID_BYTES: usize = 128;

// WHY: no variant carries a value from the file, so a refusal can be shown or logged without showing the token.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SeedError {
    #[error("The setup file is too large")]
    TooLarge,
    #[error("The setup file is not in a form this version of Cairn reads")]
    Malformed,
    #[error("The setup file's {0} is not valid")]
    Invalid(&'static str),
}

// WHY: no Debug or Display, because it holds the token.
pub struct Seed {
    pub setup_id: String,
    pub stick_id: String,
    pub token: StickToken,
    pub installation_id: String,
    pub orchestrator_pins: Vec<Fingerprint>,
    pub approval_keys_digest: [u8; 32],
    pub expires_at_ms: i64,
}

// WHY: every string is borrowed, so reading leaves no second copy of the token in memory, and text with JSON escapes is refused.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SeedFile<'a> {
    format: &'a str,
    setup_id: &'a str,
    stick_id: &'a str,
    token: &'a str,
    installation_id: &'a str,
    #[serde(borrow)]
    orchestrator_pins: Vec<&'a str>,
    approval_keys_digest: &'a str,
    expires_at_ms: i64,
}

fn check_id(text: &str, field: &'static str) -> Result<(), SeedError> {
    let allowed = |byte: u8| byte.is_ascii_alphanumeric() || b"_-.:".contains(&byte);
    if text.is_empty() || text.len() > MAX_ID_BYTES || !text.bytes().all(allowed) {
        return Err(SeedError::Invalid(field));
    }
    Ok(())
}

fn bytes(text: &str, field: &'static str) -> Result<Zeroizing<[u8; 32]>, SeedError> {
    let mut bytes = Zeroizing::new([0; 32]);
    if text.bytes().any(|byte| byte.is_ascii_uppercase())
        || hex::decode_to_slice(text, bytes.as_mut()).is_err()
    {
        return Err(SeedError::Invalid(field));
    }
    Ok(bytes)
}

impl Seed {
    fn check(&self) -> Result<(), SeedError> {
        if !is_setup_id(self.setup_id.as_bytes()) {
            return Err(SeedError::Invalid("setup id"));
        }
        check_id(&self.stick_id, "stick id")?;
        check_id(&self.installation_id, "installation id")?;
        match self.orchestrator_pins.as_slice() {
            [_] => {}
            [first, second] if first != second => {}
            _ => return Err(SeedError::Invalid("orchestrator pins")),
        }
        if self.expires_at_ms <= 0 {
            return Err(SeedError::Invalid("expiry"));
        }
        Ok(())
    }

    pub fn to_file(&self) -> Result<Zeroizing<Vec<u8>>, SeedError> {
        self.check()?;
        let token = Zeroizing::new(hex::encode(self.token.as_bytes()));
        let pins: Vec<_> = self.orchestrator_pins.iter().map(hex::encode).collect();
        // WHY: the checked fields always fit this capacity, so the buffer never moves and leaves an unwiped copy behind.
        let mut file = Zeroizing::new(Vec::with_capacity(MAX_SEED_BYTES));
        serde_json::to_writer(
            &mut *file,
            &SeedFile {
                format: FORMAT,
                setup_id: &self.setup_id,
                stick_id: &self.stick_id,
                token: &token,
                installation_id: &self.installation_id,
                orchestrator_pins: pins.iter().map(String::as_str).collect(),
                approval_keys_digest: &hex::encode(self.approval_keys_digest),
                expires_at_ms: self.expires_at_ms,
            },
        )
        .map_err(|_| SeedError::Malformed)?;
        Ok(file)
    }

    pub fn from_file(file: &[u8]) -> Result<Self, SeedError> {
        if file.len() > MAX_SEED_BYTES {
            return Err(SeedError::TooLarge);
        }
        let read: SeedFile<'_> = serde_json::from_slice(file).map_err(|_| SeedError::Malformed)?;
        if read.format != FORMAT {
            return Err(SeedError::Malformed);
        }
        let seed = Self {
            setup_id: read.setup_id.to_owned(),
            stick_id: read.stick_id.to_owned(),
            token: StickToken::new(*bytes(read.token, "token")?),
            installation_id: read.installation_id.to_owned(),
            orchestrator_pins: read
                .orchestrator_pins
                .iter()
                .map(|pin| bytes(pin, "orchestrator pins").map(|pin| *pin))
                .collect::<Result<_, _>>()?,
            approval_keys_digest: *bytes(read.approval_keys_digest, "approval keys digest")?,
            expires_at_ms: read.expires_at_ms,
        };
        seed.check()?;
        Ok(seed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seed() -> Seed {
        Seed {
            setup_id: "bxs_0123456789abcdef0123456789abcdef".into(),
            stick_id: "stk_0123456789abcdef".into(),
            token: StickToken::new([7; 32]),
            installation_id: "11111111-2222-3333-4444-555555555555".into(),
            orchestrator_pins: vec![[1; 32], [2; 32]],
            approval_keys_digest: [3; 32],
            expires_at_ms: 1_800_000_000_000,
        }
    }

    fn text() -> String {
        String::from_utf8(seed().to_file().unwrap().to_vec()).unwrap()
    }

    fn refusal(file: &str) -> SeedError {
        Seed::from_file(file.as_bytes())
            .err()
            .unwrap_or_else(|| panic!("accepted {file}"))
    }

    #[test]
    fn what_the_app_writes_is_what_the_box_reads() {
        let wrote = seed();
        let read = Seed::from_file(&wrote.to_file().unwrap()).unwrap();
        assert_eq!(read.setup_id, wrote.setup_id);
        assert_eq!(read.stick_id, wrote.stick_id);
        assert!(read.token.as_bytes() == wrote.token.as_bytes());
        assert_eq!(read.installation_id, wrote.installation_id);
        assert_eq!(read.orchestrator_pins, wrote.orchestrator_pins);
        assert_eq!(read.approval_keys_digest, wrote.approval_keys_digest);
        assert_eq!(read.expires_at_ms, wrote.expires_at_ms);
    }

    #[test]
    fn the_largest_valid_seed_fits_without_moving_its_buffer() {
        let longest = Seed {
            stick_id: "s".repeat(MAX_ID_BYTES),
            installation_id: "i".repeat(MAX_ID_BYTES),
            expires_at_ms: i64::MAX,
            ..seed()
        };
        let file = longest.to_file().unwrap();
        assert!(file.len() <= MAX_SEED_BYTES);
        assert_eq!(file.capacity(), MAX_SEED_BYTES);
        assert!(Seed::from_file(&file).is_ok());
    }

    #[test]
    fn a_repeated_unknown_or_missing_field_is_refused() {
        let good = text();
        for field in [
            r#""token":"00""#,
            r#""setup_id":"other""#,
            r#""expires_at_ms":1"#,
            r#""run":"/bin/sh""#,
        ] {
            assert_eq!(
                refusal(&good.replacen('{', &format!("{{{field},"), 1)),
                SeedError::Malformed
            );
        }
        let fields: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&good).unwrap();
        for name in fields.keys() {
            let mut fields = fields.clone();
            fields.remove(name);
            let file = serde_json::to_string(&fields).unwrap();
            assert_eq!(refusal(&file), SeedError::Malformed, "{name}");
        }
        assert_eq!(refusal(&format!("{good}{good}")), SeedError::Malformed);
        assert_eq!(
            refusal(&good.replace(FORMAT, "cairn-box-seed-v2")),
            SeedError::Malformed
        );
    }

    #[test]
    fn pins_are_one_or_two_different_certificates() {
        for pins in [
            vec![],
            vec![[1; 32], [1; 32]],
            vec![[1; 32], [2; 32], [3; 32]],
        ] {
            let seed = Seed {
                orchestrator_pins: pins,
                ..seed()
            };
            assert_eq!(
                seed.to_file().err(),
                Some(SeedError::Invalid("orchestrator pins"))
            );
        }
        let (one, two) = (hex::encode([1; 32]), hex::encode([2; 32]));
        assert_eq!(
            refusal(&text().replace(&two, &one)),
            SeedError::Invalid("orchestrator pins")
        );
    }

    #[test]
    fn malformed_values_are_refused_without_being_repeated() {
        let token = hex::encode([7; 32]);
        for (from, to) in [
            (token.as_str(), "07"),
            (token.as_str(), &"zz".repeat(32)),
            (&hex::encode([3; 32]), &"AB".repeat(32)),
            ("bxs_0123", "../_0123"),
            ("stk_", "stk/"),
            ("11111111-", "1111111 -"),
            ("1800000000000", "-1"),
        ] {
            let refused = refusal(&text().replace(from, to));
            assert!(matches!(refused, SeedError::Invalid(_)), "{to}");
            assert!(!format!("{refused:?} {refused}").contains(to));
        }
        assert_eq!(
            refusal(&text().replace("stk_", "stk\\u005f")),
            SeedError::Malformed
        );
        assert_eq!(
            refusal(&format!("{}{}", text(), " ".repeat(MAX_SEED_BYTES))),
            SeedError::TooLarge
        );
    }
}
