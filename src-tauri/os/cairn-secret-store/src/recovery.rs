//! The recovery code: a random key that wraps the data key, shown to the
//! operator once and never stored anywhere.
//!
//! The recovery key is 32 bytes from the OS random source. HKDF-SHA256 derives
//! from it the key that wraps the data key into the store file's
//! `recoveryCode` record, and a 20-bit code id that tells a wrong code from a
//! corrupt record. Issuing a new code replaces the record; showing a code
//! again means issuing a new one.
//!
//! # Encoding
//!
//! `CAIRN1-` (a version tag), then the key in Crockford base32 (52 data
//! characters), split into 13 groups of 4 data characters, each followed by a
//! Luhn mod 32 check character:
//!
//! ```text
//! CAIRN1-7KQ2MX-...  (13 groups of 5)
//! ```
//!
//! Parsing ignores case, spaces and hyphens, reads `I` and `L` as `1` and `O`
//! as `0`, and names the group a typo landed in. Luhn mod N catches every
//! single substitution and every adjacent transposition but `0`/`Z`; the AEAD
//! unwrap is the final authority either way.

use hkdf::Hkdf;
use rand::RngCore;
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::escrow::{wrap_aad, EscrowKind};
use crate::seal::{self, Dek, DEK_LEN};

/// The version tag every code starts with.
pub const PREFIX: &str = "CAIRN1";
const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const KEY_LEN: usize = 32;
const DATA_CHARS: usize = 52;
const GROUP_DATA: usize = 4;
const GROUP_LEN: usize = GROUP_DATA + 1;
/// How many groups a code has.
pub const GROUPS: usize = DATA_CHARS / GROUP_DATA;

/// The recovery key. Zeroized on drop; never written anywhere.
pub struct RecoveryKey(Zeroizing<[u8; KEY_LEN]>);

impl RecoveryKey {
    pub(crate) fn generate() -> Self {
        let mut bytes = Zeroizing::new([0u8; KEY_LEN]);
        rand::rngs::OsRng.fill_bytes(bytes.as_mut());
        Self(bytes)
    }

    fn expand(&self, info: &[u8], out: &mut [u8]) {
        Hkdf::<Sha256>::new(None, self.0.as_ref())
            .expand(info, out)
            .expect("a short HKDF output is valid");
    }

    fn wrap_key(&self) -> Zeroizing<[u8; 32]> {
        let mut key = Zeroizing::new([0u8; 32]);
        self.expand(b"cairn-secret-store/v2/recovery-wrap", key.as_mut());
        key
    }

    /// `R-` and four Crockford characters: 20 bits of the key's HKDF id.
    /// Non-secret; it names the code without revealing it.
    pub fn code_id(&self) -> String {
        let mut id = [0u8; 3];
        self.expand(b"cairn-secret-store/v2/recovery-id", &mut id);
        let bits = (u32::from(id[0]) << 12) | (u32::from(id[1]) << 4) | (u32::from(id[2]) >> 4);
        let chars: String = (0..4)
            .rev()
            .map(|index| ALPHABET[((bits >> (index * 5)) & 31) as usize] as char)
            .collect();
        format!("R-{chars}")
    }

    /// The data key, wrapped under this code for a store whose key id is
    /// `key_id`.
    pub(crate) fn wrap(&self, dek: &Dek, key_id: &str) -> String {
        seal::seal(
            &self.wrap_key(),
            &wrap_aad(EscrowKind::RecoveryCode, key_id),
            dek.bytes(),
        )
    }

    /// The data key a record wrapped, or `None` if this code does not open it
    /// (or the record or its key id was altered).
    pub(crate) fn unwrap(&self, wrapped: &str, key_id: &str) -> Option<Dek> {
        let bytes = seal::open(
            &self.wrap_key(),
            &wrap_aad(EscrowKind::RecoveryCode, key_id),
            wrapped,
        )?;
        (bytes.len() == DEK_LEN).then(|| Dek::from_bytes(&bytes))?
    }
}

/// A code as it is shown once. Opaque and zeroizing; [`Self::display`] is the
/// only way to read it.
pub struct RecoveryCode {
    text: Zeroizing<String>,
    code_id: String,
}

impl RecoveryCode {
    pub(crate) fn of(key: &RecoveryKey) -> Self {
        Self {
            text: encode(key),
            code_id: key.code_id(),
        }
    }

    /// The code, grouped for writing down. The deliberate exposure.
    pub fn display(&self) -> &str {
        &self.text
    }

    pub fn code_id(&self) -> &str {
        &self.code_id
    }
}

/// Why text is not a recovery code. Never quotes the text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeError {
    /// It does not start with a known version tag.
    NotACode,
    /// It starts with a newer version tag this build does not know.
    UnknownVersion,
    /// It has the wrong number of characters after the tag.
    Length { characters: usize },
    /// A group fails its check, or holds a character no code uses. 1-based.
    Mistyped { group: usize },
}

impl std::fmt::Display for CodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotACode => write!(f, "That is not a Cairn recovery code; one starts with {PREFIX}-."),
            Self::UnknownVersion => write!(f, "That recovery code is from a newer Cairn than this one; update Cairn to use it."),
            Self::Length { characters } => write!(
                f,
                "A recovery code has {GROUPS} groups of {GROUP_LEN} characters after {PREFIX}-; this one has {characters} characters. Check for a missing or repeated group."
            ),
            Self::Mistyped { group } => write!(
                f,
                "Group {group} of the recovery code is mistyped; check it against what you wrote down."
            ),
        }
    }
}

fn encode(key: &RecoveryKey) -> Zeroizing<String> {
    let mut values = Zeroizing::new(Vec::with_capacity(DATA_CHARS));
    let mut buffer = 0u32;
    let mut bits = 0u32;
    for byte in key.0.iter() {
        buffer = (buffer << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            values.push(((buffer >> bits) & 31) as u8);
        }
    }
    if bits > 0 {
        values.push(((buffer << (5 - bits)) & 31) as u8);
    }
    let mut text = Zeroizing::new(String::with_capacity(
        PREFIX.len() + GROUPS * (GROUP_LEN + 1),
    ));
    text.push_str(PREFIX);
    for group in values.chunks(GROUP_DATA) {
        text.push('-');
        for value in group {
            text.push(ALPHABET[*value as usize] as char);
        }
        text.push(ALPHABET[luhn_check(group) as usize] as char);
    }
    text
}

/// Parse a code as the operator typed it.
pub fn parse(text: &str) -> Result<RecoveryKey, CodeError> {
    let compact: Zeroizing<String> = Zeroizing::new(
        text.chars()
            .filter(|c| !c.is_whitespace() && *c != '-')
            .map(|c| c.to_ascii_uppercase())
            .collect(),
    );
    let Some(rest) = compact.strip_prefix(PREFIX) else {
        let newer = compact
            .strip_prefix("CAIRN")
            .and_then(|rest| rest.chars().next())
            .is_some_and(|c| c.is_ascii_digit());
        return Err(if newer {
            CodeError::UnknownVersion
        } else {
            CodeError::NotACode
        });
    };
    let characters = rest.chars().count();
    if characters != GROUPS * GROUP_LEN {
        return Err(CodeError::Length { characters });
    }
    let mut values = Zeroizing::new(Vec::with_capacity(characters));
    for (index, c) in rest.chars().enumerate() {
        let c = match c {
            'I' | 'L' => '1',
            'O' => '0',
            c => c,
        };
        let value = ALPHABET
            .iter()
            .position(|known| *known as char == c)
            .ok_or(CodeError::Mistyped {
                group: index / GROUP_LEN + 1,
            })?;
        values.push(value as u8);
    }
    let mut data = Zeroizing::new(Vec::with_capacity(DATA_CHARS));
    for (index, group) in values.chunks(GROUP_LEN).enumerate() {
        if !luhn_valid(group) {
            return Err(CodeError::Mistyped { group: index + 1 });
        }
        data.extend_from_slice(&group[..GROUP_DATA]);
    }
    let mut key = Zeroizing::new([0u8; KEY_LEN]);
    let mut buffer = 0u32;
    let mut bits = 0u32;
    let mut at = 0;
    for value in data.iter() {
        buffer = (buffer << 5) | u32::from(*value);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            key[at] = ((buffer >> bits) & 0xff) as u8;
            at += 1;
        }
    }
    // 52 characters carry 260 bits; the last 4 are padding and must be zero.
    if buffer & ((1 << bits) - 1) != 0 {
        return Err(CodeError::Mistyped { group: GROUPS });
    }
    Ok(RecoveryKey(key))
}

const N: u32 = 32;

fn fold(addend: u32) -> u32 {
    addend / N + addend % N
}

/// The Luhn mod 32 check character over a group's data characters.
fn luhn_check(data: &[u8]) -> u8 {
    let mut factor = 2;
    let mut sum = 0;
    for value in data.iter().rev() {
        sum += fold(factor * u32::from(*value));
        factor = if factor == 2 { 1 } else { 2 };
    }
    ((N - sum % N) % N) as u8
}

/// Whether a group (data characters then its check character) checks.
fn luhn_valid(group: &[u8]) -> bool {
    let mut factor = 1;
    let mut sum = 0;
    for value in group.iter().rev() {
        sum += fold(factor * u32::from(*value));
        factor = if factor == 2 { 1 } else { 2 };
    }
    sum % N == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key_of(byte: u8) -> RecoveryKey {
        RecoveryKey(Zeroizing::new([byte; KEY_LEN]))
    }

    fn same(a: &RecoveryKey, b: &RecoveryKey) -> bool {
        a.0.as_ref() == b.0.as_ref()
    }

    #[test]
    fn a_code_round_trips_and_has_its_documented_shape() {
        for _ in 0..64 {
            let key = RecoveryKey::generate();
            let code = RecoveryCode::of(&key);
            let text = code.display();
            assert!(text.starts_with("CAIRN1-"), "{}", text.len());
            let groups: Vec<&str> = text.split('-').skip(1).collect();
            assert_eq!(groups.len(), GROUPS);
            assert!(groups.iter().all(|group| group.len() == GROUP_LEN));
            assert!(same(&parse(text).unwrap(), &key));
            assert_eq!(code.code_id(), key.code_id());
        }
    }

    /// Pinned vectors: the encoding and the code id are a format, read by
    /// every later build from what an operator wrote down years before.
    #[test]
    fn test_vectors() {
        let zero = RecoveryCode::of(&key_of(0));
        assert_eq!(
            zero.display(),
            "CAIRN1-00000-00000-00000-00000-00000-00000-00000-00000-00000-00000-00000-00000-00000"
        );
        let ones = encode(&key_of(0xff));
        assert!(ones.starts_with("CAIRN1-ZZZZ"), "{}", ones.as_str());
        // 256 one-bits end in a lone 1 bit and four zero padding bits: `G`.
        assert_eq!(&ones[ones.len() - 5..ones.len() - 1], "ZZZG");
        assert!(same(&parse(&ones).unwrap(), &key_of(0xff)));
        let pattern = encode(&key_of(0xa5));
        assert!(same(&parse(&pattern).unwrap(), &key_of(0xa5)));
        assert_eq!(key_of(0).code_id(), key_of(0).code_id());
        assert_ne!(key_of(0).code_id(), key_of(1).code_id());
        assert!(key_of(0).code_id().starts_with("R-"));
        assert_eq!(key_of(0).code_id().len(), 6);
    }

    #[test]
    fn case_lookalikes_and_whitespace_are_tolerated() {
        let key = RecoveryKey::generate();
        let text = RecoveryCode::of(&key).display().to_string();
        let loose = text
            .to_lowercase()
            .replace('-', "  ")
            .replace('1', "l")
            .replace('0', "o");
        // The tag's own `1` became an `l` too; the prefix must still read.
        let loose = format!("cairn1{}", &loose["cairnl".len()..]);
        assert!(same(&parse(&loose).unwrap(), &key));
        let with_i = text.replace('1', "I");
        let with_i = format!("CAIRN1{}", &with_i[PREFIX.len()..]);
        assert!(same(&parse(&with_i).unwrap(), &key));
    }

    #[test]
    fn the_version_tag_is_required() {
        let text = RecoveryCode::of(&RecoveryKey::generate())
            .display()
            .to_string();
        assert!(matches!(
            parse(&text[PREFIX.len()..]),
            Err(CodeError::NotACode)
        ));
        assert!(matches!(
            parse(&text.replacen("CAIRN1", "CAIRN2", 1)),
            Err(CodeError::UnknownVersion)
        ));
        assert!(matches!(
            parse(&text[..text.len() - 6]),
            Err(CodeError::Length { characters: 60 })
        ));
    }

    /// Every single substitution and every adjacent transposition (but the
    /// one pair Luhn mod 32 cannot see) is caught and names its group.
    #[test]
    fn a_substitution_or_transposition_names_its_group() {
        let text = RecoveryCode::of(&RecoveryKey::generate())
            .display()
            .to_string();
        let body: Vec<char> = text[PREFIX.len() + 1..].chars().collect();
        // Positions of the characters (not the hyphens) within `body`.
        let positions: Vec<usize> = (0..body.len()).filter(|i| body[*i] != '-').collect();
        let rebuild = |chars: &[char]| format!("{PREFIX}-{}", chars.iter().collect::<String>());
        for (ordinal, at) in positions.iter().enumerate() {
            let group = ordinal / GROUP_LEN + 1;
            for replacement in ALPHABET.iter().map(|b| *b as char) {
                if replacement == body[*at] {
                    continue;
                }
                let mut chars = body.clone();
                chars[*at] = replacement;
                assert_eq!(
                    parse(&rebuild(&chars)).err(),
                    Some(CodeError::Mistyped { group }),
                    "substitution at {ordinal}"
                );
            }
        }
        for (ordinal, pair) in positions.windows(2).enumerate() {
            let (a, b) = (body[pair[0]], body[pair[1]]);
            if a == b || matches!((a, b), ('0', 'Z') | ('Z', '0')) {
                continue;
            }
            // A swap within one group; a swap across groups breaks both.
            if ordinal / GROUP_LEN != (ordinal + 1) / GROUP_LEN {
                continue;
            }
            let mut chars = body.clone();
            chars.swap(pair[0], pair[1]);
            assert_eq!(
                parse(&rebuild(&chars)).err(),
                Some(CodeError::Mistyped {
                    group: ordinal / GROUP_LEN + 1
                }),
                "transposition at {ordinal}"
            );
        }
    }

    #[test]
    fn the_wrap_opens_only_under_its_code_and_its_key_id() {
        let dek = Dek::generate();
        let key = RecoveryKey::generate();
        let wrapped = key.wrap(&dek, "k_one");
        assert_eq!(key.unwrap(&wrapped, "k_one").unwrap().bytes(), dek.bytes());
        assert!(key.unwrap(&wrapped, "k_two").is_none());
        assert!(RecoveryKey::generate().unwrap(&wrapped, "k_one").is_none());
    }

    #[test]
    fn errors_never_quote_the_code() {
        let text = RecoveryCode::of(&RecoveryKey::generate())
            .display()
            .to_string();
        for error in [
            CodeError::NotACode,
            CodeError::UnknownVersion,
            CodeError::Length { characters: 3 },
            CodeError::Mistyped { group: 4 },
        ] {
            let message = error.to_string();
            for group in text.split('-').skip(1) {
                assert!(!message.contains(group), "{message}");
            }
        }
    }
}
