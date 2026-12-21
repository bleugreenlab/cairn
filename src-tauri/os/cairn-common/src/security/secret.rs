use std::fmt;

use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

pub const MIN_REGISTERABLE_LEN: usize = 12;

pub const MIN_DISTINCT_BYTES: usize = 6;

pub(crate) fn is_scrubbable_bytes(bytes: &[u8]) -> bool {
    if bytes.len() < MIN_REGISTERABLE_LEN {
        return false;
    }
    let mut seen = [false; 256];
    let mut distinct = 0;
    for &byte in bytes {
        if !std::mem::replace(&mut seen[usize::from(byte)], true) {
            distinct += 1;
            if distinct >= MIN_DISTINCT_BYTES {
                return true;
            }
        }
    }
    false
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SecretId(String);

impl SecretId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy)]
enum JsonUnicodeMode {
    Literal,
    AsciiOnly,
    // WHY: Go's `encoding/json` default escapes HTML-sensitive characters and
    // U+2028/U+2029.
    HtmlSafe,
}

fn json_string_contents(
    value: &str,
    unicode_mode: JsonUnicodeMode,
    upper_hex: bool,
    escape_solidus: bool,
) -> Vec<u8> {
    let digits = if upper_hex {
        b"0123456789ABCDEF"
    } else {
        b"0123456789abcdef"
    };
    let mut out = Vec::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => out.extend_from_slice(br#"\""#),
            '\\' => out.extend_from_slice(br"\\"),
            '/' if escape_solidus => out.extend_from_slice(br"\/"),
            '\u{08}' => out.extend_from_slice(br"\b"),
            '\u{0c}' => out.extend_from_slice(br"\f"),
            '\n' => out.extend_from_slice(br"\n"),
            '\r' => out.extend_from_slice(br"\r"),
            '\t' => out.extend_from_slice(br"\t"),
            ch if ch <= '\u{1f}'
                || matches!(unicode_mode, JsonUnicodeMode::AsciiOnly) && !ch.is_ascii()
                || matches!(unicode_mode, JsonUnicodeMode::HtmlSafe)
                    && matches!(ch, '<' | '>' | '&' | '\u{2028}' | '\u{2029}') =>
            {
                let mut units = [0u16; 2];
                for unit in ch.encode_utf16(&mut units) {
                    out.extend_from_slice(br"\u");
                    for shift in [12, 8, 4, 0] {
                        out.push(digits[((*unit >> shift) & 0x0f) as usize]);
                    }
                }
            }
            _ => {
                let mut bytes = [0u8; 4];
                out.extend_from_slice(ch.encode_utf8(&mut bytes).as_bytes());
            }
        }
    }
    out
}

impl fmt::Display for SecretId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SecretCategory {
    CallbackCredential,
    ConfiguredMcp,
    OAuthToken,
    ProviderKey,
    BatchCapability,
    OperatorCredential,
    ProviderSigningKey,
    ProviderToken,
    ModelBackendKey,
    AccountToken,
    IngressEndpointSecret,
    InferenceDeploymentKey,
    RecoveryCode,
}

impl SecretCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CallbackCredential => "callback-credential",
            Self::ConfiguredMcp => "configured-mcp",
            Self::OAuthToken => "oauth-token",
            Self::ProviderKey => "provider-key",
            Self::BatchCapability => "batch-capability",
            Self::OperatorCredential => "operator-credential",
            Self::ProviderSigningKey => "provider-signing-key",
            Self::ProviderToken => "provider-token",
            Self::ModelBackendKey => "model-backend-key",
            Self::AccountToken => "account-token",
            Self::IngressEndpointSecret => "ingress-endpoint-secret",
            Self::InferenceDeploymentKey => "inference-deployment-key",
            Self::RecoveryCode => "recovery-code",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MatchRule {
    ExactRaw,
    ExactPercentUpper,
    ExactPercentLower,
    ExactBase64,
    ExactBase64NoPad,
    ExactBase64Url,
    ExactBase64UrlNoPad,
    ExactJsonString,
    Structural,
}

impl MatchRule {
    pub fn is_exact(self) -> bool {
        !matches!(self, Self::Structural)
    }
}

pub struct SecretMaterial {
    bytes: Zeroizing<Vec<u8>>,
}

impl SecretMaterial {
    pub fn from_string(value: String) -> Self {
        Self {
            bytes: Zeroizing::new(value.into_bytes()),
        }
    }

    pub fn from_bytes(value: &[u8]) -> Self {
        Self {
            bytes: Zeroizing::new(value.to_vec()),
        }
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    pub(crate) fn is_scrubbable(&self) -> bool {
        is_scrubbable_bytes(&self.bytes)
    }

    pub(crate) fn derived_forms(&self) -> DerivedForms {
        use base64::Engine;

        let mut forms: Vec<(MatchRule, Zeroizing<Vec<u8>>)> = Vec::new();
        let mut push = |rule: MatchRule, value: Vec<u8>| {
            let value = Zeroizing::new(value);
            if value.is_empty() || forms.iter().any(|(_, existing)| **existing == *value) {
                return;
            }
            forms.push((rule, value));
        };

        push(MatchRule::ExactRaw, self.bytes.to_vec());
        if let Ok(value) = std::str::from_utf8(&self.bytes) {
            for unicode_mode in [
                JsonUnicodeMode::Literal,
                JsonUnicodeMode::AsciiOnly,
                JsonUnicodeMode::HtmlSafe,
            ] {
                for upper_hex in [false, true] {
                    for escape_solidus in [false, true] {
                        push(
                            MatchRule::ExactJsonString,
                            json_string_contents(value, unicode_mode, upper_hex, escape_solidus),
                        );
                    }
                }
            }
        }
        push(
            MatchRule::ExactPercentUpper,
            percent_encode(&self.bytes, true),
        );
        push(
            MatchRule::ExactPercentLower,
            percent_encode(&self.bytes, false),
        );
        push(
            MatchRule::ExactBase64,
            base64::engine::general_purpose::STANDARD
                .encode(&*self.bytes)
                .into_bytes(),
        );
        push(
            MatchRule::ExactBase64NoPad,
            base64::engine::general_purpose::STANDARD_NO_PAD
                .encode(&*self.bytes)
                .into_bytes(),
        );
        push(
            MatchRule::ExactBase64Url,
            base64::engine::general_purpose::URL_SAFE
                .encode(&*self.bytes)
                .into_bytes(),
        );
        push(
            MatchRule::ExactBase64UrlNoPad,
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(&*self.bytes)
                .into_bytes(),
        );

        DerivedForms { forms }
    }
}

// WHY: no Debug, Display, Serialize, Deserialize, Clone or PartialEq: `expose` is
// the one way to the bytes.
pub struct BrokeredSecret {
    value: Zeroizing<String>,
    id: SecretId,
}

impl BrokeredSecret {
    pub fn registered(value: String, id: SecretId) -> Self {
        Self {
            value: Zeroizing::new(value),
            id,
        }
    }

    pub fn expose(&self) -> &str {
        &self.value
    }

    pub fn id(&self) -> &SecretId {
        &self.id
    }
}

pub(crate) struct DerivedForms {
    forms: Vec<(MatchRule, Zeroizing<Vec<u8>>)>,
}

impl DerivedForms {
    pub(crate) fn into_vec(self) -> Vec<(MatchRule, Zeroizing<Vec<u8>>)> {
        self.forms
    }
}

fn percent_encode(bytes: &[u8], upper: bool) -> Vec<u8> {
    const UPPER: &[u8; 16] = b"0123456789ABCDEF";
    const LOWER: &[u8; 16] = b"0123456789abcdef";
    let digits = if upper { UPPER } else { LOWER };
    let mut out = Vec::with_capacity(bytes.len());
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte);
        } else {
            out.push(b'%');
            out.push(digits[(byte >> 4) as usize]);
            out.push(digits[(byte & 0x0f) as usize]);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_or_low_variety_values_are_not_scrubbable() {
        assert!(!SecretMaterial::from_string("short".into()).is_scrubbable());
        assert!(!SecretMaterial::from_string("aaaaaaaaaaaaaaaaaaaa".into()).is_scrubbable());
        assert!(SecretMaterial::from_string("sk-live-9fA3xQ2mZ7".into()).is_scrubbable());
    }

    #[test]
    fn derived_forms_cover_every_documented_encoding() {
        use base64::Engine;

        let value = "Zx9~Qw8~Lm7~";
        let material = SecretMaterial::from_string(value.to_string());
        let forms = material.derived_forms().into_vec();
        let bytes: Vec<&[u8]> = forms.iter().map(|(_, form)| form.as_slice()).collect();

        let standard = base64::engine::general_purpose::STANDARD.encode(value);
        assert!(
            standard.contains('+'),
            "fixture must exercise the url alphabet"
        );

        for expected in [
            value.to_string(),
            standard.clone(),
            base64::engine::general_purpose::STANDARD_NO_PAD.encode(value),
            base64::engine::general_purpose::URL_SAFE.encode(value),
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value),
        ] {
            assert!(
                bytes.contains(&expected.as_bytes()),
                "missing derived form {expected}"
            );
        }

        let rules: Vec<MatchRule> = forms.iter().map(|(rule, _)| *rule).collect();
        assert!(rules.contains(&MatchRule::ExactRaw));
        assert!(rules.contains(&MatchRule::ExactBase64));
        assert!(rules.contains(&MatchRule::ExactBase64Url));
    }

    #[test]
    fn derived_forms_include_bounded_json_string_spellings() {
        let value = "SYNTH-é-😀/Q7\"m2Zx9\\line\n\t\u{0001}-RedTeam";
        let forms = SecretMaterial::from_string(value.to_string())
            .derived_forms()
            .into_vec();
        let json_forms: Vec<&[u8]> = forms
            .iter()
            .filter(|(rule, _)| *rule == MatchRule::ExactJsonString)
            .map(|(_, form)| form.as_slice())
            .collect();

        for expected in [
            br#"SYNTH-\u00e9-\ud83d\ude00/Q7\"m2Zx9\\line\n\t\u0001-RedTeam"#.as_slice(),
            br#"SYNTH-\u00E9-\uD83D\uDE00\/Q7\"m2Zx9\\line\n\t\u0001-RedTeam"#.as_slice(),
            "SYNTH-é-😀/Q7\\\"m2Zx9\\\\line\\n\\t\\u0001-RedTeam".as_bytes(),
        ] {
            assert!(json_forms.contains(&expected), "missing JSON form");
        }

        let go_value = "SYNTH-é-<>&\u{2028}\u{2029}-Q7m2Zx9-RedTeam";
        let go_forms = SecretMaterial::from_string(go_value.to_string())
            .derived_forms()
            .into_vec();
        assert!(go_forms.iter().any(|(rule, form)| {
            *rule == MatchRule::ExactJsonString
                && form.as_slice()
                    == "SYNTH-é-\\u003c\\u003e\\u0026\\u2028\\u2029-Q7m2Zx9-RedTeam".as_bytes()
        }));
    }

    mod no_leaking_impls {
        macro_rules! absence_probe {
            ($module:ident, $bound:path, $test:ident, $message:literal) => {
                mod $module {
                    use crate::security::secret::SecretMaterial;
                    use std::marker::PhantomData;

                    pub struct Probe<T>(PhantomData<T>);

                    pub trait Absent {
                        fn implements() -> bool {
                            false
                        }
                    }
                    impl<T> Absent for Probe<T> {}

                    impl<T: $bound> Probe<T> {
                        fn implements() -> bool {
                            true
                        }
                    }

                    #[test]
                    fn $test() {
                        assert!(!Probe::<SecretMaterial>::implements(), $message);
                        assert!(Probe::<String>::implements(), "probe is inert");
                    }
                }
            };
        }

        absence_probe!(
            debug,
            std::fmt::Debug,
            secret_material_has_no_debug,
            "SecretMaterial must not be formattable"
        );
        absence_probe!(
            display,
            std::fmt::Display,
            secret_material_has_no_display,
            "SecretMaterial must not be displayable"
        );
        absence_probe!(
            serialize,
            serde::Serialize,
            secret_material_has_no_serde,
            "SecretMaterial must not be serializable"
        );
        absence_probe!(
            clone,
            Clone,
            secret_material_cannot_be_cloned,
            "SecretMaterial must not be cloneable into an un-zeroized copy"
        );
    }

    #[test]
    fn percent_encoding_matches_rfc_3986_unreserved_set() {
        assert_eq!(percent_encode(b"a-b.c_d~e", true), b"a-b.c_d~e".to_vec());
        assert_eq!(percent_encode(b"a/b", true), b"a%2Fb".to_vec());
        assert_eq!(percent_encode(b"a/b", false), b"a%2fb".to_vec());
    }
}
