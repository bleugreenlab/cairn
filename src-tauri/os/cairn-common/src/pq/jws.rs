use super::sig::{self, SigAlg};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::{Deserialize, Deserializer};
use std::collections::{HashMap, HashSet};

const LEGACY_APPROVAL_KID: &str = "cairn-1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    Operator,
    Approval,
}

impl Purpose {
    fn from_kid(kid: &str) -> Option<Self> {
        let (prefix, suffix) = kid.split_once('-')?;
        if suffix.is_empty()
            || !suffix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return None;
        }
        match prefix {
            "op" => Some(Self::Operator),
            "appr" => Some(Self::Approval),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
enum Key {
    Ed25519([u8; 32]),
}

#[derive(Clone, Debug)]
enum Trust {
    Strict(HashMap<String, (Purpose, Key)>),
    ApprovalJwks(HashMap<String, (Purpose, Key)>),
    OperatorPem(Key),
}

#[derive(Clone, Debug)]
pub struct KeySet(Trust);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid JWKS JSON: {0}")]
    Jwks(serde_json::Error),
    #[error("invalid, unsupported, or duplicate JWK")]
    Key,
    #[error("operator JWKS must omit the legacy cairn-1 alias; configure an op-* key or use PEM")]
    LegacyOperatorAlias,
    #[error("JWKS contains no key for the required purpose")]
    Empty,
    #[error("invalid compact JWS")]
    Compact,
    #[error("unsupported JWS algorithm")]
    Algorithm,
    #[error("no trusted JWS key for this kid and purpose")]
    Selection,
    #[error("JWS signature does not verify")]
    Signature,
}

#[derive(Deserialize)]
struct Jwks<T> {
    keys: Vec<T>,
}

#[derive(Deserialize)]
struct Jwk {
    kid: Option<String>,
    kty: String,
    crv: Option<String>,
    alg: Option<String>,
    #[serde(rename = "use")]
    usage: Option<String>,
    key_ops: Option<Vec<String>>,
    x: Option<String>,
    #[serde(flatten)]
    extra: HashMap<String, serde_json::Value>,
}

#[derive(Deserialize)]
struct Header {
    alg: String,
    typ: Option<String>,
    #[serde(default, deserialize_with = "present_kid")]
    kid: Option<String>,
    #[serde(flatten)]
    extra: HashMap<String, serde_json::Value>,
}

fn present_kid<'de, D: Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    String::deserialize(de).map(Some)
}

pub struct Verified {
    pub typ: Option<String>,
    pub payload: Vec<u8>,
}

impl KeySet {
    pub fn operator_pem(public_key: [u8; 32]) -> Self {
        Self(Trust::OperatorPem(Key::Ed25519(public_key)))
    }

    pub fn is_operator_pem(&self) -> bool {
        matches!(self.0, Trust::OperatorPem(_))
    }

    pub fn strict_operator_jwks(bytes: &[u8]) -> Result<Self, Error> {
        Self::parse(bytes, false)
    }

    pub fn network_approval_jwks(bytes: &[u8]) -> Result<Self, Error> {
        Self::parse(bytes, true)
    }

    fn parse(bytes: &[u8], network: bool) -> Result<Self, Error> {
        let entries = if network {
            Self::network_approval_entries(bytes)?
        } else {
            serde_json::from_slice::<Jwks<Jwk>>(bytes)
                .map_err(Error::Jwks)?
                .keys
        };
        let mut seen = HashSet::new();
        let mut keys = HashMap::new();
        let mut key_purposes = HashMap::new();
        for jwk in entries {
            if let Some(kid) = &jwk.kid {
                if !seen.insert(kid.clone()) {
                    return Err(Error::Key);
                }
            }
            if jwk.kty != "OKP" || jwk.crv.as_deref() != Some("Ed25519") {
                return Err(Error::Key);
            }
            let kid = jwk.kid.ok_or(Error::Key)?;
            if !network && kid == LEGACY_APPROVAL_KID {
                return Err(Error::LegacyOperatorAlias);
            }
            let purpose = if network && kid == LEGACY_APPROVAL_KID {
                Purpose::Approval
            } else {
                Purpose::from_kid(&kid).ok_or(Error::Key)?
            };
            if (jwk.alg.as_deref() != Some("EdDSA") && (!network || jwk.alg.is_some()))
                || jwk.usage.as_deref().is_some_and(|usage| usage != "sig")
                || jwk.key_ops.as_deref().is_some_and(|ops| ops != ["verify"])
                || jwk.extra.contains_key("d")
            {
                return Err(Error::Key);
            }
            let bytes: [u8; 32] = URL_SAFE_NO_PAD
                .decode(jwk.x.ok_or(Error::Key)?)
                .map_err(|_| Error::Key)?
                .try_into()
                .map_err(|_| Error::Key)?;
            if !network
                && key_purposes
                    .insert(bytes, purpose)
                    .is_some_and(|other| other != purpose)
            {
                return Err(Error::Key);
            }
            keys.insert(kid, (purpose, Key::Ed25519(bytes)));
        }
        let required = if network {
            Purpose::Approval
        } else {
            Purpose::Operator
        };
        if !keys.values().any(|(purpose, _)| *purpose == required) {
            return Err(Error::Empty);
        }
        Ok(Self(if network {
            Trust::ApprovalJwks(keys)
        } else {
            Trust::Strict(keys)
        }))
    }

    fn network_approval_entries(bytes: &[u8]) -> Result<Vec<Jwk>, Error> {
        use serde_json::Value;
        let jwks: Jwks<Value> = serde_json::from_slice(bytes).map_err(Error::Jwks)?;
        let mut seen = HashSet::new();
        let mut key_purposes = HashMap::new();
        let mut approvals = Vec::new();
        for entry in jwks.keys {
            if ["d", "k", "p", "q", "dp", "dq", "qi", "oth", "priv"]
                .iter()
                .any(|name| entry.get(name).is_some())
            {
                return Err(Error::Key);
            }
            let Some(kid) = entry.get("kid").and_then(Value::as_str) else {
                continue;
            };
            if !seen.insert(kid.to_owned()) {
                return Err(Error::Key);
            }
            // WHY: The legacy key is the published alias of the operator key during the overlap.
            let prefix = if kid == LEGACY_APPROVAL_KID {
                Some("op")
            } else {
                kid.split_once('-').map(|(prefix, _)| prefix)
            };
            let ed25519 = entry.get("kty").and_then(Value::as_str) == Some("OKP")
                && entry.get("crv").and_then(Value::as_str) == Some("Ed25519");
            let public_key = entry.get("x").and_then(Value::as_str).filter(|_| ed25519);
            if prefix.zip(public_key).is_some_and(|(prefix, x)| {
                key_purposes
                    .insert(x.to_owned(), prefix.to_owned())
                    .is_some_and(|other| other != prefix)
            }) {
                return Err(Error::Key);
            }
            let eddsa = entry
                .get("alg")
                .is_none_or(|alg| alg.as_str() == Some("EdDSA"));
            if kid == LEGACY_APPROVAL_KID || (kid.starts_with("appr-") && ed25519 && eddsa) {
                approvals.push(serde_json::from_value(entry).map_err(Error::Jwks)?);
            }
        }
        Ok(approvals)
    }

    fn select(&self, purpose: Purpose, kid: Option<&str>) -> Result<&Key, Error> {
        let (keys, kid) = match &self.0 {
            Trust::OperatorPem(key) if purpose == Purpose::Operator => return Ok(key),
            Trust::OperatorPem(_) => return Err(Error::Selection),
            Trust::Strict(keys) => (keys, kid),
            Trust::ApprovalJwks(keys) if purpose == Purpose::Approval => {
                (keys, kid.or(Some(LEGACY_APPROVAL_KID)))
            }
            Trust::ApprovalJwks(_) => return Err(Error::Selection),
        };
        keys.get(kid.ok_or(Error::Selection)?)
            .filter(|(bound, _)| *bound == purpose)
            .map(|(_, key)| key)
            .ok_or(Error::Selection)
    }

    pub fn verify(&self, token: &str, purpose: Purpose) -> Result<Verified, Error> {
        let (input, signature) = token.rsplit_once('.').ok_or(Error::Compact)?;
        let (header, payload) = input.split_once('.').ok_or(Error::Compact)?;
        if payload.is_empty() || payload.contains('.') || signature.is_empty() {
            return Err(Error::Compact);
        }
        let header: Header =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).map_err(|_| Error::Compact)?)
                .map_err(|_| Error::Compact)?;
        if header.extra.contains_key("crit") || header.extra.contains_key("b64") {
            return Err(Error::Compact);
        }
        let signature = URL_SAFE_NO_PAD
            .decode(signature)
            .map_err(|_| Error::Compact)?;
        let key = self.select(purpose, header.kid.as_deref())?;
        match key {
            Key::Ed25519(key) if header.alg == "EdDSA" => {
                sig::verify(SigAlg::Ed25519, key, input.as_bytes(), &signature)
                    .map_err(|_| Error::Signature)?;
            }
            Key::Ed25519(_) => return Err(Error::Algorithm),
        }
        Ok(Verified {
            typ: header.typ,
            payload: URL_SAFE_NO_PAD
                .decode(payload)
                .map_err(|_| Error::Compact)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pq::sig::SigningKey;
    use serde_json::{json, Value};

    fn signer(seed: u8) -> SigningKey {
        SigningKey::from_seed(SigAlg::Ed25519, &[seed; 32]).unwrap()
    }

    fn jwk(key: &SigningKey, kid: &str) -> Value {
        json!({
            "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA",
            "kid": kid, "x": URL_SAFE_NO_PAD.encode(key.public_key()),
        })
    }

    fn jwks(keys: &[Value]) -> String {
        json!({ "keys": keys }).to_string()
    }

    fn token(key: &SigningKey, header: Value) -> String {
        let input = format!("{}.e30", URL_SAFE_NO_PAD.encode(header.to_string()));
        let signature = URL_SAFE_NO_PAD.encode(key.sign(input.as_bytes()).unwrap());
        format!("{input}.{signature}")
    }

    #[test]
    fn strict_jwks_requires_the_named_key_purpose_and_algorithm() {
        let operator = signer(1);
        let approval = signer(2);
        let set = KeySet::strict_operator_jwks(
            jwks(&[jwk(&operator, "op-main"), jwk(&approval, "appr-main")]).as_bytes(),
        )
        .unwrap();
        let valid = token(&operator, json!({"alg":"EdDSA","kid":"op-main"}));
        assert_eq!(
            set.verify(&valid, Purpose::Operator).unwrap().payload,
            b"{}"
        );
        assert!(matches!(
            set.verify(&valid, Purpose::Approval),
            Err(Error::Selection)
        ));
        let cases = [
            json!({"alg":"EdDSA"}),
            json!({"alg":"EdDSA","kid":"op-missing"}),
            json!({"alg":"EdDSA","kid":"appr-main"}),
            json!({"alg":"EdDSA","kid":null}),
            json!({"alg":"EdDSA","kid":"op-main","crit":["b64"],"b64":false}),
        ];
        for header in cases {
            assert!(set
                .verify(&token(&operator, header), Purpose::Operator)
                .is_err());
        }
        let unsupported = token(
            &operator,
            json!({"alg":"ML-DSA-65-Ed25519","kid":"op-main"}),
        );
        assert!(matches!(
            set.verify(&unsupported, Purpose::Operator),
            Err(Error::Algorithm)
        ));
        let wrong_key = token(&approval, json!({"alg":"EdDSA","kid":"op-main"}));
        assert!(matches!(
            set.verify(&wrong_key, Purpose::Operator),
            Err(Error::Signature)
        ));
        let valid = token(&approval, json!({"alg":"EdDSA","kid":"appr-main"}));
        assert!(set.verify(&valid, Purpose::Approval).is_ok());
        assert!(matches!(
            set.verify(&valid, Purpose::Operator),
            Err(Error::Selection)
        ));
    }

    #[test]
    fn strict_jwks_rejects_bad_configuration_at_load() {
        let key = signer(1);
        let good = jwk(&key, "op-main");
        assert!(
            KeySet::strict_operator_jwks(jwks(&[good.clone(), good.clone()]).as_bytes()).is_err()
        );
        assert!(KeySet::strict_operator_jwks(
            jwks(&[good.clone(), jwk(&key, "appr-alias")]).as_bytes()
        )
        .is_err());
        for (field, value) in [
            ("alg", json!("HS256")),
            ("x", json!("e30")),
            ("kid", json!("")),
            ("kid", json!("cairn-1")),
            ("crv", json!("X25519")),
            ("use", json!("enc")),
            ("d", json!("not-public-material")),
        ] {
            let mut invalid = good.clone();
            invalid[field] = value;
            assert!(
                KeySet::strict_operator_jwks(jwks(&[invalid]).as_bytes()).is_err(),
                "{field}"
            );
        }
    }

    #[test]
    fn operator_jwks_explains_the_published_legacy_alias() {
        let op = signer(1);
        let approval = jwk(&signer(2), "appr-main");
        let operator = jwk(&op, "op-main");
        assert!(matches!(
            KeySet::strict_operator_jwks(
                jwks(&[
                    jwk(&op, LEGACY_APPROVAL_KID),
                    operator.clone(),
                    approval.clone()
                ])
                .as_bytes()
            ),
            Err(Error::LegacyOperatorAlias)
        ));
        assert!(KeySet::strict_operator_jwks(jwks(&[operator, approval]).as_bytes()).is_ok());
    }

    #[test]
    fn approval_jwks_skips_unrelated_entries_but_checks_the_whole_set() {
        let approval = signer(1);
        let other = signer(2);
        let mut no_kid = jwk(&signer(3), "unused");
        no_kid.as_object_mut().unwrap().remove("kid");
        let mut unfamiliar = jwk(&signer(4), "op-future");
        unfamiliar["use"] = json!("future");
        unfamiliar["alg"] = json!("future");
        let good = jwk(&approval, "appr-main");
        let unknown = jwk(&other, "inst-future");
        let set = KeySet::network_approval_jwks(
            jwks(&[good.clone(), unknown.clone(), no_kid, unfamiliar]).as_bytes(),
        )
        .unwrap();
        let header = json!({"alg":"EdDSA","kid":"appr-main"});
        assert!(set
            .verify(&token(&approval, header), Purpose::Approval)
            .is_ok());
        for (key, kid) in [
            (&other, Some("inst-future")),
            (&signer(3), None),
            (&signer(4), Some("op-future")),
        ] {
            let header = match kid {
                Some(kid) => json!({"alg":"EdDSA","kid":kid}),
                None => json!({"alg":"EdDSA"}),
            };
            assert!(matches!(
                set.verify(&token(key, header), Purpose::Approval),
                Err(Error::Selection)
            ));
        }
        let mut private = unknown.clone();
        private["d"] = json!("private");
        let mut malformed = jwk(&other, "appr-invalid");
        malformed["use"] = json!("enc");
        let mut malformed_legacy = jwk(&other, LEGACY_APPROVAL_KID);
        malformed_legacy["crv"] = json!("X25519");
        for bad in [
            good.clone(),
            private,
            malformed,
            malformed_legacy,
            jwk(&approval, "inst-reuse"),
        ] {
            assert!(KeySet::network_approval_jwks(jwks(&[good.clone(), bad]).as_bytes()).is_err());
        }
    }

    #[test]
    fn future_approval_algorithms_do_not_block_ed25519_approvals() {
        let signer = signer(1);
        let ed25519 = jwk(&signer, "appr-main");
        let pq = json!({"kty":"AKP","alg":"future","kid":"appr-pq-1","pub":"public"});
        let mut unknown_curve = jwk(&signer, "appr-curve");
        unknown_curve["crv"] = json!("future");
        let mut unknown_alg = jwk(&signer, "appr-alg");
        unknown_alg["alg"] = json!("future");
        let set = KeySet::network_approval_jwks(
            jwks(&[ed25519.clone(), pq.clone(), unknown_curve, unknown_alg]).as_bytes(),
        )
        .unwrap();
        let signed = |kid| token(&signer, json!({"alg":"EdDSA","kid":kid}));
        assert!(set.verify(&signed("appr-main"), Purpose::Approval).is_ok());
        for kid in ["appr-pq-1", "appr-curve", "appr-alg"] {
            assert!(matches!(
                set.verify(&signed(kid), Purpose::Approval),
                Err(Error::Selection)
            ));
        }
        assert!(matches!(
            KeySet::network_approval_jwks(jwks(std::slice::from_ref(&pq)).as_bytes()),
            Err(Error::Empty)
        ));
        let mut private = pq;
        private["priv"] = json!("private");
        assert!(matches!(
            KeySet::network_approval_jwks(jwks(&[ed25519, private]).as_bytes()),
            Err(Error::Key)
        ));
    }

    #[test]
    fn approval_legacy_without_kid_selects_only_cairn_one() {
        let old = signer(1);
        let approval = signer(2);
        let document = jwks(&[
            jwk(&old, LEGACY_APPROVAL_KID),
            jwk(&old, "op-main"),
            jwk(&approval, "appr-main"),
        ]);
        let set = KeySet::network_approval_jwks(document.as_bytes()).unwrap();
        let no_kid = json!({"alg":"EdDSA"});
        assert!(set
            .verify(&token(&old, no_kid.clone()), Purpose::Approval)
            .is_ok());
        assert!(matches!(
            set.verify(&token(&approval, no_kid.clone()), Purpose::Approval),
            Err(Error::Signature)
        ));
        let current_only =
            KeySet::network_approval_jwks(jwks(&[jwk(&approval, "appr-main")]).as_bytes()).unwrap();
        assert!(matches!(
            current_only.verify(&token(&approval, no_kid), Purpose::Approval),
            Err(Error::Selection)
        ));
        let operator = token(&old, json!({"alg":"EdDSA","kid":"op-main"}));
        assert!(matches!(
            set.verify(&operator, Purpose::Approval),
            Err(Error::Selection)
        ));
        let unknown = token(&old, json!({"alg":"EdDSA","kid":"appr-missing"}));
        assert!(matches!(
            set.verify(&unknown, Purpose::Approval),
            Err(Error::Selection)
        ));
    }
}
