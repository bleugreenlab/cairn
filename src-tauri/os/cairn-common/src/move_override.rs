use serde::{Deserialize, Serialize};

use crate::installation_move::ceremony_nonce;
use crate::operator_act::{encode, Audience, Challenge, EncodedAct, OperatorAct};
use crate::security_key::RP_ID;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OverrideTerms {
    pub move_id: String,
    pub machine: String,
    pub home: String,
    pub released_at_ms: i64,
    pub backup_instance_id: String,
    pub statement: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OverrideQuestion {
    pub installation_id: String,
    pub terms: OverrideTerms,
    pub challenge: crate::mac_key::Challenge,
}

const CHALLENGE_LIFETIME_MS: i64 = 120_000;

impl OverrideQuestion {
    // WHY: the operator read the statement before he pressed the button. Only those words may be signed,
    // and only if the challenge is for exactly them.
    pub fn words(&self, read: &[String]) -> Result<String, String> {
        if self.terms.statement != read {
            return Err("What starting the old copy would cost has changed. Nothing was signed. Read it again".into());
        }
        let expires = self.challenge.expires_at_ms;
        let act = self.terms.encode(
            &self.installation_id,
            &self.challenge.ceremony_id,
            expires - CHALLENGE_LIFETIME_MS,
            expires,
        )?;
        if act.client_data_hash() != self.challenge.client_data_hash {
            return Err(
                "The challenge is not for what this Mac showed, so nothing was signed".into(),
            );
        }
        Ok(act.summary)
    }
}

impl OverrideTerms {
    pub fn encode(
        &self,
        installation_id: &str,
        ceremony_id: &str,
        issued_at_ms: i64,
        expires_at_ms: i64,
    ) -> Result<EncodedAct, String> {
        for (name, value) in [
            ("move id", &self.move_id),
            ("machine", &self.machine),
            ("home", &self.home),
            ("backup instance id", &self.backup_instance_id),
        ] {
            if value.trim().is_empty() {
                return Err(format!("The override names no {name}"));
            }
        }
        if self.statement.is_empty() {
            return Err("The override does not say what it costs".into());
        }
        let time = |ms: i64| u64::try_from(ms).map_err(|error| error.to_string());
        encode(
            &OperatorAct::InstallationMoveOverride {
                move_id: &self.move_id,
                machine: &self.machine,
                home: &self.home,
                released_at_ms: time(self.released_at_ms)?,
                backup_instance_id: &self.backup_instance_id,
            },
            Audience {
                installation_id,
                rp_id: RP_ID,
            },
            Challenge {
                nonce: ceremony_nonce(ceremony_id)?,
                issued_at_ms: time(issued_at_ms)?,
                expires_at_ms: time(expires_at_ms)?,
            },
            &self.statement.join(" "),
        )
        .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_words_that_were_read_are_signed() {
        let terms = OverrideTerms {
            move_id: "move-1".into(),
            machine: "mac-1".into(),
            home: "/Users/op/.cairn".into(),
            released_at_ms: 1,
            backup_instance_id: "backup-2".into(),
            statement: vec!["Start again.".into(), "Switch halo off.".into()],
        };
        let id = format!("skc_{}", "0".repeat(32));
        let act = terms.encode("install-1", &id, 1_000, 121_000).unwrap();
        let question = OverrideQuestion {
            installation_id: "install-1".into(),
            terms: terms.clone(),
            challenge: crate::mac_key::Challenge {
                ceremony_id: id,
                key_id: "mk_1".into(),
                client_data_hash: act.client_data_hash(),
                expires_at_ms: 121_000,
                remote: None,
            },
        };
        assert_eq!(
            question.words(&terms.statement).unwrap(),
            "Start again. Switch halo off."
        );
        assert!(question.words(&terms.statement[..1]).is_err());
        let mut changed = question.clone();
        changed.terms.home = "/tmp".into();
        assert!(changed.words(&terms.statement).is_err());

        for empty in [
            |terms: &mut OverrideTerms| terms.home.clear(),
            |terms: &mut OverrideTerms| terms.backup_instance_id.clear(),
            |terms: &mut OverrideTerms| terms.statement.clear(),
        ] {
            let mut terms = terms.clone();
            empty(&mut terms);
            let nonce = &question.challenge.ceremony_id;
            assert!(terms.encode("install-1", nonce, 1_000, 121_000).is_err());
        }
    }
}
