use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceRow {
    pub sanitized_row: String,
    pub table: String,
    pub event_id: String,
    pub source_query_sha256: String,
    pub schema_provenance: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Provenance {
    pub salt_hex: String,
    pub schema_version: String,
    pub schema_ledger_sha256: String,
    pub sources: Vec<SourceRow>,
    pub tokens: BTreeMap<String, String>,
    pub time_origins: BTreeMap<String, u64>,
}
pub struct Sanitizer {
    salt: [u8; 32],
    machines: BTreeMap<String, String>,
    pub provenance: Provenance,
}
fn hmac(key: &[u8; 32], message: &[u8]) -> [u8; 32] {
    let mut inner = Sha256::new();
    let mut outer = Sha256::new();
    let mut ipad = [0x36; 64];
    let mut opad = [0x5c; 64];
    for (index, byte) in key.iter().enumerate() {
        ipad[index] ^= byte;
        opad[index] ^= byte;
    }
    inner.update(ipad);
    inner.update(message);
    outer.update(opad);
    outer.update(inner.finalize());
    outer.finalize().into()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
impl Sanitizer {
    pub fn new(salt: [u8; 32], schema_version: String, schema_ledger_sha256: String) -> Self {
        Self {
            salt,
            machines: BTreeMap::new(),
            provenance: Provenance {
                salt_hex: hex(&salt),
                schema_version,
                schema_ledger_sha256,
                sources: Vec::new(),
                tokens: BTreeMap::new(),
                time_origins: BTreeMap::new(),
            },
        }
    }
    pub fn token(&mut self, raw: &str) -> String {
        let token = format!("h:{}", hex(&hmac(&self.salt, raw.as_bytes())[..8]));
        self.provenance.tokens.insert(token.clone(), raw.into());
        token
    }
    pub fn machine(&mut self, raw: &str) -> String {
        if let Some(id) = self.machines.get(raw) {
            return id.clone();
        }
        let id = format!("m{:02}", self.machines.len() + 1);
        self.machines.insert(raw.into(), id.clone());
        self.provenance.tokens.insert(id.clone(), raw.into());
        id
    }
    pub fn process_evidence(
        &mut self,
        mut evidence: super::super::resource_profiles::ProcessEvidence,
    ) -> super::super::resource_profiles::ProcessEvidence {
        use cairn_common::executor_protocol::ProcessDemandBasis;
        for failure in &mut evidence.unreadable_memory {
            failure.query = self.token(&failure.query);
            failure.error_class = self.token(&failure.error_class);
            failure.error = self.token(&failure.error);
        }
        for demand in evidence
            .demand
            .iter_mut()
            .chain(evidence.unattributed.iter_mut())
        {
            for raw in [&mut demand.name, &mut demand.suite, &mut demand.measured_on]
                .into_iter()
                .flatten()
            {
                *raw = self.token(raw);
            }
            match &mut demand.basis {
                ProcessDemandBasis::OtherPlatform { platform } => *platform = self.token(platform),
                ProcessDemandBasis::ClassPrior { platform, compiles } => {
                    for raw in [platform, compiles].into_iter().flatten() {
                        *raw = self.token(raw);
                    }
                }
                _ => {}
            }
            if let Some(kills) = &mut demand.kills_here {
                if let Some(event) = &mut kills.event {
                    event.pid = None;
                }
            }
        }
        if let Some(process) = &mut evidence.representative_suite_process {
            process.name = self.token(&process.name);
        }
        for kill in &mut evidence.solo_ooms {
            if let Some(process) = &mut kill.process {
                process.name = self.token(&process.name);
            }
        }
        evidence
    }
    pub fn source(&mut self, sanitized_row: &str, table: &str, event_id: &str, query: &str) {
        self.provenance.sources.push(SourceRow {
            sanitized_row: sanitized_row.into(),
            table: table.into(),
            event_id: event_id.into(),
            source_query_sha256: super::corpus::sha256(query.as_bytes()),
            schema_provenance: self.provenance.schema_ledger_sha256.clone(),
        });
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hmac_matches_rfc4231_and_tokens_are_opaque() {
        let mut key = [0; 32];
        key[..20].fill(0x0b);
        assert_eq!(
            hex(&hmac(&key, b"Hi There")),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        let mut sanitizer = Sanitizer::new([7; 32], "1".into(), "abc".into());
        let token = sanitizer.token("/Users/operator/secret@example.com");
        assert!(token.starts_with("h:") && token.len() == 18);
        assert_eq!(sanitizer.machine("host-secret"), "m01");
        assert_eq!(sanitizer.machine("host-secret"), "m01");
        assert_eq!(sanitizer.machine("other"), "m02");
    }
}
