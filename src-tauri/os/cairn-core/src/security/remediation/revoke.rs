use cairn_common::security::SecretId;
use cairn_db::storage::LocalDb;

use crate::authorization;
use crate::security::leases;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Revoked {
    pub leases: usize,
    pub grants: usize,
    pub scopes: Vec<String>,
}

impl Revoked {
    pub fn is_empty(&self) -> bool {
        self.leases == 0 && self.grants == 0
    }
}

pub async fn revoke_authority(db: &LocalDb, secret_id: &SecretId) -> Revoked {
    // WHY: scopes are read before revoking because `LeaseBook::issue` prunes revoked
    // leases, and a concurrent issue would otherwise empty them.
    let scopes = leases().scopes_for_secret(secret_id);
    let revoked_leases = leases().revoke_secret(secret_id);

    let mut grants = 0;
    if !scopes.is_empty() {
        match authorization::list_grants(db, GRANT_SCAN_LIMIT).await {
            Ok(all) => {
                for grant in all {
                    if grant.revoked_at.is_some() {
                        continue;
                    }
                    if !scopes.contains(&grant.scope.shorthand()) {
                        continue;
                    }
                    match authorization::revoke_grant(db, &grant.id, Some(REVOKED_BY)).await {
                        Ok(true) => grants += 1,
                        Ok(false) => {}
                        Err(error) => log::warn!(
                            "disclosure response could not revoke grant {}: {error}",
                            grant.id
                        ),
                    }
                }
            }
            Err(error) => {
                log::warn!("disclosure response could not list authority grants: {error}")
            }
        }
    }

    Revoked {
        leases: revoked_leases,
        grants,
        scopes,
    }
}

const GRANT_SCAN_LIMIT: i64 = 10_000;

const REVOKED_BY: &str = "disclosure-response";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::broker::CredentialSource;
    use crate::security::lease::{LeaseBook, LeaseTerms};
    use cairn_common::security::LeaseAudience;

    fn source() -> CredentialSource {
        CredentialSource::GitHubInstallation {
            installation_id: 77,
        }
    }

    fn soon() -> i64 {
        chrono::Utc::now().timestamp() + 3_600
    }

    #[test]
    fn revoking_by_secret_takes_every_lease_for_that_credential() {
        let book = LeaseBook::new();
        let source = source();
        let a = book.issue(
            LeaseTerms {
                source: &source,
                audience: LeaseAudience::https("api.github.com"),
                expires_at: soon(),
                purpose: "test",
            },
            "ghs_Qa9Zm2Xp7Lr4Kt8Wd3Nv".to_string(),
        );
        let b = book.issue(
            LeaseTerms {
                source: &source,
                audience: LeaseAudience::https("uploads.github.com"),
                expires_at: soon(),
                purpose: "test",
            },
            "ghs_Qa9Zm2Xp7Lr4Kt8Wd3Nv".to_string(),
        );

        let taken = book.revoke_secret(&source.secret_id());
        assert_eq!(taken, 2);
        assert!(a.present(&LeaseAudience::https("api.github.com")).is_err());
        assert!(b
            .present(&LeaseAudience::https("uploads.github.com"))
            .is_err());
    }

    #[test]
    fn a_credential_with_no_live_lease_revokes_nothing_and_says_so() {
        let book = LeaseBook::new();
        assert_eq!(book.revoke_secret(&SecretId::new("never-leased")), 0);
        assert!(book
            .scopes_for_secret(&SecretId::new("never-leased"))
            .is_empty());
    }

    #[test]
    fn scopes_for_a_secret_come_back_deduplicated() {
        let book = LeaseBook::new();
        let source = source();
        for host in ["api.github.com", "uploads.github.com"] {
            book.issue(
                LeaseTerms {
                    source: &source,
                    audience: LeaseAudience::https(host),
                    expires_at: soon(),
                    purpose: "test",
                },
                "ghs_Qa9Zm2Xp7Lr4Kt8Wd3Nv".to_string(),
            );
        }
        let scopes = book.scopes_for_secret(&source.secret_id());
        assert_eq!(scopes.len(), 1);
        assert_eq!(scopes[0], source.scope().shorthand());
    }
}
