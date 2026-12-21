use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, RwLockReadGuard};

use serde::Serialize;
use zeroize::Zeroizing;

use super::broker::CredentialSource;
use super::registry::registry;
use super::secret::SecretId;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
pub struct LeaseId(String);

impl LeaseId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for LeaseId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

use cairn_common::security::LeaseAudience;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LeaseDenied {
    #[error("lease {lease} is bound to {bound} and was presented to {presented}")]
    Audience {
        lease: LeaseId,
        bound: String,
        presented: String,
    },
    #[error("lease {lease} expired at {expired_at}")]
    Expired { lease: LeaseId, expired_at: i64 },
    #[error("lease {lease} has been revoked")]
    Revoked { lease: LeaseId },
}

struct LeaseState {
    id: LeaseId,
    secret_id: SecretId,
    scope: String,
    audience: LeaseAudience,
    issued_at: i64,
    expires_at: i64,
    material: RwLock<Option<Zeroizing<String>>>,
}

#[derive(Clone)]
pub struct CredentialLease(Arc<LeaseState>);

impl CredentialLease {
    pub fn id(&self) -> &LeaseId {
        &self.0.id
    }

    pub fn secret_id(&self) -> &SecretId {
        &self.0.secret_id
    }

    pub fn audience(&self) -> &LeaseAudience {
        &self.0.audience
    }

    pub fn expires_at(&self) -> i64 {
        self.0.expires_at
    }

    pub fn is_live(&self, now: i64) -> bool {
        self.0.expires_at > now
            && self
                .0
                .material
                .read()
                .expect("lease material lock poisoned")
                .is_some()
    }

    pub fn present(&self, audience: &LeaseAudience) -> Result<Presented<'_>, LeaseDenied> {
        self.present_at(audience, now())
    }

    pub fn present_at(
        &self,
        audience: &LeaseAudience,
        now: i64,
    ) -> Result<Presented<'_>, LeaseDenied> {
        if &self.0.audience != audience {
            return Err(LeaseDenied::Audience {
                lease: self.0.id.clone(),
                bound: self.0.audience.label(),
                presented: audience.label(),
            });
        }
        let guard = self
            .0
            .material
            .read()
            .expect("lease material lock poisoned");
        if guard.is_none() {
            return Err(LeaseDenied::Revoked {
                lease: self.0.id.clone(),
            });
        }
        if self.0.expires_at <= now {
            return Err(LeaseDenied::Expired {
                lease: self.0.id.clone(),
                expired_at: self.0.expires_at,
            });
        }
        Ok(Presented { guard })
    }

    pub fn revoke(&self) -> bool {
        self.0
            .material
            .write()
            .expect("lease material lock poisoned")
            .take()
            .is_some()
    }
}

pub struct Presented<'a> {
    guard: RwLockReadGuard<'a, Option<Zeroizing<String>>>,
}

impl Presented<'_> {
    pub fn expose(&self) -> &str {
        self.guard
            .as_deref()
            .expect("a presented lease holds material for as long as the read guard is held")
    }
}

pub struct LeaseTerms<'a> {
    pub source: &'a CredentialSource,
    pub audience: LeaseAudience,
    pub expires_at: i64,
    pub purpose: &'a str,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaseRecord {
    pub id: LeaseId,
    pub secret_id: SecretId,
    pub scope: String,
    pub audience: LeaseAudience,
    pub issued_at: i64,
    pub expires_at: i64,
    pub status: &'static str,
}

pub struct LeaseBook {
    leases: Mutex<HashMap<LeaseId, Arc<LeaseState>>>,
    sequence: AtomicU64,
}

pub fn leases() -> &'static LeaseBook {
    static BOOK: OnceLock<LeaseBook> = OnceLock::new();
    BOOK.get_or_init(LeaseBook::new)
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

impl Default for LeaseBook {
    fn default() -> Self {
        Self::new()
    }
}

impl LeaseBook {
    pub fn new() -> Self {
        Self {
            leases: Mutex::new(HashMap::new()),
            sequence: AtomicU64::new(0),
        }
    }

    pub fn issue(&self, terms: LeaseTerms<'_>, material: String) -> CredentialLease {
        let secret_id = super::broker::register(
            terms.source,
            super::broker::Declared::Secret,
            terms.purpose,
            material.clone(),
        )
        .unwrap_or_else(super::broker::Unregistered::logged);
        registry().set_expiry(&secret_id, Some(terms.expires_at));

        let id = LeaseId(format!(
            "lease-{}",
            self.sequence.fetch_add(1, Ordering::Relaxed)
        ));
        let state = Arc::new(LeaseState {
            id: id.clone(),
            secret_id,
            scope: terms.source.scope().shorthand(),
            audience: terms.audience,
            issued_at: now(),
            expires_at: terms.expires_at,
            material: RwLock::new(Some(Zeroizing::new(material))),
        });
        let mut leases = self.leases.lock().expect("lease book poisoned");
        leases.retain(|_, state| is_live(state, now()));
        leases.insert(id, state.clone());
        CredentialLease(state)
    }

    pub fn live(
        &self,
        source: &CredentialSource,
        audience: &LeaseAudience,
        not_before: i64,
    ) -> Option<CredentialLease> {
        let wanted = source.secret_id();
        let leases = self.leases.lock().expect("lease book poisoned");
        leases
            .values()
            .find(|state| {
                state.secret_id == wanted
                    && &state.audience == audience
                    && state.expires_at > not_before
                    && state
                        .material
                        .read()
                        .expect("lease material lock poisoned")
                        .is_some()
            })
            .map(|state| CredentialLease(state.clone()))
    }

    pub fn revoke(&self, id: &LeaseId) -> bool {
        let leases = self.leases.lock().expect("lease book poisoned");
        leases
            .get(id)
            .is_some_and(|state| CredentialLease(state.clone()).revoke())
    }

    pub fn revoke_audience(&self, audience: &LeaseAudience) -> usize {
        self.revoke_matching(|state| &state.audience == audience)
    }

    pub fn revoke_source(&self, source: &CredentialSource) -> usize {
        self.revoke_secret(&source.secret_id())
    }

    pub fn revoke_secret(&self, secret_id: &SecretId) -> usize {
        let wanted = secret_id.clone();
        self.revoke_matching(move |state| state.secret_id == wanted)
    }

    pub fn scopes_for_secret(&self, secret_id: &SecretId) -> Vec<String> {
        let leases = self.leases.lock().expect("lease book poisoned");
        let mut scopes: Vec<String> = Vec::new();
        for state in leases.values() {
            if &state.secret_id == secret_id && !scopes.contains(&state.scope) {
                scopes.push(state.scope.clone());
            }
        }
        scopes.sort();
        scopes
    }

    fn revoke_matching(&self, predicate: impl Fn(&LeaseState) -> bool) -> usize {
        let leases = self.leases.lock().expect("lease book poisoned");
        leases
            .values()
            .filter(|state| predicate(state))
            .filter(|state| CredentialLease((*state).clone()).revoke())
            .count()
    }

    pub fn inventory(&self) -> Vec<LeaseRecord> {
        let at = now();
        let leases = self.leases.lock().expect("lease book poisoned");
        let mut out: Vec<LeaseRecord> = leases
            .values()
            .map(|state| LeaseRecord {
                id: state.id.clone(),
                secret_id: state.secret_id.clone(),
                scope: state.scope.clone(),
                audience: state.audience.clone(),
                issued_at: state.issued_at,
                expires_at: state.expires_at,
                status: status(state, at),
            })
            .collect();
        out.sort_by(|a, b| b.issued_at.cmp(&a.issued_at).then(a.id.cmp(&b.id)));
        out
    }
}

fn is_live(state: &LeaseState, at: i64) -> bool {
    state.expires_at > at
        && state
            .material
            .read()
            .expect("lease material lock poisoned")
            .is_some()
}

fn status(state: &LeaseState, at: i64) -> &'static str {
    if state
        .material
        .read()
        .expect("lease material lock poisoned")
        .is_none()
    {
        "revoked"
    } else if state.expires_at <= at {
        "expired"
    } else {
        "active"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source() -> CredentialSource {
        CredentialSource::GitHubInstallation {
            installation_id: 4_242,
        }
    }

    fn issue(
        book: &LeaseBook,
        audience: LeaseAudience,
        expires_at: i64,
        material: &str,
    ) -> CredentialLease {
        book.issue(
            LeaseTerms {
                source: &source(),
                audience,
                expires_at,
                purpose: "lease test",
            },
            material.to_string(),
        )
    }

    #[test]
    fn a_lease_is_refused_at_the_wrong_audience() {
        let book = LeaseBook::new();
        let bound = LeaseAudience::https("api.github.com");
        let lease = issue(&book, bound.clone(), now() + 600, "ghs-Kd82Lq04Zx91Wm");

        assert!(lease.present(&bound).is_ok());
        let Err(denied) = lease.present(&LeaseAudience::https("evil.example.com")) else {
            panic!("a lease must be refused at an audience it was not issued for");
        };
        assert!(matches!(denied, LeaseDenied::Audience { .. }), "{denied:?}");
        assert!(!denied.to_string().contains("ghs-"));
    }

    #[test]
    fn an_https_audience_is_one_audience_regardless_of_case() {
        let book = LeaseBook::new();
        let lease = issue(
            &book,
            LeaseAudience::https("API.GitHub.com"),
            now() + 600,
            "ghs-Bn73Vc16Rt50Ka",
        );
        assert!(lease
            .present(&LeaseAudience::https("api.github.com"))
            .is_ok());
    }

    #[test]
    fn a_lease_is_refused_after_its_deadline() {
        let book = LeaseBook::new();
        let audience = LeaseAudience::https("api.github.com");
        let lease = issue(&book, audience.clone(), now() - 1, "ghs-Qw38Nm72Yb04Lx");

        let Err(denied) = lease.present(&audience) else {
            panic!("an expired lease must be refused");
        };
        assert!(matches!(denied, LeaseDenied::Expired { .. }), "{denied:?}");
        assert!(!lease.is_live(now()));
    }

    #[test]
    fn revocation_reaches_a_handle_taken_before_it() {
        let book = LeaseBook::new();
        let audience = LeaseAudience::process("claude-agent");
        let lease = issue(&book, audience.clone(), now() + 600, "sk-Ht91Kd28Zq47Bv");
        let already_held = lease.clone();
        assert!(already_held.present(&audience).is_ok());

        assert!(book.revoke(lease.id()));

        let Err(denied) = already_held.present(&audience) else {
            panic!("a revoked lease must be refused through a handle taken earlier");
        };
        assert!(matches!(denied, LeaseDenied::Revoked { .. }), "{denied:?}");
        assert!(!book.revoke(lease.id()));
    }

    #[test]
    fn revoking_an_audience_takes_every_lease_for_that_destination() {
        let book = LeaseBook::new();
        let github = LeaseAudience::https("api.github.com");
        let elsewhere = LeaseAudience::process("claude-agent");
        let a = issue(&book, github.clone(), now() + 600, "ghs-Ab19Cd37Ef55Gh");
        let b = issue(&book, github.clone(), now() + 600, "ghs-Ij73Kl91Mn28Op");
        let untouched = issue(&book, elsewhere.clone(), now() + 600, "sk-Qr46St82Uv13Wx");

        assert_eq!(book.revoke_audience(&github), 2);
        assert!(a.present(&github).is_err());
        assert!(b.present(&github).is_err());
        assert!(
            untouched.present(&elsewhere).is_ok(),
            "a different destination must be untouched"
        );
    }

    #[test]
    fn the_book_reuses_a_live_lease_and_passes_over_a_stale_one() {
        let book = LeaseBook::new();
        let audience = LeaseAudience::https("api.github.com");
        let lease = issue(&book, audience.clone(), now() + 600, "ghs-Yz57Ab13Cd79Ef");

        let found = book
            .live(&source(), &audience, now())
            .expect("a live lease is reusable");
        assert_eq!(found.id(), lease.id());

        assert!(
            book.live(&source(), &audience, now() + 900).is_none(),
            "a lease inside the refresh margin must be re-minted, not reused"
        );
        assert!(
            book.live(&source(), &LeaseAudience::process("other"), now())
                .is_none(),
            "reuse must not cross audiences"
        );
    }

    #[test]
    fn the_inventory_carries_no_material() {
        let book = LeaseBook::new();
        let value = "ghs-Wv62Jn08Hs34Ty";
        issue(
            &book,
            LeaseAudience::https("api.github.com"),
            now() + 600,
            value,
        );

        let inventory = book.inventory();
        assert_eq!(inventory.len(), 1);
        assert_eq!(inventory[0].status, "active");
        assert_eq!(
            inventory[0].audience,
            LeaseAudience::https("api.github.com")
        );
        let rendered = serde_json::to_string(&inventory).unwrap();
        assert!(
            !rendered.contains(value),
            "the lease inventory must never carry material: {rendered}"
        );
    }

    #[test]
    fn the_inventory_reports_expired_and_revoked_distinctly() {
        let book = LeaseBook::new();
        let audience = LeaseAudience::process("claude-agent");
        let live = issue(&book, audience.clone(), now() + 600, "sk-Ax72Bd19Ce46Df");
        let revoked = issue(&book, audience.clone(), now() + 600, "sk-Gh83Ij25Kl61Mn");
        book.revoke(revoked.id());

        let by_id = |id: &LeaseId| {
            book.inventory()
                .into_iter()
                .find(|record| &record.id == id)
                .expect("lease is in the inventory")
        };
        assert_eq!(by_id(live.id()).status, "active");
        assert_eq!(by_id(revoked.id()).status, "revoked");
    }

    mod no_leaking_impls {
        macro_rules! absence_probe {
            ($module:ident, $target:ty, $bound:path, $test:ident, $message:literal) => {
                mod $module {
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
                        assert!(!Probe::<$target>::implements(), $message);
                        assert!(Probe::<String>::implements(), "probe is inert");
                    }
                }
            };
        }

        absence_probe!(
            lease_debug,
            crate::security::lease::CredentialLease,
            std::fmt::Debug,
            a_lease_has_no_debug,
            "CredentialLease must not be formattable"
        );
        absence_probe!(
            lease_serialize,
            crate::security::lease::CredentialLease,
            serde::Serialize,
            a_lease_has_no_serde,
            "CredentialLease must not be serializable"
        );
        absence_probe!(
            presented_debug,
            crate::security::lease::Presented<'static>,
            std::fmt::Debug,
            a_presentation_has_no_debug,
            "a presented lease must not be formattable"
        );
        absence_probe!(
            presented_serialize,
            crate::security::lease::Presented<'static>,
            serde::Serialize,
            a_presentation_has_no_serde,
            "a presented lease must not be serializable"
        );
    }
}
