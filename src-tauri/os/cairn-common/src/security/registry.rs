use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use zeroize::Zeroizing;

use super::secret::{is_scrubbable_bytes, MatchRule, SecretCategory, SecretId, SecretMaterial};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RegistrationRefused {
    #[error("secret value is empty")]
    Empty,
    #[error("secret value is below the length/variety threshold for safe scrubbing")]
    BelowThreshold,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretMetadata {
    pub id: SecretId,
    pub category: SecretCategory,
    pub provenance: String,
    pub expires_at: Option<i64>,
    pub holders: usize,
    pub values: usize,
}

struct Needle {
    id: SecretId,
    category: SecretCategory,
    rule: MatchRule,
    bytes: Zeroizing<Vec<u8>>,
}

pub struct RegistrySnapshot {
    needles: Vec<Needle>,
    max_len: usize,
    alphabet: ByteSet,
}

#[derive(Clone, Copy)]
struct ByteSet([bool; 256]);

impl ByteSet {
    fn empty() -> Self {
        Self([false; 256])
    }

    fn insert(&mut self, byte: u8) {
        self.0[byte as usize] = true;
    }

    fn contains(&self, byte: u8) -> bool {
        self.0[byte as usize]
    }
}

impl RegistrySnapshot {
    fn from_needles(mut needles: Vec<Needle>) -> Self {
        needles.sort_by(|a, b| {
            b.bytes
                .len()
                .cmp(&a.bytes.len())
                .then_with(|| a.id.cmp(&b.id))
        });
        let max_len = needles.first().map_or(0, |needle| needle.bytes.len());
        let mut alphabet = ByteSet::empty();
        for needle in &needles {
            for byte in needle.bytes.iter() {
                alphabet.insert(*byte);
            }
        }
        Self {
            needles,
            max_len,
            alphabet,
        }
    }

    fn empty() -> Self {
        Self {
            needles: Vec::new(),
            max_len: 0,
            alphabet: ByteSet::empty(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.needles.is_empty()
    }

    pub fn max_needle_len(&self) -> usize {
        self.max_len
    }

    pub fn unsettled_suffix_len(&self, buf: &[u8], cap: usize) -> usize {
        let Some(last) = buf.last() else {
            return 0;
        };
        if !self.alphabet.contains(*last) {
            return 0;
        }
        let mut longest = 0;
        for needle in &self.needles {
            let limit = cap.min(needle.bytes.len().saturating_sub(1)).min(buf.len());
            for length in (longest + 1..=limit).rev() {
                if buf[buf.len() - length..] == needle.bytes[..length] {
                    longest = length;
                    break;
                }
            }
        }
        longest
    }

    pub fn scrub_bytes(&self, buf: &[u8], found: &mut Detections) -> Option<Vec<u8>> {
        if self.needles.is_empty() || buf.is_empty() {
            return None;
        }

        let mut spans: Vec<(usize, usize, &Needle)> = Vec::new();
        for needle in &self.needles {
            let len = needle.bytes.len();
            let mut from = 0usize;
            while from + len <= buf.len() {
                let Some(offset) = memchr::memmem::find(&buf[from..], &needle.bytes) else {
                    break;
                };
                let at = from + offset;
                spans.push((at, at + len, needle));
                // WHY: `at + 1`: a needle with an internal period can match itself overlapping,
                // and both matches must join one covered span.
                from = at + 1;
            }
        }
        if spans.is_empty() {
            return None;
        }
        spans.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));

        let mut out = Vec::with_capacity(buf.len() + super::REDACTION_MARKER_BYTES.len());
        let mut emitted = 0usize;
        let mut covered: Option<(usize, usize)> = None;
        let flush = |out: &mut Vec<u8>, emitted: &mut usize, start: usize, end: usize| {
            out.extend_from_slice(&buf[*emitted..start]);
            out.extend_from_slice(super::REDACTION_MARKER_BYTES);
            *emitted = end;
        };
        for (start, end, needle) in spans {
            found.record(&needle.id, needle.category, needle.rule);
            covered = Some(match covered {
                Some((open, close)) if start < close => (open, close.max(end)),
                Some((open, close)) => {
                    flush(&mut out, &mut emitted, open, close);
                    (start, end)
                }
                None => (start, end),
            });
        }
        if let Some((open, close)) = covered {
            flush(&mut out, &mut emitted, open, close);
        }
        out.extend_from_slice(&buf[emitted..]);
        Some(out)
    }

    pub fn scrub_str(&self, text: &str, found: &mut Detections) -> Option<String> {
        let scrubbed = self.scrub_bytes(text.as_bytes(), found)?;
        match String::from_utf8(scrubbed) {
            Ok(text) => Some(text),
            Err(_) => Some(super::REDACTED.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Detection {
    pub secret_id: Option<SecretId>,
    pub category: Option<SecretCategory>,
    pub rule: MatchRule,
    pub count: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Detections {
    entries: Vec<Detection>,
}

impl Detections {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn record(&mut self, id: &SecretId, category: SecretCategory, rule: MatchRule) {
        self.bump(Some(id.clone()), Some(category), rule);
    }

    pub fn record_structural(&mut self) {
        self.bump(None, None, MatchRule::Structural);
    }

    fn bump(
        &mut self,
        secret_id: Option<SecretId>,
        category: Option<SecretCategory>,
        rule: MatchRule,
    ) {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.secret_id == secret_id && entry.rule == rule)
        {
            entry.count += 1;
            return;
        }
        self.entries.push(Detection {
            secret_id,
            category,
            rule,
            count: 1,
        });
    }

    pub fn entries(&self) -> &[Detection] {
        &self.entries
    }

    pub fn has_exact(&self) -> bool {
        self.entries.iter().any(|entry| entry.rule.is_exact())
    }
}

struct Entry {
    category: SecretCategory,
    provenance: String,
    expires_at: Option<i64>,
    values: Vec<HeldValue>,
}

impl Entry {
    fn holders(&self) -> usize {
        self.values.iter().map(|value| value.holders).sum()
    }
}

struct HeldValue {
    generation: u64,
    holders: usize,
    forms: Vec<(MatchRule, Zeroizing<Vec<u8>>)>,
}

pub struct SecretRegistry {
    entries: Mutex<HashMap<SecretId, Entry>>,
    snapshot: RwLock<Arc<RegistrySnapshot>>,
    live: AtomicUsize,
    next_generation: AtomicU64,
}

impl Default for SecretRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SecretRegistry {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            snapshot: RwLock::new(Arc::new(RegistrySnapshot::empty())),
            live: AtomicUsize::new(0),
            next_generation: AtomicU64::new(0),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.live.load(Ordering::Acquire) == 0
    }

    pub fn snapshot(&self) -> Arc<RegistrySnapshot> {
        self.snapshot
            .read()
            .expect("secret registry snapshot poisoned")
            .clone()
    }

    pub fn register(
        &self,
        id: SecretId,
        category: SecretCategory,
        provenance: impl Into<String>,
        material: SecretMaterial,
    ) -> Result<SecretGuard<'_>, RegistrationRefused> {
        if material.is_empty() {
            return Err(RegistrationRefused::Empty);
        }
        if !material.is_scrubbable() {
            return Err(RegistrationRefused::BelowThreshold);
        }
        let forms = material.derived_forms().into_vec();
        let generation = {
            let mut entries = self.entries.lock().expect("secret registry poisoned");
            let entry = entries.entry(id.clone()).or_insert_with(|| Entry {
                category,
                provenance: provenance.into(),
                expires_at: None,
                values: Vec::new(),
            });
            match entry.values.iter_mut().find(|held| held.forms == forms) {
                Some(held) => {
                    held.holders += 1;
                    held.generation
                }
                None => {
                    let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
                    entry.values.push(HeldValue {
                        generation,
                        holders: 1,
                        forms,
                    });
                    self.rebuild(&entries);
                    generation
                }
            }
        };
        Ok(SecretGuard {
            registry: self,
            id,
            generation,
            release_on_drop: true,
        })
    }

    pub fn set_expiry(&self, id: &SecretId, expires_at: Option<i64>) {
        let mut entries = self.entries.lock().expect("secret registry poisoned");
        if let Some(entry) = entries.get_mut(id) {
            entry.expires_at = expires_at;
        }
    }

    pub fn metadata(&self) -> Vec<SecretMetadata> {
        let entries = self.entries.lock().expect("secret registry poisoned");
        let mut out: Vec<SecretMetadata> = entries
            .iter()
            .map(|(id, entry)| SecretMetadata {
                id: id.clone(),
                category: entry.category,
                provenance: entry.provenance.clone(),
                expires_at: entry.expires_at,
                holders: entry.holders(),
                values: entry.values.len(),
            })
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    fn release(&self, id: &SecretId, generation: u64) {
        let mut entries = self.entries.lock().expect("secret registry poisoned");
        let Some(entry) = entries.get_mut(id) else {
            return;
        };
        if let Some(index) = entry
            .values
            .iter()
            .position(|held| held.generation == generation)
        {
            let held = &mut entry.values[index];
            held.holders = held.holders.saturating_sub(1);
            if held.holders == 0 {
                entry.values.remove(index);
            }
        }
        if entry.values.is_empty() {
            entries.remove(id);
        }
        self.rebuild(&entries);
    }

    // WHY: called under the entries lock, so a concurrent register/release pair
    // cannot publish a snapshot that reflects neither.
    fn rebuild(&self, entries: &HashMap<SecretId, Entry>) {
        let mut needles: Vec<Needle> = Vec::new();
        for (id, entry) in entries {
            for (rule, bytes) in entry.values.iter().flat_map(|held| &held.forms) {
                needles.push(Needle {
                    id: id.clone(),
                    category: entry.category,
                    rule: *rule,
                    bytes: bytes.clone(),
                });
            }
        }
        let snapshot = RegistrySnapshot::from_needles(needles);
        self.live.store(snapshot.needles.len(), Ordering::Release);
        *self
            .snapshot
            .write()
            .expect("secret registry snapshot poisoned") = Arc::new(snapshot);
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ExportInventoryError {
    #[error("workspace export sensitive value inventory exceeds its bounds")]
    Limit,
    #[error("a known credential cannot be safely matched")]
    Unmatchable,
}

#[derive(Default)]
pub struct ExportMatchSeed {
    values: Vec<Zeroizing<Vec<u8>>>,
    total: usize,
}

impl ExportMatchSeed {
    pub fn add_credential(&mut self, value: &[u8]) -> Result<(), ExportInventoryError> {
        if !value.is_empty() && !is_scrubbable_bytes(value) {
            return Err(ExportInventoryError::Unmatchable);
        }
        self.add_sensitive(value)
    }

    pub fn add_sensitive(&mut self, value: &[u8]) -> Result<(), ExportInventoryError> {
        if !is_scrubbable_bytes(value) || self.values.iter().any(|known| known.as_slice() == value)
        {
            return Ok(());
        }
        if self.values.len() >= 4096
            || value.len() > 64 * 1024
            || self.total + value.len() > 1024 * 1024
        {
            return Err(ExportInventoryError::Limit);
        }
        self.total += value.len();
        self.values.push(Zeroizing::new(value.to_vec()));
        Ok(())
    }

    pub fn finish(self) -> Result<ExportMatcher, ExportInventoryError> {
        let current = registry().snapshot();
        let mut seed = self;
        for needle in &current.needles {
            if needle.rule == MatchRule::ExactRaw {
                seed.add_sensitive(&needle.bytes)?;
            }
        }
        let mut needles = Vec::new();
        for value in &seed.values {
            use sha2::{Digest, Sha256};
            let digest = Zeroizing::new(<[u8; 32]>::from(Sha256::digest(value.as_slice())));
            let lower = Zeroizing::new(hex::encode(digest.as_slice()));
            let upper = Zeroizing::new(lower.to_ascii_uppercase());
            for representation in [
                value.as_slice(),
                digest.as_slice(),
                lower.as_bytes(),
                upper.as_bytes(),
            ] {
                for (rule, bytes) in SecretMaterial::from_bytes(representation)
                    .derived_forms()
                    .into_vec()
                {
                    needles.push(Needle {
                        id: SecretId::new("workspace-export"),
                        category: SecretCategory::ProviderToken,
                        rule,
                        bytes,
                    });
                }
            }
        }
        needles.sort_unstable_by(|a, b| a.bytes.cmp(&b.bytes));
        needles.dedup_by(|a, b| a.bytes == b.bytes);
        Ok(ExportMatcher(Arc::new(RegistrySnapshot::from_needles(
            needles,
        ))))
    }
}

pub struct ExportMatcher(Arc<RegistrySnapshot>);

impl ExportMatcher {
    pub fn observe<T: super::crossing::Sanitize>(
        &self,
        value: T,
    ) -> super::crossing::ObservedSafe<T> {
        super::crossing::ObservedSafe::observe_with(
            value,
            super::crossing::Crossing::WorkspaceExport,
            super::sanitize::Sanitizer::with_snapshot(self.0.clone(), None),
        )
    }
}

pub fn registry() -> &'static SecretRegistry {
    static REGISTRY: OnceLock<SecretRegistry> = OnceLock::new();
    REGISTRY.get_or_init(SecretRegistry::new)
}

#[must_use = "dropping the guard immediately unregisters the secret"]
pub struct SecretGuard<'a> {
    registry: &'a SecretRegistry,
    id: SecretId,
    generation: u64,
    release_on_drop: bool,
}

impl SecretGuard<'_> {
    pub fn id(&self) -> &SecretId {
        &self.id
    }

    pub fn retain_for_process(mut self) {
        self.release_on_drop = false;
    }
}

impl std::fmt::Debug for SecretGuard<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretGuard")
            .field("id", &self.id)
            .field("release_on_drop", &self.release_on_drop)
            .finish()
    }
}

impl Drop for SecretGuard<'_> {
    fn drop(&mut self) {
        if self.release_on_drop {
            self.registry.release(&self.id, self.generation);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn material(value: &str) -> SecretMaterial {
        SecretMaterial::from_string(value.to_string())
    }

    fn local() -> SecretRegistry {
        SecretRegistry::new()
    }

    #[test]
    fn export_seed_does_not_match_short_hints_in_provenance() {
        let mut seed = ExportMatchSeed::default();
        seed.add_sensitive(b"dead").unwrap();
        seed.add_sensitive(b"aaaaaaaaaaaaaaaa").unwrap();
        assert!(seed.values.is_empty());
        seed.add_sensitive(b"generic-credential-fixture-916")
            .unwrap();
        let matcher = seed.finish().unwrap();
        let provenance = "83914deadbf84913a753f4d0";
        let result = matcher.observe(format!("{provenance} generic-credential-fixture-916"));
        assert_eq!(result.into_inner(), format!("{provenance} [REDACTED]"));
    }

    #[test]
    fn refuses_values_that_would_generate_false_positives() {
        let registry = local();
        assert_eq!(
            registry
                .register(
                    SecretId::new("a"),
                    SecretCategory::ConfiguredMcp,
                    "test",
                    material("short")
                )
                .unwrap_err(),
            RegistrationRefused::BelowThreshold
        );
        assert_eq!(
            registry
                .register(
                    SecretId::new("b"),
                    SecretCategory::ConfiguredMcp,
                    "test",
                    material("")
                )
                .unwrap_err(),
            RegistrationRefused::Empty
        );
        assert!(registry.is_empty());
    }

    #[test]
    fn snapshot_scrubs_raw_and_encoded_forms() {
        let registry = local();
        let _guard = registry
            .register(
                SecretId::new("cred"),
                SecretCategory::CallbackCredential,
                "test",
                material("sk-live-9fA3xQ2mZ7/w"),
            )
            .unwrap();
        let snapshot = registry.snapshot();
        let mut found = Detections::new();
        let scrubbed = snapshot
            .scrub_str("before sk-live-9fA3xQ2mZ7/w after", &mut found)
            .unwrap();
        assert_eq!(scrubbed, "before [REDACTED] after");
        assert!(found.has_exact());

        let mut found = Detections::new();
        let percent = snapshot
            .scrub_str("u=sk-live-9fA3xQ2mZ7%2Fw&x=1", &mut found)
            .unwrap();
        assert_eq!(percent, "u=[REDACTED]&x=1");

        let mut found = Detections::new();
        assert!(snapshot.scrub_str("nothing to see", &mut found).is_none());
        assert!(found.is_empty());
    }

    fn scrubbed(registry: &SecretRegistry, text: &str) -> String {
        let mut found = Detections::new();
        registry
            .snapshot()
            .scrub_str(text, &mut found)
            .unwrap_or_else(|| text.to_string())
    }

    fn assert_both_scrubbed(registry: &SecretRegistry, first: &str, second: &str) {
        use base64::Engine;
        for value in [first, second] {
            let encoded = base64::engine::general_purpose::STANDARD.encode(value);
            let percent = value.replace('/', "%2F");
            let out = scrubbed(
                registry,
                &format!("raw={value} b64={encoded} pct={percent}"),
            );
            assert_eq!(
                out, "raw=[REDACTED] b64=[REDACTED] pct=[REDACTED]",
                "a held value under a shared id stopped being scrubbed"
            );
        }
    }

    #[test]
    fn a_second_value_under_a_held_id_does_not_unprotect_the_first() {
        let registry = local();
        let id = SecretId::new("mcp-server:linear:API_KEY");
        let first = "rot-A/Zx91Qw82Lm73";
        let second = "rot-B/Pv04Hj62Nq88";
        registry
            .register(
                id.clone(),
                SecretCategory::ConfiguredMcp,
                "t",
                material(first),
            )
            .unwrap()
            .retain_for_process();
        registry
            .register(
                id.clone(),
                SecretCategory::ConfiguredMcp,
                "t",
                material(second),
            )
            .unwrap()
            .retain_for_process();
        assert_both_scrubbed(&registry, first, second);

        registry
            .register(
                id.clone(),
                SecretCategory::ConfiguredMcp,
                "t",
                material(first),
            )
            .unwrap()
            .retain_for_process();
        assert_both_scrubbed(&registry, first, second);
        let meta = &registry.metadata()[0];
        assert_eq!((meta.holders, meta.values), (3, 2));
    }

    #[test]
    fn overlapping_releases_under_one_id_release_only_their_own_value() {
        let registry = local();
        let id = SecretId::new("shared-slot");
        let first = "gen-A/Zx91Qw82Lm73";
        let second = "gen-B/Pv04Hj62Nq88";
        let register = |value: &str| {
            registry
                .register(
                    id.clone(),
                    SecretCategory::ConfiguredMcp,
                    "t",
                    material(value),
                )
                .unwrap()
        };
        let a1 = register(first);
        let b = register(second);
        let a2 = register(first);
        assert_both_scrubbed(&registry, first, second);

        drop(a1);
        assert_both_scrubbed(&registry, first, second);

        drop(b);
        assert_eq!(
            scrubbed(&registry, &format!("{first} {second}")),
            format!("[REDACTED] {second}")
        );
        assert_eq!(registry.metadata()[0].values, 1);

        drop(a2);
        assert!(registry.is_empty());
        assert!(registry.metadata().is_empty());
    }

    #[test]
    fn metadata_never_carries_the_value() {
        let registry = local();
        let _guard = registry
            .register(
                SecretId::new("cred"),
                SecretCategory::BatchCapability,
                "per-batch relay capability",
                material("9f8a7b6c5d4e3f21"),
            )
            .unwrap();
        let rendered = format!("{:?}", registry.metadata());
        assert!(!rendered.contains("9f8a7b6c5d4e3f21"));
        assert!(rendered.contains("per-batch relay capability"));
    }

    #[test]
    fn concurrent_registration_and_scrubbing_stay_consistent() {
        use std::sync::Barrier;

        let registry = local();
        let barrier = Arc::new(Barrier::new(8));
        std::thread::scope(|scope| {
            for index in 0..8 {
                let registry = &registry;
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    let guard = registry
                        .register(
                            SecretId::new(format!("cred-{index}")),
                            SecretCategory::ConfiguredMcp,
                            "test",
                            material(&format!("value-{index}-aBcDeF0123456789")),
                        )
                        .unwrap();
                    let snapshot = registry.snapshot();
                    let mut found = Detections::new();
                    let text = format!("x value-{index}-aBcDeF0123456789 y");
                    assert_eq!(
                        snapshot.scrub_str(&text, &mut found).unwrap(),
                        "x [REDACTED] y"
                    );
                    guard.retain_for_process();
                });
            }
        });
        assert_eq!(registry.metadata().len(), 8);
    }

    #[test]
    fn a_shorter_secret_earlier_in_the_buffer_is_not_skipped() {
        let registry = local();
        let short = "shortAAA12345";
        let long = "muchLongerSecretValue987654";
        let _a = registry
            .register(
                SecretId::new("short"),
                SecretCategory::ConfiguredMcp,
                "test",
                material(short),
            )
            .unwrap();
        let _b = registry
            .register(
                SecretId::new("long"),
                SecretCategory::ConfiguredMcp,
                "test",
                material(long),
            )
            .unwrap();

        let snapshot = registry.snapshot();
        let mut found = Detections::new();
        let scrubbed = snapshot
            .scrub_str(&format!("first={short} second={long}"), &mut found)
            .unwrap();
        assert_eq!(scrubbed, "first=[REDACTED] second=[REDACTED]");
    }

    #[test]
    fn one_secret_present_raw_and_encoded_loses_both() {
        use base64::Engine;

        let registry = local();
        let secret = "sk-live-Qa9Zm2Xp7Lr4";
        let _guard = registry
            .register(
                SecretId::new("both-forms"),
                SecretCategory::CallbackCredential,
                "test",
                material(secret),
            )
            .unwrap();
        let encoded = base64::engine::general_purpose::STANDARD.encode(secret);

        let snapshot = registry.snapshot();
        let mut found = Detections::new();
        let scrubbed = snapshot
            .scrub_str(&format!("raw={secret} enc={encoded}"), &mut found)
            .unwrap();
        assert_eq!(scrubbed, "raw=[REDACTED] enc=[REDACTED]");
    }

    #[test]
    fn longest_form_wins_so_no_plaintext_tail_survives() {
        let registry = local();
        let _short = registry
            .register(
                SecretId::new("short"),
                SecretCategory::ConfiguredMcp,
                "test",
                material("abc123XYZ789"),
            )
            .unwrap();
        let _long = registry
            .register(
                SecretId::new("long"),
                SecretCategory::ConfiguredMcp,
                "test",
                material("abc123XYZ789-tail-9876"),
            )
            .unwrap();
        let snapshot = registry.snapshot();
        let mut found = Detections::new();
        assert_eq!(
            snapshot
                .scrub_str("v=abc123XYZ789-tail-9876;", &mut found)
                .unwrap(),
            "v=[REDACTED];"
        );
    }

    #[test]
    fn partially_overlapping_distinct_secrets_are_both_covered() {
        let registry = local();
        let earlier = "Q7wm2ZxA-head-KKp3";
        let later = "head-KKp3-tail-Vn8s4L";
        let _a = registry
            .register(
                SecretId::new("earlier"),
                SecretCategory::ConfiguredMcp,
                "test",
                material(earlier),
            )
            .unwrap();
        let _b = registry
            .register(
                SecretId::new("later"),
                SecretCategory::ConfiguredMcp,
                "test",
                material(later),
            )
            .unwrap();
        let snapshot = registry.snapshot();

        let text = "x=Q7wm2ZxA-head-KKp3-tail-Vn8s4L;";
        let mut found = Detections::new();
        let scrubbed = snapshot.scrub_str(text, &mut found).unwrap();
        assert_eq!(scrubbed, "x=[REDACTED];");
    }

    #[test]
    fn json_string_form_overlaps_raw_and_preserves_detection_metadata() {
        let registry = local();
        let secret = "SYNTH-Q7\"m2Zx9-RedTeam";
        let id = SecretId::new("json-string");
        let _guard = registry
            .register(
                id.clone(),
                SecretCategory::ConfiguredMcp,
                "test",
                material(secret),
            )
            .unwrap();
        let encoded = serde_json::to_string(secret).unwrap();
        let escaped = &encoded[1..encoded.len() - 1];
        let mut found = Detections::new();
        let scrubbed = registry
            .snapshot()
            .scrub_str(&format!("raw={secret}; json={escaped}"), &mut found)
            .unwrap();

        assert_eq!(scrubbed, "raw=[REDACTED]; json=[REDACTED]");
        assert!(found.entries().iter().any(|entry| {
            entry.secret_id.as_ref() == Some(&id)
                && entry.category == Some(SecretCategory::ConfiguredMcp)
                && entry.rule == MatchRule::ExactJsonString
                && entry.count == 1
        }));
    }

    #[test]
    fn a_repeat_hold_does_not_rebuild_the_snapshot() {
        let registry = local();
        let id = SecretId::new("repeat");
        let hold = || {
            registry
                .register(
                    id.clone(),
                    SecretCategory::ProviderKey,
                    "test",
                    material("wJalrXUtnFEMIK7MDENGbPxRfiCY"),
                )
                .unwrap()
        };
        let _first = hold();
        let before = registry.snapshot();
        let _second = hold();
        assert!(Arc::ptr_eq(&before, &registry.snapshot()));
        assert_eq!(registry.metadata()[0].holders, 2);
        let _other = registry
            .register(
                id.clone(),
                SecretCategory::ProviderKey,
                "test",
                material("q8Zr2LmXv9TpKs4NwYb7HcEe"),
            )
            .unwrap();
        assert!(!Arc::ptr_eq(&before, &registry.snapshot()));
    }

    #[test]
    fn separate_matches_stay_separate_and_keep_the_text_between_them() {
        let registry = local();
        let value = "sk-live-9fA3xQ2mZ7";
        let _guard = registry
            .register(
                SecretId::new("one"),
                SecretCategory::ConfiguredMcp,
                "test",
                material(value),
            )
            .unwrap();
        let snapshot = registry.snapshot();
        let mut found = Detections::new();
        assert_eq!(
            snapshot
                .scrub_str(&format!("a={value} b={value} end"), &mut found)
                .unwrap(),
            "a=[REDACTED] b=[REDACTED] end"
        );
    }
}
