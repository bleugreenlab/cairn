use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use zeroize::Zeroizing;

use super::secret::{
    is_scrubbable_bytes, MatchRule, SecretCategory, SecretId, SecretMaterial, MIN_REGISTERABLE_LEN,
};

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

const PREFIX_LEN: usize = 8;

// WHY: every derived form is at least as long as the value it spells, and a shorter
// value is refused, so every needle has a whole prefix to look up.
const _: () = assert!(PREFIX_LEN <= MIN_REGISTERABLE_LEN);

struct PrefixFilter {
    bits: Vec<u64>,
    shift: u32,
}

impl PrefixFilter {
    const BITS_PER_NEEDLE: usize = 64;
    const MIN_BITS: usize = 4096;

    fn new(needles: &[Needle]) -> Self {
        let size = (needles.len() * Self::BITS_PER_NEEDLE)
            .next_power_of_two()
            .max(Self::MIN_BITS);
        let mut filter = Self {
            bits: vec![0; size / 64],
            shift: u64::BITS - size.trailing_zeros(),
        };
        for needle in needles {
            let slot = filter.slot(needle.prefix());
            filter.bits[slot / 64] |= 1 << (slot % 64);
        }
        filter
    }

    fn slot(&self, prefix: &[u8]) -> usize {
        let mut bytes = [0u8; PREFIX_LEN];
        bytes.copy_from_slice(prefix);
        (u64::from_le_bytes(bytes).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> self.shift) as usize
    }

    fn may_start(&self, prefix: &[u8]) -> bool {
        let slot = self.slot(prefix);
        self.bits[slot / 64] & (1 << (slot % 64)) != 0
    }
}

impl Needle {
    fn prefix(&self) -> &[u8] {
        &self.bytes[..PREFIX_LEN]
    }
}

pub struct RegistrySnapshot {
    needles: Vec<Needle>,
    prefixes: PrefixFilter,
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
        needles.sort_unstable_by(|a, b| a.bytes.cmp(&b.bytes).then_with(|| a.id.cmp(&b.id)));
        let max_len = needles
            .iter()
            .map(|needle| needle.bytes.len())
            .max()
            .unwrap_or(0);
        let mut alphabet = ByteSet::empty();
        for needle in &needles {
            for byte in needle.bytes.iter() {
                alphabet.insert(*byte);
            }
        }
        Self {
            prefixes: PrefixFilter::new(&needles),
            needles,
            max_len,
            alphabet,
        }
    }

    fn empty() -> Self {
        Self::from_needles(Vec::new())
    }

    fn starting_with<'a>(&'a self, prefix: &'a [u8]) -> impl Iterator<Item = &'a Needle> {
        let first = self
            .needles
            .partition_point(|needle| needle.prefix() < prefix);
        self.needles[first..]
            .iter()
            .take_while(move |needle| needle.prefix() == prefix)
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
        let limit = cap.min(self.max_len.saturating_sub(1)).min(buf.len());
        (1..=limit)
            .rev()
            .find(|length| self.starts_a_longer_needle(&buf[buf.len() - length..]))
            .unwrap_or(0)
    }

    fn starts_a_longer_needle(&self, text: &[u8]) -> bool {
        if text
            .get(..PREFIX_LEN)
            .is_some_and(|prefix| !self.prefixes.may_start(prefix))
        {
            return false;
        }
        let next = self
            .needles
            .partition_point(|needle| needle.bytes.as_slice() <= text);
        self.needles
            .get(next)
            .is_some_and(|needle| needle.bytes.starts_with(text))
    }

    pub fn scrub_bytes(&self, buf: &[u8], found: &mut Detections) -> Option<Vec<u8>> {
        if self.needles.is_empty() || buf.is_empty() {
            return None;
        }

        let mut spans: Vec<(usize, usize, &Needle)> = Vec::new();
        for (at, prefix) in buf.windows(PREFIX_LEN).enumerate() {
            if !self.prefixes.may_start(prefix) {
                continue;
            }
            for needle in self.starting_with(prefix) {
                if buf[at..].starts_with(&needle.bytes) {
                    spans.push((at, at + needle.bytes.len(), needle));
                }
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
        let Some(index) = entry
            .values
            .iter()
            .position(|held| held.generation == generation)
        else {
            return;
        };
        let held = &mut entry.values[index];
        held.holders = held.holders.saturating_sub(1);
        if held.holders > 0 {
            return;
        }
        entry.values.remove(index);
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

    struct Draw(u64);

    impl Draw {
        fn below(&mut self, bound: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) as usize % bound
        }
    }

    fn scrub_by_searching_every_form(
        snapshot: &RegistrySnapshot,
        buf: &[u8],
    ) -> (Option<Vec<u8>>, usize) {
        let mut spans = Vec::new();
        for needle in &snapshot.needles {
            for at in 0..buf.len() {
                if buf[at..].starts_with(&needle.bytes) {
                    spans.push((at, at + needle.bytes.len()));
                }
            }
        }
        if spans.is_empty() {
            return (None, 0);
        }
        spans.sort_unstable();
        let mut joined: Vec<(usize, usize)> = Vec::new();
        for (start, end) in &spans {
            match joined.last_mut() {
                Some((_, close)) if start < close => *close = (*close).max(*end),
                _ => joined.push((*start, *end)),
            }
        }
        let mut out = Vec::new();
        let mut emitted = 0;
        for (start, end) in joined {
            out.extend_from_slice(&buf[emitted..start]);
            out.extend_from_slice(super::super::REDACTION_MARKER_BYTES);
            emitted = end;
        }
        out.extend_from_slice(&buf[emitted..]);
        (Some(out), spans.len())
    }

    fn suffix_by_trying_every_form(snapshot: &RegistrySnapshot, buf: &[u8], cap: usize) -> usize {
        snapshot
            .needles
            .iter()
            .flat_map(|needle| {
                (1..needle.bytes.len())
                    .filter(|length| *length <= cap && buf.ends_with(&needle.bytes[..*length]))
            })
            .max()
            .unwrap_or(0)
    }

    #[test]
    fn the_indexed_match_agrees_with_searching_every_form() {
        const ALPHABET: &[u8] = b"abcde/\\\"\n";
        let mut draw = Draw(7);
        let mut redacted = 0;
        let mut withheld = 0;
        for _ in 0..40 {
            let registry = local();
            let stem: Vec<u8> = (0..14)
                .map(|_| ALPHABET[draw.below(ALPHABET.len())])
                .collect();
            for index in 0..12 {
                let mut value = stem[draw.below(10)..].to_vec();
                let length = 12 + draw.below(14);
                while value.len() < length {
                    value.push(ALPHABET[draw.below(ALPHABET.len())]);
                }
                if let Ok(guard) = registry.register(
                    SecretId::new(format!("s-{index}")),
                    SecretCategory::ConfiguredMcp,
                    "test",
                    SecretMaterial::from_bytes(&value),
                ) {
                    guard.retain_for_process();
                }
            }
            let snapshot = registry.snapshot();
            for _ in 0..40 {
                let mut text = Vec::new();
                for _ in 0..6 {
                    let needle = &snapshot.needles[draw.below(snapshot.needles.len())].bytes;
                    let start = draw.below(4) * draw.below(needle.len()) / 3;
                    let end = match draw.below(2) {
                        0 => needle.len(),
                        _ => start + draw.below(needle.len() - start + 1),
                    };
                    text.extend_from_slice(&needle[start..end]);
                    if draw.below(2) == 0 {
                        text.push(b' ');
                    }
                }
                let mut found = Detections::new();
                let scrubbed = snapshot.scrub_bytes(&text, &mut found);
                let matches = found.entries().iter().map(|entry| entry.count).sum();
                redacted += usize::from(scrubbed.is_some());
                assert_eq!(
                    (scrubbed, matches),
                    scrub_by_searching_every_form(&snapshot, &text)
                );
                for cap in [5, 64] {
                    let length = snapshot.unsettled_suffix_len(&text, cap);
                    withheld += usize::from(length > 0);
                    assert_eq!(length, suffix_by_trying_every_form(&snapshot, &text, cap));
                }
            }
        }
        assert!(redacted > 500 && withheld > 500, "{redacted} {withheld}");
    }

    #[test]
    fn a_release_that_leaves_the_value_held_does_not_rebuild_the_snapshot() {
        let registry = local();
        let hold = || {
            registry
                .register(
                    SecretId::new("held-twice"),
                    SecretCategory::ProviderKey,
                    "test",
                    material("wJalrXUtnFEMIK7MDENGbPxRfiCY"),
                )
                .unwrap()
        };
        let first = hold();
        let second = hold();
        let before = registry.snapshot();
        drop(first);
        assert!(Arc::ptr_eq(&before, &registry.snapshot()));
        drop(second);
        assert!(registry.is_empty());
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
