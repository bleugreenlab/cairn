mod allowlist;
mod candidates;
mod classify;
mod registry;

#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

pub use allowlist::{allowlist, entry_for, parse_allowlist, AllowEntry, AllowKind};
pub use candidates::{low_cardinality_seeks, Candidate, IndexCatalog, LOW_CARDINALITY_SEEK};
pub use classify::{
    classify, explain, point_lookup, Classified, Finding, Instr, KeyForm, Listing, Object,
    PointLookup, RangeSeek, Rule, SchemaView, WideLayout,
};
pub use registry::{
    wide_row_table, AuditedTrigger, WideRowTable, AUDITED_TRIGGERS, WIDE_ROW_TABLES,
};

use crate::storage::{Caller, DbResult, TURSO_MIGRATIONS};
use crate::turso::{params, Connection};

pub const PLAN_AUDIT_LOG_ENV: &str = "CAIRN_PLAN_AUDIT_LOG";

pub const LOG_TARGET: &str = "cairn_db::plan_audit";

const MAX_VARIANTS_PER_SITE: u8 = 8;

const MAX_STATEMENTS: usize = 10_000;

const ELIGIBILITY_UNKNOWN: u8 = 0;
const ELIGIBLE: u8 = 1;
const INELIGIBLE: u8 = 2;

// WHY: matches local_db's SQL label width so findings and query logs truncate alike.
const SQL_HEAD_CHARS: usize = 80;

pub(crate) struct PlanAudit {
    seen: Mutex<Seen>,
    eligibility: AtomicU8,
    schema: Mutex<Option<Arc<SchemaView>>>,
    index_catalog: Mutex<Option<Arc<IndexCatalog>>>,
}

#[derive(Default)]
struct Seen {
    statements: FastSet<(usize, u64)>,
    per_site: FastMap<usize, u8>,
}

pub(crate) struct Sighting {
    at: Caller,
    key: (usize, u64),
    sql: String,
}

impl std::fmt::Debug for PlanAudit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PlanAudit")
    }
}

impl PlanAudit {
    pub(crate) fn new() -> Self {
        Self {
            seen: Mutex::new(Seen::default()),
            eligibility: AtomicU8::new(ELIGIBILITY_UNKNOWN),
            schema: Mutex::new(None),
            index_catalog: Mutex::new(None),
        }
    }

    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[inline]
    pub(crate) fn first_sighting(&self, at: Caller, sql: &str) -> Option<Sighting> {
        if self.eligibility.load(Ordering::Relaxed) == INELIGIBLE || !is_auditable(sql) {
            return None;
        }
        let site = std::ptr::from_ref(at) as usize;
        let key = (site, text_hash(sql));
        {
            let mut seen = self.seen();
            if seen.statements.contains(&key) || seen.statements.len() >= MAX_STATEMENTS {
                return None;
            }
            let variants = seen.per_site.entry(site).or_insert(0);
            if *variants >= MAX_VARIANTS_PER_SITE {
                return None;
            }
            *variants += 1;
            seen.statements.insert(key);
        }
        if at.file() == crate::storage::migration::RUNNER_FILE {
            return None;
        }
        Some(Sighting {
            at,
            key,
            sql: sql.to_string(),
        })
    }

    fn forget(&self, sighting: &Sighting) {
        let mut seen = self.seen();
        if seen.statements.remove(&sighting.key) {
            if let Some(variants) = seen.per_site.get_mut(&sighting.key.0) {
                *variants = variants.saturating_sub(1);
            }
        }
    }

    pub(crate) fn schema_changed(&self) {
        self.eligibility
            .store(ELIGIBILITY_UNKNOWN, Ordering::Relaxed);
        *self
            .schema
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
        *self
            .index_catalog
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }

    pub(crate) async fn run(&self, conn: &Connection, sighting: Sighting) {
        if !self.eligible(conn).await {
            self.forget(&sighting);
            return;
        }
        match self.explain_and_classify(conn, &sighting.sql).await {
            Ok(classified) => {
                let candidates = self.candidates(conn, &sighting.sql, &classified).await;
                report(&sighting, &classified, &candidates);
            }
            Err(error) => log::debug!(
                target: LOG_TARGET,
                "plan audit: {}:{} not explained: {error}",
                sighting.at.file(),
                sighting.at.line()
            ),
        }
    }

    async fn candidates(
        &self,
        conn: &Connection,
        sql: &str,
        classified: &Classified,
    ) -> Vec<Candidate> {
        if test_log().is_none() || classified.range_seeks.is_empty() {
            return Vec::new();
        }
        let cached = self
            .index_catalog
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let catalog = match cached {
            Some(catalog) => catalog,
            None => match IndexCatalog::load(conn).await {
                Ok(catalog) => {
                    let catalog = Arc::new(catalog);
                    *self
                        .index_catalog
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(catalog.clone());
                    catalog
                }
                Err(error) => {
                    log::debug!(target: LOG_TARGET, "plan audit: index catalog not read: {error}");
                    return Vec::new();
                }
            },
        };
        low_cardinality_seeks(classified, &catalog, sql)
    }

    async fn eligible(&self, conn: &Connection) -> bool {
        match self.eligibility.load(Ordering::Relaxed) {
            ELIGIBLE => return true,
            INELIGIBLE => return false,
            _ => {}
        }
        let at_head = at_a_lineage_head(conn).await.unwrap_or(false);
        self.eligibility.store(
            if at_head { ELIGIBLE } else { INELIGIBLE },
            Ordering::Relaxed,
        );
        at_head
    }

    async fn explain_and_classify(&self, conn: &Connection, sql: &str) -> DbResult<Classified> {
        let listing = explain(conn, sql).await?;
        let classified = classify(&listing, &*self.schema_view(conn, false).await?);
        if !classified.unresolved {
            return Ok(classified);
        }
        Ok(classify(&listing, &*self.schema_view(conn, true).await?))
    }

    async fn schema_view(&self, conn: &Connection, refresh: bool) -> DbResult<Arc<SchemaView>> {
        let cached = self
            .schema
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(view) = cached.filter(|_| !refresh) {
            return Ok(view);
        }
        let view = Arc::new(SchemaView::load(conn, WIDE_ROW_TABLES).await?);
        *self
            .schema
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(view.clone());
        Ok(view)
    }
}

async fn at_a_lineage_head(conn: &Connection) -> DbResult<bool> {
    let Some(private) = TURSO_MIGRATIONS.last() else {
        return Ok(false);
    };
    let mut rows = conn
        .query(
            "SELECT 1 FROM cairn_schema_migrations \
             WHERE version = ?1 AND name = ?2 LIMIT 1",
            params![private.version, private.name],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

fn is_auditable(sql: &str) -> bool {
    let head = sql.trim_start().as_bytes();
    [
        b"SELECT".as_slice(),
        b"WITH",
        b"INSERT",
        b"UPDATE",
        b"DELETE",
        b"REPLACE",
    ]
    .iter()
    .any(|keyword| {
        head.len() >= keyword.len() && head[..keyword.len()].eq_ignore_ascii_case(keyword)
    })
}

pub(crate) fn is_schema_change(sql: &str) -> bool {
    sql.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|word| {
            ["CREATE", "DROP", "ALTER"]
                .iter()
                .any(|keyword| word.eq_ignore_ascii_case(keyword))
        })
}

#[cfg(test)]
pub(crate) static REPORTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn finding_level(rule: Rule, accepted: Option<&AllowEntry>) -> log::Level {
    if rule.gating() && accepted.is_none() {
        log::Level::Warn
    } else {
        log::Level::Info
    }
}

fn report(sighting: &Sighting, classified: &Classified, candidates: &[Candidate]) {
    let sink = test_log();
    if classified.findings.is_empty() && sink.is_none() {
        return;
    }
    let (file, line) = (sighting.at.file(), sighting.at.line());
    let statement = statement_hash(&sighting.sql);
    for finding in &classified.findings {
        #[cfg(test)]
        REPORTED
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(format!("{file}:{line} {}", finding.subject()));
        let accepted = entry_for(allowlist(), file, finding.rule, &finding.table, &statement);
        let standing = accepted
            .map(|entry| format!(" (allowlisted, {})", entry.issue))
            .unwrap_or_default();
        log::log!(
            target: LOG_TARGET,
            finding_level(finding.rule, accepted),
            "plan audit: {file}:{line} {}{standing}: {}",
            finding.subject(),
            finding.excerpt.replace('\n', " | ")
        );
    }
    if let Some(log) = sink {
        append(
            log,
            &sighting_lines(sighting, &statement, classified, candidates),
        );
    }
}

fn sighting_lines(
    sighting: &Sighting,
    statement: &str,
    classified: &Classified,
    candidates: &[Candidate],
) -> String {
    let (file, line) = (sighting.at.file(), sighting.at.line());
    let mut lines = serde_json::json!({
        "kind": "seen",
        "file": file,
        "line": line,
        "statement": statement,
        "tables": classified.tables,
        "indexes": classified.indexes,
    })
    .to_string();
    lines.push('\n');
    for finding in &classified.findings {
        lines.push_str(
            &serde_json::json!({
                "kind": "finding",
                "file": file,
                "line": line,
                "statement": statement,
                "sql_head": sql_head(&sighting.sql),
                "rule": finding.rule.as_str(),
                "gating": finding.rule.gating(),
                "table": finding.table,
                "column": finding.column,
                "index": finding.index,
                "excerpt": finding.excerpt,
            })
            .to_string(),
        );
        lines.push('\n');
    }
    for candidate in candidates {
        lines.push_str(
            &serde_json::json!({
                "kind": "candidate",
                "file": file,
                "line": line,
                "statement": statement,
                "sql_head": sql_head(&sighting.sql),
                "rule": LOW_CARDINALITY_SEEK,
                "table": candidate.table,
                "index": candidate.index,
                "leading": candidate.leading,
                "column": candidate.column,
                "better_index": candidate.better_index,
            })
            .to_string(),
        );
        lines.push('\n');
    }
    lines
}

pub(crate) fn record_raw_site(at: Caller) {
    let Some(log) = test_log() else {
        return;
    };
    static RAW_SITES: OnceLock<Mutex<FastSet<usize>>> = OnceLock::new();
    let fresh = RAW_SITES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(std::ptr::from_ref(at) as usize);
    if fresh {
        let mut line =
            serde_json::json!({ "kind": "raw", "file": at.file(), "line": at.line() }).to_string();
        line.push('\n');
        append(log, &line);
    }
}

fn test_log() -> Option<&'static Path> {
    static LOG: OnceLock<Option<PathBuf>> = OnceLock::new();
    LOG.get_or_init(|| std::env::var_os(PLAN_AUDIT_LOG_ENV).map(PathBuf::from))
        .as_deref()
}

fn append(log: &Path, lines: &str) {
    use std::io::Write as _;
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)
    {
        // WHY: one write_all per sighting, so lines from parallel tests in one process
        // cannot interleave.
        let _ = file.write_all(lines.as_bytes());
    }
}

fn statement_hash(sql: &str) -> String {
    use sha2::{Digest, Sha256};
    let normalized = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    let digest = Sha256::digest(normalized.as_bytes());
    digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn sql_head(sql: &str) -> String {
    let collapsed = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.chars().take(SQL_HEAD_CHARS).collect()
}

// WHY: every statement pays for this hash, so it reads the SQL a word at a time rather
// than through SipHash. A collision skips one EXPLAIN and never reports a wrong finding.
const MIX: u64 = 0x517c_c1b7_2722_0a95;

fn mix(hash: u64, word: u64) -> u64 {
    (hash.rotate_left(5) ^ word).wrapping_mul(MIX)
}

pub(crate) fn text_hash(text: &str) -> u64 {
    let bytes = text.as_bytes();
    let mut hash = bytes.len() as u64;
    let (words, remainder) = bytes.as_chunks::<8>();
    for word in words {
        hash = mix(hash, u64::from_le_bytes(*word));
    }
    let mut tail = [0u8; 8];
    tail[..remainder.len()].copy_from_slice(remainder);
    mix(hash, u64::from_le_bytes(tail))
}

#[derive(Default)]
struct FastHasher(u64);

impl Hasher for FastHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = mix(self.0, u64::from(*byte));
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = mix(self.0, value);
    }

    fn write_usize(&mut self, value: usize) {
        self.0 = mix(self.0, value as u64);
    }
}

type FastSet<K> = HashSet<K, BuildHasherDefault<FastHasher>>;
type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<FastHasher>>;
