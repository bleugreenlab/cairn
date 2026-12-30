use super::identity::{is_class_suite, suite_display};
use super::observation::CompletionKind;
use super::ProfileContext;
use cairn_common::executor_protocol::{
    CellCommandClass, CellExecutionMeta, CellProvenance, CellSeed, CommandResourceIdentity,
    CommandStop, ExecutionWarmth,
};
use std::collections::BTreeMap;

// WHY: measured: machines of one platform agree on a cold compile's largest
// rustc within about 3%, and the heaviest suite builds from nothing about
// twice a day, so five believes a genuine shrink within about three days.
pub const PEAK_SUPERSEDED_AFTER: u32 = 5;

pub(super) const MEMORY_EVIDENCE_STALE_AFTER_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

// WHY: twice the streak, because a warm reading speaks less than a cold one;
// a busy week holds about fourteen whole compiles of the heaviest suite.
pub(super) const PEAK_AGED_AFTER_COMPILES: u32 = 10;
const CLASS_PEAK_BUCKET_MS: u64 = 60 * 60 * 1_000;
const CLASS_PEAK_HISTORY_MS: u64 = 5 * 24 * CLASS_PEAK_BUCKET_MS;
const CLASS_PEAK_MIN_SPAN_MS: u64 = 3 * 24 * CLASS_PEAK_BUCKET_MS;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompletedSource {
    pub committed_at_unix_ms: Option<u64>,
    pub began_on_the_cell: bool,
    pub representative_class_compile: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct PeakSource {
    pub(super) tree_committed_at_unix_ms: Option<u64>,
    pub(super) built_from_nothing: bool,
    pub(super) compiled: bool,
    pub(super) representative_class_compile: bool,
    pub(super) finished_at_unix_ms: u64,
    pub(super) killed: bool,
}

impl PeakSource {
    pub(super) fn of(
        metadata: &CellExecutionMeta,
        class: CellCommandClass,
        kind: CompletionKind,
        source: CompletedSource,
    ) -> Self {
        Self {
            tree_committed_at_unix_ms: source.committed_at_unix_ms,
            built_from_nothing: source.began_on_the_cell
                && built_from_nothing(metadata, class, kind),
            compiled: compiled_the_work(metadata, class, kind),
            representative_class_compile: source.representative_class_compile,
            finished_at_unix_ms: metadata.finished_at_unix_ms,
            killed: matches!(metadata.stop, Some(CommandStop::OomKilled { .. })),
        }
    }

    pub(super) fn reading(self, bytes: u64, name: Option<String>) -> PeakReading {
        PeakReading {
            bytes,
            name,
            tree_committed_at_unix_ms: self.tree_committed_at_unix_ms,
            built_from_nothing: self.built_from_nothing,
            compiled: self.compiled,
            representative_class_compile: self.representative_class_compile,
            finished_at_unix_ms: self.finished_at_unix_ms,
            killed: self.killed,
        }
    }
}

fn built_from_nothing(
    metadata: &CellExecutionMeta,
    class: CellCommandClass,
    kind: CompletionKind,
) -> bool {
    let unprepared = matches!(
        metadata.warmth,
        Some(ExecutionWarmth::Cold | ExecutionWarmth::RepositoryOnly)
    );
    let cloned = matches!(
        metadata
            .cell_origin
            .as_ref()
            .map(|origin| &origin.provenance),
        Some(CellProvenance::Seeded {
            seed: CellSeed::Clone { .. }
        })
    );
    unprepared && !cloned && compiled_the_work(metadata, class, kind)
}

fn compiled_the_work(
    metadata: &CellExecutionMeta,
    class: CellCommandClass,
    kind: CompletionKind,
) -> bool {
    let compiled_through = kind == CompletionKind::Succeeded || metadata.test_phase.is_some();
    let whole_work = !class.compiles_rust()
        || metadata
            .build_job_processes
            .is_some_and(|jobs| jobs.speaks_for_a_typical_job());
    compiled_through && whole_work
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PeakReading {
    pub(super) bytes: u64,
    pub(super) name: Option<String>,
    pub(super) tree_committed_at_unix_ms: Option<u64>,
    pub(super) built_from_nothing: bool,
    pub(super) compiled: bool,
    pub(super) representative_class_compile: bool,
    pub(super) finished_at_unix_ms: u64,
    pub(super) killed: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct PlatformPeak {
    pub(super) standing: Option<u64>,
    pub(super) standing_tree_at: Option<u64>,
    pub(super) from_nothing: u32,
    pub(super) compiled: u32,
    pub(super) since: Option<u64>,
    pub(super) lower: Option<(u64, Option<String>)>,
    pub(super) lower_tree_at: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PeakStep {
    Raised,
    Lower {
        counts: bool,
        compiled: bool,
    },
    Superseded {
        bytes: u64,
        name: Option<String>,
        tree_at: u64,
        by: Supersession,
    },
    UnsizedKill,
    Unrelated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Supersession {
    FromNothing,
    Aged,
}

impl PlatformPeak {
    pub(super) fn fold(&mut self, row: Self) {
        if row.standing > self.standing {
            self.standing = row.standing;
            self.standing_tree_at = row.standing_tree_at;
        } else if row.standing.is_some() && row.standing == self.standing {
            self.standing_tree_at = self.standing_tree_at.max(row.standing_tree_at);
        }
        self.from_nothing = self.from_nothing.saturating_add(row.from_nothing);
        self.compiled = self.compiled.saturating_add(row.compiled);
        self.since = match (self.since, row.since) {
            (Some(held), Some(since)) => Some(held.min(since)),
            (held, since) => held.or(since),
        };
        if let Some((bytes, name)) = row.lower {
            if self.lower.as_ref().is_none_or(|(held, _)| bytes > *held) {
                self.lower = Some((bytes, name));
            }
        }
        self.lower_tree_at = self.lower_tree_at.max(row.lower_tree_at);
    }

    pub(super) fn step(&self, reading: &PeakReading, policy: PeakPolicy) -> PeakStep {
        if self
            .standing
            .is_none_or(|standing| reading.bytes >= standing)
        {
            return PeakStep::Raised;
        }
        if reading.killed {
            return if reading.bytes == 0 {
                PeakStep::UnsizedKill
            } else {
                PeakStep::Lower {
                    counts: false,
                    compiled: false,
                }
            };
        }
        if matches!(policy, PeakPolicy::RollingClass { cutoff } if
            !reading.representative_class_compile || !reading.compiled
                || reading.finished_at_unix_ms < cutoff)
        {
            return PeakStep::Unrelated;
        }
        let Some(tree_at) = reading.tree_committed_at_unix_ms else {
            return PeakStep::Unrelated;
        };
        if self
            .standing_tree_at
            .is_some_and(|standing| tree_at <= standing)
        {
            return PeakStep::Unrelated;
        }
        let (streak, min_span) = match policy {
            PeakPolicy::Legacy { streak } => (streak, MEMORY_EVIDENCE_STALE_AFTER_MS),
            PeakPolicy::RollingClass { .. } => (true, CLASS_PEAK_MIN_SPAN_MS),
        };
        let from_nothing = self
            .from_nothing
            .saturating_add(u32::from(reading.built_from_nothing));
        let compiled = self.compiled.saturating_add(u32::from(reading.compiled));
        let finished = reading.finished_at_unix_ms;
        let since = match self.since {
            Some(since) if reading.compiled => Some(since.min(finished)),
            None if reading.compiled => Some(finished),
            held => held,
        };
        let by = if streak && reading.built_from_nothing && from_nothing >= PEAK_SUPERSEDED_AFTER {
            Supersession::FromNothing
        } else if reading.compiled
            && compiled >= PEAK_AGED_AFTER_COMPILES
            && from_nothing >= 1
            && since.is_some_and(|since| finished.saturating_sub(since) >= min_span)
        {
            Supersession::Aged
        } else {
            return PeakStep::Lower {
                counts: reading.built_from_nothing,
                compiled: reading.compiled,
            };
        };
        let (bytes, name) = match &self.lower {
            Some((held, name)) if *held > reading.bytes => (*held, name.clone()),
            _ => (reading.bytes, reading.name.clone()),
        };
        PeakStep::Superseded {
            bytes,
            name,
            tree_at: self.lower_tree_at.map_or(tree_at, |at| at.max(tree_at)),
            by,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum PeakPolicy {
    Legacy { streak: bool },
    RollingClass { cutoff: u64 },
}

pub(super) type ClassCompileBuckets = BTreeMap<u64, ClassCompileBucket>;

#[derive(Clone, serde::Deserialize, serde::Serialize)]
pub(super) struct ClassCompileBucket {
    pub(super) first_finished: u64,
    pub(super) cold: u32,
    pub(super) compiled: u32,
    pub(super) bytes: u64,
    pub(super) name: Option<String>,
    pub(super) tree_at: u64,
}

impl ClassCompileBucket {
    fn record(buckets: &mut ClassCompileBuckets, reading: &PeakReading) {
        let finished = reading.finished_at_unix_ms;
        let tree_at = reading.tree_committed_at_unix_ms.unwrap_or_default();
        let bucket = buckets
            .entry(finished / CLASS_PEAK_BUCKET_MS)
            .or_insert_with(|| Self {
                first_finished: finished,
                cold: 0,
                compiled: 0,
                bytes: reading.bytes,
                name: reading.name.clone(),
                tree_at,
            });
        bucket.first_finished = bucket.first_finished.min(finished);
        bucket.cold =
            (bucket.cold + u32::from(reading.built_from_nothing)).min(PEAK_SUPERSEDED_AFTER);
        bucket.compiled = (bucket.compiled + 1).min(PEAK_AGED_AFTER_COMPILES);
        if reading.bytes > bucket.bytes {
            bucket.bytes = reading.bytes;
            bucket.name.clone_from(&reading.name);
        }
        bucket.tree_at = bucket.tree_at.max(tree_at);
    }

    fn into_peak(self) -> PlatformPeak {
        PlatformPeak {
            from_nothing: self.cold,
            compiled: self.compiled,
            since: Some(self.first_finished),
            lower: Some((self.bytes, self.name)),
            lower_tree_at: Some(self.tree_at),
            ..PlatformPeak::default()
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum PeakRows<'a> {
    Suite(&'a str),
    Identity(&'a CommandResourceIdentity),
}

impl PeakRows<'_> {
    fn table(self) -> &'static str {
        match self {
            Self::Suite(_) => "suite_memory_evidence",
            Self::Identity(_) => "command_resource_profiles",
        }
    }

    fn standing(self) -> &'static str {
        match self {
            Self::Suite(_) => "upper_process_peak_bytes",
            Self::Identity(_) => {
                "CASE WHEN oom_victim_rss_bytes > COALESCE(upper_process_peak_bytes, 0)
                      THEN oom_victim_rss_bytes ELSE upper_process_peak_bytes END"
            }
        }
    }

    fn platform(self, context: &ProfileContext) -> (&'static str, Vec<cairn_db::turso::Value>) {
        use cairn_db::turso::Value;
        let platform = [
            Value::Text(context.os.clone()),
            Value::Text(context.arch.clone()),
        ];
        match self {
            Self::Suite(key) => (
                "suite_key=?1 AND os=?2 AND arch=?3",
                [Value::Text(key.to_string())]
                    .into_iter()
                    .chain(platform)
                    .collect(),
            ),
            Self::Identity(identity) => (
                "command_identity=?1 AND os=?2 AND arch=?3 AND identity_version=?4",
                [Value::Text(identity.key.clone())]
                    .into_iter()
                    .chain(platform)
                    .chain([Value::Integer(i64::from(identity.version))])
                    .collect(),
            ),
        }
    }

    fn here(self, context: &ProfileContext) -> (String, Vec<cairn_db::turso::Value>) {
        use cairn_db::turso::Value;
        let (platform, mut values) = self.platform(context);
        let next = values.len() + 1;
        values.push(Value::Text(context.executor_class.clone()));
        let here = match self {
            Self::Suite(_) => format!("{platform} AND executor_class=?{next}"),
            Self::Identity(_) => {
                values.push(Value::Text(context.toolchain_fingerprint.clone()));
                format!(
                    "{platform} AND executor_class=?{next} AND toolchain_fingerprint=?{}",
                    next + 1
                )
            }
        };
        (here, values)
    }

    fn describe(self) -> String {
        match self {
            Self::Suite(key) => format!("suite {}", suite_display(key)),
            Self::Identity(identity) => format!("command {}", identity.key),
        }
    }

    fn rolls_class_history(self) -> bool {
        let Self::Suite(key) = self else { return false };
        matches!(
            key.split_once('/').map_or(key, |(_, suite)| suite),
            "class:cargoClippy" | "class:cargoTest"
        )
    }

    fn streak_applies(self) -> bool {
        match self {
            Self::Suite(key) => !is_class_suite(key),
            Self::Identity(_) => true,
        }
    }
}

pub(super) async fn fold_process_peak(
    conn: &cairn_core_base::storage::TrackedConnection,
    rows: PeakRows<'_>,
    context: &ProfileContext,
    reading: &PeakReading,
) -> cairn_core_base::storage::DbResult<PeakStep> {
    use cairn_db::turso::Value;
    let table = rows.table();
    let standing = rows.standing();
    let (platform, platform_values) = rows.platform(context);
    let mut held = PlatformPeak::default();
    let rolls_class_history = rows.rolls_class_history();
    let mut class_history = Vec::new();
    let mut here_buckets = ClassCompileBuckets::new();
    let mut latest = reading.finished_at_unix_ms;
    let bucket_columns = if rolls_class_history {
        ", lower_compile_buckets_json, updated_at_unix_ms, executor_class"
    } else {
        ""
    };
    {
        let mut found = conn
            .query(
                format!(
                    "SELECT {standing}, peak_tree_committed_at_unix_ms,
                            lower_from_nothing, lower_process_peak_bytes,
                            lower_process_peak_name, lower_tree_committed_at_unix_ms,
                            lower_compiled, lower_since_unix_ms{bucket_columns}
                     FROM {table} WHERE {platform}"
                ),
                platform_values.clone(),
            )
            .await?;
        let unsigned = |value: Option<i64>| value.map(|value| value.max(0) as u64);
        let count = |value: i64| u32::try_from(value.max(0)).unwrap_or(u32::MAX);
        while let Some(row) = found.next().await? {
            held.fold(PlatformPeak {
                standing: unsigned(row.get::<Option<i64>>(0)?),
                standing_tree_at: unsigned(row.get::<Option<i64>>(1)?),
                from_nothing: count(row.get::<i64>(2)?),
                lower: unsigned(row.get::<Option<i64>>(3)?)
                    .map(|bytes| (bytes, row.get::<Option<String>>(4).ok().flatten())),
                lower_tree_at: unsigned(row.get::<Option<i64>>(5)?),
                compiled: count(row.get::<i64>(6)?),
                since: unsigned(row.get::<Option<i64>>(7)?),
            });
            if rolls_class_history {
                latest = latest.max(row.get::<i64>(9)?.max(0) as u64);
                if let Some(encoded) = row.get::<Option<String>>(8)? {
                    let buckets =
                        serde_json::from_str::<ClassCompileBuckets>(&encoded).unwrap_or_default();
                    if row.get::<String>(10)? == context.executor_class {
                        here_buckets = buckets;
                    } else {
                        class_history.push(buckets);
                    }
                }
            }
        }
    }
    let policy = if rolls_class_history {
        let cutoff = latest.saturating_sub(CLASS_PEAK_HISTORY_MS);
        // WHY: drop a straddling bucket as a unit rather than letting its expired maximum into the cohort.
        here_buckets.retain(|_, bucket| bucket.first_finished >= cutoff);
        for bucket in class_history
            .iter()
            .flat_map(|buckets| buckets.values())
            .chain(here_buckets.values())
            .filter(|bucket| bucket.first_finished >= cutoff)
        {
            held.fold(bucket.clone().into_peak());
        }
        PeakPolicy::RollingClass { cutoff }
    } else {
        PeakPolicy::Legacy {
            streak: rows.streak_applies(),
        }
    };
    let step = held.step(reading, policy);
    let (here, here_values) = rows.here(context);
    let at = |values: &Vec<Value>, offset: usize| values.len() + offset;
    let (reset_buckets, has_buckets) = if rolls_class_history {
        (
            ", lower_compile_buckets_json = NULL",
            " OR lower_compile_buckets_json IS NOT NULL",
        )
    } else {
        ("", "")
    };
    let restart = format!(
        "UPDATE {table} SET lower_from_nothing = 0, lower_process_peak_bytes = NULL,
             lower_process_peak_name = NULL, lower_tree_committed_at_unix_ms = NULL,
             lower_compiled = 0, lower_since_unix_ms = NULL{reset_buckets}
         WHERE {platform} AND (lower_from_nothing > 0 OR lower_process_peak_bytes IS NOT NULL
             OR lower_compiled > 0 OR lower_since_unix_ms IS NOT NULL{has_buckets})"
    );
    let stand_on = |tree_at: u64| {
        let mut values = here_values.clone();
        let sql = format!(
            "UPDATE {table} SET peak_tree_committed_at_unix_ms =
                 MAX(COALESCE(peak_tree_committed_at_unix_ms, 0), ?{})
             WHERE {here}",
            at(&values, 1)
        );
        values.push(Value::Integer(tree_at as i64));
        (sql, values)
    };
    match &step {
        PeakStep::Raised | PeakStep::UnsizedKill => {
            conn.execute(restart.as_str(), platform_values.clone())
                .await?;
            if let Some(tree_at) = reading
                .tree_committed_at_unix_ms
                .filter(|_| matches!(step, PeakStep::Raised))
            {
                let (sql, values) = stand_on(tree_at);
                conn.execute(sql.as_str(), values).await?;
            }
        }
        PeakStep::Lower { .. } if rolls_class_history && !reading.killed => {
            ClassCompileBucket::record(&mut here_buckets, reading);
            let mut values = here_values.clone();
            let sql = format!(
                "UPDATE {table} SET lower_compile_buckets_json = ?{} WHERE {here}",
                at(&values, 1)
            );
            values.push(Value::Text(
                serde_json::to_string(&here_buckets).expect("compile buckets serialize"),
            ));
            conn.execute(sql.as_str(), values).await?;
        }
        PeakStep::Lower { counts, compiled } => {
            let mut values = here_values.clone();
            let (counted, bytes, name, tree, whole, finished) = (
                at(&values, 1),
                at(&values, 2),
                at(&values, 3),
                at(&values, 4),
                at(&values, 5),
                at(&values, 6),
            );
            let sql = format!(
                "UPDATE {table} SET
                     lower_from_nothing = lower_from_nothing + ?{counted},
                     lower_process_peak_name = CASE
                         WHEN lower_process_peak_bytes IS NULL OR ?{bytes} > lower_process_peak_bytes
                         THEN ?{name} ELSE lower_process_peak_name END,
                     lower_process_peak_bytes = MAX(COALESCE(lower_process_peak_bytes, 0), ?{bytes}),
                     lower_tree_committed_at_unix_ms =
                         MAX(COALESCE(lower_tree_committed_at_unix_ms, 0), ?{tree}),
                     lower_compiled = lower_compiled + ?{whole},
                     lower_since_unix_ms = CASE WHEN ?{whole} = 1
                         THEN MIN(COALESCE(lower_since_unix_ms, ?{finished}), ?{finished})
                         ELSE lower_since_unix_ms END
                 WHERE {here}"
            );
            values.extend([
                Value::Integer(i64::from(*counts)),
                Value::Integer(reading.bytes as i64),
                reading.name.clone().map_or(Value::Null, Value::Text),
                Value::Integer(reading.tree_committed_at_unix_ms.unwrap_or(0) as i64),
                Value::Integer(i64::from(*compiled)),
                Value::Integer(reading.finished_at_unix_ms as i64),
            ]);
            conn.execute(sql.as_str(), values).await?;
        }
        PeakStep::Superseded {
            bytes,
            name,
            tree_at,
            by,
        } => {
            let mut values = here_values.clone();
            let (to, named, tree) = (at(&values, 1), at(&values, 2), at(&values, 3));
            let sql = format!(
                "UPDATE {table} SET upper_process_peak_bytes = ?{to},
                     process_peak_name = COALESCE(?{named}, process_peak_name),
                     peak_tree_committed_at_unix_ms = ?{tree}
                 WHERE ({platform} AND upper_process_peak_bytes >= ?{to}) OR ({here})"
            );
            values.extend([
                Value::Integer(*bytes as i64),
                name.clone().map_or(Value::Null, Value::Text),
                Value::Integer(*tree_at as i64),
            ]);
            conn.execute(sql.as_str(), values).await?;
            if let PeakRows::Identity(_) = rows {
                conn.execute(
                    format!(
                        "UPDATE {table} SET oom_victim_rss_bytes = NULL,
                             oom_killed_at_unix_ms = NULL, oom_event_json = NULL
                         WHERE {platform} AND oom_victim_rss_bytes IS NOT NULL"
                    )
                    .as_str(),
                    platform_values.clone(),
                )
                .await?;
            }
            conn.execute(restart.as_str(), platform_values.clone())
                .await?;
            tracing::info!(
                scope = %rows.describe(),
                platform = %format!("{} {}", context.os, context.arch),
                from_bytes = held.standing.unwrap_or(0),
                to_bytes = *bytes,
                by = ?by,
                "largest process superseded"
            );
        }
        PeakStep::Unrelated => {}
    }
    Ok(step)
}

pub async fn source_committed_at(store: Option<&std::path::Path>, commit: &str) -> Option<u64> {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};
    static DATED: LazyLock<Mutex<HashMap<String, u64>>> = LazyLock::new(Default::default);
    const MOST_REMEMBERED: usize = 4_096;
    let store = store?;
    let commit = commit.trim();
    if commit.is_empty() {
        return None;
    }
    let remembered = DATED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(commit)
        .copied();
    if remembered.is_some() {
        return remembered;
    }
    let stamp = cairn_vcs::commit_stamp(store, commit, None).await.ok()?;
    let at = u64::try_from(stamp.committed_at)
        .ok()?
        .saturating_mul(1_000);
    let mut dated = DATED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if dated.len() >= MOST_REMEMBERED {
        dated.clear();
    }
    dated.insert(commit.to_string(), at);
    Some(at)
}
