use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use super::migrations::TURSO_MIGRATIONS;
use super::reclaim::normalized_sql;
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

#[derive(Debug, PartialEq, Eq)]
enum IntegrityStatus {
    Ok,
    IndexDrift(Vec<String>),
    Corrupt(Vec<String>),
}

const INDEX_DRIFT_PREFIX: &str = "wrong # of entries in index ";

fn classify_integrity(rows: Vec<String>) -> IntegrityStatus {
    if rows.len() == 1 && rows[0] == "ok" {
        return IntegrityStatus::Ok;
    }

    let mut drifted = Vec::new();
    for msg in &rows {
        match msg.strip_prefix(INDEX_DRIFT_PREFIX) {
            Some(name) if !name.is_empty() => drifted.push(name.to_string()),
            _ => return IntegrityStatus::Corrupt(rows),
        }
    }

    IntegrityStatus::IndexDrift(drifted)
}

async fn read_integrity_check(conn: &TrackedConnection) -> DbResult<IntegrityStatus> {
    let mut rows = conn.query("PRAGMA integrity_check", ()).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(row.text(0)?);
    }

    if out.is_empty() {
        return Err(DbError::Row("integrity_check returned no rows".to_string()));
    }

    Ok(classify_integrity(out))
}

async fn rebuild_indexes(conn: &TrackedConnection, names: &[String]) -> DbResult<()> {
    for name in names {
        let mut rows = conn
            .query(
                "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?1",
                (name.as_str(),),
            )
            .await?;
        let ddl = match rows.next().await? {
            Some(row) => row.opt_text(0)?,
            None => None,
        };
        drop(rows);

        let Some(ddl) = ddl else {
            return Err(DbError::Migration(format!(
                "cannot rebuild index {name}: no recorded CREATE INDEX DDL (auto-index or missing)"
            )));
        };

        conn.execute(
            &format!("DROP INDEX IF EXISTS \"{}\"", name.replace('"', "\"\"")),
            (),
        )
        .await?;
        conn.execute_batch(&ddl).await?;
    }

    Ok(())
}

const INTEGRITY_SWEEP_INTERVAL_SECS: i64 = 7 * 24 * 60 * 60;

#[derive(Debug, PartialEq, Eq)]
pub enum IntegritySweepOutcome {
    Skipped,
    Clean,
    Repaired(Vec<String>),
    Unrepaired(Vec<String>),
    Corrupt(Vec<String>),
    SchemaDrift(Vec<String>),
}

pub async fn run_integrity_sweep(db: &LocalDb) -> DbResult<IntegritySweepOutcome> {
    if !integrity_sweep_due(db).await? {
        return Ok(IntegritySweepOutcome::Skipped);
    }

    let schema = match schema_object_drift(db, TURSO_MIGRATIONS).await {
        Ok(findings) => findings,
        Err(error) => {
            log::warn!("integrity sweep: could not compare schema objects: {error}");
            Vec::new()
        }
    };

    let conn = db
        .connect_maintenance(super::local_db::MaintenanceRead::IntegritySweep)
        .await?;
    let outcome = match read_integrity_check(&conn).await? {
        IntegrityStatus::Ok => {
            log::info!("integrity sweep: database verified clean");
            IntegritySweepOutcome::Clean
        }
        IntegrityStatus::IndexDrift(names) => {
            log::warn!("integrity sweep: index-entry drift on {names:?}; rebuilding those indexes");
            match rebuild_indexes(&conn, &names).await {
                Ok(()) => match read_integrity_check(&conn).await? {
                    IntegrityStatus::Ok => {
                        log::info!("integrity sweep: index rebuild cleared drift on {names:?}");
                        IntegritySweepOutcome::Repaired(names)
                    }
                    other => {
                        log::error!(
                            "integrity sweep: integrity_check still failing after index rebuild: {other:?}"
                        );
                        IntegritySweepOutcome::Unrepaired(names)
                    }
                },
                Err(error) => {
                    log::error!("integrity sweep: cannot rebuild {names:?}: {error}");
                    IntegritySweepOutcome::Unrepaired(names)
                }
            }
        }
        IntegrityStatus::Corrupt(msgs) => {
            log::error!(
                "integrity sweep: non-index-drift corruption found: {}",
                msgs.join("; ")
            );
            IntegritySweepOutcome::Corrupt(msgs)
        }
    };
    drop(conn);
    let outcome = if schema.is_empty() {
        outcome
    } else {
        log::error!(
            "integrity sweep: schema objects differ from what the migration chain creates: {}",
            schema.join("; ")
        );
        match outcome {
            IntegritySweepOutcome::Clean => IntegritySweepOutcome::SchemaDrift(schema),
            other => other,
        }
    };

    record_integrity_sweep(db).await?;
    Ok(outcome)
}

pub async fn integrity_sweep_due(db: &LocalDb) -> DbResult<bool> {
    db.query_one(
        "SELECT last_swept_at IS NULL OR last_swept_at <= unixepoch() - ?1
         FROM integrity_sweep_state WHERE id = 1",
        (INTEGRITY_SWEEP_INTERVAL_SECS,),
        |row| Ok(row.i64(0)? != 0),
    )
    .await
}

pub async fn integrity_sweep_since_last(db: &LocalDb) -> DbResult<Option<std::time::Duration>> {
    db.query_one(
        "SELECT unixepoch() - last_swept_at FROM integrity_sweep_state WHERE id = 1",
        (),
        |row| {
            Ok(row
                .opt_i64(0)?
                .map(|secs| std::time::Duration::from_secs(secs.max(0) as u64)))
        },
    )
    .await
}

async fn record_integrity_sweep(db: &LocalDb) -> DbResult<()> {
    db.execute(
        "UPDATE integrity_sweep_state SET last_swept_at = unixepoch() WHERE id = 1",
        (),
    )
    .await
    .map(|_| ())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SchemaObject {
    kind: String,
    name: String,
    sql: String,
}

async fn schema_objects(db: &LocalDb) -> DbResult<Vec<SchemaObject>> {
    db.query_all(
        "SELECT type, name, sql FROM sqlite_master \
         WHERE type IN ('trigger', 'view', 'index') AND sql IS NOT NULL ORDER BY rowid",
        (),
        |row| {
            Ok(SchemaObject {
                kind: row.text(0)?,
                name: row.text(1)?,
                sql: row.text(2)?,
            })
        },
    )
    .await
}

async fn expected_schema_objects(lineage: &[Migration]) -> DbResult<Vec<SchemaObject>> {
    let scratch = tempfile::tempdir()?;
    let db = LocalDb::open_scratch(scratch.path().join("expected-schema.db")).await?;
    MigrationRunner::new(lineage.to_vec()).run(&db).await?;
    schema_objects(&db).await
}

async fn schema_object_drift(db: &LocalDb, lineage: &[Migration]) -> DbResult<Vec<String>> {
    let store = schema_objects(db).await?;
    let at_head = match lineage.last() {
        Some(head) => db
            .query_opt(
                "SELECT 1 FROM cairn_schema_migrations WHERE version = ?1 AND name = ?2",
                (head.version, head.name),
                |row| row.i64(0),
            )
            .await?
            .is_some(),
        None => false,
    };
    if !at_head {
        log::info!(
            "integrity sweep: schema text not compared: the migration ledger is not at the chain's head"
        );
        return Ok(schema_object_findings(&store, None));
    }
    let expected = expected_schema_objects(lineage).await?;
    Ok(schema_object_findings(&store, Some(&expected)))
}

fn schema_object_findings(
    store: &[SchemaObject],
    expected: Option<&[SchemaObject]>,
) -> Vec<String> {
    let mut recorded: BTreeMap<(&str, &str), Vec<&str>> = BTreeMap::new();
    for object in store {
        recorded
            .entry((&object.kind, &object.name))
            .or_default()
            .push(&object.sql);
    }
    let mut findings: Vec<String> = recorded
        .iter()
        .filter(|(_, copies)| copies.len() > 1)
        .map(|((kind, name), copies)| {
            format!(
                "{kind} {name} is recorded {} times in sqlite_master",
                copies.len()
            )
        })
        .collect();
    let Some(expected) = expected else {
        return findings;
    };
    let expected: BTreeMap<(&str, &str), &str> = expected
        .iter()
        .map(|object| {
            (
                (object.kind.as_str(), object.name.as_str()),
                object.sql.as_str(),
            )
        })
        .collect();
    for ((kind, name), copies) in &recorded {
        let Some(want) = expected.get(&(*kind, *name)) else {
            findings.push(format!(
                "{kind} {name} is in this database but no migration creates it"
            ));
            continue;
        };
        let distinct: BTreeSet<&str> = copies.iter().copied().collect();
        for sql in distinct {
            if normalized_sql(sql) != normalized_sql(want) {
                findings.push(format!(
                    "{kind} {name} is stale: this database has {sql:?} where the migration chain creates {want:?}"
                ));
            }
        }
    }
    for (kind, name) in expected.keys() {
        if !recorded.contains_key(&(*kind, *name)) {
            findings.push(format!(
                "{kind} {name} is missing: the migration chain creates it"
            ));
        }
    }
    findings
}

fn dropped_schema_objects(sql: &str) -> Vec<(&'static str, String)> {
    let words: Vec<&str> = sql.split_whitespace().collect();
    let mut dropped = Vec::new();
    for (at, word) in words.iter().enumerate() {
        if !word.eq_ignore_ascii_case("drop") {
            continue;
        }
        let Some(kind) = words.get(at + 1).and_then(|next| {
            ["trigger", "view", "index"]
                .into_iter()
                .find(|kind| next.eq_ignore_ascii_case(kind))
        }) else {
            continue;
        };
        let mut name_at = at + 2;
        if words
            .get(name_at)
            .is_some_and(|w| w.eq_ignore_ascii_case("if"))
            && words
                .get(name_at + 1)
                .is_some_and(|w| w.eq_ignore_ascii_case("exists"))
        {
            name_at += 2;
        }
        let Some(raw) = words.get(name_at) else {
            continue;
        };
        let qualified = raw.trim_end_matches(';');
        let name = qualified
            .rsplit('.')
            .next()
            .unwrap_or(qualified)
            .trim_matches(|c| matches!(c, '"' | '`' | '[' | ']'));
        if !name.is_empty() {
            dropped.push((kind, name.to_string()));
        }
    }
    dropped
}

// WHY: Turso before a999ec53e could skip a dropped trigger's row at checkpoint
// (turso#9284), so a store folded by such an engine can list one twice and then refuse
// the next migration that recreates it. Triggers only: the engine refuses to open a store
// that lists a view twice, and a duplicated table or index row owns B-tree pages.
async fn repair_duplicated_triggers(db: &LocalDb) -> DbResult<Vec<String>> {
    let duplicated = db
        .query_all(
            "SELECT name FROM sqlite_schema WHERE type = 'trigger' \
             GROUP BY name HAVING count(*) > 1",
            (),
            |row| row.text(0),
        )
        .await?;
    if duplicated.is_empty() {
        return Ok(Vec::new());
    }
    db.exclusive(|conn| {
        let duplicated = duplicated.clone();
        Box::pin(async move {
            let mut repaired = Vec::with_capacity(duplicated.len());
            for name in &duplicated {
                let copies = recorded_triggers(conn, name).await?;
                let Some(newest) = copies.last() else {
                    continue;
                };
                let drop = format!("DROP TRIGGER \"{}\"", name.replace('"', "\"\""));
                while !recorded_triggers(conn, name).await?.is_empty() {
                    conn.execute_batch(&drop).await?;
                }
                conn.execute_batch(newest).await?;
                repaired.push(format!("{name} ({} rows)", copies.len()));
            }
            Ok(repaired)
        })
    })
    .await
}

async fn recorded_triggers(conn: &TrackedConnection, name: &str) -> DbResult<Vec<String>> {
    let mut rows = conn
        .query(
            "SELECT sql FROM sqlite_schema WHERE type = 'trigger' AND name = ?1 ORDER BY rowid",
            (name,),
        )
        .await?;
    let mut copies = Vec::new();
    while let Some(row) = rows.next().await? {
        copies.push(row.text(0)?);
    }
    Ok(copies)
}

async fn refuse_duplicated_drops(conn: &TrackedConnection, sql: &str) -> DbResult<()> {
    let mut duplicated = Vec::new();
    for (kind, name) in dropped_schema_objects(sql) {
        let mut rows = conn
            .query(
                "SELECT count(*) FROM sqlite_schema WHERE type = ?1 AND name = ?2",
                (kind, name.as_str()),
            )
            .await?;
        let copies = match rows.next().await? {
            Some(row) => row.i64(0)?,
            None => 0,
        };
        drop(rows);
        if copies > 1 {
            duplicated.push(format!("{kind} {name} ({copies} rows)"));
        }
    }
    if duplicated.is_empty() {
        return Ok(());
    }
    Err(DbError::Migration(format!(
        "it drops and recreates {}, which this database already recorded more than once in \
         sqlite_schema; a drop removes one row, so the old definition would survive the \
         migration. See docs/database.md, \"Adding a Migration\"",
        duplicated.join(", ")
    )))
}

pub async fn repair_index_entry_drift(db: &LocalDb) -> DbResult<Vec<String>> {
    let conn = db.connect().await?;
    match read_integrity_check(&conn).await? {
        IntegrityStatus::Ok => Ok(Vec::new()),
        IntegrityStatus::IndexDrift(names) => {
            rebuild_indexes(&conn, &names).await?;
            match read_integrity_check(&conn).await? {
                IntegrityStatus::Ok => Ok(names),
                other => Err(DbError::Migration(format!(
                    "integrity_check still failing after index rebuild: {other:?}"
                ))),
            }
        }
        IntegrityStatus::Corrupt(msgs) => Err(DbError::Migration(format!(
            "integrity_check found non-index-drift corruption: {}",
            msgs.join("; ")
        ))),
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum RebuildCheck {
    Conserved(&'static str),
    Reshaped(&'static str),
}

impl RebuildCheck {
    const fn table(self) -> &'static str {
        match self {
            Self::Conserved(table) | Self::Reshaped(table) => table,
        }
    }
}

async fn count_rows(conn: &TrackedConnection, table: &str) -> DbResult<i64> {
    let sql = format!("SELECT COUNT(*) FROM \"{}\"", table.replace('"', "\"\""));
    let mut rows = conn.query(&sql, ()).await?;
    rows.next()
        .await?
        .ok_or_else(|| DbError::Row(format!("no count row for {table}")))?
        .i64(0)
}

const VERSION_DIGITS: usize = 4;

pub(crate) const fn version_from_stem(stem: &'static str) -> &'static str {
    split_stem(stem).0
}

pub(crate) const fn name_from_stem(stem: &'static str) -> &'static str {
    split_stem(stem).1
}

const fn split_stem(stem: &'static str) -> (&'static str, &'static str) {
    let bytes = stem.as_bytes();
    if is_provisional_bytes(bytes) {
        let separator = if bytes.len() > 4 && bytes[4] == b'_' {
            4
        } else {
            assert!(
                bytes.len() > 5 && bytes[4].is_ascii_digit() && bytes[5] == b'_',
                "a provisional migration stem is NEXT_name or NEXT<k>_name, for example NEXT_wake_schedules"
            );
            5
        };
        assert!(
            bytes.len() > separator + 1,
            "a provisional migration stem must name the migration, for example NEXT_wake_schedules"
        );
        let (_, name) = bytes.split_at(separator + 1);
        return (stem, as_str(name));
    }
    assert!(
        bytes.len() > VERSION_DIGITS + 1,
        "migration stem must be NNNN_name, for example 0205_wake_schedules"
    );
    assert!(
        bytes[VERSION_DIGITS] == b'_',
        "migration stem must separate version from name with '_', for example 0205_wake_schedules"
    );

    let mut digit = 0;
    while digit < VERSION_DIGITS {
        assert!(
            bytes[digit].is_ascii_digit(),
            "migration stem must open with a four-digit version, for example 0205_wake_schedules"
        );
        digit += 1;
    }

    let (version, rest) = bytes.split_at(VERSION_DIGITS);
    let (_, name) = rest.split_at(1);
    (as_str(version), as_str(name))
}

const fn is_provisional_bytes(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && bytes[0] == b'N' && bytes[1] == b'E' && bytes[2] == b'X' && bytes[3] == b'T'
}

pub(crate) fn is_provisional_version(version: &str) -> bool {
    is_provisional_bytes(version.as_bytes())
}

const fn as_str(bytes: &'static [u8]) -> &'static str {
    match std::str::from_utf8(bytes) {
        Ok(text) => text,
        Err(_) => panic!("migration stem must be valid UTF-8"),
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Migration {
    pub(crate) version: &'static str,
    pub(crate) name: &'static str,
    sql: &'static str,
    fk_off: bool,
    verify: &'static [RebuildCheck],
}

impl Migration {
    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn sql(&self) -> &'static str {
        self.sql
    }

    pub const fn version(&self) -> &'static str {
        self.version
    }

    pub const fn new(version: &'static str, name: &'static str, sql: &'static str) -> Self {
        Self {
            version,
            name,
            sql,
            fk_off: false,
            verify: &[],
        }
    }

    pub(crate) const fn rebuild_fk_off(
        version: &'static str,
        name: &'static str,
        sql: &'static str,
        verify: &'static [RebuildCheck],
    ) -> Self {
        Self {
            version,
            name,
            sql,
            fk_off: true,
            verify,
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub(crate) fn chain_fingerprint(migrations: &[Migration]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for migration in migrations {
        for part in [migration.version, migration.name, migration.sql] {
            hasher.update((part.len() as u64).to_le_bytes());
            hasher.update(part.as_bytes());
        }
        hasher.update([u8::from(migration.fk_off)]);
    }
    format!("{:x}", hasher.finalize())
}

pub(crate) const RUNNER_FILE: &str = file!();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationStep<'a> {
    pub label: &'a str,
    pub position: usize,
    pub of: usize,
}

enum Planned<'a> {
    Adopt {
        provisional_version: String,
        migration: &'a Migration,
    },
    Apply(&'a Migration),
}

#[derive(Debug, Clone)]
pub struct MigrationRunner {
    migrations: Vec<Migration>,
}

impl MigrationRunner {
    pub fn new(migrations: impl Into<Vec<Migration>>) -> Self {
        Self {
            migrations: migrations.into(),
        }
    }

    pub async fn run(&self, db: &LocalDb) -> DbResult<Vec<String>> {
        self.run_observed(db, |_| {}).await
    }

    pub async fn pending(&self, db: &LocalDb) -> DbResult<Vec<String>> {
        let (recorded, provisional) = self.applied_versions(db).await?;
        Ok(self
            .plan(recorded, provisional)
            .into_iter()
            .filter_map(|step| match step {
                Planned::Apply(migration) => {
                    Some(format!("{}_{}", migration.version, migration.name))
                }
                Planned::Adopt { .. } => None,
            })
            .collect())
    }

    pub async fn run_observed<F>(&self, db: &LocalDb, mut observe: F) -> DbResult<Vec<String>>
    where
        F: FnMut(MigrationStep<'_>) + Send,
    {
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS cairn_schema_migrations (
                version TEXT PRIMARY KEY NOT NULL,
                name TEXT NOT NULL,
                applied_at INTEGER NOT NULL
            )",
        )
        .await?;

        match repair_duplicated_triggers(db).await {
            Ok(repaired) if repaired.is_empty() => {}
            Ok(repaired) => log::warn!(
                "trigger repair: recreated from the newest row: {}",
                repaired.join(", ")
            ),
            Err(error) => log::error!("trigger repair: duplicated rows left in place: {error}"),
        }

        let (recorded, provisional) = self.applied_versions(db).await?;
        let plan = self.plan(recorded, provisional);
        let of = plan
            .iter()
            .filter(|step| matches!(step, Planned::Apply(_)))
            .count();

        let mut applied = Vec::new();
        for step in plan {
            match step {
                Planned::Adopt {
                    provisional_version,
                    migration,
                } => self.adopt(db, &provisional_version, migration).await?,
                Planned::Apply(migration) => {
                    let label = format!("{}_{}", migration.version, migration.name);
                    observe(MigrationStep {
                        label: &label,
                        position: applied.len() + 1,
                        of,
                    });
                    if migration.fk_off {
                        self.run_fk_off(db, migration).await?;
                    } else {
                        self.run_standard(db, migration).await?;
                    }
                    applied.push(label);
                }
            }
        }

        db.plan_audit().schema_changed();
        db.initialize_history_capability().await?;
        Ok(applied)
    }

    fn plan(
        &self,
        mut recorded: HashSet<String>,
        mut provisional: HashMap<String, String>,
    ) -> Vec<Planned<'_>> {
        let mut plan = Vec::new();
        for migration in &self.migrations {
            if recorded.contains(migration.version) {
                continue;
            }
            if !is_provisional_version(migration.version) {
                if let Some(provisional_version) = provisional.remove(migration.name) {
                    recorded.remove(&provisional_version);
                    recorded.insert(migration.version.to_string());
                    plan.push(Planned::Adopt {
                        provisional_version,
                        migration,
                    });
                    continue;
                }
            }
            recorded.insert(migration.version.to_string());
            plan.push(Planned::Apply(migration));
        }
        plan
    }

    async fn run_standard(&self, db: &LocalDb, migration: &Migration) -> DbResult<()> {
        let version = migration.version.to_string();
        let name = migration.name.to_string();
        let sql = migration.sql;
        let db_path = db.path().display().to_string();
        db.exclusive(|conn| {
            let version = version.clone();
            let name = name.clone();
            Box::pin(async move {
                conn.execute_batch(sql).await?;
                refuse_duplicated_drops(conn, sql).await?;
                if name == "cut_resume_ledger" {
                    super::cut_resume_ledger::backfill(conn).await?;
                }
                conn.execute(
                    "INSERT INTO cairn_schema_migrations(version, name, applied_at)
                     VALUES (?1, ?2, unixepoch())",
                    (version.as_str(), name.as_str()),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| {
            if migration.version == "0191"
                && error.to_string().contains("UNIQUE constraint failed")
            {
                return DbError::Migration(format!(
                    "Migration 0191 refused for database {db_path}: two or more projects' keys differ only by letter case, and project keys are canonically lowercase. Cairn will not merge or silently skip them. List them: SELECT id, key, name, repo_path FROM projects WHERE lower(key) IN (SELECT lower(key) FROM projects GROUP BY lower(key) HAVING COUNT(*) > 1); Resolve by giving one project a distinct key, updating both rows together: UPDATE projects SET key = '<new-key>' WHERE id = '<id>'; UPDATE project_routes SET project_key = '<new-key>' WHERE project_key = '<old-key>'; then restart. Renaming a key does not rewrite prose or links that already reference the old one."
                ));
            }
            DbError::Migration(format!(
                "{}_{} failed: {}",
                migration.version, migration.name, error
            ))
        })
    }

    async fn run_fk_off(&self, db: &LocalDb, migration: &Migration) -> DbResult<()> {
        let label = format!("{}_{}", migration.version, migration.name);
        let conn = db.connect().await?;
        conn.execute("PRAGMA foreign_keys = OFF", ())
            .await
            .map_err(|e| {
                DbError::Migration(format!("{label} failed to disable foreign keys: {e}"))
            })?;

        let outcome: DbResult<()> = async {
            conn.execute("BEGIN", ()).await?;

            let mut before = Vec::with_capacity(migration.verify.len());
            for check in migration.verify {
                before.push(count_rows(&conn, check.table()).await?);
            }

            conn.execute_batch(migration.sql).await?;
            refuse_duplicated_drops(&conn, migration.sql).await?;

            for (check, before) in migration.verify.iter().zip(before) {
                let table = check.table();
                let after = count_rows(&conn, table).await?;
                match check {
                    RebuildCheck::Conserved(_) if after != before => {
                        return Err(DbError::Migration(format!(
                            "{label} rebuild of {table} changed row count: {before} before, {after} after"
                        )));
                    }
                    _ => log::info!("{label}: {table} rebuilt, {before} -> {after} rows"),
                }
            }

            conn.execute(
                "INSERT INTO cairn_schema_migrations(version, name, applied_at)
                 VALUES (?1, ?2, unixepoch())",
                (migration.version, migration.name),
            )
            .await?;
            conn.execute("COMMIT", ()).await?;
            Ok(())
        }
        .await;

        match outcome {
            Ok(()) => {
                conn.execute("PRAGMA foreign_keys = ON", ())
                    .await
                    .map_err(|e| {
                        DbError::Migration(format!("{label} failed to re-enable foreign keys: {e}"))
                    })?;
                Ok(())
            }
            Err(error) => {
                let _ = conn.execute("ROLLBACK", ()).await;
                let _ = conn.execute("PRAGMA foreign_keys = ON", ()).await;
                Err(match error {
                    DbError::Migration(_) => error,
                    other => DbError::Migration(format!("{label} failed: {other}")),
                })
            }
        }
    }

    async fn adopt(
        &self,
        db: &LocalDb,
        provisional_version: &str,
        migration: &Migration,
    ) -> DbResult<()> {
        db.execute(
            "UPDATE cairn_schema_migrations SET version = ?1 WHERE version = ?2 AND name = ?3",
            (migration.version, provisional_version, migration.name),
        )
        .await
        .map_err(|error| {
            DbError::Migration(format!(
                "adopting {provisional_version} as {}_{} failed: {error}",
                migration.version, migration.name
            ))
        })?;
        log::info!(
            "migration ledger: {provisional_version} landed as {}_{}; adopted without re-applying",
            migration.version,
            migration.name
        );
        Ok(())
    }

    async fn applied_versions(
        &self,
        db: &LocalDb,
    ) -> DbResult<(HashSet<String>, HashMap<String, String>)> {
        let rows = db
            .query_all(
                "SELECT version, name FROM cairn_schema_migrations",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await?;
        let provisional = rows
            .iter()
            .filter(|(version, _)| is_provisional_version(version))
            .map(|(version, name)| (name.clone(), version.clone()))
            .collect();
        Ok((
            rows.into_iter().map(|(version, _)| version).collect(),
            provisional,
        ))
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    async fn test_db(name: &str) -> LocalDb {
        let temp = tempdir().unwrap();
        let path = temp.keep().join(name);
        LocalDb::open_unsynced_for_test(path).await.unwrap()
    }

    async fn index_sql(conn: &TrackedConnection, name: &str) -> DbResult<Option<String>> {
        let mut rows = conn
            .query(
                "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?1",
                (name,),
            )
            .await?;
        match rows.next().await? {
            Some(row) => row.opt_text(0),
            None => Ok(None),
        }
    }

    #[tokio::test]
    async fn the_integrity_sweep_is_due_weekly() {
        let db = LocalDb::open_migrated_for_test(tempdir().unwrap().keep().join("cadence.db"))
            .await
            .unwrap();
        db.execute(
            "UPDATE integrity_sweep_state SET last_swept_at = NULL WHERE id = 1",
            (),
        )
        .await
        .unwrap();
        assert!(integrity_sweep_due(&db).await.unwrap());
        assert_eq!(integrity_sweep_since_last(&db).await.unwrap(), None);

        assert_eq!(
            run_integrity_sweep(&db).await.unwrap(),
            IntegritySweepOutcome::Clean
        );
        assert!(!integrity_sweep_due(&db).await.unwrap());
        assert!(integrity_sweep_since_last(&db)
            .await
            .unwrap()
            .is_some_and(|since| since < std::time::Duration::from_secs(60)));
        assert_eq!(
            run_integrity_sweep(&db).await.unwrap(),
            IntegritySweepOutcome::Skipped
        );

        db.execute(
            "UPDATE integrity_sweep_state SET last_swept_at = unixepoch() - ?1 WHERE id = 1",
            (INTEGRITY_SWEEP_INTERVAL_SECS,),
        )
        .await
        .unwrap();
        assert!(integrity_sweep_due(&db).await.unwrap());
    }

    fn object(kind: &str, name: &str, sql: &str) -> SchemaObject {
        SchemaObject {
            kind: kind.to_string(),
            name: name.to_string(),
            sql: sql.to_string(),
        }
    }

    #[test]
    fn schema_findings_name_duplicated_stale_unknown_and_missing_objects() {
        let old = "CREATE TRIGGER t BEFORE UPDATE OF a ON x BEGIN SELECT 1; END";
        let store = [
            object("trigger", "t", old),
            object("trigger", "t", old),
            object("index", "i", "CREATE INDEX i ON x (a)"),
            object("view", "v", "CREATE VIEW v AS SELECT 1"),
        ];
        let chain = [
            object(
                "trigger",
                "t",
                "CREATE TRIGGER t BEFORE UPDATE OF a, b ON x BEGIN SELECT 1; END",
            ),
            object("index", "i", "CREATE INDEX i ON x(a)"),
            object("index", "j", "CREATE INDEX j ON x(b)"),
        ];

        assert_eq!(
            schema_object_findings(&store, None),
            ["trigger t is recorded 2 times in sqlite_master"]
        );
        assert_eq!(
            schema_object_findings(&store, Some(&chain)),
            [
                "trigger t is recorded 2 times in sqlite_master".to_string(),
                format!(
                    "trigger t is stale: this database has {old:?} where the migration chain \
                     creates \"CREATE TRIGGER t BEFORE UPDATE OF a, b ON x BEGIN SELECT 1; END\""
                ),
                "view v is in this database but no migration creates it".to_string(),
                "index j is missing: the migration chain creates it".to_string(),
            ]
        );
    }

    const LOG_INSERTS: Migration = Migration::new(
        "0001",
        "log_inserts",
        "CREATE TABLE t (id INTEGER PRIMARY KEY);
         CREATE TABLE fired (body TEXT);
         CREATE TRIGGER t_log AFTER INSERT ON t BEGIN INSERT INTO fired(body) VALUES ('old'); END;",
    );
    const REDEFINE_LOG: Migration = Migration::new(
        "0002",
        "redefine_log",
        "DROP TRIGGER t_log;
         CREATE TRIGGER t_log AFTER INSERT ON t BEGIN INSERT INTO fired(body) VALUES ('newest'); END;",
    );
    const NEWER_ROW: &str =
        "CREATE TRIGGER t_log AFTER INSERT ON t BEGIN INSERT INTO fired(body) VALUES ('newer'); END";

    async fn fold(db: &LocalDb) {
        let report = db
            .checkpoint(
                3,
                std::time::Duration::from_millis(20),
                crate::storage::DrainBudget::fixed(std::time::Duration::from_millis(200)),
            )
            .await
            .unwrap();
        assert_eq!(report.error, None);
    }

    async fn trigger_rows(db: &LocalDb) -> Vec<(i64, String)> {
        db.query_all(
            "SELECT rowid, sql FROM sqlite_schema WHERE type = 'trigger' ORDER BY rowid",
            (),
            |row| Ok((row.i64(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_trigger_recorded_twice_is_recreated_from_its_highest_rowid_before_migrating() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("duplicated.db");
        let db = LocalDb::open_unsynced_for_test(&path).await.unwrap();
        MigrationRunner::new([LOG_INSERTS]).run(&db).await.unwrap();
        let highest = db
            .query_one("SELECT max(rowid) FROM sqlite_schema", (), |row| row.i64(0))
            .await
            .unwrap();
        fold(&db).await;
        drop(db);
        crate::storage::schema_row_fixture::append_master_row(
            &path,
            highest + 1,
            ("trigger", "t_log", "t", 0, NEWER_ROW),
        );

        let db = LocalDb::open_unsynced_for_test(&path).await.unwrap();
        let rows = trigger_rows(&db).await;
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert!(rows[0].1.contains("'old'") && rows[1].1.contains("'newer'"));
        let runner = MigrationRunner::new([LOG_INSERTS, REDEFINE_LOG]);
        let refused = runner.run_standard(&db, &REDEFINE_LOG).await.unwrap_err();
        assert!(
            refused.to_string().contains("already exists"),
            "an unrepaired store refuses the migration: {refused}"
        );

        MigrationRunner::new([LOG_INSERTS]).run(&db).await.unwrap();
        fold(&db).await;
        drop(db);
        let db = LocalDb::open_unsynced_for_test(&path).await.unwrap();
        let rows = trigger_rows(&db).await;
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(normalized_sql(&rows[0].1), normalized_sql(NEWER_ROW));
        db.execute("INSERT INTO t(id) VALUES (1)", ())
            .await
            .unwrap();
        let fired = db
            .query_all("SELECT body FROM fired", (), |row| row.text(0))
            .await
            .unwrap();
        assert_eq!(fired, ["newer"]);

        assert_eq!(runner.run(&db).await.unwrap(), ["0002_redefine_log"]);
    }

    #[tokio::test]
    async fn a_store_without_duplicates_is_not_written_by_the_repair() {
        let db = test_db("healthy.db").await;
        MigrationRunner::new([LOG_INSERTS]).run(&db).await.unwrap();
        fold(&db).await;
        let writer = db.connect().await.unwrap();
        writer.execute("BEGIN IMMEDIATE", ()).await.unwrap();
        let log_bytes = db.logical_log_bytes();
        let main_file = std::fs::read(db.path()).unwrap();

        let repaired = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            repair_duplicated_triggers(&db),
        )
        .await
        .expect("the repair waited for the write lock another connection holds")
        .unwrap();

        assert!(repaired.is_empty());
        assert_eq!(db.logical_log_bytes(), log_bytes);
        assert!(std::fs::read(db.path()).unwrap() == main_file);
        writer.execute("ROLLBACK", ()).await.unwrap();
    }

    #[test]
    fn dropped_schema_objects_reads_each_dropped_trigger_view_and_index() {
        let sql = "-- lineage: private\nDROP TRIGGER a;\ndrop index if exists \"b\";\n\
                   DROP VIEW main.c;\nDROP TABLE d;\nCREATE TRIGGER a BEFORE INSERT ON d BEGIN SELECT 1; END;";
        assert_eq!(
            dropped_schema_objects(sql),
            [
                ("trigger", "a".to_string()),
                ("index", "b".to_string()),
                ("view", "c".to_string()),
            ]
        );
    }

    #[test]
    fn a_provisional_stem_is_its_own_version() {
        assert_eq!(
            version_from_stem("NEXT_wake_schedules"),
            "NEXT_wake_schedules"
        );
        assert_eq!(name_from_stem("NEXT_wake_schedules"), "wake_schedules");
        assert_eq!(version_from_stem("NEXT2_second"), "NEXT2_second");
        assert_eq!(name_from_stem("NEXT2_second"), "second");
        assert!(is_provisional_version("NEXT2_second"));
        assert!(!is_provisional_version("0205"));
    }

    #[tokio::test]
    async fn a_provisional_row_is_adopted_by_name_and_not_re_applied() {
        let db = test_db("adopt-provisional.db").await;
        const SQL: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY);";
        let applied = MigrationRunner::new(vec![Migration::new("NEXT_items", "items", SQL)])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(applied, vec!["NEXT_items_items".to_string()]);

        let applied = MigrationRunner::new(vec![Migration::new("9002", "items", SQL)])
            .run(&db)
            .await
            .unwrap();
        assert!(applied.is_empty(), "adopted, not re-applied: {applied:?}");
        assert_eq!(recorded_versions(&db).await, vec!["9002".to_string()]);

        let other = MigrationRunner::new(vec![Migration::new(
            "NEXT_other",
            "other",
            "CREATE TABLE other (id INTEGER PRIMARY KEY);",
        )]);
        other.run(&db).await.unwrap();
        MigrationRunner::new(vec![Migration::new(
            "9003",
            "third",
            "CREATE TABLE third (id INTEGER PRIMARY KEY);",
        )])
        .run(&db)
        .await
        .unwrap();
        assert_eq!(
            recorded_versions(&db).await,
            vec![
                "9002".to_string(),
                "9003".to_string(),
                "NEXT_other".to_string()
            ]
        );
    }

    #[tokio::test]
    async fn run_observed_reports_each_applied_migration_against_the_pending_count() {
        let db = test_db("observed.db").await;
        let first = Migration::new("9001", "first", "CREATE TABLE first (id INTEGER);");
        MigrationRunner::new(vec![first]).run(&db).await.unwrap();
        MigrationRunner::new(vec![Migration::new(
            "NEXT_adopted",
            "adopted",
            "CREATE TABLE adopted (id INTEGER);",
        )])
        .run(&db)
        .await
        .unwrap();

        let chain = vec![
            first,
            Migration::new("9002", "adopted", "CREATE TABLE adopted (id INTEGER);"),
            Migration::new("9003", "second", "CREATE TABLE second (id INTEGER);"),
            Migration::new("9004", "third", "CREATE TABLE third (id INTEGER);"),
        ];
        let mut seen = Vec::new();
        let applied = MigrationRunner::new(chain)
            .run_observed(&db, |step| {
                seen.push((step.label.to_string(), step.position, step.of));
            })
            .await
            .unwrap();

        assert_eq!(
            seen,
            vec![
                ("9003_second".to_string(), 1, 2),
                ("9004_third".to_string(), 2, 2),
            ]
        );
        assert_eq!(applied, vec!["9003_second", "9004_third"]);
    }

    #[test]
    fn classify_integrity_collects_index_drift_rows() {
        assert_eq!(
            classify_integrity(vec![
                "wrong # of entries in index idx_a".to_string(),
                "wrong # of entries in index idx_b".to_string(),
            ]),
            IntegrityStatus::IndexDrift(vec!["idx_a".to_string(), "idx_b".to_string()])
        );
    }

    #[test]
    fn classify_integrity_rejects_mixed_index_and_non_index_failures() {
        let rows = vec![
            "wrong # of entries in index idx_a".to_string(),
            "row 5 missing from index idx_b".to_string(),
        ];
        assert_eq!(
            classify_integrity(rows.clone()),
            IntegrityStatus::Corrupt(rows)
        );
    }

    #[test]
    fn classify_integrity_rejects_structural_corruption() {
        let rows = vec!["*** in database main *** Page 42: btree corruption".to_string()];
        assert_eq!(
            classify_integrity(rows.clone()),
            IntegrityStatus::Corrupt(rows)
        );
    }

    #[tokio::test]
    async fn rebuild_indexes_round_trips_recorded_ddl_inside_transaction() {
        let db = test_db("rebuild-index-round-trip.db").await;
        let conn = db.connect().await.unwrap();
        conn.execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, updated_at INTEGER NOT NULL);
             CREATE INDEX idx_items_updated_at ON items(updated_at);",
        )
        .await
        .unwrap();

        let before = index_sql(&conn, "idx_items_updated_at")
            .await
            .unwrap()
            .unwrap();

        conn.execute("BEGIN", ()).await.unwrap();
        rebuild_indexes(&conn, &["idx_items_updated_at".to_string()])
            .await
            .unwrap();
        let after = index_sql(&conn, "idx_items_updated_at")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after, before);
        assert_eq!(
            read_integrity_check(&conn).await.unwrap(),
            IntegrityStatus::Ok
        );
        conn.execute("COMMIT", ()).await.unwrap();
    }

    #[tokio::test]
    async fn rebuild_indexes_errors_without_recorded_ddl() {
        let db = test_db("rebuild-index-missing-ddl.db").await;
        let conn = db.connect().await.unwrap();

        let err = rebuild_indexes(&conn, &["idx_does_not_exist".to_string()])
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            DbError::Migration(message)
                if message == "cannot rebuild index idx_does_not_exist: no recorded CREATE INDEX DDL (auto-index or missing)"
        ));
    }

    async fn seeded_items_db(name: &str) -> LocalDb {
        let db = test_db(name).await;
        db.execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
             INSERT INTO items (id, label) VALUES (1, 'a'), (2, 'b'), (3, 'c');",
        )
        .await
        .unwrap();
        db
    }

    const CONSERVING_REBUILD: &str = "
        CREATE TABLE items_new (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
        INSERT INTO items_new (id, label) SELECT id, label FROM items;
        DROP TABLE items;
        ALTER TABLE items_new RENAME TO items;";

    const LOSSY_REBUILD: &str = "
        CREATE TABLE items_new (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
        INSERT INTO items_new (id, label) SELECT id, label FROM items WHERE id < 3;
        DROP TABLE items;
        ALTER TABLE items_new RENAME TO items;";

    async fn item_count(db: &LocalDb) -> i64 {
        let conn = db.connect().await.unwrap();
        count_rows(&conn, "items").await.unwrap()
    }

    async fn recorded_versions(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT version FROM cairn_schema_migrations ORDER BY version",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn conserving_rebuild_commits() {
        let db = seeded_items_db("rebuild-conserving.db").await;
        let migration = Migration::rebuild_fk_off(
            "9001",
            "conserving",
            CONSERVING_REBUILD,
            &[RebuildCheck::Conserved("items")],
        );

        let applied = MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(applied, vec!["9001_conserving".to_string()]);
        assert_eq!(recorded_versions(&db).await, vec!["9001".to_string()]);
        assert_eq!(item_count(&db).await, 3);
    }

    #[tokio::test]
    async fn lossy_rebuild_rolls_back() {
        let db = seeded_items_db("rebuild-lossy.db").await;
        let migration = Migration::rebuild_fk_off(
            "9002",
            "lossy",
            LOSSY_REBUILD,
            &[RebuildCheck::Conserved("items")],
        );

        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap_err();

        assert!(recorded_versions(&db).await.is_empty());
        assert_eq!(item_count(&db).await, 3);
    }

    #[tokio::test]
    async fn reshaped_rebuild_commits_despite_dropped_rows() {
        let db = seeded_items_db("rebuild-reshaped.db").await;
        let migration = Migration::rebuild_fk_off(
            "9003",
            "reshaped",
            LOSSY_REBUILD,
            &[RebuildCheck::Reshaped("items")],
        );

        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(recorded_versions(&db).await, vec!["9003".to_string()]);
        assert_eq!(item_count(&db).await, 2);
    }

    #[tokio::test]
    async fn declared_table_that_does_not_exist_fails_loudly() {
        let db = seeded_items_db("rebuild-missing-table.db").await;
        let migration = Migration::rebuild_fk_off(
            "9004",
            "missing_table",
            CONSERVING_REBUILD,
            &[RebuildCheck::Conserved("not_a_table")],
        );

        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap_err();

        assert!(recorded_versions(&db).await.is_empty());
    }

    async fn migrate_with(path: &std::path::Path, lineage: &[Migration]) {
        let db = LocalDb::open_lineage(path, lineage).await.unwrap();
        MigrationRunner::new(lineage.to_vec())
            .run(&db)
            .await
            .unwrap();
    }

    fn store_files(dir: &std::path::Path) -> std::collections::BTreeMap<String, Vec<u8>> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (
                    entry.file_name().to_string_lossy().into_owned(),
                    std::fs::read(entry.path()).unwrap(),
                )
            })
            .collect()
    }

    fn refused_unknown(error: DbError) -> Vec<String> {
        match error {
            DbError::StoreNewerThanBuild { unknown, .. } => unknown,
            other => panic!("expected a newer-store refusal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_store_a_newer_build_migrated_is_refused_untouched() {
        let dir = tempdir().unwrap().keep();
        let path = dir.join("newer-store.db");
        let first = Migration::new("9001", "first", "CREATE TABLE first (id INTEGER);");
        let retired = Migration::new(
            "9002",
            "retire_first",
            "CREATE TABLE retirements (id INTEGER);",
        );
        migrate_with(&path, &[first, retired]).await;
        let before = store_files(&dir);

        let older = [
            first,
            Migration::new("NEXT_older", "older", "CREATE TABLE older (id INTEGER);"),
        ];
        let error = LocalDb::open_lineage(&path, &older).await.unwrap_err();
        assert_eq!(
            refused_unknown(error),
            vec!["9002_retire_first".to_string()]
        );
        assert_eq!(
            store_files(&dir),
            before,
            "a refused open must leave the store's files exactly as they were"
        );

        let db = LocalDb::open_lineage(&path, &[first, retired])
            .await
            .unwrap();
        assert_eq!(
            recorded_versions(&db).await,
            vec!["9001".to_string(), "9002".to_string()]
        );
    }

    #[tokio::test]
    async fn the_refusal_holds_when_apply_order_is_not_numeric() {
        let dir = tempdir().unwrap().keep();
        let path = dir.join("out-of-order.db");
        let first = Migration::new("9001", "first", "CREATE TABLE first (id INTEGER);");
        let third = Migration::new("9003", "third", "CREATE TABLE third (id INTEGER);");
        let late = Migration::new("9002", "late", "CREATE TABLE late (id INTEGER);");
        migrate_with(&path, &[first, third, late]).await;

        let error = LocalDb::open_lineage(&path, &[first, third])
            .await
            .unwrap_err();
        assert_eq!(refused_unknown(error), vec!["9002_late".to_string()]);
    }

    #[tokio::test]
    async fn a_build_opens_new_older_and_provisional_stores() {
        let dir = tempdir().unwrap().keep();
        let first = Migration::new("9001", "first", "CREATE TABLE first (id INTEGER);");
        let second = Migration::new("9002", "second", "CREATE TABLE second (id INTEGER);");

        let path = dir.join("older.db");
        migrate_with(&path, &[first]).await;
        let db = LocalDb::open_lineage(&path, &[first, second])
            .await
            .unwrap();
        assert_eq!(
            MigrationRunner::new(vec![first, second])
                .run(&db)
                .await
                .unwrap(),
            vec!["9002_second".to_string()]
        );

        LocalDb::open_lineage(dir.join("new.db"), &[first])
            .await
            .unwrap();

        let dev = dir.join("dev.db");
        migrate_with(
            &dev,
            &[
                first,
                Migration::new("NEXT_other", "other", "CREATE TABLE other (id INTEGER);"),
            ],
        )
        .await;
        LocalDb::open_lineage(&dev, &[first]).await.unwrap();
    }
}
