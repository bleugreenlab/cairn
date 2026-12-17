//! Thread database files, migrations and cached connections.
use super::db_schema::{quote_identifier, USER_TABLE_PREDICATE};
use crate::storage::{db_set_paths, LocalDb, MigrationRunner, RowExt};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::UNIX_EPOCH,
};
use tokio::sync::RwLock;

static CACHE: OnceLock<RwLock<HashMap<PathBuf, Arc<LocalDb>>>> = OnceLock::new();
/// Stores whose rulings the boot import has turned into tenets this process.
/// Thread migration 0002 drops `_cairn_rulings`; a store still holding rows
/// that are not in this set keeps 0002 pending, so a failed or skipped import
/// never destroys a ruling it did not copy.
static IMPORTED: OnceLock<std::sync::RwLock<HashSet<PathBuf>>> = OnceLock::new();
#[cfg(any(test, feature = "test-utils"))]
static TEST_PATHS: OnceLock<std::sync::Mutex<HashMap<String, PathBuf>>> = OnceLock::new();

pub fn store_path(thread_id: &str) -> PathBuf {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(path) = TEST_PATHS
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .ok()
        .and_then(|paths| paths.get(thread_id).cloned())
    {
        return path;
    }
    cairn_common::paths::thread_db_path(thread_id)
}

#[cfg(any(test, feature = "test-utils"))]
pub fn use_test_path(thread_id: &str, path: PathBuf) {
    TEST_PATHS
        .get_or_init(|| std::sync::Mutex::new(HashMap::new()))
        .lock()
        .unwrap()
        .insert(thread_id.to_string(), path);
}

fn cache() -> &'static RwLock<HashMap<PathBuf, Arc<LocalDb>>> {
    CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadDbCensus {
    pub tables: Vec<(String, i64)>,
    pub bytes: u64,
    pub last_write: Option<i64>,
}

pub async fn open(thread_id: &str) -> Result<Arc<LocalDb>, String> {
    validate_thread_id(thread_id)?;
    let path = store_path(thread_id);
    let dir = path
        .parent()
        .ok_or("Invalid thread database path")?
        .to_path_buf();
    std::fs::create_dir_all(&dir).map_err(sanitize_error)?;
    let ignore = dir.join(".gitignore");
    if !ignore.exists() {
        std::fs::write(&ignore, "*\n").map_err(sanitize_error)?;
    }

    open_path(path).await
}

pub async fn open_existing(thread_id: &str) -> Result<Option<Arc<LocalDb>>, String> {
    validate_thread_id(thread_id)?;
    let path = store_path(thread_id);
    if !path.is_file() {
        return Ok(None);
    }
    open_path(path).await.map(Some)
}

/// A thread's store if this process has already opened it, without opening
/// one: a first open replays the store's log, which a read on a request path
/// must never pay (`headlines::warm_stores` pays it at boot).
pub async fn open_cached(thread_id: &str) -> Option<Arc<LocalDb>> {
    validate_thread_id(thread_id).ok()?;
    cache().read().await.get(&store_path(thread_id)).cloned()
}

pub async fn open_path(path: PathBuf) -> Result<Arc<LocalDb>, String> {
    if let Some(db) = cache().read().await.get(&path).cloned() {
        return Ok(db);
    }
    // A first open creates the file and runs its migrations. Two of those
    // racing on one path would each open the file and each apply 0001, so
    // first opens are serialized and the cache re-checked under the lock.
    static OPENING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _opening = OPENING.lock().await;
    if let Some(db) = cache().read().await.get(&path).cloned() {
        return Ok(db);
    }
    // Every thread migration is known here, including one the guard below may
    // hold back, so only a store a newer build migrated is refused.
    let db = Arc::new(
        LocalDb::open_lineage(&path, super::db_schema::THREAD_MIGRATIONS)
            .await
            .map_err(sanitize_error)?,
    );
    let claimed = claim_app_table_names(&db).await.map_err(sanitize_error)?;
    let migrations: Vec<_> = match unimported_rulings(&db, &path)
        .await
        .map_err(sanitize_error)?
    {
        Some(count) => {
            tracing::warn!(
                path = %sanitize_error(path.display()),
                count,
                "thread store still holds {count} rulings not yet imported as tenets; thread migration 0002 left pending"
            );
            super::db_schema::THREAD_MIGRATIONS
                .iter()
                .filter(|migration| migration.version() != super::db_schema::RULINGS_TO_TENETS)
                .cloned()
                .collect()
        }
        None => super::db_schema::THREAD_MIGRATIONS.to_vec(),
    };
    MigrationRunner::new(migrations)
        .run(&db)
        .await
        .map_err(sanitize_error)?;
    for claim in &claimed {
        db.execute(
            "INSERT INTO journal(kind, note, refs) VALUES ('event', ?1, ?2)",
            cairn_db::turso::params![claim.notice(), THREAD_DB_SKILL_REFS],
        )
        .await
        .map_err(sanitize_error)?;
    }
    let mut cache = cache().write().await;
    Ok(cache.entry(path).or_insert(db).clone())
}

const THREAD_DB_SKILL_REFS: &str = "[\"cairn://skills/thread-db\"]";

/// A thread's own table that held an app-known name, moved aside so the
/// starter record could take the name.
struct ClaimedName {
    name: &'static str,
    moved_to: String,
    /// The thread's own indexes and triggers that moved with it, as
    /// `index `x``: what a service query or trigger body breaks on.
    objects: Vec<String>,
}

impl ClaimedName {
    fn notice(&self) -> String {
        let carried = if self.objects.is_empty() {
            String::new()
        } else {
            format!(", and its {} moved with it", self.objects.join(", "))
        };
        format!(
            "Cairn's starter record claimed `{name}`; this thread's own table of that name is now `{moved}`, rows unchanged{carried}. Update any query, service or prompt that names it.",
            name = self.name,
            moved = self.moved_to,
        )
    }
}

/// Before the migration that introduces an app-known table runs, move a
/// thread's own table of that name to `<name>_own` (`_own_2`, … when that is
/// taken). Rows, indexes and triggers go with it. Each name is keyed to its own
/// migration: once that migration is applied the name is Cairn's and is never
/// touched again, so a rename happens at most once per name, and a name a
/// later migration introduces is still claimed on a store that ran the earlier
/// ones.
async fn claim_app_table_names(db: &LocalDb) -> crate::storage::DbResult<Vec<ClaimedName>> {
    async fn named(db: &LocalDb, name: &str, table_only: bool) -> crate::storage::DbResult<bool> {
        let sql = if table_only {
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1"
        } else {
            "SELECT 1 FROM sqlite_schema WHERE name = ?1"
        };
        Ok(db
            .query_opt_i64(sql, cairn_db::turso::params![name.to_string()])
            .await?
            .is_some())
    }
    let applied: HashSet<String> = if named(db, "cairn_schema_migrations", true).await? {
        db.query_all("SELECT version FROM cairn_schema_migrations", (), |row| {
            row.text(0)
        })
        .await?
        .into_iter()
        .collect()
    } else {
        HashSet::new()
    };
    let mut claimed = Vec::new();
    for table in super::db_schema::APP_TABLES {
        let name = table.name;
        if applied.contains(table.since) || !named(db, name, true).await? {
            continue;
        }
        let mut moved_to = format!("{name}_own");
        let mut suffix = 2;
        while named(db, &moved_to, false).await? {
            moved_to = format!("{name}_own_{suffix}");
            suffix += 1;
        }
        let objects = db
            .query_all(
                "SELECT type, name FROM sqlite_schema
                 WHERE tbl_name = ?1 AND type IN ('index', 'trigger') AND sql IS NOT NULL
                 ORDER BY type, name",
                cairn_db::turso::params![name.to_string()],
                |row| Ok(format!("{} `{}`", row.text(0)?, row.text(1)?)),
            )
            .await?;
        db.execute_batch(&format!(
            "ALTER TABLE {} RENAME TO {}",
            quote_identifier(name),
            quote_identifier(&moved_to)
        ))
        .await?;
        tracing::warn!(
            table = name,
            moved_to = %moved_to,
            "thread store held its own table under an app-known name; renamed it for the starter record"
        );
        claimed.push(ClaimedName {
            name,
            moved_to,
            objects,
        });
    }
    Ok(claimed)
}

fn imported() -> &'static std::sync::RwLock<HashSet<PathBuf>> {
    IMPORTED.get_or_init(|| std::sync::RwLock::new(HashSet::new()))
}

/// Record that the store at `path` has had its rulings imported as tenets, so
/// its next open may apply thread migration 0002. A store already open in this
/// process keeps the schema it opened with until the next process.
pub fn mark_rulings_imported(path: &Path) {
    imported()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(path.to_path_buf());
}

fn rulings_imported(path: &Path) -> bool {
    imported()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains(path)
}

/// How many rulings the store at `path` holds that thread migration 0002 would
/// destroy uncopied: `Some(n)` while 0002 is unapplied, `_cairn_rulings` has
/// rows, and this process has not imported them; `None` when 0002 may run.
async fn unimported_rulings(db: &LocalDb, path: &Path) -> crate::storage::DbResult<Option<i64>> {
    if rulings_imported(path) {
        return Ok(None);
    }
    let state = read_legacy_state(db, false).await?;
    Ok((!state.rulings_dropped && state.ruling_count > 0).then_some(state.ruling_count))
}

/// One row of a pre-tenet thread's `_cairn_rulings`, as the importer reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyRulingRow {
    pub id: i64,
    pub slug: String,
    pub text: String,
    pub status: String,
    pub rationale: String,
    pub provenance: String,
    pub created_at: i64,
    pub updated_at: i64,
}

/// What a thread store holds that bears on the ruling import.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LegacyStore {
    /// `_cairn_rulings` still exists.
    pub rulings_table: bool,
    pub ruling_count: i64,
    /// Every ruling row, oldest id first. Empty unless asked for.
    pub rulings: Vec<LegacyRulingRow>,
    /// A pre-cutover arc import copied the arc's embedded rulings into
    /// `_cairn_rulings`. A marker written after the cutover copied only open
    /// questions and does not count.
    pub arc_rulings_copied: bool,
    /// Thread migration 0002 has run.
    pub rulings_dropped: bool,
}

async fn read_legacy_state(db: &LocalDb, with_rows: bool) -> crate::storage::DbResult<LegacyStore> {
    db.read(move |conn| {
        Box::pin(async move {
            async fn table_exists(
                conn: &cairn_db::storage::TrackedConnection,
                name: &str,
            ) -> crate::storage::DbResult<bool> {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1",
                        [name],
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            }
            let mut state = LegacyStore::default();
            if table_exists(conn, "cairn_schema_migrations").await? {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM cairn_schema_migrations WHERE version = ?1",
                        [super::db_schema::RULINGS_TO_TENETS],
                    )
                    .await?;
                state.rulings_dropped = rows.next().await?.is_some();
            }
            if table_exists(conn, "_cairn_arc_imports").await? {
                // Before thread migration 0003 the column does not exist, and
                // every marker is a pre-cutover one that copied rulings.
                let mut columns = conn
                    .query(
                        "SELECT 1 FROM pragma_table_info('_cairn_arc_imports') WHERE name = 'rulings_copied'",
                        (),
                    )
                    .await?;
                let scoped = columns.next().await?.is_some();
                drop(columns);
                let sql = if scoped {
                    "SELECT rulings_copied FROM _cairn_arc_imports WHERE id = 1"
                } else {
                    "SELECT 1 FROM _cairn_arc_imports WHERE id = 1"
                };
                let mut rows = conn.query(sql, ()).await?;
                state.arc_rulings_copied = match rows.next().await? {
                    Some(row) => row.get::<i64>(0)? != 0,
                    None => false,
                };
            }
            state.rulings_table = table_exists(conn, "_cairn_rulings").await?;
            if !state.rulings_table {
                return Ok(state);
            }
            let mut rows = conn.query("SELECT COUNT(*) FROM _cairn_rulings", ()).await?;
            state.ruling_count = match rows.next().await? {
                Some(row) => row.get(0)?,
                None => 0,
            };
            drop(rows);
            if with_rows {
                let mut rows = conn
                    .query(
                        "SELECT id, slug, text, status, rationale, provenance, created_at, updated_at
                         FROM _cairn_rulings ORDER BY id",
                        (),
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    state.rulings.push(LegacyRulingRow {
                        id: row.get(0)?,
                        slug: row.get(1)?,
                        text: row.get(2)?,
                        status: row.get(3)?,
                        rationale: row.get(4)?,
                        provenance: row.get(5)?,
                        created_at: row.get(6)?,
                        updated_at: row.get(7)?,
                    });
                }
            }
            Ok(state)
        })
    })
    .await
}

/// Read what the thread store at `path` holds for the ruling import, without
/// creating, migrating, or caching it. `None` when no store file exists.
///
/// A store already open in this process is read through its cached handle;
/// otherwise the file is opened raw and the handle dropped before returning,
/// so the guarded open in [`open_path`] is still the first to cache it.
pub async fn inspect_legacy(path: &Path) -> Result<Option<LegacyStore>, String> {
    if !path.is_file() {
        return Ok(None);
    }
    let cached = cache().read().await.get(path).cloned();
    let db = match cached {
        Some(db) => db,
        None => Arc::new(LocalDb::open(path).await.map_err(sanitize_error)?),
    };
    let state = read_legacy_state(&db, true).await.map_err(sanitize_error)?;
    drop(db);
    Ok(Some(state))
}

/// Stage a thread store at the app schema as of `through` (inclusive),
/// uncached, the way an older build left it on disk.
#[cfg(any(test, feature = "test-utils"))]
pub async fn stage_store_for_test(path: &Path, through: &str) -> LocalDb {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    let db = LocalDb::open(path).await.unwrap();
    let migrations: Vec<_> = super::db_schema::THREAD_MIGRATIONS
        .iter()
        .filter(|migration| migration.version() <= through)
        .cloned()
        .collect();
    MigrationRunner::new(migrations).run(&db).await.unwrap();
    db
}

pub async fn census(thread_id: &str) -> Option<ThreadDbCensus> {
    let db = open_existing(thread_id).await.ok().flatten()?;
    let tables = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT name FROM sqlite_schema WHERE {USER_TABLE_PREDICATE} ORDER BY name"
                        ),
                        (),
                    )
                    .await?;
                let mut names = Vec::new();
                while let Some(row) = rows.next().await? {
                    names.push(row.get::<String>(0)?);
                }
                let mut tables = Vec::with_capacity(names.len());
                for name in names {
                    let sql = format!("SELECT COUNT(*) FROM {}", quote_identifier(&name));
                    let mut count_rows = conn.query(&sql, ()).await?;
                    let count = count_rows.next().await?.expect("COUNT always returns a row").get(0)?;
                    tables.push((name, count));
                }
                Ok(tables)
            })
        })
        .await
        .ok()?;
    let metadata = std::fs::metadata(db.path()).ok()?;
    Some(ThreadDbCensus {
        tables,
        bytes: metadata.len(),
        last_write: metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs() as i64),
    })
}

pub async fn remove(thread_id: &str) -> Result<(), String> {
    validate_thread_id(thread_id)?;
    let path = store_path(thread_id);
    remove_path(&path).await
}

pub async fn remove_path(path: &Path) -> Result<(), String> {
    cache().write().await.remove(path);
    for candidate in sidecar_paths(path) {
        match std::fs::remove_file(&candidate) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(sanitize_error(error)),
        }
    }
    Ok(())
}

fn sidecar_paths(path: &Path) -> [PathBuf; 4] {
    let [main, wal, log] = db_set_paths(path);
    let mut shm = path.as_os_str().to_owned();
    shm.push("-shm");
    [main, wal, log, PathBuf::from(shm)]
}

pub fn sanitize_error(error: impl std::fmt::Display) -> String {
    let mut message = error.to_string();
    let mut sensitive = vec![cairn_common::paths::thread_db_dir()];
    if let Some(home) = cairn_common::paths::os_home_dir() {
        sensitive.push(home);
    }
    sensitive.sort_by_key(|path| std::cmp::Reverse(path.as_os_str().len()));
    for path in sensitive {
        let path = path.to_string_lossy();
        if !path.is_empty() {
            message = message.replace(path.as_ref(), "<redacted>");
        }
    }
    message
}

pub fn is_valid_thread_id(thread_id: &str) -> bool {
    validate_thread_id(thread_id).is_ok()
}

pub fn validate_thread_id(thread_id: &str) -> Result<(), String> {
    if !thread_id.is_empty()
        && thread_id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '~' | '.' | '-'))
    {
        Ok(())
    } else {
        Err("Invalid thread identifier".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn insert_legacy_ruling(db: &LocalDb, slug: &str) {
        db.execute_script(format!(
            "INSERT INTO _cairn_rulings(slug,text,status,rationale,provenance)
             VALUES ('{slug}','A ruling','accepted','Because','[\"cairn://p/cairn/1\"]')"
        ))
        .await
        .unwrap();
    }

    async fn applied_versions(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT version FROM cairn_schema_migrations ORDER BY version",
            (),
            |row| crate::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap()
    }

    /// Every registered thread migration's version, in order, less `held`. The
    /// guard tests compare against this rather than a literal list so a new
    /// thread migration does not read as a guard regression.
    fn every_version_but(held: &[&str]) -> Vec<String> {
        crate::threads::db_schema::THREAD_MIGRATIONS
            .iter()
            .map(|migration| migration.version())
            .filter(|version| !held.contains(version))
            .map(str::to_owned)
            .collect()
    }

    #[tokio::test]
    async fn guard_holds_0002_on_a_store_with_unimported_rulings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("held.db");
        let staged = stage_store_for_test(&path, "0001").await;
        insert_legacy_ruling(&staged, "kept-ruling").await;
        drop(staged);

        let db = open_path(path.clone()).await.unwrap();
        // Only 0002 is held; the migrations after it still apply.
        assert_eq!(
            applied_versions(&db).await,
            every_version_but(&[crate::threads::db_schema::RULINGS_TO_TENETS])
        );
        let state = inspect_legacy(&path).await.unwrap().unwrap();
        assert!(state.rulings_table && !state.rulings_dropped);
        assert_eq!(state.rulings.len(), 1);
        assert_eq!(state.rulings[0].slug, "kept-ruling");
    }

    #[tokio::test]
    async fn guard_applies_0002_once_the_store_is_marked_imported() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("imported.db");
        let staged = stage_store_for_test(&path, "0001").await;
        insert_legacy_ruling(&staged, "imported-ruling").await;
        drop(staged);

        mark_rulings_imported(&path);
        let db = open_path(path.clone()).await.unwrap();
        assert_eq!(applied_versions(&db).await, every_version_but(&[]));
        let state = inspect_legacy(&path).await.unwrap().unwrap();
        assert!(!state.rulings_table && state.rulings_dropped);
    }

    #[tokio::test]
    async fn guard_applies_0002_to_an_empty_rulings_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty.db");
        drop(stage_store_for_test(&path, "0001").await);

        let db = open_path(path).await.unwrap();
        assert_eq!(applied_versions(&db).await, every_version_but(&[]));
    }

    #[tokio::test]
    async fn a_pre_cutover_marker_vouches_for_copied_rulings_and_a_new_one_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("old-marker.db");
        let staged = stage_store_for_test(&old, "0001").await;
        staged
            .execute_script("INSERT INTO _cairn_arc_imports(id) VALUES (1)")
            .await
            .unwrap();
        drop(staged);
        assert!(
            inspect_legacy(&old)
                .await
                .unwrap()
                .unwrap()
                .arc_rulings_copied
        );
        // 0003 keeps an existing marker's meaning.
        drop(open_path(old.clone()).await.unwrap());
        assert!(
            inspect_legacy(&old)
                .await
                .unwrap()
                .unwrap()
                .arc_rulings_copied
        );

        let new = dir.path().join("new-marker.db");
        let db = open_path(new.clone()).await.unwrap();
        db.execute_script("INSERT INTO _cairn_arc_imports(id, rulings_copied) VALUES (1, 0)")
            .await
            .unwrap();
        assert!(
            !inspect_legacy(&new)
                .await
                .unwrap()
                .unwrap()
                .arc_rulings_copied
        );
    }

    #[tokio::test]
    async fn the_starter_record_holds_one_intent_row_and_a_kinded_journal() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_path(dir.path().join("record.db")).await.unwrap();
        let stamp = || async {
            db.query_opt_text("SELECT updated_at FROM intent WHERE id = 1", ())
                .await
                .unwrap()
        };
        assert_eq!(stamp().await, None, "an unwritten intent row is unstamped");
        db.execute(
            "UPDATE intent SET current_intent = 'Ship it' WHERE id = 1",
            (),
        )
        .await
        .unwrap();
        assert!(stamp().await.is_some_and(|at| at.ends_with('Z')));
        assert!(db
            .execute("DELETE FROM intent WHERE id = 1", ())
            .await
            .unwrap_err()
            .to_string()
            .contains("intent is one row"));
        assert!(db
            .execute("INSERT INTO intent(id) VALUES (2)", ())
            .await
            .is_err());

        assert!(db
            .execute("INSERT INTO journal(kind, note) VALUES ('ruling', 'x')", ())
            .await
            .is_err());
        assert!(db
            .execute(
                "INSERT INTO journal(kind, note, resolution) VALUES ('event', 'x', 'done')",
                ()
            )
            .await
            .is_err());
        assert!(db
            .execute(
                "INSERT INTO journal(kind, note, refs) VALUES ('event', 'x', 'a b')",
                ()
            )
            .await
            .is_err());
        db.execute(
            "INSERT INTO journal(kind, note) VALUES ('watch', 'Lease renewal')",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE journal SET resolution = 'Renewed' WHERE kind = 'watch'",
            (),
        )
        .await
        .unwrap();
        let (ts, refs, resolved_at) = db
            .query_one(
                "SELECT ts, refs, resolved_at FROM journal WHERE kind = 'watch'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.get::<Option<String>>(2)?)),
            )
            .await
            .unwrap();
        assert!(ts.ends_with('Z'));
        assert_eq!(refs, "[]");
        assert!(
            resolved_at.is_some(),
            "patching a resolution stamps its time"
        );
    }

    #[tokio::test]
    async fn the_starter_record_folds_in_open_questions_and_moves_a_colliding_table_aside() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("collide.db");
        let staged = stage_store_for_test(&path, "0004").await;
        staged
            .execute_script(
                "INSERT INTO _cairn_open_questions(question, provenance, created_at)
                 VALUES ('Who owns aliases?', '[\"cairn://p/cairn/1\"]', 1762387200);
                 INSERT INTO _cairn_open_questions(question) VALUES ('Second?');",
            )
            .await
            .unwrap();
        staged
            .execute_batch(
                "CREATE TABLE journal(id INTEGER PRIMARY KEY, at TEXT NOT NULL, entry TEXT NOT NULL);
                 CREATE INDEX journal_at ON journal(at);
                 CREATE TABLE journal_own(id INTEGER);",
            )
            .await
            .unwrap();
        staged
            .execute_script("INSERT INTO journal(at, entry) VALUES ('11-05', 'mine')")
            .await
            .unwrap();
        drop(staged);

        let db = open_path(path.clone()).await.unwrap();
        let questions = db
            .query_all(
                "SELECT ts, note, refs FROM journal WHERE kind = 'question' ORDER BY id",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(questions.len(), 2);
        assert_eq!(
            questions[0],
            (
                "2025-11-06T00:00:00Z".to_string(),
                "Who owns aliases?".to_string(),
                "[\"cairn://p/cairn/1\"]".to_string()
            )
        );
        assert_eq!(questions[1].2, "[]");
        assert_eq!(
            db.query_opt_text("SELECT entry FROM journal_own_2", ())
                .await
                .unwrap()
                .as_deref(),
            Some("mine"),
            "`journal_own` was taken, so the thread's table moved to `journal_own_2`"
        );
        let notices = db
            .query_all("SELECT note FROM journal WHERE kind = 'event'", (), |row| {
                row.text(0)
            })
            .await
            .unwrap();
        assert_eq!(notices.len(), 1);
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM sqlite_schema WHERE name = '_cairn_open_questions'",
                ()
            )
            .await
            .unwrap(),
            Some(0)
        );

        // A second open, as the next process makes it, changes nothing.
        drop(db);
        cache().write().await.remove(&path);
        let again = open_path(path).await.unwrap();
        assert_eq!(
            again
                .query_opt_i64("SELECT COUNT(*) FROM journal", ())
                .await
                .unwrap(),
            Some(3)
        );
    }

    #[tokio::test]
    async fn a_store_past_the_starter_record_still_has_its_own_headlines_moved_aside() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("headlines-collide.db");
        let staged = stage_store_for_test(&path, crate::threads::db_schema::THREAD_RECORD).await;
        staged
            .execute_batch(
                "CREATE TABLE headlines(id INTEGER PRIMARY KEY, line TEXT, link TEXT, created_at TEXT, retired_at TEXT);
                 CREATE TABLE headline_cursor(id INTEGER);",
            )
            .await
            .unwrap();
        staged
            .execute_script(
                "INSERT INTO headlines(line, link) VALUES ('Mine', 'cairn://p/cairn/1');
                 INSERT INTO journal(kind, note) VALUES ('decision', 'Kept');",
            )
            .await
            .unwrap();
        drop(staged);

        let db = open_path(path.clone()).await.unwrap();
        assert_eq!(applied_versions(&db).await, every_version_but(&[]));
        assert_eq!(
            db.query_opt_text("SELECT line FROM headlines_own", ())
                .await
                .unwrap()
                .as_deref(),
            Some("Mine")
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM headlines", ())
                .await
                .unwrap(),
            Some(0),
            "the starter `headlines` took the name"
        );
        let notices = db
            .query_all("SELECT note FROM journal WHERE kind = 'event'", (), |row| {
                row.text(0)
            })
            .await
            .unwrap();
        assert_eq!(notices.len(), 1, "{notices:?}");
        // `intent` and `journal` were Cairn's already and stay put.
        assert_eq!(
            db.query_opt_text("SELECT note FROM journal WHERE kind = 'decision'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("Kept")
        );

        drop(db);
        cache().write().await.remove(&path);
        let again = open_path(path).await.unwrap();
        assert_eq!(
            again
                .query_opt_i64("SELECT COUNT(*) FROM journal WHERE kind = 'event'", ())
                .await
                .unwrap(),
            Some(1),
            "a second open claims nothing"
        );
    }

    #[tokio::test]
    async fn headlines_are_capped_bounded_and_canonically_linked() {
        let dir = tempfile::tempdir().unwrap();
        let db = open_path(dir.path().join("headlines.db")).await.unwrap();
        let insert = |line: String, link: &str| {
            let db = db.clone();
            let link = link.to_string();
            async move {
                db.execute(
                    "INSERT INTO headlines(line, ref) VALUES (?1, ?2)",
                    cairn_db::turso::params![line, link],
                )
                .await
                .map_err(|error| error.to_string())
            }
        };
        insert("x".repeat(251), "cairn://p/cairn/1")
            .await
            .unwrap_err();
        assert!(insert("   ".into(), "cairn://p/cairn/1").await.is_err());
        for relative in ["cairn:~/db/journal/1", "cairn:@/issues", "6768"] {
            insert("Line".into(), relative).await.unwrap_err();
        }
        insert("x".repeat(250), "https://example.com")
            .await
            .unwrap();
        for n in 2..=10 {
            insert(format!("Line {n}"), "cairn://p/cairn/1")
                .await
                .unwrap();
        }
        insert("Eleventh".into(), "cairn://p/cairn/1")
            .await
            .unwrap_err();

        // Rows are addressed by line: a refused insert may still spend an id.
        db.execute(
            "UPDATE headlines SET until = '2099-11-11 08:00:00' WHERE line = 'Line 2'",
            (),
        )
        .await
        .unwrap_err()
        .to_string();
        db.execute(
            "UPDATE headlines SET ref = 'cairn:~/db' WHERE line = 'Line 2'",
            (),
        )
        .await
        .unwrap_err()
        .to_string();

        // Retiring one is a patch of `until`, and makes room.
        let retired = db
            .execute(
                "UPDATE headlines SET until = strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE line = 'Line 2'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(retired, 1);
        insert("Eleventh".into(), "cairn://p/cairn/1")
            .await
            .unwrap();
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM headlines", ())
                .await
                .unwrap(),
            Some(11),
            "a retired line is kept"
        );
    }

    #[tokio::test]
    async fn inspecting_a_missing_store_creates_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.db");
        assert_eq!(inspect_legacy(&path).await.unwrap(), None);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn opening_a_preexisting_store_installs_app_schema_and_hides_it_from_census() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("thread.db");
        let preexisting = LocalDb::open(&path).await.unwrap();
        preexisting
            .execute_batch(
                "CREATE TABLE xcairn_notes(id INTEGER); INSERT INTO xcairn_notes VALUES (1)",
            )
            .await
            .unwrap();
        drop(preexisting);

        let thread_id = "census-preexisting";
        use_test_path(thread_id, path.clone());
        let db = open_path(path).await.unwrap();
        let names = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name",
                            (),
                        )
                        .await?;
                    let mut names = Vec::new();
                    while let Some(row) = rows.next().await? {
                        names.push(row.get::<String>(0)?);
                    }
                    Ok(names)
                })
            })
            .await
            .unwrap();
        assert!(!names.iter().any(|name| name == "_cairn_rulings"));
        assert!(!names.iter().any(|name| name == "_cairn_open_questions"));
        assert!(names.iter().any(|name| name == "intent"));
        assert!(names.iter().any(|name| name == "journal"));
        assert!(names.iter().any(|name| name == "headlines"));
        assert!(names.iter().any(|name| name == "_cairn_grant_writes"));
        assert!(names.iter().any(|name| name == "cairn_schema_migrations"));
        assert!(names
            .iter()
            .any(|name| name == "__turso_internal_mvcc_meta"));

        let census = census(thread_id).await.unwrap();
        assert_eq!(census.tables, [("xcairn_notes".to_string(), 1)]);
    }

    #[test]
    fn errors_hide_database_and_os_home_paths() {
        let raw = format!(
            "failed at {}/x.db and {}",
            cairn_common::paths::thread_db_dir().display(),
            cairn_common::paths::os_home_dir().unwrap().display()
        );
        let sanitized = sanitize_error(raw);
        assert!(!sanitized.contains(
            &cairn_common::paths::thread_db_dir()
                .to_string_lossy()
                .to_string()
        ));
        assert!(!sanitized.contains(
            &cairn_common::paths::os_home_dir()
                .unwrap()
                .to_string_lossy()
                .to_string()
        ));
    }
}
