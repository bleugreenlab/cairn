use crate::storage::Migration;

pub(super) const RULINGS_TO_TENETS: &str = "0002";

pub const THREAD_RECORD: &str = "0005";

pub const HEADLINES: &str = "0006";

pub const GRANT_WRITES: &str = "0007";

pub const HEADLINE_RETIRE: &str = "0008";

pub struct AppTable {
    pub name: &'static str,
    pub since: &'static str,
}

pub const APP_TABLES: &[AppTable] = &[
    AppTable {
        name: "intent",
        since: THREAD_RECORD,
    },
    AppTable {
        name: "journal",
        since: THREAD_RECORD,
    },
    AppTable {
        name: "headlines",
        since: HEADLINES,
    },
];

pub fn is_app_table(name: &str) -> bool {
    APP_TABLES
        .iter()
        .any(|table| table.name.eq_ignore_ascii_case(name))
}

pub const THREAD_MIGRATIONS: &[Migration] = &[
    Migration::new(
        "0001",
        "arc_collections",
        include_str!("../../../../thread_migrations/0001_arc_collections.sql"),
    ),
    Migration::new(
        RULINGS_TO_TENETS,
        "rulings_to_tenets",
        include_str!("../../../../thread_migrations/0002_rulings_to_tenets.sql"),
    ),
    Migration::new(
        "0003",
        "arc_import_scope",
        include_str!("../../../../thread_migrations/0003_arc_import_scope.sql"),
    ),
    Migration::new(
        "0004",
        "retire_procedures",
        include_str!("../../../../thread_migrations/0004_retire_procedures.sql"),
    ),
    Migration::new(
        THREAD_RECORD,
        "thread_record",
        include_str!("../../../../thread_migrations/0005_thread_record.sql"),
    ),
    Migration::new(
        HEADLINES,
        "headlines",
        include_str!("../../../../thread_migrations/0006_headlines.sql"),
    ),
    Migration::new(
        GRANT_WRITES,
        "grant_writes",
        include_str!("../../../../thread_migrations/0007_grant_writes.sql"),
    ),
    Migration::new(
        HEADLINE_RETIRE,
        "headline_retire",
        include_str!("../../../../thread_migrations/0008_headline_retire.sql"),
    ),
];

pub const CATALOG_TABLE_PREDICATE: &str = "type = 'table'
  AND substr(name, 1, 7) <> 'sqlite_'
  AND substr(name, 1, 17) <> '__turso_internal_'
  AND substr(name, 1, 7) <> '_cairn_'
  AND name <> 'cairn_schema_migrations'";

pub const USER_TABLE_PREDICATE: &str = "type = 'table'
  AND substr(name, 1, 7) <> 'sqlite_'
  AND substr(name, 1, 17) <> '__turso_internal_'
  AND substr(name, 1, 7) <> '_cairn_'
  AND name <> 'cairn_schema_migrations'
  AND name NOT IN ('intent', 'journal', 'headlines')";

pub fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
