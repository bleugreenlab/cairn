use std::collections::{BTreeMap, BTreeSet};

use cairn_common::workspace_teardown::export::ExportError;
use cairn_db::turso::Connection;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Disposition {
    Omit,
    Sensitive,
    Value,
    Json,
    Principal,
    Appearance,
    AuditAppearance,
    CompressedText,
    TranscriptRemainder,
    GitRemote,
}

pub(super) struct Table {
    pub name: String,
    pub columns: Vec<(String, Disposition)>,
}

const MAX_TABLES: usize = 4096;
const MAX_COLUMNS: usize = 256;
const MAX_IDENTIFIER_BYTES: usize = 1024;

type Policy<'a> = BTreeMap<&'a str, BTreeMap<&'a str, (i64, Disposition)>>;

fn main_policy() -> Policy<'static> {
    include_str!("schema_policy.txt")
        .lines()
        .map(|line| {
            let mut tokens = line.split_ascii_whitespace();
            let name = tokens.next().expect("table policy name");
            let columns = tokens
                .map(|entry| {
                    let (column, class) = entry.split_once(':').expect("column policy");
                    let (hidden, action) = class.split_at(1);
                    (
                        column,
                        (
                            hidden.parse().expect("column visibility"),
                            match action {
                                "o" => Disposition::Omit,
                                "s" => Disposition::Sensitive,
                                "v" => Disposition::Value,
                                "j" => Disposition::Json,
                                "p" => Disposition::Principal,
                                "a" => Disposition::Appearance,
                                "u" => Disposition::AuditAppearance,
                                "z" => Disposition::CompressedText,
                                "r" => Disposition::TranscriptRemainder,
                                "g" => Disposition::GitRemote,
                                _ => panic!("unknown column disposition"),
                            },
                        ),
                    )
                })
                .collect();
            (name, columns)
        })
        .collect()
}

fn optional_engine_table(name: &str) -> bool {
    matches!(name, "sqlite_sequence" | "sqlite_stat1")
        || name.starts_with("__turso_internal_seq___turso_internal_autoincrement_")
}

pub(super) fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(super) async fn inventory(conn: &Connection, main: bool) -> Result<Vec<Table>, ExportError> {
    let policy = main.then(main_policy);
    let mut seen = BTreeSet::new();
    let mut result = Vec::new();
    let mut tables = conn
        .query(
            "SELECT name, rootpage FROM sqlite_schema WHERE type = 'table' ORDER BY name",
            (),
        )
        .await
        .map_err(|_| ExportError::Capture)?;
    while let Some(row) = tables.next().await.map_err(|_| ExportError::Capture)? {
        let name: String = row.get(0).map_err(|_| ExportError::Capture)?;
        let rootpage: i64 = row.get(1).map_err(|_| ExportError::Capture)?;
        if rootpage == 0
            || result.len() >= MAX_TABLES
            || name.len() > MAX_IDENTIFIER_BYTES
            || name.contains('\0')
        {
            return Err(ExportError::UnsupportedSchema);
        }
        let expected = match &policy {
            Some(policy) => Some(
                policy
                    .get(name.as_str())
                    .ok_or(ExportError::UnsupportedSchema)?,
            ),
            None => None,
        };
        let mut xinfo = conn
            .query(
                "SELECT name, hidden FROM pragma_table_xinfo(?1) ORDER BY cid",
                [name.as_str()],
            )
            .await
            .map_err(|_| ExportError::Capture)?;
        let mut columns = Vec::new();
        while let Some(row) = xinfo.next().await.map_err(|_| ExportError::Capture)? {
            let column: String = row.get(0).map_err(|_| ExportError::Capture)?;
            let hidden: i64 = row.get(1).map_err(|_| ExportError::Capture)?;
            if columns.len() >= MAX_COLUMNS
                || column.len() > MAX_IDENTIFIER_BYTES
                || column.contains('\0')
            {
                return Err(ExportError::UnsupportedSchema);
            }
            let disposition = match expected {
                Some(expected) => match expected.get(column.as_str()) {
                    Some(&(visibility, disposition)) if visibility == hidden => disposition,
                    _ => return Err(ExportError::UnsupportedSchema),
                },
                None => {
                    if hidden != 0 {
                        return Err(ExportError::UnsupportedSchema);
                    }
                    match name.as_str() {
                        "cairn_schema_migrations" | "_cairn_arc_imports" | "sqlite_sequence" => {
                            Disposition::Omit
                        }
                        "sqlite_stat1" if matches!(column.as_str(), "tbl" | "idx" | "stat") => {
                            Disposition::Omit
                        }
                        "__turso_internal_mvcc_meta" if matches!(column.as_str(), "k" | "v") => {
                            Disposition::Omit
                        }
                        _ if name.starts_with(
                            "__turso_internal_seq___turso_internal_autoincrement_",
                        ) && matches!(
                            column.as_str(),
                            "value" | "is_called" | "start" | "inc" | "min" | "max" | "cycle"
                        ) =>
                        {
                            Disposition::Omit
                        }
                        _ if name.starts_with("__turso_internal_")
                            || name.starts_with("sqlite_") =>
                        {
                            return Err(ExportError::UnsupportedSchema);
                        }
                        "journal" if column == "refs" => Disposition::Json,
                        _ => Disposition::Value,
                    }
                }
            };
            columns.push((column, disposition));
        }
        if columns.is_empty() || expected.is_some_and(|expected| expected.len() != columns.len()) {
            return Err(ExportError::UnsupportedSchema);
        }
        seen.insert(name.clone());
        result.push(Table { name, columns });
    }
    if let Some(policy) = &policy {
        if policy
            .keys()
            .any(|name| !optional_engine_table(name) && !seen.contains(*name))
        {
            return Err(ExportError::UnsupportedSchema);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_proof_history_does_not_seed_the_secret_matcher() {
        let policy = main_policy();
        for table in [
            "security_key_ceremonies",
            "security_key_proofs",
            "security_keys",
        ] {
            assert!(policy[table]
                .values()
                .all(|(_, action)| *action == Disposition::Omit));
        }
        assert!(policy["served_api_clients"]["key_hint"].1 == Disposition::Omit);
        assert!(policy["served_api_clients"]["key_hash"].1 == Disposition::Sensitive);
    }
}
