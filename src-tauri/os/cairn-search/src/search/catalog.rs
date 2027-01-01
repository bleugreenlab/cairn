pub use cairn_core_base::search_catalog::*;

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use cairn_core::models::SearchContentType;
    use cairn_core_base::storage::{LocalDb, RowExt, ThreadRowSource};

    const DOC: &str = include_str!("../../../../../docs/search.md");

    async fn schema_names(db: &LocalDb, kind: &str) -> Vec<(String, String)> {
        db.query_all(
            "SELECT name, tbl_name FROM sqlite_master WHERE type = ?1 \
             AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso%'",
            (kind.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
    }

    #[derive(Debug, Default, PartialEq)]
    struct CatalogAudit {
        unclassified: Vec<String>,
        stale: Vec<String>,
        duplicated: Vec<String>,
    }

    fn audit(catalog: &[CatalogGroup], tables: &BTreeSet<String>) -> CatalogAudit {
        let mut seen: BTreeMap<&str, usize> = BTreeMap::new();
        for group in catalog {
            for table in group.tables {
                *seen.entry(table.name).or_default() += 1;
            }
        }
        for table in tables {
            for family in catalog.iter().filter_map(|group| group.table_family) {
                if family(table) {
                    *seen.entry(table).or_default() += 1;
                }
            }
        }
        CatalogAudit {
            unclassified: tables
                .iter()
                .filter(|table| !seen.contains_key(table.as_str()))
                .cloned()
                .collect(),
            stale: seen
                .keys()
                .filter(|table| !tables.contains(**table))
                .map(|table| table.to_string())
                .collect(),
            duplicated: seen
                .iter()
                .filter(|(_, count)| **count > 1)
                .map(|(table, _)| table.to_string())
                .collect(),
        }
    }

    async fn tables(db: &LocalDb) -> BTreeSet<String> {
        schema_names(db, "table")
            .await
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    }

    #[tokio::test]
    async fn every_table_is_classified_once() {
        let db = cairn_core_base::storage::migrated_test_db("search-catalog.db").await;
        assert_eq!(
            audit(SEARCH_CATALOG, &tables(&db).await),
            CatalogAudit::default(),
            "every table needs exactly one SEARCH_CATALOG entry (cairn-core-base/src/search_catalog.rs) and a \
             row in docs/search.md, and every entry must name a real table"
        );
    }

    #[tokio::test]
    async fn an_unclassified_table_fails_the_audit() {
        let db = cairn_core_base::storage::migrated_test_db("search-catalog-injected.db").await;
        db.execute_script(include_str!(
            "../../../cairn-db/src/storage/reclaim/thread_namespace_fixture.sql"
        ))
        .await
        .unwrap();
        db.execute_script("CREATE TABLE injected_unclassified (id INTEGER PRIMARY KEY)")
            .await
            .unwrap();
        let mut catalog = SEARCH_CATALOG.to_vec();
        catalog.push(CatalogGroup {
            class: "Everything else",
            coverage: Coverage::Never(Reason::Bookkeeping),
            tables: &[Table {
                name: "injected_stale",
                about: "One row per nothing.",
                time: None,
                units: &[],
                rows: None,
            }],
            table_family: None,
        });
        let tables = tables(&db).await;
        assert!(tables.contains("thread_obj_1"));
        let audit = audit(&catalog, &tables);
        assert_eq!(audit.unclassified, ["injected_unclassified"]);
        assert!(audit.duplicated.is_empty());
        assert_eq!(audit.stale, ["injected_stale"]);
    }

    async fn description_problems(catalog: &[CatalogGroup], db: &LocalDb) -> Vec<String> {
        let mut problems = Vec::new();
        for table in catalog.iter().flat_map(|group| group.tables) {
            let columns = db
                .query_all(
                    format!("SELECT name FROM pragma_table_info('{}')", table.name),
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            let mut problem = |what: String| problems.push(format!("{}: {what}", table.name));
            if table.about.trim().is_empty() || !table.about.ends_with('.') {
                problem("no sentence".to_string());
            }
            let ambiguous: Vec<&String> = columns
                .iter()
                .filter(|column| is_ambiguous_time(column))
                .collect();
            for column in &ambiguous {
                if table.unit_of(column).is_none() {
                    problem(format!("{column} has no time unit"));
                }
            }
            if table.time.is_some() && ambiguous.is_empty() {
                problem("a time unit but no time column that needs one".to_string());
            }
            for (column, unit) in table.units {
                if !columns.iter().any(|name| name == column) {
                    problem(format!("{column} has a unit but is not a column"));
                }
                if table.time == Some(*unit) && is_ambiguous_time(column) {
                    problem(format!("{column} repeats the table's unit"));
                }
            }
        }
        problems
    }

    #[tokio::test]
    async fn every_table_has_a_sentence_and_a_unit_for_each_unclear_time_column() {
        let db = cairn_core_base::storage::migrated_test_db("search-catalog-described.db").await;
        let problems = description_problems(SEARCH_CATALOG, &db).await;
        assert!(
            problems.is_empty(),
            "describe each table in SEARCH_CATALOG (cairn-core-base/src/search_catalog.rs) from its migration and \
             the code that writes it:\n{}",
            problems.join("\n")
        );

        db.execute_script("CREATE TABLE injected (id TEXT PRIMARY KEY, seen_at INTEGER)")
            .await
            .unwrap();
        let injected = [CatalogGroup {
            class: "Everything else",
            coverage: Coverage::Never(Reason::Secret),
            tables: &[Table {
                name: "injected",
                about: " ",
                time: None,
                units: &[("gone_at", TimeUnit::Seconds)],
                rows: None,
            }],
            table_family: None,
        }];
        assert_eq!(
            description_problems(&injected, &db).await,
            [
                "injected: no sentence",
                "injected: seen_at has no time unit",
                "injected: gone_at has a unit but is not a column",
            ]
        );
    }

    #[test]
    fn every_row_address_parses_once_its_placeholders_are_filled() {
        for table in SEARCH_CATALOG.iter().flat_map(|group| group.tables) {
            let Some(template) = table.rows else {
                continue;
            };
            let filled = template
                .strip_prefix("cairn://")
                .unwrap()
                .split('/')
                .map(|segment| match segment {
                    "PROJECT" => "cairn",
                    "N" | "E" | "SEQ" | "ID" => "7",
                    "THREAD" | "NODE" | "TASK" | "NAME" | "SLUG" | "KEY" => "sample",
                    literal => literal,
                })
                .collect::<Vec<_>>()
                .join("/");
            assert!(
                cairn_uri::parse_uri(&format!("cairn://{filled}"))
                    .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
                    .is_some(),
                "{}: {template}",
                table.name
            );
        }
    }

    #[tokio::test]
    async fn search_triggers_and_indexed_tables_agree() {
        let db = cairn_core_base::storage::migrated_test_db("search-catalog-triggers.db").await;
        let triggered: BTreeSet<String> = schema_names(&db, "trigger")
            .await
            .into_iter()
            .filter(|(name, _)| name.starts_with("search_"))
            .map(|(_, table)| table)
            .collect();
        let indexed: BTreeSet<String> = SEARCH_CATALOG
            .iter()
            .filter(|group| matches!(group.coverage, Coverage::Indexed { .. }))
            .flat_map(|group| group.tables.iter().map(|table| table.name.to_string()))
            .collect();
        assert_eq!(
            triggered, indexed,
            "a table with search_* triggers is classified Indexed, and an Indexed table \
             has search_* triggers"
        );
        for group in SEARCH_CATALOG {
            if let Coverage::Within { parent, .. } = group.coverage {
                assert!(indexed.contains(parent), "{parent} is indexed");
            }
        }
    }

    #[test]
    fn indexed_kinds_and_public_kinds_agree() {
        let public: BTreeSet<&str> = SearchContentType::ALL
            .iter()
            .map(|content_type| content_type.public_kind())
            .collect();
        let mut covered: BTreeSet<&str> = SEARCH_CATALOG
            .iter()
            .filter_map(|group| match group.coverage {
                Coverage::Indexed { kind } | Coverage::Within { kind, .. } => Some(kind),
                _ => None,
            })
            .collect();
        for kind in &covered {
            assert!(public.contains(kind), "{kind} is a public kind");
        }
        covered.insert("thread_row");
        covered.extend(
            SearchContentType::ALL
                .iter()
                .filter(|content_type| content_type.is_external())
                .map(|content_type| content_type.public_kind()),
        );
        assert_eq!(covered, public);
    }

    #[test]
    fn every_class_has_its_row_in_the_catalog_document() {
        let mut classes: Vec<&str> = SEARCH_CATALOG.iter().map(|group| group.class).collect();
        classes.push(THREAD_DATABASE_ROWS);
        let missing: Vec<&str> = classes
            .into_iter()
            .filter(|class| !DOC.contains(&format!("| {class} |")))
            .collect();
        assert!(
            missing.is_empty(),
            "docs/search.md has no table row for {missing:?}"
        );
    }

    #[tokio::test]
    async fn thread_databases_yield_rows_only_for_addressable_tables() {
        let thread_id = "search-catalog-thread";
        let db = std::sync::Arc::new(
            cairn_core_base::storage::migrated_test_db("search-catalog-thread.db").await,
        );
        let store = cairn_core_base::threads::testing::seed_record(&db, thread_id).await;
        store
            .execute_script(
                "CREATE TABLE pairs (a TEXT NOT NULL, b TEXT NOT NULL, note TEXT,
                                     PRIMARY KEY (a, b));
                 INSERT INTO pairs VALUES ('x', 'y', 'no single-column key');",
            )
            .await
            .unwrap();
        let source = cairn_core_base::threads::search_rows::ThreadStoreRows { db };
        let tables = source.tables(thread_id).await.unwrap();
        for starter in ["intent", "journal", "headlines"] {
            assert!(tables.iter().any(|table| table == starter), "{tables:?}");
        }
        assert!(!tables.iter().any(|table| table == "pairs"), "{tables:?}");
        assert!(!source
            .rows(thread_id, "intent", None)
            .await
            .unwrap()
            .is_empty());
    }
}
