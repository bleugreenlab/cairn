use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::*;
use crate::storage::plan_audit::{explain, Instr, Listing, Object, SchemaView};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildLookup {
    Seek,
    Walk,
}

#[derive(Debug)]
struct ChildAccess {
    table: String,
    columns: BTreeSet<String>,
    lookup: ChildLookup,
}

struct LookupSchema {
    view: SchemaView,
    index_columns: HashMap<String, Vec<Option<String>>>,
    rowid_alias: HashMap<String, String>,
}

fn positions_a_cursor(opcode: &str) -> bool {
    matches!(
        opcode,
        "Rewind" | "Last" | "SeekGE" | "SeekGT" | "SeekLE" | "SeekLT" | "SeekRowid" | "NotExists"
    )
}

fn child_access(
    program: &[Instr],
    at: usize,
    object: &Object,
    schema: &LookupSchema,
) -> Option<ChildAccess> {
    let instr = &program[at];
    let table = object.table().to_string();
    let rowid = || {
        schema
            .rowid_alias
            .get(&table)
            .map(|alias| BTreeSet::from([alias.clone()]))
    };
    let (lookup, columns) = match (instr.opcode.as_str(), object) {
        ("Rewind" | "Last", _) => {
            let prefix = format!("{table}.");
            let columns = program[at + 1..]
                .iter()
                .take_while(|next| {
                    matches!(
                        next.opcode.as_str(),
                        "Column"
                            | "IsNull"
                            | "NotNull"
                            | "Eq"
                            | "Ne"
                            | "Goto"
                            | "Copy"
                            | "Affinity"
                    )
                })
                .filter(|next| next.opcode == "Column" && next.p1 == instr.p1)
                .filter_map(|next| {
                    let (_, read) = next.comment.split_once('=')?;
                    read.trim().strip_prefix(&prefix).map(str::to_string)
                })
                .collect();
            (ChildLookup::Walk, columns)
        }
        ("SeekGE" | "SeekGT" | "SeekLE" | "SeekLT", Object::Index { name, .. }) => {
            let span = instr.comment.split("key=[").nth(1)?.split(']').next()?;
            let (first, last) = span.split_once("..")?;
            let width =
                last.trim().parse::<usize>().ok()? + 1 - first.trim().parse::<usize>().ok()?;
            let columns = schema
                .index_columns
                .get(name)?
                .iter()
                .take(width)
                .cloned()
                .collect::<Option<BTreeSet<String>>>()?;
            (ChildLookup::Seek, columns)
        }
        (
            "SeekGE" | "SeekGT" | "SeekLE" | "SeekLT" | "SeekRowid" | "NotExists",
            Object::Table(_),
        ) => (ChildLookup::Seek, rowid()?),
        _ => return None,
    };
    Some(ChildAccess {
        table,
        columns,
        lookup,
    })
}

fn child_accesses(listing: &Listing, schema: &LookupSchema) -> Vec<ChildAccess> {
    let mut accesses = Vec::new();
    let main = listing.main();
    for (at, open) in main.iter().enumerate() {
        if open.opcode != "OpenRead" || !open.comment.trim_start().starts_with('=') {
            continue;
        }
        let Some(object) = schema.view.object_at_root(open.p2) else {
            continue;
        };
        let end = main[at + 1..]
            .iter()
            .position(|instr| instr.opcode == "Close" && instr.p1 == open.p1)
            .map_or(main.len(), |offset| at + 1 + offset);
        let block = &main[at + 1..end];
        if !block
            .iter()
            .any(|instr| instr.opcode == "FkCounter" && instr.p1 > 0)
        {
            continue;
        }
        if let Some(offset) = block
            .iter()
            .position(|instr| instr.p1 == open.p1 && positions_a_cursor(&instr.opcode))
        {
            accesses.extend(child_access(main, at + 1 + offset, object, schema));
        }
    }
    for program in listing.subprograms() {
        if !program
            .iter()
            .any(|instr| instr.opcode == "Halt" && instr.p4 == "fk action")
        {
            continue;
        }
        let mut cursors: HashMap<i64, &Object> = HashMap::new();
        for (at, instr) in program.iter().enumerate() {
            if matches!(instr.opcode.as_str(), "OpenRead" | "OpenWrite") {
                if let Some(object) = schema.view.object_at_root(instr.p2) {
                    cursors.insert(instr.p1, object);
                }
            } else if positions_a_cursor(&instr.opcode) {
                if let Some(object) = cursors.get(&instr.p1) {
                    accesses.extend(child_access(program, at, object, schema));
                }
                break;
            }
        }
    }
    accesses
}

struct ForeignKeyLookup {
    child: String,
    columns: Vec<String>,
    parent: String,
    on_delete: String,
    lookup: Option<ChildLookup>,
}

impl ForeignKeyLookup {
    fn render(&self) -> String {
        format!(
            "{}({}) -> {} (ON DELETE {})",
            self.child,
            self.columns.join(", "),
            self.parent,
            self.on_delete
        )
    }
}

async fn foreign_key_lookups(db: &LocalDb) -> Vec<ForeignKeyLookup> {
    let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    let tables = db
        .query_all(
            "SELECT name FROM sqlite_master WHERE type = 'table' \
             AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso_internal_%' \
             ORDER BY name",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let mut keys = Vec::new();
    let mut index_columns = HashMap::new();
    let mut rowid_alias = HashMap::new();
    for table in &tables {
        let mut fk_rows = db
            .query_all(
                format!("PRAGMA foreign_key_list({})", quote(table)),
                (),
                |row| {
                    Ok((
                        row.i64(0)?,
                        row.i64(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.text(6)?,
                    ))
                },
            )
            .await
            .unwrap();
        fk_rows.sort_by_key(|(id, seq, ..)| (*id, *seq));
        let mut by_id: BTreeMap<i64, ForeignKeyLookup> = BTreeMap::new();
        for (id, _seq, parent, from, on_delete) in fk_rows {
            by_id
                .entry(id)
                .or_insert_with(|| ForeignKeyLookup {
                    child: table.clone(),
                    columns: Vec::new(),
                    parent,
                    on_delete: on_delete.to_ascii_uppercase(),
                    lookup: None,
                })
                .columns
                .push(from);
        }
        keys.extend(by_id.into_values());

        let indexes = db
            .query_all(format!("PRAGMA index_list({})", quote(table)), (), |row| {
                row.text(1)
            })
            .await
            .unwrap();
        for index in indexes {
            let mut columns = db
                .query_all(format!("PRAGMA index_info({})", quote(&index)), (), |row| {
                    Ok((row.i64(0)?, row.opt_text(2)?))
                })
                .await
                .unwrap();
            columns.sort_by_key(|(seqno, _)| *seqno);
            index_columns.insert(index, columns.into_iter().map(|(_, name)| name).collect());
        }
        let primary_key = db
            .query_all(format!("PRAGMA table_info({})", quote(table)), (), |row| {
                Ok((row.text(1)?, row.text(2)?, row.i64(5)?))
            })
            .await
            .unwrap()
            .into_iter()
            .filter(|(_, _, pk)| *pk > 0)
            .collect::<Vec<_>>();
        if let [(name, kind, _)] = primary_key.as_slice() {
            if kind.eq_ignore_ascii_case("INTEGER") {
                rowid_alias.insert(table.clone(), name.clone());
            }
        }
    }

    let parents: Vec<String> = keys
        .iter()
        .map(|key| key.parent.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let (view, listings) = db
        .read(move |conn| {
            Box::pin(async move {
                let view = SchemaView::load(conn, &[]).await?;
                let mut listings = HashMap::new();
                for parent in parents {
                    let sql = format!("DELETE FROM {} WHERE rowid = ?", quote(&parent));
                    listings.insert(parent, explain(conn, &sql).await?);
                }
                Ok((view, listings))
            })
        })
        .await
        .unwrap();
    let schema = LookupSchema {
        view,
        index_columns,
        rowid_alias,
    };
    let accesses: HashMap<&String, Vec<ChildAccess>> = listings
        .iter()
        .map(|(parent, listing)| (parent, child_accesses(listing, &schema)))
        .collect();

    for key in &mut keys {
        let wanted: BTreeSet<String> = key.columns.iter().cloned().collect();
        let matched = accesses[&key.parent].iter().filter(|access| {
            access.table == key.child
                && match access.lookup {
                    ChildLookup::Seek => access.columns == wanted,
                    ChildLookup::Walk => wanted.is_subset(&access.columns),
                }
        });
        key.lookup = matched
            .map(|access| access.lookup)
            .max_by_key(|lookup| *lookup == ChildLookup::Walk);
    }
    keys.sort_by_key(ForeignKeyLookup::render);
    keys
}

const PENDING_PARENT_DELETE_WALKS: &[(&str, &str, &str, &str, &str)] = &[];

#[tokio::test]
async fn every_parent_delete_seeks_its_children() {
    let private = migrated_db().await.unwrap();
    let mut walking = Vec::new();
    let mut unmeasured = Vec::new();
    let mut pending_seen = BTreeSet::new();
    let lineage = "private";
    for key in foreign_key_lookups(&private).await {
        match key.lookup {
            Some(ChildLookup::Seek) => {}
            None => unmeasured.push(format!("{lineage}: {}", key.render())),
            Some(ChildLookup::Walk) => {
                let columns = key.columns.join(", ");
                let pending = PENDING_PARENT_DELETE_WALKS.iter().position(
                    |(pending_lineage, child, pending_columns, parent, _)| {
                        *pending_lineage == lineage
                            && *child == key.child
                            && *pending_columns == columns
                            && *parent == key.parent
                    },
                );
                match pending {
                    Some(index) => {
                        pending_seen.insert(index);
                    }
                    None => walking.push(format!("{lineage}: {}", key.render())),
                }
            }
        }
    }
    let stale: Vec<String> = PENDING_PARENT_DELETE_WALKS
        .iter()
        .enumerate()
        .filter(|(index, _)| !pending_seen.contains(index))
        .map(|(_, (lineage, child, columns, parent, owner))| {
            format!("{lineage}: {child}({columns}) -> {parent} ({owner})")
        })
        .collect();
    assert!(
        unmeasured.is_empty(),
        "the parent delete's EXPLAIN shows no child access for these foreign keys, so \
         the census cannot say whether they seek; read the listing and teach \
         `child_accesses` its shape:\n  {}",
        unmeasured.join("\n  ")
    );
    assert!(
        stale.is_empty(),
        "these pending parent-delete walks now seek; remove them from \
         PENDING_PARENT_DELETE_WALKS: {stale:?}"
    );
    assert!(
        walking.is_empty(),
        "{} foreign key(s) are walked on a parent delete, so each delete reads the whole \
         child table. Give the child a dedicated full index (no WHERE) on the key \
         column(s) in a migration, and confirm the walk is gone:\n  {}",
        walking.len(),
        walking.join("\n  ")
    );
}

#[tokio::test]
async fn the_census_reads_each_childs_lookup_from_the_bytecode() {
    let db = migrated_db().await.unwrap();
    db.execute_script(
        "CREATE TABLE census_parent (id TEXT PRIMARY KEY);
             CREATE TABLE census_indexed_child (
                 id INTEGER PRIMARY KEY,
                 parent_id TEXT REFERENCES census_parent(id) ON DELETE CASCADE
             );
             CREATE INDEX idx_census_indexed_child_parent ON census_indexed_child(parent_id);
             CREATE TABLE census_unindexed_child (
                 id INTEGER PRIMARY KEY,
                 parent_id TEXT REFERENCES census_parent(id)
             );",
    )
    .await
    .unwrap();
    let lookups: BTreeMap<String, Option<ChildLookup>> = foreign_key_lookups(&db)
        .await
        .into_iter()
        .filter(|key| key.parent == "census_parent")
        .map(|key| (key.child, key.lookup))
        .collect();
    assert_eq!(
        lookups,
        BTreeMap::from([
            ("census_indexed_child".to_string(), Some(ChildLookup::Seek)),
            (
                "census_unindexed_child".to_string(),
                Some(ChildLookup::Walk)
            ),
        ])
    );
}
