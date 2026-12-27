use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};

use cairn_db::storage::{queue_external, ExternalDoc, ExternalEntry, ExternalOp, ExternalSource};

use crate::search::catalog;
use cairn_core::internal::resource_support::sql_schema::{
    schema_projection, ForeignKey, TableProjection,
};
use cairn_core::models::SearchContentType;
use cairn_core_base::projects::ownership::project_owned;
use cairn_core_base::storage::{DbResult, LocalDb};

pub const SOURCE: &str = "db_tables";

const SCOPE: &str = "";

pub struct DbTables;

pub async fn documents(db: &LocalDb) -> DbResult<Vec<ExternalDoc>> {
    let tables = schema_projection(db).await?;
    let owned = owned_tables(&tables);
    Ok(tables
        .iter()
        .filter(|table| !catalog::in_table_family(&table.name))
        .map(|table| document(table, owned.contains(&table.name)))
        .collect())
}

fn owned_tables(tables: &[TableProjection]) -> BTreeSet<String> {
    let columns: BTreeMap<String, Vec<String>> = tables
        .iter()
        .map(|table| {
            let names = table
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect();
            (table.name.clone(), names)
        })
        .collect();
    let references: Vec<(String, String)> = tables
        .iter()
        .flat_map(|table| &table.references)
        .map(|key| (key.from_table.clone(), key.to_table.clone()))
        .collect();
    project_owned(&columns, &references)
}

fn document(table: &TableProjection, owned: bool) -> ExternalDoc {
    let entry = catalog::entry(&table.name).map(|(_, entry)| entry);
    let title = match entry {
        Some(entry) => format!("{}: {}", table.name, entry.about),
        None => table.name.clone(),
    };
    let mut body = format!("{title}\n");
    if let Some(rows) = entry.and_then(|entry| entry.rows) {
        body.push_str(&format!("read its rows at {rows}\n"));
    }
    body.push_str(if owned {
        "rows belong to a project\n"
    } else {
        "rows belong to the workspace\n"
    });
    body.push_str("columns:\n");
    for column in &table.columns {
        body.push_str(&column.name);
        if !column.decl_type.is_empty() {
            body.push_str(&format!(" {}", column.decl_type));
        }
        if let Some(position) = column.key_position {
            body.push_str(&format!(", primary key {position}"));
        }
        if let Some(unit) = entry.and_then(|entry| entry.unit_of(&column.name)) {
            body.push_str(&format!(", {}", unit.label()));
        }
        body.push('\n');
    }
    push_edges(
        &mut body,
        "references",
        &table.references,
        ForeignKey::outgoing,
    );
    push_edges(
        &mut body,
        "referenced by",
        &table.referenced_by,
        ForeignKey::incoming,
    );
    ExternalDoc {
        content_type: SearchContentType::DbTable,
        key: table.name.clone(),
        title,
        body,
        created_at: 0,
    }
}

fn push_edges(
    body: &mut String,
    label: &str,
    edges: &[ForeignKey],
    render: fn(&ForeignKey) -> String,
) {
    for edge in edges {
        body.push_str(&format!("{label} {}\n", render(edge)));
    }
}

pub async fn stamp(db: &LocalDb) -> DbResult<String> {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    for document in documents(db).await? {
        document.key.hash(&mut hasher);
        document.title.hash(&mut hasher);
        document.body.hash(&mut hasher);
    }
    Ok(format!("{:016x}", hasher.finish()))
}

#[doc(hidden)]
pub async fn sweep(db: &LocalDb) -> DbResult<()> {
    let current = stamp(db).await?;
    if super::cursor(db, SOURCE, SCOPE).await?.as_deref() == Some(current.as_str()) {
        return Ok(());
    }
    queue_external(
        db,
        vec![ExternalEntry {
            source_table: SOURCE,
            content_type: SearchContentType::DbTable,
            source_id: SCOPE.to_string(),
            op: ExternalOp::Resync,
        }],
    )
    .await?;
    super::set_cursor(db, SOURCE, SCOPE, &current).await
}

#[async_trait::async_trait]
impl ExternalSource for DbTables {
    fn source_table(&self) -> &'static str {
        SOURCE
    }

    fn content_types(&self) -> &'static [SearchContentType] {
        &[SearchContentType::DbTable]
    }

    async fn scopes(&self, _db: &LocalDb) -> DbResult<Vec<String>> {
        Ok(vec![SCOPE.to_string()])
    }

    async fn documents(
        &self,
        db: &LocalDb,
        scope: &str,
        keys: Option<&[String]>,
    ) -> DbResult<Vec<ExternalDoc>> {
        if scope != SCOPE {
            return Ok(Vec::new());
        }
        Ok(documents(db)
            .await?
            .into_iter()
            .filter(|document| keys.is_none_or(|keys| keys.contains(&document.key)))
            .collect())
    }
}
