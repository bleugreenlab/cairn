use tantivy::schema::{Field, NumericOptions, Schema, FAST, STORED, STRING, TEXT};

use crate::storage::DbResult;

#[derive(Debug, Clone, Copy)]
pub(super) struct SearchFields {
    pub(super) source_key: Field,
    pub(super) source_id: Field,
    pub(super) content_type: Field,
    pub(super) project_id: Field,
    pub(super) issue_id: Field,
    pub(super) job_id: Field,
    pub(super) thread_id: Field,
    pub(super) role: Field,
    pub(super) title: Field,
    pub(super) body: Field,
    pub(super) operator_authored: Option<Field>,
    pub(super) created_at: Field,
}

pub(super) fn search_schema(with_operator_authored: bool) -> Schema {
    let mut builder = Schema::builder();
    let stored_string = STRING | STORED;
    builder.add_text_field("source_key", stored_string.clone() | FAST);
    builder.add_text_field("source_id", stored_string.clone());
    builder.add_text_field("content_type", stored_string.clone());
    builder.add_text_field("project_id", stored_string.clone());
    builder.add_text_field("issue_id", stored_string.clone());
    builder.add_text_field("job_id", stored_string.clone());
    builder.add_text_field("thread_id", stored_string.clone());
    builder.add_text_field("role", stored_string);
    builder.add_text_field("title", TEXT | STORED);
    builder.add_text_field("body", TEXT | STORED);
    if with_operator_authored {
        builder.add_text_field("operator_authored", TEXT | STORED);
    }
    builder.add_i64_field(
        "created_at",
        NumericOptions::default().set_stored().set_fast(),
    );

    builder.build()
}

pub(super) fn search_fields(schema: &Schema) -> DbResult<SearchFields> {
    Ok(SearchFields {
        source_key: schema.get_field("source_key")?,
        source_id: schema.get_field("source_id")?,
        content_type: schema.get_field("content_type")?,
        project_id: schema.get_field("project_id")?,
        issue_id: schema.get_field("issue_id")?,
        job_id: schema.get_field("job_id")?,
        thread_id: schema.get_field("thread_id")?,
        role: schema.get_field("role")?,
        title: schema.get_field("title")?,
        body: schema.get_field("body")?,
        operator_authored: schema.get_field("operator_authored").ok(),
        created_at: schema.get_field("created_at")?,
    })
}
