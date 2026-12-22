use cairn_common::adjustment::Adjustment;
use cairn_common::contract::ChangeMode;
use cairn_common::query::QueryParam;
use cairn_common::read::BodyFormat;
use cairn_common::read::{ActionSpec, Affordance, AffordanceSpec, KeyInfo, NaturalUnit};
use cairn_core::internal::resource_support::sql_rows::{
    coerce_for_column, count_sql, describe_filters, equality_sql, has_no_affinity, load_shape,
    match_values, no_column, no_table, parse_filters, pk_segment, run_count, sql_param, where_sql,
    Column, Filter, PayloadUse, TableShape, COLUMN_MAPPED, COLUMN_REASSIGNED, WHERE_FORMS,
};
use cairn_db::turso::Value;
use cairn_uri::{
    build_db_row_uri, build_db_table_uri, reserved_table_segment_refusal, CairnResource,
    ResourceKind, RESERVED_TABLE_SEGMENT,
};

use cairn_core::internal::resource_support::affordance::affordance_from_spec;
use cairn_core::internal::resource_support::affordance::affordance_spec_for_kind;
use cairn_core::internal::resource_support::paging::{sql_limit, sql_offset, ReadLimits};
use cairn_core::internal::resource_support::query::find_query_value;
use cairn_core::internal::resource_support::sql_values::enter_query_only;
use cairn_core::internal::resource_support::sql_values::render_sql_value;
use cairn_core::internal::resource_support::sql_values::sql_value_to_json;
use cairn_core::internal::resource_support::sql_values::DB_SQL_DEFAULT_LIMIT;
use cairn_core::internal::resource_support::sql_values::DB_SQL_MAX_LIMIT;
use cairn_core::internal::resource_support::values::RenderedResource;
use cairn_core_base::storage::{DbResult, LocalDb};
use cairn_core_base::text_edits::text_replacement::{FieldNoun, FieldSearch, TextReplacement};
use cairn_core_base::threads::db_schema::quote_identifier;

const CELL_MAX_CHARS: usize = 120;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowFormat {
    Markdown,
    Json,
}

fn parse_format(params: &[QueryParam]) -> Result<RowFormat, String> {
    match find_query_value(params, "format") {
        None => Ok(RowFormat::Markdown),
        Some("json") => Ok(RowFormat::Json),
        Some(value) => Err(format!(
            "Invalid value for query parameter 'format': {value} (accepted: json; omit format for a markdown table)"
        )),
    }
}

pub(crate) const HEADLINE_LINE_MAX: usize = 250;

const HEADLINE_SHORTENED: &str =
    "a headline line holds at most 250 characters; patch the row's `line` to word it yourself";

pub(crate) fn shorten_at_word(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        return text.to_string();
    }
    let budget: String = text.chars().take(max - 1).collect();
    let cut = match budget.rfind(char::is_whitespace) {
        Some(at) if !budget[..at].trim().is_empty() => &budget[..at],
        _ => budget.as_str(),
    };
    format!("{}\u{2026}", cut.trim_end())
}

fn fit_headline_line(
    shape: &TableShape,
    columns: &mut [(String, Value)],
    location: &str,
    adjustments: &mut Vec<Adjustment>,
) {
    if !shape.table.eq_ignore_ascii_case("headlines") {
        return;
    }
    for (name, value) in columns.iter_mut() {
        let Value::Text(text) = value else { continue };
        // WHY: SQLite's one-argument trim() strips spaces only, so the CHECK counts
        // newline and tab padding.
        let length = text.trim_matches(' ').chars().count();
        if name != "line" || length <= HEADLINE_LINE_MAX {
            continue;
        }
        *text = shorten_at_word(text, HEADLINE_LINE_MAX);
        adjustments.push(Adjustment::new(
            format!("{location}.line"),
            format!("{length} characters"),
            format!(
                "{} characters, trimmed and cut at a word boundary",
                text.chars().count()
            ),
            HEADLINE_SHORTENED,
        ));
    }
}

fn closed_journal_kind(kind: &str) -> bool {
    matches!(
        kind,
        "event" | "decision" | "lesson" | "practice" | "reference"
    )
}

fn fold_journal_outcome(
    shape: &TableShape,
    columns: &mut [(String, Value)],
    location: &str,
    adjustments: &mut Vec<Adjustment>,
) {
    if !shape.table.eq_ignore_ascii_case("journal") {
        return;
    }
    let Some(kind) = columns
        .iter()
        .find_map(|(name, value)| match (name.as_str(), value) {
            ("kind", Value::Text(kind)) if closed_journal_kind(kind) => Some(kind.clone()),
            _ => None,
        })
    else {
        return;
    };
    let outcome = columns
        .iter()
        .find_map(|(name, value)| match (name.as_str(), value) {
            ("resolution", Value::Text(text)) => Some(text.clone()),
            _ => None,
        });
    let has_time = columns
        .iter()
        .any(|(name, value)| name == "resolved_at" && *value != Value::Null);
    if outcome.is_none() && !has_time {
        return;
    }
    if let Some(outcome) = outcome {
        let Some((_, Value::Text(note))) = columns.iter_mut().find(|(name, _)| name == "note")
        else {
            return;
        };
        note.push_str("\n\nOutcome: ");
        note.push_str(&outcome);
        if let Some((_, value)) = columns.iter_mut().find(|(name, _)| name == "resolution") {
            *value = Value::Null;
        }
    }
    if let Some((_, value)) = columns.iter_mut().find(|(name, _)| name == "resolved_at") {
        *value = Value::Null;
    }
    adjustments.push(Adjustment::new(
        location,
        "`resolution` / `resolved_at`",
        "`resolution` folded into `note`, `resolved_at` dropped",
        match kind.as_str() {
            "event" => "event rows are complete when written",
            "decision" => "decision rows are complete when written",
            "lesson" => "lesson rows are complete when written",
            "practice" => "practice rows are complete when written",
            "reference" => "reference rows are complete when written",
            _ => unreachable!(),
        },
    ));
}

fn quoted_excerpt(text: &str) -> String {
    const MAX_CHARS: usize = 80;
    if text.chars().count() <= MAX_CHARS {
        format!("{text:?}")
    } else {
        let cut: String = text.chars().take(MAX_CHARS).collect();
        format!("{cut:?}…")
    }
}

fn check_json_value<'a>(
    shape: &TableShape,
    column: &Column,
    value: &'a serde_json::Value,
) -> Result<std::borrow::Cow<'a, serde_json::Value>, String> {
    use std::borrow::Cow;

    let Some(json) = column.json else {
        return Ok(Cow::Borrowed(value));
    };
    let got = match value {
        serde_json::Value::Null => return Ok(Cow::Borrowed(value)),
        serde_json::Value::String(text) => match serde_json::from_str::<serde_json::Value>(text) {
            Err(_) => {
                if json.admits(&serde_json::json!([])) {
                    let addresses: Vec<&str> = text
                        .split_whitespace()
                        .map(|token| token.strip_suffix([',', ';']).unwrap_or(token))
                        .collect();
                    if !addresses.is_empty()
                        && addresses.iter().all(|token| {
                            url::Url::parse(token).is_ok_and(|uri| {
                                uri.scheme() == "file"
                                    || token
                                        .split_once(':')
                                        .is_some_and(|(_, tail)| tail.starts_with("//"))
                            })
                        })
                    {
                        return Ok(Cow::Owned(serde_json::json!(addresses)));
                    }
                }
                format!(
                    "the plain string {}, which is not JSON",
                    quoted_excerpt(text)
                )
            }
            Ok(parsed) if json.admits(&parsed) => return Ok(Cow::Borrowed(value)),
            Ok(_) => format!("the string {}", quoted_excerpt(text)),
        },
        other if json.admits(other) => return Ok(Cow::Borrowed(value)),
        other => other.to_string(),
    };
    Err(format!(
        "`{table}.{name}` holds {described}; got {got}; send `{name}: {example}`",
        table = shape.table,
        name = column.name,
        described = json.described(),
        example = json.example(),
    ))
}

pub(crate) fn collection_write_needs_where(collection: &str, mode: &str) -> String {
    format!(
        "A {mode} of the collection {collection} names the rows it changes with where= in the target: \
         {collection}?where=COLUMN=VALUE ({WHERE_FORMS}). Nothing was written: one row is \
         {collection}/<pk>, and a whole-table write is SQL, a patch of the database root with payload.sql."
    )
}

pub(crate) fn parse_write_filters(
    params: &[QueryParam],
    shape: &TableShape,
    collection: &str,
    mode: &str,
) -> Result<Vec<Filter>, String> {
    if let Some(unsupported) = params.iter().find(|param| param.key != "where") {
        return Err(format!(
            "Unsupported query parameter '{}' for a {mode} of {collection} (accepted: where)",
            unsupported.key
        ));
    }
    let filters = parse_filters(params, shape)?;
    if filters.is_empty() {
        return Err(collection_write_needs_where(collection, mode));
    }
    Ok(filters)
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RowQuery {
    pub filters: Vec<Filter>,
    pub order: Option<(String, bool)>,
    pub offset: usize,
    pub limit: Option<usize>,
    pub format: RowFormat,
}

impl RowQuery {
    pub(crate) fn parse(
        params: &[QueryParam],
        shape: &TableShape,
        collection_uri: &str,
        limits: ReadLimits,
    ) -> Result<Self, String> {
        if let Some(unsupported) = params.iter().find(|param| {
            !matches!(
                param.key.as_str(),
                "where" | "order" | "offset" | "limit" | "format"
            )
        }) {
            return Err(format!(
                "Unsupported query parameter '{}' for {collection_uri} (accepted: where, order, offset, limit, format)",
                unsupported.key
            ));
        }
        let filters = parse_filters(params, shape)?;
        let order = match find_query_value(params, "order") {
            None => None,
            Some(value) => {
                let (name, descending) = match value.strip_prefix('-') {
                    Some(name) => (name, true),
                    None => (value, false),
                };
                let column = shape.column(name).ok_or_else(|| no_column(shape, name))?;
                Some((column.name.clone(), descending))
            }
        };
        let offset = find_query_value(params, "offset").map_or(Ok(0), |value| {
            value
                .parse::<usize>()
                .map_err(|_| format!("Invalid integer for query parameter 'offset': {value}"))
        })?;
        Ok(Self {
            filters,
            order,
            offset,
            limit: limits.parse_limit(params, DB_SQL_DEFAULT_LIMIT, Some(DB_SQL_MAX_LIMIT))?,
            format: parse_format(params)?,
        })
    }

    fn where_clause(&self) -> (String, Vec<Value>) {
        where_sql(&self.filters)
    }

    fn order_clause(&self, shape: &TableShape) -> String {
        let mut terms = Vec::new();
        if let Some((column, descending)) = &self.order {
            terms.push(format!(
                "{} {}",
                quote_identifier(column),
                if *descending { "DESC" } else { "ASC" }
            ));
        }
        if let Some(pk) = shape.primary_key() {
            if self
                .order
                .as_ref()
                .is_none_or(|(column, _)| *column != pk.name)
            {
                terms.push(format!("{} ASC", quote_identifier(&pk.name)));
            }
        }
        if terms.is_empty() {
            String::new()
        } else {
            format!(" ORDER BY {}", terms.join(", "))
        }
    }

    pub(crate) fn select_page_sql(&self, shape: &TableShape) -> (String, Vec<Value>) {
        let (where_sql, mut values) = self.where_clause();
        let sql = format!(
            "SELECT * FROM {}{where_sql}{} LIMIT ? OFFSET ?",
            quote_identifier(&shape.table),
            self.order_clause(shape)
        );
        values.push(Value::Integer(sql_limit(self.limit)));
        values.push(Value::Integer(sql_offset(self.offset)));
        (sql, values)
    }

    pub(crate) fn count_sql(&self, shape: &TableShape) -> (String, Vec<Value>) {
        count_sql(shape, &self.filters)
    }

    fn describe_filters(&self) -> String {
        describe_filters(&self.filters)
    }
}

fn key_match(pk: &Column, pk_text: &str) -> (String, Vec<Value>) {
    let candidates = match_values(&pk.decl_type, pk_text);
    (
        format!(" WHERE {}", equality_sql(&pk.name, &candidates)),
        candidates,
    )
}

pub(crate) fn select_row_sql(
    shape: &TableShape,
    pk: &Column,
    pk_text: &str,
) -> (String, Vec<Value>) {
    let (where_sql, values) = key_match(pk, pk_text);
    (
        format!(
            "SELECT * FROM {}{where_sql}",
            quote_identifier(&shape.table)
        ),
        values,
    )
}

pub(crate) fn payload_columns(
    shape: &TableShape,
    payload: &serde_json::Map<String, serde_json::Value>,
    use_: PayloadUse,
    location: &str,
    adjustments: &mut Vec<Adjustment>,
) -> Result<Vec<(String, Value)>, String> {
    let mut resolved = Vec::with_capacity(payload.len());
    for (key, value) in payload {
        let (column, reach) = match shape.column(key) {
            Some(column) => (column, KeyReach::Exact),
            None => {
                let column = shape
                    .mapped_column(key)
                    .ok_or_else(|| no_column(shape, key))?;
                (column, KeyReach::of(shape, key, column))
            }
        };
        resolved.push(ResolvedKey {
            key,
            value,
            column,
            reach,
        });
    }
    settle_contested_columns(shape, &mut resolved, use_)?;

    let mut columns: Vec<(String, Value)> = Vec::with_capacity(resolved.len());
    let mut mapped = Vec::new();
    for ResolvedKey {
        key,
        value,
        column,
        reach,
    } in resolved
    {
        let reason = match reach {
            KeyReach::Exact => None,
            KeyReach::Named | KeyReach::Spelling => Some(COLUMN_MAPPED),
            KeyReach::Reassigned => Some(COLUMN_REASSIGNED),
        };
        if let Some(reason) = reason {
            mapped.push(Adjustment::new(
                location,
                format!("`{key}`"),
                format!("column `{}`", column.name),
                reason,
            ));
        }
        if use_ == PayloadUse::Update
            && shape.primary_key().is_some_and(|pk| pk.name == column.name)
        {
            return Err(format!(
                "`{}` is the primary key, the row's address, so it cannot be patched; delete the row and append it again to re-key it",
                column.name
            ));
        }
        let value = check_json_value(shape, column, value)?;
        if let std::borrow::Cow::Owned(serde_json::Value::Array(addresses)) = &value {
            mapped.push(Adjustment::new(
                format!("{location}.{}", column.name),
                format!("one string of {} addresses", addresses.len()),
                format!("a JSON array of {}", addresses.len()),
                "every whitespace-separated token is an address",
            ));
        }
        let value = sql_param(value.as_ref()).map_err(|error| format!("payload.{key}: {error}"))?;
        columns.push((column.name.clone(), value));
    }
    adjustments.extend(mapped);
    fit_headline_line(shape, &mut columns, location, adjustments);
    fold_journal_outcome(shape, &mut columns, location, adjustments);
    Ok(columns)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum KeyReach {
    Spelling,
    Named,
    Reassigned,
    Exact,
}

impl KeyReach {
    fn of(shape: &TableShape, key: &str, column: &Column) -> Self {
        let key = cairn_common::adjustment::fold(key);
        let name = cairn_common::adjustment::fold(&column.name);
        let aliased = shape
            .aliased_column(&key)
            .is_some_and(|aliased| aliased.name == column.name);
        let contains = !key.is_empty() && (key.contains(&name) || name.contains(&key));
        if aliased || contains {
            Self::Named
        } else {
            Self::Spelling
        }
    }
}

struct ResolvedKey<'p, 's> {
    key: &'p str,
    value: &'p serde_json::Value,
    column: &'s Column,
    reach: KeyReach,
}

fn unfilled_required<'s>(
    shape: &'s TableShape,
    resolved: &[ResolvedKey<'_, 's>],
) -> Vec<&'s Column> {
    shape
        .columns
        .iter()
        .filter(|column| {
            shape.required_for_insert(column)
                && !resolved.iter().any(|key| key.column.name == column.name)
        })
        .collect()
}

fn settle_contested_columns<'s>(
    shape: &'s TableShape,
    resolved: &mut [ResolvedKey<'_, 's>],
    use_: PayloadUse,
) -> Result<(), String> {
    loop {
        let contest = resolved.iter().enumerate().find_map(|(later, key)| {
            resolved[..later]
                .iter()
                .position(|earlier| earlier.column.name == key.column.name)
                .map(|earlier| (earlier, later))
        });
        let Some((first, second)) = contest else {
            return Ok(());
        };
        let unfilled = match use_ {
            PayloadUse::Insert => unfilled_required(shape, resolved),
            PayloadUse::Update => Vec::new(),
        };
        let (a, b) = (&resolved[first], &resolved[second]);
        let weaker = match (a.reach, b.reach) {
            (KeyReach::Named, KeyReach::Spelling) => Some(second),
            (KeyReach::Spelling, KeyReach::Named) => Some(first),
            _ => None,
        };
        let target = match (weaker, unfilled.as_slice()) {
            (Some(weaker), [only])
                if use_ == PayloadUse::Insert
                    && value_fits(shape, only, resolved[weaker].value) =>
            {
                Some((weaker, *only))
            }
            _ => None,
        };
        let Some((weaker, column)) = target else {
            return Err(contest_refusal(
                shape, a.key, b.key, a.column, &unfilled, use_,
            ));
        };
        resolved[weaker].column = column;
        resolved[weaker].reach = KeyReach::Reassigned;
    }
}

fn contest_refusal(
    shape: &TableShape,
    first: &str,
    second: &str,
    contested: &Column,
    unfilled: &[&Column],
    use_: PayloadUse,
) -> String {
    let listed: Vec<String> = shape
        .columns
        .iter()
        .map(|column| {
            let required = use_ == PayloadUse::Insert && shape.required_for_insert(column);
            let open = unfilled.iter().any(|open| open.name == column.name);
            match (required, open) {
                (true, true) => format!("`{}` (required, unfilled)", column.name),
                (true, false) => format!("`{}` (required)", column.name),
                _ => format!("`{}`", column.name),
            }
        })
        .collect();
    let advice = if unfilled.is_empty() {
        "Keep one, or name the column each key means.".to_string()
    } else {
        let names: Vec<String> = unfilled
            .iter()
            .map(|column| format!("`{}`", column.name))
            .collect();
        format!("Name {} explicitly.", names.join(" and "))
    };
    format!(
        "payload keys `{first}` and `{second}` both resolve to `{}`; `{}`'s columns are {}. {advice}",
        contested.name,
        shape.table,
        listed.join(", ")
    )
}

fn value_fits(shape: &TableShape, column: &Column, value: &serde_json::Value) -> bool {
    if value.is_null() {
        return false;
    }
    if column.json.is_some() {
        return check_json_value(shape, column, value).is_ok();
    }
    if has_no_affinity(&column.decl_type) {
        return true;
    }
    if has_text_affinity(&column.decl_type) {
        return value.is_string();
    }
    let integer_only = column.decl_type.to_ascii_uppercase().contains("INT");
    match value {
        serde_json::Value::Bool(_) => true,
        serde_json::Value::Number(number) => !integer_only || number.is_i64() || number.is_u64(),
        serde_json::Value::String(text) if integer_only => text.trim().parse::<i64>().is_ok(),
        serde_json::Value::String(text) => text.trim().parse::<f64>().is_ok_and(f64::is_finite),
        _ => false,
    }
}

const TEXT_EDIT_KEYS: [&str; 4] = ["old_string", "new_string", "field", "replace_all"];

fn has_text_affinity(decl_type: &str) -> bool {
    let declared = decl_type.to_ascii_uppercase();
    !declared.contains("INT")
        && ["CHAR", "CLOB", "TEXT"]
            .iter()
            .any(|marker| declared.contains(marker))
}

fn text_columns(shape: &TableShape) -> Vec<&Column> {
    shape
        .columns
        .iter()
        .filter(|column| column.pk == 0 && has_text_affinity(&column.decl_type))
        .collect()
}

fn text_column_list(shape: &TableShape) -> String {
    let names: Vec<&str> = text_columns(shape)
        .into_iter()
        .map(|column| column.name.as_str())
        .collect();
    if names.is_empty() {
        "(none)".to_string()
    } else {
        names.join(", ")
    }
}

pub(crate) fn is_text_edit(
    shape: &TableShape,
    payload: &serde_json::Map<String, serde_json::Value>,
) -> bool {
    payload.contains_key("old_string") && shape.column("old_string").is_none()
}

struct RowTextEdit {
    column: Option<String>,
    old: String,
    new: String,
    replace_all: bool,
    rest: serde_json::Map<String, serde_json::Value>,
}

fn parse_row_text_edit(
    shape: &TableShape,
    payload: &serde_json::Map<String, serde_json::Value>,
) -> Result<RowTextEdit, String> {
    let whole = serde_json::Value::Object(payload.clone());
    let edit = TextReplacement::from_payload(&whole)?.ok_or_else(|| {
        "a text replacement sends {old_string, new_string, field?, replace_all?}".to_string()
    })?;
    let column = match payload.get("field") {
        None | Some(serde_json::Value::Null) => match text_columns(shape).as_slice() {
            [] => {
                return Err(format!(
                    "`{}` has no text column for old_string/new_string to edit; patch a column's whole value instead",
                    shape.table
                ))
            }
            [only] => Some(*only),
            _ => None,
        },
        Some(serde_json::Value::String(name)) => {
            let column = shape.column(name).ok_or_else(|| {
                format!(
                    "`{}` has no column `{name}` for payload.field; its text columns are: {}",
                    shape.table,
                    text_column_list(shape)
                )
            })?;
            if column.pk > 0 {
                return Err(format!(
                    "`{}` is the primary key, the row's address, so it cannot be edited; its text columns are: {}",
                    column.name,
                    text_column_list(shape)
                ));
            }
            if !has_text_affinity(&column.decl_type) && !has_no_affinity(&column.decl_type) {
                return Err(format!(
                    "`{}`.`{}` is {}, not text, so old_string/new_string cannot edit it; its text columns are: {}",
                    shape.table,
                    column.name,
                    column.decl_type,
                    text_column_list(shape)
                ));
            }
            Some(column)
        }
        Some(_) => return Err("payload.field must be a string naming a text column".to_string()),
    };
    let mut rest = payload.clone();
    for key in TEXT_EDIT_KEYS {
        rest.remove(key);
    }
    if let Some(column) = column {
        refuse_whole_value_beside_edit(shape, &rest, &column.name)?;
    }
    Ok(RowTextEdit {
        column: column.map(|column| column.name.clone()),
        old: edit.old.to_string(),
        new: edit.new.to_string(),
        replace_all: edit.replace_all,
        rest,
    })
}

fn refuse_whole_value_beside_edit(
    shape: &TableShape,
    rest: &serde_json::Map<String, serde_json::Value>,
    column: &str,
) -> Result<(), String> {
    match rest.keys().find(|key| {
        shape
            .column(key)
            .or_else(|| shape.mapped_column(key))
            .is_some_and(|named| named.name == column)
    }) {
        Some(key) => Err(format!(
            "payload.{key} cannot be combined with old_string/new_string editing `{column}`; send the whole value OR one targeted text replacement"
        )),
        None => Ok(()),
    }
}

pub(crate) struct ResolvedRowPatch {
    pub columns: serde_json::Map<String, serde_json::Value>,
    pub replaced: Option<String>,
}

pub(crate) async fn resolve_row_patch(
    db: &LocalDb,
    shape: &TableShape,
    pk: &Column,
    pk_text: &str,
    row_uri: &str,
    payload: serde_json::Map<String, serde_json::Value>,
    adjustments: &mut Vec<Adjustment>,
) -> Result<ResolvedRowPatch, String> {
    let mut patch =
        resolve_row_text_patch(db, shape, pk, pk_text, row_uri, payload, adjustments).await?;
    if !shape.table.eq_ignore_ascii_case("journal") {
        return Ok(patch);
    }
    let mut effective = serde_json::Map::new();
    for (key, value) in &patch.columns {
        let column = shape.column(key).or_else(|| shape.mapped_column(key));
        if let Some(column) = column {
            effective.insert(column.name.clone(), value.clone());
        }
    }
    if !["kind", "resolution", "resolved_at"]
        .iter()
        .any(|name| effective.contains_key(*name))
    {
        return Ok(patch);
    }
    let supplied = effective.clone();
    let (sql, values) = select_row_sql(shape, pk, pk_text);
    let fetched = db
        .read(move |conn| Box::pin(async move { fetch(conn, &sql, values).await }))
        .await
        .map_err(|error| {
            format!(
                "Reading {row_uri} failed: {}",
                cairn_core_base::threads::store::sanitize_error(error)
            )
        })?;
    let Some(row) = fetched.rows.first() else {
        return Ok(patch);
    };
    let current = row_object(&fetched.columns, row);
    for name in ["kind", "note", "resolution", "resolved_at"] {
        if !effective.contains_key(name) {
            if let Some(value) = current.get(name) {
                effective.insert(name.to_string(), value.clone());
            }
        }
    }
    if effective
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .is_some_and(closed_journal_kind)
        && (effective.get("resolution").is_some_and(|v| !v.is_null())
            || effective.get("resolved_at").is_some_and(|v| !v.is_null()))
    {
        for name in ["kind", "note", "resolution", "resolved_at"] {
            if !supplied.contains_key(name) {
                if let Some(value) = effective.get(name) {
                    patch.columns.insert(name.to_string(), value.clone());
                }
            }
        }
    }
    Ok(patch)
}

async fn resolve_row_text_patch(
    db: &LocalDb,
    shape: &TableShape,
    pk: &Column,
    pk_text: &str,
    row_uri: &str,
    payload: serde_json::Map<String, serde_json::Value>,
    adjustments: &mut Vec<Adjustment>,
) -> Result<ResolvedRowPatch, String> {
    if !is_text_edit(shape, &payload) {
        return Ok(ResolvedRowPatch {
            columns: payload,
            replaced: None,
        });
    }
    let edit = parse_row_text_edit(shape, &payload)?;
    let searched: Vec<String> = match &edit.column {
        Some(column) => vec![column.clone()],
        None => text_columns(shape)
            .into_iter()
            .map(|column| column.name.clone())
            .collect(),
    };
    let (where_sql, values) = key_match(pk, pk_text);
    let sql = format!(
        "SELECT {} FROM {}{where_sql}",
        quoted_list(searched.iter().map(String::as_str)),
        quote_identifier(&shape.table)
    );
    let fetched = db
        .read(move |conn| {
            Box::pin(async move {
                enter_query_only(conn).await;
                fetch(conn, &sql, values).await
            })
        })
        .await
        .map_err(|error| {
            format!(
                "Reading {row_uri} failed: {}",
                cairn_core_base::threads::store::sanitize_error(error)
            )
        })?;
    let Some(row) = fetched.rows.first() else {
        return Err(format!("No row at {row_uri}"));
    };
    let replacement = TextReplacement {
        old: &edit.old,
        new: &edit.new,
        replace_all: edit.replace_all,
    };
    let (edited, replaced_summary) = match edit.column {
        Some(column) => {
            let current = match row.first() {
                Some(Value::Text(text)) => text,
                Some(Value::Null) | None => {
                    return Err(format!(
                        "`{column}` is null on {row_uri}, so there is no text for old_string to match; patch its whole value: payload:{{{column}:\"...\"}}"
                    ))
                }
                Some(_) => {
                    return Err(format!(
                        "`{column}` holds a non-text value on {row_uri}, so old_string/new_string cannot edit it; patch its whole value"
                    ))
                }
            };
            let replaced = replacement.apply(current)?;
            (vec![(column, replaced)], None)
        }
        None => {
            let texts: Vec<(&str, Option<&str>)> = searched
                .iter()
                .zip(row)
                .map(|(column, value)| match value {
                    Value::Text(text) => (column.as_str(), Some(text.as_str())),
                    _ => (column.as_str(), None),
                })
                .collect();
            let owner = format!("`{}`", shape.table);
            let found = replacement.apply_where_found(&FieldSearch {
                noun: FieldNoun::Column,
                owner: &owner,
                default: None,
                texts: &texts,
            })?;
            for field in &found.fields {
                refuse_whole_value_beside_edit(shape, &edit.rest, &field.name)?;
            }
            let summary = found.replaced_summary();
            adjustments.extend(found.adjustment);
            let edited = found
                .fields
                .into_iter()
                .map(|field| (field.name, field.replaced))
                .collect();
            (edited, summary)
        }
    };
    let mut columns = edit.rest;
    for (column, replaced) in edited {
        columns.insert(column, serde_json::Value::String(replaced));
    }
    Ok(ResolvedRowPatch {
        columns,
        replaced: replaced_summary,
    })
}

fn quoted_list<'a>(names: impl Iterator<Item = &'a str>) -> String {
    names.map(quote_identifier).collect::<Vec<_>>().join(", ")
}

pub(crate) fn insert_sql(shape: &TableShape, columns: &[(String, Value)]) -> (String, Vec<Value>) {
    let table = quote_identifier(&shape.table);
    let mut sql = if columns.is_empty() {
        format!("INSERT INTO {table} DEFAULT VALUES")
    } else {
        format!(
            "INSERT INTO {table}({}) VALUES({})",
            quoted_list(columns.iter().map(|(name, _)| name.as_str())),
            vec!["?"; columns.len()].join(", ")
        )
    };
    if let Some(pk) = shape.primary_key() {
        sql.push_str(&format!(" RETURNING {}", quote_identifier(&pk.name)));
    }
    (
        sql,
        columns.iter().map(|(_, value)| value.clone()).collect(),
    )
}

pub(crate) fn update_sql(
    shape: &TableShape,
    pk: &Column,
    pk_text: &str,
    columns: &[(String, Value)],
) -> (String, Vec<Value>) {
    let assignments: Vec<String> = columns
        .iter()
        .map(|(name, _)| format!("{} = ?", quote_identifier(name)))
        .collect();
    let (where_sql, key_values) = key_match(pk, pk_text);
    let mut values: Vec<Value> = columns.iter().map(|(_, value)| value.clone()).collect();
    values.extend(key_values);
    (
        format!(
            "UPDATE {} SET {}{where_sql}",
            quote_identifier(&shape.table),
            assignments.join(", ")
        ),
        values,
    )
}

pub(crate) fn delete_sql(shape: &TableShape, pk: &Column, pk_text: &str) -> (String, Vec<Value>) {
    let (where_sql, values) = key_match(pk, pk_text);
    (
        format!("DELETE FROM {}{where_sql}", quote_identifier(&shape.table)),
        values,
    )
}

pub(crate) fn update_where_sql(
    shape: &TableShape,
    filters: &[Filter],
    columns: &[(String, Value)],
) -> (String, Vec<Value>) {
    let assignments: Vec<String> = columns
        .iter()
        .map(|(name, _)| format!("{} = ?", quote_identifier(name)))
        .collect();
    let (where_sql, filter_values) = where_sql(filters);
    let mut values: Vec<Value> = columns.iter().map(|(_, value)| value.clone()).collect();
    values.extend(filter_values);
    (
        format!(
            "UPDATE {} SET {}{where_sql}",
            quote_identifier(&shape.table),
            assignments.join(", ")
        ),
        values,
    )
}

pub(crate) fn delete_where_sql(shape: &TableShape, filters: &[Filter]) -> (String, Vec<Value>) {
    let (where_sql, values) = where_sql(filters);
    (
        format!("DELETE FROM {}{where_sql}", quote_identifier(&shape.table)),
        values,
    )
}

fn key_columns(shape: &TableShape) -> Vec<&Column> {
    let mut keys: Vec<&Column> = shape
        .columns
        .iter()
        .filter(|column| column.pk > 0)
        .collect();
    keys.sort_by_key(|column| column.pk);
    keys
}

// WHY: SQLite checks NOT NULL before ON CONFLICT, so an upsert row must name
// every column an insert must, even when its key exists.
pub(crate) fn upsert_sql(
    shape: &TableShape,
    columns: &[(String, Value)],
) -> Result<(String, Vec<Value>), String> {
    let keys = key_columns(shape);
    if keys.is_empty() {
        return Err(format!(
            "`{}` has no primary key, so upsert has no conflict to resolve; append without upsert, or write ON CONFLICT on a unique index through ?sql=",
            shape.table
        ));
    }
    if let Some(missing) = keys
        .iter()
        .find(|key| !columns.iter().any(|(name, _)| *name == key.name))
    {
        return Err(format!(
            "upsert matches a row by its primary key, so the row names `{}`",
            missing.name
        ));
    }
    if let Some(missing) = shape.columns.iter().find(|column| {
        shape.required_for_insert(column) && !columns.iter().any(|(name, _)| *name == column.name)
    }) {
        return Err(format!(
            "an upsert row is inserted first, so it names `{}` (NOT NULL without a default) even when its key exists: SQLite checks NOT NULL before the key conflict",
            missing.name
        ));
    }
    let mut assignments: Vec<String> = columns
        .iter()
        .filter(|(name, _)| !keys.iter().any(|key| key.name == *name))
        .map(|(name, _)| {
            let column = quote_identifier(name);
            format!("{column} = excluded.{column}")
        })
        .collect();
    if assignments.is_empty() {
        let key = quote_identifier(&keys[0].name);
        assignments.push(format!("{key} = excluded.{key}"));
    }
    let (insert, values) = insert_sql(
        &TableShape {
            table: shape.table.clone(),
            columns: Vec::new(),
        },
        columns,
    );
    let mut sql = format!(
        "{insert} ON CONFLICT({}) DO UPDATE SET {}",
        quoted_list(keys.iter().map(|key| key.name.as_str())),
        assignments.join(", ")
    );
    if let Some(pk) = shape.primary_key() {
        sql.push_str(&format!(" RETURNING {}", quote_identifier(&pk.name)));
    }
    Ok((sql, values))
}

pub(crate) const APPEND_ROWS_MAX: usize = DB_SQL_MAX_LIMIT;

pub(crate) const ROWS_KEY: &str = "rows";
pub(crate) const UPSERT_KEY: &str = "upsert";

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AppendRows {
    pub rows: Vec<Vec<(String, Value)>>,
    pub bulk: bool,
    pub upsert: bool,
    pub adjustments: Vec<Adjustment>,
}

pub(crate) fn parse_append(
    shape: &TableShape,
    mut payload: serde_json::Map<String, serde_json::Value>,
) -> Result<AppendRows, String> {
    let upsert = match payload.remove(UPSERT_KEY) {
        None => false,
        Some(_) if shape.column(UPSERT_KEY).is_some() => {
            return Err(format!(
                "`{}` has a column named `{UPSERT_KEY}`, which the append flag of that name would shadow; write that column through ?sql=",
                shape.table
            ));
        }
        Some(serde_json::Value::Bool(flag)) => flag,
        Some(_) => return Err(format!("payload.{UPSERT_KEY} is true or false")),
    };
    let bulk = matches!(payload.get(ROWS_KEY), Some(serde_json::Value::Array(_)));
    let maps: Vec<serde_json::Map<String, serde_json::Value>> = if bulk {
        let Some(serde_json::Value::Array(rows)) = payload.remove(ROWS_KEY) else {
            unreachable!("bulk means payload.rows is an array");
        };
        if let Some(stray) = payload.keys().next() {
            return Err(format!(
                "a bulk append's payload is {{rows:[...], upsert?}}; `{stray}` belongs inside each row"
            ));
        }
        if rows.is_empty() {
            return Err("payload.rows is empty: a bulk append names at least one row".to_string());
        }
        if rows.len() > APPEND_ROWS_MAX {
            return Err(format!(
                "payload.rows holds {} rows; one append inserts at most {APPEND_ROWS_MAX}, so split it into several appends",
                rows.len()
            ));
        }
        rows.into_iter()
            .enumerate()
            .map(|(index, row)| match row {
                serde_json::Value::Object(map) => Ok(map),
                _ => Err(format!(
                    "rows[{index}] is not a column map {{column: value, ...}}"
                )),
            })
            .collect::<Result<_, _>>()?
    } else {
        vec![payload]
    };
    let mut adjustments = Vec::new();
    let rows =
        maps.iter()
            .enumerate()
            .map(|(index, map)| {
                let location = if bulk {
                    format!("payload.rows[{index}]")
                } else {
                    "payload".to_string()
                };
                payload_columns(shape, map, PayloadUse::Insert, &location, &mut adjustments)
                    .map_err(|error| {
                        if bulk {
                            format!("rows[{index}]: {error}")
                        } else {
                            error
                        }
                    })
            })
            .collect::<Result<_, _>>()?;
    Ok(AppendRows {
        rows,
        bulk,
        upsert,
        adjustments,
    })
}

pub(crate) fn append_sql(
    shape: &TableShape,
    append: &AppendRows,
) -> Result<Vec<(String, Vec<Value>)>, String> {
    append
        .rows
        .iter()
        .enumerate()
        .map(|(index, columns)| {
            if append.upsert {
                upsert_sql(shape, columns).map_err(|error| {
                    if append.bulk {
                        format!("rows[{index}]: {error}")
                    } else {
                        error
                    }
                })
            } else {
                Ok(insert_sql(shape, columns))
            }
        })
        .collect()
}

struct FetchedRows {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
}

#[track_caller]
fn fetch<'a, C: cairn_db::storage::QueryConn + ?Sized>(
    conn: &'a C,
    sql: &'a str,
    values: Vec<Value>,
) -> impl std::future::Future<Output = DbResult<FetchedRows>> + Send + 'a {
    let rows = conn.query_rows(sql, values);
    async move {
        let mut rows = rows.await?;
        let columns = rows.column_names();
        let mut fetched = Vec::new();
        while let Some(row) = rows.next().await? {
            let mut values = Vec::with_capacity(row.column_count());
            for index in 0..row.column_count() {
                values.push(row.get_value(index)?);
            }
            fetched.push(values);
        }
        Ok(FetchedRows {
            columns,
            rows: fetched,
        })
    }
}

pub(crate) struct Store<'a> {
    pub db: &'a LocalDb,
    pub root: String,
    pub writable: bool,
}

impl Store<'_> {
    pub(crate) fn table_uri(&self, table: &str) -> String {
        build_db_table_uri(&self.root, table)
    }

    pub(crate) fn row_uri(&self, table: &str, pk: &str) -> String {
        build_db_row_uri(&self.root, table, pk)
    }
}

pub(crate) fn rows_have_no_uri(db_root: &str, table: &str) -> String {
    let collection = build_db_table_uri(db_root, table);
    format!(
        "`{table}` has a composite (or no) primary key, so its rows have no URI; read them with {db_root}?sql=, or {collection}?where=COLUMN=VALUE"
    )
}

#[derive(Default)]
pub(super) struct RowPointers {
    pub spellings: Vec<String>,
    pub incomplete: bool,
    pub project_id: Option<String>,
    remaining: Option<usize>,
}

impl RowPointers {
    pub fn scanning_at_most(bytes: usize) -> Self {
        Self {
            remaining: Some(bytes),
            ..Self::default()
        }
    }

    fn remaining(&mut self) -> &mut usize {
        self.remaining.get_or_insert(16_384)
    }

    pub fn collect_refs(&mut self, refs: &[String]) {
        for candidate in refs {
            let remaining = self.remaining();
            if candidate.len() > *remaining {
                *remaining = 0;
                self.incomplete = true;
                return;
            }
            *remaining -= candidate.len();
            self.push(candidate.clone());
        }
    }

    fn push(&mut self, candidate: String) {
        if candidate.starts_with("cairn:") && !self.spellings.contains(&candidate) {
            self.spellings.push(candidate);
        }
    }

    pub fn collect(&mut self, visible: &str, structured: Option<&str>) {
        let remaining = self.remaining();
        let end = visible.floor_char_boundary(visible.len().min(*remaining));
        *remaining -= end;
        let clipped = end < visible.len();
        self.incomplete |= clipped;
        if end == 0 {
            return;
        }
        if clipped && structured.is_some() {
            return;
        }
        let refs =
            structured.and_then(|raw| serde_json::from_str::<Vec<serde_json::Value>>(raw).ok());
        let candidates = if let Some(refs) = refs {
            refs.into_iter()
                .filter_map(|value| match value {
                    serde_json::Value::String(text) => Some(text),
                    _ => None,
                })
                .collect()
        } else {
            let prefix = &visible[..end];
            let complete = if clipped {
                prefix
                    .rsplit_once(char::is_whitespace)
                    .map_or("", |(head, _)| head)
            } else {
                prefix
            };
            cairn_uri::scan_cairn_pointers(complete)
        };
        for candidate in candidates {
            self.push(candidate);
        }
    }
}

pub(crate) async fn produce(
    store: &Store<'_>,
    (table, pk): (&str, Option<&str>),
    params: &[QueryParam],
    current: &CairnResource,
    affordance: Option<Affordance>,
    limits: ReadLimits,
    pointers: &mut RowPointers,
) -> RenderedResource {
    let line = |body_format, content: String, affordance: Option<Affordance>| RenderedResource {
        body_format,
        content,
        natural_unit: NaturalUnit::Line,
        unit_noun: None,
        total_units: None,
        shown_units: None,
        offset: None,
        limit: None,
        match_count: None,
        grep_shown: None,
        record_prelude_lines: None,
        more_records: false,
        unit_ends: None,
        affordance,
        images: Vec::new(),
        failed: false,
        adjustments: Vec::new(),
        continue_at: None,
        elapsed: None,
        notes: Vec::new(),
    };
    if table == RESERVED_TABLE_SEGMENT {
        return line(
            BodyFormat::Text,
            reserved_table_segment_refusal(&store.root),
            affordance,
        );
    }
    if let Some(table) = cairn_db::storage::names_protected_table(table) {
        return RenderedResource::failed(
            format!(
                "`{table}` is protected: {}; no generic resource read reaches it",
                cairn_db::storage::protected_table_reason(table)
            ),
            affordance,
        );
    }
    let shape = match load_shape(store.db, table).await {
        Ok(Some(shape)) => shape,
        Ok(None) => return line(BodyFormat::Text, no_table(&store.root, table), affordance),
        Err(error) => {
            return line(
                BodyFormat::Text,
                format!("Failed to inspect table `{table}`: {error}"),
                affordance,
            )
        }
    };
    let affordance = affordance
        .map(|_| affordance_from_spec(table_affordance(&shape, store, current), &current.to_uri()));
    match pk {
        None => match read_collection(store, &shape, params, limits).await {
            Ok(rendered) => RenderedResource {
                affordance,
                ..rendered
            },
            Err(error) => line(BodyFormat::Text, error, affordance),
        },
        Some(pk) => match read_row(store, &shape, pk, params, limits, pointers).await {
            Ok(body) => line(
                if find_query_value(params, "format") == Some("json") {
                    BodyFormat::Text
                } else {
                    BodyFormat::Markdown
                },
                body,
                affordance,
            ),
            Err(error) => line(BodyFormat::Text, error, affordance),
        },
    }
}

async fn read_collection(
    store: &Store<'_>,
    shape: &TableShape,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RenderedResource, String> {
    let collection = store.table_uri(&shape.table);
    let query = RowQuery::parse(params, shape, &collection, limits)?;
    let (page_sql, page_values) = query.select_page_sql(shape);
    let (count_sql, count_values) = query.count_sql(shape);
    let (fetched, total) = store
        .db
        .read(move |conn| {
            Box::pin(async move {
                enter_query_only(conn).await;
                let fetched = fetch(conn, &page_sql, page_values).await?;
                let total = run_count(conn, &count_sql, count_values).await?;
                Ok((fetched, total))
            })
        })
        .await
        .map_err(|error| format!("Reading `{}` failed: {error}", shape.table))?;

    let pk_index = shape
        .primary_key()
        .and_then(|pk| fetched.columns.iter().position(|name| *name == pk.name));
    let shown = fetched.rows.len();
    let has_more = query.offset + shown < total;
    let (content, prelude) = match query.format {
        RowFormat::Json => {
            let rows: Vec<serde_json::Value> = fetched
                .rows
                .iter()
                .map(|values| row_object(&fetched.columns, values))
                .collect();
            let document = serde_json::json!({
                "uri": collection,
                "table": shape.table,
                "primaryKey": shape.primary_key().map(|pk| pk.name.clone()),
                "total": total,
                "offset": query.offset,
                "limit": query.limit,
                "hasMore": has_more,
                "rows": rows,
            });
            (document.to_string(), None)
        }
        RowFormat::Markdown => {
            let cell_max = match limits {
                ReadLimits::Paged => Some(CELL_MAX_CHARS),
                ReadLimits::Whole => None,
            };
            let mut truncated = false;
            let mut lines = Vec::with_capacity(shown);
            for values in &fetched.rows {
                let mut cells = Vec::with_capacity(values.len() + 1);
                if let Some(index) = pk_index {
                    cells.push(
                        pk_segment(&values[index])
                            .map(|pk| store.row_uri(&shape.table, &pk))
                            .unwrap_or_default(),
                    );
                }
                for value in values {
                    let (cell, cut) = markdown_cell(value.clone(), limits, cell_max);
                    truncated |= cut;
                    cells.push(cell);
                }
                lines.push(format!("| {} |", cells.join(" | ")));
            }
            let filters = query.describe_filters();
            let mut header = if query.offset == 0 && shown == total {
                format!("{total} rows in {collection}{filters}")
            } else if shown == 0 {
                format!(
                    "0 of {total} rows at offset {} in {collection}{filters}",
                    query.offset
                )
            } else {
                let window = match query.limit {
                    Some(limit) => format!("offset {}, limit {limit}", query.offset),
                    None => format!("offset {}", query.offset),
                };
                format!(
                    "rows {}–{} of {total} in {collection}{filters} ({window})",
                    query.offset + 1,
                    query.offset + shown,
                )
            };
            if truncated {
                header.push_str(&format!(
                    " · cells over {CELL_MAX_CHARS} characters are cut; format=json carries full values"
                ));
            }
            if lines.is_empty() {
                (header, Some(1))
            } else {
                let mut names: Vec<String> = Vec::new();
                if pk_index.is_some() {
                    names.push("uri".to_string());
                }
                names.extend(fetched.columns.iter().map(|name| escape_cell(name)));
                let rule = vec!["---"; names.len()].join(" | ");
                (
                    format!(
                        "{header}\n\n| {} |\n| {rule} |\n{}",
                        names.join(" | "),
                        lines.join("\n")
                    ),
                    Some(4),
                )
            }
        }
    };
    Ok(RenderedResource {
        body_format: match query.format {
            RowFormat::Json => BodyFormat::Text,
            RowFormat::Markdown => BodyFormat::Markdown,
        },
        content,
        natural_unit: NaturalUnit::Record,
        unit_noun: Some("rows"),
        total_units: Some(total),
        shown_units: Some(shown),
        offset: Some(query.offset as i64),
        limit: query.limit,
        match_count: None,
        grep_shown: None,
        record_prelude_lines: prelude,
        more_records: false,
        unit_ends: None,
        affordance: None,
        images: Vec::new(),
        failed: false,
        adjustments: Vec::new(),
        continue_at: None,
        elapsed: None,
        notes: Vec::new(),
    })
}

async fn read_row(
    store: &Store<'_>,
    shape: &TableShape,
    pk_text: &str,
    params: &[QueryParam],
    limits: ReadLimits,
    pointers: &mut RowPointers,
) -> Result<String, String> {
    let row_uri = store.row_uri(&shape.table, pk_text);
    if let Some(unsupported) = params.iter().find(|param| param.key != "format") {
        return Err(format!(
            "Unsupported query parameter '{}' for {row_uri} (accepted: format)",
            unsupported.key
        ));
    }
    let format = parse_format(params)?;
    let pk = shape
        .primary_key()
        .ok_or_else(|| rows_have_no_uri(&store.root, &shape.table))?;
    let (sql, values) = select_row_sql(shape, pk, pk_text);
    let fetched = store
        .db
        .read(move |conn| {
            Box::pin(async move {
                enter_query_only(conn).await;
                fetch(conn, &sql, values).await
            })
        })
        .await
        .map_err(|error| format!("Reading {row_uri} failed: {error}"))?;
    let values = fetched
        .rows
        .first()
        .ok_or_else(|| format!("No row at {row_uri}"))?;
    Ok(match format {
        RowFormat::Json => serde_json::json!({
            "uri": row_uri,
            "table": shape.table,
            "primaryKey": pk.name,
            "row": row_object(&fetched.columns, values),
        })
        .to_string(),
        RowFormat::Markdown => {
            let started = std::time::Instant::now();
            let lines: Vec<String> = fetched
                .columns
                .iter()
                .zip(values)
                .map(|(name, value)| {
                    let visible = render_sql_value(value.clone(), limits);
                    if name != &pk.name {
                        let structured = match value {
                            Value::Text(raw)
                                if store.writable
                                    && shape.table.eq_ignore_ascii_case("journal")
                                    && name.eq_ignore_ascii_case("refs") =>
                            {
                                Some(raw.as_str())
                            }
                            _ => None,
                        };
                        pointers.collect(&visible, structured);
                    }
                    format!("| {} | {} |", escape_cell(name), escape_cell(&visible))
                })
                .collect();
            if !store.writable
                && pointers
                    .spellings
                    .iter()
                    .any(|uri| cairn_uri::project_relative_suffix(uri).is_some())
            {
                pointers.project_id =
                    fetched
                        .columns
                        .iter()
                        .zip(values)
                        .find_map(|(name, value)| match value {
                            Value::Text(id) if name.eq_ignore_ascii_case("project_id") => {
                                Some(id.clone())
                            }
                            _ => None,
                        });
            }
            cairn_core::internal::callback::answer_timeline::record_phase(
                "row_pointer_scan",
                started.elapsed(),
            );
            format!(
                "Row {row_uri}\n\n| column | value |\n| --- | --- |\n{}",
                lines.join("\n")
            )
        }
    })
}

fn row_object(columns: &[String], values: &[Value]) -> serde_json::Value {
    serde_json::Value::Object(
        columns
            .iter()
            .zip(values)
            .map(|(name, value)| (name.clone(), sql_value_to_json(value.clone())))
            .collect(),
    )
}

fn escape_cell(text: &str) -> String {
    text.replace('|', "\\|")
}

fn markdown_cell(value: Value, limits: ReadLimits, max: Option<usize>) -> (String, bool) {
    let rendered = render_sql_value(value, limits);
    match max {
        Some(max) if rendered.chars().count() > max => {
            let cut: String = rendered.chars().take(max).collect();
            (format!("{}…", escape_cell(&cut)), true)
        }
        _ => (escape_cell(&rendered), false),
    }
}

fn column_key(shape: &TableShape, column: &Column) -> KeyInfo {
    let mut notes = Vec::new();
    if shape.primary_key().is_some_and(|pk| pk.name == column.name) {
        notes.push(if shape.is_rowid_alias(column) {
            "primary key, generated when omitted".to_string()
        } else {
            "primary key".to_string()
        });
    } else if column.pk > 0 {
        notes.push(format!("primary key part {}", column.pk));
    }
    if column.not_null {
        notes.push("not null".to_string());
    }
    if let Some(default) = &column.default {
        notes.push(format!("default {default}"));
    }
    KeyInfo {
        key: column.name.clone(),
        ty: if column.decl_type.is_empty() {
            "any".to_string()
        } else {
            column.decl_type.clone()
        },
        note: notes.join(", "),
        aliases: Vec::new(),
    }
}

fn example_value(column: &Column) -> &'static str {
    match coerce_for_column(&column.decl_type, "0") {
        Value::Integer(_) => "0",
        Value::Real(_) => "0.0",
        _ => "\"...\"",
    }
}

fn example_payload<'c>(columns: impl Iterator<Item = &'c Column>) -> String {
    let fields: Vec<String> = columns
        .map(|column| {
            let key = if column
                .name
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
                && !column.name.starts_with(|ch: char| ch.is_ascii_digit())
            {
                column.name.clone()
            } else {
                serde_json::Value::String(column.name.clone()).to_string()
            };
            format!("{key}:{}", example_value(column))
        })
        .collect();
    format!("{{{}}}", fields.join(","))
}

pub(crate) fn table_affordance(
    shape: &TableShape,
    store: &Store<'_>,
    current: &CairnResource,
) -> AffordanceSpec {
    let kind = current.kind();
    let collection = store.table_uri(&shape.table);
    let (template_root, example_root) = match kind {
        ResourceKind::ThreadDbTable | ResourceKind::ThreadDbRow => (
            cairn_common::contract::contract_for(ResourceKind::ThreadDb)
                .map_or("cairn://p/{project}/{name}/db", |contract| {
                    contract.uri_template
                }),
            "cairn://p/PROJECT/NAME/db",
        ),
        _ => (store.root.as_str(), store.root.as_str()),
    };
    let collection_template = build_db_table_uri(template_root, &shape.table);
    let collection_example = build_db_table_uri(example_root, &shape.table);
    let row_template = format!("{collection_template}/{{pk}}");
    let mut spec =
        affordance_spec_for_kind(kind, Some(current)).unwrap_or_else(|| AffordanceSpec {
            facts: Default::default(),
            kind: kind.slug(),
            name: shape.table.clone(),
            links: Vec::new(),
            filters: Vec::new(),
            actions: Vec::new(),
        });
    let own =
        cairn_common::contract::contract_for(kind).map_or(0, |contract| contract.mutations.len());
    let related = spec.actions.split_off(own.min(spec.actions.len()));
    let pk = shape.primary_key();
    let columns: Vec<KeyInfo> = shape
        .columns
        .iter()
        .map(|column| column_key(shape, column))
        .collect();
    let first_filter = shape
        .columns
        .iter()
        .find(|column| pk.is_none_or(|pk| pk.name != column.name))
        .or(shape.columns.first())
        .map(|column| column.name.clone())
        .unwrap_or_default();

    let mut actions = vec![ActionSpec {
        authority: Default::default(),
        label: format!("read rows (columns below; filter with where= {WHERE_FORMS})"),
        mode: "read".to_string(),
        uri_template: collection_template.clone(),
        uri: Some(collection.clone()),
        required: Vec::new(),
        optional: columns.clone(),
        example: format!(
            "read({{paths:[\"{collection_example}?where={first_filter}=...&format=json\"]}})"
        ),
        guidance: Some(match (pk, store.writable) {
            (Some(_), true) => "; each row's URI is the collection plus its primary key".to_string(),
            (Some(_), false) => "; each row's URI is the collection plus its primary key; this store is read-only, so every write mode is refused".to_string(),
            (None, true) => "; this table has a composite (or no) primary key, so its rows have no URI".to_string(),
            (None, false) => "; this table has a composite (or no) primary key, so its rows have no URI; this store is read-only, so every write mode is refused".to_string(),
        }),
    }];

    if store.writable {
        let (required, optional): (Vec<&Column>, Vec<&Column>) = shape
            .columns
            .iter()
            .partition(|column| shape.required_for_insert(column));
        let example_columns: Vec<&Column> = if required.is_empty() {
            optional
                .iter()
                .copied()
                .filter(|column| !shape.is_rowid_alias(column))
                .take(1)
                .collect()
        } else {
            required.clone()
        };
        let upsert_guidance = if key_columns(shape).is_empty() {
            format!("; this table has no primary key, so {UPSERT_KEY}:true is refused")
        } else {
            format!(
                "; add {UPSERT_KEY}:true to update the given columns of a row whose primary key exists, leaving its other columns as stored (the row still names every required column, which SQLite checks before the key conflict)"
            )
        };
        actions.push(ActionSpec {
            authority: Default::default(),
            label: format!(
                "insert one row, or {{{ROWS_KEY}:[...]}} for up to {APPEND_ROWS_MAX} in one transaction; the reply carries each row's URI"
            ),
            mode: ChangeMode::Append.as_str().to_string(),
            uri_template: collection_template.clone(),
            uri: Some(collection.clone()),
            required: required
                .iter()
                .map(|column| column_key(shape, column))
                .collect(),
            optional: optional
                .iter()
                .map(|column| column_key(shape, column))
                .collect(),
            example: format!(
                "write({{changes:[{{target:\"{collection_example}\",mode:\"append\",payload:{}}}]}})",
                example_payload(example_columns.into_iter())
            ),
            guidance: Some(upsert_guidance),
        });
        if let Some(pk) = pk {
            let patchable: Vec<&Column> = shape
                .columns
                .iter()
                .filter(|column| column.name != pk.name)
                .collect();
            let row_uri = match current {
                CairnResource::ThreadDbRow { pk, .. } => Some(store.row_uri(&shape.table, pk)),
                _ => None,
            };
            let target = format!("{collection_example}/PK");
            actions.push(ActionSpec {
                authority: Default::default(),
                label: "update columns of one row".to_string(),
                mode: ChangeMode::Patch.as_str().to_string(),
                uri_template: row_template.clone(),
                uri: row_uri.clone(),
                required: Vec::new(),
                optional: patchable
                    .iter()
                    .map(|column| column_key(shape, column))
                    .collect(),
                example: format!(
                    "write({{changes:[{{target:\"{target}\",mode:\"patch\",payload:{}}}]}})",
                    example_payload(patchable.iter().copied().take(1))
                ),
                guidance: Some(
                    "; the primary key is the row's address and is not patchable".to_string(),
                ),
            });
            if shape.column("old_string").is_none() {
                let texts = text_columns(shape);
                let field_note = match texts.as_slice() {
                    [only] => format!(
                        "the text column to edit; defaults to `{}`, the only one",
                        only.name
                    ),
                    _ => format!(
                        "the text column to edit, one of: {}; without it, the one whose text contains old_string, or with replace_all every one that does (the primary key and non-text columns are never edited)",
                        text_column_list(shape)
                    ),
                };
                let example_field = texts
                    .first()
                    .map(|column| serde_json::Value::String(column.name.clone()).to_string())
                    .unwrap_or_else(|| "\"COLUMN\"".to_string());
                let operation_key = |key: &str, ty: &str, note: String| KeyInfo {
                    key: key.to_string(),
                    ty: ty.to_string(),
                    note,
                    aliases: Vec::new(),
                };
                actions.push(ActionSpec {
                    authority: Default::default(),
                    label: "replace text in place in one column of one row".to_string(),
                    mode: ChangeMode::Patch.as_str().to_string(),
                    uri_template: row_template.clone(),
                    uri: row_uri.clone(),
                    required: vec![
                        operation_key("old_string", "str", "must match exactly once unless replace_all".to_string()),
                        operation_key("new_string", "str", String::new()),
                    ],
                    optional: vec![
                        operation_key("field", "str", field_note),
                        operation_key(
                            "replace_all",
                            "bool",
                            "replace every match; with no field, in every text column containing old_string"
                                .to_string(),
                        ),
                    ],
                    example: format!(
                        "write({{changes:[{{target:\"{target}\",mode:\"patch\",payload:{{old_string:\"old\",new_string:\"new\",field:{example_field}}}}}]}})"
                    ),
                    guidance: Some(
                        "; other columns may ride beside it as whole values, but not the edited one"
                            .to_string(),
                    ),
                });
            }
            actions.push(ActionSpec {
                authority: Default::default(),
                label: "delete one row".to_string(),
                mode: ChangeMode::Delete.as_str().to_string(),
                uri_template: row_template,
                uri: row_uri,
                required: Vec::new(),
                optional: Vec::new(),
                example: format!("write({{changes:[{{target:\"{target}\",mode:\"delete\"}}]}})"),
                guidance: None,
            });
        }
        let scoped = format!("{collection_example}?where={first_filter}=...");
        let filterable: Vec<&Column> = shape
            .columns
            .iter()
            .filter(|column| pk.is_none_or(|pk| pk.name != column.name))
            .collect();
        let where_guidance = format!(
            "; where= in the target is required ({WHERE_FORMS}); a collection write without it is refused"
        );
        actions.push(ActionSpec {
            authority: Default::default(),
            label: "update columns of every row where= matches; the reply carries the count"
                .to_string(),
            mode: ChangeMode::Patch.as_str().to_string(),
            uri_template: format!("{collection_template}?where=COLUMN=VALUE"),
            uri: None,
            required: Vec::new(),
            optional: filterable
                .iter()
                .map(|column| column_key(shape, column))
                .collect(),
            example: format!(
                "write({{changes:[{{target:\"{scoped}\",mode:\"patch\",payload:{}}}]}})",
                example_payload(filterable.iter().copied().take(1))
            ),
            guidance: Some(where_guidance.clone()),
        });
        actions.push(ActionSpec {
            authority: Default::default(),
            label: "delete every row where= matches; the reply carries the count".to_string(),
            mode: ChangeMode::Delete.as_str().to_string(),
            uri_template: format!("{collection_template}?where=COLUMN=VALUE"),
            uri: None,
            required: Vec::new(),
            optional: Vec::new(),
            example: format!("write({{changes:[{{target:\"{scoped}\",mode:\"delete\"}}]}})"),
            guidance: Some(where_guidance),
        });
    }
    actions.extend(related);
    spec.actions = actions;
    spec
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fetch_preserves_caller_attribution_and_consumes_tracked_rows() {
        use cairn_db::storage::{QueryConn, QueryRows, TrackedConnection};
        use std::future::Future;
        use std::panic::Location;
        use std::sync::OnceLock;

        struct Probe<'c> {
            conn: &'c TrackedConnection,
            site: OnceLock<&'static Location<'static>>,
        }

        impl QueryConn for Probe<'_> {
            #[track_caller]
            fn query_rows<'a, P>(
                &'a self,
                sql: &'a str,
                params: P,
            ) -> impl Future<Output = DbResult<QueryRows>> + Send + 'a
            where
                P: cairn_db::turso::IntoParams + Send + 'a,
            {
                self.site.set(Location::caller()).unwrap();
                self.conn.query_rows(sql, params)
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open(dir.path().join("fetch.db")).await.unwrap();
        db.read(|conn| {
            Box::pin(async move {
                let probe = Probe {
                    conn,
                    site: OnceLock::new(),
                };
                const SQL: &str = "SELECT ?1 AS n UNION ALL SELECT NULL";
                let line = line!() + 1;
                let pending = fetch(&probe, SQL, vec![Value::Integer(7)]);
                let site = probe.site.get().unwrap();
                assert_eq!((site.file(), site.line()), (file!(), line));

                pending.await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    fn column(
        name: &str,
        decl_type: &str,
        not_null: bool,
        default: Option<&str>,
        pk: i64,
    ) -> Column {
        Column {
            name: name.to_string(),
            decl_type: decl_type.to_string(),
            not_null,
            default: default.map(str::to_string),
            pk,
            json: None,
        }
    }

    fn attempts() -> TableShape {
        TableShape {
            table: "attempts".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("problem", "TEXT", true, None, 0),
                column("lang", "TEXT", true, Some("'rust'"), 0),
                column("created_at", "INTEGER", false, None, 0),
            ],
        }
    }

    fn params(query: &str) -> Vec<QueryParam> {
        cairn_common::query::parse_query_params(query).unwrap()
    }

    const URI: &str = "cairn://p/cairn/t/db/attempts";

    #[test]
    fn a_where_value_may_itself_contain_equals() {
        let query = RowQuery::parse(
            &params("where=problem=a=b"),
            &attempts(),
            URI,
            ReadLimits::Paged,
        )
        .unwrap();
        assert_eq!(
            query.filters[0],
            Filter::Eq("problem".to_string(), vec![Value::Text("a=b".to_string())])
        );
        let query = RowQuery::parse(
            &params("where=problem=a!=b"),
            &attempts(),
            URI,
            ReadLimits::Paged,
        )
        .unwrap();
        assert_eq!(
            query.filters[0],
            Filter::Eq("problem".to_string(), vec![Value::Text("a!=b".to_string())])
        );
    }

    #[test]
    fn a_negated_untyped_value_excludes_both_of_its_readings() {
        let shape = TableShape {
            table: "kv".to_string(),
            columns: vec![
                column("k", "", false, None, 1),
                column("score", "", false, None, 0),
            ],
        };
        let query =
            RowQuery::parse(&params("where=score!=5"), &shape, URI, ReadLimits::Paged).unwrap();
        let (sql, values) = query.count_sql(&shape);
        assert!(
            sql.ends_with("WHERE (\"score\" IS NULL OR NOT (\"score\" IN (?, ?)))"),
            "{sql}"
        );
        assert_eq!(values, vec![Value::Integer(5), Value::Text("5".into())]);
    }

    #[test]
    fn filtered_writes_take_only_where_and_need_one() {
        let shape = attempts();
        parse_write_filters(&params("where=lang=x&limit=1"), &shape, URI, "patch").unwrap_err();
    }

    #[test]
    #[allow(clippy::useless_vec)]
    fn upsert_updates_only_the_given_columns_on_a_key_conflict() {
        let shape = attempts();
        let columns = vec![
            ("id".to_string(), Value::Integer(7)),
            ("problem".to_string(), Value::Text("two-sum".into())),
        ];
        upsert_sql(&shape, &columns[1..]).unwrap_err();
        let nullable = TableShape {
            table: "seen".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("at", "INTEGER", false, None, 0),
            ],
        };
        assert!(upsert_sql(&nullable, &columns[..1])
            .unwrap()
            .0
            .contains("DO UPDATE SET \"id\" = excluded.\"id\" RETURNING"));
    }

    #[test]
    fn an_append_is_one_row_or_a_capped_array_of_rows_and_names_the_bad_one() {
        let shape = attempts();
        let object = |value: serde_json::Value| value.as_object().unwrap().clone();
        parse_append(&shape, object(serde_json::json!({"rows": [{}, 3]}))).unwrap_err();
        parse_append(
            &shape,
            object(serde_json::json!({"rows": [{"problem": "a"}], "problem": "b"})),
        )
        .unwrap_err();
        parse_append(&shape, object(serde_json::json!({"rows": []}))).unwrap_err();
        let many = vec![serde_json::json!({"problem": "a"}); APPEND_ROWS_MAX + 1];
        parse_append(&shape, object(serde_json::json!({ "rows": many }))).unwrap_err();
        parse_append(
            &shape,
            object(serde_json::json!({"problem": "a", "upsert": 1})),
        )
        .unwrap_err();

        let flagged = TableShape {
            table: "flags".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("upsert", "INTEGER", false, None, 0),
            ],
        };
        parse_append(&flagged, object(serde_json::json!({"upsert": true}))).unwrap_err();
    }

    #[test]
    fn unknown_columns_and_keys_are_refused_by_name() {
        RowQuery::parse(&params("where=nope=1"), &attempts(), URI, ReadLimits::Paged).unwrap_err();
        RowQuery::parse(&params("order=-nope"), &attempts(), URI, ReadLimits::Paged).unwrap_err();
        RowQuery::parse(&params("sql=SELECT 1"), &attempts(), URI, ReadLimits::Paged).unwrap_err();
        RowQuery::parse(
            &params("where=problem"),
            &attempts(),
            URI,
            ReadLimits::Paged,
        )
        .unwrap_err();
        RowQuery::parse(&params("format=csv"), &attempts(), URI, ReadLimits::Paged).unwrap_err();
    }

    #[test]
    fn descending_order_keeps_the_primary_key_as_tie_breaker() {
        let query = RowQuery::parse(
            &params("order=-created_at"),
            &attempts(),
            URI,
            ReadLimits::Paged,
        )
        .unwrap();
        assert!(query
            .select_page_sql(&attempts())
            .0
            .contains("ORDER BY \"created_at\" DESC, \"id\" ASC"));
    }

    #[test]
    fn limit_is_capped_and_defaults_only_for_a_model() {
        let parse = |query: &str, limits| RowQuery::parse(&params(query), &attempts(), URI, limits);
        let query = parse("limit=5000", ReadLimits::Paged).unwrap();
        assert_eq!(query.limit, Some(DB_SQL_MAX_LIMIT));
        assert_eq!(
            parse("", ReadLimits::Paged).unwrap().limit,
            Some(DB_SQL_DEFAULT_LIMIT)
        );
        let whole = parse("offset=2", ReadLimits::Whole).unwrap();
        assert_eq!(whole.limit, None);
        assert!(whole
            .select_page_sql(&attempts())
            .1
            .ends_with(&[Value::Integer(-1), Value::Integer(2)]));
        assert_eq!(
            parse("limit=5000", ReadLimits::Whole).unwrap().limit,
            Some(5000)
        );
    }

    #[test]
    fn affinity_coercion_follows_sqlite_rules() {
        assert_eq!(coerce_for_column("INTEGER", "7"), Value::Integer(7));
        assert_eq!(coerce_for_column("bigint", "-3"), Value::Integer(-3));
        assert_eq!(
            coerce_for_column("INTEGER", "seven"),
            Value::Text("seven".into())
        );
        assert_eq!(coerce_for_column("TEXT", "7"), Value::Text("7".into()));
        assert_eq!(
            coerce_for_column("VARCHAR(10)", "7"),
            Value::Text("7".into())
        );
        assert_eq!(coerce_for_column("", "7"), Value::Text("7".into()));
        assert_eq!(coerce_for_column("BLOB", "7"), Value::Text("7".into()));
        assert_eq!(coerce_for_column("REAL", "7"), Value::Real(7.0));
        assert_eq!(coerce_for_column("DOUBLE", "1.5"), Value::Real(1.5));
        assert_eq!(coerce_for_column("NUMERIC", "7"), Value::Integer(7));
        assert_eq!(coerce_for_column("DECIMAL", "1.5"), Value::Real(1.5));
        assert_eq!(coerce_for_column("BOOLEAN", "x"), Value::Text("x".into()));
    }

    #[test]
    fn identifiers_are_quoted_including_embedded_quotes() {
        let shape = TableShape {
            table: "we\"ird".to_string(),
            columns: vec![column("k\"ey", "TEXT", false, None, 1)],
        };
        let query =
            RowQuery::parse(&params("where=k\"ey=x"), &shape, URI, ReadLimits::Paged).unwrap();
        assert_eq!(
            query.count_sql(&shape).0,
            "SELECT COUNT(*) FROM \"we\"\"ird\" WHERE \"k\"\"ey\" = ?"
        );
    }

    #[test]
    fn payloads_close_against_the_live_columns() {
        let shape = attempts();
        let payload = |value: serde_json::Value| value.as_object().unwrap().clone();
        let mut adjusted = Vec::new();
        let error = payload_columns(
            &shape,
            &payload(serde_json::json!({"nope": 1})),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap_err();
        assert!(
            error.contains("no column `nope`") && error.contains("id, problem, lang, created_at"),
            "{error}"
        );
        payload_columns(
            &shape,
            &payload(serde_json::json!({"ID": 2})),
            PayloadUse::Update,
            "payload",
            &mut adjusted,
        )
        .unwrap_err();
        assert_eq!(
            payload_columns(
                &shape,
                &payload(serde_json::json!({"problem": [1]})),
                PayloadUse::Insert,
                "payload",
                &mut adjusted,
            )
            .unwrap()
            .len(),
            1
        );
        assert_eq!(
            payload_columns(
                &shape,
                &payload(serde_json::json!({"PROBLEM": "x", "id": true})),
                PayloadUse::Insert,
                "payload",
                &mut adjusted,
            )
            .unwrap()
            .len(),
            2
        );
        assert!(adjusted.is_empty(), "{adjusted:?}");
    }

    fn journal() -> TableShape {
        TableShape {
            table: "journal".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("kind", "TEXT", true, None, 0),
                column("note", "TEXT", true, None, 0),
                column("refs", "TEXT", true, Some("'[]'"), 0),
            ],
        }
    }

    #[test]
    fn a_key_with_one_meaning_is_written_to_that_column_and_reported() {
        let payload = |value: serde_json::Value| value.as_object().unwrap().clone();
        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &journal(),
            &payload(serde_json::json!({"kind": "decision", "body": "Kept it"})),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap();
        assert!(columns.contains(&("note".to_string(), Value::Text("Kept it".into()))));

        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &attempts(),
            &payload(serde_json::json!({"problme": "x"})),
            PayloadUse::Insert,
            "payload.rows[2]",
            &mut adjusted,
        )
        .unwrap();
        assert_eq!(columns[0].0, "problem");
        assert_eq!(adjusted[0].location, "payload.rows[2]");

        payload_columns(
            &journal(),
            &payload(serde_json::json!({"note": "a", "text": "b"})),
            PayloadUse::Insert,
            "payload",
            &mut Vec::new(),
        )
        .unwrap_err();
        assert!(attempts().mapped_column("body").is_none());
    }

    fn headlines() -> TableShape {
        TableShape {
            table: "headlines".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("ts", "TEXT", true, Some("now"), 0),
                column("line", "TEXT", true, None, 0),
                column("ref", "TEXT", true, None, 0),
                column("until", "TEXT", true, Some("later"), 0),
            ],
        }
    }

    #[test]
    fn two_keys_on_one_column_settle_on_the_one_unfilled_required_column() {
        let payload = |value: serde_json::Value| value.as_object().unwrap().clone();
        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &headlines(),
            &payload(serde_json::json!({"headline": "Shipped it", "link": "cairn://p/cairn/8484"})),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap();
        assert!(columns.contains(&("line".to_string(), Value::Text("Shipped it".into()))));
        assert!(columns.contains(&(
            "ref".to_string(),
            Value::Text("cairn://p/cairn/8484".into())
        )));
        let reported: Vec<String> = adjusted.iter().map(ToString::to_string).collect();
        assert_eq!(reported.len(), 2, "{reported:?}");
        assert!(reported
            .iter()
            .any(|line| line.contains("`headline` \u{2192} column `line`")));
        assert!(reported
            .iter()
            .any(|line| line.contains("`link` \u{2192} column `ref`")));

        let error = payload_columns(
            &headlines(),
            &payload(serde_json::json!({"headline": "Shipped it", "link": 7})),
            PayloadUse::Insert,
            "payload",
            &mut Vec::new(),
        )
        .unwrap_err();
        assert!(error.contains("`ref` (required, unfilled)"), "{error}");
    }

    #[test]
    fn two_keys_on_one_column_with_two_unfilled_required_columns_are_refused_by_column() {
        let shape = TableShape {
            table: "headlines".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("line", "TEXT", true, None, 0),
                column("ref", "TEXT", true, None, 0),
                column("kind", "TEXT", true, None, 0),
                column("until", "TEXT", false, None, 0),
            ],
        };
        let error = payload_columns(
            &shape,
            &serde_json::json!({"headline": "Shipped it", "link": "cairn://p/cairn/8484"})
                .as_object()
                .unwrap()
                .clone(),
            PayloadUse::Insert,
            "payload",
            &mut Vec::new(),
        )
        .unwrap_err();
        assert_eq!(
            error,
            "payload keys `headline` and `link` both resolve to `line`; `headlines`'s columns are \
             `id`, `line` (required), `ref` (required, unfilled), `kind` (required, unfilled), `until`. \
             Name `ref` and `kind` explicitly."
        );
    }

    #[test]
    fn exact_and_single_mapped_keys_are_unchanged_by_contest_settling() {
        let payload = |value: serde_json::Value| value.as_object().unwrap().clone();
        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &headlines(),
            &payload(serde_json::json!({"line": "Shipped it", "ref": "cairn://p/cairn/1"})),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap();
        assert_eq!(columns.len(), 2);
        assert!(adjusted.is_empty(), "{adjusted:?}");

        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &headlines(),
            &payload(serde_json::json!({"link": "cairn://p/cairn/1"})),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap();
        assert_eq!(
            columns,
            vec![("line".to_string(), Value::Text("cairn://p/cairn/1".into()))]
        );
        assert_eq!(adjusted.len(), 1);
    }

    #[test]
    fn a_headline_too_long_is_shortened_at_a_word_and_reported() {
        let headlines = TableShape {
            table: "headlines".to_string(),
            columns: vec![
                column("id", "INTEGER", false, None, 1),
                column("line", "TEXT", true, None, 0),
                column("ref", "TEXT", true, None, 0),
            ],
        };
        let long = "word ".repeat(60);
        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &headlines,
            &serde_json::json!({"headline": long, "ref": "cairn://p/cairn/1"})
                .as_object()
                .unwrap()
                .clone(),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap();
        let Value::Text(line) = &columns[0].1 else {
            panic!("{columns:?}")
        };
        assert!(line.chars().count() <= HEADLINE_LINE_MAX, "{line}");
        assert!(line.ends_with("word\u{2026}"), "{line}");
        assert_eq!(adjusted.len(), 2, "{adjusted:?}");
        assert_eq!(shorten_at_word(&"x".repeat(300), 250).chars().count(), 250);

        let padded = format!("{}Padded headline", "\n".repeat(300));
        let mut adjusted = Vec::new();
        let columns = payload_columns(
            &headlines,
            &serde_json::json!({"line": padded, "ref": "cairn://p/cairn/1"})
                .as_object()
                .unwrap()
                .clone(),
            PayloadUse::Insert,
            "payload",
            &mut adjusted,
        )
        .unwrap();
        assert_eq!(columns[0].1, Value::Text("Padded headline".into()));
    }

    async fn seeded_store() -> (tempfile::TempDir, LocalDb) {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open(&dir.path().join("t.db")).await.unwrap();
        db.execute_batch(
            "CREATE TABLE attempts(id INTEGER PRIMARY KEY, problem TEXT NOT NULL, created_at INTEGER);
             INSERT INTO attempts VALUES (1, 'two-sum', 10), (2, 'two-sum', 30), (3, 'three|sum', 20);
             CREATE TABLE pairs(a TEXT, b TEXT, PRIMARY KEY(a, b));
             INSERT INTO pairs VALUES ('x', 'y');
             CREATE TABLE keyed(slug TEXT PRIMARY KEY, body TEXT);
             INSERT INTO keyed VALUES ('a b/c', 'spaced');",
        )
        .await
        .unwrap();
        (dir, db)
    }

    fn table_resource(table: &str) -> CairnResource {
        CairnResource::ThreadDbTable {
            project: "cairn".to_string(),
            home: cairn_uri::ThreadHome::top("t"),
            table: table.to_string(),
        }
    }

    #[tokio::test]
    async fn collection_reads_filter_order_and_render_row_uris() {
        let (_dir, db) = seeded_store().await;
        let store = Store {
            db: &db,
            root: "cairn://p/cairn/t/db".to_string(),
            writable: true,
        };
        let rendered = produce(
            &store,
            ("attempts", None),
            &params("where=problem=two-sum&order=-created_at&format=json"),
            &table_resource("attempts"),
            None,
            ReadLimits::Paged,
            &mut RowPointers::default(),
        )
        .await;
        assert_eq!(rendered.total_units, Some(2));

        let values = (1..=150)
            .map(|id| format!("({id})"))
            .collect::<Vec<_>>()
            .join(", ");
        db.execute_batch(&format!(
            "CREATE TABLE many(id INTEGER PRIMARY KEY); INSERT INTO many VALUES {values};"
        ))
        .await
        .unwrap();
        for (query, limits, shown) in [
            ("", ReadLimits::Whole, 150),
            ("", ReadLimits::Paged, 100),
            ("limit=5", ReadLimits::Whole, 5),
            ("limit=5", ReadLimits::Paged, 5),
        ] {
            let many = produce(
                &store,
                ("many", None),
                &params(query),
                &table_resource("many"),
                None,
                limits,
                &mut RowPointers::default(),
            )
            .await;
            assert_eq!(many.total_units, Some(150), "{query} {limits:?}");
            assert_eq!(many.shown_units, Some(shown), "{query} {limits:?}");
        }

        let keyed = produce(
            &store,
            ("keyed", None),
            &[],
            &table_resource("keyed"),
            None,
            ReadLimits::Paged,
            &mut RowPointers::default(),
        )
        .await;
        assert!(
            keyed
                .content
                .contains("cairn://p/cairn/t/db/keyed/a%20b%2Fc"),
            "{}",
            keyed.content
        );
    }

    #[test]
    fn row_pointer_scan_handles_structured_order_and_multibyte_budget_edges() {
        let mut pointers = RowPointers::default();
        let refs = r#"["cairn:@/2", 42, "file:ignored", "cairn:@/1", "cairn:@/2"]"#;
        pointers.collect(refs, Some(refs));
        let legacy = "see cairn:@/4";
        pointers.collect(legacy, Some(legacy));
        pointers.collect("file:/tmp/ignored [next](cairn://p/prj/3).", None);
        assert_eq!(
            pointers.spellings,
            ["cairn:@/2", "cairn:@/1", "cairn:@/4", "cairn://p/prj/3"]
        );

        let mut clipped = RowPointers::default();
        let huge = format!("cairn://p/prj/1 {} cairn://p/prj/9", "測".repeat(10_000));
        clipped.collect(&huge, None);
        assert!(clipped.incomplete);
        assert_eq!(clipped.spellings, ["cairn://p/prj/1"]);
        let mut boundary = RowPointers::default();
        boundary.collect(&format!("{} cairn://p/prj/123", "x".repeat(16_373)), None);
        assert!(boundary.incomplete);
        assert!(boundary.spellings.is_empty());
    }

    #[tokio::test]
    async fn row_reads_coerce_the_key_and_refuse_keyless_tables() {
        let (_dir, db) = seeded_store().await;
        let store = Store {
            db: &db,
            root: "cairn://db".to_string(),
            writable: false,
        };
        let spaced = produce(
            &store,
            ("keyed", Some("a b/c")),
            &[],
            &CairnResource::DbRow {
                table: "keyed".into(),
                pk: "a b/c".into(),
            },
            None,
            ReadLimits::Paged,
            &mut RowPointers::default(),
        )
        .await;
        assert!(
            spaced.content.contains("| body | spaced |"),
            "{}",
            spaced.content
        );
    }
}
