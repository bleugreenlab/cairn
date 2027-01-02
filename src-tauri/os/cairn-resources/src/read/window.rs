use cairn_common::query::QueryParam;
use cairn_common::read::BodyFormat;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core_base::resource_support::paging;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_core_base::resource_support::values::RenderedResource;
use cairn_uri::CairnResource;

pub(super) fn apply_line_char_offset(
    content: &str,
    line_offset: usize,
    char_offset: usize,
) -> String {
    content
        .lines()
        .enumerate()
        .map(|(index, line)| {
            if index == line_offset {
                line.chars().skip(char_offset).collect::<String>()
            } else {
                line.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub(super) fn grep_family_keys() -> Vec<&'static str> {
    cairn_common::query::GREP_MODIFIER_KEYS
        .iter()
        .copied()
        .chain(["offset", "limit"])
        .collect()
}

pub(super) const GREP_RECORD_RENDER_LIMIT: usize = 1_000_000;

pub(super) fn strip_params(params: &[QueryParam], keys: &[&str]) -> Vec<QueryParam> {
    params
        .iter()
        .filter(|param| !keys.contains(&param.key.as_str()))
        .cloned()
        .collect()
}

pub(super) fn is_symbol_resource(resource: &CairnResource) -> bool {
    matches!(
        resource,
        CairnResource::NodeSymbols { .. } | CairnResource::ProjectSymbols { .. }
    )
}

pub(super) fn materialized_grep_params(
    resource: &CairnResource,
    params: &[QueryParam],
    renderer_pages: bool,
) -> Vec<QueryParam> {
    let grep_keys: Vec<&str> = grep_family_keys()
        .into_iter()
        .filter(|key| !renderer_pages || !matches!(*key, "offset" | "limit"))
        .collect();
    let mut body_params = strip_params(params, &grep_keys);
    if is_symbol_resource(resource) {
        body_params.push(QueryParam {
            key: "head_limit".to_string(),
            value: usize::MAX.to_string(),
        });
    }
    body_params
}

pub(super) fn window_captured_text(
    request: &McpCallbackRequest,
    params: &[QueryParam],
    body: String,
) -> Result<RenderedResource, String> {
    if let Some(payload) =
        cairn_mcp::handlers::search::body_grep_payload_with(params, false, false)?
    {
        let payload = payload.for_reader(request);
        let window = cairn_mcp::handlers::search::grep_materialized_body(&body, &payload)?;
        return Ok(RenderedResource::grep(window, None));
    }
    let offset = find_query_value(params, "offset").and_then(|v| v.parse::<i64>().ok());
    let limit = find_query_value(params, "limit").and_then(|v| v.parse::<usize>().ok());
    let mut content = body;
    if let Some(char_offset) =
        find_query_value(params, "char_offset").and_then(|v| v.parse::<usize>().ok())
    {
        let line_offset = match offset.unwrap_or(0) {
            raw if raw < 0 => paging::tail_start(raw.unsigned_abs(), content.lines().count()),
            raw => raw as usize,
        };
        content = apply_line_char_offset(&content, line_offset, char_offset);
    }
    Ok(RenderedResource::line(
        BodyFormat::Text,
        content,
        None,
        offset,
        limit,
    ))
}

pub(super) const MIGRATED_ANNOTATION_LINES: usize = 2;

pub(super) fn with_migrated_annotation(canonical: &str, content: &str) -> String {
    format!(
        "> This numeric address is retained for migrated history; this thread is now at {canonical}.\n\n{content}"
    )
}
