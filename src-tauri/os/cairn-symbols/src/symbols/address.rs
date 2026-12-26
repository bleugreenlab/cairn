use cairn_uri::query::QueryParam;

use super::nav::{NavProjection, SymbolOp};

const SYMBOL_KEYS: &[&str] = &[
    "op",
    "in",
    "-A",
    "-B",
    "-C",
    "context",
    "head_limit",
    "limit",
];

pub fn parse_query(
    params: &[QueryParam],
) -> Result<(Option<SymbolOp>, Option<String>, NavProjection), String> {
    if let Some(unsupported) = params
        .iter()
        .find(|param| !SYMBOL_KEYS.contains(&param.key.as_str()))
    {
        return Err(format!(
            "Unsupported query parameter '{}' for symbol resources (supported: {})",
            unsupported.key,
            SYMBOL_KEYS.join(", ")
        ));
    }
    let glob = find_query_value(params, "in").map(str::to_string);
    if let Some(glob) = &glob {
        super::walk::build_globset(glob)?;
    }
    let op = match find_query_value(params, "op") {
        None | Some("") => None,
        Some(name) => Some(SymbolOp::from_name(name).ok_or_else(|| format!("Unknown symbol op '{name}' (card|definition|references|callers|implementations; default: card)"))?),
    };
    Ok((op, glob, build_projection(params)?))
}

fn build_projection(params: &[QueryParam]) -> Result<NavProjection, String> {
    let u = |key: &str| integer(params, key);
    let ctx = match (u("-C")?, u("context")?) {
        (Some(c), _) => Some(c),
        (None, c) => c,
    };
    let mut before = ctx.unwrap_or(0);
    let mut after = ctx.unwrap_or(0);
    if let Some(a) = u("-A")? {
        after = a;
    }
    if let Some(b) = u("-B")? {
        before = b;
    }
    let limit = match (u("head_limit")?, u("limit")?) {
        (Some(h), _) => Some(h),
        (None, l) => l,
    };
    Ok(NavProjection {
        before,
        after,
        limit,
    })
}

fn find_query_value<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .rev()
        .find(|param| param.key == key)
        .map(|param| param.value.as_str())
}

fn integer(params: &[QueryParam], key: &str) -> Result<Option<usize>, String> {
    find_query_value(params, key)
        .map(|value| {
            value
                .parse::<usize>()
                .map_err(|_| format!("Invalid integer for query parameter '{key}': {value}"))
        })
        .transpose()
}
