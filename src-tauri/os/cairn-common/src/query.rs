//! The `?key=value&...` grammar shared by every read and write target.
//!
//! A `&` separates params only when the token after it is a query key, so a
//! literal `&` inside a value (`grep=&mut self`) stays whole. The split set is
//! derived: every key a resource contract declares in `read_projections`, plus
//! [`STATIC_QUERY_KEYS`] for the filesystem and universal read-view modifiers no
//! contract owns. Adding a resource query key therefore means declaring it on
//! that resource's contract; nothing here changes.
//!
//! The set is global, so a value containing `&` followed by any key's exact
//! name (e.g. `grep=a&state`) splits there. Every target rejects keys it does
//! not accept by name, so such a collision fails loudly as an unsupported
//! parameter instead of silently corrupting the preceding value. The escape for
//! a literal `&` immediately before a key token is `%26`.

use crate::contract::RESOURCE_CONTRACTS;
pub use cairn_uri::query::QueryParam;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitTargetQuery {
    pub identity: String,
    pub raw_query: Option<String>,
    pub params: Vec<QueryParam>,
}

pub fn split_target_query(target: &str) -> Result<SplitTargetQuery, String> {
    let (identity, raw_query) = match target.split_once('?') {
        Some((identity, query)) => (identity, Some(query)),
        None => (target, None),
    };

    let params = match raw_query {
        Some(query) => parse_query_params(query)?,
        None => Vec::new(),
    };

    Ok(SplitTargetQuery {
        identity: identity.to_string(),
        raw_query: raw_query.map(|query| query.to_string()),
        params,
    })
}

pub const STATUS_PROJECTION_AFFORDANCE: &str =
    "- `?status` reads a dated, store-backed status instead of the body. Use it by itself.\n";

const STATUS_PROJECTION_CONFLICT: &str =
    "Use `?status` by itself; it cannot be combined with other query keys.";

/// Select the status projection before ordinary normalization can discard a
/// conflicting query. The bare flag shares a key with valued collection
/// filters; those filters remain ordinary reads.
pub fn status_projection(target: &str) -> Result<Option<&str>, String> {
    let Some((identity, query)) = target.split_once('?') else {
        return Ok(None);
    };
    if !(identity.starts_with("cairn://")
        || identity.starts_with("cairn:~")
        || identity.starts_with("cairn:@"))
        || identity.starts_with("cairn://mcp/")
        || identity == "cairn://mcp"
    {
        return Ok(None);
    }
    let segments = cairn_uri::query::split_query_segments(query, is_query_key);
    if segments
        .iter()
        .any(|part| part.starts_with("status&") || part.starts_with("status=&"))
    {
        return Err(STATUS_PROJECTION_CONFLICT.into());
    }
    let raw_flag = segments.contains(&"status") || segments.contains(&"status=");
    let params = match parse_query_params(query) {
        Ok(params) => params,
        Err(error) if raw_flag => return Err(error),
        Err(_) => return Ok(None),
    };
    if !params
        .iter()
        .any(|p| p.key == "status" && p.value.is_empty())
    {
        return Ok(None);
    }
    let mut keys = std::collections::BTreeSet::new();
    if !params.iter().all(|param| {
        keys.insert(param.key.as_str())
            && match param.key.as_str() {
                "status" => param.value.is_empty(),
                // The batch view can emit these when even one line won't fit.
                "offset" | "limit" | "char_offset" => param.value.parse::<usize>().is_ok(),
                _ => false,
            }
    }) {
        return Err(STATUS_PROJECTION_CONFLICT.into());
    }
    Ok(Some(identity))
}

/// Query keys no resource contract can own: the filesystem-target projections
/// and the universal read-view modifiers every target shares. Every other split
/// key comes from a contract's `read_projections` (see [`is_query_key`]), so a
/// resource's new query key is declared there, never here.
/// `static_keys_are_a_true_remainder` keeps this list from regrowing into a
/// mirror of the contracts.
const STATIC_QUERY_KEYS: &[&str] = &[
    // Universal body grep (file targets, and any rendered target via the batch
    // view layer) and its ripgrep-style modifiers.
    "grep",
    "type",
    "context",
    "-A",
    "-B",
    "-C",
    "-i",
    "-n",
    "head_limit",
    "head_offset",
    "multiline",
    "only_matching",
    "exclude",
    // Shared read-view continuation for a single line larger than the batch
    // budget, consumed together with `offset` to resume within a line.
    "char_offset",
    // File targets: issues that touched the file, a read at another revision,
    // and the structural projections.
    "issue_history",
    "branch",
    "ast",
    "outline",
    // Blocking long-poll on a call/task-artifact URI: the workflow harness
    // `agent()` await. A machine protocol whose body the harness parses, so the
    // task-artifact contract deliberately does not advertise it to agents.
    "wait",
    // `full`: a web read's whole page (the read batch peels it off the URL);
    // accepted and ignored by terminal reads. `annotations`: accepted and
    // ignored by terminal and file reads, kept splitting so old URIs parse.
    "full",
    "annotations",
    // A resource read's affordance form, `full` or `short` (the default): the
    // read batch peels it off before any reader sees it.
    "affordance",
    // Retired project-issues filter: the reader refuses it with a message
    // naming its replacement, which only reaches the caller if it splits.
    "ready",
    // A read alias [`normalize_read_target`] rewrites before any reader sees
    // it: `pattern` for `grep`. (`lines`, its other alias, already splits as
    // the vcs blame contract's own key.)
    "pattern",
];

/// Whether `token` is a query key the grammar splits on: a key some resource
/// contract declares in its `read_projections`, or one of
/// [`STATIC_QUERY_KEYS`]. The set is global rather than scoped to the target's
/// kind, so a `cairn:~/` or `cairn:@/` target parses before it resolves.
fn is_query_key(token: &str) -> bool {
    STATIC_QUERY_KEYS.contains(&token)
        || RESOURCE_CONTRACTS
            .iter()
            .flat_map(|contract| contract.read_projections)
            .any(|projection| projection.key == token)
}

/// The complete split vocabulary, sorted and deduplicated for native emitters
/// and consumers outside the resource registry.
pub fn query_keys() -> Vec<&'static str> {
    STATIC_QUERY_KEYS
        .iter()
        .copied()
        .chain(
            RESOURCE_CONTRACTS
                .iter()
                .flat_map(|contract| contract.read_projections)
                .map(|projection| projection.key),
        )
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

pub fn parse_query_params(query: &str) -> Result<Vec<QueryParam>, String> {
    cairn_uri::query::parse_query_params(query, is_query_key)
}

pub fn encode_query_params(params: &[QueryParam]) -> String {
    cairn_uri::query::encode_query_params(params)
}

pub const GREP_MODIFIER_KEYS: &[&str] = &[
    "grep",
    "-i",
    "-n",
    "-A",
    "-B",
    "-C",
    "context",
    "head_limit",
    "head_offset",
    "multiline",
    "only_matching",
    "output_mode",
    "exclude",
];

/// Read modifiers shared by normalization and the affordance renderer.
/// The value grammar is deliberately narrow: an invalid suffix remains text.
pub const READ_MODIFIERS: &[(&str, &str, bool)] = &[
    ("grep", "text", false),
    ("exclude", "text", false),
    ("-i", "bool", false),
    ("-n", "bool", false),
    ("multiline", "bool", false),
    ("-A", "N", false),
    ("-B", "N", false),
    ("-C", "N", false),
    ("context", "N", false),
    ("head_limit", "N", false),
    ("head_offset", "N", false),
    ("only_matching", "bool", false),
    ("offset", "signed", false),
    ("limit", "N", false),
    ("output_mode", "content|files_with_matches|count", false),
    ("glob", "glob", true),
    ("branch", "text", true),
    ("type", "text", true),
    ("outline", "bool", true),
    ("ast", "text", true),
    ("char_offset", "N", true),
    ("issue_history", "true|verbose", true),
];

/// A flag's value: bare (`?only_matching`), `true` or `1`, is the flag set;
/// `false` or `0` is the flag absent. Every read flag parses through this, so
/// what one flag accepts every flag accepts.
pub fn parse_flag(value: Option<&str>, key: &str) -> Result<Option<bool>, String> {
    match value {
        None => Ok(None),
        Some("" | "true" | "1") => Ok(Some(true)),
        Some("false" | "0") => Ok(Some(false)),
        Some(other) => Err(format!(
            "'{key}' is a flag: write `?{key}`, or `{key}=true|false|1|0` (got '{key}={other}')"
        )),
    }
}

pub fn read_modifier_label(key: &str, grammar: &str) -> String {
    match grammar {
        "bool" => format!("{key}[=true|false|1|0]"),
        "signed" | "N" => format!("{key}=N"),
        "text" | "glob" => format!("{key}=VALUE"),
        values => format!("{key}={values}"),
    }
}

/// Split only a contiguous valid suffix, never words inside a literal.
/// Conflicting explicit values refuse this target rather than choosing one.
fn normalize_read_modifiers(
    identity: &str,
    params: &mut [QueryParam],
) -> Result<(Vec<QueryParam>, Vec<crate::adjustment::Adjustment>), String> {
    let file = identity.starts_with("file:");
    let contract = cairn_uri::parse_uri(identity)
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
        .and_then(|resource| crate::contract::contract_for(resource.kind()));
    let mut mapped = Vec::new();
    let mut adjustments = Vec::new();
    for param in params.iter_mut() {
        // These are language payloads with an explicitly literal contract,
        // not percent-decoded read-view values.
        if cairn_uri::query::RAW_VALUE_KEYS.contains(&param.key.as_str()) {
            continue;
        }
        loop {
            let value = param.value.trim_end();
            let Some(at) = value.rfind(char::is_whitespace) else {
                break;
            };
            let token = &value[at + 1..];
            let (key, suffix) = token.split_once('=').unwrap_or((token, ""));
            let Some((_, grammar, file_only)) = READ_MODIFIERS.iter().find(|(k, _, _)| *k == key)
            else {
                break;
            };
            if *file_only
                && !file
                && !contract.is_some_and(|contract| {
                    contract
                        .read_projections
                        .iter()
                        .any(|projection| projection.key == key)
                })
            {
                break;
            }
            let valid = match *grammar {
                "bool" => parse_flag(Some(suffix), key).is_ok(),
                "N" => suffix.parse::<u32>().is_ok(),
                "signed" => suffix.parse::<i64>().is_ok(),
                "text" => !suffix.is_empty(),
                "glob" => {
                    !suffix.is_empty()
                        && globset::GlobBuilder::new(suffix)
                            .literal_separator(false)
                            .build()
                            .is_ok()
                }
                values => values.split('|').any(|v| v == suffix),
            };
            if !valid {
                break;
            }
            let candidate = QueryParam {
                key: key.into(),
                value: suffix.into(),
            };
            mapped.push(candidate);
            adjustments.push(crate::adjustment::Adjustment::new(
                format!("?{}", param.key),
                format!("trailing `{token}`"),
                format!("`&{token}`"),
                "whitespace-separated read modifier",
            ));
            param.value = value[..at].trim_end().to_string();
        }
    }
    for candidate in &mapped {
        if let Some(explicit) = params
            .iter()
            .chain(mapped.iter())
            .find(|p| p.key == candidate.key && p.value != candidate.value)
        {
            return Err(format!(
                "Conflicting read modifier '{}': mapped value '{}' conflicts with value '{}'",
                candidate.key, candidate.value, explicit.value
            ));
        }
    }
    mapped.reverse();
    Ok((mapped, adjustments))
}

/// Query keys whose value is an integer: a line or record window, a match
/// window, and grep context. `offset` may be negative (a tail).
const INTEGER_READ_KEYS: &[&str] = &[
    "offset",
    "limit",
    "head_limit",
    "head_offset",
    "context",
    "-A",
    "-B",
    "-C",
];

const DEFAULT_APPLIES: &str = "not a whole number, so the key's default applies";
const LITERAL_PERCENT: &str =
    "a percent escape is `%` and two hex digits; anything else is the character itself";
const EMPTY_SEGMENTS: &str = "an empty path segment names nothing";
const EXECUTION_OVERVIEW: &str = "an execution's page is under its issue's executions";
const NEAREST_FAMILY: &str = "the one known address that name is close to";
const ALIAS: &str = "the read key that spelling means";
const WINDOWED_GREP: &str = "the window chooses the lines, and grep searches within them";
const SINGLE_BODY_COUNT: &str =
    "a single body is one file's worth of text, so its count answers whether it matches";
const UNKNOWN_OUTPUT_MODE: &str = "a single body's grep renders content";
const EXCLUDE_WITHOUT_GREP: &str = "exclude= removes lines from a grep's matches; add grep= (grep=^ matches every line, so grep=^&exclude=B reads everything except B)";

/// `lines 11–50`, `lines 11 onward` or `the last 5 lines`: the window an
/// `offset`/`limit` pair names.
pub fn describe_line_window(offset: i64, limit: Option<usize>) -> String {
    match limit {
        _ if offset < 0 => format!("the last {} lines", offset.unsigned_abs()),
        Some(limit) => format!("lines {}\u{2013}{}", offset + 1, offset + limit as i64),
        None => format!("lines {} onward", offset + 1),
    }
}

/// The adjustment a grep that searched only an `offset`/`limit` window carries.
/// Named by the reader that applied the window, since only it knows whether
/// `offset` was a line window (one file, one rendered body) or something else
/// (a resource's own record paging, a tree of files).
pub fn windowed_grep_adjustment(
    offset: i64,
    limit: Option<usize>,
) -> crate::adjustment::Adjustment {
    crate::adjustment::Adjustment::new(
        "?offset",
        "beside grep",
        format!("grep searched {}", describe_line_window(offset, limit)),
        WINDOWED_GREP,
    )
}

/// [`windowed_grep_adjustment`] for a target's query, when it carries both
/// `grep` and an integer `offset`.
pub fn windowed_grep_adjustment_for(
    params: &[QueryParam],
) -> Option<crate::adjustment::Adjustment> {
    params.iter().find(|p| p.key == "grep")?;
    let offset = params
        .iter()
        .find(|p| p.key == "offset")?
        .value
        .parse::<i64>()
        .ok()?;
    let limit = params
        .iter()
        .find(|p| p.key == "limit")
        .and_then(|p| p.value.parse::<usize>().ok());
    Some(windowed_grep_adjustment(offset, limit))
}

/// `text` with every `%` not followed by two hex digits written as `%25`.
fn escape_malformed_percents(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut fixed = String::with_capacity(text.len() + 4);
    for (index, ch) in text.char_indices() {
        let escape = ch == '%'
            && bytes.len() > index + 2
            && bytes[index + 1].is_ascii_hexdigit()
            && bytes[index + 2].is_ascii_hexdigit();
        if ch == '%' && !escape {
            fixed.push_str("%25");
        } else {
            fixed.push(ch);
        }
    }
    fixed
}

pub fn normalize_read_target(
    target: &str,
) -> Result<(String, Vec<crate::adjustment::Adjustment>), String> {
    use crate::adjustment::Adjustment;
    let mut adjustments = Vec::new();
    let (identity, raw_query) = match target.split_once('?') {
        Some((identity, query)) => (identity.to_string(), Some(query.to_string())),
        None => (target.to_string(), None),
    };
    let mut identity = identity;
    let mut changed = false;

    let mut raw_query = raw_query;
    if let Some(query) = raw_query.as_deref() {
        if parse_query_params(query).is_err_and(|error| error.contains("percent")) {
            // Repaired a segment at a time: a `sql=`/`q=` value is taken
            // verbatim, so its `%` is already literal and escaping it would
            // change the statement or query it carries.
            let fixed = cairn_uri::query::split_query_segments(query, is_query_key)
                .into_iter()
                .map(|segment| {
                    if cairn_uri::query::is_raw_value_segment(segment) {
                        segment.to_string()
                    } else {
                        escape_malformed_percents(segment)
                    }
                })
                .collect::<Vec<_>>()
                .join("&");
            adjustments.push(Adjustment::new(
                "?",
                "a `%` not followed by two hex digits",
                "a literal `%`",
                LITERAL_PERCENT,
            ));
            raw_query = Some(fixed);
            changed = true;
        }
    }

    let canonical = identity.starts_with("cairn://");
    if canonical {
        let path = &identity["cairn://".len()..];
        let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        let rebuilt = format!("cairn://{}", segments.join("/"));
        if rebuilt != identity && !segments.is_empty() {
            adjustments.push(Adjustment::new(
                "address",
                format!("`{identity}`"),
                format!("`{rebuilt}`"),
                EMPTY_SEGMENTS,
            ));
            identity = rebuilt;
            changed = true;
        }
        if cairn_uri::parse_uri(&identity).is_none() {
            let segments: Vec<&str> = identity["cairn://".len()..].split('/').collect();
            if let ["p", project, number, exec] = segments.as_slice() {
                if number.parse::<u32>().is_ok() && exec.parse::<u32>().is_ok() {
                    let issue = format!("cairn://p/{project}/{number}/executions/{exec}");
                    if cairn_uri::parse_uri(&issue).is_some() {
                        adjustments.push(Adjustment::new(
                            "address",
                            format!("`{identity}`"),
                            format!("`{issue}`"),
                            EXECUTION_OVERVIEW,
                        ));
                        identity = issue;
                        changed = true;
                    }
                }
            }
        }
        if let Err(cairn_uri::UriRefusal::Unknown(unknown)) = cairn_uri::classify_uri(&identity) {
            if let Some(nearest) = unknown.nearest.as_deref() {
                let candidate =
                    identity.replacen(&unknown.address(), &unknown.address_of(nearest), 1);
                if cairn_uri::parse_uri(&candidate).is_some() {
                    adjustments.push(Adjustment::new(
                        "address",
                        format!("`{}`", unknown.address()),
                        format!("`{}`", unknown.address_of(nearest)),
                        NEAREST_FAMILY,
                    ));
                    identity = candidate;
                    changed = true;
                }
            }
        }
    }

    let mut params = match raw_query.as_deref().map(parse_query_params) {
        Some(Ok(params)) => params,
        Some(Err(_)) => return Ok((target.to_string(), Vec::new())),
        None => Vec::new(),
    };
    let (mapped, suffix_adjustments) = normalize_read_modifiers(&identity, &mut params)?;
    changed |= !mapped.is_empty();
    adjustments.extend(suffix_adjustments);
    for candidate in mapped {
        if !params
            .iter()
            .any(|p| p.key == candidate.key && p.value == candidate.value)
        {
            params.push(candidate);
        }
    }
    let has = |params: &[QueryParam], key: &str| params.iter().any(|p| p.key == key);
    // An alias applies only where it cannot be the target's own key: a file
    // read, or a canonical resource whose contract does not declare it. A
    // home-relative resource is not resolved here, so it is left alone.
    let aliasable = |key: &str| {
        if identity.starts_with("file:") {
            return true;
        }
        canonical
            && cairn_uri::parse_uri(&identity)
                .and_then(|resource| crate::contract::contract_for(resource.kind()))
                .is_some_and(|contract| {
                    !contract
                        .read_projections
                        .iter()
                        .any(|projection| projection.key == key)
                })
    };

    if !has(&params, "grep") && aliasable("pattern") {
        if let Some(param) = params.iter_mut().find(|p| p.key == "pattern") {
            param.key = "grep".to_string();
            adjustments.push(Adjustment::new("?pattern", "`pattern`", "`grep`", ALIAS));
            changed = true;
        }
    }
    if !identity.starts_with("http://") && !identity.starts_with("https://") {
        if let Some(exclude) = params.iter().find(|p| p.key == "exclude") {
            if !has(&params, "grep") {
                return Err(EXCLUDE_WITHOUT_GREP.to_string());
            }
            if exclude.value.is_empty() {
                return Err(
                    "Empty 'exclude' pattern; omit 'exclude' or give the lines to drop from grep's matches"
                        .to_string(),
                );
            }
        }
    }
    if let Some(at) = params
        .iter()
        .position(|p| p.key == "lines")
        .filter(|_| aliasable("lines"))
    {
        let value = params.remove(at).value;
        let range = match value.split_once(['-', ':']) {
            Some((start, end)) => start
                .trim()
                .parse::<usize>()
                .ok()
                .zip(end.trim().parse::<usize>().ok()),
            None => value.trim().parse::<usize>().ok().map(|line| (line, line)),
        };
        match range {
            Some((start, end))
                if start >= 1 && end >= start && !has(&params, "offset") && !has(&params, "limit") =>
            {
                let (offset, limit) = (start - 1, end - start + 1);
                params.push(QueryParam { key: "offset".into(), value: offset.to_string() });
                params.push(QueryParam { key: "limit".into(), value: limit.to_string() });
                adjustments.push(Adjustment::new(
                    "?lines",
                    format!("`lines={value}`"),
                    format!("`offset={offset}&limit={limit}`"),
                    ALIAS,
                ));
            }
            _ => adjustments.push(Adjustment::new(
                "?lines",
                format!("`lines={value}`"),
                "ignored",
                "lines takes A-B (1-based, inclusive) and is ignored beside an explicit offset or limit",
            )),
        }
        changed = true;
    }
    params.retain(|param| {
        if !INTEGER_READ_KEYS.contains(&param.key.as_str()) {
            return true;
        }
        let whole = if param.key == "offset" {
            param.value.parse::<i64>().is_ok()
        } else {
            param.value.parse::<u32>().is_ok()
        };
        if !whole {
            adjustments.push(Adjustment::new(
                format!("?{}", param.key),
                format!("`{}`", param.value),
                "ignored",
                DEFAULT_APPLIES,
            ));
            changed = true;
        }
        whole
    });

    if has(&params, "grep") && canonical {
        if let Some(at) = params.iter().position(|p| p.key == "output_mode") {
            match params[at].value.as_str() {
                "content" | "count" => {}
                "files_with_matches" => {
                    params[at].value = "count".into();
                    adjustments.push(Adjustment::new(
                        "?output_mode",
                        "`files_with_matches`",
                        "`count`",
                        SINGLE_BODY_COUNT,
                    ));
                    changed = true;
                }
                other => {
                    adjustments.push(Adjustment::new(
                        "?output_mode",
                        format!("`{other}`"),
                        "ignored",
                        UNKNOWN_OUTPUT_MODE,
                    ));
                    params.remove(at);
                    changed = true;
                }
            }
        }
    }

    if !changed {
        return Ok((target.to_string(), adjustments));
    }
    let rebuilt = if params.is_empty() {
        identity
    } else {
        format!("{identity}?{}", encode_query_params(&params))
    };
    Ok((rebuilt, adjustments))
}

#[cfg(test)]
mod normalize_read_target_tests {
    use super::*;

    fn normalized(target: &str) -> (String, Vec<String>) {
        let (target, adjustments) = normalize_read_target(target).unwrap();
        (
            target,
            adjustments.iter().map(ToString::to_string).collect(),
        )
    }

    #[test]
    fn a_well_formed_target_is_returned_byte_for_byte() {
        for target in [
            "file:src/lib.rs?offset=10&limit=5",
            "cairn://p/CAIRN/issues?status=active",
            "cairn://db?sql=SELECT 1 WHERE x LIKE '%a%'",
            "https://example.com/a?b=c",
        ] {
            assert_eq!(
                normalized(target),
                (target.to_string(), Vec::new()),
                "{target}"
            );
        }
    }

    #[test]
    fn trailing_modifiers_match_explicit_queries() {
        for (input, explicit) in [
            (
                "grep=chartered&glob=**/*.rs output_mode=content head_limit=10",
                "grep=chartered&glob=**/*.rs&output_mode=content&head_limit=10",
            ),
            (
                "grep=fn normalize_keys -A=45",
                "grep=fn normalize_keys&-A=45",
            ),
            (
                "grep=toolSummary&glob=**/*.rs output_mode=content head_limit=15",
                "grep=toolSummary&glob=**/*.rs&output_mode=content&head_limit=15",
            ),
            ("grep=a|b -C=12 head_limit=4", "grep=a|b&-C=12&head_limit=4"),
        ] {
            let (mapped, adjustments) =
                normalize_read_target(&format!("file:src?{input}")).unwrap();
            let mut actual = split_target_query(&mapped).unwrap().params;
            let mut expected = parse_query_params(explicit).unwrap();
            actual.sort_by(|a, b| a.key.cmp(&b.key));
            expected.sort_by(|a, b| a.key.cmp(&b.key));
            assert_eq!(actual, expected);
            assert!(!adjustments.is_empty());
        }
        for input in [
            "grep=foo bar",
            "grep=foo -A=no",
            "grep=foo head_limit=-1",
            "grep=foo output_mode=wrong",
            "grep=foo -i literal",
            "grep=foo glob=[",
        ] {
            let target = format!("file:src?{input}");
            assert_eq!(normalize_read_target(&target).unwrap().0, target);
        }
        let (mapped, _) = normalized("file:src?grep=foo&head_limit=4 -C=2");
        assert_eq!(
            split_target_query(&mapped).unwrap().params,
            parse_query_params("grep=foo&head_limit=4&-C=2").unwrap()
        );
        let (mapped, _) = normalized("cairn://p/cairn/7?grep=foo&output_mode=count head_limit=4");
        assert_eq!(
            split_target_query(&mapped).unwrap().params,
            parse_query_params("grep=foo&output_mode=count&head_limit=4").unwrap()
        );
        let literal = "cairn://p/cairn/7?grep=foo branch=main";
        assert_eq!(normalized(literal).0, literal);
        let (mapped, _) = normalized("cairn://p/cairn/vcs/diff?grep=foo glob=*.rs");
        assert!(split_target_query(&mapped)
            .unwrap()
            .params
            .iter()
            .any(|p| p.key == "glob" && p.value == "*.rs"));
        for literal in [
            "cairn://search/web?q=rust error -n",
            "cairn://db?sql=SELECT * FROM issues WHERE offset=4",
        ] {
            assert_eq!(normalized(literal).0, literal);
        }
        for (key, _, _) in READ_MODIFIERS {
            assert!(is_query_key(key), "modifier {key} must also split after &");
        }
        let conflict =
            normalize_read_target("file:src?grep=foo head_limit=4&head_limit=5").unwrap_err();
        assert!(conflict.contains("4") && conflict.contains("5"));
        let (mapped, _) = normalize_read_target("cairn:~/todos?grep=foo -C=2").unwrap();
        assert_eq!(
            split_target_query(&mapped).unwrap().params,
            parse_query_params("grep=foo&-C=2").unwrap()
        );
    }

    #[test]
    fn aliases_and_bad_integers_are_rewritten_and_named() {
        let (target, _) = normalized("file:a.rs?lines=10-19");
        assert_eq!(target, "file:a.rs?offset=9&limit=10");

        let (target, said) = normalized("file:src?pattern=needle&head_limit=x");
        assert_eq!(target, "file:src?grep=needle");
        assert_eq!(said.len(), 2, "{said:?}");

        // A resource whose own key is `lines` keeps it.
        let blame = "cairn://p/CAIRN/vcs/blame?path=a.rs&lines=3-9";
        assert_eq!(normalized(blame).0, blame);

        // grep beside offset is the reader's to carry out and name.
        let windowed = "file:a.rs?grep=foo&offset=10&limit=40";
        assert_eq!(normalized(windowed), (windowed.to_string(), Vec::new()));
    }

    #[test]
    fn addresses_with_one_meaning_are_followed() {
        assert_eq!(normalized("cairn://p/CAIRN//7/").0, "cairn://p/CAIRN/7");
        assert_eq!(
            normalized("cairn://p/CAIRN/7/1").0,
            "cairn://p/CAIRN/7/executions/1"
        );
        let (target, _) = normalized("cairn://p/CAIRN/search?q=100%done");
        let reparsed = split_target_query(&target).unwrap();
        assert_eq!(reparsed.params[0].value, "100%done");
        // A `&` inside a SQL literal is SQL text, not a separator.
        let reparsed = split_target_query(
            "cairn://p/CAIRN/search?sql=SELECT key FROM hits('x', 'kind=post&since=2026-01-01')&limit=5",
        )
        .unwrap();
        assert_eq!(
            reparsed.params[0].value,
            "SELECT key FROM hits('x', 'kind=post&since=2026-01-01')"
        );
        assert_eq!(reparsed.params[1].value, "5");
    }

    #[test]
    fn a_malformed_percent_elsewhere_leaves_raw_sql_verbatim() {
        let sql = "SELECT * FROM issues WHERE title LIKE '%bug%'";
        let (target, said) = normalized(&format!("cairn://db?sql={sql}&grep=50%"));
        let params = split_target_query(&target).unwrap().params;
        assert_eq!(params[0].value, sql, "{target}");
        assert_eq!(params[1].value, "50%", "{target}");
        assert!(
            said.iter().any(|line| line.contains("literal `%`")),
            "{said:?}"
        );
    }

    #[test]
    fn exclude_needs_grep_and_a_pattern() {
        for target in ["cairn://logs?exclude=x", "file:src?exclude=x"] {
            let refused = normalize_read_target(target).unwrap_err();
            assert!(refused.contains("grep=^"), "{refused}");
        }
        let empty = normalize_read_target("file:src?grep=a&exclude=").unwrap_err();
        assert!(empty.contains("'exclude'"), "{empty}");
        let kept = "file:src?grep=a&exclude=b";
        assert_eq!(normalized(kept), (kept.to_string(), Vec::new()));
        let web = "https://example.com/search?exclude=x";
        assert_eq!(normalized(web).0, web);
        let (mapped, _) = normalized("file:src?grep=foo exclude=bar");
        assert_eq!(
            split_target_query(&mapped).unwrap().params,
            parse_query_params("grep=foo&exclude=bar").unwrap()
        );
    }

    #[test]
    fn every_grep_modifier_is_a_split_key_and_a_read_modifier() {
        for key in GREP_MODIFIER_KEYS {
            assert!(is_query_key(key), "{key} must split");
            assert!(
                READ_MODIFIERS
                    .iter()
                    .any(|(modifier, _, _)| modifier == key),
                "{key} must be a read modifier"
            );
        }
    }

    #[test]
    fn a_single_body_grep_counts_for_files_with_matches() {
        let (target, said) = normalized("cairn://p/CAIRN/7?grep=x&output_mode=files_with_matches");
        assert_eq!(target, "cairn://p/CAIRN/7?grep=x&output_mode=count");
        assert_eq!(said.len(), 1);
        let (target, _) = normalized("cairn://p/CAIRN/7?grep=x&output_mode=lines");
        assert_eq!(target, "cairn://p/CAIRN/7?grep=x");
        // A tree keeps its modes.
        let tree = "file:src?grep=x&output_mode=files_with_matches";
        assert_eq!(normalized(tree).0, tree);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_uri::query::RAW_VALUE_KEYS;

    #[test]
    fn transcript_call_selector_survives_target_split() {
        let event = "cairn://p/cairn/1/1/build/chat/1/16";
        let split = split_target_query(&format!("{event}?call=2")).unwrap();
        assert!(cairn_uri::parse_transcript_event_uri(&split.identity).is_some());
        assert_eq!(
            split.params,
            [QueryParam {
                key: "call".into(),
                value: "2".into()
            }]
        );
        let split = split_target_query(&format!("{event}?offset=0&call=2")).unwrap();
        assert_eq!(split.params.len(), 2);
        assert_eq!(split.params[1].key, "call");
    }

    #[test]
    fn generated_query_keys_match_registry() {
        let committed: Vec<String> = serde_json::from_str(include_str!(
            "../../../../packages/ui/src/generated/query-keys.json"
        ))
        .expect("query-keys.json must be a JSON string array; run bun run gen:query-keys");
        let live = query_keys();
        let committed_set: std::collections::BTreeSet<_> =
            committed.iter().map(String::as_str).collect();
        let live_set: std::collections::BTreeSet<_> = live.iter().copied().collect();
        let missing: Vec<_> = live_set.difference(&committed_set).collect();
        let extra: Vec<_> = committed_set.difference(&live_set).collect();
        assert_eq!(
            committed, live,
            "generated query keys are stale: missing {missing:?}; extra {extra:?}. Run bun run gen:query-keys"
        );
    }

    #[test]
    fn every_flag_takes_bare_or_one_of_four_values() {
        for (value, expected) in [
            (None, None),
            (Some(""), Some(true)),
            (Some("true"), Some(true)),
            (Some("1"), Some(true)),
            (Some("false"), Some(false)),
            (Some("0"), Some(false)),
        ] {
            assert_eq!(parse_flag(value, "outline"), Ok(expected), "{value:?}");
        }
        let error = parse_flag(Some("maybe"), "only_matching").unwrap_err();
        assert!(error.contains("`only_matching=true|false|1|0`"), "{error}");
        for (key, grammar, _) in READ_MODIFIERS {
            assert_ne!(*grammar, "flag", "{key} must share the one flag grammar");
        }
        assert_eq!(
            read_modifier_label("only_matching", "bool"),
            "only_matching[=true|false|1|0]"
        );
    }

    #[test]
    fn bare_known_key_splits_as_empty_value() {
        let split = split_target_query("file:lib.rs?grep=skill&-i&-C=3").unwrap();
        assert_eq!(
            split.params,
            vec![
                QueryParam {
                    key: "grep".to_string(),
                    value: "skill".to_string(),
                },
                QueryParam {
                    key: "-i".to_string(),
                    value: "".to_string(),
                },
                QueryParam {
                    key: "-C".to_string(),
                    value: "3".to_string(),
                },
            ]
        );
    }

    #[test]
    fn literal_plus_is_preserved() {
        // A regex `\d+` must survive intact rather than becoming `\d ` (space).
        let split = split_target_query("file:lib.rs?grep=\\d+&output_mode=count").unwrap();
        assert_eq!(
            split.params,
            vec![
                QueryParam {
                    key: "grep".to_string(),
                    value: "\\d+".to_string(),
                },
                QueryParam {
                    key: "output_mode".to_string(),
                    value: "count".to_string(),
                },
            ]
        );
    }

    #[test]
    fn percent_escaped_ampersand_before_known_key_is_literal() {
        // `%26` is the escape for a literal `&` immediately preceding a key token.
        let split = split_target_query("file:lib.rs?grep=a%26limit=5").unwrap();
        assert_eq!(
            split.params,
            vec![QueryParam {
                key: "grep".to_string(),
                value: "a&limit=5".to_string(),
            }]
        );
    }

    #[test]
    fn encode_decode_round_trip_for_reserved_bytes() {
        // Values containing `&`, `+`, and a space must re-parse identically after
        // a canonical re-encode (every reserved byte percent-encodes).
        let params = vec![QueryParam {
            key: "grep".to_string(),
            value: "a & b + c d".to_string(),
        }];
        let encoded = encode_query_params(&params);
        let reparsed = parse_query_params(&encoded).unwrap();
        assert_eq!(reparsed, params);
    }

    #[test]
    fn repeated_where_keys_split_and_survive_in_order() {
        let split = split_target_query(
            "cairn:~/db/attempts?where=problem=two-sum&where=lang=rust&order=-created_at&limit=5",
        )
        .unwrap();
        let pairs: Vec<(&str, &str)> = split
            .params
            .iter()
            .map(|p| (p.key.as_str(), p.value.as_str()))
            .collect();
        assert_eq!(
            pairs,
            [
                ("where", "problem=two-sum"),
                ("where", "lang=rust"),
                ("order", "-created_at"),
                ("limit", "5"),
            ]
        );
    }

    #[test]
    fn raw_value_keys_skip_percent_decoding() {
        // A SQL LIKE wildcard carries a literal `%` that is NOT a valid percent
        // escape. For `sql` (a raw-value key) it rides through verbatim rather
        // than failing with "Invalid percent escape", and `&limit=` still splits.
        let split =
            split_target_query("cairn://db?sql=SELECT * FROM issues WHERE t LIKE '%bug%'&limit=5")
                .unwrap();
        assert_eq!(
            split.params,
            vec![
                QueryParam {
                    key: "sql".to_string(),
                    value: "SELECT * FROM issues WHERE t LIKE '%bug%'".to_string(),
                },
                QueryParam {
                    key: "limit".to_string(),
                    value: "5".to_string(),
                },
            ]
        );

        // Web search `q` is a raw-value key too: `100%` no longer breaks parsing.
        let split = split_target_query("cairn://search/web?q=100% uptime claims").unwrap();
        assert_eq!(
            split.params,
            vec![QueryParam {
                key: "q".to_string(),
                value: "100% uptime claims".to_string(),
            }]
        );
    }

    #[test]
    fn non_raw_value_keys_still_reject_bad_percent_escapes() {
        // Only sql/q are raw; a stray `%` in an ordinary value (grep) still fails
        // fast rather than corrupting the pattern.
        assert!(split_target_query("file:lib.rs?grep=100%25done")
            .unwrap()
            .params
            .iter()
            .any(|p| p.key == "grep" && p.value == "100%done"));
        assert!(split_target_query("file:lib.rs?grep=100%done").is_err());
    }

    #[test]
    fn encode_query_params_preserves_raw_values_for_parser_symmetry() {
        let params = vec![
            QueryParam {
                key: "sql".to_string(),
                value: "SELECT * FROM issues WHERE title LIKE '%bug%'".to_string(),
            },
            QueryParam {
                key: "limit".to_string(),
                value: "5".to_string(),
            },
        ];
        let encoded = encode_query_params(&params);
        assert_eq!(parse_query_params(&encoded).unwrap(), params);

        let web_query = vec![QueryParam {
            key: "q".to_string(),
            value: "100% uptime claims".to_string(),
        }];
        let encoded = encode_query_params(&web_query);
        assert_eq!(parse_query_params(&encoded).unwrap(), web_query);
    }

    fn pairs(target: &str) -> Vec<(String, String)> {
        split_target_query(target)
            .unwrap_or_else(|error| panic!("{target}: {error}"))
            .params
            .into_iter()
            .map(|param| (param.key, param.value))
            .collect()
    }

    fn owned(expected: &[(&str, &str)]) -> Vec<(String, String)> {
        expected
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    /// A concrete target for a contract's URI template: every `{placeholder}`
    /// becomes `x`, so the grammar sees the resource's real path shape.
    fn instantiate(template: &str) -> String {
        let mut out = String::new();
        let mut in_placeholder = false;
        for c in template.split('?').next().unwrap_or(template).chars() {
            match c {
                '{' => in_placeholder = true,
                '}' => {
                    in_placeholder = false;
                    out.push('x');
                }
                _ if !in_placeholder => out.push(c),
                _ => {}
            }
        }
        out
    }

    fn neighbour(key: &str) -> &'static str {
        if key == "limit" {
            "offset"
        } else {
            "limit"
        }
    }

    #[test]
    fn every_contract_projection_key_splits_when_not_leading() {
        for contract in RESOURCE_CONTRACTS {
            let base = instantiate(contract.uri_template);
            for projection in contract.read_projections {
                let key = projection.key;
                let other = neighbour(key);
                assert_eq!(
                    pairs(&format!("{base}?{other}=a&{key}=b")),
                    owned(&[(other, "a"), (key, "b")]),
                    "{:?} declares `{key}`, which must split after another param",
                    contract.kind
                );
            }
        }
    }

    #[test]
    fn status_projection_preserves_valued_filters_and_mcp_queries() {
        assert_eq!(
            status_projection("cairn:@/123?status"),
            Ok(Some("cairn:@/123"))
        );
        assert_eq!(status_projection("cairn:@/issues?status=active"), Ok(None));
        assert_eq!(
            status_projection("cairn://mcp/server/tool?status"),
            Ok(None)
        );
        assert!(status_projection("cairn://db/issues/123?status&format=json").is_err());
        assert!(status_projection("cairn://requests/12?status&grep=%xx").is_err());
        assert!(status_projection("cairn://requests/12?status&unknown=x").is_err());
        assert_eq!(
            status_projection("cairn://requests/12?status=&offset=0&char_offset=5"),
            Ok(Some("cairn://requests/12"))
        );
        assert_eq!(
            status_projection("cairn://db?sql=SELECT 'a&status'"),
            Ok(None)
        );
    }

    #[test]
    fn static_keys_are_a_true_remainder() {
        for key in STATIC_QUERY_KEYS {
            let owner = RESOURCE_CONTRACTS.iter().find(|contract| {
                contract
                    .read_projections
                    .iter()
                    .any(|projection| projection.key == *key)
            });
            assert!(
                owner.is_none(),
                "`{key}` is declared by the {:?} contract; drop it from STATIC_QUERY_KEYS",
                owner.map(|contract| contract.kind)
            );
        }
    }

    #[test]
    fn split_keys_are_plain_tokens() {
        let plain = |key: &str| {
            !key.is_empty()
                && key
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
        };
        let contract_keys = RESOURCE_CONTRACTS
            .iter()
            .flat_map(|contract| contract.read_projections)
            .map(|projection| projection.key);
        for key in STATIC_QUERY_KEYS.iter().copied().chain(contract_keys) {
            assert!(
                plain(key),
                "split key `{key}` must be [A-Za-z0-9_-]+ or it breaks the tokenizer"
            );
        }
        for key in RAW_VALUE_KEYS {
            assert!(is_query_key(key), "raw-value key `{key}` must also split");
        }
    }

    /// Several contract keys are everyday identifiers (`new`, `state`, `table`,
    /// `match`, `diff`, `process`). A token after `&` is a key only when the key
    /// is followed by `=`, `&`, or the end of the query, so code-shaped text
    /// that merely starts with one stays inside the grep value.
    #[test]
    fn code_shaped_ampersands_do_not_split() {
        for pattern in [
            "&new(",
            "Foo::new(&state.x)",
            "(&table)",
            "&match_arm",
            "&diff[0]",
            "&process_id",
        ] {
            assert_eq!(
                pairs(&format!("file:src/lib.rs?grep={pattern}")),
                owned(&[("grep", pattern)]),
                "`{pattern}` must stay one grep value"
            );
        }
    }

    /// The one ambiguous shape: a key name ending the query. It splits as a
    /// bare flag, which the file target then rejects by name (`%26full` keeps
    /// it literal).
    #[test]
    fn a_trailing_bare_key_splits_as_a_flag() {
        assert_eq!(
            pairs("file:src/lib.rs?grep=x&full"),
            owned(&[("grep", "x"), ("full", "")])
        );
    }
}
