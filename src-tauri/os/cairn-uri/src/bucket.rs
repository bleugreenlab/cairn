use crate::percent::{decode_component, encode_component};

pub const MAX_SEGMENTS: usize = 64;
pub const MAX_ENCODED_BYTES: usize = 1024;

pub fn validate_segment(segment: &str, raw: &str) -> Result<(), String> {
    validate_segment_for("bucket", segment, raw)
}

fn validate_segment_for(noun: &str, segment: &str, raw: &str) -> Result<(), String> {
    if segment.is_empty() {
        return Err(format!(
            "{noun} path '{raw}' has an empty segment; a path may not contain '//'"
        ));
    }
    if segment == "." || segment == ".." {
        return Err(format!(
            "{noun} path '{raw}' has a '{segment}' segment; a path names its folders literally"
        ));
    }
    if let Some(bad) = segment
        .chars()
        .find(|c| matches!(c, '/' | '\\') || c.is_control())
    {
        return Err(format!(
            "{noun} path '{raw}' has a segment containing {bad:?}, which no path segment may hold"
        ));
    }
    Ok(())
}

// WHY: each segment is decoded exactly once, so `%252e%252e` stays `%2e%2e` and
// never becomes `..`; the index and the authority key both parse paths here.
pub fn canonical_segments(raw_path: &str) -> Result<Vec<String>, String> {
    let trimmed = raw_path.strip_suffix('/').unwrap_or(raw_path);
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    decode_segments("bucket", trimmed.split('/'), raw_path)
}

pub(crate) fn decode_segments<'a>(
    noun: &str,
    parts: impl IntoIterator<Item = &'a str>,
    raw_path: &str,
) -> Result<Vec<String>, String> {
    if raw_path.contains(['?', '#']) {
        return Err(format!(
            "{noun} path '{raw_path}' contains '?' or '#'; encode them as %3F and %23"
        ));
    }
    let mut segments = Vec::new();
    for raw in parts {
        let segment = decode_component(raw)
            .map_err(|_| format!("{noun} path '{raw_path}' has a malformed percent escape"))?;
        validate_segment_for(noun, &segment, raw_path)?;
        segments.push(segment);
    }
    check_bounds(noun, &segments, raw_path)?;
    Ok(segments)
}

pub fn validate_segments(segments: &[String]) -> Result<(), String> {
    validate_segments_for("bucket", segments)
}

pub(crate) fn validate_segments_for(noun: &str, segments: &[String]) -> Result<(), String> {
    let joined = segments.join("/");
    for segment in segments {
        validate_segment_for(noun, segment, &joined)?;
    }
    check_bounds(noun, segments, &joined)
}

fn check_bounds(noun: &str, segments: &[String], raw: &str) -> Result<(), String> {
    if segments.len() > MAX_SEGMENTS {
        return Err(format!(
            "{noun} path '{raw}' has {} segments; at most {MAX_SEGMENTS} are allowed",
            segments.len()
        ));
    }
    let encoded = encoded_path(segments).len();
    if encoded > MAX_ENCODED_BYTES {
        return Err(format!(
            "{noun} path '{raw}' is {encoded} bytes encoded; at most {MAX_ENCODED_BYTES} are allowed"
        ));
    }
    Ok(())
}

pub fn encoded_path(segments: &[String]) -> String {
    segments
        .iter()
        .map(|segment| encode_component(segment))
        .collect::<Vec<_>>()
        .join("/")
}

pub fn parse_bucket_segments(name: &str, rest: &[&str]) -> Result<(String, Vec<String>), String> {
    let decoded = decode_component(name)
        .map_err(|_| format!("bucket name '{name}' has a malformed percent escape"))?;
    validate_segment(&decoded, name).map_err(|error| format!("invalid bucket name: {error}"))?;
    Ok((decoded, canonical_segments(&rest.join("/"))?))
}

#[cfg(test)]
mod tests;
