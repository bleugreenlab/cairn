use super::parse::parse_uri;
use crate::CairnResource;

pub const ROOT_URI: &str = "cairn://";

const HOME_PREFIX: &str = "cairn:~";

const PROJECT_PREFIX: &str = "cairn:@";

pub fn home_relative_suffix(uri: &str) -> Option<&str> {
    let suffix = uri.strip_prefix(HOME_PREFIX)?;
    if let Some(path) = suffix.strip_prefix('/') {
        Some(path)
    } else if suffix.is_empty() || suffix.starts_with('?') {
        Some(suffix)
    } else {
        None
    }
}

pub fn project_relative_suffix(uri: &str) -> Option<&str> {
    let suffix = uri.strip_prefix(PROJECT_PREFIX)?;
    Some(suffix.strip_prefix('/').unwrap_or(suffix))
}

pub fn uri_segments(uri: &str) -> Result<Vec<String>, String> {
    let identity = uri.split('?').next().unwrap_or(uri);
    let rest = identity
        .strip_prefix(ROOT_URI)
        .ok_or_else(|| format!("not a canonical cairn:// URI: {uri}"))?;
    Ok(rest
        .split('/')
        .filter(|segment| !segment.is_empty())
        .map(str::to_string)
        .collect())
}

fn join(segments: &[String]) -> String {
    format!("{ROOT_URI}{}", segments.join("/"))
}

pub fn nearest_ancestor(uri: &str) -> Option<String> {
    let mut segments = uri_segments(uri).ok()?;
    if segments.is_empty() {
        return None;
    }

    loop {
        segments.pop();
        if segments.is_empty() {
            return Some(ROOT_URI.to_string());
        }
        let candidate = join(&segments);
        if parse_uri(&candidate).is_some() {
            return Some(candidate);
        }
    }
}

pub fn owning_home(uri: &str) -> Option<String> {
    let resolved = crate::delegate_thread_descendant(parse_uri(uri)?).ok()?;
    let mut segments = uri_segments(&resolved.to_uri()).ok()?;
    while !segments.is_empty() {
        let candidate = join(&segments);
        if let Some(raw) = parse_uri(&candidate) {
            let is_thread =
                crate::thread_home_path(&raw).is_some_and(|(_, _, rest)| rest.is_empty());
            match crate::delegate_thread_descendant(raw) {
                Ok(home @ (CairnResource::Node { .. } | CairnResource::Task { .. })) => {
                    return Some(home.to_uri())
                }
                Ok(home) if is_thread => return Some(home.to_uri()),
                _ => {}
            }
        }
        segments.pop();
    }
    None
}

fn walk(base: &[String], path: &str) -> Result<Vec<String>, String> {
    let mut segments = base.to_vec();
    for segment in path.split('/') {
        match segment {
            "" | "." => continue,
            ".." => match nearest_ancestor(&join(&segments)) {
                Some(ancestor) => segments = uri_segments(&ancestor)?,
                None => return Err(format!("already at {ROOT_URI}")),
            },
            other => segments.push(other.to_string()),
        }
    }
    Ok(segments)
}

pub fn resolve_relative(base: &str, input: &str) -> Result<String, String> {
    let input = input.trim();
    if input.is_empty() {
        return Err("empty navigation input".to_string());
    }
    if home_relative_suffix(input).is_some() || project_relative_suffix(input).is_some() {
        return Ok(input.to_string());
    }

    let (identity, query) = match input.split_once('?') {
        Some((identity, query)) => (identity, Some(query)),
        None => (input, None),
    };

    let segments = if let Some(rest) = identity.strip_prefix(ROOT_URI) {
        walk(&[], rest)?
    } else if let Some(rest) = identity.strip_prefix('/') {
        walk(&[], rest)?
    } else if identity.contains(':') {
        return Err(format!("not a cairn target: {identity}"));
    } else {
        walk(&uri_segments(base)?, identity)?
    };

    let uri = join(&segments);
    if !segments.is_empty() && parse_uri(&uri).is_none() {
        return Err(format!("{uri} does not name a resource"));
    }
    Ok(match query {
        Some(query) if !query.is_empty() => format!("{uri}?{query}"),
        _ => uri,
    })
}

pub fn anchor_address(uri: &str, home: Option<&str>, project: Option<&str>) -> Option<String> {
    let absolute = if uri.starts_with(ROOT_URI) {
        uri.to_owned()
    } else if let Some(suffix) = uri.strip_prefix(HOME_PREFIX) {
        home_relative_suffix(uri)?;
        format!("{}{suffix}", home?.trim_end_matches('/'))
    } else {
        let suffix = project_relative_suffix(uri)?;
        let base = crate::build_project_uri(project?);
        if suffix.is_empty() || suffix.starts_with('?') {
            format!("{base}{suffix}")
        } else {
            format!("{base}/{suffix}")
        }
    };
    crate::delegate_thread_descendant(parse_uri(&absolute)?).ok()?;
    Some(absolute)
}

#[cfg(test)]
mod tests;
