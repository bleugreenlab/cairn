use super::parse::parse_uri;
use super::types::CairnResource;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UriMatch {
    pub uri: String,
    pub resource: CairnResource,
}

pub fn scan_markdown_stored_images(text: &str) -> Vec<UriMatch> {
    let mut found = Vec::new();
    let mut fence: Option<(char, usize)> = None;

    for line in text.lines() {
        let trimmed = line.trim_start_matches(' ');
        let indent = line.len() - trimmed.len();
        let marker = trimmed.chars().next();
        let marker_len = marker
            .filter(|c| matches!(c, '`' | '~'))
            .map(|c| trimmed.chars().take_while(|next| *next == c).count())
            .unwrap_or_default();
        if indent <= 3 && marker_len >= 3 {
            match fence {
                None => fence = Some((marker.unwrap(), marker_len)),
                Some((open, width)) if marker == Some(open) && marker_len >= width => fence = None,
                _ => {}
            }
            continue;
        }
        if fence.is_some() {
            continue;
        }

        let mut rest = line;
        while let Some(image_start) = rest.find("![") {
            let after_bang = &rest[image_start + 2..];
            let Some(destination_start) = after_bang.find("](") else {
                break;
            };
            let destination = &after_bang[destination_start + 2..];
            let Some(destination_end) = destination.find(')') else {
                break;
            };
            let uri = destination[..destination_end]
                .trim()
                .trim_matches(['<', '>']);
            if let Some(resource) = parse_uri(uri) {
                if matches!(resource, CairnResource::ProjectImage { .. }) {
                    found.push(UriMatch {
                        uri: uri.to_string(),
                        resource,
                    });
                }
            }
            rest = &destination[destination_end + 1..];
        }
    }
    found
}

fn continues_uri(c: char) -> bool {
    !c.is_whitespace() && !matches!(c, ')' | ']' | '}' | '>' | '"' | '\'' | '`' | '<' | '(')
}

const TRAILING_PUNCTUATION: &[char] = &['.', ',', ';', ':', '!', '?'];

pub fn scan_stored_images(text: &str) -> Vec<UriMatch> {
    scan_uris(text)
        .into_iter()
        .filter(|found| matches!(found.resource, CairnResource::ProjectImage { .. }))
        .collect()
}

pub fn scan_uris(text: &str) -> Vec<UriMatch> {
    let prefix = "cairn://";
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find(prefix) {
        let candidate_start = start;
        let tail = &rest[candidate_start..];
        let end = tail
            .char_indices()
            .find(|(_, c)| !continues_uri(*c))
            .map(|(index, _)| index)
            .unwrap_or(tail.len());
        let mut candidate = &tail[..end];
        loop {
            if let Some(resource) = parse_uri(candidate) {
                found.push(UriMatch {
                    uri: candidate.to_string(),
                    resource,
                });
                break;
            }
            match candidate.strip_suffix(TRAILING_PUNCTUATION) {
                Some(shorter) if !shorter.is_empty() => candidate = shorter,
                _ => break,
            }
        }
        rest = &tail[end.max(1)..];
    }
    found
}

pub fn scan_reference_uris(text: &str) -> Vec<String> {
    scan_references(text, false)
}

pub fn scan_cairn_pointers(text: &str) -> Vec<String> {
    scan_references(text, true)
}

fn scan_references(text: &str, pointers: bool) -> Vec<String> {
    let mut found = Vec::new();
    let mut index = 0;
    while index < text.len() {
        let rest = &text[index..];
        let cairn = rest
            .find("cairn://")
            .into_iter()
            .chain(pointers.then(|| rest.find("cairn:~/")).flatten())
            .chain(pointers.then(|| rest.find("cairn:@/")).flatten())
            .min();
        let file = file_scheme_start(text, index);
        let start = match (cairn, file) {
            (Some(cairn), Some(file)) => cairn.min(file),
            (Some(cairn), None) => cairn,
            (None, Some(file)) => file,
            (None, None) => break,
        };
        let tail = &rest[start..];
        let end = tail
            .char_indices()
            .find(|(_, c)| !continues_uri(*c))
            .map(|(at, _)| at)
            .unwrap_or(tail.len());
        let mut candidate = &tail[..end];
        let is_file = Some(start) == file && Some(start) != cairn;
        let shed = candidate.trim_end_matches(TRAILING_PUNCTUATION);
        let is_relative =
            pointers && (candidate.starts_with("cairn:~/") || candidate.starts_with("cairn:@/"));
        if !is_file && (is_relative || parse_uri(shed).is_some()) {
            candidate = shed;
        }
        loop {
            let accepted = if is_file {
                candidate.len() > "file:".len() && !candidate.ends_with(TRAILING_PUNCTUATION)
            } else {
                is_relative || parse_uri(candidate).is_some()
            };
            if accepted {
                if !pointers || !is_file {
                    found.push(candidate.to_string());
                }
                break;
            }
            match candidate.strip_suffix(TRAILING_PUNCTUATION) {
                Some(shorter) if !shorter.is_empty() => candidate = shorter,
                _ => break,
            }
        }
        index += start + end.max(1);
        while !text.is_char_boundary(index) {
            index += 1;
        }
    }
    found
}

fn file_scheme_start(text: &str, from: usize) -> Option<usize> {
    let mut offset = from;
    while let Some(found) = text[offset..].find("file:") {
        let at = offset + found;
        let starts_word = text[..at]
            .chars()
            .next_back()
            .is_none_or(|c| !(c.is_alphanumeric() || c == '_' || c == '-' || c == '/'));
        if starts_word {
            return Some(at - from);
        }
        offset = at + "file:".len();
    }
    None
}

#[cfg(test)]
mod tests;
