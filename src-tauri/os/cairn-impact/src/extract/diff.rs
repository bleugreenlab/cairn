use std::{error::Error, fmt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffError(pub String);
impl fmt::Display for DiffError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
impl Error for DiffError {}
fn invalid(message: &str) -> DiffError {
    DiffError(message.into())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Range {
    pub start: usize,
    pub count: usize,
}
impl Range {
    pub(crate) fn offset(self) -> usize {
        self.start.saturating_sub(usize::from(self.count != 0))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hunk {
    pub before: Range,
    pub after: Range,
    pub lines: Vec<(u8, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileDiff {
    pub copy: bool,
    pub before: Option<String>,
    pub after: Option<String>,
    pub added: usize,
    pub deleted: usize,
    pub hunks: Vec<Hunk>,
}

pub(crate) fn safe_path(path: &str) -> bool {
    !path.is_empty()
        && !path.contains(['\\', '\0', ':'])
        && path
            .split('/')
            .all(|part| !matches!(part, "" | "." | "..") && !part.eq_ignore_ascii_case(".git"))
}

fn decode(path: &str) -> Result<String, DiffError> {
    if !path.starts_with('"') {
        return Ok(path.to_owned());
    }
    let inner = path
        .strip_prefix('"')
        .and_then(|p| p.strip_suffix('"'))
        .ok_or_else(|| invalid("unterminated quoted path"))?;
    let mut bytes = inner.bytes();
    let mut out = Vec::new();
    while let Some(b) = bytes.next() {
        if b != b'\\' {
            out.push(b);
            continue;
        }
        let value = match bytes.next() {
            Some(b'a') => 7,
            Some(b'b') => 8,
            Some(b't') => 9,
            Some(b'n') => 10,
            Some(b'v') => 11,
            Some(b'f') => 12,
            Some(b'r') => 13,
            Some(b'\\') => b'\\',
            Some(b'"') => b'"',
            Some(a @ b'0'..=b'3') => {
                let b = bytes
                    .next()
                    .filter(|x| (b'0'..=b'7').contains(x))
                    .ok_or_else(|| invalid("invalid octal path escape"))?;
                let c = bytes
                    .next()
                    .filter(|x| (b'0'..=b'7').contains(x))
                    .ok_or_else(|| invalid("invalid octal path escape"))?;
                (a - b'0') * 64 + (b - b'0') * 8 + (c - b'0')
            }
            _ => return Err(invalid("invalid quoted path escape")),
        };
        out.push(value);
    }
    String::from_utf8(out).map_err(|_| invalid("non-UTF-8 Git path"))
}

fn path(raw: &str, prefix: &str) -> Result<Option<String>, DiffError> {
    let raw = raw.strip_suffix('\t').unwrap_or(raw);
    if raw == "/dev/null" {
        return Ok(None);
    }
    let decoded = decode(raw)?;
    let value = decoded
        .strip_prefix(prefix)
        .ok_or_else(|| invalid("unexpected Git path prefix"))?;
    if !safe_path(value) {
        return Err(invalid("unsafe Git path"));
    }
    Ok(Some(value.to_owned()))
}

fn range(raw: &str, sign: char) -> Result<Range, DiffError> {
    let raw = raw
        .strip_prefix(sign)
        .ok_or_else(|| invalid("invalid hunk range"))?;
    let (start, count) = raw.split_once(',').unwrap_or((raw, "1"));
    let start = start.parse().map_err(|_| invalid("invalid hunk start"))?;
    let count = count.parse().map_err(|_| invalid("invalid hunk length"))?;
    if start == 0 && count != 0 {
        return Err(invalid("invalid hunk offset"));
    }
    Ok(Range { start, count })
}

pub(crate) fn header_paths(header: &str) -> Result<Vec<(String, String)>, DiffError> {
    let mut pairs = Vec::new();
    for (i, _) in header.match_indices(' ') {
        if let (Ok(Some(a)), Ok(Some(b))) = (path(&header[..i], "a/"), path(&header[i + 1..], "b/"))
        {
            pairs.push((a, b));
        }
    }
    if pairs.is_empty() {
        return Err(invalid("invalid diff --git paths"));
    }
    Ok(pairs)
}

pub fn parse_diff(input: &str) -> Result<Vec<FileDiff>, DiffError> {
    let mut files = Vec::new();
    let mut lines = input.split_inclusive('\n').peekable();
    while let Some(header) = lines.next() {
        let header = header
            .trim_end_matches('\n')
            .strip_prefix("diff --git ")
            .ok_or_else(|| invalid("expected diff --git header"))?;
        let mut pairs = header_paths(header)?;
        let mut file = FileDiff {
            copy: false,
            before: None,
            after: None,
            added: 0,
            deleted: 0,
            hunks: Vec::new(),
        };
        let (mut old, mut new) = (None, None);
        let (mut add, mut delete) = (false, false);
        while let Some(&raw) = lines.peek() {
            let line = raw.trim_end_matches('\n');
            if line.starts_with("diff --git ") {
                break;
            }
            lines.next();
            if let Some(p) = line
                .strip_prefix("--- ")
                .or_else(|| line.strip_prefix("rename from "))
                .or_else(|| line.strip_prefix("copy from "))
            {
                let p = path(p, if line.starts_with("--- ") { "a/" } else { "" })?;
                if old.as_ref().is_some_and(|prev| prev != &p) {
                    return Err(invalid("conflicting old paths"));
                }
                file.copy |= line.starts_with("copy from ");
                old = Some(p);
            } else if let Some(p) = line
                .strip_prefix("+++ ")
                .or_else(|| line.strip_prefix("rename to "))
                .or_else(|| line.strip_prefix("copy to "))
            {
                let p = path(p, if line.starts_with("+++ ") { "b/" } else { "" })?;
                if new.as_ref().is_some_and(|prev| prev != &p) {
                    return Err(invalid("conflicting new paths"));
                }
                new = Some(p);
            } else if line.starts_with("new file mode ") {
                add = true;
            } else if line.starts_with("deleted file mode ") {
                delete = true;
            } else if let Some(ranges) = line
                .strip_prefix("@@ ")
                .and_then(|s| s.split_once(" @@").map(|p| p.0))
            {
                let (a, b) = ranges
                    .split_once(' ')
                    .ok_or_else(|| invalid("invalid hunk header"))?;
                let mut h = Hunk {
                    before: range(a, '-')?,
                    after: range(b, '+')?,
                    lines: Vec::new(),
                };
                let (mut a, mut b) = (0, 0);
                while a < h.before.count || b < h.after.count {
                    let row = lines.next().ok_or_else(|| invalid("truncated hunk"))?;
                    let kind = row.as_bytes()[0];
                    match kind {
                        b' ' => {
                            a += 1;
                            b += 1;
                        }
                        b'+' => {
                            b += 1;
                            file.added += 1;
                        }
                        b'-' => {
                            a += 1;
                            file.deleted += 1;
                        }
                        _ => return Err(invalid("invalid hunk line")),
                    }
                    let mut data = &row[1..];
                    if lines.peek().is_some_and(|line| {
                        line.trim_end_matches('\n') == "\\ No newline at end of file"
                    }) {
                        lines.next();
                        data = data
                            .strip_suffix('\n')
                            .ok_or_else(|| invalid("invalid missing newline marker"))?;
                    } else if !data.ends_with('\n') {
                        return Err(invalid("unterminated patch line"));
                    }
                    h.lines.push((kind, data.to_owned()));
                }
                if a != h.before.count || b != h.after.count {
                    return Err(invalid("hunk line count mismatch"));
                }
                file.hunks.push(h);
            } else if ![
                "index ",
                "old mode ",
                "new mode ",
                "similarity index ",
                "dissimilarity index ",
            ]
            .iter()
            .any(|p| line.starts_with(p))
            {
                return Err(invalid("unsupported patch metadata or content"));
            }
        }
        if (file.copy && (add || delete || old.is_none() || new.is_none()))
            || add && delete
            || add && old.as_ref().is_some_and(Option::is_some)
            || delete && new.as_ref().is_some_and(Option::is_some)
        {
            return Err(invalid("inconsistent file operation"));
        }
        pairs.retain(|(a, b)| {
            old.as_ref().and_then(Option::as_ref).is_none_or(|p| p == a)
                && new.as_ref().and_then(Option::as_ref).is_none_or(|p| p == b)
        });
        if pairs.len() > 1 && old.is_none() && new.is_none() {
            pairs.retain(|(a, b)| a == b);
        }
        if pairs.len() != 1 {
            return Err(invalid("ambiguous or mismatched Git paths"));
        }
        let (a, b) = pairs.pop().unwrap();
        file.before = old.unwrap_or_else(|| (!add).then_some(a));
        file.after = new.unwrap_or_else(|| (!delete).then_some(b));
        if file.before.is_none() && file.after.is_none() {
            return Err(invalid("missing both file identities"));
        }
        files.push(file);
    }
    Ok(files)
}
