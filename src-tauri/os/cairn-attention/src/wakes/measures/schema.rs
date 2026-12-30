use cairn_common::adjustment::edit_distance;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasureSqlError {
    pub message: String,
    pub missing: Option<MissingSchema>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaKind {
    Table,
    Column,
}

impl SchemaKind {
    pub fn noun(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Column => "column",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingSchema {
    pub kind: SchemaKind,
    pub name: String,
}

impl MissingSchema {
    pub fn bare(&self) -> &str {
        self.name.rsplit('.').next().unwrap_or(&self.name)
    }

    pub fn qualifier(&self) -> Option<&str> {
        self.name.rsplit_once('.').map(|(qualifier, _)| qualifier)
    }
}

impl std::fmt::Display for MeasureSqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

pub(super) fn missing_schema(error: &str) -> Option<MissingSchema> {
    [
        ("no such column: ", SchemaKind::Column),
        ("no such table: ", SchemaKind::Table),
    ]
    .into_iter()
    .find_map(|(marker, kind)| {
        let at = error.find(marker)? + marker.len();
        let name: String = error[at..]
            .chars()
            .take_while(|c| !c.is_whitespace() && !matches!(c, ',' | ';' | ')'))
            .collect();
        let name = name.trim_matches(|c| matches!(c, '"' | '\'' | '`'));
        (!name.is_empty()).then(|| MissingSchema {
            kind,
            name: name.to_string(),
        })
    })
}

#[doc(hidden)]
pub fn schema_added_in(patch: &str, missing: &MissingSchema) -> Option<String> {
    let name = missing.bare();
    let mut mentioned = None;
    for (path, line) in added_lines(patch) {
        let words = identifiers(line);
        if declares(&words, missing.kind, name) {
            return Some(path.to_string());
        }
        if mentioned.is_none()
            && path.contains("migrations/")
            && words.iter().any(|word| word.eq_ignore_ascii_case(name))
        {
            mentioned = Some(path.to_string());
        }
    }
    mentioned
}

pub(super) fn added_lines(patch: &str) -> impl Iterator<Item = (&str, &str)> {
    let mut path = "";
    patch.lines().filter_map(move |line| {
        if line.starts_with("diff --git ") {
            path = "";
            return None;
        }
        if let Some(target) = line.strip_prefix("+++ ") {
            path = target.strip_prefix("b/").unwrap_or(target);
            return None;
        }
        let added = line.strip_prefix('+')?;
        (!path.is_empty()).then_some((path, added))
    })
}

pub(super) fn identifiers(text: &str) -> Vec<&str> {
    text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|word| !word.is_empty())
        .collect()
}

pub(super) fn declares(words: &[&str], kind: SchemaKind, name: &str) -> bool {
    let is = |at: usize, word: &str| {
        words
            .get(at)
            .is_some_and(|found| found.eq_ignore_ascii_case(word))
    };
    (0..words.len()).any(|at| match kind {
        SchemaKind::Table => {
            (is(at, "table") || is(at, "view")) && (0..at).any(|before| is(before, "create")) && {
                let guarded = is(at + 1, "if") && is(at + 2, "not") && is(at + 3, "exists");
                is(if guarded { at + 4 } else { at + 1 }, name)
            }
        }
        SchemaKind::Column => {
            is(at, "add") && is(if is(at + 1, "column") { at + 2 } else { at + 1 }, name)
        }
    })
}

pub(super) const NEAREST_SHOWN: usize = 3;

pub(super) fn referenced_relations(
    sql: &str,
    qualifier: Option<&str>,
    relations: &[String],
) -> Vec<String> {
    if let Some(table) = qualifier.and_then(|qualifier| {
        relations
            .iter()
            .find(|relation| relation.eq_ignore_ascii_case(qualifier))
    }) {
        return vec![table.clone()];
    }
    let words = identifiers(sql);
    relations
        .iter()
        .filter(|relation| words.iter().any(|word| word.eq_ignore_ascii_case(relation)))
        .cloned()
        .collect()
}

pub(super) fn nearest<'a>(
    wanted: &str,
    candidates: impl Iterator<Item = (&'a str, &'a str)>,
) -> Vec<&'a str> {
    let wanted = wanted.to_ascii_lowercase();
    let words: Vec<&str> = wanted.split('_').filter(|word| word.len() >= 3).collect();
    let mut close: Vec<(usize, usize, &'a str)> = candidates
        .filter_map(|(shown, compared)| {
            let compared = compared.to_ascii_lowercase();
            let theirs: Vec<&str> = compared.split('_').collect();
            let shared = words.iter().filter(|word| theirs.contains(word)).count();
            let distance = edit_distance(&wanted, &compared);
            let near = distance <= (wanted.len() / 4).max(2);
            let kin = shared > 0 && shared * 2 >= words.len().max(2);
            (near || kin).then_some((words.len() - shared, distance, shown))
        })
        .collect();
    close.sort();
    close
        .into_iter()
        .take(NEAREST_SHOWN)
        .map(|(_, _, shown)| shown)
        .collect()
}
