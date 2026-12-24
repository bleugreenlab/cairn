use std::collections::{hash_map::Entry, BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use crate::extract::language::{text, Language};

pub(crate) const MAX_REFERENCES: usize = 256;
pub const MAX_SEED_SYMBOLS: usize = 32;
pub(crate) const MAX_POSTINGS: usize = 64;

pub(crate) fn useful(name: &str) -> bool {
    (3..=96).contains(&name.len())
        && name
            .chars()
            .next()
            .is_some_and(|ch| ch.is_alphabetic() || ch == '_')
        && name.chars().all(|ch| ch.is_alphanumeric() || ch == '_')
        && !matches!(
            name,
            "new"
                | "value"
                | "values"
                | "self"
                | "Self"
                | "super"
                | "crate"
                | "this"
                | "true"
                | "false"
                | "None"
                | "Some"
                | "Result"
                | "String"
                | "Option"
                | "null"
                | "undefined"
                | "return"
                | "const"
                | "async"
                | "await"
                | "void"
        )
}

fn identifiers<'a>(
    root: tree_sitter::Node<'_>,
    source: &'a str,
    mut visit: impl FnMut(&'a str, usize, bool, bool),
) {
    let mut cursor = root.walk();
    loop {
        let node = cursor.node();
        if node.child_count() == 0
            && node.is_named()
            && (node.kind() == "identifier" || node.kind().ends_with("_identifier"))
        {
            let name = text(node, source);
            if useful(name) {
                let prominent = node.parent().is_some_and(|parent| {
                    matches!(
                        parent.kind(),
                        "scoped_identifier"
                            | "scoped_type_identifier"
                            | "qualified_identifier"
                            | "field_expression"
                            | "member_expression"
                            | "selector_expression"
                            | "attribute"
                            | "call"
                            | "call_expression"
                            | "enum_variant"
                    ) && ["name", "field", "property", "attribute", "function"]
                        .into_iter()
                        .any(|field| parent.child_by_field_name(field) == Some(node))
                });
                let variant = node.parent().is_some_and(|parent| {
                    parent.kind() == "enum_variant"
                        && parent.child_by_field_name("name") == Some(node)
                });
                visit(name, node.start_position().row + 1, prominent, variant);
            }
        }
        if cursor.goto_first_child() {
            continue;
        }
        while !cursor.goto_next_sibling() {
            if !cursor.goto_parent() {
                return;
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SourceNames {
    pub symbols: Vec<String>,
    pub exported: Vec<String>,
    pub references: Vec<String>,
}

fn project_declaration(node: tree_sitter::Node<'_>) -> bool {
    node.kind() != "variable_declarator"
        || node
            .parent()
            .and_then(|statement| statement.parent())
            .is_some_and(|scope| matches!(scope.kind(), "program" | "export_statement"))
}

pub(crate) fn source_names(path: &str, bytes: &[u8]) -> SourceNames {
    let Some((language, source)) = Language::for_path(path).zip(std::str::from_utf8(bytes).ok())
    else {
        return SourceNames::default();
    };
    let Some(tree) = language.parse(source) else {
        return SourceNames::default();
    };
    let mut names = SourceNames::default();
    for (node, declaration) in language.declaration_nodes(source, tree.root_node()) {
        if !project_declaration(node) {
            continue;
        }
        let name = text(declaration.name, source);
        if declaration.exported {
            names.exported.push(name.to_owned());
        }
        names.symbols.push(name.to_owned());
    }
    let (mut prominent, mut other) = (BTreeSet::new(), BTreeSet::new());
    identifiers(tree.root_node(), source, |name, _, important, _| {
        let refs = if important {
            &mut prominent
        } else {
            &mut other
        };
        if refs.len() < MAX_REFERENCES {
            refs.insert(name);
        }
    });
    names.references = prominent
        .iter()
        .copied()
        .chain(other.into_iter().filter(|name| !prominent.contains(name)))
        .take(MAX_REFERENCES)
        .map(str::to_owned)
        .collect();
    names
}

type Postings = BTreeMap<Arc<str>, bool>;

#[derive(Clone, Default)]
pub(crate) struct IdentifierIndex {
    files: HashMap<String, Arc<Postings>>,
}

impl IdentifierIndex {
    pub(crate) fn insert(&mut self, path: &str, facts: &crate::facts::FileFacts) {
        let path: Arc<str> = path.into();
        for (name, definition) in Self::names(facts) {
            Arc::make_mut(self.files.entry(name.to_owned()).or_default())
                .insert(path.clone(), definition);
        }
    }

    pub(crate) fn remove(&mut self, path: &str, facts: &crate::facts::FileFacts) {
        for (name, _) in Self::names(facts) {
            if let Entry::Occupied(mut entry) = self.files.entry(name.to_owned()) {
                let files = Arc::make_mut(entry.get_mut());
                files.remove(path);
                if files.is_empty() {
                    entry.remove();
                }
            }
        }
    }

    fn names(facts: &crate::facts::FileFacts) -> impl Iterator<Item = (&str, bool)> {
        facts
            .references
            .iter()
            .map(|name| (name.as_str(), false))
            .chain(facts.symbols.iter().map(|name| (name.as_str(), true)))
            .filter(|(name, _)| useful(name))
    }

    pub(crate) fn postings(&self, name: &str) -> Option<&Postings> {
        self.files.get(name).map(Arc::as_ref)
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangedSymbol {
    pub name: String,
    pub(crate) path: String,
    pub(crate) declaration: bool,
}

pub fn changed_symbols(
    store: &cairn_codec::objects::ObjectStore,
    changes: impl IntoIterator<Item = cairn_codec::objects::NameStatus>,
    limits: &cairn_codec::objects::ObjectReadLimits,
) -> Vec<ChangedSymbol> {
    let mut limits = limits.clone();
    limits.max_blob_bytes = Some(limits.max_blob_bytes.unwrap_or(128 * 1024).min(128 * 1024));
    let mut by_file = Vec::new();
    for file in changes
        .into_iter()
        .filter_map(|file| Language::for_path(&file.path).map(|language| (file, language)))
        .take(32)
    {
        if std::time::Instant::now() >= limits.deadline {
            break;
        }
        let (file, language) = file;
        let read = |oid: Option<&str>, mode: Option<u16>| -> Option<String> {
            let Some(oid) = oid.filter(|_| mode.is_some_and(crate::facts::is_regular)) else {
                return Some(String::new());
            };
            String::from_utf8(store.blob(oid, &limits).ok()?)
                .ok()
                .filter(|source| !source.contains('\0'))
        };
        let Some(before) = read(file.old_oid.as_deref(), file.old_mode) else {
            continue;
        };
        let Some(after) = read(file.new_oid.as_deref(), file.new_mode) else {
            continue;
        };
        let (removed, added) = cairn_codec::diff::changed_source_lines(&before, &after);
        let mut enclosing = BTreeSet::new();
        let (mut variants, mut prominent, mut edited_names) =
            (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        for (source, lines) in [(&after, added), (&before, removed)] {
            if lines.is_empty() {
                continue;
            }
            let Some(tree) = language.parse(source) else {
                continue;
            };
            identifiers(
                tree.root_node(),
                source,
                |name, line, important, variant| {
                    let names = if variant {
                        &mut variants
                    } else if important {
                        &mut prominent
                    } else {
                        &mut edited_names
                    };
                    if lines.binary_search(&line).is_ok() && names.len() < MAX_SEED_SYMBOLS {
                        names.insert(name.to_owned());
                    }
                },
            );
            for (node, declaration) in language.declaration_nodes(source, tree.root_node()) {
                if !project_declaration(node) {
                    continue;
                }
                let name = text(declaration.name, source);
                let start = declaration.span.start_position().row + 1;
                let end = declaration.span.end_position();
                let end = end.row + usize::from(end.column != 0);
                let first = lines.partition_point(|line| *line < start);
                if lines.get(first).is_some_and(|line| *line <= end) && useful(name) {
                    enclosing.insert((end - start, name.to_owned()));
                }
            }
        }
        by_file.push((
            file.path,
            variants
                .into_iter()
                .chain(enclosing.into_iter().take(8).map(|(_, name)| name))
                .map(|name| (name, true))
                .chain(
                    prominent
                        .into_iter()
                        .chain(edited_names)
                        .map(|name| (name, false)),
                ),
        ));
    }
    let mut result = Vec::new();
    let mut seen = BTreeSet::new();
    loop {
        let mut advanced = false;
        for (path, names) in &mut by_file {
            if let Some((name, declaration)) =
                names.find(|(name, _)| seen.insert((path.clone(), name.clone())))
            {
                result.push(ChangedSymbol {
                    name,
                    path: path.clone(),
                    declaration,
                });
                advanced = true;
                if result.len() == MAX_SEED_SYMBOLS {
                    return result;
                }
            }
        }
        if !advanced {
            return result;
        }
    }
}
