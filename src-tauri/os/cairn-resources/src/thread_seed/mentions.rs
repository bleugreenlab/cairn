use std::collections::HashMap;

use crate::transcript::TurnBlock;

fn block_mentions(block: &TurnBlock<'_>, uri: &str) -> bool {
    block
        .events
        .iter()
        .any(|event| mentions_uri(&event.data, uri))
}

const ISSUE_SCHEME: &str = "cairn://p/";

pub(super) struct Mentions<'a, 'b> {
    blocks: &'a [TurnBlock<'b>],
    ids: HashMap<String, u32>,
    named: Vec<Vec<u32>>,
}

impl<'a, 'b> Mentions<'a, 'b> {
    pub(super) fn none(blocks: &'a [TurnBlock<'b>]) -> Self {
        Self::index(blocks, std::iter::empty())
    }

    pub(super) fn index<'u>(
        blocks: &'a [TurnBlock<'b>],
        uris: impl IntoIterator<Item = &'u str>,
    ) -> Self {
        let mut ids: HashMap<String, u32> = HashMap::new();
        let mut longest_project = 0;
        for uri in uris {
            if let Some(project) = canonical_issue_project(uri) {
                longest_project = longest_project.max(project.len());
                let next = ids.len() as u32;
                ids.entry(uri.to_string()).or_insert(next);
            }
        }
        let named = if ids.is_empty() {
            vec![Vec::new(); blocks.len()]
        } else {
            blocks
                .iter()
                .map(|block| {
                    let mut found: Vec<u32> = Vec::new();
                    for event in &block.events {
                        for (at, _) in event.data.match_indices(ISSUE_SCHEME) {
                            let id = issue_uri_at(&event.data, at, longest_project)
                                .and_then(|uri| ids.get(uri));
                            if let Some(id) = id {
                                if !found.contains(id) {
                                    found.push(*id);
                                }
                            }
                        }
                    }
                    found
                })
                .collect()
        };
        Self { blocks, ids, named }
    }

    pub(super) fn names(&self, index: usize, uri: &str) -> bool {
        match self.ids.get(uri) {
            Some(id) => self.named[index].contains(id),
            None => block_mentions(&self.blocks[index], uri),
        }
    }
}

fn canonical_issue_project(uri: &str) -> Option<&str> {
    let (project, number) = uri.strip_prefix(ISSUE_SCHEME)?.split_once('/')?;
    (!project.is_empty() && !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()))
        .then_some(project)
}

fn issue_uri_at(text: &str, at: usize, longest_project: usize) -> Option<&str> {
    let start = at + ISSUE_SCHEME.len();
    let rest = &text.as_bytes()[start..];
    let slash = rest
        .iter()
        .take(longest_project + 1)
        .position(|byte| *byte == b'/')
        .filter(|slash| *slash > 0)?;
    let digits = rest[slash + 1..]
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    (digits > 0).then(|| &text[at..start + slash + 1 + digits])
}

pub(super) fn mentions_uri(haystack: &str, uri: &str) -> bool {
    let mut from = 0;
    while let Some(offset) = haystack[from..].find(uri) {
        let at = from + offset;
        let after = haystack[at + uri.len()..].chars().next();
        if !matches!(after, Some(character) if character.is_ascii_digit()) {
            return true;
        }
        from = at + uri.len();
    }
    false
}
