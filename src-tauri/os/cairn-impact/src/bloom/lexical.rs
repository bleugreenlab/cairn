use crate::bloom::graph::RawEdge;
use crate::bloom::Node;
use std::collections::HashMap;

fn snake(text: &str) -> String {
    let mut out = String::new();
    let mut previous = None;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_ascii_uppercase()
            && previous.is_some_and(|p: char| {
                p.is_ascii_lowercase()
                    || p.is_ascii_digit()
                    || (p.is_ascii_uppercase()
                        && chars.peek().is_some_and(char::is_ascii_lowercase))
            })
        {
            out.push('_');
        }
        out.push(c.to_ascii_lowercase());
        previous = Some(c);
    }
    out
}

const GENERIC: &[&str] = &[
    "mod", "lib", "index", "main", "tests", "test", "utils", "util", "helpers", "helper", "error",
    "errors", "config", "types", "common", "state", "client", "server", "handler", "handlers",
    "model", "models", "service", "services", "routes", "router", "schema", "store", "storage",
    "db", "api", "app", "ui", "readme", "cargo", "package", "tsconfig", "build", "init",
];

const SCRIPTS: [&str; 4] = ["ts", "tsx", "js", "jsx"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Kind {
    Stem,
    Symbol,
}

impl Kind {
    pub(crate) fn links(self, size: usize) -> bool {
        let limit = match self {
            Kind::Stem => 6,
            Kind::Symbol => 8,
        };
        (2..=limit).contains(&size)
    }

    fn weight(self, size: usize, a: &Node, b: &Node) -> f64 {
        let others = (size - 1) as f64;
        match self {
            Kind::Stem => {
                let rust = |n: &Node| n.path.ends_with(".rs");
                let factor = if rust(a) != rust(b) || a.crate_name != b.crate_name {
                    1.1
                } else {
                    0.7
                };
                0.9 / others.sqrt() * factor
            }
            Kind::Symbol => 0.85 / others,
        }
    }
}

pub(crate) fn names(node: &Node) -> Vec<(Kind, String)> {
    let mut names = Vec::new();
    if let Some((base, ext)) = node.path.rsplit_once('.') {
        if ext == "rs" || SCRIPTS.contains(&ext) {
            let name = base.rsplit('/').next().unwrap_or(base);
            let clean = [".test", ".spec", ".stories"]
                .into_iter()
                .find_map(|s| name.strip_suffix(s))
                .unwrap_or(name);
            let stem = snake(clean);
            if stem.len() >= 4 && !GENERIC.contains(&stem.as_str()) {
                names.push((Kind::Stem, stem));
            }
        }
    }
    let mut symbols: Vec<_> = node
        .exported_symbols
        .iter()
        .map(|s| snake(s))
        .filter(|s| s.len() >= 6)
        .collect();
    symbols.sort_unstable();
    symbols.dedup();
    names.extend(symbols.into_iter().map(|s| (Kind::Symbol, s)));
    names
}

pub(crate) fn tested_paths(path: &str) -> (Vec<String>, f64) {
    let Some((base, ext)) = path.rsplit_once('.') else {
        return (Vec::new(), 0.0);
    };
    if SCRIPTS.contains(&ext) {
        let prefix = base
            .strip_suffix(".test")
            .or_else(|| base.strip_suffix(".spec"));
        if let Some(prefix) = prefix {
            return (SCRIPTS.map(|ext| format!("{prefix}.{ext}")).into(), 2.0);
        }
    } else if ext == "rs" && (path.ends_with("/tests.rs") || path.contains("/tests/")) {
        let dir = path.rsplit_once('/').map_or("", |(d, _)| d);
        let parent = dir.rsplit_once('/').map_or("", |(d, _)| d);
        let paths = vec![
            join(dir, "mod.rs"),
            format!("{dir}.rs"),
            join(parent, "mod.rs"),
        ];
        return (paths, 1.6);
    }
    (Vec::new(), 0.0)
}

pub(crate) fn join(dir: &str, path: &str) -> String {
    if dir.is_empty() {
        path.into()
    } else {
        format!("{dir}/{path}")
    }
}

pub(crate) fn pair_weight(
    (a, groups_a): (&Node, &[usize]),
    (b, groups_b): (&Node, &[usize]),
    group: impl Fn(usize) -> (Kind, usize),
) -> f64 {
    let mut best = 0.0_f64;
    for (test, code) in [(a, b), (b, a)] {
        let (paths, weight) = tested_paths(&test.path);
        if paths.contains(&code.path) {
            best = best.max(weight);
        }
    }
    let (mut i, mut j) = (0, 0);
    while i < groups_a.len() && j < groups_b.len() {
        match groups_a[i].cmp(&groups_b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                let (kind, size) = group(groups_a[i]);
                if kind.links(size) {
                    best = best.max(kind.weight(size, a, b));
                }
                i += 1;
                j += 1;
            }
        }
    }
    best
}

#[derive(Debug)]
pub(crate) struct Group {
    pub(crate) kind: Kind,
    pub(crate) members: Vec<usize>,
}

#[derive(Debug)]
pub(crate) struct Lexicon {
    ids: HashMap<(Kind, String), usize>,
    pub(crate) groups: Vec<Group>,

    pub(crate) memberships: Vec<Vec<usize>>,

    pub(crate) tests: HashMap<String, Vec<usize>>,
}

impl Lexicon {
    pub(crate) fn new(nodes: &[Node]) -> Self {
        let mut lexicon = Self {
            ids: HashMap::new(),
            groups: Vec::new(),
            memberships: Vec::with_capacity(nodes.len()),
            tests: HashMap::new(),
        };
        for (i, node) in nodes.iter().enumerate() {
            let mut membership = Vec::new();
            for name in names(node) {
                let kind = name.0;
                let next = lexicon.groups.len();
                let id = *lexicon.ids.entry(name).or_insert(next);
                if id == next {
                    lexicon.groups.push(Group {
                        kind,
                        members: Vec::new(),
                    });
                }
                lexicon.groups[id].members.push(i);
                membership.push(id);
            }
            membership.sort_unstable();
            lexicon.memberships.push(membership);
            for path in tested_paths(&node.path).0 {
                lexicon.tests.entry(path).or_default().push(i);
            }
        }
        lexicon
    }

    pub(crate) fn id(&self, name: &(Kind, String)) -> Option<usize> {
        self.ids.get(name).copied()
    }

    pub(crate) fn edges(&self, nodes: &[Node], ids: &HashMap<String, usize>) -> Vec<RawEdge> {
        let mut edges = Vec::new();
        let mut both = |a: usize, b: usize, w: f64| {
            if a != b {
                edges.extend([(a, b, w), (b, a, w)]);
            }
        };
        for (i, node) in nodes.iter().enumerate() {
            let (paths, weight) = tested_paths(&node.path);
            for path in paths {
                if let Some(&j) = ids.get(&path) {
                    both(i, j, weight);
                }
            }
        }
        for Group { kind, members } in &self.groups {
            if kind.links(members.len()) {
                for (i, &a) in members.iter().enumerate() {
                    for &b in &members[i + 1..] {
                        both(a, b, kind.weight(members.len(), &nodes[a], &nodes[b]));
                    }
                }
            }
        }
        edges
    }
}
