use serde_json::{Map, Value};

use crate::adjustment::{unique_nearest, Adjustment};

pub const SEARCH_ITEM_KEYS: &[&str] = &[
    "query",
    "pattern",
    "ast",
    "scope",
    "path",
    "glob",
    "revision",
    "file_type",
    "ignore_case",
    "after",
    "before",
    "context",
    "output_mode",
    "limit",
    "offset",
    "only_matching",
    "multiline",
    "exclude",
    "kind",
    "since",
    "until",
    "issue",
    "thread",
    "role",
    "authored",
    "title_only",
    "order",
    "semantic",
    "local",
];

const ALIASES: &[(&str, &str)] = &[
    ("q", "query"),
    ("grep", "pattern"),
    ("regex", "pattern"),
    ("where", "scope"),
    ("branch", "revision"),
    ("type", "file_type"),
    ("-i", "ignore_case"),
    ("-A", "after"),
    ("-B", "before"),
    ("-C", "context"),
    ("head_limit", "limit"),
    ("head_offset", "offset"),
];

const RANKED_ONLY: &[&str] = &[
    "kind",
    "since",
    "until",
    "issue",
    "thread",
    "role",
    "authored",
    "title_only",
    "order",
    "semantic",
    "local",
];

const PATTERN_ONLY: &[&str] = &[
    "file_type",
    "ignore_case",
    "after",
    "before",
    "context",
    "only_matching",
    "multiline",
    "exclude",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Contract {
    Ranked,
    Exhaustive,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    Here,
    Project,
    Workspace,
    Web,
    Address(String),
    Files(Tree),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Tree {
    pub path: String,
    pub glob: Option<String>,
    pub revision: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OutputMode {
    Content,
    #[default]
    FilesWithMatches,
    Count,
}

impl OutputMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Content => "content",
            Self::FilesWithMatches => "files_with_matches",
            Self::Count => "count",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RankedFilters {
    pub kind: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub issue: Option<String>,
    pub thread: Option<String>,
    pub role: Option<String>,
    pub authored: Option<String>,
    pub title_only: bool,
    pub order: Option<String>,
    pub semantic: Option<bool>,
    pub local: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PatternOptions {
    pub file_type: Option<String>,
    pub ignore_case: bool,
    pub after: Option<u32>,
    pub before: Option<u32>,
    pub context: Option<u32>,
    pub only_matching: bool,
    pub multiline: bool,
    pub exclude: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sought {
    Words {
        query: String,
        filters: RankedFilters,
    },
    Pattern {
        regex: String,
        options: PatternOptions,
        output_mode: OutputMode,
    },
    Structure {
        pattern: String,
    },
    Names {
        output_mode: OutputMode,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchItem {
    pub sought: Sought,
    pub place: Place,
    pub limit: Option<u32>,
    pub offset: u32,
    pub adjustments: Vec<Adjustment>,
}

const MATCHES_PAGE: u32 = 30;
const FILES_PAGE: u32 = 50;

impl SearchItem {
    pub fn exhaustive_page(&self) -> Option<u32> {
        match &self.sought {
            Sought::Words { .. } => None,
            Sought::Structure { .. }
            | Sought::Pattern {
                output_mode: OutputMode::Content,
                ..
            } => Some(MATCHES_PAGE),
            Sought::Pattern { .. } | Sought::Names { .. } => Some(FILES_PAGE),
        }
    }

    pub fn contract(&self) -> Contract {
        match self.sought {
            Sought::Words { .. } => Contract::Ranked,
            _ => Contract::Exhaustive,
        }
    }

    pub fn to_json(&self) -> Value {
        let mut item = Map::new();
        let mut put = |key: &str, value: Option<Value>| {
            if let Some(value) = value {
                item.insert(key.to_string(), value);
            }
        };
        let text = |value: &Option<String>| value.clone().map(Value::from);
        let on = |value: bool| value.then_some(Value::Bool(true));
        match &self.sought {
            Sought::Words { query, filters } => {
                put("query", Some(query.as_str().into()));
                put("kind", text(&filters.kind));
                put("since", text(&filters.since));
                put("until", text(&filters.until));
                put("issue", text(&filters.issue));
                put("thread", text(&filters.thread));
                put("role", text(&filters.role));
                put("authored", text(&filters.authored));
                put("title_only", on(filters.title_only));
                put("order", text(&filters.order));
                put("semantic", filters.semantic.map(Value::Bool));
                put("local", on(filters.local));
            }
            Sought::Pattern {
                regex,
                options,
                output_mode,
            } => {
                put("pattern", Some(regex.as_str().into()));
                put("file_type", text(&options.file_type));
                put("ignore_case", on(options.ignore_case));
                put("after", options.after.map(Value::from));
                put("before", options.before.map(Value::from));
                put("context", options.context.map(Value::from));
                put("only_matching", on(options.only_matching));
                put("multiline", on(options.multiline));
                put("exclude", text(&options.exclude));
                put("output_mode", Some(output_mode.as_str().into()));
            }
            Sought::Structure { pattern } => put("ast", Some(pattern.as_str().into())),
            Sought::Names { output_mode } => put(
                "output_mode",
                (*output_mode != OutputMode::default()).then(|| output_mode.as_str().into()),
            ),
        }
        match &self.place {
            Place::Project => {}
            Place::Here => put("scope", Some("here".into())),
            Place::Workspace => put("scope", Some("workspace".into())),
            Place::Web => put("scope", Some("web".into())),
            Place::Address(address) => put("scope", Some(address.as_str().into())),
            Place::Files(tree) => {
                let bare = tree.path.is_empty() && tree.glob.is_none();
                put(
                    "scope",
                    (bare && self.contract() == Contract::Ranked).then(|| "files".into()),
                );
                put(
                    "path",
                    (!tree.path.is_empty()).then(|| tree.path.as_str().into()),
                );
                put("glob", text(&tree.glob));
                put("revision", text(&tree.revision));
            }
        }
        put("limit", self.limit.map(Value::from));
        put("offset", (self.offset > 0).then(|| self.offset.into()));
        Value::Object(item)
    }
}

pub fn parse_search_call(input: &Value) -> Result<Vec<Result<SearchItem, String>>, String> {
    const NEEDS_ITEMS: &str = "search requires a non-empty `items` array, e.g. {\"items\":[{\"query\":\"merge queue ejection\"}]}";
    let input = crate::call_shape::shaped("search", input);
    match input.get("items") {
        Some(Value::Array(items)) if !items.is_empty() => {
            Ok(items.iter().map(parse_search_item).collect())
        }
        Some(item @ Value::Object(_)) => Ok(vec![parse_search_item(item)]),
        Some(_) => Err(crate::call_shape::unread_string("search", &input)
            .unwrap_or_else(|| NEEDS_ITEMS.into())),
        None => {
            let bare: Map<String, Value> = input
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(key, _)| {
                    !matches!(
                        key.as_str(),
                        crate::protocol::CALLBACK_ORIGIN_KEY | "toolSummary"
                    )
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            if bare.is_empty() {
                return Err(NEEDS_ITEMS.into());
            }
            Ok(vec![parse_search_item(&Value::Object(bare))])
        }
    }
}

pub fn parse_search_item(raw: &Value) -> Result<SearchItem, String> {
    let raw = raw
        .as_object()
        .ok_or("a search item is an object, e.g. {\"query\":\"merge queue ejection\"}")?;
    let mut adjustments = Vec::new();
    let fields = canonical_fields(raw, &mut adjustments)?;
    let query = text(&fields, "query")?;
    let pattern = text(&fields, "pattern")?;
    let ast = text(&fields, "ast")?;
    let mut tree = Tree {
        path: text(&fields, "path")?
            .map(|path| path.strip_prefix("file:").unwrap_or(&path).to_string())
            .unwrap_or_default(),
        glob: text(&fields, "glob")?,
        revision: text(&fields, "revision")?,
    };
    if tree.glob.is_none() && tree.path.contains('*') {
        adjustments.push(Adjustment::new(
            "path",
            format!("`{}`", tree.path),
            "`glob`",
            "a path holding `*` selects files by name",
        ));
        tree.glob = Some(std::mem::take(&mut tree.path));
    }
    let named: Vec<&str> = [
        ("query", query.is_some()),
        ("pattern", pattern.is_some()),
        ("ast", ast.is_some()),
    ]
    .into_iter()
    .filter_map(|(key, present)| present.then_some(key))
    .collect();
    if named.len() > 1 {
        return Err(format!(
            "one item looks for one thing, and this names {}. Send one item for each: `query` ranks results by words, `pattern` finds every regex match, `ast` finds every structural match",
            named.join(" and ")
        ));
    }

    let limit = number(&fields, "limit")?;
    if limit == Some(0) {
        return Err("`limit` must be at least 1".into());
    }
    let offset = number(&fields, "offset")?.unwrap_or(0);
    let scope = text(&fields, "scope")?;

    let (sought, place) = if let Some(query) = query {
        refuse(
            &fields,
            PATTERN_ONLY,
            "applies to `pattern`, not to a ranked `query`; use {\"pattern\": REGEX} for exact matches",
        )?;
        refuse(
            &fields,
            &["output_mode"],
            "applies to `pattern` and `glob` searches; a ranked `query` always returns its best results with snippets",
        )?;
        refuse(
            &fields,
            &["revision"],
            "applies to `pattern`, `ast` and `glob`; a ranked `query` covers files as indexed from the default branch",
        )?;
        let place = ranked_place(scope.as_deref(), tree)?;
        let filters = RankedFilters {
            kind: text(&fields, "kind")?,
            since: text(&fields, "since")?,
            until: text(&fields, "until")?,
            issue: text(&fields, "issue")?,
            thread: text(&fields, "thread")?,
            role: text(&fields, "role")?,
            authored: text(&fields, "authored")?,
            title_only: flag(&fields, "title_only")?.unwrap_or(false),
            order: text(&fields, "order")?.filter(|order| order != "relevance"),
            semantic: flag(&fields, "semantic")?,
            local: flag(&fields, "local")?.unwrap_or(false),
        };
        (Sought::Words { query, filters }, place)
    } else {
        if pattern.is_none() && ast.is_none() && tree.glob.is_none() {
            return Err(if tree.path.is_empty() {
                "name what to look for: `query` (words, ranked), `pattern` (regex, every match), `ast` (code structure, every match) or `glob` (files by name)".into()
            } else {
                format!(
                    "`path` alone names a place, not what to look for: read `file:{0}` to see it, or add `query`, `pattern`, `ast` or `glob` to search it",
                    tree.path
                )
            });
        }
        refuse(
            &fields,
            RANKED_ONLY,
            "filters a ranked `query`; `pattern`, `ast` and `glob` search files",
        )?;
        exhaustive_place(scope.as_deref())?;
        let output_mode = output_mode(&fields)?;
        let sought = if let Some(regex) = pattern {
            let options = PatternOptions {
                file_type: text(&fields, "file_type")?,
                ignore_case: flag(&fields, "ignore_case")?.unwrap_or(false),
                after: number(&fields, "after")?,
                before: number(&fields, "before")?,
                context: number(&fields, "context")?,
                only_matching: flag(&fields, "only_matching")?.unwrap_or(false),
                multiline: flag(&fields, "multiline")?.unwrap_or(false),
                exclude: text(&fields, "exclude")?,
            };
            let context_asked = options
                .after
                .or(options.before)
                .or(options.context)
                .is_some();
            Sought::Pattern {
                regex,
                output_mode: output_mode.unwrap_or(if context_asked || options.only_matching {
                    OutputMode::Content
                } else {
                    OutputMode::default()
                }),
                options,
            }
        } else {
            refuse(&fields, PATTERN_ONLY, "applies to `pattern` searches")?;
            match ast {
                Some(pattern) => {
                    refuse(
                        &fields,
                        &["output_mode"],
                        "applies to `pattern` and `glob` searches",
                    )?;
                    Sought::Structure { pattern }
                }
                None => Sought::Names {
                    output_mode: output_mode.unwrap_or_default(),
                },
            }
        };
        (sought, Place::Files(tree))
    };
    Ok(SearchItem {
        sought,
        place,
        limit,
        offset,
        adjustments,
    })
}

fn canonical_fields(
    raw: &Map<String, Value>,
    adjustments: &mut Vec<Adjustment>,
) -> Result<Map<String, Value>, String> {
    let mut fields = Map::new();
    for (key, value) in raw {
        if value.is_null() || value.as_str() == Some("") || key == "-n" {
            continue;
        }
        let known = SEARCH_ITEM_KEYS
            .iter()
            .copied()
            .find(|known| known == key)
            .or_else(|| {
                ALIASES
                    .iter()
                    .find(|(alias, _)| alias == key)
                    .map(|(_, canonical)| *canonical)
            });
        let canonical = match known {
            Some(canonical) => canonical,
            None => {
                let nearest = unique_nearest(key, SEARCH_ITEM_KEYS).ok_or_else(|| {
                    format!(
                        "`{key}` is not a search field; an item takes {}",
                        SEARCH_ITEM_KEYS.join(", ")
                    )
                })?;
                adjustments.push(Adjustment::new(
                    key,
                    "unknown field",
                    format!("`{nearest}`"),
                    "the one search field that name is close to",
                ));
                nearest
            }
        };
        if fields
            .get(canonical)
            .is_some_and(|earlier| earlier != value)
        {
            return Err(format!(
                "`{canonical}` is given twice with different values; keep one"
            ));
        }
        fields.insert(canonical.to_string(), value.clone());
    }
    Ok(fields)
}

fn ranked_place(scope: Option<&str>, tree: Tree) -> Result<Place, String> {
    let in_files = tree != Tree::default();
    match scope {
        Some("files") => Ok(Place::Files(tree)),
        None | Some("project") if in_files => Ok(Place::Files(tree)),
        Some(other) if in_files => Err(format!(
            "`path` and `glob` select project files, and scope `{other}` holds none; drop them, or drop `scope`"
        )),
        None | Some("project") => Ok(Place::Project),
        Some("here" | "thread" | "issue") => Ok(Place::Here),
        Some("workspace") => Ok(Place::Workspace),
        Some("web") => Ok(Place::Web),
        Some(address) if address.starts_with("cairn:") => Ok(Place::Address(address.to_string())),
        Some(other) => Err(unknown_scope(other)),
    }
}

fn exhaustive_place(scope: Option<&str>) -> Result<(), String> {
    match scope {
        None | Some("files" | "project") => Ok(()),
        Some("here" | "thread" | "issue" | "workspace" | "web") => Err(format!(
            "`pattern`, `ast` and `glob` search files, not scope `{}`; use `query` there, or drop `scope`",
            scope.unwrap_or_default()
        )),
        Some(address) if address.starts_with("cairn:") => Err(format!(
            "`pattern`, `ast` and `glob` search files; to filter one resource, read `{address}` with `grep=`"
        )),
        Some(other) => Err(unknown_scope(other)),
    }
}

fn unknown_scope(scope: &str) -> String {
    format!(
        "`{scope}` is not a scope; it is here (this thread or issue), project, workspace, web, files, or the cairn:// address of a project, issue or thread. For a directory use `path`"
    )
}

fn refuse(fields: &Map<String, Value>, keys: &[&str], why: &str) -> Result<(), String> {
    match keys.iter().find(|key| {
        fields
            .get(**key)
            .is_some_and(|value| value != &Value::Bool(false))
    }) {
        Some(key) => Err(format!("`{key}` {why}")),
        None => Ok(()),
    }
}

fn output_mode(fields: &Map<String, Value>) -> Result<Option<OutputMode>, String> {
    match text(fields, "output_mode")?.as_deref() {
        None => Ok(None),
        Some("content") => Ok(Some(OutputMode::Content)),
        Some("files_with_matches") => Ok(Some(OutputMode::FilesWithMatches)),
        Some("count") => Ok(Some(OutputMode::Count)),
        Some(other) => Err(format!(
            "Invalid output_mode '{other}'. Must be 'content', 'files_with_matches', or 'count'."
        )),
    }
}

fn text(fields: &Map<String, Value>, key: &str) -> Result<Option<String>, String> {
    match fields.get(key) {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(Value::Number(value)) => Ok(Some(value.to_string())),
        Some(_) => Err(format!("`{key}` must be a string")),
    }
}

fn number(fields: &Map<String, Value>, key: &str) -> Result<Option<u32>, String> {
    let Some(value) = fields.get(key) else {
        return Ok(None);
    };
    value
        .as_u64()
        .and_then(|value| u32::try_from(value).ok())
        .or_else(|| value.as_str().and_then(|value| value.trim().parse().ok()))
        .map(Some)
        .ok_or_else(|| format!("`{key}` must be a whole number"))
}

fn flag(fields: &Map<String, Value>, key: &str) -> Result<Option<bool>, String> {
    match fields.get(key) {
        None => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        Some(Value::String(value)) if value == "true" => Ok(Some(true)),
        Some(Value::String(value)) if value == "false" => Ok(Some(false)),
        Some(_) => Err(format!("`{key}` must be true or false")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn item(raw: Value) -> SearchItem {
        parse_search_item(&raw).unwrap()
    }

    #[test]
    fn bare_words_are_ranked_in_the_project_and_keep_their_punctuation() {
        let words = item(json!({"q": "a&limit=3 c++ 100%"}));
        assert_eq!(words.contract(), Contract::Ranked);
        assert_eq!(words.place, Place::Project);
        assert!(
            matches!(words.sought, Sought::Words { query, .. } if query == "a&limit=3 c++ 100%")
        );
    }

    #[test]
    fn the_names_agents_reach_for_reach_the_same_item() {
        let canonical = item(json!({
            "pattern": "fn \\w+", "path": "src", "glob": "*.rs", "revision": "main",
            "ignore_case": true, "after": 1, "before": 2, "limit": 8, "offset": 4
        }));
        let familiar = item(json!({
            "grep": "fn \\w+", "path": "file:src", "glob": "*.rs", "branch": "main",
            "-i": true, "-A": "1", "-B": 2, "head_limit": 8, "head_offset": 4
        }));
        assert_eq!(canonical, familiar);
        assert_eq!(canonical.contract(), Contract::Exhaustive);
        assert!(matches!(
            canonical.sought,
            Sought::Pattern {
                output_mode: OutputMode::Content,
                ..
            }
        ));
    }

    #[test]
    fn file_selectors_narrow_words_and_alone_enumerate_names() {
        let words = item(json!({"query": "merge queue", "path": "docs"}));
        assert_eq!(words.contract(), Contract::Ranked);
        assert!(matches!(words.place, Place::Files(Tree { path, .. }) if path == "docs"));
        let names = item(json!({"path": "src/**/*.ts"}));
        assert!(matches!(names.sought, Sought::Names { .. }));
        assert!(
            matches!(names.place, Place::Files(Tree { glob: Some(glob), .. }) if glob == "src/**/*.ts")
        );
        assert_eq!(names.adjustments.len(), 1);
    }

    #[test]
    fn an_item_written_out_parses_back_to_itself() {
        for raw in [
            json!({"query": "a b", "scope": "workspace", "kind": "issue", "semantic": false}),
            json!({"query": "a", "scope": "files"}),
            json!({"query": "a", "path": "docs", "title_only": true}),
            json!({"query": "a", "authored": "operator"}),
            json!({"query": "\"a b\" c", "order": "oldest", "scope": "here"}),
            json!({"query": "a", "order": "relevance"}),
            json!({"pattern": "a", "path": "src", "context": 2, "limit": 4, "offset": 8}),
            json!({"ast": "f($$$)", "revision": "main"}),
            json!({"glob": "*.rs", "output_mode": "count"}),
        ] {
            let parsed = item(raw);
            assert_eq!(item(parsed.to_json()), parsed);
        }
    }

    #[test]
    fn an_exhaustive_page_is_sized_by_what_a_result_is() {
        for (raw, page) in [
            (json!({"pattern": "a", "output_mode": "content"}), Some(30)),
            (json!({"pattern": "a", "context": 2}), Some(30)),
            (json!({"ast": "f($$$)"}), Some(30)),
            (json!({"pattern": "a"}), Some(50)),
            (json!({"pattern": "a", "output_mode": "count"}), Some(50)),
            (json!({"glob": "*.rs"}), Some(50)),
            (json!({"query": "a"}), None),
        ] {
            assert_eq!(item(raw.clone()).exhaustive_page(), page, "{raw}");
        }
    }

    #[test]
    fn contradictions_are_refused_with_the_valid_shape() {
        for (raw, says) in [
            (json!({"query": "a", "pattern": "b"}), "one item for each"),
            (json!({"query": "a", "context": 2}), "`pattern`"),
            (json!({"query": "a", "revision": "main"}), "default branch"),
            (json!({"query": "a", "scope": "web", "path": "src"}), "drop"),
            (json!({"pattern": "a", "scope": "web"}), "use `query`"),
            (json!({"pattern": "a", "kind": "issue"}), "ranked `query`"),
            (json!({"glob": "a", "order": "newest"}), "ranked `query`"),
            (json!({"path": "src"}), "read `file:src`"),
            (json!({"query": "a", "q": "b"}), "given twice"),
            (json!({"pattern": "a", "limit": 0}), "at least 1"),
            (json!({}), "name what to look for"),
        ] {
            let refusal = parse_search_item(&raw).unwrap_err();
            assert!(refusal.contains(says), "{raw}: {refusal}");
        }
    }

    #[test]
    fn one_bad_item_leaves_its_neighbours_whole() {
        let items = parse_search_call(&json!({"items": [
            {"query": "a"}, {"scope": "web"}, {"glob": "*.md"}
        ]}))
        .unwrap();
        assert_eq!(
            items.iter().map(Result::is_ok).collect::<Vec<_>>(),
            [true, false, true]
        );
        assert!(parse_search_call(&json!({"items": []})).is_err());
        let mut bare = json!({"pattern": "a", "-n": true});
        crate::protocol::stamp_callback_origin(&mut bare, "cli");
        assert!(parse_search_call(&bare).unwrap()[0].is_ok());
    }
}
