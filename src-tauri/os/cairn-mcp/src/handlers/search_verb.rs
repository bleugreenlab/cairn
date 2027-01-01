use std::time::Instant;

use cairn_common::query::{split_target_query, QueryParam};
use cairn_common::read::{BodyFormat, NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};
use cairn_common::search_call::{
    parse_search_call, parse_search_item, OutputMode, PatternOptions, Place, RankedFilters,
    SearchItem, Sought, Tree,
};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::home::resolve_home_relative_resource_uri;
use cairn_search::{Answer, Carrier, SearchBatch, SearchPlace, TreeEngine, TreeSearch};
use cairn_uri::legacy::Legacy;
use cairn_uri::CairnResource;
use futures_util::StreamExt;
use serde_json::{Map, Value};

use super::read::batch::read_admission_refusal;
use super::read::file::{produce_file_query, FileQuery, ReadProjection, SearchShape};
use super::read::{error_segment, view, FenceAsk, Produced};
use super::search::{GrepPayload, PathLabel};

const CONCURRENT_ITEMS: usize = 8;
const CARRIED_OUT: &str = "This was carried out as a search.";

pub(crate) fn carried_out(segment: &ReadSegment) -> bool {
    let mut taught = segment.meta.adjustments.iter();
    taught.any(|line| line.starts_with(CARRIED_OUT))
}

pub async fn handle_search(orch: &Orchestrator, request: &McpCallbackRequest) -> String {
    let items = match parse_search_call(&request.payload) {
        Ok(items) => items,
        Err(refusal) => return refusal,
    };
    if items.iter().all(Result::is_err) {
        let refusals = items.into_iter().enumerate();
        return refusals
            .filter_map(|(index, item)| Some(format!("items[{index}]: {}", item.err()?)))
            .collect::<Vec<_>>()
            .join("\n");
    }
    let batch = &SearchBatch::new(Carrier::Search, items.len());
    let answers: Vec<Produced> = futures_util::stream::iter(items.into_iter().enumerate())
        .map(|(index, item)| {
            cairn_platform::stack::off_frame(move || async move {
                match item {
                    Ok(item) => batch.hold(search_one(orch, request, item)).await,
                    Err(refusal) => {
                        Produced::Segment(error_segment(format!("items[{index}]"), refusal))
                    }
                }
            })
        })
        .buffered(CONCURRENT_ITEMS)
        .collect()
        .await;
    let mut segments = Vec::with_capacity(answers.len());
    for answer in answers {
        match answer {
            Produced::Segment(segment) => segments.push(segment),
            Produced::Suspended(message)
            | Produced::Declined(message)
            | Produced::Effectful(message) => return message,
        }
    }
    let meter = request
        .run_id
        .as_deref()
        .map(|run_id| cairn_core::token_meters::meter_for_process(&orch.process_state, run_id))
        .unwrap_or(&cairn_core::token_meters::CLAUDE_TOKEN_METER);
    let budget = super::read::batch::framed_budget(
        orch,
        &segments,
        super::read::read_budget_for(orch, request),
        meter,
    )
    .await;
    serde_json::to_string(&view::assemble(segments, budget, meter))
        .unwrap_or_else(|error| format!("Failed to serialize search results: {error}"))
}

pub(crate) async fn redirected(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: SearchItem,
    from: Legacy,
) -> Produced {
    let call = item.to_json();
    let search = cairn_platform::stack::off_frame(|| search_one(orch, request, item));
    let mut answer = if cairn_search::redirecting() {
        search.await
    } else {
        cairn_search::with_redirect(orch, request, from, search).await
    };
    if let Produced::Segment(segment) = &mut answer {
        segment.meta.adjustments.insert(
            0,
            format!("{CARRIED_OUT} Next time call search {{\"items\":[{call}]}}"),
        );
    }
    answer
}

pub(crate) fn file_discovery(target: &str) -> Option<(SearchItem, Legacy)> {
    let split = split_target_query(target).ok()?;
    let path = split.identity.strip_prefix("file:")?;
    let holds = |key: &str| split.params.iter().any(|param| param.key == key);
    let from = if holds("grep") {
        Legacy::DirectoryGrep
    } else if holds("ast") {
        Legacy::DirectoryAst
    } else if holds("glob") && !holds("outline") {
        Legacy::DirectoryGlob
    } else {
        return None;
    };
    let mut item = Map::new();
    item.insert("path".to_string(), path.into());
    for QueryParam { key, value } in &split.params {
        let (field, value) = match key.as_str() {
            "grep" => ("pattern", Value::from(value.as_str())),
            "ast" | "glob" | "exclude" | "output_mode" => (key.as_str(), value.as_str().into()),
            "branch" => ("revision", value.as_str().into()),
            "type" => ("file_type", value.as_str().into()),
            "-i" => ("ignore_case", flag(key, value)?),
            "multiline" | "only_matching" => (key.as_str(), flag(key, value)?),
            "-A" => ("after", value.as_str().into()),
            "-B" => ("before", value.as_str().into()),
            "-C" | "context" => ("context", value.as_str().into()),
            "head_limit" => ("limit", value.as_str().into()),
            "head_offset" => ("offset", value.as_str().into()),
            "limit" if !holds("head_limit") => ("limit", value.as_str().into()),
            "offset" if from == Legacy::DirectoryGlob => ("offset", value.as_str().into()),
            "limit" | "offset" | "-n" | "affordance" => continue,
            _ => return None,
        };
        item.insert(field.to_string(), value);
    }
    Some((parse_search_item(&Value::Object(item)).ok()?, from))
}

fn flag(key: &str, value: &str) -> Option<Value> {
    cairn_common::query::parse_flag(Some(value), key)
        .ok()
        .flatten()
        .map(Value::Bool)
}

pub(crate) fn address_discovery(
    requested: &str,
    resource: &CairnResource,
    params: &[QueryParam],
) -> Option<(SearchItem, Legacy)> {
    let mut item = cairn_search::address::item_for(resource, params)?;
    match resource {
        CairnResource::ProjectSearch { .. } if requested.starts_with("cairn:@") => {
            item.place = Place::Project;
        }
        CairnResource::JobSearch { .. } if requested.starts_with("cairn:~") => {
            item.place = Place::Here;
        }
        _ => {}
    }
    Some((item, Legacy::SearchAddress))
}

async fn search_one(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: SearchItem,
) -> Produced {
    let adjustments: Vec<String> = item.adjustments.iter().map(ToString::to_string).collect();
    let replay = SearchItem {
        limit: None,
        offset: 0,
        ..item.clone()
    }
    .to_json()
    .to_string();
    let default_page = item.exhaustive_page().filter(|_| request.is_model_facing());
    let SearchItem {
        sought,
        place,
        limit,
        offset,
        ..
    } = item;
    let limit = limit.or(default_page);
    let mut answer = match (sought, place) {
        (Sought::Words { query, filters }, Place::Files(tree)) => Produced::Segment(
            ranked_files(orch, request, query, filters, &tree, limit, offset, &replay).await,
        ),
        (Sought::Words { query, filters }, place) => {
            Produced::Segment(ranked(orch, request, query, filters, place, limit, offset).await)
        }
        (sought, Place::Files(tree)) => {
            exhaustive(orch, request, sought, tree, limit, offset, replay).await
        }
        (_, _) => Produced::Segment(error_segment(
            "search",
            "`pattern`, `ast` and `glob` search files",
        )),
    };
    if let Produced::Segment(segment) = &mut answer {
        segment.meta.adjustments.splice(0..0, adjustments);
    }
    answer
}

fn param(key: &str, value: impl Into<String>) -> QueryParam {
    QueryParam {
        key: key.to_string(),
        value: value.into(),
    }
}

fn ranked_params(
    query: &str,
    filters: RankedFilters,
    limit: Option<u32>,
    offset: u32,
) -> Vec<QueryParam> {
    let mut params = vec![param("q", query)];
    let mut named = |key: &str, value: Option<String>| {
        params.extend(value.map(|value| param(key, value)));
    };
    named("kind", filters.kind);
    named("since", filters.since);
    named("until", filters.until);
    named("issue", filters.issue);
    named("thread", filters.thread);
    named("role", filters.role);
    named("authored", filters.authored);
    named("in", filters.title_only.then(|| "title".to_string()));
    named("order", filters.order);
    named("semantic", filters.semantic.map(|on| on.to_string()));
    named("local", filters.local.then(String::new));
    named("limit", limit.map(|limit| limit.to_string()));
    named("offset", (offset > 0).then(|| offset.to_string()));
    params
}

async fn resolved(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    address: &str,
) -> Result<CairnResource, String> {
    let canonical = resolve_home_relative_resource_uri(&orch.db, request, address).await?;
    let resource = cairn_uri::parse_uri(&canonical)
        .ok_or_else(|| format!("`{address}` is not a Cairn address"))?;
    cairn_uri::delegate_thread_descendant(resource)
}

struct NamedScope {
    resource: CairnResource,
    narrowed: Option<QueryParam>,
    address: String,
}

async fn named_scope(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    address: &str,
) -> Result<NamedScope, String> {
    let canonical = resolve_home_relative_resource_uri(&orch.db, request, address).await?;
    let named = cairn_uri::parse_uri(&canonical)
        .ok_or_else(|| format!("scope `{address}` is not a Cairn address"))?;
    let uri = named.to_uri();
    let (project, narrowed) = if let Some((project, _)) = cairn_uri::thread_root(&named) {
        (project, Some(param("thread", uri.as_str())))
    } else if let CairnResource::Issue { project, number } = &named {
        (project.clone(), Some(param("issue", number.to_string())))
    } else {
        match named.project_key() {
            Some(project) if uri == cairn_uri::build_project_uri(project) => {
                (project.to_string(), None)
            }
            _ => {
                return Err(format!(
                    "scope `{address}` is not a project, issue or thread address"
                ))
            }
        }
    };
    Ok(NamedScope {
        resource: CairnResource::ProjectSearch { project },
        narrowed,
        address: uri,
    })
}

async fn ranked(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    query: String,
    filters: RankedFilters,
    place: Place,
    limit: Option<u32>,
    offset: u32,
) -> ReadSegment {
    let mut params = ranked_params(&query, filters, limit, offset);
    let mut named = None;
    let resource = match place {
        Place::Here => resolved(orch, request, "cairn:~/search").await,
        Place::Project => Ok(resolved(orch, request, "cairn:@/search")
            .await
            .unwrap_or(CairnResource::WorkspaceSearch)),
        Place::Web => Ok(CairnResource::SearchWeb),
        Place::Address(address) => named_scope(orch, request, &address).await.map(|scope| {
            params.extend(scope.narrowed);
            named = Some(scope.address);
            scope.resource
        }),
        Place::Workspace | Place::Files(_) => Ok(CairnResource::WorkspaceSearch),
    };
    match resource {
        Ok(resource) => {
            let named = named.as_deref();
            ranked_in(orch, request, &query, &resource, named, &params, None).await
        }
        Err(refusal) => error_segment(label(&query, "the named scope"), refusal),
    }
}

#[allow(clippy::too_many_arguments)]
async fn ranked_files(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    query: String,
    mut filters: RankedFilters,
    tree: &Tree,
    limit: Option<u32>,
    offset: u32,
    replay: &str,
) -> ReadSegment {
    if filters.kind.as_deref().is_some_and(|kind| kind != "file") {
        return error_segment(
            label(&query, "files"),
            "a search of files holds only kind `file`; drop `kind`, or drop the file scope",
        );
    }
    filters.kind = Some("file".to_string());
    let params = ranked_params(&query, filters, limit, offset);
    match resolved(orch, request, "cairn:@/search").await {
        Ok(project) => {
            let files = Some((tree, replay));
            ranked_in(orch, request, &query, &project, None, &params, files).await
        }
        Err(refusal) => error_segment(label(&query, "files"), refusal),
    }
}

fn label(sought: &str, place: &str) -> String {
    format!("search \"{sought}\" in {place}")
}

async fn ranked_in(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    query: &str,
    resource: &CairnResource,
    named: Option<&str>,
    params: &[QueryParam],
    files: Option<(&Tree, &str)>,
) -> ReadSegment {
    let address = resource.to_uri();
    let place = match resource {
        CairnResource::SearchWeb => "the web",
        CairnResource::WorkspaceSearch => "the workspace",
        _ => named.unwrap_or_else(|| address.trim_end_matches("/search")),
    };
    let label = match files {
        Some((tree, _)) => label(query, &format!("files of {place} {}", describe(tree))),
        None => label(query, place),
    };
    if let Some(refusal) = read_admission_refusal(orch, request, &address).await {
        return error_segment(label, refusal);
    }
    let place = match resource {
        CairnResource::SearchWeb => SearchPlace::Web,
        CairnResource::WorkspaceSearch => SearchPlace::Workspace,
        CairnResource::JobSearch { .. } => SearchPlace::Here(resource),
        project => match files {
            Some((tree, replay)) => SearchPlace::Files(project, tree, replay),
            None => SearchPlace::Project(project),
        },
    };
    let next_step = match &place {
        SearchPlace::Here(_) => "Try scope \"project\", or other words.",
        SearchPlace::Project(_) => "Try scope \"workspace\", or other words.",
        SearchPlace::Files(..) => "Try a wider `path`, or other words.",
        SearchPlace::Workspace | SearchPlace::Web => "Try other words.",
    };
    let started = Instant::now();
    let Answer { mut page, kept } = match cairn_search::run(orch, request, place, params).await {
        Ok(answer) => answer,
        Err(error) => return error_segment(label, error),
    };
    if page.shown == 0 && page.offset == 0 {
        page.body = format!("{}\n{next_step}", page.body.trim_end());
    }
    let mut meta = SegmentMeta::new(
        label,
        SegmentKind::Resource,
        NaturalUnit::Record,
        BodyFormat::Rows,
    );
    meta.unit_noun = Some(page.noun.to_string());
    meta.total_units = page.total;
    meta.shown_units = page.shown;
    meta.offset = page.offset;
    meta.limit = page.limit;
    meta.more_records = page.total.is_none() && page.more && page.continue_at.is_some();
    meta.record_prelude_lines = page.prelude_lines;
    meta.unit_ends = page.unit_ends;
    meta.elapsed_ms = u64::try_from(started.elapsed().as_millis()).ok();
    meta.notes.push(kept_note(
        "The best matches, ranked, not every match",
        kept.map(cairn_uri::build_stored_search_uri).as_deref(),
    ));
    if page.more && page.continue_at.is_none() {
        meta.notes.push(format!(
            "More follow: search again with \"offset\": {}.",
            page.offset + page.shown
        ));
    }
    meta.continue_at = page.continue_at;
    if files.is_some() {
        meta.notes.push(
            "Files are as indexed from the default branch; use `pattern` to search your branch."
                .to_string(),
        );
    }
    ReadSegment::text(page.body, meta)
}

fn kept_note(contract: &str, kept: Option<&str>) -> String {
    match kept {
        Some(uri) => format!("{contract}. Kept at {uri}"),
        None => format!("{contract}."),
    }
}

fn describe(tree: &Tree) -> String {
    let mut out = format!("file:{}", tree.path);
    if let Some(glob) = &tree.glob {
        out.push_str(&format!(" matching {glob}"));
    }
    if let Some(revision) = &tree.revision {
        out.push_str(&format!(" at {revision}"));
    }
    out
}

fn grep_payload(
    regex: String,
    options: PatternOptions,
    output_mode: OutputMode,
    glob: Option<String>,
    limit: Option<u32>,
    offset: u32,
) -> GrepPayload {
    GrepPayload {
        pattern: regex,
        path: None,
        glob,
        file_type: options.file_type,
        output_mode: Some(output_mode.as_str().to_string()),
        context: None,
        after_context: options.after,
        before_context: options.before,
        context_alias: options.context,
        case_insensitive: Some(options.ignore_case),
        line_numbers: None,
        head_limit: limit,
        offset: Some(offset),
        multiline: Some(options.multiline),
        line_window: None,
        only_matching: Some(options.only_matching),
        lines_unaddressable: false,
        whole_lines: false,
        exclude: options.exclude,
    }
}

async fn exhaustive(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    sought: Sought,
    tree: Tree,
    limit: Option<u32>,
    offset: u32,
    replay: String,
) -> Produced {
    let by_file = matches!(
        &sought,
        Sought::Pattern {
            output_mode: OutputMode::FilesWithMatches | OutputMode::Count,
            ..
        }
    );
    let listed = matches!(
        &sought,
        Sought::Names {
            output_mode: OutputMode::FilesWithMatches | OutputMode::Count
        }
    );
    let (engine, words, projection) = match sought {
        Sought::Pattern {
            regex,
            options,
            output_mode,
        } => (
            TreeEngine::Pattern,
            regex.clone(),
            ReadProjection::Grep(grep_payload(
                regex,
                options,
                output_mode,
                tree.glob.clone(),
                limit,
                offset,
            )),
        ),
        Sought::Structure { pattern } => (
            TreeEngine::Structure,
            pattern.clone(),
            ReadProjection::Ast {
                pattern,
                glob: tree.glob.clone(),
            },
        ),
        Sought::Names { output_mode } => {
            let pattern = tree.glob.clone().unwrap_or_default();
            (
                TreeEngine::Names,
                pattern.clone(),
                ReadProjection::Glob {
                    pattern,
                    offset: Some(i64::from(offset)),
                    limit: limit.map(|limit| limit as usize),
                    output_mode: Some(output_mode.as_str().to_string()),
                },
            )
        }
        Sought::Words { query, .. } => {
            return Produced::Segment(error_segment(
                label(&query, "files"),
                "a ranked search is not exhaustive",
            ))
        }
    };
    let place = match engine {
        TreeEngine::Names => format!("file:{}", tree.path),
        _ => describe(&tree),
    };
    let label = label(&words, &place);
    let identity = format!("file:{}", tree.path);
    if let Some(refusal) = read_admission_refusal(orch, request, &identity).await {
        return Produced::Segment(error_segment(label, refusal));
    }
    let started = Instant::now();
    let mut found = None;
    let query = FileQuery {
        uri: label,
        identity: identity.clone(),
        projection,
        issue_history: None,
        offset: None,
        limit: None,
        branch: tree.revision.clone(),
        char_offset: None,
        search: Some(SearchShape {
            label: PathLabel {
                root: tree.path.clone(),
                suffix: tree
                    .revision
                    .as_ref()
                    .map(|revision| format!("?branch={revision}"))
                    .unwrap_or_default(),
            },
            offset: offset as usize,
            limit,
        }),
        stop_at_tree: false,
    };
    let mut answer = cairn_platform::stack::off_frame(|| {
        produce_file_query(orch, request, query, FenceAsk::Ask, &mut found)
    })
    .await;
    let (Produced::Segment(segment), Some(mut found)) = (&mut answer, found) else {
        return answer;
    };
    if by_file {
        found.hits.dedup_by(|later, first| later.0 == first.0);
    }
    segment.meta.offset = offset as usize;
    if listed {
        let shown = found
            .files
            .saturating_sub(offset as usize)
            .min(limit.map_or(usize::MAX, |limit| limit as usize));
        segment.body = found
            .hits
            .iter()
            .skip(offset as usize)
            .take(shown)
            .map(|(path, _)| path.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        if found.files == 0 {
            segment.body = format!("No files are named '{words}' in {identity}.");
        }
        segment.meta.natural_unit = NaturalUnit::Record;
        segment.meta.kind = SegmentKind::Resource;
        segment.meta.file_count = None;
        segment.meta.unit_noun = Some("files".to_string());
        segment.meta.total_units = Some(found.files);
        segment.meta.shown_units = shown;
        segment.meta.limit = limit.map(|limit| limit as usize);
        segment.meta.unit_ends = Some((1..=shown).collect());
    } else if engine == TreeEngine::Names {
        segment.meta.notes.extend(files_cut(
            found.files,
            offset as usize,
            limit.map(|limit| limit as usize),
        ));
    }
    if found.hits.is_empty() {
        segment.body.push_str(if engine == TreeEngine::Names {
            "\nTry a wider `path` or another `glob`."
        } else {
            "\nTry a wider `path` or another pattern."
        });
    }
    let revision = found.commit.clone();
    let kept = cairn_search::keep_tree_search(
        orch,
        request,
        TreeSearch {
            engine,
            sought: words,
            scope_uri: identity,
            filters: replay,
            project_id: found.project_id.clone(),
            revision: revision.clone(),
            offset: offset as usize,
            files: found.files,
            uris: hit_uris(&found.hits),
            started,
        },
    )
    .map(cairn_uri::build_stored_search_uri);
    let at = revision
        .map(|commit| format!(" at commit {}", commit.get(..12).unwrap_or(&commit)))
        .unwrap_or_default();
    segment
        .meta
        .notes
        .push(kept_note(&format!("Every match{at}"), kept.as_deref()));
    segment.meta.elapsed_ms = u64::try_from(started.elapsed().as_millis()).ok();
    segment.meta.continue_at = kept;
    answer
}

fn files_cut(total: usize, offset: usize, limit: Option<usize>) -> Option<String> {
    let next = limit.map(|limit| offset.saturating_add(limit))?;
    (next < total).then(|| {
        format!(
            "Files {}\u{2013}{next} of {total} were selected; for more, search again with \"offset\": {next}.",
            offset + 1
        )
    })
}

fn hit_uris(hits: &[(String, Option<u64>)]) -> Vec<String> {
    hits.iter()
        .map(|(address, line)| {
            let address = address.split('?').next().unwrap_or(address);
            match line {
                Some(line) => format!("{address}?offset={}", line.saturating_sub(1)),
                None => address.to_string(),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hit_is_kept_as_its_path_and_line_alone() {
        let label = PathLabel {
            root: "src/".to_string(),
            suffix: "?branch=main".to_string(),
        };
        let hits = [(label.join("a/b.rs"), Some(7)), (label.join("c.rs"), None)];
        assert_eq!(hits[1].0, "file:src/c.rs?branch=main");
        assert_eq!(
            hit_uris(&hits),
            ["file:src/a/b.rs?offset=6", "file:src/c.rs"]
        );
    }

    #[test]
    fn file_contents_say_when_more_files_were_named() {
        assert_eq!(
            files_cut(312, 50, Some(50)).as_deref(),
            Some("Files 51\u{2013}100 of 312 were selected; for more, search again with \"offset\": 100.")
        );
        assert_eq!(files_cut(100, 50, Some(50)), None);
        assert_eq!(files_cut(100, 0, None), None);
    }

    #[test]
    fn an_old_form_becomes_the_search_it_means() {
        let call = |target: &str| {
            file_discovery(target).map(|(item, from)| (item.to_json().to_string(), from.name()))
        };
        assert_eq!(
            call("file:src?grep=a&b&glob=*.rs&-i&-C=2&branch=main&limit=5"),
            Some((
                r#"{"context":2,"glob":"*.rs","ignore_case":true,"limit":5,"output_mode":"content","path":"src","pattern":"a&b","revision":"main"}"#.to_string(),
                "directory_grep"
            ))
        );
        assert_eq!(
            call("file:?glob=**/*.md"),
            Some((r#"{"glob":"**/*.md"}"#.to_string(), "directory_glob"))
        );
        assert_eq!(call("file:src?glob=*.rs&offset=-5"), None);
        assert_eq!(call("file:src?outline&glob=*.rs"), None);
        assert_eq!(call("file:src/a.rs?offset=3"), None);

        let address = |requested: &str, target: &str| {
            let split = split_target_query(target).unwrap();
            let resource = cairn_uri::parse_uri(&split.identity).unwrap();
            address_discovery(requested, &resource, &split.params)
                .map(|(item, _)| item.to_json().to_string())
        };
        assert_eq!(
            address(
                "cairn:@/search?q=a",
                "cairn://p/x/search?q=a&kind=issue&semantic"
            )
            .as_deref(),
            Some(r#"{"kind":"issue","query":"a","semantic":true}"#)
        );
        assert_eq!(
            address("cairn://search", "cairn://search?q=a").as_deref(),
            Some(r#"{"query":"a","scope":"workspace"}"#)
        );
        assert_eq!(
            address("cairn://search", "cairn://search?sql=SELECT 1"),
            None
        );
    }

    #[test]
    fn words_reach_the_engine_as_typed() {
        let params = ranked_params("a&limit=3 c++", RankedFilters::default(), None, 0);
        assert_eq!(params, [param("q", "a&limit=3 c++")]);
        let oldest = RankedFilters {
            order: Some("oldest".into()),
            ..Default::default()
        };
        assert_eq!(
            ranked_params("\"a b\"", oldest, None, 0),
            [param("q", "\"a b\""), param("order", "oldest")]
        );
    }
}
