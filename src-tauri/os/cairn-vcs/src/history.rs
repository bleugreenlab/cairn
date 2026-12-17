use crate::ancestry::CheckedAncestry as _;
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use futures::StreamExt as _;
use jj_lib::annotate::FileAnnotator;
use jj_lib::backend::{CommitId, TreeValue};
use jj_lib::commit::Commit;
use jj_lib::fileset::FilesetExpression;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::Repo;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::revset::ResolvedRevsetExpression;

use cairn_common::path_suffix::ends_in_path;

use crate::{best_common_ancestor, load_repo_for_history, CoordinateResolutionError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryError {
    UnknownCommit(String),
    InvalidPath(String),
    PathAbsent {
        commit: String,
        path: String,
    },
    PathAmbiguous {
        commit: String,
        path: String,
        candidates: Vec<String>,
        total: usize,
    },
    Refused(String),
    TimedOut {
        limit: Duration,
    },
    Repository(String),
}

impl fmt::Display for HistoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownCommit(id) => write!(f, "commit `{id}` is not in the store"),
            Self::InvalidPath(path) => write!(f, "`{path}` is not a repository-relative path"),
            Self::PathAbsent { commit, path } => {
                write!(f, "`{path}` does not exist at commit {commit}")
            }
            Self::PathAmbiguous {
                commit,
                path,
                candidates,
                total,
            } => {
                let listed = candidates
                    .iter()
                    .map(|candidate| format!("`{candidate}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let unlisted = total.saturating_sub(candidates.len());
                let more = if unlisted > 0 {
                    format!(" and {unlisted} more")
                } else {
                    String::new()
                };
                write!(
                    f,
                    "`{path}` does not exist at commit {commit}, and {total} tracked files end in \
                     it: {listed}{more}. Name one in full."
                )
            }
            Self::Refused(reason) => f.write_str(reason),
            Self::TimedOut { limit } => {
                write!(
                    f,
                    "the query did not finish within {}s",
                    limit.as_secs_f32()
                )
            }
            Self::Repository(diagnostic) => f.write_str(diagnostic),
        }
    }
}

impl std::error::Error for HistoryError {}

impl crate::repo_cache::ReadError for HistoryError {
    fn unavailable(diagnostic: String) -> Self {
        Self::Repository(diagnostic)
    }

    fn repository_diagnostic(&self) -> Option<&str> {
        match self {
            Self::Repository(diagnostic) => Some(diagnostic),
            _ => None,
        }
    }
}

fn repository_error(error: impl std::error::Error + 'static) -> HistoryError {
    HistoryError::Repository(crate::error_chain(&error))
}

pub const AMBIGUOUS_CANDIDATES_SHOWN: usize = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CappedCount {
    pub count: usize,
    pub capped: bool,
}

impl fmt::Display for CappedCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.capped {
            write!(f, "≥{}", self.count)
        } else {
            write!(f, "{}", self.count)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ancestry {
    pub from: String,
    pub to: String,
    pub merge_base: Option<String>,
    pub from_in_to: bool,
    pub to_in_from: bool,
    pub ahead: CappedCount,
    pub behind: CappedCount,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitInfo {
    pub commit_id: String,
    pub parents: Vec<String>,
    pub author_name: String,
    pub author_email: String,
    pub author_time: i64,
    pub committer_time: i64,
    pub description: String,
}

impl CommitInfo {
    fn of(commit: &Commit) -> Self {
        Self {
            commit_id: commit.id().hex(),
            parents: commit.parent_ids().iter().map(|id| id.hex()).collect(),
            author_name: commit.author().name.clone(),
            author_email: commit.author().email.clone(),
            author_time: commit.author().timestamp.timestamp.0.div_euclid(1000),
            committer_time: commit.committer().timestamp.timestamp.0.div_euclid(1000),
            description: commit.description().to_string(),
        }
    }

    pub fn subject(&self) -> &str {
        self.description.lines().next().unwrap_or("").trim_end()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogQuery {
    pub to: String,
    pub from: Option<String>,
    pub path: Option<String>,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogPage {
    pub entries: Vec<CommitInfo>,
    pub more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnotatedLine {
    pub commit_id: String,
    pub original_line: usize,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Annotation {
    pub path: String,
    pub lines: Vec<AnnotatedLine>,
    pub commits: HashMap<String, CommitInfo>,
}

async fn with_repo<T, F, Fut>(repository_path: &Path, query: F) -> Result<T, HistoryError>
where
    T: Send + 'static,
    F: FnOnce(Box<dyn Repo>) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<T, HistoryError>>,
{
    let repository_path: PathBuf = repository_path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let (path, query) = (&repository_path, &query);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(repository_error)?
            .block_on(crate::repo_cache::read_with_retry(path, move |store| {
                let query = query.clone();
                async move {
                    let repo =
                        load_repo_for_history(&store)
                            .await
                            .map_err(|error| match error {
                                CoordinateResolutionError::Repository(diagnostic) => {
                                    HistoryError::Repository(diagnostic)
                                }
                                error => HistoryError::Repository(format!("{error:?}")),
                            })?;
                    query(repo).await
                }
            }))
    })
    .await
    .map_err(repository_error)?
}

fn indexed_commit(repo: &dyn Repo, hex: &str) -> Result<CommitId, HistoryError> {
    let hex = hex.trim();
    let id =
        CommitId::try_from_hex(hex).ok_or_else(|| HistoryError::UnknownCommit(hex.to_string()))?;
    if !repo.index().has_id(&id).map_err(repository_error)? {
        return Err(HistoryError::UnknownCommit(hex.to_string()));
    }
    Ok(id)
}

fn repo_path(path: &str) -> Result<Option<RepoPathBuf>, HistoryError> {
    let trimmed = path.trim().trim_matches('/');
    if trimmed.is_empty() || trimmed == "." {
        return Ok(None);
    }
    RepoPathBuf::from_internal_string(trimmed)
        .map(Some)
        .map_err(|_| HistoryError::InvalidPath(path.to_string()))
}

fn check_deadline(started: Instant, limit: Duration) -> Result<(), HistoryError> {
    if started.elapsed() >= limit {
        Err(HistoryError::TimedOut { limit })
    } else {
        Ok(())
    }
}

pub async fn ancestry(
    repository_path: &Path,
    from: &str,
    to: &str,
    count_cap: usize,
    limit: Duration,
) -> Result<Ancestry, HistoryError> {
    let from = from.to_string();
    let to = to.to_string();
    with_repo(repository_path, move |repo| async move {
        let started = Instant::now();
        let from_id = indexed_commit(repo.as_ref(), &from)?;
        let to_id = indexed_commit(repo.as_ref(), &to)?;
        let index = repo.index();
        let from_in_to = index
            .checked_is_ancestor(&from_id, &to_id)
            .map_err(repository_error)?;
        let to_in_from = index
            .checked_is_ancestor(&to_id, &from_id)
            .map_err(repository_error)?;
        let merge_base = best_common_ancestor(repo.as_ref(), &from_id, &to_id)
            .map_err(HistoryError::Repository)?;
        let ahead =
            count_exclusive(repo.as_ref(), &to_id, &from_id, count_cap, started, limit).await?;
        let behind =
            count_exclusive(repo.as_ref(), &from_id, &to_id, count_cap, started, limit).await?;
        Ok(Ancestry {
            from: from_id.hex(),
            to: to_id.hex(),
            merge_base: merge_base.map(|id| id.hex()),
            from_in_to,
            to_in_from,
            ahead,
            behind,
        })
    })
    .await
}

pub async fn contains(
    repository_path: &Path,
    ancestor: &str,
    descendant: &str,
) -> Result<bool, HistoryError> {
    let ancestor = ancestor.to_string();
    let descendant = descendant.to_string();
    with_repo(repository_path, move |repo| async move {
        let ancestor = indexed_commit(repo.as_ref(), &ancestor)?;
        let descendant = indexed_commit(repo.as_ref(), &descendant)?;
        repo.index()
            .checked_is_ancestor(&ancestor, &descendant)
            .map_err(repository_error)
    })
    .await
}

pub async fn commits_with_prefix(
    repository_path: &Path,
    prefix: &str,
    shown: usize,
    limit: Duration,
) -> Result<(Vec<CommitInfo>, usize), HistoryError> {
    let prefix = prefix.trim().to_ascii_lowercase();
    with_repo(repository_path, move |repo| async move {
        let started = Instant::now();
        if prefix.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let heads: Vec<CommitId> = repo.view().heads().iter().cloned().collect();
        let revset = ResolvedRevsetExpression::commits(heads)
            .ancestors()
            .minus(&ResolvedRevsetExpression::root())
            .evaluate(repo.as_ref())
            .map_err(repository_error)?;
        let mut stream = revset.stream();
        let mut matched = Vec::new();
        let mut total = 0;
        let mut walked = 0usize;
        while let Some(item) = stream.next().await {
            let id = item.map_err(repository_error)?;
            walked += 1;
            if walked.is_multiple_of(4096) {
                check_deadline(started, limit)?;
            }
            if !id.hex().starts_with(&prefix) {
                continue;
            }
            total += 1;
            if matched.len() < shown {
                let commit = repo.store().get_commit(&id).map_err(repository_error)?;
                matched.push(CommitInfo::of(&commit));
            }
        }
        Ok((matched, total))
    })
    .await
}

async fn count_exclusive(
    repo: &dyn Repo,
    include: &CommitId,
    exclude: &CommitId,
    cap: usize,
    started: Instant,
    limit: Duration,
) -> Result<CappedCount, HistoryError> {
    let expression = ResolvedRevsetExpression::commit(include.clone())
        .ancestors()
        .minus(&ResolvedRevsetExpression::commit(exclude.clone()).ancestors());
    let revset = expression.evaluate(repo).map_err(repository_error)?;
    let mut stream = revset.stream();
    let mut count = 0;
    while let Some(item) = stream.next().await {
        item.map_err(repository_error)?;
        if count == cap {
            return Ok(CappedCount {
                count,
                capped: true,
            });
        }
        count += 1;
        if count % 1024 == 0 {
            check_deadline(started, limit)?;
        }
    }
    Ok(CappedCount {
        count,
        capped: false,
    })
}

pub async fn log(
    repository_path: &Path,
    query: LogQuery,
    limit: Duration,
) -> Result<LogPage, HistoryError> {
    with_repo(repository_path, move |repo| async move {
        log_in_repo(repo.as_ref(), query, Instant::now(), limit, false)
            .await
            .map(|(page, _)| page)
    })
    .await
}

async fn log_in_repo(
    repo: &dyn Repo,
    query: LogQuery,
    started: Instant,
    limit: Duration,
    count_all: bool,
) -> Result<(LogPage, usize), HistoryError> {
    let to = indexed_commit(repo, &query.to)?;
    let mut expression = ResolvedRevsetExpression::commit(to).ancestors();
    if let Some(from) = query.from.as_deref() {
        let from = indexed_commit(repo, from)?;
        expression = expression.minus(&ResolvedRevsetExpression::commit(from).ancestors());
    }
    expression = expression.minus(&ResolvedRevsetExpression::root());
    // WHY: a path-filtered revset evaluates lazily inside one step, so a rarely matching path
    // would diff trees across the whole history with no point to consult the deadline.
    let matcher = query
        .path
        .as_deref()
        .map(repo_path)
        .transpose()?
        .flatten()
        .map(|path| FilesetExpression::prefix_path(path).to_matcher());
    let revset = expression.evaluate(repo).map_err(repository_error)?;
    let mut stream = revset.stream();
    let mut skipped = 0;
    let mut entries = Vec::new();
    let mut more = false;
    let mut total = 0;
    while let Some(item) = stream.next().await {
        check_deadline(started, limit)?;
        let id = item.map_err(repository_error)?;
        let commit = repo.store().get_commit(&id).map_err(repository_error)?;
        if let Some(matcher) = &matcher {
            let parent_tree = commit.parent_tree(repo).await.map_err(repository_error)?;
            let tree = commit.tree();
            let mut changes = parent_tree.diff_stream(&tree, matcher.as_ref());
            if changes.next().await.is_none() {
                continue;
            }
        }
        total += 1;
        if skipped < query.offset {
            skipped += 1;
            continue;
        }
        if entries.len() == query.limit {
            more = true;
            if count_all {
                continue;
            }
            break;
        }
        entries.push(CommitInfo::of(&commit));
    }
    Ok((LogPage { entries, more }, total))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedPathChanges {
    pub written_commit: CommitInfo,
    pub prepared_start_commit: String,
    pub range_commit_count: usize,
    pub named_files: Vec<String>,
    pub changed_files: Vec<PlannedFileChanges>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedFileChanges {
    pub path: String,
    pub commits: Vec<CommitInfo>,
    pub omitted_commits: usize,
}

fn planned_tokens(markdown: &str) -> BTreeSet<String> {
    let mut candidates = Vec::new();
    for (index, part) in markdown.split('`').enumerate() {
        if index % 2 == 1 {
            candidates.push(part);
        }
    }
    for (index, _) in markdown.match_indices("file:") {
        candidates.push(
            markdown[index..]
                .split(|c: char| {
                    c.is_whitespace() || matches!(c, '`' | ')' | ']' | '>' | '"' | '\'')
                })
                .next()
                .unwrap_or(""),
        );
    }
    candidates
        .into_iter()
        .filter_map(normalize_planned_path)
        .collect()
}

fn normalize_planned_path(token: &str) -> Option<String> {
    let mut path = token
        .trim()
        .strip_prefix("file:")
        .unwrap_or(token.trim())
        .trim_end_matches([',', ';', '.'])
        .trim_end_matches('/');
    for _ in 0..2 {
        if let Some((base, number)) = path.rsplit_once(':') {
            if !number.is_empty() && number.bytes().all(|c| c.is_ascii_digit()) {
                path = base;
            }
        }
    }
    let path = path.strip_prefix("./").unwrap_or(path);
    if path.is_empty()
        || path.contains(char::is_whitespace)
        || path.contains(':')
        || path.starts_with('/')
        || path.split('/').any(|part| matches!(part, "" | "." | ".."))
        || !(token.trim().starts_with("file:")
            || token.trim().ends_with('/')
            || path.contains('/')
            || path.contains('.'))
    {
        return None;
    }
    Some(path.to_string())
}

fn resolve_planned_paths(tokens: &BTreeSet<String>, files: &BTreeSet<String>) -> BTreeSet<String> {
    let mut paths = files.clone();
    for file in files {
        let mut parent = file.as_str();
        while let Some((prefix, _)) = parent.rsplit_once('/') {
            paths.insert(prefix.to_string());
            parent = prefix;
        }
    }
    let mut named = BTreeSet::new();
    for token in tokens {
        let resolved = if paths.contains(token) {
            Some(token.as_str())
        } else {
            let suffix = format!("/{token}");
            let mut matches = paths.iter().filter(|path| path.ends_with(&suffix));
            let first = matches.next();
            if matches.next().is_some() {
                None
            } else {
                first.map(String::as_str)
            }
        };
        if let Some(path) = resolved {
            named.insert(if files.contains(path) {
                path.to_string()
            } else {
                format!("{path}/")
            });
        }
    }
    named
}

fn expand_planned_paths(paths: &BTreeSet<String>, files: &BTreeSet<String>) -> Vec<String> {
    files
        .iter()
        .filter(|file| {
            paths
                .iter()
                .any(|path| *file == path || (path.ends_with('/') && file.starts_with(path)))
        })
        .cloned()
        .collect()
}

#[cfg(test)]
fn resolve_planned_files(tokens: &BTreeSet<String>, files: &BTreeSet<String>) -> Vec<String> {
    expand_planned_paths(&resolve_planned_paths(tokens, files), files)
}

pub async fn planned_path_changes(
    repository_path: &Path,
    written_at_commit: &str,
    prepared_start_commit: &str,
    markdown: &str,
    limit: Duration,
) -> Result<PlannedPathChanges, HistoryError> {
    let written = written_at_commit.to_string();
    let prepared = prepared_start_commit.to_string();
    let tokens = planned_tokens(markdown);
    with_repo(repository_path, move |repo| async move {
        let started = Instant::now();
        check_deadline(started, limit)?;
        let from_id = indexed_commit(repo.as_ref(), &written)?;
        let to_id = indexed_commit(repo.as_ref(), &prepared)?;
        let from = repo
            .store()
            .get_commit(&from_id)
            .map_err(repository_error)?;
        let to = repo.store().get_commit(&to_id).map_err(repository_error)?;
        let root = repo
            .store()
            .get_commit(repo.store().root_commit_id())
            .map_err(repository_error)?;
        let from_tree = from.tree();
        let root_tree = root.tree();
        let mut files = BTreeSet::new();
        let mut entries = root_tree.diff_stream(&from_tree, &jj_lib::matchers::EverythingMatcher);
        while let Some(entry) = entries.next().await {
            check_deadline(started, limit)?;
            entry.values.map_err(repository_error)?;
            files.insert(entry.path.as_internal_file_string().to_string());
        }
        let named_paths = resolve_planned_paths(&tokens, &files);
        let to_tree = to.tree();
        let mut changes = from_tree.diff_stream(&to_tree, &jj_lib::matchers::EverythingMatcher);
        let mut changed = BTreeSet::new();
        while let Some(entry) = changes.next().await {
            check_deadline(started, limit)?;
            entry.values.map_err(repository_error)?;
            changed.insert(entry.path.as_internal_file_string().to_string());
        }
        files.extend(changed.iter().cloned());
        let named_files = expand_planned_paths(&named_paths, &files);
        let range_commit_count =
            count_exclusive(repo.as_ref(), &to_id, &from_id, usize::MAX, started, limit)
                .await?
                .count;
        let mut changed_files = Vec::new();
        let mut remaining = 40;
        for path in named_files.iter().filter(|path| changed.contains(*path)) {
            let (page, count) = log_in_repo(
                repo.as_ref(),
                LogQuery {
                    to: to_id.hex(),
                    from: Some(from_id.hex()),
                    path: Some(path.clone()),
                    limit: remaining.min(10),
                    offset: 0,
                },
                started,
                limit,
                true,
            )
            .await?;
            remaining -= page.entries.len();
            changed_files.push(PlannedFileChanges {
                path: path.clone(),
                omitted_commits: count - page.entries.len(),
                commits: page.entries,
            });
        }
        check_deadline(started, limit)?;
        Ok(PlannedPathChanges {
            written_commit: CommitInfo::of(&from),
            prepared_start_commit: to_id.hex(),
            range_commit_count,
            named_files,
            changed_files,
        })
    })
    .await
}

const ANNOTATE_PASS_GENERATIONS: u64 = 512;

async fn files_ending_in(
    repo: &dyn Repo,
    commit: &Commit,
    path: &str,
    started: Instant,
    limit: Duration,
) -> Result<Vec<String>, HistoryError> {
    let root = repo
        .store()
        .get_commit(repo.store().root_commit_id())
        .map_err(repository_error)?;
    let tree = commit.tree();
    let mut entries = root
        .tree()
        .diff_stream(&tree, &jj_lib::matchers::EverythingMatcher);
    let mut found = BTreeSet::new();
    while let Some(entry) = entries.next().await {
        check_deadline(started, limit)?;
        entry.values.map_err(repository_error)?;
        let candidate = entry.path.as_internal_file_string();
        if ends_in_path(candidate, path) {
            found.insert(candidate.to_string());
        }
    }
    Ok(found.into_iter().collect())
}

pub async fn annotate(
    repository_path: &Path,
    commit: &str,
    path: &str,
    max_bytes: usize,
    limit: Duration,
) -> Result<Annotation, HistoryError> {
    let commit = commit.to_string();
    let path = path.to_string();
    with_repo(repository_path, move |repo| async move {
        let started = Instant::now();
        let id = indexed_commit(repo.as_ref(), &commit)?;
        let mut file_path =
            repo_path(&path)?.ok_or_else(|| HistoryError::InvalidPath(path.clone()))?;
        let starting = repo.store().get_commit(&id).map_err(repository_error)?;
        let mut path = path;
        let mut value = starting
            .tree()
            .path_value(&file_path)
            .await
            .map_err(repository_error)?;
        if matches!(value.as_resolved(), Some(None)) {
            let entered = file_path.as_internal_file_string().to_string();
            let mut matches =
                files_ending_in(repo.as_ref(), &starting, &entered, started, limit).await?;
            match matches.len() {
                0 => {
                    return Err(HistoryError::PathAbsent {
                        commit: id.hex(),
                        path,
                    })
                }
                1 => {
                    path = matches.remove(0);
                    file_path =
                        repo_path(&path)?.ok_or_else(|| HistoryError::InvalidPath(path.clone()))?;
                    value = starting
                        .tree()
                        .path_value(&file_path)
                        .await
                        .map_err(repository_error)?;
                }
                total => {
                    matches.truncate(AMBIGUOUS_CANDIDATES_SHOWN);
                    return Err(HistoryError::PathAmbiguous {
                        commit: id.hex(),
                        path,
                        candidates: matches,
                        total,
                    });
                }
            }
        }
        match value.as_resolved() {
            Some(None) => {
                return Err(HistoryError::PathAbsent {
                    commit: id.hex(),
                    path,
                })
            }
            Some(Some(TreeValue::File { .. })) => {}
            Some(Some(TreeValue::Tree(_))) => {
                return Err(HistoryError::Refused(format!(
                    "`{path}` is a directory; blame takes a file"
                )))
            }
            Some(Some(_)) => {
                return Err(HistoryError::Refused(format!(
                    "`{path}` is not a regular file"
                )))
            }
            None => {
                return Err(HistoryError::Refused(format!(
                    "`{path}` is conflicted at this commit"
                )))
            }
        }
        let mut annotator = FileAnnotator::from_commit(&starting, &file_path)
            .await
            .map_err(repository_error)?;
        {
            let starting_annotation = annotator.to_annotation();
            let text: &[u8] = starting_annotation.text().as_ref();
            if text.len() > max_bytes {
                return Err(HistoryError::Refused(format!(
                    "`{path}` is {} bytes; blame serves files up to {max_bytes} bytes",
                    text.len()
                )));
            }
            if text.iter().take(8000).any(|byte| *byte == 0) {
                return Err(HistoryError::Refused(format!(
                    "`{path}` looks binary; blame serves text files"
                )));
            }
        }
        loop {
            let pending: Vec<CommitId> = annotator.pending_commits().cloned().collect();
            if pending.is_empty() {
                break;
            }
            check_deadline(started, limit)?;
            let domain = ResolvedRevsetExpression::commits(pending)
                .ancestors_range(0..ANNOTATE_PASS_GENERATIONS);
            annotator
                .compute(repo.as_ref(), &domain)
                .await
                .map_err(repository_error)?;
        }
        let annotation = annotator.to_annotation();
        let mut lines = Vec::new();
        let mut commits = HashMap::new();
        for (origin, line) in annotation.line_origins() {
            let origin = origin.unwrap_or_else(|stopped| stopped);
            let commit_id = origin.commit_id.hex();
            if !commits.contains_key(&commit_id) {
                let commit = repo
                    .store()
                    .get_commit(&origin.commit_id)
                    .map_err(repository_error)?;
                commits.insert(commit_id.clone(), CommitInfo::of(&commit));
            }
            let bytes: &[u8] = line.as_ref();
            let text = String::from_utf8_lossy(bytes);
            lines.push(AnnotatedLine {
                commit_id,
                original_line: origin.line_number + 1,
                text: text
                    .strip_suffix('\n')
                    .map(|line| line.strip_suffix('\r').unwrap_or(line))
                    .unwrap_or(&text)
                    .to_string(),
            });
        }
        Ok(Annotation {
            path,
            lines,
            commits,
        })
    })
    .await
}

#[cfg(test)]
mod tests;
