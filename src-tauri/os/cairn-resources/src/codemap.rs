//! Rendering for `cairn://p/{project}/codemap`.
//!
//! The read path never walks a tree. It resolves the project's current base
//! commit, serves the map stored for that commit if there is one, and otherwise
//! arms a background refresh and serves the newest map the project has, flagged
//! stale. The producer — the walk, the churn join, the cache, and the base-advance
//! hook — lives in [`cairn_core::projects::codemap`].
//!
//! Two renderings, because two readers want different things. An agent reading
//! this URI wants to know the shape of the codebase without several hundred
//! kilobytes of JSON landing in its context, so the default is a summary. The map
//! surface wants the payload itself, and asks for it with `?format=json`.

use cairn_common::query::QueryParam;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::LocalDb;
use cairn_core::projects::codemap::{self, CodeMap, CHURN_WINDOW_DAYS};

use super::common::{lookup_project_by_key, read_resource};

/// How many files each summary table lists.
const SUMMARY_ROWS: usize = 10;

pub(crate) async fn read_codemap(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let json = match params
        .iter()
        .find(|param| param.key != "format")
        .map(|param| param.key.as_str())
    {
        Some(unsupported) => {
            return Err(format!(
                "Unsupported code map query parameter: {unsupported}"
            ));
        }
        None => match params
            .iter()
            .find(|param| param.key == "format")
            .map(|param| param.value.as_str())
        {
            None => false,
            Some("json") => true,
            Some(other) => return Err(format!("Code map format must be json, not '{other}'")),
        },
    };

    let key = project_key.to_owned();
    let project = match read_resource(db, move |conn| {
        Box::pin(async move { lookup_project_by_key(conn, &key).await })
    })
    .await
    {
        Ok(project) => project,
        Err(error) => return Err(error),
    };

    let view = match codemap::current(orch, db, &project.project_id).await {
        Ok(view) => view,
        Err(error) => return Err(error),
    };
    if view.unmappable {
        return Ok(format!(
            "Project '{project_key}' has no repository checkout, so it has no code map."
        ));
    }
    let Some(map) = view.map else {
        return Ok(computing(project_key, view.head.as_deref()));
    };
    if json {
        return serde_json::to_string(&map)
            .map_err(|error| format!("Code map could not be serialized: {error}"));
    }
    Ok(render_summary(
        project_key,
        &map,
        view.stale,
        view.head.as_deref(),
    ))
}

fn computing(project_key: &str, head: Option<&str>) -> String {
    let base = head
        .map(|sha| format!(" for base {}", short(sha)))
        .unwrap_or_default();
    format!(
        "# Code map: {project_key}\n\n\
         No code map computed yet{base}. One is being built now — read this URI again in a moment."
    )
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

fn render_summary(project_key: &str, map: &CodeMap, stale: bool, head: Option<&str>) -> String {
    let mut out = format!("# Code map: {project_key}\n\n");
    out.push_str(&format!(
        "- Base commit: `{}`\n- Computed: {}\n- Files: {} · Import edges: {}\n",
        short(&map.base_commit_sha),
        chrono::DateTime::from_timestamp(map.computed_at, 0)
            .map(|when| when.format("%Y-%m-%d %H:%M UTC").to_string())
            .unwrap_or_else(|| map.computed_at.to_string()),
        map.files.len(),
        map.imports.len(),
    ));
    if stale {
        let moved = head
            .map(|sha| format!(" (base is now `{}`)", short(sha)))
            .unwrap_or_default();
        out.push_str(&format!(
            "- Stale{moved}: the base advanced past this map and a recompute is running.\n"
        ));
    }

    let mut by_language: std::collections::BTreeMap<&str, (usize, u64)> = Default::default();
    for file in &map.files {
        let entry = by_language.entry(&file.language).or_default();
        entry.0 += 1;
        entry.1 += file.line_count as u64;
    }
    if !by_language.is_empty() {
        out.push_str("\n## Languages\n\n| Language | Files | Lines |\n| --- | --: | --: |\n");
        let mut rows: Vec<_> = by_language.into_iter().collect();
        rows.sort_by_key(|item| std::cmp::Reverse(item.1 .0));
        for (language, (files, lines)) in rows {
            out.push_str(&format!("| {language} | {files} | {lines} |\n"));
        }
    }

    let mut churned: Vec<_> = map
        .files
        .iter()
        .filter(|file| file.churn_additions + file.churn_deletions > 0)
        .collect();
    churned.sort_by_key(|file| std::cmp::Reverse(file.churn_additions + file.churn_deletions));
    if !churned.is_empty() {
        out.push_str(&format!(
            "\n## Most churn (last {CHURN_WINDOW_DAYS} days of merged work)\n\n\
             | File | +/- | Lines |\n| --- | --: | --: |\n"
        ));
        for file in churned.iter().take(SUMMARY_ROWS) {
            out.push_str(&format!(
                "| {} | +{} −{} | {} |\n",
                file.path, file.churn_additions, file.churn_deletions, file.line_count
            ));
        }
    }

    let mut inbound: std::collections::HashMap<&str, usize> = Default::default();
    for (_, to) in &map.imports {
        *inbound.entry(to.as_str()).or_default() += 1;
    }
    if !inbound.is_empty() {
        let mut rows: Vec<_> = inbound.into_iter().collect();
        rows.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        out.push_str("\n## Most depended on\n\n| File | Importers |\n| --- | --: |\n");
        for (path, count) in rows.into_iter().take(SUMMARY_ROWS) {
            out.push_str(&format!("| {path} | {count} |\n"));
        }
    }

    out.push_str(&format!(
        "\nRead `cairn://p/{project_key}/codemap?format=json` for the full payload \
         (`base_commit_sha`, `computed_at`, `files[]`, `imports[]`).\n"
    ));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::projects::codemap::CodeMapFile;

    fn file(path: &str, language: &str, additions: i64, deletions: i64) -> CodeMapFile {
        CodeMapFile {
            path: path.to_string(),
            language: language.to_string(),
            line_count: 10,
            size_bytes: 100,
            churn_additions: additions,
            churn_deletions: deletions,
        }
    }

    fn map() -> CodeMap {
        CodeMap {
            base_commit_sha: "0123456789abcdef0123456789abcdef01234567".to_string(),
            computed_at: 1_700_000_000,
            files: vec![
                file("src/lib.rs", "rust", 40, 5),
                file("src/main.rs", "rust", 2, 0),
                file("web/app.tsx", "tsx", 0, 0),
            ],
            imports: vec![
                ("src/main.rs".to_string(), "src/lib.rs".to_string()),
                ("web/app.tsx".to_string(), "src/lib.rs".to_string()),
            ],
        }
    }

    #[test]
    fn churn_and_dependents_rank_by_weight() {
        let rendered = render_summary("cairn", &map(), false, None);
        let hottest = rendered.find("src/lib.rs | +40").expect("churn row");
        let cooler = rendered.find("src/main.rs | +2").expect("churn row");
        assert!(hottest < cooler, "{rendered}");
        // Both other files import lib.rs, and nothing imports them.
        assert!(rendered.contains("| src/lib.rs | 2 |"), "{rendered}");
    }
}
