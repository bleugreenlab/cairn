use std::collections::BTreeMap;
use std::fmt::Write as _;

use cairn_core_base::resource_support::values::seed_tokens;
use cairn_core_base::threads::{headlines, headlines::HeadlineFilter};
use cairn_db::models::Thread;
use cairn_db::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

const BRIEFING_TOKENS: usize = 2_500;
const ERROR_CHARS: usize = 200;
const LOOKBACK_FLOOR_SECS: i64 = 24 * 3_600;
const HEADLINES_SHOWN: usize = 20;
const HEADLINES_PER_THREAD: usize = 3;
const ROADMAPS_SHOWN: usize = 8;
const WAITING_SHOWN: usize = 12;
const PROJECTS_SHOWN: usize = 30;

struct Section {
    head: String,
    rows: Vec<String>,
    total: usize,
    noun: &'static str,
    feed: String,
    note: String,
}

impl Section {
    fn bare(head: String) -> Self {
        Self {
            head,
            rows: Vec::new(),
            total: 0,
            noun: "",
            feed: String::new(),
            note: String::new(),
        }
    }

    fn unreadable(title: &str, what: &str, error: impl std::fmt::Display) -> Self {
        Self::bare(format!(
            "### {title}\n\n_Could not read {what}: {}_",
            brief(error)
        ))
    }

    fn write(&self, out: &mut String) {
        let _ = writeln!(out, "{}\n", self.head);
        for row in &self.rows {
            let _ = writeln!(out, "- {row}");
        }
        let omitted = self.total.saturating_sub(self.rows.len());
        if omitted > 0 {
            let _ = writeln!(
                out,
                "- and {omitted} more {}{}: {}",
                self.noun,
                if omitted == 1 { "" } else { "s" },
                self.feed
            );
        }
        if self.total > 0 {
            out.push('\n');
        }
        if !self.note.is_empty() {
            let _ = writeln!(out, "{}\n", self.note);
        }
    }

    fn row_bytes(&self) -> usize {
        self.rows.iter().map(String::len).sum()
    }
}

fn fit(preamble: &str, mut sections: Vec<Section>, budget: usize) -> String {
    loop {
        let mut out = preamble.to_string();
        for section in &sections {
            section.write(&mut out);
        }
        if seed_tokens(&out) <= budget {
            return out;
        }
        let largest = sections
            .iter_mut()
            .max_by_key(|section| section.row_bytes());
        if largest.and_then(|section| section.rows.pop()).is_none() {
            return out;
        }
    }
}

fn brief(error: impl std::fmt::Display) -> String {
    let text = error.to_string();
    match text.char_indices().nth(ERROR_CHARS) {
        Some((at, _)) => format!("{}…", &text[..at]),
        None => text,
    }
}

async fn root_thread(db: &LocalDb, thread_id: &str) -> Result<Option<Thread>, String> {
    Ok(cairn_core_base::threads::queries::get(db, thread_id)
        .await
        .map_err(|error| error.to_string())?
        .filter(|thread| thread.is_root))
}

pub(crate) async fn section(db: &LocalDb, thread_id: &str, job_id: &str, now: i64) -> String {
    match root_thread(db, thread_id).await {
        Ok(Some(root)) => briefing(db, &root, job_id, now).await,
        Ok(None) => String::new(),
        Err(error) => {
            format!("## Project briefing\n\n_Could not read this thread: {error}_\n\n")
        }
    }
}

pub(crate) async fn opening(
    db: &LocalDb,
    job_id: &str,
    now: i64,
) -> Result<Option<String>, String> {
    let Some(thread_id) = db
        .query_opt_text(
            "SELECT thread_id FROM jobs WHERE id = ?1 AND thread_id IS NOT NULL",
            (job_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let Some(root) = root_thread(db, &thread_id).await? else {
        return Ok(None);
    };
    let mut out = String::from(
        "This is the first turn of the project's root thread. What follows is context from Cairn, not a message; the operator's own words come after it.\n\n",
    );
    let intent = db
        .query_opt_text(
            "SELECT current_intent FROM thread_intent WHERE thread_id = ?1 AND id = 1",
            (thread_id.clone(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .unwrap_or_default();
    if !intent.trim().is_empty() {
        let _ = writeln!(out, "## Intent\n\n{}\n", intent.trim());
    }
    let carried = db
        .query_all(
            "SELECT note FROM thread_journal WHERE thread_id = ?1 AND kind = 'reference' ORDER BY id",
            (thread_id,),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    for note in carried {
        let _ = writeln!(out, "## Carried over\n\n{}\n", note.trim());
    }
    out.push_str(&briefing(db, &root, job_id, now).await);
    Ok(Some(out))
}

async fn briefing(db: &LocalDb, root: &Thread, job_id: &str, now: i64) -> String {
    let project = db
        .query_opt(
            "SELECT key, is_workspace FROM projects WHERE id = ?1",
            (root.project_id.clone(),),
            |row| Ok((row.text(0)?, row.i64(1)? != 0)),
        )
        .await;
    let (key, is_workspace) = match project {
        Ok(Some(project)) => project,
        Ok(None) => return String::new(),
        Err(error) => {
            return format!("## Project briefing\n\n_Could not read the project: {error}_\n\n")
        }
    };
    let (since, since_text) = lookback(db, job_id, now).await;
    let preamble = format!(
        "## Project briefing\n\nA snapshot taken {}. Read the linked feed before stating anything here as current.\n\n",
        stamp(now)
    );
    let mut sections = vec![waiting(db, root, &key).await];
    sections.extend(active_roadmaps(db, root, &key).await);
    if is_workspace {
        sections.push(projects(db, root, since, &since_text, now).await);
    }
    sections.push(recent_headlines(db, root, &key, since, &since_text, now).await);
    fit(&preamble, sections, BRIEFING_TOKENS)
}

fn stamp(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_default()
}

fn iso(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_default()
}

fn ago(at: i64, now: i64) -> String {
    let elapsed = cairn_core::internal::clock::format_elapsed(now.saturating_sub(at).max(0));
    format!("{elapsed} ago")
}

fn parsed(ts: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(ts)
        .ok()
        .map(|at| at.timestamp())
}

// WHY: a delivery is recorded after the turn's context is composed, so the newest row is the
// message before the one being answered. Viewing the chat is not counted: it would move the
// mark to now and erase the absence he is asking about.
async fn lookback(db: &LocalDb, job_id: &str, now: i64) -> (i64, String) {
    let floor = now - LOOKBACK_FLOOR_SECS;
    let previous = db
        .query_opt_i64(
            "SELECT created_at FROM operator_deliveries WHERE job_id = ?1
              ORDER BY delivery_order DESC LIMIT 1",
            (job_id.to_string(),),
        )
        .await;
    match previous {
        Ok(Some(at)) if at < floor => (
            at,
            format!("since the operator last wrote here, {}", ago(at, now)),
        ),
        Ok(_) => (floor, "in the last 24 hours".to_string()),
        Err(error) => (
            floor,
            format!(
                "in the last 24 hours (when the operator last wrote here could not be read: {})",
                brief(error)
            ),
        ),
    }
}

fn counted(count: usize, noun: &str) -> String {
    let plural = if count == 1 { "" } else { "s" };
    format!("{count} {noun}{plural}")
}

async fn waiting(db: &LocalDb, root: &Thread, key: &str) -> Section {
    let sql = format!(
        "SELECT n.kind, th.name, parent.name
           FROM operator_notifications n INDEXED BY idx_operator_notifications_open
           LEFT JOIN jobs j ON j.id = n.job_id
           LEFT JOIN issues i ON i.id = COALESCE(n.issue_id, j.issue_id)
           LEFT JOIN tenets tn ON n.kind = 'tenet' AND tn.id = n.source_id
           LEFT JOIN threads th
             ON th.id = COALESCE(j.thread_id, i.parent_thread_id, tn.proposing_thread_id)
           LEFT JOIN threads parent ON parent.id = th.parent_thread_id
          WHERE n.project_id = ?1 AND n.kind IN ('question', 'permission', 'tenet') AND {}",
        cairn_db::stored_status::notifications::OPEN_SQL
    );
    let rows = db
        .query_all(sql, params![root.project_id.clone()], |row| {
            let home = row
                .opt_text(1)?
                .map(|name| Ok::<_, cairn_db::storage::DbError>((name, row.opt_text(2)?)))
                .transpose()?
                .map(|(name, parent)| cairn_db::lineage::thread_home(name, parent));
            Ok((row.text(0)?, home))
        })
        .await;
    let rows = match rows {
        Ok(rows) => rows,
        Err(error) => {
            return Section::unreadable("Waiting on the operator", "what is waiting", error)
        }
    };
    if rows.is_empty() {
        return Section::bare(
            "### Waiting on the operator\n\nNo open question, permission or tenet.".to_string(),
        );
    }
    let total = rows.len();
    let mut by_thread: BTreeMap<String, [usize; 3]> = BTreeMap::new();
    for (kind, home) in rows {
        let place = home
            .map(|home| cairn_uri::build_thread_uri(key, &home))
            .unwrap_or_else(|| "outside any thread".to_string());
        let slot = match kind.as_str() {
            "question" => 0,
            "permission" => 1,
            _ => 2,
        };
        by_thread.entry(place).or_default()[slot] += 1;
    }
    let threads = by_thread.len();
    let rows = by_thread
        .into_iter()
        .take(WAITING_SHOWN)
        .map(|(place, counts)| {
            let parts: Vec<String> = counts
                .into_iter()
                .zip(["question", "permission request", "tenet"])
                .filter(|(count, _)| *count > 0)
                .map(|(count, noun)| counted(count, noun))
                .collect();
            format!("{place}: {}", parts.join(", "))
        })
        .collect();
    Section {
        head: format!(
            "### Waiting on the operator\n\n{total} open, asked by the threads below. Each is his to answer where it was asked. Tenets are at cairn://p/{key}/tenets."
        ),
        rows,
        total: threads,
        noun: "thread",
        feed: format!("cairn://p/{key}/threads"),
        note: String::new(),
    }
}

async fn active_roadmaps(db: &LocalDb, root: &Thread, key: &str) -> Option<Section> {
    use cairn_core::roadmaps::{list, RoadmapFilter, RoadmapStatus};
    let unreadable = |error| Section::unreadable("Active roadmaps", "the roadmaps", error);
    let filter = RoadmapFilter {
        status: Some(RoadmapStatus::Active),
        lead_thread_id: None,
        owner_thread_id: None,
        after: None,
        limit: ROADMAPS_SHOWN,
    };
    let found = match list(db, &root.project_id, filter).await {
        Ok((found, _)) if found.is_empty() => return None,
        Ok((found, _)) => found,
        Err(error) => return Some(unreadable(error)),
    };
    let total = match db
        .query_opt_i64(
            "SELECT count(*) FROM roadmaps WHERE project_id = ?1 AND status = ?2",
            params![root.project_id.clone(), RoadmapStatus::Active.as_str()],
        )
        .await
    {
        Ok(total) => total.unwrap_or_default().max(0) as usize,
        Err(error) => return Some(unreadable(error)),
    };
    Some(Section {
        head: "### Active roadmaps".to_string(),
        rows: found
            .iter()
            .map(|roadmap| {
                format!(
                    "{} ({}) · led by {} · {}",
                    roadmap.title,
                    roadmap.uri(),
                    roadmap.lead.name,
                    crate::roadmaps::progress_text(roadmap)
                )
            })
            .collect(),
        total,
        noun: "roadmap",
        feed: format!("cairn://p/{key}/roadmaps"),
        note: String::new(),
    })
}

async fn recent_headlines(
    db: &LocalDb,
    root: &Thread,
    key: &str,
    since: i64,
    since_text: &str,
    now: i64,
) -> Section {
    let feed = format!("cairn://p/{key}/headlines");
    let merged = match headlines::merged(db, &root.project_id, &HeadlineFilter::default()).await {
        Ok(merged) => merged,
        Err(error) => return Section::unreadable("Headlines", "the headlines", error),
    };
    let since = iso(since);
    let mut recent: Vec<_> = merged
        .lines
        .into_iter()
        .filter(|line| line.thread_id != root.id && line.ts >= since)
        .collect();
    let note = if merged.errors.is_empty() {
        String::new()
    } else {
        format!(
            "_Headlines missing from {}: {}_",
            counted(merged.errors.len(), "thread"),
            brief(merged.errors.join("; "))
        )
    };
    if recent.is_empty() {
        return Section {
            note,
            ..Section::bare(format!(
                "### Headlines\n\nNo thread wrote one {since_text}. Older live ones: {feed}"
            ))
        };
    }
    recent.sort_by(|a, b| b.ts.cmp(&a.ts).then_with(|| b.id.cmp(&a.id)));
    let total = recent.len();
    let mut per_thread: BTreeMap<String, usize> = BTreeMap::new();
    recent.retain(|line| {
        let shown = per_thread.entry(line.thread_id.clone()).or_default();
        *shown += 1;
        *shown <= HEADLINES_PER_THREAD
    });
    let rows = recent
        .iter()
        .take(HEADLINES_SHOWN)
        .map(|line| {
            let age = parsed(&line.ts).map_or_else(|| line.ts.clone(), |at| ago(at, now));
            let new = if line.seen { "" } else { ", new" };
            format!(
                "**{}** ({age}{new}): {} ({})",
                line.thread, line.line, line.link
            )
        })
        .collect();
    Section {
        head: format!(
            "### Headlines {since_text}\n\nNewest first; \"new\" means he has not opened that thread since it was written."
        ),
        rows,
        total,
        noun: "headline",
        feed,
        note,
    }
}

async fn project_headlines(db: &LocalDb, project_id: &str, since: i64) -> String {
    let merged = match headlines::merged(db, project_id, &HeadlineFilter::default()).await {
        Ok(merged) => merged,
        Err(error) => return format!("headlines could not be read: {}", brief(error)),
    };
    let since = iso(since);
    let recent = merged.lines.iter().filter(|line| line.ts >= since).count();
    let known = counted(recent, "headline");
    if merged.errors.is_empty() {
        known
    } else {
        format!(
            "{known}, with those of {} missing",
            counted(merged.errors.len(), "thread")
        )
    }
}

async fn projects(db: &LocalDb, root: &Thread, since: i64, since_text: &str, now: i64) -> Section {
    let sql = format!(
        "SELECT p.id, p.key, p.name,
                (SELECT count(*) FROM operator_notifications n
                  WHERE n.project_id = p.id
                    AND n.kind IN ('question', 'permission', 'tenet') AND {}),
                (SELECT MAX(t.updated_at) FROM threads t WHERE t.project_id = p.id)
           FROM projects p
          WHERE p.id <> ?1 AND p.is_workspace = 0 AND COALESCE(p.hidden, 0) = 0",
        cairn_db::stored_status::notifications::OPEN_SQL
    );
    let rows = db
        .query_all(sql, params![root.project_id.clone()], |row| {
            Ok((
                row.text(0)?,
                row.text(1)?,
                row.text(2)?,
                row.i64(3)?.max(0) as usize,
                row.opt_i64(4)?,
            ))
        })
        .await;
    let mut rows = match rows {
        Ok(rows) => rows,
        Err(error) => return Section::unreadable("Projects", "the projects", error),
    };
    if rows.is_empty() {
        return Section::bare("### Projects\n\nNo project has been added yet.".to_string());
    }
    rows.sort_by(|a, b| b.4.cmp(&a.4).then_with(|| a.1.cmp(&b.1)));
    let total = rows.len();
    let mut shown = Vec::new();
    for (id, key, name, open, at) in rows.into_iter().take(PROJECTS_SHOWN) {
        let mut parts = vec![project_headlines(db, &id, since).await];
        if open > 0 {
            parts.push(format!("{open} waiting on the operator"));
        }
        if let Some(at) = at {
            parts.push(format!("threads last changed {}", ago(at, now)));
        }
        shown.push(format!(
            "{name}: {} (cairn://p/{key}/headlines)",
            parts.join(" · ")
        ));
    }
    Section {
        head: format!("### Projects\n\nHeadlines counted {since_text}."),
        rows: shown,
        total,
        noun: "project",
        feed: "cairn://projects".to_string(),
        note: String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::threads::root::{initialize, RootSource};
    use cairn_db::storage::migrated_test_db;

    const NOW: i64 = 2_000_000_000;
    const HOUR: i64 = 3_600;

    async fn seeded(name: &str) -> LocalDb {
        let db = migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
             VALUES ('workspace', 'default', 'Workspace', 'ws', '/tmp/ws', 1, 1, 1),
                    ('p', 'default', 'Proj', 'proj', '/tmp/p', 1, 1, 0);",
        )
        .await
        .unwrap();
        db
    }

    async fn peer(db: &LocalDb, project: &str, name: &str) {
        db.execute_script(format!(
            "INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('{project}-{name}', '{project}', '{name}', 1, 1);
             INSERT INTO thread_intent(thread_id, id) VALUES ('{project}-{name}', 1);"
        ))
        .await
        .unwrap();
    }

    async fn headline(db: &LocalDb, thread: &str, id: i64, at: i64, line: &str) {
        db.execute(
            "INSERT INTO thread_headlines(thread_id, id, ts, line, ref, until)
             VALUES (?1, ?2, ?3, ?4, 'cairn://p/proj/1', '2999-01-01T00:00:00Z')",
            (thread.to_string(), id, iso(at), line.to_string()),
        )
        .await
        .unwrap();
    }

    async fn root(db: &LocalDb, project: &str) -> (String, String) {
        let fresh = RootSource::Fresh {
            declined: Vec::new(),
        };
        let root = initialize(db, project, fresh).await.unwrap();
        let job = cairn_core::threads::crud::session_job_id(db, &root.thread.id)
            .await
            .unwrap()
            .unwrap();
        (root.thread.id, job)
    }

    async fn operator_wrote(db: &LocalDb, job: &str, order: i64, at: i64) {
        db.execute(
            "INSERT INTO operator_deliveries(id, job_id, source_payload, author_provenance, event_id,
                 item_ordinal, run_id, delivery_order, created_at)
             VALUES ('d' || ?2, ?1, '{}', '{}', 'e' || ?2, 0, 'r', ?2, ?3)",
            (job.to_string(), order, at),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn headlines_reach_back_to_the_operators_last_message_and_no_further() {
        let db = seeded("root-briefing-headlines.db").await;
        peer(&db, "p", "devops").await;
        let (id, job) = root(&db, "p").await;
        headline(&db, "p-devops", 1, NOW - 80 * HOUR, "Stale but unseen").await;
        headline(&db, "p-devops", 2, NOW - 40 * HOUR, "While he was away").await;
        headline(&db, "p-devops", 3, NOW - HOUR, "Just landed").await;
        headline(&db, &id, 1, NOW - HOUR, "Written by root itself").await;

        let first = section(&db, &id, &job, NOW).await;
        assert!(first.contains("Just landed"), "{first}");
        assert!(!first.contains("While he was away"), "{first}");
        assert!(!first.contains("- and "), "{first}");

        operator_wrote(&db, &job, 1, NOW - 60 * HOUR).await;
        let away = section(&db, &id, &job, NOW).await;
        assert!(away.contains("Just landed"), "{away}");
        assert!(away.contains("While he was away"), "{away}");
        assert!(!away.contains("Stale but unseen"), "{away}");
        assert!(!away.contains("Written by root itself"), "{away}");

        operator_wrote(&db, &job, 2, NOW - 60).await;
        let talking = section(&db, &id, &job, NOW).await;
        assert!(talking.contains("in the last 24 hours"), "{talking}");
        assert!(talking.contains("Just landed"), "{talking}");

        assert_eq!(section(&db, "p-devops", "none", NOW).await, "");
    }

    #[tokio::test]
    async fn a_busy_project_is_briefed_within_the_cap_and_says_what_it_left_out() {
        let db = seeded("root-briefing-cap.db").await;
        let (id, job) = root(&db, "p").await;
        for n in 0..30 {
            let name = format!("topic-{n:02}");
            peer(&db, "p", &name).await;
            for line in 1..=5 {
                headline(
                    &db,
                    &format!("p-{name}"),
                    line,
                    NOW - HOUR - line,
                    &format!("{name} line {line} {}", "detail ".repeat(25)),
                )
                .await;
            }
            db.execute(
                "INSERT INTO tenets(id, project_id, number, proposing_thread_id, statement, status,
                     origin, proposer_principal_json, created_at, updated_at)
                 VALUES (?1, 'p', ?2, ?3, 'A rule', 'proposed', 'standing', '{}', 1, 1)",
                (format!("tenet-{n}"), n + 1, format!("p-{name}")),
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO operator_notifications(kind, source_id, project_id, at, cause_open)
                 VALUES ('tenet', ?1, 'p', 1, 1)",
                (format!("tenet-{n}"),),
            )
            .await
            .unwrap();
        }
        let text = section(&db, &id, &job, NOW).await;
        assert!(text.contains("30 open"), "{text}");
        assert!(
            text.contains("cairn://p/proj/t/topic-00: 1 tenet"),
            "{text}"
        );
        assert!(
            text.contains("and 18 more threads: cairn://p/proj/threads"),
            "{text}"
        );
        assert!(!text.contains("topic-00 line 4"), "{text}");
        let shown = text.lines().filter(|line| line.starts_with("- **")).count();
        assert!(shown > 0, "{text}");
        let rest = format!(
            "- and {} more headlines: cairn://p/proj/headlines",
            150 - shown
        );
        assert!(text.contains(&rest), "{rest} is missing: {text}");
        assert!(
            seed_tokens(&text) <= BRIEFING_TOKENS,
            "the briefing outgrew its cap"
        );
    }

    #[tokio::test]
    async fn a_large_early_section_keeps_every_later_count_and_link() {
        let db = seeded("root-briefing-overflow.db").await;
        let (id, job) = root(&db, "workspace").await;
        for n in 0..40 {
            db.execute(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                 VALUES (?1, 'default', ?2, ?1, '/tmp/x', 1, 1, 0)",
                (format!("extra{n}"), format!("Extra {n} {}", "long name ".repeat(40))),
            )
            .await
            .unwrap();
        }
        for n in 0..10 {
            let name = format!("topic-{n}");
            peer(&db, "workspace", &name).await;
            for line in 1..=3 {
                headline(
                    &db,
                    &format!("workspace-{name}"),
                    line,
                    NOW - HOUR,
                    "Shipped",
                )
                .await;
            }
        }
        let text = section(&db, &id, &job, NOW).await;
        let projects = text
            .lines()
            .filter(|line| line.starts_with("- ") && line.contains("/headlines)"))
            .count();
        let headlines = text.lines().filter(|line| line.starts_with("- **")).count();
        assert!(
            projects < PROJECTS_SHOWN,
            "the size limit never bit: {text}"
        );
        for rest in [
            format!("- and {} more projects: cairn://projects", 41 - projects),
            format!(
                "- and {} more headlines: cairn://p/ws/headlines",
                30 - headlines
            ),
        ] {
            assert!(text.contains(&rest), "{rest} is missing: {text}");
        }
        assert!(seed_tokens(&text) <= BRIEFING_TOKENS);
    }

    #[test]
    fn a_section_with_no_room_for_rows_still_counts_and_links_them() {
        let section = |noun, feed: &str| Section {
            head: format!("### {feed}"),
            rows: vec!["word ".repeat(500); 3],
            total: 7,
            noun,
            feed: feed.to_string(),
            note: String::new(),
        };
        let text = fit(
            "",
            vec![section("thread", "first"), section("headline", "second")],
            100,
        );
        assert!(text.contains("- and 7 more threads: first"), "{text}");
        assert!(text.contains("- and 7 more headlines: second"), "{text}");
        assert!(!text.contains("word"), "{text}");
    }

    #[tokio::test]
    async fn the_workspace_root_is_briefed_across_projects() {
        let db = seeded("root-briefing-workspace.db").await;
        peer(&db, "p", "devops").await;
        headline(&db, "p-devops", 1, NOW - HOUR, "Shipped").await;
        let (id, job) = root(&db, "workspace").await;
        let text = section(&db, &id, &job, NOW).await;
        assert!(text.contains("- Proj: 1 headline"), "{text}");
        assert!(text.contains("cairn://p/proj/headlines"), "{text}");
        assert!(!text.contains("missing"), "{text}");

        db.execute_script(
            "INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('p-held', 'p', 'held', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
               VALUES ('q', 'default', 'Quiet', 'quiet', '/tmp/q', 1, 1, 0);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('q-held', 'q', 'held', 1, 1);",
        )
        .await
        .unwrap();
        let text = section(&db, &id, &job, NOW).await;
        for row in [
            "- Proj: 1 headline, with those of 1 thread missing",
            "- Quiet: 0 headlines, with those of 1 thread missing",
        ] {
            assert!(text.contains(row), "{row} is missing: {text}");
        }

        let (id, job) = root(&db, "p").await;
        let text = section(&db, &id, &job, NOW).await;
        assert!(!text.contains("### Projects"), "{text}");
    }

    #[tokio::test]
    async fn the_opening_carries_the_whole_digest_and_only_root_has_one() {
        let db = seeded("root-briefing-opening.db").await;
        peer(&db, "p", "general").await;
        let working = format!("{} THE END", "in motion ".repeat(120));
        db.execute(
            "UPDATE thread_intent SET current_intent = 'Ship it', working = ?1 WHERE thread_id = 'p-general'",
            (working,),
        )
        .await
        .unwrap();
        let started = initialize(
            &db,
            "p",
            RootSource::Migrate {
                thread_id: "p-general".into(),
            },
        )
        .await
        .unwrap();
        let session = |thread: String| {
            let db = &db;
            async move {
                cairn_core::threads::ensure_thread_session(db, &thread)
                    .await
                    .unwrap()
            }
        };
        let job = session(started.thread.id).await;
        let text = opening(&db, &job, NOW).await.unwrap().unwrap();
        for part in ["Ship it", "THE END", "## Project briefing"] {
            assert!(text.contains(part), "{part} is missing: {text}");
        }
        let peer_job = session("p-general".into()).await;
        assert_eq!(opening(&db, &peer_job, NOW).await.unwrap(), None);
    }
}
