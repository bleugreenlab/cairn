use cairn_core_base::storage::{LocalDb, RowExt};

use super::chapters::one_line;

pub(super) async fn thread_tools_section(db: &LocalDb, thread_id: Option<&str>) -> String {
    use cairn_core::tools::definition::ToolDefinition;
    use cairn_db::scoped_tools::{self, ToolOwner};

    let Some(id) = thread_id else {
        return String::new();
    };
    let rows = match scoped_tools::list(db, &ToolOwner::Thread(id.to_owned())).await {
        Ok(rows) => rows,
        Err(error) => {
            tracing::warn!(%error, "Could not list tools for a thread seed");
            return String::new();
        }
    };
    let mut lines = rows.into_iter().filter_map(|row| {
        let tool: ToolDefinition = serde_json::from_value(row.definition).ok()?;
        let params = tool.params.keys().cloned().collect::<Vec<_>>().join(", ");
        let executor = tool.defaults.executor.map_or_else(
            || "automatic".to_string(),
            |selector| one_line(&serde_json::to_string(&selector).unwrap_or_default()),
        );
        Some(format!(
            "- {}({}): {}; executor: {}\n",
            row.name,
            one_line(&params),
            one_line(&tool.description),
            executor
        ))
    });
    let Some(first) = lines.next() else {
        return String::new();
    };
    format!(
        "## Scoped tools\n\nRead `cairn:~/tools` for definitions and invocation examples.\n\n{first}{}\n",
        lines.collect::<String>()
    )
}

pub(super) async fn thread_store_census(
    db: &LocalDb,
    thread_id: Option<String>,
    now: i64,
) -> String {
    let Some(thread_id) = thread_id else {
        return String::new();
    };
    let Ok(census) = cairn_core_base::threads::db_store::census(db, &thread_id).await else {
        return String::new();
    };
    render_thread_store_census(&census, now)
}

pub(super) fn render_thread_store_census(
    census: &cairn_core_base::threads::db_store::ThreadCensus,
    now: i64,
) -> String {
    const MAX_TABLES: usize = 8;
    const MAX_NAME_CHARS: usize = 40;
    let mut tables = census
        .tables
        .iter()
        .take(MAX_TABLES)
        .map(|(name, rows)| {
            let flattened = name
                .chars()
                .map(|ch| {
                    if ch.is_control() || ch.is_whitespace() {
                        ' '
                    } else {
                        ch
                    }
                })
                .collect::<String>()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            let mut bounded = flattened.chars().take(MAX_NAME_CHARS).collect::<String>();
            if flattened.chars().count() > MAX_NAME_CHARS {
                bounded.push('…');
            }
            if bounded.is_empty() {
                bounded.push_str("(unnamed)");
            }
            format!("{bounded} {} rows", format_count(*rows))
        })
        .collect::<Vec<_>>()
        .join(", ");
    let omitted = census.tables.len().saturating_sub(MAX_TABLES);
    if omitted > 0 {
        tables.push_str(&format!(", … {omitted} more tables → `cairn:~/db`"));
    }
    let tables = if tables.is_empty() {
        "no tables".to_string()
    } else {
        tables
    };
    let mut details = vec![tables];
    if let Some(last_write) = census.last_write {
        let elapsed = now.saturating_sub(last_write);
        details.push(if elapsed < 60 {
            "last write just now".to_string()
        } else {
            format!(
                "last write {} ago",
                cairn_core::internal::clock::format_elapsed(elapsed)
            )
        });
    }
    format!("- **Store.** `cairn:~/db` — {}.\n\n", details.join(" · "))
}

fn format_count(value: i64) -> String {
    let digits = value.to_string();
    let (sign, digits) = digits
        .strip_prefix('-')
        .map_or(("", digits.as_str()), |rest| ("-", rest));
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + sign.len());
    out.push_str(sign);
    for (index, ch) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

const OWN_OPEN_QUESTIONS_SQL: &str = concat!(
    "SELECT p.uri_segment, p.questions, p.created_at, p.background,
            (SELECT c.until_json FROM ask_conditions c
              WHERE c.ask_kind = 'question' AND c.ask_id = p.id AND c.fired_at IS NULL)
       FROM runs r
       JOIN prompts p ON p.run_id = r.id
       JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
       LEFT JOIN turns pt ON pt.id = p.turn_id
      WHERE r.job_id = ?1 AND ",
    cairn_db::pending_question_sql!(),
    "
      ORDER BY p.created_at DESC, p.id DESC"
);

const OPEN_QUESTIONS_CAP: usize = 10;

pub(super) async fn open_questions_census(
    db: &LocalDb,
    job_id: &str,
    base_uri: &str,
    now: i64,
) -> String {
    let rows: Vec<_> = db
        .query_all(OWN_OPEN_QUESTIONS_SQL, (job_id.to_string(),), |row| {
            Ok((
                row.opt_text(0)?,
                row.text(1)?,
                row.i64(2)?,
                row.i64(3)? != 0,
                row.opt_text(4)?,
            ))
        })
        .await
        .unwrap_or_else(|error| {
            log::warn!("failed to read a thread's open questions for its seed: {error}");
            Vec::new()
        })
        .into_iter()
        .filter_map(|(segment, questions, created_at, background, until)| {
            let Some(uri) = segment.as_deref().and_then(|segment| {
                cairn_core::internal::authorization::prompts::question_uri_under_home(
                    base_uri, segment,
                )
            }) else {
                log::warn!("an open question of thread job {job_id} has no addressable segment");
                return None;
            };
            Some((uri, questions, created_at, background, until))
        })
        .collect();
    if rows.is_empty() {
        return String::new();
    }
    let vocabulary = cairn_core::internal::execution::gates::authoring::gate_vocabulary();
    let mut out = String::from("## Questions awaiting the operator\n\n");
    for (uri, questions, created_at, background, until) in rows.iter().take(OPEN_QUESTIONS_CAP) {
        let first = serde_json::from_str::<Vec<cairn_core::models::question::Question>>(questions)
            .ok()
            .and_then(|questions| questions.into_iter().next())
            .map(|question| question.question)
            .unwrap_or_default();
        let line: String = first.lines().next().unwrap_or_default().trim().to_string();
        let line = match line.char_indices().nth(100) {
            Some((cut, _)) => format!("{}…", &line[..cut]),
            None => line,
        };
        let age =
            cairn_core::internal::clock::format_elapsed(now.saturating_sub(*created_at).max(0));
        out.push_str(&format!("- {uri} · {line} · asked {age} ago"));
        if *background {
            out.push_str(" · non-blocking");
        }
        if let Some(until) = until.as_deref() {
            let clauses = cairn_core::internal::execution::approvals::parse_until(until);
            if !clauses.is_empty() {
                out.push_str(&format!(
                    " · closes when {}",
                    cairn_core::internal::execution::approvals::render_until(&vocabulary, &clauses)
                ));
            }
        }
        out.push('\n');
    }
    if rows.len() > OPEN_QUESTIONS_CAP {
        out.push_str(&format!(
            "- +{} more at cairn:~/questions?state=open\n",
            rows.len() - OPEN_QUESTIONS_CAP
        ));
    }
    out.push('\n');
    out
}
