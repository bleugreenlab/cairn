use cairn_core::internal::resource_support::values::seed_tokens;
use cairn_core::threads::compaction::RecordSections;
use cairn_core::threads::record::{HeadlineRow, Intent, JournalRow, ThreadRecord};
use cairn_core_base::storage::LocalDb;

use super::tenets::{default_tenet_selector, render_tenets, RankedTenet, TenetSelection};
use crate::db_rows::RowPointers;

const INTENT_MISSING_NOTICE: &str = "_No intent written. Patch `cairn:~/db/intent/1` with `current_intent` (where this thread is going) and `working` (what is in motion); it is the one section a rebuilt session cannot regenerate. See cairn://skills/thread-db._";

const JOURNAL_EMPTY_NOTICE: &str = "_The journal is empty. Append what this thread decides, learns and watches to `cairn:~/db/journal`; see cairn://skills/thread-db._";

const JOURNAL_OPEN_URI: &str = "cairn:~/db?sql=SELECT * FROM journal WHERE resolved_at IS NULL AND kind IN ('watch','question','queue') ORDER BY id DESC";

const JOURNAL_FULL_LINE: &str = "Full journal: `cairn:~/db/journal?order=-id`\n";

const HEADLINES_EMPTY_NOTICE: &str = "_No live headlines. When something happens that an operator away for eight hours should know, append one line with its link to `cairn:~/db/headlines`; see cairn://skills/thread-db._";

const HEADLINES_LIVE_URI: &str = "cairn:~/db?sql=SELECT * FROM headlines WHERE until > strftime('%Y-%m-%dT%H:%M:%SZ','now') ORDER BY id DESC";

const HEADLINE_EXPIRY_NOTICE_SECS: i64 = 24 * 3600;

pub(crate) const JOURNAL_BUDGET_TOKENS: usize = 2_000;

const JOURNAL_NOTE_CHARS: usize = 400;

pub(super) const POINTER_SCAN_BYTES: usize = 64 * 1024;

pub(super) async fn render_record(db: &LocalDb, job_id: &str, now: i64) -> RenderedRecord {
    match cairn_core::threads::record::load(db, job_id).await {
        Ok(record) => {
            let ranked = default_tenet_selector()
                .rank(
                    db,
                    &TenetSelection {
                        thread_id: &record.thread_id,
                        project_id: &record.project_id,
                        project_key: &record.project_key,
                        own: &record.tenets,
                        vectors: cairn_tenets::evidence::vectors::vector_db(db),
                        now,
                    },
                )
                .await;
            render_thread_record(&record, &ranked)
        }
        Err(error) => {
            log::warn!("thread record could not be read for job {job_id}: {error}");
            let text = format!(
                "## Intent\n\n_This thread's record could not be read ({error}). Its intent is at `cairn:~/db/intent/1` and its journal at `cairn:~/db/journal`._\n"
            );
            RenderedRecord {
                sections: RecordSections {
                    intent: text.len() as i64,
                    ..RecordSections::default()
                },
                text,
                pointers: RecordPointers::default(),
            }
        }
    }
}

pub(crate) struct RenderedRecord {
    pub text: String,
    pub sections: RecordSections,
    pub(super) pointers: RecordPointers,
}

#[derive(Default)]
pub(super) struct RecordPointers {
    pub(super) found: RowPointers,
    pub(super) tracked: usize,
}

fn record_pointers(record: &ThreadRecord, shown: &[&JournalRow]) -> RecordPointers {
    let mut found = RowPointers::scanning_at_most(POINTER_SCAN_BYTES);
    found.collect(&record.intent.current_intent, None);
    found.collect(&record.intent.working, None);
    let tracked = found.spellings.len();
    let mut newest_first = shown.to_vec();
    newest_first.sort_unstable_by_key(|row| std::cmp::Reverse(row.id));
    for row in newest_first {
        found.collect_refs(&row.refs);
        let (note, clipped) = visible_note(row);
        let whole = if clipped {
            note.rsplit_once(' ').map_or("", |(whole, _)| whole)
        } else {
            &note
        };
        found.collect(whole, None);
    }
    for row in &record.headlines {
        found.collect_refs(std::slice::from_ref(&row.link));
        found.collect(&row.line, None);
    }
    RecordPointers { found, tracked }
}

pub(crate) fn render_thread_record(
    record: &ThreadRecord,
    ranked: &[RankedTenet],
) -> RenderedRecord {
    let intent = format!("## Intent\n\n{}", render_intent(&record.intent));
    let (journal, shown) = render_journal(record);
    let pointers = record_pointers(record, &shown);
    let journal = format!("\n## Journal\n\n{journal}");
    let headlines = format!("\n## Headlines\n\n{}", render_headlines(record));
    let mut tenets = render_tenets(record, ranked);
    if !tenets.is_empty() {
        let first = [
            &mut tenets.awaiting,
            &mut tenets.full,
            &mut tenets.related,
            &mut tenets.index,
        ]
        .into_iter()
        .find(|section| !section.is_empty());
        if let Some(first) = first {
            first.insert_str(0, "\n## Tenets\n");
        }
    }
    let sections = RecordSections {
        intent: intent.len() as i64,
        journal: journal.len() as i64,
        headlines: headlines.len() as i64,
        tenets_awaiting: tenets.awaiting.len() as i64,
        tenets_full: tenets.full.len() as i64,
        tenets_related: tenets.related.len() as i64,
        tenets_index: tenets.index.len() as i64,
    };
    RenderedRecord {
        text: format!(
            "{intent}{journal}{headlines}{}{}{}{}",
            tenets.awaiting, tenets.full, tenets.related, tenets.index
        ),
        sections,
        pointers,
    }
}

pub(super) fn render_intent(intent: &Intent) -> String {
    let mut out = String::new();
    match intent.current_intent.trim() {
        "" => out.push_str(INTENT_MISSING_NOTICE),
        current => out.push_str(current),
    }
    out.push('\n');
    let working = intent.working.trim();
    if !working.is_empty() {
        out.push_str("\n### Working (volatile)\n\n");
        out.push_str(working);
        out.push('\n');
    }
    out
}

pub(super) fn render_journal(record: &ThreadRecord) -> (String, Vec<&JournalRow>) {
    if record.open_total == 0 && record.journal_recent.is_empty() {
        return (format!("{JOURNAL_EMPTY_NOTICE}\n"), Vec::new());
    }
    let pointer = |hidden: usize| {
        if hidden == 0 {
            String::new()
        } else {
            format!("_{hidden} more open → `{JOURNAL_OPEN_URI}`_\n")
        }
    };
    let reserve = format!("{}\n{JOURNAL_FULL_LINE}", pointer(record.open_total));
    let fits = |lines: &str| seed_tokens(&format!("{lines}{reserve}")) <= JOURNAL_BUDGET_TOKENS;

    let mut open = String::new();
    let mut shown = Vec::new();
    for row in &record.journal_open {
        let candidate = format!("{open}{}", journal_line(row));
        if !fits(&candidate) {
            break;
        }
        open = candidate;
        shown.push(row);
    }
    let hidden = record.open_total.saturating_sub(shown.len());
    let mut recent = String::new();
    for row in &record.journal_recent {
        let candidate = format!("{recent}{}", journal_line(row));
        if fits(&format!("{open}{candidate}")) {
            recent = candidate;
            shown.push(row);
        }
    }
    let text = format!("{open}{}{recent}\n{JOURNAL_FULL_LINE}", pointer(hidden));
    (text, shown)
}

fn visible_note(row: &JournalRow) -> (String, bool) {
    let collapsed = row.note.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() > JOURNAL_NOTE_CHARS {
        let cut: String = collapsed.chars().take(JOURNAL_NOTE_CHARS).collect();
        (cut.trim_end().to_owned(), true)
    } else {
        (collapsed, false)
    }
}

pub(super) fn journal_line(row: &JournalRow) -> String {
    let (mut note, clipped) = visible_note(row);
    if clipped {
        note.push_str(&format!("… (full: cairn:~/db/journal/{})", row.id));
    }
    let date = row.ts.get(..10).unwrap_or(&row.ts);
    let mut line = format!("- **{}** #{} · {date} — {note}", row.kind, row.id);
    if !row.refs.is_empty() {
        line.push_str(&format!(" (refs: {})", row.refs.join(", ")));
    }
    line.push('\n');
    line
}

fn render_headlines(record: &ThreadRecord) -> String {
    let reader = &record.headline_reader;
    let read_through = format!("{}\n", reader.read_through_line(record.read_at));
    if record.headlines.is_empty() && record.headlines_live == 0 {
        let mut out = format!("{HEADLINES_EMPTY_NOTICE}\n");
        if reader.cursor.is_some() {
            out.push_str(&read_through);
        }
        return out;
    }
    let mut out = read_through;
    out.extend(
        record
            .headlines
            .iter()
            .map(|row| headline_line(row, reader)),
    );
    let hidden = record.headlines_live.saturating_sub(record.headlines.len());
    if hidden > 0 {
        out.push_str(&format!("_{hidden} more live → `{HEADLINES_LIVE_URI}`_\n"));
    }
    out
}

fn headline_line(
    row: &HeadlineRow,
    reader: &cairn_core::threads::headlines::ReaderCursor,
) -> String {
    let text = row.line.split_whitespace().collect::<Vec<_>>().join(" ");
    let mark = if reader.has_seen(row.id) {
        "seen"
    } else {
        "new"
    };
    let mut line = format!("- #{} · {mark} — {text} ({})", row.id, row.link);
    if row.seconds_left <= HEADLINE_EXPIRY_NOTICE_SECS {
        let hours = ((row.seconds_left + 3599) / 3600).max(1);
        line.push_str(&format!(" · expires in {hours}h"));
    }
    line.push('\n');
    line
}
