use std::collections::{HashMap, HashSet};

use cairn_core::internal::resource_support::values::seed_tokens;
use cairn_core::threads::record::ThreadRecord;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_platform::stack::BoxFuture;
use cairn_tenets::{TenetOrigin, TenetStatus, TenetView};

pub(crate) const TENET_FULL_BUDGET_TOKENS: usize = 3_000;

pub(crate) const TENET_AWAITING_BUDGET_TOKENS: usize = 1_500;

pub(crate) const TENET_INDEX_BUDGET_TOKENS: usize = 1_500;

const TENET_INDEX_SENTENCE_CHARS: usize = 160;

const RELATED_MIN_SIMILARITY: f32 = 0.5;

const RECENT_EVIDENCE_BOOST: f32 = 0.05;

pub(crate) struct TenetSelection<'a> {
    pub thread_id: &'a str,
    pub project_id: &'a str,
    pub project_key: &'a str,
    pub own: &'a [TenetView],
    pub vectors: &'a LocalDb,
    pub now: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct RankedTenet {
    pub tenet: TenetView,
    pub own: bool,
}

pub(crate) trait TenetSelector: Send + Sync {
    fn rank<'a>(
        &'a self,
        db: &'a LocalDb,
        input: &'a TenetSelection<'_>,
    ) -> BoxFuture<'a, Vec<RankedTenet>>;
}

pub(crate) struct RecencySelector;

impl TenetSelector for RecencySelector {
    fn rank<'a>(
        &'a self,
        _db: &'a LocalDb,
        input: &'a TenetSelection<'_>,
    ) -> BoxFuture<'a, Vec<RankedTenet>> {
        Box::pin(async move { recency_rank(input.own) })
    }
}

pub(super) fn recency_rank(own: &[TenetView]) -> Vec<RankedTenet> {
    let mut approved: Vec<_> = own
        .iter()
        .filter(|view| view.row.status == TenetStatus::Approved)
        .cloned()
        .collect();
    approved.sort_by_key(|view| {
        (
            std::cmp::Reverse(view.row.answered_at.unwrap_or(0)),
            std::cmp::Reverse(view.row.number),
        )
    });
    approved
        .into_iter()
        .map(|tenet| RankedTenet { tenet, own: true })
        .collect()
}

pub(crate) struct RelevanceSelector;

impl TenetSelector for RelevanceSelector {
    fn rank<'a>(
        &'a self,
        db: &'a LocalDb,
        input: &'a TenetSelection<'_>,
    ) -> BoxFuture<'a, Vec<RankedTenet>> {
        Box::pin(async move {
            match relevance_rank(db, input).await {
                Ok(Some(ranked)) => ranked,
                Ok(None) => RecencySelector.rank(db, input).await,
                Err(error) => {
                    log::warn!("tenet relevance ranking failed; ranking by recency: {error}");
                    RecencySelector.rank(db, input).await
                }
            }
        })
    }
}

async fn relevance_rank(
    db: &LocalDb,
    input: &TenetSelection<'_>,
) -> Result<Option<Vec<RankedTenet>>, String> {
    use cairn_tenets::evidence::vectors::{resource_vector, tenet_vectors_for};

    let open_children = db
        .query_all(
            concat!(
                "SELECT number FROM issues
             WHERE parent_thread_id = ?1 AND status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            params![input.thread_id],
            |row| row.i64(0),
        )
        .await
        .map_err(|error| format!("failed to read open children: {error}"))?;
    let work_uris: Vec<String> = open_children
        .into_iter()
        .map(|number| cairn_uri::build_issue_uri(input.project_key, number as i32))
        .collect();
    let mut work: Vec<(cairn_embeddings::VectorKey, Vec<f32>)> = Vec::new();
    for uri in &work_uris {
        if let Some(stored) = resource_vector(input.vectors, uri)
            .await
            .map_err(|error| format!("failed to read the vector of {uri}: {error}"))?
        {
            work.push(stored);
        }
    }
    if work.is_empty() {
        return Ok(None);
    }

    let approved = cairn_tenets::list(
        db,
        input.project_id,
        &cairn_tenets::TenetFilter {
            statuses: vec![TenetStatus::Approved],
            ..Default::default()
        },
    )
    .await?;
    let candidates: Vec<TenetView> = input
        .own
        .iter()
        .filter(|view| view.row.status == TenetStatus::Approved)
        .cloned()
        .chain(
            approved
                .iter()
                .filter(|view| view.row.proposing_thread_id != input.thread_id)
                .cloned(),
        )
        .collect();

    let mut tenet_vectors: Vec<(cairn_embeddings::VectorKey, HashMap<String, Vec<f32>>)> =
        Vec::new();
    for (key, _) in &work {
        if tenet_vectors.iter().any(|(known, _)| known == key) {
            continue;
        }
        let vectors = tenet_vectors_for(input.vectors, input.project_key, key, &candidates)
            .await
            .map_err(|error| format!("failed to read tenet vectors: {error}"))?;
        tenet_vectors.push((key.clone(), vectors));
    }
    let similarity = |view: &TenetView| -> Option<f32> {
        work.iter()
            .filter_map(|(key, other)| {
                let (_, space) = tenet_vectors.iter().find(|(known, _)| known == key)?;
                let vector = space.get(&view.uri)?;
                (vector.len() == other.len())
                    .then(|| cairn_embeddings::vector::cosine_similarity(vector, other))
            })
            .reduce(f32::max)
    };
    let recent_since = input.now - cairn_tenets::evidence::RECENT_EVIDENCE_SECS;
    let score = |view: &TenetView, raw: f32| -> f32 {
        let recent = view
            .evidence
            .iter()
            .any(|evidence| evidence.evaluated_at >= recent_since);
        raw + if recent { RECENT_EVIDENCE_BOOST } else { 0.0 }
    };
    let best_first = |a: &(f32, TenetView), b: &(f32, TenetView)| {
        b.0.partial_cmp(&a.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.1.row.number.cmp(&b.1.row.number))
    };

    let mut scored_own: Vec<(f32, TenetView)> = Vec::new();
    let mut unscored_own: Vec<TenetView> = Vec::new();
    for view in input
        .own
        .iter()
        .filter(|view| view.row.status == TenetStatus::Approved)
    {
        match similarity(view) {
            Some(raw) => scored_own.push((score(view, raw), view.clone())),
            None => unscored_own.push(view.clone()),
        }
    }
    scored_own.sort_by(best_first);

    let mut related: Vec<(f32, TenetView)> = approved
        .into_iter()
        .filter(|view| view.row.proposing_thread_id != input.thread_id)
        .filter_map(|view| {
            let raw = similarity(&view)?;
            (raw >= RELATED_MIN_SIMILARITY).then(|| (score(&view, raw), view))
        })
        .collect();
    related.sort_by(best_first);

    let mut ranked: Vec<RankedTenet> = scored_own
        .into_iter()
        .map(|(_, tenet)| RankedTenet { tenet, own: true })
        .collect();
    ranked.extend(recency_rank(&unscored_own));
    ranked.extend(
        related
            .into_iter()
            .map(|(_, tenet)| RankedTenet { tenet, own: false }),
    );
    Ok(Some(ranked))
}

pub(crate) fn default_tenet_selector() -> &'static dyn TenetSelector {
    &RelevanceSelector
}

#[derive(Default)]
pub(super) struct RenderedTenets {
    pub(super) awaiting: String,
    pub(super) full: String,
    pub(super) related: String,
    pub(super) index: String,
}

impl RenderedTenets {
    pub(super) fn is_empty(&self) -> bool {
        self.awaiting.is_empty()
            && self.full.is_empty()
            && self.related.is_empty()
            && self.index.is_empty()
    }
}

fn bounded_section(
    heading: &str,
    lines: impl Iterator<Item = String>,
    total: usize,
    budget: usize,
    overflow: impl Fn(usize) -> String,
) -> String {
    let reserve = overflow(total);
    let mut body = String::new();
    let mut shown = 0;
    for line in lines {
        let candidate = format!("{body}{line}");
        if seed_tokens(&format!("{heading}{candidate}{reserve}")) > budget {
            break;
        }
        body = candidate;
        shown += 1;
    }
    format!("{heading}{body}{}", overflow(total - shown))
}

pub(super) fn render_tenets(projection: &ThreadRecord, ranked: &[RankedTenet]) -> RenderedTenets {
    let mut out = RenderedTenets::default();
    let tenets = cairn_uri::build_project_tenets_uri(&projection.project_key);
    let thread = &projection.thread_name;

    let visible: Vec<&TenetView> = projection
        .tenets
        .iter()
        .filter(|view| {
            !matches!(
                view.row.status,
                TenetStatus::Withdrawn | TenetStatus::Retired
            )
        })
        .collect();
    let mut awaiting: Vec<&TenetView> = visible
        .iter()
        .copied()
        .filter(|view| view.row.status == TenetStatus::Proposed || view.rewording.is_some())
        .collect();
    awaiting.sort_by_key(|view| view.row.number);
    if !awaiting.is_empty() {
        out.awaiting = bounded_section(
            "\n### Awaiting verdict\n\n",
            awaiting.iter().map(|view| render_awaiting_tenet(view)),
            awaiting.len(),
            TENET_AWAITING_BUDGET_TOKENS,
            |hidden| {
                if hidden == 0 {
                    String::new()
                } else {
                    format!(
                        "_{hidden} more awaiting a verdict → `{tenets}?status=proposed&thread={thread}`_\n"
                    )
                }
            },
        );
    }

    let mut full = String::new();
    let mut shown: HashSet<i64> = HashSet::new();
    for ranked in ranked.iter().filter(|ranked| ranked.own) {
        let view = &ranked.tenet;
        if view.row.status != TenetStatus::Approved || shown.contains(&view.row.number) {
            continue;
        }
        let candidate = format!("{full}{}", render_full_tenet(view));
        if seed_tokens(&candidate) <= TENET_FULL_BUDGET_TOKENS {
            full = candidate;
            shown.insert(view.row.number);
        }
    }
    let mut related = String::new();
    for ranked in ranked.iter().filter(|ranked| !ranked.own) {
        let view = &ranked.tenet;
        if view.row.status != TenetStatus::Approved {
            continue;
        }
        let candidate = format!("{related}{}", render_related_tenet(view));
        if seed_tokens(&format!("{full}{candidate}")) <= TENET_FULL_BUDGET_TOKENS {
            related = candidate;
        }
    }
    if !full.is_empty() {
        out.full = format!("\n### Approved\n\n{full}");
    }
    if !related.is_empty() {
        out.related = format!("\n### Related tenets from other threads\n\n{related}");
    }

    if !visible.is_empty() {
        let mut index: Vec<&TenetView> = visible
            .iter()
            .copied()
            .filter(|view| {
                view.row.status != TenetStatus::Proposed && !shown.contains(&view.row.number)
            })
            .collect();
        index.sort_by_key(|view| std::cmp::Reverse(view.row.number));
        if !index.is_empty() {
            out.index = bounded_section(
                "\n### Tenet index\n\n",
                index.iter().map(|view| render_index_tenet(view)),
                index.len(),
                TENET_INDEX_BUDGET_TOKENS,
                |hidden| {
                    if hidden == 0 {
                        String::new()
                    } else {
                        format!("_{hidden} older not listed → `{tenets}?thread={thread}`_\n")
                    }
                },
            );
        }

        out.index.push_str(&format!(
            "\nFull text: {tenets}/<n> · all of this thread's: {tenets}?thread={thread}\n"
        ));
    }
    out
}

fn tenet_date(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|date| date.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| at.to_string())
}

fn render_awaiting_tenet(view: &TenetView) -> String {
    if let Some(rewording) = view
        .rewording
        .as_ref()
        .filter(|_| view.row.status != TenetStatus::Proposed)
    {
        return format!(
            "- **#{}** {} (proposed {}) — {}\n",
            view.row.number,
            if rewording.proposed_retire {
                "retirement"
            } else {
                "rewording"
            },
            tenet_date(rewording.at),
            rewording.statement
        );
    }
    format!(
        "- **#{}** (proposed {}) — {}\n",
        view.row.number,
        tenet_date(view.row.created_at),
        view.row.statement
    )
}

fn render_full_tenet(view: &TenetView) -> String {
    render_tenet_entry(view, None)
}

fn render_related_tenet(view: &TenetView) -> String {
    render_tenet_entry(view, Some(&view.proposing_thread))
}

fn render_tenet_entry(view: &TenetView, from_thread: Option<&str>) -> String {
    let row = &view.row;
    let from = from_thread
        .map(|thread| format!("{thread}, "))
        .unwrap_or_default();
    let mut entry = format!(
        "- **#{}** ({from}approved by {}, {}) — {}\n",
        row.number,
        view.answerer_label.as_deref().unwrap_or("the operator"),
        tenet_date(row.answered_at.unwrap_or(row.updated_at)),
        row.statement
    );
    if let Some(rationale) = &row.rationale {
        entry.push_str(&format!("  rationale: {rationale}\n"));
    }
    if let Some(comment) = &row.comment {
        entry.push_str(&format!("  comment: {comment}\n"));
    }
    if !row.supersedes.is_empty() {
        let previous: Vec<String> = row.supersedes.iter().map(|n| format!("#{n}")).collect();
        entry.push_str(&format!("  supersedes {}\n", previous.join(", ")));
    }
    if row.origin == TenetOrigin::MigratedRuling {
        if let Some(slug) = &row.slug {
            entry.push_str(&format!("  slug: `{slug}`\n"));
        }
    }
    if !view.evidence.is_empty() {
        let references = view
            .evidence
            .iter()
            .take(3)
            .map(|evidence| {
                format!(
                    "{} {} ({:.2}, {}{})",
                    evidence.sign,
                    evidence.source_uri,
                    evidence.confidence,
                    cairn_tenets::evidence::utc_date(evidence.evaluated_at, "%m-%d"),
                    if evidence.dismissal.is_some() {
                        ", dismissed"
                    } else {
                        ""
                    }
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        entry.push_str(&format!("  evidence: {references}\n"));
    }
    entry
}

fn render_index_tenet(view: &TenetView) -> String {
    let row = &view.row;
    let mut line = format!(
        "- #{} · {} · {}",
        row.number,
        row.status.as_str(),
        tenet_first_sentence(&row.statement, TENET_INDEX_SENTENCE_CHARS)
    );
    if let Some(slug) = &row.slug {
        line.push_str(&format!(" [{slug}]"));
    }
    line.push('\n');
    line
}

pub(super) fn tenet_first_sentence(text: &str, max: usize) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let end = collapsed
        .char_indices()
        .find(|(index, ch)| {
            matches!(ch, '.' | '!' | '?')
                && collapsed[index + ch.len_utf8()..]
                    .chars()
                    .next()
                    .is_none_or(char::is_whitespace)
        })
        .map(|(index, ch)| index + ch.len_utf8())
        .unwrap_or(collapsed.len());
    let sentence = collapsed[..end].trim();
    if sentence.chars().count() <= max {
        return sentence.to_string();
    }
    let truncated: String = sentence.chars().take(max.saturating_sub(1)).collect();
    format!("{}…", truncated.trim_end())
}
