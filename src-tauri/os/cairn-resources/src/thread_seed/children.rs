pub(super) mod load;

use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core::internal::resource_support::values::seed_tokens;
use cairn_core_base::storage::LocalDb;

use super::chapters::one_line;
use super::recent::largest_fitting;
use crate::common::job_status_icon;
use load::load_children;

const CHILDREN_NOTICE: &str = "_Read from live state as this seed was composed — not authored, not inherited. Trust it over anything your intent or journal says about where a child stands, and re-read a child only when you need detail this line does not carry._";

const CHILDREN_COLLAPSED_NOTICE: &str = "_Live state at composition, one line per child; an open child's detail is at its URI. This seed exceeded its budget, so it carries addresses where it would otherwise carry detail._";

const NO_CHILDREN_NOTICE: &str = "_This thread has no children._\n\n";
pub(super) const CENSUS_TERMINAL_CHILDREN: usize = 30;

pub(super) fn collapsed_census(
    children: &[ChildStatus],
    thread_uri: &str,
    budget: usize,
) -> String {
    let (mut open, mut terminal): (Vec<_>, Vec<_>) =
        children.iter().partition(|child| child.is_open());
    most_recently_active_first(&mut open);
    terminal.sort_by_key(|child| std::cmp::Reverse(child.resolved_at.unwrap_or(0)));
    let lines: Vec<String> = open
        .into_iter()
        .chain(terminal)
        .map(ChildStatus::census_line)
        .collect();

    let best = largest_fitting(0, lines.len(), |take| {
        seed_tokens(&render_collapsed_census(&lines, take, thread_uri)) <= budget
    });
    render_collapsed_census(&lines, best, thread_uri)
}

fn render_collapsed_census(lines: &[String], take: usize, thread_uri: &str) -> String {
    let mut out = String::from("## Children\n\n");
    out.push_str(CHILDREN_COLLAPSED_NOTICE);
    out.push_str("\n\n");
    if lines.is_empty() {
        out.push_str(NO_CHILDREN_NOTICE);
        return out;
    }
    for line in lines.iter().take(take) {
        out.push_str(line);
    }
    if take < lines.len() {
        out.push_str(&format!(
            "- _… and {} more children → `{thread_uri}?children=all`._\n",
            lines.len() - take
        ));
    }
    out.push('\n');
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ChildStatus {
    pub(super) uri: String,
    pub(super) title: String,
    pub(super) status: String,
    pub(super) child_progress: Option<String>,
    pub(super) nodes: Vec<(String, String)>,
    pub(super) failures: Vec<String>,
    pub(super) pr: Option<(i64, String)>,
    pub(super) open_merge_requests: Vec<String>,
    pub(super) armed_merges: Vec<String>,
    pub(super) checks: Vec<(String, cairn_checks::verdict::VerdictState)>,
    pub(super) unanswered_questions: i64,
    pub(super) last_activity_at: Option<i64>,
    pub(super) resolved_at: Option<i64>,
    pub(super) done_report: Option<String>,
    pub(super) held: Vec<String>,
    pub(super) wont_start: Vec<String>,
    pub(super) approvals: Vec<CensusApproval>,
    pub(super) missing_outputs: Vec<CensusMissingOutput>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CensusMissingOutput {
    node: String,
    what: String,
    since: i64,
    unhanded: bool,
}

impl CensusMissingOutput {
    fn facet(&self, now: i64) -> String {
        let age =
            cairn_core::internal::clock::format_elapsed(now.saturating_sub(self.since).max(0));
        if self.unhanded {
            return format!("idle without handoff: no {} · {age}", self.what);
        }
        format!("no {} · {age}", self.what)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CensusApproval {
    pub(super) node: String,
    pub(super) what: String,
    pub(super) approver: Option<String>,
    pub(super) artifact_uri: String,
    pub(super) pending_since: i64,
    pub(super) deferred_until: Option<String>,
}

impl CensusApproval {
    fn who(&self) -> &str {
        self.approver.as_deref().unwrap_or("you")
    }

    fn is_deferred(&self) -> bool {
        self.deferred_until.is_some()
    }

    fn facet(&self, now: i64) -> String {
        let waited = now.saturating_sub(self.pending_since).max(0);
        let age = cairn_core::internal::clock::format_elapsed(waited);
        if let Some(until) = &self.deferred_until {
            return format!("{} deferred until {until} · {age}", self.what);
        }
        let stale = if waited > cairn_core::internal::execution::approvals::STALE_AFTER_SECS {
            " · stale"
        } else {
            ""
        };
        format!("{} awaiting {} · {age}{stale}", self.what, self.who())
    }
}

const TERMINAL_ISSUE_STATUSES: [&str; 4] = ["merged", "closed", "done", "failed"];

impl ChildStatus {
    pub(super) fn is_open(&self) -> bool {
        !TERMINAL_ISSUE_STATUSES.contains(&self.status.as_str())
            || (self.status == "failed" && !self.held.is_empty())
    }

    fn is_resolved(&self) -> bool {
        matches!(self.status.as_str(), "merged" | "closed" | "done")
    }

    pub(super) fn census_line(&self) -> String {
        let held = if self.held.is_empty() { "" } else { " · held" };
        let approval_marker =
            if let Some(approval) = self.approvals.iter().find(|a| !a.is_deferred()) {
                format!(" · awaiting {}", approval.who())
            } else if let Some(until) = self
                .approvals
                .first()
                .and_then(|a| a.deferred_until.as_deref())
            {
                format!(" · deferred until {until}")
            } else {
                String::new()
            };
        let blocked = self
            .missing_outputs
            .first()
            .map(|missing| {
                if missing.unhanded {
                    format!(" · idle without handoff: no {}", missing.what)
                } else {
                    format!(" · blocked: no {}", missing.what)
                }
            })
            .unwrap_or_default();
        let failure = if self.failures.is_empty() {
            String::new()
        } else {
            format!(" · {}", self.failures.join(" · "))
        };
        let report = self
            .done_report
            .as_deref()
            .map(|title| format!(" · report: {}", one_line(title)))
            .unwrap_or_default();
        let progress = self
            .child_progress
            .as_deref()
            .map(|progress| format!(" · children: {progress}"))
            .unwrap_or_default();
        format!(
            "- `{}` **{}**{held}{approval_marker}{blocked} · {}{progress}{report}{failure}\n",
            self.uri,
            self.status,
            one_line(&self.title)
        )
    }

    pub(super) fn detail_line(&self, now: i64) -> String {
        let mut facets: Vec<String> = Vec::new();
        if !self.nodes.is_empty() {
            facets.push(
                self.nodes
                    .iter()
                    .map(|(name, status)| {
                        let icon = if self.approvals.iter().any(|a| a.node == *name) {
                            "⏸"
                        } else if status == "not_launched" {
                            "○ not launched"
                        } else {
                            job_status_icon(status)
                        };
                        format!("{name} {icon}")
                    })
                    .collect::<Vec<_>>()
                    .join(" "),
            );
        }
        if let Some((number, status)) = &self.pr {
            facets.push(format!("PR #{number} {status}"));
        }
        facets.extend(self.armed_merges.iter().cloned());
        if let Some(checks) = self.check_summary() {
            facets.push(checks);
        }
        for approval in &self.approvals {
            facets.push(approval.facet(now));
        }
        for missing in &self.missing_outputs {
            facets.push(missing.facet(now));
        }
        match self.unanswered_questions {
            0 => {}
            1 => facets.push("1 unanswered question".to_string()),
            count => facets.push(format!("{count} unanswered questions")),
        }
        if let Some(at) = self.last_activity_at {
            let elapsed = now.saturating_sub(at);
            facets.push(match elapsed >= 60 {
                true => format!(
                    "active {} ago",
                    cairn_core::internal::clock::format_elapsed(elapsed)
                ),
                false => "active just now".to_string(),
            });
        }
        facets.join(" · ")
    }

    pub(super) fn check_summary(&self) -> Option<String> {
        if self.checks.is_empty() {
            return None;
        }
        use cairn_checks::verdict::VerdictState;
        let named = |state: VerdictState| -> Vec<&str> {
            self.checks
                .iter()
                .filter(|(_, verdict)| *verdict == state)
                .map(|(name, _)| name.as_str())
                .collect()
        };
        let (unverified, failing) = (named(VerdictState::Unverified), named(VerdictState::Failed));
        let mut summary = format!(
            "checks {}✓",
            self.checks.len() - unverified.len() - failing.len()
        );
        for (names, mark) in [(unverified, "⚠"), (failing, "✗")] {
            if !names.is_empty() {
                summary.push_str(&format!(" {}{mark} ({})", names.len(), names.join(", ")));
            }
        }
        Some(summary)
    }
}

pub(super) fn render_children(children: &[ChildStatus], now: i64) -> String {
    let mut out = String::from("## Children\n\n");
    out.push_str(CHILDREN_NOTICE);
    out.push_str("\n\n");
    if children.is_empty() {
        out.push_str(NO_CHILDREN_NOTICE);
        return out;
    }

    let (mut open, mut terminal): (Vec<_>, Vec<_>) =
        children.iter().partition(|child| child.is_open());
    most_recently_active_first(&mut open);
    terminal.sort_by_key(|child| std::cmp::Reverse(child.resolved_at.unwrap_or(0)));

    for child in open
        .into_iter()
        .chain(terminal.iter().take(CENSUS_TERMINAL_CHILDREN).copied())
    {
        out.push_str(&census_entry(child, now, child.is_open()));
    }
    if terminal.len() > CENSUS_TERMINAL_CHILDREN {
        out.push_str(&format!(
            "- _… and {} earlier resolved children. Their work is summarized in the eras above and listed at `cairn:~/eras`._\n",
            terminal.len() - CENSUS_TERMINAL_CHILDREN
        ));
    }
    out.push('\n');
    out
}

fn census_entry(child: &ChildStatus, now: i64, detail: bool) -> String {
    let mut out = child.census_line();
    if !detail {
        return out;
    }
    let facets = child.detail_line(now);
    if !facets.is_empty() {
        out.push_str(&format!("  {facets}\n"));
    }
    for approval in child
        .approvals
        .iter()
        .filter(|a| a.approver.is_none() && !a.is_deferred())
    {
        out.push_str(&format!("  confirm {}\n", approval.artifact_uri));
    }
    for line in child.held.iter().chain(&child.wont_start) {
        out.push_str(&format!("  {line}\n"));
    }
    out
}

fn most_recently_active_first(children: &mut [&ChildStatus]) {
    children.sort_by_key(|child| std::cmp::Reverse(child.last_activity_at));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ChildSelection {
    #[default]
    Live,
    Resolved,
    All,
}

impl ChildSelection {
    pub(crate) fn from_query(value: Option<&str>) -> Result<Self, String> {
        match value {
            None | Some("live") => Ok(Self::Live),
            Some("resolved") => Ok(Self::Resolved),
            Some("all") => Ok(Self::All),
            Some(other) => Err(format!(
                "Unsupported value for a thread read's `children` key: '{other}'. Use live (the default), resolved, or all."
            )),
        }
    }

    pub(crate) fn issue_predicate(self) -> &'static str {
        match self {
            Self::Live => concat!(
                "i.status NOT IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            Self::Resolved => concat!(
                "i.status IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")"
            ),
            Self::All => "1 = 1",
        }
    }
}

pub(crate) async fn render_root_children(
    db: &LocalDb,
    thread_id: &str,
    thread_uri: &str,
    selection: ChildSelection,
    observer: &WorkObserver,
    now: i64,
) -> String {
    match load_children(db, Some(thread_id), observer).await {
        Ok(children) => render_root_census(&children, thread_uri, selection, now),
        Err(error) => format!("\n## Children\n\nChildren unknown: {error}\n"),
    }
}

fn render_root_census(
    children: &[ChildStatus],
    thread_uri: &str,
    selection: ChildSelection,
    now: i64,
) -> String {
    let mut out = String::from("\n## Children\n\n");
    if children.is_empty() {
        out.push_str("None.\n");
        return out;
    }
    let (mut live, mut resolved): (Vec<_>, Vec<_>) =
        children.iter().partition(|child| !child.is_resolved());
    most_recently_active_first(&mut live);
    resolved.sort_by_key(|child| std::cmp::Reverse(child.resolved_at.unwrap_or(0)));

    if selection == ChildSelection::Resolved {
        out.push_str(&format!(
            "_Resolved children (merged, closed or done), most recently resolved first. Live ones: `{thread_uri}`._\n\n"
        ));
    } else {
        if live.is_empty() {
            out.push_str("No live children.\n");
        }
        for child in &live {
            out.push_str(&census_entry(child, now, true));
        }
    }
    match selection {
        ChildSelection::Live => {
            if !resolved.is_empty() {
                let noun = if resolved.len() == 1 {
                    "child"
                } else {
                    "children"
                };
                out.push_str(&format!(
                    "\n_{} resolved {noun} (merged, closed or done) → `{thread_uri}?children=resolved`; every child → `{thread_uri}?children=all`._\n",
                    resolved.len()
                ));
            }
        }
        ChildSelection::Resolved | ChildSelection::All => {
            if resolved.is_empty() {
                out.push_str("No resolved children.\n");
            }
            for child in &resolved {
                out.push_str(&child.census_line());
            }
        }
    }
    out
}
