//! Bouts: the unit in which the main cadence tells a thread what changed.
//!
//! A **bout** is every lane armed for one main tip whose `notify` thread is the
//! same, on every platform and host the cadence runs it on. A pass's first lane
//! offer opens the thread's bout ([`Bouts::armed`]). A newer tip offered while
//! the bout is open joins it, as a busy lane takes the newer tip as its one
//! queued successor, so a bout superseded mid-way rolls into the next tip's and
//! covers both tips' merges. Each lane's report is recorded into the bout as one
//! [`BoutRow`] instead of being posted on its own, and the thread is told the
//! whole bout in one message ([`Bouts::due`]) when it settles: no lane of it is
//! still armed (its slot released after a verdict, a death, a no-verdict, a
//! cancel, a deferral or coverage) and no arm is resolving a newer tip. A bout
//! whose lanes never settle is told at [`BOUT_CAP_MS`] after its first row, and
//! the lanes still running carry into the next bout.
//!
//! The message is what changed: per changed lane its moves, deaths and
//! no-verdicts with their one-line cause, each test identity once with the
//! hosts that reported it, the merges the bout covers once, and the unchanged
//! lanes counted rather than listed. A bout that changed nothing is told
//! passively. Incident filing is not batched: its note posts as the lane
//! reports, and that lane's row is then listed without waking the thread again.
//!
//! The heartbeat is a pass like any other, so it is a bout too. A lane it finds
//! answered by a row older than [`super::HEARTBEAT`] is recorded as
//! [`Outcome::Quiet`]: counted on one line with its covering row, never news.
//! A heartbeat whose every lane is quiet is therefore one passive message, the
//! cadence saying it is alive. A lane the heartbeat cannot run while main holds
//! landings no complete row covers is an overdue non-verdict, which is news.
//!
//! A fact about the tree alone ([`Fact::of_the_tree`]: a removed test, a newly
//! green one, a first-observed green) is one fact however many hosts see it. It
//! is remembered with the merges its row covered, and a later bout's row whose
//! merges overlap does not report it again. A red is never such a fact: a test
//! red on one platform says nothing about another.
//!
//! Bouts live in memory beside the rest of [`super::CadenceSlots`]. A bout
//! still open when the runner stops is not told; its rows are recorded, and
//! every incident they owed was filed as each lane reported.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::{render_bracket, short_commit, Bracket, BracketMerge, LaneKey, MAX_IDS_PER_GROUP};

/// How long after its first row a bout that has not settled is told anyway.
///
/// The slowest routine lane is a whole-suite Linux `rust-tests` run of about 27
/// minutes, and a lane may yield up to [`super::MAIN_CADENCE_YIELD_MS`] to
/// branch work before it starts. Lanes start together after a merge, so the
/// first row (a typecheck, a minute or two in) leads the slowest by about half
/// an hour; 45 minutes leaves room for placement without telling a routine
/// bout early. Under merges landing faster than the slowest lane, a bout never
/// settles, and the cap bounds the thread at one message per 45 minutes while
/// keeping a red's report within the hour of its row.
pub(super) const BOUT_CAP_MS: i64 = 45 * 60 * 1000;

/// How long a told fact about the tree is remembered against later bouts. A
/// host whose previous row predates a merge by more than a day reports it
/// again, which is rare and harmless.
const REMEMBERED_MS: i64 = 24 * 60 * 60 * 1000;

/// The push key prefix of a passive bout. One key per thread, so the attention
/// queue's same-key supersession keeps at most one unread passive bout for it.
pub(super) const BOUT_KEY: &str = "main-cadence-bout:";

/// One test identity's move between a row and its predecessor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum Fact {
    NewlyRed,
    FirstRed,
    AuditNewlyRed,
    NewlySkipped,
    Removed,
    NewlyGreen,
    AuditNewlyGreen,
    FirstGreen,
}

impl Fact {
    fn label(self) -> &'static str {
        match self {
            Fact::NewlyRed => "newly red",
            Fact::FirstRed => "first-observed red",
            Fact::AuditNewlyRed => "plan-audit finding newly gating",
            Fact::NewlySkipped => "newly skipped",
            Fact::Removed => "removed",
            Fact::NewlyGreen => "newly green",
            Fact::AuditNewlyGreen => "plan-audit finding cleared",
            Fact::FirstGreen => "first-observed green",
        }
    }

    /// Whether one host's report of the fact for a merge speaks for every
    /// host: the test left the tree, or passes in it. A red does not, nor does
    /// a skip, which a platform's own configuration can decide.
    pub(super) fn of_the_tree(self) -> bool {
        matches!(self, Fact::Removed | Fact::NewlyGreen | Fact::FirstGreen)
    }

    /// Whether the fact moves its row. A first-observed green only says a test
    /// is new; a rename's move is the removal it pairs with.
    fn moves(self) -> bool {
        self != Fact::FirstGreen
    }
}

/// What a complete row moved since its predecessor: see `row_movement`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Movement {
    /// Moves that are not one test's: a baseline, a first row on its host, an
    /// exit lane's verdict move, failures its host explains, an audit state.
    pub(super) moves: Vec<String>,
    /// Each moved test or plan-audit finding, by identity.
    pub(super) tests: Vec<(Fact, String)>,
}

impl Movement {
    /// Whether the row moved anything: the one decision both a lane's standing
    /// and its bout read.
    pub(super) fn moved(&self) -> bool {
        !self.moves.is_empty() || self.tests.iter().any(|(fact, _)| fact.moves())
    }

    fn summary(&self) -> Vec<String> {
        let mut counts: BTreeMap<Fact, usize> = BTreeMap::new();
        for (fact, _) in &self.tests {
            *counts.entry(*fact).or_default() += 1;
        }
        self.moves
            .iter()
            .cloned()
            .chain(
                counts
                    .into_iter()
                    .map(|(fact, count)| format!("{count} {}", fact.label())),
            )
            .collect()
    }
}

/// What one report contributes to its bout.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    /// A complete row: its verdict, what it moved, and whether it is the first
    /// complete row after a non-verdict the lane announced.
    Row {
        green: bool,
        movement: Movement,
        recovered: bool,
    },
    /// An attempt without a verdict, as one line, and whether it is news
    /// (`false` when it repeats the non-verdict the lane already announced).
    Unobserved { line: String, news: bool },
    /// A heartbeat found the lane answered by its covering row (the report's
    /// observation), which is older than the heartbeat, and no merge since has
    /// changed its inputs. Never news.
    Quiet,
}

/// One lane report as its bout holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct BoutRow {
    pub(super) lane: LaneKey,
    pub(super) host: Option<String>,
    pub(super) commit: Option<String>,
    /// The row's citation, when the attempt recorded one.
    pub(super) observation: Option<String>,
    /// The merges the row covers that no complete row covered before it.
    pub(super) merges: Vec<BracketMerge>,
    pub(super) outcome: Outcome,
    /// One-line notices the report carries besides its verdict (a boot
    /// re-arm's citation, a restart streak's clearing). Each is news.
    pub(super) notes: Vec<String>,
    /// Already posted in full as the lane reported, with its incident filing:
    /// listed, but not a reason to wake the thread again.
    pub(super) announced: bool,
}

#[derive(Debug, Default)]
struct Bout {
    /// The tips the bout was armed for, oldest first.
    tips: Vec<String>,
    /// Lanes armed into the bout whose slot has not been released.
    pending: BTreeSet<LaneKey>,
    rows: Vec<BoutRow>,
    first_row_ms: Option<i64>,
}

/// A told fact about the tree: the merges its rows covered.
#[derive(Debug)]
struct Told {
    merges: BTreeSet<String>,
    at_ms: i64,
}

/// A bout ready to tell its thread.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Telling {
    pub(super) thread: String,
    pub(super) content: String,
    /// Whether anything in it is news: a waking message, else a passive one.
    pub(super) wakes: bool,
}

/// Every open bout, per project and thread, and the facts about the tree
/// already told.
#[derive(Debug, Default)]
pub(super) struct Bouts {
    open: BTreeMap<(String, String), Bout>,
    told: HashMap<(String, String, Fact, String), Told>,
}

impl Bouts {
    /// `lane`, notifying `thread`, was armed for `tip`.
    pub(super) fn armed(&mut self, project: &str, thread: &str, lane: LaneKey, tip: &str) {
        let bout = self
            .open
            .entry((project.to_string(), thread.to_string()))
            .or_default();
        if !bout.tips.iter().any(|known| known == tip) {
            bout.tips.push(tip.to_string());
        }
        bout.pending.insert(lane);
    }

    /// Whether `lane`'s report belongs to an open bout. A report nothing armed
    /// (a pass that failed before offering its lanes) posts on its own.
    pub(super) fn is_armed(&self, project: &str, thread: &str, lane: &LaneKey) -> bool {
        self.open
            .get(&(project.to_string(), thread.to_string()))
            .is_some_and(|bout| bout.pending.contains(lane))
    }

    /// Record a report into its thread's bout. `true` when it is the bout's
    /// first row, which starts the bout's cap.
    pub(super) fn record(&mut self, project: &str, thread: &str, row: BoutRow, now: i64) -> bool {
        let bout = self
            .open
            .entry((project.to_string(), thread.to_string()))
            .or_default();
        bout.rows.push(row);
        let first = bout.first_row_ms.is_none();
        bout.first_row_ms.get_or_insert(now);
        first
    }

    /// `lane`'s slot was released: it is settled in whichever bout armed it.
    pub(super) fn released(&mut self, project: &str, lane: &LaneKey) {
        for ((owner, _), bout) in &mut self.open {
            if owner == project {
                bout.pending.remove(lane);
            }
        }
    }

    /// Take every bout of `project` that is due: settled (nothing pending and
    /// no arm resolving a newer tip), or past its cap. A bout with no row (every
    /// lane was covered or deferred) has nothing to tell and is dropped.
    pub(super) fn due(&mut self, project: &str, arming: bool, now: i64) -> Vec<Telling> {
        let keys: Vec<(String, String)> = self
            .open
            .keys()
            .filter(|(owner, _)| owner == project)
            .cloned()
            .collect();
        let mut tellings = Vec::new();
        for key in keys {
            let bout = self.open.get_mut(&key).expect("key read from the map");
            let settled = bout.pending.is_empty() && !arming;
            let capped = bout
                .first_row_ms
                .is_some_and(|first| now - first >= BOUT_CAP_MS);
            if !settled && !capped {
                continue;
            }
            let bout = if settled {
                self.open.remove(&key).expect("key read from the map")
            } else {
                // The lanes still running carry into the next bout, on the
                // newest tip they were armed for.
                let carried = Bout {
                    tips: bout.tips.last().cloned().into_iter().collect(),
                    pending: bout.pending.clone(),
                    rows: Vec::new(),
                    first_row_ms: None,
                };
                std::mem::replace(bout, carried)
            };
            if bout.rows.is_empty() {
                continue;
            }
            tellings.push(self.tell(project, &key.1, bout, !settled, now));
        }
        tellings
    }

    fn tell(&mut self, project: &str, thread: &str, bout: Bout, capped: bool, now: i64) -> Telling {
        self.told.retain(|_, told| now - told.at_ms < REMEMBERED_MS);
        let mut rows = bout.rows;
        for row in &mut rows {
            let Outcome::Row { movement, .. } = &mut row.outcome else {
                continue;
            };
            let merges: BTreeSet<&str> = row.merges.iter().map(|m| m.commit.as_str()).collect();
            movement.tests.retain(|(fact, test)| {
                !fact.of_the_tree()
                    || !self
                        .told
                        .get(&(project.to_string(), row.lane.0.clone(), *fact, test.clone()))
                        .is_some_and(|told| told.merges.iter().any(|m| merges.contains(m.as_str())))
            });
        }
        // Remembered only after every row was weighed, so two hosts of this
        // bout that report one fact are both named beside it.
        for row in &rows {
            let Outcome::Row { movement, .. } = &row.outcome else {
                continue;
            };
            if row.merges.is_empty() {
                continue;
            }
            for (fact, test) in movement.tests.iter().filter(|(fact, _)| fact.of_the_tree()) {
                let told = self
                    .told
                    .entry((project.to_string(), row.lane.0.clone(), *fact, test.clone()))
                    .or_insert_with(|| Told {
                        merges: BTreeSet::new(),
                        at_ms: now,
                    });
                told.merges
                    .extend(row.merges.iter().map(|m| m.commit.clone()));
                told.at_ms = now;
            }
        }
        let outstanding: Vec<LaneKey> = if capped {
            bout.pending.into_iter().collect()
        } else {
            Vec::new()
        };
        render(thread, &bout.tips, &rows, &outstanding)
    }
}

/// Whether `row` is news to its thread.
fn is_news(row: &BoutRow) -> bool {
    if row.announced {
        return false;
    }
    !row.notes.is_empty()
        || match &row.outcome {
            Outcome::Row {
                movement,
                recovered,
                ..
            } => movement.moved() || *recovered,
            Outcome::Unobserved { news, .. } => *news,
            Outcome::Quiet => false,
        }
}

/// Whether `row` is listed among the bout's changes.
fn is_listed(row: &BoutRow) -> bool {
    row.announced || is_news(row)
}

fn lane_label((check, platform): &LaneKey) -> String {
    format!("{check} · {platform}")
}

/// The merges of every row, once each, oldest first. Each row's merges are a
/// contiguous run of main's first-parent chain, so a merge is placed after the
/// one its own run put before it.
fn merges_of(rows: &[BoutRow]) -> Vec<BracketMerge> {
    let mut order: Vec<BracketMerge> = Vec::new();
    let mut runs: Vec<&[BracketMerge]> = rows.iter().map(|row| row.merges.as_slice()).collect();
    runs.sort_by_key(|run| std::cmp::Reverse(run.len()));
    for run in runs {
        let mut anchor: Option<usize> = None;
        for (index, merge) in run.iter().enumerate() {
            if let Some(at) = order.iter().position(|known| known.commit == merge.commit) {
                anchor = Some(at);
                continue;
            }
            let at = match anchor {
                Some(at) => at + 1,
                // Before the first later merge of this run already placed.
                None => run[index + 1..]
                    .iter()
                    .find_map(|later| order.iter().position(|known| known.commit == later.commit))
                    .unwrap_or(order.len()),
            };
            order.insert(at, merge.clone());
            anchor = Some(at);
        }
    }
    order
}

fn render(thread: &str, tips: &[String], rows: &[BoutRow], outstanding: &[LaneKey]) -> Telling {
    let wakes = rows.iter().any(is_news);
    let lanes: BTreeSet<&LaneKey> = rows.iter().map(|row| &row.lane).collect();
    let hosts: BTreeSet<&str> = rows.iter().filter_map(|row| row.host.as_deref()).collect();
    let changed: BTreeSet<&LaneKey> = rows
        .iter()
        .filter(|row| is_listed(row))
        .map(|row| &row.lane)
        .collect();
    let plural = |count: usize| if count == 1 { "" } else { "s" };

    let mut out = String::new();
    let tip = tips
        .last()
        .map(|tip| format!(" at `{}`", short_commit(tip)))
        .unwrap_or_default();
    let earlier = match tips.len() {
        0 | 1 => String::new(),
        _ => format!(
            " (rolled up from {})",
            tips[..tips.len() - 1]
                .iter()
                .map(|tip| format!("`{}`", short_commit(tip)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };
    let verdict = if wakes {
        format!("{} changed", changed.len())
    } else if changed.is_empty() {
        "nothing changed".to_string()
    } else {
        "nothing new beyond what was already posted".to_string()
    };
    out.push_str(&format!(
        "**Main cadence · bout{tip}**{earlier} — {} lane{} on {} host{}: {verdict}.\n",
        lanes.len(),
        plural(lanes.len()),
        hosts.len(),
        plural(hosts.len()),
    ));

    let merges = merges_of(rows);
    if !merges.is_empty() {
        render_bracket(
            &mut out,
            "Merges",
            &Bracket {
                merges,
                ..Bracket::default()
            },
        );
    }

    let listed: Vec<&BoutRow> = rows.iter().filter(|row| is_listed(row)).collect();
    if !listed.is_empty() {
        out.push_str("\n**Changed**\n");
    }
    for row in &listed {
        let mut parts = match &row.outcome {
            Outcome::Row {
                green,
                movement,
                recovered,
            } => {
                let mut parts = vec![if *green { "green" } else { "red" }.to_string()];
                if *recovered {
                    parts.push("the first complete row since its non-verdict".to_string());
                }
                parts.extend(movement.summary());
                parts
            }
            Outcome::Unobserved { line, .. } => vec![line.clone()],
            Outcome::Quiet => vec!["quiet".to_string()],
        };
        parts.extend(row.notes.iter().cloned());
        let mut line = format!("- {}", lane_label(&row.lane));
        if let Some(host) = &row.host {
            line.push_str(&format!(" on `{host}`"));
        }
        if let Some(commit) = &row.commit {
            line.push_str(&format!(" · `{}`", short_commit(commit)));
        }
        line.push_str(&format!(": {}", parts.join("; ")));
        if let Some(observation) = &row.observation {
            line.push_str(&format!(" — {observation}"));
        }
        if row.announced {
            line.push_str(" (already posted in full with its incident filing)");
        }
        out.push_str(&line);
        out.push('\n');
    }

    // Each test identity once, with every host that reported it.
    let mut tests: BTreeMap<(Fact, &str), BTreeMap<&str, Vec<&str>>> = BTreeMap::new();
    for row in &listed {
        let Outcome::Row { movement, .. } = &row.outcome else {
            continue;
        };
        for (fact, test) in &movement.tests {
            let hosts = tests
                .entry((*fact, row.lane.0.as_str()))
                .or_default()
                .entry(test.as_str())
                .or_default();
            let host = row.host.as_deref().unwrap_or("an unnamed host");
            if !hosts.contains(&host) {
                hosts.push(host);
            }
        }
    }
    if !tests.is_empty() {
        out.push_str("\n**Tests**\n");
    }
    for ((fact, check), identities) in &tests {
        for (test, hosts) in identities.iter().take(MAX_IDS_PER_GROUP) {
            out.push_str(&format!(
                "- {} · {check}: `{test}` — {}\n",
                fact.label(),
                hosts.join(", ")
            ));
        }
        if identities.len() > MAX_IDS_PER_GROUP {
            out.push_str(&format!(
                "- … and {} more {} in {check}\n",
                identities.len() - MAX_IDS_PER_GROUP,
                fact.label()
            ));
        }
    }

    // A lane none of whose rows changed is counted by its newest row, a quiet
    // one apart from the rest: nothing ran for it.
    let mut newest: BTreeMap<&LaneKey, &BoutRow> = BTreeMap::new();
    for row in rows.iter().filter(|row| !changed.contains(&row.lane)) {
        newest.insert(&row.lane, row);
    }
    let (quiet, newest): (BTreeMap<&LaneKey, &BoutRow>, BTreeMap<&LaneKey, &BoutRow>) = newest
        .into_iter()
        .partition(|(_, row)| row.outcome == Outcome::Quiet);
    let cited = |rows: &BTreeMap<&LaneKey, &BoutRow>| -> Option<String> {
        let cited: Vec<String> = rows
            .iter()
            .filter_map(|(lane, row)| {
                row.observation
                    .as_ref()
                    .map(|observation| format!("{} {observation}", lane_label(lane)))
            })
            .collect();
        (!cited.is_empty()).then(|| format!("Their rows: {}.\n", cited.join(" · ")))
    };
    let (mut green, mut red, mut unobserved) = (0, 0, 0);
    for row in newest.values() {
        match &row.outcome {
            Outcome::Row { green: true, .. } => green += 1,
            Outcome::Row { green: false, .. } => red += 1,
            Outcome::Unobserved { .. } => unobserved += 1,
            Outcome::Quiet => unreachable!("quiet lanes were partitioned out"),
        }
    }
    let mut counts = Vec::new();
    if green > 0 {
        counts.push(format!("{green} lane{} still green", plural(green)));
    }
    if red > 0 {
        counts.push(format!("{red} still red, unchanged"));
    }
    if unobserved > 0 {
        counts.push(format!("{unobserved} still without a verdict, unchanged"));
    }
    if !counts.is_empty() {
        out.push_str(&format!("\nUnchanged: {}.\n", counts.join(" · ")));
        out.push_str(&cited(&newest).unwrap_or_default());
    }
    if !quiet.is_empty() {
        let (its, it_is) = if quiet.len() == 1 {
            ("its", "it is")
        } else {
            ("their", "they are")
        };
        out.push_str(&format!(
            "\nQuiet: {} lane{}, no merge has changed {its} inputs since {its} last row, so {it_is} owed no new verdict.\n",
            quiet.len(),
            plural(quiet.len()),
        ));
        out.push_str(&cited(&quiet).unwrap_or_default());
    }
    if !outstanding.is_empty() {
        out.push_str(&format!(
            "\nOutstanding at the {}-minute cap, told in the next bout: {}.\n",
            BOUT_CAP_MS / 60_000,
            outstanding
                .iter()
                .map(lane_label)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Telling {
        thread: thread.to_string(),
        content: out,
        wakes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60 * 1000;

    fn lane(check: &str, platform: &str) -> LaneKey {
        (check.to_string(), platform.to_string())
    }

    fn merge(commit: &str) -> BracketMerge {
        BracketMerge {
            commit: commit.to_string(),
            subject: format!("merge {commit}"),
            pr: None,
            issue: None,
        }
    }

    fn row(
        lane: &LaneKey,
        host: &str,
        merges: &[&str],
        green: bool,
        tests: &[(Fact, &str)],
    ) -> BoutRow {
        BoutRow {
            lane: lane.clone(),
            host: Some(host.to_string()),
            commit: Some("tip0000000000".to_string()),
            observation: Some(format!(
                "cairn://p/cairn/check-observations/{}-{}-{host}",
                lane.0, lane.1
            )),
            merges: merges.iter().map(|commit| merge(commit)).collect(),
            outcome: Outcome::Row {
                green,
                movement: Movement {
                    moves: Vec::new(),
                    tests: tests
                        .iter()
                        .map(|(fact, test)| (*fact, test.to_string()))
                        .collect(),
                },
                recovered: false,
            },
            notes: Vec::new(),
            announced: false,
        }
    }

    /// Arm `rows`' lanes, record each, release each, and tell what is due.
    fn bout(bouts: &mut Bouts, tip: &str, rows: Vec<BoutRow>, at: i64) -> Vec<Telling> {
        for row in &rows {
            bouts.armed("p", "testing", row.lane.clone(), tip);
        }
        for row in rows {
            let lane = row.lane.clone();
            bouts.record("p", "testing", row, at);
            assert!(bouts.due("p", false, at).is_empty(), "armed lanes remain");
            bouts.released("p", &lane);
        }
        bouts.due("p", false, at)
    }

    /// A heartbeat's row for a lane its covering row still answers.
    fn quiet(lane: &LaneKey, host: &str) -> BoutRow {
        BoutRow {
            outcome: Outcome::Quiet,
            ..row(lane, host, &[], true, &[])
        }
    }

    fn heartbeat_lanes() -> [LaneKey; 5] {
        [
            lane("typecheck-chat-stream", "linux"),
            lane("typecheck-sdk", "linux"),
            lane("uri-wasm", "linux"),
            lane("typecheck-harness", "linux"),
            lane("macos-tests", "macos"),
        ]
    }

    /// Acceptance (cairn/8568): a heartbeat over five lanes, all covered by
    /// rows older than the heartbeat, is one passive telling that counts the
    /// five quiet lanes and links their rows.
    #[test]
    fn a_heartbeat_of_quiet_lanes_is_one_passive_telling() {
        let mut bouts = Bouts::default();
        let lanes = heartbeat_lanes();
        let rows = lanes.iter().map(|lane| quiet(lane, "bbs")).collect();
        let told = bout(&mut bouts, "tip0000000000", rows, 0);
        assert_eq!(told.len(), 1, "{told:#?}");
        let told = &told[0];
        assert!(!told.wakes, "{}", told.content);
        assert!(
            told.content.starts_with(
                "**Main cadence · bout at `tip000000000`** — 5 lanes on 1 host: nothing changed."
            ),
            "{}",
            told.content
        );
        assert!(told.content.contains(
            "Quiet: 5 lanes, no merge has changed their inputs since their last row, so they are owed no new verdict."
        ), "{}", told.content);
        for (check, platform) in &lanes {
            assert!(
                told.content.contains(&format!(
                    "{check} · {platform} cairn://p/cairn/check-observations/{check}-{platform}-bbs"
                )),
                "{}",
                told.content
            );
        }
        assert!(!told.content.contains("Unchanged"), "{}", told.content);
        assert!(!told.content.contains("**Changed**"), "{}", told.content);
    }

    /// Acceptance (cairn/8568): the same heartbeat with one lane newly red is
    /// one waking telling that lists the red lane and counts the four quiet.
    #[test]
    fn a_heartbeat_with_one_newly_red_lane_wakes_and_counts_the_quiet_rest() {
        let mut bouts = Bouts::default();
        let lanes = heartbeat_lanes();
        let mut rows: Vec<BoutRow> = lanes[1..].iter().map(|lane| quiet(lane, "bbs")).collect();
        rows.insert(
            0,
            row(
                &lanes[0],
                "bbs",
                &["m1"],
                false,
                &[(Fact::NewlyRed, "a::b")],
            ),
        );
        let told = bout(&mut bouts, "tip0000000000", rows, 0);
        assert_eq!(told.len(), 1, "{told:#?}");
        let told = &told[0];
        assert!(told.wakes);
        assert!(
            told.content.contains("5 lanes on 1 host: 1 changed."),
            "{}",
            told.content
        );
        assert!(
            told.content.contains(
                "- typecheck-chat-stream · linux on `bbs` · `tip000000000`: red; 1 newly red"
            ),
            "{}",
            told.content
        );
        assert!(
            told.content
                .contains("Quiet: 4 lanes, no merge has changed their inputs"),
            "{}",
            told.content
        );
        assert!(
            !told.content.contains("typecheck-sdk · linux on"),
            "quiet lanes are counted, not listed"
        );
    }

    /// Acceptance (cairn/8568): a lane the heartbeat had to defer while main
    /// held landings no complete row covers is an overdue line, which wakes
    /// the heartbeat's bout beside its quiet lanes.
    #[test]
    fn an_overdue_lane_wakes_the_heartbeat_bout() {
        let mut bouts = Bouts::default();
        let lanes = heartbeat_lanes();
        let mut rows: Vec<BoutRow> = lanes[1..].iter().map(|lane| quiet(lane, "bbs")).collect();
        let overdue = "overdue — 3 merges since its last complete row (`c00000000000`), the oldest landed 2h ago; deferred, every machine that could run it drained by the operator; last attempt: passed at `c00000000000`, 9h ago";
        rows.push(BoutRow {
            host: None,
            outcome: Outcome::Unobserved {
                line: overdue.to_string(),
                news: true,
            },
            ..row(&lanes[0], "bbs", &[], true, &[])
        });
        let told = bout(&mut bouts, "tip0000000000", rows, 0);
        assert_eq!(told.len(), 1);
        assert!(told[0].wakes, "{}", told[0].content);
        assert!(
            told[0].content.contains(&format!(
                "- typecheck-chat-stream · linux · `tip000000000`: {overdue}"
            )),
            "{}",
            told[0].content
        );
        assert!(told[0].content.contains("Quiet: 4 lanes"));
    }

    /// Acceptance: three hosts and five lanes for one tip are one wake at
    /// settle, listing only the changed lanes and counting the rest.
    #[test]
    fn five_lanes_on_three_hosts_are_one_wake_listing_only_what_changed() {
        let mut bouts = Bouts::default();
        let lanes = [
            lane("rust-tests", "linux"),
            lane("rust-tests", "macos"),
            lane("typecheck", "linux"),
            lane("frontend-tests", "linux"),
            lane("macos-tests", "macos"),
        ];
        for lane in &lanes {
            bouts.armed("p", "testing", lane.clone(), "tip0000000000");
        }
        let rows = vec![
            row(
                &lanes[0],
                "bbs",
                &["m1"],
                false,
                &[(Fact::NewlyRed, "a::b")],
            ),
            row(&lanes[1], "bginf-sp2", &["m1"], true, &[]),
            row(&lanes[2], "bbs", &["m1"], true, &[]),
            row(
                &lanes[3],
                "bgsrv-ub2",
                &["m1"],
                true,
                &[(Fact::Removed, "web/x.test.ts > old")],
            ),
            row(&lanes[4], "bginf-sp2", &["m1"], true, &[]),
        ];
        let mut told = Vec::new();
        for row in rows {
            let lane = row.lane.clone();
            bouts.record("p", "testing", row, 0);
            bouts.released("p", &lane);
            told.extend(bouts.due("p", false, MINUTE));
        }
        assert_eq!(told.len(), 1, "one message for the bout: {told:#?}");
        let told = &told[0];
        assert!(told.wakes);
        assert!(
            told.content.starts_with(
                "**Main cadence · bout at `tip000000000`** — 5 lanes on 3 hosts: 2 changed."
            ),
            "{}",
            told.content
        );
        assert!(told.content.contains("- rust-tests · linux on `bbs` · `tip000000000`: red; 1 newly red — cairn://p/cairn/check-observations/rust-tests-linux-bbs"), "{}", told.content);
        assert!(told
            .content
            .contains("- newly red · rust-tests: `a::b` — bbs"));
        assert!(told
            .content
            .contains("- removed · frontend-tests: `web/x.test.ts > old` — bgsrv-ub2"));
        assert!(told.content.contains("Unchanged: 3 lanes still green."));
        assert!(
            !told.content.contains("typecheck · linux on"),
            "unchanged lanes are counted, not listed"
        );
        assert!(
            told.content.contains(
                "typecheck · linux cairn://p/cairn/check-observations/typecheck-linux-bbs"
            ),
            "every lane's row stays reachable"
        );
        assert_eq!(
            told.content.matches("merge m1").count(),
            1,
            "a merge is listed once"
        );
    }

    /// Acceptance: a bout where nothing changed is told without a wake.
    #[test]
    fn a_bout_where_nothing_changed_is_passive() {
        let mut bouts = Bouts::default();
        let told = bout(
            &mut bouts,
            "tip",
            vec![
                row(&lane("typecheck", "linux"), "bbs", &["m1"], true, &[]),
                row(&lane("rust-tests", "linux"), "bbs", &["m1"], false, &[]),
            ],
            0,
        );
        assert_eq!(told.len(), 1);
        assert!(!told[0].wakes);
        assert!(
            told[0].content.contains(": nothing changed."),
            "{}",
            told[0].content
        );
        assert!(told[0]
            .content
            .contains("Unchanged: 1 lane still green · 1 still red, unchanged."));
    }

    /// Acceptance: a removal seen on four hosts, two per bout, is listed once
    /// with its first two hosts and does not wake the second bout; a
    /// first-observed red on the later hosts still does.
    #[test]
    fn a_removal_is_told_once_across_hosts_and_bouts_but_a_red_on_each() {
        let removed = "planRelatedTests — out-of-tree inputs treats an input of the workspace-root crate as workspace-global";
        let linux = lane("rust-tests", "linux");
        let macos = lane("rust-tests", "macos");
        for red_later in [false, true] {
            let mut bouts = Bouts::default();
            let first = bout(
                &mut bouts,
                "t1",
                vec![
                    row(
                        &linux,
                        "bgsrv-ub3",
                        &["m8482"],
                        true,
                        &[(Fact::Removed, removed)],
                    ),
                    row(
                        &macos,
                        "bginf-sp2",
                        &["m8482"],
                        true,
                        &[(Fact::Removed, removed)],
                    ),
                ],
                0,
            );
            assert_eq!(first.len(), 1);
            assert!(first[0].wakes);
            assert_eq!(
                first[0].content.matches(removed).count(),
                1,
                "{}",
                first[0].content
            );
            assert!(first[0].content.contains(&format!(
                "- removed · rust-tests: `{removed}` — bgsrv-ub3, bginf-sp2"
            )));

            let later: &[(Fact, &str)] = if red_later {
                &[(Fact::Removed, removed), (Fact::FirstRed, "renamed::test")]
            } else {
                &[
                    (Fact::Removed, removed),
                    (Fact::FirstGreen, "renamed::test"),
                ]
            };
            let second = bout(
                &mut bouts,
                "t2",
                vec![
                    row(&linux, "bbs", &["m8482", "m8490"], !red_later, later),
                    row(&macos, "bginf-sp1", &["m8482", "m8490"], !red_later, later),
                ],
                30 * MINUTE,
            );
            assert_eq!(second.len(), 1);
            assert!(
                !second[0].content.contains(removed),
                "{}",
                second[0].content
            );
            if red_later {
                assert!(second[0].wakes, "a red is news on every host");
                assert!(second[0].content.contains(
                    "- first-observed red · rust-tests: `renamed::test` — bbs, bginf-sp1"
                ));
            } else {
                assert!(!second[0].wakes, "{}", second[0].content);
                assert!(second[0]
                    .content
                    .contains("Unchanged: 2 lanes still green."));
            }
        }
    }

    /// A removal told for one merge is news again for a host whose rows cover
    /// none of the merges it was told for.
    #[test]
    fn a_fact_is_only_already_told_for_an_overlapping_merge_range() {
        let mut bouts = Bouts::default();
        let linux = lane("rust-tests", "linux");
        bout(
            &mut bouts,
            "t1",
            vec![row(&linux, "bbs", &["m1"], true, &[(Fact::Removed, "x")])],
            0,
        );
        let again = bout(
            &mut bouts,
            "t2",
            vec![row(&linux, "bbs", &["m2"], true, &[(Fact::Removed, "x")])],
            MINUTE,
        );
        assert!(again[0].wakes);
        assert!(again[0]
            .content
            .contains("- removed · rust-tests: `x` — bbs"));
    }

    /// A bout that never settles is told at the cap, naming the lanes still
    /// running, which carry into the next bout.
    #[test]
    fn an_unsettled_bout_is_told_at_its_cap_with_its_outstanding_lanes() {
        let mut bouts = Bouts::default();
        let fast = lane("typecheck", "linux");
        let slow = lane("rust-tests", "macos");
        bouts.armed("p", "testing", fast.clone(), "t1");
        bouts.armed("p", "testing", slow.clone(), "t1");
        assert!(bouts.record(
            "p",
            "testing",
            row(&fast, "bbs", &["m1"], false, &[(Fact::NewlyRed, "e")]),
            0
        ));
        bouts.released("p", &fast);
        assert!(bouts.due("p", false, BOUT_CAP_MS - 1).is_empty());
        let told = bouts.due("p", false, BOUT_CAP_MS);
        assert_eq!(told.len(), 1);
        assert!(told[0].content.contains(
            "Outstanding at the 45-minute cap, told in the next bout: rust-tests · macos."
        ));
        assert!(
            bouts.is_armed("p", "testing", &slow),
            "the slow lane carries over"
        );
        assert!(bouts.record(
            "p",
            "testing",
            row(&slow, "sp2", &["m1"], true, &[]),
            BOUT_CAP_MS + MINUTE
        ));
        bouts.released("p", &slow);
        let next = bouts.due("p", false, BOUT_CAP_MS + MINUTE);
        assert_eq!(next.len(), 1);
        assert!(!next[0].wakes);
    }

    /// An arm resolving a newer tip holds a bout whose lanes all settled.
    #[test]
    fn a_resolving_arm_holds_a_settled_bout() {
        let mut bouts = Bouts::default();
        let lane = lane("typecheck", "linux");
        bouts.armed("p", "testing", lane.clone(), "t1");
        bouts.record("p", "testing", row(&lane, "bbs", &[], true, &[]), 0);
        bouts.released("p", &lane);
        assert!(bouts.due("p", true, MINUTE).is_empty());
        assert_eq!(bouts.due("p", false, MINUTE).len(), 1);
    }

    /// Merges from rows that cover overlapping runs of main read oldest first,
    /// each once.
    #[test]
    fn the_merges_of_overlapping_rows_are_one_ordered_list() {
        let at = |commits: &[&str]| BoutRow {
            merges: commits.iter().map(|commit| merge(commit)).collect(),
            ..row(&lane("x", "linux"), "h", &[], true, &[])
        };
        let merges = merges_of(&[at(&["m2", "m3"]), at(&["m1", "m2"]), at(&["m3", "m4"])]);
        let commits: Vec<&str> = merges.iter().map(|m| m.commit.as_str()).collect();
        assert_eq!(commits, ["m1", "m2", "m3", "m4"]);
    }

    /// A row already posted with its incident filing is listed, but does not
    /// wake the thread a second time.
    #[test]
    fn an_announced_row_is_listed_without_waking() {
        let mut bouts = Bouts::default();
        let mut death = row(&lane("rust-tests", "linux"), "bbs", &[], false, &[]);
        death.outcome = Outcome::Unobserved {
            line: "death — no linux executor attached".into(),
            news: true,
        };
        death.observation = None;
        death.announced = true;
        let told = bout(&mut bouts, "t", vec![death], 0);
        assert!(!told[0].wakes);
        assert!(told[0].content.contains(
            "- rust-tests · linux on `bbs` · `tip000000000`: death — no linux executor attached (already posted in full with its incident filing)"
        ));
    }
}
