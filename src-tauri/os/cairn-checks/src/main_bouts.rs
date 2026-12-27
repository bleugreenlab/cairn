use std::collections::{BTreeMap, BTreeSet, HashMap};

pub const BOUT_CAP_MS: i64 = 45 * 60 * 1000;

const REMEMBERED_MS: i64 = 24 * 60 * 60 * 1000;

pub const BOUT_KEY: &str = "main-cadence-bout:";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[doc(hidden)]
pub enum Fact {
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

    pub fn of_the_tree(self) -> bool {
        matches!(self, Fact::Removed | Fact::NewlyGreen | Fact::FirstGreen)
    }

    fn moves(self) -> bool {
        self != Fact::FirstGreen
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct Movement {
    pub moves: Vec<String>,
    #[doc(hidden)]
    pub tests: Vec<(Fact, String)>,
}

impl Movement {
    #[doc(hidden)]
    pub fn moved(&self) -> bool {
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

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum Outcome {
    Row {
        green: bool,
        movement: Movement,
        recovered: bool,
    },
    Unobserved {
        line: String,
        news: bool,
    },
    Quiet,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct BoutRow {
    #[doc(hidden)]
    pub lane: LaneKey,
    #[doc(hidden)]
    pub host: Option<String>,
    #[doc(hidden)]
    pub commit: Option<String>,
    #[doc(hidden)]
    pub observation: Option<String>,
    #[doc(hidden)]
    pub merges: Vec<BracketMerge>,
    #[doc(hidden)]
    pub outcome: Outcome,
    #[doc(hidden)]
    pub notes: Vec<String>,
    #[doc(hidden)]
    pub announced: bool,
}

#[derive(Debug, Default)]
struct Bout {
    tips: Vec<String>,
    pending: BTreeSet<LaneKey>,
    rows: Vec<BoutRow>,
    first_row_ms: Option<i64>,
}

#[derive(Debug)]
struct Told {
    merges: BTreeSet<String>,
    at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Telling {
    pub thread: String,
    #[doc(hidden)]
    pub content: String,
    #[doc(hidden)]
    pub wakes: bool,
}

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct Bouts {
    open: BTreeMap<(String, String), Bout>,
    told: HashMap<(String, String, Fact, String), Told>,
}

impl Bouts {
    #[doc(hidden)]
    pub fn armed(&mut self, project: &str, thread: &str, lane: LaneKey, tip: &str) {
        let bout = self
            .open
            .entry((project.to_string(), thread.to_string()))
            .or_default();
        if !bout.tips.iter().any(|known| known == tip) {
            bout.tips.push(tip.to_string());
        }
        bout.pending.insert(lane);
    }

    pub fn is_armed(&self, project: &str, thread: &str, lane: &LaneKey) -> bool {
        self.open
            .get(&(project.to_string(), thread.to_string()))
            .is_some_and(|bout| bout.pending.contains(lane))
    }

    #[doc(hidden)]
    pub fn record(&mut self, project: &str, thread: &str, row: BoutRow, now: i64) -> bool {
        let bout = self
            .open
            .entry((project.to_string(), thread.to_string()))
            .or_default();
        bout.rows.push(row);
        let first = bout.first_row_ms.is_none();
        bout.first_row_ms.get_or_insert(now);
        first
    }

    #[doc(hidden)]
    pub fn released(&mut self, project: &str, lane: &LaneKey) {
        for ((owner, _), bout) in &mut self.open {
            if owner == project {
                bout.pending.remove(lane);
            }
        }
    }

    #[doc(hidden)]
    pub fn due(&mut self, project: &str, arming: bool, now: i64) -> Vec<Telling> {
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

fn is_listed(row: &BoutRow) -> bool {
    row.announced || is_news(row)
}

fn lane_label((check, platform): &LaneKey) -> String {
    format!("{check} · {platform}")
}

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

pub const MAX_IDS_PER_GROUP: usize = 10;
const MAX_BRACKET: usize = 60;
pub type LaneKey = (String, String);

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct BracketMerge {
    #[doc(hidden)]
    pub commit: String,
    #[doc(hidden)]
    pub subject: String,
    #[doc(hidden)]
    pub pr: Option<i64>,
    #[doc(hidden)]
    pub issue: Option<String>,
}

#[derive(Clone, Debug, Default)]
#[doc(hidden)]
pub struct Bracket {
    #[doc(hidden)]
    pub merges: Vec<BracketMerge>,
    #[doc(hidden)]
    pub truncated: bool,
    #[doc(hidden)]
    pub unavailable: Option<String>,
}

#[doc(hidden)]
pub fn short_commit(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

pub fn truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        text.to_string()
    } else {
        format!("{}…", text.chars().take(max).collect::<String>())
    }
}

pub fn render_bracket(out: &mut String, heading: &str, bracket: &Bracket) {
    if let Some(error) = bracket.unavailable.as_deref() {
        out.push_str(&format!(
            "\n**{heading}:** could not be read ({}).\n",
            truncate(error, 300)
        ));
        return;
    }
    out.push_str(&format!(
        "\n**{heading} ({}{})**\n",
        bracket.merges.len(),
        if bracket.truncated {
            "+, walk truncated"
        } else {
            ""
        }
    ));
    if bracket.merges.is_empty() {
        out.push_str("- none\n");
    }
    for merge in bracket.merges.iter().rev().take(MAX_BRACKET) {
        let mut refs = Vec::new();
        if let Some(pr) = merge.pr {
            refs.push(format!("#{pr}"));
        }
        if let Some(issue) = merge.issue.as_deref() {
            refs.push(issue.to_string());
        }
        let refs = if refs.is_empty() {
            String::new()
        } else {
            format!(" {}", refs.join(" · "))
        };
        out.push_str(&format!(
            "- `{}`{refs} — {}\n",
            short_commit(&merge.commit),
            truncate(&merge.subject, 140)
        ));
    }
    if bracket.merges.len() > MAX_BRACKET {
        out.push_str(&format!(
            "- … and {} earlier\n",
            bracket.merges.len() - MAX_BRACKET
        ));
    }
}
