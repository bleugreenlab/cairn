use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum StandingState {
    Queued,
    Running { since_unix_ms: Option<u64> },
    Cancelling,
    Answered,
    EndedWithoutVerdict,
}

impl StandingState {
    fn of(row: &CheckRequestRow, answer: Option<&CheckRequestAnswer>) -> Self {
        if row.is_open() {
            return match row.state.as_str() {
                _ if row.cancel_requested_by.is_some() => Self::Cancelling,
                "accepted" | "queued" => Self::Queued,
                _ => Self::Running {
                    since_unix_ms: row.state_since_ms.try_into().ok(),
                },
            };
        }
        match answer {
            Some(CheckRequestAnswer::Complete { result })
                if result.no_verdict.is_none() && result.placement_unmet.is_none() =>
            {
                Self::Answered
            }
            _ => Self::EndedWithoutVerdict,
        }
    }

    fn is_open(self) -> bool {
        matches!(self, Self::Queued | Self::Running { .. } | Self::Cancelling)
    }

    pub(crate) fn progress(self) -> Option<cairn_checks::board::LaneProgress> {
        use cairn_checks::board::LaneProgress;
        match self {
            Self::Queued => Some(LaneProgress::Queued { behind: None }),
            Self::Running { since_unix_ms } => Some(LaneProgress::Running { since_unix_ms }),
            Self::Cancelling | Self::Answered | Self::EndedWithoutVerdict => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct HandoffStanding {
    pub commit: Option<String>,
    pub answers_head: bool,
    pub state: StandingState,
    pub request_id: Option<String>,
    pub uri: String,
    pub words: String,
}

#[derive(Debug, Clone, Default)]
#[doc(hidden)]
pub struct HandoffLanes {
    pub context: BatchCadenceContext,
    pub by_suite: HashMap<String, HandoffStanding>,
}

impl HandoffLanes {
    pub(crate) fn owed_at_head(
        &self,
        suite: &str,
        when: CheckWhen,
        impact_excluded: bool,
    ) -> Option<&HandoffStanding> {
        let filed_here = matches!(when, CheckWhen::Handoff | CheckWhen::Batch)
            && when.on_branch(self.context) != BranchCadence::OnRequest;
        self.by_suite
            .get(suite)
            .filter(|standing| filed_here && !impact_excluded && standing.answers_head)
    }

    pub(crate) fn notice(&self, suite: &str, when: CheckWhen) -> String {
        match when.on_branch(self.context) {
            BranchCadence::OnRequest => MEMBER_BATCH_NOTICE.to_string(),
            BranchCadence::Batch => lane_notice(suite, BATCH, self),
            _ => lane_notice(suite, HANDOFF, self),
        }
    }
}

fn settled_answer(row: &CheckRequestRow) -> Option<CheckRequestAnswer> {
    CheckRequestAnswer::of_settled(row).filter(|_| !row.is_open())
}

#[doc(hidden)]
pub fn standing_request<'a>(
    rows: &'a [CheckRequestRow],
    suite: &str,
    head: &str,
) -> Option<(&'a CheckRequestRow, bool)> {
    let of_suite = || rows.iter().filter(|row| row.suite == suite);
    let at_head = of_suite().find(|row| row.commit_sha.as_deref() == Some(head));
    if let Some(row) = at_head.filter(|row| row.is_open() || row.state == "recorded") {
        return Some((row, true));
    }
    // WHY: Only filing knows whether it kept a lane for this head; a lane that ended just before
    // filing read it has the same timestamps as one that was kept and then ended.
    let kept = || {
        of_suite().filter(|row| {
            row.kept_for_heads.iter().any(|kept| kept == head)
                && StandingState::of(row, settled_answer(row).as_ref()) != StandingState::Answered
        })
    };
    kept()
        .find(|row| row.is_open())
        .or(at_head)
        .or_else(|| kept().next())
        .map(|row| (row, true))
        .or_else(|| of_suite().next().map(|row| (row, false)))
}

pub(crate) async fn handoff_lanes(
    db: &LocalDb,
    coords: &JobCoords,
    job_id: &str,
    head: &str,
    context: BatchCadenceContext,
) -> HandoffLanes {
    let cadences: &[&str] = if context.batched_merge_enabled && context.is_batch_issue {
        &[BATCH, HANDOFF]
    } else {
        &[HANDOFF]
    };
    let mut by_suite: HashMap<String, HandoffStanding> = HashMap::new();
    for cadence in cadences {
        let rows = requests::requests_of_cadence(db, job_id, cadence, 200)
            .await
            .inspect_err(|error| log::debug!("{cadence} lanes of {job_id}: {error}"))
            .unwrap_or_default();
        let suites: HashSet<&str> = rows.iter().map(|row| row.suite.as_str()).collect();
        for suite in suites {
            let Some((row, answers_head)) = standing_request(&rows, suite, head) else {
                continue;
            };
            if by_suite
                .get(suite)
                .is_some_and(|earlier| earlier.answers_head || !answers_head)
            {
                continue;
            }
            let answer = settled_answer(row);
            by_suite.insert(
                suite.to_string(),
                HandoffStanding {
                    commit: row.commit_sha.clone(),
                    answers_head,
                    state: StandingState::of(row, answer.as_ref()),
                    request_id: row.request_id.clone(),
                    uri: row.uri(&coords.project_key),
                    words: match &answer {
                        Some(answer) => requests::verdict_words(answer),
                        None => requests::standing(row),
                    },
                },
            );
        }
    }
    HandoffLanes { context, by_suite }
}

const MEMBER_BATCH_NOTICE: &str =
    "runs on the batch pull request, not on this branch; a check request answers it here";

fn lane_notice(name: &str, cadence: &str, lanes: &HandoffLanes) -> String {
    let Some(standing) = lanes.by_suite.get(name) else {
        return format!(
            "runs at handoff: one lane is filed when this node writes its PR artifact; a check \
             request runs it sooner: append {{suite:\"{name}\"}} to cairn:~/checks"
        );
    };
    let at = standing
        .commit
        .as_deref()
        .map(short)
        .unwrap_or("an unresolved head");
    let (words, uri) = (&standing.words, &standing.uri);
    // WHY: This notice is shown only for a lane the head's ledger holds no verdict for.
    if standing.answers_head && standing.state == StandingState::Answered {
        return format!(
            "{cadence} at {at}: no verdict counts for this head now. Its request was answered \
             earlier under other inputs or an earlier Cairn build's check rules ({words}, {uri})"
        );
    }
    match (standing.answers_head, standing.state.is_open()) {
        (true, true) => format!("{cadence} lane at {at}: {words} ({uri})"),
        (true, false) => format!("{cadence} at {at}: {words} ({uri})"),
        (false, open) => {
            let there = if open { "its lane there is" } else { "there:" };
            format!(
                "not checked since handoff at {at} ({there} {words}, {uri}); it runs again on the \
                 next PR-artifact write or on request"
            )
        }
    }
}
