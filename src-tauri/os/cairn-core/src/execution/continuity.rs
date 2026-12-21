use std::collections::HashMap;

use cairn_db::turso::params;

use crate::models::Continuity;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    Reachable,
    Landed,
    Rejected,
    Superseded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriorWork {
    pub job_id: String,
    pub node_uri: Option<String>,
    pub branch: String,
    pub head: String,
    pub disposition: Disposition,
}

impl PriorWork {
    pub fn label(&self) -> String {
        match &self.node_uri {
            Some(uri) => format!(
                "{uri} (branch `{}`, commit {})",
                self.branch,
                short(&self.head)
            ),
            None => format!("branch `{}` at commit {}", self.branch, short(&self.head)),
        }
    }

    fn named_by(&self, coordinate: &str) -> bool {
        let coordinate = coordinate.trim();
        if coordinate.is_empty() {
            return false;
        }
        if self.node_uri.as_deref() == Some(coordinate) || self.branch == coordinate {
            return true;
        }
        coordinate.len() >= 7 && self.head.starts_with(coordinate)
    }
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Continuation {
    NotApplicable,
    Fresh {
        prior: Vec<PriorWork>,
    },
    Adopt {
        adopted: PriorWork,
        prior: Vec<PriorWork>,
    },
    Declined {
        prior: Vec<PriorWork>,
    },
    Undecided {
        candidates: Vec<PriorWork>,
    },
    Unresolved {
        coordinate: String,
        candidates: Vec<PriorWork>,
    },
    Contribution {
        adopted: crate::execution::contribution_branch::AdoptedTip,
    },
    AwaitingAdoption {
        pr: String,
    },
}

impl Continuation {
    pub fn adopt_head(&self) -> Option<&str> {
        match self {
            Continuation::Adopt { adopted, .. } => Some(adopted.head.as_str()),
            Continuation::Contribution { adopted } => Some(adopted.tip.as_str()),
            _ => None,
        }
    }

    pub fn refusal(&self) -> Option<String> {
        match self {
            Continuation::Undecided { candidates } => {
                let mut out = String::from(
                    "Refusing to start behind committed work: this issue's earlier executions left \
                     several unrelated committed heads, so there is no single latest one to carry \
                     forward. Adopting one would discard the others' commits.\n\nCandidates:\n",
                );
                for candidate in candidates
                    .iter()
                    .filter(|c| c.disposition == Disposition::Reachable)
                {
                    out.push_str(&format!("- {}\n", candidate.label()));
                }
                out.push_str(
                    "\nStart a new execution naming the decision: `continuity: \"<node URI, branch, \
                     or commit above>\"` to carry that one forward, or `continuity: \"clean\"` to \
                     start at the base branch and supersede all of them.",
                );
                Some(out)
            }
            Continuation::Unresolved {
                coordinate,
                candidates,
            } => {
                let mut out = format!(
                    "Refusing to start: `continuity: \"{coordinate}\"` names no adoptable committed \
                     head among the continuity sources.\n"
                );
                if candidates.is_empty() {
                    out.push_str(
                        "No earlier execution of this issue left a branch that still resolves in \
                         the store. Use `continuity: \"clean\"` to start at the base branch.",
                    );
                } else {
                    out.push_str("\nWhat this issue's earlier executions left:\n");
                    for candidate in candidates {
                        out.push_str(&format!(
                            "- {} — {}\n",
                            candidate.label(),
                            match candidate.disposition {
                                Disposition::Reachable => "adoptable",
                                Disposition::Landed => "already contained in the base branch",
                                Disposition::Rejected => "explicitly rejected (closed PR)",
                                Disposition::Superseded =>
                                    "superseded by a later execution's explicit decision",
                            }
                        ));
                    }
                }
                Some(out)
            }
            Continuation::AwaitingAdoption { pr } => {
                Some(crate::execution::contribution_branch::awaiting_adoption(pr))
            }
            _ => None,
        }
    }

    pub fn briefing(&self) -> Option<String> {
        let (lead, prior) = match self {
            Continuation::NotApplicable => return None,
            Continuation::Fresh { prior } if prior.is_empty() => return None,
            Continuation::Fresh { prior } => (
                "Prior continuity sources left branches, but none of them holds work to \
                 carry into yours, so your branch starts at the base. Each is listed below with \
                 the reason."
                    .to_string(),
                prior,
            ),
            Continuation::Adopt { adopted, prior } => (
                format!(
                    "**Your branch already contains {}'s commits.** It was created at {}, the head \
                     of `{}`, rather than at the base branch — so `git log` on your branch shows \
                     that work as history you inherited, not as something still to do. Read it \
                     before you plan: build on it rather than reimplementing it, and if it \
                     conflicts with your instructions, say so rather than silently redoing it. \
                     Anything that execution left UNCOMMITTED did not survive and is not here.",
                    adopted
                        .node_uri
                        .as_deref()
                        .unwrap_or(adopted.branch.as_str()),
                    short(&adopted.head),
                    adopted.branch,
                ),
                prior,
            ),
            Continuation::Declined { prior } => (
                "This execution was started with `continuity: \"clean\"`: earlier executions of \
                 this issue left committed work, and it was deliberately NOT carried into your \
                 branch, which starts at the base. Treat that work as superseded unless the issue \
                 says otherwise."
                    .to_string(),
                prior,
            ),
            Continuation::Contribution { adopted } => {
                return Some(format!(
                    "## Prior work and continuity sources\n\n**Your branch starts at {}'s fork \
                     tip {}**, which the operator adopted for this round. Its history is the pull \
                     request's as upstream's reviewers see it; build on it. Commits before this \
                     round were not produced by a Cairn job, and nothing here says who wrote \
                     them.\n",
                    adopted.pr,
                    short(&adopted.tip)
                ))
            }
            Continuation::Undecided { .. }
            | Continuation::Unresolved { .. }
            | Continuation::AwaitingAdoption { .. } => return None,
        };

        let mut out = String::from("## Prior work and continuity sources\n\n");
        out.push_str(&lead);
        out.push_str("\n\n");
        let adopted_job = match self {
            Continuation::Adopt { adopted, .. } => Some(adopted.job_id.as_str()),
            _ => None,
        };
        for work in prior {
            let inherited = Some(work.job_id.as_str()) == adopted_job;
            out.push_str(&format!(
                "- {} — {}\n",
                work.label(),
                match (inherited, work.disposition) {
                    (true, _) => "inherited: these commits are in your branch's history",
                    (false, Disposition::Reachable) =>
                        "NOT inherited: reachable commits your branch does not contain",
                    (false, Disposition::Landed) =>
                        "not inherited: already contained in the base branch",
                    (false, Disposition::Rejected) =>
                        "not inherited: explicitly rejected (closed PR)",
                    (false, Disposition::Superseded) =>
                        "not inherited: superseded by a later execution's explicit decision",
                }
            ));
        }
        out.push_str(
            "\nRead a prior execution's node URI for its transcript, and \
             `cairn://p/PROJECT/NUMBER/changed` for what it changed.\n",
        );
        Some(out)
    }
}

pub fn decide(
    mode: &Continuity,
    base: &str,
    candidates: Vec<PriorWork>,
    descends: impl Fn(&str, &str) -> bool,
) -> Continuation {
    let candidates: Vec<PriorWork> = candidates
        .into_iter()
        .map(|mut work| {
            if descends(base, &work.head) {
                work.disposition = Disposition::Landed;
            }
            work
        })
        .collect();

    let live: Vec<&PriorWork> = candidates
        .iter()
        .filter(|work| work.disposition == Disposition::Reachable)
        .collect();

    if let Continuity::From(coordinate) = mode {
        let named = candidates.iter().find(|work| work.named_by(coordinate));
        return match named {
            Some(work) if work.disposition == Disposition::Landed => {
                Continuation::Fresh { prior: candidates }
            }
            Some(work) => Continuation::Adopt {
                adopted: work.clone(),
                prior: candidates.clone(),
            },
            None => Continuation::Unresolved {
                coordinate: coordinate.clone(),
                candidates,
            },
        };
    }

    if live.is_empty() {
        return Continuation::Fresh { prior: candidates };
    }
    if *mode == Continuity::Clean {
        return Continuation::Declined { prior: candidates };
    }

    let latest = live.iter().find(|work| {
        live.iter()
            .all(|other| other.job_id == work.job_id || descends(&work.head, &other.head))
    });
    match latest {
        Some(work) => Continuation::Adopt {
            adopted: (*work).clone(),
            prior: candidates.clone(),
        },
        None => Continuation::Undecided { candidates },
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriorCandidate {
    pub job_id: String,
    pub node_uri: Option<String>,
    pub branch: String,
    pub rejected: bool,
    pub superseded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ExecutionOrder {
    seq: Option<i64>,
    started_at: i64,
    id: String,
}

pub async fn prior_branch_bearing_jobs(
    db: &LocalDb,
    issue_id: &str,
    execution_id: &str,
) -> DbResult<Vec<PriorCandidate>> {
    let issue_id = issue_id.to_string();
    let execution_id = execution_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        let execution_id = execution_id.clone();
        Box::pin(async move {
            let mut identity = conn
                .query(
                    "SELECT p.key, i.number
                     FROM issues i JOIN projects p ON p.id = i.project_id
                     WHERE i.id = ?1 LIMIT 1",
                    params![issue_id.as_str()],
                )
                .await?;
            let (project_key, number) = match identity.next().await? {
                Some(row) => (row.text(0)?, row.i64(1)? as i32),
                None => return Ok(Vec::new()),
            };

            let mut rows = conn
                .query(
                    "SELECT j.id, j.branch, j.uri_segment, j.execution_id,
                            (SELECT mr.status FROM merge_requests mr
                              WHERE mr.source_branch = j.branch
                              ORDER BY mr.updated_at DESC LIMIT 1)
                     FROM jobs j
                     WHERE j.issue_id = ?1
                       AND j.parent_job_id IS NULL
                       AND j.branch IS NOT NULL
                     ORDER BY j.created_at DESC",
                    params![issue_id.as_str()],
                )
                .await?;
            struct MintedJob {
                job_id: String,
                branch: String,
                segment: Option<String>,
                execution_id: String,
                rejected: bool,
            }
            let mut minted: Vec<MintedJob> = Vec::new();
            let mut minting_executions: std::collections::HashSet<String> =
                std::collections::HashSet::new();
            while let Some(row) = rows.next().await? {
                let Some(execution) = row.opt_text(3)? else {
                    continue;
                };
                minting_executions.insert(execution.clone());
                minted.push(MintedJob {
                    job_id: row.text(0)?,
                    branch: row.text(1)?,
                    segment: row.opt_text(2)?,
                    execution_id: execution,
                    rejected: row.opt_text(4)?.as_deref() == Some("closed"),
                });
            }

            let mut execution_rows = conn
                .query(
                    "SELECT id, seq, started_at, json_extract(snapshot, '$.continuity'),
                            json_extract(snapshot, '$.cut') IS NOT NULL
                     FROM executions WHERE issue_id = ?1",
                    params![issue_id.as_str()],
                )
                .await?;
            let mut orders: HashMap<String, ExecutionOrder> = HashMap::new();
            let mut decisions: Vec<ExecutionOrder> = Vec::new();
            let mut current: Option<ExecutionOrder> = None;
            let mut cuts: HashMap<String, bool> = HashMap::new();
            while let Some(row) = execution_rows.next().await? {
                let id = row.text(0)?;
                cuts.insert(id.clone(), row.i64(4)? != 0);
                let order = ExecutionOrder {
                    seq: row.opt_i64(1)?,
                    started_at: row.i64(2)?,
                    id: id.clone(),
                };
                let decided = row
                    .opt_text(3)?
                    .is_some_and(|continuity| continuity != "auto")
                    && minting_executions.contains(&id);
                if id == execution_id {
                    current = Some(order);
                } else {
                    if decided {
                        decisions.push(order.clone());
                    }
                    orders.insert(id, order);
                }
            }
            let Some(current) = current else {
                return Ok(Vec::new());
            };
            let current_cut = cuts.get(&current.id).copied().unwrap_or(false);

            let boundary = decisions.into_iter().filter(|order| *order < current).max();

            let mut candidates: Vec<(ExecutionOrder, PriorCandidate)> = Vec::new();
            let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
            for job in minted {
                let MintedJob {
                    job_id,
                    branch,
                    segment,
                    execution_id,
                    rejected,
                } = job;
                let Some(order) = orders.get(&execution_id).cloned() else {
                    continue;
                };
                if order >= current {
                    continue;
                }
                if cuts.get(&execution_id).copied().unwrap_or(false) != current_cut {
                    continue;
                }
                if branch.is_empty() || !seen.insert(branch.clone()) {
                    continue;
                }
                let node_uri = match (segment, order.seq) {
                    (Some(segment), Some(seq)) => Some(cairn_uri::build_node_uri(
                        &project_key,
                        number,
                        seq as i32,
                        &segment,
                    )),
                    _ => None,
                };
                let superseded = boundary.as_ref().is_some_and(|boundary| order < *boundary);
                candidates.push((
                    order,
                    PriorCandidate {
                        job_id,
                        node_uri,
                        branch,
                        rejected,
                        superseded,
                    },
                ));
            }
            candidates.sort_by(|(left, _), (right, _)| right.cmp(left));
            Ok(candidates
                .into_iter()
                .map(|(_, candidate)| candidate)
                .collect())
        })
    })
    .await
}

pub async fn explicit_cross_issue_job(
    db: &LocalDb,
    issue_id: &str,
    coordinate: &str,
) -> DbResult<Option<PriorCandidate>> {
    let (project, number, exec_seq, node_id, by_branch) =
        match cairn_uri::parse_uri(coordinate.trim()) {
            Some(cairn_uri::CairnResource::Node {
                project,
                number,
                exec_seq,
                node_id,
            }) => (project, number, exec_seq, node_id, false),
            None if !coordinate.trim().starts_with("cairn:") => {
                (String::new(), 0, 0, String::new(), true)
            }
            _ => return Ok(None),
        };
    let issue_id = issue_id.to_string();
    let coordinate = coordinate.trim().to_string();
    db.read(move |conn| {
        let (issue_id, project, node_id, coordinate) = (
            issue_id.clone(),
            project.clone(),
            node_id.clone(),
            coordinate.clone(),
        );
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT j.id, j.branch,
                        (SELECT mr.status FROM merge_requests mr
                         WHERE mr.source_branch = j.branch
                         ORDER BY mr.updated_at DESC LIMIT 1)
                 FROM jobs j
                 JOIN executions e ON e.id = j.execution_id
                 JOIN issues source ON source.id = j.issue_id
                 JOIN projects p ON p.id = source.project_id
                 JOIN issues target ON target.project_id = p.id
                 WHERE target.id = ?1 AND source.id != target.id
                   AND e.issue_id = source.id
                   AND ((?6 = 0 AND lower(p.key) = ?2 AND source.number = ?3
                         AND e.seq = ?4 AND j.uri_segment = ?5)
                        OR (?6 = 1 AND j.branch = ?7))
                   AND j.parent_job_id IS NULL
                   AND j.branch IS NOT NULL AND j.branch != ''
                 LIMIT 2",
                    params![
                        issue_id,
                        project,
                        number,
                        exec_seq,
                        node_id,
                        by_branch as i64,
                        coordinate.as_str()
                    ],
                )
                .await?;
            let candidate = match rows.next().await? {
                Some(row) => Some(PriorCandidate {
                    job_id: row.text(0)?,
                    node_uri: (!by_branch).then_some(coordinate),
                    branch: row.text(1)?,
                    rejected: row.opt_text(2)?.as_deref() == Some("closed"),
                    superseded: false,
                }),
                None => None,
            };
            Ok(if rows.next().await?.is_some() {
                None
            } else {
                candidate
            })
        })
    })
    .await
}

pub fn resolve_heads(
    jj: &cairn_core_base::jj::JjEnv,
    store: &std::path::Path,
    candidates: Vec<PriorCandidate>,
) -> Vec<PriorWork> {
    candidates
        .into_iter()
        .filter_map(|candidate| {
            let head = cairn_core_base::jj::bookmark_commit(jj, store, &candidate.branch).or_else(
                || {
                    log::info!(
                    "[continuity] prior branch {} does not resolve in the store; nothing of it can \
                     be carried forward",
                    candidate.branch
                );
                    None
                },
            )?;
            Some(PriorWork {
                job_id: candidate.job_id,
                node_uri: candidate.node_uri,
                branch: candidate.branch,
                head,
                disposition: match (candidate.rejected, candidate.superseded) {
                    (true, _) => Disposition::Rejected,
                    (false, true) => Disposition::Superseded,
                    (false, false) => Disposition::Reachable,
                },
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(tag: &str) -> String {
        format!("{tag}{}", "0".repeat(40 - tag.len()))
    }

    fn ancestry(pairs: &[(&str, &str)]) -> impl Fn(&str, &str) -> bool {
        let owned: Vec<(String, String)> = pairs
            .iter()
            .map(|(tip, dest)| (commit(tip), commit(dest)))
            .collect();
        move |tip: &str, dest: &str| tip == dest || owned.iter().any(|(a, b)| a == tip && b == dest)
    }

    fn work(job: &str, seq: i64, head: &str) -> PriorWork {
        PriorWork {
            job_id: job.to_string(),
            node_uri: Some(format!("cairn://p/cairn/4602/{seq}/builder")),
            branch: format!("agent/cairn-4602-builder-{}", seq - 1),
            head: commit(head),
            disposition: Disposition::Reachable,
        }
    }

    #[test]
    fn the_head_that_contains_every_other_is_the_latest() {
        let outcome = decide(
            &Continuity::Auto,
            &commit("base"),
            vec![work("job-2", 2, "later"), work("job-1", 1, "early")],
            ancestry(&[("later", "base"), ("early", "base"), ("later", "early")]),
        );
        assert_eq!(outcome.adopt_head(), Some(commit("later").as_str()));
    }

    #[test]
    fn unrelated_heads_refuse_rather_than_discard_one() {
        let outcome = decide(
            &Continuity::Auto,
            &commit("base"),
            vec![work("job-2", 2, "forkb"), work("job-1", 1, "forka")],
            ancestry(&[("forka", "base"), ("forkb", "base")]),
        );
        assert_eq!(outcome.adopt_head(), None);
        outcome.refusal().expect("an undecidable topology blocks");
    }

    #[test]
    fn a_head_already_in_the_base_is_not_carried() {
        let outcome = decide(
            &Continuity::Auto,
            &commit("base"),
            vec![work("job-1", 1, "landed")],
            ancestry(&[("base", "landed")]),
        );
        assert_eq!(outcome.adopt_head(), None);
        assert!(outcome.refusal().is_none(), "nothing to decide");
        outcome.briefing().expect("the head is still named");
    }

    #[test]
    fn an_explicit_coordinate_settles_an_undecidable_topology() {
        let candidates = vec![work("job-2", 2, "forkb"), work("job-1", 1, "forka")];
        let relation = &[("forka", "base"), ("forkb", "base")];
        for coordinate in [
            "cairn://p/cairn/4602/1/builder",
            "agent/cairn-4602-builder-0",
            &commit("forka")[..8],
        ] {
            let outcome = decide(
                &Continuity::From(coordinate.to_string()),
                &commit("base"),
                candidates.clone(),
                ancestry(relation),
            );
            assert_eq!(
                outcome.adopt_head(),
                Some(commit("forka").as_str()),
                "`{coordinate}` should name execution 1's head"
            );
        }
    }

    #[test]
    fn an_explicit_coordinate_overrides_a_prior_classification_but_not_the_base() {
        for disposition in [Disposition::Superseded, Disposition::Rejected] {
            let mut set_aside = work("job-1", 1, "dead");
            set_aside.disposition = disposition;
            let outcome = decide(
                &Continuity::From("agent/cairn-4602-builder-0".to_string()),
                &commit("base"),
                vec![set_aside],
                ancestry(&[("dead", "base")]),
            );
            assert_eq!(
                outcome.adopt_head(),
                Some(commit("dead").as_str()),
                "an explicit decision reaches past {disposition:?}"
            );
        }

        let outcome = decide(
            &Continuity::From("agent/cairn-4602-builder-0".to_string()),
            &commit("base"),
            vec![work("job-1", 1, "landed")],
            ancestry(&[("base", "landed")]),
        );
        assert!(
            matches!(outcome, Continuation::Fresh { .. }),
            "a landed explicit source starts at the base rather than behind it"
        );
    }
}

#[cfg(test)]
mod enumeration_tests {
    use super::*;
    use crate::models::{
        ExecutionSnapshot, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
    };

    fn snapshot_with(continuity: Continuity) -> String {
        let mut snapshot = ExecutionSnapshot::new(
            RecipeSnapshot {
                id: "build".to_string(),
                name: "Build".to_string(),
                description: None,
                trigger: RecipeTrigger::Manual,
                nodes: vec![],
                edges: vec![],
            },
            Default::default(),
            Default::default(),
            TriggerContext {
                issue_id: Some("issue-1".to_string()),
                project_id: "proj-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        snapshot.continuity = continuity;
        snapshot.to_json().unwrap()
    }

    async fn seed(series: &[(i64, i64, Continuity, Option<&str>)]) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("continuity-enumeration.db").await;
        let series: Vec<(i64, i64, String, Option<String>)> = series
            .iter()
            .map(|(seq, started, continuity, branch)| {
                (
                    *seq,
                    *started,
                    snapshot_with(continuity.clone()),
                    branch.map(ToString::to_string),
                )
            })
            .collect();
        db.write(move |conn| {
            let series = series.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES ('proj-1','default','Proj','proj','/repo',1,1)",
                    (),
                ).await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-1','proj-1',4602,'Retry me','active',1,1)",
                    (),
                ).await?;
                for (seq, started, snapshot, branch) in &series {
                    let exec_id = format!("exec-{seq}");
                    conn.execute(
                        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, lifecycle)
                         VALUES (?1,'build','issue-1','proj-1','failed',?2,?3,?4,'superseded')",
                        params![exec_id.as_str(), started, seq, snapshot.as_str()],
                    ).await?;
                    if let Some(branch) = branch {
                        conn.execute(
                            "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, branch, created_at, updated_at)
                             VALUES (?1,?2,'builder-node','issue-1','proj-1','Builder','builder','failed',?3,?4,?4)",
                            params![format!("job-{seq}"), exec_id.as_str(), branch.as_str(), started],
                        ).await?;
                    }
                }
                Ok(())
            })
        })
        .await
        .unwrap();
        db
    }

    fn branches(candidates: &[PriorCandidate]) -> Vec<&str> {
        candidates.iter().map(|c| c.branch.as_str()).collect()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_successor_sees_its_predecessors_branch() {
        let db = seed(&[
            (1, 10, Continuity::Auto, Some("agent/b-0")),
            (2, 20, Continuity::Auto, None),
        ])
        .await;
        let found = prior_branch_bearing_jobs(&db, "issue-1", "exec-2")
            .await
            .unwrap();
        assert_eq!(
            found[0].node_uri.as_deref(),
            Some("cairn://p/proj/4602/1/builder"),
            "the immutable node reference names the execution that left the work"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_clean_decision_still_binds_the_retry_after_it() {
        let db = seed(&[
            (1, 10, Continuity::Auto, Some("agent/b-0")),
            (2, 20, Continuity::Clean, Some("agent/b-1")),
            (3, 30, Continuity::Auto, None),
        ])
        .await;
        let found = prior_branch_bearing_jobs(&db, "issue-1", "exec-3")
            .await
            .unwrap();

        assert_eq!(
            branches(&found),
            vec!["agent/b-1", "agent/b-0"],
            "both are still ENUMERATED — supersession is never silence"
        );
        assert!(
            found[1].superseded,
            "execution 1's head stays on the far side of execution 2's decision"
        );
        assert!(
            !found[0].superseded,
            "the deciding execution's own branch is not superseded by its own decision"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_decision_that_never_minted_a_branch_draws_no_boundary() {
        let db = seed(&[
            (1, 10, Continuity::Auto, Some("agent/b-0")),
            (2, 20, Continuity::From("agent/typo".to_string()), None),
            (3, 30, Continuity::Auto, None),
        ])
        .await;
        let found = prior_branch_bearing_jobs(&db, "issue-1", "exec-3")
            .await
            .unwrap();
        assert_eq!(branches(&found), vec!["agent/b-0"]);
        assert!(
            !found[0].superseded,
            "a request that failed must not suppress a predecessor's real commits"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_later_decision_does_not_reach_backwards() {
        let db = seed(&[
            (1, 10, Continuity::Auto, Some("agent/b-0")),
            (2, 20, Continuity::Auto, None),
            (3, 30, Continuity::Clean, Some("agent/b-2")),
        ])
        .await;
        let found = prior_branch_bearing_jobs(&db, "issue-1", "exec-2")
            .await
            .unwrap();
        assert_eq!(branches(&found), vec!["agent/b-0"]);
        assert!(!found[0].superseded);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_legacy_sequenceless_row_orders_transitively_against_sequenced_ones() {
        let db = seed(&[
            (1, 300, Continuity::Auto, Some("agent/b-0")),
            (2, 100, Continuity::Auto, Some("agent/b-1")),
        ])
        .await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, lifecycle)
                     VALUES ('exec-legacy','build','issue-1','proj-1','failed',200,NULL,'{}','superseded')",
                    (),
                ).await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, branch, created_at, updated_at)
                     VALUES ('job-legacy','exec-legacy','builder-node','issue-1','proj-1','Builder','builder','failed','agent/legacy',200,200)",
                    (),
                ).await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        let found = prior_branch_bearing_jobs(&db, "issue-1", "exec-2")
            .await
            .unwrap();
        assert_eq!(
            branches(&found),
            vec!["agent/b-0", "agent/legacy"],
            "an unsequenced row is older than every sequenced one, whatever its clock said"
        );

        let from_legacy = prior_branch_bearing_jobs(&db, "issue-1", "exec-legacy")
            .await
            .unwrap();
        assert!(from_legacy.is_empty(), "got {:?}", branches(&from_legacy));
    }
}
