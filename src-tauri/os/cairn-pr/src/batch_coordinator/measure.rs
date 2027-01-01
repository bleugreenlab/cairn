use std::collections::{BTreeSet, HashMap};
use std::sync::{LazyLock, Mutex};

use cairn_core::execution::batched_merge::batched_merge_settings;
use cairn_core::execution::checks::handoff;
use cairn_core::internal::orchestrator::landing::batch_facts::{self, PullFacts};
use cairn_core::models::WaitingPull;
use cairn_core_base::batch_merge_members::{self as members, BatchMember};

use super::{lock, Project};

type Measured = HashMap<String, (String, PullFacts, BTreeSet<String>)>;
static MEASURED: LazyLock<Mutex<HashMap<String, Measured>>> = LazyLock::new(Default::default);

pub(crate) struct Waiting<'a> {
    pub(crate) id: &'a str,
    pub(crate) head: &'a str,
    pub(crate) enrolled_at: i64,
}

pub(crate) fn measured_pool<'a>(
    project_id: &str,
    waiting: impl IntoIterator<Item = Waiting<'a>>,
) -> Option<Vec<WaitingPull>> {
    let measured = lock(&MEASURED);
    let known = measured.get(project_id)?;
    waiting
        .into_iter()
        .map(|member| {
            let (_, facts, suites) = known.get(member.head)?;
            Some(WaitingPull {
                id: member.id.to_owned(),
                enrolled_at: member.enrolled_at,
                lines: facts.lines,
                suites: suites.clone(),
                areas: facts.areas.clone(),
            })
        })
        .collect()
}

fn pool_of(project_id: &str, waiting: &[BatchMember]) -> Option<Vec<WaitingPull>> {
    measured_pool(
        project_id,
        waiting.iter().map(|member| Waiting {
            id: &member.request.id,
            head: &member.request.head_sha,
            enrolled_at: member.enrolled_at,
        }),
    )
}

impl Project<'_> {
    pub(super) async fn measure_waiting(&self) -> Result<(), String> {
        if batched_merge_settings(self.orch, self.id).await?.enabled {
            let waiting = members::waiting(&self.db, self.id).await?;
            if !waiting.is_empty() {
                self.measure(&waiting).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn measure(
        &self,
        waiting: &[BatchMember],
    ) -> Result<Vec<WaitingPull>, String> {
        let tip = batch_facts::target_tip(self.orch, self.id, &self.target).await?;
        let mut known = lock(&MEASURED).get(self.id).cloned().unwrap_or_default();
        let before = pool_of(self.id, waiting);
        let (mut kept, mut pulls) = (Measured::new(), Vec::new());
        for member in waiting {
            let head = &member.request.head_sha;
            let measured = match known.remove(head).filter(|(base, ..)| *base == tip) {
                Some(measured) => Ok(measured),
                None => {
                    async {
                        let facts = batch_facts::pull_facts(self.orch, self.id, &tip, head).await?;
                        let suites =
                            handoff::member_batch_suites(self.orch, &member.job_id, head).await?;
                        Ok::<_, String>((tip.clone(), facts, suites.into_iter().collect()))
                    }
                    .await
                }
            };
            match measured {
                Ok(measured) => {
                    pulls.push(WaitingPull {
                        id: member.request.id.clone(),
                        enrolled_at: member.enrolled_at,
                        lines: measured.1.lines,
                        suites: measured.2.clone(),
                        areas: measured.1.areas.clone(),
                    });
                    kept.insert(head.clone(), measured);
                }
                // WHY: one unreadable pull request must not hold back every other one.
                Err(error) => log::warn!(
                    "Batch member {} is left out of this pass: {error}",
                    member.request.id
                ),
            }
        }
        lock(&MEASURED).insert(self.id.to_owned(), kept);
        if pool_of(self.id, waiting) != before {
            self.changed("batch_merge_members");
        }
        Ok(pulls)
    }
}
