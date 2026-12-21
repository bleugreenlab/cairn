use std::collections::BTreeSet;

use crate::execution::check_parsers::is_test_runner_parser;
use crate::execution::checks::StoredCompileEvidence;
use crate::execution::checks_main::{self, CadenceRow, CadenceVerdict, TestOutcome};
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::RowExt;

pub use cairn_domain::merge_queue::{ExactBaseEvidence, FailureIdentity, FailureKind, LaneVerdict};

pub(crate) struct ObservationRead {
    pub(crate) suite: String,
    pub(crate) row: CadenceRow,
    // WHY: an observation does not store its command.
    per_test: bool,
    pub(crate) deferred: i64,
    pub(crate) reusable: bool,
    pub(crate) schema_version: i64,
    pub(crate) verdict_environment_hash: Option<String>,
    compile: Option<StoredCompileEvidence>,
    failure_signature: Option<String>,
    retried_tests: BTreeSet<String>,
}

pub(crate) async fn read_observation(
    db: &LocalDb,
    observation_id: &str,
) -> Result<Option<ObservationRead>, String> {
    let Some((
        suite,
        project_key,
        deferred,
        reusable,
        schema_version,
        compile,
        signature,
        parser,
        verdict_environment_hash,
    )) = db
        .query_opt(
            "SELECT o.check_name, COALESCE(p.key, o.project_id), COALESCE(o.deferred_count, 0),
                    o.reusable, o.result_schema_version, o.compile_diagnostic_json,
                    o.failure_signature, json_extract(o.verdict_result_json, '$.parser'),
                    o.verdict_environment_hash
               FROM check_result_observations o LEFT JOIN projects p ON p.id = o.project_id
              WHERE o.id = ?1",
            (observation_id.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.i64(2)?,
                    row.i64(3)? != 0,
                    row.i64(4)?,
                    row.opt_text(5)?,
                    row.opt_text(6)?,
                    row.opt_text(7)?,
                    row.opt_text(8)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let names = |executor: &str| executor.to_string();
    let row = checks_main::load_row(db, &project_key, observation_id, &names).await?;
    let retried_tests = db
        .query_all(
            "SELECT test_id FROM check_test_results
              WHERE observation_id = ?1 AND (flaky = 1 OR COALESCE(attempt_count, 1) > 1)",
            (observation_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .collect();
    Ok(Some(ObservationRead {
        per_test: parser.as_deref().is_some_and(is_test_runner_parser) || !row.tests.is_empty(),
        suite,
        row,
        deferred,
        reusable,
        schema_version,
        verdict_environment_hash,
        compile: compile.and_then(|json| serde_json::from_str(&json).ok()),
        failure_signature: signature,
        retried_tests,
    }))
}

impl ObservationRead {
    pub(crate) fn classified(&self) -> CadenceVerdict {
        let kind = match self.per_test {
            true => checks_main::LaneVerdict::PerTest,
            false => checks_main::LaneVerdict::Exit,
        };
        kind.classify(self.row.clone())
    }

    fn identity(&self, kind: FailureKind) -> FailureIdentity {
        FailureIdentity {
            suite: self.suite.clone(),
            platform: self.row.platform.clone(),
            kind,
        }
    }

    fn compile_failures(&self) -> BTreeSet<FailureIdentity> {
        let Some(StoredCompileEvidence::Failed {
            fingerprint,
            diagnostics,
            ..
        }) = &self.compile
        else {
            return BTreeSet::new();
        };
        let crates = fingerprint
            .as_ref()
            .map(|fingerprint| fingerprint.crates.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        let together = crates.join(",");
        let kinds: Vec<FailureKind> = if !diagnostics.is_empty() {
            diagnostics
                .iter()
                .map(|diagnostic| FailureKind::Compile {
                    krate: diagnostic
                        .package
                        .clone()
                        .unwrap_or_else(|| together.clone()),
                    code: diagnostic.code.clone(),
                    primary_span: Some(format!(
                        "{}:{}",
                        diagnostic.primary.file, diagnostic.primary.line
                    )),
                })
                .collect()
        } else if let Some(fingerprint) = fingerprint.as_ref().filter(|f| !f.diagnostics.is_empty())
        {
            fingerprint
                .diagnostics
                .iter()
                .map(|diagnostic| FailureKind::Compile {
                    krate: together.clone(),
                    code: Some(diagnostic.code.clone()).filter(|code| !code.is_empty()),
                    primary_span: diagnostic
                        .sites
                        .first()
                        .map(|(file, line, _)| format!("{file}:{line}")),
                })
                .collect()
        } else {
            crates
                .into_iter()
                .map(|krate| FailureKind::Compile {
                    krate,
                    code: None,
                    primary_span: None,
                })
                .collect()
        };
        kinds.into_iter().map(|kind| self.identity(kind)).collect()
    }

    pub(crate) fn failures(&self) -> BTreeSet<FailureIdentity> {
        let mut failures = self.compile_failures();
        failures.extend(
            self.row
                .tests
                .iter()
                .filter(|(_, outcome)| matches!(outcome, TestOutcome::Failed(_)))
                .map(|(id, _)| self.identity(FailureKind::Test { id: id.clone() })),
        );
        if let Some(audit) = &self.row.plan_audit {
            failures.extend(
                audit
                    .findings
                    .keys()
                    .filter(|finding| audit.gates(finding))
                    .map(|finding| {
                        self.identity(FailureKind::Audit {
                            id: finding.clone(),
                        })
                    }),
            );
        }
        let red = !self.row.verdict_passed || self.row.exit_code != 0;
        if failures.is_empty() && red && !self.per_test {
            let id = self
                .failure_signature
                .clone()
                .unwrap_or_else(|| format!("exit {}", self.row.exit_code));
            failures.insert(self.identity(FailureKind::Lint { id }));
        }
        failures
    }

    pub(crate) fn lane_verdict(&self) -> LaneVerdict {
        let infrastructure = |reason: String| LaneVerdict::Infrastructure { reason };
        let classified = self.classified();
        if let CadenceVerdict::Death { cause, .. } = &classified {
            return infrastructure(cause.clone());
        }
        if let Some(kind) = &self.row.failure_kind {
            return infrastructure(format!("the run ended with a {} failure", kind.as_str()));
        }
        if !self.compile_failures().is_empty() {
            return LaneVerdict::Red {
                failures: self.failures(),
            };
        }
        if self.deferred > 0 {
            return infrastructure(format!("{} tests were deferred", self.deferred));
        }
        match classified {
            CadenceVerdict::Complete(_) => {}
            CadenceVerdict::NoVerdict { cause, .. } => return infrastructure(cause),
            other => return infrastructure(format!("not a verdict: {other:?}")),
        }
        let failures = self.failures();
        if !failures.is_empty() {
            return LaneVerdict::Red { failures };
        }
        if !self.retried_tests.is_empty() {
            return LaneVerdict::FlakyGreen {
                retried_tests: self.retried_tests.clone(),
            };
        }
        LaneVerdict::StrictGreen
    }
}

pub(crate) async fn lane_verdict(
    db: &LocalDb,
    observation_id: Option<&str>,
) -> Result<LaneVerdict, String> {
    let Some(id) = observation_id else {
        return Ok(LaneVerdict::Infrastructure {
            reason: "the lane recorded no observation".into(),
        });
    };
    Ok(match read_observation(db, id).await? {
        Some(read) => read.lane_verdict(),
        None => LaneVerdict::Infrastructure {
            reason: format!("observation {id} does not exist"),
        },
    })
}

#[cfg(test)]
pub(crate) mod tests;
