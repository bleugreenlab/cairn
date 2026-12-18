use std::path::Path;

use crate::config::project_settings::LandingRegenerateRule;
use crate::orchestrator::merge_queue::scope::{classify, GitTree, ScopeConfig};
use crate::orchestrator::merge_queue::screen::{screen, CandidateIdentity, ScreenMember};
use crate::orchestrator::merge_queue::seal::{
    seal, CandidateRegenerator, RegeneratedPaths, SealedCandidate,
};

struct NoRegeneration;

impl CandidateRegenerator for NoRegeneration {
    fn regenerate(
        &self,
        rule: &LandingRegenerateRule,
        _commit: &str,
    ) -> Result<RegeneratedPaths, String> {
        Err(format!(
            "no regeneration was expected ({})",
            rule.paths.join(" ")
        ))
    }
}

pub fn seal_members(git_dir: &Path, base: &str, members: &[(&str, &str)]) -> SealedCandidate {
    let identity = CandidateIdentity {
        name: "Cairn merge queue".into(),
        email: "queue@cairn.invalid".into(),
        timestamp: 1_765_000_000,
    };
    let heads: Vec<ScreenMember> = members
        .iter()
        .map(|(entry_id, head_sha)| ScreenMember {
            entry_id: (*entry_id).to_string(),
            head_sha: (*head_sha).to_string(),
        })
        .collect();
    let candidate = screen(git_dir, base, &heads, &identity).expect("the members screen");
    assert_eq!(
        candidate.included().count(),
        members.len(),
        "every member screens in: {:?}",
        candidate.members
    );
    let config = ScopeConfig::in_tree(&GitTree::read(git_dir, base).expect("the base reads"));
    let admitted = classify(
        git_dir,
        base,
        &candidate.tip,
        config.as_ref(),
        config.as_ref(),
    )
    .expect("the candidate classifies");
    seal(git_dir, &candidate, &identity, &admitted, &NoRegeneration)
        .unwrap_or_else(|refusal| panic!("the candidate seals: {refusal:?}"))
}
