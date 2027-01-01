use cairn_core::models::ContributionTarget;
use cairn_core::upstream::CheckedContribution;

#[test]
fn the_reply_says_what_was_adopted() {
    let checked = CheckedContribution {
        project_id: "p".into(),
        target: ContributionTarget {
            contribution_id: "c".into(),
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            head_repository: "bleugreen/omlx".into(),
            head_ref: "perf/x".into(),
            base_ref: "main".into(),
        },
        title: "Prefill".into(),
        head_sha: "0123456789abcdef".repeat(2),
        origin_owner: "bleugreen".into(),
    };
    assert_eq!(
        checked.adopting(),
        "Adopting jundot/omlx#5780 'Prefill': head bleugreen:perf/x at 0123456789ab, base \
             jundot/omlx:main; waiting for the operator's adopt acceptance."
    );
    assert!(checked.would_adopt().contains("Nothing was written"));
}
