use cairn_common::requests::ContributionAct;
use cairn_core::models::ContributionTarget;
use cairn_core::operator_requests::upstream_contribution::*;
use serde_json::json;

fn filing(act: ContributionAct) -> Filing {
    Filing {
        act,
        project_id: "p".into(),
        execution_id: "e".into(),
        contribution: ContributionTarget {
            contribution_id: "c".into(),
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            head_repository: "bleugreen/omlx".into(),
            head_ref: "perf/x".into(),
            base_ref: "main".into(),
        },
        branch: (act == ContributionAct::Update).then(|| "agent/x".into()),
        reply: None,
    }
}

#[test]
fn flat_draft_keys_lift_only_on_a_contribution_filing() {
    let mut filing = json!({"kind": "upstream_contribution", "act": "comment",
        "inReplyTo": "u", "body": "b", "rationale": "r"});
    lift_filing(&mut filing).unwrap();
    assert_eq!(filing["draft"], json!({"inReplyTo": "u", "body": "b"}));
    assert!(filing.get("body").is_none());
    let mut other = json!({"kind": "rebuild", "title": "t", "rationale": "r"});
    lift_filing(&mut other).unwrap();
    assert_eq!(other["title"], "t");
    let mut both = json!({"kind": "upstream_contribution", "title": "t", "draft": {}});
    assert!(lift_filing(&mut both).is_err());
}

#[test]
fn a_filing_round_trips_only_in_its_canonical_form() {
    let encoded = encode(&filing(ContributionAct::Update)).unwrap();
    assert_eq!(
        decode(Some(&encoded)).unwrap(),
        filing(ContributionAct::Update)
    );
    assert!(decode(Some(&format!(" {encoded}"))).is_err());
    assert!(decode(None).is_err());
    assert_ne!(
        coalescing_key(&filing(ContributionAct::Adopt)),
        coalescing_key(&filing(ContributionAct::Update))
    );
}
