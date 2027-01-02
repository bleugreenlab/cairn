use super::*;
use std::path::Path;

const Q8_CONTRIBUTION: &str = r#"
upstream:
  repository: ignored/wrong-parent
  defaultBranch: ignored-branch
futureField: { ignored: true }
contribution:
  body:
    source: upstream-template
    path: .github/pull_request_template.md
  humanFields:
    - name: tldr
      anchor: { heading: "TLDR" }
      obtain: operator
      required: true
  checkboxes: agent-fills-verified
  checks:
    - name: tests
      command: pytest -q
  commits:
    shape: squash
    signoff: false
    message: free
    branchPrefix: ""
  links:
    issue: optional
    contributorAgreement: none
    aiDisclosure: { required: false, text: "" }
  draft: false
"#;

#[test]
fn contribution_q8_round_trip_and_defaults() {
    let (absent, _) = parse_project_settings("upstream: ignored\n").unwrap();
    assert!(absent.contribution.is_none());
    let (empty, _) = parse_project_settings("contribution: {}\n").unwrap();
    let default = empty.contribution.unwrap();
    assert_eq!(default, ContributionSettings::default());
    assert_eq!(
        serde_json::to_value(default).unwrap(),
        serde_json::json!({
            "body": {"source": "freeform"},
            "humanFields": [],
            "checkboxes": "leave-for-operator",
            "checks": [],
            "commits": {"shape": "preserve", "signoff": false, "message": "free"},
            "links": {
                "issue": "none", "contributorAgreement": "none",
                "aiDisclosure": {"required": false, "text": ""}
            },
            "draft": false
        })
    );

    for (declaration, expected) in [
        ("none", ContributorAgreement::None),
        (
            "{ kind: cla, note: Sign once }",
            ContributorAgreement::Agreement(ContributorAgreementNote {
                kind: ContributorAgreementKind::Cla,
                note: "Sign once".into(),
            }),
        ),
        (
            "{ kind: dco, note: Sign every commit }",
            ContributorAgreement::Agreement(ContributorAgreementNote {
                kind: ContributorAgreementKind::Dco,
                note: "Sign every commit".into(),
            }),
        ),
    ] {
        let yaml = Q8_CONTRIBUTION.replace(
            "contributorAgreement: none",
            &format!("contributorAgreement: {declaration}"),
        );
        let (file, needs_migration) = parse_project_settings(&yaml).unwrap();
        assert!(!needs_migration);
        assert!(file.default_branch.is_none());
        assert!(file.checks.is_none());
        let contribution = file.contribution.as_ref().unwrap();
        assert_eq!(contribution.links.contributor_agreement, expected);
        let saved = serde_yaml::to_value(&file).unwrap();
        let original: serde_yaml::Value = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(saved["contribution"], original["contribution"]);
        let round_trip = serde_yaml::to_string(&saved).unwrap();
        let (reopened, _) = parse_project_settings(&round_trip).unwrap();
        assert_eq!(file.contribution, reopened.contribution);
    }
}

#[test]
fn contribution_diagnostics_name_the_field_and_its_container() {
    for (field, parent, replacement) in [
        ("drafft", "contribution", ("draft: false", "drafft: false")),
        ("paht", "contribution.body", ("path:", "paht:")),
        (
            "requird",
            "contribution.humanFields[0]",
            ("required: true", "requird: true"),
        ),
        (
            "heding",
            "contribution.humanFields[0].anchor",
            ("heading:", "heding:"),
        ),
        ("comand", "contribution.checks[0]", ("command:", "comand:")),
        ("signof", "contribution.commits", ("signoff:", "signof:")),
        ("isssue", "contribution.links", ("issue:", "isssue:")),
        (
            "kindd",
            "contribution.links.contributorAgreement",
            (
                "contributorAgreement: none",
                "contributorAgreement: { kindd: cla, note: Sign once }",
            ),
        ),
        ("txt", "contribution.links.aiDisclosure", ("text:", "txt:")),
    ] {
        let yaml = Q8_CONTRIBUTION.replace(replacement.0, replacement.1);
        let error = parse_project_settings(&yaml).unwrap_err();
        assert!(error.contains(parent) && error.contains(field), "{error}");
    }

    for (path, old, new) in [
        ("body.source", "upstream-template", "upstreamTemplate"),
        ("humanFields[0].obtain", "obtain: operator", "obtain: agent"),
        ("checkboxes", "agent-fills-verified", "fill-all"),
        ("commits.shape", "shape: squash", "shape: merge"),
        ("commits.message", "message: free", "message: random"),
        ("links.issue", "issue: optional", "issue: always"),
        (
            "links.contributorAgreement",
            "contributorAgreement: none",
            "contributorAgreement: waived",
        ),
        (
            "links.contributorAgreement.kind",
            "contributorAgreement: none",
            "contributorAgreement: { kind: unknown, note: Sign once }",
        ),
    ] {
        let error = parse_project_settings(&Q8_CONTRIBUTION.replace(old, new)).unwrap_err();
        assert!(error.contains(&format!("contribution.{path}")), "{error}");
    }
}

#[test]
fn contribution_rejects_invalid_paths_and_ambiguous_names() {
    for body in [
        "{ source: upstream-template }",
        "{ source: file }",
        "{ source: freeform, path: template.md }",
        "{ source: freeform, path: null }",
        "{ source: file, path: '' }",
        "{ source: file, path: /absolute.md }",
        "{ source: file, path: C:/absolute.md }",
        "{ source: file, path: drafts/../template.md }",
        r"{ source: file, path: 'drafts\template.md' }",
        "{ source: file, path: drafts/ }",
        "{ source: file, path: drafts./template.md }",
        "{ source: file, path: drafts/AUX.md }",
    ] {
        let error =
            parse_project_settings(&format!("contribution: {{ body: {body} }}")).unwrap_err();
        assert!(
            error.contains("contribution.body") && error.contains("path"),
            "{error}"
        );
    }
    let (file, _) = parse_project_settings(
        "contribution: { body: { source: file, path: drafts/template.md } }",
    )
    .unwrap();
    assert_eq!(
        file.contribution.unwrap().body.source,
        ContributionBodySource::File
    );

    for (block, path) in [
        ("humanFields: [{name: ' ', anchor: {heading: TLDR}, obtain: operator, required: true}]", "humanFields[0].name"),
        ("humanFields: [{name: tldr, anchor: {heading: ' '}, obtain: operator, required: true}]", "humanFields[0].anchor.heading"),
        ("humanFields: [{name: tldr, anchor: {heading: TLDR}, obtain: operator, required: true}, {name: tldr, anchor: {heading: Summary}, obtain: operator-confirms-agent-draft, required: false}]", "humanFields[1].name"),
        ("checks: [{name: '', command: pytest}]", "checks[0].name"),
        ("checks: [{name: tests, command: ' ' }]", "checks[0].command"),
        ("checks: [{name: tests, command: pytest}, {name: tests, command: other}]", "checks[1].name"),
    ] {
        let error =
            parse_project_settings(&format!("contribution:\n  {block}")).unwrap_err();
        assert!(error.contains(&format!("contribution.{path}")), "{error}");
    }
}

#[test]
fn contribution_suites_are_outside_the_cadence_contract() {
    let (file, _) = parse_project_settings(
        "checks: { ordinary: { command: 'true' } }\ncontribution: { checks: [{ name: lint, command: 'true' }] }",
    )
    .unwrap();
    let contract = checks_contract_from(file).unwrap();
    assert_eq!(contract.checks.len(), 1);
    assert!(contract.checks.contains_key("ordinary"));
    let refused =
        parse_project_settings("checks: { 'contribution:lint': { command: 'true' } }").unwrap_err();
    assert!(refused.contains("prefix is reserved"), "{refused}");
    let refused =
        parse_project_settings("contribution: { checks: [{ name: ' lint ', command: 'true' }] }")
            .unwrap_err();
    assert!(refused.contains("surrounding whitespace"), "{refused}");
}

#[test]
fn contribution_rebase_refuses_to_combine_concurrent_replacements() {
    let path = Path::new("config.yaml");
    let base = b"contribution: {}\n";
    let ours = b"contribution: {draft: true}\n";
    let head = b"contribution: {commits: {signoff: true}}\n";
    match rebase_project_settings(path, Some(base), ours, Some(head)) {
        Err(SettingsRebaseError::Conflict(keys)) => assert_eq!(keys, ["contribution"]),
        other => panic!("expected a conflict, got {other:?}"),
    }
}
