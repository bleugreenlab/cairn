use std::path::PathBuf;

use cairn_common::requests::{OperatorRequest, RequestState, SegmentAuthor, SegmentPart};

use super::fenced_command_acceptance::{accept_as, device_owner};
use super::*;
use crate::models::{ForkSource, UpstreamCut};
use crate::upstream_contributions::cut::{self, CutHead, OpenFiling};
use crate::upstream_contributions::testing::Fork;
use cairn_core_base::jj::tests::git_stdout;

const BRANCH: &str = "agent/project-1-builder-1";
const FORK_BRANCH: &str = "cairn/1-request";
const TITLE: &str = "Port the prefill cache";
const DISCLOSURE: &str = "Written with AI assistance.";
const CONFIG: &str = r#"contribution:
  humanFields:
    - name: tldr
      anchor:
        heading: TL;DR
      obtain: operator
      required: true
  links:
    aiDisclosure:
      required: true
      text: Written with AI assistance.
"#;

struct Open {
    orch: Orchestrator,
    fork: Fork,
    github: PathBuf,
    head: String,
    cut: UpstreamCut,
    pr_node: String,
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn serve_github(fork: &Fork) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let dir = fork.root.path().join("github");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("account.json"), r#"{"id":42,"login":"bleugreen"}"#).unwrap();
    std::fs::write(dir.join("pulls.json"), "[]").unwrap();
    let script = dir.join("gh");
    std::fs::write(
        &script,
        format!(
            r#"#!/bin/sh
d='{dir}'
printf '%s\n' "$*" >> "$d/log"
case "$*" in
  *"api user"*) cat "$d/account.json" ;;
  *"pr create"*)
    prev=''; title=''; base=''; draft=0
    for a in "$@"; do
      if [ "$prev" = "--body-file" ]; then cp "$a" "$d/body"; fi
      if [ "$prev" = "--title" ]; then title="$a"; fi
      if [ "$prev" = "--base" ]; then base="$a"; fi
      if [ "$a" = "--draft" ]; then draft=1; fi
      prev="$a"
    done
    if [ -f "$d/fail-create" ]; then echo 'create refused' >&2; exit 1; fi
    if [ -f "$d/instead.json" ]; then
      cp "$d/instead.json" "$d/pulls.json"; echo 'a pull request already exists' >&2; exit 1
    fi
    head=$(git --git-dir='{origin}' rev-parse refs/heads/{branch})
    python3 - "$d" "$head" "$title" "$base" "$draft" <<'PY'
import json, sys
d, head, title, base, draft = sys.argv[1:6]
body = open(d + "/body").read()
json.dump([{{"number": 77, "html_url": "https://github.com/{upstream}/pull/77",
  "title": title, "body": body, "state": "open", "draft": draft == "1", "merged_at": None,
  "head": {{"sha": head}}, "base": {{"ref": base}}, "user": {{"id": 42, "login": "bleugreen"}}}}],
  open(d + "/pulls.json", "w"))
PY
    if [ -f "$d/fail-after-create" ]; then echo 'connection reset' >&2; exit 1; fi
    ;;
  *pulls*)
    if [ -f "$d/fail-list" ]; then echo 'HTTP 502' >&2; exit 1; fi
    cat "$d/pulls.json" ;;
esac
"#,
            dir = dir.display(),
            origin = fork.origin.display(),
            branch = FORK_BRANCH,
            upstream = fork.upstream,
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    crate::github::cli::testing::serve_pr_reads(&fork.upstream, script);
    dir
}

async fn approved_cut() -> Option<Open> {
    cut_with_config(CONFIG).await
}

async fn cut_with_config(config: &str) -> Option<Open> {
    let orch = fixture().await;
    let fork =
        crate::upstream_contributions::testing::fork_with_config(&orch, "project", Some(config))
            .await?;
    let github = serve_github(&fork);
    sql(
        &orch,
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('source','project',2,'Prefill','resolved',1,1)",
    )
    .await;
    let landing = git_stdout(&fork.checkout, &["rev-parse", "main"]);
    let source = ForkSource {
        commit: landing,
        issue_id: "source".into(),
        issue_ref: "project/2".into(),
        title: "Prefill".into(),
    };
    let cut = UpstreamCut {
        upstream_branch: "main".into(),
        sources: vec![source.clone()],
        onto: None,
    };
    use crate::models::{ExecutionSettings, RecipeDefinition};

    let yaml = include_str!("../../../../../packs/core/recipes/build.yaml");
    let RecipeDefinition::Preset(preset) = RecipeDefinition::parse(yaml).unwrap() else {
        panic!("build must be a preset");
    };
    let settings = ExecutionSettings::default()
        .resolve(&preset.execution)
        .unwrap();
    let recipe = preset.compile(&settings, None).unwrap();
    let mut snapshot = crate::models::ExecutionSnapshot::new(
        crate::models::RecipeSnapshot {
            id: recipe.id,
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        Default::default(),
        Default::default(),
        crate::models::TriggerContext {
            issue_id: Some("issue".to_string()),
            project_id: "project".to_string(),
            trigger_type: crate::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    let node = |name: &str| {
        snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| node.name == name)
            .unwrap()
            .id
            .clone()
    };
    let (builder_node, review_node) = (node("Builder"), node("Review"));
    let pr_node = snapshot
        .recipe
        .nodes
        .iter()
        .find(|node| node.node_type == cairn_db::models::RecipeNodeType::Pr)
        .expect("the build recipe has a PR node")
        .id
        .clone();
    snapshot.cut = Some(cut.clone());
    orch.db
        .local
        .execute(
            "UPDATE executions SET snapshot=?1 WHERE id='execution'",
            (snapshot.to_json().unwrap(),),
        )
        .await
        .unwrap();
    fork.jj
        .run(
            &fork.store,
            &["bookmark", "create", BRANCH, "-r", "main@upstream"],
            "the cut branch",
        )
        .unwrap();
    let workspace = fork.root.path().join("cut");
    cairn_core_base::jj::add_workspace(&fork.jj, &fork.store, &workspace, BRANCH, BRANCH, None)
        .unwrap();
    std::fs::write(workspace.join("prefill.rs"), "pub fn prefill() {}\n").unwrap();
    cairn_core_base::jj::seal(
        &fork.jj,
        &workspace,
        &format!("Port the prefill\n\n{}", cut::fork_commit_trailer(&source)),
        None,
    )
    .unwrap();
    let head = cairn_core_base::jj::bookmark_commit(&fork.jj, &fork.store, BRANCH).unwrap();
    orch.db
        .local
        .execute_script(format!(
            "UPDATE jobs SET branch='{BRANCH}', recipe_node_id='{builder_node}', \
               base_branch='main@upstream' WHERE id='job';
             INSERT INTO jobs(id,execution_id,recipe_node_id,parent_job_id,issue_id,project_id,node_name,status,branch,created_at,updated_at,uri_segment)
               VALUES('reviewer','execution','{review_node}','job','issue','project','Review','idle','{BRANCH}',1,1,'review');"
        ))
        .await
        .unwrap();
    Some(Open {
        orch,
        fork,
        github,
        head,
        cut,
        pr_node,
    })
}

async fn approve(fx: &Open, head: &str) {
    fx.orch
        .db
        .local
        .execute(
            "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version,
                    output_name, created_at, updated_at, written_at_commit, written_by_job_id)
             SELECT ?1, 'reviewer', 'review-verdict', 1, ?2, COALESCE(MAX(version), 0) + 1,
                    'verdict', ?3, ?3, ?4, 'reviewer'
               FROM artifacts WHERE job_id = 'reviewer' AND output_name = 'verdict'",
            (
                uuid::Uuid::new_v4().to_string(),
                r#"{"verdict":"approved"}"#.to_string(),
                now_ms(),
                head.to_string(),
            ),
        )
        .await
        .unwrap();
}

async fn file_open(fx: &Open) -> OpenFiling {
    file_open_on(fx, None).await
}

fn upstream_tip(fx: &Open) -> String {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                cairn_core_base::jj::remote_bookmark_target(
                    &fx.fork.store,
                    cairn_core_base::jj::READ_ONLY_REMOTE,
                    "main",
                )
                .unwrap()
                .unwrap()
            })
            .join()
            .unwrap()
    })
}

async fn file_open_on(fx: &Open, stack: Option<crate::models::StackBase>) -> OpenFiling {
    let store = fx.fork.store.clone();
    let (cut_read, head) = (fx.cut.clone(), fx.head.clone());
    let upstream_tip = upstream_tip(fx);
    let provenance = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                cut::verify_fork_provenance(&store, &cut_read, &upstream_tip, stack.as_ref(), &head)
                    .unwrap()
            })
            .join()
            .unwrap()
    });
    cut::file_open(
        &fx.orch,
        &fx.orch.db.local,
        &CutHead {
            project_id: "project".into(),
            execution_id: "execution".into(),
            job_id: "job".into(),
            issue_id: Some("issue".into()),
            branch: BRANCH.into(),
            head: fx.head.clone(),
            upstream_repository: fx.fork.upstream.clone(),
            upstream_branch: "main".into(),
            upstream_tip,
            stack,
            provenance,
            title: TITLE.into(),
            body: Some("Ports the prefill cache.\n\n## TL;DR\nthe agent's summary\n".into()),
        },
    )
    .await
    .unwrap()
}

async fn card(fx: &Open) -> OperatorRequest {
    let id = fx
        .orch
        .db
        .local
        .query_opt_text(
            "SELECT id FROM requests WHERE coalescing_key='upstream_contribution:open:execution'",
            (),
        )
        .await
        .unwrap()
        .expect("the open card was filed");
    get(&fx.orch, &id).await.unwrap().unwrap()
}

fn open_facts(card: &OperatorRequest) -> cairn_common::requests::UpstreamContributionOpen {
    let facts: cairn_common::requests::ActorFacts =
        serde_json::from_value(card.facts.as_ref().unwrap().document.clone()).unwrap();
    facts
        .upstream_contribution_open
        .expect("an open card binds its act")
}

async fn supply(
    fx: &Open,
    card: &OperatorRequest,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    text: &str,
) -> Result<OperatorRequest, String> {
    crate::operator_requests::upstream_contribution::supply::supply_fields(
        &fx.orch,
        crate::operator_requests::upstream_contribution::supply::SupplyInput {
            request_id: card.id.clone(),
            revision: card.revision,
            facts_version: card.facts.as_ref().unwrap().version,
            fields: vec![
                crate::operator_requests::upstream_contribution::supply::FieldInput {
                    name: "tldr".into(),
                    text: text.into(),
                },
            ],
        },
        principal,
        appearance,
    )
    .await
}

async fn choose(
    fx: &Open,
    card: &OperatorRequest,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    choice: cairn_common::requests::StackChoice,
) -> Result<OperatorRequest, String> {
    crate::operator_requests::upstream_contribution::supply::choose_stacking(
        &fx.orch,
        crate::operator_requests::upstream_contribution::supply::StackingInput {
            request_id: card.id.clone(),
            revision: card.revision,
            facts_version: card.facts.as_ref().unwrap().version,
            choice,
        },
        principal,
        appearance,
    )
    .await
}

fn gh_log(fx: &Open) -> String {
    std::fs::read_to_string(fx.github.join("log")).unwrap_or_default()
}

fn fork_tip(fx: &Open) -> Option<String> {
    cairn_vcs::foreign_push::ls_remote_branch(&fx.fork.checkout, FORK_BRANCH).unwrap()
}

async fn contributions(fx: &Open) -> i64 {
    fx.orch
        .db
        .local
        .query_one("SELECT COUNT(*) FROM upstream_contributions", (), |row| {
            use cairn_core_base::storage::RowExt;
            row.i64(0)
        })
        .await
        .unwrap()
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn contribution_checks_are_filed_only_for_a_trusted_cut_at_its_head() {
    use crate::config::library::{trust, ProjectTrust};
    use cairn_core_base::storage::RowExt;

    let config = format!(
        "{CONFIG}  checks:\n    - {{name: lint, command: 'true'}}\n    - {{name: tests, command: 'true'}}\n"
    );
    let Some(fx) = cut_with_config(&config).await else {
        return;
    };
    approve(&fx, &fx.head).await;
    trust::set(&fx.fork.checkout, "project", ProjectTrust::Untrusted);
    let untrusted = file_open(&fx).await;
    assert!(matches!(untrusted, OpenFiling::Unavailable { reason } if reason.contains("trust")));
    let rows = || {
        fx.orch.db.local.query_all(
            "SELECT suite, revision_spec, cadence FROM check_requests
              WHERE project_id='project' ORDER BY suite",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
        )
    };
    assert!(rows().await.unwrap().is_empty());

    trust::set(&fx.fork.checkout, "project", ProjectTrust::Trusted);
    let filed = file_open(&fx).await;
    trust::remove(&fx.fork.checkout);
    assert!(matches!(filed, OpenFiling::Filed { .. }), "{filed:?}");
    assert_eq!(
        rows().await.unwrap(),
        [
            ("contribution:lint".into(), fx.head.clone(), None),
            ("contribution:tests".into(), fx.head.clone(), None),
        ]
    );
    let initial = card(&fx).await;
    let shown = open_facts(&initial);
    assert_eq!(
        shown.contribution_check_observations,
        [("lint".into(), None), ("tests".into(), None)].into()
    );

    use crate::operator_requests::upstream_contribution::open::{
        contribution_input_hash, policy_snapshot, refuse_unready,
    };
    let db = &fx.orch.db.local;
    let (_, governing) = policy_snapshot(&fx.orch, db, "project", &fx.fork.store, None)
        .await
        .unwrap();
    db.execute(
        "UPDATE check_requests SET state='recorded' WHERE project_id='project'",
        (),
    )
    .await
    .unwrap();
    for (id, suite, verdict, time) in [
        ("lint-green", "contribution:lint", "passed", 1_i64),
        ("tests-red", "contribution:tests", "failed", 2),
        ("tests-green", "contribution:tests", "passed", 3),
    ] {
        let hash = contribution_input_hash(&fx.head, suite, "true", &governing);
        db.execute(
            "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,
                ran_at,duration_ms,cadence,output_tail,public_handle,check_semantics_id)
             VALUES(?1,'project',?2,'tree',?3,?4,'env',0,?5,1,1,1,1,?6,1,'manual','',?1,?7)",
            cairn_db::turso::params![
                id, fx.head.as_str(), suite, hash.as_str(), verdict, now_ms() + 60_000 + time,
                cairn_checkenv::check_semantics_identity()
            ],
        )
        .await
        .unwrap();
        let refreshed = crate::operator_requests::refresh(&fx.orch, &initial.id)
            .await
            .unwrap()
            .unwrap();
        let mut open = open_facts(&refreshed);
        open.authorship.segments.iter_mut().for_each(|segment| {
            if matches!(segment.part, SegmentPart::Field { .. }) {
                segment.author = Some(SegmentAuthor::Supply {
                    event_id: "fixture".into(),
                });
            }
        });
        let ready = refuse_unready(&open);
        assert_eq!(
            ready.is_ok(),
            id == "tests-green",
            "{ready:?}: {:?}",
            refreshed.facts
        );
    }
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn an_approved_cut_opens_exactly_the_pull_request_the_card_showed() {
    let Some(fx) = approved_cut().await else {
        return;
    };
    let OpenFiling::Unavailable { reason } = file_open(&fx).await else {
        panic!("an unapproved head files nothing");
    };
    assert!(
        reason.contains("once the latest review approves"),
        "{reason}"
    );

    approve(&fx, &fx.head).await;
    let filed = file_open(&fx).await;
    assert!(
        matches!(filed, OpenFiling::Filed { .. }),
        "an approved head is filed: {filed:?}"
    );
    let shown = card(&fx).await;
    assert_eq!(shown.state, RequestState::Open);
    assert!(
        shown.unavailable_reason.is_none(),
        "{:?}",
        shown.unavailable_reason
    );
    let open = open_facts(&shown);
    assert_eq!(open.head_branch, FORK_BRANCH);
    assert_eq!(open.head_sha, fx.head);
    assert_eq!(
        open.fork_ref_before, None,
        "the push creates the fork branch"
    );
    assert_eq!(open.title, TITLE);
    assert_eq!(open.github_account_id, 42);
    let tldr = open
        .authorship
        .segments
        .iter()
        .find(|s| matches!(&s.part, SegmentPart::Field { name, .. } if name == "tldr"))
        .unwrap();
    assert_eq!(tldr.author, None, "nobody has written the field yet");

    let refused = accept_as(&fx.orch, &shown, device_owner(now_ms()))
        .await
        .unwrap_err();
    assert!(refused.contains("`tldr`"), "{refused}");

    let agent = PrincipalRef::Agent {
        node: "cairn://p/project/1/1/builder".into(),
        run_id: Some("run".into()),
    };
    let (_, desktop) = device_owner(now_ms());
    let refused = supply(&fx, &shown, &agent, &desktop, "agent text")
        .await
        .unwrap_err();
    assert!(
        refused.contains("set only on the card") || refused.contains("Operator"),
        "{refused}"
    );

    let (operator, appearance) = device_owner(now_ms());
    assert_eq!(open.stack, None, "an independent cut binds no dependency");
    let refused = choose(
        &fx,
        &shown,
        &operator,
        &appearance,
        cairn_common::requests::StackChoice::Stack,
    )
    .await
    .unwrap_err();
    assert!(
        refused.contains("depends on another open contribution"),
        "{refused}"
    );
    supply(&fx, &shown, &operator, &appearance, "Faster prefill.")
        .await
        .unwrap();
    let written = card(&fx).await;
    assert!(written.revision > shown.revision);
    let open = open_facts(&written);
    let tldr = open
        .authorship
        .segments
        .iter()
        .find(|s| matches!(&s.part, SegmentPart::Field { name, .. } if name == "tldr"))
        .unwrap();
    assert!(matches!(tldr.author, Some(SegmentAuthor::Supply { .. })));

    assert!(accept_as(&fx.orch, &shown, device_owner(now_ms()))
        .await
        .is_err());

    let accepted = accept_as(&fx.orch, &written, device_owner(now_ms()))
        .await
        .unwrap();
    let acceptance = &accepted.attempts[0].acceptance;
    let bound = acceptance.upstream_contribution_open.clone().unwrap();
    dispatch_accepted(&fx.orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let done = get(&fx.orch, &written.id).await.unwrap().unwrap();
    assert_eq!(done.state, RequestState::Done, "{:?}", done.report);

    assert_eq!(fork_tip(&fx).as_deref(), Some(fx.head.as_str()));
    let log = gh_log(&fx);
    assert!(
        log.contains(&format!(
            "pr create --repo {up} --base main --head bleugreen:{FORK_BRANCH} --title {TITLE} --body-file",
            up = fx.fork.upstream
        )),
        "{log}"
    );
    assert!(!log.contains("--draft"), "{log}");
    let body = std::fs::read_to_string(fx.github.join("body")).unwrap();
    assert_eq!(
        crate::upstream_contributions::render::sha256_hex(&body),
        bound.authorship.body_sha256
    );
    assert!(body.contains("Faster prefill."), "{body}");
    assert!(!body.contains("the agent's summary"), "{body}");
    assert!(body.trim_end().ends_with(DISCLOSURE), "{body}");

    let (provenance, request, created, since, number) = fx
        .orch
        .db
        .local
        .query_one(
            "SELECT provenance, opened_by_request_id, created_at_ms, activity_since_ms, pr_number
               FROM upstream_contributions",
            (),
            |row| {
                use cairn_core_base::storage::RowExt;
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.i64(2)?,
                    row.i64(3)?,
                    row.i64(4)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(provenance, "opened");
    assert_eq!(request, acceptance.request_ids[0]);
    assert_eq!(created, since);
    assert_eq!(number, 77);
    let sources = fx
        .orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM upstream_contribution_sources",
            (),
            |row| {
                use cairn_core_base::storage::RowExt;
                row.i64(0)
            },
        )
        .await
        .unwrap();
    assert_eq!(sources, 1);
    let merge_requests = fx
        .orch
        .db
        .local
        .query_one("SELECT COUNT(*) FROM merge_requests", (), |row| {
            use cairn_core_base::storage::RowExt;
            row.i64(0)
        })
        .await
        .unwrap();
    assert_eq!(merge_requests, 0);
    assert!(
        crate::execution::contribution_branch::refuse_replay(&fx.orch.db.local, "job", BRANCH)
            .await
            .is_err()
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_dependent_cut_is_accepted_only_once_the_operator_stacks_it() {
    use crate::models::{StackBase, StackEvidence};
    use cairn_common::requests::{
        DependencyEvidence, DependencyStanding, StackBinding, StackChoice,
    };
    let Some(fx) = approved_cut().await else {
        return;
    };
    approve(&fx, &fx.head).await;
    let tip = upstream_tip(&fx);
    sql(
        &fx.orch,
        &format!(
            "INSERT INTO upstream_contributions(id,project_id,upstream_full_name,pr_number,
               head_repository,head_ref,base_ref,provenance,state,state_observed_at_ms,
               last_known_head_sha,created_at_ms)
             VALUES('dependency','project','{up}',5,'bleugreen/omlx','cairn/5-base','main',
               'opened','open',1,'{tip}',1)",
            up = fx.fork.upstream
        ),
    )
    .await;
    let onto = StackBase {
        contribution_id: "dependency".into(),
        upstream_full_name: fx.fork.upstream.clone(),
        pr_number: 5,
        head_ref: "cairn/5-base".into(),
        head: tip.clone(),
        evidence: StackEvidence::Conflict {
            at: fx.cut.sources[0].commit.clone(),
            paths: vec!["prefill.rs".into()],
        },
    };
    fx.orch
        .db
        .local
        .execute(
            "UPDATE executions SET snapshot=json_set(snapshot,'$.cut.onto',json(?1))
              WHERE id='execution'",
            (serde_json::to_string(&onto).unwrap(),),
        )
        .await
        .unwrap();
    assert_eq!(
        crate::upstream_contributions::stack::stacked_unsettled(&fx.orch.db.local, "execution")
            .await
            .unwrap(),
        Some(onto.clone())
    );
    let filed = file_open_on(&fx, Some(onto)).await;
    assert!(matches!(filed, OpenFiling::Filed { .. }), "{filed:?}");

    let shown = card(&fx).await;
    let named = format!("{}#5", fx.fork.upstream);
    assert_eq!(
        open_facts(&shown).stack,
        Some(StackBinding {
            depends_on: 5,
            dependency_head: tip.clone(),
            review_last: 1,
            choice: None,
            evidence: DependencyEvidence::Conflict,
            standing: DependencyStanding::Open,
        })
    );
    let document = |card: &OperatorRequest| {
        card.facts.as_ref().unwrap().document["document"]["dependency"].clone()
    };
    let fact = document(&shown);
    assert_eq!(fact["offers"], true, "{fact}");
    assert_eq!(fact["commitsToReview"], 1, "{fact}");
    assert_eq!(fact["evidence"]["paths"][0], "prefill.rs", "{fact}");

    let (operator, appearance) = device_owner(now_ms());
    supply(&fx, &shown, &operator, &appearance, "Faster prefill.")
        .await
        .unwrap();
    let written = card(&fx).await;
    let refused = accept_as(&fx.orch, &written, device_owner(now_ms()))
        .await
        .unwrap_err();
    assert!(refused.contains("choose to stack"), "{refused}");

    let agent = PrincipalRef::Agent {
        node: "cairn://p/project/1/1/builder".into(),
        run_id: Some("run".into()),
    };
    let refused = choose(&fx, &written, &agent, &appearance, StackChoice::Stack)
        .await
        .unwrap_err();
    assert!(
        refused.contains("chosen only on the card") || refused.contains("Operator"),
        "{refused}"
    );
    let refused = choose(&fx, &shown, &operator, &appearance, StackChoice::Stack)
        .await
        .unwrap_err();
    assert!(refused.contains("changed since it was shown"), "{refused}");

    let parked = choose(&fx, &written, &operator, &appearance, StackChoice::Wait)
        .await
        .unwrap();
    assert_eq!(
        open_facts(&parked).stack.unwrap().choice,
        Some(StackChoice::Wait)
    );
    let refused = accept_as(&fx.orch, &parked, device_owner(now_ms()))
        .await
        .unwrap_err();
    assert!(refused.contains("waits for"), "{refused}");

    let stacked = choose(&fx, &parked, &operator, &appearance, StackChoice::Stack)
        .await
        .unwrap();
    let open = open_facts(&stacked);
    assert_eq!(
        open.stack.as_ref().unwrap().choice,
        Some(StackChoice::Stack)
    );
    assert_eq!(open.authorship.segments[0].part, SegmentPart::DependsOn);
    let body = stacked.facts.as_ref().unwrap().document["document"]["finalBody"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        body.starts_with(&format!("Depends on {named}; review the last commit.\n\n")),
        "{body}"
    );
    assert_eq!(
        crate::upstream_contributions::render::sha256_hex(&body),
        open.authorship.body_sha256
    );
    let accepted = accept_as(&fx.orch, &stacked, device_owner(now_ms()))
        .await
        .unwrap();
    assert_eq!(
        accepted.attempts[0]
            .acceptance
            .upstream_contribution_open
            .as_ref()
            .and_then(|open| open.stack.clone())
            .map(|stack| stack.depends_on),
        Some(5)
    );
}

async fn accepted(fx: &Open) -> OperatorRequest {
    approve(fx, &fx.head).await;
    let filed = file_open(fx).await;
    assert!(
        matches!(filed, OpenFiling::Filed { .. }),
        "an approved head is filed: {filed:?}"
    );
    let shown = card(fx).await;
    let (operator, appearance) = device_owner(now_ms());
    supply(fx, &shown, &operator, &appearance, "Faster prefill.")
        .await
        .unwrap();
    let written = card(fx).await;
    accept_as(&fx.orch, &written, device_owner(now_ms()))
        .await
        .unwrap()
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_changed_github_account_pushes_and_opens_nothing() {
    let Some(fx) = approved_cut().await else {
        return;
    };
    let accepted = accepted(&fx).await;
    std::fs::write(
        fx.github.join("account.json"),
        r#"{"id":43,"login":"someone"}"#,
    )
    .unwrap();
    let refused = dispatch_accepted(&fx.orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap_err();
    assert!(refused.contains("@someone"), "{refused}");
    let after = get(&fx.orch, &accepted.id).await.unwrap().unwrap();
    assert_ne!(after.state, RequestState::Done);
    assert_eq!(fork_tip(&fx), None, "nothing was pushed");
    assert!(!gh_log(&fx).contains("pr create"));
    assert_eq!(contributions(&fx).await, 0);
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn an_open_that_ends_without_a_pull_request_leaves_no_record() {
    let Some(fx) = approved_cut().await else {
        return;
    };
    std::fs::write(fx.github.join("fail-create"), "").unwrap();
    let accepted = accepted(&fx).await;
    dispatch_accepted(&fx.orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    assert_eq!(
        fork_tip(&fx).as_deref(),
        Some(fx.head.as_str()),
        "the branch stays"
    );
    assert_eq!(contributions(&fx).await, 0);
    assert!(
        crate::execution::contribution_branch::refuse_replay(&fx.orch.db.local, "job", BRANCH)
            .await
            .is_err(),
        "a pushed cut branch is published"
    );
    let reopened = get(&fx.orch, &accepted.id).await.unwrap().unwrap();
    assert_eq!(reopened.state, RequestState::Open);
    let reopened = crate::operator_requests::refresh(&fx.orch, &accepted.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        open_facts(&reopened).fork_ref_before.as_deref(),
        Some(fx.head.as_str())
    );

    let (operator, appearance) = device_owner(now_ms());
    decline(
        &fx.orch,
        &reopened.id,
        reopened.revision,
        "not upstream yet",
        &operator,
        &appearance,
    )
    .await
    .unwrap();
    crate::operator_requests::upstream_contribution::open::request_settled(
        &fx.orch,
        &reopened.id,
        cairn_db::storage::requests::SettlementOutcome::Declined,
    )
    .await
    .unwrap();
    assert_eq!(contributions(&fx).await, 0);
    assert!(
        crate::execution::contribution_branch::refuse_replay(&fx.orch.db.local, "job", BRANCH)
            .await
            .is_ok(),
        "the released branch replays again"
    );
    assert_eq!(
        fork_tip(&fx).as_deref(),
        Some(fx.head.as_str()),
        "Cairn deletes nothing"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_create_that_opens_and_then_exits_non_zero_is_recorded() {
    let Some(fx) = approved_cut().await else {
        return;
    };
    std::fs::write(fx.github.join("fail-after-create"), "").unwrap();
    let accepted = accepted(&fx).await;
    dispatch_accepted(&fx.orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let done = get(&fx.orch, &accepted.id).await.unwrap().unwrap();
    assert_eq!(done.state, RequestState::Done, "{:?}", done.report);
    assert_eq!(contributions(&fx).await, 1);
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_same_head_pull_request_into_another_base_is_not_credited() {
    let Some(fx) = approved_cut().await else {
        return;
    };
    let accepted = accepted(&fx).await;
    let body = final_body(&accepted);
    std::fs::write(
        fx.github.join("instead.json"),
        listed_pr(&fx, &body, "release", false),
    )
    .unwrap();
    dispatch_accepted(&fx.orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let after = get(&fx.orch, &accepted.id).await.unwrap().unwrap();
    assert_ne!(after.state, RequestState::Done);
    let report = serde_json::to_string(&after.attempts).unwrap();
    assert!(report.contains("targets `release`, not `main`"), "{report}");
    assert_eq!(contributions(&fx).await, 0);
}

fn final_body(card: &OperatorRequest) -> String {
    card.facts.as_ref().unwrap().document["document"]["finalBody"]
        .as_str()
        .expect("the open card shows its body")
        .to_string()
}

fn listed_pr(fx: &Open, body: &str, base: &str, draft: bool) -> String {
    serde_json::json!([{
        "number": 77,
        "html_url": format!("https://github.com/{}/pull/77", fx.fork.upstream),
        "title": TITLE,
        "body": body,
        "state": "open",
        "draft": draft,
        "merged_at": null,
        "head": {"sha": fx.head},
        "base": {"ref": base},
        "user": {"id": 42, "login": "bleugreen"},
    }])
    .to_string()
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn an_open_interrupted_after_creating_is_recorded_by_recovery() {
    use cairn_db::storage::upstream_contribution_open as records;
    let Some(fx) = approved_cut().await else {
        return;
    };
    let accepted = accepted(&fx).await;
    let attempt = &accepted.attempts[0];
    let acceptance = &attempt.acceptance;
    let request_id = acceptance.request_ids[0].clone();
    let db = &fx.orch.db.local;
    cairn_db::storage::requests::claim_request(
        db,
        &attempt.authorization_event_id,
        acceptance,
        "interrupted",
        now_ms(),
    )
    .await
    .unwrap();
    records::intend_fork_push(
        db,
        &records::ForkPush {
            request_id: request_id.clone(),
            execution_id: "execution".into(),
            origin_repository: open_facts(&accepted).origin_repository,
            head_branch: FORK_BRANCH.into(),
            commit: fx.head.clone(),
            intended_at_ms: now_ms(),
            pushed_at_ms: None,
            released_at_ms: None,
            create_attempt_id: None,
        },
    )
    .await
    .unwrap();
    cairn_core_base::jj::tests::git(
        &fx.fork.checkout,
        &[
            "push",
            "-q",
            "origin",
            &format!("{}:refs/heads/{FORK_BRANCH}", fx.head),
        ],
    );
    records::intend_create(db, &request_id, &fx.head, &acceptance.attempt_id)
        .await
        .unwrap();
    std::fs::write(
        fx.github.join("pulls.json"),
        listed_pr(&fx, &final_body(&accepted), "main", false),
    )
    .unwrap();

    std::fs::write(fx.github.join("fail-list"), "").unwrap();
    let waiting =
        crate::operator_requests::upstream_contribution::open::recover_interrupted(&fx.orch)
            .await
            .unwrap_err();
    assert!(waiting.contains("still acting"), "{waiting}");
    let still = get(&fx.orch, &accepted.id).await.unwrap().unwrap();
    assert_eq!(still.state, RequestState::Acting);
    assert_eq!(contributions(&fx).await, 0);

    std::fs::remove_file(fx.github.join("fail-list")).unwrap();
    crate::operator_requests::upstream_contribution::open::recover_interrupted(&fx.orch)
        .await
        .unwrap();
    let done = get(&fx.orch, &accepted.id).await.unwrap().unwrap();
    assert_eq!(done.state, RequestState::Done, "{:?}", done.report);
    assert_eq!(contributions(&fx).await, 1);
    assert!(!gh_log(&fx).contains("pr create"), "recovery never creates");
}

async fn handed_off_step(fx: &Open, state: &str) {
    fx.orch
        .db
        .local
        .execute(
            "INSERT INTO action_runs (id, execution_id, recipe_node_id, action_config_id, issue_id,
               project_id, status, parent_job_id, created_at, output)
             VALUES ('ar-open','execution',?1,'builtin:pr','issue','project','blocked','job',1,?2)",
            (
                fx.pr_node.clone(),
                serde_json::json!({"contribution": {"state": state, "detail": "handed off"}})
                    .to_string(),
            ),
        )
        .await
        .unwrap();
    sql(
        &fx.orch,
        "INSERT INTO pr_publish_attempts(id,action_run_id,cycle,attempt,started_at,outcome,detail)
           VALUES('attempt-open','ar-open',1,1,1,'contribution','handed off')",
    )
    .await;
}

async fn step_status(fx: &Open) -> String {
    fx.orch
        .db
        .local
        .query_opt_text("SELECT status FROM action_runs WHERE id='ar-open'", ())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn an_unavailable_step_is_rearmed_once_the_review_approves() {
    let Some(fx) = approved_cut().await else {
        return;
    };
    handed_off_step(&fx, "unavailable").await;
    cut::rearm_contribution_step(&fx.orch, "execution")
        .await
        .unwrap();
    assert_eq!(step_status(&fx).await, "blocked", "no approval, no re-arm");
    let retry = cairn_workflow::pr_publish_attempts::validate_pr_publish_retry(
        &crate::workflow_host::runtime(&fx.orch),
        "ar-open",
    )
    .await
    .unwrap_err();
    assert!(retry.contains("opened no pull request"), "{retry}");

    approve(&fx, &fx.head).await;
    cut::rearm_live_cuts(&fx.orch).await;
    assert_eq!(
        step_status(&fx).await,
        "pending",
        "the startup pass re-arms it"
    );
    let attempts = fx
        .orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM pr_publish_attempts WHERE action_run_id='ar-open'",
            (),
            |row| {
                use cairn_core_base::storage::RowExt;
                row.i64(0)
            },
        )
        .await
        .unwrap();
    assert_eq!(attempts, 2, "the re-arm is a new attempt");
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_cuts_approval_rearms_its_unavailable_step_on_delivery() {
    let Some(fx) = approved_cut().await else {
        return;
    };
    handed_off_step(&fx, "unavailable").await;
    approve(&fx, &fx.head).await;
    let verdict = fx
        .orch
        .db
        .local
        .query_opt_text(
            "SELECT id FROM artifacts WHERE job_id='reviewer' AND output_name='verdict'
              ORDER BY version DESC LIMIT 1",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    let delivery = fx
        .orch
        .db
        .local
        .write(|conn| {
            let verdict = verdict.clone();
            Box::pin(async move {
                crate::execution::review_verdict_delivery::record_conn(conn, &verdict).await
            })
        })
        .await
        .unwrap();
    assert_eq!(step_status(&fx).await, "blocked", "not before delivery");
    delivery.notify(&fx.orch).await;
    assert_eq!(
        step_status(&fx).await,
        "pending",
        "the approval's delivery re-arms it"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_filed_step_is_rearmed_when_its_request_ends_and_the_cut_files_again() {
    let Some(fx) = approved_cut().await else {
        return;
    };
    std::fs::write(fx.github.join("fail-create"), "").unwrap();
    let first = accepted(&fx).await;
    handed_off_step(&fx, "filed").await;
    dispatch_accepted(&fx.orch, &first.attempts[0].authorization_event_id)
        .await
        .unwrap();
    cut::rearm_contribution_step(&fx.orch, "execution")
        .await
        .unwrap();
    assert_eq!(
        step_status(&fx).await,
        "blocked",
        "the reopened request is still open"
    );

    let reopened = get(&fx.orch, &first.id).await.unwrap().unwrap();
    let (operator, appearance) = device_owner(now_ms());
    decline(
        &fx.orch,
        &reopened.id,
        reopened.revision,
        "not yet",
        &operator,
        &appearance,
    )
    .await
    .unwrap();
    crate::operator_requests::upstream_contribution::open::request_settled(
        &fx.orch,
        &reopened.id,
        cairn_db::storage::requests::SettlementOutcome::Declined,
    )
    .await
    .unwrap();
    cut::rearm_contribution_step(&fx.orch, "execution")
        .await
        .unwrap();
    assert_eq!(step_status(&fx).await, "pending");

    std::fs::remove_file(fx.github.join("fail-create")).unwrap();
    let filed = file_open(&fx).await;
    assert!(matches!(filed, OpenFiling::Filed { .. }), "{filed:?}");
    let shown = open_card(&fx).await;
    assert_ne!(shown.id, first.id);
    assert_eq!(
        open_facts(&shown).fork_ref_before.as_deref(),
        Some(fx.head.as_str())
    );
    supply(&fx, &shown, &operator, &appearance, "Faster prefill.")
        .await
        .unwrap();
    let written = open_card(&fx).await;
    let accepted = accept_as(&fx.orch, &written, device_owner(now_ms()))
        .await
        .unwrap();
    dispatch_accepted(&fx.orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let done = get(&fx.orch, &written.id).await.unwrap().unwrap();
    assert_eq!(done.state, RequestState::Done, "{:?}", done.report);
    assert_eq!(contributions(&fx).await, 1);
    assert_eq!(fork_tip(&fx).as_deref(), Some(fx.head.as_str()));
}

async fn open_card(fx: &Open) -> OperatorRequest {
    let id = fx
        .orch
        .db
        .local
        .query_opt_text(
            "SELECT id FROM requests
              WHERE coalescing_key='upstream_contribution:open:execution' AND state='open'",
            (),
        )
        .await
        .unwrap()
        .expect("an open card is filed");
    get(&fx.orch, &id).await.unwrap().unwrap()
}

fn commit_on_branch(fx: &Open, file: &str) -> String {
    let workspace = fx.fork.root.path().join("cut");
    std::fs::write(workspace.join(file), "pub fn more() {}\n").unwrap();
    cairn_core_base::jj::seal(
        &fx.fork.jj,
        &workspace,
        &format!(
            "Port more\n\n{}",
            cut::fork_commit_trailer(&fx.cut.sources[0])
        ),
        None,
    )
    .unwrap();
    cairn_core_base::jj::bookmark_commit(&fx.fork.jj, &fx.fork.store, BRANCH).unwrap()
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_failed_create_then_a_newly_approved_head_updates_the_fork_branch() {
    let Some(fx) = approved_cut().await else {
        return;
    };
    std::fs::write(fx.github.join("fail-create"), "").unwrap();
    let first = accepted(&fx).await;
    dispatch_accepted(&fx.orch, &first.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let x = fx.head.clone();
    assert_eq!(fork_tip(&fx).as_deref(), Some(x.as_str()));

    let y = commit_on_branch(&fx, "more.rs");
    approve(&fx, &y).await;
    std::fs::remove_file(fx.github.join("fail-create")).unwrap();
    let card = crate::operator_requests::refresh(&fx.orch, &first.id)
        .await
        .unwrap()
        .unwrap();
    let open = open_facts(&card);
    assert_eq!(open.head_sha, y);
    assert_eq!(
        open.fork_ref_before.as_deref(),
        Some(x.as_str()),
        "updates from X"
    );
    let accepted = accept_as(&fx.orch, &card, device_owner(now_ms()))
        .await
        .unwrap();
    let attempt = accepted
        .attempts
        .iter()
        .find(|attempt| attempt.state == RequestState::Accepted)
        .unwrap();
    dispatch_accepted(&fx.orch, &attempt.authorization_event_id)
        .await
        .unwrap();
    let done = get(&fx.orch, &card.id).await.unwrap().unwrap();
    assert_eq!(done.state, RequestState::Done, "{:?}", done.report);
    assert_eq!(
        fork_tip(&fx).as_deref(),
        Some(y.as_str()),
        "fast-forwarded to Y"
    );
    assert_eq!(gh_log(&fx).matches("pr create").count(), 2);
    assert_eq!(contributions(&fx).await, 1);
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_reused_branch_cairn_did_not_push_is_never_fast_forwarded() {
    let Some(fx) = approved_cut().await else {
        return;
    };
    cairn_core_base::jj::tests::git(
        &fx.fork.checkout,
        &[
            "push",
            "-q",
            "origin",
            &format!("{}:refs/heads/{FORK_BRANCH}", fx.head),
        ],
    );
    std::fs::write(fx.github.join("fail-create"), "").unwrap();
    let first = accepted(&fx).await;
    let bound = first.attempts[0]
        .acceptance
        .upstream_contribution_open
        .clone()
        .unwrap();
    assert_eq!(
        bound.fork_ref_before.as_deref(),
        Some(fx.head.as_str()),
        "reuses"
    );
    dispatch_accepted(&fx.orch, &first.attempts[0].authorization_event_id)
        .await
        .unwrap();
    assert!(
        crate::execution::contribution_branch::refuse_replay(&fx.orch.db.local, "job", BRANCH)
            .await
            .is_err()
    );

    let y = commit_on_branch(&fx, "more.rs");
    approve(&fx, &y).await;
    let card = crate::operator_requests::refresh(&fx.orch, &first.id)
        .await
        .unwrap()
        .unwrap();
    let why = card.unavailable_reason.clone().unwrap_or_default();
    assert!(why.contains("which this request did not push"), "{why}");
    assert_eq!(
        fork_tip(&fx).as_deref(),
        Some(fx.head.as_str()),
        "untouched"
    );
}

#[allow(dead_code)]
#[derive(Default)]
struct Recorder(std::sync::Mutex<Vec<(String, String)>>);

impl Recorder {
    fn calls(&self) -> Vec<(String, String)> {
        self.0.lock().unwrap().clone()
    }
}

impl crate::operator_requests::upstream_contribution::parked::Replay for Recorder {
    async fn replay(
        &self,
        _orch: &Orchestrator,
        _db: &cairn_core_base::storage::LocalDb,
        job_id: &str,
        branch: &str,
    ) -> Result<String, String> {
        self.0
            .lock()
            .unwrap()
            .push((job_id.to_string(), branch.to_string()));
        Ok("replayed".to_string())
    }
}

async fn waiting_card(fx: &Open) -> (OperatorRequest, String) {
    use crate::models::{StackBase, StackEvidence};
    use cairn_common::requests::StackChoice;
    approve(fx, &fx.head).await;
    let tip = upstream_tip(fx);
    sql(
        &fx.orch,
        &format!(
            "INSERT INTO upstream_contributions(id,project_id,upstream_full_name,pr_number,
               head_repository,head_ref,base_ref,provenance,state,state_observed_at_ms,
               last_known_head_sha,created_at_ms)
             VALUES('dependency','project','{up}',5,'bleugreen/omlx','cairn/5-base','main',
               'opened','open',1,'{tip}',1)",
            up = fx.fork.upstream
        ),
    )
    .await;
    let onto = StackBase {
        contribution_id: "dependency".into(),
        upstream_full_name: fx.fork.upstream.clone(),
        pr_number: 5,
        head_ref: "cairn/5-base".into(),
        head: tip.clone(),
        evidence: StackEvidence::Conflict {
            at: fx.cut.sources[0].commit.clone(),
            paths: vec!["prefill.rs".into()],
        },
    };
    fx.orch
        .db
        .local
        .execute(
            "UPDATE executions SET snapshot=json_set(snapshot,'$.cut.onto',json(?1))
              WHERE id='execution'",
            (serde_json::to_string(&onto).unwrap(),),
        )
        .await
        .unwrap();
    let filed = file_open_on(fx, Some(onto)).await;
    assert!(matches!(filed, OpenFiling::Filed { .. }), "{filed:?}");
    let shown = card(fx).await;
    let (operator, appearance) = device_owner(now_ms());
    supply(fx, &shown, &operator, &appearance, "Faster prefill.")
        .await
        .unwrap();
    let written = card(fx).await;
    let parked = choose(fx, &written, &operator, &appearance, StackChoice::Wait)
        .await
        .unwrap();
    (parked, tip)
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_parked_card_is_replayed_once_its_dependency_merges_and_shown_again_after_it_lands() {
    use crate::operator_requests::upstream_contribution::parked;
    use cairn_common::requests::StackChoice;
    use cairn_db::storage::upstream_contribution_open as records;
    let Some(fx) = approved_cut().await else {
        return;
    };
    let (parked_card, tip) = waiting_card(&fx).await;
    let replays = Recorder::default();
    let db = &fx.orch.db.local;

    parked::reconcile(&fx.orch, &replays, None).await;
    assert!(
        replays.calls().is_empty(),
        "an open dependency parks the card"
    );

    let landing = fx.cut.sources[0].commit.clone();
    sql(
        &fx.orch,
        &format!(
            "UPDATE upstream_contributions SET state='merged', merged_sha='{landing}'
              WHERE id='dependency'"
        ),
    )
    .await;
    parked::reconcile(&fx.orch, &replays, None).await;
    assert!(
        replays.calls().is_empty(),
        "a merge upstream has not fetched yet is waited for"
    );
    assert!(
        crate::execution::contribution_branch::refuse_replay(db, "job", BRANCH)
            .await
            .is_err()
    );

    sql(
        &fx.orch,
        &format!("UPDATE upstream_contributions SET merged_sha='{tip}' WHERE id='dependency'"),
    )
    .await;
    let carried = fx.head.clone();
    sql(
        &fx.orch,
        &format!(
            "UPDATE executions SET snapshot=json_set(snapshot,'$.cut.onto.head','{carried}')
              WHERE id='execution'"
        ),
    )
    .await;
    parked::reconcile(&fx.orch, &replays, Some("another-dependency")).await;
    assert!(
        replays.calls().is_empty(),
        "another dependency's merge is not this card's"
    );
    parked::reconcile(&fx.orch, &replays, Some("dependency")).await;
    assert_eq!(
        replays.calls(),
        vec![("job".to_string(), BRANCH.to_string())]
    );
    assert!(
        crate::execution::contribution_branch::refuse_replay(db, "job", BRANCH)
            .await
            .is_ok(),
        "the merged dependency releases the stacked branch to replay"
    );
    let parked_still = card(&fx).await;
    assert_eq!(
        open_facts(&parked_still).stack.unwrap().choice,
        Some(StackChoice::Wait)
    );
    assert_eq!(records::waiting_stack_choices(db).await.unwrap().len(), 1);

    sql(
        &fx.orch,
        &format!(
            "UPDATE executions SET snapshot=json_set(snapshot,'$.cut.onto.head','{landing}')
              WHERE id='execution'"
        ),
    )
    .await;
    let before = parked_still.facts.as_ref().unwrap().version;
    parked::reconcile(&fx.orch, &replays, None).await;
    assert_eq!(
        replays.calls().len(),
        1,
        "a landed replay is not requested again"
    );
    assert!(records::waiting_stack_choices(db).await.unwrap().is_empty());
    assert!(records::stack_settled(db, "execution").await.unwrap());
    assert_eq!(
        crate::upstream_contributions::stack::stacked_unsettled(db, "execution")
            .await
            .unwrap(),
        None
    );
    let shown = card(&fx).await;
    assert_eq!(shown.id, parked_card.id);
    assert!(open_facts(&shown).stack.is_none());
    let after = shown.facts.as_ref().unwrap().version;
    assert!(after > before, "{before} -> {after}");

    parked::reconcile(&fx.orch, &replays, None).await;
    assert_eq!(card(&fx).await.facts.as_ref().unwrap().version, after);
    assert_eq!(replays.calls().len(), 1);
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn any_replay_of_a_released_stacked_branch_skips_the_dependencys_commits() {
    use cairn_db::storage::upstream_contribution_open as records;
    let Some(fx) = approved_cut().await else {
        return;
    };
    let (parked_card, _) = waiting_card(&fx).await;
    let dependency_head = fx.head.clone();
    sql(
        &fx.orch,
        &format!(
            "UPDATE executions SET snapshot=json_set(snapshot,'$.cut.onto.head','{dependency_head}')
              WHERE id='execution'"
        ),
    )
    .await;
    commit_on_branch(&fx, "more.rs");
    records::release_stack_replay(&fx.orch.db.local, &parked_card.id, now_ms())
        .await
        .unwrap();

    let moved = move_upstream(&fx, "unrelated.rs");
    replay_branch(&fx).await.unwrap();

    assert_eq!(
        commits_over(&fx, &moved),
        "1",
        "only the cut's own commit is replayed onto upstream"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_replay_after_the_floored_one_landed_needs_no_floor() {
    use cairn_db::storage::upstream_contribution_open as records;
    let Some(fx) = approved_cut().await else {
        return;
    };
    let (parked_card, _) = waiting_card(&fx).await;
    let dependency_head = fx.head.clone();
    sql(
        &fx.orch,
        &format!(
            "UPDATE executions SET snapshot=json_set(snapshot,'$.cut.onto.head','{dependency_head}')
              WHERE id='execution'"
        ),
    )
    .await;
    commit_on_branch(&fx, "more.rs");
    records::release_stack_replay(&fx.orch.db.local, &parked_card.id, now_ms())
        .await
        .unwrap();

    let first = move_upstream(&fx, "unrelated.rs");
    replay_branch(&fx).await.unwrap();
    assert_eq!(commits_over(&fx, &first), "1");

    let second = move_upstream(&fx, "unrelated-again.rs");
    replay_branch(&fx).await.unwrap();
    assert_eq!(
        commits_over(&fx, &second),
        "1",
        "a branch that no longer carries the dependency is replayed whole"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_merge_catch_up_mode_refuses_the_floored_replay_and_names_its_remedy() {
    use cairn_db::storage::upstream_contribution_open as records;
    let Some(fx) = approved_cut().await else {
        return;
    };
    let (parked_card, _) = waiting_card(&fx).await;
    let dependency_head = fx.head.clone();
    sql(
        &fx.orch,
        &format!(
            "UPDATE executions SET snapshot=json_set(snapshot,'$.cut.onto.head','{dependency_head}')
              WHERE id='execution'"
        ),
    )
    .await;
    commit_on_branch(&fx, "more.rs");
    records::release_stack_replay(&fx.orch.db.local, &parked_card.id, now_ms())
        .await
        .unwrap();
    crate::orchestrator::catch_up::set(
        &fx.orch.db.local,
        crate::orchestrator::catch_up::SetCatchUpMode {
            project_id: "project",
            store: &fx.fork.store,
            bookmark: BRANCH,
            job_id: "job",
            actor: "operator",
            review_paths: &[],
            reviewed_through: &dependency_head,
        },
    )
    .await
    .unwrap();

    move_upstream(&fx, "unrelated.rs");
    let refused = replay_branch(&fx).await.unwrap_err();
    assert!(refused.contains("end the merge catch-up mode"), "{refused}");
}

fn move_upstream(fx: &Open, file: &str) -> String {
    let checkout = &fx.fork.checkout;
    std::fs::write(checkout.join(file), "pub fn unrelated() {}\n").unwrap();
    cairn_core_base::jj::tests::git(checkout, &["add", "-A"]);
    cairn_core_base::jj::tests::git(checkout, &["commit", "-q", "-m", "unrelated"]);
    cairn_core_base::jj::tests::git(checkout, &["push", "-q", "upstream", "main"]);
    let moved = git_stdout(checkout, &["rev-parse", "HEAD"]);
    let (jj, store) = (fx.fork.jj.clone(), fx.fork.store.clone());
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                cairn_core_base::jj::import_remote_bookmark(&jj, &store, "upstream", "main")
                    .unwrap();
            })
            .join()
            .unwrap()
    });
    moved
}

async fn replay_branch(fx: &Open) -> Result<(), String> {
    crate::orchestrator::base_advance::request_branch_replay(
        &fx.orch,
        &fx.orch.db.local,
        "job",
        BRANCH,
        None,
        false,
        None,
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

fn commits_over(fx: &Open, base: &str) -> String {
    let replayed =
        cairn_core_base::jj::bookmark_commit(&fx.fork.jj, &fx.fork.store, BRANCH).unwrap();
    cairn_vcs::jj::StoreGit::of(&fx.fork.store)
        .unwrap()
        .output(&["rev-list", "--count", &format!("{base}..{replayed}")])
        .unwrap()
        .trim()
        .to_string()
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_closed_dependency_leaves_a_parked_card_with_nothing_to_offer() {
    use crate::operator_requests::upstream_contribution::parked;
    use cairn_common::requests::DependencyStanding;
    let Some(fx) = approved_cut().await else {
        return;
    };
    let (_, _) = waiting_card(&fx).await;
    let replays = Recorder::default();
    sql(
        &fx.orch,
        "UPDATE upstream_contributions SET state='closed' WHERE id='dependency'",
    )
    .await;
    parked::reconcile(&fx.orch, &replays, None).await;
    let shown = card(&fx).await;
    let stack = open_facts(&shown)
        .stack
        .expect("the dependency is still named");
    assert_eq!(stack.standing, DependencyStanding::Closed);
    assert!(!stack.offers_choice());
    let refused = accept_as(&fx.orch, &shown, device_owner(now_ms()))
        .await
        .unwrap_err();
    assert!(refused.contains("closed without merging"), "{refused}");
    let version = shown.facts.as_ref().unwrap().version;
    parked::reconcile(&fx.orch, &replays, None).await;
    assert_eq!(card(&fx).await.facts.as_ref().unwrap().version, version);
    assert!(replays.calls().is_empty());
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_checks_claimed_cuts_alone_commit_is_anchored_until_its_request_ends() {
    use crate::models::{StackBase, StackEvidence};
    let Some(fx) = approved_cut().await else {
        return;
    };
    approve(&fx, &fx.head).await;
    let tip = upstream_tip(&fx);
    let onto = StackBase {
        contribution_id: "dependency".into(),
        upstream_full_name: fx.fork.upstream.clone(),
        pr_number: 5,
        head_ref: "cairn/5-base".into(),
        head: tip,
        evidence: StackEvidence::ChecksClaimed,
    };
    let filed = file_open_on(&fx, Some(onto)).await;
    assert!(matches!(filed, OpenFiling::Filed { .. }), "{filed:?}");
    let anchored = || {
        cairn_vcs::jj::StoreGit::of(&fx.fork.store)
            .unwrap()
            .output(&["rev-parse", "--verify", "refs/cairn/cut-alone/execution"])
    };
    assert!(anchored().is_ok(), "the commit its checks run on has a ref");
    let alone = anchored().unwrap().trim().to_string();
    let indexed = std::thread::scope(|scope| {
        scope
            .spawn(|| cairn_vcs::operation_indexing(&fx.fork.store, &[alone.as_str()]))
            .join()
            .unwrap()
    });
    assert!(
        indexed.is_ok(),
        "check planning pins an operation that indexes the alone commit: {indexed:?}"
    );
    let op_heads = || {
        let mut heads = std::fs::read_dir(fx.fork.store.join(".jj/repo/op_heads/heads"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        heads.sort();
        heads
    };
    let before = op_heads();
    cairn_vcs::import_detached_commit(&fx.fork.store, &alone, "index again").unwrap();
    assert_eq!(
        op_heads(),
        before,
        "re-indexing an indexed commit writes nothing"
    );
    let shown = card(&fx).await;
    let (operator, appearance) = device_owner(now_ms());
    decline(
        &fx.orch,
        &shown.id,
        shown.revision,
        "not now",
        &operator,
        &appearance,
    )
    .await
    .unwrap();
    crate::operator_requests::upstream_contribution::open::request_settled(
        &fx.orch,
        &shown.id,
        cairn_db::storage::requests::SettlementOutcome::Declined,
    )
    .await
    .unwrap();
    assert!(anchored().is_err(), "a resolved request releases the ref");
}
