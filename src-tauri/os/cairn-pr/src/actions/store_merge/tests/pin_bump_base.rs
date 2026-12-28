use super::*;
use crate::actions::pin_bump::{collect_inputs, evaluate, CollectedVerdict, PinBumpRefusal};
use cairn_db::models::HumanBaseMergePolicyReadState;

const PIN: &str = "tools/claude-pin.json";
const CONFIG: &str = "checks:
  claude-pin:
    command: cargo nextest run pin
    verdictPlatforms: [linux]
pinBumps:
  claude:
    pin: tools/claude-pin.json
    checks: [claude-pin]
    platforms: [linux]
";

fn pin(version: &str) -> String {
    serde_json::json!({ "version": version, "skip": [] }).to_string()
}

fn bump_from(fx: &MergeFixture, branch: &str, base: &str, version: &str) -> String {
    let workspace = fx._wts.path().join(branch.replace('/', "-"));
    cairn_core_base::jj::add_workspace(&fx.jj, &fx.store, &workspace, branch, base, None).unwrap();
    std::fs::write(workspace.join(PIN), pin(version)).unwrap();
    cairn_core_base::jj::seal(&fx.jj, &workspace, "bump claude", None).unwrap();
    cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, branch).unwrap()
}

fn set_local_main(fx: &MergeFixture, commit: &str) {
    fx.jj
        .run(
            &fx.store,
            &[
                "bookmark",
                "set",
                "main",
                "-r",
                commit,
                "--allow-backwards",
                "--ignore-working-copy",
            ],
            "leave local main behind origin",
        )
        .unwrap();
}

fn green_at(head: &str) -> Vec<CollectedVerdict> {
    vec![CollectedVerdict {
        arch: Some("x86_64".into()),
        check: "claude-pin".to_string(),
        platform: "linux".to_string(),
        commit_sha: head.to_string(),
        observation_id: "obs".to_string(),
        disposition: "fresh".to_string(),
        passed: true,
        failure_kind: None,
        parsed: Some(
            serde_json::from_value(serde_json::json!({
                "parser": "nextest", "complete": true, "selection": "full",
                "passed": 3, "failed": 0, "skipped": 0, "failures": []
            }))
            .unwrap(),
        ),
    }]
}

async fn inputs_for(
    fx: &MergeFixture,
    source: &str,
    is_local: bool,
) -> crate::actions::pin_bump::PinBumpInputs {
    let mut ctx = fx.ctx.clone();
    ctx.target_branch = "main".to_string();
    ctx.source_branch = source.to_string();
    ctx.mr.is_local = is_local;
    collect_inputs(
        &fx.orch,
        &fx.orch.db.local,
        &ctx,
        "main",
        HumanBaseMergePolicyReadState::from_stored(r#"{"version":1,"state":"disabled"}"#),
    )
    .await
}

#[tokio::test]
async fn a_pin_bump_is_judged_against_main_at_origin_not_a_stale_local_main() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[(".cairn/config.yaml", CONFIG), (PIN, &pin("1.0.0"))],
    )
    .await;
    let stale = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    advance_main(&fx, "unrelated.rs", "unrelated\n");
    let moved_config = CONFIG.replace("nextest run pin", "nextest run pin --locked");
    advance_main(&fx, ".cairn/config.yaml", &moved_config);
    let origin = advance_main(&fx, PIN, &pin("1.1.0"));
    fx.jj
        .run(
            &fx.store,
            &[
                "bookmark",
                "track",
                "main",
                "--remote=origin",
                "--ignore-working-copy",
            ],
            "track main@origin",
        )
        .unwrap();
    cairn_core_base::jj::tests::push_bookmark_to_origin(&fx.jj, &fx.store, "main");
    set_local_main(&fx, &stale);
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), origin);

    let current = bump_from(&fx, "agent/PROJ-3-builder-0", &origin, "1.2.0");
    let mut inputs = inputs_for(&fx, "agent/PROJ-3-builder-0", false).await;
    assert_eq!(inputs.target_tip.as_deref(), Ok(origin.as_str()));
    assert_eq!(inputs.merge_base.as_deref(), Ok(origin.as_str()));
    let files = inputs.changed_files.clone().unwrap();
    assert_eq!(
        files.iter().map(|f| f.path.as_str()).collect::<Vec<_>>(),
        [PIN]
    );
    assert_eq!(
        inputs.base_config.as_ref().unwrap().checks["claude-pin"].command,
        "cargo nextest run pin --locked"
    );
    assert_eq!(inputs.base_pin, Ok(Some(pin("1.1.0"))));
    inputs.verdicts = Ok(green_at(&current));
    let evidence = evaluate(&inputs).expect("a one-file bump on main@origin is admitted");
    assert_eq!(evidence.base_commit, origin);
    assert_eq!(evidence.from_version, "1.1.0");
    assert_eq!(evidence.to_version, "1.2.0");

    let behind = bump_from(&fx, "agent/PROJ-4-builder-0", &stale, "1.2.0");
    let mut inputs = inputs_for(&fx, "agent/PROJ-4-builder-0", false).await;
    inputs.verdicts = Ok(green_at(&behind));
    assert_eq!(
        evaluate(&inputs).unwrap_err(),
        PinBumpRefusal::NotOnCurrentBase {
            merge_base: stale.clone(),
            target_tip: origin.clone(),
        }
    );

    let local = inputs_for(&fx, "agent/PROJ-4-builder-0", true).await;
    assert_eq!(local.target_tip.as_deref(), Ok(stale.as_str()));
    assert_eq!(local.merge_base.as_deref(), Ok(stale.as_str()));
}
