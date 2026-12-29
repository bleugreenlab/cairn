use crate::testing::{index_js, page, seeded};
use crate::{write_page, PageAddress, PageWriter};
use cairn_core_base::jj;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

#[tokio::test]
async fn a_draft_page_keeps_the_producing_bookmark_not_checkout_head() {
    let (orch, _) = seeded().await;
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();
    let checkout = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .current_dir(checkout.path())
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["config", "user.email", "test@cairn.local"]);
    git(&["config", "user.name", "Cairn Test"]);
    git(&["commit", "--allow-empty", "-q", "-m", "plan baseline"]);
    let baseline = git(&["rev-parse", "HEAD"]);
    git(&["commit", "--allow-empty", "-q", "-m", "checkout ahead"]);
    let env = jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = jj::project_store_dir(&orch.config_dir, checkout.path());
    jj::ensure_project_store(&env, &store, checkout.path()).unwrap();
    jj::create_bookmark_at(&env, &store, "producer", &baseline).unwrap();
    let db = &orch.db.local;
    db.execute(
        "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
        params![checkout.path().to_str().unwrap()],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET branch = 'producer' WHERE id = 'node-job'",
        (),
    )
    .await
    .unwrap();

    write_page(
        &orch,
        &PageAddress::parse("cairn://p/prj/7/1/builder/pages/sketch").unwrap(),
        &PageWriter {
            job_id: "node-job".into(),
        },
        &page(index_js()),
        false,
        false,
    )
    .await
    .unwrap();

    let written = db
        .query_all(
            "SELECT output_name, version, written_at_commit FROM artifacts WHERE job_id = 'node-job'",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?, row.opt_text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(written, vec![("pages/sketch".into(), 1, Some(baseline))]);
}
