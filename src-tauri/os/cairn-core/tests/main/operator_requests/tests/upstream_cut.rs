use super::{fixture, sql};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::upstream_contributions::cut::{self, CutSourceRef};
use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
use std::path::{Path, PathBuf};

struct Cut {
    orch: Orchestrator,
    _root: tempfile::TempDir,
    checkout: PathBuf,
    jj: cairn_core_base::jj::JjEnv,
    store: PathBuf,
    landings: [String; 2],
}

fn bare(path: &Path) {
    std::fs::create_dir_all(path).unwrap();
    git(path, &["init", "-q", "--bare", "-b", "main"]);
}

fn import_upstream(fx: &Cut) {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                cairn_core_base::jj::ensure_project_store(&fx.jj, &fx.store, &fx.checkout).unwrap();
                cairn_core_base::jj::import_remote_bookmark(&fx.jj, &fx.store, "upstream", "main")
                    .unwrap();
            })
            .join()
            .unwrap()
    });
}

async fn forked() -> Option<Cut> {
    let bin = jj_bin()?;
    let orch = fixture().await;
    let root = tempfile::tempdir().unwrap();
    let origin = root.path().join("origin.git");
    let upstream_git = root.path().join("upstream.git");
    let checkout = root.path().join("fork");
    bare(&origin);
    bare(&upstream_git);
    std::fs::create_dir_all(&checkout).unwrap();
    init_project(&checkout);
    git(
        &checkout,
        &["remote", "add", "origin", &origin.to_string_lossy()],
    );
    git(
        &checkout,
        &["remote", "add", "upstream", &upstream_git.to_string_lossy()],
    );
    git(&checkout, &["push", "-q", "upstream", "main"]);
    let mut landed = Vec::new();
    for (file, message) in [
        ("feature.rs", "feature (#2)"),
        ("fix.rs", "fix the feature (#2)"),
    ] {
        std::fs::write(checkout.join(file), "pub fn feature() {}\n").unwrap();
        git(&checkout, &["add", "-A"]);
        git(&checkout, &["commit", "-q", "-m", message]);
        landed.push(git_stdout(&checkout, &["rev-parse", "HEAD"]));
    }
    let landings: [String; 2] = landed.try_into().unwrap();
    git(&checkout, &["push", "-q", "origin", "main"]);
    git(&checkout, &["fetch", "-q", "upstream"]);
    orch.db
        .local
        .execute(
            "UPDATE projects SET repo_path=?1, default_branch='main', upstream_full_name='up/fork',
                    upstream_default_branch='main', upstream_tracking=1
              WHERE id='project'",
            (checkout.to_string_lossy().to_string(),),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('source','project',2,'Feature','active',1,1);
             INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch,
               target_branch, status, opened_at, updated_at, merged_at, merged_commit)
             VALUES ('mr-second', 'source-job-2', 'project', 'source', 'Fix', 'agent/y',
               'main', 'merged', 2, 2, 2, '{second}'),
                    ('mr-first', 'source-job-1', 'project', 'source', 'Feature', 'agent/x',
               'main', 'merged', 1, 1, 1, '{first}');",
            first = landings[0],
            second = landings[1],
        ))
        .await
        .unwrap();
    let jj = cairn_core_base::jj::environment(&bin, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &checkout);
    let fx = Cut {
        orch,
        _root: root,
        checkout,
        jj,
        store,
        landings,
    };
    import_upstream(&fx);
    Some(fx)
}

fn named(numbers: &[&str]) -> Vec<CutSourceRef> {
    CutSourceRef::parse_list(&serde_json::json!(numbers)).unwrap()
}

async fn resolve(fx: &Cut, numbers: &[&str]) -> Result<cut::ResolvedCut, String> {
    cut::resolve(
        &fx.orch,
        "project",
        &named(numbers),
        None,
        None,
        None,
        false,
    )
    .await
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn filing_a_cut_refuses_what_it_cannot_carry() {
    let Some(fx) = forked().await else {
        return;
    };
    let no_landing = resolve(&fx, &["#1"]).await.unwrap_err();
    assert!(
        no_landing.contains("project/1 has no landing on `main`"),
        "{no_landing}"
    );
    let missing = resolve(&fx, &["#9"]).await.unwrap_err();
    assert!(missing.contains("does not exist"), "{missing}");
    let other = resolve(&fx, &["elsewhere/2"]).await.unwrap_err();
    assert!(
        other.contains("only this project's own landings"),
        "{other}"
    );

    sql(
        &fx.orch,
        "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch,
           target_branch, status, opened_at, updated_at, merged_at, merged_commit)
         VALUES ('mr-gone', 'gone', 'project', 'source', 'Gone', 'agent/z', 'main',
           'merged', 3, 3, 3, 'ffffffffffffffffffffffffffffffffffffffff')",
    )
    .await;
    let gone = resolve(&fx, &["#2"]).await.unwrap_err();
    assert!(gone.contains("is not reachable from `main`"), "{gone}");
    sql(&fx.orch, "DELETE FROM merge_requests WHERE id='mr-gone'").await;

    git(&fx.checkout, &["push", "-q", "upstream", "main"]);
    git(&fx.checkout, &["fetch", "-q", "upstream"]);
    import_upstream(&fx);
    let upstreamed = resolve(&fx, &["#2"]).await.unwrap_err();
    assert!(
        upstreamed.contains("already reachable from upstream's `main`"),
        "{upstreamed}"
    );

    sql(&fx.orch, "UPDATE projects SET upstream_tracking=0").await;
    let off = resolve(&fx, &["#2"]).await.unwrap_err();
    assert!(off.contains("upstream tracking is off"), "{off}");
    for refusal in [no_landing, missing, other, gone, upstreamed, off] {
        assert!(refusal.ends_with("Nothing was filed."), "{refusal}");
    }
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_cut_that_needs_an_open_contribution_stacks_on_its_head() {
    let Some(fx) = forked().await else {
        return;
    };
    let upstream_tip = git_stdout(&fx.checkout, &["rev-parse", "upstream/main"]);
    let land = |content: &str, message: &str| {
        std::fs::write(fx.checkout.join("shared.rs"), content).unwrap();
        git(&fx.checkout, &["add", "-A"]);
        git(&fx.checkout, &["commit", "-q", "-m", message]);
        git_stdout(&fx.checkout, &["rev-parse", "HEAD"])
    };
    let dependency = land("a\n", "shared a (#3)");
    let dependent = land("b\n", "shared b (#4)");
    git(
        &fx.checkout,
        &["checkout", "-q", "-b", "port", &upstream_tip],
    );
    let port = land("a\n", "port shared a");
    git(&fx.checkout, &["checkout", "-q", "main"]);
    fx.orch
        .db
        .local
        .execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('dep','project',3,'Shared a','active',1,1),
                     ('dependent','project',4,'Shared b','active',1,1);
             INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch,
               target_branch, status, opened_at, updated_at, merged_at, merged_commit)
             VALUES ('mr-3', 'source-job-3', 'project', 'dep', 'A', 'agent/a', 'main',
                     'merged', 3, 3, 3, '{dependency}'),
                    ('mr-4', 'source-job-4', 'project', 'dependent', 'B', 'agent/b', 'main',
                     'merged', 4, 4, 4, '{dependent}');"
        ))
        .await
        .unwrap();
    import_upstream(&fx);

    let refused = resolve(&fx, &["#4"]).await.unwrap_err();
    for expected in [
        "project/4's landing",
        "conflicts in shared.rs",
        "project/3 (",
        "Nothing was filed.",
    ] {
        assert!(refused.contains(expected), "{expected}: {refused}");
    }

    fx.orch
        .db
        .local
        .execute_script(format!(
            "INSERT INTO upstream_contributions (id, project_id, upstream_full_name, pr_number,
               head_repository, head_ref, base_ref, provenance, state, state_observed_at_ms,
               last_known_head_sha, created_at_ms)
             VALUES ('c-unrelated', 'project', 'up/fork', 10, 'me/fork', 'cairn/2-feature',
                     'main', 'opened', 'open', 1, '{unrelated}', 1),
                    ('c-dep', 'project', 'up/fork', 11, 'me/fork', 'cairn/3-shared-a',
                     'main', 'opened', 'open', 1, '{port}', 2);
             INSERT INTO upstream_contribution_sources (contribution_id, fork_commit)
             VALUES ('c-unrelated', '{unrelated}'), ('c-dep', '{dependency}');",
            unrelated = fx.landings[0],
        ))
        .await
        .unwrap();
    let onto = resolve(&fx, &["#4"]).await.unwrap().cut.onto.unwrap();
    assert_eq!(
        (
            onto.contribution_id.as_str(),
            onto.pr_number,
            onto.head.as_str()
        ),
        ("c-dep", 11, port.as_str())
    );
    assert_eq!(
        onto.evidence,
        cairn_core::models::StackEvidence::Conflict {
            at: dependent.clone(),
            paths: vec!["shared.rs".into()]
        }
    );
    assert!(resolve(&fx, &["#2"]).await.unwrap().cut.onto.is_none());

    let proposed = cairn_core::upstream_contributions::stack::CutOntoRef {
        repository: None,
        number: 11,
    };
    let explicit = |numbers: &'static [&'static str]| {
        let (orch, proposed) = (&fx.orch, &proposed);
        async move {
            cut::resolve(
                orch,
                "project",
                &named(numbers),
                Some(proposed),
                None,
                None,
                false,
            )
            .await
        }
    };
    assert_eq!(
        explicit(&["#4"])
            .await
            .unwrap()
            .cut
            .onto
            .unwrap()
            .contribution_id,
        "c-dep"
    );
    let later = explicit(&["#2"]).await.unwrap_err();
    assert!(later.contains("precede this cut's last landing"), "{later}");
}

#[tokio::test]
async fn a_cut_and_an_ordinary_execution_never_continue_each_other() {
    let orch = fixture().await;
    const CUT: &str = r#"{"cut":{"upstreamBranch":"main","sources":[]}}"#;
    let candidates = |current: &'static str, prior: &'static str| {
        let orch = orch.clone();
        async move {
            orch.db
                .local
                .execute_script(format!(
                    "DELETE FROM jobs WHERE id='prior-job'; DELETE FROM executions WHERE id='prior';
                     UPDATE executions SET snapshot='{current}' WHERE id='execution';
                     INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot,lifecycle)
                       VALUES('prior','recipe','issue','project','failed',0,0,'{prior}','superseded');
                     INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,branch,created_at,updated_at,uri_segment)
                       VALUES('prior-job','prior','issue','project','Builder','failed','agent/prior',0,0,'builder');"
                ))
                .await
                .unwrap();
            cairn_core::execution::continuity::prior_branch_bearing_jobs(
                &orch.db.local,
                "issue",
                "execution",
            )
            .await
            .unwrap()
            .into_iter()
            .map(|candidate| candidate.job_id)
            .collect::<Vec<_>>()
        }
    };
    assert_eq!(candidates("{}", "{}").await, vec!["prior-job".to_string()]);
    assert!(
        candidates(CUT, "{}").await.is_empty(),
        "a cut adopts no fork branch"
    );
    assert!(
        candidates("{}", CUT).await.is_empty(),
        "an ordinary retry adopts no cut"
    );
    assert_eq!(candidates(CUT, CUT).await, vec!["prior-job".to_string()]);
}
