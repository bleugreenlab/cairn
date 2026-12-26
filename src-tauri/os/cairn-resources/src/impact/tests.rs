use std::path::Path;
use std::sync::Arc;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::jj;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use cairn_impact::address::DEFAULT_LIMIT;
use serde_json::Value;

use super::*;

fn parse(query: &str, accepts_to: bool) -> Result<ImpactQuery, String> {
    parse_query(
        &cairn_common::query::parse_query_params(query).unwrap(),
        accepts_to,
    )
}

#[test]
fn files_are_split_and_normalized() {
    let query = parse(
        "files=src/a.rs,%20./src/b.rs,file:c.ts&limit=5&format=json",
        true,
    )
    .unwrap();
    assert_eq!(
        query.files.unwrap(),
        ["src/a.rs", "src/b.rs", "c.ts"].map(String::from)
    );
    assert_eq!((query.limit, query.json), (5, true));
    assert_eq!(parse("", true).unwrap().limit, DEFAULT_LIMIT);
}

#[test]
fn branch_is_read_as_to_and_says_so() {
    let query = parse("branch=agent/x", true).unwrap();
    assert_eq!(query.to.as_deref(), Some("agent/x"));
    assert_eq!(query.adjustments.len(), 1);
    assert!(parse("branch=a&to=b", true).is_err());
}

#[test]
fn unusable_keys_name_what_to_use_instead() {
    assert!(parse("from=main", true).unwrap_err().contains("files="));
    assert!(parse("to=x", false)
        .unwrap_err()
        .contains("cairn:@/impact?to=x"));
    assert!(parse("limit=101", true).unwrap_err().contains("100"));
    assert!(parse("limit=0", true).is_err());
    assert!(parse("files=,", true).is_err());
    assert!(parse("symbols=Foo::Bar", true).is_err());
    assert!(parse(
        &format!("symbols={}tail", "many,".repeat(MAX_SEED_SYMBOLS)),
        false
    )
    .is_err());
    assert!(parse("format=xml", true).is_err());
}

#[test]
fn sibling_reads_keep_a_quarter_of_the_limit() {
    let cut = |siblings: &[usize], limit| {
        let path = |i: &usize| format!("{i}.rs");
        let mut files: Vec<_> = (0..12)
            .map(|i| ImpactedFile {
                path: path(&i),
                score: 12.0 - i as f64,
                reasons: Vec::new(),
            })
            .collect();
        cut_to_limit(&mut files, limit, &siblings.iter().map(path).collect());
        files
            .iter()
            .map(|file| file.path.trim_end_matches(".rs").parse().unwrap())
            .collect::<Vec<usize>>()
    };
    assert_eq!(cut(&[], 8), [0, 1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(cut(&[9, 10, 11], 8), [0, 1, 2, 3, 4, 5, 9, 10]);
    assert_eq!(cut(&[0, 1, 2, 11], 8), [0, 1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(cut(&[11], 8), [0, 1, 2, 3, 4, 5, 6, 11]);
    assert_eq!(cut(&[11], 1), [0]);
    assert_eq!(cut(&[], 40).len(), 12);
}

const CHILD: &str = "cairn://p/prj/2/1/builder/impact";
const PARENT: &str = "cairn://p/prj/1/1/builder/impact";

struct World {
    orch: Orchestrator,
    jj: jj::JjEnv,
    store: std::path::PathBuf,
    home: tempfile::TempDir,
    repo: tempfile::TempDir,
}

fn git(repo: &Path, args: &[&str]) -> String {
    let out = cairn_core::internal::env::git()
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}");
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn write(repo: &Path, path: &str, text: &str) {
    let file = repo.join(path);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(file, text).unwrap();
}

fn commit(repo: &Path, message: &str) -> String {
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", message]);
    git(repo, &["rev-parse", "HEAD"])
}

fn orchestrator(home: &Path, db: Arc<LocalDb>, bin: &str) -> Orchestrator {
    Orchestrator::builder(
        Arc::new(DbState::new(
            db,
            Arc::new(SearchIndex::open_or_create(home.join("search")).unwrap()),
        )),
        Arc::new(TestServicesBuilder::new().build()),
        home.to_path_buf(),
        crate::test_support::test_surface_ports(),
    )
    .jj_binary_path(bin)
    .build()
}

async fn world(bin: &str) -> World {
    let home = tempfile::tempdir().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    git(repo, &["init", "-q", "-b", "main"]);
    git(repo, &["config", "user.email", "tests@cairn.local"]);
    git(repo, &["config", "user.name", "Cairn tests"]);
    write(
        repo,
        "web/math.ts",
        "export function add(a: number, b: number) { return a + b; }\n",
    );
    write(
        repo,
        "web/app.ts",
        "import { add } from \"./math\";\nexport const two = add(1, 1);\n",
    );
    write(
        repo,
        "web/secret.ts",
        "import { add } from \"./math\";\nexport const s = add(2, 2);\n",
    );
    write(repo, "docs/math.md", "adding\n");
    commit(repo, "one");
    write(
        repo,
        "docs/math.md",
        "See `web/math.ts` for adding numbers.\n",
    );
    write(repo, ".cairn/skills/math/SKILL.md", "Use `web/math.ts`.\n");
    write(
        repo,
        "web/math.ts",
        "export function add(a: number, b: number) { return b + a; }\n",
    );
    commit(repo, "two");
    write(repo, "web/gap.ts", "export const unrelatedGap = 1;\n");
    commit(repo, "gap only");
    git(repo, &["checkout", "-q", "-b", "agent/parent"]);
    write(
        repo,
        "web/math.ts",
        "export function sub(a: number, b: number) { return a - b; }\n",
    );
    commit(repo, "parent work");
    git(repo, &["checkout", "-q", "-b", "agent/child"]);
    write(
        repo,
        "web/child.ts",
        "import { sub } from \"./math\";\nexport const c = sub(1, 1);\n",
    );
    commit(repo, "child work");
    git(repo, &["checkout", "-q", "main"]);
    let jj = jj::environment(bin, home.path());
    let store = jj::project_store_dir(home.path(), repo);
    jj::ensure_project_store(&jj, &store, repo).unwrap();
    let db = LocalDb::open_migrated_for_test(home.path().join("impact.db"))
        .await
        .unwrap();
    db.execute_script(format!(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
           VALUES ('p', 'default', 'P', 'prj', '{}', 'main', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('i1', 'p', 1, 'T', 'active', 1, 1), ('i2', 'p', 2, 'T', 'active', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('e1', 'r', 'i1', 'p', 'running', 1, 1), ('e2', 'r', 'i2', 'p', 'running', 1, 1);
         INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, branch, base_branch, uri_segment, created_at, updated_at)
           VALUES ('j1', 'e1', 'i1', 'p', 'Builder', 'running', 'agent/parent', 'main', 'builder', 1, 1),
                  ('j2', 'e2', 'i2', 'p', 'Builder', 'running', 'agent/child', 'agent/parent', 'builder', 1, 1);
         INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
           VALUES('run-2', 'i2', 'p', 'j2', 'running', 1, 1);",
        repo.to_string_lossy().replace('\'', "''")
    ))
    .await
    .unwrap();
    World {
        orch: orchestrator(home.path(), Arc::new(db), bin),
        jj,
        store,
        home,
        repo: dir,
    }
}

impl World {
    async fn text_as(&self, run: Option<&str>, uri: &str) -> String {
        let request = McpCallbackRequest {
            run_id: run.map(str::to_string),
            tool: "read".to_string(),
            ..McpCallbackRequest::default()
        };
        crate::read_cairn_resource(&self.orch, &request, uri).await
    }

    async fn text(&self, uri: &str) -> String {
        self.text_as(None, uri).await
    }

    async fn json(&self, uri: &str) -> Value {
        let join = if uri.contains('?') { '&' } else { '?' };
        let text = self.text(&format!("{uri}{join}format=json")).await;
        let mut values = serde_json::Deserializer::from_str(&text).into_iter::<Value>();
        values
            .next()
            .unwrap()
            .unwrap_or_else(|error| panic!("{error}: {text}"))
    }

    fn stored(&self) -> Vec<u8> {
        std::fs::read(self.home.path().join("impact-graphs/p.json.zst")).unwrap()
    }
}

fn listed(value: &Value) -> Vec<&str> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item.as_str().or_else(|| item["path"].as_str()).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn node_impact_and_plan_show_the_same_active_overlap() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    assert!(world.json(CHILD).await.get("activeOverlap").is_none());
    let db = &world.orch.db.local;
    db.execute_script("UPDATE jobs SET base_branch = 'main' WHERE id = 'j2'")
        .await
        .unwrap();
    let branch_only = world.json(CHILD).await;
    assert_eq!(
        branch_only["activeOverlap"][0]["paths"],
        serde_json::json!(["web/math.ts"])
    );
    db.execute_script(
        r#"INSERT INTO artifacts
               (id, job_id, artifact_type, output_name, data, version, confirmed, created_at, updated_at)
           VALUES
               ('p1', 'j1', 'plan', 'plan', '{"title":"Parent plan","content":"Add `web/future.ts`."}', 1, 1, 1, 1),
               ('p2', 'j2', 'plan', 'plan', '{"title":"Child plan","content":"Edit `web/math.ts` and add `web/future.ts`."}', 1, 0, 1, 1);"#,
    )
    .await
    .unwrap();

    let impact_json = world.json(CHILD).await;
    let overlaps = impact_json["activeOverlap"].as_array().unwrap();
    assert_eq!(overlaps.len(), 1, "{impact_json}");
    assert_eq!(overlaps[0]["issue"], "cairn://p/prj/1");
    assert_eq!(overlaps[0]["status"], "running");
    assert_eq!(
        overlaps[0]["paths"],
        serde_json::json!(["web/future.ts", "web/math.ts"])
    );
    db.execute_script("UPDATE jobs SET branch = NULL WHERE id = 'j2'")
        .await
        .unwrap();
    let branchless = world.json(CHILD).await;
    assert_eq!(branchless["state"], "noBranch");
    assert_eq!(
        branchless["filesAddress"],
        "cairn://p/prj/impact?files=PATH,PATH"
    );
    assert_eq!(branchless["activeOverlap"], impact_json["activeOverlap"]);
    let branchless_text = world.text(CHILD).await;
    assert!(branchless_text.contains("This node has no branch"));
    assert!(branchless_text.contains("cairn://p/prj/impact?files=PATH,PATH"));
    let plan = "cairn://p/prj/2/1/builder/plan";
    let plan_json = world.json(plan).await;
    assert_eq!(plan_json["title"], "Child plan");
    assert!(plan_json.get("activeOverlap").is_none());
    for reply in [world.text(CHILD).await, world.text(plan).await] {
        let (_, advisory) = reply
            .split_once("## Overlapping active work")
            .unwrap_or_else(|| panic!("{reply}"));
        for expected in ["cairn://p/prj/1", "web/math.ts", "web/future.ts"] {
            assert!(advisory.contains(expected), "{reply}");
        }
        assert!(!advisory.contains("web/child.ts"), "{reply}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn named_files_rank_with_reasons_and_unusable_ones_are_named() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    let uri = "cairn://p/prj/impact?files=web/math.ts,no/such.ts";
    let answer = world.json(uri).await;
    assert_eq!(answer["state"], "ready", "{answer}");
    assert_eq!(listed(&answer["seeds"]), ["web/math.ts"]);
    assert_eq!(listed(&answer["notFound"]), ["no/such.ts"]);
    assert_eq!(answer["preflight"], Value::Null);
    let files = listed(&answer["files"]);
    assert!(files.contains(&"web/app.ts"), "{files:?}");
    assert!(!files.contains(&"docs/math.md"), "{files:?}");
    assert_eq!(answer["profile"], "check");
    assert!(answer.get("institutional").is_none());
    let reason = |path: &str| {
        let file = answer["files"]
            .as_array()
            .unwrap()
            .iter()
            .find(|file| file["path"] == path)
            .unwrap();
        file["reasons"].to_string()
    };
    assert!(reason("web/app.ts").contains("import"));

    let text = world.text(uri).await;
    assert!(text.contains("import with `web/math.ts`"), "{text}");
    assert!(
        text.contains("Not found, so not ranked: `no/such.ts`"),
        "{text}"
    );
    let one = world.json(&format!("{uri}&limit=1")).await;
    assert_eq!(one["files"].as_array().unwrap().len(), 1);
    let prose = world.json("cairn://p/prj/impact?files=docs/math.md").await;
    assert_eq!(listed(&prose["excluded"]), ["docs/math.md"]);
    assert!(listed(&prose["files"]).is_empty());
    let none = world.text("cairn://p/prj/impact?files=no/such.ts").await;
    assert!(none.contains("Nothing was ranked"), "{none}");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn explore_ranks_institutional_context_and_learns_only_new_follow_up_paths() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    let db = &world.orch.db.local;
    let now = chrono::Utc::now().timestamp();
    db.execute_script(format!(
        "INSERT INTO threads(id, project_id, name, created_at, updated_at)
           VALUES ('t', 'p', 'math', 1, 1);
         INSERT INTO tenets(id, project_id, number, proposing_thread_id, statement, rationale,
                            status, verdict, origin, proposer_principal_json, created_at, updated_at)
           VALUES ('t3', 'p', 3, 't', 'Keep web/math.ts simple', 'math decisions',
                   'approved', 'yes', 'standing', '{{}}', 1, 1),
                  ('t4', 'p', 4, 't', 'Use web/math.ts', NULL,
                   'proposed', NULL, 'standing', '{{}}', 1, 1);
         INSERT INTO artifacts(id, job_id, artifact_type, data, output_name, created_at, updated_at)
           VALUES ('a1', 'j1', 'plan', '{{}}', 'plan', 1, 1);
         INSERT INTO file_changes(id, job_id, file_path, status, created_at)
           VALUES ('recent', 'j1', 'web/math.ts', 'modified', {now}),
                  ('stale', 'j2', 'web/math.ts', 'modified', 1);
         INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch,
                                    opened_at, updated_at, github_pr_number, github_pr_url)
           VALUES ('mr', 'j1', 'p', 'i1', 'Math', 'topic', 'main', 1, 1, 42, 'https://example.com/pull/42');"
    )).await.unwrap();

    let uri = "cairn://p/prj/impact?files=web/math.ts&symbols=add";
    let node = "cairn://p/prj/1/1/builder/impact";
    for address in [uri, node] {
        let join = if address.contains('?') { '&' } else { '?' };
        let check = world.json(&format!("{address}{join}profile=check")).await;
        assert!(check.get("institutional").is_none(), "{check}");
        assert!(!check.to_string().contains("docs/math.md"), "{check}");

        let explore = world.json(&format!("{address}{join}profile=explore")).await;
        assert_eq!(explore["profile"], "explore", "{explore}");
        assert!(
            listed(&explore["files"]).contains(&"web/app.ts"),
            "{explore}"
        );
        let hits = explore["institutional"].as_array().unwrap();
        for (uri, kind) in [
            ("cairn://p/prj/1", "issue"),
            ("cairn://p/prj/tenets/3", "tenet"),
            ("file:docs/math.md", "doc"),
            ("cairn://p/prj/skills/math", "doc"),
        ] {
            assert!(
                hits.iter()
                    .any(|hit| hit["uri"] == uri && hit["reason"]["kind"] == kind),
                "{hits:?}"
            );
        }
        assert!(
            hits.iter().any(|hit| hit["pullRequest"]["number"] == 42
                && hit["plan"] == "cairn://p/prj/1/1/builder/plan"),
            "{hits:?}"
        );
        assert!(
            hits.iter().all(
                |hit| hit["uri"] != "cairn://p/prj/tenets/4" && hit["uri"] != "cairn://p/prj/2"
            ),
            "{hits:?}"
        );
    }
    let explore = world.json(&format!("{uri}&profile=explore")).await;
    assert_eq!(explore["symbols"][0]["uri"], "cairn://p/prj/symbols/add");

    let mut request = McpCallbackRequest {
        cwd: world.repo.path().to_string_lossy().into_owned(),
        run_id: Some("run-2".into()),
        callback_id: Some("impact-read".into()),
        tool: "read".into(),
        ..Default::default()
    };
    let explore_uri = format!("{uri}&profile=explore");
    let node_text =
        crate::read_cairn_resource(&world.orch, &request, "cairn:~/impact?profile=explore").await;
    assert!(node_text.contains("Institutional context"), "{node_text}");
    let text = crate::read_cairn_resource(
        &world.orch,
        &request,
        "cairn:@/impact?files=web/math.ts&symbols=add&profile=explore",
    )
    .await;
    assert!(
        text.contains("Institutional context") && !text.contains("web/gap.ts"),
        "{text}"
    );
    request.callback_id = Some("follow-up".into());
    for path in ["web/app.ts", "web/gap.ts", "web/gap.ts"] {
        impact::observe_gap_read(&world.orch, &request, "p", path).await;
    }

    let boosted = world.json(&explore_uri).await;
    assert!(
        boosted["files"]
            .as_array()
            .unwrap()
            .iter()
            .any(|file| file["path"] == "web/gap.ts" && file["reasons"][0]["kind"] == "gap-fill"),
        "{boosted}"
    );
    let check = world.json(uri).await;
    assert!(!check.to_string().contains("web/gap.ts"), "{check}");
    assert!(parse("profile=wide", true).is_err());
    assert!(parse("profile=wide", false).is_err());

    db.execute_script("UPDATE tenets SET status = 'superseded' WHERE id = 't3'")
        .await
        .unwrap();
    let refreshed = world.json(&explore_uri).await;
    assert!(
        !refreshed.to_string().contains("cairn://p/prj/tenets/3"),
        "{refreshed}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_node_explores_what_other_jobs_on_its_issue_read() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    git(world.repo.path(), &["branch", "agent/idle", "main"]);
    jj::import_git(&world.jj, &world.store).unwrap();
    let now = chrono::Utc::now().timestamp();
    world
        .orch
        .db
        .local
        .execute_script(format!(
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i3', 'p', 3, 'T', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e3', 'r', 'i3', 'p', 'running', 1, 1);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, branch, base_branch, uri_segment, parent_job_id, agent_config_id, created_at, updated_at)
               VALUES ('j3', 'e3', 'i3', 'p', 'Builder', 'running', 'agent/idle', 'main', 'builder', NULL, 'build', 1, 1),
                      ('j4', 'e3', 'i3', 'p', NULL, 'complete', NULL, NULL, 'map', 'j3', 'explore', 1, 1),
                      ('j5', 'e1', 'i1', 'p', NULL, 'complete', NULL, NULL, 'map', 'j1', 'explore', 1, 1);
             INSERT INTO job_file_activity (id, job_id, file_path, action, created_at)
               VALUES ('1', 'j4', 'web/gap.ts', 'read', {now}),
                      ('2', 'j5', 'web/gap.ts', 'read', {now}),
                      ('3', 'j5', 'web/math.ts', 'read', {now}),
                      ('4', 'j5', 'docs/math.md', 'read', {now}),
                      ('5', 'j5', 'web/missing.ts', 'read', {now}),
                      ('6', 'j3', 'web/app.ts', 'read', {now});"
        ))
        .await
        .unwrap();

    let idle = "cairn://p/prj/3/1/builder/impact";
    let explore = world.json(&format!("{idle}?profile=explore")).await;
    assert_eq!(listed(&explore["seeds"]), [""; 0], "{explore}");
    assert_eq!(
        listed(&explore["files"]),
        ["web/gap.ts"],
        "a node that has changed nothing sees its explorer's reads, not its own: {explore}"
    );
    assert_eq!(
        explore["files"][0]["reasons"],
        serde_json::json!([{"kind": "gap-fill", "via": "cairn://p/prj/3/1/builder/task/map"}])
    );
    let text = world.text(&format!("{idle}?profile=explore")).await;
    assert!(
        text.contains("read by `cairn://p/prj/3/1/builder/task/map`"),
        "{text}"
    );
    assert_eq!(listed(&world.json(idle).await["files"]), [""; 0]);

    let changed = world.json(&format!("{PARENT}?profile=explore")).await;
    let files = listed(&changed["files"]);
    assert!(
        files.contains(&"web/app.ts") && files.contains(&"web/gap.ts"),
        "{changed}"
    );
    assert!(
        ["web/math.ts", "docs/math.md", "web/missing.ts"]
            .iter()
            .all(|path| !files.contains(path)),
        "{changed}"
    );
    let check = world.json(PARENT).await;
    assert!(!check.to_string().contains("web/gap.ts"), "{check}");
    let other = world.json(&format!("{CHILD}?profile=explore")).await;
    assert!(!other.to_string().contains("web/gap.ts"), "{other}");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_stacked_node_seeds_its_own_change_over_its_parents() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    let parent = world.json(PARENT).await;
    assert_eq!(parent["state"], "ready", "{parent}");
    let before = world.stored();
    assert_eq!(listed(&parent["seeds"]), ["web/math.ts"]);
    let findings = parent["preflight"]["findings"].as_array().unwrap();
    assert_eq!(findings.len(), 2, "{parent}");
    assert_eq!(findings[0]["file"], "web/app.ts");
    let text = world.text(PARENT).await;
    assert!(
        text.contains("imports a name that is no longer exported: `add`"),
        "{text}"
    );

    let child = world.json(CHILD).await;
    assert_eq!(listed(&child["seeds"]), ["web/child.ts"], "{child}");
    assert!(
        listed(&child["files"]).contains(&"web/math.ts"),
        "the added file's import resolves in the overlay: {child}"
    );
    assert_eq!(child["preflight"]["findings"], serde_json::json!([]));
    assert_eq!(child["files"][0]["path"], "web/math.ts");
    assert_eq!(child["files"][0]["reasons"][0]["kind"], "symbol-ref");
    assert_eq!(child["files"][0]["reasons"][0]["via"], "sub");
    assert!(world.text(CHILD).await.contains("symbol reference: `sub`"));
    let explicit = world.json("cairn://p/prj/impact?symbols=add&limit=2").await;
    assert_eq!(explicit["files"].as_array().unwrap().len(), 2);
    assert_eq!(explicit["files"][0]["reasons"][0]["via"], "add");

    let narrowed = world.json(&format!("{CHILD}?files=web/math.ts")).await;
    assert_eq!(listed(&narrowed["notInChange"]), ["web/math.ts"]);
    assert_eq!(listed(&narrowed["files"]), [""; 0]);
    assert_eq!(world.stored(), before, "branch reads leave the graph alone");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_project_read_takes_a_revision_or_the_callers_branch() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    let named = world.json("cairn://p/prj/impact?to=agent/child").await;
    assert_eq!(
        listed(&named["seeds"]),
        ["web/child.ts", "web/math.ts"],
        "a named revision is compared with the default branch: {named}"
    );
    let alias = world.text("cairn://p/prj/impact?branch=agent/child").await;
    assert!(alias.contains("Adjusted:"), "{alias}");
    let own = world.text_as(Some("run-2"), "cairn://p/prj/impact").await;
    assert!(own.contains("Ranked from 1 file: `web/child.ts`"), "{own}");
    let home = world.text_as(Some("run-2"), "cairn:~/impact").await;
    assert!(
        home.contains("Ranked from 1 file: `web/child.ts`"),
        "{home}"
    );
    let nobody = world.text("cairn://p/prj/impact").await;
    assert!(
        nobody.contains("cairn://p/prj/impact?files=PATH,PATH"),
        "{nobody}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn the_graph_follows_the_default_branch_and_survives_a_restart() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    let uri = "cairn://p/prj/impact?files=web/math.ts";
    let first = world.json(uri).await;
    let orphan = world.home.path().join("impact-graphs/gone.json.zst");
    std::fs::write(&orphan, b"old").unwrap();

    let repo = world.repo.path();
    write(
        repo,
        "web/late.ts",
        "import { add } from \"./math\";\nexport const l = add(3, 3);\n",
    );
    let head = commit(repo, "three");
    jj::import_git(&world.jj, &world.store).unwrap();
    jj::set_bookmark_at(&world.jj, &world.store, "main", &head).unwrap();
    let behind = world.json(uri).await;
    assert_eq!(behind["graphCommit"], first["graphCommit"]);
    assert_eq!(behind["newerCommit"], head.as_str(), "{behind}");
    let mut updated = behind;
    for _ in 0..100 {
        if updated["graphCommit"] == head.as_str() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        updated = world.json(uri).await;
    }
    assert_eq!(updated["graphCommit"], head.as_str());
    assert_eq!(updated["newerCommit"], Value::Null);
    assert!(
        listed(&updated["files"]).contains(&"web/late.ts"),
        "{updated}"
    );
    for _ in 0..100 {
        if !orphan.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!orphan.exists(), "a deleted project's graph is removed");

    let World {
        orch,
        home,
        repo: _repo,
        ..
    } = world;
    let db = orch.db.local.clone();
    drop(orch);
    std::fs::remove_dir_all(home.path().join("search")).unwrap();
    let file = home.path().join("impact-graphs/p.json.zst");
    let written = std::fs::metadata(&file).unwrap().modified().unwrap();
    let restarted = orchestrator(home.path(), db, &bin);
    let request = McpCallbackRequest::default();
    let text = crate::read_cairn_resource(&restarted, &request, uri).await;
    assert!(text.contains("`web/late.ts`"), "{text}");
    assert_eq!(
        std::fs::metadata(&file).unwrap().modified().unwrap(),
        written,
        "the stored graph is loaded, not rebuilt"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn paths_a_file_read_refuses_are_never_shown() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    assert!(world.text(PARENT).await.contains("secret.ts"));
    let denied = world.repo.path().join("web/secret.ts");
    std::fs::write(
        world.home.path().join("settings.yaml"),
        format!("sandboxDenyRead:\n  - {}\n", denied.display()),
    )
    .unwrap();
    for uri in [PARENT, "cairn://p/prj/impact?files=web/math.ts"] {
        let text = world.text(uri).await;
        assert!(!text.contains("secret.ts"), "{uri}: {text}");
    }
    let asked = world.json("cairn://p/prj/impact?files=web/secret.ts").await;
    assert_eq!(listed(&asked["unreadable"]), ["web/secret.ts"]);
    assert_eq!(listed(&asked["files"]), [""; 0]);
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_project_whose_branch_cannot_be_resolved_says_so() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    world
        .orch
        .db
        .local
        .execute("UPDATE projects SET default_branch = 'nowhere'", ())
        .await
        .unwrap();
    let answer = world.json("cairn://p/prj/impact?files=web/math.ts").await;
    assert_eq!(answer["state"], "unavailable");
    assert!(answer["reason"].as_str().unwrap().contains("nowhere"));
    assert!(answer.get("files").is_none());
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_named_revision_is_compared_with_the_configured_default_branch() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    let parent = git(world.repo.path(), &["rev-parse", "agent/parent"]);
    jj::create_bookmark_at(&world.jj, &world.store, "master", &parent).unwrap();
    world
        .orch
        .db
        .local
        .execute("UPDATE projects SET default_branch = 'master'", ())
        .await
        .unwrap();
    let answer = world.json("cairn://p/prj/impact?to=agent/child").await;
    assert_eq!(answer["graphCommit"], parent.as_str(), "{answer}");
    assert_eq!(answer["change"]["base"], parent.as_str(), "{answer}");
    assert_eq!(
        listed(&answer["seeds"]),
        ["web/child.ts"],
        "a branch that is also called main is not the base: {answer}"
    );
}
