use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::projects::impact::{self, ImpactView};
use cairn_core_base::db::DbState;
use cairn_core_base::jj;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use cairn_db::storage::LocalDb;
use cairn_resources::testing::{read_cairn_resource, test_surface_ports};
use serde_json::{json, Value};

use super::{
    int, quote, rank, rows, situated, text, Feed, Res, Sample, Scope, Weights, LIMIT, PROJECT,
    PROJECT_ID,
};

const ACTIVE_BRANCHES: usize = 34;
const TASKS_PER_BRANCH: usize = 4;
const COMMITS_APART: usize = 8;
const PASSES: usize = 3;

fn git(repo: &Path, args: &[&str]) -> Res<String> {
    let out = Command::new("git")
        .current_dir(repo)
        .args([
            "-c",
            "user.name=replay",
            "-c",
            "user.email=replay@cairn.local",
        ])
        .args(args)
        .output()
        .map_err(|error| error.to_string())?;
    if !out.status.success() {
        return Err(format!(
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn branch_like(repo: &Path, name: &str, merged: &str) -> Res<()> {
    let parent = format!("{merged}^");
    let tree = format!("{merged}^{{tree}}");
    let work = git(repo, &["commit-tree", "-p", &parent, "-m", name, &tree])?;
    git(repo, &["update-ref", &format!("refs/heads/{name}"), &work])?;
    Ok(())
}

fn active_work(repo: &Path, history: &[&str]) -> Res<String> {
    let mut script = String::new();
    for index in 0..ACTIVE_BRANCHES {
        let merged = history[index * COMMITS_APART];
        branch_like(repo, &format!("agent/active-{index}"), merged)?;
        let changed = git(
            repo,
            &["diff", "--name-only", &format!("{merged}^"), merged],
        )?;
        let paths: Vec<String> = changed.lines().map(|path| format!("`{path}`")).collect();
        let plan = json!({"title": "Plan", "content": paths.join(", ")}).to_string();
        let number = 900_000 + index;
        script.push_str(&format!(
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('ai{index}', '{PROJECT_ID}', {number}, 'Active work {index}', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('ae{index}', 'r', 'ai{index}', '{PROJECT_ID}', 'running', 1, 1);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, branch, base_branch, uri_segment, created_at, updated_at)
               VALUES ('aj{index}', 'ae{index}', 'ai{index}', '{PROJECT_ID}', 'Builder', 'running', 'agent/active-{index}', 'main', 'builder', 1, 1);
             INSERT INTO artifacts (id, job_id, artifact_type, output_name, data, version, confirmed, created_at, updated_at)
               VALUES ('ap{index}', 'aj{index}', 'plan', 'plan', {}, 1, 1, 1, 1);",
            quote(&plan)
        ));
        for task in 0..TASKS_PER_BRANCH {
            script.push_str(&format!(
                "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, branch, base_branch, uri_segment, parent_job_id, created_at, updated_at)
                   VALUES ('aj{index}-{task}', 'ae{index}', 'ai{index}', '{PROJECT_ID}', 'complete', 'agent/active-{index}', 'main', 'task-{task}', 'aj{index}', 1, 1);"
            ));
        }
    }
    Ok(script)
}

fn caller(repo: &Path, history: &[&str], index: usize, sample: &Sample) -> Res<String> {
    let part = |name: &str| {
        sample
            .texts
            .get(name)
            .map(String::as_str)
            .unwrap_or_default()
    };
    let content = |text: &str| quote(&json!({"content": text}).to_string());
    let issue = sample.issue.as_deref().map_or("NULL".to_owned(), quote);
    let (thread, task) = (sample.role == "thread", sample.role == "task");
    let branch = format!("agent/caller-{index}");
    let mut script = String::new();
    if thread {
        script.push_str(&format!(
            "INSERT INTO threads (id, project_id, name, created_at, updated_at)
               VALUES ('ct{index}', '{PROJECT_ID}', 'caller-{index}', 1, 1);
             INSERT OR REPLACE INTO thread_intent (thread_id, id, working) VALUES ('ct{index}', 1, {});
             INSERT INTO jobs (id, project_id, status, uri_segment, thread_id, created_at, updated_at)
               VALUES ('cj{index}', '{PROJECT_ID}', 'running', 'thread', 'ct{index}', 1, 1);
             UPDATE threads SET session_job_id = 'cj{index}' WHERE id = 'ct{index}';",
            quote(part("working"))
        ));
    } else {
        if sample.changed.is_empty() {
            git(
                repo,
                &["update-ref", &format!("refs/heads/{branch}"), history[3]],
            )?;
        } else {
            branch_like(repo, &branch, history[1 + index * 2])?;
        }
        let owner = if task { "co" } else { "cj" };
        script.push_str(&format!(
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES ('ce{index}', 'r', {issue}, '{PROJECT_ID}', 'running', 1, {}, 'superseded');
             INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, branch, base_branch, uri_segment, created_at, updated_at)
               VALUES ('{owner}{index}', 'ce{index}', {issue}, '{PROJECT_ID}', 'Builder', 'running', '{branch}', 'main', 'builder', 1, 1);",
            1000 + index
        ));
        if task {
            script.push_str(&format!(
                "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, parent_job_id, agent_config_id, created_at, updated_at)
                   VALUES ('cj{index}', 'ce{index}', {issue}, '{PROJECT_ID}', 'running', 'work', 'co{index}', 'explore', 1, 1);"
            ));
        } else {
            script.push_str(&format!(
                "UPDATE issues SET description = {} WHERE id = {issue};",
                quote(part("launch"))
            ));
        }
    }
    let kind = match part("messageType") {
        "" => "user",
        kind => kind,
    };
    script.push_str(&format!(
        "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('cs{index}', 'cj{index}', 5, 5);
         UPDATE jobs SET current_session_id = 'cs{index}' WHERE id = 'cj{index}';
         INSERT INTO runs (id, project_id, job_id, session_id, run_seq, status, created_at, updated_at)
           VALUES ('cr{index}', '{PROJECT_ID}', 'cj{index}', 'cs{index}', 1, 'running', 5, 5);
         INSERT INTO events (id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
           VALUES ('cl{index}', 'cr{index}', 'cs{index}', 1, 6, 'user:launch', {}, 6),
                  ('cm{index}', 'cr{index}', 'cs{index}', 2, 7, {}, {}, 7);",
        content(part("launch")),
        quote(kind),
        content(part("message")),
    ));
    for (position, todo) in part("todos").lines().enumerate() {
        script.push_str(&format!(
            "INSERT INTO todos (id, job_id, todo_id, content, status, position, created_at, updated_at)
               VALUES ('cd{index}-{position}', 'cj{index}', '{position}', {}, 'pending', {position}, 1, 1);",
            quote(todo)
        ));
    }
    if let Some((title, plan)) = part("plan").split_once('\n') {
        script.push_str(&format!(
            "INSERT INTO artifacts (id, job_id, artifact_type, output_name, data, version, confirmed, created_at, updated_at)
               VALUES ('cp{index}', 'cj{index}', 'plan', 'plan', {}, 1, 1, 1, 1);",
            quote(&json!({"title": title, "content": plan}).to_string())
        ));
    }
    let recent = sample.recent.iter().rev().map(|touch| &touch.target);
    for (number, target) in sample.seen.iter().chain(recent).enumerate() {
        if let Some(path) = target.strip_prefix("file:") {
            script.push_str(&format!(
                "INSERT INTO job_file_activity (id, job_id, file_path, action, created_at)
                   VALUES ('cf{index}-{number}', 'cj{index}', {}, 'read', 9);",
                quote(path)
            ));
        }
        script.push_str(&format!(
            "INSERT INTO tool_calls (id, job_id, run_id, number, verb, payload_json, payload_bytes, status, items_json, received_ms, expires_ms)
               VALUES ('cc{index}-{number}', 'cj{index}', 'cr{index}', {number}, 'read', {}, 9, 'succeeded', '[\"succeeded\"]', {}, 99999999999999);",
            quote(&json!({"paths": [target]}).to_string()),
            9000 + number
        ));
    }
    Ok(script)
}

fn summary(mut took: Vec<f64>) -> Value {
    took.sort_by(f64::total_cmp);
    let at = |share: f64| {
        let index = ((took.len() as f64 * share) as usize).min(took.len() - 1);
        (took[index] * 10.0).round() / 10.0
    };
    json!({"reads": took.len(), "p50": at(0.5), "p99": at(0.99), "max": at(1.0)})
}

pub(super) async fn run(source: &Path, tip: &str, data: &Path, out: &Path, split: &str) -> Res<()> {
    let jj_bin = cairn_vcs::jj::testing::resolve_jj().ok_or("jj is not installed")?;
    let (home, checkout) = (
        tempfile::tempdir().map_err(|error| error.to_string())?,
        tempfile::tempdir().map_err(|error| error.to_string())?,
    );
    let repo = checkout.path();
    git(repo, &["init", "-q", "-b", "main"])?;
    let refspec = format!("{tip}:refs/heads/main");
    git(
        repo,
        &[
            "fetch",
            "-q",
            "--no-tags",
            "--update-head-ok",
            &source.to_string_lossy(),
            &refspec,
        ],
    )?;
    // WHY: a read check resolves each path on disk, which costs more for a missing file.
    git(repo, &["checkout", "-q", "-f", "main"])?;
    let listed = git(
        repo,
        &["rev-list", "--first-parent", "--max-count=400", "main"],
    )?;
    let history: Vec<&str> = listed.lines().collect();

    let (mut feed, setup) = Feed::load(data)?;
    let db = LocalDb::open_migrated_for_test(home.path().join("whole.db"))
        .await
        .map_err(|error| error.to_string())?;
    let apply = |script: String| async {
        db.execute_script(script)
            .await
            .map_err(|error| error.to_string())
    };
    apply(setup).await?;
    feed.advance(&db, i64::MAX).await?;
    let samples: Vec<Sample> = rows(data, "samples")?
        .into_iter()
        .map(|row| serde_json::from_value(row).map_err(|error| error.to_string()))
        .collect::<Res<Vec<Sample>>>()?
        .into_iter()
        .filter(|sample| sample.split == split)
        .collect();
    apply(format!(
        "UPDATE projects SET repo_path = {} WHERE id = '{PROJECT_ID}';
         UPDATE issues SET status = 'merged';",
        quote(&repo.to_string_lossy())
    ))
    .await?;
    apply(active_work(repo, &history)?).await?;
    for (index, sample) in samples.iter().enumerate() {
        apply(caller(repo, &history, index, sample)?).await?;
    }
    let issues = rows(data, "issues")?;
    eprintln!(
        "{} issues up to {}, {} callers, {ACTIVE_BRANCHES} active branches",
        issues.len(),
        issues
            .iter()
            .map(|row| int(row, "number"))
            .max()
            .unwrap_or(0),
        samples.len()
    );

    let store = jj::project_store_dir(home.path(), repo);
    jj::ensure_project_store(&jj::environment(&jj_bin, home.path()), &store, repo)?;
    let search = SearchIndex::open_or_create(home.path().join("search"))
        .map_err(|error| error.to_string())?;
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(db), Arc::new(search))),
        Arc::new(TestServicesBuilder::new().build()),
        home.path().to_path_buf(),
        test_surface_ports(),
    )
    .jj_binary_path(jj_bin)
    .build();
    let request = |index: usize, pass: usize| McpCallbackRequest {
        cwd: repo.to_string_lossy().into_owned(),
        run_id: Some(format!("cr{index}")),
        callback_id: Some(format!("{pass}-{index}")),
        tool: "read".into(),
        ..Default::default()
    };
    loop {
        let answer =
            read_cairn_resource(&orch, &request(0, 0), "cairn:~/relevant?format=json").await;
        if answer.contains("\"state\": \"ready\"") {
            break;
        }
        if !answer.contains("\"state\": \"warming\"") {
            return Err(format!("the graph did not warm: {answer}"));
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let mut took = BTreeMap::<String, Vec<f64>>::new();
    let mut results = Vec::new();
    for pass in 0..=PASSES {
        for (index, sample) in samples.iter().enumerate() {
            let asked = request(index, pass);
            let started = Instant::now();
            let answer = read_cairn_resource(&orch, &asked, "cairn:~/relevant").await;
            let ms = started.elapsed().as_secs_f64() * 1e3;
            if !answer.contains("# Relevant now") || !answer.contains("Ranked from: ") {
                return Err(format!("{}: {answer}", sample.id));
            }
            // WHY: the first pass fills the same caches a running app keeps warm.
            if pass == 0 {
                continue;
            }
            let overlap = answer.contains("## Overlapping active work");
            let work = match (sample.role.as_str(), sample.changed.is_empty()) {
                ("thread", _) => "no branch",
                (_, true) => "unchanged branch",
                _ => "changed branch",
            };
            for group in ["all", sample.role.as_str(), work] {
                took.entry(group.to_owned()).or_default().push(ms);
            }
            results.push(json!({"id": sample.id, "role": sample.role, "work": work, "overlap": overlap, "pass": pass, "ms": ms}));
        }
    }
    let ImpactView::Ready { graph, .. } =
        impact::current(&orch, &orch.db.local, PROJECT_ID).await?
    else {
        return Err("the graph was dropped".into());
    };
    let visible = Arc::new(impact::readable(&orch, repo));
    let started = Instant::now();
    let checked = graph
        .indexed_words()
        .filter(|(path, _)| visible(path))
        .count();
    println!(
        "{checked} files may be shown; one check takes {:.1} us",
        started.elapsed().as_secs_f64() * 1e6 / graph.indexed_words().count() as f64
    );
    let scope = Scope {
        db: &orch.db.local,
        project: PROJECT,
        project_id: PROJECT_ID,
        graph: &graph,
        institutions: &orch.institutions,
        visible,
        now: samples.iter().map(|sample| sample.at).max().unwrap_or(0),
    };
    for sample in &samples {
        let situation = Arc::new(situated(sample, Weights::default()));
        let started = Instant::now();
        rank(&scope, situation, LIMIT).await?;
        took.entry("ranking alone, with read checks".to_owned())
            .or_default()
            .push(started.elapsed().as_secs_f64() * 1e3);
    }
    let lines: String = results.iter().map(|row| format!("{row}\n")).collect();
    std::fs::write(out, lines).map_err(|error| error.to_string())?;
    let report: BTreeMap<String, Value> = took
        .into_iter()
        .map(|(group, took)| (group, summary(took)))
        .collect();
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|error| error.to_string())?
    );
    let shown = results.iter().filter(|row| row["overlap"] == true).count();
    println!(
        "{shown} of {} reads listed overlap; slowest {}",
        results.len(),
        {
            let slowest = results.iter().max_by(|a, b| {
                a["ms"]
                    .as_f64()
                    .unwrap_or(0.0)
                    .total_cmp(&b["ms"].as_f64().unwrap_or(0.0))
            });
            slowest.map_or(String::new(), |row| {
                format!("{} {}", text(row, "role"), text(row, "work"))
            })
        }
    );
    Ok(())
}
