use std::collections::HashMap;

use serde_json::{json, Value};

use crate::execution::gates::env;
use cairn_core::execution::gates::cancellation::{cancel_for_test as cancel, Actor};
use cairn_core::execution::gates::census::{
    gated_executions_for_issues_conn, gated_executions_for_project_conn, oracle,
    IssueGatedExecutions,
};
use cairn_core::execution::gates::sweep::testing::{execution, file, now, Env};
use cairn_core::execution::gates::sweep::{release, sweep_at, ReleaseCause};
use cairn_core::transitions::Resolution;
use cairn_core_base::storage::{LocalDb, RowExt};

fn issue_ids() -> Vec<String> {
    ["i1", "i2", "i3", "i4", "i5", "ip"]
        .into_iter()
        .map(str::to_string)
        .collect()
}

type Census = HashMap<String, IssueGatedExecutions>;

async fn stored(db: &LocalDb) -> Census {
    db.read(|conn| {
        Box::pin(async move { gated_executions_for_issues_conn(conn, &issue_ids()).await })
    })
    .await
    .unwrap()
}

async fn derived(db: &LocalDb) -> Census {
    db.read(|conn| {
        Box::pin(async move { oracle::gated_executions_for_issues_conn(conn, &issue_ids()).await })
    })
    .await
    .unwrap()
}

async fn agrees(db: &LocalDb, step: &str) -> Census {
    let stored = stored(db).await;
    assert_eq!(
        stored,
        derived(db).await,
        "{step}: stored and derived differ"
    );
    let project = db
        .read(|conn| Box::pin(async move { gated_executions_for_project_conn(conn, "p").await }))
        .await
        .unwrap();
    assert_eq!(project, stored, "{step}: the project read differs");
    stored
}

fn lines(census: &Census, number: i32) -> Vec<String> {
    census
        .get(&format!("i{number}"))
        .map(|gated| {
            gated
                .held
                .iter()
                .chain(&gated.wont_start)
                .map(|execution| execution.line.clone())
                .collect()
        })
        .unwrap_or_default()
}

fn waiting() -> Value {
    json!([{"fact": "clock", "notBefore": "2099-01-01T00:00:00Z"}])
}

fn merged_after(number: i32) -> Value {
    json!([{"fact": "issue_resolution", "issue": format!("cairn://p/prj/{number}"), "resolution": "merged"}])
}

async fn resolve(env: &Env, number: i32, resolution: Resolution) -> Result<(), String> {
    cairn_core::issues::crud::resolve(
        &env.db,
        &*env.orch.services.clock,
        &format!("i{number}"),
        resolution,
        "device",
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

async fn reopen(env: &Env, number: i32) -> Result<(), String> {
    cairn_core::issues::crud::unresolve(&env.db, &*env.orch.services.clock, &format!("i{number}"))
        .await
        .map_err(|error| error.to_string())
}

async fn newest(env: &Env, number: i32) -> Result<String, String> {
    env.db
        .query_opt_text(
            "SELECT e.id FROM executions e JOIN issues i ON i.id = e.issue_id
              WHERE i.number = ?1 ORDER BY e.seq DESC LIMIT 1",
            (number,),
        )
        .await
        .unwrap()
        .ok_or_else(|| format!("i{number} has no execution"))
}

async fn sweep(env: &Env) -> Result<(), String> {
    sweep_at(&env.orch, now()).await.map(|_| ())
}

async fn override_release(env: &Env, number: i32) -> Result<(), String> {
    let id = newest(env, number).await?;
    release(
        &env.orch,
        &id,
        ReleaseCause::Override {
            principal: json!("operator"),
        },
    )
    .await
    .map(|_| ())
}

async fn withdraw(env: &Env, number: i32) -> Result<(), String> {
    let id = newest(env, number).await?;
    let operator = Actor {
        kind: "operator".into(),
        id: Some("verified".into()),
    };
    cancel(&env.orch, &env.db, &id, operator, "execution", false)
        .await
        .map(|_| ())
}

async fn replace(env: &Env, number: i32, keep_first: bool) -> Result<(), String> {
    let id = newest(env, number).await?;
    let first = env
        .db
        .query_opt_text(
            "SELECT predicate_json FROM execution_gates WHERE execution_id = ?1 ORDER BY seq LIMIT 1",
            (id.clone(),),
        )
        .await
        .unwrap();
    let gates: Vec<String> = first.into_iter().filter(|_| keep_first).collect();
    cairn_core::execution::gates::authoring::replace_gates(&env.orch, &id, &gates, "execution")
        .await
        .map(|_| ())
}

fn announced() -> bool {
    cairn_db::stored_status::take_delivered_on_this_thread()
        .iter()
        .any(|(projection, project)| projection == "issue_list" && project == "p")
}

#[tokio::test]
async fn each_writer_stores_what_the_census_derives() {
    let env = env("standing-filing.db").await;
    let _ = announced();
    file(&env, 1, waiting()).await.unwrap();
    assert!(announced(), "filing announces");
    let census = agrees(&env.db, "filed").await;
    let filed = lines(&census, 1);
    assert_eq!(filed.len(), 1);
    assert!(
        filed[0].starts_with("exec 1 — held, waiting on "),
        "{filed:?}"
    );

    file(&env, 1, waiting()).await.unwrap();
    let census = agrees(&env.db, "superseded").await;
    assert_eq!(census["i1"].held.len(), 1);
    assert_eq!(
        census["i1"].wont_start[0].line,
        "exec 1 — won't start: superseded by exec 2"
    );

    resolve(&env, 1, Resolution::Merged).await.unwrap();
    assert!(announced(), "resolution announces");
    let census = agrees(&env.db, "merged").await;
    assert!(census["i1"].held.is_empty());
    assert_eq!(
        lines(&census, 1),
        vec![
            "exec 1 — won't start: prj/1 merged".to_string(),
            "exec 2 — won't start: prj/1 merged".to_string(),
        ]
    );
    resolve(&env, 1, Resolution::Closed).await.unwrap();
    assert_eq!(
        lines(&agrees(&env.db, "merged then closed").await, 1)[0],
        "exec 1 — won't start: prj/1 merged",
        "a merge outranks a later close"
    );

    reopen(&env, 1).await.unwrap();
    let census = agrees(&env.db, "reopened").await;
    assert_eq!(census["i1"].held.len(), 1);
    assert_eq!(
        census["i1"].wont_start[0].line,
        "exec 1 — won't start: superseded by exec 2"
    );

    file(&env, 2, waiting()).await.unwrap();
    resolve(&env, 2, Resolution::Closed).await.unwrap();
    assert_eq!(
        lines(&agrees(&env.db, "closed").await, 2),
        vec!["exec 1 — won't start: prj/2 closed".to_string()]
    );

    file(&env, 3, waiting()).await.unwrap();
    let _ = announced();
    withdraw(&env, 3).await.unwrap();
    assert!(announced(), "withdrawal announces");
    assert!(lines(&agrees(&env.db, "withdrawn").await, 3).is_empty());

    file(&env, 4, waiting()).await.unwrap();
    override_release(&env, 4).await.unwrap();
    assert!(lines(&agrees(&env.db, "released early").await, 4).is_empty());

    file(&env, 5, json!([waiting()[0], merged_after(9)[0]]))
        .await
        .unwrap();
    replace(&env, 5, true).await.unwrap();
    assert_eq!(lines(&agrees(&env.db, "patched").await, 5).len(), 1);
    replace(&env, 5, false).await.unwrap();
    assert!(lines(&agrees(&env.db, "ungated").await, 5).is_empty());

    let env = env_with_dependency().await;
    sweep(&env).await.unwrap();
    let census = agrees(&env.db, "swept").await;
    assert!(
        lines(&census, 2)[0].ends_with("(no verdict yet)"),
        "{census:?}"
    );
    resolve(&env, 1, Resolution::Merged).await.unwrap();
    sweep(&env).await.unwrap();
    assert!(lines(&agrees(&env.db, "released").await, 2).is_empty());
}

async fn env_with_dependency() -> Env {
    let env = env("standing-sweep.db").await;
    file(&env, 2, merged_after(1)).await.unwrap();
    env
}

struct Lcg(u64);

impl Lcg {
    fn next(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound
    }
}

#[tokio::test]
async fn random_writer_sequences_keep_stored_equal_to_derived() {
    for seed in [7_u64, 1_312] {
        let env = env(&format!("standing-random-{seed}.db")).await;
        let mut rng = Lcg(seed);
        for step in 0..36 {
            let number = rng.next(5) as i32 + 1;
            let other = rng.next(5) as i32 + 1;
            let (label, result) = match rng.next(10) {
                0 | 1 => (
                    "file waiting",
                    file(&env, number, waiting()).await.map(|_| ()),
                ),
                2 => (
                    "file after",
                    file(&env, number, merged_after(other)).await.map(|_| ()),
                ),
                3 => ("sweep", sweep(&env).await),
                4 => ("merge", resolve(&env, number, Resolution::Merged).await),
                5 => ("close", resolve(&env, number, Resolution::Closed).await),
                6 => ("reopen", reopen(&env, number).await),
                7 => ("override", override_release(&env, number).await),
                8 => ("withdraw", withdraw(&env, number).await),
                _ => ("patch", replace(&env, number, rng.next(2) == 0).await),
            };
            agrees(
                &env.db,
                &format!("seed {seed} step {step}: {label} i{number} ({result:?})"),
            )
            .await;
        }
    }
}

#[tokio::test]
async fn a_rolled_back_write_stores_and_announces_nothing() {
    let env = env("standing-rollback.db").await;
    file(&env, 1, waiting()).await.unwrap();
    let id = execution(&env, 1).await.0;
    let _ = announced();
    let failed = env
        .db
        .write(|conn| {
            let id = id.clone();
            Box::pin(async move {
                let written =
                    cairn_db::stored_status::executions::set_ungated(conn, &id, Some("p")).await?;
                assert!(written.changed());
                Err::<(), _>(cairn_core_base::storage::DbError::Internal(
                    "rolled back".into(),
                ))
            })
        })
        .await;
    assert!(failed.is_err());
    assert!(!announced(), "a rolled-back write announces nothing");
    assert_eq!(agrees(&env.db, "rolled back").await["i1"].held.len(), 1);
}

const MIGRATION: &str =
    include_str!("../../../../../../turso_migrations/0520_execution_gate_standing.sql");

fn backfill_statements() -> Vec<String> {
    let code = MIGRATION
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    code.split(';')
        .map(str::trim)
        .filter(|statement| statement.starts_with("UPDATE"))
        .map(str::to_string)
        .collect()
}

#[tokio::test]
async fn the_backfill_stores_what_the_census_derives() {
    let statements = backfill_statements();
    assert_eq!(statements.len(), 2, "{statements:#?}");
    let db = cairn_core_base::storage::migrated_test_db("standing-backfill.db").await;
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, merged_at, closed_at, created_at, updated_at)
           VALUES('i1', 'p', 1, 'Open', 'backlog', 'backlog', 'none', NULL, NULL, 1, 1),
                 ('i2', 'p', 2, 'Merged', 'merged', 'merged', 'none', 5, NULL, 1, 1),
                 ('i3', 'p', 3, 'Closed', 'closed', 'closed', 'none', NULL, 5, 1, 1),
                 ('i4', 'p', 4, 'Both', 'merged', 'merged', 'none', 6, 5, 1, 1);
         INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle, released_at)
           VALUES('held', 'r', 'i1', 'p', 'held', 1, 1, 'pending', NULL),
                 ('fenced', 'r', 'i1', 'p', 'held', 1, 2, 'superseded', NULL),
                 ('fenced-unnamed', 'r', 'i1', 'p', 'held', 1, 3, 'superseded', NULL),
                 ('started', 'r', 'i1', 'p', 'running', 1, 4, 'parallel', 9),
                 ('ungated', 'r', 'i1', 'p', 'running', 1, 5, 'parallel', NULL),
                 ('withdrawn', 'r', 'i1', 'p', 'withdrawn', 1, 6, 'withdrawn', NULL),
                 ('withdrawn-unaudited', 'r', 'i1', 'p', 'withdrawn', 1, 7, 'withdrawn', NULL),
                 ('on-merged', 'r', 'i2', 'p', 'held', 1, 1, 'pending', NULL),
                 ('fenced-on-closed', 'r', 'i3', 'p', 'held', 1, 1, 'superseded', NULL),
                 ('closed-successor', 'r', 'i3', 'p', 'held', 1, 2, 'pending', NULL),
                 ('on-both', 'r', 'i4', 'p', 'held', 1, 1, 'pending', NULL);
         INSERT INTO execution_supersessions(id, issue_id, superseded_execution_id, successor_execution_id, reason, actor_kind, actor_ref, created_at)
           VALUES('s1', 'i1', 'fenced', 'held', 'successor_created', 'system', NULL, 2),
                 ('s2', 'i1', 'withdrawn', NULL, 'withdrawn', 'operator', 'verified', 1900000000),
                 ('s3', 'i3', 'fenced-on-closed', 'closed-successor', 'successor_created', 'system', NULL, 2);",
    )
    .await
    .unwrap();
    let mut gates = String::new();
    for (n, execution) in [
        "held",
        "fenced",
        "fenced-unnamed",
        "started",
        "withdrawn",
        "withdrawn-unaudited",
        "on-merged",
        "fenced-on-closed",
        "closed-successor",
        "on-both",
    ]
    .into_iter()
    .enumerate()
    {
        gates.push_str(&format!(
            "INSERT INTO execution_gates(id, execution_id, seq, predicate_json, created_at)
               VALUES('g{n}', '{execution}', 0, '{}', 1);",
            cairn_core::execution::gates::census::test_support::CHECK_GATE
        ));
    }
    db.execute_script(&gates).await.unwrap();
    for statement in &statements {
        db.execute(statement.as_str(), ()).await.unwrap();
    }

    let ids: Vec<String> = ["i1", "i2", "i3", "i4"].map(str::to_string).to_vec();
    let (stored, derived) = db
        .read(move |conn| {
            let ids = ids.clone();
            Box::pin(async move {
                Ok((
                    gated_executions_for_issues_conn(conn, &ids).await?,
                    oracle::gated_executions_for_issues_conn(conn, &ids).await?,
                ))
            })
        })
        .await
        .unwrap();
    assert_eq!(stored, derived);
    let mut all: Vec<String> = stored
        .values()
        .flat_map(|gated| gated.held.iter().chain(&gated.wont_start))
        .map(|execution| execution.line.clone())
        .collect();
    all.sort();
    for expected in [
        "exec 2 — won't start: superseded by exec 1",
        "exec 3 — won't start: superseded",
        "exec 1 — won't start: prj/2 merged",
        "exec 1 — won't start: prj/3 closed",
        "exec 1 — won't start: prj/4 merged",
        "exec 7 — won't start: withdrawn by unknown actor at unknown time; never started",
    ] {
        assert!(
            all.iter().any(|line| line == expected),
            "{expected}: {all:#?}"
        );
    }
    assert_eq!(
        all.len(),
        9,
        "started and ungated executions have no standing: {all:#?}"
    );

    let standing = db
        .query_all(
            "SELECT id FROM executions WHERE gate_standing IS NULL ORDER BY id",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(standing, vec!["started".to_string(), "ungated".to_string()]);
}
