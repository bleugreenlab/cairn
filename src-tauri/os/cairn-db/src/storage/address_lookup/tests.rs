//! The gate: every step a Record or Thread kind can issue explains as one fetch
//! through its declared unique key on the migrated private schema.

use std::collections::{BTreeMap, BTreeSet};

use cairn_uri::ResourceKind;
use tempfile::tempdir;

use super::*;
use crate::storage::plan_audit::{explain, point_lookup, SchemaView};
use crate::storage::{LocalDb, RowExt};

/// One step's verdict, as the table prints it.
struct Verdict {
    via: String,
    problems: Vec<String>,
}

/// The table's `INTEGER PRIMARY KEY` column, if it has one.
async fn rowid_alias(conn: &crate::storage::TrackedConnection, table: &str) -> Option<String> {
    let mut rows = conn
        .query(format!("PRAGMA table_info({table})"), ())
        .await
        .ok()?;
    let mut keys = Vec::new();
    while let Ok(Some(row)) = rows.next().await {
        if row.i64(5).unwrap_or(0) > 0 {
            keys.push((row.text(1).ok()?, row.text(2).unwrap_or_default()));
        }
    }
    match keys.as_slice() {
        [(name, kind)] if kind.eq_ignore_ascii_case("INTEGER") => Some(name.clone()),
        _ => None,
    }
}

async fn audit_step(db: &LocalDb, step: &'static KeyStep) -> Verdict {
    db.read(move |conn| {
        Box::pin(async move {
            let schema = SchemaView::load(conn, &[]).await?;
            let alias = rowid_alias(conn, step.table).await;
            if let KeyForm::EdgeLatest { index } = step.form {
                let mut rows = conn
                    .query(format!("PRAGMA index_info({index})"), ())
                    .await?;
                let mut columns = Vec::new();
                while let Some(row) = rows.next().await? {
                    columns.push(row.text(2)?);
                }
                assert_eq!(columns, step.unique_key, "{index}");
            }
            Ok(match explain(conn, step.sql).await {
                Ok(listing) => {
                    let verdict = point_lookup(
                        &listing,
                        &schema,
                        step.table,
                        step.unique_key,
                        step.form,
                        alias.as_deref(),
                    );
                    let mut problems = verdict.problems;
                    if verdict.seeks != 1 {
                        problems.push(format!("expected one seek, got {}", verdict.seeks));
                    }
                    // Rebind through the very same generator production uses.
                    // Two branches exercise independent bindings and cursors.
                    let width = step
                        .sql
                        .split('?')
                        .skip(1)
                        .map(|part| part.bytes().take_while(u8::is_ascii_digit).count())
                        .zip(step.sql.split('?').skip(1))
                        .map(|(len, part)| {
                            part[..len]
                                .parse::<usize>()
                                .expect("numbered key-step bind")
                        })
                        .max()
                        .expect("a keyed statement binds a key");
                    let batch = step.key_set_statement([width, width]);
                    match explain(conn, &batch).await {
                        Ok(listing) => {
                            let batch = point_lookup(
                                &listing,
                                &schema,
                                step.table,
                                step.unique_key,
                                step.form,
                                alias.as_deref(),
                            );
                            problems
                                .extend(batch.problems.into_iter().map(|p| format!("batch: {p}")));
                            if batch.seeks != 2 {
                                problems
                                    .push(format!("batch expected two seeks, got {}", batch.seeks));
                            }
                        }
                        Err(error) => problems.push(format!("batch does not compile: {error}")),
                    }
                    Verdict {
                        via: verdict.via.unwrap_or_else(|| "-".to_string()),
                        problems,
                    }
                }
                Err(error) => Verdict {
                    via: "-".to_string(),
                    problems: vec![format!("does not compile: {error}")],
                },
            })
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn every_record_address_is_one_keyed_fetch_per_step() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("address-lookup.db"))
        .await
        .unwrap();
    let mut verdicts: BTreeMap<&'static str, Verdict> = BTreeMap::new();
    let mut table = vec![
        "| kind | step | table | declared key | index used | verdict |".to_string(),
        "|---|---|---|---|---|---|".to_string(),
    ];
    let mut violating: BTreeSet<String> = BTreeSet::new();
    for kind in ResourceKind::ALL {
        for step in lookup(*kind).statements() {
            if !verdicts.contains_key(step.name) {
                verdicts.insert(step.name, audit_step(&db, step).await);
            }
            let verdict = &verdicts[step.name];
            let shown = if verdict.problems.is_empty() {
                "KEYED".to_string()
            } else {
                violating.insert(format!("{kind:?}"));
                verdict.problems.join("; ")
            };
            table.push(format!(
                "| {kind:?} | {} | {} | ({}) | {} | {shown} |",
                step.name,
                step.table,
                step.unique_key.join(", "),
                verdict.via
            ));
        }
    }
    for step in EDGE_STEPS {
        let verdict = audit_step(&db, step).await;
        if !verdict.problems.is_empty() {
            violating.insert(format!("edge: {}", step.name));
        }
        table.push(format!(
            "| edge | {} | {} | ({}) | {} | {} |",
            step.name,
            step.table,
            step.unique_key.join(", "),
            verdict.via,
            verdict.problems.join("; ")
        ));
    }
    let table = table.join("\n");
    println!("{table}\n\nviolating kinds: {}", violating.len());
    assert!(
        violating.is_empty(),
        "{} address kinds do not resolve by one keyed fetch per step: {}\n\n{table}",
        violating.len(),
        violating.into_iter().collect::<Vec<_>>().join(", ")
    );
}

#[test]
fn every_record_kind_declares_its_steps_and_every_computed_kind_its_reason() {
    let mut names: BTreeMap<&str, &str> = BTreeMap::new();
    for kind in ResourceKind::ALL {
        match lookup(*kind) {
            lookup @ (Lookup::Record { .. } | Lookup::Thread { .. }) => {
                let steps = lookup.statements();
                assert!(!steps.is_empty(), "{kind:?} declares no step");
                for step in steps {
                    // One name, one statement: the gate caches verdicts by name.
                    let seen = names.entry(step.name).or_insert(step.sql);
                    assert_eq!(*seen, step.sql, "two steps are named {}", step.name);
                    assert!(
                        !step.unique_key.is_empty() && step.sql.contains(step.table),
                        "{} names no key or reads another table",
                        step.name
                    );
                }
            }
            Lookup::Computed(reason) => assert!(!reason.trim().is_empty(), "{kind:?}"),
            Lookup::Collection => {}
        }
    }
}

/// Every migration that builds a unique address key repairs duplicates first,
/// so a store holding one nobody has seen still boots; and `runs.run_seq` is
/// backfilled in creation order and then allocated per job by its trigger.
#[tokio::test]
async fn address_key_migrations_repair_duplicates_and_number_runs() {
    use crate::storage::{MigrationRunner, TURSO_MIGRATIONS};
    let temp = tempdir().unwrap();
    let db = LocalDb::open(temp.path().join("repair.db")).await.unwrap();
    let ours = TURSO_MIGRATIONS
        .iter()
        .position(|m| m.name() == "unique_execution_seq")
        .unwrap();
    MigrationRunner::new(TURSO_MIGRATIONS[..ours].to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','proj','/nonexistent',1,1);
         INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
           VALUES('i','p',7,'I','active','active','none',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,lifecycle)
           VALUES('e1','r','i','p','complete',1,1,'canonical'),
                 ('e2','r','i','p','complete',2,1,'superseded'),
                 ('e3','r','i','p','complete',3,NULL,'superseded');
         INSERT INTO jobs(id,execution_id,issue_id,project_id,status,uri_segment,node_name,created_at,updated_at)
           VALUES('j1','e1','i','p','complete','builder','builder',1,1);
         INSERT INTO jobs(id,execution_id,issue_id,project_id,parent_job_id,agent_config_id,status,uri_segment,node_name,created_at,updated_at)
           VALUES('j2','e1','i','p','j1','workflow','complete','builder','builder',2,2);
         INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
           VALUES('r2','p','j1','exited',20,20), ('r1','p','j1','exited',10,10);
         INSERT INTO comments(id,issue_id,content,source,created_at,seq)
           VALUES('c1','i','a','user',1,1), ('c2','i','b','user',2,1);
         INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,created_at,updated_at)
           VALUES('a1','j1','board','{}',3,'board',1,1), ('a2','j1','board','{}',3,'board',1,1);
         INSERT INTO write_replay_ledger(run_id,tool_use_id,report,created_at,callback_id)
           VALUES('r1','t1','{}',1,'cb'), ('r2','t2','{}',2,'cb');
         INSERT INTO ingress_endpoints(id,channel_id,project_id,name,provider,status,created_at)
           VALUES('n1','ch','p','hook','github','active',1), ('n2','ch','p','hook','github','active',2);",
    )
    .await
    .unwrap();

    MigrationRunner::new(TURSO_MIGRATIONS[ours..].to_vec())
        .run(&db)
        .await
        .unwrap();

    let pairs = |sql: &'static str| {
        let db = &db;
        async move {
            db.query_all(sql, (), |row| Ok((row.text(0)?, row.opt_i64(1)?)))
                .await
                .unwrap()
        }
    };
    assert_eq!(
        pairs("SELECT id, seq FROM executions ORDER BY id").await,
        vec![
            ("e1".into(), Some(1)),
            ("e2".into(), Some(3)),
            ("e3".into(), Some(2))
        ],
        "the earliest keeps its seq; the NULL takes the next, then the repeat"
    );
    let renamed = db
        .query_one("SELECT uri_segment FROM jobs WHERE id = 'j2'", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    assert!(renamed.starts_with("builder-"), "{renamed}");
    assert_eq!(
        pairs("SELECT id, seq FROM comments ORDER BY id").await,
        vec![("c1".into(), Some(1)), ("c2".into(), Some(2))]
    );
    assert_eq!(
        pairs("SELECT id, version FROM artifacts ORDER BY id").await,
        vec![("a1".into(), Some(3)), ("a2".into(), Some(4))]
    );
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM write_replay_ledger WHERE callback_id = 'cb'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        pairs("SELECT id, status = 'active' FROM ingress_endpoints ORDER BY id").await,
        vec![("n1".into(), Some(1)), ("n2".into(), Some(0))]
    );
    // Runs number in creation order, and the next run takes the next number.
    db.execute(
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at) VALUES('r3','p','j1','exited',30,30)",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        pairs("SELECT id, run_seq FROM runs ORDER BY id").await,
        vec![
            ("r1".into(), Some(1)),
            ("r2".into(), Some(2)),
            ("r3".into(), Some(3))
        ]
    );
}

/// A chain head passes only when its walk is bounded to one entry: the same
/// reverse prefix seek under `LIMIT 2` reads two and fails.
#[tokio::test]
async fn a_chain_head_reads_exactly_one_entry() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("chain-head.db"))
        .await
        .unwrap();
    let verdict = |sql: &'static str| {
        let db = &db;
        async move {
            db.read(move |conn| {
                Box::pin(async move {
                    let schema = SchemaView::load(conn, &[]).await?;
                    let listing = explain(conn, sql).await?;
                    Ok((
                        point_lookup(
                            &listing,
                            &schema,
                            ARTIFACT_HEAD.table,
                            ARTIFACT_HEAD.unique_key,
                            ARTIFACT_HEAD.form,
                            None,
                        ),
                        listing.render(),
                    ))
                })
            })
            .await
            .unwrap()
        }
    };
    let (one, listing) = verdict(ARTIFACT_HEAD.sql).await;
    assert!(one.holds(), "{one:?}\n{listing}");
    let (two, listing) = verdict(
        "SELECT id FROM artifacts WHERE output_name = ?2 AND job_id = ?1 ORDER BY version DESC LIMIT 2",
    )
    .await;
    assert!(!two.holds(), "LIMIT 2 passed as a chain head\n{listing}");
}

#[tokio::test]
async fn grouped_issue_addresses_keep_the_indexed_seek_in_every_branch() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("grouped-addresses.db"))
        .await
        .unwrap();
    let sql = ISSUE_BY_NUMBER.key_set_statement([2, 2, 2]);
    let plan = crate::storage::query_plan(&db, &sql, vec![Value::Null; 6]).await;
    assert_eq!(plan.matches("SEARCH issues").count(), 3, "{plan}");
    assert!(!plan.contains("SCAN issues"), "{plan}");
}
