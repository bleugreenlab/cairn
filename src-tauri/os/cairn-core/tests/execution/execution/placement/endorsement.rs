use cairn_core::execution::placement::endorsement::*;
use cairn_db::turso::Value;
use num_bigint::BigInt;
use num_rational::Ratio;
use std::sync::Arc;

mod tests {
    use super::*;
    #[test]
    fn exact_arithmetic_and_canonical_serialization() {
        for n in [1, 2, 3, 5, 1000] {
            assert_eq!(
                Support::share(n).0,
                Ratio::new(BigInt::from(1), BigInt::from(n))
            );
        }
        let sum = Support::share(3) + Support::share(5) + Support::share(7);
        assert_eq!(sum, "71/105".parse().unwrap());
        let mut thirty = Support::default();
        for _ in 0..30 {
            thirty += Support::share(1);
        }
        assert_eq!(thirty, "30/1".parse().unwrap());
        assert_eq!(Support::share(1).display_share(), "1");
        assert_eq!(thirty.display_share(), "30");
        assert_eq!(Support::share(3).display_share(), "1/3");
        assert_eq!(
            serde_json::to_string(&Support::share(1)).unwrap(),
            r#""1/1""#
        );
        assert_eq!(serde_json::to_string(&thirty).unwrap(), r#""30/1""#);
        let primes = [
            2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37, 41, 43, 47, 53, 59, 61, 67, 71, 73, 79, 83,
            89, 97, 101, 103, 107, 109, 113, 127, 131, 137, 139, 149, 151, 157, 163, 167, 173,
        ];
        let mut large = Support::default();
        for p in primes {
            large += Support::share(p);
        }
        assert!(large.0.denom() > &BigInt::from(u128::MAX));
        assert!(large.clone() + Support::share(1000) > large);
        let reduced: Support = "2/6".parse().unwrap();
        assert_eq!(serde_json::to_string(&reduced).unwrap(), "\"1/3\"");
        assert_eq!(serde_json::from_str::<Support>("\"2/6\"").unwrap(), reduced);
        assert_eq!(
            std::collections::HashSet::from([reduced, Support::share(3)]).len(),
            1
        );
        assert!("1/0".parse::<Support>().is_err());
        assert!(serde_json::from_str::<Support>("1").is_err());
    }
    #[tokio::test]
    async fn concurrent_changes_keep_stamps_counts_and_lists_in_one_snapshot() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("endorsement_snapshot").await);
        db.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
          INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
          INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('t','p','one',1,1);
          INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('a','p',1,'A','active',1,1),('b','p',2,'B','active',1,1);
          INSERT INTO issue_endorsements(issue_id,principal_key,since) VALUES('a','thread:t',1);").await.unwrap();
        let dbs = vec![db.clone()];
        let writer = db.clone();
        let old = read_endorsers_with(&dbs, &["a".into()], move || {
            let writer = writer.clone();
            async move {
                writer
                    .execute(
                        "UPDATE issue_endorsements SET ended_at=2 WHERE issue_id='a'",
                        (),
                    )
                    .await
                    .unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(old["a"][0].share, Support::share(1));
        assert!(support_for(&dbs, "a").await.unwrap().is_empty());
        assert!(shares_of(&dbs, "t").await.unwrap().is_empty());
        db.execute(
            "UPDATE issue_endorsements SET ended_at=NULL WHERE issue_id='a'",
            (),
        )
        .await
        .unwrap();
        let writer = db.clone();
        let old = shares_of_with(&dbs, "t", move || {
            let writer = writer.clone();
            async move {
                writer.execute("INSERT INTO issue_endorsements(issue_id,principal_key,since) VALUES('b','thread:t',3)", ()).await.unwrap();
            }
        }).await.unwrap();
        assert_eq!(old.len(), 1);
        assert_eq!(old[0].issue_id, "a");
        assert_eq!(old[0].share, Support::share(1));
        let fresh = shares_of(&dbs, "t").await.unwrap();
        assert_eq!(fresh.len(), 2);
        assert!(fresh.iter().all(|row| row.share == Support::share(2)));
        assert_eq!(
            fresh
                .iter()
                .fold(Support::default(), |sum, row| sum + row.share.clone()),
            Support::share(1)
        );

        db.execute("INSERT INTO issue_endorsements(issue_id,principal_key,since) VALUES('b','thread:two',4)", ()).await.unwrap();
        let remote = Arc::new(cairn_db::storage::migrated_test_db("endorsement_remote").await);
        remote.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w2','W',1,1);
          INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p2','w2','P2','p2','/tmp/p2',1,1);
          INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('two','p2','two',1,1);
          INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('remote','p2',1,'Remote','active',1,1);
          INSERT INTO issue_endorsements(issue_id,principal_key,since) VALUES('remote','thread:two',4);").await.unwrap();
        let stores = vec![db, remote];
        let found = read_endorsers(&stores, &["a".into(), "remote".into()])
            .await
            .unwrap();
        assert_eq!(found["remote"][0].share, Support::share(2));
        let shares = shares_of(&stores, "two").await.unwrap();
        assert_eq!(shares.len(), 2);
        assert!(shares.iter().all(|row| row.share == Support::share(2)));
    }

    #[tokio::test]
    async fn migrated_reads_dilute_restore_and_seek() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("endorsement_support").await);
        db.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
          INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
          INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('t','p','first',1,1);
          INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('a','p',1,'A','active',1,1),('b','p',2,'B','active',1,1),('c','p',3,'C','active',1,1);
          INSERT INTO issue_endorsements(issue_id,principal_key,reason,since) VALUES('a','thread:t','because',1),('b','thread:t','',2);").await.unwrap();
        let dbs = vec![db.clone()];
        assert_eq!(
            support_for(&dbs, "a").await.unwrap()[0].share,
            Support::share(2)
        );
        db.execute(
            "INSERT INTO issue_endorsements(issue_id,principal_key,since) VALUES('c','thread:t',3)",
            (),
        )
        .await
        .unwrap();
        assert!(shares_of(&dbs, "t")
            .await
            .unwrap()
            .iter()
            .all(|s| s.share == Support::share(3)));
        assert_eq!(
            read(&dbs, &["a".into()]).await.unwrap()["a"].0,
            Support::share(3)
        );
        db.execute(
            "UPDATE issue_endorsements SET ended_at=4 WHERE issue_id='c'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            support_for(&dbs, "b").await.unwrap()[0].share,
            Support::share(2)
        );
        db.execute("UPDATE threads SET name='renamed' WHERE id='t'", ())
            .await
            .unwrap();
        assert_eq!(
            support_for(&dbs, "a").await.unwrap()[0].thread_uri,
            cairn_uri::build_thread_uri("p", &cairn_uri::ThreadHome::top("renamed"))
        );
        let cases=[
          (issue_sql(1),vec![Value::Text("a".into())],"sqlite_autoindex_issue_endorsements_1"),
          (denominator_sql(1),vec![Value::Text("thread:t".into())],"idx_issue_endorsements_principal_active"),
          ("UPDATE issue_endorsements SET ended_at=5,ended_by='done' WHERE issue_id=?1 AND ended_at IS NULL".into(),vec![Value::Text("a".into())],"sqlite_autoindex_issue_endorsements_1"),
          (SHARES_SQL.into(),vec![Value::Text("thread:t".into())],"idx_issue_endorsements_principal_active")
        ];
        for (sql, binds, index) in cases {
            let plan = cairn_db::storage::query_plan(&db, &sql, binds).await;
            println!("{sql}\n{plan}");
            assert!(plan.contains(index), "{plan}");
            assert!(plan.contains("SEARCH"), "{plan}");
            assert!(!cairn_core_base::storage::plan_has_sort(&plan), "{plan}");
        }
        assert!(read(&[], &[]).await.unwrap().is_empty());
        assert!(shares_of(&[], "t").await.unwrap().is_empty());
    }
}
