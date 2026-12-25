use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::storage::{DbResult, LocalDb, RowExt};
use turso::params;

const MAX_SEEDS: usize = 32;
const MAX_KEY_BYTES: usize = 1024;
const MAX_EDGES_PER_PROJECT: i64 = 1024;
const MAX_RANKED_EDGES: usize = 64;
const MAX_WEIGHT: f64 = 8.0;
const DAY_SECONDS: i64 = 86_400;
const HALF_LIFE_SECONDS: i64 = 7 * DAY_SECONDS;
const TTL_SECONDS: i64 = 30 * DAY_SECONDS;

const ACTIVE_EDGES: &str = "
    SELECT file_left, file_right, weight, observed_at
    FROM living_impact_edges INDEXED BY idx_living_impact_edges_recent
    WHERE project_id = ?1 AND observed_at > ?2
    ORDER BY observed_at DESC, file_left, file_right
    LIMIT ?3";

#[derive(Debug, PartialEq)]
pub struct LivingImpactEdge {
    pub left: String,
    pub right: String,
    pub weight: f64,
}

fn valid_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= MAX_KEY_BYTES && !key.contains('\0')
}

fn bounded_seeds(seeds: &[String]) -> impl Iterator<Item = &str> {
    seeds
        .iter()
        .take(MAX_SEEDS)
        .map(String::as_str)
        .filter(|seed| valid_key(seed))
}

fn decayed(weight: f64, observed_at: i64, now: i64) -> f64 {
    let elapsed = now.saturating_sub(observed_at).max(0);
    weight * (-(elapsed as f64) / HALF_LIFE_SECONDS as f64).exp2()
}

pub async fn observe(
    db: &LocalDb,
    project_id: &str,
    seeds: &[String],
    target: &str,
    now: i64,
) -> DbResult<()> {
    if !valid_key(project_id) || !valid_key(target) {
        return Ok(());
    }
    let seeds: BTreeSet<String> = bounded_seeds(seeds)
        .filter(|seed| *seed != target)
        .map(str::to_owned)
        .collect();
    if seeds.is_empty() {
        return Ok(());
    }
    let project_id = project_id.to_owned();
    let target = target.to_owned();
    let cutoff = now.saturating_sub(TTL_SECONDS);
    db.write(move |conn| {
        let project_id = project_id.clone();
        let target = target.clone();
        let seeds = seeds.clone();
        Box::pin(async move {
            // WHY: concurrent observations must conflict even when they touch disjoint edge keys.
            let project_exists = conn
                .execute(
                    "UPDATE projects SET updated_at = updated_at WHERE id = ?1",
                    params![project_id.as_str()],
                )
                .await?
                != 0;
            if !project_exists {
                return Ok(());
            }
            conn.execute(
                "DELETE FROM living_impact_edges WHERE project_id = ?1 AND observed_at <= ?2",
                params![project_id.as_str(), cutoff],
            )
            .await?;

            for seed in &seeds {
                let (left, right) = if seed < &target {
                    (seed.as_str(), target.as_str())
                } else {
                    (target.as_str(), seed.as_str())
                };
                let existing = {
                    let mut rows = conn
                        .query(
                            "SELECT weight, observed_at FROM living_impact_edges
                             WHERE project_id = ?1 AND file_left = ?2 AND file_right = ?3",
                            params![project_id.as_str(), left, right],
                        )
                        .await?;
                    match rows.next().await? {
                        Some(row) => Some((row.f64(0)?, row.i64(1)?)),
                        None => None,
                    }
                };
                let (weight, observed_at) = match existing {
                    Some((weight, observed_at)) => (
                        (decayed(weight, observed_at, now) + 1.0).min(MAX_WEIGHT),
                        now.max(observed_at),
                    ),
                    None => (1.0, now),
                };
                conn.execute(
                    "INSERT INTO living_impact_edges
                         (project_id, file_left, file_right, weight, observed_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT (project_id, file_left, file_right) DO UPDATE SET
                         weight = excluded.weight, observed_at = excluded.observed_at",
                    params![project_id.as_str(), left, right, weight, observed_at],
                )
                .await?;
            }
            conn.execute(
                "DELETE FROM living_impact_edges WHERE rowid IN (
                     SELECT rowid FROM living_impact_edges INDEXED BY idx_living_impact_edges_recent
                     WHERE project_id = ?1
                     ORDER BY observed_at DESC, file_left, file_right
                     LIMIT -1 OFFSET ?2
                 )",
                params![project_id.as_str(), MAX_EDGES_PER_PROJECT],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

pub async fn ranked_adjacent(
    db: &LocalDb,
    project_id: &str,
    seeds: &[String],
    now: i64,
) -> DbResult<Vec<LivingImpactEdge>> {
    let seeds: HashSet<String> = bounded_seeds(seeds).map(str::to_owned).collect();
    if !valid_key(project_id) || seeds.is_empty() {
        return Ok(Vec::new());
    }
    let binds = params![
        project_id,
        now.saturating_sub(TTL_SECONDS),
        MAX_EDGES_PER_PROJECT
    ];
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn.query(ACTIVE_EDGES, binds).await?;
            let mut edges = Vec::new();
            while let Some(row) = rows.next().await? {
                let left = row.text(0)?;
                let right = row.text(1)?;
                if seeds.contains(&left) || seeds.contains(&right) {
                    edges.push(LivingImpactEdge {
                        left,
                        right,
                        weight: decayed(row.f64(2)?, row.i64(3)?, now),
                    });
                }
            }
            edges.sort_unstable_by(|a, b| {
                b.weight
                    .total_cmp(&a.weight)
                    .then_with(|| a.left.cmp(&b.left))
                    .then_with(|| a.right.cmp(&b.right))
            });
            edges.truncate(MAX_RANKED_EDGES);
            Ok(edges)
        })
    })
    .await
}

const MAX_SIBLING_READS: i64 = 1024;

const SIBLING_READS: &str = "
    SELECT a.file_path, a.job_id, MAX(a.created_at) AS read_at
    FROM jobs j
    JOIN job_file_activity a ON a.job_id = j.id
    WHERE j.issue_id = (SELECT issue_id FROM jobs WHERE id = ?1)
      AND j.id <> ?1 AND a.action = 'read' AND a.created_at > ?2
    GROUP BY a.file_path, a.job_id
    ORDER BY read_at DESC, a.file_path, a.job_id
    LIMIT ?3";

#[derive(Debug, PartialEq)]
pub struct SiblingRead {
    pub path: String,
    pub job_id: String,
    pub weight: f64,
}

pub async fn sibling_reads(
    db: &LocalDb,
    job_id: &str,
    now: i64,
    keep: &(dyn Fn(&str) -> bool + Sync),
) -> DbResult<Vec<SiblingRead>> {
    let binds = params![job_id, now.saturating_sub(TTL_SECONDS), MAX_SIBLING_READS];
    let rows: Vec<(String, String, i64)> = db
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = conn.query(SIBLING_READS, binds).await?;
                let mut reads = Vec::new();
                while let Some(row) = rows.next().await? {
                    reads.push((row.text(0)?, row.text(1)?, row.i64(2)?));
                }
                Ok(reads)
            })
        })
        .await?;
    let mut reads = BTreeMap::<String, SiblingRead>::new();
    for (path, job_id, read_at) in rows {
        if !keep(&path) {
            continue;
        }
        let weight = decayed(1.0, read_at, now);
        reads
            .entry(path.clone())
            .and_modify(|read| read.weight = (read.weight + weight).min(MAX_WEIGHT))
            .or_insert(SiblingRead {
                path,
                job_id,
                weight,
            });
    }
    let mut reads: Vec<_> = reads.into_values().collect();
    reads.sort_by(|a, b| {
        b.weight
            .total_cmp(&a.weight)
            .then_with(|| a.path.cmp(&b.path))
    });
    reads.truncate(MAX_RANKED_EDGES);
    Ok(reads)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, query_plan, TEST_PROJECT_SQL};

    #[tokio::test]
    async fn observations_deduplicate_decay_expire_and_stay_in_project() {
        let db = migrated_test_db("living-impact-lifetime").await;
        db.execute_script(format!(
            "{TEST_PROJECT_SQL}
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('other', 'default', 'Other', 'other', '/tmp/other', 1, 1);"
        ))
        .await
        .unwrap();
        let a = String::from("a");
        let b = String::from("b");
        let now = TTL_SECONDS;
        let mut seeds = vec![a.clone(); MAX_SEEDS - 3];
        seeds.extend([
            b.clone(),
            "é".repeat(MAX_KEY_BYTES / 2 + 1),
            String::new(),
            "outside".into(),
        ]);
        observe(&db, "project", &seeds, &b, now).await.unwrap();
        assert_eq!(
            ranked_adjacent(&db, "project", std::slice::from_ref(&b), now)
                .await
                .unwrap(),
            [LivingImpactEdge {
                left: a.clone(),
                right: b.clone(),
                weight: 1.0
            }]
        );
        observe(&db, "other", std::slice::from_ref(&a), "foreign", now)
            .await
            .unwrap();
        observe(
            &db,
            "project",
            std::slice::from_ref(&a),
            &"x".repeat(MAX_KEY_BYTES + 1),
            now,
        )
        .await
        .unwrap();
        for _ in 0..MAX_WEIGHT as usize {
            observe(&db, "project", std::slice::from_ref(&b), &a, now)
                .await
                .unwrap();
        }
        let from_a = std::slice::from_ref(&a);
        let decayed_at = now + HALF_LIFE_SECONDS;
        let edges = ranked_adjacent(&db, "project", from_a, decayed_at)
            .await
            .unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].weight, MAX_WEIGHT / 2.0);
        observe(&db, "project", from_a, &b, decayed_at)
            .await
            .unwrap();
        let edges = ranked_adjacent(&db, "project", from_a, decayed_at)
            .await
            .unwrap();
        assert_eq!(edges[0].weight, MAX_WEIGHT / 2.0 + 1.0);
        let expired_at = decayed_at + TTL_SECONDS;
        assert!(ranked_adjacent(&db, "project", from_a, expired_at)
            .await
            .unwrap()
            .is_empty());
        observe(&db, "project", from_a, &b, expired_at)
            .await
            .unwrap();
        let edges = ranked_adjacent(&db, "project", from_a, expired_at)
            .await
            .unwrap();
        assert_eq!(edges[0].weight, 1.0);
    }

    #[tokio::test]
    async fn sibling_reads_stay_in_the_issue_decay_and_are_bounded() {
        let db = migrated_test_db("living-impact-siblings").await;
        let now = 2 * TTL_SECONDS;
        let week_ago = now - HALF_LIFE_SECONDS;
        let expired = now - TTL_SECONDS;
        let many = (0..MAX_RANKED_EDGES + 5)
            .map(|i| format!("('many-{i}','explore','z/{i:03}.rs','read',{expired} + 1)"))
            .collect::<Vec<_>>()
            .join(",");
        db.execute_script(format!(
            "{TEST_PROJECT_SQL}
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('one', 'project', 101, 'One', 'active', 1, 1),
                    ('two', 'project', 102, 'Two', 'active', 1, 1);
             INSERT INTO jobs (id, issue_id, project_id, status, created_at, updated_at)
             VALUES ('builder', 'one', 'project', 'running', 1, 1),
                    ('explore', 'one', 'project', 'complete', 1, 1),
                    ('planner', 'one', 'project', 'complete', 1, 1),
                    ('foreign', 'two', 'project', 'complete', 1, 1),
                    ('loose', NULL, 'project', 'complete', 1, 1),
                    ('adrift', NULL, 'project', 'complete', 1, 1);
             INSERT INTO job_file_activity (id, job_id, file_path, action, created_at)
             VALUES ('1', 'explore', 'both.rs', 'read', {now}),
                    ('2', 'explore', 'both.rs', 'read', {week_ago}),
                    ('3', 'planner', 'both.rs', 'read', {week_ago}),
                    ('4', 'planner', 'old.rs', 'read', {week_ago}),
                    ('5', 'explore', 'expired.rs', 'read', {expired}),
                    ('6', 'explore', 'edited.rs', 'edit', {now}),
                    ('7', 'builder', 'own.rs', 'read', {now}),
                    ('8', 'foreign', 'foreign.rs', 'read', {now}),
                    ('9', 'loose', 'loose.rs', 'read', {now}),
                    ('10', 'explore', 'refused.rs', 'read', {now}),
                    {many};"
        ))
        .await
        .unwrap();

        let reads = sibling_reads(&db, "builder", now, &|path| path != "refused.rs")
            .await
            .unwrap();
        assert_eq!(reads.len(), MAX_RANKED_EDGES);
        assert_eq!(
            reads[0],
            SiblingRead {
                path: "both.rs".into(),
                job_id: "explore".into(),
                weight: 1.5
            }
        );
        assert_eq!((reads[1].path.as_str(), reads[1].weight), ("old.rs", 0.5));
        assert!(reads[2..].iter().all(|read| read.path.starts_with("z/")));
        assert_eq!(
            sibling_reads(&db, "adrift", now, &|_| true).await.unwrap(),
            [],
            "jobs without an issue have no siblings"
        );

        let plan = query_plan(
            &db,
            SIBLING_READS,
            vec![
                turso::Value::Text("builder".into()),
                turso::Value::Integer(0),
                turso::Value::Integer(MAX_SIBLING_READS),
            ],
        )
        .await;
        assert!(plan.contains("idx_jobs_issue_id"), "{plan}");
        assert!(plan.contains("idx_job_file_activity_job"), "{plan}");
    }

    #[tokio::test]
    async fn concurrent_writers_prune_and_rank_within_the_project_bound() {
        let db = migrated_test_db("living-impact-cap").await;
        db.execute_script(TEST_PROJECT_SQL).await.unwrap();
        let values = (0..MAX_EDGES_PER_PROJECT - 1)
            .map(|i| format!("('project','hub','path-{i:04}',1,100)"))
            .collect::<Vec<_>>()
            .join(",");
        db.execute_script(format!(
            "INSERT INTO living_impact_edges
                 (project_id, file_left, file_right, weight, observed_at)
             VALUES {values};"
        ))
        .await
        .unwrap();

        let seeds = [String::from("hub")];
        let (first, second) = tokio::join!(
            observe(&db, "project", &seeds, "new-first", 101),
            observe(&db, "project", &seeds, "new-second", 101)
        );
        first.unwrap();
        second.unwrap();
        let count = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT count(*) FROM living_impact_edges", ())
                        .await?;
                    rows.next().await?.unwrap().i64(0)
                })
            })
            .await
            .unwrap();
        assert_eq!(count, MAX_EDGES_PER_PROJECT);

        let ranked = ranked_adjacent(&db, "project", &seeds, 101).await.unwrap();
        assert_eq!(ranked.len(), MAX_RANKED_EDGES);
        assert_eq!(ranked[0].right, "new-first");
        assert_eq!(ranked[1].right, "new-second");
        assert_eq!(ranked[2].right, "path-0000");

        let plan = query_plan(
            &db,
            ACTIVE_EDGES,
            vec![
                turso::Value::Text("project".into()),
                turso::Value::Integer(0),
                turso::Value::Integer(MAX_EDGES_PER_PROJECT),
            ],
        )
        .await;
        assert!(plan.contains("idx_living_impact_edges_recent"), "{plan}");
    }
}
