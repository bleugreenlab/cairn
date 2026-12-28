use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use cairn_db::sql::IN_LIST_CHUNK;
use cairn_db::turso::Value;

use super::embedder::VectorKey;
use super::turn_code::{CodeShape, CodedQuery};
use super::turns::ScoredTurn;
use super::vector;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

const CHUNK_ROWS: usize = 1024;

const COMPACT_MIN: usize = 256;

const PARALLEL_MIN_ROWS: usize = 8192;

const MAX_SCAN_THREADS: usize = 8;

pub const INDEX_BUDGET: usize = 256 * 1024 * 1024;

const SHORTLIST_FACTOR: usize = 8;

const SHORTLIST_MIN: usize = 400;

const SHORTLIST_MAX: usize = 1600;

#[derive(Debug, Clone)]
pub struct StoredTurn {
    pub rowid: i64,
    pub turn_id: String,
    pub session_id: String,
    pub job_id: Option<String>,
    pub project_id: Option<String>,
    pub sequence: i32,
    pub embedding: Vec<f32>,
}

fn row_bytes(dims: usize) -> usize {
    CodeShape::new(dims).row_words() * size_of::<u64>()
        + size_of::<f32>()
        + size_of::<i64>()
        + size_of::<u32>()
}

fn budget_chunks(budget: usize, dims: usize) -> usize {
    budget / (row_bytes(dims) * CHUNK_ROWS)
}

pub fn compaction_run(budget: usize, dims: usize) -> usize {
    (budget_chunks(budget, dims) / 16).max(2)
}

// WHY: the budget covers every chunk alive at once, so the index leaves out of it the run a
// compaction rebuilds beside the chunks it replaces and the open chunk an append copies.
fn budget_rows(budget: usize, dims: usize) -> usize {
    budget_chunks(budget, dims)
        .saturating_sub(compaction_run(budget, dims) + 1)
        .max(1)
        * CHUNK_ROWS
}

#[derive(Debug)]
struct Chunk {
    codes: Vec<u64>,
    scales: Vec<f32>,
    rowids: Vec<i64>,
    projects: Vec<u32>,
    #[cfg(test)]
    _alive: tests::Alive,
}

impl Chunk {
    fn new(dims: usize) -> Self {
        Self {
            codes: Vec::with_capacity(CHUNK_ROWS * CodeShape::new(dims).row_words()),
            scales: Vec::with_capacity(CHUNK_ROWS),
            rowids: Vec::with_capacity(CHUNK_ROWS),
            projects: Vec::with_capacity(CHUNK_ROWS),
            #[cfg(test)]
            _alive: tests::Alive::counted(),
        }
    }

    fn rows(&self) -> usize {
        self.rowids.len()
    }

    fn bytes(&self) -> usize {
        self.codes.capacity() * size_of::<u64>()
            + self.scales.capacity() * size_of::<f32>()
            + self.rowids.capacity() * size_of::<i64>()
            + self.projects.capacity() * size_of::<u32>()
    }
}

// WHY: a derived clone allocates only what is filled, so the copied open chunk would double its
// way past the size the budget counts.
impl Clone for Chunk {
    fn clone(&self) -> Self {
        fn copy<T: Copy>(from: &Vec<T>) -> Vec<T> {
            let mut out = Vec::with_capacity(from.capacity());
            out.extend_from_slice(from);
            out
        }
        Self {
            codes: copy(&self.codes),
            scales: copy(&self.scales),
            rowids: copy(&self.rowids),
            projects: copy(&self.projects),
            #[cfg(test)]
            _alive: tests::Alive::counted(),
        }
    }
}

struct Candidate {
    estimate: f32,
    rowid: i64,
}

#[derive(Debug, Clone)]
pub struct TurnIndex {
    space: VectorKey,
    generation: u64,
    dims: usize,
    chunks: Vec<Arc<Chunk>>,
    projects: Arc<Vec<String>>,
    dead: Arc<Vec<u64>>,
    dead_rows: usize,
    counts: Arc<HashMap<u32, usize>>,
    high_water: i64,
    oldest: Option<i64>,
}

impl TurnIndex {
    pub fn empty(space: VectorKey, generation: u64) -> Self {
        Self {
            dims: space.dims.map_or(0, |dims| dims as usize),
            space,
            generation,
            chunks: Vec::new(),
            projects: Arc::new(Vec::new()),
            dead: Arc::new(Vec::new()),
            dead_rows: 0,
            counts: Arc::new(HashMap::new()),
            high_water: 0,
            oldest: None,
        }
    }

    pub fn space(&self) -> &VectorKey {
        &self.space
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn high_water(&self) -> i64 {
        self.high_water
    }

    pub fn dims(&self) -> usize {
        self.dims
    }

    pub fn serves(&self, active: &VectorKey) -> bool {
        serves(&self.space, active)
    }

    pub fn len(&self) -> usize {
        self.positions() - self.dead_rows
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn resident_bytes(&self) -> usize {
        self.chunks.iter().map(|chunk| chunk.bytes()).sum()
    }

    pub fn has_room(&self, rows: usize, budget: usize) -> bool {
        self.dims > 0 && self.positions() + rows <= budget_rows(budget, self.dims)
    }

    pub fn holds(&self, project: Option<&str>) -> bool {
        match project {
            None => !self.is_empty(),
            Some(project) => self
                .project_index(project)
                .and_then(|index| self.counts.get(&index))
                .is_some_and(|count| *count > 0),
        }
    }

    fn positions(&self) -> usize {
        self.chunks.iter().map(|chunk| chunk.rows()).sum()
    }

    fn project_index(&self, project: &str) -> Option<u32> {
        self.projects
            .iter()
            .position(|known| known == project)
            .map(|index| index as u32)
    }

    fn is_dead(&self, position: usize) -> bool {
        self.dead_rows > 0
            && self
                .dead
                .get(position / 64)
                .is_some_and(|word| word & (1 << (position % 64)) != 0)
    }

    pub fn rowids(&self) -> HashSet<i64> {
        let mut out = HashSet::with_capacity(self.len());
        let mut position = 0;
        for chunk in &self.chunks {
            for rowid in &chunk.rowids {
                if !self.is_dead(position) {
                    out.insert(*rowid);
                }
                position += 1;
            }
        }
        out
    }

    pub fn extend(&mut self, rows: Vec<StoredTurn>) {
        if rows.is_empty() {
            return;
        }
        let projects = Arc::make_mut(&mut self.projects);
        let counts = Arc::make_mut(&mut self.counts);
        for row in rows {
            if self.dims == 0 {
                self.dims = row.embedding.len();
            }
            if row.embedding.len() != self.dims || self.dims == 0 {
                continue;
            }
            let project = row.project_id.unwrap_or_default();
            let project = match projects.iter().position(|known| *known == project) {
                Some(index) => index as u32,
                None => {
                    projects.push(project);
                    (projects.len() - 1) as u32
                }
            };
            if self
                .chunks
                .last()
                .is_none_or(|chunk| chunk.rows() >= CHUNK_ROWS)
            {
                self.chunks.push(Arc::new(Chunk::new(self.dims)));
            }
            let chunk = Arc::make_mut(self.chunks.last_mut().expect("a chunk was just ensured"));
            let scale = CodeShape::new(self.dims).encode(&row.embedding, &mut chunk.codes);
            chunk.scales.push(scale);
            chunk.rowids.push(row.rowid);
            chunk.projects.push(project);
            *counts.entry(project).or_default() += 1;
            self.high_water = self.high_water.max(row.rowid);
        }
    }

    pub fn without(&self, gone: &HashSet<i64>) -> Self {
        if gone.is_empty() {
            return self.clone();
        }
        let mut next = self.clone();
        let words = next.positions().div_ceil(64);
        let dead = Arc::make_mut(&mut next.dead);
        dead.resize(words, 0);
        let mut position = 0;
        for chunk in &self.chunks {
            for rowid in &chunk.rowids {
                let bit = 1 << (position % 64);
                if gone.contains(rowid) && dead[position / 64] & bit == 0 {
                    dead[position / 64] |= bit;
                    next.dead_rows += 1;
                }
                position += 1;
            }
        }
        next.recount();
        next
    }

    pub fn wants_compaction(&self) -> bool {
        self.dead_rows > COMPACT_MIN.max(self.positions() / 8)
    }

    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    pub fn compact_run(&mut self, from: usize, run: usize) -> usize {
        let words = CodeShape::new(self.dims).row_words();
        let to = (from + run).min(self.chunks.len());
        let mut rebuilt: Vec<Arc<Chunk>> = Vec::new();
        let mut current = Chunk::new(self.dims);
        let mut dead = Vec::new();
        let mut kept = 0;
        let mut keep = |is_dead: bool| {
            if kept % 64 == 0 {
                dead.push(0u64);
            }
            if is_dead {
                dead[kept / 64] |= 1 << (kept % 64);
            }
            kept += 1;
        };
        let mut position = 0;
        for (index, chunk) in self.chunks.iter().enumerate() {
            for row in 0..chunk.rows() {
                let is_dead = self.is_dead(position);
                position += 1;
                if !(from..to).contains(&index) {
                    keep(is_dead);
                    continue;
                }
                if is_dead {
                    continue;
                }
                keep(false);
                if current.rows() >= CHUNK_ROWS {
                    rebuilt.push(Arc::new(std::mem::replace(
                        &mut current,
                        Chunk::new(self.dims),
                    )));
                }
                current
                    .codes
                    .extend_from_slice(&chunk.codes[row * words..(row + 1) * words]);
                current.scales.push(chunk.scales[row]);
                current.rowids.push(chunk.rowids[row]);
                current.projects.push(chunk.projects[row]);
            }
        }
        if current.rows() > 0 {
            rebuilt.push(Arc::new(current));
        }
        self.dead_rows = dead.iter().map(|word| word.count_ones() as usize).sum();
        self.dead = Arc::new(dead);
        let filled = rebuilt
            .iter()
            .take_while(|chunk| chunk.rows() == CHUNK_ROWS)
            .count();
        let reached_end = to == self.chunks.len();
        self.chunks.splice(from..to, rebuilt);
        if reached_end {
            self.chunks.len()
        } else {
            from + filled
        }
    }

    fn recount(&mut self) {
        let mut counts: HashMap<u32, usize> = HashMap::new();
        let mut position = 0;
        for chunk in &self.chunks {
            for project in &chunk.projects {
                if !self.is_dead(position) {
                    *counts.entry(*project).or_default() += 1;
                }
                position += 1;
            }
        }
        self.counts = Arc::new(counts);
    }

    pub fn shortlist(
        &self,
        query: &[f32],
        project: Option<&str>,
        top_k: Option<usize>,
    ) -> Vec<i64> {
        if self.dims == 0 || query.len() != self.dims || top_k == Some(0) {
            return Vec::new();
        }
        let project = match project {
            Some(project) => match self.project_index(project) {
                Some(index) => Some(index),
                None => return Vec::new(),
            },
            None => None,
        };
        let depth = top_k.map_or(SHORTLIST_MAX, |top_k| {
            top_k
                .saturating_mul(SHORTLIST_FACTOR)
                .clamp(SHORTLIST_MIN, SHORTLIST_MAX)
        });
        let query = CodedQuery::new(CodeShape::new(self.dims), query);
        let starts: Vec<usize> = self
            .chunks
            .iter()
            .scan(0, |position, chunk| {
                let start = *position;
                *position += chunk.rows();
                Some(start)
            })
            .collect();
        let score = |range: std::ops::Range<usize>| -> Vec<Candidate> {
            let mut out = Vec::new();
            let mut estimates = Vec::with_capacity(CHUNK_ROWS);
            for index in range {
                let chunk = &self.chunks[index];
                query.estimates(&chunk.codes, &chunk.scales, &mut estimates);
                for (row, estimate) in estimates.iter().enumerate() {
                    if project.is_some_and(|project| chunk.projects[row] != project)
                        || self.is_dead(starts[index] + row)
                    {
                        continue;
                    }
                    out.push(Candidate {
                        estimate: *estimate,
                        rowid: chunk.rowids[row],
                    });
                }
                keep_best(&mut out, depth);
            }
            out
        };
        let threads = if self.positions() < PARALLEL_MIN_ROWS {
            1
        } else {
            std::thread::available_parallelism()
                .map_or(1, |threads| threads.get())
                .clamp(1, MAX_SCAN_THREADS)
                .min(self.chunks.len())
        };
        let mut candidates = if threads <= 1 {
            score(0..self.chunks.len())
        } else {
            let per = self.chunks.len().div_ceil(threads);
            std::thread::scope(|scope| {
                let handles: Vec<_> = (0..self.chunks.len())
                    .step_by(per)
                    .map(|start| {
                        let end = (start + per).min(self.chunks.len());
                        let score = &score;
                        scope.spawn(move || score(start..end))
                    })
                    .collect();
                handles
                    .into_iter()
                    .flat_map(|handle| handle.join().expect("a scan thread panicked"))
                    .collect()
            })
        };
        keep_best(&mut candidates, depth);
        candidates
            .into_iter()
            .map(|candidate| candidate.rowid)
            .collect()
    }
}

pub fn serves(held: &VectorKey, active: &VectorKey) -> bool {
    held.model == active.model && (active.dims.is_none() || active.dims == held.dims)
}

fn keep_best(candidates: &mut Vec<Candidate>, depth: usize) {
    if candidates.len() > depth {
        candidates.select_nth_unstable_by(depth - 1, |a, b| {
            b.estimate
                .total_cmp(&a.estimate)
                .then_with(|| a.rowid.cmp(&b.rowid))
        });
        candidates.truncate(depth);
    }
}

fn exact_top(
    rows: Vec<StoredTurn>,
    query: &[f32],
    project: Option<&str>,
    top_k: Option<usize>,
) -> Vec<ScoredTurn> {
    let query = vector::normalised(query);
    let mut scored: Vec<ScoredTurn> = rows
        .into_iter()
        .filter(|row| {
            row.embedding.len() == query.len()
                && project.is_none_or(|project| row.project_id.as_deref() == Some(project))
        })
        .map(|row| ScoredTurn {
            similarity: vector::dot(&query, &vector::normalised(&row.embedding)),
            turn_id: row.turn_id,
            session_id: row.session_id,
            job_id: row.job_id,
            sequence: row.sequence,
        })
        .filter(|turn| turn.similarity > 0.0)
        .collect();
    scored.sort_by(|a, b| {
        b.similarity
            .total_cmp(&a.similarity)
            .then_with(|| a.turn_id.cmp(&b.turn_id))
    });
    scored.truncate(top_k.unwrap_or(usize::MAX));
    scored
}

pub async fn nearest(
    db: &LocalDb,
    index: Arc<TurnIndex>,
    query: &Arc<Vec<f32>>,
    project: Option<&str>,
    top_k: Option<usize>,
) -> DbResult<Vec<ScoredTurn>> {
    let space = index.space().clone();
    let (values, scope) = (query.clone(), project.map(str::to_string));
    let shortlist =
        tokio::task::spawn_blocking(move || index.shortlist(&values, scope.as_deref(), top_k))
            .await
            .map_err(|error| DbError::Io(std::io::Error::other(error)))?;
    let rows = load_rows(db, &space, &shortlist).await?;
    Ok(exact_top(rows, query, project, top_k))
}

const ROW_COLUMNS: &str =
    "SELECT rowid, turn_id, session_id, job_id, project_id, sequence, embedding
                             FROM turn_embeddings
                            WHERE dims > 0 AND model = ?1 AND (?2 IS NULL OR dims = ?2)";

fn stored_turn(row: &cairn_db::turso::Row) -> DbResult<StoredTurn> {
    Ok(StoredTurn {
        rowid: row.i64(0)?,
        turn_id: row.text(1)?,
        session_id: row.text(2)?,
        job_id: row.opt_text(3)?,
        project_id: row.opt_text(4)?,
        sequence: row.i64(5)? as i32,
        embedding: vector::from_bytes(&row.blob(6)?),
    })
}

fn space_params(space: &VectorKey) -> Vec<Value> {
    vec![
        Value::Text(space.model.clone()),
        space
            .dims
            .map_or(Value::Null, |dims| Value::Integer(i64::from(dims))),
    ]
}

pub async fn arrivals(db: &LocalDb, index: &mut TurnIndex) -> DbResult<Vec<i64>> {
    let mut params = space_params(&index.space);
    params.push(Value::Integer(index.high_water));
    let stored = db
        .query_all(
            "SELECT te.rowid, t.created_at
               FROM turn_embeddings te LEFT JOIN turns t ON t.id = te.turn_id
              WHERE te.rowid > ?3
                AND te.dims > 0 AND te.model = ?1 AND (?2 IS NULL OR te.dims = ?2)
              ORDER BY te.rowid",
            params,
            |row| Ok((row.i64(0)?, row.opt_i64(1)?)),
        )
        .await?;
    if let Some((last, _)) = stored.last() {
        index.high_water = index.high_water.max(*last);
    }
    Ok(stored
        .into_iter()
        .filter(|(_, created)| {
            index
                .oldest
                .is_none_or(|oldest| created.is_some_and(|created| created >= oldest))
        })
        .map(|(rowid, _)| rowid)
        .collect())
}

pub struct Admission {
    pub rowids: HashSet<i64>,
    high_water: i64,
    oldest: Option<i64>,
}

#[doc(hidden)]
pub const STORED_ROWIDS: &str = "SELECT rowid, dims FROM turn_embeddings
              WHERE dims > 0 AND model = ?1 AND (?2 IS NULL OR dims = ?2)";

// WHY: age comes from the turn, never the rowid: after a change of model history is embedded
// newest first, so its lowest rowids are its newest turns.
#[doc(hidden)]
pub const NEWEST_ROWIDS: &str = "SELECT te.rowid, t.created_at
               FROM turns t INDEXED BY idx_turns_created_at
         CROSS JOIN turn_embeddings te INDEXED BY idx_turn_embeddings_space ON te.turn_id = t.id
              WHERE te.dims > 0 AND te.model = ?1 AND (?2 IS NULL OR te.dims = ?2)
              ORDER BY t.created_at DESC LIMIT ?3";

pub async fn admitted(db: &LocalDb, space: &VectorKey, budget: usize) -> DbResult<Admission> {
    let stored = db
        .query_all(STORED_ROWIDS, space_params(space), |row| {
            Ok((row.i64(0)?, row.i64(1)?))
        })
        .await?;
    let high_water = stored.iter().map(|(rowid, _)| *rowid).max().unwrap_or(0);
    let widest = stored.iter().map(|(_, dims)| *dims).max().unwrap_or(0);
    let limit = budget_rows(budget, widest as usize);
    let (rowids, oldest) = if stored.len() <= limit {
        (stored.into_iter().map(|(rowid, _)| rowid).collect(), None)
    } else {
        let mut params = space_params(space);
        params.push(Value::Integer((limit - limit / 16) as i64));
        let newest = db
            .query_all(NEWEST_ROWIDS, params, |row| Ok((row.i64(0)?, row.i64(1)?)))
            .await?;
        let oldest = newest.last().map(|(_, created)| *created);
        (newest.into_iter().map(|(rowid, _)| rowid).collect(), oldest)
    };
    Ok(Admission {
        rowids,
        high_water,
        oldest,
    })
}

pub async fn load_into(
    db: &LocalDb,
    index: &mut TurnIndex,
    mut rowids: Vec<i64>,
    budget: usize,
) -> DbResult<()> {
    rowids.sort_unstable();
    for batch in rowids.chunks(IN_LIST_CHUNK) {
        let rows = load_rows(db, &index.space, batch).await?;
        index.extend(rows);
        debug_assert!(
            index.dims == 0 || index.has_room(0, budget),
            "rows are chosen to fit before their vectors are read"
        );
    }
    Ok(())
}

async fn load_rows(db: &LocalDb, space: &VectorKey, rowids: &[i64]) -> DbResult<Vec<StoredTurn>> {
    let mut out = Vec::new();
    for batch in rowids.chunks(IN_LIST_CHUNK) {
        let marks: Vec<String> = (0..batch.len()).map(|i| format!("?{}", i + 3)).collect();
        let mut params = space_params(space);
        params.extend(batch.iter().map(|rowid| Value::Integer(*rowid)));
        out.extend(
            db.query_all(
                format!("{ROW_COLUMNS} AND rowid IN ({})", marks.join(", ")),
                params,
                stored_turn,
            )
            .await?,
        );
    }
    out.sort_by_key(|row| row.rowid);
    Ok(out)
}

impl Admission {
    pub fn admit(&self, index: &mut TurnIndex) {
        index.oldest = self.oldest;
    }
}

pub async fn load(
    db: &LocalDb,
    space: &VectorKey,
    generation: u64,
    budget: usize,
) -> DbResult<TurnIndex> {
    let mut index = TurnIndex::empty(space.clone(), generation);
    let admission = admitted(db, space, budget).await?;
    let rowids = admission.rowids.into_iter().collect();
    load_into(db, &mut index, rowids, budget).await?;
    index.high_water = index.high_water.max(admission.high_water);
    index.oldest = admission.oldest;
    Ok(index)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, Rng, SeedableRng};

    const DIMS: usize = 256;

    fn space(dims: usize) -> VectorKey {
        VectorKey {
            model: "m".into(),
            dims: Some(dims as u32),
        }
    }

    fn noise(rng: &mut StdRng, dims: usize) -> Vec<f32> {
        (0..dims).map(|_| rng.gen_range(-1.0..1.0)).collect()
    }

    fn row(rowid: i64, embedding: Vec<f32>) -> StoredTurn {
        StoredTurn {
            rowid,
            turn_id: format!("turn-{rowid:05}"),
            session_id: "s".into(),
            job_id: Some("j".into()),
            project_id: Some(if rowid % 3 == 0 { "b" } else { "a" }.into()),
            sequence: rowid as i32,
            embedding,
        }
    }

    fn corpus(count: i64, dims: usize) -> (Vec<StoredTurn>, Vec<Vec<f32>>) {
        let mut rng = StdRng::seed_from_u64(7);
        let topics: Vec<Vec<f32>> = (0..12).map(|_| noise(&mut rng, dims)).collect();
        let mut near = |topic: &[f32]| -> Vec<f32> {
            noise(&mut rng, dims)
                .iter()
                .zip(topic)
                .map(|(noise, topic)| noise + topic)
                .collect()
        };
        let queries = topics.iter().map(|topic| near(topic)).collect();
        let rows = (1..=count)
            .map(|rowid| row(rowid, near(&topics[rowid as usize % topics.len()])))
            .collect();
        (rows, queries)
    }

    fn index(rows: &[StoredTurn], dims: usize) -> TurnIndex {
        let mut index = TurnIndex::empty(space(dims), 0);
        index.extend(rows.to_vec());
        index
    }

    fn ranked(
        index: &TurnIndex,
        rows: &[StoredTurn],
        query: &[f32],
        project: Option<&str>,
        k: usize,
    ) -> Vec<String> {
        let picked: HashSet<i64> = index
            .shortlist(query, project, Some(k))
            .into_iter()
            .collect();
        let rows = rows
            .iter()
            .filter(|row| picked.contains(&row.rowid))
            .cloned()
            .collect();
        exact_top(rows, query, project, Some(k))
            .into_iter()
            .map(|turn| turn.turn_id)
            .collect()
    }

    fn brute_force(
        rows: &[StoredTurn],
        query: &[f32],
        project: Option<&str>,
        k: usize,
    ) -> Vec<String> {
        let mut scored: Vec<(f32, &str)> = rows
            .iter()
            .filter(|row| project.is_none_or(|project| row.project_id.as_deref() == Some(project)))
            .map(|row| {
                (
                    vector::cosine_similarity(query, &row.embedding),
                    row.turn_id.as_str(),
                )
            })
            .filter(|(similarity, _)| *similarity > 0.0)
            .collect();
        scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(b.1)));
        scored
            .into_iter()
            .take(k)
            .map(|(_, turn)| turn.to_string())
            .collect()
    }

    fn recall(found: &[String], wanted: &[String]) -> f64 {
        wanted.iter().filter(|turn| found.contains(turn)).count() as f64 / wanted.len() as f64
    }

    #[test]
    fn the_reranked_shortlist_keeps_the_exact_top_ten_at_every_code_depth() {
        for (dims, count) in [(256, 2000), (768, 1200), (1536, 1200)] {
            let (rows, mut queries) = corpus(count, dims);
            queries.truncate(4);
            let index = index(&rows, dims);
            for project in [None, Some("b")] {
                let mean = queries
                    .iter()
                    .map(|query| {
                        recall(
                            &ranked(&index, &rows, query, project, 10),
                            &brute_force(&rows, query, project, 10),
                        )
                    })
                    .sum::<f64>()
                    / queries.len() as f64;
                assert!(mean >= 0.99, "{dims} dims, {project:?}: recall@10 {mean}");
            }
        }
    }

    #[test]
    fn a_scan_split_across_threads_reaches_every_chunk() {
        let count = (PARALLEL_MIN_ROWS + CHUNK_ROWS + 1) as i64;
        let (mut rows, queries) = corpus(count, 16);
        let planted = [1, count / 2, count];
        for rowid in planted {
            rows[rowid as usize - 1].embedding = queries[0].clone();
        }
        let found = index(&rows, 16).shortlist(&queries[0], None, Some(1));
        assert_eq!(found.len(), SHORTLIST_MIN);
        assert!(planted.iter().all(|rowid| found.contains(rowid)));
    }

    #[test]
    fn a_search_reads_a_bounded_shortlist_of_its_own_project() {
        let (rows, queries) = corpus(2 * CHUNK_ROWS as i64, DIMS);
        let index = index(&rows, DIMS);
        let depth = |k| index.shortlist(&queries[0], None, k).len();
        assert_eq!(depth(Some(10)), SHORTLIST_MIN);
        assert_eq!(depth(Some(100)), 100 * SHORTLIST_FACTOR);
        assert_eq!(depth(Some(1000)), SHORTLIST_MAX);
        assert_eq!(depth(None), SHORTLIST_MAX);
        assert_eq!(depth(Some(0)), 0);
        assert!(index
            .shortlist(&queries[0], Some("b"), Some(10))
            .iter()
            .all(|rowid| rowid % 3 == 0));
        assert!(index.holds(Some("a")) && index.holds(Some("b")));
        assert!(!index.holds(Some("c")));
        assert!(index.shortlist(&queries[0], Some("c"), Some(5)).is_empty());
    }

    #[test]
    fn a_rerank_scores_exactly_and_refuses_a_row_that_changed_hands() {
        let rows = vec![
            row(3, vec![1.0, 0.0]),
            row(6, vec![3.0, 4.0]),
            row(9, vec![-1.0, 0.0]),
            row(2, vec![1.0, 0.0]),
            row(12, vec![1.0, 0.0, 0.0]),
        ];
        let scored: Vec<(String, f32)> = exact_top(rows, &[2.0, 0.0], Some("b"), Some(5))
            .into_iter()
            .map(|turn| (turn.turn_id, turn.similarity))
            .collect();
        assert_eq!(
            scored,
            [("turn-00003".into(), 1.0), ("turn-00006".into(), 0.6)],
            "another project's row, another width and an opposed vector are left out"
        );
    }

    #[test]
    fn a_refresh_shares_the_snapshot_it_extends_and_copies_only_the_open_chunk() {
        let (rows, queries) = corpus(CHUNK_ROWS as i64 + 10, DIMS);
        let first = index(&rows, DIMS);
        let mut next = first.clone();
        next.extend(vec![row(5000, queries[0].clone())]);
        assert!(
            Arc::ptr_eq(&first.chunks[0], &next.chunks[0]),
            "a full chunk is shared"
        );
        assert!(
            !Arc::ptr_eq(&first.chunks[1], &next.chunks[1]),
            "the open chunk is copied"
        );
        assert_eq!(first.len() + 1, next.len());
        assert_eq!(
            first.resident_bytes(),
            next.resident_bytes(),
            "the copy allocates no more than the chunk it replaces"
        );
        assert_eq!(next.high_water(), 5000);
        assert!(next.shortlist(&queries[0], None, Some(1)).contains(&5000));
    }

    #[test]
    fn rows_that_left_are_never_returned_and_enough_of_them_compact_the_index() {
        let (rows, queries) = corpus(2000, DIMS);
        let query = &queries[0];
        let index = index(&rows, DIMS);
        let best = brute_force(&rows, query, None, 1);
        let best_rowid: i64 = best[0]["turn-".len()..].parse().unwrap();

        let few = index.without(&HashSet::from([best_rowid]));
        assert_eq!(few.len(), 1999);
        assert_eq!(few.positions(), 2000, "one dead row is only marked");
        assert!(!few.shortlist(query, None, None).contains(&best_rowid));

        let gone: HashSet<i64> = (1..=600).collect();
        let marked = few.without(&gone);
        assert!(!few.wants_compaction() && marked.wants_compaction());
        let mut many = marked;
        let mut at = 0;
        while at < many.chunk_count() {
            at = many.compact_run(at, 2);
        }
        assert_eq!(
            many.positions(),
            many.len(),
            "past the threshold the dead rows are dropped"
        );
        let survivors: Vec<StoredTurn> = rows
            .into_iter()
            .filter(|row| row.rowid > 600 && row.rowid != best_rowid)
            .collect();
        assert_eq!(
            many.rowids(),
            survivors.iter().map(|row| row.rowid).collect()
        );
        assert_eq!(
            ranked(&many, &survivors, query, None, 10),
            brute_force(&survivors, query, None, 10)
        );
    }

    #[test]
    fn compaction_leaves_no_partly_filled_chunk_inside_the_index() {
        let count = 9 * CHUNK_ROWS as i64 + 5;
        let mut index = TurnIndex::empty(space(2), 0);
        index.extend(
            (1..=count)
                .map(|rowid| row(rowid, vec![1.0, rowid as f32]))
                .collect(),
        );
        let gone: HashSet<i64> = (1..=count)
            .filter(|rowid| rowid % 5 == 0 && *rowid < 2 * CHUNK_ROWS as i64)
            .collect();
        let kept: HashSet<i64> = index.rowids().difference(&gone).copied().collect();
        let mut index = index.without(&gone);
        let mut at = 0;
        while at < index.chunk_count() {
            at = index.compact_run(at, 3);
            assert_eq!(index.rowids(), kept);
        }
        assert_eq!(index.positions(), kept.len());
        assert_eq!(index.chunk_count(), kept.len().div_ceil(CHUNK_ROWS));
    }

    thread_local! {
        static ALIVE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        static PEAK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[derive(Debug)]
    pub(super) struct Alive;

    impl Alive {
        pub(super) fn counted() -> Self {
            ALIVE.set(ALIVE.get() + 1);
            PEAK.set(PEAK.get().max(ALIVE.get()));
            Self
        }
    }

    impl Drop for Alive {
        fn drop(&mut self) {
            ALIVE.set(ALIVE.get() - 1);
        }
    }

    async fn store(db: &LocalDb, prefix: &str, count: usize, created: i64) {
        for start in (0..count).step_by(500) {
            let ids = start..(start + 500).min(count);
            let turns: Vec<String> = ids
                .clone()
                .map(|at| {
                    let created = created + at as i64;
                    format!(
                        "('{prefix}{at}', 's{prefix}{at}', 1, 'complete', {created}, {created})"
                    )
                })
                .collect();
            let vectors: Vec<String> = ids
                .map(|at| {
                    format!("('{prefix}{at}', 's', 1, X'0000803F0000000000000000', 'm', 3, 1, 1)")
                })
                .collect();
            db.execute_script(format!(
                "INSERT INTO turns(id, session_id, sequence, state, created_at, updated_at)
                 VALUES {};
                 INSERT INTO turn_embeddings(turn_id, session_id, sequence, embedding, model,
                                             dims, created_at, updated_at) VALUES {};",
                turns.join(", "),
                vectors.join(", ")
            ))
            .await
            .unwrap();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn chunks_alive_stay_inside_the_budget_while_a_search_holds_an_old_snapshot() {
        let scratch = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(scratch.path().join("turns.db"))
            .await
            .unwrap();
        let chunks = 7;
        let budget = chunks * CHUNK_ROWS * row_bytes(3);
        store(&db, "old", 4200, 100).await;
        let search = crate::turns::SemanticSearch::with_budget(budget);
        search.refresh(&db, Some(space(3)), 0, false).await.unwrap();
        let refresh = || async { search.refresh(&db, Some(space(3)), 0, false).await.unwrap() };
        let pinned = search.snapshot().unwrap();
        store(&db, "one", 1, 90_000).await;
        refresh().await;
        let appended = Arc::downgrade(&search.snapshot().unwrap());
        store(&db, "two", 1, 90_001).await;
        tokio::join!(refresh(), async {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert!(
                std::ptr::eq(appended.as_ptr(), Arc::as_ptr(&search.snapshot().unwrap())),
                "a second append waits for the search on the snapshot before the first"
            );
            drop(pinned);
        });
        let first = search.snapshot().unwrap();
        assert_eq!(first.chunk_count(), 4);
        assert_eq!(first.len(), 4 * CHUNK_ROWS - 4 * CHUNK_ROWS / 16 + 2);

        store(&db, "new", 2000, 100_000).await;
        tokio::join!(
            async { search.refresh(&db, Some(space(3)), 0, false).await.unwrap() },
            async {
                while Arc::ptr_eq(&first, &search.snapshot().unwrap()) {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                let second = search.snapshot().unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                assert!(
                    Arc::ptr_eq(&second, &search.snapshot().unwrap()),
                    "the next run waits for the search"
                );
                drop(second);
                drop(first);
            }
        );
        let last = search.snapshot().unwrap();
        assert_eq!(last.len(), 4 * CHUNK_ROWS - 4 * CHUNK_ROWS / 16);
        drop(last);

        search.refresh(&db, Some(space(3)), 1, false).await.unwrap();
        assert!(
            PEAK.get() <= chunks,
            "{} chunks were alive at once",
            PEAK.get()
        );
    }

    #[test]
    fn a_row_of_another_width_is_skipped() {
        let mut index = TurnIndex::empty(space(3), 0);
        index.extend(vec![
            row(1, vec![1.0, 0.0, 0.0, 0.5]),
            row(2, vec![1.0, 0.0, 0.0]),
        ]);
        assert_eq!(index.len(), 1);
        assert!(index
            .shortlist(&[1.0, 0.0, 0.0, 0.0], None, Some(1))
            .is_empty());
    }

    #[test]
    fn a_full_budget_is_never_passed_whatever_the_width() {
        for dims in [256, 768, 1536, 2048, 4096] {
            let rows = budget_rows(INDEX_BUDGET, dims);
            let spare = compaction_run(INDEX_BUDGET, dims) + 1;
            assert!((rows + spare * CHUNK_ROWS) * row_bytes(dims) <= INDEX_BUDGET);
            assert!(rows > 450_000, "{dims} dims: {rows}");
            let mut one = TurnIndex::empty(space(dims), 0);
            one.extend(vec![row(1, vec![1.0; dims])]);
            assert_eq!(one.resident_bytes(), CHUNK_ROWS * row_bytes(dims));
        }
        assert_eq!(row_bytes(2048), 272);
    }

    fn floats(path: std::path::PathBuf) -> Vec<f32> {
        vector::from_bytes(&std::fs::read(path).expect("the exported vectors"))
    }

    fn percentiles(mut millis: Vec<f64>) -> String {
        millis.sort_by(f64::total_cmp);
        let at = |q: f64| millis[((millis.len() - 1) as f64 * q).round() as usize];
        format!("p50 {:.1} ms, p95 {:.1} ms", at(0.5), at(0.95))
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "set CAIRN_TURN_INDEX_BENCH to an export of bench/search-latency/turn-index.ts"]
    async fn measure_recall_latency_and_memory() {
        let dir = std::path::PathBuf::from(
            std::env::var("CAIRN_TURN_INDEX_BENCH").expect("CAIRN_TURN_INDEX_BENCH"),
        );
        let dims: usize = std::fs::read_to_string(dir.join("dims"))
            .expect("dims")
            .trim()
            .parse()
            .expect("a width");
        let vectors = floats(dir.join("vectors.f32"));
        let queries = floats(dir.join("queries.f32"));
        let count = vectors.len() / dims;

        let scratch = tempfile::tempdir().expect("a scratch directory");
        let db = LocalDb::open_migrated_for_test(scratch.path().join("turns.db"))
            .await
            .expect("a database");
        for start in (0..count).step_by(256) {
            let batch = start..(start + 256).min(count);
            let marks: Vec<String> = batch
                .clone()
                .map(|at| {
                    format!(
                        "('t{at}', 's', 'p', {at}, ?{}, 'm', {dims}, 1, 1)",
                        at - start + 1
                    )
                })
                .collect();
            let blobs: Vec<Value> = batch
                .map(|at| Value::Blob(vector::to_bytes(&vectors[at * dims..(at + 1) * dims])))
                .collect();
            db.execute(
                format!(
                    "INSERT INTO turn_embeddings(turn_id, session_id, project_id, sequence,
                         embedding, model, dims, created_at, updated_at) VALUES {}",
                    marks.join(", ")
                ),
                blobs,
            )
            .await
            .expect("the vectors store");
        }

        let started = std::time::Instant::now();
        let index = Arc::new(
            load(&db, &space(dims), 0, INDEX_BUDGET)
                .await
                .expect("the index loads"),
        );
        println!(
            "{} turns at {dims} dims: {:.1} MB resident, {:.1} MB per 100k (f32: {:.1}), loaded in {} ms",
            index.len(),
            index.resident_bytes() as f64 / 1e6,
            index.resident_bytes() as f64 / index.len() as f64 / 10.0,
            dims as f64 * 4.0 / 10.0,
            started.elapsed().as_millis()
        );
        let unit: Vec<Vec<f32>> = vectors.chunks_exact(dims).map(vector::normalised).collect();
        for k in [10, 100] {
            let (mut scan, mut whole, mut recalls) = (Vec::new(), Vec::new(), Vec::new());
            for query in queries.chunks_exact(dims) {
                let started = std::time::Instant::now();
                std::hint::black_box(index.shortlist(query, None, Some(k)));
                scan.push(started.elapsed().as_secs_f64() * 1e3);
                let query = Arc::new(query.to_vec());
                let started = std::time::Instant::now();
                let found = nearest(&db, index.clone(), &query, None, Some(k))
                    .await
                    .expect("turns rank");
                whole.push(started.elapsed().as_secs_f64() * 1e3);
                let query = vector::normalised(&query);
                let mut exact: Vec<f32> = unit.iter().map(|row| vector::dot(&query, row)).collect();
                exact.sort_by(|a, b| b.total_cmp(a));
                // WHY: turns with the same text store the same vector, so a tie at the cut is
                // counted by score; by identity an equally near duplicate would read as a miss.
                let near = found
                    .iter()
                    .filter(|turn| turn.similarity >= exact[k - 1])
                    .count();
                recalls.push(near as f64 / k as f64);
            }
            println!(
                "recall@{k} {:.4} (worst {:.2}) over {} queries; scan {}; with rerank {}",
                recalls.iter().sum::<f64>() / recalls.len() as f64,
                recalls.iter().copied().fold(1.0, f64::min),
                recalls.len(),
                percentiles(scan),
                percentiles(whole)
            );
        }
    }
}
