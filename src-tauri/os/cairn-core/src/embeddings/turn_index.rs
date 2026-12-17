//! The semantic lane's resident turn vectors: one [`TurnIndex`] per vector
//! space, covering every project.
//!
//! A query scans the whole index, so it has to be in memory, and it has to be
//! there before anyone asks: loading tens of thousands of 2,048-wide vectors
//! takes seconds, which is not a wait a search can absorb. So the index is
//! loaded and kept current in the background (`SemanticSearch::spawn_keeper`
//! in `embeddings::turns`), and a query reads whatever snapshot is published.
//!
//! The rows live in fixed-size chunks of L2-normalised `f32`, beside parallel
//! columns holding each row's interned project, turn, session, job, sequence
//! and rowid. A snapshot is immutable; the next one shares every chunk it did
//! not change. Appending new rows copies at most the last, partly filled
//! chunk, so the background refresh never copies the arena and a query never
//! waits on it. Normalising once at load leaves the scan a dot product.
//!
//! `turn_embeddings` is tiered: its rows go when their execution is evicted.
//! The refresh therefore checks membership as well as reading rows above the
//! highest rowid it holds, marks the rows that left as dead, and compacts once
//! enough are dead, so the index stays bounded by the hot window. It also
//! takes rows that appeared below that rowid, which a deferred turn's in-place
//! update produces.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use cairn_db::sql::IN_LIST_CHUNK;
use cairn_db::turso::Value;

use super::embedder::VectorKey;
use super::turns::ScoredTurn;
use super::vector;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

/// Rows per chunk. A chunk of 2,048-wide rows is 8 MiB, the most one refresh
/// copies.
const CHUNK_ROWS: usize = 1024;

/// Rows read per query while loading.
const PAGE_ROWS: i64 = 2048;

/// Dead rows tolerated before the index is compacted: this many, or an
/// eighth of the rows, whichever is more.
const COMPACT_MIN: usize = 256;

/// Below this many rows the scan stays on one thread.
const PARALLEL_MIN_ROWS: usize = 8192;

/// The most threads one scan uses.
const MAX_SCAN_THREADS: usize = 8;

/// One stored turn vector as read from `turn_embeddings`.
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

#[derive(Debug, Clone)]
struct TurnRef {
    turn_id: Box<str>,
    session_id: Box<str>,
    job_id: Option<Box<str>>,
    sequence: i32,
}

#[derive(Debug, Clone, Default)]
struct Chunk {
    /// `rows * dims` values, each row of unit length.
    vectors: Vec<f32>,
    rowids: Vec<i64>,
    projects: Vec<u32>,
    turns: Vec<TurnRef>,
}

impl Chunk {
    fn rows(&self) -> usize {
        self.rowids.len()
    }
}

/// A scored row, before its strings are cloned.
struct Candidate {
    similarity: f32,
    chunk: u32,
    row: u32,
}

/// One immutable snapshot of a space's turn vectors.
#[derive(Debug, Clone)]
pub struct TurnIndex {
    space: VectorKey,
    /// The embedding space's generation it was built in.
    generation: u64,
    /// The width every row has: the space's, or the first row's when the
    /// space does not say.
    dims: usize,
    chunks: Vec<Arc<Chunk>>,
    /// Interned project ids; a turn with no project is the empty id.
    projects: Arc<Vec<String>>,
    /// One bit per row position: set when the row left `turn_embeddings`.
    dead: Arc<Vec<u64>>,
    dead_rows: usize,
    /// Live rows per interned project.
    counts: Arc<HashMap<u32, usize>>,
    /// The highest rowid read.
    high_water: i64,
}

impl TurnIndex {
    /// An index of nothing yet, in `space`.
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

    /// Whether a query embedded in `active` can be compared against it.
    pub fn serves(&self, active: &VectorKey) -> bool {
        self.space.model == active.model
            && (active.dims.is_none() || active.dims == self.space.dims)
    }

    /// Live rows.
    pub fn len(&self) -> usize {
        self.positions() - self.dead_rows
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Bytes the vectors occupy.
    pub fn vector_bytes(&self) -> usize {
        self.chunks
            .iter()
            .map(|chunk| chunk.vectors.len() * std::mem::size_of::<f32>())
            .sum()
    }

    /// Whether any live row belongs to `project` (any project when `None`).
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

    /// The rowids of every live row.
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

    /// Append `rows`, normalising each. A row of another width than the
    /// index's is skipped: it cannot be compared.
    pub fn extend(&mut self, rows: Vec<StoredTurn>) {
        if rows.is_empty() {
            return;
        }
        let projects = Arc::make_mut(&mut self.projects);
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
                self.chunks.push(Arc::new(Chunk {
                    vectors: Vec::with_capacity(CHUNK_ROWS * self.dims),
                    ..Chunk::default()
                }));
            }
            // A chunk the published snapshot shares is copied here, once:
            // only the last chunk is ever written.
            let chunk = Arc::make_mut(self.chunks.last_mut().expect("a chunk was just ensured"));
            chunk.vectors.extend(vector::normalised(&row.embedding));
            chunk.rowids.push(row.rowid);
            chunk.projects.push(project);
            chunk.turns.push(TurnRef {
                turn_id: row.turn_id.into(),
                session_id: row.session_id.into(),
                job_id: row.job_id.map(Into::into),
                sequence: row.sequence,
            });
            self.high_water = self.high_water.max(row.rowid);
        }
        self.recount();
    }

    /// This index with `rows` appended.
    pub fn with_rows(&self, rows: Vec<StoredTurn>) -> Self {
        let mut next = self.clone();
        next.extend(rows);
        next
    }

    /// This index without the rows whose rowids are in `gone`, compacted once
    /// enough are dead.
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
        if next.dead_rows > COMPACT_MIN.max(next.positions() / 8) {
            next = next.compacted();
        }
        next.recount();
        next
    }

    /// A copy holding only the live rows.
    fn compacted(&self) -> Self {
        let mut next = Self {
            chunks: Vec::new(),
            dead: Arc::new(Vec::new()),
            dead_rows: 0,
            ..self.clone()
        };
        let mut position = 0;
        let mut current = Chunk::default();
        for chunk in &self.chunks {
            for row in 0..chunk.rows() {
                if !self.is_dead(position) {
                    if current.rows() >= CHUNK_ROWS {
                        next.chunks.push(Arc::new(std::mem::take(&mut current)));
                    }
                    current
                        .vectors
                        .extend_from_slice(&chunk.vectors[row * self.dims..(row + 1) * self.dims]);
                    current.rowids.push(chunk.rowids[row]);
                    current.projects.push(chunk.projects[row]);
                    current.turns.push(chunk.turns[row].clone());
                }
                position += 1;
            }
        }
        if current.rows() > 0 {
            next.chunks.push(Arc::new(current));
        }
        next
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

    /// The live rows most similar to `query`, best first, ties broken by turn
    /// id so equal similarities always come back in one order. Only rows of
    /// `project` count when it is given, and only positive similarities.
    /// `top_k: None` keeps every one.
    ///
    /// Every chunk is scored, across threads once the index is large enough;
    /// strings are cloned only for the rows returned.
    pub fn top(
        &self,
        query: &[f32],
        project: Option<&str>,
        top_k: Option<usize>,
    ) -> Vec<ScoredTurn> {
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
        let query = vector::normalised(query);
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
            for index in range {
                let chunk = &self.chunks[index];
                for (row, values) in chunk.vectors.chunks_exact(self.dims).enumerate() {
                    if project.is_some_and(|project| chunk.projects[row] != project)
                        || self.is_dead(starts[index] + row)
                    {
                        continue;
                    }
                    let similarity = vector::dot(&query, values);
                    // A negative similarity is actively opposed, never a
                    // candidate.
                    if similarity > 0.0 {
                        out.push(Candidate {
                            similarity,
                            chunk: index as u32,
                            row: row as u32,
                        });
                    }
                }
            }
            self.keep_best(&mut out, top_k);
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
                        scope.spawn(move || score(start..end))
                    })
                    .collect();
                handles
                    .into_iter()
                    .flat_map(|handle| handle.join().expect("a scan thread panicked"))
                    .collect()
            })
        };
        self.keep_best(&mut candidates, top_k);
        candidates.sort_by(|a, b| self.order(a, b));
        candidates
            .into_iter()
            .map(|candidate| {
                let turn = &self.chunks[candidate.chunk as usize].turns[candidate.row as usize];
                ScoredTurn {
                    turn_id: turn.turn_id.to_string(),
                    session_id: turn.session_id.to_string(),
                    job_id: turn.job_id.as_deref().map(str::to_string),
                    sequence: turn.sequence,
                    similarity: candidate.similarity,
                }
            })
            .collect()
    }

    fn turn_id(&self, candidate: &Candidate) -> &str {
        &self.chunks[candidate.chunk as usize].turns[candidate.row as usize].turn_id
    }

    /// Best first: higher similarity, then the lower turn id.
    fn order(&self, a: &Candidate, b: &Candidate) -> std::cmp::Ordering {
        b.similarity
            .total_cmp(&a.similarity)
            .then_with(|| self.turn_id(a).cmp(self.turn_id(b)))
    }

    /// Keep the best `top_k` of `candidates`, unordered.
    fn keep_best(&self, candidates: &mut Vec<Candidate>, top_k: Option<usize>) {
        if let Some(top_k) = top_k.filter(|top_k| candidates.len() > *top_k) {
            candidates.select_nth_unstable_by(top_k - 1, |a, b| self.order(a, b));
            candidates.truncate(top_k);
        }
    }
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

/// Up to one page of `space`'s vectors above `after`, in rowid order.
/// Tombstones (`dims = 0`), deferred markers and other spaces' rows are never
/// read: two models' vectors are not comparable, even at one width.
pub async fn load_page(db: &LocalDb, space: &VectorKey, after: i64) -> DbResult<Vec<StoredTurn>> {
    let mut params = space_params(space);
    params.push(Value::Integer(after));
    params.push(Value::Integer(PAGE_ROWS));
    db.query_all(
        format!("{ROW_COLUMNS} AND rowid > ?3 ORDER BY rowid LIMIT ?4"),
        params,
        stored_turn,
    )
    .await
}

/// Every one of `space`'s vectors above `after`.
pub async fn load_after(db: &LocalDb, space: &VectorKey, after: i64) -> DbResult<Vec<StoredTurn>> {
    let mut out = Vec::new();
    let mut after = after;
    loop {
        let page = load_page(db, space, after).await?;
        let Some(last) = page.last() else {
            return Ok(out);
        };
        after = last.rowid;
        out.extend(page);
    }
}

/// The rowid of every one of `space`'s vectors.
pub async fn load_rowids(db: &LocalDb, space: &VectorKey) -> DbResult<HashSet<i64>> {
    let rows = db
        .query_all(
            "SELECT rowid FROM turn_embeddings
              WHERE dims > 0 AND model = ?1 AND (?2 IS NULL OR dims = ?2)",
            space_params(space),
            |row| row.i64(0),
        )
        .await?;
    Ok(rows.into_iter().collect())
}

/// `space`'s vectors with these rowids.
pub async fn load_rows(
    db: &LocalDb,
    space: &VectorKey,
    rowids: &[i64],
) -> DbResult<Vec<StoredTurn>> {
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

/// The index for `space` as `db` holds it now, read page by page.
pub async fn load(db: &LocalDb, space: &VectorKey, generation: u64) -> DbResult<TurnIndex> {
    let mut index = TurnIndex::empty(space.clone(), generation);
    let mut after = 0;
    loop {
        let page = load_page(db, space, after).await?;
        let Some(last) = page.last() else {
            return Ok(index);
        };
        after = last.rowid;
        index.extend(page);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn space() -> VectorKey {
        VectorKey {
            model: "m".into(),
            dims: Some(3),
        }
    }

    fn row(rowid: i64, project: &str, embedding: [f32; 3]) -> StoredTurn {
        StoredTurn {
            rowid,
            turn_id: format!("turn-{rowid:05}"),
            session_id: "s".into(),
            job_id: Some("j".into()),
            project_id: Some(project.into()),
            sequence: rowid as i32,
            embedding: embedding.to_vec(),
        }
    }

    /// A deterministic spread of rows over two projects.
    fn rows(count: i64) -> Vec<StoredTurn> {
        (1..=count)
            .map(|rowid| {
                let angle = rowid as f32 * 0.37;
                let project = if rowid % 3 == 0 { "b" } else { "a" };
                row(
                    rowid,
                    project,
                    [angle.cos(), angle.sin(), (rowid % 7) as f32 * 0.1],
                )
            })
            .collect()
    }

    /// The ranking by brute force: every row's cosine, sorted.
    fn brute_force(
        rows: &[StoredTurn],
        query: &[f32],
        project: Option<&str>,
        k: usize,
    ) -> Vec<String> {
        let mut scored: Vec<(f32, String)> = rows
            .iter()
            .filter(|row| project.is_none_or(|project| row.project_id.as_deref() == Some(project)))
            .map(|row| {
                (
                    vector::cosine_similarity(query, &row.embedding),
                    row.turn_id.clone(),
                )
            })
            .filter(|(similarity, _)| *similarity > 0.0)
            .collect();
        scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        scored.into_iter().take(k).map(|(_, turn)| turn).collect()
    }

    fn turns(scored: &[ScoredTurn]) -> Vec<String> {
        scored.iter().map(|turn| turn.turn_id.clone()).collect()
    }

    #[test]
    fn top_k_is_the_brute_force_ranking_on_one_thread_and_on_many() {
        let query = [0.3, 0.9, 0.2];
        // Below and above the parallel threshold, across several chunks.
        for count in [500, (PARALLEL_MIN_ROWS + 3 * CHUNK_ROWS) as i64] {
            let all = rows(count);
            let mut index = TurnIndex::empty(space(), 0);
            index.extend(all.clone());
            for k in [1, 10, 250] {
                assert_eq!(
                    turns(&index.top(&query, None, Some(k))),
                    brute_force(&all, &query, None, k)
                );
            }
            assert_eq!(
                index.top(&query, None, None).len(),
                brute_force(&all, &query, None, usize::MAX).len()
            );
        }
    }

    #[test]
    fn a_project_scan_sees_only_that_projects_turns() {
        let all = rows(400);
        let mut index = TurnIndex::empty(space(), 0);
        index.extend(all.clone());
        let query = [1.0, 0.2, 0.0];
        assert_eq!(
            turns(&index.top(&query, Some("b"), Some(20))),
            brute_force(&all, &query, Some("b"), 20)
        );
        assert!(index.holds(Some("a")) && index.holds(Some("b")));
        assert!(!index.holds(Some("c")));
        assert!(index.top(&query, Some("c"), Some(5)).is_empty());
    }

    #[test]
    fn a_refresh_shares_the_snapshot_it_extends_and_copies_only_the_open_chunk() {
        let mut first = TurnIndex::empty(space(), 0);
        first.extend(rows(CHUNK_ROWS as i64 + 10));
        let next = first.with_rows(vec![row(5000, "a", [0.0, 0.0, 1.0])]);
        assert!(
            Arc::ptr_eq(&first.chunks[0], &next.chunks[0]),
            "a full chunk is shared"
        );
        assert!(
            !Arc::ptr_eq(&first.chunks[1], &next.chunks[1]),
            "the open chunk is copied"
        );
        assert_eq!(first.len() + 1, next.len());
        assert_eq!(next.high_water(), 5000);
        assert_eq!(
            turns(&next.top(&[0.0, 0.0, 1.0], None, Some(1))),
            ["turn-05000"],
            "the new row is found in the new snapshot"
        );
    }

    #[test]
    fn rows_that_left_are_never_returned_and_enough_of_them_compact_the_index() {
        let all = rows(2000);
        let mut index = TurnIndex::empty(space(), 0);
        index.extend(all.clone());
        let query = [0.3, 0.9, 0.2];
        let best = turns(&index.top(&query, None, Some(1)));
        let best_rowid: i64 = best[0]["turn-".len()..].parse().unwrap();

        let few = index.without(&HashSet::from([best_rowid]));
        assert_eq!(few.len(), 1999);
        assert_eq!(few.positions(), 2000, "one dead row is only marked");
        assert!(!turns(&few.top(&query, None, None)).contains(&best[0]));

        let gone: HashSet<i64> = (1..=600).collect();
        let many = few.without(&gone);
        assert_eq!(many.len(), 1400 - usize::from(best_rowid > 600));
        assert_eq!(
            many.positions(),
            many.len(),
            "past the threshold the dead rows are dropped"
        );
        let survivors: Vec<StoredTurn> = all
            .into_iter()
            .filter(|row| row.rowid > 600 && row.rowid != best_rowid)
            .collect();
        assert_eq!(
            turns(&many.top(&query, None, Some(50))),
            brute_force(&survivors, &query, None, 50)
        );
        assert_eq!(
            many.rowids(),
            survivors.iter().map(|row| row.rowid).collect()
        );
    }

    #[test]
    fn a_row_of_another_width_is_skipped() {
        let mut index = TurnIndex::empty(space(), 0);
        let mut wide = row(1, "a", [1.0, 0.0, 0.0]);
        wide.embedding.push(0.5);
        index.extend(vec![wide, row(2, "a", [1.0, 0.0, 0.0])]);
        assert_eq!(index.len(), 1);
        assert!(index.top(&[1.0, 0.0, 0.0, 0.0], None, Some(1)).is_empty());
    }
}
