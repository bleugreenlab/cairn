-- lineage: private
-- Tenets are amended in place (cairn/9373, tenet 1546).
--
-- Every tenet keeps an append-only history of numbered revisions, each a full
-- snapshot of its statement and rationale with the proposing thread's reason.
-- `tenets.statement`, `tenets.rationale` and `tenets.revision` mirror the one
-- `current` revision: the text in force. A reworded statement on an approved
-- tenet waits as the one `awaiting` revision until the operator answers it,
-- and the approved wording stays in force meanwhile.
--
-- A rewording the operator approves keeps its snapshot as `approved`; a new
-- `current` revision, naming it in `adopted_revision`, puts its statement in
-- force with the rationale in force at the answer, so revisions that were in
-- force always run in revision order. A revision row is never updated except
-- for its state, its answer fields and `closed_at`, the time an awaiting
-- rewording was answered or withdrawn.
CREATE TABLE tenet_revisions (
  id TEXT PRIMARY KEY,
  tenet_id TEXT NOT NULL REFERENCES tenets(id) ON DELETE CASCADE,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  -- 1 is the proposal as made.
  revision INTEGER NOT NULL,
  statement TEXT NOT NULL,
  rationale TEXT,
  -- The thread's one line on why; NULL only for revision 1.
  reason TEXT,
  state TEXT NOT NULL
    CHECK (state IN ('current', 'past', 'awaiting', 'approved', 'declined', 'withdrawn')),
  thread_id TEXT REFERENCES threads(id),
  -- PrincipalRef JSON of the run that wrote it.
  author_principal_json TEXT,
  created_at INTEGER NOT NULL,
  -- Set only on an answered rewording.
  verdict TEXT CHECK (verdict IN ('yes', 'no', 'your_call')),
  comment TEXT,
  answered_by_json TEXT,
  answer_source TEXT,
  answered_at INTEGER,
  closed_at INTEGER,
  -- On the revision that put an approved rewording in force: that rewording.
  adopted_revision INTEGER,
  UNIQUE (tenet_id, revision)
);
CREATE UNIQUE INDEX tenet_revisions_one_current ON tenet_revisions(tenet_id) WHERE state = 'current';
CREATE UNIQUE INDEX tenet_revisions_one_awaiting ON tenet_revisions(tenet_id) WHERE state = 'awaiting';
CREATE INDEX tenet_revisions_by_project ON tenet_revisions(project_id);
CREATE INDEX tenet_revisions_by_thread ON tenet_revisions(thread_id);

-- The current revision, and the revision the original verdict answered.
ALTER TABLE tenets ADD COLUMN revision INTEGER NOT NULL DEFAULT 1;
ALTER TABLE tenets ADD COLUMN answered_revision INTEGER;

-- Revision 1 for every tenet: the proposal as made. A tenet with errata keeps
-- it as a past revision; the errata fold into the revisions after it.
INSERT INTO tenet_revisions (id, tenet_id, project_id, revision, statement, rationale, reason,
                             state, thread_id, author_principal_json, created_at)
SELECT t.id || ':r1', t.id, t.project_id, 1, t.statement, t.rationale, NULL,
       CASE WHEN EXISTS (SELECT 1 FROM tenet_errata e WHERE e.tenet_id = t.id)
            THEN 'past' ELSE 'current' END,
       t.proposing_thread_id, t.proposer_principal_json, t.created_at
  FROM tenets t;

UPDATE tenets SET answered_revision = 1 WHERE verdict IS NOT NULL;

-- Each erratum becomes the next revision, oldest first: the rationale before
-- it with `Erratum (date, thread): text` appended, by the erratum's own
-- thread, run and time. The newest is the tenet's current revision.
INSERT INTO tenet_revisions (id, tenet_id, project_id, revision, statement, rationale, reason,
                             state, thread_id, author_principal_json, created_at)
WITH RECURSIVE numbered AS (
    SELECT e.tenet_id, e.project_id, e.thread_id, e.author_principal_json, e.text, e.created_at,
           (SELECT COUNT(*) FROM tenet_errata e2
             WHERE e2.tenet_id = e.tenet_id
               AND (e2.created_at < e.created_at
                    OR (e2.created_at = e.created_at AND e2.id <= e.id))) AS n,
           (SELECT COUNT(*) FROM tenet_errata e3 WHERE e3.tenet_id = e.tenet_id) AS total
      FROM tenet_errata e
),
folded(tenet_id, n, rationale) AS (
    SELECT t.id, 0, t.rationale FROM tenets t
     WHERE EXISTS (SELECT 1 FROM tenet_errata x WHERE x.tenet_id = t.id)
    UNION ALL
    SELECT f.tenet_id, e.n,
           COALESCE(f.rationale || char(10) || char(10), '')
             || 'Erratum (' || date(e.created_at, 'unixepoch') || ', '
             || COALESCE((SELECT p.key || '/' || th.name
                            FROM threads th JOIN projects p ON p.id = th.project_id
                           WHERE th.id = e.thread_id), e.thread_id)
             || '): ' || e.text
      FROM folded f JOIN numbered e ON e.tenet_id = f.tenet_id AND e.n = f.n + 1
)
SELECT f.tenet_id || ':r' || (f.n + 1), f.tenet_id, e.project_id, f.n + 1, t.statement,
       f.rationale, 'erratum',
       CASE WHEN f.n = e.total THEN 'current' ELSE 'past' END,
       e.thread_id, e.author_principal_json, e.created_at
  FROM folded f
  JOIN numbered e ON e.tenet_id = f.tenet_id AND e.n = f.n
  JOIN tenets t ON t.id = f.tenet_id
 WHERE f.n > 0;

UPDATE tenets
   SET revision = (SELECT r.revision FROM tenet_revisions r
                    WHERE r.tenet_id = tenets.id AND r.state = 'current'),
       rationale = (SELECT r.rationale FROM tenet_revisions r
                     WHERE r.tenet_id = tenets.id AND r.state = 'current')
 WHERE id IN (SELECT tenet_id FROM tenet_errata);

DROP INDEX tenet_errata_by_tenet;
DROP INDEX tenet_errata_by_project;
DROP INDEX tenet_errata_by_thread;
DROP TABLE tenet_errata;
