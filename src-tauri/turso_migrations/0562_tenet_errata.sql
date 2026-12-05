-- lineage: shared
-- The proposing thread's errata on its tenets (cairn/8250).
--
-- A tenet is immutable, so a wrong issue number or a stale link in its
-- rationale could only be corrected by withdrawing (while pending) or by a
-- superseding proposal, and either costs the operator a verdict on a statement
-- that never changed. An erratum is a correction appended beneath the
-- rationale instead: it never touches the statement, the rationale as
-- answered, or the verdict.
--
-- Append-only: a row is never updated or deleted while its tenet exists, and
-- each records the thread that wrote it, the run's principal, and when.
CREATE TABLE tenet_errata (
  id TEXT PRIMARY KEY,
  tenet_id TEXT NOT NULL REFERENCES tenets(id) ON DELETE CASCADE,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  thread_id TEXT NOT NULL REFERENCES threads(id),
  -- PrincipalRef JSON of the run that wrote it.
  author_principal_json TEXT NOT NULL,
  text TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE INDEX tenet_errata_by_tenet ON tenet_errata(tenet_id, created_at);
CREATE INDEX tenet_errata_by_project ON tenet_errata(project_id);
CREATE INDEX tenet_errata_by_thread ON tenet_errata(thread_id);
