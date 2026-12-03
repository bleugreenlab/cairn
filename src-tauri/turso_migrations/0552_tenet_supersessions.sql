-- lineage: shared
-- A tenet may supersede several tenets (cairn/8032).
--
-- A replacement often ends more than one rule: a tenet removing a mechanism
-- retires the rule that set it and any rule that existed only to work around
-- it. `tenets.supersedes` held one number, so every other rule it ended stayed
-- `approved`. The relation moves to one row per superseded tenet, and the
-- column goes, so the relation has one home.
--
-- `tenet_id` is the successor. A row is honored only once the successor is
-- approved, exactly as the column was. That a tenet is superseded once is a
-- rule about approved successors, checked when one is approved, so two
-- proposals may name the same predecessor.
--
-- A row the proposal named takes effect with the successor's verdict and
-- records nothing more. A row the operator added to an already-approved
-- successor records who added it and when, because it changed a tenet's
-- status after any verdict was given.
CREATE TABLE tenet_supersessions (
  tenet_id TEXT NOT NULL REFERENCES tenets(id) ON DELETE CASCADE,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  superseded_number INTEGER NOT NULL,
  -- PrincipalRef JSON (Human or Machine) of the operator who added this row
  -- after the successor's approval; NULL when the proposal named it.
  added_by_json TEXT,
  added_at INTEGER,
  PRIMARY KEY (tenet_id, superseded_number),
  CHECK ((added_by_json IS NULL) = (added_at IS NULL))
);
CREATE INDEX tenet_supersessions_superseded
  ON tenet_supersessions(project_id, superseded_number);

INSERT INTO tenet_supersessions (tenet_id, project_id, superseded_number)
SELECT id, project_id, supersedes FROM tenets WHERE supersedes IS NOT NULL;

ALTER TABLE tenets DROP COLUMN supersedes;
