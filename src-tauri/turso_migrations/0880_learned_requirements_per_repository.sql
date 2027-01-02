-- lineage: private
-- cairn/11659: a project can need several repositories, and each is measured,
-- retired and forgotten on its own, so the repository joins the key. The empty
-- string stands for a failure that named no repository.
CREATE TABLE project_learned_requirements_by_repository (
    project_id TEXT NOT NULL,
    requirement TEXT NOT NULL,
    evidence_repository TEXT NOT NULL DEFAULT '',
    executor_id TEXT NOT NULL,
    observation_id TEXT NOT NULL,
    first_learned_at_ms INTEGER NOT NULL,
    last_seen_at_ms INTEGER NOT NULL,
    PRIMARY KEY (project_id, requirement, evidence_repository)
);

INSERT INTO project_learned_requirements_by_repository
    (project_id, requirement, evidence_repository, executor_id, observation_id,
     first_learned_at_ms, last_seen_at_ms)
SELECT project_id, requirement, COALESCE(evidence_repository, ''), executor_id,
       observation_id, first_learned_at_ms, last_seen_at_ms
  FROM project_learned_requirements;

DROP TABLE project_learned_requirements;

ALTER TABLE project_learned_requirements_by_repository
    RENAME TO project_learned_requirements;
