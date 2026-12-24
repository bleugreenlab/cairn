-- lineage: private
ALTER TABLE artifacts ADD COLUMN review_round INTEGER;

UPDATE artifacts AS verdict
SET review_round = (
    SELECT j.review_anchor_round FROM jobs j
    WHERE j.id = verdict.job_id
      AND j.review_anchor_head IS verdict.written_at_commit
      AND j.review_anchor_artifact_id IS verdict.reviewed_artifact_id
)
WHERE verdict.artifact_type = 'review-verdict'
  AND verdict.written_by_job_id = verdict.job_id
  AND verdict.id = (
    SELECT a.id FROM artifacts a
    WHERE a.job_id = verdict.job_id AND a.artifact_type = 'review-verdict'
      AND a.written_by_job_id = verdict.job_id
    ORDER BY a.version DESC LIMIT 1
  );
