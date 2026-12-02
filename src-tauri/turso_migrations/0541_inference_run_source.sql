-- lineage: private
-- The build a run of a model was started with (cairn/7919): a Hugging Face
-- repository whose weights the run is narrowed to, or NULL when Cairn chooses.
-- Stored so a retry of a failed run runs the same build, whatever the page
-- shows by then.
ALTER TABLE inference_runs ADD COLUMN source TEXT;
