-- lineage: private
-- Profile generation ends in a profile artifact the operator confirms instead
-- of an approval question asked before the trial. The approval binding goes;
-- in its place the generation records which rendered profile artifact (and
-- revision) shows which passed verification of which runnable surface, and
-- when the operator confirmed it.
ALTER TABLE inference_generations DROP COLUMN approval_prompt_id;
ALTER TABLE inference_generations DROP COLUMN approval_run_id;
ALTER TABLE inference_generations DROP COLUMN approval_revision;
ALTER TABLE inference_generations DROP COLUMN approved_surface;
ALTER TABLE inference_generations DROP COLUMN approval_surface_digest;

ALTER TABLE inference_generations ADD COLUMN profile_artifact_id TEXT;
ALTER TABLE inference_generations ADD COLUMN profile_revision INTEGER;
ALTER TABLE inference_generations ADD COLUMN profile_surface_digest TEXT;
ALTER TABLE inference_generations ADD COLUMN profile_verification_id TEXT;
ALTER TABLE inference_generations ADD COLUMN profile_confirmed_at INTEGER;
