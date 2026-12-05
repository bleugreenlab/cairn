-- lineage: private
-- Approval wording does not carry the surface digest. Bind it privately to
-- the current prompt; legacy prompts without a binding must be asked afresh.
ALTER TABLE inference_generations ADD COLUMN approval_surface_digest TEXT;
