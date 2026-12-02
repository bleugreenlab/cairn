-- lineage: private
-- Attributed engine memory and served context for inference (cairn/7923).
--
-- `footprint_source` says what a load's settled footprint was read from:
-- 'engine_tree', the deployment's own engine processes, or 'gpu_reading', what
-- the machine's GPUs held. NULL is a row recorded before the source was, which
-- was always the GPU reading. On Apple silicon that reading was the driver's
-- machine-wide counter, which excludes MLX's memory, so an Apple profile's
-- need counts only an 'engine_tree' footprint, and the controller measures a
-- healthy deployment again on its own load row when what is there is not one.
-- No row is rewritten here.
ALTER TABLE inference_deployment_loads ADD COLUMN footprint_source TEXT;

-- A verification copies its load's footprint, and now its source with it.
ALTER TABLE inference_verifications ADD COLUMN footprint_source TEXT;

-- The longest context the endpoint itself reports (`/v1/models`
-- `max_model_len`), kept apart from `context_tokens`, the context the profile
-- configures and verification confirmed the endpoint enforces.
ALTER TABLE inference_verifications ADD COLUMN endpoint_max_tokens INTEGER;
