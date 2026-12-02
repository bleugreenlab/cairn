-- lineage: private
-- Only attributed engine peaks are load evidence; legacy rows stay unmeasured.
ALTER TABLE inference_deployment_loads ADD COLUMN peak_json TEXT;
