-- lineage: private
-- cairn/7922: a start's time split into weight download, other preparation and
-- engine load, as its head clocked the events the rendered start prints
-- (`timing_json`, a StartTiming; NULL for a load that was not split, every load
-- recorded before this included). Only a load's engine load is what a reload
-- costs, so the windows a pool derives from load times read that figure alone
-- and the cold mark, which recognised only container image pulls, goes. A
-- starting deployment keeps its latest progress (`progress_json`, a
-- StartProgress of the start its row holds), and a verification keeps the
-- timing of the load it measured.
ALTER TABLE inference_deployment_loads ADD COLUMN timing_json TEXT;
ALTER TABLE inference_deployment_loads DROP COLUMN cold;
ALTER TABLE inference_deployment_state ADD COLUMN progress_json TEXT;
ALTER TABLE inference_verifications ADD COLUMN timing_json TEXT;
