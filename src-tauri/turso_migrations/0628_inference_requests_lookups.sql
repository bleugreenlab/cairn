-- lineage: private
-- cairn/8909: placement reads `inference_requests` by index instead of
-- loading the table. Every model call makes a request and an answered one is
-- kept a week as demand history, so the table holds a week of calls (about
-- 900 an hour). Each index serves one family of reads in fleet::models::store:
--
-- requester: a run's or a trial's own requests, the newest first.
-- deployment, state, state_at: when each deployment last answered a request
--   (its idle clock and served-API last use), one seek per deployment, and
--   stepping from one distinct deployment to the next.
-- deployment, created_at: whether anyone else asked for a deployment since a
--   given time (a trial engine's sweep).
CREATE INDEX IF NOT EXISTS idx_inference_requests_requester
    ON inference_requests (requester);
CREATE INDEX IF NOT EXISTS idx_inference_requests_answered
    ON inference_requests (deployment, state, state_at);
CREATE INDEX IF NOT EXISTS idx_inference_requests_asked
    ON inference_requests (deployment, created_at);
