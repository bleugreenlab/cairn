-- lineage: private
-- The settlement a handed-off wave's reviewers are told, kept on the attempt the
-- first time it is routed: its identity, verdict, tally and rendered lanes, as
-- JSON. Every later review evaluation routes this record instead of re-reading
-- the live checks projection, which a rebuild or a carried head changes.
ALTER TABLE turn_end_check_attempts ADD COLUMN handoff_notice_json TEXT;
