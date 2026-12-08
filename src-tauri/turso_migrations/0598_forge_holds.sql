-- lineage: private
-- cairn/8618: what a pull request owes GitHub while GitHub cannot be reached.
--
-- A create-pr version written while GitHub was unreachable is stored, and its
-- publication held here. `prose_hold_state` moves:
--   held -> publishing   a settlement pass claims it (compare-and-set writing
--                        a fresh prose_hold_claim token and
--                        prose_hold_claimed_at; a stale claim is reclaimable,
--                        and every later write of a claimant is fenced on its
--                        token, so a reclaimed one changes nothing)
--   publishing -> held   the attempt could not finish
--   held|publishing -> NULL      the version (or a newer one) reached GitHub
--   held|publishing -> mooting   the pull request resolved first (the trigger
--                                below, or the settlement's own read)
--   mooting -> moot      the writer and the reviewing parent were told
-- `held_publications` cannot carry it: its rows are branch deltas that every
-- commit barrier drains as commits and that block a merge, and its paths are
-- this machine's. One slot per pull request suffices, because only the
-- newest version is ever published.
ALTER TABLE merge_requests ADD COLUMN prose_hold_state TEXT;
ALTER TABLE merge_requests ADD COLUMN prose_hold_artifact_id TEXT;
ALTER TABLE merge_requests ADD COLUMN prose_hold_since INTEGER;
ALTER TABLE merge_requests ADD COLUMN prose_hold_reason TEXT;
ALTER TABLE merge_requests ADD COLUMN prose_hold_claimed_at INTEGER;
ALTER TABLE merge_requests ADD COLUMN prose_hold_claim TEXT;
-- Nodes whose merge, publish or refresh of this pull request was refused
-- because GitHub could not be reached, each told once when GitHub next answers:
-- a JSON array of {"job": id, "since_ms": unix_ms}.
ALTER TABLE merge_requests ADD COLUMN forge_waiters TEXT;

-- Whatever records the pull request merged or closed (Cairn's own merge or
-- close, or an observation of GitHub) ends its held publication in the same
-- statement, so a settlement can never publish over it.
CREATE TRIGGER merge_requests_prose_hold_resolved AFTER UPDATE ON merge_requests
WHEN NEW.prose_hold_state IN ('held', 'publishing')
 AND (NEW.status IN ('merged', 'closed')
      OR lower(COALESCE(NEW.github_state, '')) IN ('merged', 'closed'))
BEGIN
  UPDATE merge_requests
     SET prose_hold_state = 'mooting',
         prose_hold_claimed_at = NULL,
         prose_hold_claim = NULL,
         prose_hold_reason = 'PR #' || COALESCE(NEW.github_pr_number, '?')
           || CASE WHEN NEW.status = 'merged'
                     OR lower(COALESCE(NEW.github_state, '')) = 'merged'
                   THEN ' merged' ELSE ' closed without merging' END
           || ' before the version saved while GitHub could not be reached was published'
   WHERE id = NEW.id;
END;
