-- lineage: private
-- cairn/9058: closing an issue as a duplicate of another is a recorded fact, and
-- the receipt a filing gets names the earlier issues that look like the same
-- work, recorded with what it showed. `docs/search.md`, "The filing receipt",
-- is the design.
--
-- `issue_duplicate_resolutions` holds one row per resolution of an issue that
-- closed it as a duplicate, written by the transaction that crosses into
-- `closed`. `resolution_generation` is the issue's at that resolution: a
-- reopen bumps the issue's generation, so an earlier row stays as history and
-- the current fact is the row at the issue's current generation while it is
-- closed. Both ends are issue ids, never addresses, so neither can come to
-- name a different issue; either issue's deletion takes the row with it. The
-- two issues share a project, which the writing transaction checks.
CREATE TABLE issue_duplicate_resolutions (
 issue_id TEXT NOT NULL REFERENCES issues(id) ON DELETE CASCADE,
 resolution_generation INTEGER NOT NULL,
 owner_issue_id TEXT NOT NULL REFERENCES issues(id) ON DELETE CASCADE,
 -- Unix seconds, as the issue's own `closed_at`.
 recorded_at INTEGER NOT NULL,
 PRIMARY KEY (issue_id, resolution_generation),
 CHECK (issue_id <> owner_issue_id)
);
CREATE INDEX idx_issue_duplicate_resolutions_owner
    ON issue_duplicate_resolutions(owner_issue_id);

-- One row per filing the receipt looked up: what came of it and how long it
-- took. `shown` named candidates (in `issue_filing_candidates`), `empty` found
-- nothing clearing the gate, `unavailable` did not finish (`detail` says why:
-- failed, timeout, or saturated). `gate` names the gate that decided, so live
-- precision can be read per gate as it is tuned. Install-local telemetry,
-- never exported, and evicted 180 days after `replied_at`
-- (`Eviction::FilingLookups`), its candidates with it.
CREATE TABLE issue_filing_lookups (
 issue_id TEXT PRIMARY KEY REFERENCES issues(id) ON DELETE CASCADE,
 outcome TEXT NOT NULL CHECK (outcome IN ('shown', 'empty', 'unavailable')),
 detail TEXT,
 gate TEXT NOT NULL,
 elapsed_ms INTEGER NOT NULL,
 -- Unix seconds.
 replied_at INTEGER NOT NULL
);
CREATE INDEX idx_issue_filing_lookups_replied ON issue_filing_lookups(replied_at);

-- The issues a `shown` receipt named, in the order it named them. A candidate
-- is an issue id with no foreign key: the record of what a filer was shown
-- stays true when the candidate is later deleted.
CREATE TABLE issue_filing_candidates (
 issue_id TEXT NOT NULL REFERENCES issue_filing_lookups(issue_id) ON DELETE CASCADE,
 rank INTEGER NOT NULL CHECK (rank >= 1),
 candidate_issue_id TEXT NOT NULL,
 PRIMARY KEY (issue_id, rank)
);
