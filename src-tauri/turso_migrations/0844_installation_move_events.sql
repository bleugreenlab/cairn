-- lineage: private
-- The journal of moving this installation to another machine and back. Each row
-- carries the principal and the appearance the act was attributed to, as typed
-- JSON its storage module validates on write and on read. A home with a release
-- that no later lift of the same move answers does not start, even if its
-- state/move.json is gone.
-- detail_json is non-secret: fingerprints, epochs, reasons. Append-only.
CREATE TABLE installation_move_events (
 id TEXT PRIMARY KEY,
 move_id TEXT NOT NULL,
 act TEXT NOT NULL,
 principal_json TEXT NOT NULL,
 appearance_json TEXT NOT NULL,
 detail_json TEXT NOT NULL,
 at INTEGER NOT NULL
);
CREATE TRIGGER installation_move_events_no_update BEFORE UPDATE ON installation_move_events
 BEGIN SELECT RAISE(ABORT,'the installation move journal is append-only'); END;
CREATE TRIGGER installation_move_events_no_delete BEFORE DELETE ON installation_move_events
 BEGIN SELECT RAISE(ABORT,'the installation move journal is append-only'); END;
