-- lineage: private
-- A write whose reply was lost keeps a readable outcome (cairn/8800). The
-- sender mints one callback id per call and the row that already records the
-- call carries it, so `cairn:~/writes/<callback_id>` finds the row whatever
-- key (provider tool-use id, transcript, or `cb:<callback_id>`) admitted it.
-- `descriptor` is the call's item list as compact `[target, mode]` pairs, so
-- an unsettled row can name the items it has not settled without the input.
-- Additive only: existing settled and pending rows keep their key, report and
-- digest, and read as having no alias.
ALTER TABLE write_replay_ledger ADD COLUMN callback_id TEXT;
ALTER TABLE write_replay_ledger ADD COLUMN descriptor TEXT;
CREATE INDEX idx_write_replay_ledger_callback ON write_replay_ledger(run_id, callback_id);
