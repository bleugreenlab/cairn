-- lineage: private
-- cairn/8612: a failed tool call keeps what its failure said, so the refusals
-- agents hit can be counted. `error_excerpt` is the first 300 characters of
-- the failure's own message (for a batch write or run reply, its first
-- failing item's); `error_shape` is that excerpt with its particulars
-- normalised away (`cairn-analytics` `tool_failure::error_shape`). Both are
-- NULL for a call that succeeded, and written by the same update that sets
-- `is_error`.
--
-- `tool_error_text_backfilled_at` marks the one-time startup pass that
-- records them for the last 30 days' failed calls still in hot events.
ALTER TABLE tool_invocations ADD COLUMN error_excerpt TEXT;
ALTER TABLE tool_invocations ADD COLUMN error_shape TEXT;
ALTER TABLE analytics_rollup_backfill_state ADD COLUMN tool_error_text_backfilled_at INTEGER;
