-- lineage: private
-- `call_repairs` names what was wrong with a call whose JSON arrived inside a
-- string: comma-separated `kind:field` codes from `cairn_common::call_shape`.
-- NULL means nothing was wrong, or the row was written before this column.
ALTER TABLE tool_invocations ADD COLUMN call_repairs TEXT;
