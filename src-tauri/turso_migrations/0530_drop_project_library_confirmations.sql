-- lineage: private
-- Trust in a project's library definitions is one step: once the operator
-- trusts a project, every definition in its `.cairn/` takes effect as it
-- stands, with no second confirmation of the authority one carries. The table
-- that recorded those confirmations is dropped with every row in it; the
-- trust rows in `project_library_trust` are untouched, so a project trusted
-- before this keeps its trust and its definitions now all take effect.
DROP TABLE IF EXISTS project_library_confirmations;
