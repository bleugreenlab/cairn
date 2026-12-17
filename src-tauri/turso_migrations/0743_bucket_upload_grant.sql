-- lineage: private
-- rebuild-fk-off: none
-- The grant that authorized an upload lease (tenet 1551, cairn/9602). A
-- lease opened under a one-time operator approval spends that approval; its
-- commit is checked again with the holder's fresh facts, and this column is
-- how the commit recognises the approval it was opened under. NULL for a
-- lease the owner or a standing grant opened.
ALTER TABLE bucket_uploads ADD COLUMN authorized_grant_id TEXT;
