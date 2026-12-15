-- lineage: private
-- The appearance an operator-filed contribution was filed under: the desktop
-- operator or a signed-in owner, as the invoke resolved them. Display and
-- audit only; NULL for every run-filed and Cairn-filed contribution.
ALTER TABLE request_requesters ADD COLUMN filer_appearance_json TEXT;
