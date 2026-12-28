-- lineage: private
-- Notices that linked to the retired recipe collection, and index work for a kind that no longer decodes.
DELETE FROM operator_upgrade_notices WHERE category = 'refused-recipes';
DELETE FROM search_outbox WHERE content_type = 'recipe';
