-- lineage: private
-- Retire vestigial per-team Turso sync, multi-DB project routing, cloud pack
-- catalog, and Postgres team-ordinary admission authority tables. Cairn now
-- operates on a single authoritative database.
DROP TABLE IF EXISTS pack_catalog_references;
DROP TABLE IF EXISTS pack_catalog_backfill_attempts;
DROP TABLE IF EXISTS pack_catalog;
DROP TABLE IF EXISTS team_ordinary_admission_authority;
DROP TABLE IF EXISTS project_routes;
DROP TABLE IF EXISTS teams;
