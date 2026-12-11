-- lineage: private
-- A project whose checkout is a GitHub fork records the repository it was
-- forked from and that repository's default branch (cairn/8585). Both are
-- written in the creating INSERT and never afterwards; NULL means the project
-- tracks no upstream, which is every existing project.
ALTER TABLE projects ADD COLUMN upstream_full_name TEXT;
ALTER TABLE projects ADD COLUMN upstream_default_branch TEXT;
