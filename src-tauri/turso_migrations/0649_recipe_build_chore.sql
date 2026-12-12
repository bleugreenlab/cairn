-- lineage: private
-- cairn/9027 (tenet 1526): from 2026-12-11 the planned pack recipe is named
-- `build` and the unplanned one `chore`; before that they were `planbuild` and
-- `build`. Every stored recipe id is relabelled into the one vocabulary, so no
-- id means both.
--
-- An execution is labelled by what it ran, not by the name it was filed
-- under: `build` when its snapshot has a planner node, `chore` otherwise. The
-- snapshot's graph is the record of what ran and is left as it is; only its
-- `recipe.id` and `recipe.name` labels change, so the snapshot agrees with its
-- row's `recipe_id` and surfaces that render the name read the new one.
-- A resolution follows its execution's new id. Rows with no execution to read
-- take the plain mapping (`planbuild` to `build`, `build` to `chore`), which
-- is not idempotent: the migration ledger is what applies this once.
--
-- `recipe_option_sets` keep their `candidates_hash`: Turso SQL has no sha256,
-- and the hash is only computed when a set is inserted, so the cost is that a
-- later set identical to a relabelled one is stored as a new row.
--
-- Untouched: `recipe_resolutions.overrides` (its `agents.build` keys name the
-- agent `build`), every `recipe_node_id`, every other recipe id, and prose.

-- Snapshot labels first, decided by the planner test on the old rows.
UPDATE executions
   SET snapshot = json_set(
           snapshot,
           '$.recipe.id',
           CASE WHEN EXISTS (
                    SELECT 1 FROM json_each(snapshot, '$.recipe.nodes') n
                     WHERE json_extract(n.value, '$.agentConfig.agentConfigId') = 'planner')
                THEN 'build' ELSE 'chore' END,
           '$.recipe.name',
           CASE WHEN EXISTS (
                    SELECT 1 FROM json_each(snapshot, '$.recipe.nodes') n
                     WHERE json_extract(n.value, '$.agentConfig.agentConfigId') = 'planner')
                THEN 'Build' ELSE 'Chore' END)
 WHERE lower(recipe_id) IN ('build', 'planbuild')
   AND json_valid(snapshot)
   AND json_type(snapshot, '$.recipe') = 'object';

-- The row's id from its relabelled snapshot; no snapshot records no planner.
UPDATE executions
   SET recipe_id = CASE
           WHEN json_valid(snapshot) AND json_type(snapshot, '$.recipe') = 'object'
           THEN json_extract(snapshot, '$.recipe.id')
           ELSE 'chore' END
 WHERE lower(recipe_id) IN ('build', 'planbuild');

UPDATE recipe_resolutions
   SET resolved_recipe = COALESCE(
           (SELECT e.recipe_id FROM executions e
             WHERE e.id = recipe_resolutions.execution_id
               AND e.recipe_id IN ('build', 'chore')),
           CASE lower(resolved_recipe) WHEN 'planbuild' THEN 'build' ELSE 'chore' END)
 WHERE lower(resolved_recipe) IN ('build', 'planbuild');

UPDATE recipe_resolutions
   SET chooser_recipe = CASE lower(chooser_recipe) WHEN 'planbuild' THEN 'build' ELSE 'chore' END
 WHERE lower(chooser_recipe) IN ('build', 'planbuild');

-- `recipe` is the merging execution's recipe, `filed_recipe` the filing one's.
UPDATE issue_criteria
   SET recipe = CASE lower(recipe) WHEN 'planbuild' THEN 'build' ELSE 'chore' END
 WHERE lower(recipe) IN ('build', 'planbuild');

UPDATE issue_criteria
   SET filed_recipe = CASE lower(filed_recipe) WHEN 'planbuild' THEN 'build' ELSE 'chore' END
 WHERE lower(filed_recipe) IN ('build', 'planbuild');

-- (recipe_id, group_key, scope_key) is unique, so the old `build` keys move out
-- before `planbuild` takes the name. A row whose destination key is already
-- held is retired as `retired:<old id>`: no recipe id contains `:`, so no
-- recipe's accumulator ever reads it, the old unplanned state never reaches
-- the new planned `build`, and the row stays for inspection rather than being
-- dropped. The old `build` rows are all moved or retired before `planbuild`
-- moves, so every `build` key it could meet is free.
UPDATE trigger_accumulator_state
   SET recipe_id = 'chore'
 WHERE lower(recipe_id) = 'build'
   AND NOT EXISTS (SELECT 1 FROM trigger_accumulator_state t
                    WHERE t.recipe_id = 'chore'
                      AND t.group_key = trigger_accumulator_state.group_key
                      AND t.scope_key = trigger_accumulator_state.scope_key);

UPDATE trigger_accumulator_state
   SET recipe_id = 'retired:' || recipe_id
 WHERE lower(recipe_id) = 'build';

UPDATE trigger_accumulator_state
   SET recipe_id = 'build'
 WHERE lower(recipe_id) = 'planbuild'
   AND NOT EXISTS (SELECT 1 FROM trigger_accumulator_state t
                    WHERE t.recipe_id = 'build'
                      AND t.group_key = trigger_accumulator_state.group_key
                      AND t.scope_key = trigger_accumulator_state.scope_key);

UPDATE trigger_accumulator_state
   SET recipe_id = 'retired:' || recipe_id
 WHERE lower(recipe_id) = 'planbuild';

-- An option set is a list of recipe definitions, so its entries take the plain
-- mapping, names included, and stay sorted by id as they were stored.
UPDATE recipe_option_sets
   SET candidates = (
           SELECT json_group_array(json(entry))
             FROM (SELECT CASE lower(json_extract(c.value, '$.id'))
                            WHEN 'planbuild' THEN json_set(c.value, '$.id', 'build', '$.name', 'Build')
                            WHEN 'build' THEN json_set(c.value, '$.id', 'chore', '$.name', 'Chore')
                            ELSE c.value END AS entry,
                          CASE lower(json_extract(c.value, '$.id'))
                            WHEN 'planbuild' THEN 'build'
                            WHEN 'build' THEN 'chore'
                            ELSE json_extract(c.value, '$.id') END AS sort_id
                     FROM json_each(recipe_option_sets.candidates) c
                    ORDER BY sort_id))
 WHERE json_valid(candidates)
   AND EXISTS (SELECT 1 FROM json_each(candidates) c
                WHERE lower(json_extract(c.value, '$.id')) IN ('build', 'planbuild'));
