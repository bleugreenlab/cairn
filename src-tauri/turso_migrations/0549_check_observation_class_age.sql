-- lineage: private
-- How long before a lane its command class last completed in the cell it ran
-- in (`CellOrigin.class_age_ms`): the fact the executor chose the cell on. NULL
-- when the class had never completed there, the executor did not say, or the
-- lane ran before the executor recorded it. `cell_origin_distance_*` measure
-- from that same completion's commit.
ALTER TABLE check_result_observations ADD COLUMN cell_class_age_ms INTEGER;
