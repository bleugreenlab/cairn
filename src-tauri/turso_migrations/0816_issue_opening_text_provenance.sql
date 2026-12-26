-- lineage: private
ALTER TABLE issues ADD COLUMN opening_text_is_operator INTEGER NOT NULL DEFAULT 0
    CHECK (opening_text_is_operator IN (0, 1));

ALTER TABLE prepared_ordinary_launches ADD COLUMN initial_input_is_operator INTEGER NOT NULL DEFAULT 0
    CHECK (initial_input_is_operator IN (0, 1));
