-- lineage: private
ALTER TABLE merge_queue_entries ADD COLUMN precondition TEXT;
ALTER TABLE merge_queue_entries ADD COLUMN precondition_base_sha TEXT;
