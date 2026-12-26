-- lineage: private
ALTER TABLE suite_memory_evidence ADD COLUMN lower_compile_buckets_json TEXT;

UPDATE suite_memory_evidence
SET lower_from_nothing = 0,
    lower_process_peak_bytes = NULL,
    lower_process_peak_name = NULL,
    lower_tree_committed_at_unix_ms = NULL,
    lower_compiled = 0,
    lower_since_unix_ms = NULL
WHERE CASE WHEN instr(suite_key, '/') = 0 THEN suite_key
           ELSE substr(suite_key, instr(suite_key, '/') + 1)
      END IN ('class:cargoClippy', 'class:cargoTest');
