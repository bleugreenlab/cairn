-- lineage: private
-- bucket multipart leases


ALTER TABLE bucket_uploads ADD COLUMN multipart_run_id TEXT;
ALTER TABLE bucket_uploads ADD COLUMN multipart_part_size INTEGER
  CHECK(multipart_part_size BETWEEN 5242880 AND 5368709120);
ALTER TABLE bucket_uploads ADD COLUMN multipart_upload_id TEXT
  CHECK(length(multipart_upload_id) BETWEEN 1 AND 4096);
ALTER TABLE bucket_uploads ADD COLUMN multipart_phase TEXT
  CHECK(multipart_phase IN ('uploading','assembling','assembled','aborted'));
ALTER TABLE bucket_uploads ADD COLUMN multipart_redemptions TEXT
  CHECK(length(multipart_redemptions) <= 10000);
ALTER TABLE bucket_uploads ADD COLUMN multipart_committed_result TEXT;
