-- lineage: private
-- The verdict its batch settled with, beside the text a resolving run-batch wait
-- answers with. NULL means the call was answered while its batch still ran, so a
-- replay of the row settles nothing.
ALTER TABLE agent_waits ADD COLUMN resolution_verdict TEXT;
-- A row already resolving kept only its text, so it takes the verdict that text
-- opens with. The excluded answers were given while the batch still ran. The text
-- also carries command output, so each is matched as the whole record it is and
-- never by words the output could print.
UPDATE agent_waits SET resolution_verdict = CASE
    WHEN resolution_json GLOB 'This run could not execute*' THEN 'it could not execute'
    WHEN resolution_json GLOB 'This run''s commands ran but their changes could not be published*' THEN 'its commands ran but their changes could not be published'
    WHEN resolution_json GLOB 'This run''s outcome is unknown*' THEN 'its outcome is unknown'
    WHEN resolution_json GLOB 'Run cancelled*' THEN 'it was cancelled'
    ELSE 'finished' END
WHERE state = 'resolving' AND kind = 'run_batch' AND resolution_json IS NOT NULL
  AND COALESCE(CASE WHEN json_valid(resolution_json)
      THEN json_extract(resolution_json, '$.outcome') END, '')
      NOT IN ('detached_for_message', 'abandoned')
  AND resolution_json NOT GLOB 'Cairn restarted while this batch was running, and * minutes since. Nothing was cancelled: *That handle reads its whole lifecycle.';
