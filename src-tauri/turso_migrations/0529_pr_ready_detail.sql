-- lineage: shared
-- cairn/7794: a PR entry's detail is the whole `PrDetail` its live writer
-- (`stored_status::notifications::pr_row_opened`) stores: title, merge
-- method, checks verdict, mergeability and output name, in that key order, so
-- the JSON text equals what the writer would write. 0519's backfill stored
-- only the output name, and a PR row reaches the rest only when the PR is next
-- refreshed. Each row is rewritten from its merge request; the output name
-- kept is the row's own, which the artifact writer keeps current. A row
-- already equal to its rewrite is left alone, so a second run changes nothing.
UPDATE operator_notifications
   SET detail_json = (
       SELECT json_object(
                  'title', mr.title,
                  'merge_method', mr.merge_method,
                  'checks_status', mr.checks_status,
                  'mergeable', mr.github_mergeable,
                  'output_name', json_extract(operator_notifications.detail_json, '$.output_name'))
         FROM merge_requests mr WHERE mr.id = operator_notifications.source_id)
 WHERE kind = 'pr_ready'
   AND EXISTS (SELECT 1 FROM merge_requests mr WHERE mr.id = operator_notifications.source_id)
   AND detail_json IS NOT (
       SELECT json_object(
                  'title', mr.title,
                  'merge_method', mr.merge_method,
                  'checks_status', mr.checks_status,
                  'mergeable', mr.github_mergeable,
                  'output_name', json_extract(operator_notifications.detail_json, '$.output_name'))
         FROM merge_requests mr WHERE mr.id = operator_notifications.source_id);
