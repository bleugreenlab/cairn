-- lineage: private
-- One installed edit recorded an abandoned suffix that names its run's opening
-- session boundary. That boundary was inserted before the run's seed and the
-- edited message, so it holds the run's first sequence and sits before the
-- edit's cut: it is retained context, as is the seed. The suffix stamped it as
-- after the cut because the boundary's created_at is a later clock read than
-- the seed's. A suffix holding a row before its context boundary is refused by
-- the windowed transcript reader, so the suffix is narrowed to the cut alone.
--
-- Installed metadata is immutable by trigger; it is lifted for this one guarded
-- row and restored exactly as 0608 defines it. On any other store the WHERE
-- matches nothing.
DROP TRIGGER message_replacements_immutable_terminal_metadata;

UPDATE message_replacements
   SET abandoned_event_ids = '["f60b06d8-1a92-4935-bd30-d7a1990f2811"]'
 WHERE id = 'aadb8909-f0bb-4319-86a1-3125f58f0e64'
   AND abandoned_event_ids = '["f60b06d8-1a92-4935-bd30-d7a1990f2811","5682dcf0-b018-493f-8adc-54bfd090ea8a"]';

CREATE TRIGGER message_replacements_immutable_terminal_metadata
BEFORE UPDATE ON message_replacements
WHEN OLD.stage != 'reserved' AND (
     NEW.abandoned_event_ids IS NOT OLD.abandoned_event_ids
  OR NEW.effects_notice IS NOT OLD.effects_notice
  OR NEW.continuation IS NOT OLD.continuation
  OR NEW.provider_continuation_unsafe IS NOT OLD.provider_continuation_unsafe
  OR NEW.failure_code IS NOT OLD.failure_code
  OR NEW.new_session_id IS NOT OLD.new_session_id
  OR NEW.new_turn_id IS NOT OLD.new_turn_id
  OR NEW.new_run_id IS NOT OLD.new_run_id
  OR NEW.replacement_event_id IS NOT OLD.replacement_event_id
  OR NEW.installed_revision IS NOT OLD.installed_revision
  OR NEW.context_cut_event_id IS NOT OLD.context_cut_event_id
  OR NEW.context_cut_item_ordinal IS NOT OLD.context_cut_item_ordinal)
BEGIN
    SELECT RAISE(ABORT, 'replacement terminal metadata is immutable');
END;
