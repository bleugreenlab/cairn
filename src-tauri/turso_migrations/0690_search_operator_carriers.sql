-- lineage: private
-- The delivery ledger can change after a carrier leaves the hot table. Carry
-- its run coordinate in the outbox so a withdrawal can reproject a packed row.
CREATE TRIGGER reproject_operator_delivery_insert AFTER INSERT ON operator_deliveries
BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'authored_event', json_array(NEW.run_id, NEW.event_id),
            'event', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER reproject_operator_delivery_delete AFTER DELETE ON operator_deliveries
BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'authored_event', json_array(OLD.run_id, OLD.event_id),
            'event', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER reproject_operator_delivery_move
AFTER UPDATE OF event_id, run_id, session_id, turn_id, item_ordinal ON operator_deliveries
WHEN OLD.event_id IS NOT NEW.event_id OR OLD.run_id IS NOT NEW.run_id
  OR OLD.session_id IS NOT NEW.session_id OR OLD.turn_id IS NOT NEW.turn_id
  OR OLD.item_ordinal IS NOT NEW.item_ordinal
BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'authored_event', json_array(OLD.run_id, OLD.event_id),
            'event', 'upsert', 'pending', unixepoch()),
           (lower(hex(randomblob(16))), 'authored_event', json_array(NEW.run_id, NEW.event_id),
            'event', 'upsert', 'pending', unixepoch());
END;

-- A correction can remove content or change the identity/type of a carrier.
-- Unlike the ordinary body trigger, this must invalidate on the old side too.
CREATE TRIGGER search_operator_carrier_change
AFTER UPDATE OF data, run_id, session_id, turn_id, parent_tool_use_id, event_type, sequence ON events
WHEN (OLD.data IS NOT NEW.data OR OLD.run_id IS NOT NEW.run_id
      OR OLD.session_id IS NOT NEW.session_id OR OLD.turn_id IS NOT NEW.turn_id
      OR OLD.parent_tool_use_id IS NOT NEW.parent_tool_use_id OR OLD.event_type IS NOT NEW.event_type
      OR OLD.sequence IS NOT NEW.sequence)
 AND EXISTS (SELECT 1 FROM operator_deliveries WHERE event_id = OLD.id)
BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'authored_event', json_array(NEW.run_id, NEW.id),
            'event', 'upsert', 'pending', unixepoch());
END;
