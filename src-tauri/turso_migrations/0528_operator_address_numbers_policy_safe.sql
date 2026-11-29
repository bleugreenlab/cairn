-- lineage: private
-- cairn/7793: the operator message and operator request numbering triggers
-- take the shape the shared migration before this one gives the others: the
-- counter is created only when absent and bumped with a plain UPDATE, so a
-- writer's own conflict policy (an outer `INSERT OR IGNORE` overrides every
-- conflict clause in the triggers it fires) can never stop it moving. Both
-- numbers are UNIQUE here, so a stuck counter would have dropped the row
-- rather than duplicated its number; no row needs repair.

DROP TRIGGER operator_messages_number;
CREATE TRIGGER operator_messages_number AFTER INSERT ON operator_messages
WHEN NEW.number IS NULL
BEGIN
    INSERT INTO address_counters (kind, scope, last)
    SELECT 'operator_message', '', 0
     WHERE NOT EXISTS (SELECT 1 FROM address_counters
                        WHERE kind = 'operator_message' AND scope = '');
    UPDATE address_counters SET last = last + 1
     WHERE kind = 'operator_message' AND scope = '';
    UPDATE operator_messages
       SET number = (SELECT last FROM address_counters
                      WHERE kind = 'operator_message' AND scope = '')
     WHERE id = NEW.id;
END;

DROP TRIGGER requests_number;
CREATE TRIGGER requests_number AFTER INSERT ON requests
WHEN NEW.number IS NULL
BEGIN
    INSERT INTO address_counters (kind, scope, last)
    SELECT 'operator_request', '', 0
     WHERE NOT EXISTS (SELECT 1 FROM address_counters
                        WHERE kind = 'operator_request' AND scope = '');
    UPDATE address_counters SET last = last + 1
     WHERE kind = 'operator_request' AND scope = '';
    UPDATE requests
       SET number = (SELECT last FROM address_counters
                      WHERE kind = 'operator_request' AND scope = '')
     WHERE id = NEW.id;
END;
