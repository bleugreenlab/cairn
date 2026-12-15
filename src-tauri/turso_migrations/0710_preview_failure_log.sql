-- lineage: private

ALTER TABLE previews ADD COLUMN failure_log TEXT;

-- Normalize line endings before splitting so the summary is always one line.
UPDATE previews
SET failure = replace(replace(failure, char(13) || char(10), char(10)), char(13), char(10))
WHERE instr(failure, char(13)) > 0;

-- Unwrap the old executor envelope when present, and retain bounded plain
-- output for other failures, including invalid or truncated envelopes.
WITH split AS (
    SELECT id, substr(failure, instr(failure, char(10)) + 1) AS rest
    FROM previews
    WHERE instr(failure, char(10)) > 0
), decoded AS (
    SELECT id, rest,
           CASE WHEN substr(rest, 1, 10) = '[{"header"' AND json_valid(rest)
                THEN rest END AS envelope
    FROM split
)
UPDATE previews
SET failure_log = (
    SELECT json_array(json_object(
        'header', coalesce(json_extract(envelope, '$[0].header'), 'output'),
        'body', substr(coalesce(json_extract(envelope, '$[0].body'), rest), -16384)
    ))
    FROM decoded WHERE decoded.id = previews.id
),
failure = substr(failure, 1, instr(failure, char(10)) - 1)
WHERE instr(failure, char(10)) > 0;

UPDATE previews
SET failure = substr(failure, 1, 399) || '…'
WHERE length(failure) > 400;
