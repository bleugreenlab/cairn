-- The cap's refusal names the retirement that needs no clock. A row append
-- past the cap retires the oldest line the operator has read before this
-- trigger runs (the insert path reads his cursor, which lives in the main
-- database where a trigger cannot see it), so this refusal is what SQL
-- inserts meet, and what a row append meets only when it has already said
-- why. Recreated rather than altered: SQLite has no ALTER TRIGGER.
DROP TRIGGER IF EXISTS _cairn_headlines_cap;
CREATE TRIGGER _cairn_headlines_cap BEFORE INSERT ON headlines
  WHEN (SELECT count(*) FROM headlines WHERE until > strftime('%Y-%m-%dT%H:%M:%SZ','now')) >= 10
  BEGIN SELECT RAISE(ABORT, '10 headlines are live: retire one with patch cairn:~/db/headlines/<id> {retire:true} before adding, or append to cairn:~/db/headlines, which retires the oldest line the operator has read'); END;
