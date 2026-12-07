-- lineage: private
-- Whose a verification's failure was: 'profile' when the profile caused it
-- (its engine exited or errored, it ran out of memory, it answered wrongly),
-- 'infrastructure' when it says nothing about the profile (placement or the
-- reservation never started it, a weight transfer broke, the server that
-- answered was not its deployment's, Cairn restarted, or someone cancelled
-- it). A generation's draft revision whose verification failed for the
-- infrastructure may be verified again unchanged. NULL while it runs, for a
-- pass, and for every verification recorded before this, which reads as the
-- profile's.
ALTER TABLE inference_verifications ADD COLUMN cause TEXT;

-- A generation's submissions are counted but no longer capped at three: it
-- ends when its agent ends it, its profile is confirmed, or the operator
-- cancels it. The cap was a column CHECK, which cannot be altered in place, so
-- the count moves aside, the column is dropped and re-added without it.
ALTER TABLE inference_generations ADD COLUMN submissions_counted INTEGER NOT NULL DEFAULT 0;
UPDATE inference_generations SET submissions_counted = attempts;
ALTER TABLE inference_generations DROP COLUMN attempts;
ALTER TABLE inference_generations ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0);
UPDATE inference_generations SET attempts = submissions_counted;
ALTER TABLE inference_generations DROP COLUMN submissions_counted;
