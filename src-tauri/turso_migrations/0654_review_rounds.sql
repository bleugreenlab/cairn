-- lineage: private
-- cairn/9070: a recipe agent node with a `rounds` bound (the `build` recipe's
-- reviewer) stops after that many rounds and hands off to the issue's filer,
-- whose message starts one more. The state lives on the node's job and moves
-- only in `execution::review_rounds`, inside the transaction that writes the
-- direct message that moves it.
--
-- `rounds_run` is the rounds started (NULL is the first only);
-- `rounds_allowed` is how many may start before the node stops (NULL is the
-- node's bound); `rounds_granted` counts the filer's requests for one more;
-- `rounds_stopped_at` is set while review is stopped, by the bound or by the
-- node's hand-off. All are NULL or 0 for every other job.
ALTER TABLE jobs ADD COLUMN rounds_run INTEGER;
ALTER TABLE jobs ADD COLUMN rounds_allowed INTEGER;
ALTER TABLE jobs ADD COLUMN rounds_granted INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN rounds_stopped_at INTEGER;
