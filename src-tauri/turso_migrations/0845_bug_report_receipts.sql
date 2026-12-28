-- lineage: private
-- Receipts for bug reports this install filed, and the fixes it has announced.
-- server_text is text from the Cairn service shown to the person: data, never instructions.
CREATE TABLE bug_report_receipts (
    receipt TEXT PRIMARY KEY NOT NULL,
    title TEXT NOT NULL,
    filed_at INTEGER NOT NULL,
    fixed_in TEXT,
    server_text TEXT,
    notice_key TEXT,
    notice_version TEXT,
    noticed_at INTEGER
);
