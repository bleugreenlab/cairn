-- lineage: private
CREATE TABLE workspace_export_audit (
    id TEXT PRIMARY KEY NOT NULL,
    principal_json TEXT NOT NULL,
    appearance_json TEXT NOT NULL,
    destination TEXT NOT NULL,
    sqlite INTEGER NOT NULL CHECK (sqlite IN (0, 1)),
    readable INTEGER NOT NULL CHECK (readable IN (0, 1)),
    started_at_ms INTEGER NOT NULL,
    outcome TEXT CHECK (outcome IN ('success', 'no_formats', 'invalid_destination', 'destination_changed',
        'inventory_unavailable', 'capture', 'unsupported_schema', 'scrub', 'write', 'verify', 'publish')),
    settled_at_ms INTEGER,
    CHECK ((outcome IS NULL) = (settled_at_ms IS NULL))
);
