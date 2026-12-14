INSERT INTO workspaces (id, name, created_at, updated_at)
    VALUES ('live_w', 'Live namespace', 1, 1);
INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
    VALUES ('live_p', 'live_w', 'Live namespace', 'live_ns', '/tmp/live-namespace-fixture', 1, 1);
INSERT INTO threads (id, project_id, name, created_at, updated_at)
    VALUES ('live_t', 'live_p', 'live-namespace', 1, 1);
INSERT INTO thread_journal (thread_id, id, kind, note)
    VALUES ('live_t', 1, 'decision', 'shared journal record');
INSERT INTO thread_objects (n, thread_id, kind, name, of_table) VALUES
    (1, 'live_t', 'table', 'Notes', NULL),
    (2, 'live_t', 'index', 'NotesByBody', 1),
    (3, 'live_t', 'view', 'ReadableNotes', NULL),
    (4, 'live_t', 'trigger', 'DecorateNotes', 1);
CREATE TABLE thread_obj_1 (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
INSERT INTO thread_obj_1 VALUES (7, 'original');
CREATE UNIQUE INDEX thread_obj_2 ON thread_obj_1 (body);
CREATE VIEW thread_obj_3 AS SELECT id, body FROM thread_obj_1;
CREATE TRIGGER thread_obj_4 AFTER INSERT ON thread_obj_1 BEGIN
    UPDATE thread_obj_1 SET body = NEW.body || '!' WHERE id = NEW.id;
END;
