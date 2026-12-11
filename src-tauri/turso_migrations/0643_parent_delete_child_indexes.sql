-- lineage: private

CREATE INDEX idx_discord_surface_parent_surface_id ON discord_surface(parent_surface_id);
CREATE INDEX idx_sessions_replaced_by_id ON sessions(replaced_by_id);
CREATE INDEX idx_threads_parent_thread_id ON threads(parent_thread_id);
CREATE INDEX idx_turns_predecessor_id ON turns(predecessor_id);
