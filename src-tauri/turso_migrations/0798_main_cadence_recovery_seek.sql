-- lineage: private
CREATE INDEX idx_check_observations_main_recovery
    ON check_result_observations(project_id, check_name, verdict_platform, ran_at DESC,
                                 (verdict = 'passed') ASC, id DESC)
    WHERE cadence = 'main';

CREATE INDEX idx_main_incident_sources_lane_pending
    ON main_incident_sources(project_id, check_name, platform)
    WHERE processed_at IS NULL;

CREATE INDEX idx_main_incident_sources_rowless_failure
    ON main_incident_sources(project_id, check_name, platform, created_at DESC)
    WHERE observation_id IS NULL AND cause_class = 'no-verdict';
