-- lineage: private
CREATE TABLE check_request_payloads (
    request_id TEXT NOT NULL REFERENCES check_requests(id) ON DELETE CASCADE,
    slot TEXT NOT NULL CHECK(slot IN ('context','outcome','returned','recorded','local_observation',
                                     'fold','final_recording','terminal','delivery_refused')),
    payload_json TEXT NOT NULL,
    PRIMARY KEY (request_id, slot)
);
