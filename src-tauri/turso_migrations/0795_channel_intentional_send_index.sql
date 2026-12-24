-- lineage: private

CREATE INDEX idx_channel_outbound_intentional_sent
    ON channel_outbound(channel, sent_at)
    WHERE kind IN ('operator','message') AND sent_at IS NOT NULL;
