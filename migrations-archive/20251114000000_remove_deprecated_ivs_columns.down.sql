-- Restore deprecated IVS columns to streams table (rollback)
-- Note: This rollback re-adds the columns but they will be NULL/empty
-- Data is now maintained in user_channels table

ALTER TABLE streams ADD COLUMN ivs_channel_arn VARCHAR(255);
ALTER TABLE streams ADD COLUMN ivs_stream_key VARCHAR(255);
ALTER TABLE streams ADD COLUMN ivs_playback_url VARCHAR(500);

-- Remove table comment
COMMENT ON TABLE streams IS NULL;
