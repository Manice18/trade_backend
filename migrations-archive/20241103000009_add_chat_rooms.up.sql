CREATE TABLE chat_rooms (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    stream_id UUID NOT NULL UNIQUE REFERENCES streams(id) ON DELETE CASCADE,
    ivs_room_arn VARCHAR(512) NOT NULL UNIQUE,
    ivs_room_id VARCHAR(255) NOT NULL UNIQUE,
    ivs_room_name VARCHAR(255) NOT NULL,
    message_review_handler_arn VARCHAR(512),
    logging_configuration_arn VARCHAR(512),
    maximum_message_length INTEGER DEFAULT 500,
    maximum_message_rate_per_second INTEGER DEFAULT 10,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_chat_rooms_stream ON chat_rooms(stream_id);
CREATE INDEX idx_chat_rooms_arn ON chat_rooms(ivs_room_arn);
CREATE INDEX idx_chat_rooms_id ON chat_rooms(ivs_room_id);

COMMENT ON TABLE chat_rooms IS 'Stores metadata for AWS IVS chat rooms associated with streams';
COMMENT ON COLUMN chat_rooms.ivs_room_arn IS 'AWS IVS Chat room ARN';
COMMENT ON COLUMN chat_rooms.ivs_room_id IS 'AWS IVS Chat room ID';
COMMENT ON COLUMN chat_rooms.message_review_handler_arn IS 'Optional Lambda ARN for message moderation';
COMMENT ON COLUMN chat_rooms.maximum_message_length IS 'Maximum length of chat messages (default 500 chars)';
COMMENT ON COLUMN chat_rooms.maximum_message_rate_per_second IS 'Rate limit for messages per user (default 10/sec)';

