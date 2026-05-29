-- Remove IVS/streaming-era tables and columns no longer used by trade_backend.

ALTER TABLE users DROP COLUMN IF EXISTS has_streamed_before;

DROP TABLE IF EXISTS
    recording_metrics,
    stream_recordings,
    chat_rooms,
    viewer_sessions,
    stream_tokens,
    stream_unlocks,
    stream_leaderboards,
    stream_moderation_state,
    moderation_appeals,
    moderation_events,
    moderation_queue,
    moderation_strikes,
    gift_transactions,
    sticker_purchases,
    sticker_collections,
    gift_vaults,
    user_gifter_progress,
    gifter_level_configs,
    regular_gifts,
    stream_tag_options,
    streamer_metrics,
    user_channels,
    streams,
    trades,
    tokens
CASCADE;
