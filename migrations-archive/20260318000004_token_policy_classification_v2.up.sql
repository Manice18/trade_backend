ALTER TABLE token_policy
    ADD COLUMN market_mode VARCHAR(32) NOT NULL DEFAULT 'external_spl'
        CHECK (market_mode IN ('stream_native', 'launchpad_native', 'external_spl')),
    ADD COLUMN launchpad_source VARCHAR(32)
        CHECK (launchpad_source IN ('stream_fun', 'pump_fun', 'letsbonk')),
    ADD COLUMN execution_provider VARCHAR(32) NOT NULL DEFAULT 'disabled'
        CHECK (execution_provider IN ('stream_fun', 'jupiter', 'disabled')),
    ADD COLUMN data_provider VARCHAR(32) NOT NULL DEFAULT 'tracker_http'
        CHECK (data_provider IN ('internal', 'tracker_stream', 'tracker_http')),
    ADD COLUMN execution_tier VARCHAR(16) NOT NULL DEFAULT 'cold'
        CHECK (execution_tier IN ('hot', 'cold')),
    ADD COLUMN data_tier VARCHAR(16) NOT NULL DEFAULT 'cold'
        CHECK (data_tier IN ('hot', 'warm', 'cold'));

UPDATE token_policy
SET execution_tier = CASE WHEN is_hot THEN 'hot' ELSE 'cold' END,
    data_tier = CASE WHEN is_hot THEN 'hot' ELSE 'cold' END;

UPDATE token_policy policy
SET market_mode = 'stream_native',
    launchpad_source = 'stream_fun',
    execution_provider = 'stream_fun',
    data_provider = 'internal',
    execution_tier = 'hot',
    data_tier = 'hot',
    is_hot = TRUE,
    updated_at = NOW()
WHERE COALESCE((provider_flags->>'pump_stm')::boolean, false) = TRUE
  AND EXISTS (
      SELECT 1
      FROM virtual_pools pools
      WHERE pools.token_mint = policy.mint
  );

UPDATE token_policy policy
SET market_mode = 'external_spl',
    launchpad_source = NULL,
    execution_provider = CASE
        WHEN COALESCE((provider_flags->>'jupiter')::boolean, false) = TRUE THEN 'jupiter'
        ELSE 'disabled'
    END,
    data_provider = 'tracker_http',
    updated_at = NOW()
WHERE market_mode <> 'stream_native';

CREATE INDEX idx_token_policy_market_mode
    ON token_policy(market_mode, updated_at DESC);

CREATE INDEX idx_token_policy_data_routing
    ON token_policy(data_provider, data_tier, updated_at DESC);

CREATE INDEX idx_token_policy_execution_routing
    ON token_policy(execution_provider, execution_tier, updated_at DESC);
