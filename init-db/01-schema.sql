-- Full trade backend schema (trade-focused; streaming/IVS tables removed).
-- Loaded by init-db on fresh Docker volumes and by deploy/scripts/bootstrap-schema-if-empty.sh when empty.

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pgcrypto;

--
-- PostgreSQL database dump
--


-- Dumped from database version 16.14
-- Dumped by pg_dump version 16.14


--
-- Name: pgcrypto; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public;


--
-- Name: EXTENSION pgcrypto; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON EXTENSION pgcrypto IS 'cryptographic functions';


--
-- Name: uuid-ossp; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS "uuid-ossp" WITH SCHEMA public;


--
-- Name: EXTENSION "uuid-ossp"; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON EXTENSION "uuid-ossp" IS 'generate universally unique identifiers (UUIDs)';


--
-- Name: update_device_pins_updated_at(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.update_device_pins_updated_at() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$;


--
-- Name: update_updated_at_column(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.update_updated_at_column() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$;




--
-- Name: asset_files; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.asset_files (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    asset_type character varying(64) NOT NULL,
    relative_path text NOT NULL,
    s3_key text NOT NULL,
    cdn_url text NOT NULL,
    content_type character varying(255) NOT NULL,
    size_bytes bigint NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    imported_at timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: blocked_users; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.blocked_users (
    blocker_id uuid NOT NULL,
    blocked_user_id uuid NOT NULL,
    blocked_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT blocked_users_no_self CHECK ((blocker_id <> blocked_user_id))
);


--
-- Name: browse_home_tokens; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.browse_home_tokens (
    token_mint character varying(44) NOT NULL,
    display_name text NOT NULL,
    "position" bigint NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    created_by uuid,
    updated_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT browse_home_tokens_display_name_check CHECK ((char_length(btrim(display_name)) > 0))
);


--
-- Name: codes; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.codes (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    code character varying(12) NOT NULL,
    code_type character varying(20) NOT NULL,
    max_usages integer,
    current_usages integer DEFAULT 0 NOT NULL,
    description text,
    expires_at timestamp with time zone,
    is_active boolean DEFAULT true NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT codes_code_type_check CHECK (((code_type)::text = ANY (ARRAY[('platform'::character varying)::text, ('stream'::character varying)::text])))
);


--
-- Name: device_pins; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.device_pins (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_id uuid NOT NULL,
    device_id character varying(500) NOT NULL,
    pin_hash character varying(255) NOT NULL,
    failed_attempts integer DEFAULT 0 NOT NULL,
    locked_at timestamp with time zone,
    last_verified_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    pin_state character varying(20) DEFAULT 'active'::character varying NOT NULL,
    CONSTRAINT chk_failed_attempts CHECK (((failed_attempts >= 0) AND (failed_attempts <= 10))),
    CONSTRAINT device_pins_pin_state_check CHECK (((pin_state)::text = ANY (ARRAY[('active'::character varying)::text, ('forgotten'::character varying)::text, ('locked'::character varying)::text])))
);


--
-- Name: TABLE device_pins; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.device_pins IS 'Per-device PIN authentication for mobile apps';


--
-- Name: COLUMN device_pins.pin_hash; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.device_pins.pin_hash IS 'Argon2id hash of 4-6 digit PIN';


--
-- Name: COLUMN device_pins.failed_attempts; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.device_pins.failed_attempts IS 'Failed PIN verification attempts (resets on success)';


--
-- Name: COLUMN device_pins.locked_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.device_pins.locked_at IS 'Timestamp when device was locked after 3 failed attempts';


--
-- Name: COLUMN device_pins.pin_state; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.device_pins.pin_state IS 'PIN state: active (normal), forgotten (awaiting re-setup), locked (too many failures)';


--
-- Name: follows; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.follows (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    follower_id uuid NOT NULL,
    following_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT follows_check CHECK ((follower_id <> following_id))
);


--
-- Name: indexed_tokens; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.indexed_tokens (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    token_mint character varying(44) NOT NULL,
    create_transaction_hash character varying(88) NOT NULL,
    creator_address character varying(44) NOT NULL,
    token_name character varying(100) NOT NULL,
    token_symbol character varying(20) NOT NULL,
    token_uri text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    virtual_pool_address character varying(44),
    config_address character varying(44),
    escrow_address character varying(44),
    total_supply numeric(20,9) DEFAULT 1000000000.000000000 NOT NULL,
    CONSTRAINT chk_token_mint_format CHECK (((token_mint)::text ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'::text))
);


--
-- Name: COLUMN indexed_tokens.total_supply; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.indexed_tokens.total_supply IS 'Total supply of the token (default 1B for standard Solana SPL tokens)';


--
-- Name: indexed_trades; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.indexed_trades (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    token_mint character varying(44) NOT NULL,
    transaction_hash character varying(88) NOT NULL,
    transaction_type character varying(10) NOT NULL,
    current_price_in_sol numeric(20,9) NOT NULL,
    amount_sol numeric(30,9) NOT NULL,
    amount_token numeric(30,9) NOT NULL,
    user_address character varying(44) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    virtual_pool character varying(44),
    bonding_curve_progress numeric(20,9),
    market_cap numeric(30,2),
    quote_reserve numeric(30,9),
    sol_usd_price numeric(20,9),
    CONSTRAINT chk_trade_token_mint_format CHECK (((token_mint)::text ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'::text)),
    CONSTRAINT chk_trade_user_address_format CHECK (((user_address)::text ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'::text)),
    CONSTRAINT indexed_trades_transaction_type_check CHECK (((transaction_type)::text = ANY (ARRAY[('buy'::character varying)::text, ('sell'::character varying)::text])))
);


--
-- Name: COLUMN indexed_trades.virtual_pool; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.indexed_trades.virtual_pool IS 'Virtual pool address';


--
-- Name: COLUMN indexed_trades.bonding_curve_progress; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.indexed_trades.bonding_curve_progress IS 'Progress of the bonding curve (0-1)';


--
-- Name: COLUMN indexed_trades.market_cap; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.indexed_trades.market_cap IS 'Market cap in USD';


--
-- Name: COLUMN indexed_trades.sol_usd_price; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.indexed_trades.sol_usd_price IS 'SOL/USD price at time of trade';


--
-- Name: ohlc_candles; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.ohlc_candles (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    pair character varying(44) NOT NULL,
    interval_ms bigint NOT NULL,
    bucket_ts bigint NOT NULL,
    open numeric(30,9) NOT NULL,
    high numeric(30,9) NOT NULL,
    low numeric(30,9) NOT NULL,
    close numeric(30,9) NOT NULL,
    volume numeric(30,9) NOT NULL,
    vwap numeric(30,9) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: privy_delegation_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.privy_delegation_events (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_id uuid NOT NULL,
    event_type character varying(20) NOT NULL,
    privy_wallet_id character varying(255),
    metadata jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: token_migrations; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.token_migrations (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    token_mint character varying(44),
    threshold_value numeric(30,9),
    status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    migration_metadata_signature character varying(88),
    migration_signature character varying(88),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    virtual_pool_address character varying(44),
    CONSTRAINT token_migrations_status_check CHECK (((status)::text = ANY (ARRAY[('pending'::character varying)::text, ('processing'::character varying)::text, ('completed'::character varying)::text, ('failed'::character varying)::text])))
);


--
-- Name: TABLE token_migrations; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.token_migrations IS 'Tracks token token_migrations triggered by threshold conditions';


--
-- Name: COLUMN token_migrations.token_mint; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.token_migrations.token_mint IS 'Solana token mint address';


--
-- Name: COLUMN token_migrations.threshold_value; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.token_migrations.threshold_value IS 'Value that triggered the migration';


--
-- Name: COLUMN token_migrations.status; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.token_migrations.status IS 'Current status of the migration';


--
-- Name: COLUMN token_migrations.migration_metadata_signature; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.token_migrations.migration_metadata_signature IS 'Solana transaction signature of the migration metadata instruction';


--
-- Name: COLUMN token_migrations.migration_signature; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.token_migrations.migration_signature IS 'Solana transaction signature of the migration instruction';


--
-- Name: token_policy; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.token_policy (
    mint character varying(44) NOT NULL,
    symbol text,
    name text,
    decimals smallint,
    image_url text,
    tradability_status character varying(20) NOT NULL,
    unsupported_reason character varying(128),
    risk_flags jsonb DEFAULT '[]'::jsonb NOT NULL,
    provider_flags jsonb DEFAULT '{}'::jsonb NOT NULL,
    is_hot boolean DEFAULT false NOT NULL,
    source character varying(32) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    market_mode character varying(32) DEFAULT 'external_spl'::character varying NOT NULL,
    launchpad_source character varying(32),
    execution_provider character varying(32) DEFAULT 'disabled'::character varying NOT NULL,
    data_provider character varying(32) DEFAULT 'tracker_http'::character varying NOT NULL,
    execution_tier character varying(16) DEFAULT 'cold'::character varying NOT NULL,
    data_tier character varying(16) DEFAULT 'cold'::character varying NOT NULL,
    manual_hot_override boolean,
    manual_override_updated_at timestamp with time zone,
    read_provider character varying(32) DEFAULT 'fallback'::character varying NOT NULL,
    read_tier character varying(16) DEFAULT 'cold'::character varying NOT NULL,
    primary_pair_id character varying(128),
    home_feed_hot boolean DEFAULT false NOT NULL,
    CONSTRAINT token_policy_data_provider_check CHECK (((data_provider)::text = ANY (ARRAY[('internal'::character varying)::text, ('tracker_stream'::character varying)::text, ('tracker_http'::character varying)::text]))),
    CONSTRAINT token_policy_data_tier_check CHECK (((data_tier)::text = ANY (ARRAY[('hot'::character varying)::text, ('warm'::character varying)::text, ('cold'::character varying)::text]))),
    CONSTRAINT token_policy_execution_provider_check CHECK (((execution_provider)::text = ANY (ARRAY[('stream_fun'::character varying)::text, ('jupiter'::character varying)::text, ('disabled'::character varying)::text]))),
    CONSTRAINT token_policy_execution_tier_check CHECK (((execution_tier)::text = ANY (ARRAY[('hot'::character varying)::text, ('cold'::character varying)::text]))),
    CONSTRAINT token_policy_launchpad_source_check CHECK (((launchpad_source)::text = ANY (ARRAY[('stream_fun'::character varying)::text, ('pump_fun'::character varying)::text, ('letsbonk'::character varying)::text]))),
    CONSTRAINT token_policy_market_mode_check CHECK (((market_mode)::text = ANY (ARRAY[('stream_native'::character varying)::text, ('launchpad_native'::character varying)::text, ('external_spl'::character varying)::text]))),
    CONSTRAINT token_policy_read_provider_check CHECK (((read_provider)::text = ANY (ARRAY[('internal'::character varying)::text, ('fallback'::character varying)::text]))),
    CONSTRAINT token_policy_read_tier_check CHECK (((read_tier)::text = ANY (ARRAY[('hot'::character varying)::text, ('cold'::character varying)::text]))),
    CONSTRAINT token_policy_tradability_status_check CHECK (((tradability_status)::text = ANY (ARRAY[('active'::character varying)::text, ('restricted'::character varying)::text, ('quarantined'::character varying)::text, ('blocked'::character varying)::text])))
);


--
-- Name: token_policy_bootstrap_requests; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.token_policy_bootstrap_requests (
    mint text NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    requested_at timestamp with time zone DEFAULT now() NOT NULL,
    last_requested_at timestamp with time zone DEFAULT now() NOT NULL,
    next_attempt_at timestamp with time zone DEFAULT now() NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: token_rewards; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.token_rewards (
    token_mint text NOT NULL,
    creator_address text NOT NULL,
    total_claimed_lamports numeric(39,0) DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: token_watchlist; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.token_watchlist (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_id uuid NOT NULL,
    token_mint character varying(44) NOT NULL,
    added_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE token_watchlist; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.token_watchlist IS 'Stores user watchlists for tokens they want to track';


--
-- Name: trade_idempotency; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trade_idempotency (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    request_type text NOT NULL,
    status text NOT NULL,
    signature character varying(88),
    response_json jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL
);


--
-- Name: trade_order_events_v2; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trade_order_events_v2 (
    event_id uuid DEFAULT gen_random_uuid() NOT NULL,
    order_id uuid NOT NULL,
    lifecycle_seq bigint NOT NULL,
    from_status character varying(20),
    to_status character varying(20) NOT NULL,
    event_type character varying(64) NOT NULL,
    adapter character varying(32) NOT NULL,
    provider character varying(32) NOT NULL,
    quote_id text,
    route_fingerprint text,
    error_class character varying(64),
    retryable boolean,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: trade_orders_v2; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trade_orders_v2 (
    order_id uuid NOT NULL,
    user_id uuid NOT NULL,
    idempotency_key text,
    token_mint character varying(44) NOT NULL,
    side character varying(10) NOT NULL,
    amount_in numeric(30,0) NOT NULL,
    minimum_out numeric(30,0) NOT NULL,
    status character varying(20) NOT NULL,
    lifecycle_seq bigint NOT NULL,
    signature character varying(88),
    adapter character varying(32) NOT NULL,
    provider character varying(32) NOT NULL,
    quote_id text,
    route_fingerprint text,
    valid_until_ms bigint,
    fee_breakdown jsonb DEFAULT '{}'::jsonb NOT NULL,
    execution_constraints jsonb DEFAULT '{}'::jsonb NOT NULL,
    policy_snapshot jsonb DEFAULT '{}'::jsonb NOT NULL,
    error_class character varying(64),
    retryable boolean,
    unsupported_reason character varying(128),
    error_message text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    confirmed_at timestamp with time zone,
    expected_out numeric(30,0),
    actual_out numeric(30,0),
    token_decimals smallint,
    quote_asset_decimals smallint DEFAULT 9 NOT NULL,
    CONSTRAINT trade_orders_v2_side_check CHECK (((side)::text = ANY (ARRAY[('buy'::character varying)::text, ('sell'::character varying)::text]))),
    CONSTRAINT trade_orders_v2_status_check CHECK (((status)::text = ANY (ARRAY[('queued'::character varying)::text, ('pending'::character varying)::text, ('confirmed'::character varying)::text, ('failed'::character varying)::text])))
);


--
-- Name: trade_outbox_v2; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trade_outbox_v2 (
    id bigint NOT NULL,
    order_id uuid NOT NULL,
    event_id uuid NOT NULL,
    topic character varying(128) NOT NULL,
    payload jsonb NOT NULL,
    status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    publish_attempts integer DEFAULT 0 NOT NULL,
    next_attempt_at timestamp with time zone DEFAULT now() NOT NULL,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    published_at timestamp with time zone,
    CONSTRAINT trade_outbox_v2_status_check CHECK (((status)::text = ANY (ARRAY[('pending'::character varying)::text, ('processing'::character varying)::text, ('published'::character varying)::text, ('failed'::character varying)::text])))
);


--
-- Name: trade_outbox_v2_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.trade_outbox_v2_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: trade_outbox_v2_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.trade_outbox_v2_id_seq OWNED BY public.trade_outbox_v2.id;


--
-- Name: trade_transactions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trade_transactions (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_id uuid NOT NULL,
    wallet_address character varying(44) NOT NULL,
    signature character varying(88) NOT NULL,
    token_mint character varying(44) NOT NULL,
    pool_address character varying(44) NOT NULL,
    trade_type character varying(10) NOT NULL,
    amount_in numeric(30,9) NOT NULL,
    amount_out numeric(30,9) NOT NULL,
    price numeric(20,9) NOT NULL,
    price_impact_bps integer NOT NULL,
    status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    error_message text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    confirmed_at timestamp with time zone,
    priority_fee bigint,
    slot bigint,
    recipient_address character varying(64),
    CONSTRAINT trade_transactions_trade_type_check CHECK (((trade_type)::text = ANY (ARRAY[('buy'::character varying)::text, ('sell'::character varying)::text, ('create'::character varying)::text, ('send'::character varying)::text, ('receive'::character varying)::text])))
);


--
-- Name: COLUMN trade_transactions.recipient_address; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.trade_transactions.recipient_address IS 'Destination wallet address for send operations';


--
-- Name: user_metrics; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.user_metrics (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_address character varying(44) NOT NULL,
    token_mint character varying(44) NOT NULL,
    transaction_type character varying(10) NOT NULL,
    total_sol_spent numeric(20,9) DEFAULT 0 NOT NULL,
    total_token_spent numeric(20,9) DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT chk_user_metrics_address_format CHECK (((user_address)::text ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'::text)),
    CONSTRAINT chk_user_metrics_token_format CHECK (((token_mint)::text ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'::text)),
    CONSTRAINT user_metrics_transaction_type_check CHECK (((transaction_type)::text = ANY (ARRAY[('buy'::character varying)::text, ('sell'::character varying)::text])))
);


--
-- Name: user_notification_settings; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.user_notification_settings (
    user_id uuid NOT NULL,
    follow boolean DEFAULT true NOT NULL,
    token_event boolean DEFAULT true NOT NULL,
    wallet_transaction boolean DEFAULT true NOT NULL,
    account_update boolean DEFAULT true NOT NULL,
    system_critical boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE user_notification_settings; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.user_notification_settings IS 'Per-user notification channel preferences (excluding go_live which uses user_profiles.notification_preference)';


--
-- Name: COLUMN user_notification_settings.system_critical; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_notification_settings.system_critical IS 'System-critical notifications are always enabled and should not be user-toggleable';


--
-- Name: user_notifications; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.user_notifications (
    id uuid NOT NULL,
    user_id uuid NOT NULL,
    notification_type character varying(50) NOT NULL,
    title text NOT NULL,
    body text NOT NULL,
    is_read boolean DEFAULT false NOT NULL,
    deep_link text,
    actor_user_id uuid,
    metadata jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT user_notifications_type_check CHECK (((notification_type)::text = ANY (ARRAY[('go_live'::character varying)::text, ('token_event'::character varying)::text, ('wallet_transaction'::character varying)::text, ('account_update'::character varying)::text, ('system_critical'::character varying)::text, ('follow'::character varying)::text, ('direct_message'::character varying)::text, ('group_message'::character varying)::text])))
);


--
-- Name: user_profiles; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.user_profiles (
    user_id uuid NOT NULL,
    bio character varying(500),
    location character varying(50),
    twitter character varying(50),
    instagram character varying(50),
    follower_count integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    avatar_url character varying(500),
    cover_image_url character varying(500),
    featured_token_mint character varying(44),
    notification_preference character varying(20) DEFAULT 'always_on'::character varying NOT NULL,
    show_in_home_feed boolean DEFAULT true NOT NULL,
    CONSTRAINT user_profiles_avatar_url_length CHECK ((length((avatar_url)::text) <= 500)),
    CONSTRAINT user_profiles_bio_length CHECK ((length((bio)::text) <= 500)),
    CONSTRAINT user_profiles_cover_image_url_length CHECK ((length((cover_image_url)::text) <= 500)),
    CONSTRAINT user_profiles_featured_token_mint_length CHECK ((length((featured_token_mint)::text) <= 44)),
    CONSTRAINT user_profiles_follower_count_non_negative CHECK ((follower_count >= 0)),
    CONSTRAINT user_profiles_instagram_length CHECK ((length((instagram)::text) <= 50)),
    CONSTRAINT user_profiles_location_length CHECK ((length((location)::text) <= 50)),
    CONSTRAINT user_profiles_notification_preference_check CHECK (((notification_preference)::text = ANY (ARRAY[('always_on'::character varying)::text, ('go_live_only'::character varying)::text, ('off'::character varying)::text]))),
    CONSTRAINT user_profiles_twitter_length CHECK ((length((twitter)::text) <= 50))
);


--
-- Name: TABLE user_profiles; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.user_profiles IS 'Extended user profile information separate from authentication data. Contains bio, social links, and cached follower counts.';


--
-- Name: COLUMN user_profiles.bio; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_profiles.bio IS 'User biography/description (max 500 characters)';


--
-- Name: COLUMN user_profiles.location; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_profiles.location IS 'User location (max 50 characters)';


--
-- Name: COLUMN user_profiles.twitter; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_profiles.twitter IS 'Twitter username or handle (max 50 characters)';


--
-- Name: COLUMN user_profiles.instagram; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_profiles.instagram IS 'Instagram username or handle (max 50 characters)';


--
-- Name: COLUMN user_profiles.follower_count; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_profiles.follower_count IS 'Cached count of followers. Updated periodically by background job.';


--
-- Name: COLUMN user_profiles.avatar_url; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_profiles.avatar_url IS 'User profile picture URL (S3/CloudFront, max 500 chars)';


--
-- Name: COLUMN user_profiles.cover_image_url; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_profiles.cover_image_url IS 'User profile cover/banner image URL (S3/CloudFront, max 500 chars)';


--
-- Name: COLUMN user_profiles.featured_token_mint; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_profiles.featured_token_mint IS 'Solana mint address of user featured token (base58, max 44 chars)';


--
-- Name: COLUMN user_profiles.notification_preference; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_profiles.notification_preference IS 'Notification setting: always_on (default), go_live_only, or off';


--
-- Name: COLUMN user_profiles.show_in_home_feed; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.user_profiles.show_in_home_feed IS 'Whether creator content is visible in home feed sections';


--
-- Name: user_push_devices; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.user_push_devices (
    id uuid NOT NULL,
    user_id uuid NOT NULL,
    token text NOT NULL,
    platform character varying(20) NOT NULL,
    token_type character varying(20) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT user_push_devices_platform_check CHECK (((platform)::text = ANY (ARRAY[('ios'::character varying)::text, ('android'::character varying)::text]))),
    CONSTRAINT user_push_devices_token_type_check CHECK (((token_type)::text = 'fcm'::text))
);


--
-- Name: username_changes; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.username_changes (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_id uuid NOT NULL,
    old_username character varying(50),
    new_username character varying(50),
    changed_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: users; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.users (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    username character varying(50),
    email character varying(255),
    password_hash character varying(255),
    wallet_address character varying(44),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    auth_method character varying(20) DEFAULT 'password'::character varying NOT NULL,
    wallet_provider character varying(20),
    wallet_type character varying(20) DEFAULT 'embedded_turnkey'::character varying,
    deleted_at timestamp with time zone,
    platform_code_id uuid,
    is_admin boolean DEFAULT false NOT NULL,
    privy_user_id character varying(255),
    privy_wallet_id character varying(255),
    delegation_status character varying(20) DEFAULT 'none'::character varying,
    delegation_granted_at timestamp with time zone,
    server_wallet_id character varying(255),
    server_wallet_address character varying(44),
    is_banned boolean DEFAULT false,
    ban_reason text,
    banned_at timestamp with time zone,
    banned_until timestamp with time zone,
    moderation_strike_count integer DEFAULT 0,
    last_strike_at timestamp with time zone,
    account_status character varying(20) DEFAULT 'active'::character varying NOT NULL,
    CONSTRAINT chk_account_status CHECK (((account_status)::text = ANY (ARRAY[('active'::character varying)::text, ('disabled'::character varying)::text]))),
    CONSTRAINT chk_auth_method CHECK (((auth_method)::text = ANY (ARRAY[('password'::character varying)::text, ('wallet_connect'::character varying)::text]))),
    CONSTRAINT chk_delegation_status CHECK (((delegation_status IS NULL) OR ((delegation_status)::text = ANY (ARRAY[('none'::character varying)::text, ('pending'::character varying)::text, ('active'::character varying)::text, ('revoked'::character varying)::text])))),
    CONSTRAINT chk_server_wallet_address_format CHECK (((server_wallet_address IS NULL) OR ((server_wallet_address)::text ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'::text))),
    CONSTRAINT chk_user_identifier CHECK (((username IS NOT NULL) OR (wallet_address IS NOT NULL))),
    CONSTRAINT chk_wallet_address_format CHECK (((wallet_address IS NULL) OR ((wallet_address)::text ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'::text))),
    CONSTRAINT chk_wallet_provider CHECK (((wallet_provider IS NULL) OR ((wallet_provider)::text = 'privy'::text))),
    CONSTRAINT chk_wallet_type CHECK (((wallet_type IS NULL) OR ((wallet_type)::text = ANY (ARRAY[('privy_embedded'::character varying)::text, ('privy_delegated'::character varying)::text]))))
);


--
-- Name: COLUMN users.username; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.users.username IS 'Username - nullable for wallet-only users. Auto-generated as wallet_{address_prefix} if not provided during wallet signup.';


--
-- Name: COLUMN users.privy_user_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.users.privy_user_id IS 'Privy DID (e.g., did:privy:abc123)';


--
-- Name: COLUMN users.delegation_status; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.users.delegation_status IS 'Wallet delegation: none, pending, active, revoked';


--
-- Name: COLUMN users.server_wallet_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.users.server_wallet_id IS 'Privy server wallet ID for trading operations';


--
-- Name: COLUMN users.server_wallet_address; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.users.server_wallet_address IS 'Solana address of the server wallet (base58)';


--
-- Name: vanity_keypairs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.vanity_keypairs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    public_key character varying(44) NOT NULL,
    secret_key bytea NOT NULL,
    status character varying(20) DEFAULT 'available'::character varying NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    consumed_at timestamp with time zone,
    consumed_by uuid,
    CONSTRAINT chk_vanity_pubkey_format CHECK (((public_key)::text ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'::text))
);


--
-- Name: TABLE vanity_keypairs; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.vanity_keypairs IS 'Pool of pre-generated Solana keypairs with vanity addresses ending with "stm"';


--
-- Name: COLUMN vanity_keypairs.secret_key; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.vanity_keypairs.secret_key IS 'Raw secret key bytes (64 bytes) - handle securely';


--
-- Name: COLUMN vanity_keypairs.status; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.vanity_keypairs.status IS 'Keypair status: available, consumed';


--
-- Name: virtual_pools; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.virtual_pools (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    pool_address character varying(44) NOT NULL,
    token_mint character varying(44) NOT NULL,
    creator_address character varying(44) NOT NULL,
    base_vault character varying(44) NOT NULL,
    quote_vault character varying(44) NOT NULL,
    initial_virtual_sol_reserve numeric(30,9) NOT NULL,
    initial_virtual_token_reserve numeric(30,9) NOT NULL,
    status character varying(20) DEFAULT 'active'::character varying NOT NULL,
    creation_tx character varying(88) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: trade_outbox_v2 id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_outbox_v2 ALTER COLUMN id SET DEFAULT nextval('public.trade_outbox_v2_id_seq'::regclass);


--
-- Name: _sqlx_migrations _sqlx_migrations_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public._sqlx_migrations
    ADD CONSTRAINT _sqlx_migrations_pkey PRIMARY KEY (version);


--
-- Name: asset_files asset_files_asset_type_relative_path_unique; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.asset_files
    ADD CONSTRAINT asset_files_asset_type_relative_path_unique UNIQUE (asset_type, relative_path);


--
-- Name: asset_files asset_files_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.asset_files
    ADD CONSTRAINT asset_files_pkey PRIMARY KEY (id);


--
-- Name: blocked_users blocked_users_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.blocked_users
    ADD CONSTRAINT blocked_users_pkey PRIMARY KEY (blocker_id, blocked_user_id);


--
-- Name: browse_home_tokens browse_home_tokens_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.browse_home_tokens
    ADD CONSTRAINT browse_home_tokens_pkey PRIMARY KEY (token_mint);


--
-- Name: codes codes_code_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.codes
    ADD CONSTRAINT codes_code_key UNIQUE (code);


--
-- Name: codes codes_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.codes
    ADD CONSTRAINT codes_pkey PRIMARY KEY (id);


--
-- Name: device_pins device_pins_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.device_pins
    ADD CONSTRAINT device_pins_pkey PRIMARY KEY (id);


--
-- Name: follows follows_follower_id_following_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.follows
    ADD CONSTRAINT follows_follower_id_following_id_key UNIQUE (follower_id, following_id);


--
-- Name: follows follows_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.follows
    ADD CONSTRAINT follows_pkey PRIMARY KEY (id);


--
-- Name: indexed_tokens indexed_tokens_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.indexed_tokens
    ADD CONSTRAINT indexed_tokens_pkey PRIMARY KEY (id);


--
-- Name: indexed_tokens indexed_tokens_token_mint_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.indexed_tokens
    ADD CONSTRAINT indexed_tokens_token_mint_key UNIQUE (token_mint);


--
-- Name: indexed_trades indexed_trades_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.indexed_trades
    ADD CONSTRAINT indexed_trades_pkey PRIMARY KEY (id);


--
-- Name: indexed_trades indexed_trades_transaction_hash_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.indexed_trades
    ADD CONSTRAINT indexed_trades_transaction_hash_key UNIQUE (transaction_hash);


--
-- Name: ohlc_candles ohlc_candles_pair_interval_ms_bucket_ts_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.ohlc_candles
    ADD CONSTRAINT ohlc_candles_pair_interval_ms_bucket_ts_key UNIQUE (pair, interval_ms, bucket_ts);


--
-- Name: ohlc_candles ohlc_candles_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.ohlc_candles
    ADD CONSTRAINT ohlc_candles_pkey PRIMARY KEY (id);


--
-- Name: privy_delegation_events privy_delegation_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.privy_delegation_events
    ADD CONSTRAINT privy_delegation_events_pkey PRIMARY KEY (id);


--
-- Name: token_migrations token_migrations_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.token_migrations
    ADD CONSTRAINT token_migrations_pkey PRIMARY KEY (id);


--
-- Name: token_policy_bootstrap_requests token_policy_bootstrap_requests_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.token_policy_bootstrap_requests
    ADD CONSTRAINT token_policy_bootstrap_requests_pkey PRIMARY KEY (mint);


--
-- Name: token_policy token_policy_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.token_policy
    ADD CONSTRAINT token_policy_pkey PRIMARY KEY (mint);


--
-- Name: token_rewards token_rewards_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.token_rewards
    ADD CONSTRAINT token_rewards_pkey PRIMARY KEY (token_mint);


--
-- Name: token_watchlist token_watchlist_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.token_watchlist
    ADD CONSTRAINT token_watchlist_pkey PRIMARY KEY (id);


--
-- Name: token_watchlist token_watchlist_user_id_token_mint_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.token_watchlist
    ADD CONSTRAINT token_watchlist_user_id_token_mint_key UNIQUE (user_id, token_mint);


--
-- Name: trade_idempotency trade_idempotency_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_idempotency
    ADD CONSTRAINT trade_idempotency_pkey PRIMARY KEY (id);


--
-- Name: trade_order_events_v2 trade_order_events_v2_order_id_lifecycle_seq_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_order_events_v2
    ADD CONSTRAINT trade_order_events_v2_order_id_lifecycle_seq_key UNIQUE (order_id, lifecycle_seq);


--
-- Name: trade_order_events_v2 trade_order_events_v2_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_order_events_v2
    ADD CONSTRAINT trade_order_events_v2_pkey PRIMARY KEY (event_id);


--
-- Name: trade_orders_v2 trade_orders_v2_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_orders_v2
    ADD CONSTRAINT trade_orders_v2_pkey PRIMARY KEY (order_id);


--
-- Name: trade_outbox_v2 trade_outbox_v2_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_outbox_v2
    ADD CONSTRAINT trade_outbox_v2_pkey PRIMARY KEY (id);


--
-- Name: trade_transactions trade_transactions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_transactions
    ADD CONSTRAINT trade_transactions_pkey PRIMARY KEY (id);


--
-- Name: trade_transactions trade_transactions_signature_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_transactions
    ADD CONSTRAINT trade_transactions_signature_key UNIQUE (signature);


--
-- Name: device_pins unique_user_device_pin; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.device_pins
    ADD CONSTRAINT unique_user_device_pin UNIQUE (user_id, device_id);


--
-- Name: user_metrics user_metrics_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_metrics
    ADD CONSTRAINT user_metrics_pkey PRIMARY KEY (id);


--
-- Name: user_metrics user_metrics_user_token_type_unique; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_metrics
    ADD CONSTRAINT user_metrics_user_token_type_unique UNIQUE (user_address, token_mint, transaction_type);


--
-- Name: user_notification_settings user_notification_settings_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_notification_settings
    ADD CONSTRAINT user_notification_settings_pkey PRIMARY KEY (user_id);


--
-- Name: user_notifications user_notifications_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_notifications
    ADD CONSTRAINT user_notifications_pkey PRIMARY KEY (id);


--
-- Name: user_profiles user_profiles_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_profiles
    ADD CONSTRAINT user_profiles_pkey PRIMARY KEY (user_id);


--
-- Name: user_push_devices user_push_devices_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_push_devices
    ADD CONSTRAINT user_push_devices_pkey PRIMARY KEY (id);


--
-- Name: username_changes username_changes_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.username_changes
    ADD CONSTRAINT username_changes_pkey PRIMARY KEY (id);


--
-- Name: users users_email_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_email_key UNIQUE (email);


--
-- Name: users users_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (id);


--
-- Name: users users_wallet_address_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_wallet_address_key UNIQUE (wallet_address);


--
-- Name: vanity_keypairs vanity_keypairs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.vanity_keypairs
    ADD CONSTRAINT vanity_keypairs_pkey PRIMARY KEY (id);


--
-- Name: vanity_keypairs vanity_keypairs_public_key_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.vanity_keypairs
    ADD CONSTRAINT vanity_keypairs_public_key_key UNIQUE (public_key);


--
-- Name: virtual_pools virtual_pools_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.virtual_pools
    ADD CONSTRAINT virtual_pools_pkey PRIMARY KEY (id);


--
-- Name: virtual_pools virtual_pools_pool_address_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.virtual_pools
    ADD CONSTRAINT virtual_pools_pool_address_key UNIQUE (pool_address);


--
-- Name: virtual_pools virtual_pools_token_mint_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.virtual_pools
    ADD CONSTRAINT virtual_pools_token_mint_key UNIQUE (token_mint);


--
-- Name: idx_asset_files_asset_type; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_asset_files_asset_type ON public.asset_files USING btree (asset_type);


--
-- Name: idx_asset_files_asset_type_active; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_asset_files_asset_type_active ON public.asset_files USING btree (asset_type, is_active);


--
-- Name: idx_blocked_users_blocked; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_blocked_users_blocked ON public.blocked_users USING btree (blocked_user_id);


--
-- Name: idx_blocked_users_blocker; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_blocked_users_blocker ON public.blocked_users USING btree (blocker_id);


--
-- Name: idx_browse_home_tokens_active_position; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_browse_home_tokens_active_position ON public.browse_home_tokens USING btree (is_active, "position", updated_at DESC);


--
-- Name: idx_codes_code; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_codes_code ON public.codes USING btree (code);


--
-- Name: idx_codes_type_active; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_codes_type_active ON public.codes USING btree (code_type, is_active) WHERE (is_active = true);


--
-- Name: idx_delegation_events_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_delegation_events_created_at ON public.privy_delegation_events USING btree (created_at DESC);


--
-- Name: idx_delegation_events_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_delegation_events_user_id ON public.privy_delegation_events USING btree (user_id);


--
-- Name: idx_device_pins_device_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_device_pins_device_id ON public.device_pins USING btree (device_id);


--
-- Name: idx_device_pins_locked; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_device_pins_locked ON public.device_pins USING btree (user_id, locked_at) WHERE (locked_at IS NOT NULL);


--
-- Name: idx_device_pins_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_device_pins_state ON public.device_pins USING btree (user_id, pin_state);


--
-- Name: idx_device_pins_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_device_pins_user_id ON public.device_pins USING btree (user_id);


--
-- Name: idx_follows_composite; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_follows_composite ON public.follows USING btree (follower_id, following_id);


--
-- Name: idx_follows_follower; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_follows_follower ON public.follows USING btree (follower_id);


--
-- Name: idx_follows_following; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_follows_following ON public.follows USING btree (following_id);


--
-- Name: idx_indexed_tokens_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_tokens_created_at ON public.indexed_tokens USING btree (created_at);


--
-- Name: idx_indexed_tokens_creator_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_tokens_creator_created ON public.indexed_tokens USING btree (creator_address, created_at DESC, id);


--
-- Name: INDEX idx_indexed_tokens_creator_created; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON INDEX public.idx_indexed_tokens_creator_created IS 'Supports efficient cursor-based pagination for tokens by creator';


--
-- Name: idx_indexed_tokens_mint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_tokens_mint ON public.indexed_tokens USING btree (token_mint);


--
-- Name: idx_indexed_trades_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_trades_created_at ON public.indexed_trades USING btree (created_at DESC);


--
-- Name: idx_indexed_trades_token_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_trades_token_created ON public.indexed_trades USING btree (token_mint, created_at DESC);


--
-- Name: idx_indexed_trades_token_created_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_trades_token_created_id ON public.indexed_trades USING btree (token_mint, created_at DESC, id DESC);


--
-- Name: idx_indexed_trades_token_mint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_trades_token_mint ON public.indexed_trades USING btree (token_mint);


--
-- Name: idx_indexed_trades_token_user; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_trades_token_user ON public.indexed_trades USING btree (token_mint, user_address);


--
-- Name: idx_indexed_trades_transaction_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_trades_transaction_hash ON public.indexed_trades USING btree (transaction_hash);


--
-- Name: idx_indexed_trades_type; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_trades_type ON public.indexed_trades USING btree (transaction_type);


--
-- Name: idx_indexed_trades_user_address; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_indexed_trades_user_address ON public.indexed_trades USING btree (user_address);


--
-- Name: idx_migrations_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_migrations_created_at ON public.token_migrations USING btree (created_at DESC);


--
-- Name: idx_migrations_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_migrations_status ON public.token_migrations USING btree (status);


--
-- Name: idx_migrations_token_mint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_migrations_token_mint ON public.token_migrations USING btree (token_mint);


--
-- Name: idx_migrations_token_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_migrations_token_status ON public.token_migrations USING btree (token_mint, status);


--
-- Name: idx_ohlc_candles_bucket_ts; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ohlc_candles_bucket_ts ON public.ohlc_candles USING btree (bucket_ts DESC);


--
-- Name: idx_ohlc_candles_pair; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ohlc_candles_pair ON public.ohlc_candles USING btree (pair);


--
-- Name: idx_ohlc_candles_pair_interval; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ohlc_candles_pair_interval ON public.ohlc_candles USING btree (pair, interval_ms);


--
-- Name: idx_ohlc_candles_pair_interval_bucket; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ohlc_candles_pair_interval_bucket ON public.ohlc_candles USING btree (pair, interval_ms, bucket_ts DESC);


--
-- Name: idx_ohlc_covering; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ohlc_covering ON public.ohlc_candles USING btree (pair, interval_ms, bucket_ts DESC) INCLUDE (open, high, low, close, volume, vwap, created_at, updated_at);


--
-- Name: idx_token_migrations_virtual_pool_address; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_token_migrations_virtual_pool_address ON public.token_migrations USING btree (virtual_pool_address);


--
-- Name: idx_token_policy_bootstrap_requests_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_policy_bootstrap_requests_due ON public.token_policy_bootstrap_requests USING btree (status, next_attempt_at, last_requested_at);


--
-- Name: idx_token_policy_data_routing; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_policy_data_routing ON public.token_policy USING btree (data_provider, data_tier, updated_at DESC);


--
-- Name: idx_token_policy_execution_routing; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_policy_execution_routing ON public.token_policy USING btree (execution_provider, execution_tier, updated_at DESC);


--
-- Name: idx_token_policy_home_feed_hot; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_policy_home_feed_hot ON public.token_policy USING btree (home_feed_hot, updated_at DESC);


--
-- Name: idx_token_policy_hot; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_policy_hot ON public.token_policy USING btree (is_hot, updated_at DESC);


--
-- Name: idx_token_policy_manual_hot_override; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_policy_manual_hot_override ON public.token_policy USING btree (manual_hot_override, updated_at DESC);


--
-- Name: idx_token_policy_market_mode; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_policy_market_mode ON public.token_policy USING btree (market_mode, updated_at DESC);


--
-- Name: idx_token_policy_read_path; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_policy_read_path ON public.token_policy USING btree (read_provider, read_tier, updated_at DESC);


--
-- Name: idx_token_policy_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_policy_status ON public.token_policy USING btree (tradability_status);


--
-- Name: idx_token_rewards_creator_address; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_rewards_creator_address ON public.token_rewards USING btree (creator_address);


--
-- Name: idx_token_watchlist_token_mint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_watchlist_token_mint ON public.token_watchlist USING btree (token_mint);


--
-- Name: idx_token_watchlist_user_added; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_token_watchlist_user_added ON public.token_watchlist USING btree (user_id, added_at DESC, id);


--
-- Name: INDEX idx_token_watchlist_user_added; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON INDEX public.idx_token_watchlist_user_added IS 'Supports cursor-based pagination for user watchlist queries ordered by added_at';


--
-- Name: idx_trade_idempotency_expires_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_idempotency_expires_at ON public.trade_idempotency USING btree (expires_at);


--
-- Name: idx_trade_idempotency_signature; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_idempotency_signature ON public.trade_idempotency USING btree (signature);


--
-- Name: idx_trade_idempotency_user_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_trade_idempotency_user_key ON public.trade_idempotency USING btree (user_id, idempotency_key);


--
-- Name: idx_trade_order_events_v2_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_order_events_v2_created ON public.trade_order_events_v2 USING btree (created_at DESC);


--
-- Name: idx_trade_order_events_v2_order_seq; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_order_events_v2_order_seq ON public.trade_order_events_v2 USING btree (order_id, lifecycle_seq);


--
-- Name: idx_trade_orders_v2_signature; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_orders_v2_signature ON public.trade_orders_v2 USING btree (signature) WHERE (signature IS NOT NULL);


--
-- Name: idx_trade_orders_v2_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_orders_v2_status ON public.trade_orders_v2 USING btree (status, updated_at DESC);


--
-- Name: idx_trade_orders_v2_user_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_orders_v2_user_created ON public.trade_orders_v2 USING btree (user_id, created_at DESC);


--
-- Name: idx_trade_orders_v2_user_idem; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_trade_orders_v2_user_idem ON public.trade_orders_v2 USING btree (user_id, idempotency_key) WHERE (idempotency_key IS NOT NULL);


--
-- Name: idx_trade_orders_v2_user_order; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_orders_v2_user_order ON public.trade_orders_v2 USING btree (user_id, order_id);


--
-- Name: idx_trade_outbox_v2_order_id_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_outbox_v2_order_id_id ON public.trade_outbox_v2 USING btree (order_id, id);


--
-- Name: idx_trade_outbox_v2_status_due; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_outbox_v2_status_due ON public.trade_outbox_v2 USING btree (status, next_attempt_at, id);


--
-- Name: idx_trade_transactions_recipient_address; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_transactions_recipient_address ON public.trade_transactions USING btree (recipient_address) WHERE (recipient_address IS NOT NULL);


--
-- Name: idx_trade_txs_signature; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_txs_signature ON public.trade_transactions USING btree (signature);


--
-- Name: idx_trade_txs_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_txs_status ON public.trade_transactions USING btree (status);


--
-- Name: idx_trade_txs_token_mint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_txs_token_mint ON public.trade_transactions USING btree (token_mint, created_at DESC);


--
-- Name: idx_trade_txs_user; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_txs_user ON public.trade_transactions USING btree (user_id, created_at DESC);


--
-- Name: idx_trade_txs_wallet; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trade_txs_wallet ON public.trade_transactions USING btree (wallet_address);


--
-- Name: idx_trades_metrics_covering; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trades_metrics_covering ON public.indexed_trades USING btree (token_mint, created_at DESC) INCLUDE (transaction_type, current_price_in_sol, amount_sol, amount_token);


--
-- Name: idx_trades_token_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trades_token_time ON public.indexed_trades USING btree (token_mint, created_at DESC);


--
-- Name: idx_trades_trending_covering; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trades_trending_covering ON public.indexed_trades USING btree (created_at DESC, token_mint) INCLUDE (transaction_type, current_price_in_sol, amount_sol, amount_token);


--
-- Name: idx_user_metrics_token_mint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_metrics_token_mint ON public.user_metrics USING btree (token_mint);


--
-- Name: idx_user_metrics_transaction_type; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_metrics_transaction_type ON public.user_metrics USING btree (transaction_type);


--
-- Name: idx_user_metrics_user_address; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_metrics_user_address ON public.user_metrics USING btree (user_address);


--
-- Name: idx_user_metrics_user_token; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_metrics_user_token ON public.user_metrics USING btree (user_address, token_mint);


--
-- Name: idx_user_notifications_user_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_notifications_user_created_at ON public.user_notifications USING btree (user_id, created_at DESC, id DESC);


--
-- Name: idx_user_notifications_user_is_read_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_notifications_user_is_read_created_at ON public.user_notifications USING btree (user_id, is_read, created_at DESC, id DESC);


--
-- Name: idx_user_profiles_featured_token; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_profiles_featured_token ON public.user_profiles USING btree (featured_token_mint) WHERE (featured_token_mint IS NOT NULL);


--
-- Name: idx_user_profiles_follower_count; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_profiles_follower_count ON public.user_profiles USING btree (follower_count DESC);


--
-- Name: idx_user_push_devices_user_token; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_user_push_devices_user_token ON public.user_push_devices USING btree (user_id, token);


--
-- Name: idx_username_changes_changed_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_username_changes_changed_at ON public.username_changes USING btree (changed_at DESC);


--
-- Name: idx_username_changes_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_username_changes_user_id ON public.username_changes USING btree (user_id);


--
-- Name: idx_users_account_status_disabled; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_users_account_status_disabled ON public.users USING btree (account_status) WHERE ((account_status)::text = 'disabled'::text);


--
-- Name: idx_users_auth_method; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_users_auth_method ON public.users USING btree (auth_method);


--
-- Name: idx_users_deleted_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_users_deleted_at ON public.users USING btree (deleted_at) WHERE (deleted_at IS NULL);


--
-- Name: idx_users_is_banned; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_users_is_banned ON public.users USING btree (is_banned) WHERE (is_banned = true);


--
-- Name: idx_users_platform_code; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_users_platform_code ON public.users USING btree (platform_code_id) WHERE (platform_code_id IS NOT NULL);


--
-- Name: idx_users_privy_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_users_privy_user_id ON public.users USING btree (privy_user_id) WHERE (privy_user_id IS NOT NULL);


--
-- Name: idx_users_server_wallet_address_unique; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_users_server_wallet_address_unique ON public.users USING btree (server_wallet_address) WHERE (server_wallet_address IS NOT NULL);


--
-- Name: idx_users_server_wallet_id_unique; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_users_server_wallet_id_unique ON public.users USING btree (server_wallet_id) WHERE (server_wallet_id IS NOT NULL);


--
-- Name: idx_users_strike_count; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_users_strike_count ON public.users USING btree (moderation_strike_count) WHERE (moderation_strike_count > 0);


--
-- Name: idx_users_username_not_null; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_users_username_not_null ON public.users USING btree (username) WHERE (username IS NOT NULL);


--
-- Name: idx_users_wallet_address_lower_active; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_users_wallet_address_lower_active ON public.users USING btree (lower((wallet_address)::text)) WHERE (deleted_at IS NULL);


--
-- Name: idx_vanity_keypairs_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_vanity_keypairs_created_at ON public.vanity_keypairs USING btree (created_at);


--
-- Name: idx_vanity_keypairs_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_vanity_keypairs_status ON public.vanity_keypairs USING btree (status);


--
-- Name: idx_virtual_pools_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_virtual_pools_created_at ON public.virtual_pools USING btree (created_at DESC);


--
-- Name: idx_virtual_pools_creator; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_virtual_pools_creator ON public.virtual_pools USING btree (creator_address);


--
-- Name: idx_virtual_pools_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_virtual_pools_status ON public.virtual_pools USING btree (status);


--
-- Name: idx_virtual_pools_token_mint; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_virtual_pools_token_mint ON public.virtual_pools USING btree (token_mint);


--
-- Name: device_pins trigger_device_pins_updated_at; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER trigger_device_pins_updated_at BEFORE UPDATE ON public.device_pins FOR EACH ROW EXECUTE FUNCTION public.update_device_pins_updated_at();


--
-- Name: codes update_codes_updated_at; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER update_codes_updated_at BEFORE UPDATE ON public.codes FOR EACH ROW EXECUTE FUNCTION public.update_updated_at_column();


--
-- Name: ohlc_candles update_ohlc_candles_updated_at; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER update_ohlc_candles_updated_at BEFORE UPDATE ON public.ohlc_candles FOR EACH ROW EXECUTE FUNCTION public.update_updated_at_column();


--
-- Name: users update_users_updated_at; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER update_users_updated_at BEFORE UPDATE ON public.users FOR EACH ROW EXECUTE FUNCTION public.update_updated_at_column();


--
-- Name: blocked_users blocked_users_blocked_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.blocked_users
    ADD CONSTRAINT blocked_users_blocked_user_id_fkey FOREIGN KEY (blocked_user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: blocked_users blocked_users_blocker_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.blocked_users
    ADD CONSTRAINT blocked_users_blocker_id_fkey FOREIGN KEY (blocker_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: browse_home_tokens browse_home_tokens_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.browse_home_tokens
    ADD CONSTRAINT browse_home_tokens_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: browse_home_tokens browse_home_tokens_updated_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.browse_home_tokens
    ADD CONSTRAINT browse_home_tokens_updated_by_fkey FOREIGN KEY (updated_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: codes codes_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.codes
    ADD CONSTRAINT codes_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: device_pins device_pins_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.device_pins
    ADD CONSTRAINT device_pins_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: follows follows_follower_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.follows
    ADD CONSTRAINT follows_follower_id_fkey FOREIGN KEY (follower_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: follows follows_following_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.follows
    ADD CONSTRAINT follows_following_id_fkey FOREIGN KEY (following_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: privy_delegation_events privy_delegation_events_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.privy_delegation_events
    ADD CONSTRAINT privy_delegation_events_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: token_watchlist token_watchlist_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.token_watchlist
    ADD CONSTRAINT token_watchlist_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: trade_idempotency trade_idempotency_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_idempotency
    ADD CONSTRAINT trade_idempotency_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: trade_order_events_v2 trade_order_events_v2_order_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_order_events_v2
    ADD CONSTRAINT trade_order_events_v2_order_id_fkey FOREIGN KEY (order_id) REFERENCES public.trade_orders_v2(order_id) ON DELETE CASCADE;


--
-- Name: trade_orders_v2 trade_orders_v2_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_orders_v2
    ADD CONSTRAINT trade_orders_v2_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: trade_outbox_v2 trade_outbox_v2_event_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_outbox_v2
    ADD CONSTRAINT trade_outbox_v2_event_id_fkey FOREIGN KEY (event_id) REFERENCES public.trade_order_events_v2(event_id) ON DELETE CASCADE;


--
-- Name: trade_outbox_v2 trade_outbox_v2_order_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_outbox_v2
    ADD CONSTRAINT trade_outbox_v2_order_id_fkey FOREIGN KEY (order_id) REFERENCES public.trade_orders_v2(order_id) ON DELETE CASCADE;


--
-- Name: trade_transactions trade_transactions_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trade_transactions
    ADD CONSTRAINT trade_transactions_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: user_notification_settings user_notification_settings_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_notification_settings
    ADD CONSTRAINT user_notification_settings_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: user_notifications user_notifications_actor_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_notifications
    ADD CONSTRAINT user_notifications_actor_user_id_fkey FOREIGN KEY (actor_user_id) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: user_notifications user_notifications_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_notifications
    ADD CONSTRAINT user_notifications_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: user_profiles user_profiles_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_profiles
    ADD CONSTRAINT user_profiles_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: user_push_devices user_push_devices_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_push_devices
    ADD CONSTRAINT user_push_devices_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: username_changes username_changes_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.username_changes
    ADD CONSTRAINT username_changes_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: users users_platform_code_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_platform_code_id_fkey FOREIGN KEY (platform_code_id) REFERENCES public.codes(id) ON DELETE SET NULL;


--
-- PostgreSQL database dump complete
--

