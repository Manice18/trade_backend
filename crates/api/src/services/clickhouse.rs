use std::time::Duration;

use cache::CacheClient;
use chrono::Utc;
use reqwest::header::CONTENT_LENGTH;
use reqwest::Client;
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use serde_json::json;
use shared::AppError;
use trading_stream::{
    OhlcConsumer, OhlcConsumerConfig, RedpandaConfig, TradeConsumer, TradeConsumerConfig,
};
use uuid::Uuid;

const DEFAULT_CLICKHOUSE_HTTP_URL: &str = "http://localhost:8123";
const DEFAULT_CLICKHOUSE_DATABASE: &str = "default";

const CHECKPOINT_OHLC_MS: &str = "clickhouse:v2:checkpoint:ohlc_ms";
const CHECKPOINT_TRADES_MS: &str = "clickhouse:v2:checkpoint:trade_ms";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClickHouseFailureClass {
    Timeout,
    Upstream4xx,
    Upstream5xx,
    NetworkUnavailable,
}

impl ClickHouseFailureClass {
    fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Upstream4xx => "upstream_4xx",
            Self::Upstream5xx => "upstream_5xx",
            Self::NetworkUnavailable => "network_unavailable",
        }
    }
}

#[derive(Clone)]
pub struct ClickHouseClient {
    http: Client,
    base_url: String,
    database: String,
    user: Option<String>,
    password: Option<String>,
    retry_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChartOhlcV2Row {
    pub token_mint: String,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub interval_ms: i64,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub bucket_ts: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
    pub vwap: String,
    pub source: String,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub ingest_ts_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeFillV2Row {
    pub order_id: Option<String>,
    pub signature: String,
    pub token_mint: String,
    pub side: String,
    pub amount_in: String,
    pub amount_out: String,
    pub price: String,
    pub status: String,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub event_ts_ms: i64,
    pub source: String,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub ingest_ts_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserPortfolioSnapshotV2Row {
    pub user_id: Uuid,
    /// For debugging/traceability. Portfolio is computed for `user_id` by summing holdings
    /// across that user's configured wallets in the job.
    pub wallet_address: String,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub bucket_ts: i64,
    pub portfolio_value_usd: f64,
    pub sol_usd_price: f64,
    pub sol_value_usd: f64,
    pub token_value_usd: f64,
    #[serde(default)]
    pub usdc_balance: f64,
    pub source: String,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub ingest_ts_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenHoldingsHourlyV2Row {
    /// Token mint address.
    pub token_mint: String,
    /// Token category for aggregation (e.g. STM-ending vs others).
    pub token_group: String,
    /// Hour bucket timestamp.
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub bucket_ts: i64,
    /// Number of distinct wallet addresses where `token_usd_value > 5` in this hour.
    pub wallet_count: u64,
    /// Sum of USD values across those qualifying wallets.
    pub total_value_usd: f64,
    /// Sum of token UI balances across those qualifying wallets (amount, not value).
    pub total_amount_ui: f64,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub ingest_ts_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MostHeldTokenRow {
    pub token_mint: String,
    #[serde(deserialize_with = "deserialize_u64_from_string_or_number")]
    pub holder_count: u64,
}

/// Precomputed “hot hands” leaderboard row (hourly portfolio job).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotHandsV2Row {
    pub user_id: Uuid,
    pub token_mint: String,
    pub unrealised_pnl_usd: f64,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub bucket_ts: i64,
    #[serde(deserialize_with = "deserialize_i64_from_string_or_number")]
    pub ingest_ts_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopTraderPnlRow {
    #[serde(deserialize_with = "deserialize_u64_from_string_or_number")]
    pub rank: u64,
    pub user_id: Uuid,
    pub pnl_sol: f64,
    pub pnl_usd: f64,
}

fn deserialize_i64_from_string_or_number<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum IntLike {
        Number(i64),
        String(String),
    }

    match IntLike::deserialize(deserializer)? {
        IntLike::Number(value) => Ok(value),
        IntLike::String(value) => value.parse::<i64>().map_err(serde::de::Error::custom),
    }
}

fn deserialize_u64_from_string_or_number<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum UIntLike {
        Number(u64),
        String(String),
    }

    match UIntLike::deserialize(deserializer)? {
        UIntLike::Number(value) => Ok(value),
        UIntLike::String(value) => value.parse::<u64>().map_err(serde::de::Error::custom),
    }
}

/// Keep one row per `bucket_ts`: first row after `ORDER BY bucket_ts ASC, ingest_ts_ms DESC`.
fn dedupe_portfolio_snapshots_by_bucket_ts(
    rows: Vec<UserPortfolioSnapshotV2Row>,
) -> Vec<UserPortfolioSnapshotV2Row> {
    let mut out: Vec<UserPortfolioSnapshotV2Row> = Vec::with_capacity(rows.len());
    for row in rows {
        if out.last().map(|l: &UserPortfolioSnapshotV2Row| l.bucket_ts) != Some(row.bucket_ts) {
            out.push(row);
        }
    }
    out
}

impl ClickHouseClient {
    pub fn from_env() -> Option<Self> {
        let enabled = parse_bool_env("CLICKHOUSE_ENABLED", false);
        if !enabled {
            return None;
        }

        let base_url = std::env::var("CLICKHOUSE_HTTP_URL")
            .unwrap_or_else(|_| DEFAULT_CLICKHOUSE_HTTP_URL.to_string());
        let database = std::env::var("CLICKHOUSE_DATABASE")
            .unwrap_or_else(|_| DEFAULT_CLICKHOUSE_DATABASE.to_string());
        let user = std::env::var("CLICKHOUSE_USER").ok();
        let password = std::env::var("CLICKHOUSE_PASSWORD").ok();
        let retry_count = std::env::var("CLICKHOUSE_RETRY_COUNT")
            .ok()
            .and_then(|raw| raw.parse::<u32>().ok())
            .unwrap_or(2)
            .clamp(0, 5);

        let timeout_secs = std::env::var("CLICKHOUSE_TIMEOUT_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(5)
            .max(1);

        let http = Client::builder()
            .timeout(Duration::from_secs(timeout_secs))
            .build()
            .unwrap_or_else(|_| Client::new());

        Some(Self {
            http,
            base_url,
            database,
            user,
            password,
            retry_count,
        })
    }

    fn with_auth(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match (&self.user, &self.password) {
            (Some(user), Some(password)) => request.basic_auth(user, Some(password)),
            (Some(user), None) => request.basic_auth(user, None::<String>),
            _ => request,
        }
    }

    fn classify_reqwest_error(error: &reqwest::Error) -> ClickHouseFailureClass {
        if error.is_timeout() {
            ClickHouseFailureClass::Timeout
        } else {
            ClickHouseFailureClass::NetworkUnavailable
        }
    }

    fn classify_status(status: reqwest::StatusCode) -> ClickHouseFailureClass {
        if status.is_client_error() {
            ClickHouseFailureClass::Upstream4xx
        } else {
            ClickHouseFailureClass::Upstream5xx
        }
    }

    async fn execute_query(&self, sql: &str) -> Result<(), AppError> {
        let url = format!("{}/", self.base_url.trim_end_matches('/'));
        let mut last_error: Option<AppError> = None;

        for attempt in 0..=self.retry_count {
            let request = self
                .http
                .post(&url)
                .query(&[("query", sql)])
                .body(String::new())
                .header(CONTENT_LENGTH, "0")
                .header("X-ClickHouse-Format", "JSONEachRow");
            let response = self.with_auth(request).send().await;

            match response {
                Ok(response) if response.status().is_success() => return Ok(()),
                Ok(response) => {
                    let status = response.status();
                    let class = Self::classify_status(status);
                    let body = response.text().await.unwrap_or_default();
                    let err = AppError::ServiceUnavailable(format!(
                        "clickhouse_failure_class={}; operation=query; status={status}; body={body}",
                        class.as_str()
                    ));
                    let retryable = status.is_server_error();
                    if retryable && attempt < self.retry_count {
                        last_error = Some(err);
                        tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    return Err(err);
                }
                Err(error) => {
                    let class = Self::classify_reqwest_error(&error);
                    let err = AppError::ServiceUnavailable(format!(
                        "clickhouse_failure_class={}; operation=query; error={error}",
                        class.as_str()
                    ));
                    if attempt < self.retry_count {
                        last_error = Some(err);
                        tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    return Err(err);
                }
            }
        }

        Err(last_error.unwrap_or_else(|| {
            AppError::ServiceUnavailable(
                "clickhouse_failure_class=network_unavailable; operation=query; exhausted retries"
                    .to_string(),
            )
        }))
    }

    pub async fn ensure_schema(&self) -> Result<(), AppError> {
        let create_ohlc = format!(
            "
            CREATE TABLE IF NOT EXISTS {}.chart_ohlc_v2 (
                token_mint String,
                interval_ms Int64,
                bucket_ts Int64,
                open String,
                high String,
                low String,
                close String,
                volume String,
                vwap String,
                source String,
                ingest_ts_ms Int64
            ) ENGINE = ReplacingMergeTree(ingest_ts_ms)
            ORDER BY (token_mint, interval_ms, bucket_ts)
            ",
            self.database
        );

        let create_fills = format!(
            "
            CREATE TABLE IF NOT EXISTS {}.trade_fills_v2 (
                order_id Nullable(String),
                signature String,
                token_mint String,
                side String,
                amount_in String,
                amount_out String,
                price String,
                status String,
                event_ts_ms Int64,
                source String,
                ingest_ts_ms Int64
            ) ENGINE = ReplacingMergeTree(ingest_ts_ms)
            ORDER BY (token_mint, signature, event_ts_ms)
            ",
            self.database
        );

        let create_user_portfolio_snapshots = format!(
            "
            CREATE TABLE IF NOT EXISTS {}.user_portfolio_snapshots_v2 (
                user_id UUID,
                wallet_address String,
                bucket_ts Int64,
                portfolio_value_usd Float64,
                sol_usd_price Float64,
                sol_value_usd Float64,
                token_value_usd Float64,
                usdc_balance Float64,
                source String,
                ingest_ts_ms Int64
            ) ENGINE = ReplacingMergeTree(ingest_ts_ms)
            ORDER BY (user_id, bucket_ts)
            ",
            self.database
        );

        let create_token_holdings_hourly = format!(
            "
            CREATE TABLE IF NOT EXISTS {}.token_holdings_hourly_v2 (
                token_mint String,
                token_group String,
                bucket_ts Int64,
                wallet_count UInt64,
                total_value_usd Float64,
                total_amount_ui Float64,
                ingest_ts_ms Int64
            ) ENGINE = ReplacingMergeTree(ingest_ts_ms)
            ORDER BY (token_mint, token_group, bucket_ts)
            ",
            self.database
        );

        let create_hot_hands = format!(
            "
            CREATE TABLE IF NOT EXISTS {}.hot_hands_v2 (
                user_id UUID,
                token_mint String,
                unrealised_pnl_usd Float64,
                bucket_ts Int64,
                ingest_ts_ms Int64
            ) ENGINE = ReplacingMergeTree(ingest_ts_ms)
            ORDER BY (bucket_ts, user_id)
            ",
            self.database
        );

        self.execute_query(&create_ohlc).await?;
        self.execute_query(&create_fills).await?;
        self.execute_query(&create_user_portfolio_snapshots).await?;
        self.execute_query(&format!(
            "ALTER TABLE {}.user_portfolio_snapshots_v2 ADD COLUMN IF NOT EXISTS usdc_balance Float64 DEFAULT 0",
            self.database
        ))
        .await?;
        self.execute_query(&create_token_holdings_hourly).await?;
        self.execute_query(&create_hot_hands).await?;

        Ok(())
    }

    async fn insert_json_each_row<T: Serialize>(
        &self,
        table_name: &str,
        rows: &[T],
    ) -> Result<(), AppError> {
        if rows.is_empty() {
            return Ok(());
        }

        let payload = rows
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| AppError::Internal(format!("Failed to serialize ClickHouse row: {e}")))?
            .join("\n");

        let query = format!(
            "INSERT INTO {}.{} FORMAT JSONEachRow",
            self.database, table_name
        );
        let url = format!("{}/", self.base_url.trim_end_matches('/'));
        let mut last_error: Option<AppError> = None;

        for attempt in 0..=self.retry_count {
            let request = self
                .http
                .post(&url)
                .query(&[("query", query.as_str())])
                .body(payload.clone())
                .header("Content-Type", "text/plain; charset=utf-8");
            let response = self.with_auth(request).send().await;

            match response {
                Ok(response) if response.status().is_success() => return Ok(()),
                Ok(response) => {
                    let status = response.status();
                    let class = Self::classify_status(status);
                    let body = response.text().await.unwrap_or_default();
                    let err = AppError::ServiceUnavailable(format!(
                        "clickhouse_failure_class={}; operation=insert; table={table_name}; status={status}; body={body}",
                        class.as_str()
                    ));
                    let retryable = status.is_server_error();
                    if retryable && attempt < self.retry_count {
                        last_error = Some(err);
                        tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    return Err(err);
                }
                Err(error) => {
                    let class = Self::classify_reqwest_error(&error);
                    let err = AppError::ServiceUnavailable(format!(
                        "clickhouse_failure_class={}; operation=insert; table={table_name}; error={error}",
                        class.as_str()
                    ));
                    if attempt < self.retry_count {
                        last_error = Some(err);
                        tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    return Err(err);
                }
            }
        }

        Err(last_error.unwrap_or_else(|| {
            AppError::ServiceUnavailable(format!(
                "clickhouse_failure_class=network_unavailable; operation=insert; table={table_name}; exhausted retries"
            ))
        }))
    }

    async fn query_json_each_row<T: DeserializeOwned>(
        &self,
        sql: &str,
    ) -> Result<Vec<T>, AppError> {
        let url = format!("{}/", self.base_url.trim_end_matches('/'));
        let mut last_error: Option<AppError> = None;

        for attempt in 0..=self.retry_count {
            // Send SQL in the POST body (not `?query=`), so long / multiline queries are not
            // subject to URL length limits or query-string encoding issues (proxies, etc.).
            // Do not set `X-ClickHouse-Format` here: callers embed `FORMAT JSONEachRow` in SQL.
            // Sending both can make ClickHouse reject the request on some versions.
            let request = self
                .http
                .post(&url)
                .body(sql.to_string())
                .header("Content-Type", "text/plain; charset=utf-8");
            let response = self.with_auth(request).send().await;

            match response {
                Ok(response) if response.status().is_success() => {
                    let body = response.text().await.map_err(|error| {
                        AppError::ServiceUnavailable(format!(
                            "clickhouse_failure_class={}; operation=query_read; error={error}",
                            ClickHouseFailureClass::NetworkUnavailable.as_str()
                        ))
                    })?;

                    let mut rows = Vec::new();
                    for line in body.lines().filter(|line| !line.trim().is_empty()) {
                        let row = serde_json::from_str::<T>(line).map_err(|error| {
                            AppError::Internal(format!(
                                "Failed to deserialize ClickHouse JSONEachRow payload: {error}"
                            ))
                        })?;
                        rows.push(row);
                    }
                    return Ok(rows);
                }
                Ok(response) => {
                    let status = response.status();
                    let class = Self::classify_status(status);
                    let body = response.text().await.unwrap_or_default();
                    let err = AppError::ServiceUnavailable(format!(
                        "clickhouse_failure_class={}; operation=query_read; status={status}; body={body}",
                        class.as_str()
                    ));
                    if status.is_server_error() && attempt < self.retry_count {
                        last_error = Some(err);
                        tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    return Err(err);
                }
                Err(error) => {
                    let class = Self::classify_reqwest_error(&error);
                    let err = AppError::ServiceUnavailable(format!(
                        "clickhouse_failure_class={}; operation=query_read; error={error}",
                        class.as_str()
                    ));
                    if attempt < self.retry_count {
                        last_error = Some(err);
                        tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    return Err(err);
                }
            }
        }

        Err(last_error.unwrap_or_else(|| {
            AppError::ServiceUnavailable(
                "clickhouse_failure_class=network_unavailable; operation=query_read; exhausted retries"
                    .to_string(),
            )
        }))
    }

    pub async fn insert_chart_ohlc_rows(&self, rows: &[ChartOhlcV2Row]) -> Result<(), AppError> {
        self.insert_json_each_row("chart_ohlc_v2", rows).await
    }

    pub async fn insert_trade_fill_rows(&self, rows: &[TradeFillV2Row]) -> Result<(), AppError> {
        self.insert_json_each_row("trade_fills_v2", rows).await
    }

    pub async fn insert_user_portfolio_snapshot_rows(
        &self,
        rows: &[UserPortfolioSnapshotV2Row],
    ) -> Result<(), AppError> {
        self.insert_json_each_row("user_portfolio_snapshots_v2", rows)
            .await
    }

    pub async fn insert_token_holdings_hourly_rows(
        &self,
        rows: &[TokenHoldingsHourlyV2Row],
    ) -> Result<(), AppError> {
        self.insert_json_each_row("token_holdings_hourly_v2", rows)
            .await
    }

    pub async fn insert_hot_hands_rows(&self, rows: &[HotHandsV2Row]) -> Result<(), AppError> {
        self.insert_json_each_row("hot_hands_v2", rows).await
    }

    /// Latest hourly hot-hands snapshot (same `bucket_ts` as portfolio job).
    ///
    /// Deduplicates by `user_id`: `ReplacingMergeTree` does not remove duplicate keys until
    /// background merge, and the job may insert more than once per bucket — we keep the row
    /// with the greatest `ingest_ts_ms` per user.
    pub async fn fetch_latest_hot_hands(
        &self,
        limit: usize,
    ) -> Result<Vec<HotHandsV2Row>, AppError> {
        // CH 24.8 rejects mixed aggregate patterns here (ILLEGAL_AGGREGATION), so we use
        // window functions only:
        // 1) keep latest ingest per user,
        // 2) then keep highest unrealized PnL per token_mint.
        let sql = format!(
            "
            SELECT
                user_id,
                token_mint,
                unrealised_pnl_usd,
                bucket_ts,
                ingest_ts_ms
            FROM (
                SELECT
                    *,
                    row_number() OVER (
                        PARTITION BY token_mint
                        ORDER BY unrealised_pnl_usd DESC, ingest_ts_ms DESC, user_id ASC
                    ) AS _rn_token
                FROM (
                    SELECT user_id, token_mint, unrealised_pnl_usd, bucket_ts, ingest_ts_ms
                    FROM (
                        SELECT
                            user_id,
                            token_mint,
                            unrealised_pnl_usd,
                            bucket_ts,
                            ingest_ts_ms,
                            row_number() OVER (
                                PARTITION BY user_id
                                ORDER BY ingest_ts_ms DESC, token_mint ASC
                            ) AS _rn_user
                        FROM (
                            SELECT user_id, token_mint, unrealised_pnl_usd, bucket_ts, ingest_ts_ms
                            FROM {}.hot_hands_v2
                            WHERE bucket_ts = (SELECT max(bucket_ts) FROM {}.hot_hands_v2)
                        ) AS hh
                    ) AS by_user
                    WHERE _rn_user = 1
                ) AS by_token
            ) AS ranked
            WHERE _rn_token = 1
            ORDER BY unrealised_pnl_usd DESC, user_id ASC
            LIMIT {}
            FORMAT JSONEachRow
            ",
            self.database, self.database, limit
        );

        self.query_json_each_row::<HotHandsV2Row>(&sql).await
    }

    /// Fetch token holder counts derived from hourly wallet aggregation within a window.
    ///
    /// `holder_count` is the maximum observed `wallet_count` for the token in the time window.
    pub async fn fetch_most_held_tokens(
        &self,
        from_bucket_ts: i64,
        as_of_bucket_ts: i64,
        limit: usize,
    ) -> Result<Vec<MostHeldTokenRow>, AppError> {
        let sql = format!(
            "
            SELECT
                token_mint,
                toUInt64(max(wallet_count)) AS holder_count
            FROM {}.token_holdings_hourly_v2
            WHERE bucket_ts >= {}
              AND bucket_ts <= {}
            GROUP BY token_mint
            HAVING holder_count > 0
            ORDER BY holder_count DESC, token_mint ASC
            LIMIT {}
            FORMAT JSONEachRow
            ",
            self.database, from_bucket_ts, as_of_bucket_ts, limit
        );

        self.query_json_each_row::<MostHeldTokenRow>(&sql).await
    }

    /// Fetch top traders by PnL over a timeframe derived from hourly `user_portfolio_snapshots_v2`.
    ///
    /// If `from_bucket_ts` is `None`, computes "all time" as:
    /// - start = each user's earliest observed bucket_ts <= `as_of_bucket_ts`
    /// - end = each user's snapshot at `as_of_bucket_ts`
    ///
    /// Returns ranks computed across the full ordered set for the timeframe (even if `cursor` filters).
    pub async fn fetch_top_traders_pnl_timeframe(
        &self,
        from_bucket_ts: Option<i64>,
        as_of_bucket_ts: i64,
        limit: usize,
        cursor: Option<(f64, Uuid)>,
    ) -> Result<Vec<TopTraderPnlRow>, AppError> {
        let cursor_filter = match cursor {
            Some((cursor_pnl_sol, cursor_user_id)) => format!(
                "pnl_sol < toFloat64({cursor_pnl_sol}) OR (pnl_sol = toFloat64({cursor_pnl_sol}) AND user_id > toUUID('{cursor_user_id}'))"
            ),
            None => "1".to_string(),
        };

        let fetch_limit = limit + 1;

        let sql = match from_bucket_ts {
            Some(from_ts) => format!(
                "
                SELECT
                  rank,
                  user_id,
                  pnl_sol,
                  pnl_usd
                FROM
                (
                  SELECT
                    user_id,
                    pnl_usd,
                    pnl_sol,
                    row_number() OVER (ORDER BY pnl_sol DESC, user_id ASC) AS rank
                  FROM
                  (
                    SELECT
                      user_id,
                      (end_value_usd - start_value_usd) AS pnl_usd,
                      (end_value_usd - start_value_usd) / NULLIF(end_sol_usd_price, 0) AS pnl_sol
                    FROM
                    (
                      SELECT
                        user_id,
                        maxIf(portfolio_value_usd, bucket_ts = {as_of_bucket_ts}) AS end_value_usd,
                        maxIf(portfolio_value_usd, bucket_ts = {from_ts}) AS start_value_usd,
                        maxIf(sol_usd_price, bucket_ts = {as_of_bucket_ts}) AS end_sol_usd_price
                      FROM {db}.user_portfolio_snapshots_v2 FINAL
                      WHERE bucket_ts IN ({as_of_bucket_ts}, {from_ts})
                      GROUP BY user_id
                    )
                    WHERE start_value_usd IS NOT NULL
                      AND end_value_usd IS NOT NULL
                      AND end_sol_usd_price > 0
                      AND (end_value_usd - start_value_usd) != 0
                  )
                )
                WHERE {cursor_filter}
                ORDER BY pnl_sol DESC, user_id ASC
                LIMIT {fetch_limit}
                FORMAT JSONEachRow
                ",
                as_of_bucket_ts = as_of_bucket_ts,
                from_ts = from_ts,
                cursor_filter = cursor_filter,
                fetch_limit = fetch_limit,
                db = self.database,
            ),
            None => format!(
                "
                SELECT
                  rank,
                  user_id,
                  pnl_sol,
                  pnl_usd
                FROM
                (
                  SELECT
                    user_id,
                    pnl_usd,
                    pnl_sol,
                    row_number() OVER (ORDER BY pnl_sol DESC, user_id ASC) AS rank
                  FROM
                  (
                    SELECT
                      user_id,
                      (end_value_usd - start_value_usd) AS pnl_usd,
                      (end_value_usd - start_value_usd) / NULLIF(end_sol_usd_price, 0) AS pnl_sol
                    FROM
                    (
                      SELECT
                        user_id,
                        argMin(portfolio_value_usd, bucket_ts) AS start_value_usd,
                        maxIf(portfolio_value_usd, bucket_ts = {as_of_bucket_ts}) AS end_value_usd,
                        maxIf(sol_usd_price, bucket_ts = {as_of_bucket_ts}) AS end_sol_usd_price
                      FROM {db}.user_portfolio_snapshots_v2 FINAL
                      WHERE bucket_ts <= {as_of_bucket_ts}
                      GROUP BY user_id
                    )
                    WHERE start_value_usd IS NOT NULL
                      AND end_value_usd IS NOT NULL
                      AND end_sol_usd_price > 0
                      AND (end_value_usd - start_value_usd) != 0
                  )
                )
                WHERE {cursor_filter}
                ORDER BY pnl_sol DESC, user_id ASC
                LIMIT {fetch_limit}
                FORMAT JSONEachRow
                ",
                as_of_bucket_ts = as_of_bucket_ts,
                cursor_filter = cursor_filter,
                fetch_limit = fetch_limit,
                db = self.database,
            ),
        };

        self.query_json_each_row::<TopTraderPnlRow>(&sql).await
    }

    /// Fetch an individual user's PnL + rank for a timeframe.
    ///
    /// Rank is computed across the full ordered set for the selected window
    /// (not affected by `limit` / cursor pagination).
    pub async fn fetch_user_top_trader_rank_pnl_timeframe(
        &self,
        user_id: Uuid,
        from_bucket_ts: Option<i64>,
        as_of_bucket_ts: i64,
    ) -> Result<Option<TopTraderPnlRow>, AppError> {
        let sql = match from_bucket_ts {
            Some(from_ts) => format!(
                "
                SELECT
                    rank,
                    user_id,
                    pnl_sol,
                    pnl_usd
                FROM
                (
                    SELECT
                        user_id,
                        pnl_usd,
                        pnl_sol,
                        row_number() OVER (ORDER BY pnl_sol DESC, user_id ASC) AS rank
                    FROM
                    (
                        SELECT
                            user_id,
                            (end_value_usd - start_value_usd) AS pnl_usd,
                            (end_value_usd - start_value_usd) / NULLIF(end_sol_usd_price, 0) AS pnl_sol
                        FROM
                        (
                            SELECT
                                user_id,
                                maxIf(portfolio_value_usd, bucket_ts = {as_of_bucket_ts}) AS end_value_usd,
                                maxIf(portfolio_value_usd, bucket_ts = {from_ts}) AS start_value_usd,
                                maxIf(sol_usd_price, bucket_ts = {as_of_bucket_ts}) AS end_sol_usd_price
                            FROM {db}.user_portfolio_snapshots_v2 FINAL
                            WHERE bucket_ts IN ({as_of_bucket_ts}, {from_ts})
                            GROUP BY user_id
                        )
                        WHERE start_value_usd IS NOT NULL
                          AND end_value_usd IS NOT NULL
                          AND end_sol_usd_price > 0
                          AND (end_value_usd - start_value_usd) != 0
                    )
                )
                WHERE user_id = toUUID('{user_id}')
                FORMAT JSONEachRow
                ",
                as_of_bucket_ts = as_of_bucket_ts,
                from_ts = from_ts,
                user_id = user_id,
                db = self.database,
            ),
            None => format!(
                "
                SELECT
                    rank,
                    user_id,
                    pnl_sol,
                    pnl_usd
                FROM
                (
                    SELECT
                        user_id,
                        pnl_usd,
                        pnl_sol,
                        row_number() OVER (ORDER BY pnl_sol DESC, user_id ASC) AS rank
                    FROM
                    (
                        SELECT
                            user_id,
                            (end_value_usd - start_value_usd) AS pnl_usd,
                            (end_value_usd - start_value_usd) / NULLIF(end_sol_usd_price, 0) AS pnl_sol
                        FROM
                        (
                            SELECT
                                user_id,
                                argMin(portfolio_value_usd, bucket_ts) AS start_value_usd,
                                maxIf(portfolio_value_usd, bucket_ts = {as_of_bucket_ts}) AS end_value_usd,
                                maxIf(sol_usd_price, bucket_ts = {as_of_bucket_ts}) AS end_sol_usd_price
                            FROM {db}.user_portfolio_snapshots_v2 FINAL
                            WHERE bucket_ts <= {as_of_bucket_ts}
                            GROUP BY user_id
                        )
                        WHERE start_value_usd IS NOT NULL
                          AND end_value_usd IS NOT NULL
                          AND end_sol_usd_price > 0
                          AND (end_value_usd - start_value_usd) != 0
                    )
                )
                WHERE user_id = toUUID('{user_id}')
                FORMAT JSONEachRow
                ",
                as_of_bucket_ts = as_of_bucket_ts,
                user_id = user_id,
                db = self.database,
            ),
        };

        let mut rows = self.query_json_each_row::<TopTraderPnlRow>(&sql).await?;
        Ok(rows.pop())
    }

    pub async fn fetch_user_latest_portfolio_snapshot(
        &self,
        user_id: Uuid,
    ) -> Result<Option<UserPortfolioSnapshotV2Row>, AppError> {
        let sql = format!(
            "
            SELECT
                user_id,
                wallet_address,
                bucket_ts,
                portfolio_value_usd,
                sol_usd_price,
                sol_value_usd,
                token_value_usd,
                usdc_balance,
                source,
                ingest_ts_ms
            FROM
                {}.user_portfolio_snapshots_v2
            PREWHERE user_id = '{}'
            ORDER BY bucket_ts DESC
            LIMIT 1
            FORMAT JSONEachRow
            ",
            self.database, user_id
        );

        let mut rows = self
            .query_json_each_row::<UserPortfolioSnapshotV2Row>(&sql)
            .await?;
        Ok(rows.pop())
    }

    /// Hourly portfolio snapshots for `user_id` in `[from_bucket_ts, as_of_bucket_ts]` (inclusive).
    /// Deduplicates `bucket_ts` using latest `ingest_ts_ms` (ReplacingMergeTree semantics).
    ///
    /// Uses a plain `SELECT` + `ORDER BY` and dedupes in Rust instead of `GROUP BY`/`argMax`, so the
    /// same query shape works reliably across ClickHouse versions (aggregate queries were failing
    /// HTTP while the simple `LIMIT 1` snapshot query succeeded).
    pub async fn fetch_user_portfolio_snapshots_in_range(
        &self,
        user_id: Uuid,
        from_bucket_ts: Option<i64>,
        as_of_bucket_ts: i64,
    ) -> Result<Vec<UserPortfolioSnapshotV2Row>, AppError> {
        let filter = match from_bucket_ts {
            Some(from) => format!(
                "user_id = '{}' AND bucket_ts >= {} AND bucket_ts <= {}",
                user_id, from, as_of_bucket_ts
            ),
            None => format!(
                "user_id = '{}' AND bucket_ts <= {}",
                user_id, as_of_bucket_ts
            ),
        };

        let sql = format!(
            "
            SELECT
                user_id,
                wallet_address,
                bucket_ts,
                portfolio_value_usd,
                sol_usd_price,
                sol_value_usd,
                token_value_usd,
                usdc_balance,
                source,
                ingest_ts_ms
            FROM {}.user_portfolio_snapshots_v2
            WHERE {}
            ORDER BY bucket_ts ASC, ingest_ts_ms DESC
            FORMAT JSONEachRow
            ",
            self.database, filter
        );

        let rows = self
            .query_json_each_row::<UserPortfolioSnapshotV2Row>(&sql)
            .await?;
        Ok(dedupe_portfolio_snapshots_by_bucket_ts(rows))
    }

    /// Portfolio snapshots are stored on **hourly** `bucket_ts` boundaries.
    ///
    /// Rolling window: for a given label we return the inclusive lower bound such that
    /// `[from, as_of]` contains **exactly** `N` hourly buckets ending at `as_of_bucket_ts`
    /// (`from = as_of - (N - 1) * hour_ms`). This avoids the old off-by-one where
    /// `as_of - 24h` plus inclusive endpoints yielded 25 hourly bars for "24h".
    pub fn portfolio_window_range_ms(as_of_bucket_ts: i64, window: &str) -> Option<Option<i64>> {
        const HOUR_MS: i64 = 60 * 60 * 1000;
        let rolling_from = |hour_count: i64| {
            as_of_bucket_ts.saturating_sub(hour_count.saturating_sub(1).saturating_mul(HOUR_MS))
        };
        match window {
            "24h" => Some(Some(rolling_from(24))),
            "1W" => Some(Some(rolling_from(7 * 24))),
            "1M" => Some(Some(rolling_from(30 * 24))),
            "6M" => Some(Some(rolling_from(180 * 24))),
            "ALL" => Some(None),
            _ => None,
        }
    }

    pub async fn fetch_chart_ohlc_history(
        &self,
        token_mint: &str,
        interval_ms: i64,
        from: Option<i64>,
        to: Option<i64>,
        limit: i64,
    ) -> Result<Vec<ChartOhlcV2Row>, AppError> {
        let token_mint = token_mint.replace('\'', "''");
        let mut filters = vec![
            format!("token_mint = '{}'", token_mint),
            format!("interval_ms = {}", interval_ms),
        ];
        if let Some(from) = from {
            filters.push(format!("bucket_ts >= {}", from));
        }
        if let Some(to) = to {
            filters.push(format!("bucket_ts <= {}", to));
        }

        let sql = format!(
            "
            SELECT token_mint, interval_ms, bucket_ts, open, high, low, close, volume, vwap, source, latest_ingest_ts_ms AS ingest_ts_ms
            FROM (
                SELECT
                    token_mint,
                    interval_ms,
                    bucket_ts,
                    argMax(open, ingest_ts_ms) AS open,
                    argMax(high, ingest_ts_ms) AS high,
                    argMax(low, ingest_ts_ms) AS low,
                    argMax(close, ingest_ts_ms) AS close,
                    argMax(volume, ingest_ts_ms) AS volume,
                    argMax(vwap, ingest_ts_ms) AS vwap,
                    argMax(source, ingest_ts_ms) AS source,
                    max(ingest_ts_ms) AS latest_ingest_ts_ms
                FROM {}.chart_ohlc_v2
                WHERE {}
                GROUP BY token_mint, interval_ms, bucket_ts
                ORDER BY bucket_ts DESC
                LIMIT {}
            )
            ORDER BY bucket_ts ASC
            FORMAT JSONEachRow
            ",
            self.database,
            filters.join(" AND "),
            limit.max(1)
        );

        self.query_json_each_row(&sql).await
    }

    pub async fn ingest_ohlc_from_postgres(
        &self,
        db_manager: &db::DatabaseManager,
        cache_client: Option<&CacheClient>,
    ) -> Result<usize, AppError> {
        let backfill_ms = std::env::var("CLICKHOUSE_OHLC_BACKFILL_MS")
            .ok()
            .and_then(|raw| raw.parse::<i64>().ok())
            .unwrap_or(3_600_000)
            .max(60_000);

        let mut checkpoint_ms = load_checkpoint(cache_client, CHECKPOINT_OHLC_MS)
            .await
            .unwrap_or_else(|| Utc::now().timestamp_millis().saturating_sub(backfill_ms));

        let batch_size = std::env::var("CLICKHOUSE_INGEST_BATCH_SIZE")
            .ok()
            .and_then(|raw| raw.parse::<i64>().ok())
            .unwrap_or(1000)
            .clamp(100, 10_000);

        let rows = sqlx::query(
            r#"
            SELECT
                pair,
                interval_ms,
                bucket_ts,
                open,
                high,
                low,
                close,
                volume,
                vwap,
                (EXTRACT(EPOCH FROM updated_at) * 1000)::BIGINT AS updated_at_ms
            FROM ohlc_candles
            WHERE (EXTRACT(EPOCH FROM updated_at) * 1000)::BIGINT > $1
            ORDER BY updated_at ASC
            LIMIT $2
            "#,
        )
        .bind(checkpoint_ms)
        .bind(batch_size)
        .fetch_all(db_manager.read_pool())
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to query OHLC for ClickHouse ingest: {e}"))
        })?;

        if rows.is_empty() {
            return Ok(0);
        }

        let ingest_ts_ms = Utc::now().timestamp_millis();
        let mut payload = Vec::with_capacity(rows.len());
        let mut max_checkpoint = checkpoint_ms;

        for row in rows {
            let updated_at_ms = row.get::<i64, _>("updated_at_ms");
            max_checkpoint = max_checkpoint.max(updated_at_ms);

            payload.push(ChartOhlcV2Row {
                token_mint: row.get::<String, _>("pair"),
                interval_ms: row.get::<i64, _>("interval_ms"),
                bucket_ts: row.get::<i64, _>("bucket_ts"),
                open: row.get::<rust_decimal::Decimal, _>("open").to_string(),
                high: row.get::<rust_decimal::Decimal, _>("high").to_string(),
                low: row.get::<rust_decimal::Decimal, _>("low").to_string(),
                close: row.get::<rust_decimal::Decimal, _>("close").to_string(),
                volume: row.get::<rust_decimal::Decimal, _>("volume").to_string(),
                vwap: row.get::<rust_decimal::Decimal, _>("vwap").to_string(),
                source: "internal".to_string(),
                ingest_ts_ms,
            });
        }

        self.insert_chart_ohlc_rows(&payload).await?;

        checkpoint_ms = max_checkpoint;
        save_checkpoint(cache_client, CHECKPOINT_OHLC_MS, checkpoint_ms).await;

        Ok(payload.len())
    }

    pub async fn ingest_trade_fills_from_postgres(
        &self,
        db_manager: &db::DatabaseManager,
        cache_client: Option<&CacheClient>,
    ) -> Result<usize, AppError> {
        let backfill_ms = std::env::var("CLICKHOUSE_TRADES_BACKFILL_MS")
            .ok()
            .and_then(|raw| raw.parse::<i64>().ok())
            .unwrap_or(3_600_000)
            .max(60_000);

        let mut checkpoint_ms = load_checkpoint(cache_client, CHECKPOINT_TRADES_MS)
            .await
            .unwrap_or_else(|| Utc::now().timestamp_millis().saturating_sub(backfill_ms));

        let batch_size = std::env::var("CLICKHOUSE_INGEST_BATCH_SIZE")
            .ok()
            .and_then(|raw| raw.parse::<i64>().ok())
            .unwrap_or(1000)
            .clamp(100, 10_000);

        let rows = sqlx::query(
            r#"
            SELECT
                id,
                transaction_hash,
                token_mint,
                transaction_type,
                amount_sol,
                amount_token,
                current_price_in_sol,
                (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT AS created_at_ms
            FROM indexed_trades
            WHERE (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT > $1
            ORDER BY created_at ASC
            LIMIT $2
            "#,
        )
        .bind(checkpoint_ms)
        .bind(batch_size)
        .fetch_all(db_manager.read_pool())
        .await
        .map_err(|e| {
            AppError::Internal(format!("Failed to query trades for ClickHouse ingest: {e}"))
        })?;

        if rows.is_empty() {
            return Ok(0);
        }

        let ingest_ts_ms = Utc::now().timestamp_millis();
        let mut payload = Vec::with_capacity(rows.len());
        let mut max_checkpoint = checkpoint_ms;

        for row in rows {
            let event_ts_ms = row.get::<i64, _>("created_at_ms");
            max_checkpoint = max_checkpoint.max(event_ts_ms);

            payload.push(TradeFillV2Row {
                order_id: None,
                signature: row.get::<String, _>("transaction_hash"),
                token_mint: row.get::<String, _>("token_mint"),
                side: row.get::<String, _>("transaction_type"),
                amount_in: row
                    .get::<rust_decimal::Decimal, _>("amount_sol")
                    .to_string(),
                amount_out: row
                    .get::<rust_decimal::Decimal, _>("amount_token")
                    .to_string(),
                price: row
                    .get::<rust_decimal::Decimal, _>("current_price_in_sol")
                    .to_string(),
                status: "confirmed".to_string(),
                event_ts_ms,
                source: "internal".to_string(),
                ingest_ts_ms,
            });
        }

        self.insert_trade_fill_rows(&payload).await?;

        checkpoint_ms = max_checkpoint;
        save_checkpoint(cache_client, CHECKPOINT_TRADES_MS, checkpoint_ms).await;

        Ok(payload.len())
    }

    pub async fn run_ohlc_ingestion_loop(
        &self,
        db_manager: db::DatabaseManager,
        cache_client: Option<std::sync::Arc<CacheClient>>,
    ) {
        let interval_secs = std::env::var("CLICKHOUSE_OHLC_INGEST_INTERVAL_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(30)
            .max(1);

        tracing::info!(interval_secs, "ClickHouse OHLC ingestion loop started");

        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
        loop {
            ticker.tick().await;
            match self
                .ingest_ohlc_from_postgres(&db_manager, cache_client.as_deref())
                .await
            {
                Ok(count) => {
                    if count > 0 {
                        tracing::debug!(count, "ClickHouse OHLC ingestion batch completed");
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "ClickHouse OHLC ingestion failed");
                }
            }
        }
    }

    pub async fn run_trade_ingestion_loop(
        &self,
        db_manager: db::DatabaseManager,
        cache_client: Option<std::sync::Arc<CacheClient>>,
    ) {
        let interval_secs = std::env::var("CLICKHOUSE_TRADE_INGEST_INTERVAL_SECS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(30)
            .max(1);

        tracing::info!(interval_secs, "ClickHouse trade ingestion loop started");

        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
        loop {
            ticker.tick().await;
            match self
                .ingest_trade_fills_from_postgres(&db_manager, cache_client.as_deref())
                .await
            {
                Ok(count) => {
                    if count > 0 {
                        tracing::debug!(count, "ClickHouse trade ingestion batch completed");
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "ClickHouse trade ingestion failed");
                }
            }
        }
    }

    pub async fn run_ohlc_ingestion_stream_loop(&self) {
        let consumer = match OhlcConsumer::new(
            &RedpandaConfig::from_env(),
            &OhlcConsumerConfig {
                group_id: std::env::var("CLICKHOUSE_OHLC_CONSUMER_GROUP_ID")
                    .unwrap_or_else(|_| "streamfun-clickhouse-ohlc".to_string()),
                ..OhlcConsumerConfig::default()
            },
        ) {
            Ok(consumer) => consumer,
            Err(error) => {
                tracing::warn!(error = %error, "Failed to initialize ClickHouse OHLC consumer");
                return;
            }
        };

        let batch_size = std::env::var("CLICKHOUSE_STREAM_BATCH_SIZE")
            .ok()
            .and_then(|raw| raw.parse::<usize>().ok())
            .unwrap_or(256)
            .max(1);
        let poll_timeout_ms = std::env::var("CLICKHOUSE_STREAM_POLL_TIMEOUT_MS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(250)
            .max(25);

        tracing::info!(
            batch_size,
            poll_timeout_ms,
            "ClickHouse OHLC stream ingestion loop started"
        );

        loop {
            let events = consumer
                .consume_batch(batch_size, Duration::from_millis(poll_timeout_ms))
                .await;
            if events.is_empty() {
                continue;
            }

            let ingest_ts_ms = Utc::now().timestamp_millis();
            let rows: Vec<ChartOhlcV2Row> = events
                .iter()
                .map(|event| ChartOhlcV2Row {
                    token_mint: event.token_mint.clone(),
                    interval_ms: event.interval_ms,
                    bucket_ts: event.bucket_ts,
                    open: event.open.to_string(),
                    high: event.high.to_string(),
                    low: event.low.to_string(),
                    close: event.close.to_string(),
                    volume: event.volume.to_string(),
                    vwap: event.vwap.to_string(),
                    source: "derived_ohlc".to_string(),
                    ingest_ts_ms,
                })
                .collect();

            match self.insert_chart_ohlc_rows(&rows).await {
                Ok(()) => {
                    if let Err(error) = consumer.commit().await {
                        tracing::warn!(error = %error, "Failed to commit ClickHouse OHLC offsets");
                    }
                }
                Err(error) => {
                    tracing::warn!(error = %error, "ClickHouse OHLC stream ingestion failed");
                }
            }
        }
    }

    pub async fn run_trade_fill_ingestion_stream_loop(&self) {
        let consumer = match TradeConsumer::new(
            &RedpandaConfig::from_env(),
            &TradeConsumerConfig {
                group_id: std::env::var("CLICKHOUSE_TRADE_FILL_CONSUMER_GROUP_ID")
                    .unwrap_or_else(|_| "streamfun-clickhouse-trade-fills".to_string()),
                ..TradeConsumerConfig::default()
            },
        ) {
            Ok(consumer) => consumer,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "Failed to initialize ClickHouse trade fill consumer"
                );
                return;
            }
        };

        let batch_size = std::env::var("CLICKHOUSE_STREAM_BATCH_SIZE")
            .ok()
            .and_then(|raw| raw.parse::<usize>().ok())
            .unwrap_or(256)
            .max(1);
        let poll_timeout_ms = std::env::var("CLICKHOUSE_STREAM_POLL_TIMEOUT_MS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(250)
            .max(25);

        tracing::info!(
            batch_size,
            poll_timeout_ms,
            "ClickHouse trade fill stream ingestion loop started"
        );

        loop {
            let events = consumer
                .consume_batch(batch_size, Duration::from_millis(poll_timeout_ms))
                .await;
            if events.is_empty() {
                continue;
            }

            let ingest_ts_ms = Utc::now().timestamp_millis();
            let rows: Vec<TradeFillV2Row> = events
                .iter()
                .map(|event| TradeFillV2Row {
                    order_id: event.order_id.clone(),
                    signature: event.transaction_hash.clone(),
                    token_mint: event.token_mint.clone(),
                    side: event.transaction_type.to_string(),
                    amount_in: event.amount_sol.to_string(),
                    amount_out: event.amount_token.to_string(),
                    price: event.price_sol.to_string(),
                    status: "confirmed".to_string(),
                    event_ts_ms: event.timestamp_ms,
                    source: "redpanda_raw_trade".to_string(),
                    ingest_ts_ms,
                })
                .collect();

            match self.insert_trade_fill_rows(&rows).await {
                Ok(()) => {
                    if let Err(error) = consumer.commit().await {
                        tracing::warn!(error = %error, "Failed to commit ClickHouse trade fill offsets");
                    }
                }
                Err(error) => {
                    tracing::warn!(error = %error, "ClickHouse trade fill stream ingestion failed");
                }
            }
        }
    }
}

fn parse_bool_env(key: &str, default: bool) -> bool {
    std::env::var(key)
        .map(|raw| {
            matches!(
                raw.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(default)
}

async fn load_checkpoint(cache_client: Option<&CacheClient>, key: &str) -> Option<i64> {
    let cache = cache_client?;
    match cache.get::<i64>(key).await {
        Ok(value) => value,
        Err(e) => {
            tracing::debug!(error = %e, key = key, "Failed to load ClickHouse checkpoint");
            None
        }
    }
}

async fn save_checkpoint(cache_client: Option<&CacheClient>, key: &str, value: i64) {
    let Some(cache) = cache_client else {
        return;
    };

    if let Err(e) = cache
        .set(key, &json!(value), Duration::from_secs(60 * 60 * 24 * 30))
        .await
    {
        tracing::debug!(
            error = %e,
            key = key,
            value = value,
            "Failed to save ClickHouse checkpoint"
        );
    }
}

use sqlx::Row;

#[cfg(test)]
mod tests {
    use super::*;
    use cache::{CacheClient, RedisManager};
    use db::{DatabaseConfig, DatabaseManager};
    use httpmock::Method::POST;
    use httpmock::MockServer;
    use shared::config::RedisConfig;
    use uuid::Uuid;

    fn test_client(base_url: String, retry_count: u32) -> ClickHouseClient {
        ClickHouseClient {
            http: Client::builder()
                .timeout(Duration::from_secs(2))
                .build()
                .expect("http client"),
            base_url,
            database: "default".to_string(),
            user: None,
            password: None,
            retry_count,
        }
    }

    #[tokio::test]
    async fn ensure_schema_dispatches_create_table_queries() {
        let server = MockServer::start_async().await;
        let create_mock = server
            .mock_async(|when, then| {
                when.method(POST).path("/");
                then.status(200);
            })
            .await;

        let client = test_client(server.base_url(), 0);
        client.ensure_schema().await.expect("schema should succeed");

        assert_eq!(create_mock.hits_async().await, 6);
    }

    #[tokio::test]
    async fn insert_json_each_row_sends_expected_body_shape() {
        let server = MockServer::start_async().await;
        let insert_mock = server
            .mock_async(|when, then| {
                when.method(POST)
                    .path("/")
                    .body_contains("\"token_mint\":\"mint\"")
                    .body_contains("\"interval_ms\":60000");
                then.status(200);
            })
            .await;

        let client = test_client(server.base_url(), 0);
        let rows = vec![ChartOhlcV2Row {
            token_mint: "mint".to_string(),
            interval_ms: 60_000,
            bucket_ts: 1_000,
            open: "1".to_string(),
            high: "2".to_string(),
            low: "1".to_string(),
            close: "2".to_string(),
            volume: "10".to_string(),
            vwap: "1.5".to_string(),
            source: "internal".to_string(),
            ingest_ts_ms: 2_000,
        }];

        client
            .insert_chart_ohlc_rows(&rows)
            .await
            .expect("insert should succeed");
        assert_eq!(insert_mock.hits_async().await, 1);
    }

    #[tokio::test]
    async fn execute_query_retries_on_server_error_and_classifies_error() {
        let server = MockServer::start_async().await;
        let query_mock = server
            .mock_async(|when, then| {
                when.method(POST).path("/");
                then.status(500).body("internal error");
            })
            .await;

        let client = test_client(server.base_url(), 2);
        let err = client
            .execute_query("SELECT 1")
            .await
            .expect_err("query should fail");

        match err {
            AppError::ServiceUnavailable(message) => {
                assert!(message.contains("clickhouse_failure_class=upstream_5xx"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(query_mock.hits_async().await, 3);
    }

    #[test]
    fn clickhouse_status_classification_matches_contract() {
        assert_eq!(
            ClickHouseClient::classify_status(reqwest::StatusCode::BAD_REQUEST).as_str(),
            "upstream_4xx"
        );
        assert_eq!(
            ClickHouseClient::classify_status(reqwest::StatusCode::BAD_GATEWAY).as_str(),
            "upstream_5xx"
        );
    }

    #[test]
    fn portfolio_window_range_is_rolling_hourly_bars() {
        const HOUR_MS: i64 = 60 * 60 * 1000;
        let as_of = 1_000_000 * HOUR_MS;
        let from_24h = ClickHouseClient::portfolio_window_range_ms(as_of, "24h")
            .unwrap()
            .unwrap();
        assert_eq!(from_24h, as_of - 23 * HOUR_MS);
        let from_1w = ClickHouseClient::portfolio_window_range_ms(as_of, "1W")
            .unwrap()
            .unwrap();
        assert_eq!(from_1w, as_of - (7 * 24 - 1) * HOUR_MS);
        let from_1m = ClickHouseClient::portfolio_window_range_ms(as_of, "1M")
            .unwrap()
            .unwrap();
        assert_eq!(from_1m, as_of - (30 * 24 - 1) * HOUR_MS);
        let from_6m = ClickHouseClient::portfolio_window_range_ms(as_of, "6M")
            .unwrap()
            .unwrap();
        assert_eq!(from_6m, as_of - (180 * 24 - 1) * HOUR_MS);
        assert_eq!(
            ClickHouseClient::portfolio_window_range_ms(as_of, "ALL"),
            Some(None)
        );
    }

    #[test]
    fn dedupe_portfolio_snapshots_keeps_latest_ingest_per_bucket() {
        let uid = Uuid::nil();
        let row = |bucket_ts: i64, ingest_ts_ms: i64, portfolio_value_usd: f64| {
            UserPortfolioSnapshotV2Row {
                user_id: uid,
                wallet_address: "w".into(),
                bucket_ts,
                portfolio_value_usd,
                sol_usd_price: 1.0,
                sol_value_usd: 0.0,
                token_value_usd: 0.0,
                usdc_balance: 0.0,
                source: "s".into(),
                ingest_ts_ms,
            }
        };
        // Same order ClickHouse returns for `ORDER BY bucket_ts ASC, ingest_ts_ms DESC`
        let input = vec![row(100, 300, 1.0), row(100, 200, 99.0), row(200, 400, 3.0)];
        let out = dedupe_portfolio_snapshots_by_bucket_ts(input);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].portfolio_value_usd, 1.0);
        assert_eq!(out[1].portfolio_value_usd, 3.0);
    }

    fn e2e_enabled() -> bool {
        std::env::var("CLICKHOUSE_E2E_ENABLED")
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
            .unwrap_or(false)
    }

    async fn e2e_dependencies(
    ) -> Result<(DatabaseManager, CacheClient, ClickHouseClient), anyhow::Error> {
        let db_manager = DatabaseManager::new(DatabaseConfig::from_env()?).await?;
        let redis_manager = RedisManager::new(RedisConfig::from_env()).await?;
        let cache_client = CacheClient::from_handle(redis_manager.handle());
        let clickhouse_client = ClickHouseClient::from_env().ok_or_else(|| {
            anyhow::anyhow!("CLICKHOUSE_ENABLED=true is required for ClickHouse e2e tests")
        })?;
        clickhouse_client.ensure_schema().await?;
        Ok((db_manager, cache_client, clickhouse_client))
    }

    #[tokio::test]
    #[ignore = "Requires local Postgres + Redis + ClickHouse and CLICKHOUSE_E2E_ENABLED=true"]
    async fn clickhouse_e2e_ohlc_checkpoint_and_replay() {
        if !e2e_enabled() {
            eprintln!("Skipping: CLICKHOUSE_E2E_ENABLED is not true");
            return;
        }

        let (db_manager, cache_client, clickhouse_client) = e2e_dependencies()
            .await
            .expect("dependencies should initialize");
        let _ = cache_client.delete(CHECKPOINT_OHLC_MS).await;

        let token_mint = "11111111111111111111111111111111";
        let base_bucket = (Utc::now().timestamp_millis() / 60_000) * 60_000;

        sqlx::query(
            r#"
            INSERT INTO ohlc_candles (
                pair, interval_ms, bucket_ts, open, high, low, close, volume, vwap, updated_at
            ) VALUES ($1, 60000, $2, 1, 2, 1, 2, 10, 1.5, NOW())
            ON CONFLICT (pair, interval_ms, bucket_ts)
            DO UPDATE SET updated_at = NOW(), close = EXCLUDED.close
            "#,
        )
        .bind(token_mint)
        .bind(base_bucket)
        .execute(db_manager.write_pool())
        .await
        .expect("insert ohlc seed row");

        let first = clickhouse_client
            .ingest_ohlc_from_postgres(&db_manager, Some(&cache_client))
            .await
            .expect("first ohlc ingest should succeed");
        assert!(first >= 1, "first ingest should ingest rows");

        let second = clickhouse_client
            .ingest_ohlc_from_postgres(&db_manager, Some(&cache_client))
            .await
            .expect("second ohlc ingest should succeed");
        assert_eq!(second, 0, "second ingest should be idempotent");

        sqlx::query(
            r#"
            INSERT INTO ohlc_candles (
                pair, interval_ms, bucket_ts, open, high, low, close, volume, vwap, updated_at
            ) VALUES ($1, 60000, $2, 1, 3, 1, 3, 12, 2, NOW() + interval '2 second')
            ON CONFLICT (pair, interval_ms, bucket_ts)
            DO UPDATE SET updated_at = NOW() + interval '2 second', close = EXCLUDED.close
            "#,
        )
        .bind(token_mint)
        .bind(base_bucket + 60_000)
        .execute(db_manager.write_pool())
        .await
        .expect("insert second ohlc seed row");

        let third = clickhouse_client
            .ingest_ohlc_from_postgres(&db_manager, Some(&cache_client))
            .await
            .expect("third ohlc ingest should succeed");
        assert!(third >= 1, "third ingest should catch up new rows");
    }

    #[tokio::test]
    #[ignore = "Requires local Postgres + Redis + ClickHouse and CLICKHOUSE_E2E_ENABLED=true"]
    async fn clickhouse_e2e_trade_checkpoint_and_replay() {
        if !e2e_enabled() {
            eprintln!("Skipping: CLICKHOUSE_E2E_ENABLED is not true");
            return;
        }

        let (db_manager, cache_client, clickhouse_client) = e2e_dependencies()
            .await
            .expect("dependencies should initialize");
        let _ = cache_client.delete(CHECKPOINT_TRADES_MS).await;

        let token_mint = "11111111111111111111111111111111";
        let user_address = "11111111111111111111111111111111";
        let tx_hash_1 = format!("test-clickhouse-{}", Uuid::new_v4());
        let tx_hash_2 = format!("test-clickhouse-{}", Uuid::new_v4());

        sqlx::query(
            r#"
            INSERT INTO indexed_trades (
                token_mint,
                transaction_hash,
                transaction_type,
                current_price_in_sol,
                amount_sol,
                amount_token,
                user_address,
                created_at
            ) VALUES ($1, $2, 'buy', 0.01, 1, 100, $3, NOW())
            ON CONFLICT (transaction_hash)
            DO NOTHING
            "#,
        )
        .bind(token_mint)
        .bind(&tx_hash_1)
        .bind(user_address)
        .execute(db_manager.write_pool())
        .await
        .expect("insert trade seed row");

        let first = clickhouse_client
            .ingest_trade_fills_from_postgres(&db_manager, Some(&cache_client))
            .await
            .expect("first trade ingest should succeed");
        assert!(first >= 1, "first trade ingest should ingest rows");

        let second = clickhouse_client
            .ingest_trade_fills_from_postgres(&db_manager, Some(&cache_client))
            .await
            .expect("second trade ingest should succeed");
        assert_eq!(second, 0, "second trade ingest should be idempotent");

        sqlx::query(
            r#"
            INSERT INTO indexed_trades (
                token_mint,
                transaction_hash,
                transaction_type,
                current_price_in_sol,
                amount_sol,
                amount_token,
                user_address,
                created_at
            ) VALUES ($1, $2, 'sell', 0.02, 2, 90, $3, NOW() + interval '2 second')
            ON CONFLICT (transaction_hash)
            DO NOTHING
            "#,
        )
        .bind(token_mint)
        .bind(&tx_hash_2)
        .bind(user_address)
        .execute(db_manager.write_pool())
        .await
        .expect("insert second trade seed row");

        let third = clickhouse_client
            .ingest_trade_fills_from_postgres(&db_manager, Some(&cache_client))
            .await
            .expect("third trade ingest should succeed");
        assert!(third >= 1, "third trade ingest should catch up new rows");
    }
}
