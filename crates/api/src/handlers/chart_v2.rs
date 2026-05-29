use axum::{extract::Query, extract::State, response::Json, Extension};
use serde::{Deserialize, Serialize};
use shared::{types::RollingChangeData, AppError, CorrelationId, Result};
use utoipa::{IntoParams, ToSchema};

use crate::services::chart_v2::{
    ChartHistoryRequestV2, ChartHistoryResultV2, ChartQuality, ChartRouter, ChartSource,
};
use crate::state::AppState;

#[derive(Debug, Clone, Copy, Deserialize, ToSchema)]
pub enum ChartIntervalV2 {
    #[serde(rename = "1s")]
    OneSecond,
    #[serde(rename = "1m")]
    OneMinute,
    #[serde(rename = "5m")]
    FiveMinutes,
    #[serde(rename = "15m")]
    FifteenMinutes,
    #[serde(rename = "1h")]
    OneHour,
    #[serde(rename = "4h")]
    FourHours,
    #[serde(rename = "1d")]
    OneDay,
    #[serde(rename = "7d")]
    SevenDays,
}

impl ChartIntervalV2 {
    pub fn from_label(label: &str) -> Option<Self> {
        match label {
            "1s" => Some(Self::OneSecond),
            "1m" => Some(Self::OneMinute),
            "5m" => Some(Self::FiveMinutes),
            "15m" => Some(Self::FifteenMinutes),
            "1h" => Some(Self::OneHour),
            "4h" => Some(Self::FourHours),
            "1d" => Some(Self::OneDay),
            "7d" => Some(Self::SevenDays),
            _ => None,
        }
    }

    pub fn to_ms(self) -> i64 {
        match self {
            Self::OneSecond => 1_000,
            Self::OneMinute => 60_000,
            Self::FiveMinutes => 300_000,
            Self::FifteenMinutes => 900_000,
            Self::OneHour => 3_600_000,
            Self::FourHours => 14_400_000,
            Self::OneDay => 86_400_000,
            Self::SevenDays => 604_800_000,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OneSecond => "1s",
            Self::OneMinute => "1m",
            Self::FiveMinutes => "5m",
            Self::FifteenMinutes => "15m",
            Self::OneHour => "1h",
            Self::FourHours => "4h",
            Self::OneDay => "1d",
            Self::SevenDays => "7d",
        }
    }
}

pub(crate) fn chart_interval_label_to_ms(label: &str) -> Option<i64> {
    ChartIntervalV2::from_label(label).map(ChartIntervalV2::to_ms)
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct ChartHistoryQueryV2 {
    pub token_mint: String,
    pub interval: ChartIntervalV2,
    pub from: Option<i64>,
    pub to: Option<i64>,
    #[serde(default = "default_limit")]
    pub limit: i64,
}

pub(crate) fn default_limit() -> i64 {
    300
}

#[derive(Debug, Clone)]
pub(crate) struct ChartHistoryPayloadCandleV2 {
    pub time: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
}

#[derive(Debug, Clone)]
pub(crate) struct ChartHistoryPayloadV2 {
    pub token_mint: String,
    pub interval: String,
    pub interval_ms: i64,
    pub candles: Vec<ChartHistoryPayloadCandleV2>,
    pub market_cap_usd: Option<String>,
    pub volume: String,
    pub volume_24h: Option<String>,
    pub ath_usd: Option<String>,
    pub rolling_change: Option<RollingChangeData>,
    pub source: String,
    pub updated_at_ms: i64,
    pub as_of_ts: i64,
    pub freshness_age_ms: i64,
    pub freshness_ms: i64,
    pub stale: bool,
    pub quality: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct CandleResponseV2 {
    pub time: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ChartHistoryResponseV2 {
    pub token_mint: String,
    pub interval: String,
    pub interval_ms: i64,
    pub candles: Vec<CandleResponseV2>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_usd: Option<String>,
    pub volume: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_24h: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ath_usd: Option<String>,
    pub rolling_change: Option<RollingChangeData>,
    pub source: String,
    pub updated_at_ms: i64,
    pub as_of_ts: i64,
    pub freshness_age_ms: i64,
    pub freshness_ms: i64,
    pub stale: bool,
    pub quality: String,
}

#[utoipa::path(
    get,
    path = "/api/v2/chart/history",
    params(ChartHistoryQueryV2),
    responses(
        (status = 200, description = "Historical OHLC candles (v2 source-aware)", body = ChartHistoryResponseV2),
        (status = 400, description = "Invalid parameters"),
        (status = 503, description = "Chart sources unavailable")
    ),
    tag = "Chart"
)]
pub async fn get_chart_history_v2(
    State(state): State<AppState>,
    Extension(_correlation_id): Extension<CorrelationId>,
    Query(query): Query<ChartHistoryQueryV2>,
) -> Result<Json<ChartHistoryResponseV2>> {
    let router = ChartRouter::from_state(&state);
    let request = build_chart_history_request(query);

    let result = router.get_history(request).await;
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            state.chart_metrics.record_query_error();
            return Err(error);
        }
    };

    Ok(Json(build_chart_history_response(result)))
}

pub(crate) fn build_chart_history_request(query: ChartHistoryQueryV2) -> ChartHistoryRequestV2 {
    build_chart_history_request_from_parts(
        query.token_mint,
        query.interval.as_str().to_string(),
        query.from,
        query.to,
        Some(query.limit),
    )
    .expect("REST chart v2 query uses validated interval enum")
}

pub(crate) fn build_chart_history_request_from_parts(
    token_mint: String,
    interval_label: String,
    from: Option<i64>,
    to: Option<i64>,
    limit: Option<i64>,
) -> std::result::Result<ChartHistoryRequestV2, AppError> {
    let interval_ms = chart_interval_label_to_ms(&interval_label).ok_or_else(|| {
        AppError::BadRequest(format!("Unsupported chart interval: {interval_label}"))
    })?;

    Ok(ChartHistoryRequestV2 {
        token_mint,
        interval_label,
        interval_ms,
        from,
        to,
        limit: limit.unwrap_or(default_limit()).clamp(1, 1000),
    })
}

pub(crate) fn build_chart_history_payload(result: ChartHistoryResultV2) -> ChartHistoryPayloadV2 {
    let updated_at_ms = result
        .candles
        .iter()
        .map(|c| c.time)
        .max()
        .unwrap_or_default();

    ChartHistoryPayloadV2 {
        token_mint: result.token_mint,
        interval: result.interval_label,
        interval_ms: result.interval_ms,
        candles: result
            .candles
            .into_iter()
            .map(|c| ChartHistoryPayloadCandleV2 {
                time: c.time,
                open: c.open,
                high: c.high,
                low: c.low,
                close: c.close,
                volume: c.volume,
            })
            .collect(),
        market_cap_usd: result.market_cap_usd,
        volume: result.volume,
        volume_24h: result.volume_24h,
        ath_usd: result.ath_usd,
        rolling_change: result.rolling_change,
        source: chart_source_to_string(result.source),
        updated_at_ms,
        as_of_ts: result.as_of_ts,
        freshness_age_ms: result.freshness_ms,
        freshness_ms: result.freshness_ms,
        stale: result.stale,
        quality: chart_quality_to_string(result.quality),
    }
}

pub(crate) fn build_chart_history_response(result: ChartHistoryResultV2) -> ChartHistoryResponseV2 {
    let payload = build_chart_history_payload(result);

    ChartHistoryResponseV2 {
        token_mint: payload.token_mint,
        interval: payload.interval,
        interval_ms: payload.interval_ms,
        candles: payload
            .candles
            .into_iter()
            .map(|c| CandleResponseV2 {
                time: c.time,
                open: c.open,
                high: c.high,
                low: c.low,
                close: c.close,
                volume: c.volume,
            })
            .collect(),
        market_cap_usd: payload.market_cap_usd,
        volume: payload.volume,
        volume_24h: payload.volume_24h,
        ath_usd: payload.ath_usd,
        rolling_change: payload.rolling_change,
        source: payload.source,
        updated_at_ms: payload.updated_at_ms,
        as_of_ts: payload.as_of_ts,
        freshness_age_ms: payload.freshness_age_ms,
        freshness_ms: payload.freshness_ms,
        stale: payload.stale,
        quality: payload.quality,
    }
}

fn chart_source_to_string(source: ChartSource) -> String {
    source.as_str().to_string()
}

fn chart_quality_to_string(quality: ChartQuality) -> String {
    quality.as_str().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::chart_v2::ChartCandleV2;
    use shared::{types::RollingChangeData, AppError, ErrorResponse};

    #[test]
    fn response_mapping_preserves_contract_fields() {
        let result = ChartHistoryResultV2 {
            token_mint: "11111111111111111111111111111111".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            candles: vec![ChartCandleV2 {
                time: 1000,
                open: "1".to_string(),
                high: "2".to_string(),
                low: "1".to_string(),
                close: "2".to_string(),
                volume: "10".to_string(),
            }],
            market_cap_usd: Some("123.45".to_string()),
            volume: "10".to_string(),
            volume_24h: Some("42".to_string()),
            ath_usd: Some("200".to_string()),
            rolling_change: Some(RollingChangeData {
                basis: "requested_range".to_string(),
                start_bucket_ts: 1000,
                end_bucket_ts: 1000,
                reference_price: "1".to_string(),
                current_price: "2".to_string(),
                absolute_change: "1".to_string(),
                percent_change: "100".to_string(),
            }),
            source: ChartSource::Internal,
            as_of_ts: 2_000,
            freshness_ms: 1_000,
            stale: false,
            quality: ChartQuality::Ok,
        };

        let response = build_chart_history_response(result);
        assert_eq!(response.source, "internal");
        assert_eq!(response.quality, "ok");
        assert_eq!(response.updated_at_ms, 1000);
        assert_eq!(response.as_of_ts, 2_000);
        assert_eq!(response.freshness_age_ms, 1_000);
        assert_eq!(response.freshness_ms, 1_000);
        assert_eq!(response.market_cap_usd.as_deref(), Some("123.45"));
        assert_eq!(response.volume, "10");
        assert_eq!(response.volume_24h.as_deref(), Some("42"));
        assert_eq!(response.ath_usd.as_deref(), Some("200"));
        assert_eq!(response.candles.len(), 1);
        let rolling_change = response
            .rolling_change
            .expect("rolling change should be preserved");
        assert_eq!(rolling_change.percent_change, "100");
    }

    #[test]
    fn source_and_quality_domains_match_contract() {
        assert_eq!(chart_source_to_string(ChartSource::Internal), "internal");
        assert_eq!(
            chart_source_to_string(ChartSource::SolanaTrackerHttp),
            "solana_tracker_http"
        );
        assert_eq!(
            chart_source_to_string(ChartSource::SolanaTrackerStream),
            "solana_tracker_stream"
        );
        assert_eq!(chart_quality_to_string(ChartQuality::Ok), "ok");
        assert_eq!(chart_quality_to_string(ChartQuality::Degraded), "degraded");
        assert_eq!(
            chart_quality_to_string(ChartQuality::Reconciling),
            "reconciling"
        );
    }

    #[test]
    fn empty_history_does_not_use_as_of_ts_as_updated_at_ms() {
        let result = ChartHistoryResultV2 {
            token_mint: "11111111111111111111111111111111".to_string(),
            interval_label: "1m".to_string(),
            interval_ms: 60_000,
            candles: Vec::new(),
            market_cap_usd: None,
            volume: "0".to_string(),
            volume_24h: None,
            ath_usd: None,
            rolling_change: None,
            source: ChartSource::Internal,
            as_of_ts: 2_000,
            freshness_ms: i64::MAX,
            stale: true,
            quality: ChartQuality::Degraded,
        };

        let response = build_chart_history_response(result);
        assert_eq!(response.updated_at_ms, 0);
        assert!(response.candles.is_empty());
        assert_eq!(response.as_of_ts, 2_000);
        assert_eq!(response.quality, "degraded");
    }

    #[test]
    fn typed_source_unavailable_error_maps_to_contract_code_and_message() {
        let error = AppError::ChartSourceUnavailable {
            class: "external_source_unavailable".to_string(),
        };

        let response = ErrorResponse::new(&error, None);
        assert_eq!(response.code, "CHART_SOURCE_UNAVAILABLE");
        assert_eq!(
            response.message,
            "Chart source unavailable: external_source_unavailable"
        );
    }

    #[test]
    fn build_chart_history_request_from_parts_rejects_invalid_interval() {
        let error = build_chart_history_request_from_parts(
            "mint".to_string(),
            "2m".to_string(),
            None,
            None,
            None,
        )
        .expect_err("invalid interval should fail");

        match error {
            AppError::BadRequest(message) => {
                assert!(message.contains("Unsupported chart interval"));
                assert!(message.contains("2m"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn build_chart_history_request_from_parts_clamps_limit_and_defaults() {
        let request = build_chart_history_request_from_parts(
            "mint".to_string(),
            "1m".to_string(),
            Some(10),
            Some(20),
            None,
        )
        .expect("request should build");
        assert_eq!(request.interval_ms, 60_000);
        assert_eq!(request.limit, default_limit());

        let request = build_chart_history_request_from_parts(
            "mint".to_string(),
            "1m".to_string(),
            None,
            None,
            Some(5_000),
        )
        .expect("request should build");
        assert_eq!(request.limit, 1_000);
    }

    #[test]
    fn build_chart_history_request_from_parts_supports_7d_interval() {
        let request = build_chart_history_request_from_parts(
            "mint".to_string(),
            "7d".to_string(),
            None,
            None,
            Some(25),
        )
        .expect("7d request should build");

        assert_eq!(request.interval_label, "7d");
        assert_eq!(request.interval_ms, 604_800_000);
        assert_eq!(request.limit, 25);
    }
}
