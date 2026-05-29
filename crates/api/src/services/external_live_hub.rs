use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use cache::modules::ohlc_cache::CachedOhlcCandle;
use cache::modules::trade_feed_cache::CachedTrade;
use rust_decimal::Decimal;
use shared::types::TokenDetailsData;
use tokio::sync::{broadcast, Notify};

const EXTERNAL_TRADE_SNAPSHOT_LIMIT: usize = 50;
const BROADCAST_CAPACITY: usize = 256;
const OHLC_INTERVALS_MS: [i64; 8] = [
    1_000,
    60_000,
    300_000,
    900_000,
    3_600_000,
    14_400_000,
    86_400_000,
    604_800_000,
];

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ExternalChannelKey {
    Ohlc { token: String, interval_ms: i64 },
    Trades { token: String },
    Token { token: String },
}

struct OhlcChannelState {
    subscribers: usize,
    sender: broadcast::Sender<CachedOhlcCandle>,
}

struct TradeChannelState {
    subscribers: usize,
    sender: broadcast::Sender<CachedTrade>,
}

struct TokenChannelState {
    subscribers: usize,
    sender: broadcast::Sender<TokenDetailsData>,
}

#[derive(Default)]
struct ExternalLiveHubState {
    ohlc_channels: HashMap<(String, i64), OhlcChannelState>,
    trade_channels: HashMap<String, TradeChannelState>,
    token_channels: HashMap<String, TokenChannelState>,
    current_candles: HashMap<(String, i64), CachedOhlcCandle>,
    recent_trades: HashMap<String, VecDeque<CachedTrade>>,
    token_details: HashMap<String, TokenDetailsData>,
}

pub struct ExternalLiveHub {
    state: Mutex<ExternalLiveHubState>,
    notify: Arc<Notify>,
}

impl ExternalLiveHub {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(ExternalLiveHubState::default()),
            notify: Arc::new(Notify::new()),
        }
    }

    pub fn notify_handle(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    pub fn subscribe_ohlc(
        self: &Arc<Self>,
        token: &str,
        interval_ms: i64,
    ) -> ExternalLiveSubscription<CachedOhlcCandle> {
        let key = (token.to_string(), interval_ms);
        let receiver = {
            let mut state = self.state.lock().expect("external live hub lock poisoned");
            let entry = state.ohlc_channels.entry(key.clone()).or_insert_with(|| {
                let (sender, _) = broadcast::channel(BROADCAST_CAPACITY);
                OhlcChannelState {
                    subscribers: 0,
                    sender,
                }
            });
            entry.subscribers += 1;
            entry.sender.subscribe()
        };
        self.notify.notify_waiters();

        ExternalLiveSubscription {
            hub: Arc::clone(self),
            key: ExternalChannelKey::Ohlc {
                token: token.to_string(),
                interval_ms,
            },
            receiver,
        }
    }

    pub fn subscribe_trades(
        self: &Arc<Self>,
        token: &str,
    ) -> ExternalLiveSubscription<CachedTrade> {
        let token_key = token.to_string();
        let receiver = {
            let mut state = self.state.lock().expect("external live hub lock poisoned");
            let entry = state
                .trade_channels
                .entry(token_key.clone())
                .or_insert_with(|| {
                    let (sender, _) = broadcast::channel(BROADCAST_CAPACITY);
                    TradeChannelState {
                        subscribers: 0,
                        sender,
                    }
                });
            entry.subscribers += 1;
            entry.sender.subscribe()
        };
        self.notify.notify_waiters();

        ExternalLiveSubscription {
            hub: Arc::clone(self),
            key: ExternalChannelKey::Trades {
                token: token.to_string(),
            },
            receiver,
        }
    }

    pub fn subscribe_token_details(
        self: &Arc<Self>,
        token: &str,
    ) -> ExternalLiveSubscription<TokenDetailsData> {
        let token_key = token.to_string();
        let receiver = {
            let mut state = self.state.lock().expect("external live hub lock poisoned");
            let entry = state
                .token_channels
                .entry(token_key.clone())
                .or_insert_with(|| {
                    let (sender, _) = broadcast::channel(BROADCAST_CAPACITY);
                    TokenChannelState {
                        subscribers: 0,
                        sender,
                    }
                });
            entry.subscribers += 1;
            entry.sender.subscribe()
        };
        self.notify.notify_waiters();

        ExternalLiveSubscription {
            hub: Arc::clone(self),
            key: ExternalChannelKey::Token {
                token: token.to_string(),
            },
            receiver,
        }
    }

    pub fn current_candle(&self, token: &str, interval_ms: i64) -> Option<CachedOhlcCandle> {
        self.state
            .lock()
            .expect("external live hub lock poisoned")
            .current_candles
            .get(&(token.to_string(), interval_ms))
            .cloned()
    }

    pub fn recent_trades(&self, token: &str, limit: usize) -> Vec<CachedTrade> {
        self.state
            .lock()
            .expect("external live hub lock poisoned")
            .recent_trades
            .get(token)
            .map(|trades| trades.iter().take(limit).cloned().collect())
            .unwrap_or_default()
    }

    pub fn token_details(&self, token: &str) -> Option<TokenDetailsData> {
        self.state
            .lock()
            .expect("external live hub lock poisoned")
            .token_details
            .get(token)
            .cloned()
    }

    pub fn active_tx_tokens(&self) -> HashSet<String> {
        let state = self.state.lock().expect("external live hub lock poisoned");
        let mut tokens = HashSet::new();
        tokens.extend(
            state
                .trade_channels
                .iter()
                .filter(|(_, channel)| channel.subscribers > 0)
                .map(|(token, _)| token.clone()),
        );
        tokens.extend(
            state
                .ohlc_channels
                .iter()
                .filter(|(_, channel)| channel.subscribers > 0)
                .map(|((token, _), _)| token.clone()),
        );
        tokens
    }

    pub fn active_primary_tokens(&self) -> HashSet<String> {
        let state = self.state.lock().expect("external live hub lock poisoned");
        let mut tokens = HashSet::new();
        tokens.extend(
            state
                .token_channels
                .iter()
                .filter(|(_, channel)| channel.subscribers > 0)
                .map(|(token, _)| token.clone()),
        );
        tokens.extend(
            state
                .ohlc_channels
                .iter()
                .filter(|(_, channel)| channel.subscribers > 0)
                .map(|((token, _), _)| token.clone()),
        );
        tokens
    }

    pub fn publish_trade(&self, token: &str, trade: CachedTrade) {
        let mut state = self.state.lock().expect("external live hub lock poisoned");
        let recent = state.recent_trades.entry(token.to_string()).or_default();
        recent.push_front(trade.clone());
        while recent.len() > EXTERNAL_TRADE_SNAPSHOT_LIMIT {
            recent.pop_back();
        }
        if let Some(channel) = state.trade_channels.get(token) {
            let _ = channel.sender.send(trade);
        }
    }

    pub fn publish_token_details(&self, details: TokenDetailsData) {
        let token_mint = details.token_mint.clone();
        let mut state = self.state.lock().expect("external live hub lock poisoned");
        state
            .token_details
            .insert(token_mint.clone(), details.clone());
        if let Some(channel) = state.token_channels.get(&token_mint) {
            let _ = channel.sender.send(details);
        }
    }

    pub fn update_ohlc_price(
        &self,
        token: &str,
        timestamp_ms: i64,
        price: Decimal,
    ) -> Vec<(i64, CachedOhlcCandle)> {
        let token_key = token.to_string();
        let mut updates = Vec::new();
        let mut state = self.state.lock().expect("external live hub lock poisoned");
        for interval_ms in OHLC_INTERVALS_MS {
            let Some(sender) = state
                .ohlc_channels
                .get(&(token_key.clone(), interval_ms))
                .map(|channel| channel.sender.clone())
            else {
                continue;
            };
            if state
                .ohlc_channels
                .get(&(token_key.clone(), interval_ms))
                .is_some_and(|channel| channel.subscribers == 0)
            {
                continue;
            }

            let bucket_ts = timestamp_ms - timestamp_ms.rem_euclid(interval_ms.max(1));
            let cache_key = (token_key.clone(), interval_ms);
            let next = match state.current_candles.get(&cache_key).cloned() {
                Some(mut candle) if candle.bucket_ts == bucket_ts => {
                    let open = candle.open.parse::<Decimal>().unwrap_or(price);
                    let high = candle.high.parse::<Decimal>().unwrap_or(price).max(price);
                    let low = candle.low.parse::<Decimal>().unwrap_or(price).min(price);
                    candle.open = open.normalize().to_string();
                    candle.high = high.normalize().to_string();
                    candle.low = low.normalize().to_string();
                    candle.close = price.normalize().to_string();
                    candle.vwap = price.normalize().to_string();
                    candle
                }
                _ => CachedOhlcCandle {
                    bucket_ts,
                    open: price.normalize().to_string(),
                    high: price.normalize().to_string(),
                    low: price.normalize().to_string(),
                    close: price.normalize().to_string(),
                    volume: "0".to_string(),
                    vwap: price.normalize().to_string(),
                    trade_count: 0,
                    pending_volume: String::new(),
                    pending_trade_count: 0,
                },
            };

            state.current_candles.insert(cache_key, next.clone());
            let _ = sender.send(next.clone());
            updates.push((interval_ms, next));
        }

        updates
    }

    fn unregister(&self, key: &ExternalChannelKey) {
        let mut state = self.state.lock().expect("external live hub lock poisoned");
        match key {
            ExternalChannelKey::Ohlc { token, interval_ms } => {
                let map_key = (token.clone(), *interval_ms);
                let mut remove_channel = false;
                if let Some(channel) = state.ohlc_channels.get_mut(&map_key) {
                    channel.subscribers = channel.subscribers.saturating_sub(1);
                    remove_channel = channel.subscribers == 0;
                }
                if remove_channel {
                    state.ohlc_channels.remove(&map_key);
                    state.current_candles.remove(&map_key);
                }
            }
            ExternalChannelKey::Trades { token } => {
                let mut remove_channel = false;
                if let Some(channel) = state.trade_channels.get_mut(token) {
                    channel.subscribers = channel.subscribers.saturating_sub(1);
                    remove_channel = channel.subscribers == 0;
                }
                if remove_channel {
                    state.trade_channels.remove(token);
                    state.recent_trades.remove(token);
                }
            }
            ExternalChannelKey::Token { token } => {
                let mut remove_channel = false;
                if let Some(channel) = state.token_channels.get_mut(token) {
                    channel.subscribers = channel.subscribers.saturating_sub(1);
                    remove_channel = channel.subscribers == 0;
                }
                if remove_channel {
                    state.token_channels.remove(token);
                    state.token_details.remove(token);
                }
            }
        }
        drop(state);
        self.notify.notify_waiters();
    }
}

pub struct ExternalLiveSubscription<T: Clone> {
    hub: Arc<ExternalLiveHub>,
    key: ExternalChannelKey,
    receiver: broadcast::Receiver<T>,
}

impl<T: Clone> ExternalLiveSubscription<T> {
    pub async fn recv(&mut self) -> Option<T> {
        loop {
            match self.receiver.recv().await {
                Ok(value) => return Some(value),
                Err(broadcast::error::RecvError::Closed) => return None,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
            }
        }
    }
}

impl<T: Clone> Drop for ExternalLiveSubscription<T> {
    fn drop(&mut self) {
        self.hub.unregister(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_subscriptions_drive_active_token_sets() {
        let hub = Arc::new(ExternalLiveHub::new());
        let ohlc = hub.subscribe_ohlc("mint", 60_000);
        let trades = hub.subscribe_trades("mint");
        let token = hub.subscribe_token_details("mint");

        assert!(hub.active_tx_tokens().contains("mint"));
        assert!(hub.active_primary_tokens().contains("mint"));

        drop(ohlc);
        drop(trades);
        drop(token);

        assert!(!hub.active_tx_tokens().contains("mint"));
        assert!(!hub.active_primary_tokens().contains("mint"));
    }

    #[test]
    fn price_updates_only_track_open_current_candles() {
        let hub = Arc::new(ExternalLiveHub::new());
        let _subscription = hub.subscribe_ohlc("mint", 60_000);
        let price = Decimal::from_str_exact("123.45").expect("decimal");

        let updates = hub.update_ohlc_price("mint", 121_000, price);

        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].0, 60_000);
        assert_eq!(updates[0].1.bucket_ts, 120_000);
        assert_eq!(updates[0].1.close, "123.45");
        assert_eq!(
            hub.current_candle("mint", 60_000)
                .expect("current candle")
                .bucket_ts,
            120_000
        );
    }
}
