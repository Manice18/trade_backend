//! Cache invalidation integration tests.
//!
//! Requires a live Redis instance.
//! Run with:
//! `cargo test -p cache cache_invalidation -- --ignored`

use cache::{modules::TokenCache, DistributedCacheService, RedisManager};
use redis::AsyncCommands;
use shared::config::RedisConfig;
use uuid::Uuid;

#[tokio::test]
#[ignore]
async fn test_invalidate_user_profile_responses() {
    let config = RedisConfig::from_env();
    let manager = RedisManager::new(config)
        .await
        .expect("Failed to create RedisManager");
    let handle = manager.handle();
    let cache_service = DistributedCacheService::from_handle(handle.clone());

    let user_id = Uuid::new_v4();
    let base_key = format!("user_profile:{user_id}");
    let key_one = format!("{base_key}:cursor_a:10");
    let key_two = format!("{base_key}:cursor_b:20");

    let mut conn = handle
        .get_connection()
        .await
        .expect("Failed to get connection");
    conn.set::<_, _, ()>(&base_key, "base").await.unwrap();
    conn.set::<_, _, ()>(&key_one, "page1").await.unwrap();
    conn.set::<_, _, ()>(&key_two, "page2").await.unwrap();

    let deleted = cache_service
        .invalidate_user_profile_responses(user_id)
        .await
        .expect("Failed to invalidate paginated profile keys");
    assert!(deleted >= 2);

    let still_has_base: Option<String> = conn.get(&base_key).await.unwrap();
    let has_one: Option<String> = conn.get(&key_one).await.unwrap();
    let has_two: Option<String> = conn.get(&key_two).await.unwrap();

    assert!(still_has_base.is_some());
    assert!(has_one.is_none());
    assert!(has_two.is_none());

    let _ = conn.del::<_, u64>(vec![base_key, key_one, key_two]).await;
}

#[tokio::test]
#[ignore]
async fn test_invalidate_token_discovery_caches() {
    let config = RedisConfig::from_env();
    let manager = RedisManager::new(config)
        .await
        .expect("Failed to create RedisManager");
    let handle = manager.handle();
    let token_cache = TokenCache::new(handle.clone());

    let unique = Uuid::new_v4().to_string();
    let key_new = format!("token_new:{unique}");
    let key_trending = format!("token_trending:1hr:{unique}");
    let key_top = format!("token_top_traders:24h:{unique}:20");

    let mut conn = handle
        .get_connection()
        .await
        .expect("Failed to get connection");
    conn.set::<_, _, ()>(&key_new, "[]").await.unwrap();
    conn.set::<_, _, ()>(&key_trending, "[]").await.unwrap();
    conn.set::<_, _, ()>(&key_top, "[]").await.unwrap();

    let deleted = token_cache
        .invalidate_discovery_caches()
        .await
        .expect("Failed to invalidate token discovery cache keys");
    assert!(deleted >= 3);

    let has_new: Option<String> = conn.get(&key_new).await.unwrap();
    let has_trending: Option<String> = conn.get(&key_trending).await.unwrap();
    let has_top: Option<String> = conn.get(&key_top).await.unwrap();
    assert!(has_new.is_none());
    assert!(has_trending.is_none());
    assert!(has_top.is_none());
}
