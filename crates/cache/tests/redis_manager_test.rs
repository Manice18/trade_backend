//! RedisManager integration tests
//!
//! To run these tests:
//! 1. Start Redis locally:
//!    - Using make: `make services-start`
//!    - Using Docker: `docker run -p 6379:6379 redis:7`
//! 2. Run tests:
//!    `cargo test -p cache redis_manager -- --ignored`
//!
//! These tests are ignored by default because they require a live Redis instance.

use cache::RedisManager;
use shared::config::RedisConfig;

#[tokio::test]
#[ignore]
async fn test_redis_manager_ping() {
    let config = RedisConfig::from_env();
    let manager = RedisManager::new(config)
        .await
        .expect("Failed to create RedisManager - ensure Redis is running on REDIS_URL");

    let handle = manager.handle();
    let mut conn = handle
        .get_connection()
        .await
        .expect("Failed to get connection from pool");

    let pong: String = redis::cmd("PING")
        .query_async(&mut *conn)
        .await
        .expect("PING command failed");

    assert_eq!(pong, "PONG");
}

#[tokio::test]
#[ignore]
async fn test_redis_manager_health_snapshot() {
    let config = RedisConfig::from_env();
    let manager = RedisManager::new(config)
        .await
        .expect("Failed to create RedisManager");

    manager
        .update_health()
        .await
        .expect("Failed to update health");

    let snapshot = manager.health_snapshot().await;

    assert!(snapshot.ping_latency_ms > 0.0);
    assert!(snapshot.pool_max_size > 0);
    assert!(snapshot.pool_available <= snapshot.pool_max_size);
}

#[tokio::test]
#[ignore]
async fn test_redis_handle_manager_access() {
    let config = RedisConfig::from_env();
    let manager = RedisManager::new(config)
        .await
        .expect("Failed to create RedisManager");

    let handle = manager.handle();

    // Verify we can access the manager from the handle
    let manager_ref = handle.manager();

    // Should be able to call manager methods
    manager_ref
        .update_health()
        .await
        .expect("Failed to update health via handle");
}

#[tokio::test]
#[ignore]
async fn test_redis_handle_cloning() {
    let config = RedisConfig::from_env();
    let manager = RedisManager::new(config).await.unwrap();

    let handle1 = manager.handle();
    let handle2 = handle1.clone();

    // Both handles should be able to get connections
    let mut conn1 = handle1.get_connection().await.unwrap();
    let mut conn2 = handle2.get_connection().await.unwrap();

    let pong1: String = redis::cmd("PING").query_async(&mut *conn1).await.unwrap();
    let pong2: String = redis::cmd("PING").query_async(&mut *conn2).await.unwrap();

    assert_eq!(pong1, "PONG");
    assert_eq!(pong2, "PONG");
}

#[tokio::test]
#[ignore]
async fn test_key_namespacing() {
    let config = RedisConfig::from_env();
    let manager = RedisManager::new(config).await.unwrap();

    assert_eq!(manager.key("users", &[]), "users");
    assert_eq!(manager.key("users", &["123"]), "users:123");
    assert_eq!(
        manager.key("stream", &["abc", "viewers"]),
        "stream:abc:viewers"
    );
}
