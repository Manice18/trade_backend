use anyhow::Result;
use std::sync::Arc;

use cache::{DistributedCacheService, RedisManager};
use db::{
    DatabaseConfig, DatabaseManager, DistributedUserQueries, NotificationQueries,
    NotificationSettingsQueries,
};
use shared::config::RedisConfig;

#[derive(Clone)]
pub struct AppContext {
    pub db_manager: DatabaseManager,
    pub user_queries: DistributedUserQueries,
    pub notification_settings_queries: NotificationSettingsQueries,
    pub notification_queries: NotificationQueries,
    pub cache_service: Arc<DistributedCacheService>,
}

impl AppContext {
    pub async fn new(database_url: &str) -> Result<Self> {
        let db_config = DatabaseConfig::single_db(database_url.to_string());
        let db_manager = DatabaseManager::new(db_config).await?;

        let user_queries = DistributedUserQueries::new(db_manager.clone());
        let notification_settings_queries = NotificationSettingsQueries::new(db_manager.clone());
        let notification_queries = NotificationQueries::new(db_manager.clone());

        let redis_config = RedisConfig::from_env();
        let redis_manager = RedisManager::new(redis_config).await?;
        let handle = redis_manager.handle();
        let cache_service = Arc::new(DistributedCacheService::from_handle(handle));

        Ok(Self {
            db_manager,
            user_queries,
            notification_settings_queries,
            notification_queries,
            cache_service,
        })
    }
}
