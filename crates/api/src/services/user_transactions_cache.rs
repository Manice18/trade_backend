use cache::constants::{cluster_scoped_prefix, PREFIX_USER_TRANSACTIONS};
use cache::CacheClient;
use uuid::Uuid;

pub fn user_transactions_version_key(user_id: Uuid) -> String {
    format!(
        "{}:{user_id}:version",
        cluster_scoped_prefix(PREFIX_USER_TRANSACTIONS)
    )
}

pub fn user_transactions_first_page_cache_key(user_id: Uuid, version: i64, limit: i64) -> String {
    format!(
        "{}:{user_id}:v_{version}:first_page:limit_{limit}",
        cluster_scoped_prefix(PREFIX_USER_TRANSACTIONS)
    )
}

pub fn user_transactions_pubsub_channel(user_id: Uuid) -> String {
    format!(
        "{}:{user_id}:transactions",
        cache::cluster_scoped_prefix("user_transactions_ws")
    )
}

pub async fn get_user_transactions_cache_version(
    cache_client: Option<&CacheClient>,
    user_id: Uuid,
) -> i64 {
    let Some(cache) = cache_client else {
        return 0;
    };

    let key = user_transactions_version_key(user_id);
    match cache.get::<i64>(&key).await {
        Ok(Some(version)) if version > 0 => version,
        Ok(Some(_)) | Ok(None) => 0,
        Err(e) => {
            tracing::debug!(
                error = %e,
                user_id = %user_id,
                "Failed to read user transaction cache version"
            );
            0
        }
    }
}

pub async fn bump_user_transactions_cache_version(
    cache_client: Option<&CacheClient>,
    user_id: Uuid,
) {
    let Some(cache) = cache_client else {
        return;
    };

    let key = user_transactions_version_key(user_id);
    if let Err(e) = cache.increment(&key, 1).await {
        tracing::warn!(
            error = %e,
            user_id = %user_id,
            "Failed to bump user transaction cache version"
        );
    }
}
