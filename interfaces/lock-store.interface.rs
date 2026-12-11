use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub enum LockError {
    #[error("invalid lock key or lease timing")]
    InvalidOptions,
    #[error("lock store did not answer in time")]
    StoreTimeout,
    #[error("lease was lost")]
    Lost,
    #[error(transparent)]
    Database(#[from] nest_store_kit::sqlx::Error),
}

#[async_trait::async_trait]
pub trait LockStore: Send + Sync + 'static {
    async fn acquire(
        &self,
        key: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<Option<i64>, LockError>;
    async fn extend(
        &self,
        key: &str,
        owner: &str,
        fence: i64,
        ttl: Duration,
    ) -> Result<bool, LockError>;
    async fn release(&self, key: &str, owner: &str, fence: i64) -> Result<bool, LockError>;
}
