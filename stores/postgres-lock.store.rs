use crate::{LockError, LockStore};
use nest_store_kit::{PgExecutor, StoreMigration, StoreSchemaError, quote_postgres_schema, sqlx};
use std::time::Duration;

pub const MIGRATIONS: &[StoreMigration] = &[StoreMigration {
    version: 1,
    name: "lock_leases",
    up: |schema| {
        vec![format!("CREATE TABLE {schema}.leases (
        key text PRIMARY KEY, owner text NOT NULL, fence bigint NOT NULL, expires_at timestamptz NOT NULL
    )")]
    },
}];

pub struct PostgresLockStore {
    database: PgExecutor,
    table: String,
}

impl PostgresLockStore {
    pub fn new(database: PgExecutor, schema: &str) -> Result<Self, StoreSchemaError> {
        Ok(Self {
            database,
            table: format!("{}.leases", quote_postgres_schema(schema)?),
        })
    }
}

#[async_trait::async_trait]
impl LockStore for PostgresLockStore {
    async fn acquire(
        &self,
        key: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<Option<i64>, LockError> {
        let sql = format!(
            "INSERT INTO {} AS held (key, owner, fence, expires_at)
             VALUES ($1, $2, 1, clock_timestamp() + $3::bigint * interval '1 millisecond')
             ON CONFLICT (key) DO UPDATE SET owner = $2, fence = held.fence + 1,
                expires_at = clock_timestamp() + $3::bigint * interval '1 millisecond'
             WHERE held.expires_at <= clock_timestamp() RETURNING fence",
            self.table
        );
        Ok(sqlx::query_scalar(&sql)
            .bind(key)
            .bind(owner)
            .bind(lease_millis(ttl)?)
            .fetch_optional(self.database.pool())
            .await?)
    }

    async fn extend(
        &self,
        key: &str,
        owner: &str,
        fence: i64,
        ttl: Duration,
    ) -> Result<bool, LockError> {
        let sql = format!(
            "UPDATE {} SET expires_at = clock_timestamp() + $4::bigint * interval '1 millisecond'
            WHERE key=$1 AND owner=$2 AND fence=$3 AND expires_at > clock_timestamp()",
            self.table
        );
        Ok(sqlx::query(&sql)
            .bind(key)
            .bind(owner)
            .bind(fence)
            .bind(lease_millis(ttl)?)
            .execute(self.database.pool())
            .await?
            .rows_affected()
            == 1)
    }

    async fn release(&self, key: &str, owner: &str, fence: i64) -> Result<bool, LockError> {
        let sql = format!(
            "UPDATE {} SET expires_at = clock_timestamp()
            WHERE key=$1 AND owner=$2 AND fence=$3 AND expires_at > clock_timestamp()",
            self.table
        );
        Ok(sqlx::query(&sql)
            .bind(key)
            .bind(owner)
            .bind(fence)
            .execute(self.database.pool())
            .await?
            .rows_affected()
            == 1)
    }
}

fn lease_millis(ttl: Duration) -> Result<i64, LockError> {
    i64::try_from(ttl.as_millis())
        .ok()
        .filter(|value| *value > 0)
        .ok_or(LockError::InvalidOptions)
}
