use crate::{LockError, LockStore};
use std::{future::Future, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
pub struct LocksOptions {
    pub ttl: Duration,
    pub store_timeout: Duration,
}

impl Default for LocksOptions {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(30),
            store_timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Clone)]
pub struct LockContext {
    pub fencing_token: i64,
    pub signal: CancellationToken,
}

pub struct Locks {
    store: Arc<dyn LockStore>,
    options: LocksOptions,
}

impl Locks {
    pub fn new(store: Arc<dyn LockStore>, options: LocksOptions) -> Result<Self, LockError> {
        if options.store_timeout.is_zero() || options.ttl <= options.store_timeout.saturating_mul(2)
        {
            return Err(LockError::InvalidOptions);
        }
        Ok(Self { store, options })
    }

    /// Run only while the shared store grants this lease. Fencing remains
    /// necessary at any external system which can accept late writes.
    pub async fn with_lock<T, F>(
        &self,
        key: &str,
        work: impl FnOnce(LockContext) -> F,
    ) -> Result<Option<T>, LockError>
    where
        F: Future<Output = T>,
    {
        if key.is_empty() || key.len() > 255 {
            return Err(LockError::InvalidOptions);
        }
        let owner = uuid::Uuid::new_v4().to_string();
        let Some(fencing_token) = self
            .call(self.store.acquire(key, &owner, self.options.ttl))
            .await?
        else {
            return Ok(None);
        };
        let signal = CancellationToken::new();
        let mut lease = Lease {
            store: self.store.clone(),
            key: key.to_owned(),
            owner,
            fencing_token,
            signal: signal.clone(),
            timeout: self.options.store_timeout,
            released: false,
        };
        let renew = async {
            loop {
                tokio::time::sleep(self.options.ttl / 2).await;
                if !matches!(
                    self.call(self.store.extend(
                        key,
                        &lease.owner,
                        fencing_token,
                        self.options.ttl
                    ))
                    .await,
                    Ok(true)
                ) {
                    return Err(LockError::Lost);
                }
            }
        };
        let result = tokio::select! {
            biased;
            loss = renew => loss,
            result = work(LockContext { fencing_token, signal }) => Ok(Some(result)),
        };
        if result.is_err() {
            lease.signal.cancel();
        }
        let released = self
            .call(self.store.release(key, &lease.owner, fencing_token))
            .await;
        lease.released = released.is_ok();
        match (result, released) {
            (Err(error), _) | (Ok(_), Err(error)) => Err(error),
            (Ok(_), Ok(false)) => Err(LockError::Lost),
            (Ok(value), Ok(true)) => Ok(value),
        }
    }

    async fn call<T>(
        &self,
        work: impl Future<Output = Result<T, LockError>>,
    ) -> Result<T, LockError> {
        tokio::time::timeout(self.options.store_timeout, work)
            .await
            .map_err(|_| LockError::StoreTimeout)?
    }
}

struct Lease {
    store: Arc<dyn LockStore>,
    key: String,
    owner: String,
    fencing_token: i64,
    signal: CancellationToken,
    timeout: Duration,
    released: bool,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.signal.cancel();
        if !self.released
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let (store, key, owner) = (self.store.clone(), self.key.clone(), self.owner.clone());
            let (fence, timeout) = (self.fencing_token, self.timeout);
            runtime.spawn(async move {
                let _ = tokio::time::timeout(timeout, store.release(&key, &owner, fence)).await;
            });
        }
    }
}
