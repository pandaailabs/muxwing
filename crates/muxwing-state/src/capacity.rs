//! Account-wide permits with unique owners and expiry beyond the request deadline.
use crate::{Store, Unavailable};
use std::{sync::Arc, time::Duration};

pub struct Permit {
    store: Arc<Store>,
    key: String,
    #[cfg(feature = "redis")]
    owner: String,
    released: bool,
}
impl std::fmt::Debug for Permit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SharedCapacityPermit")
    }
}
#[cfg(feature = "redis")]
const ACQUIRE: &str = r#"
local t = redis.call('TIME')
local now = t[1]*1000 + math.floor(t[2]/1000)
redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now)
if redis.call('ZCARD',KEYS[1]) >= tonumber(ARGV[1]) then return 0 end
redis.call('ZADD',KEYS[1],now+tonumber(ARGV[3]),ARGV[2])
local last = redis.call('ZRANGE',KEYS[1],-1,-1,'WITHSCORES')
redis.call('PEXPIRE',KEYS[1],math.max(1,tonumber(last[2])-now))
return 1
"#;
impl Store {
    pub async fn capacity(
        self: &Arc<Self>,
        identity: &[u8],
        limit: usize,
        ttl: Duration,
    ) -> Result<Option<Permit>, Unavailable> {
        self.acquire_capacity("capacity", identity, limit, ttl)
            .await
    }
    /// A separate key kind prevents a pool name from colliding with an account ID.
    pub async fn capacity_pool(
        self: &Arc<Self>,
        identity: &[u8],
        limit: usize,
        ttl: Duration,
    ) -> Result<Option<Permit>, Unavailable> {
        self.acquire_capacity("capacity_pool", identity, limit, ttl)
            .await
    }
    async fn acquire_capacity(
        self: &Arc<Self>,
        kind: &str,
        identity: &[u8],
        limit: usize,
        ttl: Duration,
    ) -> Result<Option<Permit>, Unavailable> {
        let key = self.key(kind, identity);
        if let Some(local) = &self.local {
            let _ = ttl;
            if !local.acquire(&key, limit)? {
                return Ok(None);
            }
            return Ok(Some(Permit {
                store: self.clone(),
                key,
                released: false,
                #[cfg(feature = "redis")]
                owner: String::new(),
            }));
        }
        #[cfg(not(feature = "redis"))]
        return Err(Unavailable);
        #[cfg(feature = "redis")]
        {
            let owner = uuid::Uuid::new_v4().to_string();
            let mut command = redis::cmd("EVAL");
            command
                .arg(ACQUIRE)
                .arg(1)
                .arg(&key)
                .arg(limit)
                .arg(&owner)
                .arg(ttl.as_millis().max(1) as u64);
            // Install cleanup before awaiting Redis: cancellation or a lost reply can
            // otherwise leave an accepted owner occupying capacity until lease expiry.
            let mut permit = Permit {
                store: self.clone(),
                key,
                owner,
                released: false,
            };
            let admitted: bool = self.command("capacity_acquire", command).await?;
            if admitted {
                Ok(Some(permit))
            } else {
                permit.released = true;
                Ok(None)
            }
        }
    }
}
impl Permit {
    pub async fn release(mut self) {
        if let Some(local) = &self.store.local {
            local.release(&self.key);
        }
        #[cfg(feature = "redis")]
        if self.store.is_remote() {
            self.remove().await;
        }
        self.released = true;
    }
    #[cfg(feature = "redis")]
    async fn remove(&self) {
        let mut command = redis::cmd("ZREM");
        command.arg(&self.key).arg(&self.owner);
        let _: Result<i64, _> = self.store.command("capacity_release", command).await;
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        if let Some(local) = &self.store.local {
            local.release(&self.key);
            #[cfg(feature = "redis")]
            return;
        }
        #[cfg(feature = "redis")]
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let (store, key, owner) = (self.store.clone(), self.key.clone(), self.owner.clone());
            runtime.spawn(async move {
                let mut command = redis::cmd("ZREM");
                command.arg(key).arg(owner);
                let _: Result<i64, _> = store.command("capacity_release", command).await;
            });
        }
    }
}
