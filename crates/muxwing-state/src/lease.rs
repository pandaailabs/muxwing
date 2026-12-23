//! Owner-checked, expiring leases for noncritical cache work, never inference locks.
use crate::{Store, Unavailable};
use std::{sync::Arc, time::Duration};

pub struct Lease {
    store: Arc<Store>,
    key: String,
    owner: String,
}
impl Store {
    pub async fn lease(
        self: &Arc<Self>,
        key: &str,
        ttl: Duration,
    ) -> Result<Option<Lease>, Unavailable> {
        let owner = uuid::Uuid::new_v4().to_string();
        if let Some(local) = &self.local {
            return local.acquire_lease(key, &owner, ttl).await.map(|ok| {
                ok.then(|| Lease {
                    store: self.clone(),
                    key: key.into(),
                    owner,
                })
            });
        }
        #[cfg(not(feature = "redis"))]
        return Err(Unavailable);
        #[cfg(feature = "redis")]
        {
            let mut cmd = redis::cmd("SET");
            cmd.arg(key)
                .arg(&owner)
                .arg("NX")
                .arg("PX")
                .arg(ttl.as_millis() as u64);
            let result: Option<String> = self.command("lease_acquire", cmd).await?;
            Ok(result.map(|_| Lease {
                store: self.clone(),
                key: key.into(),
                owner,
            }))
        }
    }
    /// Invalidate only the observed record; a concurrent refresh must survive.
    pub async fn delete_if(&self, key: &str, value: &str) -> Result<(), Unavailable> {
        if let Some(local) = &self.local {
            return local.delete_if(key, value).await;
        }
        #[cfg(not(feature = "redis"))]
        return Err(Unavailable);
        #[cfg(feature = "redis")]
        {
            let mut cmd = redis::cmd("EVAL");
            cmd.arg("if redis.call('GET',KEYS[1]) == ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0")
            .arg(1).arg(key).arg(value);
            let _: i64 = self.command("compare_delete", cmd).await?;
            Ok(())
        }
    }
}
impl Lease {
    pub(crate) async fn take_video_input(
        &self,
        record: &str,
        checkpoint: &str,
        ttl: Duration,
    ) -> Result<Option<String>, Unavailable> {
        if let Some(local) = &self.store.local {
            return local
                .claim(&self.key, &self.owner, record, checkpoint, ttl)
                .await;
        }
        #[cfg(not(feature = "redis"))]
        return Err(Unavailable);
        #[cfg(feature = "redis")]
        {
            let mut cmd = redis::cmd("EVAL");
            cmd.arg("if redis.call('GET',KEYS[1]) ~= ARGV[1] then return nil end; local v=redis.call('GET',KEYS[3]); if not v then return nil end; redis.call('SET',KEYS[2],ARGV[2],'PX',ARGV[3]); redis.call('DEL',KEYS[3]); return v")
            .arg(3).arg(&self.key).arg(record).arg(format!("{record}:input")).arg(&self.owner).arg(checkpoint).arg(ttl.as_millis() as u64);
            self.store.command("video_claim_fallback", cmd).await
        }
    }
    /// Delete metadata and its listing member only while still owning the lease.
    pub async fn delete_indexed_record(
        self,
        record_key: &str,
        index_key: &str,
        member: &str,
    ) -> Result<bool, Unavailable> {
        if let Some(local) = &self.store.local {
            let _ = (index_key, member);
            return local.delete_owned(&self.key, &self.owner, record_key).await;
        }
        #[cfg(not(feature = "redis"))]
        return Err(Unavailable);
        #[cfg(feature = "redis")]
        {
            let mut cmd = redis::cmd("EVAL");
            cmd.arg("if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end redis.call('DEL',KEYS[2],KEYS[4]); redis.call('ZREM',KEYS[3],ARGV[2]); redis.call('DEL',KEYS[1]); return 1")
            .arg(4).arg(&self.key).arg(record_key).arg(index_key).arg(format!("{record_key}:input")).arg(&self.owner).arg(member);
            self.store.command("lease_delete_indexed", cmd).await
        }
    }
    /// Publication and release are atomic. A timed-out worker cannot overwrite a newer owner.
    pub async fn publish(
        self,
        record_key: &str,
        value: &str,
        ttl: Duration,
    ) -> Result<bool, Unavailable> {
        if let Some(local) = &self.store.local {
            return local
                .publish(&self.key, &self.owner, record_key, value, true, ttl)
                .await;
        }
        #[cfg(not(feature = "redis"))]
        return Err(Unavailable);
        #[cfg(feature = "redis")]
        {
            let mut cmd = redis::cmd("EVAL");
            cmd.arg("if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end redis.call('SET',KEYS[2],ARGV[2],'PX',ARGV[3]); redis.call('DEL',KEYS[1]); return 1")
            .arg(2).arg(&self.key).arg(record_key).arg(&self.owner).arg(value).arg(ttl.as_millis() as u64);
            self.store.command("lease_publish", cmd).await
        }
    }
    pub(crate) async fn publish_video(
        self,
        record_key: &str,
        value: &str,
        drop_input: bool,
        ttl: Duration,
    ) -> Result<bool, Unavailable> {
        if let Some(local) = &self.store.local {
            return local
                .publish(&self.key, &self.owner, record_key, value, drop_input, ttl)
                .await;
        }
        #[cfg(not(feature = "redis"))]
        return Err(Unavailable);
        #[cfg(feature = "redis")]
        {
            let mut cmd = redis::cmd("EVAL");
            cmd.arg("if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end redis.call('SET',KEYS[2],ARGV[2],'PX',ARGV[3]); if ARGV[4] == '1' then redis.call('DEL',KEYS[3]) end; redis.call('DEL',KEYS[1]); return 1")
            .arg(3).arg(&self.key).arg(record_key).arg(format!("{record_key}:input")).arg(&self.owner).arg(value).arg(ttl.as_millis() as u64).arg(u8::from(drop_input));
            self.store.command("lease_publish", cmd).await
        }
    }
    pub async fn release(self) -> Result<(), Unavailable> {
        self.store.delete_if(&self.key, &self.owner).await
    }
}
