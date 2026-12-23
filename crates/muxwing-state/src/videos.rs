//! Caller-owned video metadata. Opt-in fallback inputs are kept in a separate expiring key.
use crate::{Store, Unavailable, lease::Lease, now_ms};
use muxwing_core::{
    domain::{AccountId, DeploymentId, ProviderKind},
    protocol::videos::VideoTaskResponse,
};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Job {
    pub task: VideoTaskResponse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback: Option<FallbackAttempt>,
    pub deployment: DeploymentId,
    pub account: AccountId,
    pub provider: ProviderKind,
    pub target_binding: String,
    pub expires_ms: u64,
    pub polled_ms: u64,
    pub media_options: muxwing_core::media::MediaUploadOptions,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub business: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FallbackAttempt {
    pub policy: String,
    pub primary: DeploymentId,
    pub primary_native_id: String,
    pub backup: DeploymentId,
    pub backup_binding: String,
    pub phase: FallbackPhase,
    pub trigger: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FallbackPhase {
    Armed,
    Submitting,
    Finished,
}

impl Job {
    pub fn id(&self) -> &str {
        &self.task.video.id
    }
}

pub struct Repository {
    store: Arc<Store>,
    prefix: String,
}
pub struct JobLease {
    lease: Lease,
    key: String,
}
impl Repository {
    pub fn new(store: Arc<Store>, caller: &str) -> Self {
        let prefix = store.key("videos", caller.as_bytes());
        Self { store, prefix }
    }
    pub async fn ready(&self) -> Result<(), Unavailable> {
        self.store.ping().await
    }
    fn record_key(&self, id: &str) -> String {
        format!("{}:{id}", self.prefix)
    }
    fn index_key(&self) -> String {
        format!("{}:index", self.prefix)
    }
    pub async fn insert(&self, job: &Job) -> Result<(), Unavailable> {
        self.insert_with_input(job, None).await
    }
    pub async fn insert_with_input(
        &self,
        job: &Job,
        input: Option<&str>,
    ) -> Result<(), Unavailable> {
        let value = serde_json::to_string(job).map_err(|_| Unavailable)?;
        if let Some(local) = &self.store.local {
            return local
                .insert(
                    self.record_key(job.id()),
                    self.prefix.clone(),
                    job.id().to_owned(),
                    value,
                    input.map(str::to_owned),
                    job.expires_ms,
                )
                .await;
        }
        #[cfg(not(feature = "redis"))]
        return Err(Unavailable);
        #[cfg(feature = "redis")]
        {
            let mut cmd = redis::cmd("EVAL");
            cmd.arg("if redis.call('EXISTS',KEYS[1]) == 1 then return 0 end redis.call('SET',KEYS[1],ARGV[1],'PX',ARGV[2]); if ARGV[5] ~= '' then redis.call('SET',KEYS[3],ARGV[5],'PX',ARGV[2]) end; redis.call('ZADD',KEYS[2],ARGV[3],ARGV[4]); redis.call('PEXPIRE',KEYS[2],604800000); return 1")
            .arg(3).arg(self.record_key(job.id())).arg(self.index_key()).arg(format!("{}:input", self.record_key(job.id()))).arg(value)
            .arg(job.expires_ms.saturating_sub(now_ms()).max(1)).arg(now_ms()).arg(job.id()).arg(input.unwrap_or_default());
            let inserted: bool = self.store.command("video_insert", cmd).await?;
            if !inserted {
                return Err(Unavailable);
            }
            Ok(())
        }
    }
    pub async fn get(&self, id: &str) -> Result<Option<Job>, Unavailable> {
        self.store
            .get(&self.record_key(id))
            .await?
            .map(|value| serde_json::from_str(&value).map_err(|_| Unavailable))
            .transpose()
    }
    pub async fn lock(&self, id: &str, ttl: Duration) -> Result<Option<JobLease>, Unavailable> {
        let key = self.record_key(id);
        Ok(self
            .store
            .lease(&format!("{key}:lock"), ttl)
            .await?
            .map(|lease| JobLease { lease, key }))
    }
    pub async fn remove(&self, id: &str) -> Result<(), Unavailable> {
        let record = self.record_key(id);
        if let Some(local) = &self.store.local {
            return local.remove(record).await;
        }
        #[cfg(not(feature = "redis"))]
        return Err(Unavailable);
        #[cfg(feature = "redis")]
        {
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                "redis.call('DEL',KEYS[1],KEYS[3]); redis.call('ZREM',KEYS[2],ARGV[1]); return 1",
            )
            .arg(3)
            .arg(&record)
            .arg(self.index_key())
            .arg(format!("{record}:input"))
            .arg(id);
            let _: i64 = self.store.command("video_delete", cmd).await?;
            Ok(())
        }
    }
    pub async fn list(
        &self,
        after: Option<&str>,
        limit: usize,
        ascending: bool,
    ) -> Result<(Vec<Job>, bool), Unavailable> {
        // Atomic paging also removes expired records, keeping the index bounded.
        if let Some(local) = &self.store.local {
            return local
                .list(
                    self.prefix.clone(),
                    after.map(str::to_owned),
                    limit,
                    ascending,
                )
                .await;
        }
        #[cfg(not(feature = "redis"))]
        return Err(Unavailable);
        #[cfg(feature = "redis")]
        {
            let mut cmd = redis::cmd("EVAL");
            cmd.arg("local rank=-1; if ARGV[1] ~= '' then rank=redis.call(ARGV[3] == 'asc' and 'ZRANK' or 'ZREVRANK',KEYS[1],ARGV[1]); if not rank then return redis.error_reply('INVALID_CURSOR') end end; local out={}; local cursor=rank+1; while #out <= tonumber(ARGV[2]) do local ids=redis.call(ARGV[3] == 'asc' and 'ZRANGE' or 'ZREVRANGE',KEYS[1],cursor,cursor+255); if #ids == 0 then break end; for _,id in ipairs(ids) do local v=redis.call('GET',ARGV[4]..':'..id); if v then cursor=cursor+1; table.insert(out,v); if #out > tonumber(ARGV[2]) then break end else redis.call('ZREM',KEYS[1],id) end end end; return out")
            .arg(1).arg(self.index_key()).arg(after.unwrap_or("")).arg(limit).arg(if ascending{"asc"}else{"desc"}).arg(&self.prefix);
            let values: Vec<String> = self.store.command("video_list", cmd).await?;
            let more = values.len() > limit;
            let jobs = values
                .into_iter()
                .take(limit)
                .map(|v| serde_json::from_str(&v).map_err(|_| Unavailable))
                .collect::<Result<_, _>>()?;
            Ok((jobs, more))
        }
    }
}
impl JobLease {
    /// Fence the billable POST before it can leave this process. A lost response
    /// or expired owner cannot claim the input a second time.
    pub async fn claim_input(&self, job: &Job) -> Result<Option<String>, Unavailable> {
        self.lease
            .take_video_input(
                &self.key,
                &serde_json::to_string(job).map_err(|_| Unavailable)?,
                Duration::from_millis(job.expires_ms.saturating_sub(now_ms()).max(1)),
            )
            .await
    }
    pub async fn remove(self, repository: &Repository, id: &str) -> Result<bool, Unavailable> {
        self.lease
            .delete_indexed_record(&self.key, &repository.index_key(), id)
            .await
    }
    pub async fn publish(self, job: &Job) -> Result<bool, Unavailable> {
        let value = serde_json::to_string(job).map_err(|_| Unavailable)?;
        self.lease
            .publish_video(
                &self.key,
                &value,
                job.fallback
                    .as_ref()
                    .is_none_or(|f| f.phase != FallbackPhase::Armed),
                Duration::from_millis(job.expires_ms.saturating_sub(now_ms()).max(1)),
            )
            .await
    }
    pub async fn release(self) -> Result<(), Unavailable> {
        self.lease.release().await
    }
}
