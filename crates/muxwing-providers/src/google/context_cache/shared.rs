use super::{Manager, Resource, Work, control};
use muxwing_state::{Store, now_ms};
use serde::{Deserialize, Serialize};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub(super) struct Update {
    pub resource: Option<Resource>,
    pub too_small: bool,
    pub retry: Option<Duration>,
}
impl From<Option<Resource>> for Update {
    fn from(resource: Option<Resource>) -> Self {
        Self {
            too_small: resource.is_none(),
            resource,
            retry: None,
        }
    }
}
#[derive(Default, Serialize, Deserialize)]
struct Record {
    name: Option<String>,
    expires_ms: u64,
    too_small: bool,
    retry_ms: u64,
}
impl Record {
    fn update(self, raw: String, work: &Work) -> Result<Update, control::Failure> {
        let now = now_ms();
        let resource = match self.name {
            Some(name) if self.expires_ms > now.saturating_add(5000) => {
                let parts: Vec<_> = name.split('/').collect();
                if parts.len() != 6
                    || parts[0] != "projects"
                    || parts[2] != "locations"
                    || parts[3] != work.location
                    || parts[4] != "cachedContents"
                    || parts.iter().any(|s| {
                        s.is_empty()
                            || !s
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                    })
                {
                    return Err(failure("invalid shared cache resource"));
                }
                Some(Resource {
                    name,
                    expires: Instant::now()
                        + Duration::from_millis(
                            (self.expires_ms - now).min(work.options.ttl_seconds * 1000),
                        ),
                    shared_value: Some(raw),
                })
            }
            _ => None,
        };
        Ok(Update {
            resource,
            too_small: self.too_small,
            retry: (self.retry_ms > now)
                .then(|| Duration::from_millis((self.retry_ms - now).min(300_000))),
        })
    }
}
fn failure(message: &str) -> control::Failure {
    control::Failure::new("shared_state_unavailable", message)
}

async fn load(store: &Store, key: &str, work: &Work) -> Result<Option<Update>, control::Failure> {
    let Some(raw) = store
        .get(key)
        .await
        .map_err(|_| failure("cannot load shared cache metadata"))?
    else {
        return Ok(None);
    };
    if raw.len() > 8192 {
        return Err(failure("shared cache metadata exceeds size limit"));
    }
    let record: Record =
        serde_json::from_str(&raw).map_err(|_| failure("invalid shared cache metadata"))?;
    record.update(raw, work).map(Some)
}
fn current(update: &Update, work: &Work) -> bool {
    update.too_small
        || update.retry.is_some()
        || update.resource.as_ref().is_some_and(|r| {
            r.expires > Instant::now() + Duration::from_secs(work.options.refresh_before_seconds)
        })
}

pub(super) async fn update(
    work: &mut Work,
    manager: &Manager,
    progress: &mut control::Progress,
    store: &Arc<Store>,
) -> Result<Update, control::Failure> {
    progress.operation = "shared_cache";
    progress.stage = "redis_read";
    let base = store.key("prefix", &work.key);
    let key = format!("{base}:record");
    if let Some(update) = load(store, &key, work).await? {
        if current(&update, work) {
            return Ok(update);
        }
        work.resource = update.resource;
    } else {
        work.resource = None;
    }
    if !work.allow_create {
        return Ok(Update {
            resource: work.resource.clone(),
            too_small: false,
            retry: None,
        });
    }
    progress.stage = "redis_lease";
    let Some(lease) = store
        .lease(&format!("{base}:lease"), Duration::from_secs(20))
        .await
        .map_err(|_| failure("cannot acquire shared cache lease"))?
    else {
        return Ok(Update {
            resource: work.resource.clone(),
            too_small: false,
            retry: Some(Duration::from_secs(1)),
        });
    };
    // Another owner may have published between our read and successful acquisition.
    if let Some(update) = load(store, &key, work).await? {
        if current(&update, work) {
            let _ = lease.release().await;
            return Ok(update);
        }
        work.resource = update.resource;
    }
    progress.operation = if work.resource.is_some() {
        "refresh"
    } else {
        "create"
    };
    progress.stage = "credential";
    let result = tokio::time::timeout(Duration::from_secs(10), work.update(manager, progress))
        .await
        .unwrap_or_else(|_| {
            Err(control::Failure::new(
                "timeout",
                "cache control work exceeded its 10 second deadline",
            ))
        });
    let mut record = Record::default();
    let resource = match &result {
        Ok(resource) => {
            record.too_small = resource.is_none();
            resource.clone()
        }
        Err(_) => {
            record.retry_ms = now_ms().saturating_add(300_000);
            if progress.operation == "refresh" && progress.status == Some(404) {
                None
            } else {
                work.resource.clone()
            }
        }
    };
    if let Some(resource) = &resource {
        record.name = Some(resource.name.clone());
        record.expires_ms = now_ms().saturating_add(
            resource
                .expires
                .saturating_duration_since(Instant::now())
                .as_millis() as u64,
        );
    }
    let raw = serde_json::to_string(&record).expect("cache metadata is serializable");
    let ttl_ms = if record.too_small {
        7_200_000
    } else {
        record
            .expires_ms
            .max(record.retry_ms)
            .saturating_sub(now_ms())
            .max(1000)
    };
    let published = lease
        .publish(&key, &raw, Duration::from_millis(ttl_ms))
        .await;
    // Preserve the original provider diagnostic if publication also failed.
    let result = result?;
    if !matches!(published, Ok(true)) {
        return Err(failure("shared cache publication failed or lease expired"));
    }
    let mut update = Update::from(result);
    if let Some(resource) = &mut update.resource {
        resource.shared_value = Some(raw);
    }
    Ok(update)
}
