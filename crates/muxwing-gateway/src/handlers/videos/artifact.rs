//! Bounded artifact delivery; provider credentials never reach the media origin.
use super::*;
use bytes::{Bytes, BytesMut};
use pingora::http::ResponseHeader;
use std::net::IpAddr;
use tokio::time::{Instant, timeout_at};

async fn open(
    snapshot: &Snapshot,
    job: &Job,
    deadline: Instant,
) -> std::result::Result<reqwest::Response, ExecutionError> {
    let (mut url, mut credential) = if let Some(path) = &job.task.download_path {
        super::bound_request(job, snapshot)?;
        let deployment = &snapshot.config.deployments[&job.deployment];
        let account = &snapshot.config.accounts[&deployment.account];
        if !account.enabled {
            return Err(download_error());
        }
        let base = &snapshot.config.providers[&account.provider]
            .endpoint(Operation::VideoRetrieve)
            .base_url;
        let url = url::Url::parse(&format!("{}/{}", base.as_str().trim_end_matches('/'), path))
            .map_err(|_| download_error())?;
        if path.starts_with('/')
            || path.split('/').any(|v| matches!(v, "." | ".."))
            || url.origin() != base.origin()
        {
            return Err(download_error());
        }
        let source = snapshot.credentials.get(&job.account).ok_or_else(|| {
            download_error().for_target(
                snapshot,
                &job.deployment,
                "credential not configured".into(),
            )
        })?;
        let secret = timeout_at(deadline, source.token())
            .await
            .map_err(|_| {
                download_error().for_target(
                    snapshot,
                    &job.deployment,
                    "credential deadline exceeded".into(),
                )
            })?
            .map_err(|e| download_error().for_target(snapshot, &job.deployment, e.to_string()))?;
        let headers = source.headers_for(&url).cloned();
        (url, Some((secret, headers)))
    } else {
        (
            url::Url::parse(
                job.task
                    .download_url
                    .as_deref()
                    .ok_or_else(download_error)?,
            )
            .map_err(|_| download_error())?,
            None,
        )
    };
    let mut response = None;
    for redirect in 0..=1 {
        let host = url.host_str().ok_or_else(download_error)?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(download_error());
        }
        let port = url.port_or_known_default().ok_or_else(download_error)?;
        let addresses: Vec<_> = timeout_at(
            deadline,
            tokio::net::lookup_host((host.trim_matches(['[', ']']), port)),
        )
        .await
        .map_err(|_| download_error())?
        .map_err(|_| download_error())?
        .collect();
        let same_origin = snapshot
            .config
            .deployments
            .get(&job.deployment)
            .and_then(|d| snapshot.config.accounts.get(&d.account))
            .and_then(|a| snapshot.config.providers.get(&a.provider))
            .is_some_and(|p| {
                p.endpoint(Operation::VideoRetrieve).base_url.origin() == url.origin()
            });
        if addresses.is_empty() || (!same_origin && addresses.iter().any(|a| !public_ip(a.ip()))) {
            return Err(download_error());
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(deadline.saturating_duration_since(Instant::now()))
            .resolve_to_addrs(host, &addresses)
            .build()
            .map_err(|_| download_error())?;
        let mut request = client.get(url.clone());
        if let Some((secret, headers)) = credential.take() {
            if !same_origin {
                return Err(download_error());
            }
            request = request.bearer_auth(secret.expose());
            if let Some(headers) = headers {
                request = request.headers(headers);
            }
        }
        let received = timeout_at(deadline, request.send())
            .await
            .map_err(|_| download_error())?
            .map_err(|_| download_error())?;
        if received.status().is_redirection() && redirect == 0 {
            let location = received
                .headers()
                .get("location")
                .and_then(|v| v.to_str().ok())
                .filter(|v| v.len() <= 8192)
                .ok_or_else(download_error)?;
            url = url.join(location).map_err(|_| download_error())?;
            // Authentication belongs to the provider origin only, never a redirected artifact.
            credential = None;
        } else {
            response = Some(received);
            break;
        }
    }
    let response = response.ok_or_else(download_error)?;
    if !response.status().is_success() {
        return Err(download_error());
    }
    if response
        .content_length()
        .is_some_and(|n| n > snapshot.config.videos.max_download_bytes as u64)
    {
        return Err(too_large());
    }
    let mime = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .unwrap_or("")
        .trim();
    if !matches!(mime, "video/mp4" | "application/octet-stream") {
        return Err(download_error());
    }
    Ok(response)
}
pub(super) async fn collect(
    snapshot: &Snapshot,
    job: &Job,
    memory: &crate::buffering::Reservation,
) -> std::result::Result<Bytes, ExecutionError> {
    let deadline =
        Instant::now() + Duration::from_millis(snapshot.config.videos.download_timeout_ms);
    let limit = snapshot.config.videos.max_download_bytes.min(
        snapshot
            .config
            .media
            .as_ref()
            .map_or(0, |m| m.limits.max_object_bytes),
    );
    let mut response = open(snapshot, job, deadline).await?;
    if response.content_length().is_some_and(|n| n > limit as u64) {
        return Err(too_large());
    }
    let mut body = BytesMut::new();
    while let Some(chunk) = timeout_at(deadline, response.chunk())
        .await
        .map_err(|_| download_error())?
        .map_err(|_| download_error())?
    {
        if chunk.len() > limit.saturating_sub(body.len()) {
            return Err(too_large());
        }
        memory.payload(body.len() + chunk.len())?;
        body.extend_from_slice(&chunk);
    }
    if !is_mp4(&body) {
        return Err(download_error());
    }
    Ok(body.freeze())
}
pub(super) async fn stream(
    session: &mut Session,
    ctx: &mut RequestContext,
    engine: &ExecutionEngine,
    snapshot: &Snapshot,
    job: &Job,
) -> std::result::Result<(), ExecutionError> {
    let deadline =
        Instant::now() + Duration::from_millis(snapshot.config.videos.download_timeout_ms);
    timeout_at(deadline, async {
        let mut response = open(snapshot, job, deadline).await?;
        let content_length = response.content_length();
        let memory = engine.buffers.reserve(true);
        let mut first = BytesMut::new();
        while first.len() < 12 {
            let chunk = response
                .chunk()
                .await
                .map_err(|_| download_error())?
                .ok_or_else(download_error)?;
            if chunk.len()
                > snapshot
                    .config
                    .videos
                    .max_download_bytes
                    .saturating_sub(first.len())
            {
                return Err(too_large());
            }
            memory.payload(first.len() + chunk.len())?;
            first.extend_from_slice(&chunk);
        }
        if !is_mp4(&first) {
            return Err(download_error());
        }
        let mut header = ResponseHeader::build(200, None).map_err(|_| download_error())?;
        header
            .insert_header("content-type", "video/mp4")
            .map_err(|_| download_error())?;
        header
            .insert_header(
                "content-disposition",
                format!("attachment; filename=\"{}.mp4\"", job.id()),
            )
            .map_err(|_| download_error())?;
        header
            .insert_header("cache-control", "private, no-store")
            .map_err(|_| download_error())?;
        header
            .insert_header("x-request-id", ctx.request_id.as_str())
            .map_err(|_| download_error())?;
        if let Some(length) = content_length {
            header
                .insert_header("content-length", length.to_string())
                .map_err(|_| download_error())?;
        }
        ctx.output_committed = true;
        session
            .write_response_header(Box::new(header), false)
            .await
            .map_err(|_| download_error())?;
        let mut total = first.len();
        session
            .write_response_body(Some(first.freeze()), false)
            .await
            .map_err(|_| download_error())?;
        while let Some(chunk) = response.chunk().await.map_err(|_| download_error())? {
            if chunk.len()
                > snapshot
                    .config
                    .videos
                    .max_download_bytes
                    .saturating_sub(total)
            {
                return Err(too_large());
            }
            total += chunk.len();
            memory.payload(chunk.len())?;
            session
                .write_response_body(Some(chunk), false)
                .await
                .map_err(|_| download_error())?;
        }
        session
            .write_response_body(None, true)
            .await
            .map_err(|_| download_error())?;
        Ok(())
    })
    .await
    .map_err(|_| ExecutionError::new(504, "video_download_timeout", "Video download timed out"))?
}
pub(super) fn is_mp4(bytes: &[u8]) -> bool {
    bytes.len() >= 12 && &bytes[4..8] == b"ftyp"
}
fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v) => {
            !v.is_private()
                && !v.is_loopback()
                && !v.is_link_local()
                && !v.is_multicast()
                && !v.is_unspecified()
                && !v.is_broadcast()
                && v.octets()[0] != 0
                && v.octets()[0] < 224
                && !(v.octets()[0] == 100 && (64..=127).contains(&v.octets()[1]))
        }
        IpAddr::V6(v) => v.to_ipv4_mapped().map_or_else(
            || {
                !v.is_loopback()
                    && !v.is_unspecified()
                    && !v.is_multicast()
                    && (v.segments()[0] & 0xfe00) != 0xfc00
                    && (v.segments()[0] & 0xffc0) != 0xfe80
            },
            |v| public_ip(IpAddr::V4(v)),
        ),
    }
}
fn download_error() -> ExecutionError {
    ExecutionError::new(
        502,
        "video_download_failed",
        "Video artifact is unreadable or invalid",
    )
}
fn too_large() -> ExecutionError {
    ExecutionError::new(
        502,
        "video_too_large",
        "Video exceeds the configured download or storage limit",
    )
}
