//! HTTP for caller supplied media: public DNS only, no credentials, redirects or retries.
use muxwing_core::providers::AdapterError;
use reqwest::{
    Client,
    dns::{Addrs, Name, Resolve, Resolving},
};
use std::{
    io,
    net::IpAddr,
    sync::{Arc, OnceLock},
};
use url::{Host, Url};

pub(crate) fn client() -> Result<Client, AdapterError> {
    static CLIENT: OnceLock<Client> = OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client.clone());
    }
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .dns_resolver(Arc::new(PublicDns))
        .pool_max_idle_per_host(1)
        .build()
        .map_err(|_| AdapterError::UpstreamUnavailable)?;
    let _ = CLIENT.set(client.clone());
    Ok(CLIENT.get().cloned().unwrap_or(client))
}

pub(crate) fn validate_url(raw: &str) -> Result<Url, AdapterError> {
    let url = Url::parse(raw).map_err(|_| AdapterError::InvalidRequest)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(AdapterError::InvalidRequest);
    }
    match url.host() {
        Some(Host::Domain(_)) => {}
        Some(Host::Ipv4(ip)) if public_ip(ip.into()) => {}
        Some(Host::Ipv6(ip)) if public_ip(ip.into()) => {}
        _ => return Err(AdapterError::InvalidRequest),
    }
    Ok(url)
}

pub(crate) struct PublicDns;
impl Resolve for PublicDns {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            // The connector uses these checked addresses directly: there is no
            // validation lookup followed by an unchecked second DNS resolution.
            let addresses: Vec<_> = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|address| public_ip(address.ip()))
                .collect();
            if addresses.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "image URL has no public address",
                )
                .into());
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(a == 0
                || a == 10
                || a == 127
                || a >= 224
                || a == 100 && (64..=127).contains(&b)
                || a == 169 && b == 254
                || a == 172 && (16..=31).contains(&b)
                || a == 192 && (b == 168 || b == 0 && matches!(c, 0 | 2))
                || a == 198 && (matches!(b, 18 | 19) || b == 51 && c == 100)
                || a == 203 && b == 0 && c == 113)
        }
        IpAddr::V6(ip) => {
            if let Some(ip) = ip.to_ipv4_mapped() {
                return public_ip(ip.into());
            }
            let segments = ip.segments();
            // Conservatively accept global unicast, excluding special-use,
            // transition and documentation networks. Private/link-local cannot
            // bypass the DNS check by using an IPv6 literal.
            segments[0] & 0xe000 == 0x2000
                && !(segments[0] == 0x2001 && (segments[1] < 0x200 || segments[1] == 0xdb8)
                    || segments[0] == 0x2002
                    || segments[0] == 0x3fff && segments[1] & 0xf000 == 0)
        }
    }
}
