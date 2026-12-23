//! Pingora transport shared by native ASR and incremental speech adapters.
use crate::websocket::{SocketError, UpstreamSocket};
use bytes::Bytes;
use muxwing_config::{Retry, discovery::DiscoverySlot};
use muxwing_core::providers::{
    AdapterError, UpstreamErrorFacts,
    realtime::{ConnectError, ConnectedSocket, RealtimeConnector, RealtimeSocket},
};
use pingora::{connectors::TransportConnector, prelude::HttpPeer, upstreams::peer::ALPN};
use std::{sync::Arc, time::Duration};
use tungstenite::Message;
use url::Url;

pub(super) struct Connector {
    pub transport: Arc<TransportConnector>,
    pub endpoint: Url,
    pub access_headers: Option<http::HeaderMap>,
    pub discovery: Option<Arc<DiscoverySlot>>,
    pub retry: Retry,
    pub max_event_bytes: usize,
}

#[async_trait::async_trait]
impl RealtimeConnector for Connector {
    async fn connect(
        &self,
        url: &Url,
        headers: &http::HeaderMap,
    ) -> Result<ConnectedSocket, ConnectError> {
        if url.origin() != self.endpoint.origin() {
            return Err(AdapterError::InvalidRequest.into());
        }
        let host = url.host_str().ok_or(AdapterError::InvalidRequest)?;
        let port = url
            .port_or_known_default()
            .ok_or(AdapterError::InvalidRequest)?;
        let addresses = if let Some(discovery) = &self.discovery {
            vec![discovery.select().ok_or(ConnectError::Transport)?]
        } else {
            super::connection::interleave(
                tokio::net::lookup_host((host, port))
                    .await
                    .map_err(|_| ConnectError::Transport)?,
            )
        };
        let stream = super::connection::connect_first(
            addresses,
            Duration::from_millis(self.retry.connect_race_delay_ms),
            |address| async move {
                let mut peer = HttpPeer::new(address, url.scheme() == "https", host.into());
                peer.options.alpn = ALPN::H1;
                peer.options.connection_timeout =
                    Some(Duration::from_millis(self.retry.connect_timeout_ms));
                peer.options.total_connection_timeout = peer.options.connection_timeout;
                self.transport.new_stream(&peer).await
            },
        )
        .await
        .ok_or(ConnectError::Transport)?
        .map_err(|_| ConnectError::Transport)?;
        let mut handshake_headers = headers.clone();
        if let Some(access) = &self.access_headers {
            handshake_headers.extend(access.clone());
        }
        let (socket, headers) =
            UpstreamSocket::handshake(stream, url, &handshake_headers, self.max_event_bytes)
                .await
                .map_err(|error| match error {
                    SocketError::Protocol(tungstenite::Error::Http(response)) => {
                        let (facts, message) = handshake_error(&response, &handshake_headers);
                        ConnectError::Rejected {
                            status: response.status().as_u16(),
                            facts,
                            message,
                            retry_after: response
                                .headers()
                                .get("retry-after")
                                .and_then(|v| v.to_str().ok())
                                .and_then(|v| {
                                    muxwing_core::protocol::retry_after::parse(
                                        v,
                                        std::time::SystemTime::now(),
                                    )
                                }),
                        }
                    }
                    SocketError::Transport(_)
                    | SocketError::Protocol(tungstenite::Error::Io(_)) => ConnectError::Transport,
                    _ => AdapterError::InvalidResponse.into(),
                })?;
        Ok(ConnectedSocket {
            socket: Box::new(JsonSocket(socket)),
            headers,
        })
    }
}

fn handshake_error(
    response: &http::Response<Option<Vec<u8>>>,
    headers: &http::HeaderMap,
) -> (UpstreamErrorFacts, Option<String>) {
    // Tungstenite exposes only bytes already buffered with the handshake. Do
    // not wait for an error body or classify a partial/oversized document.
    response
        .body()
        .as_deref()
        .filter(|body| {
            body.len() <= 16 * 1024
                && !response.headers().contains_key("transfer-encoding")
                && response
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<usize>().ok())
                    == Some(body.len())
        })
        .map(|body| {
            let value = serde_json::from_slice::<serde_json::Value>(body).ok();
            let error = value
                .as_ref()
                .and_then(|v| v.get("error").or_else(|| v.get("detail")));
            let message =
                super::errors::diagnostic_message(value.as_ref(), error, body, "complete", headers);
            (UpstreamErrorFacts::from_json(body), message)
        })
        .unwrap_or_default()
}

struct JsonSocket(UpstreamSocket);

#[async_trait::async_trait]
impl RealtimeSocket for JsonSocket {
    async fn receive(&mut self) -> Result<Option<Bytes>, AdapterError> {
        loop {
            match self.0.receive().await.map_err(socket_error)? {
                Some(Message::Text(text)) => return Ok(Some(text.into())),
                Some(Message::Ping(_) | Message::Pong(_)) => (),
                Some(Message::Close(frame)) => {
                    if frame.is_some_and(|frame| {
                        !matches!(
                            frame.code,
                            tungstenite::protocol::frame::coding::CloseCode::Normal
                                | tungstenite::protocol::frame::coding::CloseCode::Away
                        )
                    }) {
                        return Err(AdapterError::UpstreamUnavailable);
                    }
                    return Ok(None);
                }
                None => return Ok(None),
                _ => return Err(AdapterError::InvalidResponse),
            }
        }
    }

    async fn send(&mut self, message: Bytes) -> Result<(), AdapterError> {
        let text =
            tungstenite::Utf8Bytes::try_from(message).map_err(|_| AdapterError::InvalidEvent)?;
        self.0.send(Message::Text(text)).await.map_err(socket_error)
    }

    async fn close(&mut self) -> Result<(), AdapterError> {
        self.0
            .send(Message::Close(None))
            .await
            .map_err(socket_error)
    }
}

fn socket_error(error: SocketError) -> AdapterError {
    match error {
        SocketError::Transport(_) | SocketError::Protocol(tungstenite::Error::Io(_)) => {
            AdapterError::UpstreamUnavailable
        }
        _ => AdapterError::InvalidResponse,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_complete_handshake_errors_supply_provider_diagnostics() {
        let body = br#"{"error":{"code":"invalid_api_key","message":"expired test-key"}}"#;
        let mut response = http::Response::builder()
            .status(401)
            .header("content-length", body.len())
            .body(Some(body.to_vec()))
            .unwrap();
        let mut headers = http::HeaderMap::new();
        headers.insert("authorization", "Bearer test-key".parse().unwrap());
        let (facts, message) = handshake_error(&response, &headers);
        assert_eq!(facts.code.as_deref(), Some("invalid_api_key"));
        assert_eq!(message.as_deref(), Some("expired [redacted]"));
        response.body_mut().as_mut().unwrap().pop();
        let (facts, message) = handshake_error(&response, &headers);
        assert!(facts.code.is_none() && message.is_none());
    }
}
