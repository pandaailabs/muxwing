//! Pingora establishes TCP/TLS; Tungstenite performs RFC 6455 handshake and framing.
use super::{SocketError, check_message, limits};
use futures_util::{SinkExt, StreamExt};
use http::HeaderMap;
use pingora::{
    connectors::TransportConnector, prelude::HttpPeer, protocols::Stream, upstreams::peer::ALPN,
};
use tokio_tungstenite::{WebSocketStream, client_async_with_config};
use tungstenite::{Message, client::IntoClientRequest};
use url::Url;

pub struct UpstreamSocket {
    stream: WebSocketStream<Stream>,
    max_message_bytes: usize,
}

impl UpstreamSocket {
    /// The caller owns connect/read/write deadlines and account retry decisions.
    /// Upgraded connections are dedicated to one session and never returned to a pool.
    pub async fn connect(
        connector: &TransportConnector,
        peer: &HttpPeer,
        endpoint: &Url,
        headers: &HeaderMap,
        max_message_bytes: usize,
    ) -> Result<(Self, HeaderMap), SocketError> {
        // Validate adapter output before opening a socket.
        request(endpoint, headers)?;
        limits(max_message_bytes)?;
        let mut peer = peer.clone();
        peer.options.alpn = ALPN::H1;
        let stream = connector.new_stream(&peer).await?;
        Self::handshake(stream, endpoint, headers, max_message_bytes).await
    }

    /// Called only after selecting one TCP/TLS connection; address racing must
    /// not create duplicate billable WebSocket sessions on multiple addresses.
    pub async fn handshake(
        stream: Stream,
        endpoint: &Url,
        headers: &HeaderMap,
        max_message_bytes: usize,
    ) -> Result<(Self, HeaderMap), SocketError> {
        let config = limits(max_message_bytes)?;
        let request = request(endpoint, headers)?;
        let (stream, response) = client_async_with_config(request, stream, Some(config)).await?;
        Ok((
            Self {
                stream,
                max_message_bytes,
            },
            response.into_parts().0.headers,
        ))
    }

    /// Like StreamExt::next, cancellation leaves unread frames in the codec.
    pub async fn receive(&mut self) -> Result<Option<Message>, SocketError> {
        self.stream.next().await.transpose().map_err(Into::into)
    }

    /// A cancelled write requires dropping the session, not retrying the same audio.
    pub async fn send(&mut self, message: Message) -> Result<(), SocketError> {
        check_message(&message, self.max_message_bytes)?;
        self.stream.send(message).await.map_err(Into::into)
    }
}

fn request(endpoint: &Url, headers: &HeaderMap) -> Result<http::Request<()>, SocketError> {
    let scheme = match endpoint.scheme() {
        "http" => "ws",
        "https" => "wss",
        _ => return Err(SocketError::InvalidEndpoint),
    };
    if endpoint.host_str().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.fragment().is_some()
    {
        return Err(SocketError::InvalidEndpoint);
    }
    let mut url = endpoint.clone();
    url.set_scheme(scheme)
        .map_err(|_| SocketError::InvalidEndpoint)?;
    let mut request = url.as_str().into_client_request()?;
    for (name, value) in headers {
        if name.as_str().starts_with("sec-websocket-")
            || matches!(
                name.as_str(),
                "host" | "connection" | "upgrade" | "content-length" | "transfer-encoding"
            )
        {
            return Err(SocketError::InvalidEndpoint);
        }
        request.headers_mut().insert(name.clone(), value.clone());
    }
    Ok(request)
}
