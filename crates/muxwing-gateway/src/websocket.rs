//! RFC 6455 framing is owned by Tungstenite; Pingora retains the upgraded socket.
use crate::context::RequestContext;
use bytes::{Buf, Bytes};
use pingora::{http::ResponseHeader, prelude::Session, protocols::http::HttpTask};
use std::io::{self, Read, Write};
use tungstenite::{
    Error as WebSocketError, Message, WebSocket,
    handshake::server::create_response,
    protocol::{Role, WebSocketConfig},
};

mod upstream;
pub use upstream::UpstreamSocket;

#[derive(Debug, thiserror::Error)]
pub enum SocketError {
    #[error("WebSocket requires an HTTP/1.1 upgrade without an HTTP request body")]
    InvalidUpgrade,
    #[error("WebSocket limits must be nonzero and fit the frame buffer")]
    InvalidLimits,
    #[error("invalid upstream WebSocket endpoint or transport header override")]
    InvalidEndpoint,
    #[error("WebSocket transport failed")]
    Transport(#[from] Box<pingora::Error>),
    #[error("WebSocket protocol failed")]
    Protocol(#[from] WebSocketError),
}

fn limits(max_message_bytes: usize) -> Result<WebSocketConfig, SocketError> {
    let max_buffer = max_message_bytes
        .checked_add(1024)
        .filter(|_| max_message_bytes > 0)
        .ok_or(SocketError::InvalidLimits)?;
    Ok(WebSocketConfig::default()
        .read_buffer_size(8192.min(max_buffer))
        .write_buffer_size(0)
        .max_write_buffer_size(max_buffer)
        .max_message_size(Some(max_message_bytes))
        .max_frame_size(Some(max_message_bytes)))
}

fn check_message(message: &Message, limit: usize) -> Result<(), SocketError> {
    if message.len() > limit {
        return Err(
            WebSocketError::Capacity(tungstenite::error::CapacityError::MessageTooLong {
                size: message.len(),
                max_size: limit,
            })
            .into(),
        );
    }
    Ok(())
}

/// Incremental codec input/output, with no socket ownership or protocol logic.
/// `WouldBlock` lets Tungstenite preserve incomplete frames between Pingora reads.
struct CodecIo {
    input: Bytes,
    output: Vec<u8>,
    max_output: usize,
    eof: bool,
}
impl Read for CodecIo {
    fn read(&mut self, target: &mut [u8]) -> io::Result<usize> {
        if target.is_empty() || (self.eof && self.input.is_empty()) {
            return Ok(0);
        }
        if self.input.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let count = target.len().min(self.input.len());
        target[..count].copy_from_slice(&self.input[..count]);
        self.input.advance(count);
        Ok(count)
    }
}
impl Write for CodecIo {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let available = self.max_output - self.output.len();
        if available == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let count = available.min(bytes.len());
        self.output.extend_from_slice(&bytes[..count]);
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub struct DownstreamSocket {
    codec: WebSocket<CodecIo>,
    pending: Option<Message>,
    closed: bool,
    max_message_bytes: usize,
}

impl DownstreamSocket {
    pub async fn accept(
        session: &mut Session,
        ctx: &mut RequestContext,
        max_message_bytes: usize,
    ) -> Result<Self, SocketError> {
        let config = limits(max_message_bytes)?;
        let header = session.req_header();
        if header.version != http::Version::HTTP_11
            || header.headers.contains_key(http::header::TRANSFER_ENCODING)
            || header
                .headers
                .get(http::header::CONTENT_LENGTH)
                .is_some_and(|v| v != "0")
        {
            return Err(SocketError::InvalidUpgrade);
        }
        let mut request = http::Request::new(());
        *request.method_mut() = header.method.clone();
        *request.uri_mut() = header.uri.clone();
        *request.version_mut() = header.version;
        *request.headers_mut() = header.headers.clone();
        let accepted = create_response(&request)?;
        let mut response = ResponseHeader::build(accepted.status().as_u16(), Some(4))?;
        for (name, value) in accepted.headers() {
            response.insert_header(name.clone(), value.clone())?;
        }
        response.insert_header("x-request-id", &ctx.request_id)?;
        session.set_proxy_tasks_enabled(true);
        session
            .write_response_header(Box::new(response), false)
            .await?;
        ctx.output_committed = true;
        Ok(Self {
            codec: WebSocket::from_raw_socket(
                CodecIo {
                    input: Bytes::new(),
                    output: Vec::new(),
                    max_output: config.max_write_buffer_size,
                    eof: false,
                },
                Role::Server,
                Some(config),
            ),
            pending: None,
            closed: false,
            max_message_bytes,
        })
    }

    /// Cancel-safe: parsed messages and queued writes survive a losing select branch.
    pub async fn receive(&mut self, session: &mut Session) -> Result<Option<Message>, SocketError> {
        loop {
            self.flush(session).await?;
            if let Some(message) = self.pending.take() {
                return Ok(Some(message));
            }
            if self.closed {
                return Ok(None);
            }
            match self.codec.read() {
                Ok(message) => self.pending = Some(message),
                Err(WebSocketError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                    // read() may have queued a ping/close reply before requesting input.
                    self.flush(session).await?;
                    if self.closed {
                        continue;
                    }
                    match session.read_request_body().await? {
                        Some(bytes) => self.codec.get_mut().input = bytes,
                        None => self.codec.get_mut().eof = true,
                    }
                }
                Err(WebSocketError::ConnectionClosed) => self.closed = true,
                Err(error) => return Err(error.into()),
            }
        }
    }

    pub async fn send(
        &mut self,
        session: &mut Session,
        message: Message,
    ) -> Result<(), SocketError> {
        check_message(&message, self.max_message_bytes)?;
        self.flush(session).await?;
        self.codec.write(message)?;
        self.flush(session).await
    }

    async fn flush(&mut self, session: &mut Session) -> Result<(), SocketError> {
        loop {
            let blocked = if self.closed {
                false
            } else {
                match self.codec.flush() {
                    Ok(()) => false,
                    Err(WebSocketError::ConnectionClosed) => {
                        self.closed = true;
                        false
                    }
                    Err(WebSocketError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                        true
                    }
                    Err(error) => return Err(error.into()),
                }
            };
            let output = std::mem::take(&mut self.codec.get_mut().output);
            if !output.is_empty() {
                // Upgraded bytes bypass HTTP body modules (compression/chunking).
                session
                    .as_downstream_mut()
                    .send_downstream_proxy_task(HttpTask::UpgradedBody(
                        Some(Bytes::from(output)),
                        false,
                    ));
            }
            // Pingora retains partial socket writes when this future is cancelled.
            session
                .as_downstream_mut()
                .write_downstream_proxy_tasks()
                .await?;
            if !blocked {
                return Ok(());
            }
        }
    }
}
