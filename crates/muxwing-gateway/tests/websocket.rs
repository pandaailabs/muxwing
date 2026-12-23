use futures_util::{SinkExt, StreamExt};
use muxwing_gateway::{
    context::RequestContext,
    websocket::{DownstreamSocket, SocketError, UpstreamSocket},
};
use pingora::{prelude::Session, protocols::l4::stream::Stream as TcpIo};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::{
    client_async,
    tungstenite::{
        Message,
        protocol::{
            CloseFrame,
            frame::coding::CloseCode,
            frame::{
                Frame,
                coding::{Data, OpCode},
            },
        },
    },
};

#[tokio::test]
#[allow(clippy::result_large_err)] // Tungstenite's handshake callback fixes the error type.
async fn upstream_uses_pingora_transport_and_preserves_native_path_auth_and_frames() {
    use pingora::{connectors::TransportConnector, prelude::HttpPeer};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_hdr_async(
            tcp,
            |request: &tungstenite::handshake::server::Request,
             mut response: tungstenite::handshake::server::Response| {
                assert_eq!(
                    request.uri(),
                    "/v1/speech-to-text/realtime?model_id=fixture&commit_strategy=manual"
                );
                assert_eq!(request.headers()["xi-api-key"], "fixture-upstream");
                response
                    .headers_mut()
                    .insert("request-id", "native-request".parse().unwrap());
                Ok(response)
            },
        )
        .await
        .unwrap();
        ws.send(Message::Text(
            r#"{"message_type":"session_started"}"#.into(),
        ))
        .await
        .unwrap();
        let message = ws.next().await.unwrap().unwrap();
        assert_eq!(message, Message::Text("audio-data".into()));
        ws.send(message).await.unwrap();
        assert!(matches!(
            ws.next().await.unwrap().unwrap(),
            Message::Close(_)
        ));
        ws.flush().await.unwrap();
    });
    let url = format!(
        "http://{address}/v1/speech-to-text/realtime?model_id=fixture&commit_strategy=manual"
    )
    .parse()
    .unwrap();
    let peer = HttpPeer::new(address, false, "localhost".into());
    let mut headers = http::HeaderMap::new();
    let mut key = http::HeaderValue::from_static("fixture-upstream");
    key.set_sensitive(true);
    headers.insert("xi-api-key", key);
    let (mut upstream, response) =
        UpstreamSocket::connect(&TransportConnector::new(None), &peer, &url, &headers, 1024)
            .await
            .unwrap();
    assert_eq!(response["request-id"], "native-request");
    assert_eq!(
        upstream.receive().await.unwrap().unwrap(),
        Message::Text(r#"{"message_type":"session_started"}"#.into())
    );
    upstream
        .send(Message::Text("audio-data".into()))
        .await
        .unwrap();
    assert_eq!(
        upstream.receive().await.unwrap().unwrap(),
        Message::Text("audio-data".into())
    );
    upstream.send(Message::Close(None)).await.unwrap();
    assert!(matches!(
        upstream.receive().await.unwrap(),
        Some(Message::Close(_))
    ));
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn upstream_validates_accept_key_and_does_not_override_handshake_headers() {
    use pingora::{connectors::TransportConnector, prelude::HttpPeer};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let url = format!("http://{address}/realtime").parse().unwrap();
    let peer = HttpPeer::new(address, false, "localhost".into());
    let mut headers = http::HeaderMap::new();
    headers.insert("sec-websocket-key", "override".parse().unwrap());
    assert!(matches!(
        UpstreamSocket::connect(&TransportConnector::new(None), &peer, &url, &headers, 1024).await,
        Err(SocketError::InvalidEndpoint)
    ));
    // No TCP connection is attempted for an invalid adapter handshake.
    assert!(
        timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err()
    );
    let server = tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.unwrap();
        let mut request = vec![0; 4096];
        assert!(tcp.read(&mut request).await.unwrap() > 0);
        tcp.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: incorrect\r\n\r\n").await.unwrap();
    });
    assert!(matches!(
        UpstreamSocket::connect(
            &TransportConnector::new(None),
            &peer,
            &url,
            &http::HeaderMap::new(),
            1024
        )
        .await,
        Err(SocketError::Protocol(_))
    ));
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
}

async fn accept(
    listener: TcpListener,
    limit: usize,
) -> Result<(Session, DownstreamSocket), SocketError> {
    let (tcp, _) = listener.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(TcpIo::from(tcp)));
    assert!(session.read_request().await?);
    let mut ctx = RequestContext::default();
    let socket = DownstreamSocket::accept(&mut session, &mut ctx, limit).await?;
    assert!(ctx.output_committed);
    Ok((session, socket))
}

async fn client(listener: &TcpListener) -> (String, TcpStream) {
    let address = listener.local_addr().unwrap();
    (
        format!("ws://{address}/v1/realtime?intent=transcription"),
        TcpStream::connect(address).await.unwrap(),
    )
}

#[tokio::test]
async fn pingora_upgrade_exchanges_large_text_binary_ping_and_close() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (url, tcp) = client(&listener).await;
    let server = tokio::spawn(async move {
        let (mut session, mut socket) = accept(listener, 65536).await.unwrap();
        while let Some(message) = socket.receive(&mut session).await.unwrap() {
            match message {
                Message::Text(_) | Message::Binary(_) => {
                    socket.send(&mut session, message).await.unwrap()
                }
                Message::Ping(_) => (),
                Message::Close(frame) => assert_eq!(frame.unwrap().code, CloseCode::Normal),
                other => panic!("unexpected message: {other:?}"),
            }
        }
    });
    let (mut ws, response) = client_async(url, tcp).await.unwrap();
    assert_eq!(response.status(), 101);
    assert!(
        response.headers()["x-request-id"]
            .to_str()
            .unwrap()
            .starts_with("req_")
    );
    for message in [
        Message::Text("中文".repeat(4000).into()),
        Message::Binary(vec![1, 2, 3, 255].into()),
    ] {
        ws.send(message.clone()).await.unwrap();
        assert_eq!(ws.next().await.unwrap().unwrap(), message);
    }
    ws.send(Message::Ping(vec![4, 5, 6].into())).await.unwrap();
    assert_eq!(
        ws.next().await.unwrap().unwrap(),
        Message::Pong(vec![4, 5, 6].into())
    );
    ws.close(Some(CloseFrame {
        code: CloseCode::Normal,
        reason: "finished".into(),
    }))
    .await
    .unwrap();
    assert!(matches!(
        ws.next().await.unwrap().unwrap(),
        Message::Close(_)
    ));
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn cancelling_receive_keeps_fragmented_utf8_and_interleaved_control_frames() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (url, tcp) = client(&listener).await;
    let (cancelled, resumed) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut session, mut socket) = accept(listener, 1024).await.unwrap();
        assert!(
            timeout(Duration::from_millis(50), socket.receive(&mut session))
                .await
                .is_err()
        );
        cancelled.send(()).unwrap();
        assert!(matches!(
            socket.receive(&mut session).await.unwrap(),
            Some(Message::Ping(_))
        ));
        let message = socket.receive(&mut session).await.unwrap().unwrap();
        assert_eq!(message, Message::Text("中文".into()));
        socket.send(&mut session, message).await.unwrap();
    });
    let (mut ws, _) = client_async(url, tcp).await.unwrap();
    let bytes = "中文".as_bytes();
    ws.send(Message::Frame(Frame::message(
        bytes[..1].to_vec(),
        OpCode::Data(Data::Text),
        false,
    )))
    .await
    .unwrap();
    resumed.await.unwrap();
    ws.send(Message::Ping(vec![7].into())).await.unwrap();
    ws.send(Message::Frame(Frame::message(
        bytes[1..].to_vec(),
        OpCode::Data(Data::Continue),
        true,
    )))
    .await
    .unwrap();
    assert_eq!(
        ws.next().await.unwrap().unwrap(),
        Message::Pong(vec![7].into())
    );
    assert_eq!(
        ws.next().await.unwrap().unwrap(),
        Message::Text("中文".into())
    );
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn message_limit_applies_across_fragments() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (url, tcp) = client(&listener).await;
    let server = tokio::spawn(async move {
        let (mut session, mut socket) = accept(listener, 16).await.unwrap();
        assert!(matches!(
            socket.receive(&mut session).await,
            Err(SocketError::Protocol(tungstenite::Error::Capacity(_)))
        ));
    });
    let (mut ws, _) = client_async(url, tcp).await.unwrap();
    for (data, opcode, last) in [
        (vec![65; 10], Data::Text, false),
        (vec![65; 10], Data::Continue, true),
    ] {
        ws.send(Message::Frame(Frame::message(
            data,
            OpCode::Data(opcode),
            last,
        )))
        .await
        .unwrap();
    }
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn unmasked_frames_and_unclean_eof_are_rejected() {
    for unmasked in [true, false] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (url, tcp) = client(&listener).await;
        let server = tokio::spawn(async move {
            let (mut session, mut socket) = accept(listener, 1024).await.unwrap();
            assert!(matches!(
                socket.receive(&mut session).await,
                Err(SocketError::Protocol(tungstenite::Error::Protocol(_)))
            ));
        });
        let (mut ws, _) = client_async(url, tcp).await.unwrap();
        if unmasked {
            ws.get_mut().write_all(&[0x81, 1, b'x']).await.unwrap();
        }
        drop(ws);
        timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn invalid_handshake_is_rejected_before_committing_upgrade() {
    for key in [
        "short",
        "!!!!!!!!!!!!!!!!!!!!!!!!",
        "MDEyMzQ1Njc4OWFiY2RlZg==\r\nContent-Length: 1",
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_, mut tcp) = client(&listener).await;
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut session = Session::new_h1(Box::new(TcpIo::from(stream)));
            session.read_request().await.unwrap();
            let mut ctx = RequestContext::default();
            assert!(
                DownstreamSocket::accept(&mut session, &mut ctx, 1024)
                    .await
                    .is_err()
            );
            assert!(!ctx.output_committed);
            session.respond_error(400).await.unwrap();
        });
        tcp.write_all(format!("GET /v1/realtime HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {key}\r\n\r\n").as_bytes()).await.unwrap();
        let mut bytes = [0; 128];
        let n = tcp.read(&mut bytes).await.unwrap();
        assert!(String::from_utf8_lossy(&bytes[..n]).starts_with("HTTP/1.1 400"));
        timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
    }
}
