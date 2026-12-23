use super::*;

async fn serve_shared(gateway: Gateway, listener: &TcpListener) {
    let (tcp, _) = listener.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(tcp)));
    assert!(session.read_request().await.unwrap());
    gateway
        .request_filter(&mut session, &mut gateway.new_ctx())
        .await
        .unwrap();
}

async fn append(ws: &mut WebSocketStream<TcpStream>) {
    send(
        ws,
        json!({"type":"input_audio_buffer.append","audio":"AAAAAA=="}),
    )
    .await;
}

async fn commit(ws: &mut WebSocketStream<TcpStream>, item: &str) {
    send(ws, json!({"type":"input_audio_buffer.committed","event_id":format!("commit_{item}"),"item_id":item,"previous_item_id":null})).await;
}

async fn completed(ws: &mut WebSocketStream<TcpStream>, item: &str) {
    send(ws, json!({"type":"conversation.item.input_audio_transcription.completed","event_id":format!("done_{item}"),"item_id":item,"content_index":0,"transcript":"hello","usage":{"type":"tokens","input_tokens":3,"output_tokens":2,"total_tokens":5}})).await;
}

async fn close_from_client(ws: &mut WebSocketStream<TcpStream>) {
    assert!(matches!(
        ws.next().await.unwrap().unwrap(),
        Message::Close(_)
    ));
    ws.flush().await.unwrap();
}

#[tokio::test]
async fn failed_transcription_consumes_session_budget_before_more_audio_is_forwarded() {
    let native = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine) = gateway(native.local_addr().unwrap(), |config| {
        config.limits.realtime.max_pending_items = 1;
        config.limits.realtime.max_session_items = 1;
    });
    let native = tokio::spawn(async move {
        let mut ws = accept_native(native).await;
        assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.append");
        assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.commit");
        commit(&mut ws, "failed").await;
        send(&mut ws, json!({"type":"conversation.item.input_audio_transcription.failed","event_id":"failed_1","item_id":"failed","content_index":0,"error":{"type":"transcription_error","message":"Unintelligible audio"}})).await;
        // Exhausting the session budget must not submit another billable buffer.
        close_from_client(&mut ws).await;
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let run = async {
        let mut ws = client(&listener).await;
        next(&mut ws).await;
        send(&mut ws, update()).await;
        next(&mut ws).await;
        append(&mut ws).await;
        send(&mut ws, json!({"type":"input_audio_buffer.commit"})).await;
        assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.committed");
        assert_eq!(
            next(&mut ws).await["type"],
            "conversation.item.input_audio_transcription.failed"
        );
        append(&mut ws).await;
        assert_eq!(
            next(&mut ws).await["error"]["code"],
            "unsupported_parameter"
        );
        ws.close(None).await.unwrap();
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve_shared(gateway, &listener), run)
    })
    .await
    .unwrap();
    native.await.unwrap();
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].status, AttemptStatus::Failed);
    assert_eq!(events[1].audio.as_ref().unwrap().input_bytes, Some(4));
    assert_eq!(events[1].usage.total, None);
    assert_eq!(engine.realtime_admission.active(), 0);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn duplicate_commit_does_not_acknowledge_the_next_queued_buffer() {
    let native = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _) = gateway(native.local_addr().unwrap(), |_| {});
    let native = tokio::spawn(async move {
        let mut ws = accept_native(native).await;
        for _ in 0..2 {
            assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.append");
            assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.commit");
        }
        commit(&mut ws, "first").await;
        commit(&mut ws, "first").await;
        completed(&mut ws, "first").await;
        close_from_client(&mut ws).await;
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let run = async {
        let mut ws = client(&listener).await;
        next(&mut ws).await;
        send(&mut ws, update()).await;
        next(&mut ws).await;
        for _ in 0..2 {
            append(&mut ws).await;
            send(&mut ws, json!({"type":"input_audio_buffer.commit"})).await;
        }
        for kind in [
            "input_audio_buffer.committed",
            "input_audio_buffer.committed",
            "conversation.item.input_audio_transcription.completed",
        ] {
            assert_eq!(next(&mut ws).await["type"], kind);
        }
        ws.close(None).await.unwrap();
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve_shared(gateway, &listener), run)
    })
    .await
    .unwrap();
    native.await.unwrap();
    let events = usage.events.lock().unwrap();
    assert_eq!(events[1].status, AttemptStatus::Interrupted);
    assert_eq!(events[1].usage.total, Some(5));
    assert_eq!(events[1].audio.as_ref().unwrap().input_bytes, Some(8));
}

#[tokio::test]
async fn duplicate_commit_after_completion_does_not_reopen_the_item() {
    let native = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _) = gateway(native.local_addr().unwrap(), |_| {});
    let native = tokio::spawn(async move {
        let mut ws = accept_native(native).await;
        assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.append");
        assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.commit");
        commit(&mut ws, "first").await;
        completed(&mut ws, "first").await;
        completed(&mut ws, "first").await;
        commit(&mut ws, "first").await;
        close_from_client(&mut ws).await;
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let run = async {
        let mut ws = client(&listener).await;
        next(&mut ws).await;
        send(&mut ws, update()).await;
        next(&mut ws).await;
        append(&mut ws).await;
        send(&mut ws, json!({"type":"input_audio_buffer.commit"})).await;
        for kind in [
            "input_audio_buffer.committed",
            "conversation.item.input_audio_transcription.completed",
            "conversation.item.input_audio_transcription.completed",
            "input_audio_buffer.committed",
        ] {
            assert_eq!(next(&mut ws).await["type"], kind);
        }
        ws.close(None).await.unwrap();
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve_shared(gateway, &listener), run)
    })
    .await
    .unwrap();
    native.await.unwrap();
    let events = usage.events.lock().unwrap();
    assert_eq!(events[1].status, AttemptStatus::Succeeded);
    assert_eq!(events[1].usage.total, Some(5));
}

#[tokio::test]
async fn late_commit_ack_does_not_undo_a_later_clear_ack() {
    let native = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _) = gateway(native.local_addr().unwrap(), |_| {});
    let native = tokio::spawn(async move {
        let mut ws = accept_native(native).await;
        for kind in [
            "input_audio_buffer.append",
            "input_audio_buffer.commit",
            "input_audio_buffer.append",
            "input_audio_buffer.clear",
        ] {
            assert_eq!(next(&mut ws).await["type"], kind);
        }
        send(
            &mut ws,
            json!({"type":"input_audio_buffer.cleared","event_id":"clear"}),
        )
        .await;
        commit(&mut ws, "first").await;
        completed(&mut ws, "first").await;
        close_from_client(&mut ws).await;
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let run = async {
        let mut ws = client(&listener).await;
        next(&mut ws).await;
        send(&mut ws, update()).await;
        next(&mut ws).await;
        append(&mut ws).await;
        send(&mut ws, json!({"type":"input_audio_buffer.commit"})).await;
        append(&mut ws).await;
        send(&mut ws, json!({"type":"input_audio_buffer.clear"})).await;
        for kind in [
            "input_audio_buffer.cleared",
            "input_audio_buffer.committed",
            "conversation.item.input_audio_transcription.completed",
        ] {
            assert_eq!(next(&mut ws).await["type"], kind);
        }
        ws.close(None).await.unwrap();
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve_shared(gateway, &listener), run)
    })
    .await
    .unwrap();
    native.await.unwrap();
    let events = usage.events.lock().unwrap();
    assert_eq!(events[1].status, AttemptStatus::Succeeded);
    assert_eq!(events[1].usage.total, Some(5));
    assert_eq!(events[1].audio.as_ref().unwrap().input_bytes, Some(8));
}
