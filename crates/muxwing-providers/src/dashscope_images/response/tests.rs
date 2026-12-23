use super::*;
struct TestBuffer;
const TEST_BUFFER: TestBuffer = TestBuffer;
impl ResponseBuffer for TestBuffer {
    fn retain(&self, _: usize) -> Result<(), AdapterError> {
        Ok(())
    }
}
use muxwing_core::{
    credentials::{Secret, SecretRef},
    providers::OpenAiRequest,
};
use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn plan(n: u32) -> Plan {
    Plan::parse(
        &serde_json::from_value::<OpenAiRequest>(
            json!({"model":"image","prompt":"a blue bird","n":n}),
        )
        .unwrap(),
    )
    .unwrap()
}
fn envelope(status: &str, results: Value) -> Envelope {
    serde_json::from_value(json!({"request_id":"query-id","output":{"task_id":"task-1","task_status":status,"results":results},
        "usage":{"image_count":1}})).unwrap()
}
fn prepared(listener: &TcpListener, n: u32, deadline: Duration) -> ImageTaskResponse {
    let base: Url = format!("http://{}/api/v1", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let origin = base.join("/").unwrap();
    let http = Auxiliary {
        client: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .unwrap(),
        credential: Arc::new(
            Secret::parse("account-key", &SecretRef::Inline("account-key".into())).unwrap(),
        ),
        deadline: Instant::now() + deadline,
        max_response_bytes: 8192,
    };
    let options = AccountOptions {
        poll_interval_ms: 100,
        image_origins: vec![origin],
        ..Default::default()
    };
    ImageTaskResponse::new(plan(n)).prepared(http, base, options)
}
async fn serve(
    listener: &TcpListener,
    expected_path: &str,
    status: u16,
    mime: &str,
    body: &[u8],
    authenticated: bool,
    extra: &str,
) {
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        header.push(socket.read_u8().await.unwrap());
        assert!(header.len() < 8192);
    }
    let header = String::from_utf8(header).unwrap().to_ascii_lowercase();
    assert!(header.starts_with(&format!("get {expected_path} http/1.1\r\n")));
    assert_eq!(
        header.contains("authorization: bearer account-key"),
        authenticated
    );
    if !authenticated {
        assert!(!header.contains("authorization:"));
    }
    socket.write_all(format!("HTTP/1.1 {status} OK\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n",body.len()).as_bytes()).await.unwrap();
    socket.write_all(body).await.unwrap();
}

#[tokio::test]
async fn task_queries_retry_without_resubmission_and_cdn_download_has_no_account_key() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut decoder = prepared(&listener, 1, Duration::from_secs(5));
    decoder.accept(envelope("PENDING", json!([]))).unwrap();
    assert_eq!(decoder.metadata.response_id.as_deref(), Some("task-1"));
    let mut png = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(1, 1)
        .write_to(&mut png, image::ImageFormat::Png)
        .unwrap();
    let url = format!(
        "http://{}/image.png?signature=test",
        listener.local_addr().unwrap()
    );
    let server = async {
        serve(
            &listener,
            "/api/v1/tasks/task-1",
            429,
            "application/json",
            b"{}",
            true,
            "Retry-After: 0\r\n",
        )
        .await;
        let running = json!({"output":{"task_id":"task-1","task_status":"RUNNING"}}).to_string();
        serve(
            &listener,
            "/api/v1/tasks/task-1",
            200,
            "application/json",
            running.as_bytes(),
            true,
            "",
        )
        .await;
        let ready=json!({"request_id":"different-query-id","output":{"task_id":"task-1","task_status":"SUCCEEDED","results":[{"url":url,"actual_prompt":"enhanced"}]},"usage":{"image_count":1}}).to_string();
        serve(
            &listener,
            "/api/v1/tasks/task-1",
            200,
            "application/json",
            ready.as_bytes(),
            true,
            "",
        )
        .await;
        serve(
            &listener,
            "/image.png?signature=test",
            200,
            "image/png",
            png.get_ref(),
            false,
            "",
        )
        .await;
    };
    let (result, ()) = tokio::join!(decoder.resolve_pending(&TEST_BUFFER), server);
    let DecodedResponse::Images(images) = result.unwrap() else {
        panic!("expected generated media")
    };
    assert_eq!(images.images.len(), 1);
    assert_eq!(&images.images[0].object.bytes[..], png.get_ref());
    assert_eq!(
        images.images[0].extra_content.as_ref().unwrap()[EXTENSION]["actual_prompt"],
        "enhanced"
    );
    assert_eq!(decoder.metadata.usage.raw, Some(json!({"image_count":1})));
    assert_eq!(decoder.metadata.response_id.as_deref(), Some("task-1"));
    assert!(decoder.metadata.usage.total.is_none());
    assert!(decoder.resolve_pending(&TEST_BUFFER).await.is_err());
}

#[tokio::test]
async fn partial_native_results_return_the_successes_and_keep_billing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut decoder = prepared(&listener, 4, Duration::from_secs(3));
    let url = format!("http://{}/image.png", listener.local_addr().unwrap());
    decoder
        .accept(envelope(
            "SUCCEEDED",
            json!([{"url":url},{"code":"DataInspectionFailed"},{"url":"invalid URL"}]),
        ))
        .unwrap();
    let png = b"\x89PNG\r\n\x1a\nfixture";
    let (result, ()) = tokio::join!(
        decoder.resolve_pending(&TEST_BUFFER),
        serve(&listener, "/image.png", 200, "image/png", png, false, "")
    );
    let DecodedResponse::Images(images) = result.unwrap() else {
        panic!("expected partial media")
    };
    assert_eq!(images.images.len(), 1);
    assert_eq!(images.failures.len(), 3);
    assert_eq!(images.failures[2].image_index, 3);
    assert!(decoder.metadata.partial && !decoder.metadata.failed);
    assert_eq!(decoder.metadata.usage.raw, Some(json!({"image_count":1})));
}

#[tokio::test]
async fn untrusted_origin_and_redirects_do_not_receive_credentials_or_trigger_new_inference() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut decoder = prepared(&listener, 1, Duration::from_secs(2));
    decoder
        .accept(envelope(
            "SUCCEEDED",
            json!([{"url":"http://127.0.0.1:1/image.png"}]),
        ))
        .unwrap();
    assert!(decoder.resolve_pending(&TEST_BUFFER).await.is_err());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
    let mut decoder = prepared(&listener, 1, Duration::from_secs(2));
    let url = format!("http://{}/redirect", listener.local_addr().unwrap());
    decoder
        .accept(envelope("SUCCEEDED", json!([{"url":url}])))
        .unwrap();
    let (result, ()) = tokio::join!(
        decoder.resolve_pending(&TEST_BUFFER),
        serve(
            &listener,
            "/redirect",
            302,
            "text/plain",
            b"",
            false,
            "Location: http://127.0.0.1:1/secret\r\n"
        )
    );
    assert!(result.is_err());
}

#[test]
fn task_identity_terminal_status_and_reported_usage_remain_bound() {
    let mut decoder = ImageTaskResponse::new(plan(1));
    decoder.accept(envelope("RUNNING", json!([]))).unwrap();
    let mut wrong = envelope("SUCCEEDED", json!([]));
    wrong.output.as_mut().unwrap().task_id = "task-2".into();
    assert!(decoder.accept(wrong).is_err());
    assert_eq!(decoder.metadata.response_id.as_deref(), Some("task-1"));
    for status in ["FAILED", "CANCELED", "UNKNOWN"] {
        let mut decoder = ImageTaskResponse::new(plan(1));
        assert!(decoder.accept(envelope(status, json!([]))).is_err());
        assert_eq!(decoder.metadata.response_id.as_deref(), Some("task-1"));
        assert_eq!(decoder.metadata.usage.raw, Some(json!({"image_count":1})));
        assert!(decoder.metadata.failed);
    }
    let mut invalid = envelope("PENDING", json!([]));
    invalid.output.as_mut().unwrap().task_id = "../other-account".into();
    assert!(ImageTaskResponse::new(plan(1)).accept(invalid).is_err());
}

#[tokio::test]
async fn polling_deadline_does_not_depend_on_a_fixed_number_of_iterations() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut decoder = prepared(&listener, 1, Duration::from_millis(50));
    decoder.accept(envelope("PENDING", json!([]))).unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_secs(1),
            decoder.resolve_pending(&TEST_BUFFER)
        )
        .await
        .unwrap()
        .is_err()
    );
    assert_eq!(decoder.metadata.response_id.as_deref(), Some("task-1"));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn native_download_accounts_actual_bytes_and_reports_capacity() {
    struct FullBuffer(std::sync::atomic::AtomicUsize);
    impl ResponseBuffer for FullBuffer {
        fn retain(&self, bytes: usize) -> Result<(), AdapterError> {
            self.0.store(bytes, std::sync::atomic::Ordering::Relaxed);
            Err(AdapterError::BufferCapacity)
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut decoder = prepared(&listener, 1, Duration::from_secs(2));
    let url = format!("http://{}/image.png", listener.local_addr().unwrap());
    decoder
        .accept(envelope("SUCCEEDED", json!([{"url":url}])))
        .unwrap();
    let png = b"\x89PNG\r\n\x1a\nfixture";
    let buffer = FullBuffer(std::sync::atomic::AtomicUsize::new(0));
    let (result, ()) = tokio::join!(
        decoder.resolve_pending(&buffer),
        serve(&listener, "/image.png", 200, "image/png", png, false, "")
    );
    assert!(matches!(result, Err(AdapterError::BufferCapacity)));
    assert_eq!(
        buffer.0.load(std::sync::atomic::Ordering::Relaxed),
        png.len()
    );
}
