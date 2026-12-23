use bytes::Bytes;
use muxwing_gateway::request::multipart::decode;

#[path = "multipart/routing.rs"]
mod routing;
#[path = "multipart/transcription.rs"]
mod transcription;

fn form(parts: &[(&str, Option<&str>, &[u8])]) -> Bytes {
    let mut body = Vec::new();
    for (name, filename, data) in parts {
        body.extend_from_slice(
            format!("--fixture\r\nContent-Disposition: form-data; name=\"{name}\"").as_bytes(),
        );
        if let Some(filename) = filename {
            body.extend_from_slice(format!("; filename=\"{filename}\"").as_bytes());
        }
        body.extend_from_slice(b"\r\n\r\n");
        body.extend_from_slice(data);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(b"--fixture--\r\n");
    Bytes::from(body)
}

#[tokio::test]
async fn binary_arrays_and_typed_options_preserve_file_order_and_prompt_text() {
    let first = b"\0\xff\r\n--not-a-boundary\x80";
    let second = b"second\0image";
    let body = form(&[
        ("model", None, b"alias"),
        ("prompt", None, b"123"),
        ("image[]", Some("../one.png"), first),
        ("image[]", Some("two.png"), second),
        ("n", None, b"2"),
        ("stream", None, b"false"),
        ("watermark", None, b"false"),
    ]);
    let request = decode(body, "fixture", 4096).await.unwrap();
    assert_eq!(request.model, "alias");
    assert_eq!(request.stream, Some(false));
    assert_eq!(request.fields["prompt"].get(), "\"123\"");
    assert_eq!(request.fields["n"].get(), "2");
    assert_eq!(request.fields["watermark"].get(), "\"false\"");
    let files = request.uploads.images().unwrap();
    assert_eq!(
        files.images,
        [Bytes::from_static(first), Bytes::from_static(second)]
    );
    assert!(files.mask.is_none());
    let serialized = serde_json::to_value(&request).unwrap();
    assert!(serialized.get("uploads").is_none());
}

#[tokio::test]
async fn malformed_duplicate_oversized_and_missing_parts_are_rejected() {
    let valid = form(&[
        ("model", None, b"alias"),
        ("image", Some("x.png"), b"binary"),
    ]);
    assert_eq!(
        decode(valid.clone(), "fixture", 10)
            .await
            .unwrap_err()
            .status,
        413
    );
    let truncated = valid.slice(..valid.len() - 16);
    assert!(decode(truncated, "fixture", 4096).await.is_err());
    assert!(decode(valid, "wrong", 4096).await.is_err());
    for body in [
        form(&[("model", None, b"alias")]),
        form(&[
            ("model", None, b"alias"),
            ("model", None, b"another"),
            ("image", None, b"bytes"),
        ]),
        form(&[
            ("model", None, b"alias"),
            ("n", None, b"bad"),
            ("image", None, b"bytes"),
        ]),
        form(&[("model", None, b"alias"), ("image", None, b"")]),
        form(&[
            ("model", None, b"alias"),
            ("image", None, b"bytes"),
            ("unknown", Some("secret"), b"file"),
        ]),
        form(&[
            ("model", None, b"alias"),
            ("image", None, b"bytes"),
            ("mask", None, b"mask"),
            ("mask", None, b"mask2"),
        ]),
    ] {
        assert!(decode(body, "fixture", 4096).await.is_err());
    }
}
