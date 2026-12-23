//! Resolve image inputs after Google is selected; other fallback candidates keep the original URLs.
use super::content::IMAGE_MIME_TYPES;
#[cfg(test)]
use crate::media_http::PublicDns;
use crate::media_http::validate_url;
use bytes::Bytes;
use muxwing_core::{
    protocol::chat::{ChatContent, ChatMessage, ContentPart},
    providers::AdapterError,
};
use reqwest::Client;
#[cfg(test)]
use reqwest::dns::Resolve;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};
use url::Url;

const MAX_IMAGE_FILES: usize = 10;
const PREFIX_BYTES: usize = 512;
mod inline;
pub use inline::Options;
pub(super) use inline::ResolvedImages;

pub(super) struct ImageInput {
    pub mime: String,
    pub bytes: Option<Bytes>,
}
pub(super) type ImageMimeTypes = BTreeMap<String, ImageInput>;

pub(super) fn image_urls(messages: &[ChatMessage]) -> Result<Vec<String>, AdapterError> {
    let mut urls = BTreeSet::new();
    let mut image_count = 0;
    for message in messages {
        let content = match message {
            ChatMessage::User { content, .. } => Some(content),
            ChatMessage::Assistant { content, .. } => content.as_ref(),
            ChatMessage::System { content, .. }
            | ChatMessage::Developer { content, .. }
            | ChatMessage::Tool { content, .. } => {
                if let ChatContent::Parts(parts) = content
                    && parts
                        .iter()
                        .any(|part| matches!(part, ContentPart::ImageUrl { .. }))
                {
                    return Err(AdapterError::InvalidRequest);
                }
                None
            }
            ChatMessage::Function { .. } => None,
        };
        let Some(ChatContent::Parts(parts)) = content else {
            continue;
        };
        for part in parts {
            let ContentPart::ImageUrl { image_url } = part else {
                continue;
            };
            if !image_url.url.starts_with("data:") {
                image_count += 1;
                if image_count > MAX_IMAGE_FILES {
                    return Err(AdapterError::InvalidRequest);
                }
                validate_url(&image_url.url)?;
                urls.insert(image_url.url.clone());
            }
        }
    }
    Ok(urls.into_iter().collect())
}

pub(super) async fn resolve(
    urls: &[String],
    deadline: Instant,
    options: &Options,
) -> Result<ResolvedImages, AdapterError> {
    let client = crate::media_http::client()?;
    inline::resolve(&client, urls, deadline, options).await
}

#[cfg(test)]
async fn resolve_with_client(
    client: &Client,
    urls: &[String],
    deadline: Instant,
) -> Result<ImageMimeTypes, AdapterError> {
    tokio::time::timeout_at(deadline.into(), async {
        let mut images = ImageMimeTypes::new();
        for url in urls {
            images.insert(
                url.clone(),
                ImageInput {
                    mime: probe(client, validate_url(url)?).await?,
                    bytes: None,
                },
            );
        }
        Ok(images)
    })
    .await
    .map_err(|_| AdapterError::UpstreamUnavailable)?
}

async fn probe(client: &Client, url: Url) -> Result<String, AdapterError> {
    // Never attach the provider credential to a caller-selected media origin.
    let mut response = client
        .get(url)
        .header(
            reqwest::header::RANGE,
            format!("bytes=0-{}", PREFIX_BYTES - 1),
        )
        .header(reqwest::header::ACCEPT_ENCODING, "identity")
        .send()
        .await
        .map_err(|_| AdapterError::UpstreamUnavailable)?;
    if !response.status().is_success() {
        return Err(AdapterError::UpstreamUnavailable);
    }
    // Content-Type and URL suffix can disagree with the uploaded bytes.
    // Read only a bounded signature; native Google transport keeps the original URL.
    let mut prefix = Vec::with_capacity(PREFIX_BYTES);
    while prefix.len() < PREFIX_BYTES {
        let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| AdapterError::UpstreamUnavailable)?
        else {
            break;
        };
        prefix.extend_from_slice(&chunk[..chunk.len().min(PREFIX_BYTES - prefix.len())]);
        if prefix.get(4..8) == Some(b"ftyp") && heic_rs::ftyp::parse(&prefix).is_ok() {
            return Ok("image/heif".into());
        }
        if let Ok(format) = image::guess_format(&prefix) {
            let mime = format.to_mime_type();
            return if IMAGE_MIME_TYPES.contains(&mime) {
                Ok(mime.into())
            } else {
                Err(AdapterError::InvalidRequest)
            };
        }
    }
    Err(AdapterError::InvalidRequest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use google_cloud_aiplatform_v1::model::part::media_resolution::Level;
    use muxwing_core::{protocol::chat::ChatParameters, providers::OpenAiRequest};
    use serde_json::{Value, json};
    use std::time::Duration;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    #[tokio::test]
    async fn mislabeled_heif_probe_uses_bytes_instead_of_jpeg_header() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            let body = b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00mif1heic";
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: image/jpeg\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        });
        let client = Client::builder()
            .no_proxy()
            .resolve("media.example.test", address)
            .build()
            .unwrap();
        assert_eq!(
            probe(
                &client,
                format!("http://media.example.test:{}/wrong.jpg", address.port())
                    .parse()
                    .unwrap()
            )
            .await
            .unwrap(),
            "image/heif"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn extensionless_urls_keep_exact_file_uri_for_chat_and_responses() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for (content_type, body) in [
                ("Image/PNG; charset=binary", b"\x89PNG\r\n\x1a\n".as_slice()),
                ("binary/octet-stream", b"\xff\xd8\xff\xe0".as_slice()),
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    let mut byte = [0];
                    stream.read_exact(&mut byte).await.unwrap();
                    request.push(byte[0]);
                }
                let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
                assert!(request.starts_with("get /opaque?signature=unchanged http/1.1\r\n"));
                assert!(request.contains("\r\nrange: bytes=0-511\r\n"));
                assert!(!request.contains("authorization:"));
                let headers = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(headers.as_bytes()).await.unwrap();
                stream.write_all(body).await.unwrap();
            }
        });
        // Only this test transport maps a public-shaped hostname to loopback.
        // Production always uses PublicDns and rejects private IP literals.
        let client = Client::builder()
            .no_proxy()
            .resolve("media.example.test", address)
            .build()
            .unwrap();
        let url = format!(
            "http://media.example.test:{}/opaque?signature=unchanged",
            address.port()
        );
        let chat: OpenAiRequest = serde_json::from_value(
            json!({"model":"google","messages":[{"role":"user","content":[
                {"type":"image_url","image_url":{"url":url,"detail":"low"}},
                {"type":"image_url","image_url":{"url":url,"detail":"high"}},
                {"type":"image_url","image_url":{"url":"data:image/webp;base64,AQID","detail":"auto"}}
            ]}]}),
        )
        .unwrap();
        let parameters = ChatParameters::parse(&chat).unwrap();
        let urls = image_urls(&parameters.messages).unwrap();
        assert_eq!(urls.as_slice(), std::slice::from_ref(&url));
        let images = resolve_with_client(&client, &urls, Instant::now() + Duration::from_secs(2))
            .await
            .unwrap();
        let native: Value = serde_json::from_slice(
            &super::super::request::convert_parameters(
                &chat,
                parameters,
                &images,
                "gemini-2.5-flash",
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            native["contents"][0]["parts"][0]["fileData"],
            json!({"fileUri":url,"mimeType":"image/png"})
        );
        assert_eq!(
            native["contents"][0]["parts"][1]["fileData"],
            native["contents"][0]["parts"][0]["fileData"]
        );
        assert_eq!(
            native["contents"][0]["parts"][2]["inlineData"]["mimeType"],
            "image/webp"
        );
        assert_eq!(
            native["contents"][0]["parts"][0]["mediaResolution"]["level"],
            json!(Level::MediaResolutionLow)
        );
        assert_eq!(
            native["contents"][0]["parts"][1]["mediaResolution"]["level"],
            json!(Level::MediaResolutionHigh)
        );
        assert!(
            native["contents"][0]["parts"][2]
                .get("mediaResolution")
                .is_none()
        );
        assert!(native["generationConfig"].get("mediaResolution").is_none());

        let response: OpenAiRequest = serde_json::from_value(json!({"model":"google","input":[{"role":"user","content":[{"type":"input_image","image_url":url,"detail":"high"},{"type":"input_image","image_url":"data:image/png;base64,AQID","detail":"low"},{"type":"input_image","image_url":"data:image/png;base64,AQID"}]}]})).unwrap();
        let parameters = super::super::responses::request::parse(&response).unwrap();
        let messages = super::super::responses::request::messages(&parameters).unwrap();
        let images = resolve_with_client(
            &client,
            &image_urls(&messages).unwrap(),
            Instant::now() + Duration::from_secs(2),
        )
        .await
        .unwrap();
        let native: Value = serde_json::from_slice(
            &super::super::responses::request::convert_with_images(
                &parameters,
                &images,
                "gemini-2.5-flash",
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            native["contents"][0]["parts"][0]["mediaResolution"]["level"],
            json!(Level::MediaResolutionHigh)
        );
        assert_eq!(
            native["contents"][0]["parts"][1]["mediaResolution"]["level"],
            json!(Level::MediaResolutionLow)
        );
        assert!(
            native["contents"][0]["parts"][2]
                .get("mediaResolution")
                .is_none()
        );
        assert_eq!(
            native["contents"][0]["parts"][0]["fileData"],
            json!({"fileUri":url,"mimeType":"image/jpeg"})
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn opaque_storage_types_require_image_bytes_and_do_not_trust_extensions() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = Client::builder()
            .no_proxy()
            .resolve("media.example.test", address)
            .build()
            .unwrap();
        for (mime, body, expected) in [
            (
                "application/octet-stream",
                b"\xff\xd8\xff\xe0".as_slice(),
                true,
            ),
            ("binary/octet-stream", b"\xff\xd8\xff\xe0".as_slice(), true),
            (
                "binary/octet-stream",
                b"<html>not an image</html>".as_slice(),
                false,
            ),
            ("text/html", b"\xff\xd8\xff\xe0".as_slice(), true),
            ("image/jpeg", b"<html>not an image</html>".as_slice(), false),
        ] {
            let serve = async {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                stream.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
                stream.write_all(body).await.unwrap();
            };
            let url = Url::parse(&format!(
                "http://media.example.test:{}/looks-like.jpg",
                address.port()
            ))
            .unwrap();
            let (_, result) = tokio::join!(serve, probe(&client, url));
            assert_eq!(result.is_ok(), expected, "{mime}");
            if expected {
                assert_eq!(result.unwrap(), "image/jpeg");
            }
        }
    }

    #[tokio::test]
    async fn private_urls_are_rejected_and_metadata_obeys_attempt_deadline() {
        for url in [
            "file:///etc/passwd",
            "http://user:pass@example.com/image",
            "http://127.0.0.1/image",
            "http://169.254.169.254/image",
            "http://[::ffff:127.0.0.1]/image",
            "http://[fc00::1]/image",
        ] {
            assert!(validate_url(url).is_err());
        }
        let dns = PublicDns.resolve("localhost".parse().unwrap()).await;
        assert!(dns.is_err());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = Client::builder()
            .no_proxy()
            .resolve("media.example.test", address)
            .build()
            .unwrap();
        let urls = [format!(
            "http://media.example.test:{}/opaque",
            address.port()
        )];
        let result =
            resolve_with_client(&client, &urls, Instant::now() + Duration::from_millis(10)).await;
        assert!(matches!(result, Err(AdapterError::UpstreamUnavailable)));
    }
}
