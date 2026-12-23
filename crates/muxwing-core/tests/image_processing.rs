use muxwing_core::image_processing::{ImageFormat, ImageProcessingConfig, ImageProcessingOptions};
use url::Url;

fn options() -> ImageProcessingOptions {
    ImageProcessingOptions {
        max_long_edge: Some(2048),
        quality: Some(85),
        format: ImageFormat::Auto,
    }
}

#[test]
fn native_oss_urls_add_bounded_resize_and_quality_without_changing_existing_query_bytes() {
    let policy = ImageProcessingConfig::default();
    for host in [
        "bucket.oss-us-east-1.aliyuncs.com",
        "example-bucket.oss-accelerate.aliyuncs.com",
        "bucket.oss-cn-hangzhou.aliyuncs.com",
    ] {
        let original = format!("https://{host}/a%20b/photo.png?download=a%2fb&tag=x+y");
        let changed = policy.rewrite(&original, &options()).unwrap();
        assert!(changed.starts_with(&format!("{original}&")));
        let url = Url::parse(&changed).unwrap();
        let values: Vec<_> = url
            .query_pairs()
            .filter(|(key, _)| key == "x-oss-process")
            .map(|(_, v)| v.into_owned())
            .collect();
        assert_eq!(
            values,
            ["image/resize,m_lfit,w_2048,h_2048,limit_1/format,webp/quality,Q_85"]
        );
        assert!(
            policy.rewrite(&changed, &options()).is_none(),
            "do not process twice"
        );
    }
}

#[test]
fn query_separator_does_not_treat_ampersands_in_object_names_as_query_parameters() {
    let policy = ImageProcessingConfig::default();
    for path in ["photo&", "photo?", "photo?tag=x&", "photo?tag=x"] {
        let original = format!("https://bucket.oss-cn-hangzhou.aliyuncs.com/{path}");
        let changed = policy.rewrite(&original, &options()).unwrap();
        let before = Url::parse(&original).unwrap();
        let after = Url::parse(&changed).unwrap();
        assert_eq!(before.path(), after.path());
        assert_eq!(
            after
                .query_pairs()
                .filter(|(key, _)| key == "x-oss-process")
                .count(),
            1
        );
    }
}

#[test]
fn unknown_domains_binary_inputs_and_signed_or_already_processed_urls_are_untouched() {
    let policy = ImageProcessingConfig::default();
    let origin = "https://bucket.oss-us-east-1.aliyuncs.com/image.png";
    let mut urls = vec![
        "https://example.com/image.png".to_owned(),
        "https://account.r2.cloudflarestorage.com/bucket/image.png?X-Amz-Signature=abc".to_owned(),
        "https://imagedelivery.net/account/id/public".to_owned(),
        "https://bucket.oss-us-east-1.aliyuncs.com.evil.test/image.png".to_owned(),
        "https://evil.oss-us-east-1.extra.aliyuncs.com/image.png".to_owned(),
        "https://bucket.oss-us-east-1.aliyuncs.com@evil.test/image.png".to_owned(),
        "https://user:password@bucket.oss-us-east-1.aliyuncs.com/image.png".to_owned(),
        "https://bucket.oss-us-east-1.aliyuncs.com:8443/image.png".to_owned(),
        "data:image/png;base64,AA==".to_owned(),
        "file:///image.png".to_owned(),
        format!("{origin}#fragment"),
    ];
    for query in [
        "OSSAccessKeyId=k&Expires=9999999999&Signature=s",
        "x-oss-signature=s",
        "x-oss-security-token=t",
        "X-Amz-Signature=s",
        "sig=s",
        "auth_key=secret",
        "token=t",
        "x-oss-process=image%2Fresize%2Cw_100",
        "x-oss-process=style/thumbnail",
    ] {
        urls.push(format!("{origin}?{query}"));
    }
    for url in urls {
        assert!(policy.rewrite(&url, &options()).is_none(), "{url}");
    }
}

#[test]
fn custom_oss_cdn_domains_require_explicit_exact_mapping() {
    let policy: ImageProcessingConfig =
        serde_json::from_str(r#"{"origins":{"assets.example.com":{"kind":"oss"}}}"#).unwrap();
    policy.validate().unwrap();
    assert!(
        policy
            .rewrite("https://assets.example.com/photo.jpg", &options())
            .is_some()
    );
    assert!(
        policy
            .rewrite("https://sub.assets.example.com/photo.jpg", &options())
            .is_none()
    );
    assert!(
        policy
            .rewrite("https://assets.example.com.evil.test/photo.jpg", &options())
            .is_none()
    );
}

#[test]
fn request_parameters_validate_before_processing_and_omitted_operations_stay_omitted() {
    for invalid in [
        r#"{}"#,
        r#"{"quality":0}"#,
        r#"{"quality":101}"#,
        r#"{"max_long_edge":0}"#,
        r#"{"max_long_edge":4097}"#,
    ] {
        let options: ImageProcessingOptions = serde_json::from_str(invalid).unwrap();
        assert!(options.validate().is_err(), "{invalid}");
    }
    for invalid in [
        r#"null"#,
        r#"{"quality":"85"}"#,
        r#"{"quality":85.1}"#,
        r#"{"quality":85,"processor":"oss"}"#,
        r#"{"format":"jpeg"}"#,
    ] {
        assert!(
            serde_json::from_str::<ImageProcessingOptions>(invalid).is_err(),
            "{invalid}"
        );
    }
    let policy = ImageProcessingConfig::default();
    let options: ImageProcessingOptions =
        serde_json::from_str(r#"{"max_long_edge":1024}"#).unwrap();
    let url = Url::parse(
        &policy
            .rewrite("https://bucket.oss-us-east-1.aliyuncs.com/a.png?", &options)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        url.query_pairs().last().unwrap().1,
        "image/resize,m_lfit,w_1024,h_1024,limit_1"
    );
}

#[test]
fn invalid_origin_configuration_is_rejected() {
    for host in [
        "",
        "*.example.com",
        "https://example.com",
        "example.com/path",
        "example.com:443",
        "EXAMPLE.com",
        "example.com.",
        "127.0.0.1",
        "example.com?token=x",
    ] {
        let policy: ImageProcessingConfig =
            serde_json::from_value(serde_json::json!({"origins":{host:{"kind":"oss"}}})).unwrap();
        assert!(policy.validate().is_err(), "{host}");
    }
}
