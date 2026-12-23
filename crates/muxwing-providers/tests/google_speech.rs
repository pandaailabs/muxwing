#![cfg(feature = "google")]
use bytes::Bytes;
use google_cloud_texttospeech_v1::model::{
    AudioEncoding, SynthesizeSpeechRequest, SynthesizeSpeechResponse,
};
use muxwing_core::{
    credentials::{Secret, SecretRef},
    protocol::speech::AudioFormat,
    providers::{AdapterContext, DecodedResponse, OpenAiRequest, ProviderAdapter},
};
use muxwing_providers::google::GoogleSpeechAdapter;
use serde_json::{Value, json};

fn request(extra: Value) -> OpenAiRequest {
    let mut value = json!({"model":"speech-alias","input":"Hello 世界","voice":"en-US-Neural2-A"});
    value
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}

fn prepare(
    request: &OpenAiRequest,
    model: &str,
) -> Result<muxwing_core::providers::UpstreamRequest, muxwing_core::providers::AdapterError> {
    GoogleSpeechAdapter.prepare(
        AdapterContext {
            base_url: &"https://texttospeech.googleapis.com/v1".parse().unwrap(),
            credential: &Secret::parse("oauth-token", &SecretRef::Inline("test".into())).unwrap(),
            upstream_model: model,
            account_options: &Default::default(),
        },
        request,
    )
}

#[test]
fn speech_maps_to_official_cloud_tts_types_and_retains_sdk_audio_formats() {
    for (format, encoding, content_type) in [
        ("mp3", AudioEncoding::Mp3, "audio/mpeg"),
        ("opus", AudioEncoding::OggOpus, "audio/ogg"),
        ("wav", AudioEncoding::Linear16, "audio/wav"),
        ("pcm", AudioEncoding::Linear16, "application/octet-stream"),
    ] {
        let request = request(json!({"response_format":format,"speed":1.1}));
        let prepared = prepare(&request, "cloud-tts").unwrap();
        assert_eq!(prepared.path, "/v1/text:synthesize");
        assert_eq!(prepared.headers["authorization"], "Bearer oauth-token");
        assert!(prepared.headers["authorization"].is_sensitive());
        let body: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
        assert_eq!(body["input"]["text"], "Hello 世界");
        assert_eq!(body["voice"]["name"], "en-US-Neural2-A");
        assert_eq!(body["voice"]["languageCode"], "en-US");
        assert!(body["voice"].get("modelName").is_none());
        let native: SynthesizeSpeechRequest =
            serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
        assert_eq!(native.audio_config.unwrap().audio_encoding, encoding);
        assert_eq!(body["audioConfig"]["speakingRate"], 1.1);
        if format == "pcm" {
            assert_eq!(body["audioConfig"]["sampleRateHertz"], 24000);
        }
        let audio = Bytes::from_static(&[0, 1, 255, 128, 0, 0]);
        let native_audio = if format == "pcm" {
            wav_fixture(24_000, 1, 16)
        } else {
            audio.clone()
        };
        let native = SynthesizeSpeechResponse::new().set_audio_content(native_audio);
        let mut decoder = GoogleSpeechAdapter.response_decoder(&request, 8192);
        let DecodedResponse::Audio { bytes, format } = decoder
            .decode_buffered(Bytes::from(serde_json::to_vec(&native).unwrap()))
            .unwrap()
        else {
            panic!("expected audio")
        };
        assert_eq!(bytes, audio);
        assert_eq!(format.content_type(), content_type);
        assert!(decoder.metadata().usage.total.is_none());
        assert!(decoder.metadata().usage.input.is_none());
    }
}

fn wav_fixture(rate: u32, channels: u16, bits: u16) -> Bytes {
    let mut bytes = Vec::from(*b"RIFF");
    bytes.extend_from_slice(&54_u32.to_le_bytes());
    bytes.extend_from_slice(b"WAVEfmt ");
    bytes.extend_from_slice(&16_u32.to_le_bytes());
    bytes.extend_from_slice(&1_u16.to_le_bytes());
    bytes.extend_from_slice(&channels.to_le_bytes());
    bytes.extend_from_slice(&rate.to_le_bytes());
    bytes.extend_from_slice(&(rate * u32::from(channels) * u32::from(bits) / 8).to_le_bytes());
    bytes.extend_from_slice(&(channels * bits / 8).to_le_bytes());
    bytes.extend_from_slice(&bits.to_le_bytes());
    // An ancillary chunk makes a fixed 44-byte header strip incorrect.
    bytes.extend_from_slice(b"JUNK\x04\x00\x00\x00testdata\x06\x00\x00\x00");
    bytes.extend_from_slice(&[0, 1, 255, 128, 0, 0]);
    Bytes::from(bytes)
}

#[test]
fn pcm_demux_rejects_incompatible_layouts_and_truncated_wav() {
    for wav in [
        wav_fixture(48_000, 1, 16),
        wav_fixture(24_000, 2, 16),
        wav_fixture(24_000, 1, 8),
        wav_fixture(24_000, 1, 16).slice(..60),
    ] {
        let body = SynthesizeSpeechResponse::new().set_audio_content(wav);
        let mut decoder =
            GoogleSpeechAdapter.response_decoder(&request(json!({"response_format":"pcm"})), 8192);
        assert!(
            decoder
                .decode_buffered(Bytes::from(serde_json::to_vec(&body).unwrap()))
                .is_err()
        );
    }
}

#[test]
fn unsupported_semantics_fail_before_synthesis_instead_of_being_ignored() {
    for extra in [
        json!({"response_format":"aac"}),
        json!({"response_format":"flac"}),
        json!({"speed":2.1}),
        json!({"speed":0.1}),
        json!({"stream_format":"sse"}),
        json!({"stream":false}),
        json!({"instructions":"speak softly"}),
        json!({"voice":{"id":"custom-voice"}}),
        json!({"voice":"Kore"}),
        json!({"google":{"unknown":true}}),
        json!({"unexpected":true}),
        json!({"input":""}),
        json!({"input":"中".repeat(4097)}),
    ] {
        assert!(
            prepare(&request(extra.clone()), "cloud-tts").is_err(),
            "accepted {extra}"
        );
    }
}

#[test]
fn named_promptable_models_keep_instructions_and_explicit_language() {
    let prepared = prepare(&request(json!({"voice":"Kore","instructions":"Warm and calm","google":{"language_code":"en-US"}})), "gemini-2.5-flash-tts").unwrap();
    let body: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
    assert_eq!(body["input"]["prompt"], "Warm and calm");
    assert_eq!(body["voice"]["modelName"], "gemini-2.5-flash-tts");
    assert_eq!(body["voice"]["languageCode"], "en-US");
}

#[test]
fn malformed_or_empty_upstream_audio_is_rejected() {
    for body in [
        br#"{}"#.as_slice(),
        br#"{"audioContent":""}"#,
        br#"{"audioContent":"not base64!"}"#,
        br#"{"error":{"message":"failure"}}"#,
    ] {
        let mut decoder = GoogleSpeechAdapter.response_decoder(&request(json!({})), 8192);
        assert!(
            decoder
                .decode_buffered(Bytes::copy_from_slice(body))
                .is_err()
        );
    }
    assert!(
        DecodedResponse::Audio {
            bytes: Bytes::new(),
            format: AudioFormat::Pcm
        }
        .into_json()
        .is_err()
    );
}
