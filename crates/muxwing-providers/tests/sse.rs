use muxwing_core::protocol::sse::{DecodeError, SseEvent, StreamDecoder};
use muxwing_providers::sse::SseDecoder;

#[test]
fn every_network_split_preserves_unicode_multiline_and_event_ids() {
    let source = "\u{feff}: heartbeat\r\nevent: response.output_text.delta\r\nid: e1\r\ndata: 你好🦀\r\ndata: second\r\n\r\ndata: [DONE]\n\n".as_bytes();
    let expected = vec![
        SseEvent {
            event: Some("response.output_text.delta".into()),
            id: Some("e1".into()),
            data: "你好🦀\nsecond".into(),
        },
        SseEvent {
            data: "[DONE]".into(),
            ..Default::default()
        },
    ];
    for split in 0..=source.len() {
        let mut decoder = SseDecoder::new(1024);
        let mut events = decoder.feed(&source[..split]).unwrap();
        events.extend(decoder.feed(&source[split..]).unwrap());
        decoder.finish().unwrap();
        assert_eq!(events, expected, "split at {split}");
    }
    let mut decoder = SseDecoder::new(1024);
    let events: Vec<_> = source
        .iter()
        .flat_map(|b| decoder.feed(&[*b]).unwrap())
        .collect();
    assert_eq!(events, expected);
}

#[test]
fn event_limit_applies_across_chunks_and_comments() {
    let mut decoder = SseDecoder::new(12);
    decoder.feed(b": abc\n: abc\n").unwrap();
    assert_eq!(decoder.feed(b"x"), Err(DecodeError::TooLarge));
    let mut decoder = SseDecoder::new(10);
    for _ in 0..100 {
        assert_eq!(decoder.feed(b"data: x\n\n").unwrap().len(), 1);
    }
}

#[test]
fn truncated_and_invalid_utf8_are_errors() {
    for source in [b"data: incomplete".as_slice(), b"data: incomplete\n"] {
        let mut decoder = SseDecoder::new(1024);
        decoder.feed(source).unwrap();
        assert_eq!(decoder.finish(), Err(DecodeError::Truncated));
    }
    let mut decoder = SseDecoder::new(1024);
    assert_eq!(
        decoder.feed(b"data: \xff\n\n"),
        Err(DecodeError::InvalidUtf8)
    );
}

#[test]
fn cr_line_endings_empty_data_comments_and_null_id() {
    let mut decoder = SseDecoder::new(1024);
    let events = decoder
        .feed(b": ignore\r\revent: ignored\r\rid: bad\0id\rdata\r\r")
        .unwrap();
    assert_eq!(events, vec![SseEvent::default()]);
    decoder.finish().unwrap();
}
