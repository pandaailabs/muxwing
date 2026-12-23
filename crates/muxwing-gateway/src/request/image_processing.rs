//! Apply explicit input URL options once, before planning, fan-out and fallback.
use crate::{buffering::Reservation, execution::ExecutionError};
use muxwing_config::Snapshot;
use muxwing_core::{
    image_processing::{ImageProcessingConfig, ImageProcessingOptions},
    providers::{OpenAiRequest, Operation},
};
use serde_json::{Value, value::RawValue};

pub(crate) fn configure(
    request: &mut OpenAiRequest,
    operation: Operation,
    snapshot: &Snapshot,
    memory: &Reservation,
) -> Result<(), ExecutionError> {
    let Some(raw) = request.muxwing.image_processing.take() else {
        return Ok(());
    };
    let options: ImageProcessingOptions = serde_json::from_str(raw.get()).map_err(|_| {
        invalid("Expected muxwing.image_processing with max_long_edge, quality and format")
    })?;
    options.validate().map_err(invalid)?;
    if !matches!(
        operation,
        Operation::Chat
            | Operation::Responses
            | Operation::ImageGenerations
            | Operation::ImageEdits
            | Operation::VideoGenerations
    ) {
        return Err(invalid(
            "Image processing is supported for chat, responses, images and videos",
        ));
    }
    // Never resize only half of a pixel-aligned image/mask pair. Binary uploads
    // and unrecognized URLs retain their existing handling; this feature adds no I/O.
    if request.fields.contains_key("mask")
        || request
            .uploads
            .images()
            .is_some_and(|files| files.mask.is_some())
    {
        tracing::debug!(
            message = "input image processing skipped",
            reason = "mask_alignment"
        );
        return Ok(());
    }
    let mut processor = Processor {
        policy: &snapshot.config.image_processing,
        options: &options,
        processed: 0,
        skipped: 0,
    };
    let fields: &[&str] = match operation {
        Operation::Chat => &["messages"],
        Operation::Responses => &["input"],
        Operation::ImageGenerations | Operation::ImageEdits => &["image", "images"],
        Operation::VideoGenerations => &["input_reference"],
        _ => unreachable!(),
    };
    for name in fields {
        if let Some(raw) = request.fields.get_mut(*name) {
            processor.field(raw, |p, value| match operation {
                Operation::Chat | Operation::Responses => p.messages(value),
                _ => p.references(value),
            })?;
        }
    }
    if operation == Operation::VideoGenerations
        && let Some(raw) = request.muxwing.video.as_mut()
    {
        processor.field(raw, |p, value| {
            if let Some(references) = value.get_mut("references").and_then(Value::as_array_mut) {
                for reference in references {
                    if reference.get("type").and_then(Value::as_str) == Some("image")
                        && let Some(url) = reference.get_mut("url")
                    {
                        p.url(url);
                    }
                }
            }
        })?;
    }
    if processor.processed > 0 {
        // Retain accounting for the expanded request, including video extensions
        // and multipart files. No image bytes or persistent cache are allocated.
        let mut size = request.model.len().saturating_add(128);
        for (name, raw) in &request.fields {
            size = size
                .saturating_add(name.len())
                .saturating_add(raw.get().len())
                .saturating_add(8);
        }
        for raw in [
            &request.muxwing.video,
            &request.muxwing.media,
            &request.muxwing.routing,
        ]
        .into_iter()
        .flatten()
        {
            size = size.saturating_add(raw.get().len());
        }
        if let Some(files) = request.uploads.images() {
            for bytes in files.images.iter().chain(files.mask.iter()) {
                size = size.saturating_add(bytes.len());
            }
        }
        memory.payload(size)?;
    }
    tracing::debug!(
        processed = processor.processed,
        skipped = processor.skipped,
        "input image URL processing completed"
    );
    Ok(())
}

struct Processor<'a> {
    policy: &'a ImageProcessingConfig,
    options: &'a ImageProcessingOptions,
    processed: usize,
    skipped: usize,
}

impl Processor<'_> {
    fn field(
        &mut self,
        raw: &mut Box<RawValue>,
        visit: impl FnOnce(&mut Self, &mut Value),
    ) -> Result<(), ExecutionError> {
        let mut value: Value =
            serde_json::from_str(raw.get()).map_err(|_| invalid("Invalid image reference JSON"))?;
        let before = self.processed;
        visit(self, &mut value);
        if self.processed != before {
            *raw = serde_json::value::to_raw_value(&value)
                .map_err(|_| invalid("Invalid image reference JSON"))?;
        }
        Ok(())
    }

    fn url(&mut self, value: &mut Value) {
        if let Some(original) = value.as_str() {
            if let Some(processed) = self.policy.rewrite(original, self.options) {
                *value = Value::String(processed);
                self.processed += 1;
            } else {
                self.skipped += 1;
            }
        }
    }

    fn references(&mut self, value: &mut Value) {
        match value {
            Value::String(_) => self.url(value),
            Value::Array(values) => {
                for value in values {
                    // Reference arrays contain strings or {image_url: ...}; do
                    // not recursively rewrite arbitrary nested caller metadata.
                    match value {
                        Value::String(_) => self.url(value),
                        Value::Object(map) => {
                            if let Some(url) = map.get_mut("image_url") {
                                self.url(url);
                            }
                        }
                        _ => {}
                    }
                }
            }
            Value::Object(map) => {
                if let Some(url) = map.get_mut("image_url") {
                    self.url(url);
                }
            }
            _ => {}
        }
    }

    fn messages(&mut self, value: &mut Value) {
        let Some(messages) = value.as_array_mut() else {
            return;
        };
        for message in messages {
            if let Some(content) = message.get_mut("content").and_then(Value::as_array_mut) {
                for part in content {
                    match part.get("type").and_then(Value::as_str) {
                        Some("image_url") => {
                            if let Some(url) = part.pointer_mut("/image_url/url") {
                                self.url(url);
                            }
                        }
                        Some("input_image") => {
                            if let Some(url) = part.get_mut("image_url") {
                                self.url(url);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

fn invalid(message: &'static str) -> ExecutionError {
    ExecutionError::new(400, "invalid_image_processing", message)
}

#[cfg(test)]
#[path = "image_processing_tests.rs"]
mod tests;
