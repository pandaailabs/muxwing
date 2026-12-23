//! Registered operation planners; the execution engine does not know image schemas.
use bytes::Bytes;
use muxwing_core::{
    planning::{
        ExecutionPlan, JsonResponseCollector, PlanningLimits, RequestPlanner, SubrequestFailure,
    },
    protocol::images::{COUNT, ImageOutput, MUXWING, PROVIDER_USAGE},
    providers::{AdapterError, OpenAiRequest},
};
use serde::{Deserialize, Serialize};
use serde_json::{
    Map, Value,
    value::{RawValue, to_raw_value},
};
use std::{
    collections::BTreeMap,
    num::{NonZeroU32, NonZeroUsize},
};

mod responses;
pub use responses::ResponsesPlanner;

pub struct DirectPlanner;
impl RequestPlanner for DirectPlanner {
    fn plan(
        &self,
        request: OpenAiRequest,
        _: PlanningLimits,
    ) -> Result<ExecutionPlan, AdapterError> {
        Ok(ExecutionPlan::Direct(request))
    }
}

pub struct DecisionsPlanner;
impl RequestPlanner for DecisionsPlanner {
    fn plan(
        &self,
        request: OpenAiRequest,
        _: PlanningLimits,
    ) -> Result<ExecutionPlan, AdapterError> {
        muxwing_core::protocol::decisions::DecisionParameters::parse(&request)?;
        Ok(ExecutionPlan::Direct(request))
    }
}

pub struct ImagePlanner;
impl RequestPlanner for ImagePlanner {
    fn plan(
        &self,
        mut request: OpenAiRequest,
        limits: PlanningLimits,
    ) -> Result<ExecutionPlan, AdapterError> {
        let Some(value) = request.fields.get(COUNT) else {
            // Preserve explicit native group-generation semantics when exact n is absent.
            return Ok(ExecutionPlan::Direct(request));
        };
        let count: u32 =
            serde_json::from_str(value.get()).map_err(|_| AdapterError::InvalidRequest)?;
        let count = NonZeroU32::new(count)
            .filter(|n| n.get() <= limits.max_images)
            .ok_or(AdapterError::UnsupportedParameter(
                "Image count exceeds the configured range",
            ))?;
        if request.stream == Some(true) {
            // A standard image stream belongs to one upstream operation; preserve n.
            // Native adapters reject unsupported streaming before submitting inference.
            return Ok(ExecutionPlan::Direct(request));
        }
        request.fields.insert(
            COUNT.into(),
            to_raw_value(&1).map_err(|_| AdapterError::InvalidRequest)?,
        );
        Ok(ExecutionPlan::CollectJson {
            request,
            count,
            concurrency: NonZeroUsize::new(
                limits.image_concurrency.max(1).min(count.get() as usize),
            )
            .ok_or(AdapterError::InvalidRequest)?,
            collector: Box::new(ImageCollector {
                count: count.get() as usize,
                limit: limits.max_response_bytes,
                bytes: 0,
                image_bytes: 0,
                responses: BTreeMap::new(),
                failures: Vec::new(),
            }),
        })
    }
}

#[derive(Deserialize)]
struct ImageEnvelope {
    created: u64,
    data: Vec<Box<RawValue>>,
    #[serde(flatten)]
    metadata: Map<String, Value>,
}

struct ImageCollector {
    count: usize,
    limit: usize,
    bytes: usize,
    image_bytes: usize,
    responses: BTreeMap<u32, Bytes>,
    failures: Vec<SubrequestFailure>,
}

#[derive(Serialize)]
struct ImageBatch<'a> {
    created: u64,
    data: &'a [Box<RawValue>],
    #[serde(skip_serializing_if = "Option::is_none")]
    usage: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    muxwing: BatchMetadata<'a>,
}

#[derive(Serialize)]
struct BatchMetadata<'a> {
    status: &'static str,
    requested_count: usize,
    succeeded_count: usize,
    usage_complete: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_usage: Option<Value>,
    failures: &'a [SubrequestFailure],
    responses: &'a [ChildMetadata],
}

#[derive(Serialize)]
struct CompactBatch<'a> {
    created: u64,
    data: &'a [Box<RawValue>],
    muxwing: CompactMetadata,
}

#[derive(Serialize)]
struct CompactMetadata {
    status: &'static str,
    requested_count: usize,
    succeeded_count: usize,
    metadata_truncated: bool,
}

fn compact_metadata(
    requested_count: usize,
    succeeded_count: usize,
    partial: bool,
) -> CompactMetadata {
    CompactMetadata {
        status: if partial {
            "partial_success"
        } else {
            "completed"
        },
        requested_count,
        succeeded_count,
        metadata_truncated: true,
    }
}

#[derive(Serialize)]
struct ChildMetadata {
    subrequest_index: u32,
    response: Map<String, Value>,
}

impl JsonResponseCollector for ImageCollector {
    fn collect(&mut self, index: u32, body: Bytes) -> Result<(), AdapterError> {
        if index as usize >= self.count
            || self.responses.contains_key(&index)
            || body.len() > self.limit.saturating_sub(self.bytes)
        {
            return Err(AdapterError::InvalidResponse);
        }
        let response: ImageEnvelope =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        if response.data.is_empty()
            || response.metadata.get("error").is_some_and(|e| !e.is_null())
            || !response.data.iter().all(|image| {
                serde_json::from_str::<ImageOutput<'_>>(image.get())
                    .is_ok_and(|image| image.is_success())
            })
        {
            return Err(AdapterError::InvalidResponse);
        }
        let image_bytes = response
            .data
            .iter()
            .map(|image| image.get().len() + 1)
            .sum::<usize>();
        // Reserve the actual serialized minimal envelope, including worst-case
        // integer widths. Optional metadata must never crowd out accepted images.
        let overhead = serde_json::to_vec(&CompactBatch {
            created: u64::MAX,
            data: &[],
            muxwing: compact_metadata(self.count, usize::MAX, true),
        })
        .map_err(|_| AdapterError::InvalidResponse)?
        .len();
        if self.count > 1
            && self
                .image_bytes
                .saturating_add(image_bytes)
                .saturating_add(overhead)
                > self.limit
        {
            return Err(AdapterError::InvalidResponse);
        }
        self.bytes += body.len();
        self.image_bytes += image_bytes;
        self.responses.insert(index, body);
        Ok(())
    }

    fn failed(&mut self, failure: SubrequestFailure) {
        self.failures.push(failure);
    }

    fn finish(mut self: Box<Self>) -> Result<Bytes, AdapterError> {
        if self.responses.is_empty() {
            return Err(AdapterError::InvalidResponse);
        }
        if self.count == 1 && self.failures.is_empty() {
            return self
                .responses
                .pop_first()
                .map(|(_, body)| body)
                .ok_or(AdapterError::InvalidResponse);
        }
        let mut data = Vec::with_capacity(self.count);
        let mut metadata = Vec::with_capacity(self.count);
        let mut created = u64::MAX;
        let mut partial = !self.failures.is_empty() || self.responses.len() < self.count;
        for (index, body) in &self.responses {
            let mut response: ImageEnvelope =
                serde_json::from_slice(body).map_err(|_| AdapterError::InvalidResponse)?;
            created = created.min(response.created);
            data.append(&mut response.data);
            response
                .metadata
                .insert("created".into(), response.created.into());
            partial |= response
                .metadata
                .get("muxwing")
                .and_then(|v| v.get("status"))
                .and_then(Value::as_str)
                == Some("partial_success");
            metadata.push(ChildMetadata {
                subrequest_index: *index,
                response: response.metadata,
            });
        }
        // Failed calls may have unknown billable usage. Do not present the sum of
        // successful children as the complete cost of a partially failed batch.
        let usage = if self.failures.is_empty() {
            sum_usage(metadata.iter().map(|m| m.response.get("usage"))).unwrap_or(None)
        } else {
            None
        };
        let provider_usage = if self.failures.is_empty() {
            sum_usage(metadata.iter().map(|m| {
                m.response
                    .get(MUXWING)
                    .and_then(|extension| extension.get(PROVIDER_USAGE))
            }))
            .unwrap_or(None)
        } else {
            None
        };
        let model = metadata[0]
            .response
            .get("model")
            .and_then(Value::as_str)
            .filter(|model| {
                metadata
                    .iter()
                    .all(|m| m.response.get("model").and_then(Value::as_str) == Some(*model))
            });
        // Preserve vendor metadata per child, rather than silently dropping fields
        // or pretending a differing actual model represents the whole batch.
        self.failures.sort_by_key(|f| f.subrequest_index);
        let succeeded_count = data.len();
        let usage_complete = usage.is_some();
        let response = ImageBatch {
            created,
            data: &data,
            usage,
            model,
            muxwing: BatchMetadata {
                status: if partial {
                    "partial_success"
                } else {
                    "completed"
                },
                requested_count: self.count,
                succeeded_count,
                usage_complete,
                provider_usage,
                failures: &self.failures,
                responses: &metadata,
            },
        };
        let mut body = serde_json::to_vec(&response).map_err(|_| AdapterError::InvalidResponse)?;
        if body.len() > self.limit {
            body = serde_json::to_vec(&CompactBatch {
                created,
                data: &data,
                muxwing: compact_metadata(self.count, succeeded_count, partial),
            })
            .map_err(|_| AdapterError::InvalidResponse)?;
        }
        if body.len() > self.limit {
            return Err(AdapterError::InvalidResponse);
        }
        Ok(body.into())
    }
}

/// Only known additive usage fields are summed, and only when every child reports
/// that field. Unknown usage is never invented as zero. Raw usage stays per child.
fn sum_usage<'a>(
    usages: impl Iterator<Item = Option<&'a Value>>,
) -> Result<Option<Value>, AdapterError> {
    let usages: Option<Vec<_>> = usages
        .map(|usage| usage.and_then(Value::as_object))
        .collect();
    let Some(usages) = usages else {
        return Ok(None);
    };
    let mut sum = Map::new();
    for key in [
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "generated_images",
    ] {
        if let Some(value) = sum_field(&usages, key)? {
            sum.insert(key.into(), value.into());
        }
    }
    for name in ["input_tokens_details", "output_tokens_details"] {
        let details: Option<Vec<_>> = usages
            .iter()
            .map(|u| u.get(name).and_then(Value::as_object))
            .collect();
        if let Some(details) = details {
            let mut fields = Map::new();
            for key in [
                "text_tokens",
                "image_tokens",
                "cached_tokens",
                "reasoning_tokens",
            ] {
                if let Some(value) = sum_field(&details, key)? {
                    fields.insert(key.into(), value.into());
                }
            }
            if !fields.is_empty() {
                sum.insert(name.into(), fields.into());
            }
        }
    }
    Ok((!sum.is_empty()).then(|| sum.into()))
}

fn sum_field(values: &[&Map<String, Value>], key: &str) -> Result<Option<u64>, AdapterError> {
    let values: Option<Vec<_>> = values
        .iter()
        .map(|value| value.get(key).and_then(Value::as_u64))
        .collect();
    let Some(values) = values else {
        return Ok(None);
    };
    let mut sum = 0u64;
    for value in values {
        sum = sum
            .checked_add(value)
            .ok_or(AdapterError::InvalidResponse)?;
    }
    Ok(Some(sum))
}
