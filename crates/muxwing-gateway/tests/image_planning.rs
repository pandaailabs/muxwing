use bytes::Bytes;
use muxwing_core::planning::{
    ExecutionPlan, JsonResponseCollector, PlanningLimits, RequestPlanner, SubrequestFailure,
};
use muxwing_gateway::planning::ImagePlanner;
use serde_json::{Value, json};

fn plan(
    value: Value,
    max_images: u32,
    max_response_bytes: usize,
) -> Result<ExecutionPlan, muxwing_core::providers::AdapterError> {
    ImagePlanner.plan(
        serde_json::from_value(value).unwrap(),
        PlanningLimits {
            max_images,
            max_response_bytes,
            image_concurrency: 2,
        },
    )
}

fn collector(n: u32, limit: usize) -> Box<dyn JsonResponseCollector> {
    let ExecutionPlan::CollectJson { collector, .. } =
        plan(json!({"model":"image","n":n}), 10, limit).unwrap()
    else {
        panic!("expected collector")
    };
    collector
}

fn image(usage: Value, model: &str) -> Bytes {
    serde_json::to_vec(&json!({"created":12,"model":model,"data":[{"url":"https://cdn.example/a?sig=a%2Bb","opaque":"preserved"}],"muxwing":{"provider_usage":usage},"vendor_state":{"signature":"keep"}})).unwrap().into()
}

#[test]
fn exact_count_plans_single_requests_without_changing_other_fields() {
    let ExecutionPlan::CollectJson { request, count, .. } = plan(
        json!({"model":"image","n":3,"opaque":{"image":"keep"}}),
        3,
        4096,
    )
    .unwrap() else {
        panic!("expected collector")
    };
    assert_eq!(count.get(), 3);
    assert_eq!(request.fields["n"].get(), "1");
    assert_eq!(request.fields["opaque"].get(), "{\"image\":\"keep\"}");
    assert!(matches!(
        plan(
            json!({"model":"image","sequential_image_generation":"auto"}),
            3,
            4096
        )
        .unwrap(),
        ExecutionPlan::Direct(_)
    ));
    for n in [json!(0), json!(-1), json!(4), json!(1.5), json!("2")] {
        assert!(plan(json!({"model":"image","n":n}), 3, 4096).is_err());
    }
    let ExecutionPlan::Direct(stream) =
        plan(json!({"model":"image","n":2,"stream":true}), 3, 4096).unwrap()
    else {
        panic!("stream must not use a JSON collector")
    };
    assert_eq!(stream.fields["n"].get(), "2");
}

#[test]
fn batch_preserves_media_and_vendor_metadata_and_sums_only_complete_usage() {
    let mut c = collector(2, 4096);
    c.collect(1, image(json!({"output_tokens":20,"total_tokens":20,"input_tokens_details":{"image_tokens":4,"text_tokens":0},"generated_images":1,"unknown_metric":8}), "model-b")).unwrap();
    c.collect(0, image(json!({"output_tokens":10,"total_tokens":13,"input_tokens":3,"input_tokens_details":{"image_tokens":2,"text_tokens":1},"generated_images":1,"unknown_metric":4}), "model-a")).unwrap();
    let response: Value = serde_json::from_slice(&c.finish().unwrap()).unwrap();
    assert_eq!(response["data"].as_array().unwrap().len(), 2);
    assert_eq!(
        response["data"][1]["url"],
        "https://cdn.example/a?sig=a%2Bb"
    );
    assert_eq!(response["data"][0]["opaque"], "preserved");
    assert!(response.get("model").is_none());
    assert_eq!(
        response["muxwing"]["provider_usage"],
        json!({"output_tokens":30,"total_tokens":33,"generated_images":2,"input_tokens_details":{"image_tokens":6,"text_tokens":1}})
    );
    assert_eq!(
        response["muxwing"]["responses"][0]["response"]["vendor_state"]["signature"],
        "keep"
    );
    assert_eq!(
        response["muxwing"]["responses"][1]["response"]["muxwing"]["provider_usage"]["unknown_metric"],
        8
    );
    assert!(response.get("usage").is_none());
    assert_eq!(response["muxwing"]["usage_complete"], false);
}

#[test]
fn complete_standard_usage_retains_required_input_breakdown() {
    let usage = json!({"input_tokens":3,"output_tokens":10,"total_tokens":13,"input_tokens_details":{"image_tokens":2,"text_tokens":1}});
    let mut response: Value = serde_json::from_slice(&image(usage.clone(), "gpt-image")).unwrap();
    response.as_object_mut().unwrap().remove("muxwing");
    response["usage"] = usage;
    let body = Bytes::from(serde_json::to_vec(&response).unwrap());
    let mut c = collector(2, 4096);
    c.collect(0, body.clone()).unwrap();
    c.collect(1, body).unwrap();
    let result: Value = serde_json::from_slice(&c.finish().unwrap()).unwrap();
    assert_eq!(
        result["usage"],
        json!({"input_tokens":6,"output_tokens":20,"total_tokens":26,"input_tokens_details":{"image_tokens":4,"text_tokens":2}})
    );
    assert_eq!(result["muxwing"]["usage_complete"], true);
    assert!(result["muxwing"].get("provider_usage").is_none());
}

#[test]
fn single_response_stays_byte_identical_and_missing_usage_stays_unknown() {
    let body = image(json!({"output_tokens":1}), "a");
    let mut c = collector(1, 4096);
    c.collect(0, body.clone()).unwrap();
    assert_eq!(c.finish().unwrap(), body);
    let mut c = collector(2, 4096);
    c.collect(0, body).unwrap();
    c.collect(1, image(Value::Null, "a")).unwrap();
    let result: Value = serde_json::from_slice(&c.finish().unwrap()).unwrap();
    assert!(result.get("usage").is_none());
    assert_eq!(result["model"], "a");
    let mut c = collector(3, 4096);
    c.collect(0, image(json!({"output_tokens":u64::MAX}), "a"))
        .unwrap();
    c.collect(1, image(json!({"output_tokens":1}), "a"))
        .unwrap();
    c.collect(2, image(json!({"generated_images":1}), "a"))
        .unwrap();
    let result: Value = serde_json::from_slice(&c.finish().unwrap()).unwrap();
    assert!(result.get("usage").is_none());
}

#[test]
fn malformed_results_rejected_and_metadata_failures_keep_images() {
    for value in [
        json!({"created":1,"data":[]}),
        json!({"created":1,"data":[{"error":{"code":"failed"}}]}),
        json!({"created":1,"data":[{"url":"a"}],"error":{"code":"failed"}}),
    ] {
        assert!(
            collector(2, 4096)
                .collect(0, serde_json::to_vec(&value).unwrap().into())
                .is_err()
        );
    }
    let body = image(json!({"output_tokens":u64::MAX}), "a");
    let mut c = collector(2, body.len() * 2 - 1);
    c.collect(0, body.clone()).unwrap();
    assert!(c.collect(1, body.clone()).is_err());
    c.failed(SubrequestFailure {
        subrequest_index: 1,
        status: 502,
        code: "response_too_large",
    });
    let partial: Value = serde_json::from_slice(&c.finish().unwrap()).unwrap();
    assert_eq!(partial["data"].as_array().unwrap().len(), 1);
    assert_eq!(partial["muxwing"]["metadata_truncated"], true);
    let mut c = collector(2, 4096);
    c.collect(0, body.clone()).unwrap();
    c.collect(1, body).unwrap();
    let result: Value = serde_json::from_slice(&c.finish().unwrap()).unwrap();
    assert_eq!(result["data"].as_array().unwrap().len(), 2);
    assert!(result.get("usage").is_none());
}

#[test]
fn partial_failure_and_timeout_preserve_every_successful_image() {
    let mut c = collector(3, 4096);
    c.collect(2, image(json!({"output_tokens":7}), "a"))
        .unwrap();
    c.failed(SubrequestFailure {
        subrequest_index: 1,
        status: 504,
        code: "deadline_exceeded",
    });
    c.collect(0, image(json!({"output_tokens":5}), "a"))
        .unwrap();
    let result: Value = serde_json::from_slice(&c.finish().unwrap()).unwrap();
    assert_eq!(result["data"].as_array().unwrap().len(), 2);
    assert_eq!(result["muxwing"]["status"], "partial_success");
    assert_eq!(result["muxwing"]["requested_count"], 3);
    assert_eq!(result["muxwing"]["succeeded_count"], 2);
    assert_eq!(result["muxwing"]["failures"][0]["subrequest_index"], 1);
    assert_eq!(result["muxwing"]["responses"][0]["subrequest_index"], 0);
    assert_eq!(result["muxwing"]["responses"][1]["subrequest_index"], 2);
    assert!(
        result.get("usage").is_none(),
        "failed call usage must not be invented as zero"
    );
    let mut c = collector(2, 4096);
    c.collect(
        0,
        Bytes::from_static(br#"{"created":1,"data":[{"url":"a"},{"url":"b"}]}"#),
    )
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&c.finish().unwrap()).unwrap()["data"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(collector(2, 4096).finish().is_err());
}
