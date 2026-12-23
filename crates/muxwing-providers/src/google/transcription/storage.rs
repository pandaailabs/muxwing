use super::{
    http::{Auxiliary, json, path},
    options::TranscriptionOptions,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use md5::{Digest, Md5};
use muxwing_core::{protocol::uploads::UploadedFile, providers::AdapterError};
use reqwest::Method;
use serde::Deserialize;
use url::Url;

pub(super) struct StagedObject {
    pub uri: String,
    pub delete_url: Url,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ObjectMetadata {
    bucket: String,
    name: String,
    generation: String,
    size: String,
    md5_hash: String,
}

pub(super) async fn upload(
    http: &Auxiliary,
    options: &TranscriptionOptions,
    file: &UploadedFile,
) -> Result<StagedObject, AdapterError> {
    let name = format!(
        "{}/{}",
        options.staging_prefix,
        uuid::Uuid::new_v4().simple()
    );
    let mut url = path(
        &options.storage_endpoint,
        &["upload", "storage", "v1", "b", &options.staging_bucket, "o"],
    )?;
    url.query_pairs_mut()
        .append_pair("uploadType", "media")
        .append_pair("name", &name)
        .append_pair("ifGenerationMatch", "0");
    let reply = http
        .request(
            Method::POST,
            url,
            Some((file.bytes.clone(), &file.content_type)),
        )
        .await?;
    if !reply.status.is_success() {
        return Err(AdapterError::UpstreamUnavailable);
    }
    let object: ObjectMetadata = json(&reply.body)?;
    if object.bucket != options.staging_bucket
        || object.name != name
        || object
            .generation
            .parse::<u64>()
            .ok()
            .filter(|n| *n > 0)
            .is_none()
        || object.size.parse::<usize>().ok() != Some(file.bytes.len())
        || object.md5_hash != STANDARD.encode(Md5::digest(&file.bytes))
    {
        return Err(AdapterError::InvalidResponse);
    }
    let mut delete_url = path(
        &options.storage_endpoint,
        &["storage", "v1", "b", &object.bucket, "o", &object.name],
    )?;
    delete_url
        .query_pairs_mut()
        .append_pair("ifGenerationMatch", &object.generation);
    Ok(StagedObject {
        uri: format!("gs://{}/{}", object.bucket, object.name),
        delete_url,
    })
}
