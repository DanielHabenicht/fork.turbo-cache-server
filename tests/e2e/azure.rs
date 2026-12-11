use pretty_assertions::assert_eq;
use wiremock::{
    Mock, ResponseTemplate,
    matchers::{header, method, path},
};

use crate::helpers::{TestApp, TestAppConfig, TurboArtifactFileMock, spawn_app};

async fn spawn_azure_app() -> TestApp {
    spawn_app(Some(TestAppConfig {
        azure: true,
        ..TestAppConfig::default()
    }))
    .await
}

fn blob_path(app: &TestApp, file_mock: &TurboArtifactFileMock) -> String {
    format!(
        "/{}/{}/{}",
        app.bucket_name, file_mock.team, file_mock.file_hash
    )
}

/// The headers Azure sends on a blob GET or HEAD.
fn blob_response(content_length: usize) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-length", content_length.to_string().as_str())
        .insert_header("last-modified", "Thu, 10 Dec 2026 12:00:00 GMT")
        .insert_header("etag", "\"0x8DD0000000000\"")
}

fn artifact_url(app: &TestApp, file_mock: &TurboArtifactFileMock) -> String {
    format!(
        "{}/v8/artifacts/{}?slug={}",
        app.address, file_mock.file_hash, file_mock.team
    )
}

/// Azure metadata names must be C# identifiers, so the hyphens of the
/// Turborepo header names become underscores in the blob metadata.
#[tokio::test]
async fn upload_stores_the_artifact_and_its_metadata_as_a_block_blob() {
    let app = spawn_azure_app().await;
    let file_mock = TurboArtifactFileMock::new();
    let artifact_tag = "v=1:sha256:abc123";

    Mock::given(path(blob_path(&app, &file_mock)))
        .and(method("PUT"))
        .and(header("x-ms-blob-type", "BlockBlob"))
        .and(header("x-ms-meta-x_artifact_tag", artifact_tag))
        .and(header("x-ms-meta-x_artifact_duration", "1234"))
        .respond_with(ResponseTemplate::new(201).insert_header("etag", "\"0x8DD0000000000\""))
        .expect(1)
        .mount(&app.storage_server)
        .await;

    let response = reqwest::Client::new()
        .put(artifact_url(&app, &file_mock))
        .header("Content-Type", "application/octet-stream")
        .header("x-artifact-tag", artifact_tag)
        .header("x-artifact-duration", "1234")
        .body(file_mock.file_bytes.clone())
        .send()
        .await
        .expect("Failed to PUT artifact to the cache server");

    assert_eq!(response.status(), 201);
    let upload = &app.storage_server.received_requests().await.unwrap()[0];
    assert_eq!(upload.body, file_mock.file_bytes);
    assert!(upload.headers.contains_key("authorization"));
}

#[tokio::test]
async fn upload_returns_server_error_when_azure_fails() {
    let app = spawn_azure_app().await;
    let file_mock = TurboArtifactFileMock::new();

    Mock::given(path(blob_path(&app, &file_mock)))
        .and(method("PUT"))
        .respond_with(ResponseTemplate::new(403))
        .mount(&app.storage_server)
        .await;

    let response = reqwest::Client::new()
        .put(artifact_url(&app, &file_mock))
        .body(file_mock.file_bytes.clone())
        .send()
        .await
        .expect("Failed to PUT artifact to the cache server");

    assert_eq!(response.status(), 500);
}

#[tokio::test]
async fn download_streams_the_blob_with_its_metadata() {
    let app = spawn_azure_app().await;
    let file_mock = TurboArtifactFileMock::new();
    let artifact_tag = "v=1:sha256:abc123";

    Mock::given(path(blob_path(&app, &file_mock)))
        .and(method("GET"))
        .respond_with(
            blob_response(file_mock.file_bytes.len()).set_body_bytes(file_mock.file_bytes.clone()),
        )
        .mount(&app.storage_server)
        .await;
    Mock::given(path(blob_path(&app, &file_mock)))
        .and(method("HEAD"))
        .respond_with(
            blob_response(file_mock.file_bytes.len())
                .insert_header("x-ms-meta-x_artifact_tag", artifact_tag)
                .insert_header("x-ms-meta-x_artifact_duration", "1234"),
        )
        .mount(&app.storage_server)
        .await;

    let response = reqwest::Client::new()
        .get(artifact_url(&app, &file_mock))
        .send()
        .await
        .expect("Failed to GET artifact from the cache server");

    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["x-artifact-tag"], artifact_tag);
    assert_eq!(response.headers()["x-artifact-duration"], "1234");
    assert_eq!(response.bytes().await.unwrap(), file_mock.file_bytes);
}

#[tokio::test]
async fn head_returns_the_blob_metadata() {
    let app = spawn_azure_app().await;
    let file_mock = TurboArtifactFileMock::new();

    Mock::given(path(blob_path(&app, &file_mock)))
        .and(method("HEAD"))
        .respond_with(
            blob_response(file_mock.file_bytes.len())
                .insert_header("x-ms-meta-x_artifact_duration", "1234"),
        )
        .mount(&app.storage_server)
        .await;

    let response = reqwest::Client::new()
        .head(artifact_url(&app, &file_mock))
        .send()
        .await
        .expect("Failed to HEAD artifact on the cache server");

    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["x-artifact-duration"], "1234");
    assert!(response.headers().get("x-artifact-tag").is_none());
}

#[tokio::test]
async fn missing_blob_returns_not_found() {
    let app = spawn_azure_app().await;
    let file_mock = TurboArtifactFileMock::new();

    Mock::given(path(blob_path(&app, &file_mock)))
        .respond_with(ResponseTemplate::new(404).insert_header("x-ms-error-code", "BlobNotFound"))
        .mount(&app.storage_server)
        .await;

    let client = reqwest::Client::new();
    let get = client
        .get(artifact_url(&app, &file_mock))
        .send()
        .await
        .unwrap();
    let head = client
        .head(artifact_url(&app, &file_mock))
        .send()
        .await
        .unwrap();

    assert_eq!(get.status(), 404);
    assert_eq!(head.status(), 404);
}

#[tokio::test]
async fn unreachable_azure_returns_server_error() {
    let app = spawn_app(Some(TestAppConfig {
        azure: true,
        s3_endpoint: Some("http://127.0.0.1:1".to_owned()),
        ..TestAppConfig::default()
    }))
    .await;
    let file_mock = TurboArtifactFileMock::new();

    let response = reqwest::Client::new()
        .get(artifact_url(&app, &file_mock))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 500);
}
