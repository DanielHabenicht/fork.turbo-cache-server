use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{
    Attribute, AttributeValue, Attributes, ClientOptions, GetOptions, ObjectStore, ObjectStoreExt,
    RetryConfig,
};
use secrecy::ExposeSecret;
use tokio::io::{AsyncRead, AsyncWriteExt};

use super::{
    ArtifactStream, StorageError, StorageTimeouts, metadata_from_storage, metadata_to_storage,
    timed_out, with_idle_timeout,
};
use crate::app_settings::AzureSettings;
use crate::domain::{ArtifactId, ArtifactMetadata};

/// Each part of a multipart upload is buffered in memory before it is sent,
/// so one upload holds at most `UPLOAD_PART_SIZE * UPLOAD_CONCURRENCY` bytes.
const UPLOAD_PART_SIZE: usize = 8 * 1024 * 1024;
const UPLOAD_CONCURRENCY: usize = 2;

fn blob_path(id: &ArtifactId) -> Path {
    Path::from_iter([id.team.as_str(), id.hash.as_str()])
}

/// Azure metadata names must be C# identifiers, so `x-artifact-tag` is stored
/// as `x_artifact_tag`.
fn metadata_name_to_azure(name: &str) -> String {
    name.replace('-', "_")
}

fn metadata_name_from_azure(name: &str) -> String {
    name.replace('_', "-")
}

fn attributes_from_metadata(metadata: &ArtifactMetadata) -> Attributes {
    metadata_to_storage(metadata)
        .into_iter()
        .map(|(name, value)| {
            (
                Attribute::Metadata(metadata_name_to_azure(&name).into()),
                AttributeValue::from(value),
            )
        })
        .collect()
}

fn metadata_from_attributes(attributes: &Attributes) -> ArtifactMetadata {
    let values: HashMap<String, String> = attributes
        .iter()
        .filter_map(|(attribute, value)| match attribute {
            Attribute::Metadata(name) => {
                Some((metadata_name_from_azure(name), value.as_ref().to_owned()))
            }
            _ => None,
        })
        .collect();
    metadata_from_storage(values)
}

impl From<object_store::Error> for StorageError {
    fn from(error: object_store::Error) -> Self {
        match error {
            object_store::Error::NotFound { .. } => Self::NotFound,
            other => Self::Unreachable(Box::new(other)),
        }
    }
}

pub struct AzureStorage {
    container: String,
    store: Arc<dyn ObjectStore>,
    /// The same container without a total time limit, because a large download
    /// can take longer than any fixed limit. `timeouts.stream_idle` guards it.
    stream_store: Arc<dyn ObjectStore>,
    timeouts: StorageTimeouts,
}

impl fmt::Debug for AzureStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AzureStorage")
            .field("container", &self.container)
            .field("timeouts", &self.timeouts)
            .finish_non_exhaustive()
    }
}

impl AzureStorage {
    pub fn new(settings: &AzureSettings) -> Self {
        Self::with_timeouts(settings, StorageTimeouts::default())
    }

    fn with_timeouts(settings: &AzureSettings, timeouts: StorageTimeouts) -> Self {
        let mut builder = MicrosoftAzureBuilder::from_env()
            .with_container_name(&settings.container_name)
            .with_use_emulator(settings.use_emulator)
            .with_retry(RetryConfig {
                max_retries: 2,
                retry_timeout: Duration::from_secs(30),
                ..RetryConfig::default()
            });
        if let Some(account) = &settings.account_name {
            builder = builder.with_account(account);
        }
        if let Some(key) = &settings.access_key {
            builder = builder.with_access_key(key.expose_secret());
        }
        let mut options = ClientOptions::new().with_connect_timeout(timeouts.request);
        if let Some(endpoint) = &settings.endpoint {
            options = options.with_allow_http(endpoint.starts_with("http://"));
            builder = builder.with_endpoint(endpoint.clone());
        }

        let build = |options: ClientOptions| -> Arc<dyn ObjectStore> {
            Arc::new(
                builder
                    .clone()
                    .with_client_options(options)
                    .build()
                    .expect("Could not create the Azure Blob Storage client"),
            )
        };

        Self {
            container: settings.container_name.clone(),
            store: build(options.clone().with_timeout(timeouts.request)),
            stream_store: build(options.with_timeout_disabled()),
            timeouts,
        }
    }

    #[tracing::instrument(name = "get Azure blob", skip(id))]
    pub async fn get_file(&self, id: &ArtifactId) -> Result<ArtifactStream, StorageError> {
        let idle = self.timeouts.stream_idle;
        let result = tokio::time::timeout(idle, self.stream_store.get(&blob_path(id)))
            .await
            .map_err(|_| timed_out())??;
        let bytes = result
            .into_stream()
            .map(|chunk| chunk.map_err(StorageError::from));
        Ok(ArtifactStream {
            bytes: Box::pin(with_idle_timeout(bytes, idle)),
        })
    }

    #[tracing::instrument(name = "head Azure blob", skip(id))]
    pub async fn head_file(&self, id: &ArtifactId) -> Result<ArtifactMetadata, StorageError> {
        let options = GetOptions {
            head: true,
            ..GetOptions::default()
        };
        let result = self.store.get_opts(&blob_path(id), options).await?;
        Ok(metadata_from_attributes(&result.attributes))
    }

    /// Uploads in blocks of `UPLOAD_PART_SIZE`, or in one request when the
    /// artifact is smaller than that.
    #[tracing::instrument(name = "put Azure blob stream", skip(id, reader, metadata))]
    pub async fn put_file_stream<R>(
        &self,
        id: &ArtifactId,
        reader: &mut R,
        metadata: &ArtifactMetadata,
    ) -> Result<(), StorageError>
    where
        R: AsyncRead + Unpin,
    {
        let mut writer =
            BufWriter::with_capacity(self.store.clone(), blob_path(id), UPLOAD_PART_SIZE)
                .with_max_concurrency(UPLOAD_CONCURRENCY)
                .with_attributes(attributes_from_metadata(metadata));

        if let Err(error) = tokio::io::copy(reader, &mut writer).await {
            if let Err(abort_error) = writer.abort().await {
                tracing::warn!(error = %abort_error, "Could not abort the partial upload");
            }
            return Err(StorageError::Unreachable(Box::new(error)));
        }
        writer
            .shutdown()
            .await
            .map_err(|error| StorageError::Unreachable(Box::new(error)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blob_path_keeps_team_and_hash_in_the_s3_layout() {
        let id = ArtifactId::new("my-team".to_owned(), "abc123".to_owned()).unwrap();
        assert_eq!(blob_path(&id).as_ref(), "my-team/abc123");
    }

    /// Every id that `ArtifactId::new` accepts maps to one blob of two path
    /// segments, and no two ids share a blob.
    #[test]
    fn blob_key_namespace() {
        const TOKENS: [&str; 9] = ["a", ".", "%2e", "%", "/", "\\", "?", "#", "_"];
        let mut values = vec![String::new()];
        let mut layer = vec![String::new()];
        for _ in 0..3 {
            layer = layer
                .iter()
                .flat_map(|prefix| TOKENS.iter().map(move |t| format!("{prefix}{t}")))
                .collect();
            values.extend(layer.iter().cloned());
        }

        let mut seen: HashMap<String, (String, String)> = HashMap::new();
        for team in &values {
            for hash in &values {
                let Some(id) = ArtifactId::new(team.clone(), hash.clone()) else {
                    continue;
                };
                let path = blob_path(&id);
                assert_eq!(path.parts().count(), 2, "({team:?}, {hash:?}) gives {path}");
                let mut url = url::Url::parse("https://acct.blob.core.windows.net").unwrap();
                url.path_segments_mut()
                    .unwrap()
                    .push("container")
                    .extend(path.parts());
                let segments: Vec<&str> = url.path_segments().unwrap().collect();
                assert_eq!(segments.len(), 3, "({team:?}, {hash:?}) resolves to {url}");
                assert_eq!(segments[0], "container", "({team:?}, {hash:?})");
                assert_eq!(url.query(), None, "({team:?}, {hash:?}) adds a query");
                assert_eq!(url.fragment(), None, "({team:?}, {hash:?}) adds a fragment");
                if let Some(other) = seen.insert(path.to_string(), (team.clone(), hash.clone())) {
                    panic!("({team:?}, {hash:?}) and {other:?} share the blob {path}");
                }
            }
        }
        assert!(seen.len() > 1000, "the sweep accepted too few ids");
    }

    #[test]
    fn metadata_round_trips_through_azure_attribute_names() {
        let metadata = ArtifactMetadata {
            tag: Some("v=1:sha256:abc123".to_owned()),
            duration: Some(1234),
        };

        let attributes = attributes_from_metadata(&metadata);

        assert_eq!(
            attributes
                .get(&Attribute::Metadata("x_artifact_tag".into()))
                .map(|v| v.as_ref()),
            Some("v=1:sha256:abc123")
        );
        assert_eq!(metadata_from_attributes(&attributes), metadata);
    }

    use crate::storage::tests::{FakeS3, SHORT, start_fake_s3};

    fn storage_for(endpoint: String) -> AzureStorage {
        let settings = AzureSettings {
            account_name: Some("acct".to_owned()),
            access_key: Some("bW9ja19hY2Nlc3Nfa2V5".into()),
            container_name: "turbo".to_owned(),
            endpoint: Some(endpoint),
            use_emulator: false,
        };
        AzureStorage::with_timeouts(&settings, SHORT)
    }

    async fn read_all(storage: &AzureStorage) -> Result<usize, StorageError> {
        let id = ArtifactId::new("team".to_owned(), "abc123".to_owned()).unwrap();
        let mut file = storage.get_file(&id).await?;
        let mut read = 0;
        while let Some(chunk) = file.bytes.next().await {
            read += chunk?.len();
        }
        Ok(read)
    }

    /// A download that keeps sending data finishes, even when it takes longer
    /// than the limit for a whole request.
    #[tokio::test]
    async fn streams_a_download_that_outlasts_the_request_limit() {
        let gap = Duration::from_millis(100);
        let storage = storage_for(start_fake_s3(FakeS3::Slow { chunks: 8, gap }));

        assert_eq!(read_all(&storage).await.unwrap(), 8);
    }

    #[tokio::test]
    async fn stops_a_download_when_the_body_stalls() {
        let storage = storage_for(start_fake_s3(FakeS3::StallBody));

        let error = read_all(&storage).await.unwrap_err();

        assert!(error.to_string().contains("time limit"), "{error}");
    }

    #[tokio::test]
    async fn stops_a_download_when_azure_never_answers() {
        let storage = storage_for(start_fake_s3(FakeS3::StallHeaders));

        let error = read_all(&storage).await.unwrap_err();

        assert!(error.to_string().contains("time limit"), "{error}");
    }

    #[test]
    fn debug_output_hides_the_access_key() {
        let settings = AzureSettings {
            account_name: Some("acct".to_owned()),
            access_key: Some("c3VwZXItc2VjcmV0LWFjY2Vzcy1rZXk=".into()),
            container_name: "turbo".to_owned(),
            endpoint: Some("http://127.0.0.1:1".to_owned()),
            use_emulator: false,
        };

        let debug_output = format!("{:?}", AzureStorage::new(&settings));

        assert!(!debug_output.contains("c3VwZXItc2VjcmV0LWFjY2Vzcy1rZXk="));
    }
}
