use secrecy::SecretString;
use std::env;
use std::fmt;
use std::str::FromStr;

/// Server-side encryption algorithms supported by AWS S3.
/// See: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3ServerSideEncryption {
    Aes256,
    AwsFsx,
    AwsKms,
    AwsKmsDsse,
}

impl S3ServerSideEncryption {
    /// Returns the string value expected by the S3 API
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Aes256 => "AES256",
            Self::AwsFsx => "aws:fsx",
            Self::AwsKms => "aws:kms",
            Self::AwsKmsDsse => "aws:kms:dsse",
        }
    }
}

impl AsRef<str> for S3ServerSideEncryption {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for S3ServerSideEncryption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl FromStr for S3ServerSideEncryption {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "AES256" => Ok(Self::Aes256),
            "aws:fsx" => Ok(Self::AwsFsx),
            "aws:kms" => Ok(Self::AwsKms),
            "aws:kms:dsse" => Ok(Self::AwsKmsDsse),
            _ => Err(format!(
                "Invalid S3 server-side encryption value: '{}'. \
                 Valid values are: AES256, aws:fsx, aws:kms, aws:kms:dsse",
                s
            )),
        }
    }
}

/// Where artifacts are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageBackend {
    /// An S3 bucket, or a bucket on an S3-compatible service.
    #[default]
    S3,
    /// An Azure Blob Storage container.
    Azure,
}

impl FromStr for StorageBackend {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "s3" => Ok(Self::S3),
            "azure" => Ok(Self::Azure),
            _ => Err(format!(
                "Invalid storage backend: '{s}'. Valid values are: s3, azure"
            )),
        }
    }
}

/// Settings for the Azure Blob Storage backend.
///
/// The client also reads every other `AZURE_*` variable that `object_store`
/// knows, so workload identity (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`,
/// `AZURE_FEDERATED_TOKEN_FILE`), managed identity, a service principal secret
/// or a SAS token work without settings of their own here.
#[derive(Clone, Default)]
pub struct AzureSettings {
    pub account_name: Option<String>,
    pub access_key: Option<SecretString>,
    pub container_name: String,
    /// Replaces `https://{account}.blob.core.windows.net`.
    pub endpoint: Option<String>,
    /// Talks to Azurite on `AZURITE_BLOB_STORAGE_URL`
    /// (default `http://127.0.0.1:10000`) with its well-known account.
    pub use_emulator: bool,
}

#[derive(Clone)]
pub struct AppSettings {
    /// Host where to bind the server to
    /// Defaults to the loopback address
    pub host: String,
    pub port: u16,
    pub s3_access_key: Option<SecretString>,
    pub s3_secret_key: Option<SecretString>,
    pub s3_endpoint: Option<String>,
    /// if your S3-compatible store does not support requests
    /// like https://bucket.hostname.domain/. Setting `s3_use_path_style`
    /// to true configures the S3 client to make requests like
    /// https://hostname.domain/bucket instead.
    pub s3_use_path_style: bool,
    pub s3_region: String,
    pub s3_bucket_name: String,
    /// The server-side encryption algorithm to use for the S3 bucket.
    pub s3_server_side_encryption: Option<S3ServerSideEncryption>,
    pub turbo_token: Option<SecretString>,
    pub storage_backend: StorageBackend,
    pub azure: AzureSettings,
}

fn env_flag(name: &str) -> bool {
    env::var(name)
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false)
}

pub fn get_settings() -> AppSettings {
    let port = env::var("PORT")
        .unwrap_or("8000".to_string())
        .parse::<u16>()
        .expect("Could not read PORT from env");

    let host = env::var("HOST").unwrap_or("127.0.0.1".to_owned());

    let s3_access_key = env::var("S3_ACCESS_KEY").ok().map(SecretString::from);
    let s3_secret_key = env::var("S3_SECRET_KEY").ok().map(SecretString::from);
    let s3_region = env::var("S3_REGION").unwrap_or("eu-central-1".to_owned());
    let s3_endpoint = env::var("S3_ENDPOINT").ok();
    let s3_use_path_style = env_flag("S3_USE_PATH_STYLE");
    let s3_server_side_encryption = env::var("S3_SERVER_SIDE_ENCRYPTION").ok().map(|v| {
        v.parse::<S3ServerSideEncryption>()
            .expect("Invalid S3_SERVER_SIDE_ENCRYPTION value")
    });

    // by default,we scope Turborepo artifacts using the "TURBO_TEAM" name sent by turborepo
    // which creates a folder within the S3 bucket and uploads everything under that.
    let s3_bucket_name = env::var("S3_BUCKET_NAME").unwrap_or("turbo".to_owned());

    let turbo_token = env::var("TURBO_TOKEN").ok().map(SecretString::from);

    let storage_backend = env::var("STORAGE_BACKEND")
        .map(|v| v.parse().expect("Invalid STORAGE_BACKEND value"))
        .unwrap_or_default();

    let azure = AzureSettings {
        account_name: env::var("AZURE_STORAGE_ACCOUNT_NAME").ok(),
        access_key: env::var("AZURE_STORAGE_ACCOUNT_KEY")
            .ok()
            .map(SecretString::from),
        container_name: env::var("AZURE_CONTAINER_NAME").unwrap_or("turbo".to_owned()),
        endpoint: env::var("AZURE_STORAGE_ENDPOINT").ok(),
        use_emulator: env_flag("AZURE_STORAGE_USE_EMULATOR"),
    };

    AppSettings {
        host,
        port,
        s3_access_key,
        s3_secret_key,
        s3_region,
        s3_endpoint,
        s3_bucket_name,
        s3_use_path_style,
        s3_server_side_encryption,
        turbo_token,
        storage_backend,
        azure,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_aes256_encryption() {
        let result = "AES256".parse::<S3ServerSideEncryption>();
        assert_eq!(result, Ok(S3ServerSideEncryption::Aes256));
    }

    #[test]
    fn parse_aws_fsx_encryption() {
        let result = "aws:fsx".parse::<S3ServerSideEncryption>();
        assert_eq!(result, Ok(S3ServerSideEncryption::AwsFsx));
    }

    #[test]
    fn parse_aws_kms_encryption() {
        let result = "aws:kms".parse::<S3ServerSideEncryption>();
        assert_eq!(result, Ok(S3ServerSideEncryption::AwsKms));
    }

    #[test]
    fn parse_aws_kms_dsse_encryption() {
        let result = "aws:kms:dsse".parse::<S3ServerSideEncryption>();
        assert_eq!(result, Ok(S3ServerSideEncryption::AwsKmsDsse));
    }

    #[test]
    fn parse_invalid_encryption_returns_error() {
        let result = "invalid".parse::<S3ServerSideEncryption>();
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("Invalid S3 server-side encryption value")
        );
    }

    #[test]
    fn encryption_to_string_aes256() {
        assert_eq!(S3ServerSideEncryption::Aes256.to_string(), "AES256");
    }

    #[test]
    fn encryption_to_string_aws_fsx() {
        assert_eq!(S3ServerSideEncryption::AwsFsx.to_string(), "aws:fsx");
    }

    #[test]
    fn encryption_to_string_aws_kms() {
        assert_eq!(S3ServerSideEncryption::AwsKms.to_string(), "aws:kms");
    }

    #[test]
    fn encryption_to_string_aws_kms_dsse() {
        assert_eq!(
            S3ServerSideEncryption::AwsKmsDsse.to_string(),
            "aws:kms:dsse"
        );
    }

    #[test]
    fn parse_storage_backend_ignores_case() {
        assert_eq!("s3".parse(), Ok(StorageBackend::S3));
        assert_eq!("Azure".parse(), Ok(StorageBackend::Azure));
    }

    #[test]
    fn parse_invalid_storage_backend_returns_error() {
        let result = "gcs".parse::<StorageBackend>();
        assert!(result.unwrap_err().contains("Invalid storage backend"));
    }

    #[test]
    fn encryption_as_ref_str() {
        let encryption = S3ServerSideEncryption::Aes256;
        let s: &str = encryption.as_ref();
        assert_eq!(s, "AES256");
    }
}
