//! storage implementation for blobs
//!
//! Blob metadata lives in SQLite; bytes live in an Azure container when
//! AzureStorageSASURL_Blobs is set, otherwise in the local `pds/blobs` directory.
//! Changing backends does not migrate existing bytes.

use std::fs;
use std::future::Future;
use std::io;
use std::path::PathBuf;

use crate::fs::LocalFileSystem;
use crate::log::Logger;
use crate::pds::db::{PdsDb, PdsDbError};


pub trait BlobDb {
    fn insert_blob_bytes(&self, cid: &str, bytes: &[u8])
        -> impl Future<Output = Result<(), BlobDbError>> + Send;
    fn has_blob_bytes(&self, cid: &str)
        -> impl Future<Output = Result<bool, BlobDbError>> + Send;
    fn get_blob_bytes(&self, cid: &str)
        -> impl Future<Output = Result<Vec<u8>, BlobDbError>> + Send;
    fn delete_blob_bytes(&self, cid: &str)
        -> impl Future<Output = Result<(), BlobDbError>> + Send;
    fn update_blob_bytes(&self, cid: &str, bytes: &[u8])
        -> impl Future<Output = Result<(), BlobDbError>> + Send;
}

#[derive(Debug, thiserror::Error)]
pub enum BlobDbError {
    #[error("IO error: {0}")]
    IoError(#[from] io::Error),
    #[error("Blob not found: {0}")]
    NotFound(String),
    #[error("Blob storage configuration error: {0}")]
    Config(#[from] PdsDbError),
    #[error("AzureStorageSASURL_Blobs must be an HTTPS container SAS URL")]
    InvalidSasUrl,
    #[error("Azure blob request failed: {0}")]
    Http(reqwest::Error),
    #[error("Azure blob request failed with status {0}")]
    AzureStatus(reqwest::StatusCode),
}

/// Select storage from configuration. Missing/empty configuration uses disk;
/// invalid configuration or Azure failures never silently fall back to disk.
pub fn create_blob_db<'a>(
    lfs: &'a LocalFileSystem,
    log: &'a Logger,
    db: &PdsDb,
) -> Result<impl BlobDb + 'a, BlobDbError> {
    match db.get_config_property("AzureStorageSASURL_Blobs") {
        Ok(url) if !url.trim().is_empty() => {
            Ok(SelectedBlobDb::Azure(BlobAzureDb::new(url.trim())?))
        }
        Ok(_) | Err(PdsDbError::ConfigPropertyNotFound(_)) => {
            Ok(SelectedBlobDb::File(BlobFileDb::new(lfs, log)))
        }
        Err(e) => Err(e.into()),
    }
}

enum SelectedBlobDb<'a> {
    File(BlobFileDb<'a>),
    Azure(BlobAzureDb),
}

impl BlobDb for SelectedBlobDb<'_> {
    async fn insert_blob_bytes(&self, cid: &str, bytes: &[u8]) -> Result<(), BlobDbError> {
        match self {
            Self::File(db) => db.insert_blob_bytes(cid, bytes).await,
            Self::Azure(db) => db.insert_blob_bytes(cid, bytes).await,
        }
    }

    async fn has_blob_bytes(&self, cid: &str) -> Result<bool, BlobDbError> {
        match self {
            Self::File(db) => db.has_blob_bytes(cid).await,
            Self::Azure(db) => db.has_blob_bytes(cid).await,
        }
    }

    async fn get_blob_bytes(&self, cid: &str) -> Result<Vec<u8>, BlobDbError> {
        match self {
            Self::File(db) => db.get_blob_bytes(cid).await,
            Self::Azure(db) => db.get_blob_bytes(cid).await,
        }
    }

    async fn delete_blob_bytes(&self, cid: &str) -> Result<(), BlobDbError> {
        match self {
            Self::File(db) => db.delete_blob_bytes(cid).await,
            Self::Azure(db) => db.delete_blob_bytes(cid).await,
        }
    }

    async fn update_blob_bytes(&self, cid: &str, bytes: &[u8]) -> Result<(), BlobDbError> {
        match self {
            Self::File(db) => db.update_blob_bytes(cid, bytes).await,
            Self::Azure(db) => db.update_blob_bytes(cid, bytes).await,
        }
    }
}

/// Azure block blobs named by CID within a pre-existing container.
pub struct BlobAzureDb {
    container_url: url::Url,
    client: reqwest::Client,
}

impl BlobAzureDb {
    pub fn new(sas_url: &str) -> Result<Self, BlobDbError> {
        let container_url = url::Url::parse(sas_url).map_err(|_| BlobDbError::InvalidSasUrl)?;
        if container_url.scheme() != "https"
            || container_url.host_str().is_none()
            || !container_url.username().is_empty()
            || container_url.password().is_some()
            || container_url.fragment().is_some()
            || container_url.path().trim_matches('/').is_empty()
            || !container_url.query_pairs()
                .any(|(key, value)| key == "sig" && !value.is_empty())
        {
            return Err(BlobDbError::InvalidSasUrl);
        }
        let client = reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(120))
            .build()
            .map_err(|e| BlobDbError::Http(e.without_url()))?;
        Ok(Self { container_url, client })
    }

    fn blob_url(&self, cid: &str) -> url::Url {
        let mut url = self.container_url.clone();
        url.path_segments_mut()
            .expect("validated container URL")
            .pop_if_empty()
            .push(&get_safe_filename(cid));
        url
    }

    async fn request(
        &self,
        method: reqwest::Method,
        cid: &str,
        bytes: Option<&[u8]>,
    ) -> Result<reqwest::Response, BlobDbError> {
        let mut request = self.client
            .request(method, self.blob_url(cid))
            .header("x-ms-version", "2021-08-06");
        if let Some(bytes) = bytes {
            request = request
                .header("x-ms-blob-type", "BlockBlob")
                .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
                .body(bytes.to_vec());
        }
        // Never expose the SAS query in errors returned to clients or logs.
        request.send().await
            .map_err(|e| BlobDbError::Http(e.without_url()))
    }

    fn check_status(response: &reqwest::Response, cid: &str) -> Result<(), BlobDbError> {
        if Self::is_blob_not_found(response) {
            return Err(BlobDbError::NotFound(cid.to_string()));
        }
        match response.status() {
            status if status.is_success() => Ok(()),
            status => Err(BlobDbError::AzureStatus(status)),
        }
    }

    fn is_blob_not_found(response: &reqwest::Response) -> bool {
        response.status() == reqwest::StatusCode::NOT_FOUND
            && response.headers().get("x-ms-error-code")
                .is_some_and(|code| code == "BlobNotFound")
    }
}

impl BlobDb for BlobAzureDb {
    async fn insert_blob_bytes(&self, cid: &str, bytes: &[u8]) -> Result<(), BlobDbError> {
        let response = self.request(reqwest::Method::PUT, cid, Some(bytes)).await?;
        Self::check_status(&response, cid)
    }

    async fn has_blob_bytes(&self, cid: &str) -> Result<bool, BlobDbError> {
        let response = self.request(reqwest::Method::HEAD, cid, None).await?;
        if Self::is_blob_not_found(&response) {
            return Ok(false);
        }
        Self::check_status(&response, cid)?;
        Ok(true)
    }

    async fn get_blob_bytes(&self, cid: &str) -> Result<Vec<u8>, BlobDbError> {
        let response = self.request(reqwest::Method::GET, cid, None).await?;
        Self::check_status(&response, cid)?;
        response.bytes().await
            .map(|bytes| bytes.to_vec())
            .map_err(|e| BlobDbError::Http(e.without_url()))
    }

    async fn delete_blob_bytes(&self, cid: &str) -> Result<(), BlobDbError> {
        let response = self.request(reqwest::Method::DELETE, cid, None).await?;
        if Self::is_blob_not_found(&response) {
            return Ok(());
        }
        Self::check_status(&response, cid)
    }

    async fn update_blob_bytes(&self, cid: &str, bytes: &[u8]) -> Result<(), BlobDbError> {
        self.insert_blob_bytes(cid, bytes).await
    }
}

/// Blob database for storing and retrieving blob bytes.
///
/// Stores blobs as files in the `pds/blobs` directory, with filenames
/// derived from the CID (with invalid characters replaced).
pub struct BlobFileDb<'a> {
    lfs: &'a LocalFileSystem,
    log: &'a Logger,
}

impl<'a> BlobFileDb<'a> {
    /// Create a new BlobDb instance.
    ///
    /// # Arguments
    ///
    /// * `lfs` - LocalFileSystem instance
    /// * `log` - Logger instance
    fn new(lfs: &'a LocalFileSystem, log: &'a Logger) -> Self {
        Self { lfs, log }
    }

    /// Get the file path for a blob.
    ///
    /// # Arguments
    ///
    /// * `cid` - The CID of the blob
    fn get_blob_file_path(&self, cid: &str) -> PathBuf {
        let safe_cid = get_safe_filename(cid);
        self.lfs.get_data_dir().join("pds").join("blobs").join(safe_cid)
    }
}

impl<'a> BlobDb for BlobFileDb<'a> {


    /// Insert blob bytes.
    ///
    /// # Arguments
    ///
    /// * `cid` - The CID of the blob
    /// * `bytes` - The blob bytes
    async fn insert_blob_bytes(&self, cid: &str, bytes: &[u8]) -> Result<(), BlobDbError> {
        let file_path = self.get_blob_file_path(cid);
        self.log.info(&format!("[BLOB] InsertBlobBytes: {:?}", file_path));
        fs::write(&file_path, bytes).map_err(BlobDbError::IoError)
    }

    /// Check if blob bytes exist.
    ///
    /// # Arguments
    ///
    /// * `cid` - The CID of the blob
    async fn has_blob_bytes(&self, cid: &str) -> Result<bool, BlobDbError> {
        let file_path = self.get_blob_file_path(cid);
        Ok(file_path.exists())
    }

    /// Get blob bytes.
    ///
    /// # Arguments
    ///
    /// * `cid` - The CID of the blob
    ///
    /// # Returns
    ///
    /// The blob bytes if found, or an error if not found.
    async fn get_blob_bytes(&self, cid: &str) -> Result<Vec<u8>, BlobDbError> {
        let file_path = self.get_blob_file_path(cid);
        if !file_path.exists() {
            return Err(BlobDbError::NotFound(format!("Blob not found: {}", cid)));
        }
        self.log.info(&format!("[BLOB] GetBlobBytes: {:?}", file_path));
        fs::read(&file_path).map_err(BlobDbError::IoError)
    }

    /// Delete blob bytes.
    ///
    /// # Arguments
    ///
    /// * `cid` - The CID of the blob
    async fn delete_blob_bytes(&self, cid: &str) -> Result<(), BlobDbError> {
        let file_path = self.get_blob_file_path(cid);
        if file_path.exists() {
            fs::remove_file(&file_path).map_err(BlobDbError::IoError)?;
        }
        Ok(())
    }

    /// Update blob bytes.
    ///
    /// # Arguments
    ///
    /// * `cid` - The CID of the blob
    /// * `bytes` - The new blob bytes
    async fn update_blob_bytes(&self, cid: &str, bytes: &[u8]) -> Result<(), BlobDbError> {
        let file_path = self.get_blob_file_path(cid);
        self.log.info(&format!("[BLOB] UpdateBlobBytes: {:?}", file_path));
        fs::write(&file_path, bytes).map_err(BlobDbError::IoError)
    }
}

/// Convert a string to a safe filename by replacing invalid characters.
fn get_safe_filename(input: &str) -> String {
    input
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        body::Bytes,
        extract::{Path, RawQuery, State},
        http::{HeaderMap, Method, StatusCode},
        response::{IntoResponse, Response},
        routing::any,
    };
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    type MockBlobs = Arc<Mutex<HashMap<String, Vec<u8>>>>;

    async fn azure_mock(
        State(blobs): State<MockBlobs>,
        Path(cid): Path<String>,
        RawQuery(query): RawQuery,
        method: Method,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        assert_eq!(query.as_deref(), Some("sp=racwd&sig=test%2Bsecret%3D"));
        assert_eq!(headers["x-ms-version"], "2021-08-06");
        if cid == "denied" {
            return StatusCode::FORBIDDEN.into_response();
        }
        if cid == "unavailable" {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        if cid == "redirect" {
            return (StatusCode::TEMPORARY_REDIRECT, [("location", "/unexpected")]).into_response();
        }
        if cid == "missing-container" {
            return (StatusCode::NOT_FOUND, [("x-ms-error-code", "ContainerNotFound")]).into_response();
        }
        let mut blobs = blobs.lock().unwrap();
        match method {
            Method::PUT => {
                assert_eq!(headers["x-ms-blob-type"], "BlockBlob");
                assert_eq!(headers["content-type"], "application/octet-stream");
                blobs.insert(cid, body.to_vec());
                StatusCode::CREATED.into_response()
            }
            Method::GET | Method::HEAD => match blobs.get(&cid) {
                Some(bytes) => bytes.clone().into_response(),
                None => (StatusCode::NOT_FOUND, [("x-ms-error-code", "BlobNotFound")]).into_response(),
            },
            Method::DELETE => {
                if blobs.remove(&cid).is_some() {
                    StatusCode::ACCEPTED.into_response()
                } else {
                    (StatusCode::NOT_FOUND, [("x-ms-error-code", "BlobNotFound")]).into_response()
                }
            }
            _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
        }
    }

    async fn mock_storage() -> (BlobAzureDb, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new()
            .route("/container/{cid}", any(azure_mock))
            .with_state(MockBlobs::default());
        let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut db = BlobAzureDb::new(
            "https://example.blob.core.windows.net/container/?sp=racwd&sig=test%2Bsecret%3D",
        ).unwrap();
        // Only tests use plain HTTP; production requires HTTPS and refuses redirects.
        db.container_url = url::Url::parse(&format!(
            "http://{addr}/container/?sp=racwd&sig=test%2Bsecret%3D",
        )).unwrap();
        db.client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(5))
            .build().unwrap();
        (db, handle)
    }

    #[tokio::test]
    async fn azure_blob_lifecycle() {
        let (db, server) = mock_storage().await;
        let cid = "bafkreitest";
        assert!(!db.has_blob_bytes(cid).await.unwrap());
        assert!(matches!(db.get_blob_bytes(cid).await, Err(BlobDbError::NotFound(_))));
        db.delete_blob_bytes(cid).await.unwrap();
        db.insert_blob_bytes(cid, b"\0\xfforiginal").await.unwrap();
        assert!(db.has_blob_bytes(cid).await.unwrap());
        assert_eq!(db.get_blob_bytes(cid).await.unwrap(), b"\0\xfforiginal");
        db.update_blob_bytes(cid, b"updated").await.unwrap();
        assert_eq!(db.get_blob_bytes(cid).await.unwrap(), b"updated");
        db.insert_blob_bytes(cid, b"").await.unwrap();
        assert_eq!(db.get_blob_bytes(cid).await.unwrap(), b"");
        db.delete_blob_bytes(cid).await.unwrap();
        assert!(!db.has_blob_bytes(cid).await.unwrap());
        db.update_blob_bytes(cid, b"upsert").await.unwrap();
        assert_eq!(db.get_blob_bytes(cid).await.unwrap(), b"upsert");
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn azure_errors_are_not_missing_blobs_and_do_not_leak_sas() {
        let (db, server) = mock_storage().await;
        for (cid, status) in [
            ("denied", StatusCode::FORBIDDEN),
            ("unavailable", StatusCode::SERVICE_UNAVAILABLE),
            ("redirect", StatusCode::TEMPORARY_REDIRECT),
            ("missing-container", StatusCode::NOT_FOUND),
        ] {
            for result in [
                db.has_blob_bytes(cid).await.map(|_| ()),
                db.get_blob_bytes(cid).await.map(|_| ()),
                db.insert_blob_bytes(cid, b"data").await,
                db.update_blob_bytes(cid, b"data").await,
                db.delete_blob_bytes(cid).await,
            ] {
                assert!(matches!(result, Err(BlobDbError::AzureStatus(s)) if s == status));
            }
        }
        server.abort();
        let _ = server.await;
        let error = db.get_blob_bytes("test").await.unwrap_err();
        assert!(matches!(error, BlobDbError::Http(_)));
        assert!(!format!("{error} {error:?}").contains("sig="));
        assert!(!format!("{error} {error:?}").contains("secret"));
    }

    #[tokio::test]
    async fn factory_uses_files_for_missing_or_empty_config_and_rejects_invalid_sas() {
        let dir = tempfile::tempdir().unwrap();
        let lfs = LocalFileSystem::initialize_with_create(dir.path()).unwrap();
        let log = Logger::default_logger();
        crate::pds::installer::Installer::install_db(&lfs, &log, false).unwrap();
        let db = PdsDb::connect(&lfs).unwrap();
        let storage = create_blob_db(&lfs, &log, &db).unwrap();
        storage.insert_blob_bytes("test", b"local").await.unwrap();
        assert_eq!(fs::read(lfs.get_data_dir().join("pds").join("blobs").join("test")).unwrap(), b"local");
        db.set_config_property("AzureStorageSASURL_Blobs", "  ").unwrap();
        let storage = create_blob_db(&lfs, &log, &db).unwrap();
        assert_eq!(storage.get_blob_bytes("test").await.unwrap(), b"local");
        storage.update_blob_bytes("test", b"new").await.unwrap();
        assert!(storage.has_blob_bytes("test").await.unwrap());
        storage.delete_blob_bytes("test").await.unwrap();
        storage.delete_blob_bytes("test").await.unwrap();
        assert!(!storage.has_blob_bytes("test").await.unwrap());
        assert!(matches!(storage.get_blob_bytes("test").await, Err(BlobDbError::NotFound(_))));

        for invalid in [
            "not a URL",
            "http://example.com/container?sig=secret",
            "https://example.com/?sig=secret",
            "https://example.com/container",
            "https://user:secret@example.com/container?sig=secret",
            "https://example.com/container?sig=secret#fragment",
        ] {
            db.set_config_property("AzureStorageSASURL_Blobs", invalid).unwrap();
            assert!(matches!(create_blob_db(&lfs, &log, &db), Err(BlobDbError::InvalidSasUrl)));
        }
        db.set_config_property(
            "AzureStorageSASURL_Blobs",
            "https://example.blob.core.windows.net/container?sig=secret",
        ).unwrap();
        assert!(create_blob_db(&lfs, &log, &db).is_ok());
    }

    #[test]
    fn test_get_safe_filename() {
        assert_eq!(get_safe_filename("abc123"), "abc123");
        assert_eq!(get_safe_filename("abc/123"), "abc_123");
        assert_eq!(get_safe_filename("abc:123"), "abc_123");
        assert_eq!(
            get_safe_filename("bafkreihcduyzpj4kzp2pbusw7lz5h3eud33y4uvahjqqn73xxnkegel5lq"),
            "bafkreihcduyzpj4kzp2pbusw7lz5h3eud33y4uvahjqqn73xxnkegel5lq"
        );
    }
}
