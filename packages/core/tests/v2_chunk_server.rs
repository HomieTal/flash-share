#![cfg(feature = "http")]
//! End-to-end tests of the chunk engine receiver: manifest negotiation,
//! out-of-order / duplicate / corrupt chunk handling, resume within a
//! session, final whole-file verification, retry bounds and the fallback
//! to the classic whole-file upload.

use flash_share::chunk::send::{
    send_file_chunked, ChunkSendOptions, ChunkSendOutcome, ChunkSendRequest, PauseGate,
};
use flash_share::chunk::{ChunkManifest, FileIdentity, MIN_CHUNK_SIZE};
use flash_share::http::client::LsHttpClientV2;
use flash_share::http::dto_chunk::{ChunkEngineOfferDtoV2, CHUNK_ENGINE_VERSION, ManifestRequestDtoV2};
use flash_share::http::dto_v2::{
    PrepareUploadRequestDtoV2, PrepareUploadResponseDtoV2, RegisterDtoV2,
};
use flash_share::http::server::common::save::FileUploadTarget;
use flash_share::http::server::v2::{PrepareUploadDecisionV2, ServerEventV2, SessionEndReasonV2};
use flash_share::http::server::web::WebConfig;
use flash_share::http::server::{start_with_port, ServerConfigV2};
use flash_share::http::state::ClientInfo;
use flash_share::model::discovery::ProtocolType;
use flash_share::model::transfer::{FileDto, FileMetadata};
use futures_util::future::join_all;
use serde_json::Value;
use std::collections::HashMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio_util::sync::CancellationToken;

const CHUNK_ENDPOINT: &str = "/api/flash_share/v2/upload/chunk";
const MANIFEST_ENDPOINT: &str = "/api/flash_share/v2/upload/manifest";
const COMPLETE_ENDPOINT: &str = "/api/flash_share/v2/upload/complete";

struct ChunkTestServer {
    port: u16,
    save_dir: PathBuf,
    /// Uploaded file contents by file ID (stream-target mode).
    received: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    session_ends: Arc<Mutex<Vec<(String, SessionEndReasonV2)>>>,
    _stop_tx: oneshot::Sender<()>,
}

impl Drop for ChunkTestServer {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.save_dir);
    }
}

/// Starts a test server.
///
/// `stream_target = false` answers `FileUpload` with a path target (the
/// chunk engine's normal case); `true` answers with a stream target, which
/// the chunk engine must reject so the sender can fall back to whole-file
/// upload.
async fn start_server(stream_target: bool) -> ChunkTestServer {
    let save_dir =
        std::env::temp_dir().join(format!("flash-share-chunk-test-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&save_dir).await.unwrap();
    start_server_in(stream_target, save_dir, None).await
}

/// Like [`start_server`], but with an explicit save directory and resume
/// database — the cross-restart test runs two server instances over the
/// same directories, as if the app had been killed and reopened.
async fn start_server_in(
    stream_target: bool,
    save_dir: PathBuf,
    resume_db: Option<PathBuf>,
) -> ChunkTestServer {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();

    let received: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
    let session_ends: Arc<Mutex<Vec<(String, SessionEndReasonV2)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let (event_tx, mut event_rx) = mpsc::channel::<ServerEventV2>(16);

    tokio::spawn({
        let received = received.clone();
        let session_ends = session_ends.clone();
        let save_dir = save_dir.clone();
        async move {
            while let Some(event) = event_rx.recv().await {
                match event {
                    ServerEventV2::Register { .. } => {}
                    ServerEventV2::PrepareUpload {
                        files, decision_tx, ..
                    } => {
                        let _ = decision_tx
                            .send(PrepareUploadDecisionV2::Accept(files.keys().cloned().collect()));
                    }
                    ServerEventV2::FileUpload {
                        file_id, target_tx, ..
                    } => {
                        if stream_target {
                            let (binary_tx, mut binary_rx) = mpsc::channel(16);
                            let (result_tx, result_rx) = oneshot::channel();
                            let _ = target_tx.send(FileUploadTarget::Stream {
                                binary_tx,
                                result_rx,
                            });
                            let received = received.clone();
                            tokio::spawn(async move {
                                let mut bytes = Vec::new();
                                while let Some(chunk) = binary_rx.recv().await {
                                    bytes.extend_from_slice(&chunk);
                                }
                                received.lock().await.insert(file_id, bytes);
                                let _ = result_tx.send(Ok(()));
                            });
                        } else {
                            let path = save_dir.join(&file_id);
                            let (result_tx, result_rx) = oneshot::channel();
                            let _ = target_tx.send(FileUploadTarget::Path {
                                path: path.clone(),
                                result_tx,
                                progress_tx: None,
                            });
                            let received = received.clone();
                            tokio::spawn(async move {
                                if let Ok(Ok(())) = result_rx.await {
                                    match tokio::fs::read(&path).await {
                                        Ok(bytes) => {
                                            received.lock().await.insert(file_id, bytes);
                                        }
                                        Err(err) => {
                                            tracing::warn!("Could not read saved file: {err}");
                                        }
                                    }
                                }
                            });
                        }
                    }
                    ServerEventV2::SessionEnd { session_id, reason } => {
                        session_ends.lock().await.push((session_id, reason));
                    }
                    ServerEventV2::PrepareUploadAborted { .. } => {}
                    ServerEventV2::CancelReceived { .. } => {}
                    ServerEventV2::ListenerFailed { .. } => {}
                }
            }
        }
    });

    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let handle = start_with_port(
        0,
        None, // plain HTTP
        ClientInfo {
            alias: "Chunk Test Server".to_string(),
            version: "2.2".to_string(),
            device_model: Some("Rust".to_string()),
            device_type: None,
            token: "server-fingerprint".to_string(),
        },
        None,
        Some(ServerConfigV2 {
            pin: None,
            verify_checksums: true,
            event_tx,
            resume_db,
        }),
        WebConfig::default(),
        stop_rx,
    )
    .await
    .expect("Failed to start server");

    ChunkTestServer {
        port: handle.port(),
        save_dir,
        received,
        session_ends,
        _stop_tx: stop_tx,
    }
}

fn sender_info() -> RegisterDtoV2 {
    RegisterDtoV2 {
        alias: "Chunk Test Sender".to_string(),
        version: "2.2".to_string(),
        device_model: Some("Rust".to_string()),
        device_type: None,
        fingerprint: "sender-fingerprint".to_string(),
        port: 53317,
        protocol: ProtocolType::Http,
        download: false,
    }
}

fn file_dto(id: &str, size: u64) -> FileDto {
    FileDto {
        id: id.to_string(),
        file_name: format!("{id}.bin"),
        size,
        file_type: "application/octet-stream".to_string(),
        sha256: None,
        preview: None,
        metadata: None,
    }
}

/// Deterministic byte pattern: `byte = (absolute offset) % 251`.
fn patterned_bytes(offset: u64, length: u64) -> Vec<u8> {
    (0..length)
        .map(|i| ((offset + i) % 251) as u8)
        .collect()
}

/// Read side of the same pattern, so manifests for arbitrarily large files
/// are built without ever holding the file in memory.
struct PatternReader {
    position: u64,
    len: u64,
}

/// Streams the deterministic pattern to disk in 1 MiB blocks, so even the
/// 10 GiB benchmark source never occupies more than one block of RAM.
async fn write_patterned_file(path: &Path, len: u64) {
    use tokio::io::AsyncWriteExt as _;

    let mut file = tokio::fs::File::create(path).await.unwrap();
    let mut reader = PatternReader { position: 0, len };
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let read = reader.read(&mut buf).unwrap();
        if read == 0 {
            break;
        }
        file.write_all(&buf[..read]).await.unwrap();
    }
    file.flush().await.unwrap();
}

impl Read for PatternReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let remaining = self.len - self.position;
        if remaining == 0 || buf.is_empty() {
            return Ok(0);
        }
        let count = (buf.len() as u64).min(remaining) as usize;
        for (i, byte) in buf[..count].iter_mut().enumerate() {
            *byte = ((self.position + i as u64) % 251) as u8;
        }
        self.position += count as u64;
        Ok(count)
    }
}

fn build_manifest(
    len: u64,
    file_id: &str,
    session_id: &str,
    chunk_size: u64,
    transfer_id: &str,
) -> ChunkManifest {
    ChunkManifest::build_from_reader(
        &mut PatternReader { position: 0, len },
        FileIdentity {
            transfer_id: transfer_id.to_string(),
            session_id: session_id.to_string(),
            file_id: file_id.to_string(),
            file_name: format!("{file_id}.bin"),
        },
        len,
        chunk_size,
    )
    .expect("manifest build")
}

async fn prepare(
    client: &LsHttpClientV2,
    server: &ChunkTestServer,
    files: &[FileDto],
    chunk_size: Option<u64>,
) -> PrepareUploadResponseDtoV2 {
    let payload = PrepareUploadRequestDtoV2 {
        info: sender_info(),
        files: files
            .iter()
            .map(|file| (file.id.clone(), file.clone()))
            .collect(),
        chunk_engine: chunk_size.map(|chunk_size| ChunkEngineOfferDtoV2 {
            version: CHUNK_ENGINE_VERSION,
            chunk_size,
        }),
    };
    let result = client
        .prepare_upload(
            ProtocolType::Http,
            "127.0.0.1",
            server.port,
            None,
            payload,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("prepare-upload request failed");
    assert_eq!(result.status_code, 200);
    result
        .response
        .expect("prepare-upload response body missing")
}

/// Raw HTTP client for the endpoint tests.
///
/// Connection pooling is disabled on purpose: these tests verify server
/// behavior, and a request must never ride a keep-alive connection the
/// server may have just retired (that race is transport behavior which the
/// product client absorbs through per-chunk retries).
fn raw_http() -> reqwest::Client {
    reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .build()
        .expect("test HTTP client")
}

fn query(session_id: &str, file_id: &str, token: &str) -> String {
    format!("sessionId={session_id}&fileId={file_id}&token={token}")
}

async fn post_json(
    http: &reqwest::Client,
    url: String,
    body: Option<impl serde::Serialize>,
) -> (u16, Value) {
    let mut request = http.post(url);
    if let Some(body) = body {
        request = request.json(&body);
    }
    let response = request.send().await.expect("request failed");
    let status = response.status().as_u16();
    let text = response.text().await.unwrap();
    let value = if text.is_empty() {
        Value::Null
    } else {
        serde_json::from_str(&text).unwrap_or(Value::String(text))
    };
    (status, value)
}

async fn send_manifest(
    http: &reqwest::Client,
    server: &ChunkTestServer,
    session_id: &str,
    file_id: &str,
    token: &str,
    manifest: &ChunkManifest,
) -> (u16, Value) {
    post_json(
        http,
        format!(
            "http://127.0.0.1:{}{MANIFEST_ENDPOINT}?{}",
            server.port,
            query(session_id, file_id, token)
        ),
        Some(ManifestRequestDtoV2 {
            manifest: manifest.clone(),
        }),
    )
    .await
}

#[allow(clippy::too_many_arguments)] // a raw request helper; explicit beats a param struct here
async fn send_chunk(
    http: &reqwest::Client,
    server: &ChunkTestServer,
    session_id: &str,
    file_id: &str,
    token: &str,
    index: u32,
    offset: u64,
    length: u64,
    data: Vec<u8>,
) -> (u16, Value) {
    let response = http
        .post(format!(
            "http://127.0.0.1:{}{CHUNK_ENDPOINT}?{}&index={index}&offset={offset}&length={length}",
            server.port,
            query(session_id, file_id, token)
        ))
        .body(data)
        .send()
        .await
        .expect("chunk request failed");
    let status = response.status().as_u16();
    let text = response.text().await.unwrap();
    let value = if text.is_empty() {
        Value::Null
    } else {
        serde_json::from_str(&text).unwrap_or(Value::String(text))
    };
    (status, value)
}

async fn send_complete(
    http: &reqwest::Client,
    server: &ChunkTestServer,
    session_id: &str,
    file_id: &str,
    token: &str,
) -> (u16, Value) {
    post_json(
        http,
        format!(
            "http://127.0.0.1:{}{COMPLETE_ENDPOINT}?{}",
            server.port,
            query(session_id, file_id, token)
        ),
        None::<()>,
    )
    .await
}

async fn upload_all_chunks(
    http: &reqwest::Client,
    server: &ChunkTestServer,
    session_id: &str,
    file_id: &str,
    token: &str,
    manifest: &ChunkManifest,
) {
    for descriptor in &manifest.chunks {
        let data = patterned_bytes(descriptor.offset, descriptor.length);
        let (status, body) = send_chunk(
            http,
            server,
            session_id,
            file_id,
            token,
            descriptor.index,
            descriptor.offset,
            descriptor.length,
            data,
        )
        .await;
        assert_eq!(status, 200, "chunk {} failed: {body}", descriptor.index);
        // Re-uploading a chunk that already arrived is an idempotent
        // duplicate, so both answers are success here.
        assert!(
            matches!(body["status"].as_str(), Some("verified") | Some("duplicate")),
            "chunk {} not acknowledged: {body}",
            descriptor.index
        );
    }
}

fn assert_no_temp_files(dir: &Path) {
    let entries = std::fs::read_dir(dir).expect("read_dir");
    for entry in entries {
        let name = entry.expect("entry").file_name().to_string_lossy().into_owned();
        assert!(
            !name.ends_with(".flashshare-part"),
            "leftover temp file: {name}"
        );
    }
}

async fn wait_for_no_temp_files(dir: &Path) {
    for _ in 0..200 {
        let mut entries = tokio::fs::read_dir(dir).await.expect("read_dir");
        let mut found = false;
        while let Some(entry) = entries.next_entry().await.expect("next entry") {
            if entry
                .file_name()
                .to_string_lossy()
                .ends_with(".flashshare-part")
            {
                found = true;
                break;
            }
        }
        if !found {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("temp file was not cleaned up within 5 seconds");
}

/// Streams a file through BLAKE3 so large transfers are verified without
/// holding them in memory.
async fn stream_hash(path: &Path) -> String {
    use tokio::io::AsyncReadExt;

    let mut file = tokio::fs::File::open(path).await.expect("open for hash");
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; 512 * 1024];
    loop {
        let read = file.read(&mut buffer).await.expect("read for hash");
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    hasher.finalize().to_hex().to_string()
}

async fn wait_for_received(server: &ChunkTestServer, file_id: &str) -> Vec<u8> {
    for _ in 0..200 {
        {
            let received = server.received.lock().await;
            if let Some(bytes) = received.get(file_id) {
                return bytes.clone();
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("file {file_id} was never received");
}

/// A full chunked transfer: negotiated offer, manifest, in-order chunks,
/// final verification, published file, timestamps applied, session ended.
#[tokio::test]
async fn chunked_roundtrip_in_order() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let mut file = file_dto("file-a", len);
    file.metadata = Some(FileMetadata {
        modified: Some("2020-08-15T10:20:30.500Z".to_string()),
        accessed: None,
    });
    let prepared = prepare(&client, &server, &[file], Some(MIN_CHUNK_SIZE)).await;
    assert_eq!(
        prepared.chunk_engine.as_ref().map(|engine| engine.chunk_size),
        Some(MIN_CHUNK_SIZE),
        "the chunk engine offer must be accepted"
    );
    let token = prepared.files["file-a"].clone();

    let manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-roundtrip",
    );
    assert_eq!(manifest.chunk_count, 3, "64 KiB chunks over 150000 bytes");

    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200, "manifest failed: {body}");
    assert_eq!(body["accepted"].as_bool(), Some(true), "{body}");
    assert!(body["resume"].is_null(), "fresh manifest has no resume: {body}");

    upload_all_chunks(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;

    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 200, "complete failed: {body}");
    assert_eq!(body["verified"].as_bool(), Some(true), "{body}");

    // The published file matches byte for byte and the temp file is gone.
    let published = tokio::fs::read(server.save_dir.join("file-a")).await.unwrap();
    assert_eq!(published, patterned_bytes(0, len));
    assert_no_temp_files(&server.save_dir);

    // Sender-provided timestamps reached the published file.
    let modified = tokio::fs::metadata(server.save_dir.join("file-a"))
        .await
        .unwrap()
        .modified()
        .unwrap();
    assert_eq!(
        modified,
        std::time::SystemTime::UNIX_EPOCH + Duration::from_millis(1_597_486_830_500),
    );

    // The session ended exactly once, as finished.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let session_ends = server.session_ends.lock().await;
    assert_eq!(
        *session_ends,
        vec![(prepared.session_id.clone(), SessionEndReasonV2::Finished)]
    );
}

/// Chunks may arrive in any order; re-sending a verified chunk is an
/// idempotent duplicate.
#[tokio::test]
async fn chunked_out_of_order_and_duplicates() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", len)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();
    let manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-order",
    );

    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["accepted"].as_bool(), Some(true));

    // Reverse order.
    for descriptor in manifest.chunks.iter().rev() {
        let data = patterned_bytes(descriptor.offset, descriptor.length);
        let (status, body) = send_chunk(
            &http,
            &server,
            &prepared.session_id,
            "file-a",
            &token,
            descriptor.index,
            descriptor.offset,
            descriptor.length,
            data,
        )
        .await;
        assert_eq!(status, 200, "chunk {} failed: {body}", descriptor.index);
        assert_eq!(body["status"].as_str(), Some("verified"));
        assert_eq!(
            body["allVerified"].as_bool(),
            Some(descriptor.index == 0),
            "allVerified must only flip with the last missing chunk"
        );
    }

    // A duplicate of an already verified chunk is acknowledged, not written
    // again, and does not change the counters.
    let descriptor = manifest.chunk(1).unwrap();
    let (status, body) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        descriptor.index,
        descriptor.offset,
        descriptor.length,
        patterned_bytes(descriptor.offset, descriptor.length),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["status"].as_str(), Some("duplicate"));
    assert_eq!(body["verifiedChunks"].as_u64(), Some(3));
    assert_eq!(body["allVerified"].as_bool(), Some(true));

    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["verified"].as_bool(), Some(true));

    let published = tokio::fs::read(server.save_dir.join("file-a")).await.unwrap();
    assert_eq!(published, patterned_bytes(0, len));
    assert_no_temp_files(&server.save_dir);
}

/// A chunk whose bytes do not match its BLAKE3 checksum is refused with 422
/// and stays unverified; the sender's corrected retry succeeds.
#[tokio::test]
async fn corrupt_chunk_is_rejected_then_retried() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", len)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();
    let manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-corrupt",
    );
    let (status, _) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);

    let descriptor = manifest.chunk(0).unwrap().clone();
    let mut corrupt = patterned_bytes(descriptor.offset, descriptor.length);
    corrupt[0] ^= 0xFF;
    let (status, body) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        descriptor.index,
        descriptor.offset,
        descriptor.length,
        corrupt,
    )
    .await;
    assert_eq!(status, 422, "corrupt chunk must be refused: {body}");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|message| message.contains("checksum mismatch")),
        "{body}"
    );

    // The rest of the transfer proceeds; the corrected retry of chunk 0
    // verifies it.
    for other in manifest.chunks.iter().skip(1) {
        let (status, body) = send_chunk(
            &http,
            &server,
            &prepared.session_id,
            "file-a",
            &token,
            other.index,
            other.offset,
            other.length,
            patterned_bytes(other.offset, other.length),
        )
        .await;
        assert_eq!(status, 200, "{body}");
    }
    let (status, body) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        descriptor.index,
        descriptor.offset,
        descriptor.length,
        patterned_bytes(descriptor.offset, descriptor.length),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["status"].as_str(), Some("verified"));
    assert_eq!(body["allVerified"].as_bool(), Some(true));

    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["verified"].as_bool(), Some(true));
    let published = tokio::fs::read(server.save_dir.join("file-a")).await.unwrap();
    assert_eq!(published, patterned_bytes(0, len));
}

/// Requests that disagree with the manifest (index, offset, length) are
/// refused before any body byte is read.
#[tokio::test]
async fn chunk_requests_validated_against_the_manifest() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", len)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();
    let manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-validate",
    );
    let (status, _) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);

    let descriptor = manifest.chunk(0).unwrap();
    let data = patterned_bytes(descriptor.offset, descriptor.length);

    // Wrong offset: would write outside the chunk's byte range.
    let (status, body) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        descriptor.index,
        descriptor.offset + 1,
        descriptor.length,
        data.clone(),
    )
    .await;
    assert_eq!(status, 400, "{body}");

    // Wrong length.
    let (status, body) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        descriptor.index,
        descriptor.offset,
        descriptor.length - 1,
        data.clone(),
    )
    .await;
    assert_eq!(status, 400, "{body}");

    // Index beyond the manifest.
    let (status, body) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        manifest.chunk_count,
        0,
        1,
        data,
    )
    .await;
    assert_eq!(status, 400, "{body}");

    // A missing numeric parameter is a 400 as well.
    let response = http
        .post(format!(
            "http://127.0.0.1:{}{CHUNK_ENDPOINT}?{}&index=0&offset=0",
            server.port,
            query(&prepared.session_id, "file-a", &token)
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 400);
}

/// Completing before every chunk is verified is refused with 409 and does
/// not publish anything.
#[tokio::test]
async fn complete_requires_every_chunk() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", len)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();
    let manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-early",
    );

    // Before the manifest there is no chunked state at all.
    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 403, "{body}");

    let (status, _) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);

    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 409, "early complete must be refused: {body}");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|message| message.contains("not verified")),
        "{body}"
    );
    // Nothing was published, though the partial temp file is alive.
    assert!(!server.save_dir.join("file-a").exists());

    // One of three chunks: still not complete.
    let descriptor = manifest.chunk(0).unwrap();
    let (status, _) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        descriptor.index,
        descriptor.offset,
        descriptor.length,
        patterned_bytes(descriptor.offset, descriptor.length),
    )
    .await;
    assert_eq!(status, 200);
    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 409, "{body}");

    upload_all_chunks(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["verified"].as_bool(), Some(true));
}

/// Manifests that do not match the session, the prepared file or the
/// negotiated parameters are answered with `accepted = false` (the sender
/// then falls back to whole-file upload) and never touch the file state.
#[tokio::test]
async fn mismatched_manifests_are_rejected() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", len)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();
    let transfer = "transfer-reject";

    let rejected = |body: &Value, why: &str| {
        assert_eq!(body["accepted"].as_bool(), Some(false), "{why}: {body}");
        assert!(
            body["reason"].as_str().is_some_and(|r| !r.is_empty()),
            "a rejection must carry a reason: {body}"
        );
    };

    // Wrong session in the manifest identity.
    let manifest = build_manifest(len, "file-a", "some-other-session", MIN_CHUNK_SIZE, transfer);
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);
    rejected(&body, "wrong session");

    // Wrong file ID in the manifest identity.
    let manifest = build_manifest(len, "file-b", &prepared.session_id, MIN_CHUNK_SIZE, transfer);
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);
    rejected(&body, "wrong file id");

    // Chunk size that differs from what was negotiated.
    let manifest = build_manifest(len, "file-a", &prepared.session_id, 4 * 1024 * 1024, transfer);
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);
    rejected(&body, "wrong chunk size");

    // Unsupported manifest version.
    let mut manifest = build_manifest(len, "file-a", &prepared.session_id, MIN_CHUNK_SIZE, transfer);
    manifest.version = 99;
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);
    rejected(&body, "wrong version");

    // Structurally broken checksum encoding.
    let mut manifest = build_manifest(len, "file-a", &prepared.session_id, MIN_CHUNK_SIZE, transfer);
    manifest.chunks[0].checksum = "z".repeat(64);
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);
    rejected(&body, "broken checksum");

    // A lying whole-file checksum is structurally valid but must be caught
    // later by the final gate (covered by the retry-bounds test); here the
    // identity binding is exercised with a size that differs from the
    // prepared file via a manifest built for another length.
    let manifest = build_manifest(len - 1, "file-a", &prepared.session_id, MIN_CHUNK_SIZE, transfer);
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);
    rejected(&body, "size differs from the prepared file");

    // None of the rejections changed the file: it is still pending, so the
    // chunk endpoints refuse it and nothing can be completed.
    let (status, body) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        0,
        0,
        MIN_CHUNK_SIZE,
        vec![0; MIN_CHUNK_SIZE as usize],
    )
    .await;
    assert_eq!(status, 403, "no manifest was accepted: {body}");
    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 403, "{body}");

    // A valid manifest still works afterwards (the session was not poisoned).
    let manifest = build_manifest(len, "file-a", &prepared.session_id, MIN_CHUNK_SIZE, transfer);
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["accepted"].as_bool(), Some(true), "{body}");
}

/// A session that never negotiated the chunk engine has no chunk endpoints:
/// the manifest is refused with 409 and the file stays whole-file only.
#[tokio::test]
async fn manifest_without_negotiated_engine_is_refused() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let prepared = prepare(&client, &server, &[file_dto("file-a", len)], None).await;
    assert!(
        prepared.chunk_engine.is_none(),
        "no offer was made, so none is accepted"
    );
    let token = prepared.files["file-a"].clone();

    let manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-neg",
    );
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|message| message.contains("chunk engine")),
        "{body}"
    );

    // The chunk endpoints do not exist for this session either.
    let (status, _) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        0,
        0,
        MIN_CHUNK_SIZE,
        vec![0; 64],
    )
    .await;
    assert_eq!(status, 403);
    let (status, _) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 403);

    // The classic whole-file upload still works in the same session.
    let result = client
        .upload(
            ProtocolType::Http,
            "127.0.0.1",
            server.port,
            None,
            &prepared.session_id,
            "file-a",
            &token,
            reqwest::Body::from(patterned_bytes(0, len)),
            CancellationToken::new(),
        )
        .await;
    assert!(result.is_ok(), "whole-file upload must still work: {result:?}");
    let published = tokio::fs::read(server.save_dir.join("file-a")).await.unwrap();
    assert_eq!(published, patterned_bytes(0, len));
}

/// Re-sending the same manifest mid-transfer resumes: the receiver reports
/// its verified chunks so the sender skips them.
#[tokio::test]
async fn remanifest_reports_resume_state() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", len)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();
    let manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-resume",
    );

    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["accepted"].as_bool(), Some(true));
    assert!(body["resume"].is_null(), "fresh: {body}");

    // Upload the first two chunks, then "reconnect" with the same manifest.
    for descriptor in manifest.chunks.iter().take(2) {
        let (status, _) = send_chunk(
            &http,
            &server,
            &prepared.session_id,
            "file-a",
            &token,
            descriptor.index,
            descriptor.offset,
            descriptor.length,
            patterned_bytes(descriptor.offset, descriptor.length),
        )
        .await;
        assert_eq!(status, 200);
    }

    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["accepted"].as_bool(), Some(true), "{body}");
    let verified: Vec<u64> = body["resume"]["verified"]
        .as_array()
        .expect("resume list")
        .iter()
        .map(|value| value.as_u64().expect("index"))
        .collect();
    assert_eq!(verified, vec![0, 1], "{body}");
    assert_eq!(body["resume"]["totalChunks"].as_u64(), Some(3), "{body}");

    // Only the missing chunk is needed now.
    let descriptor = manifest.chunk(2).unwrap();
    let (status, body) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        descriptor.index,
        descriptor.offset,
        descriptor.length,
        patterned_bytes(descriptor.offset, descriptor.length),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["allVerified"].as_bool(), Some(true));

    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["verified"].as_bool(), Some(true));
    let published = tokio::fs::read(server.save_dir.join("file-a")).await.unwrap();
    assert_eq!(published, patterned_bytes(0, len));
}

/// When the application answers `FileUpload` with a stream target, the
/// manifest is rejected and the sender's whole-file fallback succeeds —
/// no transfer is ever lost to the chunk engine's requirements.
#[tokio::test]
async fn stream_target_falls_back_to_whole_file_upload() {
    let server = start_server(true).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 100_000u64;
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", len)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    assert!(prepared.chunk_engine.is_some(), "offer was accepted");
    let token = prepared.files["file-a"].clone();

    let manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-fallback",
    );
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["accepted"].as_bool(), Some(false), "{body}");
    assert!(
        body["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("stream")),
        "{body}"
    );

    // The file is still pending, so the classic upload path takes over.
    let result = client
        .upload(
            ProtocolType::Http,
            "127.0.0.1",
            server.port,
            None,
            &prepared.session_id,
            "file-a",
            &token,
            reqwest::Body::from(patterned_bytes(0, len)),
            CancellationToken::new(),
        )
        .await;
    assert!(result.is_ok(), "fallback upload failed: {result:?}");

    let received = wait_for_received(&server, "file-a").await;
    assert_eq!(received, patterned_bytes(0, len));
    assert_no_temp_files(&server.save_dir);
}

/// When the final whole-file verification fails (a lying file checksum),
/// the transfer resets and is retried until `MAX_UPLOAD_ATTEMPTS` is
/// exhausted, then the session ends. Nothing is ever published.
#[tokio::test]
async fn final_verification_failure_is_retried_then_bounded() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", len)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();

    // Structurally valid, but wrong: every chunk will verify while the
    // whole-file gate must refuse to publish.
    let mut manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-liar",
    );
    manifest.file_checksum = "0".repeat(64);

    for attempt in 1..=3 {
        let (status, body) = send_manifest(
            &http,
            &server,
            &prepared.session_id,
            "file-a",
            &token,
            &manifest,
        )
        .await;
        assert_eq!(status, 200, "attempt {attempt}: {body}");
        assert_eq!(
            body["accepted"].as_bool(),
            Some(true),
            "attempt {attempt} must be retryable: {body}"
        );
        if attempt > 1 {
            // A failed verification starts over: no chunk survives it.
            assert!(body["resume"].is_null(), "attempt {attempt}: {body}");
        }

        upload_all_chunks(
            &http,
            &server,
            &prepared.session_id,
            "file-a",
            &token,
            &manifest,
        )
        .await;

        let (status, body) =
            send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
        assert_eq!(status, 422, "attempt {attempt}: {body}");
        assert_eq!(body["verified"].as_bool(), Some(false), "{body}");
        assert!(
            body["reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("mismatch")),
            "{body}"
        );
        assert!(
            !server.save_dir.join("file-a").exists(),
            "a failed verification must never publish the file"
        );
        wait_for_no_temp_files(&server.save_dir).await;
    }

    // Attempts exhausted: the session is gone and nothing can continue.
    let (status, _) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 403, "session must have ended after the last attempt");

    tokio::time::sleep(Duration::from_millis(100)).await;
    let session_ends = server.session_ends.lock().await;
    assert_eq!(
        *session_ends,
        vec![(prepared.session_id.clone(), SessionEndReasonV2::Finished)]
    );
}

/// Wrong tokens are refused exactly like the classic upload refuses them.
#[tokio::test]
async fn wrong_token_is_refused() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", len)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-token",
    );

    let (status, _) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        "wrong-token",
        &manifest,
    )
    .await;
    assert_eq!(status, 403);

    let (status, _) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        "wrong-token",
        0,
        0,
        MIN_CHUNK_SIZE,
        vec![0; MIN_CHUNK_SIZE as usize],
    )
    .await;
    assert_eq!(status, 403);

    let (status, _) = send_complete(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        "wrong-token",
    )
    .await;
    assert_eq!(status, 403);
}

/// Cancelling the session mid-transfer removes the partial temp file and
/// never publishes anything.
#[tokio::test]
async fn cancel_mid_transfer_removes_the_temp_file() {
    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let len = 150_000u64;
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", len)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();
    let manifest = build_manifest(
        len,
        "file-a",
        &prepared.session_id,
        MIN_CHUNK_SIZE,
        "transfer-cancel",
    );
    let (status, _) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200);

    let descriptor = manifest.chunk(0).unwrap();
    let (status, _) = send_chunk(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        descriptor.index,
        descriptor.offset,
        descriptor.length,
        patterned_bytes(descriptor.offset, descriptor.length),
    )
    .await;
    assert_eq!(status, 200);

    // The partial file exists while the transfer is alive.
    let has_temp = std::fs::read_dir(&server.save_dir)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .any(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .ends_with(".flashshare-part")
        });
    assert!(has_temp, "a partial temp file must exist mid-transfer");

    let response = http
        .post(format!(
            "http://127.0.0.1:{}/api/flash_share/v2/cancel?sessionId={}",
            server.port, prepared.session_id
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);

    wait_for_no_temp_files(&server.save_dir).await;
    assert!(
        !server.save_dir.join("file-a").exists(),
        "a cancelled transfer must not publish"
    );

    tokio::time::sleep(Duration::from_millis(100)).await;
    let session_ends = server.session_ends.lock().await;
    assert_eq!(
        *session_ends,
        vec![(prepared.session_id.clone(), SessionEndReasonV2::Cancelled)]
    );
}

/// Uploads 100 MB with four concurrent chunk workers and verifies the
/// published file with a whole-file BLAKE3 re-read (streamed, not buffered).
#[tokio::test]
async fn parallel_chunk_upload_100_mb() {
    const LEN: u64 = 100 * 1024 * 1024;
    const CHUNK_SIZE: u64 = 4 * 1024 * 1024;
    const WORKERS: usize = 4;

    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", LEN)],
        Some(CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();
    let manifest = build_manifest(LEN, "file-a", &prepared.session_id, CHUNK_SIZE, "transfer-100mb");
    assert_eq!(manifest.chunk_count, 25);

    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["accepted"].as_bool(), Some(true), "{body}");

    for batch in manifest.chunks.chunks(WORKERS) {
        let calls: Vec<_> = batch
            .iter()
            .map(|descriptor| {
                send_chunk(
                    &http,
                    &server,
                    &prepared.session_id,
                    "file-a",
                    &token,
                    descriptor.index,
                    descriptor.offset,
                    descriptor.length,
                    patterned_bytes(descriptor.offset, descriptor.length),
                )
            })
            .collect();
        for (status, body) in join_all(calls).await {
            assert_eq!(status, 200, "chunk failed: {body}");
            assert_eq!(body["status"].as_str(), Some("verified"), "{body}");
        }
    }

    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["verified"].as_bool(), Some(true), "{body}");

    let published = server.save_dir.join("file-a");
    assert_eq!(
        tokio::fs::metadata(&published).await.unwrap().len(),
        LEN,
        "published size"
    );
    assert_eq!(stream_hash(&published).await, manifest.file_checksum);
    assert_no_temp_files(&server.save_dir);
}

/// 1 GB transfer for manual benchmark runs:
/// `cargo test --features full --test v2_chunk_server -- --ignored`
#[tokio::test]
#[ignore = "1 GB manual transfer; run with --ignored"]
async fn parallel_chunk_upload_1_gb() {
    const LEN: u64 = 1024 * 1024 * 1024;
    const CHUNK_SIZE: u64 = 4 * 1024 * 1024;
    const WORKERS: usize = 4;

    let server = start_server(false).await;
    let http = raw_http();
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let prepared = prepare(&client, &server, &[file_dto("file-a", LEN)], Some(CHUNK_SIZE)).await;
    let token = prepared.files["file-a"].clone();
    let manifest = build_manifest(LEN, "file-a", &prepared.session_id, CHUNK_SIZE, "transfer-1gb");
    assert_eq!(manifest.chunk_count, 256);

    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        "file-a",
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200, "{body}");

    for batch in manifest.chunks.chunks(WORKERS) {
        let calls: Vec<_> = batch
            .iter()
            .map(|descriptor| {
                send_chunk(
                    &http,
                    &server,
                    &prepared.session_id,
                    "file-a",
                    &token,
                    descriptor.index,
                    descriptor.offset,
                    descriptor.length,
                    patterned_bytes(descriptor.offset, descriptor.length),
                )
            })
            .collect();
        for (status, body) in join_all(calls).await {
            assert_eq!(status, 200, "chunk failed: {body}");
        }
    }

    let (status, body) = send_complete(&http, &server, &prepared.session_id, "file-a", &token).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["verified"].as_bool(), Some(true), "{body}");

    let published = server.save_dir.join("file-a");
    assert_eq!(
        tokio::fs::metadata(&published).await.unwrap().len(),
        LEN,
        "published size"
    );
    assert_eq!(stream_hash(&published).await, manifest.file_checksum);
    assert_no_temp_files(&server.save_dir);
}

/// The sender engine end to end: real source file on disk → manifest →
/// adaptive worker pool → final verification → published file, with the
/// session's progress cell and a clean session finish.
#[tokio::test]
async fn sender_engine_sends_a_file_end_to_end() {
    const LEN: u64 = 9 * 1024 * 1024;
    const CHUNK: u64 = 4 * 1024 * 1024;

    let server = start_server(false).await;
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let source_dir = std::env::temp_dir().join(format!("flash-share-src-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&source_dir).await.unwrap();
    let source = source_dir.join("source.bin");
    tokio::fs::write(&source, patterned_bytes(0, LEN))
        .await
        .unwrap();

    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", LEN)],
        Some(CHUNK),
    )
    .await;
    assert_eq!(
        prepared.chunk_engine.as_ref().map(|engine| engine.chunk_size),
        Some(CHUNK),
        "the offer must be accepted for the engine to run"
    );
    let token = prepared.files["file-a"].clone();

    let progress = Arc::new(AtomicU64::new(0));
    let outcome = send_file_chunked(
        &client,
        ChunkSendRequest {
            protocol: ProtocolType::Http,
            host: "127.0.0.1".to_string(),
            port: server.port,
            public_key: None,
            session_id: prepared.session_id.clone(),
            file_id: "file-a".to_string(),
            token,
            path: source.clone(),
            file: file_dto("file-a", LEN),
            progress: Some((progress.clone(), 0)),
            retries: None,
            pause: PauseGate::new(),
        },
        ChunkSendOptions {
            chunk_size: CHUNK,
            ..ChunkSendOptions::default()
        },
        CancellationToken::new(),
    )
    .await;
    assert_eq!(outcome, ChunkSendOutcome::Completed);

    let published = tokio::fs::read(server.save_dir.join("file-a")).await.unwrap();
    assert_eq!(published, patterned_bytes(0, LEN), "byte-for-byte delivery");
    assert_no_temp_files(&server.save_dir);
    assert_eq!(
        progress.load(Ordering::Relaxed),
        LEN,
        "progress must reach the file size"
    );

    tokio::time::sleep(Duration::from_millis(100)).await;
    let session_ends = server.session_ends.lock().await;
    assert_eq!(
        *session_ends,
        vec![(prepared.session_id.clone(), SessionEndReasonV2::Finished)]
    );

    drop(session_ends);
    tokio::fs::remove_dir_all(&source_dir).await.ok();
}

/// Idle worker slots above the adaptive limit must still retire when the
/// file completes. With a single chunk the pool only ever probes two
/// workers, so slots 2 and 3 stay above the limit — if they waited only
/// for growth, `run_pool` could never join them and the send would hang
/// after every chunk was verified.
#[tokio::test]
async fn idle_worker_slots_retire_when_the_pool_completes() {
    const LEN: u64 = 128 * 1024;
    const CHUNK: u64 = 128 * 1024; // exactly one chunk: the limit stays at 2

    let server = start_server(false).await;
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let source_dir = std::env::temp_dir().join(format!("flash-share-src-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&source_dir).await.unwrap();
    let source = source_dir.join("source.bin");
    tokio::fs::write(&source, patterned_bytes(0, LEN))
        .await
        .unwrap();

    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", LEN)],
        Some(CHUNK),
    )
    .await;
    let token = prepared.files["file-a"].clone();

    let outcome = tokio::time::timeout(
        Duration::from_secs(30),
        send_file_chunked(
            &client,
            ChunkSendRequest {
                protocol: ProtocolType::Http,
                host: "127.0.0.1".to_string(),
                port: server.port,
                public_key: None,
                session_id: prepared.session_id.clone(),
                file_id: "file-a".to_string(),
                token,
                path: source.clone(),
                file: file_dto("file-a", LEN),
                progress: None,
                retries: None,
                pause: PauseGate::new(),
            },
            ChunkSendOptions {
                chunk_size: CHUNK,
                ..ChunkSendOptions::default()
            },
            CancellationToken::new(),
        ),
    )
    .await
    .expect("the pool must join its idle workers and finish");
    assert_eq!(outcome, ChunkSendOutcome::Completed);

    let published = tokio::fs::read(server.save_dir.join("file-a")).await.unwrap();
    assert_eq!(published, patterned_bytes(0, LEN), "byte-for-byte delivery");
    assert_no_temp_files(&server.save_dir);

    tokio::fs::remove_dir_all(&source_dir).await.ok();
}

/// Stage 5 end to end: a chunk request severed mid-flight is retried
/// automatically and the transfer still completes — no whole-file restart,
/// no manual resume. A TCP proxy sits in front of the receiver, scans the
/// client-bound bytes for the first chunk-upload request and drops that
/// connection without relaying it (the Wi-Fi blip / Windows RST case);
/// every request after it is relayed unchanged. The sender must recover
/// the chunk on its own, count the retry, and deliver the file intact.
#[tokio::test]
async fn severed_chunk_request_is_retried_and_the_transfer_completes() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    const LEN: u64 = 512 * 1024;
    const CHUNK: u64 = 128 * 1024; // 4 chunks, sent sequentially (max_workers 1)
    // The exact request line reqwest sends for a chunk upload (the query
    // string always follows the path, hence the trailing '?').
    const CHUNK_POST_HEAD: &[u8] = b"POST /api/flash_share/v2/upload/chunk?";

    let server = start_server(false).await;
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let source_dir = std::env::temp_dir().join(format!("flash-share-src-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&source_dir).await.unwrap();
    let source = source_dir.join("source.bin");
    tokio::fs::write(&source, patterned_bytes(0, LEN))
        .await
        .unwrap();

    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", LEN)],
        Some(CHUNK),
    )
    .await;
    let token = prepared.files["file-a"].clone();

    // --- the severing proxy ---------------------------------------------
    // Counts the connections it cut; connection-scoped clones share it.
    let severed = Arc::new(AtomicU64::new(0));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    {
        let upstream_port = server.port;
        let severed = severed.clone();
        tokio::spawn(async move {
            loop {
                let Ok((inbound, _)) = listener.accept().await else {
                    break;
                };
                let severed = severed.clone();
                tokio::spawn(async move {
                    // Relay this connection in both directions, scanning the
                    // client-bound bytes for the first chunk-upload request.
                    // Keep-alive may place it mid-connection, so detection is
                    // content-based, not head-based. When it appears, the
                    // whole connection is dropped without relaying it: the
                    // sender sees a severed request exactly like a real
                    // network cut. Afterwards the flag stays set and every
                    // later request (including the retry) is relayed whole.
                    let upstream = match TcpStream::connect(("127.0.0.1", upstream_port)).await {
                        Ok(sock) => sock,
                        Err(_) => return,
                    };
                    let (mut ir, mut iw) = inbound.into_split();
                    let (mut ur, mut uw) = upstream.into_split();
                    // Rolling tail so a request head split across reads is
                    // still recognised.
                    let mut window: Vec<u8> = Vec::new();
                    let mut cbuf = [0u8; 16 * 1024];
                    let mut rbuf = [0u8; 16 * 1024];
                    loop {
                        tokio::select! {
                            read = ir.read(&mut cbuf) => {
                                let Ok(n) = read else { break; };
                                if n == 0 { break; }
                                if severed.load(Ordering::SeqCst) == 0 {
                                    window.extend_from_slice(&cbuf[..n]);
                                    if window
                                        .windows(CHUNK_POST_HEAD.len())
                                        .any(|w| w == CHUNK_POST_HEAD)
                                        && severed.fetch_add(1, Ordering::SeqCst) == 0
                                    {
                                        // Cut: drop both sockets without
                                        // relaying a single byte of it.
                                        return;
                                    }
                                    let keep = CHUNK_POST_HEAD.len() - 1;
                                    if window.len() > keep {
                                        window.drain(..window.len() - keep);
                                    }
                                }
                                if uw.write_all(&cbuf[..n]).await.is_err() {
                                    break;
                                }
                            }
                            read = ur.read(&mut rbuf) => {
                                let Ok(n) = read else { break; };
                                if n == 0 { break; }
                                if iw.write_all(&rbuf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    let _ = iw.shutdown().await;
                    let _ = uw.shutdown().await;
                });
            }
        });
    }

    // --- the transfer ----------------------------------------------------
    let retries = Arc::new(AtomicU64::new(0));
    let outcome = tokio::time::timeout(
        Duration::from_secs(60),
        send_file_chunked(
            &client,
            ChunkSendRequest {
                protocol: ProtocolType::Http,
                host: "127.0.0.1".to_string(),
                port: proxy_port,
                public_key: None,
                session_id: prepared.session_id.clone(),
                file_id: "file-a".to_string(),
                token,
                path: source.clone(),
                file: file_dto("file-a", LEN),
                progress: None,
                retries: Some(retries.clone()),
                pause: PauseGate::new(),
            },
            ChunkSendOptions {
                chunk_size: CHUNK,
                max_workers: 1,
                ..ChunkSendOptions::default()
            },
            CancellationToken::new(),
        ),
    )
    .await
    .expect("the transfer must finish despite the severed chunk request");
    assert_eq!(outcome, ChunkSendOutcome::Completed);

    assert!(
        severed.load(Ordering::SeqCst) >= 1,
        "the proxy never cut a chunk request — the test proves nothing"
    );
    assert!(
        retries.load(Ordering::SeqCst) >= 1,
        "the severed chunk was not retried"
    );

    let published = tokio::fs::read(server.save_dir.join("file-a")).await.unwrap();
    assert_eq!(published, patterned_bytes(0, LEN), "byte-for-byte delivery");
    assert_no_temp_files(&server.save_dir);

    tokio::fs::remove_dir_all(&source_dir).await.ok();
}

/// When the receiver answers the manifest with `accepted = false` (here:
/// the application chose a stream target), the engine reports `Rejected`
/// and the caller's classic whole-file upload still delivers the file.
#[tokio::test]
async fn sender_engine_falls_back_when_the_manifest_is_rejected() {
    const LEN: u64 = 100_000;

    let server = start_server(true).await; // stream target → rejection
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let source_dir = std::env::temp_dir().join(format!("flash-share-src-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&source_dir).await.unwrap();
    let source = source_dir.join("source.bin");
    tokio::fs::write(&source, patterned_bytes(0, LEN))
        .await
        .unwrap();

    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", LEN)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();

    let outcome = send_file_chunked(
        &client,
        ChunkSendRequest {
            protocol: ProtocolType::Http,
            host: "127.0.0.1".to_string(),
            port: server.port,
            public_key: None,
            session_id: prepared.session_id.clone(),
            file_id: "file-a".to_string(),
            token: token.clone(),
            path: source.clone(),
            file: file_dto("file-a", LEN),
            progress: None,
            retries: None,
            pause: PauseGate::new(),
        },
        ChunkSendOptions {
            chunk_size: MIN_CHUNK_SIZE,
            ..ChunkSendOptions::default()
        },
        CancellationToken::new(),
    )
    .await;
    assert!(
        matches!(outcome, ChunkSendOutcome::Rejected(_)),
        "a stream target must be reported as a fallback, got {outcome:?}"
    );

    // The classic path takes over and the transfer is not lost.
    let result = client
        .upload(
            ProtocolType::Http,
            "127.0.0.1",
            server.port,
            None,
            &prepared.session_id,
            "file-a",
            &token,
            reqwest::Body::from(patterned_bytes(0, LEN)),
            CancellationToken::new(),
        )
        .await;
    assert!(result.is_ok(), "fallback upload failed: {result:?}");
    let received = wait_for_received(&server, "file-a").await;
    assert_eq!(received, patterned_bytes(0, LEN));
    assert_no_temp_files(&server.save_dir);

    tokio::fs::remove_dir_all(&source_dir).await.ok();
}

/// A manifest built with a chunk size other than the negotiated one is
/// refused (`Rejected`), so the engine can never smuggle in parameters the
/// receiver did not agree to.
#[tokio::test]
async fn sender_engine_refuses_a_mismatched_chunk_size() {
    const LEN: u64 = 150_000;

    let server = start_server(false).await;
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let source_dir = std::env::temp_dir().join(format!("flash-share-src-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&source_dir).await.unwrap();
    let source = source_dir.join("source.bin");
    tokio::fs::write(&source, patterned_bytes(0, LEN))
        .await
        .unwrap();

    // Negotiated 64 KiB…
    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", LEN)],
        Some(MIN_CHUNK_SIZE),
    )
    .await;
    let token = prepared.files["file-a"].clone();

    // …but the sender insists on 4 MiB: the receiver must refuse it.
    let outcome = send_file_chunked(
        &client,
        ChunkSendRequest {
            protocol: ProtocolType::Http,
            host: "127.0.0.1".to_string(),
            port: server.port,
            public_key: None,
            session_id: prepared.session_id.clone(),
            file_id: "file-a".to_string(),
            token,
            path: source.clone(),
            file: file_dto("file-a", LEN),
            progress: None,
            retries: None,
            pause: PauseGate::new(),
        },
        ChunkSendOptions {
            chunk_size: 4 * 1024 * 1024,
            ..ChunkSendOptions::default()
        },
        CancellationToken::new(),
    )
    .await;
    assert!(
        matches!(outcome, ChunkSendOutcome::Rejected(_)),
        "a chunk size mismatch must fall back, got {outcome:?}"
    );

    // The file was never touched: still pending, nothing published.
    assert!(!server.save_dir.join("file-a").exists());
    assert_no_temp_files(&server.save_dir);

    tokio::fs::remove_dir_all(&source_dir).await.ok();
}

/// Shared shape of the cross-restart resume test; the child subprocess and
/// the parent test must agree on the file exactly.
const RESUME_LEN: u64 = 512 * 1024;
const RESUME_CHUNK: u64 = 128 * 1024; // 4 chunks
const RESUME_FILE_ID: &str = "file-a";

/// Child half of [`persisted_resume_survives_a_receiver_restart`]: runs a
/// receiver, accepts the manifest, receives two of four chunks, then exits
/// *without running any destructor* — exactly what a killed app leaves
/// behind: the temp file and the resume row on disk.
#[ignore = "spawned as a subprocess by the restart test"]
#[tokio::test]
async fn resume_crash_child() {
    let save_dir = PathBuf::from(
        std::env::var("FLASH_SHARE_CRASH_SAVE_DIR").expect("save dir must be passed by the parent"),
    );
    let db = PathBuf::from(
        std::env::var("FLASH_SHARE_CRASH_DB").expect("db path must be passed by the parent"),
    );
    let server = start_server_in(false, save_dir, Some(db)).await;
    let client = LsHttpClientV2::try_new_without_cert().unwrap();
    let prepared = prepare(
        &client,
        &server,
        &[file_dto(RESUME_FILE_ID, RESUME_LEN)],
        Some(RESUME_CHUNK),
    )
    .await;
    let token = prepared.files[RESUME_FILE_ID].clone();
    let manifest = build_manifest(
        RESUME_LEN,
        RESUME_FILE_ID,
        &prepared.session_id,
        RESUME_CHUNK,
        "crash-child-transfer",
    );

    let http = raw_http();
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        RESUME_FILE_ID,
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200, "manifest rejected: {body}");
    assert_eq!(body["accepted"], true, "manifest not accepted: {body}");

    for index in 0..2u32 {
        let offset = index as u64 * RESUME_CHUNK;
        let (status, body) = send_chunk(
            &http,
            &server,
            &prepared.session_id,
            RESUME_FILE_ID,
            &token,
            index,
            offset,
            RESUME_CHUNK,
            patterned_bytes(offset, RESUME_CHUNK),
        )
        .await;
        assert_eq!(status, 200, "chunk {index} failed: {body}");
        assert_eq!(body["status"], "verified", "chunk {index}: {body}");
    }

    // Hard exit: no Drop, no session cleanup, no temp removal — a crash.
    std::process::exit(0);
}

/// Stage 6 end to end: a receiver is killed mid-transfer and restarted on
/// the same directories. The new instance must revalidate the persisted
/// state, reuse the temp file, tell the sender which chunks to skip, and
/// finish the transfer — even though the sender generates a *different*
/// transfer ID this time (resume identity is content-based, see
/// `resume_store`).
#[tokio::test]
async fn persisted_resume_survives_a_receiver_restart() {
    use std::process::{Command, Stdio};

    let save_dir =
        std::env::temp_dir().join(format!("flash-share-resume-test-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&save_dir).await.unwrap();
    let db = save_dir.join("resume.db");

    // --- the receiver crashes halfway through the file -------------------
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "resume_crash_child",
            "--ignored",
            "--exact",
            "--nocapture",
        ])
        .env("FLASH_SHARE_CRASH_SAVE_DIR", &save_dir)
        .env("FLASH_SHARE_CRASH_DB", &db)
        .stdout(Stdio::null()) // no pipe that could fill up and stall it
        .stderr(Stdio::inherit()) // child failures stay visible here
        .spawn()
        .expect("spawn crash child");
    let status = tokio::time::timeout(
        Duration::from_secs(60),
        tokio::task::spawn_blocking(move || child.wait()),
    )
    .await
    .expect("the child receiver must finish")
    .expect("wait task")
    .expect("wait for child");
    assert!(status.success(), "the child receiver failed: {status}");

    // The crash left exactly what resume needs behind.
    let part_files = std::fs::read_dir(&save_dir)
        .expect("read save dir")
        .filter_map(|entry| entry.ok())
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .ends_with(".flashshare-part")
        })
        .count();
    assert_eq!(part_files, 1, "the crash must leave its temp file behind");
    assert!(db.exists(), "the crash must leave the resume db behind");

    // --- the receiver restarts on the same directories -------------------
    let server = start_server_in(false, save_dir.clone(), Some(db)).await;
    let client = LsHttpClientV2::try_new_without_cert().unwrap();
    let prepared = prepare(
        &client,
        &server,
        &[file_dto(RESUME_FILE_ID, RESUME_LEN)],
        Some(RESUME_CHUNK),
    )
    .await;
    let token = prepared.files[RESUME_FILE_ID].clone();

    // A different transfer ID than the child used, on purpose: the resume
    // key is content, not sender bookkeeping.
    let manifest = build_manifest(
        RESUME_LEN,
        RESUME_FILE_ID,
        &prepared.session_id,
        RESUME_CHUNK,
        "restart-parent-transfer",
    );
    let http = raw_http();
    let (status, body) = send_manifest(
        &http,
        &server,
        &prepared.session_id,
        RESUME_FILE_ID,
        &token,
        &manifest,
    )
    .await;
    assert_eq!(status, 200, "manifest rejected: {body}");
    assert_eq!(body["accepted"], true, "manifest not accepted: {body}");
    let resume = body["resume"]
        .as_object()
        .expect("the restarted receiver must offer resume state");
    let verified: Vec<u64> = resume["verified"]
        .as_array()
        .expect("verified list")
        .iter()
        .map(|value| value.as_u64().expect("index"))
        .collect();
    assert_eq!(
        verified,
        vec![0, 1],
        "exactly the chunks received before the crash must be skippable"
    );
    assert_eq!(resume["totalChunks"], 4);

    // --- finish the remaining chunks and publish -------------------------
    for index in 2..4u32 {
        let offset = index as u64 * RESUME_CHUNK;
        let (status, body) = send_chunk(
            &http,
            &server,
            &prepared.session_id,
            RESUME_FILE_ID,
            &token,
            index,
            offset,
            RESUME_CHUNK,
            patterned_bytes(offset, RESUME_CHUNK),
        )
        .await;
        assert_eq!(status, 200, "chunk {index} failed: {body}");
        assert_eq!(body["status"], "verified", "chunk {index}: {body}");
    }
    let (status, body) = send_complete(
        &http,
        &server,
        &prepared.session_id,
        RESUME_FILE_ID,
        &token,
    )
    .await;
    assert_eq!(status, 200, "complete failed: {body}");
    assert_eq!(body["verified"], true, "final verification failed: {body}");

    let published = tokio::fs::read(save_dir.join(RESUME_FILE_ID))
        .await
        .expect("published file");
    assert_eq!(
        published,
        patterned_bytes(0, RESUME_LEN),
        "byte-for-byte delivery across the restart"
    );
    assert_no_temp_files(&save_dir);
}

/// Stage 7 end to end: a paused sender claims nothing new — progress stays
/// at zero even though the manifest was already accepted — and resuming
/// finishes the transfer byte-for-byte. Pause is purely local: the
/// protocol and the receiver need no change.
#[tokio::test]
async fn paused_send_stalls_until_resumed_and_completes() {
    const LEN: u64 = 256 * 1024;
    const CHUNK: u64 = 64 * 1024; // 4 chunks: plenty of room to stall

    let server = start_server(false).await;
    let port = server.port;
    let client = LsHttpClientV2::try_new_without_cert().unwrap();

    let source_dir = std::env::temp_dir().join(format!("flash-share-src-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&source_dir).await.unwrap();
    let source = source_dir.join("source.bin");
    tokio::fs::write(&source, patterned_bytes(0, LEN))
        .await
        .unwrap();

    let prepared = prepare(
        &client,
        &server,
        &[file_dto("file-a", LEN)],
        Some(CHUNK),
    )
    .await;
    let token = prepared.files["file-a"].clone();

    let progress = Arc::new(AtomicU64::new(0));
    let gate = PauseGate::new();
    gate.pause(); // the user hits pause before the first chunk

    let send = tokio::spawn({
        let client = client.clone_ref();
        let session_id = prepared.session_id.clone();
        let path = source.clone();
        let progress = progress.clone();
        let gate = gate.clone();
        async move {
            send_file_chunked(
                &client,
                ChunkSendRequest {
                    protocol: ProtocolType::Http,
                    host: "127.0.0.1".to_string(),
                    port,
                    public_key: None,
                    session_id,
                    file_id: "file-a".to_string(),
                    token,
                    path,
                    file: file_dto("file-a", LEN),
                    progress: Some((progress, 0)),
                    retries: None,
                    pause: gate,
                },
                ChunkSendOptions {
                    chunk_size: CHUNK,
                    ..ChunkSendOptions::default()
                },
                CancellationToken::new(),
            )
            .await
        }
    });

    // Well past the time a 256 KiB file would normally be done: the pause
    // must have held every worker before the first claim.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        progress.load(Ordering::Relaxed),
        0,
        "a paused sender must not verify chunks"
    );
    assert!(
        !server.save_dir.join("file-a").exists(),
        "a paused sender must not publish"
    );

    gate.resume();
    let outcome = tokio::time::timeout(Duration::from_secs(30), send)
        .await
        .expect("the resumed send must finish")
        .expect("send task");
    assert_eq!(outcome, ChunkSendOutcome::Completed);

    assert_eq!(
        progress.load(Ordering::Relaxed),
        LEN,
        "progress must reach the file size after resume"
    );
    let published = tokio::fs::read(server.save_dir.join("file-a"))
        .await
        .expect("published file");
    assert_eq!(
        published,
        patterned_bytes(0, LEN),
        "byte-for-byte delivery across the pause"
    );
    assert_no_temp_files(&server.save_dir);

    tokio::fs::remove_dir_all(&source_dir).await.ok();
}

/// Benchmark of the chunk engine end to end (loopback): 1 KiB / 100 MiB /
/// 1 GiB — plus 10 GiB with `FLASH_SHARE_BENCH_10G=1` — with a single
/// worker versus the adaptive pool capped at the default of 4. The timing
/// covers manifest → chunk upload → receiver whole-file BLAKE3 verification
/// → complete, i.e. everything a real transfer pays.
///
/// Run manually with a release build for meaningful numbers:
/// `cargo test --release --features full --test v2_chunk_server bench_ -- --ignored --nocapture`
#[tokio::test]
#[ignore = "benchmark: run manually"]
async fn bench_chunk_engine_throughput() {
    use flash_share::chunk::send::DEFAULT_MAX_WORKERS;
    use std::time::Instant;

    const CHUNK: u64 = 4 * 1024 * 1024;

    let mut sizes: Vec<(u64, &'static str)> = vec![
        (1024, "1 KiB"),
        (100 * 1024 * 1024, "100 MiB"),
        (1024 * 1024 * 1024, "1 GiB"),
    ];
    if std::env::var_os("FLASH_SHARE_BENCH_10G").is_some() {
        sizes.push((10 * 1024 * 1024 * 1024, "10 GiB"));
    }

    let mut rows: Vec<(&'static str, usize, f64, f64)> = Vec::new();

    for (len, label) in sizes {
        for max_workers in [1usize, DEFAULT_MAX_WORKERS] {
            let server = start_server(false).await;
            let client = LsHttpClientV2::try_new_without_cert().unwrap();

            // Streamed to disk in 1 MiB blocks: the source never sits in RAM.
            let source_dir =
                std::env::temp_dir().join(format!("flash-share-bench-{}", uuid::Uuid::new_v4()));
            tokio::fs::create_dir_all(&source_dir).await.unwrap();
            let source = source_dir.join("source.bin");
            write_patterned_file(&source, len).await;

            let prepared =
                prepare(&client, &server, &[file_dto("bench", len)], Some(CHUNK)).await;
            let token = prepared.files["bench"].clone();

            let started = Instant::now();
            let outcome = send_file_chunked(
                &client,
                ChunkSendRequest {
                    protocol: ProtocolType::Http,
                    host: "127.0.0.1".to_string(),
                    port: server.port,
                    public_key: None,
                    session_id: prepared.session_id.clone(),
                    file_id: "bench".to_string(),
                    token,
                    path: source.clone(),
                    file: file_dto("bench", len),
                    progress: None,
                    retries: None,
                    pause: PauseGate::new(),
                },
                ChunkSendOptions {
                    chunk_size: CHUNK,
                    max_workers,
                    ..ChunkSendOptions::default()
                },
                CancellationToken::new(),
            )
            .await;
            let elapsed = started.elapsed();
            assert_eq!(
                outcome,
                ChunkSendOutcome::Completed,
                "{label} with {max_workers} worker(s)"
            );

            let published = tokio::fs::metadata(server.save_dir.join("bench"))
                .await
                .expect("published file");
            assert_eq!(published.len(), len, "published size for {label}");
            assert_no_temp_files(&server.save_dir);

            let secs = elapsed.as_secs_f64();
            rows.push((
                label,
                max_workers,
                secs,
                (len as f64 / (1024.0 * 1024.0)) / secs,
            ));

            tokio::fs::remove_dir_all(&source_dir).await.ok();
        }
    }

    println!();
    println!("chunk engine benchmark — loopback, verify_checksums=on, chunk={CHUNK} bytes");
    println!("{:<9} {:>8} {:>12} {:>14}", "size", "workers", "elapsed(s)", "MiB/s");
    for (label, workers, secs, mib_s) in rows {
        println!("{label:<9} {workers:>8} {secs:>12.3} {mib_s:>14.1}");
    }
}
