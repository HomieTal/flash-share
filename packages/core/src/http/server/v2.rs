use crate::chunk::{ChunkDescriptor, MAX_CHUNK_SIZE, MIN_CHUNK_SIZE};
use crate::http::dto_chunk::{
    ChunkAckDtoV2, ChunkAckStatusV2, ChunkEngineAcceptDtoV2, ChunkEngineOfferDtoV2,
    CompleteResponseDtoV2, ManifestRequestDtoV2, ManifestResponseDtoV2, ResumeStateDtoV2,
    CHUNK_ENGINE_VERSION,
};
use crate::http::dto_v2::{
    InfoResponseDtoV2, PrepareUploadRequestDtoV2, PrepareUploadResponseDtoV2, RegisterDtoV2,
    RegisterResponseDtoV2,
};
use crate::http::server::common::chunk_receive::{
    stream_chunk_body, validate_chunk_request, validate_manifest_for_file, ChunkBodyOutcome,
    ChunkReceiveV2, FinalizeFailure, WriterCommand,
};
use crate::http::server::common::collect_to_json::CollectToJson;
use crate::http::server::common::drain::{drain_body, drain_then};
use crate::http::server::common::error::AppError;
use crate::http::server::common::pin::check_pin;
use crate::http::server::common::query::parse_query;
use crate::http::server::common::response::{empty_body, BoxedBody, JsonResponse};
use crate::http::server::common::save::{FileTimestamps, FileUploadTarget, SaveResult};
use crate::http::server::common::session::{
    FileStatusV2, PendingSessionV2, SessionFileV2, SessionStateV2, UploadSessionV2,
};
use crate::http::server::PeerIp;
use crate::http::server::{common, AppState, RequestClientInfo, V2State};
use crate::model::discovery::PROTOCOL_VERSION_V2;
use crate::model::transfer::FileDto;
use crate::util::filename;
use hyper::body::Incoming;
use hyper::{Request, Response, StatusCode};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Events emitted by the v2 HTTP server that must be handled by the application.
#[derive(Debug)]
pub enum ServerEventV2 {
    /// A device registered itself via `POST /api/flash_share/v2/register`.
    ///
    /// On TLS, this event is only emitted when `info.fingerprint` matches the
    /// SHA-256 fingerprint of the client certificate verified during the mTLS
    /// handshake, so the fingerprint cannot be spoofed. Clients without a
    /// certificate are ignored.
    Register {
        /// The IP address of the remote device.
        ip: PeerIp,

        /// The device information sent by the remote device.
        info: RegisterDtoV2,
    },

    /// A sender requests to upload files via `POST /api/flash_share/v2/prepare-upload`.
    ///
    /// The application must answer on `decision_tx`.
    /// Dropping `decision_tx` results in a 500 response.
    PrepareUpload {
        /// The session ID the upload session will have when the request is
        /// accepted. Pre-generated so the application can track the session
        /// consistently from the start.
        session_id: String,

        /// The IP address of the sender.
        ip: PeerIp,

        /// The device information of the sender.
        ///
        /// On TLS with a client certificate, `info.fingerprint` matches
        /// `sender_fingerprint` (up to case): the request is rejected
        /// otherwise. Without one, `info` is self-reported.
        info: RegisterDtoV2,

        /// The fingerprint identifying the sender. Use this instead of
        /// `info.fingerprint`, which is self-reported.
        ///
        /// On TLS, the SHA-256 fingerprint (uppercase hex) of the sender's
        /// client certificate verified during the mTLS handshake, so it cannot
        /// be spoofed. Without TLS, the self-reported `info.fingerprint`.
        ///
        /// `None` when the sender presented no client certificate on TLS (e.g. a
        /// browser while the web pages are served): the sender is anonymous and
        /// must not be treated as a known device.
        sender_fingerprint: Option<String>,

        /// The offered files, mapped by file ID.
        files: HashMap<String, FileDto>,

        /// Channel to send the decision (accept all, a subset, or decline).
        decision_tx: oneshot::Sender<PrepareUploadDecisionV2>,
    },

    /// An accepted file is being uploaded via `POST /api/flash_share/v2/upload`.
    ///
    /// The application must answer on `target_tx` with where the file content
    /// should go (a stream to consume itself, a path, or a file descriptor).
    /// Dropping `target_tx` results in a 500 response.
    FileUpload {
        /// The session ID of the upload session.
        session_id: String,

        /// The ID of the file being uploaded.
        file_id: String,

        /// The metadata of the file being uploaded.
        file: FileDto,

        /// Channel to send the target the file content should be written to.
        target_tx: oneshot::Sender<FileUploadTarget>,
    },

    /// An upload session ended.
    SessionEnd {
        /// The session ID of the ended session.
        session_id: String,

        /// Why the session ended.
        reason: SessionEndReasonV2,
    },

    /// A prepare-upload request was aborted before a session was created,
    /// e.g. the sender disconnected while the application was still deciding.
    /// The `decision_tx` of the [ServerEventV2::PrepareUpload] with the same
    /// session ID is dead; answering it has no effect.
    PrepareUploadAborted {
        /// The session ID of the aborted prepare-upload request.
        session_id: String,
    },

    /// `POST /api/flash_share/v2/cancel` was received for a session this server
    /// does not manage. This happens when the remote device cancels a transfer
    /// that this application is currently *sending* to it: the session ID is
    /// the one issued by the remote device during prepare-upload.
    ///
    /// The application must verify that `ip` matches the target of the
    /// send session before cancelling it.
    CancelReceived {
        /// The IP address of the remote device requesting the cancellation.
        ip: PeerIp,

        /// The session ID as known by the remote device.
        session_id: String,
    },

    /// The listening socket failed permanently, e.g. because the OS
    /// invalidated it while the application was suspended (iOS reclaims the
    /// sockets of suspended apps). The server has stopped itself; the
    /// application must restart it to become reachable again.
    ListenerFailed {
        /// Description of the failure.
        error: String,
    },
}

/// The application's decision for a prepare-upload request.
#[derive(Debug)]
pub enum PrepareUploadDecisionV2 {
    /// Accept the given file IDs (a subset of the offered files).
    /// An empty set responds with 204 (no file transfer needed).
    Accept(HashSet<String>),

    /// Decline the request (403).
    Decline,
}

/// Why an upload session ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionEndReasonV2 {
    /// All accepted files reached a final state (finished or failed).
    Finished,

    /// The sender cancelled the session via `POST /api/flash_share/v2/cancel`.
    Cancelled,
}

pub(crate) async fn register(
    body: Incoming,
    state: AppState,
    client_info: RequestClientInfo,
) -> Result<JsonResponse<RegisterResponseDtoV2>, AppError> {
    let payload = body.collect_to_json::<RegisterDtoV2>().await?;

    // On TLS, only trust registrations whose claimed fingerprint is proven
    // by the client certificate of the mTLS handshake.
    let fingerprint_valid = match client_info.sender_fingerprint(&payload.fingerprint) {
        Some(fingerprint) => payload.fingerprint.eq_ignore_ascii_case(&fingerprint),
        None => false,
    };

    if let Some(v2) = &state.v2 {
        if fingerprint_valid {
            // Not awaited: registrations arrive in bursts (every device on the
            // network answers an announcement, and a peer scanning its subnet
            // registers with everyone), so the channel fills up easily. Waiting
            // would block this request handler — and every later one — until
            // the application catches up, which is what makes the device stop
            // answering `register` altogether.
            //
            // The event carries no responder, and peers repeat their
            // announcement, so a dropped registration is recoverable.
            if let Err(err) = v2.event_tx.try_send(ServerEventV2::Register {
                ip: client_info.ip,
                info: payload,
            }) {
                tracing::debug!("Dropped a register event: {err}");
            }
        } else {
            tracing::warn!(
                "Ignoring register from {}: claimed fingerprint is not proven by a client certificate",
                client_info.ip
            );
        }
    }

    let info = state.info.lock().await.clone();
    let download = state.web.share.download().is_some();

    Ok(JsonResponse {
        status: StatusCode::OK,
        body: RegisterResponseDtoV2 {
            alias: info.alias,
            version: PROTOCOL_VERSION_V2.to_string(),
            device_model: info.device_model,
            device_type: info.device_type,
            fingerprint: info.token,
            download,
        },
    })
}

pub(crate) async fn info(state: AppState) -> Result<JsonResponse<InfoResponseDtoV2>, AppError> {
    let info = state.info.lock().await.clone();
    let download = state.web.share.download().is_some();

    Ok(JsonResponse {
        status: StatusCode::OK,
        body: InfoResponseDtoV2 {
            alias: info.alias,
            version: PROTOCOL_VERSION_V2.to_string(),
            device_model: info.device_model,
            device_type: info.device_type,
            fingerprint: info.token,
            download,
        },
    })
}

pub(crate) async fn prepare_upload(
    req: Request<Incoming>,
    state: AppState,
    client_info: RequestClientInfo,
) -> Result<Response<BoxedBody>, AppError> {
    let v2 = match require_v2(&state) {
        Ok(v2) => v2,
        Err(err) => return Err(drain_then(req, err).await),
    };
    let query = parse_query(req.uri().query());

    if let Err(err) = check_pin(
        v2.pin.as_deref(),
        &v2.pin_attempts,
        &query,
        client_info.ip.ip,
    )
    .await
    {
        // Answer before the body is read: drain it first so the rejection
        // reaches the sender instead of racing a connection reset.
        return Err(drain_then(req, err).await);
    }

    let mut payload = req
        .into_body()
        .collect_to_json::<PrepareUploadRequestDtoV2>()
        .await?;

    if payload.files.is_empty() {
        return Err(AppError::BadRequest("No files provided".to_string()));
    }

    // Senders on macOS send NFD names (e.g. Korean as separate jamo). Normalize
    // once here so every consumer (UI, history, save path) sees NFC.
    for file in payload.files.values_mut() {
        file.file_name = filename::normalize(&file.file_name);
    }

    // Like `register`: a sender with a client certificate must claim the
    // fingerprint of that certificate, so that `info` cannot pass itself off
    // as another device. Plain HTTP and anonymous senders have nothing to
    // check the claim against.
    let sender_fingerprint = client_info.sender_fingerprint(&payload.info.fingerprint);
    if sender_fingerprint
        .as_deref()
        .is_some_and(|fingerprint| !payload.info.fingerprint.eq_ignore_ascii_case(fingerprint))
    {
        return Err(AppError::Message(
            StatusCode::FORBIDDEN,
            "Fingerprint does not match the client certificate".to_string(),
        ));
    }

    // Decide the transfer mode before the session exists: an accepted offer
    // makes this a chunked session, anything else silently falls back to the
    // classic whole-file upload the peer already understands.
    let chunk_engine = negotiate_chunk_engine(payload.chunk_engine.as_ref());

    let session_id = Uuid::new_v4().to_string();
    let cancelled = CancellationToken::new();

    // Claim the single session slot.
    {
        let mut slot = v2.session.lock().await;
        if slot.is_some() {
            return Err(AppError::Message(
                StatusCode::CONFLICT,
                "Blocked by another session".to_string(),
            ));
        }
        *slot = Some(SessionStateV2::Pending(PendingSessionV2 {
            session_id: session_id.clone(),
            sender_ip: client_info.ip,
            cancel: cancelled.clone(),
        }));
    }

    // Frees the slot again if this request is aborted before a session is created.
    let mut pending_guard = PendingSessionGuard::new(v2.clone(), session_id.clone());

    let (decision_tx, decision_rx) = oneshot::channel();
    let event = ServerEventV2::PrepareUpload {
        session_id: session_id.clone(),
        ip: client_info.ip,
        info: payload.info,
        sender_fingerprint,
        files: payload.files.clone(),
        decision_tx,
    };
    if v2.event_tx.send(event).await.is_err() {
        return Err(AppError::Status(StatusCode::INTERNAL_SERVER_ERROR));
    }

    // The sender may cancel the request while the application is deciding.
    // Returning with the guard still armed frees the slot and emits
    // [ServerEventV2::PrepareUploadAborted], like a dropped connection.
    let decision = tokio::select! {
        decision = decision_rx => {
            decision.map_err(|_| AppError::Status(StatusCode::INTERNAL_SERVER_ERROR))?
        }
        _ = cancelled.cancelled() => {
            return Err(AppError::Message(
                StatusCode::FORBIDDEN,
                "Cancelled by sender".to_string(),
            ));
        }
    };

    let accepted_ids = match decision {
        PrepareUploadDecisionV2::Decline => {
            pending_guard.clear().await;
            return Err(AppError::Message(
                StatusCode::FORBIDDEN,
                "Rejected".to_string(),
            ));
        }
        PrepareUploadDecisionV2::Accept(ids) => ids,
    };

    let files: HashMap<String, SessionFileV2> = payload
        .files
        .into_iter()
        .filter(|(id, _)| accepted_ids.contains(id))
        .map(|(id, dto)| {
            let file = SessionFileV2 {
                dto,
                token: Uuid::new_v4().to_string(),
                status: FileStatusV2::Pending,
                attempts: 0,
            };
            (id, file)
        })
        .collect();

    if files.is_empty() {
        // Nothing to transfer.
        pending_guard.clear().await;
        let mut res = Response::new(empty_body());
        *res.status_mut() = StatusCode::NO_CONTENT;
        return Ok(res);
    }

    let tokens: HashMap<String, String> = files
        .iter()
        .map(|(id, file)| (id.clone(), file.token.clone()))
        .collect();

    {
        let mut slot = v2.session.lock().await;
        *slot = Some(SessionStateV2::Active(UploadSessionV2 {
            session_id: session_id.clone(),
            sender_ip: client_info.ip,
            files,
            chunk_engine: chunk_engine.clone(),
            chunk_files: HashMap::new(),
        }));
    }
    pending_guard.disarm();

    tracing::info!("Upload session created: {session_id}");

    Ok(JsonResponse {
        status: StatusCode::OK,
        body: PrepareUploadResponseDtoV2 {
            session_id,
            files: tokens,
            chunk_engine,
        },
    }
    .into_response())
}

pub(crate) async fn upload(
    req: Request<Incoming>,
    state: AppState,
    client_info: RequestClientInfo,
) -> Result<Response<BoxedBody>, AppError> {
    // Every decision taken before the first body byte is made in one block,
    // so each early answer funnels through the same drain below: a response
    // written over an unread body would otherwise race a connection reset.
    let prepare = async {
        let v2 = require_v2(&state)?;
        let query = parse_query(req.uri().query());

        let (Some(session_id), Some(file_id), Some(token)) = (
            query.get("sessionId"),
            query.get("fileId"),
            query.get("token"),
        ) else {
            return Err(AppError::Message(
                StatusCode::BAD_REQUEST,
                "Missing parameters".to_string(),
            ));
        };

        // Validate the request and mark the file as in progress.
        let file_dto = {
            let mut slot = v2.session.lock().await;
            let Some(SessionStateV2::Active(session)) = slot.as_mut() else {
                return Err(invalid_token_error());
            };
            if session.session_id != *session_id || session.sender_ip != client_info.ip {
                return Err(invalid_token_error());
            }
            let Some(file) = session.files.get_mut(file_id) else {
                return Err(invalid_token_error());
            };
            if file.token != *token || file.status != FileStatusV2::Pending {
                return Err(invalid_token_error());
            }
            file.status = FileStatusV2::InProgress;
            file.attempts = file.attempts.saturating_add(1);
            file.dto.clone()
        };

        Ok((v2, session_id.to_string(), file_id.to_string(), file_dto))
    }
    .await;

    let (v2, session_id, file_id, file_dto) = match prepare {
        Ok(prepared) => prepared,
        Err(err) => return Err(drain_then(req, err).await),
    };

    // Marks the file as failed if this request is aborted mid-transfer.
    let mut upload_guard = UploadGuard::new(v2.clone(), session_id.clone(), file_id.clone());

    let file_size = file_dto.size;
    let expected_sha256 = match v2.verify_checksums {
        true => file_dto.sha256.clone(),
        false => None,
    };
    let timestamps = match &file_dto.metadata {
        Some(metadata) => FileTimestamps {
            modified: metadata.modified_time(),
            accessed: metadata.accessed_time(),
        },
        None => FileTimestamps::default(),
    };
    let (target_tx, target_rx) = oneshot::channel::<FileUploadTarget>();

    let event = ServerEventV2::FileUpload {
        session_id: session_id.clone(),
        file_id: file_id.clone(),
        file: file_dto,
        target_tx,
    };
    if v2.event_tx.send(event).await.is_err() {
        upload_guard.finish(SaveResult::Failed).await;
        return Err(AppError::Status(StatusCode::INTERNAL_SERVER_ERROR));
    }

    let Ok(target) = target_rx.await else {
        upload_guard.finish(SaveResult::Failed).await;
        return Err(AppError::Status(StatusCode::INTERNAL_SERVER_ERROR));
    };

    let result = common::save::save_req_to_target(
        req,
        target,
        file_size,
        expected_sha256.as_deref(),
        timestamps,
    )
    .await;

    upload_guard.finish(result).await;

    match result {
        SaveResult::Success => Ok(Response::new(empty_body())),
        SaveResult::Failed => Err(AppError::Status(StatusCode::INTERNAL_SERVER_ERROR)),
        SaveResult::HashMismatch => Err(AppError::Message(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Checksum mismatch".to_string(),
        )),
    }
}

/// Reads the `sessionId`, `fileId` and `token` query parameters every chunk
/// engine endpoint requires.
fn parse_chunk_query(query: Option<&str>) -> Result<(String, String, String), AppError> {
    let query = parse_query(query);
    match (
        query.get("sessionId"),
        query.get("fileId"),
        query.get("token"),
    ) {
        (Some(session_id), Some(file_id), Some(token)) => Ok((
            session_id.clone(),
            file_id.clone(),
            token.clone(),
        )),
        _ => Err(AppError::Message(
            StatusCode::BAD_REQUEST,
            "Missing parameters".to_string(),
        )),
    }
}

/// Reads and parses a required numeric query parameter.
fn parse_query_param<T>(query: &HashMap<String, String>, key: &str) -> Result<T, AppError>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    let raw = query.get(key).ok_or_else(|| {
        AppError::Message(StatusCode::BAD_REQUEST, format!("Missing parameter: {key}"))
    })?;
    raw.parse::<T>().map_err(|err| {
        AppError::Message(
            StatusCode::BAD_REQUEST,
            format!("Invalid parameter {key}: {err}"),
        )
    })
}

/// Phase 1 result of a manifest exchange: the manifest may be installed once
/// the application has provided a target.
struct ManifestInstall {
    file_dto: FileDto,
    timestamps: FileTimestamps,
    /// `true` when receive state for this file already exists and will be
    /// replaced (the manifest differs from the one in progress).
    replacing: bool,
}

/// `POST /api/flash_share/v2/upload/manifest` — starts (or resumes within
/// the session) a chunked transfer of one prepared file.
///
/// Authorization and manifest validation happen before any application
/// event: an invalid manifest is answered with `accepted = false` so the
/// sender can fall back to the classic whole-file upload, while an invalid
/// token/session fails exactly like the classic upload does.
pub(crate) async fn upload_manifest(
    req: Request<Incoming>,
    state: AppState,
    client_info: RequestClientInfo,
) -> Result<Response<BoxedBody>, AppError> {
    let v2 = match require_v2(&state) {
        Ok(v2) => v2,
        Err(err) => return Err(drain_then(req, err).await),
    };
    // A query rejection answers before the manifest body is read, so the
    // body is drained first (see `drain_then`).
    let parsed = parse_chunk_query(req.uri().query());
    let (session_id, file_id, token) = match parsed {
        Ok(parts) => parts,
        Err(err) => return Err(drain_then(req, err).await),
    };
    let request: ManifestRequestDtoV2 = req.into_body().collect_to_json().await?;
    let manifest = request.manifest;

    // Phase 1: authorize, validate against the session, and recognize a
    // re-manifest of the transfer already in progress.
    let install = {
        let mut slot = v2.session.lock().await;
        let Some(SessionStateV2::Active(session)) = slot.as_mut() else {
            return Err(invalid_token_error());
        };
        if session.session_id != session_id || session.sender_ip != client_info.ip {
            return Err(invalid_token_error());
        }
        let negotiated_chunk_size = session
            .chunk_engine
            .as_ref()
            .ok_or_else(|| {
                AppError::Message(
                    StatusCode::CONFLICT,
                    "Session did not negotiate the chunk engine".to_string(),
                )
            })?
            .chunk_size;
        let Some(file) = session.files.get_mut(&file_id) else {
            return Err(invalid_token_error());
        };
        if file.token != token {
            return Err(invalid_token_error());
        }

        if let Err(reason) =
            validate_manifest_for_file(&manifest, &file.dto, &session_id, negotiated_chunk_size)
        {
            tracing::info!("Rejecting chunk manifest for file {file_id}: {reason}");
            return Ok(manifest_rejected(reason));
        }

        match file.status {
            FileStatusV2::Pending => {}
            FileStatusV2::InProgress => {
                // Receive state exists only for chunked transfers, so its
                // absence means a classic whole-file upload is in flight,
                // which a manifest must not hijack.
                if !session.chunk_files.contains_key(&file_id) {
                    return Err(invalid_token_error());
                }
            }
            FileStatusV2::Finished | FileStatusV2::Failed => {
                return Err(invalid_token_error());
            }
        }

        // Idempotent re-manifest: the very same manifest keeps the verified
        // progress and tells the sender which chunks it may skip.
        if let Some(existing) = session.chunk_files.get(&file_id) {
            if existing.manifest == manifest {
                let resume = ResumeStateDtoV2 {
                    verified: existing.verified_indexes(),
                    total_chunks: manifest.chunk_count,
                };
                return Ok(manifest_accepted(Some(resume)));
            }
        }

        let timestamps = match &file.dto.metadata {
            Some(metadata) => FileTimestamps {
                modified: metadata.modified_time(),
                accessed: metadata.accessed_time(),
            },
            None => FileTimestamps::default(),
        };
        ManifestInstall {
            file_dto: file.dto.clone(),
            timestamps,
            replacing: session.chunk_files.contains_key(&file_id),
        }
    };

    // Phase 2: ask the application where this file goes — the same
    // `FileUpload` event the classic upload uses. A stream target makes us
    // reject the manifest; the sender then falls back to whole-file upload.
    let (target_tx, target_rx) = oneshot::channel::<FileUploadTarget>();
    if v2
        .event_tx
        .send(ServerEventV2::FileUpload {
            session_id: session_id.clone(),
            file_id: file_id.clone(),
            file: install.file_dto,
            target_tx,
        })
        .await
        .is_err()
    {
        return Err(AppError::Status(StatusCode::INTERNAL_SERVER_ERROR));
    }
    let Ok(target) = target_rx.await else {
        return Err(AppError::Status(StatusCode::INTERNAL_SERVER_ERROR));
    };

    let entry = match ChunkReceiveV2::start(
        target,
        manifest,
        install.timestamps,
        v2.resume.as_ref(),
    )
    .await
    {
        Ok(entry) => entry,
        Err(reason) => {
            tracing::info!("Chunked receive unavailable for file {file_id}: {reason}");
            // If this attempt replaced a transfer that was already in
            // progress, free it so the sender's whole-file fallback (which
            // requires a pending file) can still run.
            if install.replacing {
                let mut slot = v2.session.lock().await;
                if let Some(SessionStateV2::Active(session)) = slot.as_mut() {
                    if session.session_id == session_id {
                        session.chunk_files.remove(&file_id);
                        if let Some(file) = session.files.get_mut(&file_id) {
                            if file.status == FileStatusV2::InProgress {
                                file.status = FileStatusV2::Pending;
                            }
                        }
                    }
                }
            }
            return Ok(manifest_rejected(reason));
        }
    };

    // Phase 3: install the receive state and count this attempt.
    let (resume, persist) = {
        let mut slot = v2.session.lock().await;
        let Some(SessionStateV2::Active(session)) = slot.as_mut() else {
            // The session ended while the target was being resolved; the
            // dropped entry removes any temp file it created.
            return Err(invalid_token_error());
        };
        if session.session_id != session_id || session.sender_ip != client_info.ip {
            return Err(invalid_token_error());
        }
        let Some(file) = session.files.get_mut(&file_id) else {
            return Err(invalid_token_error());
        };
        if file.token != token
            || matches!(file.status, FileStatusV2::Finished | FileStatusV2::Failed)
        {
            return Err(invalid_token_error());
        }
        file.attempts = file.attempts.saturating_add(1);
        file.status = FileStatusV2::InProgress;
        // A receive restored from the resume store (Stage 6) carries
        // verified chunks; report them so the sender skips them. A fresh
        // receive has none and answers exactly like before.
        let resume = (entry.verified_count > 0).then(|| ResumeStateDtoV2 {
            verified: entry.verified_indexes(),
            total_chunks: entry.manifest.chunk_count,
        });
        let persist = match (&v2.resume, &entry.temp_path) {
            (Some(store), Some(temp_path)) => Some((
                store.clone(),
                entry.manifest.clone(),
                entry.verified.clone(),
                temp_path.clone(),
            )),
            _ => None,
        };
        session.chunk_files.insert(file_id.clone(), entry);
        (resume, persist)
    };

    // Persist the accepted state (best-effort): a failed write degrades
    // resume, never the transfer.
    if let Some((store, manifest, verified, temp_path)) = persist {
        store.upsert(&manifest, &verified, &temp_path).await;
    }

    Ok(manifest_accepted(resume))
}

/// What [`upload_chunk`]'s pre-body phase decided about a chunk slot.
enum ChunkClaim {
    /// The chunk is free: its body may be streamed into the file.
    Claimed {
        index: u32,
        descriptor: ChunkDescriptor,
        writer_tx: mpsc::Sender<WriterCommand>,
    },
    /// The chunk is already verified — answer idempotently without reading
    /// the body (which still has to be drained before the response).
    Duplicate(Response<BoxedBody>),
}

/// Authorizes a chunk upload and claims its slot before any body byte is
/// read: an index is either free, already verified (duplicate), or currently
/// being received.
///
/// Runs without touching the request, so the caller can drain the body
/// *after* the session lock is released — a rejected request never stalls
/// the other workers.
async fn claim_chunk(
    v2: &Arc<V2State>,
    client_info: &RequestClientInfo,
    query: &HashMap<String, String>,
    session_id: &str,
    file_id: &str,
    token: &str,
) -> Result<ChunkClaim, AppError> {
    let index = parse_query_param::<u32>(query, "index")?;
    let offset = parse_query_param::<u64>(query, "offset")?;
    let length = parse_query_param::<u64>(query, "length")?;

    let mut slot = v2.session.lock().await;
    let Some(SessionStateV2::Active(session)) = slot.as_mut() else {
        return Err(invalid_token_error());
    };
    if session.session_id != session_id || session.sender_ip != client_info.ip {
        return Err(invalid_token_error());
    }
    let Some(file) = session.files.get_mut(file_id) else {
        return Err(invalid_token_error());
    };
    if file.token != token || file.status != FileStatusV2::InProgress {
        return Err(invalid_token_error());
    }
    let Some(entry) = session.chunk_files.get_mut(file_id) else {
        return Err(invalid_token_error());
    };

    validate_chunk_request(&entry.manifest, index, offset, length)
        .map_err(|reason| AppError::Message(StatusCode::BAD_REQUEST, reason))?;

    if entry.verified[index as usize] {
        return Ok(ChunkClaim::Duplicate(chunk_ack_response(
            entry,
            index,
            ChunkAckStatusV2::Duplicate,
        )));
    }
    if entry.in_flight[index as usize] {
        return Err(AppError::Message(
            StatusCode::CONFLICT,
            format!("Chunk {index} is already being received"),
        ));
    }
    entry.in_flight[index as usize] = true;
    Ok(ChunkClaim::Claimed {
        index,
        descriptor: entry
            .manifest
            .chunk(index)
            .expect("index validated against the manifest")
            .clone(),
        writer_tx: entry.writer_tx.clone(),
    })
}

/// `POST /api/flash_share/v2/upload/chunk` — streams one chunk of the body
/// into the file at its manifest offset.
///
/// The index/offset/length triple is validated against the accepted manifest
/// before any body byte is read; the body's BLAKE3 hash decides whether the
/// chunk counts as verified. Duplicates of an already verified chunk are
/// acknowledged idempotently, so sender-side retries are always safe.
pub(crate) async fn upload_chunk(
    req: Request<Incoming>,
    state: AppState,
    client_info: RequestClientInfo,
) -> Result<Response<BoxedBody>, AppError> {
    let v2 = match require_v2(&state) {
        Ok(v2) => v2,
        Err(err) => return Err(drain_then(req, err).await),
    };
    let query = parse_query(req.uri().query());

    // A query rejection answers before the body is read, so it is drained
    // first (see `drain_then`).
    let parsed = parse_chunk_query(req.uri().query());
    let (session_id, file_id, token) = match parsed {
        Ok(parts) => parts,
        Err(err) => return Err(drain_then(req, err).await),
    };

    let claim = claim_chunk(&v2, &client_info, &query, &session_id, &file_id, &token).await;
    let (index, descriptor, writer_tx) = match claim {
        Ok(ChunkClaim::Claimed {
            index,
            descriptor,
            writer_tx,
        }) => (index, descriptor, writer_tx),
        Ok(ChunkClaim::Duplicate(response)) => {
            // Idempotent answer decided from the claim alone: the body still
            // has to be consumed before the response goes out.
            return Ok(drain_then(req, response).await);
        }
        Err(err) => return Err(drain_then(req, err).await),
    };

    // Releases the claim if this request is cancelled mid-body, so the
    // sender's retry is never stuck behind a phantom in-flight chunk.
    let mut guard = ChunkGuard::new(v2.clone(), session_id.clone(), file_id.clone(), index);

    let outcome = stream_chunk_body(req.into_body(), &descriptor, &writer_tx).await;

    let mut slot = v2.session.lock().await;
    let Some(SessionStateV2::Active(session)) = slot.as_mut() else {
        // The session ended while the body was in flight; the claim died
        // with the entry it was made on.
        return Err(invalid_token_error());
    };
    if session.session_id != session_id {
        return Err(invalid_token_error());
    }
    // From here the claim is resolved manually on every path.
    guard.disarm();

    let Some(entry) = session.chunk_files.get_mut(&file_id) else {
        return Err(invalid_token_error());
    };
    // The manifest may have been replaced while this body was in flight:
    // bytes verified against the old layout must not mark the new attempt.
    let still_current = entry
        .manifest
        .chunk(index)
        .is_some_and(|current| current == &descriptor);
    if !still_current {
        return Err(invalid_token_error());
    }
    entry.in_flight[index as usize] = false;

    match outcome {
        ChunkBodyOutcome::Verified => {
            let newly_verified = if !entry.verified[index as usize] {
                entry.verified[index as usize] = true;
                entry.verified_count += 1;
                entry.verified_bytes += descriptor.length;
                Some(entry.manifest.clone())
            } else {
                None
            };
            entry.send_progress();
            let response = chunk_ack_response(entry, index, ChunkAckStatusV2::Verified);
            // Stage 6: persist the verified bit outside the session lock —
            // the bitmap must survive a crash, but a blocking write must
            // not stall the other chunk workers.
            drop(slot);
            if let (Some(store), Some(manifest)) = (&v2.resume, newly_verified) {
                store.mark_verified(&manifest, index).await;
            }
            Ok(response)
        }
        ChunkBodyOutcome::Corrupt(reason) => {
            tracing::warn!("Discarding corrupt chunk {index} of file {file_id}: {reason}");
            Err(AppError::Message(
                StatusCode::UNPROCESSABLE_ENTITY,
                reason,
            ))
        }
        ChunkBodyOutcome::Invalid(reason) => {
            Err(AppError::Message(StatusCode::BAD_REQUEST, reason))
        }
        ChunkBodyOutcome::Failed(reason) => {
            tracing::warn!("Receiving chunk {index} of file {file_id} failed: {reason}");
            Err(AppError::Status(StatusCode::INTERNAL_SERVER_ERROR))
        }
    }
}

/// `POST /api/flash_share/v2/upload/complete` — runs the final verification
/// gate and publishes the reconstructed file.
///
/// Refuses with 409 while any chunk is unverified; otherwise the writer
/// re-reads the complete file and compares it against the manifest's
/// `file_checksum`. Only a matching hash publishes the file (atomic rename
/// for path targets) and answers the application with success — a transfer
/// is never reported complete before that check passes.
pub(crate) async fn upload_complete(
    req: Request<Incoming>,
    state: AppState,
    client_info: RequestClientInfo,
) -> Result<Response<BoxedBody>, AppError> {
    let v2 = match require_v2(&state) {
        Ok(v2) => v2,
        Err(err) => return Err(drain_then(req, err).await),
    };
    let parsed = parse_chunk_query(req.uri().query());
    let (session_id, file_id, token) = match parsed {
        Ok(parts) => parts,
        Err(err) => return Err(drain_then(req, err).await),
    };
    // The endpoint carries no body of its own; drain anyway so a request
    // that does send one is fully consumed before the response goes out.
    drain_body(req.into_body(), MAX_CHUNK_SIZE).await;

    // Phase 1: authorize and make sure every chunk is verified.
    let writer_tx = {
        let mut slot = v2.session.lock().await;
        let Some(SessionStateV2::Active(session)) = slot.as_mut() else {
            return Err(invalid_token_error());
        };
        if session.session_id != session_id || session.sender_ip != client_info.ip {
            return Err(invalid_token_error());
        }
        let Some(file) = session.files.get(&file_id) else {
            return Err(invalid_token_error());
        };
        if file.token != token || file.status != FileStatusV2::InProgress {
            return Err(invalid_token_error());
        }
        let Some(entry) = session.chunk_files.get(&file_id) else {
            return Err(invalid_token_error());
        };
        if !entry.all_verified() {
            let missing = entry.manifest.chunk_count - entry.verified_count;
            return Err(AppError::Message(
                StatusCode::CONFLICT,
                format!(
                    "{missing} of {} chunks are not verified yet",
                    entry.manifest.chunk_count
                ),
            ));
        }
        entry.writer_tx.clone()
    };

    // Phase 2: flush, re-hash the complete file and publish it. No session
    // lock is held: this reads the whole file.
    let finalize_result = {
        let (done_tx, done_rx) = oneshot::channel();
        if writer_tx
            .send(WriterCommand::Finalize { done: done_tx })
            .await
            .is_err()
        {
            return Err(AppError::Status(StatusCode::INTERNAL_SERVER_ERROR));
        }
        done_rx.await.unwrap_or_else(|_| {
            Err(FinalizeFailure::Io(
                "The file writer task stopped unexpectedly".to_string(),
            ))
        })
    };

    // Phase 3: report the outcome to the application and to the session.
    // Removing the receive state and finalizing the status happen under one
    // lock so a concurrent second `complete` cannot observe a half state.
    let mut result_tx = None;
    let mut removed_manifest = None;
    {
        let mut slot = v2.session.lock().await;
        if let Some(SessionStateV2::Active(session)) = slot.as_mut() {
            if session.session_id == session_id {
                if let Some(mut entry) = session.chunk_files.remove(&file_id) {
                    result_tx = entry.take_result_tx();
                    removed_manifest = Some(entry.manifest.clone());
                }
            }
        }
    }

    // The receive state is gone on every outcome (published, or reset for
    // a retry), so its resume row goes with it (Stage 6).
    if let (Some(store), Some(manifest)) = (&v2.resume, removed_manifest) {
        store.remove(&manifest).await;
    }

    match finalize_result {
        Ok(()) => {
            if let Some(result_tx) = result_tx {
                let _ = result_tx.send(Ok(()));
            }
            finalize_file(&v2, &session_id, &file_id, SaveResult::Success).await;
            Ok(JsonResponse {
                status: StatusCode::OK,
                body: CompleteResponseDtoV2 {
                    verified: true,
                    reason: None,
                },
            }
            .into_response())
        }
        Err(FinalizeFailure::Checksum(reason)) => {
            tracing::warn!("Final verification failed for file {file_id}: {reason}");
            if let Some(result_tx) = result_tx {
                let _ = result_tx.send(Err(reason.clone()));
            }
            // The receive state is already gone, so a retry (while
            // `MAX_UPLOAD_ATTEMPTS` allows it) starts from a fresh manifest.
            finalize_file(&v2, &session_id, &file_id, SaveResult::HashMismatch).await;
            Ok(JsonResponse {
                status: StatusCode::UNPROCESSABLE_ENTITY,
                body: CompleteResponseDtoV2 {
                    verified: false,
                    reason: Some(reason),
                },
            }
            .into_response())
        }
        Err(FinalizeFailure::Io(reason)) => {
            tracing::warn!("Finalizing file {file_id} failed: {reason}");
            if let Some(result_tx) = result_tx {
                let _ = result_tx.send(Err(reason.clone()));
            }
            finalize_file(&v2, &session_id, &file_id, SaveResult::Failed).await;
            Ok(JsonResponse {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                body: CompleteResponseDtoV2 {
                    verified: false,
                    reason: Some(reason),
                },
            }
            .into_response())
        }
    }
}

fn manifest_accepted(resume: Option<ResumeStateDtoV2>) -> Response<BoxedBody> {
    JsonResponse {
        status: StatusCode::OK,
        body: ManifestResponseDtoV2 {
            accepted: true,
            reason: None,
            resume,
        },
    }
    .into_response()
}

fn manifest_rejected(reason: String) -> Response<BoxedBody> {
    JsonResponse {
        status: StatusCode::OK,
        body: ManifestResponseDtoV2 {
            accepted: false,
            reason: Some(reason),
            resume: None,
        },
    }
    .into_response()
}

fn chunk_ack_response(
    entry: &ChunkReceiveV2,
    index: u32,
    status: ChunkAckStatusV2,
) -> Response<BoxedBody> {
    JsonResponse {
        status: StatusCode::OK,
        body: ChunkAckDtoV2 {
            index,
            status,
            verified_chunks: entry.verified_count,
            total_chunks: entry.manifest.chunk_count,
            all_verified: entry.all_verified(),
        },
    }
    .into_response()
}

/// Releases the in-flight claim of a chunk when its request is cancelled
/// (e.g. the sender disconnects mid-body), so a retry can claim it again.
struct ChunkGuard {
    v2: Arc<V2State>,
    session_id: String,
    file_id: String,
    index: u32,
    armed: bool,
}

impl ChunkGuard {
    fn new(v2: Arc<V2State>, session_id: String, file_id: String, index: u32) -> Self {
        Self {
            v2,
            session_id,
            file_id,
            index,
            armed: true,
        }
    }

    /// Disarms the guard once the request itself resolved the claim.
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ChunkGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let v2 = self.v2.clone();
        let session_id = std::mem::take(&mut self.session_id);
        let file_id = std::mem::take(&mut self.file_id);
        let index = self.index;
        tokio::spawn(async move {
            let mut slot = v2.session.lock().await;
            if let Some(SessionStateV2::Active(session)) = slot.as_mut() {
                if session.session_id == session_id {
                    if let Some(entry) = session.chunk_files.get_mut(&file_id) {
                        if (index as usize) < entry.in_flight.len() {
                            entry.in_flight[index as usize] = false;
                        }
                    }
                }
            }
        });
    }
}

pub(crate) async fn cancel(
    req: Request<Incoming>,
    state: AppState,
    client_info: RequestClientInfo,
) -> Result<Response<BoxedBody>, AppError> {
    let v2 = require_v2(&state)?;
    let query = parse_query(req.uri().query());
    let session_id = query.get("sessionId");

    // A pending prepare-upload request: the sender does not know the session
    // ID yet (it is part of the response), so a cancel from the pending
    // sender's address is accepted without one.
    let pending_cancelled = {
        let slot = v2.session.lock().await;
        match slot.as_ref() {
            Some(SessionStateV2::Pending(pending))
                if pending.sender_ip == client_info.ip
                    && session_id.is_none_or(|id| *id == pending.session_id) =>
            {
                tracing::info!(
                    "Pending upload session cancelled by sender: {}",
                    pending.session_id
                );
                // The waiting prepare-upload handler frees the slot and
                // notifies the application.
                pending.cancel.cancel();
                true
            }
            _ => false,
        }
    };

    if pending_cancelled {
        return Ok(Response::new(empty_body()));
    }

    if let Some(session_id) = session_id {
        let cancelled = {
            let mut slot = v2.session.lock().await;
            match slot.as_ref() {
                Some(SessionStateV2::Active(session))
                    if session.session_id == *session_id && session.sender_ip == client_info.ip =>
                {
                    *slot = None;
                    true
                }
                _ => false,
            }
        };

        if cancelled {
            tracing::info!("Upload session cancelled by sender: {session_id}");
            let _ = v2
                .event_tx
                .send(ServerEventV2::SessionEnd {
                    session_id: session_id.clone(),
                    reason: SessionEndReasonV2::Cancelled,
                })
                .await;
        } else {
            // Not one of our upload sessions: the remote device may be
            // cancelling a transfer this application is sending to it.
            let _ = v2
                .event_tx
                .send(ServerEventV2::CancelReceived {
                    ip: client_info.ip,
                    session_id: session_id.clone(),
                })
                .await;
        }
    }

    Ok(Response::new(empty_body()))
}

fn require_v2(state: &AppState) -> Result<Arc<V2State>, AppError> {
    state
        .v2
        .clone()
        .ok_or(AppError::Status(StatusCode::NOT_FOUND))
}

/// Decides whether a chunk engine offer is accepted for this session.
///
/// Returns `None` — "whole-file upload for this session" — when the peer did
/// not offer chunking, speaks another engine version, or proposes a chunk
/// size outside [`MIN_CHUNK_SIZE`..=[`MAX_CHUNK_SIZE`]. Falling back is
/// always safe: both sides keep the classic path, so an unsupported or
/// hostile peer can never break the transfer it already understands.
fn negotiate_chunk_engine(
    offer: Option<&ChunkEngineOfferDtoV2>,
) -> Option<ChunkEngineAcceptDtoV2> {
    let offer = offer?;
    if offer.version != CHUNK_ENGINE_VERSION {
        tracing::info!(
            "Rejecting chunk engine offer: unsupported version {}",
            offer.version
        );
        return None;
    }
    if !(MIN_CHUNK_SIZE..=MAX_CHUNK_SIZE).contains(&offer.chunk_size) {
        tracing::info!(
            "Rejecting chunk engine offer: chunk size {} outside {MIN_CHUNK_SIZE}..={MAX_CHUNK_SIZE}",
            offer.chunk_size
        );
        return None;
    }
    Some(ChunkEngineAcceptDtoV2 {
        version: offer.version,
        chunk_size: offer.chunk_size,
    })
}

fn invalid_token_error() -> AppError {
    AppError::Message(
        StatusCode::FORBIDDEN,
        "Invalid token or IP address".to_string(),
    )
}

/// Frees a claimed `Pending` session slot unless a session was created.
///
/// The cleanup also runs on drop so the slot is not leaked
/// when the request future is cancelled (e.g. the sender disconnected
/// while the application was still deciding).
struct PendingSessionGuard {
    v2: Arc<V2State>,
    session_id: String,
    armed: bool,
}

impl PendingSessionGuard {
    fn new(v2: Arc<V2State>, session_id: String) -> Self {
        Self {
            v2,
            session_id,
            armed: true,
        }
    }

    /// Disarms the guard after the pending slot was replaced by an active session.
    fn disarm(&mut self) {
        self.armed = false;
    }

    /// Frees the pending slot immediately.
    async fn clear(&mut self) {
        self.armed = false;
        clear_pending_session(&self.v2).await;
    }
}

impl Drop for PendingSessionGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let v2 = self.v2.clone();
        let session_id = std::mem::take(&mut self.session_id);
        tokio::spawn(async move {
            clear_pending_session(&v2).await;
            // The application may still be waiting for a decision; tell it
            // that answering is pointless now.
            let _ = v2
                .event_tx
                .send(ServerEventV2::PrepareUploadAborted { session_id })
                .await;
        });
    }
}

async fn clear_pending_session(v2: &V2State) {
    let mut slot = v2.session.lock().await;
    if matches!(*slot, Some(SessionStateV2::Pending(_))) {
        *slot = None;
    }
}

/// Sets the final status of a file after an upload attempt.
///
/// The cleanup also runs on drop (as a failure) so the file is not stuck
/// in progress when the request future is cancelled mid-transfer.
struct UploadGuard {
    v2: Arc<V2State>,
    session_id: String,
    file_id: String,
    armed: bool,
}

impl UploadGuard {
    fn new(v2: Arc<V2State>, session_id: String, file_id: String) -> Self {
        Self {
            v2,
            session_id,
            file_id,
            armed: true,
        }
    }

    async fn finish(&mut self, result: SaveResult) {
        self.armed = false;
        finalize_file(&self.v2, &self.session_id, &self.file_id, result).await;
    }
}

impl Drop for UploadGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let v2 = self.v2.clone();
        let session_id = std::mem::take(&mut self.session_id);
        let file_id = std::mem::take(&mut self.file_id);
        tokio::spawn(async move {
            finalize_file(&v2, &session_id, &file_id, SaveResult::Failed).await;
        });
    }
}

/// How often an upload of the same file may be started, i.e. how often a
/// sender may retry a file after a checksum mismatch.
/// Senders must not retry more often than this (see the upload isolate).
const MAX_UPLOAD_ATTEMPTS: u8 = 3;

/// Sets the final status of a file and ends the session once all files are done.
///
/// A checksum mismatch resets the file to [FileStatusV2::Pending] (as long as
/// [MAX_UPLOAD_ATTEMPTS] is not exhausted) so the sender can retry the upload
/// with the same token; the session stays active in that case.
async fn finalize_file(v2: &V2State, session_id: &str, file_id: &str, result: SaveResult) {
    let session_ended = {
        let mut slot = v2.session.lock().await;
        let Some(SessionStateV2::Active(session)) = slot.as_mut() else {
            return;
        };
        if session.session_id != session_id {
            return;
        }
        if let Some(file) = session.files.get_mut(file_id) {
            if file.status == FileStatusV2::InProgress {
                file.status = match result {
                    SaveResult::Success => FileStatusV2::Finished,
                    SaveResult::HashMismatch if file.attempts < MAX_UPLOAD_ATTEMPTS => {
                        FileStatusV2::Pending
                    }
                    SaveResult::Failed | SaveResult::HashMismatch => FileStatusV2::Failed,
                };
            }
        }
        match session.is_complete() {
            true => {
                *slot = None;
                true
            }
            false => false,
        }
    };

    if session_ended {
        tracing::info!("Upload session finished: {session_id}");
        let _ = v2
            .event_tx
            .send(ServerEventV2::SessionEnd {
                session_id: session_id.to_string(),
                reason: SessionEndReasonV2::Finished,
            })
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk::{MAX_CHUNK_SIZE, MIN_CHUNK_SIZE};

    fn offer(version: u32, chunk_size: u64) -> ChunkEngineOfferDtoV2 {
        ChunkEngineOfferDtoV2 {
            version,
            chunk_size,
        }
    }

    #[test]
    fn no_offer_falls_back_to_whole_file() {
        assert_eq!(negotiate_chunk_engine(None), None);
    }

    #[test]
    fn valid_offer_is_accepted_and_echoed() {
        for chunk_size in [MIN_CHUNK_SIZE, 4 * 1024 * 1024, 8 * 1024 * 1024, MAX_CHUNK_SIZE] {
            let accepted =
                negotiate_chunk_engine(Some(&offer(CHUNK_ENGINE_VERSION, chunk_size))).unwrap();
            assert_eq!(accepted.version, CHUNK_ENGINE_VERSION);
            assert_eq!(accepted.chunk_size, chunk_size);
        }
    }

    #[test]
    fn unsupported_engine_version_falls_back() {
        assert_eq!(
            negotiate_chunk_engine(Some(&offer(CHUNK_ENGINE_VERSION + 1, 4 * 1024 * 1024))),
            None
        );
        assert_eq!(negotiate_chunk_engine(Some(&offer(0, 4 * 1024 * 1024))), None);
        assert_eq!(
            negotiate_chunk_engine(Some(&offer(u32::MAX, 4 * 1024 * 1024))),
            None
        );
    }

    #[test]
    fn out_of_range_chunk_size_falls_back() {
        for chunk_size in [0, MIN_CHUNK_SIZE - 1, MAX_CHUNK_SIZE + 1, u64::MAX] {
            assert_eq!(
                negotiate_chunk_engine(Some(&offer(CHUNK_ENGINE_VERSION, chunk_size))),
                None,
                "chunk size {chunk_size} must be rejected"
            );
        }
    }

    #[test]
    fn prepare_response_carries_accept_only_when_negotiated() {
        let with_engine = PrepareUploadResponseDtoV2 {
            session_id: "s".into(),
            files: HashMap::new(),
            chunk_engine: Some(ChunkEngineAcceptDtoV2 {
                version: CHUNK_ENGINE_VERSION,
                chunk_size: 4 * 1024 * 1024,
            }),
        };
        let json = serde_json::to_string(&with_engine).unwrap();
        assert!(json.contains(r#""chunkEngine":{"version":1,"chunkSize":4194304}"#));

        let without_engine = PrepareUploadResponseDtoV2 {
            session_id: "s".into(),
            files: HashMap::new(),
            chunk_engine: None,
        };
        let json = serde_json::to_string(&without_engine).unwrap();
        assert!(
            !json.contains("chunkEngine"),
            "peers predating chunking must see an unchanged response body"
        );
        // And that unchanged body still parses for this build.
        let back: PrepareUploadResponseDtoV2 = serde_json::from_str(&json).unwrap();
        assert!(back.chunk_engine.is_none());
    }
}
