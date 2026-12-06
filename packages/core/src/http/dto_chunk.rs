//! DTOs of the chunked transfer protocol ("chunk engine", version 1).
//!
//! These types are the wire contract described in `docs/TRANSFER_PROTOCOL.md`.
//! They are deliberately separate from [`crate::http::dto_v2`]: the v2 DTOs
//! stay byte-compatible with peers that predate chunking, and every new field
//! is optional so old and new peers can talk in both directions.
//!
//! Flow (sender → receiver):
//!
//! 1. `prepare-upload` carries an optional [`ChunkEngineOfferDtoV2`]; the
//!    answer carries an optional [`ChunkEngineAcceptDtoV2`]. No acceptance →
//!    both sides keep the classic whole-file upload.
//! 2. `upload/manifest` sends the [`ChunkManifest`](crate::chunk::ChunkManifest);
//!    the answer accepts or rejects it and returns the receiver's resume state.
//! 3. `upload/chunk` streams one chunk; the answer is a [`ChunkAckDtoV2`].
//! 4. `upload/complete` asks the receiver to verify and finalize the file.

use crate::chunk::ChunkManifest;
use serde::{Deserialize, Serialize};

/// Chunk engine version this build speaks.
///
/// Kept separate from `PROTOCOL_VERSION_V2` (the v2 HTTP surface) so the
/// engine can evolve without renumbering every v2 endpoint.
pub const CHUNK_ENGINE_VERSION: u32 = 1;

/// Sender's offer to use chunked transfer, sent with prepare-upload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChunkEngineOfferDtoV2 {
    /// Chunk engine version the sender supports.
    pub version: u32,
    /// Chunk size the sender wants to use, in bytes.
    pub chunk_size: u64,
}

/// Receiver's acceptance of a chunk engine offer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChunkEngineAcceptDtoV2 {
    /// Accepted chunk engine version (echoed from the offer).
    pub version: u32,
    /// Accepted chunk size in bytes (echoed from the offer after validation).
    pub chunk_size: u64,
}

/// Body of `POST /api/flash_share/v2/upload/manifest`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestRequestDtoV2 {
    /// The sender's manifest for one accepted file.
    pub manifest: ChunkManifest,
}

/// Answer to a manifest exchange.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestResponseDtoV2 {
    /// `true` when the receiver will accept chunks for this file.
    pub accepted: bool,
    /// Human-readable rejection reason ([`Self::accepted`] is `false`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The receiver's existing verified chunks for this transfer, so a
    /// resumed sender can skip them. `None` for a fresh transfer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<ResumeStateDtoV2>,
}

/// The receiver's persisted progress for a transfer being resumed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResumeStateDtoV2 {
    /// Chunk indexes already received **and** verified by the receiver.
    /// The sender marks them verified and never sends them again.
    pub verified: Vec<u32>,
    /// Total chunk count of the receiver's stored manifest.
    pub total_chunks: u32,
}

/// Outcome of a single chunk upload, as reported by the receiver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ChunkAckStatusV2 {
    /// First receipt: written and checksum-verified.
    Verified,
    /// The receiver already had this chunk verified; the request was an
    /// idempotent no-op (duplicate protection).
    Duplicate,
}

/// Answer to `POST /api/flash_share/v2/upload/chunk`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChunkAckDtoV2 {
    /// The acknowledged chunk index.
    pub index: u32,
    /// Whether this was a first receipt or a duplicate.
    pub status: ChunkAckStatusV2,
    /// Running count of verified chunks on the receiver.
    pub verified_chunks: u32,
    /// Total chunk count of the manifest.
    pub total_chunks: u32,
    /// `true` when every chunk of the file is verified on the receiver.
    pub all_verified: bool,
}

/// Answer to `POST /api/flash_share/v2/upload/complete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompleteResponseDtoV2 {
    /// `true` only after the whole reconstructed file re-hashed to the
    /// manifest's `file_checksum` and the file was finalized.
    pub verified: bool,
    /// Failure reason when [`Self::verified`] is `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk::{FileIdentity, MIN_CHUNK_SIZE};

    fn manifest() -> ChunkManifest {
        ChunkManifest::build_from_reader(
            &mut std::io::Cursor::new(&b"hello world"[..]),
            FileIdentity {
                transfer_id: "t1".into(),
                session_id: "s1".into(),
                file_id: "f1".into(),
                file_name: "a.txt".into(),
            },
            11,
            MIN_CHUNK_SIZE,
        )
        .unwrap()
    }

    #[test]
    fn offer_roundtrips_in_camel_case() {
        let offer = ChunkEngineOfferDtoV2 {
            version: CHUNK_ENGINE_VERSION,
            chunk_size: 4 * 1024 * 1024,
        };
        let json = serde_json::to_string(&offer).unwrap();
        assert_eq!(
            json,
            r#"{"version":1,"chunkSize":4194304}"#,
            "wire format must stay camelCase"
        );
        let back: ChunkEngineOfferDtoV2 = serde_json::from_str(&json).unwrap();
        assert_eq!(back, offer);
    }

    #[test]
    fn prepare_without_chunk_engine_parses_for_old_peers() {
        // A prepare-upload body from a peer that predates chunking: the
        // optional field must default to `None` instead of failing.
        let json = r#"{"info":{"alias":"a","version":"2.2","fingerprint":"f","port":1,"protocol":"http"},"files":{}}"#;
        let request: crate::http::dto_v2::PrepareUploadRequestDtoV2 =
            serde_json::from_str(json).unwrap();
        assert!(request.chunk_engine.is_none());
    }

    #[test]
    fn manifest_request_and_response_roundtrip() {
        let request = ManifestRequestDtoV2 {
            manifest: manifest(),
        };
        let json = serde_json::to_string(&request).unwrap();
        let back: ManifestRequestDtoV2 = serde_json::from_str(&json).unwrap();
        assert_eq!(back, request);

        for response in [
            ManifestResponseDtoV2 {
                accepted: true,
                reason: None,
                resume: None,
            },
            ManifestResponseDtoV2 {
                accepted: false,
                reason: Some("unsupported manifest version".into()),
                resume: None,
            },
            ManifestResponseDtoV2 {
                accepted: true,
                reason: None,
                resume: Some(ResumeStateDtoV2 {
                    verified: vec![0, 1, 5],
                    total_chunks: 8,
                }),
            },
        ] {
            let json = serde_json::to_string(&response).unwrap();
            let back: ManifestResponseDtoV2 = serde_json::from_str(&json).unwrap();
            assert_eq!(back, response);
        }
        // Optional fields stay absent when empty, keeping old parsers happy.
        let json = serde_json::to_string(&ManifestResponseDtoV2 {
            accepted: true,
            reason: None,
            resume: None,
        })
        .unwrap();
        assert!(!json.contains("reason"));
        assert!(!json.contains("resume"));
    }

    #[test]
    fn chunk_ack_status_uses_lowercase_wire_strings() {
        let ack = ChunkAckDtoV2 {
            index: 3,
            status: ChunkAckStatusV2::Duplicate,
            verified_chunks: 4,
            total_chunks: 10,
            all_verified: false,
        };
        let json = serde_json::to_string(&ack).unwrap();
        assert!(json.contains(r#""status":"duplicate""#));
        assert!(json.contains(r#""allVerified":false"#));
        let back: ChunkAckDtoV2 = serde_json::from_str(&json).unwrap();
        assert_eq!(back, ack);

        let verified: ChunkAckStatusV2 = serde_json::from_str(r#""verified""#).unwrap();
        assert_eq!(verified, ChunkAckStatusV2::Verified);
    }

    #[test]
    fn complete_response_roundtrip() {
        for response in [
            CompleteResponseDtoV2 {
                verified: true,
                reason: None,
            },
            CompleteResponseDtoV2 {
                verified: false,
                reason: Some("whole-file checksum mismatch".into()),
            },
        ] {
            let json = serde_json::to_string(&response).unwrap();
            let back: CompleteResponseDtoV2 = serde_json::from_str(&json).unwrap();
            assert_eq!(back, response);
        }
    }
}
