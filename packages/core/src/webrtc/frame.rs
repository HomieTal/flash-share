//! Message framing for WebRTC data channels (Stage 8).
//!
//! Data channels preserve message boundaries, but the transfer protocol
//! needs more than "some bytes arrived": control JSON, file bytes and the
//! end markers of files/streams must be distinguishable without relying on
//! out-of-band conventions (the previous scheme inferred message ends from
//! `is_string` and a one-byte `"0"` text sentinel, which could not tell a
//! file boundary from a control message).
//!
//! Wire format of one frame — exactly one data channel message:
//!
//! ```text
//! [kind: u8][payload length: u32 big-endian][payload bytes]
//! ```
//!
//! * `Control` pieces carry one JSON control message; a message larger than
//!   [`MAX_PIECE`] is split into several pieces and terminated by
//!   `EndOfControl`, so arbitrarily large payloads (file lists) work.
//! * `Data` pieces carry file bytes, terminated per file by `EndOfFile`.
//! * `EndOfStream` closes the whole session.
//!
//! The decoder is strict: unknown kinds, wrong lengths and interleavings
//! that violate the state machine are errors, so a desync is detected at
//! once instead of corrupting a file.

use bytes::{Bytes, BytesMut};

/// One piece of a control (JSON) message.
pub(crate) const KIND_CONTROL: u8 = 1;
/// One piece of file bytes.
pub(crate) const KIND_DATA: u8 = 2;
/// Ends a control message.
pub(crate) const KIND_END_CONTROL: u8 = 3;
/// Ends the current file's byte stream.
pub(crate) const KIND_END_FILE: u8 = 4;
/// Ends the whole session.
pub(crate) const KIND_END_STREAM: u8 = 5;

/// Largest payload put into a single frame. comfortably below the 64 KiB
/// data channel message limit used by browsers and webrtc-rs.
pub(crate) const MAX_PIECE: usize = 16 * 1024;

/// Size of the frame header (kind + length).
const HEADER_LEN: usize = 5;

/// A decoded frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Frame {
    Control(Bytes),
    Data(Bytes),
    EndOfControl,
    EndOfFile,
    EndOfStream,
}

/// Why a frame could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FrameError {
    /// Fewer bytes than the header or the declared length needs.
    Truncated,
    /// The declared payload length does not match the message.
    LengthMismatch { declared: u32, actual: usize },
    /// The kind byte is not a known frame type.
    UnknownKind(u8),
    /// The frame sequence violates the message state machine (data in the
    /// middle of a control message, stream end while a message is open…).
    Desync(&'static str),
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FrameError::Truncated => write!(f, "truncated frame"),
            FrameError::LengthMismatch { declared, actual } => {
                write!(f, "frame length mismatch: declared {declared}, got {actual}")
            }
            FrameError::UnknownKind(kind) => write!(f, "unknown frame kind {kind}"),
            FrameError::Desync(what) => write!(f, "frame sequence desync: {what}"),
        }
    }
}

impl std::error::Error for FrameError {}

/// Encodes `payload` as one frame (header + payload).
fn encode(kind: u8, payload: &[u8]) -> Bytes {
    debug_assert!(payload.len() <= u32::MAX as usize);
    let mut frame = BytesMut::with_capacity(HEADER_LEN + payload.len());
    frame.extend_from_slice(&kind.to_be_bytes());
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    frame.freeze()
}

/// Decodes exactly one frame from one data channel message.
pub(crate) fn decode(message: &[u8]) -> Result<Frame, FrameError> {
    if message.len() < HEADER_LEN {
        return Err(FrameError::Truncated);
    }
    let kind = message[0];
    let declared = u32::from_be_bytes(message[1..5].try_into().expect("4 bytes"));
    let payload = &message[HEADER_LEN..];
    if payload.len() != declared as usize {
        return Err(FrameError::LengthMismatch {
            declared,
            actual: payload.len(),
        });
    }
    match kind {
        KIND_CONTROL => Ok(Frame::Control(Bytes::copy_from_slice(payload))),
        KIND_DATA => Ok(Frame::Data(Bytes::copy_from_slice(payload))),
        KIND_END_CONTROL => Ok(Frame::EndOfControl),
        KIND_END_FILE => Ok(Frame::EndOfFile),
        KIND_END_STREAM => Ok(Frame::EndOfStream),
        other => Err(FrameError::UnknownKind(other)),
    }
}

/// Splits `payload` into control frames (at most [`MAX_PIECE`] bytes each)
/// followed by `EndOfControl`. An empty payload still produces one piece so
/// empty control messages survive.
pub(crate) fn encode_control(payload: &[u8]) -> Vec<Bytes> {
    let mut frames = Vec::new();
    if payload.is_empty() {
        frames.push(encode(KIND_CONTROL, &[]));
    } else {
        for piece in payload.chunks(MAX_PIECE) {
            frames.push(encode(KIND_CONTROL, piece));
        }
    }
    frames.push(encode(KIND_END_CONTROL, &[]));
    frames
}

/// Encodes one file-data piece (callers chunk at [`MAX_PIECE`]).
pub(crate) fn encode_data(payload: &[u8]) -> Bytes {
    debug_assert!(payload.len() <= MAX_PIECE);
    encode(KIND_DATA, payload)
}

/// The empty marker frames.
pub(crate) fn end_of_file() -> Bytes {
    encode(KIND_END_FILE, &[])
}

pub(crate) fn end_of_stream() -> Bytes {
    encode(KIND_END_STREAM, &[])
}

/// Turns decoded frames into logical messages.
///
/// * consecutive `Control` pieces up to `EndOfControl` → one JSON payload
///   (control messages are small and buffered whole),
/// * `Data` pieces pass through one by one — file bytes are never buffered
///   whole, so memory stays bounded even for multi-GB files,
/// * `EndOfFile` / `EndOfStream` → markers that close a file / the session.
#[derive(Default)]
pub(crate) struct MessageAssembler {
    buffer: Vec<u8>,
    kind: Option<u8>,
}

/// A logical message handed to the transfer protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LogicalMessage {
    Control(Bytes),
    Data(Bytes),
    EndOfFile,
    EndOfStream,
}

impl MessageAssembler {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Feeds one decoded frame; returns a message when one completes.
    ///
    /// Errors when the frame does not continue the current message (e.g.
    /// file data in the middle of a control message) — a protocol desync
    /// must surface immediately.
    pub(crate) fn push(&mut self, frame: Frame) -> Result<Option<LogicalMessage>, FrameError> {
        match frame {
            Frame::Control(piece) => match self.kind {
                None => {
                    self.kind = Some(KIND_CONTROL);
                    self.buffer.extend_from_slice(&piece);
                    Ok(None)
                }
                Some(KIND_CONTROL) => {
                    self.buffer.extend_from_slice(&piece);
                    Ok(None)
                }
                Some(_) => {
                    self.kind = None;
                    self.buffer.clear();
                    Err(FrameError::Desync("piece of a different message kind"))
                }
            },
            Frame::EndOfControl => match self.kind.take() {
                Some(KIND_CONTROL) => {
                    let buffer = std::mem::take(&mut self.buffer);
                    Ok(Some(LogicalMessage::Control(Bytes::from(buffer))))
                }
                Some(_) => {
                    self.buffer.clear();
                    Err(FrameError::Desync("control end inside another message"))
                }
                // The encoder always sends at least one control piece, so an
                // end marker without an open message is a desync.
                None => Err(FrameError::Desync("control end without a message")),
            },
            // File bytes pass through piece by piece: the receiver forwards
            // them to the writer as they arrive, so a file is never held in
            // memory as a whole.
            Frame::Data(piece) => match self.kind {
                None => {
                    self.kind = Some(KIND_DATA);
                    Ok(Some(LogicalMessage::Data(piece)))
                }
                Some(KIND_DATA) => Ok(Some(LogicalMessage::Data(piece))),
                Some(_) => {
                    self.kind = None;
                    self.buffer.clear();
                    Err(FrameError::Desync("piece of a different message kind"))
                }
            },
            Frame::EndOfFile => match self.kind.take() {
                Some(KIND_DATA) => Ok(Some(LogicalMessage::EndOfFile)),
                Some(_) => {
                    self.buffer.clear();
                    Err(FrameError::Desync("file end inside another message"))
                }
                // A zero-byte file sends no data pieces, only the marker.
                None => Ok(Some(LogicalMessage::EndOfFile)),
            },
            Frame::EndOfStream => match self.kind.take() {
                None => Ok(Some(LogicalMessage::EndOfStream)),
                Some(_) => {
                    self.buffer.clear();
                    Err(FrameError::Desync("stream ended inside a message"))
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(frame: Frame) {
        let encoded = match &frame {
            Frame::Control(payload) => encode_control(payload),
            Frame::Data(payload) => vec![encode_data(payload)],
            Frame::EndOfControl => vec![encode(KIND_END_CONTROL, &[])],
            Frame::EndOfFile => vec![end_of_file()],
            Frame::EndOfStream => vec![end_of_stream()],
        };
        for (index, message) in encoded.iter().enumerate() {
            let decoded = decode(message).expect("must decode");
            match &frame {
                // encode_control splits into Control pieces and terminates
                // with an end marker; every piece must decode as Control.
                Frame::Control(_) => {
                    if index + 1 < encoded.len() {
                        assert!(matches!(decoded, Frame::Control(_)));
                    } else {
                        assert_eq!(decoded, Frame::EndOfControl);
                    }
                }
                other => assert_eq!(&decoded, other),
            }
        }
    }

    #[test]
    fn every_frame_kind_roundtrips() {
        roundtrip(Frame::Control(Bytes::from_static(b"{\"a\":1}")));
        roundtrip(Frame::Data(Bytes::from_static(b"file bytes")));
        roundtrip(Frame::EndOfControl);
        roundtrip(Frame::EndOfFile);
        roundtrip(Frame::EndOfStream);
    }

    #[test]
    fn header_layout_is_kind_then_be_length() {
        let frame = encode(KIND_DATA, b"abcd");
        assert_eq!(&frame[..5], &[KIND_DATA, 0, 0, 0, 4]);
        assert_eq!(&frame[5..], b"abcd");
    }

    #[test]
    fn decode_rejects_truncated_and_mismatched_frames() {
        assert_eq!(decode(&[KIND_DATA, 0, 0]), Err(FrameError::Truncated));
        // Declared 4 bytes, only 2 present.
        assert_eq!(
            decode(&[KIND_DATA, 0, 0, 0, 4, b'a', b'b']),
            Err(FrameError::LengthMismatch {
                declared: 4,
                actual: 2
            })
        );
        // Declared 0 bytes, 2 present.
        assert_eq!(
            decode(&[KIND_CONTROL, 0, 0, 0, 0, b'x', b'y']),
            Err(FrameError::LengthMismatch {
                declared: 0,
                actual: 2
            })
        );
        assert_eq!(decode(&[99, 0, 0, 0, 0]), Err(FrameError::UnknownKind(99)));
    }

    #[test]
    fn control_messages_larger_than_one_piece_reassemble() {
        let payload: Vec<u8> = (0..MAX_PIECE + 1000).map(|i| (i % 251) as u8).collect();
        let mut assembler = MessageAssembler::new();
        let mut result = None;
        for message in encode_control(&payload) {
            let frame = decode(&message).unwrap();
            if let Some(message) = assembler.push(frame).unwrap() {
                result = Some(message);
            }
        }
        assert_eq!(result, Some(LogicalMessage::Control(Bytes::from(payload))));
    }

    #[test]
    fn empty_control_message_survives() {
        let mut assembler = MessageAssembler::new();
        let mut result = None;
        for message in encode_control(b"") {
            if let Some(m) = assembler.push(decode(&message).unwrap()).unwrap() {
                result = Some(m);
            }
        }
        assert_eq!(result, Some(LogicalMessage::Control(Bytes::new())));
    }

    #[test]
    fn file_stream_passes_pieces_through_and_marks_file_ends() {
        let mut assembler = MessageAssembler::new();
        let mut messages = Vec::new();

        // Two files, the first split into two pieces.
        let file_a: Vec<u8> = (0..MAX_PIECE + 7).map(|i| i as u8).collect();
        let file_b: Vec<u8> = b"second file".to_vec();
        for piece in file_a.chunks(MAX_PIECE) {
            if let Some(m) = assembler.push(Frame::Data(Bytes::copy_from_slice(piece))).unwrap() {
                messages.push(m);
            }
        }
        if let Some(m) = assembler.push(Frame::EndOfFile).unwrap() {
            messages.push(m);
        }
        for piece in file_b.chunks(MAX_PIECE) {
            if let Some(m) = assembler.push(Frame::Data(Bytes::copy_from_slice(piece))).unwrap() {
                messages.push(m);
            }
        }
        if let Some(m) = assembler.push(Frame::EndOfFile).unwrap() {
            messages.push(m);
        }
        if let Some(m) = assembler.push(Frame::EndOfStream).unwrap() {
            messages.push(m);
        }

        // Data pieces pass through immediately (no whole-file buffering);
        // only the markers close a file or the session.
        assert_eq!(
            messages,
            vec![
                LogicalMessage::Data(Bytes::from(file_a[..MAX_PIECE].to_vec())),
                LogicalMessage::Data(Bytes::from(file_a[MAX_PIECE..].to_vec())),
                LogicalMessage::EndOfFile,
                LogicalMessage::Data(Bytes::from(file_b)),
                LogicalMessage::EndOfFile,
                LogicalMessage::EndOfStream,
            ]
        );
    }

    #[test]
    fn data_in_the_middle_of_a_control_message_is_a_desync() {
        let mut assembler = MessageAssembler::new();
        assert!(assembler.push(Frame::Control(Bytes::from_static(b"{"))).unwrap().is_none());
        let err = assembler.push(Frame::Data(Bytes::from_static(b"x"))).unwrap_err();
        assert_eq!(err, FrameError::Desync("piece of a different message kind"));
    }

    #[test]
    fn end_of_stream_while_a_message_is_open_is_a_desync() {
        let mut assembler = MessageAssembler::new();
        // Data pieces pass through, but the file stays open.
        assert!(assembler
            .push(Frame::Data(Bytes::from_static(b"x")))
            .unwrap()
            .is_some());
        assert_eq!(
            assembler.push(Frame::EndOfStream).unwrap_err(),
            FrameError::Desync("stream ended inside a message")
        );
    }

    #[test]
    fn zero_byte_file_is_just_a_marker() {
        let mut assembler = MessageAssembler::new();
        assert_eq!(
            assembler.push(Frame::EndOfFile).unwrap(),
            Some(LogicalMessage::EndOfFile)
        );
    }

    #[test]
    fn control_end_without_a_message_is_a_desync() {
        let mut assembler = MessageAssembler::new();
        assert_eq!(
            assembler.push(Frame::EndOfControl).unwrap_err(),
            FrameError::Desync("control end without a message")
        );
    }
}
