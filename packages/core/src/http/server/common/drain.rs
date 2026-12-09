//! Bounded draining of request bodies on early-response paths.
//!
//! A response written while the request body is still unread makes hyper
//! close the connection, and on Windows the resulting connection reset can
//! overtake the response — the client then sees a transport error instead
//! of the status code that was actually sent. Every handler path that
//! answers *before* reading the body therefore drains it first.

use crate::chunk::MAX_CHUNK_SIZE;
use http_body_util::BodyExt;
use hyper::body::{Body, Incoming};
use hyper::Request;

/// Reads and discards at most `limit` bytes of `body`.
///
/// Frames are dropped as they arrive, so memory stays bounded by a single
/// frame regardless of `limit`. A body known to be larger than the bound is
/// left alone: dropping it closes the connection either way, so draining it
/// would only waste bandwidth on a request that is already failing.
pub(crate) async fn drain_body(mut body: Incoming, limit: u64) {
    if let Some(size) = body.size_hint().exact() {
        if size > limit {
            return;
        }
    }
    let mut remaining = limit;
    while remaining > 0 {
        let Some(frame) = body.frame().await else {
            return;
        };
        let Ok(frame) = frame else {
            return;
        };
        let Ok(data) = frame.into_data() else {
            continue; // ignore non-data frames (e.g. trailers)
        };
        remaining = remaining.saturating_sub(data.len() as u64);
    }
}

/// Consumes `req`'s body (bounded by [`MAX_CHUNK_SIZE`]) and returns
/// `answer` unchanged.
///
/// Used on every path that responds before reading the body, so the answer
/// reaches the client instead of racing a connection reset:
/// `return Err(drain_then(req, err).await);`.
pub(crate) async fn drain_then<T>(req: Request<Incoming>, answer: T) -> T {
    drain_body(req.into_body(), MAX_CHUNK_SIZE).await;
    answer
}
